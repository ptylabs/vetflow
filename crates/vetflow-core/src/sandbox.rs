//! What a `process` task with [`Allow`] can reach on Linux. Landlock denies
//! the files and seccomp the sockets, both for one thread and for every
//! program started from it.
//!
//! Limit: Landlock does not cover the metadata of files, so the program can
//! see whether a path exists and change the permissions of the user's files.

use std::collections::BTreeMap;
use std::os::fd::OwnedFd;
use std::path::{Path, PathBuf};

use landlock::{
    ABI, Access, AccessFs, BitFlags, CompatLevel, Compatible, PathBeneath, PathFd, Ruleset,
    RulesetAttr, RulesetCreated, RulesetCreatedAttr, Scope,
};
use seccompiler::{
    BpfProgram, SeccompAction, SeccompCmpArgLen, SeccompCmpOp, SeccompCondition, SeccompFilter,
    SeccompRule, TargetArch,
};

use crate::Allow;

/// The oldest Landlock that can be used. The ones before it let a program
/// empty any file.
const LANDLOCK: ABI = ABI::V3;

/// What most programs need to start, look up a host and check a certificate.
/// Those that a system does not have are skipped.
const SYSTEM: [&str; 19] = [
    "/usr",
    "/bin",
    "/sbin",
    "/lib",
    "/lib32",
    "/lib64",
    "/etc/alternatives",
    "/etc/ca-certificates",
    "/etc/hosts",
    "/etc/ld.so.cache",
    "/etc/localtime",
    "/etc/nsswitch.conf",
    "/etc/pki",
    "/etc/resolv.conf",
    "/etc/ssl/certs",
    "/etc/ssl/openssl.cnf",
    "/dev/random",
    "/dev/urandom",
    "/dev/zero",
];

/// Limits the thread that calls it, for good, to what `allow` lists and what
/// `program` needs to start. With a list of hosts, it gives where the calls to
/// `connect` are announced.
pub(crate) fn limit_this_thread(
    program: &str,
    allow: &Allow,
    dir: &Path,
    scratch: &Path,
) -> Result<Option<OwnedFd>, String> {
    limit_files(program, allow, dir, scratch)?;
    let sockets = Sockets::of(allow);
    let filter = socket_filter(sockets).map_err(|err| err.to_string())?;
    seccompiler::apply_filter(&filter).map_err(|err| err.to_string())?;
    if sockets != Sockets::Proxy {
        return Ok(None);
    }
    let connects = crate::divert::stop_at_connect()
        .map_err(|err| format!("the connections cannot be sent to the proxy ({err})"))?;
    Ok(Some(connects))
}

fn limit_files(program: &str, allow: &Allow, dir: &Path, scratch: &Path) -> Result<(), String> {
    let mut rules = Ruleset::default()
        .set_compatibility(CompatLevel::HardRequirement)
        .handle_access(AccessFs::from_all(LANDLOCK))
        // Signals to other programs are only denied from Linux 6.12 on.
        .and_then(|rules| {
            rules
                .set_compatibility(CompatLevel::BestEffort)
                .scope(Scope::Signal)
        })
        .and_then(|rules| rules.create())
        .map_err(|err| format!("it needs Linux 6.2 or later with Landlock enabled ({err})"))?
        .set_compatibility(CompatLevel::HardRequirement);

    let read = AccessFs::from_read(LANDLOCK);
    let write = AccessFs::from_all(LANDLOCK);
    let system = SYSTEM.iter().map(PathBuf::from);
    // A name without a folder is looked up in PATH and has no file here.
    for path in system.chain([PathBuf::from(program)]) {
        if path.exists() {
            rules = add(rules, &path, read)?;
        }
    }
    for path in [Path::new("/dev/null"), scratch] {
        rules = add(rules, path, write)?;
    }
    for path in &allow.read {
        rules = add(rules, &dir.join(path), read)?;
    }
    for path in &allow.write {
        rules = add(rules, &dir.join(path), write)?;
    }
    rules.restrict_self().map_err(|err| err.to_string())?;
    Ok(())
}

/// Lets the thread use `path`, and what is in it when it is a folder.
fn add(
    rules: RulesetCreated,
    path: &Path,
    access: BitFlags<AccessFs>,
) -> Result<RulesetCreated, String> {
    let shown = path.display();
    let open = PathFd::new(path).map_err(|_| format!("cannot open {shown}"))?;
    // Landlock refuses the accesses that only make sense in a folder.
    let access = if path.is_dir() {
        access
    } else {
        access & AccessFs::from_file(LANDLOCK)
    };
    rules
        .add_rule(PathBeneath::new(open, access))
        .map_err(|err| format!("cannot allow {shown}: {err}"))
}

/// The sockets a program may open.
#[derive(Clone, Copy, PartialEq)]
enum Sockets {
    None,
    /// Only the kind that connects to the proxy.
    Proxy,
    Network,
}

impl Sockets {
    fn of(allow: &Allow) -> Self {
        match allow {
            Allow { network: true, .. } => Self::Network,
            Allow { hosts, .. } if hosts.is_empty() => Self::None,
            _ => Self::Proxy,
        }
    }
}

/// Denies the sockets that `allowed` leaves out. Local ones are always
/// denied, since through them the program could ask others, such as the
/// desktop session or Docker, to act for it.
fn socket_filter(allowed: Sockets) -> Result<BpfProgram, seccompiler::BackendError> {
    // A connected pair is harmless, unless it is of datagrams, which can
    // still be sent to any other local socket. Raw ones are the same thing.
    let mut denied = vec![
        (
            libc::SYS_socketpair,
            any_of(1, KIND, &[libc::SOCK_DGRAM, libc::SOCK_RAW])?,
        ),
        // It opens sockets too, out of sight of seccomp.
        (libc::SYS_io_uring_setup, Vec::new()),
    ];
    match allowed {
        Sockets::None => denied.push((libc::SYS_socket, Vec::new())),
        Sockets::Network => {
            // Looking up a host needs the last one.
            let families = [libc::AF_INET, libc::AF_INET6, libc::AF_NETLINK];
            denied.push((libc::SYS_socket, vec![none_of(0, &families)?]));
        }
        Sockets::Proxy => {
            let mut other = any_of(1, KIND, &NOT_STREAMS)?;
            other.push(none_of(0, &[libc::AF_INET])?);
            // SCTP has streams too, and connects without `connect`.
            other.push(none_of(2, &[0, libc::IPPROTO_TCP])?);
            denied.push((libc::SYS_socket, other));
            // Nobody may connect to the program either.
            denied.push((libc::SYS_listen, Vec::new()));
            // Sending with this flag connects without `connect`.
            const FAST_OPEN: u64 = libc::MSG_FASTOPEN as u64;
            for (call, flags) in [
                (libc::SYS_sendto, 3),
                (libc::SYS_sendmsg, 2),
                (libc::SYS_sendmmsg, 3),
            ] {
                denied.push((call, any_of(flags, FAST_OPEN, &[libc::MSG_FASTOPEN])?));
            }
        }
    }
    let mut rules = BTreeMap::new();
    for (call, when) in denied {
        // On x86_64 each call has a second number, for programs of the x32
        // kind. Those that differ in more than this bit are only here for the
        // proxy, where `stop_at_connect` denies all of them.
        #[cfg(target_arch = "x86_64")]
        rules.insert(call | 0x4000_0000, when.clone());
        rules.insert(call, when);
    }
    SeccompFilter::new(
        rules,
        SeccompAction::Allow,
        SeccompAction::Errno(libc::EACCES as u32),
        TargetArch::try_from(std::env::consts::ARCH)?,
    )?
    .try_into()
}

/// The bits of a socket's type that are not flags.
const KIND: u64 = 0xf;
/// Every kind of socket that the network has but `SOCK_STREAM`.
const NOT_STREAMS: [i32; 5] = [
    libc::SOCK_DGRAM,
    libc::SOCK_RAW,
    libc::SOCK_RDM,
    libc::SOCK_SEQPACKET,
    libc::SOCK_DCCP,
];

/// Matches when the `mask` bits of an argument are one of `values`.
fn any_of(
    argument: u8,
    mask: u64,
    values: &[i32],
) -> Result<Vec<SeccompRule>, seccompiler::BackendError> {
    let is = |value: &i32| condition(argument, SeccompCmpOp::MaskedEq(mask), *value);
    values
        .iter()
        .map(|value| SeccompRule::new(vec![is(value)?]))
        .collect()
}

/// Matches when an argument is none of `values`.
fn none_of(argument: u8, values: &[i32]) -> Result<SeccompRule, seccompiler::BackendError> {
    let isnt = |value: &i32| condition(argument, SeccompCmpOp::Ne, *value);
    SeccompRule::new(values.iter().map(isnt).collect::<Result<_, _>>()?)
}

fn condition(
    argument: u8,
    op: SeccompCmpOp,
    value: i32,
) -> Result<SeccompCondition, seccompiler::BackendError> {
    SeccompCondition::new(argument, SeccompCmpArgLen::Dword, op, value as u64)
}
