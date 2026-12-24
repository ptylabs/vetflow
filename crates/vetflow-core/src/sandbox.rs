//! What a `process` task with [`Allow`] can reach on Linux. Landlock denies
//! the files and seccomp the sockets, both for one thread and for every
//! program started from it.
//!
//! Limit: Landlock does not cover the metadata of files, so the program can
//! see whether a path exists and change the permissions of the user's files.

use std::collections::BTreeMap;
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
/// `program` needs to start.
pub(crate) fn limit_this_thread(
    program: &str,
    allow: &Allow,
    dir: &Path,
    scratch: &Path,
) -> Result<(), String> {
    limit_files(program, allow, dir, scratch)?;
    let filter = socket_filter(allow.network).map_err(|err| err.to_string())?;
    seccompiler::apply_filter(&filter).map_err(|err| err.to_string())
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

/// Denies new sockets, all of them or all but those of the network. Local
/// ones are always denied, since through them the program could ask others,
/// such as the desktop session or Docker, to act for it.
fn socket_filter(network: bool) -> Result<BpfProgram, seccompiler::BackendError> {
    let argument = |index, op, value: i32| {
        SeccompCondition::new(index, SeccompCmpArgLen::Dword, op, value as u64)
    };
    let socket = if network {
        // It is denied when it is none of these. Looking up a host needs the
        // last one.
        let families = [libc::AF_INET, libc::AF_INET6, libc::AF_NETLINK];
        let other = families
            .map(|family| argument(0, SeccompCmpOp::Ne, family))
            .into_iter()
            .collect::<Result<_, _>>()?;
        vec![SeccompRule::new(other)?]
    } else {
        Vec::new()
    };
    // A connected pair is harmless, unless it is of datagrams, which can
    // still be sent to any other local socket. Raw ones are the same thing.
    const KIND: u64 = 0xf;
    let datagrams = [libc::SOCK_DGRAM, libc::SOCK_RAW]
        .into_iter()
        .map(|kind| SeccompRule::new(vec![argument(1, SeccompCmpOp::MaskedEq(KIND), kind)?]))
        .collect::<Result<Vec<_>, _>>()?;
    let denied = [
        (libc::SYS_socket, socket),
        (libc::SYS_socketpair, datagrams),
        // It opens sockets too, out of sight of seccomp.
        (libc::SYS_io_uring_setup, Vec::new()),
    ];
    let mut rules = BTreeMap::new();
    for (call, when) in denied {
        // On x86_64 each call has a second number, for programs of the x32 kind.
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
