//! Sends every connection of a limited program to its proxy, whatever address
//! it asks for. Seccomp stops the program at each `connect` and tells the
//! engine, which connects that same socket to the proxy and answers. Nothing
//! the program wrote is read, so there is nothing it could change in between.

use std::io;
use std::net::SocketAddr;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use rustix::event::{PollFd, PollFlags, poll};
use rustix::process::{Pid, PidfdFlags, PidfdGetfdFlags, pidfd_getfd, pidfd_open};

/// While it exists the connections go to the proxy, and then nowhere.
pub(crate) struct Diverted(Arc<AtomicBool>);

impl Drop for Diverted {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

/// Sends to `proxy` the connections announced on `listener`, until every
/// program under its filter has ended.
pub(crate) fn divert(listener: OwnedFd, proxy: SocketAddr) -> io::Result<Diverted> {
    let over = Arc::new(AtomicBool::new(false));
    let ended = over.clone();
    std::thread::Builder::new()
        .name("vetflow-egress".into())
        .spawn(move || {
            while wait(&listener) {
                // It fails when the program ended before its turn.
                let Ok(call) = receive(&listener) else {
                    continue;
                };
                let result = if ended.load(Ordering::Acquire) {
                    Err(rustix::io::Errno::CONNREFUSED)
                } else {
                    connect(&listener, &call, proxy)
                };
                let _ = answer(&listener, call.id, result);
            }
        })?;
    Ok(Diverted(over))
}

/// Whether there is a call to answer. There will be none once the programs
/// have ended.
fn wait(listener: &OwnedFd) -> bool {
    loop {
        let mut events = [PollFd::new(listener, PollFlags::IN)];
        match poll(&mut events, None) {
            Ok(_) => return events[0].revents().contains(PollFlags::IN),
            Err(rustix::io::Errno::INTR) => {}
            Err(_) => return false,
        }
    }
}

/// Connects the socket of `call` to the proxy.
fn connect(
    listener: &OwnedFd,
    call: &libc::seccomp_notif,
    proxy: SocketAddr,
) -> Result<(), rustix::io::Errno> {
    let refused = rustix::io::Errno::CONNREFUSED;
    let process = process_of(call.pid).ok_or(refused)?;
    let process = pidfd_open(process, PidfdFlags::empty())?;
    let socket = pidfd_getfd(
        &process,
        call.data.args[0] as RawFd,
        PidfdGetfdFlags::empty(),
    )?;
    // Another process could have got the number of one that ended just now.
    if !is_waiting(listener, call.id) {
        return Err(refused);
    }
    rustix::net::connect(&socket, &proxy)
}

/// The process of a thread, which is what can be opened.
fn process_of(thread: u32) -> Option<Pid> {
    let status = std::fs::read_to_string(format!("/proc/{thread}/status")).ok()?;
    let process = status.lines().find_map(|line| line.strip_prefix("Tgid:"))?;
    Pid::from_raw(process.trim().parse().ok()?)
}

/// Makes this thread, and what it starts, wait at each `connect` for whoever
/// has the descriptor it gives. The calls of x32 programs, which have other
/// numbers, are denied. It needs `no_new_privs`, which Landlock sets.
pub(crate) fn stop_at_connect() -> io::Result<OwnedFd> {
    const X32: u32 = 0x4000_0000;
    let step = |code: u32, yes, no, value| libc::sock_filter {
        code: code as u16,
        jt: yes,
        jf: no,
        k: value,
    };
    let end = |value| step(libc::BPF_RET | libc::BPF_K, 0, 0, value);
    let jump = libc::BPF_JMP | libc::BPF_K;
    let mut steps = [
        // The number of the call, the first field of what the filter sees.
        step(libc::BPF_LD | libc::BPF_W | libc::BPF_ABS, 0, 0, 0),
        step(jump | libc::BPF_JGE, 2, 0, X32),
        step(jump | libc::BPF_JEQ, 2, 0, libc::SYS_connect as u32),
        end(libc::SECCOMP_RET_ALLOW),
        end(libc::SECCOMP_RET_ERRNO | libc::EACCES as u32),
        end(libc::SECCOMP_RET_USER_NOTIF),
    ];
    let filter = libc::sock_fprog {
        len: steps.len() as u16,
        filter: steps.as_mut_ptr(),
    };
    // SAFETY: the kernel only reads `filter` and the `steps` it points to, and
    // both are alive during the call.
    #[allow(unsafe_code)]
    let fd = unsafe {
        libc::syscall(
            libc::SYS_seccomp,
            libc::SECCOMP_SET_MODE_FILTER,
            libc::SECCOMP_FILTER_FLAG_NEW_LISTENER,
            &filter,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the kernel has just opened it for us, so nobody else owns it.
    #[allow(unsafe_code)]
    Ok(unsafe { OwnedFd::from_raw_fd(fd as RawFd) })
}

/// The kernel writes as many bytes as its own version of the struct has, so
/// there is room for one that has grown.
#[repr(C)]
struct Room {
    call: libc::seccomp_notif,
    more: [u64; 32],
}

fn receive(listener: &OwnedFd) -> io::Result<libc::seccomp_notif> {
    let nothing = libc::seccomp_data {
        nr: 0,
        arch: 0,
        instruction_pointer: 0,
        args: [0; 6],
    };
    // The kernel asks for zeros.
    let mut room = Room {
        call: libc::seccomp_notif {
            id: 0,
            pid: 0,
            flags: 0,
            data: nothing,
        },
        more: [0; 32],
    };
    let (fd, request) = (listener.as_raw_fd(), libc::SECCOMP_IOCTL_NOTIF_RECV);
    // SAFETY: the kernel writes only numbers, and only inside `room`.
    #[allow(unsafe_code)]
    let result = unsafe { libc::ioctl(fd, request, &mut room) };
    succeeded(result).map(|()| room.call)
}

fn is_waiting(listener: &OwnedFd, id: u64) -> bool {
    let (fd, request) = (listener.as_raw_fd(), libc::SECCOMP_IOCTL_NOTIF_ID_VALID);
    // SAFETY: the kernel only reads `id`.
    #[allow(unsafe_code)]
    let result = unsafe { libc::ioctl(fd, request, &id) };
    result == 0
}

fn answer(listener: &OwnedFd, id: u64, result: Result<(), rustix::io::Errno>) -> io::Result<()> {
    let answer = libc::seccomp_notif_resp {
        id,
        val: 0,
        error: result.err().map_or(0, |err| -err.raw_os_error()),
        flags: 0,
    };
    let (fd, request) = (listener.as_raw_fd(), libc::SECCOMP_IOCTL_NOTIF_SEND);
    // SAFETY: the kernel only reads `answer`.
    #[allow(unsafe_code)]
    let result = unsafe { libc::ioctl(fd, request, &answer) };
    succeeded(result)
}

fn succeeded(result: i32) -> io::Result<()> {
    match result {
        0 => Ok(()),
        _ => Err(io::Error::last_os_error()),
    }
}
