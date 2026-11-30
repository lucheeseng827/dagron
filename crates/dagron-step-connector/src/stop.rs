//! The stop: what a stopped extract does with its half-written outputs.
//!
//! dagron stops a task by signalling it (SIGTERM; a person at a terminal sends
//! SIGINT). Without a handler the process dies where it stands and can leave a
//! temporary output file behind, and its connector running. With this one,
//! the signal only records itself: a watcher sees it within 100 ms and stops
//! the connector it is running (its process group, so a wrapper's children
//! too), and the binary drops the uncommitted outputs
//! and exits `128 + signal` (143, 130). A stopped run leaves nothing at the
//! output, as a failed one leaves nothing.
//!
//! The handler does nothing but store the signal number in an atomic, which is
//! what a signal handler may safely do.

use std::sync::atomic::{AtomicI32, Ordering};

static STOP: AtomicI32 = AtomicI32::new(0);

/// The signal that asked this process to stop, if one has.
pub fn requested() -> Option<i32> {
    match STOP.load(Ordering::Relaxed) {
        0 => None,
        sig => Some(sig),
    }
}

#[cfg(unix)]
extern "C" fn on_signal(sig: libc::c_int) {
    STOP.store(sig, Ordering::Relaxed);
}

/// Route SIGTERM and SIGINT to [`requested`]. Call once, first thing in `main`.
pub fn install() {
    #[cfg(unix)]
    for sig in [libc::SIGTERM, libc::SIGINT] {
        // `sigaction`, not `signal`, whose semantics vary by platform (BSD's
        // or System V's): the handler stays installed, and with SA_RESTART a
        // call the signal lands in is resumed rather than failed with EINTR.
        // The loops poll for the stop, so they see it either way.
        //
        // SAFETY: `on_signal` only stores to an atomic, which is async-signal
        // safe, and it has the `extern "C" fn(c_int)` shape a handler without
        // SA_SIGINFO has. The struct is zeroed, then its mask emptied, before
        // it is passed.
        unsafe {
            let mut action: libc::sigaction = std::mem::zeroed();
            action.sa_sigaction = on_signal as extern "C" fn(libc::c_int) as libc::sighandler_t;
            action.sa_flags = libc::SA_RESTART;
            libc::sigemptyset(&mut action.sa_mask);
            libc::sigaction(sig, &action, std::ptr::null_mut());
        }
    }
}

/// The name a person knows a signal by, for the message a stop leaves.
pub fn name(sig: i32) -> String {
    #[cfg(unix)]
    {
        if sig == libc::SIGTERM {
            return "SIGTERM".into();
        }
        if sig == libc::SIGINT {
            return "SIGINT".into();
        }
    }
    format!("signal {sig}")
}
