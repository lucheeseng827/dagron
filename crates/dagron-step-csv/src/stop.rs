//! The stop: what a stopped task does with its half-written output.
//!
//! dagron stops a task by signalling it (SIGTERM; a person at a terminal sends
//! SIGINT). Without a handler the process dies where it stands and leaves its
//! temporary output file behind. With this one, the signal only records
//! itself; the row loop sees it at its next row, the binary removes the
//! temporary file and exits `128 + signal` (143, 130), so a stopped run leaves
//! no file at all, as a failed one does not.
//!
//! The handler does nothing but store the signal number in an atomic, which
//! is what a signal handler may safely do. glibc's `signal` restarts an
//! interrupted read, so a step blocked on a slow input stops at the next row
//! that arrives rather than failing the read.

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
        // SAFETY: `on_signal` only stores to an atomic, which is async-signal
        // safe, and it has the `extern "C" fn(c_int)` shape `signal` expects.
        unsafe {
            libc::signal(sig, on_signal as extern "C" fn(libc::c_int) as libc::sighandler_t);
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
