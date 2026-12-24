//! Process-wide settings that keep the node's memory, and so its keys, out of core dumps and away
//! from other processes (issue #1732).

/// Disable core dumps for the whole process and, on Linux, mark it non-dumpable.
///
/// - `setrlimit(RLIMIT_CORE)` to 0, soft and hard: the kernel writes no core file for the process,
///   and the process cannot raise the limit again. On Linux the kernel still hands the dump to a
///   helper that `core_pattern` pipes to (systemd-coredump, apport); the next setting covers that.
/// - Linux only, `prctl(PR_SET_DUMPABLE, 0)`: no core dump whatever the limit or `core_pattern`
///   say, and processes of the same user can no longer attach with ptrace or read this process's
///   memory or its private `/proc/<pid>` files (`mem`, `environ`, `maps`, `fd` and others). Root
///   with `CAP_SYS_PTRACE` still can. The setting is inherited by any child process until it runs
///   `exec`.
///
/// Call this at the start of `main`, before the BLS key is read. A failure is written to stderr
/// and the node goes on, since tracing is not set up yet and the key's own pages are still
/// excluded from core dumps.
pub fn harden_process() {
    #[cfg(unix)]
    {
        let limit = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
        // SAFETY: `setrlimit` reads only `limit`. Lowering a limit is always permitted.
        if unsafe { libc::setrlimit(libc::RLIMIT_CORE, &limit) } != 0 {
            eprintln!(
                "WARNING: could not disable core dumps (setrlimit RLIMIT_CORE: {})",
                std::io::Error::last_os_error()
            );
        }
    }
    #[cfg(target_os = "linux")]
    {
        // SAFETY: `PR_SET_DUMPABLE` takes one integer argument and touches no memory.
        if unsafe { libc::prctl(libc::PR_SET_DUMPABLE, 0, 0, 0, 0) } != 0 {
            eprintln!(
                "WARNING: could not mark the process non-dumpable (prctl PR_SET_DUMPABLE: {})",
                std::io::Error::last_os_error()
            );
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    /// After hardening, the core limit is 0 and cannot be raised, and on Linux the process is
    /// not dumpable. Hardening twice is harmless.
    ///
    /// This changes the test process itself. nextest runs each test in a process of its own, and
    /// nothing else in this crate needs core dumps or ptrace; the Makefile's `test-cargo` note
    /// lists it for single-process runs.
    #[test]
    fn hardening_disables_core_dumps() {
        harden_process();
        harden_process();

        let mut limit = libc::rlimit { rlim_cur: 1, rlim_max: 1 };
        // SAFETY: `getrlimit` writes only to `limit`.
        assert_eq!(unsafe { libc::getrlimit(libc::RLIMIT_CORE, &mut limit) }, 0);
        assert_eq!((limit.rlim_cur, limit.rlim_max), (0, 0));

        let raised = libc::rlimit { rlim_cur: 1 << 20, rlim_max: 1 << 20 };
        // SAFETY: `setrlimit` reads only `raised`.
        let raise = unsafe { libc::setrlimit(libc::RLIMIT_CORE, &raised) };
        // root may raise a hard limit; anyone else may not
        // SAFETY: `geteuid` only reads the process's credentials.
        if unsafe { libc::geteuid() } != 0 {
            assert_ne!(raise, 0, "the hard limit of 0 cannot be raised");
        }

        #[cfg(target_os = "linux")]
        {
            // SAFETY: `PR_GET_DUMPABLE` takes no argument and touches no memory.
            assert_eq!(unsafe { libc::prctl(libc::PR_GET_DUMPABLE, 0, 0, 0, 0) }, 0);
            // the process can still read its own world-readable and `fd` entries, which the
            // node's process metrics use
            assert!(std::fs::read_to_string("/proc/self/stat").is_ok());
            assert!(std::fs::read_to_string("/proc/self/limits").is_ok());
            assert!(std::fs::read_dir("/proc/self/fd").is_ok());
        }
    }
}
