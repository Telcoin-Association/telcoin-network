//! A value kept on memory pages of its own, locked into RAM and left out of core dumps.
//!
//! [`KeyConfig`](crate::KeyConfig) holds the decrypted BLS key and the network keys derived from
//! it in a [`LockedBox`] (issue #1732).

use std::{
    mem::MaybeUninit,
    ops::Deref,
    ptr::NonNull,
    sync::atomic::{AtomicBool, Ordering},
};
use zeroize::Zeroize as _;

/// A value of `T` on pages mapped for it alone.
///
/// The pages are locked with `mlock`, so they are not written to swap, and on Linux they are
/// excluded from core dumps with `madvise(MADV_DONTDUMP)`. Since the pages hold nothing else,
/// locking and excluding them affects no other data. On drop the value is dropped in place, every
/// byte of the pages is cleared, and the pages are unmapped.
///
/// Locking a value takes one page (4 KiB on most Linux hosts) of the `RLIMIT_MEMLOCK` allowance.
/// If locking or excluding fails, a warning is logged once and the value stays on its own pages
/// without that protection. If the pages cannot be mapped at all, the value is kept in an
/// ordinary [`Box`] with a warning; the key types still clear themselves when they drop.
pub(crate) struct LockedBox<T> {
    storage: Storage<T>,
}

/// Where a [`LockedBox`] keeps its value.
enum Storage<T> {
    /// On `len` bytes of pages mapped for the value alone, starting at `value`.
    #[cfg(unix)]
    Mapped { value: NonNull<T>, len: usize },
    /// On the heap: the mapping failed (with a warning), or the platform has no `mmap`.
    Heap(Box<T>),
}

// SAFETY: a `LockedBox` owns its value as a `Box` does and hands out only shared references to
// it, so it may cross threads and be shared between them exactly when `T` may.
unsafe impl<T: Send> Send for LockedBox<T> {}
// SAFETY: as above.
unsafe impl<T: Sync> Sync for LockedBox<T> {}

impl<T> LockedBox<T> {
    /// Move `value` onto pages of its own, locked and excluded from core dumps where the platform
    /// and the process's limits allow.
    ///
    /// The pages are protected before `value` is written to them. The copy of `value` the caller
    /// passes in is not cleared by this call.
    pub(crate) fn new(value: T) -> Self {
        #[cfg(unix)]
        match map_pages::<T>() {
            Ok((pages, len)) => {
                protect_pages(pages, len);
                let slot = pages.cast::<T>();
                // SAFETY: `slot` starts a fresh, writable mapping of `len >= size_of::<T>()` bytes
                // aligned to a page, which `map_pages` checked is at least `T`'s alignment.
                unsafe { slot.as_ptr().write(value) };
                return Self { storage: Storage::Mapped { value: slot, len } };
            }
            Err(error) => warn_once(
                &MAP_WARNED,
                &format!(
                    "could not map pages of its own for the node's keys ({error}); they are kept \
                     on the heap, where they can be written to swap and are not left out of core \
                     dumps"
                ),
            ),
        }
        Self { storage: Storage::Heap(Box::new(value)) }
    }

    /// Drop the box, returning the bytes of its pages as [`Drop`] leaves them just before it
    /// unmaps them.
    ///
    /// # Panics
    ///
    /// If the value is on the heap, since its memory cannot be read once it is dropped.
    #[cfg(all(test, unix))]
    pub(crate) fn into_cleared_bytes(self) -> Vec<u8> {
        let start = self.pages().expect("the value is on pages of its own").start;
        WATCHED.set(Some((start, None)));
        drop(self);
        WATCHED.take().and_then(|(_, bytes)| bytes).expect("dropping the box released its pages")
    }

    /// The address range of the value's pages, or `None` if the value is on the heap.
    #[cfg(all(test, unix))]
    pub(crate) fn pages(&self) -> Option<std::ops::Range<usize>> {
        match self.storage {
            Storage::Mapped { value, len } => {
                let start = value.as_ptr() as usize;
                Some(start..start + len)
            }
            Storage::Heap(_) => None,
        }
    }
}

impl<T> Deref for LockedBox<T> {
    type Target = T;

    fn deref(&self) -> &T {
        match &self.storage {
            // SAFETY: the value is live until `drop`, and only shared references are handed out.
            #[cfg(unix)]
            Storage::Mapped { value, .. } => unsafe { value.as_ref() },
            Storage::Heap(value) => value,
        }
    }
}

impl<T: std::fmt::Debug> std::fmt::Debug for LockedBox<T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        (**self).fmt(formatter)
    }
}

impl<T> Drop for LockedBox<T> {
    fn drop(&mut self) {
        #[cfg(unix)]
        if let Storage::Mapped { value, len } = self.storage {
            // SAFETY: `value` is the live value on `len` bytes of pages this box owns, and the box
            // is never used again.
            unsafe { release(value, len) };
        }
    }
}

#[cfg(all(test, unix))]
thread_local! {
    /// The start of the pages a test is watching, and their bytes as [`release`] leaves them just
    /// before it unmaps them. Set by [`LockedBox::into_cleared_bytes`].
    static WATCHED: std::cell::RefCell<Option<(usize, Option<Vec<u8>>)>> =
        const { std::cell::RefCell::new(None) };
}

/// Set once the mapping warning has been logged.
#[cfg(unix)]
static MAP_WARNED: AtomicBool = AtomicBool::new(false);
/// Set once the `mlock` warning has been logged.
#[cfg(unix)]
static LOCK_WARNED: AtomicBool = AtomicBool::new(false);
/// Set once the `MADV_DONTDUMP` warning has been logged.
#[cfg(target_os = "linux")]
static DONTDUMP_WARNED: AtomicBool = AtomicBool::new(false);

/// Log `message` as a warning the first time `warned` is clear, and at debug after that, so a
/// process that holds several keys warns once.
///
/// Node startup reads the BLS key before tracing is set up, so while no subscriber is installed
/// the warning goes to stderr as well. Once one is, the warning is written once, through it.
#[cfg(unix)]
fn warn_once(warned: &AtomicBool, message: &str) {
    if warned.swap(true, Ordering::Relaxed) {
        tracing::debug!(target: "tn::config", "{message}");
        return;
    }
    tracing::warn!(target: "tn::config", "{message}");
    let subscribed = tracing::dispatcher::get_default(|dispatch| {
        !dispatch.is::<tracing::subscriber::NoSubscriber>()
    });
    if !subscribed {
        eprintln!("WARNING: {message}");
    }
}

/// Map fresh, private pages large enough for one `T`, returning their start and length.
#[cfg(unix)]
fn map_pages<T>() -> std::io::Result<(NonNull<libc::c_void>, usize)> {
    // SAFETY: `sysconf` only reads a system value.
    let page = usize::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) })
        .ok()
        .filter(|page| page.is_power_of_two())
        .unwrap_or(4096);
    if std::mem::align_of::<T>() > page {
        return Err(std::io::Error::other("the value's alignment exceeds the page size"));
    }
    let len = std::mem::size_of::<T>()
        .max(1)
        .checked_next_multiple_of(page)
        .ok_or_else(|| std::io::Error::other("the value is too large to map"))?;
    // SAFETY: a new private anonymous mapping at an address the kernel picks touches no memory
    // already in use.
    let pages = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            len,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_ANON,
            -1,
            0,
        )
    };
    if pages == libc::MAP_FAILED {
        return Err(std::io::Error::last_os_error());
    }
    NonNull::new(pages)
        .map(|pages| (pages, len))
        .ok_or_else(|| std::io::Error::other("null mapping"))
}

/// Exclude the pages from core dumps (Linux only) and lock them into RAM, warning once for each
/// that fails.
#[cfg(unix)]
fn protect_pages(pages: NonNull<libc::c_void>, len: usize) {
    // SAFETY: `pages` and `len` describe a mapping this module owns.
    #[cfg(target_os = "linux")]
    if unsafe { libc::madvise(pages.as_ptr(), len, libc::MADV_DONTDUMP) } != 0 {
        warn_once(
            &DONTDUMP_WARNED,
            &format!(
                "could not leave the node's keys out of core dumps (madvise: {}); core dumps are \
                 disabled for the process at startup",
                std::io::Error::last_os_error()
            ),
        );
    }
    // SAFETY: as above.
    if unsafe { libc::mlock(pages.as_ptr(), len) } != 0 {
        warn_once(
            &LOCK_WARNED,
            &format!(
                "could not lock the node's keys into memory (mlock: {}), so they can be written \
                 to swap; raise the locked-memory limit (RLIMIT_MEMLOCK, `LimitMEMLOCK=` in a \
                 systemd unit, `--ulimit memlock` for a container) by at least {len} bytes",
                std::io::Error::last_os_error()
            ),
        );
    }
}

/// Drop the value in place, clear every byte of its pages, and unmap them: what [`Drop`] does for
/// a value on pages of its own.
///
/// # Safety
///
/// `value` must be a live value on `len` bytes of pages from [`map_pages`] that nothing uses
/// afterwards.
#[cfg(unix)]
unsafe fn release<T>(value: NonNull<T>, len: usize) {
    // SAFETY: the caller's guarantees are the ones `clear` needs.
    unsafe { clear(value, len) };
    #[cfg(test)]
    WATCHED.with_borrow_mut(|watched| {
        let start = value.as_ptr() as usize;
        if let Some((_, bytes)) = watched.as_mut().filter(|(watched, _)| *watched == start) {
            // SAFETY: the pages are still mapped, and `clear` wrote every byte of them.
            let cleared = unsafe { std::slice::from_raw_parts(value.as_ptr().cast::<u8>(), len) };
            *bytes = Some(cleared.to_vec());
        }
    });
    // SAFETY: the caller guarantees the mapping is ours, and nothing uses it after this.
    unsafe { unmap(value.cast(), len) };
}

/// Drop the value in place, then clear every byte of its pages.
///
/// # Safety
///
/// `value` must be a live value on `len` bytes of writable pages that nothing uses afterwards
/// except [`unmap`].
#[cfg(unix)]
unsafe fn clear<T>(value: NonNull<T>, len: usize) {
    // SAFETY: the caller guarantees the value is live and not used again.
    unsafe { value.as_ptr().drop_in_place() };
    // The bytes no longer hold a `T`, so they are cleared as uninitialized memory. `zeroize`
    // writes them with volatile stores, which the compiler cannot drop as dead.
    // SAFETY: the caller guarantees `len` writable bytes at `value`.
    unsafe { std::slice::from_raw_parts_mut(value.as_ptr().cast::<MaybeUninit<u8>>(), len) }
        .zeroize();
}

/// Unmap the pages, which also unlocks them.
///
/// # Safety
///
/// `pages` and `len` must describe a mapping from [`map_pages`] that nothing uses afterwards.
#[cfg(unix)]
unsafe fn unmap(pages: NonNull<libc::c_void>, len: usize) {
    // SAFETY: the caller guarantees the mapping is ours and unused. A failure leaves the cleared
    // pages mapped, which leaks them but exposes nothing.
    if unsafe { libc::munmap(pages.as_ptr(), len) } != 0 {
        tracing::debug!(
            target: "tn::config",
            error = %std::io::Error::last_os_error(),
            "could not unmap the cleared key pages"
        );
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::sync::Arc;

    /// Sets its flag when it drops.
    struct DropFlag {
        dropped: Arc<AtomicBool>,
        bytes: [u8; 64],
    }

    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::Relaxed);
        }
    }

    /// The value is reachable through the box, sits on pages of its own, runs its own `Drop`
    /// when the box drops, and leaves every byte of the pages cleared.
    #[test]
    fn value_is_dropped_and_its_pages_cleared() {
        let dropped = Arc::new(AtomicBool::new(false));
        let locked = LockedBox::new(DropFlag { dropped: dropped.clone(), bytes: [0xa5; 64] });
        assert_eq!(locked.bytes, [0xa5; 64]);

        let pages = locked.pages().expect("the value is on pages of its own");
        let address = std::ptr::from_ref::<DropFlag>(&*locked) as usize;
        assert_eq!(address, pages.start, "the value starts the pages");
        assert!(pages.len() >= std::mem::size_of::<DropFlag>());

        let bytes = locked.into_cleared_bytes();
        assert!(dropped.load(Ordering::Relaxed), "the value's own Drop ran");
        assert_eq!(bytes.len(), pages.len());
        assert!(bytes.iter().all(|byte| *byte == 0), "every byte of the pages is cleared");
    }

    /// Dropping the box runs the value's own `Drop`.
    #[test]
    fn dropping_the_box_drops_the_value() {
        let dropped = Arc::new(AtomicBool::new(false));
        drop(LockedBox::new(DropFlag { dropped: dropped.clone(), bytes: [1; 64] }));
        assert!(dropped.load(Ordering::Relaxed));
    }

    /// A value aligned beyond the page size cannot start a page of its own, so it is kept on the
    /// heap: reachable through the box at its alignment, and dropped with it.
    #[test]
    fn value_aligned_beyond_a_page_falls_back_to_the_heap() {
        static DROPPED: AtomicBool = AtomicBool::new(false);

        /// Aligned beyond any page size. It is zero-sized, so it takes no room on the heap.
        #[repr(align(1048576))]
        struct Overaligned;

        impl Drop for Overaligned {
            fn drop(&mut self) {
                DROPPED.store(true, Ordering::Relaxed);
            }
        }

        // Each stack frame that holds the value is aligned to 1 MiB, which a few nested frames
        // turn into more than a test thread's default 2 MiB stack.
        std::thread::Builder::new()
            .stack_size(32 << 20)
            .spawn(|| {
                let boxed = LockedBox::new(Overaligned);
                assert!(boxed.pages().is_none(), "the value is on the heap");
                let address = std::ptr::from_ref::<Overaligned>(&*boxed) as usize;
                assert_eq!(
                    address % std::mem::align_of::<Overaligned>(),
                    0,
                    "the value keeps its alignment"
                );
                drop(boxed);
            })
            .expect("spawn the test thread")
            .join()
            .expect("the test thread did not panic");
        assert!(DROPPED.load(Ordering::Relaxed), "the value's own Drop ran");
    }

    /// Each value gets pages of its own, so locking one never covers another's data.
    #[test]
    fn values_do_not_share_pages() {
        let first = LockedBox::new([1_u8; 16]);
        let second = LockedBox::new([2_u8; 16]);
        let (first, second) = (first.pages().unwrap(), second.pages().unwrap());
        assert!(first.end <= second.start || second.end <= first.start);
    }

    /// On Linux the kernel reports the pages as left out of core dumps (`dd`) in
    /// `/proc/self/smaps`, and as locked (`lo`) whenever the lock must have succeeded.
    ///
    /// `mlock` fails only for want of room under `RLIMIT_MEMLOCK`, and `CAP_IPC_LOCK` lifts that
    /// limit. Root usually holds the capability, but a container may drop it, so the test reads
    /// the process's effective set rather than its user id. Under nextest each test has a
    /// process of its own, so the room read before the box is made is all the box's; under
    /// `cargo test` other tests' boxes can use it up in the meantime, so the check then needs a
    /// room of 1 MiB.
    #[cfg(target_os = "linux")]
    #[test]
    fn pages_are_locked_and_left_out_of_core_dumps() {
        /// The capability that exempts `mlock` from `RLIMIT_MEMLOCK` (`linux/capability.h`).
        const CAP_IPC_LOCK: u32 = 14;
        // a field of `/proc/self/status`, such as `VmLck` or `CapEff`
        let status_field = |name: &str| {
            let status = std::fs::read_to_string("/proc/self/status").expect("read status");
            status
                .lines()
                .find_map(|line| {
                    Some(line.strip_prefix(name)?.strip_prefix(':')?.trim().to_owned())
                })
                .unwrap_or_else(|| panic!("/proc/self/status has a {name} line"))
        };
        let caps = u64::from_str_radix(&status_field("CapEff"), 16).expect("CapEff is hex");
        let locked_kib: u64 = status_field("VmLck")
            .strip_suffix(" kB")
            .and_then(|kib| kib.parse().ok())
            .expect("VmLck is in kB");
        let mut limit = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
        // SAFETY: `getrlimit` writes only to `limit`.
        assert_eq!(unsafe { libc::getrlimit(libc::RLIMIT_MEMLOCK, &mut limit) }, 0);
        let room = limit.rlim_cur.saturating_sub(locked_kib * 1024);
        let process_per_test =
            std::env::var("NEXTEST_EXECUTION_MODE").as_deref() == Ok("process-per-test");

        let locked = LockedBox::new([7_u8; 32]);
        let pages = locked.pages().unwrap();

        // The kernel may merge the pages with a neighbouring mapping that has the same flags, so
        // look for the mapping that contains them rather than one that matches them exactly.
        let contains_pages = |line: &str| {
            let Some((range, _)) = line.split_once(' ') else { return false };
            let Some((start, end)) = range.split_once('-') else { return false };
            match (usize::from_str_radix(start, 16), usize::from_str_radix(end, 16)) {
                (Ok(start), Ok(end)) => start <= pages.start && pages.end <= end,
                _ => false,
            }
        };
        let smaps = std::fs::read_to_string("/proc/self/smaps").expect("read smaps");
        let flags = smaps
            .lines()
            .skip_while(|line| !contains_pages(line))
            .find(|line| line.starts_with("VmFlags:"))
            .expect("the pages are listed in smaps with a VmFlags line")
            .split_whitespace()
            .collect::<Vec<_>>();
        assert!(flags.contains(&"dd"), "left out of core dumps: {flags:?}");

        let needed = if process_per_test { pages.len() as u64 } else { 1 << 20 };
        let must_lock = caps & (1 << CAP_IPC_LOCK) != 0
            || limit.rlim_cur == libc::RLIM_INFINITY
            || room >= needed;
        if must_lock {
            assert!(flags.contains(&"lo"), "locked: {flags:?}");
        }
    }
}
