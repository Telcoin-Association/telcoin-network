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

    /// Drop the value and clear its pages, returning their bytes as they are just before the
    /// pages are unmapped. Runs the same steps as [`Drop`], so a test can check them.
    ///
    /// # Panics
    ///
    /// If the value is on the heap, since its memory cannot be read once it is dropped.
    #[cfg(all(test, unix))]
    pub(crate) fn into_cleared_bytes(self) -> Vec<u8> {
        let Storage::Mapped { value, len } = self.storage else {
            panic!("the value is on the heap, not on pages of its own");
        };
        std::mem::forget(self);
        // SAFETY: `value` is the live value on `len` bytes of pages this box owned, and `forget`
        // above means nothing else drops it or unmaps them.
        unsafe {
            clear(value, len);
            let bytes = std::slice::from_raw_parts(value.as_ptr().cast::<u8>(), len).to_vec();
            unmap(value.cast(), len);
            bytes
        }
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
            unsafe {
                clear(value, len);
                unmap(value.cast(), len);
            }
        }
    }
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
/// Node startup reads the BLS key before tracing is set up, so the warning also goes to stderr,
/// as the key loader's other warnings do.
#[cfg(unix)]
fn warn_once(warned: &AtomicBool, message: &str) {
    if warned.swap(true, Ordering::Relaxed) {
        tracing::debug!(target: "tn::config", "{message}");
    } else {
        tracing::warn!(target: "tn::config", "{message}");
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

    /// Dropping the box drops the value exactly as `into_cleared_bytes` does.
    #[test]
    fn dropping_the_box_drops_the_value() {
        let dropped = Arc::new(AtomicBool::new(false));
        drop(LockedBox::new(DropFlag { dropped: dropped.clone(), bytes: [1; 64] }));
        assert!(dropped.load(Ordering::Relaxed));
    }

    /// Each value gets pages of its own, so locking one never covers another's data.
    #[test]
    fn values_do_not_share_pages() {
        let first = LockedBox::new([1_u8; 16]);
        let second = LockedBox::new([2_u8; 16]);
        let (first, second) = (first.pages().unwrap(), second.pages().unwrap());
        assert!(first.end <= second.start || second.end <= first.start);
    }

    /// On Linux the kernel reports the pages as locked (`lo`) and left out of core dumps (`dd`)
    /// in `/proc/self/smaps`. Locking is checked only when `RLIMIT_MEMLOCK` leaves room for it.
    #[cfg(target_os = "linux")]
    #[test]
    fn pages_are_locked_and_left_out_of_core_dumps() {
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

        let mut limit = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
        // SAFETY: `getrlimit` writes only to `limit`.
        assert_eq!(unsafe { libc::getrlimit(libc::RLIMIT_MEMLOCK, &mut limit) }, 0);
        if limit.rlim_cur == libc::RLIM_INFINITY || limit.rlim_cur >= 1 << 20 {
            assert!(flags.contains(&"lo"), "locked: {flags:?}");
        }
    }
}
