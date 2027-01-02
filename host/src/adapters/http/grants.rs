use std::os::fd::{AsRawFd, OwnedFd};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering, fence};

use crate::TaskKey;

/// The words the Manager writes for this Host and this Host only reads, mapped to read. Word 0
/// is the ban; each further one names the task that takes a Pod's requests, by its
/// `CreateSequence`, or holds 0.
#[derive(Clone, Copy)]
pub(crate) struct Grants(&'static [AtomicU64]);

impl Grants {
    /// Maps the table of the descriptor, for the life of the process. The descriptor itself
    /// may be closed after.
    pub(crate) fn map(fd: &OwnedFd) -> Option<Self> {
        // SAFETY: F_GET_SEALS only reads of a descriptor we hold.
        let seals = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GET_SEALS) };
        // A table that could shrink would fault a read.
        if seals < 0 || seals & libc::F_SEAL_SHRINK == 0 {
            return None;
        }
        // SAFETY: a zeroed stat is valid, and writable for the call.
        let mut status: libc::stat = unsafe { std::mem::zeroed() };
        // SAFETY: as above.
        if unsafe { libc::fstat(fd.as_raw_fd(), &mut status) } != 0 {
            return None;
        }
        let size = usize::try_from(status.st_size).ok()?;
        if size < size_of::<u64>() || size % size_of::<u64>() != 0 {
            return None;
        }
        // SAFETY: a new mapping, at an address the kernel chooses, of a descriptor we hold.
        let mapped = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                size,
                libc::PROT_READ,
                libc::MAP_SHARED,
                fd.as_raw_fd(),
                0,
            )
        };
        if mapped == libc::MAP_FAILED {
            return None;
        }
        // SAFETY: the mapping is `size` readable bytes, aligned to a page, never unmapped, and
        // the sealed size cannot shrink under it, so the slice lives for the process. The pages
        // are read-only here. The documentation of `std::sync::atomic` ("Atomic accesses to
        // read-only memory", Rust 1.100) says that atomic accesses on read-only memory are in
        // general undefined behavior, and excepts loads with `Ordering::Relaxed` of at most 8
        // bytes on x86_64 and aarch64; an acquire is that load followed by an acquire fence.
        // Nothing else is ever done with these atomics: the slice is private to `Grants`, whose
        // one access is such a load. `AtomicU64::from_ptr` is not used, as it asks for a
        // pointer that is valid for writes too. The other writer is the Manager, in its own
        // process, with atomic stores of the same 8 bytes.
        let words = unsafe {
            std::slice::from_raw_parts(mapped.cast::<AtomicU64>(), size / size_of::<u64>())
        };
        Some(Self(words))
    }

    fn load(&self, index: usize) -> u64 {
        let value = self
            .0
            .get(index)
            .map_or(0, |word| word.load(Ordering::Relaxed));
        fence(Ordering::Acquire);
        value
    }
}

/// What one Pod's requests are admitted by: its word, and whose tasks the word's numbers are.
pub(crate) struct Grant {
    pub(crate) grants: Grants,
    pub(crate) slot: u32,
    pub(crate) boot_id: String,
    pub(crate) owner_session: String,
    /// The Pod's sandbox, for the records.
    pub(crate) sandbox: Arc<str>,
}

impl Grant {
    /// The `CreateSequence` the word names, when it names one and nothing is banned. The word
    /// is read before the ban: one written after a ban is read with the ban in place.
    pub(crate) fn named(&self) -> Option<u64> {
        let named = self.grants.load(self.slot as usize);
        let banned = self.grants.load(0);
        (self.slot != 0 && named != 0 && banned == 0).then_some(named)
    }

    /// Whether the key is that of the owner's task of the number. An owner never gives a number
    /// to two tasks.
    pub(crate) fn is(&self, key: &TaskKey, sequence: u64) -> bool {
        let generation = &key.generation;
        // The owners of a shared Host give the same numbers, under the same BootID: the
        // OwnerSession is what tells their tasks apart.
        runv8_execution::isolate::matches_generation(
            generation.create_sequence,
            &generation.owner_session,
            &generation.boot_id,
            sequence,
            &self.owner_session,
            &self.boot_id,
        )
    }
}
