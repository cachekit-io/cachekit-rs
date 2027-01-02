//! Write-behind for `#[cachekit(write_behind = true)]`: a cold miss returns
//! once its value is in L1, and one spawned task sends the L2 write, then the
//! distributed unlock.
//!
//! The task holds the key's [`MutationGuard`] until the write settles, so a
//! later `set`, `delete` or L2 read of that key through this client or a clone
//! waits for the write and runs after it. It holds no in-process flight:
//! same-key local followers read the value from L1 at once.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::runtime::Handle;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::client::CacheKit;
use crate::flight::{MutationGuard, SingleFlight};

/// Most writes one client and its clones keep pending (cachekit-py's bound).
const MAX_PENDING: usize = 64;

/// Most payload bytes those writes hold (cachekit-py's bound).
const MAX_PENDING_BYTES: usize = 16 * 1024 * 1024;

/// The bound on a client's pending writes, shared by its clones. A write that
/// does not fit never waits for room: it goes out on the caller's path.
#[derive(Clone)]
pub(crate) struct WriteQueue {
    entries: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
}

impl Default for WriteQueue {
    fn default() -> Self {
        Self {
            entries: Arc::new(Semaphore::new(MAX_PENDING)),
            bytes: Arc::new(Semaphore::new(MAX_PENDING_BYTES)),
        }
    }
}

impl WriteQueue {
    /// Room for a write of `len` bytes and the runtime to send it on, or
    /// `None` when the queue is full or there is no tokio runtime.
    pub(crate) fn reserve(&self, len: usize) -> Option<Slot> {
        let runtime = Handle::try_current().ok()?;
        let len = u32::try_from(len).ok()?;
        Some(Slot {
            runtime,
            _entry: Arc::clone(&self.entries).try_acquire_owned().ok()?,
            _bytes: Arc::clone(&self.bytes).try_acquire_many_owned(len).ok()?,
        })
    }
}

/// A reserved place in the [`WriteQueue`], given back on drop.
pub(crate) struct Slot {
    runtime: Handle,
    _entry: OwnedSemaphorePermit,
    _bytes: OwnedSemaphorePermit,
}

/// A fill that is in L1 and not yet known to be in L2. Dropped unlanded (the
/// write failed or panicked, or its runtime shut down), it removes the L1
/// entry, which L2 may not hold. That needs no version check: every newer set
/// or delete of the key waits for `_mutation`, which drops after the removal.
struct Unlanded {
    client: CacheKit,
    full_key: String,
    landed: bool,
    _mutation: MutationGuard,
    _slot: (OwnedSemaphorePermit, OwnedSemaphorePermit),
}

impl Drop for Unlanded {
    fn drop(&mut self) {
        if !self.landed {
            self.client.l1_delete(&self.full_key);
        }
    }
}

/// Spawn the L2 write of a fill already in L1, and the flight's unlock after
/// it. Frees the in-process flight before it returns.
pub(crate) fn spawn(
    client: &CacheKit,
    full_key: String,
    (bytes, l1_bytes): (Bytes, Option<Bytes>),
    ttl: Duration,
    mutation: MutationGuard,
    slot: Slot,
    flight: SingleFlight,
) {
    let unlock = flight.detach(Some(mutation.snapshot().0));
    let mut fill = Unlanded {
        client: client.clone(),
        full_key,
        landed: false,
        _mutation: mutation,
        _slot: (slot._entry, slot._bytes),
    };
    let task = async move {
        match fill
            .client
            .send_fill(&fill.full_key, bytes, l1_bytes, ttl)
            .await
        {
            Ok(()) => fill.landed = true,
            Err(err) => crate::metrics::__trace_store_error(&fill.full_key, &err),
        }
        // The next same-key operation need not wait for the unlock.
        drop(fill);
        if let Some(unlock) = unlock {
            unlock.send().await;
        }
    };
    // Keep the caller's span, so a failed write traces under it.
    #[cfg(feature = "tracing")]
    let task = tracing::Instrument::instrument(task, tracing::Span::current());
    drop(slot.runtime.spawn(task));
}

#[cfg(test)]
mod tests {
    use super::{WriteQueue, MAX_PENDING, MAX_PENDING_BYTES};

    #[tokio::test]
    async fn the_queue_is_bounded_by_entries_and_by_bytes() {
        let queue = WriteQueue::default();
        let mut slots: Vec<_> = (0..MAX_PENDING).map_while(|_| queue.reserve(1)).collect();
        assert_eq!(slots.len(), MAX_PENDING);
        assert!(queue.clone().reserve(1).is_none(), "clones share the bound");
        slots.pop();
        assert!(queue.reserve(1).is_some(), "a dropped slot frees its place");
        drop(slots);

        let big = queue.reserve(MAX_PENDING_BYTES - 1).unwrap();
        assert!(queue.reserve(2).is_none());
        assert!(queue.reserve(1).is_some());
        drop(big);
        assert!(queue.reserve(MAX_PENDING_BYTES + 1).is_none());
        assert!(queue.reserve(MAX_PENDING_BYTES).is_some());
    }

    #[test]
    fn no_runtime_reserves_nothing() {
        assert!(WriteQueue::default().reserve(1).is_none());
    }
}
