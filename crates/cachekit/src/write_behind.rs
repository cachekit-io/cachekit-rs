//! Write-behind for `#[cachekit(write_behind = true)]`: a cold miss returns
//! once its value is in L1, and one spawned task sends the L2 write, then the
//! distributed unlock.
//!
//! The task holds the key's [`MutationGuard`] until the write settles, so a
//! later `set`, `delete` or L2 read of that key through this client or a clone
//! waits for the write and runs after it. It holds no in-process flight:
//! same-key local followers read the value from L1 at once.
//!
//! That lock is why the write goes behind only on a `multi_thread` runtime,
//! whose workers drive it after the call returns. A `current_thread` runtime
//! may never be driven again, and the key's next `delete` would then wait
//! forever; there the write stays on the caller's path.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use tokio::runtime::{Handle, RuntimeFlavor};

use crate::client::CacheKit;
use crate::error::{BackendError, CachekitError};
use crate::flight::{MutationGuard, MutationMap, SingleFlight};

/// Most writes one client and its clones keep pending (cachekit-py's bound).
const MAX_PENDING: usize = 64;

/// Most payload bytes those writes hold (cachekit-py's bound).
const MAX_PENDING_BYTES: usize = 16 * 1024 * 1024;

/// A client's pending writes, `(count, bytes)`. Lives in the [`MutationMap`]
/// its clones share, so a client that never opts in pays no allocation and no
/// field for it. A write that does not fit never waits for room: it goes out on
/// the caller's path.
#[derive(Default)]
pub(crate) struct PendingWrites(Mutex<(usize, usize)>);

impl PendingWrites {
    fn totals(&self) -> MutexGuard<'_, (usize, usize)> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Whether `runtime` runs its tasks with nobody blocking on it.
fn driven_after_return(runtime: &Handle) -> bool {
    #[cfg(test)]
    if ASSUME_DRIVEN.get() {
        return true;
    }
    runtime.runtime_flavor() == RuntimeFlavor::MultiThread
}

#[cfg(test)]
thread_local! {
    /// Set by a test that keeps driving its own current_thread runtime: tokio's
    /// paused clock has no other kind.
    pub(crate) static ASSUME_DRIVEN: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// A write's place among the [`PendingWrites`], given back on drop, and the
/// runtime to send it on.
pub(crate) struct Slot {
    map: Arc<MutationMap>,
    len: usize,
    runtime: Handle,
}

impl Slot {
    /// Room for a write of `len` bytes, or `None` when either bound is reached
    /// or no runtime is sure to drive the write after the caller returns.
    pub(crate) fn reserve(map: &Arc<MutationMap>, len: usize) -> Option<Self> {
        let runtime = Handle::try_current().ok()?;
        if !driven_after_return(&runtime) {
            return None;
        }
        let mut totals = map.writes.totals();
        let bytes = totals.1.checked_add(len)?;
        if totals.0 >= MAX_PENDING || bytes > MAX_PENDING_BYTES {
            return None;
        }
        *totals = (totals.0 + 1, bytes);
        Some(Self {
            map: Arc::clone(map),
            len,
            runtime,
        })
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        let mut totals = self.map.writes.totals();
        totals.0 -= 1;
        totals.1 -= self.len;
    }
}

/// A fill that is in L1 and not yet known to be in L2. Dropped unlanded (the
/// write failed or panicked, or its runtime shut down), it removes the L1
/// entry, which L2 may not hold. That needs no version check: every newer set
/// or delete of the key waits for `_mutation`, which drops after the removal.
struct Unlanded {
    client: CacheKit,
    full_key: String,
    /// Why the fill is not in L2; `None` once it is.
    unlanded: Option<CachekitError>,
    _mutation: MutationGuard,
    _slot: Slot,
}

impl Drop for Unlanded {
    fn drop(&mut self) {
        if let Some(err) = &self.unlanded {
            self.client.l1_delete(&self.full_key);
            crate::metrics::__trace_store_error(&self.full_key, err);
        }
    }
}

/// Spawn the L2 write of a fill already in L1, and the flight's unlock after
/// it. Frees the in-process flight before it returns.
pub(crate) fn spawn(
    client: &CacheKit,
    full_key: String,
    bytes: Bytes,
    ttl: Duration,
    mutation: MutationGuard,
    slot: Slot,
    flight: SingleFlight,
) {
    let runtime = slot.runtime.clone();
    let unlock = flight.detach(Some(mutation.snapshot().0));
    let mut fill = Unlanded {
        client: client.clone(),
        full_key,
        // Stands if the task is dropped before the write settles.
        unlanded: Some(BackendError::transient("background write cancelled").into()),
        _mutation: mutation,
        _slot: slot,
    };
    let task = async move {
        fill.unlanded = fill
            .client
            .send_fill(&fill.full_key, bytes, ttl)
            .await
            .err();
        // The next same-key operation need not wait for the unlock.
        drop(fill);
        if let Some(unlock) = unlock {
            unlock.send().await;
        }
    };
    // Keep the caller's span, so a failed write traces under it.
    #[cfg(feature = "tracing")]
    let task = tracing::Instrument::instrument(task, tracing::Span::current());
    drop(runtime.spawn(task));
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::{MutationMap, Slot, MAX_PENDING, MAX_PENDING_BYTES};

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn pending_writes_are_bounded_by_count_and_by_bytes() {
        let map = Arc::<MutationMap>::default();
        let mut slots: Vec<_> = (0..MAX_PENDING)
            .map_while(|_| Slot::reserve(&map, 1))
            .collect();
        assert_eq!(slots.len(), MAX_PENDING);
        assert!(Slot::reserve(&map, 1).is_none());
        slots.pop();
        assert!(Slot::reserve(&map, 1).is_some(), "a dropped slot frees up");
        drop(slots);

        let big = Slot::reserve(&map, MAX_PENDING_BYTES - 1).unwrap();
        assert!(Slot::reserve(&map, 2).is_none());
        assert!(Slot::reserve(&map, 1).is_some());
        drop(big);
        assert!(Slot::reserve(&map, MAX_PENDING_BYTES + 1).is_none());
        assert!(Slot::reserve(&map, MAX_PENDING_BYTES).is_some());
        assert_eq!(*map.writes.totals(), (0, 0));
    }

    #[test]
    fn no_runtime_reserves_nothing() {
        assert!(Slot::reserve(&Arc::default(), 1).is_none());
    }

    #[tokio::test]
    async fn a_current_thread_runtime_reserves_nothing() {
        assert!(Slot::reserve(&Arc::default(), 1).is_none());
    }
}
