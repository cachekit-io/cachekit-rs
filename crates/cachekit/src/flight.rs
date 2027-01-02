//! Cold-miss single-flight: dedup concurrent fills of the same key.
//!
//! Under metered-misses pricing a stampede is literally billable — N tasks
//! missing the same key at once means N backend misses and N executions of
//! the wrapped function. [`CacheKit::single_flight`](crate::CacheKit::single_flight)
//! collapses that to one:
//!
//! - **In-process** (always available): a per-key async mutex. The first
//!   task through becomes the *leader* and computes; concurrent tasks queue
//!   behind it and re-check the cache once the leader finishes.
//! - **Cross-process** (`reliability` feature, native, backend implements
//!   `LockableBackend` — CachekitIO and Redis do): the leader additionally
//!   takes a distributed fill lock. If another process already holds it,
//!   this process polls the cache for the other side's fill instead of
//!   recomputing, and computes anyway once the lock timeout, measured from
//!   its own lock attempt, has passed: by then the other side's lock has
//!   expired (fail-open — a stampede beats unavailability).
//!
//! Once a leader's fill is stored, the `#[cachekit]` macro sends its unlock
//! from a task spawned on the ambient tokio runtime and returns without
//! waiting for it. That needs `l1` and a tokio runtime, and never happens
//! under `unsync`; there, and whenever the fill was not stored, the caller
//! awaits the unlock. If the backend has not answered the spawned unlock by
//! the next lock attempt on that key from this client or its clones (still
//! in flight, or its runtime idle or dropped), that attempt sends the unlock
//! itself first, so a re-miss does not contest its own lock unless that
//! unlock fails too. If the runtime is dropped or left idle right after the
//! call, the unlock waits for that next attempt, and until then the lease
//! stays held server-side for up to its 5 s timeout: another process that
//! misses the key inside that window polls for it, as it would behind any
//! slow leader.
//!
//! The `#[cachekit]` macro wires this in automatically around its miss path.
//! Its stale-while-revalidate refresh takes the same locks but never waits
//! for another worker's fill: if another worker holds either one, or the lock
//! call fails, the refresh stands down without polling or re-reading the
//! cache, and the stale copy keeps being served. A cold miss queued behind a
//! holder that found the distributed lock contested and let go without a
//! fill (a refresh that stood down, a cancelled or failed poll) contests that
//! lock itself before computing, since another process may be filling.
//!
//! With `#[cachekit(distributed_lock = false)]` a function's cold miss keeps
//! only the in-process lock: it sends no lock or unlock request, and a miss
//! queued behind another holder never contests the lease. Its
//! stale-while-revalidate refresh still takes both locks.
//!
//! With `#[cachekit(write_behind = true)]`, on a `multi_thread` tokio runtime
//! and with an L1 that holds the value, a cold miss returns once its value is
//! in L1, and one spawned task sends the backend write, then the unlock. The
//! task holds the distributed lock until the write settles, so another process
//! polling for the fill still finds it before the lock frees; a failed write
//! unlocks too. The in-process lock frees at return, so local followers read
//! L1 without waiting for the write.
//!
//! Manual usage follows the same shape:
//!
//! ```no_run
//! # async fn example(cache: &cachekit::CacheKit) -> Result<(), cachekit::CachekitError> {
//! if let Some(_v) = cache.get::<String>("expensive").await? {
//!     return Ok(());
//! }
//! let mut flight = cache.single_flight("expensive").await;
//! while flight.wait_for_fill().await {
//!     if let Some(_v) = cache.get::<String>("expensive").await? {
//!         flight.release().await; // another worker filled it
//!         return Ok(());
//!     }
//! }
//! let value = "computed".to_owned(); // expensive work — runs once
//! cache.set("expensive", &value).await?;
//! flight.release().await;
//! # Ok(())
//! # }
//! ```

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError, Weak};

#[cfg(all(
    feature = "reliability",
    feature = "l1",
    not(feature = "unsync"),
    not(target_arch = "wasm32")
))]
use std::sync::atomic::AtomicBool;
#[cfg(all(feature = "l1", not(feature = "unsync"), not(target_arch = "wasm32")))]
use std::sync::atomic::{AtomicU64, Ordering};

use crate::client::SharedBackend;

/// Above this many live entries, dead map slots are swept opportunistically.
const SWEEP_THRESHOLD: usize = 128;

/// How long a distributed fill lock is held server-side before auto-expiry.
///
/// Also the cross-process suppression ceiling: a fill that runs longer than
/// this loses its lock mid-compute and another process may recompute
/// concurrently (fail-open by design — release is owner-checked, so an
/// expired lock is never wrongfully deleted). Workloads whose fills
/// routinely approach 5 s keep in-process dedup but should not rely on
/// cross-process suppression.
/// ponytail: fixed TTL, no heartbeat — add lock renewal if slow fills matter.
#[cfg(all(feature = "reliability", not(target_arch = "wasm32")))]
const FILL_LOCK_TIMEOUT_MS: u64 = 5_000;

/// Poll cadence while waiting for another process's fill.
#[cfg(all(feature = "reliability", not(target_arch = "wasm32")))]
const FILL_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(100);

// ── FlightMap ────────────────────────────────────────────────────────────────

/// Per-key async mutexes for in-process fill dedup. Weak entries let finished
/// flights drop their state without an explicit removal protocol.
///
/// Each mutex guards a stand-down note: `true` when the last holder held no
/// lease that kept other processes out: it found the lock contested, or led
/// with `distributed_lock = false`. A contested holder may have filled
/// nothing (a refresh stands down; a cold miss polls and may be cancelled or
/// fail), and a queued cold miss whose re-check misses must contest that lock
/// before computing. A holder that leads clears the note: on acquire, or when
/// its own lease contest makes it a leader. A leader that never asked for the
/// lease (`#[cachekit(distributed_lock = false)]`) sets it instead: it cannot
/// vouch that no other process holds the lease. So does a cold miss whose
/// combined read and lock ([`ColdLead`]) frees the flight without a lock
/// attempt: on a hit, or on a call that was refused or never sent. (A leader
/// whose lock call failed, or whose backend cannot lock, clears it like any
/// leader, so an outage does not make every queued follower send a lock
/// call.) A follower leaves it as it found it, whether it finds a fill, errors
/// out or is dropped, so the next follower still sees it. A stale `true`
/// costs at most one lock call, by a follower that was about to compute
/// anyway.
#[derive(Default)]
pub(crate) struct FlightMap {
    entries: Mutex<Entries>,
}

#[derive(Default)]
struct Entries {
    slots: HashMap<String, Slot>,
    /// Sweep dead slots once the map grows past this: twice what the last
    /// sweep left, so a large live set does not make every miss O(n).
    sweep_above: usize,
    /// When the last sweep ran. A sweep during a cold-key burst counts the
    /// burst's flights as survivors, so the doubling alone would keep their
    /// dead slots until the map doubles again; a sweep older than one lease
    /// timeout, when every pin it saw has expired, is redone on the next miss.
    #[cfg(all(feature = "reliability", not(target_arch = "wasm32")))]
    swept_at: Option<tokio::time::Instant>,
}

impl Entries {
    fn sweep_due(&self) -> bool {
        let len = self.slots.len();
        if len <= SWEEP_THRESHOLD {
            return false;
        }
        #[cfg(all(feature = "reliability", not(target_arch = "wasm32")))]
        if self
            .swept_at
            .is_none_or(|at| at.elapsed() >= std::time::Duration::from_millis(FILL_LOCK_TIMEOUT_MS))
        {
            return true;
        }
        len > self.sweep_above
    }

    fn sweep(&mut self) {
        self.slots.retain(|_, slot| {
            #[cfg(all(
                feature = "reliability",
                feature = "l1",
                not(feature = "unsync"),
                not(target_arch = "wasm32")
            ))]
            slot.expire_pin();
            slot.entry.strong_count() > 0
        });
        self.sweep_above = 2 * self.slots.len();
        #[cfg(all(feature = "reliability", not(target_arch = "wasm32")))]
        {
            self.swept_at = Some(tokio::time::Instant::now());
        }
    }
}

struct Slot {
    entry: Weak<tokio::sync::Mutex<KeyState>>,
    /// Keeps the entry, and with it a pending unlock, alive after a leader
    /// detached its unlock, so a re-miss finds the unlock even when its task
    /// was cancelled with its runtime: until the backend answers the unlock
    /// or, failing that, at least one lease timeout. An expired pin goes at
    /// the next sweep.
    #[cfg(all(
        feature = "reliability",
        feature = "l1",
        not(feature = "unsync"),
        not(target_arch = "wasm32")
    ))]
    pin: Option<Pin>,
}

#[cfg(all(
    feature = "reliability",
    feature = "l1",
    not(feature = "unsync"),
    not(target_arch = "wasm32")
))]
struct Pin {
    until: tokio::time::Instant,
    /// The pending unlock this pin is for (see [`PendingRelease::answered`]).
    answered: Arc<AtomicBool>,
    _entry: Arc<tokio::sync::Mutex<KeyState>>,
}

#[cfg(all(
    feature = "reliability",
    feature = "l1",
    not(feature = "unsync"),
    not(target_arch = "wasm32")
))]
impl Slot {
    fn expire_pin(&mut self) {
        if self
            .pin
            .as_ref()
            .is_some_and(|pin| pin.until <= tokio::time::Instant::now())
        {
            self.pin = None;
        }
    }
}

/// What the per-key mutex in [`FlightMap`] guards.
#[derive(Default)]
struct KeyState {
    /// The stand-down note (see [`FlightMap`]).
    stand_down: bool,
    /// An unlock spawned by a leader that stored its fill and returned
    /// without waiting for it ([`SingleFlight::__release_detached`]).
    // `l1` stands in for tokio's `rt` feature (spawn), which `reliability`
    // alone does not enable.
    #[cfg(all(
        feature = "reliability",
        feature = "l1",
        not(feature = "unsync"),
        not(target_arch = "wasm32")
    ))]
    pending_release: Option<PendingRelease>,
}

/// A detached unlock. Holds no handle to its task: that would keep the
/// task's runtime (and its file descriptors) alive after the runtime is
/// dropped.
#[cfg(all(
    feature = "reliability",
    feature = "l1",
    not(feature = "unsync"),
    not(target_arch = "wasm32")
))]
struct PendingRelease {
    lock_id: String,
    /// Set once the backend answered the unlock (released, or already gone).
    answered: Arc<AtomicBool>,
    /// The key's mutation state, when the unlock follows a write-behind fill:
    /// held until that fill's L2 write settles.
    write: Option<Arc<MutationState>>,
}

#[cfg(all(
    feature = "reliability",
    feature = "l1",
    not(feature = "unsync"),
    not(target_arch = "wasm32")
))]
impl PendingRelease {
    /// Make sure the unlock has reached the backend before this client
    /// contests the key again: a re-miss would otherwise find its own lease
    /// held and poll an empty cache until the lock timeout. Never waits on
    /// the spawned task, whose runtime may be idle or gone: an unanswered
    /// unlock is sent again from here. `LockableBackend::release_lock` is
    /// owner-checked, so a duplicate, or the task's late original, is
    /// harmless. If this unlock fails too, the re-miss polls like any
    /// contested follower, for at most one lock timeout.
    ///
    /// An unlock that follows a write-behind fill does wait, for that fill's
    /// write: freeing the lease first would let another process miss and
    /// compute. The caller's read of the key waits for the same write anyway.
    async fn settle(&self, backend: &SharedBackend, full_key: &str) {
        if let Some(write) = &self.write {
            drop(write.lock.lock().await);
        }
        if !self.answered.load(Ordering::Acquire) {
            release_lock(backend, full_key, &self.lock_id).await;
        }
    }
}

impl FlightMap {
    fn handle(&self, key: &str) -> Arc<tokio::sync::Mutex<KeyState>> {
        let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        // ponytail: O(n) sweep, amortised by doubling and at most one per
        // lease timeout otherwise; a doubly-indexed structure is not worth it
        // until someone caches millions of distinct cold keys.
        if entries.sweep_due() {
            entries.sweep();
        }
        if let Some(existing) = entries.slots.get(key).and_then(|slot| slot.entry.upgrade()) {
            return existing;
        }
        let fresh = Arc::new(tokio::sync::Mutex::new(KeyState::default()));
        entries.slots.insert(
            key.to_owned(),
            Slot {
                entry: Arc::downgrade(&fresh),
                #[cfg(all(
                    feature = "reliability",
                    feature = "l1",
                    not(feature = "unsync"),
                    not(target_arch = "wasm32")
                ))]
                pin: None,
            },
        );
        fresh
    }

    /// Pin `entry` (the entry for `key`) for one lease timeout, on behalf of
    /// the pending unlock flagged by `answered`.
    #[cfg(all(
        feature = "reliability",
        feature = "l1",
        not(feature = "unsync"),
        not(target_arch = "wasm32")
    ))]
    fn pin(&self, key: &str, entry: Arc<tokio::sync::Mutex<KeyState>>, answered: Arc<AtomicBool>) {
        let until =
            tokio::time::Instant::now() + std::time::Duration::from_millis(FILL_LOCK_TIMEOUT_MS);
        let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(slot) = entries.slots.get_mut(key) {
            slot.pin = Some(Pin {
                until,
                answered,
                _entry: entry,
            });
        }
    }

    /// Drop `key`'s pin if it is still the one for the unlock flagged by
    /// `answered`: a later leader's pin for the same key stays.
    #[cfg(all(
        feature = "reliability",
        feature = "l1",
        not(feature = "unsync"),
        not(target_arch = "wasm32")
    ))]
    fn unpin(&self, key: &str, answered: &Arc<AtomicBool>) {
        let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(slot) = entries.slots.get_mut(key) {
            if slot
                .pin
                .as_ref()
                .is_some_and(|pin| Arc::ptr_eq(&pin.answered, answered))
            {
                slot.pin = None;
            }
        }
    }
}

// ── SWR mutation ordering ────────────────────────────────────────────────────

/// State shared by a stale-read token and same-key mutations while that token
/// is alive. The weak map can discard idle keys without losing correctness:
/// an outstanding token itself keeps this state alive.
#[cfg(all(feature = "l1", not(feature = "unsync"), not(target_arch = "wasm32")))]
pub(crate) struct MutationState {
    lock: Arc<tokio::sync::Mutex<()>>,
    version: AtomicU64,
}

#[cfg(all(feature = "l1", not(feature = "unsync"), not(target_arch = "wasm32")))]
impl MutationState {
    fn new() -> Self {
        Self {
            lock: Arc::new(tokio::sync::Mutex::new(())),
            version: AtomicU64::new(0),
        }
    }

    pub(crate) fn version(&self) -> u64 {
        self.version.load(Ordering::Acquire)
    }
}

/// Per-key mutation versions for conditional SWR commits. Cloned clients
/// share this map. Each entry is weak so unrelated keys do not accumulate.
#[cfg(all(feature = "l1", not(feature = "unsync"), not(target_arch = "wasm32")))]
#[derive(Default)]
pub(crate) struct MutationMap {
    entries: Mutex<MutationEntries>,
    /// The write-behind fills in flight across the clients sharing this map.
    pub(crate) writes: crate::write_behind::PendingWrites,
}

#[cfg(all(feature = "l1", not(feature = "unsync"), not(target_arch = "wasm32")))]
#[derive(Default)]
struct MutationEntries {
    states: HashMap<String, Weak<MutationState>>,
    /// Sweep dead states once the map grows past this: twice what the last
    /// sweep left, as in [`FlightMap`], so many keys mid-mutation (each holds
    /// its state across a backend call) do not make every op O(n).
    sweep_above: usize,
}

#[cfg(all(feature = "l1", not(feature = "unsync"), not(target_arch = "wasm32")))]
impl MutationMap {
    pub(crate) fn state(&self, key: &str) -> Arc<MutationState> {
        let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        let MutationEntries {
            states,
            sweep_above,
        } = &mut *entries;
        if states.len() > SWEEP_THRESHOLD && states.len() > *sweep_above {
            states.retain(|_, weak| weak.strong_count() > 0);
            *sweep_above = 2 * states.len();
        }
        if let Some(existing) = states.get(key).and_then(Weak::upgrade) {
            return existing;
        }
        let fresh = Arc::new(MutationState::new());
        states.insert(key.to_owned(), Arc::downgrade(&fresh));
        fresh
    }

    pub(crate) async fn lock(&self, key: &str) -> MutationGuard {
        let state = self.state(key);
        let lock = Arc::clone(&state.lock).lock_owned().await;
        MutationGuard { state, _lock: lock }
    }
}

/// Holds same-key ordering across an L2 mutation and its L1 update.
#[cfg(all(feature = "l1", not(feature = "unsync"), not(target_arch = "wasm32")))]
pub(crate) struct MutationGuard {
    state: Arc<MutationState>,
    _lock: tokio::sync::OwnedMutexGuard<()>,
}

#[cfg(all(feature = "l1", not(feature = "unsync"), not(target_arch = "wasm32")))]
impl MutationGuard {
    pub(crate) fn snapshot(&self) -> (Arc<MutationState>, u64) {
        (Arc::clone(&self.state), self.state.version())
    }

    pub(crate) fn is_current(&self, state: &Arc<MutationState>, version: u64) -> bool {
        Arc::ptr_eq(&self.state, state) && self.state.version() == version
    }

    pub(crate) fn advance(&self) {
        self.state.version.fetch_add(1, Ordering::Release);
    }
}

// ── Detached unlock ──────────────────────────────────────────────────────────

/// A distributed unlock taken out of its flight by [`SingleFlight::detach`].
#[cfg(all(
    feature = "reliability",
    feature = "l1",
    not(feature = "unsync"),
    not(target_arch = "wasm32")
))]
pub(crate) struct Unlock {
    map: crate::client::SharedFlight,
    backend: SharedBackend,
    full_key: String,
    lock_id: String,
    answered: Arc<AtomicBool>,
}

#[cfg(all(
    feature = "reliability",
    feature = "l1",
    not(feature = "unsync"),
    not(target_arch = "wasm32")
))]
impl Unlock {
    pub(crate) async fn send(self) {
        if release_lock(&self.backend, &self.full_key, &self.lock_id).await {
            self.answered.store(true, Ordering::Release);
            self.map.unpin(&self.full_key, &self.answered);
        }
    }
}

/// Without `reliability` no flight holds a distributed lock.
#[cfg(all(
    feature = "l1",
    not(feature = "reliability"),
    not(feature = "unsync"),
    not(target_arch = "wasm32")
))]
pub(crate) enum Unlock {}

#[cfg(all(
    feature = "l1",
    not(feature = "reliability"),
    not(feature = "unsync"),
    not(target_arch = "wasm32")
))]
impl Unlock {
    pub(crate) async fn send(self) {
        match self {}
    }
}

// ── SingleFlight guard ───────────────────────────────────────────────────────

enum Role {
    /// First worker in: compute without re-checking (a re-check would be a
    /// second billable miss under metered-misses pricing).
    Leader,
    /// Queued behind a local holder that has since finished: re-check the
    /// cache once — a leader's fill is in L1 — then compute if it missed.
    /// `contest_lease` is the stand-down note this follower found if it takes
    /// the distributed lock (see [`FlightMap`]): another process may be
    /// filling, so a missed re-check contests the lease before computing.
    LocalFollower {
        rechecked: bool,
        #[cfg_attr(
            not(all(feature = "reliability", not(target_arch = "wasm32"))),
            allow(dead_code)
        )]
        contest_lease: bool,
    },
    /// Another *process* holds the distributed fill lock: poll the cache for
    /// its fill, then compute anyway at `deadline` (fail-open). The deadline
    /// is the lock timeout after this flight's own lock attempt, so the other
    /// process's lock, taken earlier, has expired by then.
    #[cfg(all(feature = "reliability", not(target_arch = "wasm32")))]
    RemoteContested { deadline: tokio::time::Instant },
}

/// Outcome of one distributed fill-lock attempt. The cold-miss and refresh
/// paths apply different policies to it.
#[cfg(all(feature = "reliability", not(target_arch = "wasm32")))]
enum LockAttempt {
    /// The lease was granted; carries its id.
    Granted(String),
    /// The backend has no distributed lock.
    Unlockable,
    /// Another process holds the lease, which has expired by `deadline`:
    /// one lock timeout after this attempt started.
    Contested { deadline: tokio::time::Instant },
    /// The lock call itself failed.
    Failed,
}

#[cfg(all(feature = "reliability", not(target_arch = "wasm32")))]
impl LockAttempt {
    /// Must be called with the key's in-process lock held (`state`).
    async fn run(state: &mut KeyState, backend: &SharedBackend, full_key: &str) -> Self {
        let Some(lockable) = backend.as_lockable() else {
            return Self::Unlockable;
        };
        settle_pending_release(state, backend, full_key).await;
        let deadline = Self::deadline();
        match lockable.acquire_lock(full_key, FILL_LOCK_TIMEOUT_MS).await {
            Ok(Some(lock_id)) => Self::Granted(lock_id),
            Ok(None) => Self::Contested { deadline },
            Err(err) => {
                crate::metrics::trace_lock_error(full_key, "lock", &err);
                Self::Failed
            }
        }
    }

    /// A contested attempt's deadline, for an attempt starting now.
    fn deadline() -> tokio::time::Instant {
        tokio::time::Instant::now() + std::time::Duration::from_millis(FILL_LOCK_TIMEOUT_MS)
    }

    /// Cold-miss policy: poll a contested lease; a lock-infrastructure error
    /// fails open to a plain leader — suppression is an optimisation, never
    /// an availability dependency.
    fn cold_role(self) -> (Role, Option<String>) {
        match self {
            Self::Granted(lock_id) => (Role::Leader, Some(lock_id)),
            Self::Unlockable | Self::Failed => (Role::Leader, None),
            Self::Contested { deadline } => (Role::RemoteContested { deadline }, None),
        }
    }
}

/// Guard for a single-flight fill, returned by
/// [`CacheKit::single_flight`](crate::CacheKit::single_flight).
///
/// Holds the per-key in-process lock for its whole lifetime, and the
/// distributed fill lock (if one was acquired) until [`Self::release`].
/// Dropping without `release` is safe: the in-process lock frees immediately
/// and a distributed lock expires server-side after its timeout.
pub struct SingleFlight {
    /// The per-key lock, guarding the key's [`KeyState`].
    local: tokio::sync::OwnedMutexGuard<KeyState>,
    /// The map `local` came from, to pin it while an unlock is pending.
    #[cfg(all(
        feature = "reliability",
        feature = "l1",
        not(feature = "unsync"),
        not(target_arch = "wasm32")
    ))]
    map: crate::client::SharedFlight,
    role: Role,
    #[cfg(all(feature = "reliability", not(target_arch = "wasm32")))]
    backend: SharedBackend,
    #[cfg(all(feature = "reliability", not(target_arch = "wasm32")))]
    full_key: String,
    /// Id of the distributed fill lock this flight holds, if any.
    #[cfg(all(feature = "reliability", not(target_arch = "wasm32")))]
    lock_id: Option<String>,
}

impl SingleFlight {
    /// `true` while another worker may still be filling this key — re-check
    /// the cache after every `true` before computing yourself:
    ///
    /// - Leader: immediately `false` (compute, don't re-read your own miss).
    /// - Queued behind a local holder: `true` once, for the re-check, then
    ///   `false`. If the holder found the distributed lock contested and let
    ///   go without a fill, a missed re-check first contests that lock and
    ///   then behaves as a leader or a contested flight.
    /// - Contested cross-process: sleeps one poll interval per call, `true`
    ///   until the lock timeout (5 s), measured from this flight's lock
    ///   attempt, has passed. A hung re-check is not cut short here;
    ///   `#[cachekit]` bounds its own.
    pub async fn wait_for_fill(&mut self) -> bool {
        #[cfg(all(feature = "reliability", not(target_arch = "wasm32")))]
        if let Role::LocalFollower {
            rechecked: true,
            contest_lease: true,
        } = self.role
        {
            (self.role, self.lock_id) =
                LockAttempt::run(&mut self.local, &self.backend, &self.full_key)
                    .await
                    .cold_role();
            self.note_role();
        }
        match &mut self.role {
            Role::Leader => false,
            Role::LocalFollower { rechecked, .. } => {
                let first = !*rechecked;
                *rechecked = true;
                first
            }
            #[cfg(all(feature = "reliability", not(target_arch = "wasm32")))]
            Role::RemoteContested { deadline } => {
                let deadline = *deadline;
                let now = tokio::time::Instant::now();
                if now >= deadline {
                    return false;
                }
                // The last sleep stops at the deadline, and no re-check
                // follows it: the other side's lock has expired by then.
                tokio::time::sleep(FILL_POLL_INTERVAL.min(deadline - now)).await;
                tokio::time::Instant::now() < deadline
            }
        }
    }

    /// Release the flight. Best-effort: frees the distributed fill lock (if
    /// held) so other processes stop waiting early. A failed release is
    /// traced (feature `tracing`) and otherwise ignored: the lock expires
    /// server-side regardless. Leaves the stand-down note as it is (see the
    /// `FlightMap` docs), since a caller may release after an error, with no fill.
    pub async fn release(self) {
        #[cfg(all(feature = "reliability", not(target_arch = "wasm32")))]
        if let Some(lock_id) = &self.lock_id {
            release_lock(&self.backend, &self.full_key, lock_id).await;
        }
    }

    /// Release after the fill was stored, without waiting for the unlock
    /// round trip. Macro plumbing for `#[cachekit]` — not public API.
    ///
    /// The unlock is spawned onto the ambient tokio runtime and the per-key
    /// lock frees at once, so the caller and its same-key local followers
    /// return one round trip sooner. Remote waiters poll the cache, not the
    /// lock, and the fill is already stored. Only call it after a stored
    /// fill: after an error or a failed store, a quick re-call would miss
    /// again, so [`Self::release`] keeps the unlock on the caller's path.
    /// Without `l1`, under `unsync` or off a tokio runtime this is
    /// [`Self::release`]. A later lock attempt on the key re-sends an unlock
    /// the backend has not answered (see [`PendingRelease::settle`]).
    #[doc(hidden)]
    pub async fn __release_detached(self) {
        #[cfg(all(
            feature = "reliability",
            feature = "l1",
            not(feature = "unsync"),
            not(target_arch = "wasm32")
        ))]
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            if let Some(unlock) = self.detach(None) {
                let unlock = unlock.send();
                // Keep the caller's span, so a failed unlock traces under it.
                #[cfg(feature = "tracing")]
                let unlock = tracing::Instrument::instrument(unlock, tracing::Span::current());
                drop(runtime.spawn(unlock));
            }
            return;
        }
        self.release().await;
    }

    /// Free the per-key lock now and hand the distributed unlock, if this
    /// flight holds that lock, to the caller to send. Until the backend answers
    /// it, a later lock attempt on the key re-sends it
    /// ([`PendingRelease::settle`]), but never before `write`, the key's
    /// mutation state, is free: a write-behind fill holds it until its L2
    /// write settles, and the unlock must follow that write.
    #[cfg(all(feature = "l1", not(feature = "unsync"), not(target_arch = "wasm32")))]
    #[cfg_attr(
        not(feature = "reliability"),
        allow(clippy::unused_self, clippy::needless_pass_by_value)
    )]
    pub(crate) fn detach(self, write: Option<Arc<MutationState>>) -> Option<Unlock> {
        #[cfg(feature = "reliability")]
        {
            let mut flight = self;
            let lock_id = flight.lock_id.take()?;
            let answered = Arc::new(AtomicBool::new(false));
            flight.map.pin(
                &flight.full_key,
                Arc::clone(tokio::sync::OwnedMutexGuard::mutex(&flight.local)),
                Arc::clone(&answered),
            );
            flight.local.pending_release = Some(PendingRelease {
                lock_id: lock_id.clone(),
                answered: Arc::clone(&answered),
                write,
            });
            Some(Unlock {
                map: flight.map,
                backend: flight.backend,
                full_key: flight.full_key,
                lock_id,
                answered,
            })
        }
        #[cfg(not(feature = "reliability"))]
        {
            let _ = write;
            None
        }
    }

    /// Run one poll re-check, cut off at a contested flight's deadline.
    /// `None` means the deadline passed first; treat it as a miss.
    /// Macro plumbing for `#[cachekit]` — not public API.
    #[doc(hidden)]
    pub async fn __bounded_poll<F: std::future::Future>(&self, read: F) -> Option<F::Output> {
        #[cfg(all(feature = "reliability", not(target_arch = "wasm32")))]
        if let Role::RemoteContested { deadline } = self.role {
            return tokio::time::timeout_at(deadline, read).await.ok();
        }
        Some(read.await)
    }

    /// Record this flight's role in the stand-down note (see [`FlightMap`]):
    /// a leader clears it, a contested flight sets it, since it fills nothing
    /// unless its poll runs out, and a follower leaves it as found.
    fn note_role(&mut self) {
        match self.role {
            Role::Leader => self.local.stand_down = false,
            Role::LocalFollower { .. } => {}
            #[cfg(all(feature = "reliability", not(target_arch = "wasm32")))]
            Role::RemoteContested { .. } => self.local.stand_down = true,
        }
    }

    /// A flight over a freshly acquired per-key lock, its role recorded in
    /// the stand-down note.
    fn new(
        map: &crate::client::SharedFlight,
        local: tokio::sync::OwnedMutexGuard<KeyState>,
        role: Role,
        backend: &SharedBackend,
        full_key: &str,
    ) -> Self {
        #[cfg(not(all(feature = "reliability", not(target_arch = "wasm32"))))]
        let _ = (backend, full_key);
        #[cfg(not(all(
            feature = "reliability",
            feature = "l1",
            not(feature = "unsync"),
            not(target_arch = "wasm32")
        )))]
        let _ = map;
        let mut flight = Self {
            local,
            #[cfg(all(
                feature = "reliability",
                feature = "l1",
                not(feature = "unsync"),
                not(target_arch = "wasm32")
            ))]
            map: map.clone(),
            role,
            #[cfg(all(feature = "reliability", not(target_arch = "wasm32")))]
            backend: backend.clone(),
            #[cfg(all(feature = "reliability", not(target_arch = "wasm32")))]
            full_key: full_key.to_owned(),
            #[cfg(all(feature = "reliability", not(target_arch = "wasm32")))]
            lock_id: None,
        };
        flight.note_role();
        flight
    }

    /// A cold miss's flight after its lock attempt, under the cold-miss
    /// policy ([`LockAttempt::cold_role`]).
    #[cfg(all(feature = "reliability", not(target_arch = "wasm32")))]
    fn lead(
        map: &crate::client::SharedFlight,
        local: tokio::sync::OwnedMutexGuard<KeyState>,
        attempt: LockAttempt,
        backend: &SharedBackend,
        full_key: &str,
    ) -> Self {
        let (role, lock_id) = attempt.cold_role();
        let mut flight = Self::new(map, local, role, backend, full_key);
        flight.lock_id = lock_id;
        flight
    }

    /// Cold-miss entry: lead (attempting cross-process suppression via the
    /// backend's distributed lock, when available and `distributed` is set),
    /// or queue behind a local holder.
    ///
    /// Without `distributed` the flight never touches the distributed lock:
    /// no acquire, no unlock, and a follower never contests the lease on a
    /// stand-down note. As a leader it sets that note (see [`FlightMap`]).
    /// In-process dedup is unchanged.
    pub(crate) async fn acquire(
        map: &crate::client::SharedFlight,
        backend: &SharedBackend,
        full_key: &str,
        distributed: bool,
    ) -> Self {
        let handle = map.handle(full_key);
        #[cfg_attr(
            not(all(feature = "reliability", not(target_arch = "wasm32"))),
            allow(unused_mut)
        )]
        let Ok(mut local) = Arc::clone(&handle).try_lock_owned() else {
            // Contended: a local holder is filling. Queue behind it.
            let local = handle.lock_owned().await;
            let role = Role::LocalFollower {
                rechecked: false,
                contest_lease: distributed && local.stand_down,
            };
            return Self::new(map, local, role, backend, full_key);
        };
        #[cfg(all(feature = "reliability", not(target_arch = "wasm32")))]
        if distributed {
            let attempt = LockAttempt::run(&mut local, backend, full_key).await;
            return Self::lead(map, local, attempt, backend, full_key);
        }
        let mut flight = Self::new(map, local, Role::Leader, backend, full_key);
        // `new` just cleared the note for this leader. A leader that never
        // asked for the lease cannot vouch that no other process holds it, so
        // it sets the note: a locking cold miss queued behind it that misses
        // must contest the lease before computing.
        if !distributed {
            flight.local.stand_down = true;
        }
        flight
    }

    /// Refresh-ahead entry: lead the fill, or `None` to stand down at once.
    ///
    /// A refresh runs only while a stale copy is still being served, so it
    /// never waits for another worker's fill and never re-reads the cache
    /// (`spec/saas-api.md` API-62/63). It leads only with the lease, or on a
    /// backend without one. A held in-process flight, a contested lease or a
    /// failed lock call all mean stand down: the stale copy keeps being
    /// served, and once it hard-expires the cold-miss path takes over.
    pub(crate) async fn try_lead(
        map: &crate::client::SharedFlight,
        backend: &SharedBackend,
        full_key: &str,
    ) -> Option<Self> {
        let local = map.handle(full_key).try_lock_owned().ok()?;
        #[cfg_attr(
            not(all(feature = "reliability", not(target_arch = "wasm32"))),
            allow(unused_mut)
        )]
        let mut flight = Self::new(map, local, Role::Leader, backend, full_key);
        #[cfg(all(feature = "reliability", not(target_arch = "wasm32")))]
        match LockAttempt::run(&mut flight.local, backend, full_key).await {
            LockAttempt::Granted(lock_id) => flight.lock_id = Some(lock_id),
            LockAttempt::Unlockable => {}
            LockAttempt::Contested { .. } => {
                // Leave a note: a cold miss queued behind this refresh must
                // not take the stand-down for a finished fill.
                flight.local.stand_down = true;
                return None;
            }
            LockAttempt::Failed => return None,
        }
        Some(flight)
    }
}

// ── Cold lead ────────────────────────────────────────────────────────────────

/// A cold miss's in-process flight, taken before its backend read so that the
/// read carries the distributed lock attempt: one round trip
/// ([`LockableBackend::__get_or_lock`](crate::backend::LockableBackend::__get_or_lock))
/// where a read, then [`SingleFlight::acquire`]'s lock call, take two.
#[cfg(all(feature = "reliability", not(target_arch = "wasm32")))]
pub(crate) struct ColdLead {
    map: crate::client::SharedFlight,
    local: tokio::sync::OwnedMutexGuard<KeyState>,
    backend: SharedBackend,
    full_key: String,
}

#[cfg(all(feature = "reliability", not(target_arch = "wasm32")))]
impl ColdLead {
    /// Take `full_key`'s in-process flight without waiting, if the backend
    /// reads and locks in one round trip. `None` if it does not, or if another
    /// worker holds the flight: the caller reads, then
    /// [`SingleFlight::acquire`]s, as before. Never waiting keeps a hit from
    /// queueing behind another worker's fill or refresh.
    ///
    /// Sets the stand-down note (see [`FlightMap`]) at once: until a lock
    /// attempt makes this a leader, it cannot vouch that no other process
    /// holds the lease. Every exit that does not lead, cancellation included,
    /// leaves the note set, and a cold miss queued behind it that misses
    /// contests the lease before computing.
    pub(crate) fn try_take(
        map: &crate::client::SharedFlight,
        backend: &SharedBackend,
        full_key: &str,
    ) -> Option<Self> {
        if !backend.as_lockable()?.__combines_get_and_lock() {
            return None;
        }
        let mut local = map.handle(full_key).try_lock_owned().ok()?;
        local.stand_down = true;
        Some(Self {
            map: map.clone(),
            local,
            backend: backend.clone(),
            full_key: full_key.to_owned(),
        })
    }

    /// Send the key's pending detached unlock, if any, as before any lock
    /// attempt. Call it before [`Self::read`], and before taking the key's
    /// mutation lock, so same-key reads and writes do not wait on the unlock.
    pub(crate) async fn settle(&mut self) {
        settle_pending_release(&mut self.local, &self.backend, &self.full_key).await;
    }

    /// Read the key and, only if it is absent, try its distributed lock.
    /// Answers as [`Backend::get_with_freshness`](crate::backend::Backend::get_with_freshness)
    /// does. A miss leaves the key's flight in `lead`, its lock attempt made,
    /// as [`SingleFlight::acquire`] returns it to a leader; every other exit
    /// leaves `lead` empty and frees the flight.
    ///
    /// The combined call is never re-sent: a lost one may have taken the
    /// lock, and a re-send would find that lock and report it contested. On
    /// a retryable error the key is re-read with the guarded, retried GET,
    /// which is idempotent. A value it finds is a hit; on a miss, or if that
    /// read fails too, the flight leads without the lock (`lead` is filled),
    /// as after a failed lock call.
    pub(crate) async fn read(
        self,
        lead: &mut Option<SingleFlight>,
    ) -> Result<Option<(Vec<u8>, crate::backend::Freshness)>, crate::error::BackendError> {
        use crate::backend::GetOrLock;
        use crate::error::BackendErrorKind;

        let deadline = LockAttempt::deadline();
        let Some(lockable) = self.backend.as_lockable() else {
            drop(self.local);
            return self.backend.get_with_freshness(&self.full_key).await;
        };
        let attempt = match lockable
            .__get_or_lock(&self.full_key, FILL_LOCK_TIMEOUT_MS)
            .await
        {
            Ok(GetOrLock::Value(bytes, freshness)) => return Ok(Some((bytes, freshness))),
            Ok(GetOrLock::Locked(lock_id)) => LockAttempt::Granted(lock_id),
            Ok(GetOrLock::Contested) => LockAttempt::Contested { deadline },
            // Lost in flight: the flight stays held across the re-read, and a
            // hit frees it with the stand-down note still set.
            Err(err) if err.kind.is_retryable() => {
                crate::metrics::trace_lock_error(&self.full_key, "get_or_lock", &err);
                let read = self.backend.get_with_freshness(&self.full_key).await;
                if !matches!(read, Ok(Some(_))) {
                    *lead = Some(SingleFlight::lead(
                        &self.map,
                        self.local,
                        LockAttempt::Failed,
                        &self.backend,
                        &self.full_key,
                    ));
                }
                return read;
            }
            // Never sent: the stack shed it or failed it fast. Re-reading
            // would only re-join the queue that shed it.
            Err(err)
                if matches!(
                    err.kind,
                    BackendErrorKind::CircuitOpen | BackendErrorKind::Backpressure
                ) =>
            {
                return Err(err);
            }
            // Refused (a full or read-only server, a denied script), so it
            // took no lock: read, then let `single_flight` lock, as on a
            // backend that does not combine.
            Err(err) => {
                crate::metrics::trace_lock_error(&self.full_key, "get_or_lock", &err);
                drop(self.local);
                return self.backend.get_with_freshness(&self.full_key).await;
            }
        };
        *lead = Some(SingleFlight::lead(
            &self.map,
            self.local,
            attempt,
            &self.backend,
            &self.full_key,
        ));
        Ok(None)
    }
}

/// Send the key's pending detached unlock, if any, before this client
/// contests the key again (see [`PendingRelease::settle`]). Must be called
/// with the key's in-process lock held (`state`). Cleared only once settled,
/// so a cancelled settle is redone by the next attempt.
#[cfg(all(feature = "reliability", not(target_arch = "wasm32")))]
async fn settle_pending_release(state: &mut KeyState, backend: &SharedBackend, full_key: &str) {
    #[cfg(all(feature = "l1", not(feature = "unsync")))]
    if let Some(pending) = &state.pending_release {
        pending.settle(backend, full_key).await;
        state.pending_release = None;
    }
    #[cfg(not(all(feature = "l1", not(feature = "unsync"))))]
    let _ = (state, backend, full_key);
}

/// Free a distributed fill lock; `true` once the backend answered. Best-effort:
/// a failed unlock is traced (feature `tracing`) and otherwise ignored, since
/// the lock expires server-side regardless.
#[cfg(all(feature = "reliability", not(target_arch = "wasm32")))]
async fn release_lock(backend: &SharedBackend, full_key: &str, lock_id: &str) -> bool {
    let Some(lockable) = backend.as_lockable() else {
        return false;
    };
    match lockable.release_lock(full_key, lock_id).await {
        Ok(_) => true,
        Err(err) => {
            crate::metrics::trace_lock_error(full_key, "unlock", &err);
            false
        }
    }
}

#[cfg(all(
    test,
    feature = "reliability",
    feature = "l1",
    not(feature = "unsync"),
    not(target_arch = "wasm32")
))]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use async_trait::async_trait;

    use super::*;
    use crate::backend::{Backend, HealthStatus, LockableBackend};
    use crate::error::BackendError;

    /// Grants every lock at once and counts unlocks.
    #[derive(Default)]
    struct Locks {
        unlocks: AtomicUsize,
        /// Reads and locks in one call, which finds this value.
        combined_value: Option<Vec<u8>>,
        /// Reads and locks in one call, which is lost (`Transient`).
        combined_lost: bool,
        /// What a GET finds.
        stored: Option<Vec<u8>>,
    }

    #[async_trait]
    impl Backend for Locks {
        async fn get(&self, _key: &str) -> Result<Option<Vec<u8>>, BackendError> {
            Ok(self.stored.clone())
        }
        async fn set(
            &self,
            _key: &str,
            _value: Vec<u8>,
            _ttl: Option<std::time::Duration>,
        ) -> Result<(), BackendError> {
            Ok(())
        }
        async fn delete(&self, _key: &str) -> Result<bool, BackendError> {
            Ok(false)
        }
        async fn exists(&self, _key: &str) -> Result<bool, BackendError> {
            Ok(false)
        }
        async fn health(&self) -> Result<HealthStatus, BackendError> {
            Ok(HealthStatus {
                is_healthy: true,
                latency_ms: 0.0,
                backend_type: "locks".to_owned(),
                details: HashMap::new(),
            })
        }
        fn as_lockable(&self) -> Option<&dyn LockableBackend> {
            Some(self)
        }
    }

    #[async_trait]
    impl LockableBackend for Locks {
        async fn acquire_lock(
            &self,
            _key: &str,
            _timeout_ms: u64,
        ) -> Result<Option<String>, BackendError> {
            Ok(Some("lease".to_owned()))
        }
        async fn release_lock(&self, _key: &str, _lock_id: &str) -> Result<bool, BackendError> {
            self.unlocks.fetch_add(1, Ordering::SeqCst);
            Ok(true)
        }

        fn __combines_get_and_lock(&self) -> bool {
            self.combined_value.is_some() || self.combined_lost
        }

        async fn __get_or_lock(
            &self,
            key: &str,
            timeout_ms: u64,
        ) -> Result<crate::backend::GetOrLock, BackendError> {
            if self.combined_lost {
                return Err(BackendError::transient("connection reset"));
            }
            match &self.combined_value {
                Some(value) => Ok(crate::backend::GetOrLock::Value(
                    value.clone(),
                    crate::backend::Freshness::default(),
                )),
                None => crate::backend::get_then_lock(self, key, timeout_ms).await,
            }
        }
    }

    /// A combined call that finds a value frees the flight with the
    /// stand-down note set: it made no lock attempt, so a cold miss queued
    /// behind it whose re-check misses (the value expired meanwhile) contests
    /// the lease before computing.
    #[tokio::test]
    async fn a_combined_hit_leaves_a_stand_down_note() {
        let backend: SharedBackend = Arc::new(Locks {
            combined_value: Some(b"v".to_vec()),
            ..Locks::default()
        });
        let map: crate::client::SharedFlight = Arc::default();
        let held = map.handle("k");

        let mut lead = None;
        let cold = ColdLead::try_take(&map, &backend, "k").unwrap();
        assert!(matches!(cold.read(&mut lead).await, Ok(Some(_))));
        assert!(lead.is_none());
        assert!(held.try_lock().unwrap().stand_down);
    }

    /// A lost combined call re-reads with a plain GET. A value it finds is a
    /// hit with the note left set, as for a combined hit; a miss leads
    /// without the lock.
    #[tokio::test]
    async fn a_lost_combined_call_re_reads() {
        for stored in [Some(b"v".to_vec()), None] {
            let hit = stored.is_some();
            let backend: SharedBackend = Arc::new(Locks {
                combined_lost: true,
                stored,
                ..Locks::default()
            });
            let map: crate::client::SharedFlight = Arc::default();
            let held = map.handle("k");

            let mut lead = None;
            let cold = ColdLead::try_take(&map, &backend, "k").unwrap();
            let read = cold.read(&mut lead).await.unwrap();
            assert_eq!(read.is_some(), hit);
            if hit {
                assert!(lead.is_none());
                assert!(held.try_lock().unwrap().stand_down);
                continue;
            }
            let mut flight = lead.unwrap();
            assert!(!flight.wait_for_fill().await, "the flight leads");
            assert_eq!(flight.lock_id, None, "without the lock");
            assert!(!flight.local.stand_down, "a leader clears the note");
        }
    }

    /// A taken flight dropped before its call answers (the caller was
    /// cancelled, or an L1 re-check hit) leaves the note set too.
    #[tokio::test]
    async fn a_dropped_cold_lead_leaves_a_stand_down_note() {
        let backend: SharedBackend = Arc::new(Locks {
            combined_value: Some(b"v".to_vec()),
            ..Locks::default()
        });
        let map: crate::client::SharedFlight = Arc::default();
        let held = map.handle("k");

        drop(ColdLead::try_take(&map, &backend, "k").unwrap());
        assert!(held.try_lock().unwrap().stand_down);
    }

    /// A backend that does not override the combined call is never asked to
    /// combine: its cold miss reads, then locks, in two calls. Called anyway,
    /// the default makes those two calls.
    #[tokio::test]
    async fn a_backend_that_cannot_combine_reads_then_locks() {
        let locks = Arc::new(Locks::default());
        let backend: SharedBackend = locks.clone();
        let map: crate::client::SharedFlight = Arc::default();

        assert!(ColdLead::try_take(&map, &backend, "k").is_none());
        assert_eq!(
            locks.__get_or_lock("k", 1).await.unwrap(),
            crate::backend::GetOrLock::Locked("lease".to_owned())
        );
    }

    /// A cold-key burst's dead slots go within a lease timeout of the burst,
    /// though the sweep during it counted them as live.
    #[tokio::test(start_paused = true)]
    async fn a_burst_of_dead_slots_is_swept_after_a_lease_timeout() {
        let map = FlightMap::default();
        let burst: Vec<_> = (0..200)
            .map(|i| map.handle(&format!("burst:{i}")))
            .collect();
        drop(burst);

        map.handle("early");
        assert!(
            map.entries.lock().unwrap().slots.len() > 200,
            "swept before a lease timeout"
        );

        tokio::time::advance(std::time::Duration::from_millis(FILL_LOCK_TIMEOUT_MS)).await;
        map.handle("late");
        assert!(
            map.entries.lock().unwrap().slots.len() <= 2,
            "dead slots retained"
        );
    }

    /// Keys mid-mutation do not make every lookup sweep: dead states pile up
    /// until the map doubles past what the last sweep kept, then go. Live
    /// states survive every sweep, and once none are left the map empties.
    #[test]
    fn mutation_map_sweeps_on_growth_and_keeps_live_states() {
        let map = MutationMap::default();
        let len = || map.entries.lock().unwrap().states.len();
        let live: Vec<_> = (0..200).map(|i| map.state(&format!("live:{i}"))).collect();

        let mut peak = 0;
        for i in 0..4 * live.len() {
            map.state(&format!("dead:{i}"));
            peak = peak.max(len());
        }
        assert!(peak > live.len() + 1, "swept on every lookup");
        assert!(peak <= 2 * live.len() + 1, "dead states retained");
        for (i, state) in live.iter().enumerate() {
            assert!(
                Arc::ptr_eq(&map.state(&format!("live:{i}")), state),
                "live state swept"
            );
        }

        drop(live);
        for i in 0..=peak {
            map.state(&format!("gone:{i}"));
        }
        assert!(len() <= SWEEP_THRESHOLD + 1, "dead states retained");
    }

    /// While something else holds the key's entry, so it survives the unpin, a
    /// re-miss does not re-send an unlock the backend already answered.
    #[tokio::test(start_paused = true)]
    async fn an_answered_unlock_is_not_resent_while_the_entry_lives() {
        let locks = Arc::new(Locks::default());
        let backend: SharedBackend = locks.clone();
        let map: crate::client::SharedFlight = Arc::default();
        let _held = map.handle("k");

        SingleFlight::acquire(&map, &backend, "k", true)
            .await
            .__release_detached()
            .await;
        while locks.unlocks.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }

        let flight = SingleFlight::acquire(&map, &backend, "k", true).await;
        assert_eq!(flight.lock_id.as_deref(), Some("lease"));
        assert_eq!(
            locks.unlocks.load(Ordering::SeqCst),
            1,
            "answered unlock re-sent"
        );
    }
}
