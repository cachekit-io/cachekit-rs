//! Paused-clock call-shape tests for the `#[cachekit]` cold-miss fill lock:
//! which backend round trips a cold miss waits for before it returns, and
//! how long a contested follower polls. Virtual time makes every figure
//! exact.
//!
//! Run under each fill-lock build:
//!   cargo test --test fill_lock_timing_tests --features macros
//!   cargo test --test fill_lock_timing_tests --no-default-features --features reliability,macros
//!   cargo test --test fill_lock_timing_tests --no-default-features --features reliability,macros,unsync
//!
//!   cargo test --test fill_lock_timing_tests --no-default-features --features reliability,l1,macros,unsync
//!
//! The first build releases a stored fill's lock without waiting for the
//! unlock; the others keep the unlock on the caller's path.

#![cfg(all(
    feature = "macros",
    feature = "reliability",
    not(target_arch = "wasm32")
))]
// The measured figures are the report: `--nocapture` shows them.
#![allow(clippy::print_stdout)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use tokio::time::Instant;

use cachekit::backend::{Backend, Freshness, GetOrLock, HealthStatus, LockableBackend, WriteBound};
use cachekit::client::SharedBackend;
use cachekit::error::{BackendError, BackendErrorKind};
use cachekit::interop::{interop_key, serialize_value, InteropValue};
use cachekit::{cachekit, CacheKit, CacheKitBuilder, CachekitError};

/// The build releases a stored fill's lock without waiting for the unlock.
const DETACHED: bool = cfg!(all(feature = "l1", not(feature = "unsync")));

/// US p50 legs from the perf sweep (ms).
const GET: u64 = 202;
const LOCK: u64 = 179;
const ORIGIN: u64 = 50;
const SET: u64 = 190;
const UNLOCK: u64 = 112;

/// The contested-poll deadline: the 5 s fill lock timeout.
const FILL_LOCK_TIMEOUT: u64 = 5_000;
const POLL_INTERVAL: u64 = 100;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

// ── Fixed-latency lockable backend ───────────────────────────────────────────

#[derive(Default)]
struct State {
    store: HashMap<String, Vec<u8>>,
    /// Keys whose lock this process holds.
    held: std::collections::HashSet<String>,
    /// Another process holds every key's lock.
    remote_holds: bool,
    /// The next combined calls fail with these kinds after their round
    /// trip, one call each, last first.
    fail_combined: Vec<BackendErrorKind>,
    /// Every completed backend call, with when it completed.
    ops: Vec<(&'static str, Instant)>,
    gets: u32,
}

#[derive(Clone)]
struct Timed {
    state: Arc<Mutex<State>>,
    unlock_ms: u64,
    set_ms: u64,
    set_fails: bool,
    /// GETs after this many hang for 30 s.
    hang_after_gets: Option<u32>,
    /// Every call returns at once.
    instant: bool,
    /// Reads and locks in one round trip (`get_or_lock`, a GET's latency),
    /// as a single-node Redis does.
    combines: bool,
    /// The store's bound on the writer's L1 copy, reported on every SET.
    fresh_for: Option<Duration>,
}

impl Timed {
    fn new() -> Self {
        Self {
            state: Arc::default(),
            unlock_ms: UNLOCK,
            set_ms: SET,
            set_fails: false,
            hang_after_gets: None,
            instant: false,
            combines: false,
            fresh_for: None,
        }
    }

    fn combining() -> Self {
        Self {
            combines: true,
            ..Self::new()
        }
    }

    fn client(&self) -> CacheKit {
        self.builder().build().expect("client builds")
    }

    /// [`Self::client`], vouching that the test keeps driving its runtime: the
    /// paused clock needs a current_thread one, where a write-behind fill
    /// otherwise stays inline.
    fn driven(&self) -> CacheKit {
        let cache = self.client();
        cache.__assume_driven_runtime();
        cache
    }

    fn builder(&self) -> CacheKitBuilder {
        #[cfg(not(feature = "unsync"))]
        let shared: SharedBackend = Arc::new(self.clone());
        #[cfg(feature = "unsync")]
        let shared: SharedBackend = std::rc::Rc::new(self.clone());
        CacheKit::builder().backend(shared)
    }

    fn st(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    async fn leg(&self, op: &'static str, d: u64) {
        tokio::time::sleep(ms(if self.instant { 0 } else { d })).await;
        self.st().ops.push((op, Instant::now()));
    }

    /// Backend calls that completed by `t`, in order.
    fn ops_by(&self, t: Instant) -> Vec<&'static str> {
        self.ops_in(None, t)
    }

    /// Backend calls that completed after `from` and by `to`, in order.
    fn ops_between(&self, from: Instant, to: Instant) -> Vec<&'static str> {
        self.ops_in(Some(from), to)
    }

    /// No lower bound is `None`, not `now - <span>`: subtracting past the
    /// clock's origin panics where `Instant` is unsigned (Windows).
    fn ops_in(&self, from: Option<Instant>, to: Instant) -> Vec<&'static str> {
        self.st()
            .ops
            .iter()
            .filter(|(_, at)| from.is_none_or(|f| f < *at) && *at <= to)
            .map(|(op, _)| *op)
            .collect()
    }

    fn gets(&self) -> u32 {
        self.st().gets
    }

    /// Completed backend calls of any of these kinds.
    fn count(&self, kinds: &[&str]) -> usize {
        self.st()
            .ops
            .iter()
            .filter(|(op, _)| kinds.contains(op))
            .count()
    }
}

#[cfg_attr(not(feature = "unsync"), async_trait)]
#[cfg_attr(feature = "unsync", async_trait(?Send))]
impl Backend for Timed {
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, BackendError> {
        let n = {
            let mut st = self.st();
            st.gets += 1;
            st.gets
        };
        if self.hang_after_gets.is_some_and(|after| n > after) {
            tokio::time::sleep(Duration::from_secs(30)).await;
        }
        self.leg("get", GET).await;
        Ok(self.st().store.get(key).cloned())
    }

    async fn set(
        &self,
        key: &str,
        value: Vec<u8>,
        _ttl: Option<Duration>,
    ) -> Result<(), BackendError> {
        self.leg("set", self.set_ms).await;
        if self.set_fails {
            return Err(BackendError::permanent("set rejected"));
        }
        self.st().store.insert(key.to_owned(), value);
        Ok(())
    }

    async fn set_bytes_with_freshness(
        &self,
        key: &str,
        value: bytes::Bytes,
        ttl: Option<Duration>,
    ) -> Result<Option<WriteBound>, BackendError> {
        self.set(key, value.to_vec(), ttl).await?;
        Ok(Some(WriteBound {
            received: std::time::Instant::now(),
            fresh_for: self.fresh_for,
        }))
    }

    fn __reports_write_bound(&self) -> bool {
        self.fresh_for.is_some()
    }

    async fn delete(&self, key: &str) -> Result<bool, BackendError> {
        let mut st = self.st();
        st.ops.push(("delete", Instant::now()));
        Ok(st.store.remove(key).is_some())
    }

    async fn exists(&self, key: &str) -> Result<bool, BackendError> {
        Ok(self.st().store.contains_key(key))
    }

    async fn health(&self) -> Result<HealthStatus, BackendError> {
        Ok(HealthStatus {
            is_healthy: true,
            latency_ms: 0.0,
            backend_type: "timed-lock-mock".to_owned(),
            details: HashMap::new(),
        })
    }

    fn as_lockable(&self) -> Option<&dyn LockableBackend> {
        Some(self)
    }
}

#[cfg_attr(not(feature = "unsync"), async_trait)]
#[cfg_attr(feature = "unsync", async_trait(?Send))]
impl LockableBackend for Timed {
    async fn acquire_lock(
        &self,
        key: &str,
        _timeout_ms: u64,
    ) -> Result<Option<String>, BackendError> {
        self.leg("lock", LOCK).await;
        let mut st = self.st();
        if st.remote_holds || !st.held.insert(key.to_owned()) {
            return Ok(None);
        }
        Ok(Some("lease".to_owned()))
    }

    async fn release_lock(&self, key: &str, _lock_id: &str) -> Result<bool, BackendError> {
        self.leg("unlock", self.unlock_ms).await;
        self.st().held.remove(key);
        Ok(true)
    }

    fn __combines_get_and_lock(&self) -> bool {
        self.combines
    }

    async fn __get_or_lock(&self, key: &str, _timeout_ms: u64) -> Result<GetOrLock, BackendError> {
        self.leg("get_or_lock", GET).await;
        let fail = self.st().fail_combined.pop();
        if let Some(kind) = fail {
            return Err(BackendError {
                kind,
                message: "scripted failure".to_owned(),
                source: None,
            });
        }
        let mut st = self.st();
        if let Some(value) = st.store.get(key) {
            return Ok(GetOrLock::Value(value.clone(), Freshness::default()));
        }
        if st.remote_holds || !st.held.insert(key.to_owned()) {
            return Ok(GetOrLock::Contested);
        }
        Ok(GetOrLock::Locked("lease".to_owned()))
    }
}

// ── Wrapped functions ────────────────────────────────────────────────────────

thread_local! {
    /// When the wrapped body last started running on this test's thread.
    static ORIGIN_STARTED: std::cell::Cell<Option<Instant>> = const { std::cell::Cell::new(None) };
}

fn origin_started() -> Instant {
    ORIGIN_STARTED.get().expect("origin ran")
}

#[cachekit(client = cache, ttl = 600, interop = "fill", namespace = "timing")]
async fn fill(cache: &CacheKit, id: u64) -> Result<u64, CachekitError> {
    ORIGIN_STARTED.set(Some(Instant::now()));
    tokio::time::sleep(ms(ORIGIN)).await;
    Ok(id * 10)
}

#[cachekit(client = cache, ttl = 600, interop = "fail", namespace = "timing")]
async fn fail(cache: &CacheKit, id: u64) -> Result<u64, CachekitError> {
    tokio::time::sleep(ms(ORIGIN)).await;
    Err(CachekitError::Config(format!("origin {id} failed")))
}

thread_local! {
    /// How many times `fill_unlocked`'s body ran on this test's thread.
    static UNLOCKED_RUNS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

/// `fill` without the distributed fill lock, under the same key.
#[cachekit(
    client = cache,
    ttl = 600,
    interop = "fill",
    namespace = "timing",
    distributed_lock = false
)]
async fn fill_unlocked(cache: &CacheKit, id: u64) -> Result<u64, CachekitError> {
    UNLOCKED_RUNS.set(UNLOCKED_RUNS.get() + 1);
    tokio::time::sleep(ms(ORIGIN)).await;
    Ok(id * 10)
}

fn fill_key(id: u64) -> String {
    interop_key("timing", "fill", &[InteropValue::from(id)]).expect("key")
}

fn since(t0: Instant) -> u64 {
    u64::try_from(t0.elapsed().as_millis()).expect("fits")
}

// ── Leader and local follower: the unlock leaves the caller's path ───────────

#[tokio::test(start_paused = true)]
async fn cold_miss_leader_returns_without_waiting_for_the_unlock() {
    let backend = Timed::new();
    let cache = backend.client();
    let t0 = Instant::now();

    assert_eq!(fill(&cache, 1).await.unwrap(), 10);
    let returned = Instant::now();

    let inline = GET + LOCK + ORIGIN + SET + UNLOCK; // 733
    let (want_ms, want_ops) = if DETACHED {
        (inline - UNLOCK, vec!["get", "lock", "set"])
    } else {
        (inline, vec!["get", "lock", "set", "unlock"])
    };
    println!(
        "leader cold miss: {} ms, awaited {:?}",
        since(t0),
        backend.ops_by(returned)
    );
    assert_eq!(since(t0), want_ms);
    assert_eq!(backend.ops_by(returned), want_ops);

    // The unlock is still sent. (+1: a timer at the same instant may wake
    // this task before the release task records its call.)
    tokio::time::sleep(ms(UNLOCK + 1)).await;
    assert_eq!(backend.count(&["unlock"]), 1);
}

#[tokio::test(start_paused = true)]
async fn same_key_local_follower_returns_without_waiting_for_the_unlock() {
    let backend = Timed::new();
    let cache = backend.client();
    let t0 = Instant::now();

    let follower = async {
        // Start just behind the leader so it queues on the in-process flight.
        tokio::task::yield_now().await;
        let v = fill(&cache, 2).await.unwrap();
        (v, Instant::now())
    };
    let ((leader, _), (follower, follower_done)) = tokio::join!(
        async { (fill(&cache, 2).await.unwrap(), Instant::now()) },
        follower
    );
    assert_eq!((leader, follower), (20, 20));

    // The follower re-checks once the leader frees the flight: from L1 when
    // it is on, otherwise with one more GET.
    let leader_done = GET + LOCK + ORIGIN + SET + if DETACHED { 0 } else { UNLOCK };
    let recheck = if cfg!(feature = "l1") { 0 } else { GET };
    println!(
        "local follower: {} ms, unlock done before return: {}",
        u64::try_from((follower_done - t0).as_millis()).unwrap(),
        backend.ops_by(follower_done).contains(&"unlock")
    );
    assert_eq!(follower_done - t0, ms(leader_done + recheck));
    assert_eq!(backend.ops_by(follower_done).contains(&"unlock"), !DETACHED);
}

// ── Inline unlock after a failed store or an Err ─────────────────────────────

#[tokio::test(start_paused = true)]
async fn failed_set_keeps_the_unlock_inline() {
    let mut backend = Timed::new();
    backend.set_fails = true;
    let cache = backend.client();
    let t0 = Instant::now();

    assert_eq!(fill(&cache, 3).await.unwrap(), 30);
    let returned = Instant::now();
    assert_eq!(since(t0), GET + LOCK + ORIGIN + SET + UNLOCK);
    assert_eq!(backend.ops_by(returned), ["get", "lock", "set", "unlock"]);
}

#[tokio::test(start_paused = true)]
async fn err_result_keeps_the_unlock_inline() {
    let backend = Timed::new();
    let cache = backend.client();
    let t0 = Instant::now();

    assert!(fail(&cache, 4).await.is_err());
    let returned = Instant::now();
    assert_eq!(since(t0), GET + LOCK + ORIGIN + UNLOCK);
    assert_eq!(backend.ops_by(returned), ["get", "lock", "unlock"]);
}

// ── Re-miss inside the unlock window ─────────────────────────────────────────

/// A same-key re-call that misses while this client's unlock is still in
/// flight sends the unlock itself, without waiting for the in-flight one,
/// then leads, instead of contesting its own lease and polling an empty
/// cache until the deadline.
#[tokio::test(start_paused = true)]
async fn re_miss_inside_the_unlock_window_leads_instead_of_polling() {
    let mut backend = Timed::new();
    backend.unlock_ms = 1_000; // far longer than the re-call's path to its lock call
    let cache = backend.client();

    assert_eq!(fill(&cache, 5).await.unwrap(), 50);
    cache.delete(&fill_key(5)).await.unwrap();
    let gets_before = backend.gets();

    let t1 = Instant::now();
    assert_eq!(fill(&cache, 5).await.unwrap(), 50);
    let took = since(t1);
    let ops = backend.ops_between(t1, Instant::now());

    // One GET (the miss), no poll GETs, and the lease was granted, not contested.
    assert_eq!(backend.gets() - gets_before, 1, "no poll GETs");
    // Detached: the leader's unlock is still in flight, so the re-call sends
    // it again before its own lock call, which is granted; the leader's
    // original lands in between. Inline: the leader returned only after its
    // unlock.
    let (want_ms, want_ops) = if DETACHED {
        (
            GET + 1_000 + LOCK + ORIGIN + SET,
            vec!["get", "unlock", "unlock", "lock", "set"],
        )
    } else {
        (
            GET + LOCK + ORIGIN + SET + 1_000,
            vec!["get", "lock", "set", "unlock"],
        )
    };
    println!(
        "re-miss inside the unlock window: {took} ms (5,000+ if it had contested its own lease)"
    );
    assert_eq!(ops, want_ops);
    assert_eq!(took, want_ms);
}

/// Once the backend has answered the detached unlock, a re-miss sends no
/// unlock of its own. Here that holds because the answer frees the key's
/// entry, so the re-miss starts fresh; the unit test
/// `an_answered_unlock_is_not_resent_while_the_entry_lives` in `flight.rs`
/// covers an entry that outlives the answer.
#[tokio::test(start_paused = true)]
async fn re_miss_after_the_unlock_was_answered_sends_no_unlock() {
    let backend = Timed::new();
    let cache = backend.client();

    assert_eq!(fill(&cache, 12).await.unwrap(), 120);
    tokio::time::sleep(ms(UNLOCK + 1)).await;
    cache.delete(&fill_key(12)).await.unwrap();

    let t1 = Instant::now();
    assert_eq!(fill(&cache, 12).await.unwrap(), 120);
    let want: &[&str] = if DETACHED {
        &["get", "lock", "set"]
    } else {
        &["get", "lock", "set", "unlock"]
    };
    assert_eq!(backend.ops_between(t1, Instant::now()), want);
}

// ── Contested follower: bounded by the lock timeout ──────────────────────────

/// Polls before this change: a fixed 50, each 100 ms plus a GET.
fn head_poll_wait(get_ms: u64) -> u64 {
    50 * (POLL_INTERVAL + get_ms)
}

#[tokio::test(start_paused = true)]
async fn contested_follower_whose_leader_never_fills_computes_at_the_deadline() {
    let backend = Timed::new();
    backend.st().remote_holds = true; // another process leads and never fills
    let cache = backend.client();
    let t0 = Instant::now();

    assert_eq!(fill(&cache, 6).await.unwrap(), 60);
    let computed = origin_started() - t0;

    // The lock attempt starts after the first GET.
    let deadline = GET + FILL_LOCK_TIMEOUT;
    let gets = backend.gets();
    println!(
        "contested, no fill: computes at {} ms with {gets} GETs; before this change \
         {} ms with 51 GETs",
        computed.as_millis(),
        GET + LOCK + head_poll_wait(GET)
    );
    assert_eq!(computed, ms(deadline));
    // 1 miss + 16 polls: the 16th is cut off at the deadline.
    assert_eq!(gets, 17);
}

#[tokio::test(start_paused = true)]
async fn contested_follower_whose_leader_errs_computes_at_the_deadline() {
    let backend = Timed::new();
    backend.st().remote_holds = true;
    let cache = backend.client();
    let t0 = Instant::now();

    // The remote leader fails at t = 1,000 ms: it unlocks and stores nothing.
    let leader_err = async {
        tokio::time::sleep(ms(1_000)).await;
        backend.st().remote_holds = false;
    };
    let (value, ()) = tokio::join!(fill(&cache, 7), leader_err);
    assert_eq!(value.unwrap(), 70);
    let computed = origin_started() - t0;
    println!(
        "contested, leader Err: computes at {} ms with {} GETs",
        computed.as_millis(),
        backend.gets()
    );
    assert_eq!(computed, ms(GET + FILL_LOCK_TIMEOUT));
}

#[tokio::test(start_paused = true)]
async fn deadline_cuts_off_a_hung_poll_get() {
    let mut backend = Timed::new();
    backend.hang_after_gets = Some(1); // every poll GET hangs for 30 s
    backend.st().remote_holds = true;
    let cache = backend.client();
    let t0 = Instant::now();

    assert_eq!(fill(&cache, 8).await.unwrap(), 80);
    let computed = origin_started() - t0;
    println!(
        "contested, poll GET hangs: computes at {} ms with {} GETs",
        computed.as_millis(),
        backend.gets()
    );
    assert_eq!(computed, ms(GET + FILL_LOCK_TIMEOUT));
    assert_eq!(
        backend.gets(),
        2,
        "the first poll GET hangs until the deadline"
    );
}

#[tokio::test(start_paused = true)]
async fn a_remote_fill_is_still_picked_up_within_one_poll() {
    let backend = Timed::new();
    backend.st().remote_holds = true;
    let cache = backend.client();
    let t0 = Instant::now();

    // Polling starts once the contested lock call returns; the remote fill
    // lands 300 ms after that.
    let polling_from = GET + LOCK;
    let lands = polling_from + 300;
    let remote_fill = async {
        tokio::time::sleep(ms(lands)).await;
        let bytes = serialize_value(&InteropValue::from(90_u64)).unwrap();
        backend.st().store.insert(fill_key(9), bytes);
    };
    let (value, ()) = tokio::join!(fill(&cache, 9), remote_fill);
    assert_eq!(value.unwrap(), 90);
    let picked_up = since(t0);
    println!("remote fill landing at {lands} ms picked up at {picked_up} ms");
    // The first poll's GET (+100 to +302) reads after the fill lands at +300.
    assert_eq!(picked_up, polling_from + POLL_INTERVAL + GET);
}

// ── Counters: one outcome per call, however often it re-polls ───────────────

/// `(l1_hits, l2_hits, misses)` of the client's read counters.
fn outcomes(cache: &CacheKit) -> (u64, u64, u64) {
    let s = cache.stats();
    (s.l1_hits, s.l2_hits, s.misses)
}

#[tokio::test(start_paused = true)]
async fn contested_call_that_finds_the_remote_fill_counts_one_l2_hit() {
    let backend = Timed::new();
    backend.st().remote_holds = true;
    let cache = backend.client();

    // Lands after several empty polls.
    let remote_fill = async {
        tokio::time::sleep(ms(GET + LOCK + 1_000)).await;
        let bytes = serialize_value(&InteropValue::from(120_u64)).unwrap();
        backend.st().store.insert(fill_key(12), bytes);
    };
    let (value, ()) = tokio::join!(fill(&cache, 12), remote_fill);
    assert_eq!(value.unwrap(), 120);
    assert!(
        ORIGIN_STARTED.get().is_none(),
        "the follower never computes"
    );
    // The first read and at least two polls missed before one found it.
    assert!(backend.gets() >= 4, "{} GETs", backend.gets());
    assert_eq!(outcomes(&cache), (0, 1, 0));
}

#[tokio::test(start_paused = true)]
async fn contested_call_that_times_out_and_computes_counts_one_miss() {
    let backend = Timed::new();
    backend.st().remote_holds = true; // another process leads and never fills
    let cache = backend.client();

    assert_eq!(fill(&cache, 13).await.unwrap(), 130);
    assert_eq!(backend.gets(), 17, "the first read and 16 polls all missed");
    assert_eq!(outcomes(&cache), (0, 0, 1));
}

#[tokio::test(start_paused = true)]
async fn local_follower_counts_one_hit_and_its_leader_one_miss() {
    let backend = Timed::new();
    let cache = backend.client();

    let follower = async {
        tokio::task::yield_now().await;
        fill(&cache, 14).await.unwrap()
    };
    let (leader, follower) = tokio::join!(fill(&cache, 14), follower);
    assert_eq!((leader.unwrap(), follower), (140, 140));
    // The follower's re-check is served by L1 when it is on, else by a GET.
    let want = if cfg!(feature = "l1") {
        (1, 0, 1)
    } else {
        (0, 1, 1)
    };
    assert_eq!(outcomes(&cache), want);
}

// ── distributed_lock = false: in-process dedup only ──────────────────────────

#[tokio::test(start_paused = true)]
async fn opted_out_cold_miss_sends_no_lock_or_unlock() {
    let backend = Timed::new();
    let t0 = Instant::now();
    assert_eq!(fill_unlocked(&backend.client(), 16).await.unwrap(), 160);
    let returned = Instant::now();

    // Against the lock-on leader above: no LOCK leg, and no inline UNLOCK.
    println!("opted-out cold miss: {} ms", since(t0));
    assert_eq!(since(t0), GET + ORIGIN + SET);
    assert_eq!(backend.ops_by(returned), ["get", "set"]);

    // Nothing is sent after the call returns either.
    tokio::time::sleep(ms(FILL_LOCK_TIMEOUT)).await;
    assert_eq!(backend.count(&["lock", "unlock"]), 0);
}

#[tokio::test(start_paused = true)]
async fn opted_out_concurrent_misses_run_the_body_once_and_set_once() {
    let backend = Timed::new();
    let cache = backend.client();

    let values = tokio::join!(
        fill_unlocked(&cache, 17),
        fill_unlocked(&cache, 17),
        fill_unlocked(&cache, 17),
        fill_unlocked(&cache, 17),
        fill_unlocked(&cache, 17),
    );
    let values = [values.0, values.1, values.2, values.3, values.4].map(Result::unwrap);
    assert_eq!(values, [170; 5]);
    assert_eq!(UNLOCKED_RUNS.get(), 1, "the body ran more than once");

    tokio::time::sleep(ms(FILL_LOCK_TIMEOUT)).await;
    assert_eq!(backend.count(&["set"]), 1);
    assert_eq!(backend.count(&["lock", "unlock"]), 0);
}

/// A holder that found the lease contested and let go without a fill leaves
/// a stand-down note. A locking cold miss queued behind it contests the lease;
/// an opted-out one computes without a lock call.
#[tokio::test(start_paused = true)]
async fn opted_out_follower_does_not_contest_the_lease_after_a_stand_down() {
    let backend = Timed::new();
    backend.st().remote_holds = true;
    let cache = backend.client();

    let held = cache.single_flight(&fill_key(18)).await;
    assert_eq!(
        backend.count(&["lock", "unlock"]),
        1,
        "the holder's contested lock"
    );
    let holder = async move {
        // Let go once the opted-out call has missed and queued behind it.
        tokio::time::sleep(ms(GET + 10)).await;
        drop(held); // stands down without a fill
    };
    let (value, ()) = tokio::join!(fill_unlocked(&cache, 18), holder);

    assert_eq!(value.unwrap(), 180);
    assert_eq!(UNLOCKED_RUNS.get(), 1);
    assert_eq!(
        backend.count(&["lock", "unlock"]),
        1,
        "the opted-out follower sent a lock call"
    );
}

/// An opted-out leader holds no lease, so when it fills nothing, a locking
/// cold miss queued behind it contests the lease before computing: another
/// process may be filling under it.
#[tokio::test(start_paused = true)]
async fn locking_follower_contests_the_lease_after_an_opted_out_leader_fails() {
    let backend = Timed::new();
    let cache = backend.client();

    let held = cache.__local_single_flight(&fill_key(19)).await;
    let holder = async move {
        // Let go once the locking call has missed and queued behind it.
        tokio::time::sleep(ms(GET + 10)).await;
        drop(held); // fills nothing
    };
    let (value, ()) = tokio::join!(fill(&cache, 19), holder);

    assert_eq!(value.unwrap(), 190);
    let ops = backend.ops_by(Instant::now());
    let lock = ops.iter().position(|op| *op == "lock");
    let set = ops.iter().position(|op| *op == "set");
    assert!(
        lock.is_some() && lock < set,
        "the follower computed without contesting the lease: {ops:?}"
    );
}

// ── One round trip: a backend that reads and locks together ─────────────────

/// A locking cold miss on a backend that reads and locks in one round trip
/// reaches the body after that one call, where a GET and then a lock call
/// take two.
#[tokio::test(start_paused = true)]
async fn combined_cold_miss_reaches_the_body_after_one_round_trip() {
    let backend = Timed::combining();
    let cache = backend.client();
    let t0 = Instant::now();

    assert_eq!(fill(&cache, 20).await.unwrap(), 200);
    let returned = Instant::now();
    let started = origin_started();

    println!(
        "combined cold miss: body starts at {} ms ({} ms with a GET and a lock call)",
        (started - t0).as_millis(),
        GET + LOCK
    );
    assert_eq!(started - t0, ms(GET));
    assert_eq!(backend.ops_by(started), ["get_or_lock"]);
    let want: &[&str] = if DETACHED {
        &["get_or_lock", "set"]
    } else {
        &["get_or_lock", "set", "unlock"]
    };
    assert_eq!(backend.ops_by(returned), want);

    // The lock it took is still released.
    tokio::time::sleep(ms(UNLOCK + 1)).await;
    assert_eq!(backend.count(&["unlock"]), 1);
    assert_eq!(backend.count(&["get", "lock"]), 0);
}

/// A hit is the one call: no lock is taken, and nothing is sent after it.
#[tokio::test(start_paused = true)]
async fn combined_hit_takes_no_lock() {
    let backend = Timed::combining();
    let bytes = serialize_value(&InteropValue::from(210_u64)).unwrap();
    backend.st().store.insert(fill_key(21), bytes);
    let cache = backend.client();
    let t0 = Instant::now();

    assert_eq!(fill(&cache, 21).await.unwrap(), 210);
    assert_eq!(since(t0), GET);
    assert!(ORIGIN_STARTED.get().is_none(), "a hit runs no body");
    assert_eq!(outcomes(&cache), (0, 1, 0));

    tokio::time::sleep(ms(FILL_LOCK_TIMEOUT)).await;
    assert_eq!(backend.ops_by(Instant::now()), ["get_or_lock"]);
}

/// A detached unlock still pending when the key misses again is sent before
/// the combined call, which is then granted instead of contesting this
/// client's own lease.
#[tokio::test(start_paused = true)]
async fn combined_re_miss_sends_the_pending_unlock_first() {
    let mut backend = Timed::combining();
    backend.unlock_ms = 1_000;
    let cache = backend.client();

    assert_eq!(fill(&cache, 22).await.unwrap(), 220);
    cache.delete(&fill_key(22)).await.unwrap();

    let t1 = Instant::now();
    assert_eq!(fill(&cache, 22).await.unwrap(), 220);
    let took = since(t1);
    let ops = backend.ops_between(t1, Instant::now());

    // Detached: the re-call re-sends the unlock in flight, and both land
    // before its combined call. Inline: the leader returned after its unlock.
    let (want_ms, want_ops) = if DETACHED {
        (
            1_000 + GET + ORIGIN + SET,
            vec!["unlock", "unlock", "get_or_lock", "set"],
        )
    } else {
        (
            GET + ORIGIN + SET + 1_000,
            vec!["get_or_lock", "set", "unlock"],
        )
    };
    assert_eq!(ops, want_ops);
    assert_eq!(took, want_ms);
}

/// A contested combined call polls with plain GETs, like a contested lock
/// call, until the lock timeout measured from its own start.
#[tokio::test(start_paused = true)]
async fn combined_contested_call_polls_until_the_deadline() {
    let backend = Timed::combining();
    backend.st().remote_holds = true; // another process leads and never fills
    let cache = backend.client();
    let t0 = Instant::now();

    assert_eq!(fill(&cache, 23).await.unwrap(), 230);
    let computed = origin_started() - t0;

    println!(
        "combined, contested, no fill: computes at {} ms with {} poll GETs",
        computed.as_millis(),
        backend.gets()
    );
    assert_eq!(computed, ms(FILL_LOCK_TIMEOUT));
    assert_eq!(backend.count(&["get_or_lock"]), 1);
    assert_eq!(backend.count(&["lock"]), 0);
    assert!(backend.gets() > 0, "a contested call polls");
}

/// A same-key call that finds the flight held reads with a plain GET and
/// queues behind it, as before: it never waits for the flight to read.
#[tokio::test(start_paused = true)]
async fn combined_local_follower_reads_plainly_and_queues() {
    let backend = Timed::combining();
    let cache = backend.client();

    let follower = async {
        tokio::task::yield_now().await;
        fill(&cache, 25).await.unwrap()
    };
    let (leader, follower) = tokio::join!(fill(&cache, 25), follower);
    assert_eq!((leader.unwrap(), follower), (250, 250));

    let recheck = usize::from(!cfg!(feature = "l1"));
    assert_eq!(backend.count(&["get_or_lock"]), 1, "the leader's");
    assert_eq!(backend.count(&["get"]), 1 + recheck, "the follower's");
    assert_eq!(backend.count(&["lock"]), 0);
    assert_eq!(backend.count(&["set"]), 1, "one fill");
}

/// A combined call the server refuses took no lock (a full or read-only
/// server, scripting denied): the cold miss reads and locks in two calls, as
/// on a backend that does not combine, instead of failing the call.
#[tokio::test(start_paused = true)]
async fn refused_combined_call_falls_back_to_a_read_and_a_lock_call() {
    let backend = Timed::combining();
    backend.st().fail_combined.push(BackendErrorKind::Permanent);
    let cache = backend.client();

    assert_eq!(fill(&cache, 26).await.unwrap(), 260);
    let returned = Instant::now();
    let want: &[&str] = if DETACHED {
        &["get_or_lock", "get", "lock", "set"]
    } else {
        &["get_or_lock", "get", "lock", "set", "unlock"]
    };
    assert_eq!(backend.ops_by(returned), want);
}

/// A combined call that timed out may have taken the lock, so it is neither
/// retried nor followed by a lock call: the cold miss re-reads with a plain
/// GET and, on a miss, leads without the lock.
#[tokio::test(start_paused = true)]
async fn timed_out_combined_call_leads_without_the_lock() {
    let backend = Timed::combining();
    backend.st().fail_combined.push(BackendErrorKind::Timeout);
    let cache = backend.client();

    assert_eq!(fill(&cache, 27).await.unwrap(), 270);
    tokio::time::sleep(ms(FILL_LOCK_TIMEOUT)).await;
    assert_eq!(
        backend.ops_by(Instant::now()),
        ["get_or_lock", "get", "set"]
    );
}

/// A combined call lost to a connection reset on a key that holds a value
/// does not cost the value: the plain re-read serves it, and the body does
/// not run.
#[tokio::test(start_paused = true)]
async fn transient_combined_call_on_a_held_key_serves_the_value() {
    let backend = Timed::combining();
    let bytes = serialize_value(&InteropValue::from(280_u64)).unwrap();
    backend.st().store.insert(fill_key(28), bytes);
    backend.st().fail_combined.push(BackendErrorKind::Transient);
    let cache = backend.client();

    assert_eq!(fill(&cache, 28).await.unwrap(), 280);
    assert!(ORIGIN_STARTED.get().is_none(), "a hit runs no body");
    assert_eq!(outcomes(&cache), (0, 1, 0));
    tokio::time::sleep(ms(FILL_LOCK_TIMEOUT)).await;
    assert_eq!(backend.ops_by(Instant::now()), ["get_or_lock", "get"]);
}

/// A secure function has no fail-open arm, so a lost combined call must not
/// reach its caller: the plain re-read serves the stored ciphertext.
#[cfg(feature = "encryption")]
#[tokio::test(start_paused = true)]
async fn transient_combined_call_on_a_held_key_serves_a_secure_call() {
    #[cachekit(client = cache, ttl = 600, interop = "sealed", namespace = "timing", secure)]
    async fn sealed(cache: &CacheKit, id: u64) -> Result<u64, CachekitError> {
        SEALED_RUNS.set(SEALED_RUNS.get() + 1);
        Ok(id * 10)
    }
    thread_local! {
        static SEALED_RUNS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    }

    let backend = Timed::combining();
    #[cfg(not(feature = "unsync"))]
    let shared: SharedBackend = Arc::new(backend.clone());
    #[cfg(feature = "unsync")]
    let shared: SharedBackend = std::rc::Rc::new(backend.clone());
    let cache = CacheKit::builder()
        .backend(shared)
        .encryption_from_bytes(&[7u8; 32], "default")
        .expect("encryption configures")
        .no_l1()
        .build()
        .expect("client builds");

    assert_eq!(sealed(&cache, 29).await.unwrap(), 290, "the fill");
    backend.st().fail_combined.push(BackendErrorKind::Transient);
    assert_eq!(sealed(&cache, 29).await.unwrap(), 290, "the re-read's hit");
    assert_eq!(SEALED_RUNS.get(), 1, "the body ran for the fill only");
}

/// One connection reset under 5 concurrent cold reads does not open the
/// breaker (threshold 5): a lost combined call is not a health sample, and
/// each re-read that answers is a success.
#[tokio::test(start_paused = true)]
async fn transient_combined_calls_leave_the_breaker_closed() {
    let backend = Timed::combining();
    backend.st().fail_combined = vec![BackendErrorKind::Transient; 5];
    #[cfg(not(feature = "unsync"))]
    let shared: SharedBackend = Arc::new(backend.clone());
    #[cfg(feature = "unsync")]
    let shared: SharedBackend = std::rc::Rc::new(backend.clone());
    let cache = CacheKit::builder()
        .backend(shared)
        .reliability(cachekit::reliability::ReliabilityConfig::default())
        .build()
        .expect("client builds");

    let reads = tokio::join!(
        fill(&cache, 40),
        fill(&cache, 41),
        fill(&cache, 42),
        fill(&cache, 43),
        fill(&cache, 44),
    );
    assert_eq!(
        [reads.0, reads.1, reads.2, reads.3, reads.4].map(Result::unwrap),
        [400, 410, 420, 430, 440]
    );
    assert_eq!(backend.count(&["get_or_lock"]), 5);
    assert!(
        backend.st().fail_combined.is_empty(),
        "each combined call failed"
    );
    assert_eq!(
        cache.circuit_state(),
        Some(cachekit::reliability::CircuitState::Closed)
    );
}

/// `distributed_lock = false` reads with a plain GET even where the backend
/// could combine, so it still sends no lock.
#[tokio::test(start_paused = true)]
async fn opted_out_cold_miss_never_combines() {
    let backend = Timed::combining();
    assert_eq!(fill_unlocked(&backend.client(), 24).await.unwrap(), 240);
    tokio::time::sleep(ms(FILL_LOCK_TIMEOUT)).await;
    assert_eq!(backend.ops_by(Instant::now()), ["get", "set"]);
}

// ── The leader's runtime idles or goes away before the unlock is sent ───────

fn current_thread() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime builds")
}

/// One client shared by two current_thread runtimes. The leader's runtime
/// sits idle after its call, so its spawned unlock never runs. A re-miss on
/// the other runtime must not wait for that task: it sends the unlock itself
/// and leads. Real clock, so the bound is loose.
#[test]
fn re_miss_does_not_wait_on_an_unlock_whose_runtime_idles() {
    let backend = Timed::new();
    let cache = backend.client();
    let idle = current_thread();
    idle.block_on(async { assert_eq!(fill(&cache, 10).await.unwrap(), 100) });
    current_thread().block_on(async {
        cache.delete(&fill_key(10)).await.unwrap();
        let gets = backend.gets();
        let t = Instant::now();
        let value = tokio::time::timeout(Duration::from_secs(4), fill(&cache, 10))
            .await
            .expect("the re-miss must not wait on an idle runtime's task");
        assert_eq!(value.unwrap(), 100);
        println!(
            "re-miss beside an idle runtime: {} ms, {} GETs",
            t.elapsed().as_millis(),
            backend.gets() - gets
        );
        assert_eq!(backend.gets() - gets, 1, "led without polling");
    });
    drop(idle);
}

/// The leader's runtime is dropped right after its call (a runtime per
/// call), cancelling the spawned unlock before it is sent. A re-miss must
/// still find the unsent unlock, send it, and lead.
#[test]
fn re_miss_after_the_leaders_runtime_is_dropped_sends_the_unlock_and_leads() {
    let backend = Timed::new();
    let cache = backend.client();
    {
        let per_call = tokio::runtime::Runtime::new().expect("runtime builds");
        per_call.block_on(async { assert_eq!(fill(&cache, 11).await.unwrap(), 110) });
    }
    current_thread().block_on(async {
        cache.delete(&fill_key(11)).await.unwrap();
        let gets = backend.gets();
        let t = Instant::now();
        assert_eq!(fill(&cache, 11).await.unwrap(), 110);
        println!(
            "re-miss after the runtime drop: {} ms, {} GETs, {} unlocks",
            t.elapsed().as_millis(),
            backend.gets() - gets,
            backend.count(&["unlock"])
        );
        assert_eq!(backend.gets() - gets, 1, "led without polling");
    });
}

/// Open file descriptors of this process (Linux).
fn open_fds() -> Option<usize> {
    Some(std::fs::read_dir("/proc/self/fd").ok()?.count())
}

/// A runtime per call, dropped right after it (a sync wrapper's shape),
/// with the unlock never sent: nothing the client keeps for that unlock may
/// keep the dropped runtime, and its file descriptors, alive.
#[test]
fn dropped_per_call_runtimes_release_their_file_descriptors() {
    let Some(before) = open_fds() else {
        return; // no /proc: nothing to count
    };
    let mut backend = Timed::new();
    backend.instant = true;
    let cache = backend.client();
    for id in 100..200 {
        current_thread().block_on(async { assert_eq!(fill(&cache, id).await.unwrap(), id * 10) });
    }
    let after = open_fds().expect("counted before");
    println!("100 per-call runtimes: {before} -> {after} open fds");
    // The count is process-wide and other tests run in parallel; the leak
    // this guards against held about 180 fds per 100 calls.
    assert!(after < before + 100, "fds retained: {before} -> {after}");
}

// ── write_behind = true: the SET leaves the caller's path ────────────────────

thread_local! {
    /// How many times a write-behind body ran on this test's thread.
    static BEHIND_RUNS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

/// `fill` with write-behind, under the same key.
#[cachekit(client = cache, ttl = 600, interop = "fill", namespace = "timing", write_behind = true)]
async fn fill_behind(cache: &CacheKit, id: u64) -> Result<u64, CachekitError> {
    BEHIND_RUNS.set(BEHIND_RUNS.get() + 1);
    tokio::time::sleep(ms(ORIGIN)).await;
    Ok(id * 10)
}

/// [`fill_behind`] without the distributed fill lock.
#[cachekit(
    client = cache,
    ttl = 600,
    interop = "fill",
    namespace = "timing",
    distributed_lock = false,
    write_behind = true
)]
async fn fill_behind_unlocked(cache: &CacheKit, id: u64) -> Result<u64, CachekitError> {
    tokio::time::sleep(ms(ORIGIN)).await;
    Ok(id * 10)
}

/// The caller's wait for one cold miss of `call` on a fresh backend, and the
/// calls it waited for. Then asserts the fill reached L2, its SET was sent
/// once, and any unlock followed it.
async fn caller_wait<F: AsyncFn(&CacheKit) -> u64>(
    l1: bool,
    call: F,
    id: u64,
) -> (u64, Vec<&'static str>) {
    let backend = Timed::new();
    let builder = backend.builder();
    let cache = if l1 { builder } else { builder.no_l1() }
        .build()
        .expect("client builds");
    cache.__assume_driven_runtime();
    let t0 = Instant::now();
    assert_eq!(call(&cache).await, id * 10);
    let wait = (since(t0), backend.ops_by(Instant::now()));

    tokio::time::sleep(ms(SET + UNLOCK + 1)).await;
    assert!(backend.st().store.contains_key(&fill_key(id)), "L2 filled");
    let sent = backend.ops_by(Instant::now());
    let at = |op| sent.iter().position(|o| *o == op);
    assert_eq!(backend.count(&["set"]), 1, "{sent:?}");
    assert!(at("unlock").is_none_or(|u| Some(u) > at("set")), "{sent:?}");
    assert_eq!(backend.count(&["lock"]), backend.count(&["unlock"]));
    wait
}

/// The opt-in takes exactly one SET off the caller's path where a mutation
/// guard exists, and changes nothing where none does: `no_l1()` here, and no
/// `l1` feature or `unsync` in the other builds.
#[tokio::test(start_paused = true)]
async fn write_behind_saves_exactly_the_set_where_a_guard_exists() {
    for l1 in [true, false] {
        let sync = caller_wait(l1, async |c: &CacheKit| fill(c, 40).await.unwrap(), 40).await;
        let behind = caller_wait(
            l1,
            async |c: &CacheKit| fill_behind(c, 40).await.unwrap(),
            40,
        )
        .await;
        println!("locked leader, L1 {l1}: {sync:?} -> write-behind {behind:?}");
        if l1 && DETACHED {
            assert_eq!(behind, (sync.0 - SET, vec!["get", "lock"]));
        } else {
            assert_eq!(behind, sync);
        }

        let sync = caller_wait(
            l1,
            async |c: &CacheKit| fill_unlocked(c, 41).await.unwrap(),
            41,
        )
        .await;
        let behind = caller_wait(
            l1,
            async |c: &CacheKit| fill_behind_unlocked(c, 41).await.unwrap(),
            41,
        )
        .await;
        println!("unlocked leader, L1 {l1}: {sync:?} -> write-behind {behind:?}");
        if l1 && DETACHED {
            assert_eq!(behind, (sync.0 - SET, vec!["get"]));
        } else {
            assert_eq!(behind, sync);
        }
    }
}

/// A secure fill goes behind too, and both layers hold ciphertext.
#[cfg(feature = "encryption")]
#[tokio::test(start_paused = true)]
async fn secure_write_behind_saves_the_set_and_stores_ciphertext() {
    #[cachekit(
        client = cache,
        ttl = 600,
        interop = "sealed_behind",
        namespace = "timing",
        secure,
        write_behind = true
    )]
    async fn sealed(cache: &CacheKit, text: &str) -> Result<String, CachekitError> {
        Ok(text.to_owned())
    }
    let backend = Timed::new();
    let cache = backend
        .builder()
        .encryption_from_bytes(&[7u8; 32], "default")
        .expect("encryption configures")
        .build()
        .expect("client builds");
    cache.__assume_driven_runtime();
    let t0 = Instant::now();
    assert_eq!(sealed(&cache, "plaintext").await.unwrap(), "plaintext");
    let inline = if DETACHED { 0 } else { SET + UNLOCK };
    assert_eq!(since(t0), GET + LOCK + inline);
    assert_eq!(sealed(&cache, "plaintext").await.unwrap(), "plaintext");

    tokio::time::sleep(ms(SET + 1)).await;
    let key = interop_key(
        "timing",
        "sealed_behind",
        &[InteropValue::from("plaintext")],
    )
    .unwrap();
    let stored = backend.st().store.get(&key).cloned().expect("L2 filled");
    assert!(!stored.windows(9).any(|w| w == b"plaintext"));
}

/// An `Err` is never cached, and its unlock stays inline.
#[tokio::test(start_paused = true)]
async fn write_behind_err_result_sends_no_set() {
    #[cachekit(client = cache, ttl = 600, interop = "fail", namespace = "timing", write_behind = true)]
    async fn fail_behind(cache: &CacheKit, id: u64) -> Result<u64, CachekitError> {
        Err(CachekitError::Config(format!("origin {id} failed")))
    }
    let backend = Timed::new();
    assert!(fail_behind(&backend.driven(), 42).await.is_err());
    assert_eq!(backend.ops_by(Instant::now()), ["get", "lock", "unlock"]);
}

/// A call that cannot be polled by tokio: no runtime, so nothing would send a
/// spawned SET. It stays inline and is never dropped.
#[test]
fn write_behind_without_a_runtime_writes_inline() {
    #[cachekit(client = cache, ttl = 600, interop = "fill", namespace = "timing", write_behind = true)]
    async fn bare(cache: &CacheKit, id: u64) -> Result<u64, CachekitError> {
        Ok(id * 10)
    }
    /// Answers every call at once, with no tokio timer.
    #[derive(Default)]
    struct Bare(Arc<Mutex<HashMap<String, Vec<u8>>>>);
    #[cfg_attr(not(feature = "unsync"), async_trait)]
    #[cfg_attr(feature = "unsync", async_trait(?Send))]
    impl Backend for Bare {
        async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, BackendError> {
            Ok(self.0.lock().unwrap().get(key).cloned())
        }
        async fn set(
            &self,
            key: &str,
            value: Vec<u8>,
            _ttl: Option<Duration>,
        ) -> Result<(), BackendError> {
            self.0.lock().unwrap().insert(key.to_owned(), value);
            Ok(())
        }
        async fn delete(&self, key: &str) -> Result<bool, BackendError> {
            Ok(self.0.lock().unwrap().remove(key).is_some())
        }
        async fn exists(&self, key: &str) -> Result<bool, BackendError> {
            Ok(self.0.lock().unwrap().contains_key(key))
        }
        async fn health(&self) -> Result<HealthStatus, BackendError> {
            Err(BackendError::permanent("unused"))
        }
    }
    let store = Arc::default();
    let bare_backend = Bare(Arc::clone(&store));
    #[cfg(not(feature = "unsync"))]
    let shared: SharedBackend = Arc::new(bare_backend);
    #[cfg(feature = "unsync")]
    let shared: SharedBackend = std::rc::Rc::new(bare_backend);
    let cache = CacheKit::builder().backend(shared).build().unwrap();

    let call = std::pin::pin!(bare(&cache, 43));
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    let std::task::Poll::Ready(value) = std::future::Future::poll(call, &mut cx) else {
        panic!("nothing to wait for");
    };
    assert_eq!(value.unwrap(), 430);
    assert!(store.lock().unwrap().contains_key(&fill_key(43)));
}

/// The rest needs the guard and the spawned write.
#[cfg(all(feature = "l1", not(feature = "unsync")))]
mod behind {
    use super::*;

    /// Leader and same-key local follower both return at the L1 write.
    #[tokio::test(start_paused = true)]
    async fn local_follower_reads_l1_without_waiting_for_the_set() {
        let backend = Timed::new();
        let cache = backend.driven();
        let t0 = Instant::now();
        let timed = async || (fill_behind(&cache, 50).await.unwrap(), since(t0));
        let follower = async {
            tokio::task::yield_now().await;
            timed().await
        };
        let (leader, follower) = tokio::join!(timed(), follower);
        println!("write-behind leader {leader:?}, local follower {follower:?}");
        assert_eq!(leader, (500, GET + LOCK + ORIGIN));
        assert_eq!(follower, leader);
        assert_eq!(BEHIND_RUNS.get(), 1);
        assert_eq!(backend.count(&["set"]), 0, "both returned before the SET");
    }

    /// Another process that misses during the background SET contests the
    /// lock, polls, and finds the fill: the lease frees only after the SET.
    #[tokio::test(start_paused = true)]
    async fn a_remote_waiter_sees_the_fill_before_the_lock_frees() {
        let backend = Timed::new();
        let (here, elsewhere) = (backend.driven(), backend.driven());
        let remote = async {
            tokio::time::sleep(ms(LOCK)).await;
            fill_behind(&elsewhere, 51).await.unwrap()
        };
        let (a, b) = tokio::join!(fill_behind(&here, 51), remote);
        assert_eq!((a.unwrap(), b), (510, 510));
        assert_eq!(BEHIND_RUNS.get(), 1, "the remote waiter never computes");
        assert_eq!(backend.count(&["set"]), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_background_set_leaves_no_l1_entry_and_unlocks() {
        let mut backend = Timed::new();
        backend.set_fails = true;
        let cache = backend.driven();
        assert_eq!(fill_behind(&cache, 52).await.unwrap(), 520);
        assert_eq!(cache.l1_entry_count(), Some(1), "in L1 at return");

        tokio::time::sleep(ms(SET + 1)).await;
        assert_eq!(cache.l1_entry_count(), Some(0), "the failed SET removes it");
        // A re-miss sends the unanswered unlock itself and leads.
        let gets = backend.gets();
        assert_eq!(fill_behind(&cache, 52).await.unwrap(), 520);
        assert_eq!(BEHIND_RUNS.get(), 2);
        assert_eq!(backend.gets() - gets, 1, "led without polling");
    }

    /// The newer write waits for the failing SET, so its entry survives it.
    #[tokio::test(start_paused = true)]
    async fn a_failed_background_set_spares_a_newer_l1_entry() {
        let mut backend = Timed::new();
        backend.set_fails = true;
        let cache = backend.driven();
        assert_eq!(fill_behind(&cache, 53).await.unwrap(), 530);
        // A read that finds L2 holding a newer value backfills L1.
        let bytes = serialize_value(&InteropValue::from(7_u64)).unwrap();
        backend.st().store.insert(fill_key(53), bytes);
        tokio::time::sleep(ms(SET + 1)).await;
        assert_eq!(fill_behind(&cache, 53).await.unwrap(), 7);
        tokio::time::sleep(ms(UNLOCK + SET)).await;
        assert_eq!(cache.l1_entry_count(), Some(1));
    }

    /// A delete or set issued after return, by the client or a clone, runs
    /// after the pending SET and wins in both layers.
    #[tokio::test(start_paused = true)]
    async fn a_later_delete_or_set_wins() {
        let backend = Timed::new();
        let cache = backend.driven();
        for (id, deleter) in [(54, cache.clone()), (55, cache.clone())] {
            let by = if id == 54 { &cache } else { &deleter };
            assert_eq!(fill_behind(&cache, id).await.unwrap(), id * 10);
            assert!(by.delete(&fill_key(id)).await.unwrap(), "after the SET");
            tokio::time::sleep(ms(1_000)).await;
            assert!(!backend.st().store.contains_key(&fill_key(id)), "L2");
            assert_eq!(cache.l1_entry_count(), Some(0), "L1");
        }

        assert_eq!(fill_behind(&cache, 56).await.unwrap(), 560);
        cache.set(&fill_key(56), &1_u64).await.unwrap();
        tokio::time::sleep(ms(1_000)).await;
        let want = serialize_value(&InteropValue::from(1_u64)).unwrap();
        assert_eq!(backend.st().store.get(&fill_key(56)), Some(&want));
        assert_eq!(fill_behind(&cache, 56).await.unwrap(), 1);
    }

    /// The documented cost: a delete from another process (here a separately
    /// built client) does not wait for the SET, which then lands after it.
    #[tokio::test(start_paused = true)]
    async fn another_clients_delete_is_overtaken_by_the_pending_set() {
        let backend = Timed::new();
        let (here, elsewhere) = (backend.driven(), backend.driven());
        assert_eq!(fill_behind(&here, 57).await.unwrap(), 570);
        elsewhere.delete(&fill_key(57)).await.unwrap();
        assert!(!backend.st().store.contains_key(&fill_key(57)));
        tokio::time::sleep(ms(SET + 1)).await;
        assert!(backend.st().store.contains_key(&fill_key(57)));
    }

    /// 65 concurrent misses: 64 go behind, and the one that finds the queue
    /// full waits for its own SET, as without the option.
    #[tokio::test(start_paused = true)]
    async fn a_full_queue_writes_on_the_callers_path() {
        let backend = Timed::new();
        let cache = backend.driven();
        let t0 = Instant::now();
        let mut calls = tokio::task::JoinSet::new();
        for id in 100..165 {
            let cache = cache.clone();
            calls.spawn(async move {
                assert_eq!(fill_behind(&cache, id).await.unwrap(), id * 10);
                since(t0)
            });
        }
        let waits = calls.join_all().await;
        let behind = GET + LOCK + ORIGIN;
        let count = |want| waits.iter().filter(|w| **w == want).count();
        assert_eq!((count(behind), count(behind + SET)), (64, 1), "{waits:?}");

        tokio::time::sleep(ms(SET + UNLOCK + 1)).await;
        assert_eq!(backend.count(&["set"]), 65, "no write is dropped");
        let t1 = Instant::now();
        assert_eq!(fill_behind(&cache, 165).await.unwrap(), 1_650);
        assert_eq!(since(t1), behind, "a drained queue takes writes again");
    }

    /// A fill whose L1 entry expires while its SET is in flight. A re-miss that
    /// locks with its first read has an unlock pending, and must not send it
    /// before the SET lands. (L1 expires on the real clock, the SET on the
    /// paused one.)
    #[tokio::test(start_paused = true)]
    async fn a_combined_re_miss_never_unlocks_before_the_set() {
        #[cachekit(client = cache, ttl = 1, interop = "fill", namespace = "timing", write_behind = true)]
        async fn brief(cache: &CacheKit, id: u64) -> Result<u64, CachekitError> {
            BEHIND_RUNS.set(BEHIND_RUNS.get() + 1);
            Ok(id * 10)
        }
        let backend = Timed::combining();
        let cache = backend.driven();
        assert_eq!(brief(&cache, 58).await.unwrap(), 580);
        assert_eq!(backend.count(&["set"]), 0, "the SET is pending");
        std::thread::sleep(ms(1_050));
        assert_eq!(brief(&cache, 58).await.unwrap(), 580);
        assert_eq!(BEHIND_RUNS.get(), 1, "the re-miss reads the landed SET");
        let ops = backend.ops_by(Instant::now());
        assert_eq!(ops[..2], ["get_or_lock", "set"], "{ops:?}");
        assert!(ops[2..].contains(&"unlock"), "{ops:?}");
    }

    /// An L1 that keeps nothing cannot serve the fill meanwhile, so the SET
    /// stays inline.
    #[tokio::test(start_paused = true)]
    async fn an_l1_that_drops_the_fill_writes_inline() {
        let backend = Timed::new();
        let cache = backend.builder().l1_capacity(0).build().unwrap();
        cache.__assume_driven_runtime();
        let t0 = Instant::now();
        assert_eq!(fill_behind(&cache, 61).await.unwrap(), 610);
        assert_eq!(since(t0), GET + LOCK + ORIGIN + SET);
        assert!(backend.st().store.contains_key(&fill_key(61)));
    }

    /// Nothing may drive a current_thread runtime after the call, so its SET
    /// stays inline, and a delete from another runtime never waits for it.
    #[test]
    fn an_idle_current_thread_runtime_never_blocks_a_later_delete() {
        let backend = Timed::new();
        let cache = backend.client();
        let idle = current_thread();
        idle.block_on(async { assert_eq!(fill_behind(&cache, 62).await.unwrap(), 620) });
        assert!(backend.st().store.contains_key(&fill_key(62)), "inline SET");
        delete_from_another_runtime(&cache, &backend, 62);
        drop(idle);
    }

    /// A multi_thread runtime's workers drive the SET though nothing blocks on
    /// the runtime any more, so a delete from another runtime waits for that
    /// SET alone, and wins.
    #[test]
    fn an_idle_multi_thread_runtime_still_lands_the_set() {
        let mut backend = Timed::new();
        backend.set_ms = 1_000;
        let cache = backend.client();
        let idle = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("runtime builds");
        idle.block_on(async { assert_eq!(fill_behind(&cache, 63).await.unwrap(), 630) });
        assert_eq!(backend.count(&["set"]), 0, "returned before the SET");
        delete_from_another_runtime(&cache, &backend, 63);
        assert_eq!(backend.count(&["set"]), 1, "the delete waited for the SET");
        drop(idle);
    }

    fn delete_from_another_runtime(cache: &CacheKit, backend: &Timed, id: u64) {
        current_thread().block_on(async {
            tokio::time::timeout(Duration::from_secs(10), cache.delete(&fill_key(id)))
                .await
                .expect("the delete must not wait on an idle runtime")
                .unwrap();
        });
        assert!(!backend.st().store.contains_key(&fill_key(id)), "L2");
        assert_eq!(cache.l1_entry_count(), Some(0), "L1");
    }

    /// The store's shorter bound still applies to the copy already in L1.
    #[tokio::test(start_paused = true)]
    async fn the_stores_write_bound_reaches_the_l1_copy() {
        for (fresh_for, kept) in [(Duration::ZERO, 0), (Duration::from_secs(9), 1)] {
            let mut backend = Timed::new();
            backend.fresh_for = Some(fresh_for);
            let cache = backend.driven();
            assert_eq!(fill_behind(&cache, 59).await.unwrap(), 590);
            assert_eq!(cache.l1_entry_count(), Some(1));
            tokio::time::sleep(ms(SET + 1)).await;
            assert_eq!(cache.l1_entry_count(), Some(kept), "{fresh_for:?}");
        }
    }

    /// The documented loss: the runtime is dropped right after the call, so
    /// the fill never reaches L2. L1 drops it too, and the next call sends the
    /// pending unlock and leads.
    #[test]
    fn a_dropped_runtime_loses_the_fill_from_both_layers() {
        let backend = Timed::new();
        let cache = backend.driven();
        current_thread().block_on(async {
            assert_eq!(fill_behind(&cache, 60).await.unwrap(), 600);
        });
        assert!(backend.st().store.is_empty(), "lost from L2");
        assert_eq!(cache.l1_entry_count(), Some(0), "and from L1");

        current_thread().block_on(async {
            let gets = backend.gets();
            assert_eq!(fill_behind(&cache, 60).await.unwrap(), 600);
            assert_eq!(backend.gets() - gets, 1, "led without polling");
        });
    }
}
