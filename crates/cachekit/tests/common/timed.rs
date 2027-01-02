//! The paused-clock harness: a backend whose calls take fixed virtual time,
//! and `#[cachekit]` functions over it. Shared by `fill_lock_timing_tests.rs`
//! and the crate's `write_behind_tests.rs`.
#![allow(dead_code, clippy::expect_used, clippy::unwrap_used)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use tokio::time::Instant;

use cachekit::backend::{Backend, Freshness, GetOrLock, HealthStatus, LockableBackend, WriteBound};
use cachekit::client::SharedBackend;
use cachekit::error::{BackendError, BackendErrorKind};
use cachekit::interop::{interop_key, InteropValue};
use cachekit::{cachekit, CacheKit, CacheKitBuilder, CachekitError};

/// The build releases a stored fill's lock without waiting for the unlock.
pub const DETACHED: bool = cfg!(all(feature = "l1", not(feature = "unsync")));

/// US p50 legs from the perf sweep (ms).
pub const GET: u64 = 202;
pub const LOCK: u64 = 179;
pub const ORIGIN: u64 = 50;
pub const SET: u64 = 190;
pub const UNLOCK: u64 = 112;

/// The contested-poll deadline: the 5 s fill lock timeout.
pub const FILL_LOCK_TIMEOUT: u64 = 5_000;
pub const POLL_INTERVAL: u64 = 100;

pub fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

// ── Fixed-latency lockable backend ───────────────────────────────────────────

#[derive(Default)]
pub struct State {
    pub store: HashMap<String, Vec<u8>>,
    /// Keys whose lock this process holds.
    pub held: std::collections::HashSet<String>,
    /// Another process holds every key's lock.
    pub remote_holds: bool,
    /// The next combined calls fail with these kinds after their round
    /// trip, one call each, last first.
    pub fail_combined: Vec<BackendErrorKind>,
    /// The next SET takes this much longer, then fails.
    pub fail_next_set: Option<u64>,
    /// Every completed backend call, with when it completed.
    pub ops: Vec<(&'static str, Instant)>,
    pub gets: u32,
}

#[derive(Clone)]
pub struct Timed {
    pub state: Arc<Mutex<State>>,
    pub unlock_ms: u64,
    pub set_ms: u64,
    pub set_fails: bool,
    /// GETs after this many hang for 30 s.
    pub hang_after_gets: Option<u32>,
    /// Every call returns at once.
    pub instant: bool,
    /// Reads and locks in one round trip (`get_or_lock`, a GET's latency),
    /// as a single-node Redis does.
    pub combines: bool,
    /// The store's bound on the writer's L1 copy, reported on every SET.
    pub fresh_for: Option<Duration>,
}

impl Timed {
    pub fn new() -> Self {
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

    pub fn combining() -> Self {
        Self {
            combines: true,
            ..Self::new()
        }
    }

    pub fn client(&self) -> CacheKit {
        self.builder().build().expect("client builds")
    }

    pub fn builder(&self) -> CacheKitBuilder {
        #[cfg(not(feature = "unsync"))]
        let shared: SharedBackend = Arc::new(self.clone());
        #[cfg(feature = "unsync")]
        let shared: SharedBackend = std::rc::Rc::new(self.clone());
        CacheKit::builder().backend(shared)
    }

    pub fn st(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    pub async fn leg(&self, op: &'static str, d: u64) {
        tokio::time::sleep(ms(if self.instant { 0 } else { d })).await;
        self.st().ops.push((op, Instant::now()));
    }

    /// Backend calls that completed by `t`, in order.
    pub fn ops_by(&self, t: Instant) -> Vec<&'static str> {
        self.ops_in(None, t)
    }

    /// Backend calls that completed after `from` and by `to`, in order.
    pub fn ops_between(&self, from: Instant, to: Instant) -> Vec<&'static str> {
        self.ops_in(Some(from), to)
    }

    /// No lower bound is `None`, not `now - <span>`: subtracting past the
    /// clock's origin panics where `Instant` is unsigned (Windows).
    pub fn ops_in(&self, from: Option<Instant>, to: Instant) -> Vec<&'static str> {
        self.st()
            .ops
            .iter()
            .filter(|(_, at)| from.is_none_or(|f| f < *at) && *at <= to)
            .map(|(op, _)| *op)
            .collect()
    }

    pub fn gets(&self) -> u32 {
        self.st().gets
    }

    /// Completed backend calls of any of these kinds.
    pub fn count(&self, kinds: &[&str]) -> usize {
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
        let fail = self.st().fail_next_set.take();
        self.leg("set", self.set_ms + fail.unwrap_or(0)).await;
        if self.set_fails || fail.is_some() {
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
    pub static ORIGIN_STARTED: std::cell::Cell<Option<Instant>> = const { std::cell::Cell::new(None) };
}

pub fn origin_started() -> Instant {
    ORIGIN_STARTED.get().expect("origin ran")
}

#[cachekit(client = cache, ttl = 600, interop = "fill", namespace = "timing")]
pub async fn fill(cache: &CacheKit, id: u64) -> Result<u64, CachekitError> {
    ORIGIN_STARTED.set(Some(Instant::now()));
    tokio::time::sleep(ms(ORIGIN)).await;
    Ok(id * 10)
}

#[cachekit(client = cache, ttl = 600, interop = "fail", namespace = "timing")]
pub async fn fail(cache: &CacheKit, id: u64) -> Result<u64, CachekitError> {
    tokio::time::sleep(ms(ORIGIN)).await;
    Err(CachekitError::Config(format!("origin {id} failed")))
}

thread_local! {
    /// How many times `fill_unlocked`'s body ran on this test's thread.
    pub static UNLOCKED_RUNS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

/// `fill` without the distributed fill lock, under the same key.
#[cachekit(
    client = cache,
    ttl = 600,
    interop = "fill",
    namespace = "timing",
    distributed_lock = false
)]
pub async fn fill_unlocked(cache: &CacheKit, id: u64) -> Result<u64, CachekitError> {
    UNLOCKED_RUNS.set(UNLOCKED_RUNS.get() + 1);
    tokio::time::sleep(ms(ORIGIN)).await;
    Ok(id * 10)
}

pub fn fill_key(id: u64) -> String {
    interop_key("timing", "fill", &[InteropValue::from(id)]).expect("key")
}

pub fn since(t0: Instant) -> u64 {
    u64::try_from(t0.elapsed().as_millis()).expect("fits")
}
