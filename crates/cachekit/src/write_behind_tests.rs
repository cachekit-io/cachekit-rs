//! Call-shape tests for `#[cachekit(write_behind = true)]` on tokio's paused
//! clock. Unit tests, because that clock needs a current_thread runtime, where
//! a fill goes behind only under the crate's test-only [`assume_driven`].
#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::print_stdout,
    clippy::unwrap_used
)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use tokio::time::Instant;

use cachekit::backend::{Backend, HealthStatus};
use cachekit::client::SharedBackend;
use cachekit::error::BackendError;
#[cfg(feature = "encryption")]
use cachekit::interop::interop_key;
#[cfg(any(feature = "encryption", all(feature = "l1", not(feature = "unsync"))))]
use cachekit::interop::InteropValue;
use cachekit::{cachekit, CacheKit, CachekitError};

#[path = "../tests/common/timed.rs"]
mod timed;
use timed::*;

/// Let fills on this test's own thread go behind on its current_thread runtime,
/// which the test keeps driving. A no-op in builds that never go behind.
fn assume_driven() {
    #[cfg(all(feature = "l1", not(feature = "unsync")))]
    crate::write_behind::ASSUME_DRIVEN.set(true);
}

fn driven(backend: &Timed) -> CacheKit {
    assume_driven();
    backend.client()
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
    assume_driven();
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
    assume_driven();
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
    assert!(fail_behind(&driven(&backend), 42).await.is_err());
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
    use cachekit::interop::serialize_value;

    fn current_thread() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime builds")
    }

    /// Leader and same-key local follower both return at the L1 write.
    #[tokio::test(start_paused = true)]
    async fn local_follower_reads_l1_without_waiting_for_the_set() {
        let backend = Timed::new();
        let cache = driven(&backend);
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
        let (here, elsewhere) = (driven(&backend), driven(&backend));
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
        let cache = driven(&backend);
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

    /// A set issued while the SET is pending waits for it, so the entry that set
    /// writes outlives the failure. Were the key free already, the set would
    /// finish first and the slower failure would remove its entry.
    #[tokio::test(start_paused = true)]
    async fn a_failed_background_set_spares_a_newer_l1_entry() {
        let backend = Timed::new();
        let cache = driven(&backend);
        backend.st().fail_next_set = Some(500);
        assert_eq!(fill_behind(&cache, 53).await.unwrap(), 530);
        cache.set(&fill_key(53), &7_u64).await.unwrap();
        tokio::time::sleep(ms(1_000)).await;
        assert_eq!(cache.l1_entry_count(), Some(1));
        assert_eq!(fill_behind(&cache, 53).await.unwrap(), 7);
    }

    /// A delete or set issued after return, by the client or a clone, runs
    /// after the pending SET and wins in both layers.
    #[tokio::test(start_paused = true)]
    async fn a_later_delete_or_set_wins() {
        let backend = Timed::new();
        let cache = driven(&backend);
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
        let (here, elsewhere) = (driven(&backend), driven(&backend));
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
        let cache = driven(&backend);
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
        let cache = driven(&backend);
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
        assume_driven();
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
            let cache = driven(&backend);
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
        let cache = driven(&backend);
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
