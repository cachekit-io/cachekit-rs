# Changelog

## [0.15.0](https://github.com/cachekit-io/cachekit-rs/compare/cachekit-rs-v0.14.0...cachekit-rs-v0.15.0) (2027-01-02)


### Features

* **macros:** opt-in write_behind for #[cachekit] cold misses (LAB-7130) ([#247](https://github.com/cachekit-io/cachekit-rs/issues/247)) ([c104831](https://github.com/cachekit-io/cachekit-rs/commit/c104831b15e03e370a49ce53f2408b3cc3fa2ab6))

## [0.14.0](https://github.com/cachekit-io/cachekit-rs/compare/cachekit-rs-v0.13.1...cachekit-rs-v0.14.0) (2026-11-07)


### ⚠ BREAKING CHANGES

* **telemetry:** report sampled L1 hit latency and add a telemetry off switch (LAB-12081) ([#221](https://github.com/cachekit-io/cachekit-rs/issues/221))

### Features

* **backend:** add a defaulted Backend::set_bytes so writes share one buffer (LAB-7175) ([#203](https://github.com/cachekit-io/cachekit-rs/issues/203)) ([d94a839](https://github.com/cachekit-io/cachekit-rs/commit/d94a839fdbd3dc8c5b18c63b48c5792dd08486fe))
* **backend:** add RedisBackendBuilder::disable_offline_queue (LAB-11726) ([#199](https://github.com/cachekit-io/cachekit-rs/issues/199)) ([6519615](https://github.com/cachekit-io/cachekit-rs/commit/6519615c44295859cca49372f6fe4f1e6457910e))
* **macros:** let #[cachekit] opt out of the distributed fill lock (LAB-7171) ([#201](https://github.com/cachekit-io/cachekit-rs/issues/201)) ([2358ae6](https://github.com/cachekit-io/cachekit-rs/commit/2358ae6e1221f7ecb53aede590d7986da8e20606))
* **telemetry:** report sampled L1 hit latency and add a telemetry off switch (LAB-12081) ([#221](https://github.com/cachekit-io/cachekit-rs/issues/221)) ([70c7ae9](https://github.com/cachekit-io/cachekit-rs/commit/70c7ae96f959246804b324a57f3a8e13e7113a29))


### Bug Fixes

* **deps:** pin cachekit-macros exactly so a newer macro never meets an older runtime (LAB-12165) ([b82a0a8](https://github.com/cachekit-io/cachekit-rs/commit/b82a0a8e8a6796101ffc179b69fdb8b9843170d7))
* **l1:** bound the writer's L1 copy by the PUT response's Fresh-For (LAB-12090) ([#224](https://github.com/cachekit-io/cachekit-rs/issues/224)) ([4faa7c7](https://github.com/cachekit-io/cachekit-rs/commit/4faa7c76d1efc9ac598b155cc894a8049045a52e))
* **l1:** time the writer's L1 bound from the PUT receipt, not from L1 insertion (LAB-12351) ([#226](https://github.com/cachekit-io/cachekit-rs/issues/226)) ([351509e](https://github.com/cachekit-io/cachekit-rs/commit/351509e664a37662ea1d0f34bffa7dad1f069517))
* **macros:** reject parameters in the reserved __ck/__CK prefix (LAB-12171) ([#223](https://github.com/cachekit-io/cachekit-rs/issues/223)) ([7546322](https://github.com/cachekit-io/cachekit-rs/commit/754632271cba9180638ab55e7a6263cabf7f6111))
* **memcached:** set socket timeouts on UDP and Unix-socket connections (LAB-11947) ([#204](https://github.com/cachekit-io/cachekit-rs/issues/204)) ([7efb4f3](https://github.com/cachekit-io/cachekit-rs/commit/7efb4f37d9e131e58a19b4ac0b2f11efcde0e1d2))
* **redis:** re-read with a retried GET when the combined read and lock is lost (LAB-12277) ([#225](https://github.com/cachekit-io/cachekit-rs/issues/225)) ([3517f01](https://github.com/cachekit-io/cachekit-rs/commit/3517f01a1278b813c4c44bf5f19430512645eb54))


### Performance Improvements

* **client:** build a namespaced key once per read, without format! (LAB-12105) ([#211](https://github.com/cachekit-io/cachekit-rs/issues/211)) ([7b1685f](https://github.com/cachekit-io/cachekit-rs/commit/7b1685f3b296c4200f21ef1436283c9cfd44b574))
* **flight:** sweep the mutation map on growth, not on every op (LAB-12106) ([#210](https://github.com/cachekit-io/cachekit-rs/issues/210)) ([c7e63f3](https://github.com/cachekit-io/cachekit-rs/commit/c7e63f3d3ea143ff0cc0bf5463aae7d64ef4deab))
* **l1:** an encrypted L1 hit walks its decrypted plaintext once (LAB-12915) ([e3a0123](https://github.com/cachekit-io/cachekit-rs/commit/e3a01230d64145f19e14b4e314c7631bf05e2e7a))
* **l1:** skip the decode-bounds walk on L1 hits already walked (LAB-12107) ([#214](https://github.com/cachekit-io/cachekit-rs/issues/214)) ([9858b9d](https://github.com/cachekit-io/cachekit-rs/commit/9858b9db10b2901d1e843f2debbaabb2522abfaa))
* **macros:** build the #[cachekit] key prefix once per function (LAB-12104) ([#212](https://github.com/cachekit-io/cachekit-rs/issues/212)) ([a73e4a3](https://github.com/cachekit-io/cachekit-rs/commit/a73e4a36032798f6271d0bf4975e366ca2423443))
* **memcached:** drop the per-op version ping; discard connections on error (LAB-7133) ([#202](https://github.com/cachekit-io/cachekit-rs/issues/202)) ([86112c2](https://github.com/cachekit-io/cachekit-rs/commit/86112c2b193bbb1261ec2438ee177eed9033a428))
* **redis:** read and take the fill lock in one round trip on a cold miss (LAB-12108) ([#217](https://github.com/cachekit-io/cachekit-rs/issues/217)) ([b14afb5](https://github.com/cachekit-io/cachekit-rs/commit/b14afb5745c4f0b43e3bf721ebf242d3ca94f5ab))

## [0.13.1](https://github.com/cachekit-io/cachekit-rs/compare/cachekit-rs-v0.13.0...cachekit-rs-v0.13.1) (2026-10-27)


### Bug Fixes

* **metrics:** count one outcome per #[cachekit] call (LAB-11384) ([#196](https://github.com/cachekit-io/cachekit-rs/issues/196)) ([2ee734b](https://github.com/cachekit-io/cachekit-rs/commit/2ee734bd0a463c29d6c7df52966f485fba6021b0))


### Performance Improvements

* **deps:** bump cachekit-core to 0.7.2 (LAB-11012) ([#193](https://github.com/cachekit-io/cachekit-rs/issues/193)) ([a07cf55](https://github.com/cachekit-io/cachekit-rs/commit/a07cf55414e06b63e8ea3b67a805dfc7702e239c))
* **encryption:** decrypt through a tenant-bound keyring, so reads run no HKDF (LAB-7137) ([#185](https://github.com/cachekit-io/cachekit-rs/issues/185)) ([cd785c1](https://github.com/cachekit-io/cachekit-rs/commit/cd785c10e3c10effd78897746faa545998ebb1d2))


### Dependencies

* The following workspace dependencies were updated
  * dependencies
    * cachekit-macros bumped from 0.13.0 to 0.13.1

## [0.13.0](https://github.com/cachekit-io/cachekit-rs/compare/cachekit-rs-v0.12.0...cachekit-rs-v0.13.0) (2026-10-25)


### Features

* **backend:** public reconnect and per-operation timeout setters (LAB-10848) ([#180](https://github.com/cachekit-io/cachekit-rs/issues/180)) ([a4b39b1](https://github.com/cachekit-io/cachekit-rs/commit/a4b39b1d069f9bbc199de11054fb2a2a3ede6212))


### Performance Improvements

* **l1:** back the L1 with quick_cache, keeping TTL and SWR in our layer (LAB-10823) ([#182](https://github.com/cachekit-io/cachekit-rs/issues/182)) ([5688ce7](https://github.com/cachekit-io/cachekit-rs/commit/5688ce705f3a3306dcea1fd99007c5eb34c42a29))
* **serializer:** walk each read once with core's msgpack_document_len (LAB-10696) ([c1b75d7](https://github.com/cachekit-io/cachekit-rs/commit/c1b75d7a398298a19e908edea1d8e207c7fef4a3))


### Dependencies

* The following workspace dependencies were updated
  * dependencies
    * cachekit-macros bumped from 0.12.0 to 0.13.0

## [0.12.0](https://github.com/cachekit-io/cachekit-rs/compare/cachekit-rs-v0.11.1...cachekit-rs-v0.12.0) (2026-10-24)


### ⚠ BREAKING CHANGES

* **encryption:** `CacheKit::from_env()` no longer encrypts because `CACHEKIT_MASTER_KEY` is set. While the variable is set, a `from_env()` builder fails at `build()` with `CachekitError::Config` until you chain `.encryption_from_env()` (encrypt with the same keys and tenant as before, so existing entries stay readable) or `.no_encryption()` (a plaintext client: delete the old encrypted entries first, because a client that does not encrypt cannot read them and a `#[cachekit]` function overwrites them in plaintext). A build without the `encryption` feature now raises that error at `build()`, not at `from_env()`, and accepts `.no_encryption()`.
* **config:** from_env ignores CACHEKIT_DEFAULT_TTL; pass a TTL per call or chain .default_ttl() (LAB-4664) ([#172](https://github.com/cachekit-io/cachekit-rs/issues/172))

### Features

* **encryption:** from_env() no longer encrypts because CACHEKIT_MASTER_KEY is set (LAB-4669) ([#173](https://github.com/cachekit-io/cachekit-rs/issues/173)) ([63a5399](https://github.com/cachekit-io/cachekit-rs/commit/63a5399d450eb0c5d79be6a410347f04ec32ff97))


### Bug Fixes

* **config:** from_env ignores CACHEKIT_DEFAULT_TTL; pass a TTL per call or chain .default_ttl() (LAB-4664) ([#172](https://github.com/cachekit-io/cachekit-rs/issues/172)) ([dcae57c](https://github.com/cachekit-io/cachekit-rs/commit/dcae57c3823a4d0b3e44b6b1e5949a003e710eb0))
* **readme:** replace the unmeasured latency figures with measured ones (LAB-10638) ([#171](https://github.com/cachekit-io/cachekit-rs/issues/171)) ([d9d6394](https://github.com/cachekit-io/cachekit-rs/commit/d9d6394baf60ee6af803b516757f4710b6438988))


### Performance Improvements

* **client:** borrow the key and check it 16 bytes at a time (LAB-10665) ([#178](https://github.com/cachekit-io/cachekit-rs/issues/178)) ([af59b91](https://github.com/cachekit-io/cachekit-rs/commit/af59b91ad0d68da2b2cbb233c802e585860b29fc))


### Dependencies

* The following workspace dependencies were updated
  * dependencies
    * cachekit-macros bumped from 0.11.1 to 0.12.0

## [0.11.1](https://github.com/cachekit-io/cachekit-rs/compare/cachekit-rs-v0.11.0...cachekit-rs-v0.11.1) (2026-10-22)


### Bug Fixes

* **workers:** bound each cachekit.io request at the native budgets (LAB-10354) ([#165](https://github.com/cachekit-io/cachekit-rs/issues/165)) ([7075f97](https://github.com/cachekit-io/cachekit-rs/commit/7075f97754b5d32d3e93b9a1de4661fb4767d544))


### Dependencies

* The following workspace dependencies were updated
  * dependencies
    * cachekit-macros bumped from 0.11.0 to 0.11.1

## [0.11.0](https://github.com/cachekit-io/cachekit-rs/compare/cachekit-rs-v0.10.0...cachekit-rs-v0.11.0) (2026-10-21)


### ⚠ BREAKING CHANGES

* **serializer:** reject trailing bytes after the MessagePack document on every read (LAB-8182) ([#140](https://github.com/cachekit-io/cachekit-rs/issues/140))

### Features

* **encryption:** rotate hex master keys for any tenant via encryption_with_previous ([#156](https://github.com/cachekit-io/cachekit-rs/issues/156)) ([98792f8](https://github.com/cachekit-io/cachekit-rs/commit/98792f81c330e44630d3fc1d9bc147ea1df73e6a))


### Bug Fixes

* **cachekitio:** never follow redirects on Workers; tighten API URL validation and send the URL as parsed (LAB-8208) ([#143](https://github.com/cachekit-io/cachekit-rs/issues/143)) ([5839b40](https://github.com/cachekit-io/cachekit-rs/commit/5839b404afbe62ce50e37099f4a0f0abb33ac618))
* **cachekitio:** send a sub-second refresh_ttl as 1 second (LAB-8206) ([#142](https://github.com/cachekit-io/cachekit-rs/issues/142)) ([d32b34a](https://github.com/cachekit-io/cachekit-rs/commit/d32b34a038689052cf9300975fac8f30beabb3be))
* **flight:** sweep a cold-key burst's dead slots after a lease timeout (LAB-8330) ([#153](https://github.com/cachekit-io/cachekit-rs/issues/153)) ([05451cd](https://github.com/cachekit-io/cachekit-rs/commit/05451cd1a1272feacab2beb5090fa0c069505096))
* **macros:** accept any E: From&lt;CachekitError&gt; in #[cachekit] ([#155](https://github.com/cachekit-io/cachekit-rs/issues/155)) ([13c3798](https://github.com/cachekit-io/cachekit-rs/commit/13c3798de4d040129b53897ef5e8c6f2e8d2b425))
* **readme:** pin the current release and bump the pins on every release (LAB-8219) ([#141](https://github.com/cachekit-io/cachekit-rs/issues/141)) ([68409f5](https://github.com/cachekit-io/cachekit-rs/commit/68409f5f9a9da2eb3dd431583faaa3bb9cda7cfe))
* **serializer:** reject trailing bytes after the MessagePack document on every read (LAB-8182) ([#140](https://github.com/cachekit-io/cachekit-rs/issues/140)) ([06ed843](https://github.com/cachekit-io/cachekit-rs/commit/06ed843b25f2a6f58d5279efa9c0cdf7d46d93ba))
* **swr:** stand a refresh down on a held lock instead of polling it (LAB-8236) ([#147](https://github.com/cachekit-io/cachekit-rs/issues/147)) ([dcec81e](https://github.com/cachekit-io/cachekit-rs/commit/dcec81e944e25121dfb7c39b0520fd9997a1f41d))


### Performance Improvements

* **flight:** detach a stored fill's unlock and bound the contested poll by a deadline (LAB-7122) ([#149](https://github.com/cachekit-io/cachekit-rs/issues/149)) ([f5b13b9](https://github.com/cachekit-io/cachekit-rs/commit/f5b13b946d013245d7f1883244cead5960c4f2fd))


### Dependencies

* The following workspace dependencies were updated
  * dependencies
    * cachekit-macros bumped from 0.10.0 to 0.11.0

## [0.10.0](https://github.com/cachekit-io/cachekit-rs/compare/cachekit-rs-v0.9.0...cachekit-rs-v0.10.0) (2026-10-05)


### ⚠ BREAKING CHANGES

* **encryption:** on a client with both encryption and `.namespace()` configured, entries written before this release no longer authenticate: reading one returns `CachekitError::Encryption`, never a miss, on every read until it is overwritten, deleted or expires. Delete those entries, or move to a fresh namespace, when upgrading rather than waiting out the TTL. There is no fallback to the old AAD. Clients without a namespace are unaffected.
* **encryption:** a client with encryption configured (`.encryption()`, `.encryption_from_bytes()`, `.encryption_from_bytes_with_previous()`, the `secure` / `secure_from_env` presets, or `CacheKit::from_env()` with `CACHEKIT_MASTER_KEY` set) now encrypts every value read and write, not only those made through `secure_cache()`: plain `get`, `set`, `set_with_ttl`, `interop_get`, `interop_get_swr` and non-`secure` `#[cachekit]` functions store and read AES-256-GCM ciphertext, and L1 holds ciphertext. Entries those calls wrote in plaintext before this release are not migrated: reading one now returns `CachekitError::Encryption`, never a silent miss, until it is overwritten, deleted or expires, so delete or let expire what they wrote before upgrading. Builds without the `encryption` feature now get `CachekitError::Config` from all three builder encryption methods, and from `CacheKit::from_env()` when `CACHEKIT_MASTER_KEY` is set, instead of a plaintext client. On every build, a `CACHEKIT_MASTER_KEY` that is set but not valid UTF-8 is now a `Config` error from `CachekitConfig::from_env()` and `CacheKit::from_env()`, where it was read as unset and gave a plaintext client.
* **l1:** refuse l1 on wasm32-unknown-unknown at compile time (LAB-7884) ([#127](https://github.com/cachekit-io/cachekit-rs/issues/127))

### Bug Fixes

* **backend:** send X-CacheKit-TTL, not the deprecated X-TTL, on writes (LAB-7676) ([#124](https://github.com/cachekit-io/cachekit-rs/issues/124)) ([a43963e](https://github.com/cachekit-io/cachekit-rs/commit/a43963e94eef88f18895f5c04ff3662f404e1d42))
* **cachekitio:** 5 s read / 10 s write timeouts inside one retry deadline, no retry on quota 429s (LAB-7123) ([#134](https://github.com/cachekit-io/cachekit-rs/issues/134)) ([a7685a5](https://github.com/cachekit-io/cachekit-rs/commit/a7685a53106c5cb17f86b00b34cb8d6374ee002a))
* **cachekitio:** DELETE never reports existence, so a 404 is an error (LAB-5580) ([#116](https://github.com/cachekit-io/cachekit-rs/issues/116)) ([4b11ab7](https://github.com/cachekit-io/cachekit-rs/commit/4b11ab771f6a8ffbcf76b4726fb903ec01b0d0e9))
* **encryption:** bind the namespaced storage key in the AES-GCM AAD (LAB-6396) ([#135](https://github.com/cachekit-io/cachekit-rs/issues/135)) ([26995d5](https://github.com/cachekit-io/cachekit-rs/commit/26995d57c426ca0aaf171a583f6ab702a0b0b979))
* **encryption:** encrypt every value read and write once a key is configured (LAB-4676) ([#133](https://github.com/cachekit-io/cachekit-rs/issues/133)) ([5a963d9](https://github.com/cachekit-io/cachekit-rs/commit/5a963d9dcbc3b7de103b02610b8203e2bf2c56ee))
* **l1:** correct the wasm32-unknown-unknown guard text (LAB-7919) ([#128](https://github.com/cachekit-io/cachekit-rs/issues/128)) ([706db14](https://github.com/cachekit-io/cachekit-rs/commit/706db1436bc9160d2d15489e37c5a0ab5dc49de2))
* **l1:** refuse l1 on wasm32-unknown-unknown at compile time (LAB-7884) ([#127](https://github.com/cachekit-io/cachekit-rs/issues/127)) ([0684e55](https://github.com/cachekit-io/cachekit-rs/commit/0684e557c64dd862952ff12084da1ceb2ca9ed7f))
* **ttl:** send a sub-second write TTL as 1 and bound L1 by the wire TTL (LAB-7733) ([#131](https://github.com/cachekit-io/cachekit-rs/issues/131)) ([109ead8](https://github.com/cachekit-io/cachekit-rs/commit/109ead8f4e677c9b817b0ff630d7ed0dea743f3e))


### Performance Improvements

* **cachekitio:** keep pooled connections 390 s and send a cachekit-rs User-Agent (LAB-7085) ([#125](https://github.com/cachekit-io/cachekit-rs/issues/125)) ([64a0b77](https://github.com/cachekit-io/cachekit-rs/commit/64a0b77970cd6640a7c58942c99be9acfcd36d03))
* **cachekitio:** prebuild static request headers and drop per-request formatting, copies and UUID jitter (LAB-7088) ([#126](https://github.com/cachekit-io/cachekit-rs/issues/126)) ([7ae6765](https://github.com/cachekit-io/cachekit-rs/commit/7ae67655bcaeb1a3456c8fd80ce86b68ec91e83c))
* **l1:** store L1 payloads as shared Bytes instead of copying on every hit (LAB-7089) ([#123](https://github.com/cachekit-io/cachekit-rs/issues/123)) ([d14def6](https://github.com/cachekit-io/cachekit-rs/commit/d14def6af6dd236292c8e964a491bdd64ca229ec))
* **serializer:** decode with rmp-serde's borrowed slice reader (LAB-7090) ([#122](https://github.com/cachekit-io/cachekit-rs/issues/122)) ([282d864](https://github.com/cachekit-io/cachekit-rs/commit/282d864959ecad6c4a31abafbb8d26c04d17ec21))


### Dependencies

* The following workspace dependencies were updated
  * dependencies
    * cachekit-macros bumped from 0.9.0 to 0.10.0

## [0.9.0](https://github.com/cachekit-io/cachekit-rs/compare/cachekit-rs-v0.8.0...cachekit-rs-v0.9.0) (2026-10-02)


### ⚠ BREAKING CHANGES

* **encryption:** the raw-bytes master-key APIs (`EncryptionLayer::new`, `EncryptionLayer::with_previous_keys`, `CacheKitBuilder::encryption_from_bytes` and `CacheKitBuilder::encryption_from_bytes_with_previous`) now require keys of exactly 32 bytes, current and previous, and return `CachekitError::Config` for any other length. Callers that pass longer keys to a raw-bytes API, including hex keys decoded manually, now get an error at construction. Use exactly 32-byte keys, the only length every SDK accepts (`openssl rand -hex 32`), or pass the hex string to `.encryption()` or use `CacheKit::from_env()`.
* **interop:** an interop namespace or operation containing `..` now fails: `interop_key` returns `InvalidKey`, and `#[cachekit]` does not compile. Rename the segment; its keys become a full cache miss.

### Bug Fixes

* **cachekitio:** reject the empty cache key; test path encoding from the protocol fixture (LAB-6551) ([#100](https://github.com/cachekit-io/cachekit-rs/issues/100)) ([4d11fc1](https://github.com/cachekit-io/cachekit-rs/commit/4d11fc1e856dadddc53bc1fdcfc4ba5d8ff50668))
* **encryption:** raw-bytes master keys must be exactly 32 bytes (LAB-4663) ([#103](https://github.com/cachekit-io/cachekit-rs/issues/103)) ([f85d121](https://github.com/cachekit-io/cachekit-rs/commit/f85d1210df3cf73af2656b57939f088cef9f3c48))
* **file:** return a miss for entries with nonzero flags or reserved bytes (LAB-7153) ([#107](https://github.com/cachekit-io/cachekit-rs/issues/107)) ([6d48ece](https://github.com/cachekit-io/cachekit-rs/commit/6d48ecece00532d42755cd593da255a90ada7750))
* **intents:** secure_from_env reads CACHEKIT_PREVIOUS_MASTER_KEYS (LAB-6591) ([#102](https://github.com/cachekit-io/cachekit-rs/issues/102)) ([dda7f42](https://github.com/cachekit-io/cachekit-rs/commit/dda7f42900bc9eabed8e932df783d279c55fa674))
* **interop:** reject double-dot interop segments (LAB-5906) ([#98](https://github.com/cachekit-io/cachekit-rs/issues/98)) ([8480457](https://github.com/cachekit-io/cachekit-rs/commit/84804578390cefb2dd5ecf5cbcdef234b9b3b414))
* **l1:** honour X-CacheKit-Freshness and Fresh-For before backfilling L1 (LAB-7155) ([#109](https://github.com/cachekit-io/cachekit-rs/issues/109)) ([658b198](https://github.com/cachekit-io/cachekit-rs/commit/658b198808092bea55d2ff1a5888065a52fc1b25))
* **redis:** set a 5 s command timeout on the fred client (LAB-7154) ([#108](https://github.com/cachekit-io/cachekit-rs/issues/108)) ([72db7c7](https://github.com/cachekit-io/cachekit-rs/commit/72db7c74ef09442b98e0ce28b79ba068fd603486))


### Performance Improvements

* **bench:** instruction-gated hot-path bench and a client wall-time probe (LAB-7057) ([#110](https://github.com/cachekit-io/cachekit-rs/issues/110)) ([d561d70](https://github.com/cachekit-io/cachekit-rs/commit/d561d70e38b27382d62ebb4749e90590b93c0f80))
* **file:** stripe the in-process lock per key so reads skip unrelated fsyncs (LAB-7086) ([#106](https://github.com/cachekit-io/cachekit-rs/issues/106)) ([e9980df](https://github.com/cachekit-io/cachekit-rs/commit/e9980dfb519e124c568ce47a45e7d996291f36b5))
* **file:** sweep orphaned temp files on first set, not on build (LAB-7381) ([#113](https://github.com/cachekit-io/cachekit-rs/issues/113)) ([222a916](https://github.com/cachekit-io/cachekit-rs/commit/222a916cb16c7435d97bcd6c17415aa81455ebce))


### Dependencies

* The following workspace dependencies were updated
  * dependencies
    * cachekit-macros bumped from 0.8.0 to 0.9.0

## [0.8.0](https://github.com/cachekit-io/cachekit-rs/compare/cachekit-rs-v0.7.0...cachekit-rs-v0.8.0) (2026-09-29)


### ⚠ BREAKING CHANGES

* **intents:** `CacheKit::secure` takes the master key as a hex string (`master_key_hex: &str`) instead of raw bytes (`master_key: &[u8]`). The key must decode to at least 32 bytes and is validated before any Redis connection is attempted. There is no longer a raw-bytes preset; decoded bytes go through `CacheKitBuilder::encryption_from_bytes`. The new `CacheKit::secure_from_env` reads the key from `CACHEKIT_MASTER_KEY`.
* **interop:** reject reserved namespaces ns and nsapi (LAB-5876) ([#89](https://github.com/cachekit-io/cachekit-rs/issues/89))
* **intents:** `CacheKit::minimal` now enables an in-process L1 cache (1000 entries, no stale-while-revalidate, no cross-process invalidation). A `minimal` read may serve an L1 entry for up to its 300 s TTL after another writer changed the value in Redis. Chain `.no_l1()` on the returned builder to restore read-through-every-time behaviour.
* **intents:** `CacheKit::encrypted(url, key)` is now `CacheKit::secure(url, key)`, and the `SecureCache` accessor `cache.secure()` is now `cache.secure_cache()`. Migration: rename both call sites; behaviour, defaults and feature gates are unchanged.

### Features

* **encryption:** keyring rotation — previous_master_keys + sequential decrypt (LAB-686) ([#63](https://github.com/cachekit-io/cachekit-rs/issues/63)) ([8b9e7ac](https://github.com/cachekit-io/cachekit-rs/commit/8b9e7ac03f803b7e9f2979537f525136fdc59c40))
* **encryption:** surface hardware-acceleration detection (LAB-523) ([fd03a12](https://github.com/cachekit-io/cachekit-rs/commit/fd03a12a1ddcd08f72c41522d26b4a0c989a3df9))
* **intents:** CacheKit::io falls back to CACHEKIT_API_KEY via io_from_env (LAB-4647) ([#86](https://github.com/cachekit-io/cachekit-rs/issues/86)) ([464b9d2](https://github.com/cachekit-io/cachekit-rs/commit/464b9d29ad551be9e3d169f73a07a3748e8739b6))
* **intents:** CacheKit::secure takes a hex master key, add secure_from_env (LAB-4645) ([#88](https://github.com/cachekit-io/cachekit-rs/issues/88)) ([50211d3](https://github.com/cachekit-io/cachekit-rs/commit/50211d32f4f7744e6e94fbc566ba4ef7d1e1257c))
* **observability:** live read counters, auto-wired SaaS telemetry, tracing events (LAB-521) ([#81](https://github.com/cachekit-io/cachekit-rs/issues/81)) ([afe77ad](https://github.com/cachekit-io/cachekit-rs/commit/afe77add961601eb05772599ff9ef7d6d1947308))
* **rs:** surface rotation drain signal via decrypt_indexed (LAB-1678) ([#74](https://github.com/cachekit-io/cachekit-rs/issues/74)) ([15b94cf](https://github.com/cachekit-io/cachekit-rs/commit/15b94cfb0ebab032af67b39363a3d5ef89a6c82c))


### Bug Fixes

* **cachekitio:** reject reserved cache-key segments in request path (LAB-2878) ([#76](https://github.com/cachekit-io/cachekit-rs/issues/76)) ([0ed7e1d](https://github.com/cachekit-io/cachekit-rs/commit/0ed7e1d0e75a21b8deffb59031897fe664b3dc6e))
* **intents:** CacheKit::minimal enables L1 with SWR off per intent-preset contract (LAB-4644) ([#85](https://github.com/cachekit-io/cachekit-rs/issues/85)) ([e0d4388](https://github.com/cachekit-io/cachekit-rs/commit/e0d4388acb7536d3710845254de131d343fc2bf1))
* **interop:** reject reserved namespaces ns and nsapi (LAB-5876) ([#89](https://github.com/cachekit-io/cachekit-rs/issues/89)) ([5e3aa2f](https://github.com/cachekit-io/cachekit-rs/commit/5e3aa2f3d9900d546d4e89d102f3c018b6e38215))
* **secure:** evict L1 copy when decryption fails (LAB-5570) ([#87](https://github.com/cachekit-io/cachekit-rs/issues/87)) ([fe5170d](https://github.com/cachekit-io/cachekit-rs/commit/fe5170d8da12f201ea8cb431aa70b0dad66275ba))
* **serializer:** enforce decode depth in the structural guard and vendor decode-bounds 1.1.0 (LAB-3481) ([b45be1a](https://github.com/cachekit-io/cachekit-rs/commit/b45be1a9423bb57e75b808b4f8bddf53c0858695))
* **serializer:** own the msgpack decode depth bound and add a structural walk (LAB-2503) ([#73](https://github.com/cachekit-io/cachekit-rs/issues/73)) ([306c1b1](https://github.com/cachekit-io/cachekit-rs/commit/306c1b1529ddfa025d809bc465a1dedaa98e2139))


### Code Refactoring

* **intents:** rename CacheKit::encrypted to CacheKit::secure (LAB-4651) ([#82](https://github.com/cachekit-io/cachekit-rs/issues/82)) ([11802d9](https://github.com/cachekit-io/cachekit-rs/commit/11802d9c3a002f4782269222ff610d9f18331ca7))


### Dependencies

* The following workspace dependencies were updated
  * dependencies
    * cachekit-macros bumped from 0.7.0 to 0.8.0

## [0.7.0](https://github.com/cachekit-io/cachekit-rs/compare/cachekit-rs-v0.6.1...cachekit-rs-v0.7.0) (2026-08-07)


### ⚠ BREAKING CHANGES

* the public module cachekit::key (and cachekit::key::generate_cache_key) is removed. It was never protocol-conformant and had no supported use. For cross-SDK, spec-conformant keys use the interop/v1 keygen (interop_key(), arriving with cachekit-rs#33 / LAB-246). The #[cachekit] macro's derived keys are unchanged.

### Features

* #[cachekit] mints interop/v1 keys — retire legacy non-conformant keygen (LAB-424) ([#35](https://github.com/cachekit-io/cachekit-rs/issues/35)) ([ff1d490](https://github.com/cachekit-io/cachekit-rs/commit/ff1d4902da40c9a99dae8e8e8179a6b83f4771c3))
* **backend:** add Memcached and File backends (LAB-429) ([#44](https://github.com/cachekit-io/cachekit-rs/issues/44)) ([3afe8e7](https://github.com/cachekit-io/cachekit-rs/commit/3afe8e7c0138f770eb66f2a9975d70aa5b953f01))
* **backend:** Redis lock + Workers lock/TTL capability parity (LAB-426) ([#37](https://github.com/cachekit-io/cachekit-rs/issues/37)) ([f6cf7b7](https://github.com/cachekit-io/cachekit-rs/commit/f6cf7b7f6c00d24afc9e4d5978639595f08c426b))
* CachekitIO backend full parity — session, metrics, SSRF, errors, locking, TTL ([88f1344](https://github.com/cachekit-io/cachekit-rs/commit/88f1344f119f5e344f39c4ebdb30c7e21b17b427))
* CachekitIO backend full parity (session, metrics, SSRF, locking, TTL) ([b8bc4bb](https://github.com/cachekit-io/cachekit-rs/commit/b8bc4bb4e76c5d49aa77fc34fb2723aee4eb2354))
* implement #[cachekit] proc-macro and Workers backend ([7ae2f05](https://github.com/cachekit-io/cachekit-rs/commit/7ae2f05b20582b72008ba900853edd173573d72a))
* implement Backend and TtlInspectable traits with wasm32 support ([fa8e612](https://github.com/cachekit-io/cachekit-rs/commit/fa8e612b10bfda1119515a295d2c1fb309a80584))
* implement Blake2b-256 cache key generation ([0bb1df0](https://github.com/cachekit-io/cachekit-rs/commit/0bb1df0f96013b6deeb91646c060cd060e255d3b))
* implement CacheKit client with L1 cache and builder pattern ([5fb63e7](https://github.com/cachekit-io/cachekit-rs/commit/5fb63e7fb9fd71cb359e1a70f944b6f520b23a95))
* implement CachekitConfig with builder and env parsing ([8caad1d](https://github.com/cachekit-io/cachekit-rs/commit/8caad1d70be4067f47d1e2a939cdf897799ce2ab))
* implement CachekitIO HTTP backend for native targets ([556d935](https://github.com/cachekit-io/cachekit-rs/commit/556d93543e4764bd10d37ce09dc1bacb3f55067e))
* implement error types with HTTP status mapping ([219e737](https://github.com/cachekit-io/cachekit-rs/commit/219e7379af932bbc629ed3d14141c2f09cffcef7))
* implement L1 in-memory cache with per-entry TTL via moka Expiry ([c458f6c](https://github.com/cachekit-io/cachekit-rs/commit/c458f6c21a56379fd22b6191319c5ef777ee2641))
* implement MessagePack serializer ([e97cd82](https://github.com/cachekit-io/cachekit-rs/commit/e97cd82f68d4072efbe3054804599d0bb5b69106))
* implement Redis backend with TtlInspectable support ([4777e3a](https://github.com/cachekit-io/cachekit-rs/commit/4777e3a68f74ae94c2a932991327657d8b654dae))
* implement zero-knowledge encryption layer with AAD v0x03 ([3ced335](https://github.com/cachekit-io/cachekit-rs/commit/3ced335e7bdd60866d97e42acb736afda67ae1bc))
* intent-based cache API ([#19](https://github.com/cachekit-io/cachekit-rs/issues/19)) ([e86172b](https://github.com/cachekit-io/cachekit-rs/commit/e86172b9440cb11105856bf13563a5d4d1425a47))
* interop mode (interop/v1) — first in-SDK keygen + Rust vector verification [LAB-246] ([#33](https://github.com/cachekit-io/cachekit-rs/issues/33)) ([188c170](https://github.com/cachekit-io/cachekit-rs/commit/188c1709e3bf0e7e741ffa9a6ee357f6ee7d1487))
* **l1:** LAB-728 stale-while-revalidate — serve stale + single-flight background refresh ([#47](https://github.com/cachekit-io/cachekit-rs/issues/47)) ([068b84a](https://github.com/cachekit-io/cachekit-rs/commit/068b84ac407cefa20c13a706798faf5354ade5d8))
* **reliability:** retry, circuit breaker, graceful degradation, single-flight (LAB-518) ([#43](https://github.com/cachekit-io/cachekit-rs/issues/43)) ([e9b9a1e](https://github.com/cachekit-io/cachekit-rs/commit/e9b9a1e7ddf42225a81bc5247ad90e011a690937))
* unsync feature flag for ?Send contexts ([#16](https://github.com/cachekit-io/cachekit-rs/issues/16)) ([c52c3f2](https://github.com/cachekit-io/cachekit-rs/commit/c52c3f22317b589d9ee41d955868977ed3d0a27a))


### Bug Fixes

* **l1:** guard LAB-728 SWR refresh commits ([#48](https://github.com/cachekit-io/cachekit-rs/issues/48)) ([e31109b](https://github.com/cachekit-io/cachekit-rs/commit/e31109bfb09c31970d940819a088c1a975ea4f45))
* **reliability:** clamp max_concurrent to Semaphore::MAX_PERMITS; add ReliabilityConfig::disabled() (LAB-729) ([#50](https://github.com/cachekit-io/cachekit-rs/issues/50)) ([d851797](https://github.com/cachekit-io/cachekit-rs/commit/d85179744dc284dcf227ea2e256ef6ed9c15ee73))
* resolve critical issues from expert panel review ([41d2189](https://github.com/cachekit-io/cachekit-rs/commit/41d218964468b5833f273e8f84a9e9d479672584))
* serialize config env var tests to prevent race condition ([79a1359](https://github.com/cachekit-io/cachekit-rs/commit/79a135978e717b181d37c464a2c0445f0d0b447e))
* use snake_case wire names for lock acquire request/response ([#34](https://github.com/cachekit-io/cachekit-rs/issues/34)) ([40b7277](https://github.com/cachekit-io/cachekit-rs/commit/40b7277e75b5019ad27206323f97135db14dc8b9))
* wasm32-safe session clock + wasm32 runtime CI tests (LAB-1079) ([#60](https://github.com/cachekit-io/cachekit-rs/issues/60)) ([1394a37](https://github.com/cachekit-io/cachekit-rs/commit/1394a37e44a9df3c6d22ea7348458232e491dbe7))


### Security

* send lock_id via X-CacheKit-Lock-Id header, not query string ([#24](https://github.com/cachekit-io/cachekit-rs/issues/24)) ([#29](https://github.com/cachekit-io/cachekit-rs/issues/29)) ([f381e41](https://github.com/cachekit-io/cachekit-rs/commit/f381e41662c2f9d131fd2cb40c9a1790132c51be))


### Dependencies

* The following workspace dependencies were updated
  * dependencies
    * cachekit-macros bumped from 0.6.1 to 0.7.0

## [0.6.1](https://github.com/cachekit-io/cachekit-rs/compare/cachekit-rs-v0.6.0...cachekit-rs-v0.6.1) (2026-08-05)


### Bug Fixes

* use snake_case wire names for lock acquire request/response ([#34](https://github.com/cachekit-io/cachekit-rs/issues/34)) ([40b7277](https://github.com/cachekit-io/cachekit-rs/commit/40b7277e75b5019ad27206323f97135db14dc8b9))


### Dependencies

* The following workspace dependencies were updated
  * dependencies
    * cachekit-macros bumped from 0.6.0 to 0.6.1

## [0.6.0](https://github.com/cachekit-io/cachekit-rs/compare/cachekit-rs-v0.5.0...cachekit-rs-v0.6.0) (2026-08-03)


### Features

* **l1:** LAB-728 stale-while-revalidate — serve stale + single-flight background refresh ([#47](https://github.com/cachekit-io/cachekit-rs/issues/47)) ([068b84a](https://github.com/cachekit-io/cachekit-rs/commit/068b84ac407cefa20c13a706798faf5354ade5d8))
* **reliability:** retry, circuit breaker, graceful degradation, single-flight (LAB-518) ([#43](https://github.com/cachekit-io/cachekit-rs/issues/43)) ([e9b9a1e](https://github.com/cachekit-io/cachekit-rs/commit/e9b9a1e7ddf42225a81bc5247ad90e011a690937))


### Bug Fixes

* **l1:** guard LAB-728 SWR refresh commits ([#48](https://github.com/cachekit-io/cachekit-rs/issues/48)) ([e31109b](https://github.com/cachekit-io/cachekit-rs/commit/e31109bfb09c31970d940819a088c1a975ea4f45))
* **reliability:** clamp max_concurrent to Semaphore::MAX_PERMITS; add ReliabilityConfig::disabled() (LAB-729) ([#50](https://github.com/cachekit-io/cachekit-rs/issues/50)) ([d851797](https://github.com/cachekit-io/cachekit-rs/commit/d85179744dc284dcf227ea2e256ef6ed9c15ee73))


### Dependencies

* The following workspace dependencies were updated
  * dependencies
    * cachekit-macros bumped from 0.5.0 to 0.6.0

## [0.5.0](https://github.com/cachekit-io/cachekit-rs/compare/cachekit-rs-v0.4.0...cachekit-rs-v0.5.0) (2026-07-24)


### Features

* **backend:** add Memcached and File backends (LAB-429) ([#44](https://github.com/cachekit-io/cachekit-rs/issues/44)) ([3afe8e7](https://github.com/cachekit-io/cachekit-rs/commit/3afe8e7c0138f770eb66f2a9975d70aa5b953f01))
* **backend:** Redis lock + Workers lock/TTL capability parity (LAB-426) ([#37](https://github.com/cachekit-io/cachekit-rs/issues/37)) ([f6cf7b7](https://github.com/cachekit-io/cachekit-rs/commit/f6cf7b7f6c00d24afc9e4d5978639595f08c426b))


### Dependencies

* The following workspace dependencies were updated
  * dependencies
    * cachekit-macros bumped from 0.4.0 to 0.5.0

## [0.4.0](https://github.com/cachekit-io/cachekit-rs/compare/cachekit-rs-v0.3.0...cachekit-rs-v0.4.0) (2026-07-23)


### ⚠ BREAKING CHANGES

* the public module cachekit::key (and cachekit::key::generate_cache_key) is removed. It was never protocol-conformant and had no supported use. For cross-SDK, spec-conformant keys use the interop/v1 keygen (interop_key(), arriving with cachekit-rs#33 / LAB-246). The #[cachekit] macro's derived keys are unchanged.

### Features

* #[cachekit] mints interop/v1 keys — retire legacy non-conformant keygen (LAB-424) ([#35](https://github.com/cachekit-io/cachekit-rs/issues/35)) ([ff1d490](https://github.com/cachekit-io/cachekit-rs/commit/ff1d4902da40c9a99dae8e8e8179a6b83f4771c3))
* intent-based cache API ([#19](https://github.com/cachekit-io/cachekit-rs/issues/19)) ([e86172b](https://github.com/cachekit-io/cachekit-rs/commit/e86172b9440cb11105856bf13563a5d4d1425a47))
* interop mode (interop/v1) — first in-SDK keygen + Rust vector verification [LAB-246] ([#33](https://github.com/cachekit-io/cachekit-rs/issues/33)) ([188c170](https://github.com/cachekit-io/cachekit-rs/commit/188c1709e3bf0e7e741ffa9a6ee357f6ee7d1487))


### Security

* send lock_id via X-CacheKit-Lock-Id header, not query string ([#24](https://github.com/cachekit-io/cachekit-rs/issues/24)) ([#29](https://github.com/cachekit-io/cachekit-rs/issues/29)) ([f381e41](https://github.com/cachekit-io/cachekit-rs/commit/f381e41662c2f9d131fd2cb40c9a1790132c51be))


### Dependencies

* The following workspace dependencies were updated
  * dependencies
    * cachekit-macros bumped from 0.3.0 to 0.4.0

## [0.3.0](https://github.com/cachekit-io/cachekit-rs/compare/cachekit-rs-v0.2.0...cachekit-rs-v0.3.0) (2026-04-26)


### Features

* unsync feature flag for ?Send contexts ([#16](https://github.com/cachekit-io/cachekit-rs/issues/16)) ([c52c3f2](https://github.com/cachekit-io/cachekit-rs/commit/c52c3f22317b589d9ee41d955868977ed3d0a27a))


### Dependencies

* The following workspace dependencies were updated
  * dependencies
    * cachekit-macros bumped from 0.2.0 to 0.3.0

## [0.2.0](https://github.com/cachekit-io/cachekit-rs/compare/cachekit-rs-v0.0.1-alpha.1...cachekit-rs-v0.2.0) (2026-04-26)


### Features

* CachekitIO backend full parity — session, metrics, SSRF, errors, locking, TTL ([88f1344](https://github.com/cachekit-io/cachekit-rs/commit/88f1344f119f5e344f39c4ebdb30c7e21b17b427))
* CachekitIO backend full parity (session, metrics, SSRF, locking, TTL) ([b8bc4bb](https://github.com/cachekit-io/cachekit-rs/commit/b8bc4bb4e76c5d49aa77fc34fb2723aee4eb2354))
* implement #[cachekit] proc-macro and Workers backend ([7ae2f05](https://github.com/cachekit-io/cachekit-rs/commit/7ae2f05b20582b72008ba900853edd173573d72a))
* implement Backend and TtlInspectable traits with wasm32 support ([fa8e612](https://github.com/cachekit-io/cachekit-rs/commit/fa8e612b10bfda1119515a295d2c1fb309a80584))
* implement Blake2b-256 cache key generation ([0bb1df0](https://github.com/cachekit-io/cachekit-rs/commit/0bb1df0f96013b6deeb91646c060cd060e255d3b))
* implement CacheKit client with L1 cache and builder pattern ([5fb63e7](https://github.com/cachekit-io/cachekit-rs/commit/5fb63e7fb9fd71cb359e1a70f944b6f520b23a95))
* implement CachekitConfig with builder and env parsing ([8caad1d](https://github.com/cachekit-io/cachekit-rs/commit/8caad1d70be4067f47d1e2a939cdf897799ce2ab))
* implement CachekitIO HTTP backend for native targets ([556d935](https://github.com/cachekit-io/cachekit-rs/commit/556d93543e4764bd10d37ce09dc1bacb3f55067e))
* implement error types with HTTP status mapping ([219e737](https://github.com/cachekit-io/cachekit-rs/commit/219e7379af932bbc629ed3d14141c2f09cffcef7))
* implement L1 in-memory cache with per-entry TTL via moka Expiry ([c458f6c](https://github.com/cachekit-io/cachekit-rs/commit/c458f6c21a56379fd22b6191319c5ef777ee2641))
* implement MessagePack serializer ([e97cd82](https://github.com/cachekit-io/cachekit-rs/commit/e97cd82f68d4072efbe3054804599d0bb5b69106))
* implement Redis backend with TtlInspectable support ([4777e3a](https://github.com/cachekit-io/cachekit-rs/commit/4777e3a68f74ae94c2a932991327657d8b654dae))
* implement zero-knowledge encryption layer with AAD v0x03 ([3ced335](https://github.com/cachekit-io/cachekit-rs/commit/3ced335e7bdd60866d97e42acb736afda67ae1bc))


### Bug Fixes

* resolve critical issues from expert panel review ([41d2189](https://github.com/cachekit-io/cachekit-rs/commit/41d218964468b5833f273e8f84a9e9d479672584))
* serialize config env var tests to prevent race condition ([79a1359](https://github.com/cachekit-io/cachekit-rs/commit/79a135978e717b181d37c464a2c0445f0d0b447e))


### Dependencies

* The following workspace dependencies were updated
  * dependencies
    * cachekit-macros bumped from 0.1 to 0.2.0
