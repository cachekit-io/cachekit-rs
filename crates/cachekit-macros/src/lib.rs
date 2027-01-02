use proc_macro::TokenStream;
use proc_macro2::TokenStream as TokenStream2;
use quote::{quote, quote_spanned};
use syn::{
    ext::IdentExt,
    parse::{Parse, ParseStream},
    parse_macro_input,
    spanned::Spanned,
    Ident, ItemFn, LitBool, LitInt, LitStr, ReturnType, Token, Type,
};

// ── Attribute argument parsing ───────────────────────────────────────────────

struct MacroArgs {
    client: Ident,
    ttl: u64,
    interop: String,
    namespace: String,
    secure: bool,
    /// Take the distributed fill lock on a cold miss (default `true`).
    distributed_lock: bool,
    /// Return a cold miss before its L2 write lands (default `false`).
    write_behind: bool,
}

/// Compile-time mirror of the interop/v1 segment grammar
/// (`^[a-z0-9][a-z0-9._-]{0,63}$` — see `cachekit::interop`'s
/// `validate_segment`, the canonical implementation). Duplicated because a
/// proc-macro crate cannot depend on the runtime crate; `__KeyPrefix`
/// re-validates at runtime, so drift fails loudly, never silently. The `..`
/// ban and the reserved-namespace check are mirrored in `parse_segment`.
fn segment_is_valid(segment: &str) -> bool {
    let bytes = segment.as_bytes();
    matches!(bytes.first(), Some(b) if b.is_ascii_lowercase() || b.is_ascii_digit())
        && bytes.len() <= 64
        && bytes[1..].iter().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-')
        })
}

/// Extract and validate an interop segment from a string literal, spanning
/// the error to the literal.
///
/// Mirrors `validate_segment`'s `..` ban (either segment; the CachekitIO
/// server rejects `..` anywhere in a key) and its namespace reservation: a
/// `namespace` of exactly `ns` or `nsapi` is rejected (the server parses a key
/// starting `ns:` / `nsapi:` as namespace-prefixed); both stay valid as
/// `interop`.
fn parse_segment(kind: &str, lit: &LitStr) -> syn::Result<String> {
    let value = lit.value();
    if !segment_is_valid(&value) {
        return Err(syn::Error::new(
            lit.span(),
            format!(
                "`{kind}` {value:?} is not a valid interop/v1 key segment: must match \
                 ^[a-z0-9][a-z0-9._-]{{0,63}}$ (lowercase ASCII letters, digits, '.', '_', \
                 '-'; 1-64 chars)"
            ),
        ));
    }
    if value.contains("..") {
        return Err(syn::Error::new(
            lit.span(),
            format!(
                "`{kind}` {value:?} must not contain \"..\": the CachekitIO server rejects \
                 \"..\" anywhere in a key"
            ),
        ));
    }
    if kind == "namespace" && matches!(value.as_str(), "ns" | "nsapi") {
        return Err(syn::Error::new(
            lit.span(),
            format!(
                "`namespace` {value:?} is reserved: the CachekitIO server parses a key \
                 starting \"{value}:\" as namespace-prefixed"
            ),
        ));
    }
    Ok(value)
}

impl Parse for MacroArgs {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let mut client: Option<Ident> = None;
        let mut ttl: Option<u64> = None;
        let mut interop: Option<String> = None;
        let mut namespace: Option<String> = None;
        let mut secure = false;
        let mut distributed_lock = true;
        let mut write_behind = false;

        while !input.is_empty() {
            let key: Ident = input.parse()?;
            match key.to_string().as_str() {
                "client" => {
                    input.parse::<Token![=]>()?;
                    client = Some(input.parse()?);
                }
                "ttl" => {
                    input.parse::<Token![=]>()?;
                    let lit: LitInt = input.parse()?;
                    ttl = Some(lit.base10_parse()?);
                }
                "interop" => {
                    input.parse::<Token![=]>()?;
                    let lit: LitStr = input.parse()?;
                    interop = Some(parse_segment("interop", &lit)?);
                }
                "namespace" => {
                    input.parse::<Token![=]>()?;
                    let lit: LitStr = input.parse()?;
                    namespace = Some(parse_segment("namespace", &lit)?);
                }
                "secure" => {
                    secure = true;
                }
                "distributed_lock" => {
                    input.parse::<Token![=]>()?;
                    distributed_lock = input.parse::<LitBool>()?.value;
                }
                "write_behind" => {
                    input.parse::<Token![=]>()?;
                    write_behind = input.parse::<LitBool>()?.value;
                }
                other => {
                    return Err(syn::Error::new(
                        key.span(),
                        format!("unknown attribute `{other}`"),
                    ));
                }
            }

            // Consume trailing comma if present
            if !input.is_empty() {
                input.parse::<Token![,]>()?;
            }
        }

        let client = client
            .ok_or_else(|| input.error("`client` is required: #[cachekit(client = name, ...)]"))?;
        let ttl = ttl.ok_or_else(|| {
            input.error("`ttl` is required: #[cachekit(client = name, ttl = 60)]")
        })?;
        let interop = interop.ok_or_else(|| {
            input.error(
                "`interop` is required: #[cachekit(client = name, ttl = 60, interop = \
                 \"get_user\", namespace = \"users\")] — it names the operation segment of the \
                 interop/v1 cache key `{namespace}:{operation}:{args_hash}`, and the spec \
                 requires it to be explicit (protocol spec/interop-mode.md, SDK requirement 1)",
            )
        })?;
        let namespace = namespace.ok_or_else(|| {
            input.error(
                "`namespace` is required: #[cachekit(client = name, ttl = 60, interop = \
                 \"get_user\", namespace = \"users\")] — cache keys are interop/v1 \
                 `{namespace}:{operation}:{args_hash}` and the namespace segment cannot be empty",
            )
        })?;

        Ok(MacroArgs {
            client,
            ttl,
            interop,
            namespace,
            secure,
            distributed_lock,
            write_behind,
        })
    }
}

// ── Return-type extraction ───────────────────────────────────────────────────

/// Extract `T` from `Result<T, E>` in a function's return type.
fn extract_ok_type(ret: &ReturnType) -> syn::Result<Type> {
    let ty = match ret {
        ReturnType::Type(_, ty) => ty.as_ref(),
        ReturnType::Default => {
            return Err(syn::Error::new_spanned(
                ret,
                "#[cachekit] function must return Result<T, E> where E: From<CachekitError>",
            ));
        }
    };

    // Walk through the type to find Result<T, E> and extract T.
    if let Type::Path(type_path) = ty {
        if let Some(seg) = type_path.path.segments.last() {
            if seg.ident != "Result" {
                return Err(syn::Error::new_spanned(
                    ty,
                    "#[cachekit] function must return Result<T, E> where E: From<CachekitError>",
                ));
            }
            if let syn::PathArguments::AngleBracketed(args) = &seg.arguments {
                if let Some(syn::GenericArgument::Type(first)) = args.args.first() {
                    return Ok(first.clone());
                }
            }
        }
    }

    Err(syn::Error::new_spanned(
        ty,
        "#[cachekit] function must return Result<T, E> where E: From<CachekitError>",
    ))
}

// ── Proc-macro entry point ──────────────────────────────────────────────────

/// Cache the result of an async function under an interop/v1 cache key.
///
/// Keys are `{namespace}:{operation}:{args_hash}` per the protocol's
/// interop-mode spec, so the same entry is addressable from the Python and
/// TypeScript SDKs — Python's `@cache(interop="get_user",
/// namespace="users")` computes the identical key for the same arguments.
///
/// # Attributes
///
/// - `client = <ident>` (required): Name of the `&CacheKit` parameter.
/// - `ttl = <integer>` (required): TTL in seconds.
/// - `interop = "<string>"` (required): explicit, language-neutral operation
///   segment (`^[a-z0-9][a-z0-9._-]{0,63}$`) — same meaning as Python's
///   `interop=` / TypeScript's `interop:`.
/// - `namespace = "<string>"` (required): interop/v1 namespace segment,
///   same grammar. `ns` and `nsapi` are reserved as namespaces (a compile
///   error — the CachekitIO server parses those key prefixes); operations are
///   unaffected. Neither segment may contain `..` (a compile error — the
///   server rejects `..` anywhere in a key); a lone `.` is fine.
/// - `secure` (optional flag): require encryption — every call fails with
///   `CachekitError::Config` on a client without it — and fail closed on
///   every backend error (see *Reliability behaviour*). The flag is not what
///   encrypts: on a client with encryption configured, a function without it
///   stores and reads ciphertext too, because the client's value methods
///   encrypt.
/// - `distributed_lock = <bool>` (optional, default `true`): `false` skips
///   the distributed fill lock on a cold miss, so the miss sends no lock or
///   unlock request. It saves the lock round trip before the body runs, and
///   the unlock round trip where the build keeps it on the caller's path
///   (without `l1`, under `unsync`, or after an `Err` or a failed store).
///   Concurrent misses in one process still run the body once, but
///   processes no longer wait for each other's fill: N processes that miss
///   one key together may each run the body and store it. Use it for
///   single-process deployments or cheap, idempotent bodies. The
///   stale-while-revalidate refresh still takes the lock (it runs off the
///   caller's path). The per-function counterpart of TypeScript's per-cache
///   `stampede.distributedLock`, which defaults to off there.
/// - `write_behind = <bool>` (optional, default `false`): `true` returns a
///   cold miss once its value is in L1 and sends the backend write, then the
///   unlock, from a background task. See *Write-behind*.
///
/// # Requirements
///
/// - The function must return `Result<T, E>` where `E: From<CachekitError>`
///   — `CachekitError` itself, or the application's own error type. The
///   body's errors reach the caller unchanged and are never cached;
///   cache-layer errors that propagate (see *Reliability behaviour*) arrive
///   converted through `From`. The error type is taken from the return type
///   as written, so a one-argument alias such as `anyhow::Result<T>` works.
/// - Every non-client argument must be a plain identifier (no destructuring
///   patterns, no `x @ pattern`, no `self`) and must convert into
///   `cachekit::interop::InteropValue` via `From` (`bool`, `i32`/`i64`/
///   `u32`/`u64`/`i128`, `f64`, `&str`/`String`, `Uuid`). Unsupported
///   argument types fail at compile time.
/// - No parameter, the client included, may start with `__ck` or `__CK`
///   (a raw `r#__ck_x` too): that prefix is reserved for the macro's
///   generated locals, which would otherwise shadow the argument. Such a
///   name is a compile error.
/// - In-model *values* outside the interop ranges fail at CALL time with
///   `CachekitError::Serialization` before the body runs: non-finite floats
///   (`NAN`, `±INFINITY`) and `i128` outside `[-2^63, 2^64-1]`. This
///   fail-loud contract matches the Python and TypeScript SDKs — silently
///   running uncached would mask cross-SDK key divergence.
/// - The client must be built **without** `.namespace()` — interop keys
///   carry their own namespace segment, and reads fail closed on a
///   namespaced client.
/// - A stored entry that cannot be decoded as the return type
///   (`CachekitError::Serialization`) is treated as a miss and overwritten
///   (self-healing). On a client with encryption configured, `secure` or
///   not, this covers only post-decrypt decode failures: an entry that fails
///   AES-GCM authentication raises `CachekitError::Encryption`, which
///   propagates (fail-closed). The failed read drops the key's L1 copy and
///   leaves the backend entry in place, so the next call reads the backend
///   again: it fails while that entry remains, succeeds once any process
///   replaces it with ciphertext this client can decrypt, and is a miss once
///   it expires or is deleted.
///
/// # Requirements (continued)
///
/// - The function must be `async` — the generated body awaits the cache
///   read, the cold-miss single-flight, and SWR refresh scheduling. A sync
///   function is a clear compile-time error, never a silent no-op.
///
/// # Reliability behaviour
///
/// - **Stale-while-revalidate** (client SWR enabled — the default with the
///   `l1` feature on native targets): an L1 hit past the client's freshness
///   threshold (`swr_threshold_ratio` × entry TTL, ±10% jitter) but before
///   hard expiry is returned **immediately** — the caller never blocks on a
///   merely-stale entry — while one background task re-executes the function.
///   Its version-checked commit rewrites both layers only if no newer set or
///   delete replaced the stale entry; a successful commit renews the L1 hard
///   expiry with the full write-path TTL. Refresh dedup takes the
///   `CacheKit::single_flight` locks without waiting on them: N concurrent
///   stale readers trigger at most one re-execution per process (and, on
///   lock-capable backends, per fleet), and none while the lock call fails,
///   in which case the stale value serves until hard expiry. Hard-expired
///   entries always take the normal blocking miss path.
///   The refresh task needs a tokio runtime (skipped otherwise — the stale
///   value was already served) and captures arguments by owned copy
///   (`Clone`/`ToOwned` — already required for key derivation); the future
///   must be `Send`, so `T` and anything the body holds across an `.await`
///   must be too. `E` need not be: the refresh drops the body's error before
///   it awaits again, so `Box<dyn Error>` works. Refresh failures are
///   absorbed: the stale value keeps serving until hard expiry, where the
///   blocking path surfaces errors.
/// - **Graceful degradation**: on an outage-class backend failure —
///   transient, timeout, an open circuit breaker, or a backpressure shed —
///   the plain path fails *open*: the function executes uncached and its
///   result is returned.
///   Permanent and authentication errors propagate even on the plain path
///   (a wrong API key must fail loudly, not silently disable caching
///   forever). With `secure`, *every* backend and decryption error fails
///   *closed* and propagates: an encrypted workload never silently
///   degrades. Without the flag, a client with encryption configured still
///   propagates decryption errors and still encrypts what it writes; only
///   the outage-class backend errors above fail open.
/// - **Cold-miss single-flight**: concurrent calls that miss on the same
///   key are collapsed to one execution per process (and per fleet, when
///   the backend supports distributed fill locks — CachekitIO and Redis do,
///   with the `reliability` feature, unless `distributed_lock = false`).
///   Waiters re-read the filled entry instead of recomputing. See
///   `cachekit::flight`.
///
/// # Write-behind
///
/// By default a cold miss waits for its backend write before it returns. With
/// `write_behind = true` it returns once the value is serialized (and
/// encrypted, on an encrypting client) and in L1, which saves that round trip.
/// Opt in only where these costs are acceptable:
///
/// - **Visibility**: until the write lands, other processes miss the key. The
///   distributed fill lock, if taken, is held until then, so a process already
///   waiting on it still finds the fill.
/// - **Loss**: a write still in flight when the tokio runtime shuts down is
///   lost, and the next call recomputes.
/// - **Invalidation**: a `delete` or `set` through this client or a clone
///   waits for the pending write and wins, unless that write timed out: the
///   backend may still apply a timed-out write later, as with any `set`. One
///   from **another process**, or
///   another separately built client, can be overtaken by it, and the old value
///   is then back for its full TTL. Do not use it for values that must not
///   outlive an invalidation elsewhere, such as authorization decisions.
///
/// The runtime must keep running after the call returns. On a `current_thread`
/// runtime that nothing drives, the write does not progress, and a `set`,
/// `delete`, or backend or stale read of that key from another runtime waits
/// until it does.
///
/// A client and its clones keep at most 64 writes and 16 MiB pending. Past
/// either bound, and without an L1 (`no_l1()`, or no `l1` feature), without a
/// tokio runtime, under `unsync` or on wasm32, the write stays on the caller's
/// path as without the option. A failed background write is traced and removes
/// the L1 entry. The stale-while-revalidate refresh is unaffected.
///
/// # Example
///
/// ```ignore
/// #[cachekit(client = cache, ttl = 60, interop = "get_user", namespace = "users")]
/// async fn get_user(cache: &CacheKit, id: u64) -> Result<User, CachekitError> {
///     Ok(User { name: format!("User {id}") })
/// }
/// ```
#[proc_macro_attribute]
pub fn cachekit(attr: TokenStream, item: TokenStream) -> TokenStream {
    let args = parse_macro_input!(attr as MacroArgs);
    let input_fn = parse_macro_input!(item as ItemFn);

    match expand(&args, input_fn) {
        Ok(tokens) => tokens.into(),
        Err(e) => e.to_compile_error().into(),
    }
}

fn expand(args: &MacroArgs, mut func: ItemFn) -> syn::Result<TokenStream2> {
    let client_ident = &args.client;
    let ttl_secs = args.ttl;
    let namespace = args.namespace.as_str();
    let operation = args.interop.as_str();

    // The generated body awaits (cache reads, single-flight, SWR refresh
    // scheduling); a sync function cannot drive any of it. Fail with a clear
    // decoration-time error instead of a cascade of "await is only allowed
    // inside async functions" — no silent no-op (the sibling SDK posture).
    if func.sig.asyncness.is_none() {
        return Err(syn::Error::new_spanned(
            func.sig.fn_token,
            "#[cachekit] requires an `async fn`: the cache read, cold-miss single-flight, \
             and stale-while-revalidate background refresh all await — annotate the \
             function `async` (a sync function cannot be cached by this macro)",
        ));
    }

    // Extract the Ok type from Result<T, E>
    let ok_type = extract_ok_type(&func.sig.output)?;

    // Collect non-client parameters (ident + type) for cache key derivation
    // and SWR refresh capture. Every parameter MUST contribute to the key — a
    // silently skipped parameter means two different calls share one cache
    // entry (wrong-data collision), so anything we can't name is a compile
    // error, never a skip.
    let mut non_client_params: Vec<(&Ident, &Type)> = Vec::new();
    for arg in &func.sig.inputs {
        match arg {
            syn::FnArg::Receiver(recv) => {
                return Err(syn::Error::new_spanned(
                    recv,
                    "#[cachekit] does not support methods: a `self` receiver cannot \
                     contribute to the interop/v1 cache key — wrap a free function instead",
                ));
            }
            syn::FnArg::Typed(pat) => match pat.pat.as_ref() {
                syn::Pat::Ident(pi) => {
                    // The expansion binds its own locals under `__ck` / `__CK`
                    // (`__ck_key`, `__CK_KEY_PREFIX`, ...). A parameter with
                    // such a name would silently take the generated value in
                    // the body — and in the SWR refresh, replace the key the
                    // refresh locks and writes. One prefix rule covers every
                    // generated name, present and future.
                    let name = pi.ident.unraw().to_string();
                    if name.starts_with("__ck") || name.starts_with("__CK") {
                        return Err(syn::Error::new_spanned(
                            &pi.ident,
                            "#[cachekit] reserves the `__ck` / `__CK` identifier prefix for \
                             its generated locals: a parameter with that prefix would be \
                             shadowed by them — rename the parameter",
                        ));
                    }
                    // `x @ pattern` can bind further names the check above
                    // cannot see, and none of them could reach the key.
                    if let Some((at, _)) = &pi.subpat {
                        return Err(syn::Error::new_spanned(
                            at,
                            "#[cachekit] parameters must be plain identifiers: an `@` \
                             subpattern cannot contribute to the cache key",
                        ));
                    }
                    if pi.ident != *client_ident {
                        non_client_params.push((&pi.ident, pat.ty.as_ref()));
                    }
                }
                other => {
                    return Err(syn::Error::new_spanned(
                        other,
                        "#[cachekit] parameters must be plain identifiers: destructuring \
                         patterns cannot contribute to the cache key, and skipping them \
                         would make different calls share one cache entry",
                    ));
                }
            },
        }
    }
    let non_client_idents: Vec<&Ident> = non_client_params.iter().map(|(id, _)| *id).collect();

    // Convert each non-client argument to an InteropValue. `.clone()` keeps
    // the original binding usable by the function body; for Copy types it
    // compiles to a copy. Types outside the interop data model fail here at
    // COMPILE time with a missing `From<T> for InteropValue` — that is the
    // contract, not a bug: interop/v1 keys only hash modelable values.
    // quote_spanned pins that error to the offending parameter, not the
    // attribute.
    let interop_args = non_client_idents.iter().map(|id| {
        quote_spanned! {id.span()=> cachekit::interop::InteropValue::from(#id.clone()) }
    });

    // A locking cold miss's first read may take the key's single-flight with
    // it (`__ck_lead`): on a backend that reads and locks in one round trip,
    // the read carries the lock attempt.
    let read_swr_call = if args.distributed_lock {
        quote! { __interop_read_swr_leading::<#ok_type>(&__ck_key, &mut __ck_lead) }
    } else {
        quote! { __interop_read_swr::<#ok_type>(&__ck_key) }
    };

    // Generate cache get/set calls depending on `secure` flag.
    let (get_expr, get_swr_expr, set_expr, complete_refresh_expr) = if args.secure {
        (
            // `secure_cache()?` fails a client without encryption; on one with
            // it, the client's reads already decrypt.
            quote! {
                {
                    #client_ident.secure_cache()?;
                    #client_ident.__interop_read::<#ok_type>(&__ck_key).await
                }
            },
            quote! {
                {
                    #client_ident.secure_cache()?;
                    #client_ident.#read_swr_call.await
                }
            },
            quote! {
                let __ck_sec = #client_ident.secure_cache()?;
                __ck_sec.set_with_ttl(&__ck_key, __ck_val, std::time::Duration::from_secs(#ttl_secs)).await
            },
            quote! {
                let __ck_sec = #client_ident.secure_cache()?;
                __ck_sec.__complete_swr_refresh(
                    &__ck_key,
                    __ck_val,
                    std::time::Duration::from_secs(#ttl_secs),
                    __ck_swr_token,
                ).await
            },
        )
    } else {
        (
            quote! { #client_ident.__interop_read::<#ok_type>(&__ck_key).await },
            quote! { #client_ident.#read_swr_call.await },
            quote! {
                #client_ident.set_with_ttl(&__ck_key, __ck_val, std::time::Duration::from_secs(#ttl_secs)).await
            },
            quote! {
                #client_ident.__complete_swr_refresh(
                    &__ck_key,
                    __ck_val,
                    std::time::Duration::from_secs(#ttl_secs),
                    __ck_swr_token,
                ).await
            },
        )
    };

    // SWR refresh capture: the background task is `'static`, so every
    // argument is re-materialised as an owned value before the spawn and
    // rebound under its original name (and, for references, its original
    // shape) inside the task — the function body runs unchanged:
    //   - `&str`     → captured as `String`, rebound via `.as_str()` (exact)
    //   - other `&T` → captured as `T` via `ToOwned`, rebound as `&owned`
    //   - owned `T`  → captured via `Clone`, rebound by value
    let mut swr_captures = TokenStream2::new();
    let mut swr_rebinds = TokenStream2::new();
    for (i, (id, ty)) in non_client_params.iter().enumerate() {
        let holder = quote::format_ident!("__ck_swr_arg_{i}");
        match ty {
            Type::Reference(r) => {
                // The refresh task re-executes the body from an owned
                // snapshot rebound as an immutable borrow — mutation through
                // a `&mut` argument cannot be preserved, so reject it up
                // front instead of surfacing a confusing downstream error.
                if r.mutability.is_some() {
                    return Err(syn::Error::new_spanned(
                        ty,
                        "#[cachekit] does not support `&mut` parameters: the SWR background \
                         refresh re-executes the function from an owned snapshot, so mutation \
                         through the reference cannot be preserved — take the argument by \
                         owned value instead",
                    ));
                }
                swr_captures.extend(quote_spanned! {id.span()=>
                    let #holder = ::std::borrow::ToOwned::to_owned(#id);
                });
                let is_str = matches!(r.elem.as_ref(),
                    Type::Path(p) if p.path.is_ident("str"));
                if is_str {
                    swr_rebinds.extend(quote! { let #id = #holder.as_str(); });
                } else {
                    swr_rebinds.extend(quote! { let #id = &#holder; });
                }
            }
            _ => {
                swr_captures.extend(quote_spanned! {id.span()=>
                    #[allow(clippy::clone_on_copy)]
                    let #holder = #id.clone();
                });
                swr_rebinds.extend(quote! { let #id = #holder; });
            }
        }
    }

    // Graceful degradation: on an OUTAGE-class backend failure —
    // retryable (transient/timeout), a fast-failing open circuit breaker,
    // or a backpressure shed — the plain path fails OPEN: the
    // wrapped function runs uncached, so a cache outage costs performance,
    // not availability. A shed is the same class as CircuitOpen (the call
    // never reached the backend), and failing open adds no work a cold-miss
    // storm doesn't already create: the limiter bounds backend cache ops,
    // not origin executions, and single-flight still dedupes those.
    // Permanent and authentication errors PROPAGATE even on the plain path:
    // a wrong API key that silently fell open would run uncached forever
    // with zero signal while looking healthy. The
    // `secure` path stays fail-CLOSED on everything: backend and decryption
    // errors reach the caller, so an encrypted workload never silently
    // degrades.
    let fail_open_arm = if args.secure {
        quote! {}
    } else {
        quote! {
            Err(cachekit::error::CachekitError::Backend(__ck_be))
                if __ck_be.kind.is_retryable()
                    || matches!(
                        __ck_be.kind,
                        cachekit::error::BackendErrorKind::CircuitOpen
                            | cachekit::error::BackendErrorKind::Backpressure
                    ) => {}
        }
    };

    // `distributed_lock = false` keeps the cold miss's in-process dedup and
    // drops its distributed fill lock: no lock or unlock round trip, and no
    // cross-process suppression. The SWR refresh keeps its lock either way;
    // it runs off the caller's path, so dropping it would save no latency.
    let (lead_decl, single_flight_expr) = if args.distributed_lock {
        (
            quote! {
                let mut __ck_lead: ::std::option::Option<cachekit::flight::SingleFlight> =
                    ::std::option::Option::None;
            },
            quote! {
                match __ck_lead {
                    ::std::option::Option::Some(__ck_led) => __ck_led,
                    ::std::option::Option::None => #client_ident.single_flight(&__ck_key).await,
                }
            },
        )
    } else {
        (
            quote! {},
            quote! { #client_ident.__local_single_flight(&__ck_key).await },
        )
    };

    // Cache on success. A failed store still returns the result, so it is
    // traced (kind and key hash only). A stored fill releases the distributed
    // lock without waiting for the unlock; after an error or a failed store a
    // re-call would miss again, so the unlock stays inline and that re-call
    // never contests this call's own lock. With `write_behind` the client does
    // all of that, and sends the write off the caller's path when it can.
    let store = if args.write_behind {
        let require_encryption = args
            .secure
            .then(|| quote! { #client_ident.secure_cache()?; });
        quote! {
            if let Ok(ref __ck_val) = __ck_result {
                #require_encryption
                #client_ident.__store_behind(
                    &__ck_key,
                    __ck_val,
                    std::time::Duration::from_secs(#ttl_secs),
                    __ck_flight,
                ).await;
            } else {
                __ck_flight.release().await;
            }
        }
    } else {
        quote! {
            let __ck_stored = if let Ok(ref __ck_val) = __ck_result {
                let __ck_store = { #set_expr };
                if let Err(ref __ck_err) = __ck_store {
                    cachekit::metrics::__trace_store_error(&__ck_key, __ck_err);
                }
                __ck_store.is_ok()
            } else {
                false
            };
            if __ck_stored {
                __ck_flight.__release_detached().await;
            } else {
                __ck_flight.release().await;
            }
        }
    };

    // Capture the original function body.
    let original_body = &func.block;

    // Extract the raw return type (without `->` arrow) for type annotation.
    let ret_ty = match &func.sig.output {
        ReturnType::Type(_, ty) => ty.as_ref(),
        ReturnType::Default => {
            return Err(syn::Error::new_spanned(
                &func.sig,
                "#[cachekit] function must return Result<T, E> where E: From<CachekitError>",
            ));
        }
    };

    // Build the new function body.
    let new_body: syn::Block = syn::parse_quote! {
        {
            // Whether this call's latency is timed, drawn as its first step,
            // before its key or outcome is known. Only a call served from L1
            // on its own first read is timed, through to the value it
            // returns; one that joins another worker's fill never is.
            let __ck_sample = #client_ident.__l1_sample();

            // interop/v1 key: {namespace}:{operation}:{args_hash} — the same
            // key is computable from any SDK (protocol spec/interop-mode.md).
            // The prefix is validated and joined once per function, so a call
            // only hashes its arguments; the bytes equal `interop_key`'s.
            // The arguments are evaluated outside the block that declares the
            // static: an item is visible throughout its block, so a parameter
            // with the static's name would otherwise resolve to the static.
            // The generated `.clone()` per argument keeps the binding usable
            // by the body; for Copy types it is a copy and for `&str` it is
            // a deliberate reference copy — hence the allows.
            #[allow(clippy::clone_on_copy, noop_method_call)]
            let __ck_key = {
                let __ck_args: &[cachekit::interop::InteropValue] = &[#(#interop_args),*];
                {
                    static __CK_KEY_PREFIX: cachekit::interop::__KeyPrefix<'static> =
                        cachekit::interop::__KeyPrefix::new(#namespace, #operation);
                    __CK_KEY_PREFIX.key(__ck_args)?
                }
            };

            // Try cache hit, classified against the stale-while-revalidate
            // freshness window. A Serialization error means the stored entry
            // cannot be decoded as #ok_type (poisoned, foreign-shaped, or a
            // Python-internal CK frame) — treat it as a miss so the fresh
            // result OVERWRITES it, instead of hard-failing every call until
            // TTL expiry. Backend errors fail open on the plain path (run
            // the function uncached) and fail closed on the secure path.
            // Other errors (namespaced-client Config, decryption) propagate.
            //
            // The call counts ONE outcome in the client's stats and telemetry
            // headers: a hit by the layer that served its value, or a miss
            // when it runs the function. Its reads (this one, the
            // single-flight re-polls below) count nothing themselves.
            #lead_decl
            match #get_swr_expr {
                Ok(cachekit::SwrRead::Fresh((__ck_cached, __ck_by))) => {
                    #client_ident.__count(&__ck_key, __ck_by);
                    #client_ident.__l1_stop(__ck_sample, __ck_by);
                    return Ok(__ck_cached);
                }
                // Stale (past the freshness threshold, before hard expiry):
                // serve the cached value immediately and schedule ONE
                // background refresh. Dedup takes the same locks as the
                // cold-miss single-flight but never waits on them: the first
                // refresh task leads and re-executes the function; a task
                // that finds the in-process flight held, the distributed
                // fill lock contested, or the lock call failing, exits at
                // once without polling or
                // re-reading (no wait, no billed miss). Refresh
                // failures are deliberately absorbed (a failed commit is
                // traced, kind and key hash only) — the stale value keeps
                // being served, a later stale read retries, and hard expiry
                // falls through to the blocking path where errors surface.
                // Completion is version-checked, so a newer explicit set or
                // delete always wins over this older origin computation.
                Ok(cachekit::SwrRead::Stale((__ck_cached, __ck_by), __ck_swr_token)) => {
                    #client_ident.__count(&__ck_key, __ck_by);
                    let __ck_swr_client = ::std::clone::Clone::clone(#client_ident);
                    let __ck_swr_key = __ck_key.clone();
                    #swr_captures
                    cachekit::__swr_spawn(async move {
                        let #client_ident = &__ck_swr_client;
                        let __ck_key = __ck_swr_key;
                        #swr_rebinds
                        let _: ::std::result::Result<(), cachekit::error::CachekitError> = async {
                            let Some(__ck_flight) = #client_ident.__refresh_flight(&__ck_key).await else {
                                // Another worker is already filling this key.
                                return Ok(());
                            };
                            let __ck_result: #ret_ty = (async #original_body).await;
                            // Drop the body's error here, before the next
                            // await: holding it across one would demand
                            // `E: Send` of the spawned refresh, and
                            // `Box<dyn Error>` is not.
                            let __ck_ok = __ck_result.ok();
                            if let Some(ref __ck_val) = __ck_ok {
                                // Commit only if no newer set/delete replaced
                                // the stale entry while the origin ran. A lost
                                // version check is `Ok(false)`, not a failure;
                                // a failed commit is traced like a failed fill
                                // store.
                                let __ck_commit = { #complete_refresh_expr };
                                if let Err(ref __ck_err) = __ck_commit {
                                    cachekit::metrics::__trace_store_error(&__ck_key, __ck_err);
                                }
                            }
                            __ck_flight.release().await;
                            Ok(())
                        }
                        .await;
                    });
                    // The stale serve's own work, spawning the refresh
                    // included, is part of the call.
                    #client_ident.__l1_stop(__ck_sample, __ck_by);
                    return Ok(__ck_cached);
                }
                Ok(cachekit::SwrRead::Miss) => {}
                Err(cachekit::error::CachekitError::Serialization(_)) => {}
                #fail_open_arm
                Err(__ck_err) => return Err(__ck_err.into()),
            }

            // Cold-miss single-flight: collapse concurrent fills of this key
            // to one execution (misses are billable). While another worker is
            // filling, re-check the cache instead of recomputing. A re-check
            // still running at a contested flight's deadline counts as a miss.
            // A flight the first read took (`__ck_lead`) has made its lock
            // attempt already.
            let mut __ck_flight = #single_flight_expr;
            while __ck_flight.wait_for_fill().await {
                let Some(__ck_read) = __ck_flight.__bounded_poll(async { #get_expr }).await else {
                    continue;
                };
                match __ck_read {
                    Ok(Some((__ck_cached, __ck_by))) => {
                        #client_ident.__count(&__ck_key, __ck_by);
                        __ck_flight.release().await;
                        return Ok(__ck_cached);
                    }
                    Ok(None) => {}
                    Err(cachekit::error::CachekitError::Serialization(_)) => {}
                    #fail_open_arm
                    Err(__ck_err) => {
                        __ck_flight.release().await;
                        return Err(__ck_err.into());
                    }
                }
            }

            // The call runs the function: its one miss, counted before the
            // write-after-miss so that write's telemetry headers carry it.
            #client_ident.__count(&__ck_key, cachekit::metrics::ReadOutcome::Miss);

            // Execute original function body
            let __ck_result: #ret_ty = (async #original_body).await;

            #store
            __ck_result
        }
    };

    *func.block = new_body;
    Ok(quote! { #func })
}

#[cfg(test)]
mod tests {
    use super::{expand, segment_is_valid, MacroArgs, TokenStream2};
    use quote::quote;

    /// A sync fn must fail at decoration time with a clear, actionable error
    /// — never a cascade of "await is only allowed inside async" diagnostics,
    /// and never a silent no-op.
    #[test]
    fn sync_fn_is_a_clear_decoration_time_error() {
        let args: MacroArgs = syn::parse_quote!(
            client = cache,
            ttl = 60,
            interop = "get_user",
            namespace = "users"
        );
        let func: syn::ItemFn = syn::parse_quote! {
            fn get_user(cache: &CacheKit, id: u64) -> Result<String, CachekitError> {
                Ok(format!("User {id}"))
            }
        };
        let err = expand(&args, func).expect_err("sync fn must be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("requires an `async fn`"),
            "error must name the fix, got: {msg}"
        );
    }

    /// `&mut` parameters are rejected at decoration time: the SWR refresh
    /// task rebinds references as immutable borrows of an owned snapshot,
    /// so mutation through the argument cannot be modelled.
    #[test]
    fn mut_ref_param_is_a_clear_decoration_time_error() {
        let args: MacroArgs = syn::parse_quote!(
            client = cache,
            ttl = 60,
            interop = "get_user",
            namespace = "users"
        );
        let func: syn::ItemFn = syn::parse_quote! {
            async fn get_user(cache: &CacheKit, id: &mut u64) -> Result<String, CachekitError> {
                Ok(format!("User {id}"))
            }
        };
        let err = expand(&args, func).expect_err("&mut param must be rejected");
        assert!(
            err.to_string().contains("`&mut` parameters"),
            "error must name the constraint, got: {err}"
        );
    }

    fn expand_params(params: &TokenStream2) -> syn::Result<TokenStream2> {
        let args: MacroArgs = syn::parse_quote!(
            client = cache,
            ttl = 60,
            interop = "get_user",
            namespace = "users"
        );
        let func: syn::ItemFn = syn::parse_quote! {
            async fn get_user(#params) -> Result<String, CachekitError> {
                Ok(String::new())
            }
        };
        expand(&args, func)
    }

    /// A parameter in the reserved `__ck` / `__CK` space would be silently
    /// shadowed by a generated local, so it fails at decoration time —
    /// whatever its binding mode, raw spelling, or role (client included).
    #[test]
    fn reserved_prefix_param_is_a_clear_decoration_time_error() {
        for params in [
            quote!(cache: &CacheKit, __ck_key: String),
            quote!(cache: &CacheKit, __CK_KEY_PREFIX: u64),
            quote!(cache: &CacheKit, __ck_args: u64),
            quote!(cache: &CacheKit, mut __ck_val: u64),
            quote!(cache: &CacheKit, ref __ck_val: u64),
            quote!(cache: &CacheKit, r#__ck_key: String),
            quote!(cache: &CacheKit, id: u64, __ck: u64),
        ] {
            let Err(err) = expand_params(&params) else {
                panic!("{params}: reserved name must be rejected");
            };
            assert!(
                err.to_string()
                    .contains("reserves the `__ck` / `__CK` identifier prefix"),
                "{params}: error must name the reserved prefix, got: {err}"
            );
        }
        let args: MacroArgs = syn::parse_quote!(
            client = __ck_cache,
            ttl = 60,
            interop = "get_user",
            namespace = "users"
        );
        let func: syn::ItemFn = syn::parse_quote! {
            async fn get_user(__ck_cache: &CacheKit, id: u64) -> Result<String, CachekitError> {
                Ok(String::new())
            }
        };
        let err = expand(&args, func).expect_err("reserved client name must be rejected");
        assert!(err.to_string().contains("`__ck` / `__CK`"), "got: {err}");
    }

    /// An `@` subpattern could bind names the prefix check cannot see.
    #[test]
    fn at_subpattern_param_is_a_clear_decoration_time_error() {
        let err =
            expand_params(&quote!(cache: &CacheKit, id @ _: u64)).expect_err("@ must be rejected");
        assert!(err.to_string().contains("`@`"), "got: {err}");
    }

    /// Names that merely resemble the reserved prefix still expand.
    #[test]
    fn near_reserved_param_names_expand() {
        for params in [
            quote!(cache: &CacheKit, ck_key: u64),
            quote!(cache: &CacheKit, __c: u64),
            quote!(cache: &CacheKit, _ck_key: u64),
            quote!(cache: &CacheKit, __Ck_key: u64),
        ] {
            if let Err(err) = expand_params(&params) {
                panic!("{params}: must expand, got: {err}");
            }
        }
    }

    /// The same function with `async` added expands cleanly — proving the
    /// rejection above is precisely about asyncness.
    #[test]
    fn async_fn_expands() {
        let args: MacroArgs = syn::parse_quote!(
            client = cache,
            ttl = 60,
            interop = "get_user",
            namespace = "users"
        );
        let func: syn::ItemFn = syn::parse_quote! {
            async fn get_user(cache: &CacheKit, id: u64) -> Result<String, CachekitError> {
                Ok(format!("User {id}"))
            }
        };
        expand(&args, func).expect("async fn must expand");
    }

    /// `distributed_lock` defaults to on, takes a bool literal, and only
    /// `false` swaps in the lock-free flight.
    #[test]
    fn distributed_lock_selects_the_flight() {
        let expand_with = |extra: &str| {
            let args = syn::parse_str::<MacroArgs>(&format!(
                "client = cache, ttl = 60, interop = \"get_user\", namespace = \"users\"{extra}"
            ))?;
            let func: syn::ItemFn = syn::parse_quote! {
                async fn get_user(cache: &CacheKit, id: u64) -> Result<String, CachekitError> {
                    Ok(format!("User {id}"))
                }
            };
            expand(&args, func).map(|tokens| tokens.to_string())
        };
        for (extra, local) in [
            ("", false),
            (", distributed_lock = true", false),
            (", distributed_lock = false", true),
        ] {
            let code = expand_with(extra).expect("expands");
            assert_eq!(code.contains("__local_single_flight"), local, "{extra:?}");
            // The SWR refresh keeps its distributed lock either way.
            assert!(code.contains("__refresh_flight"), "{extra:?}");
        }
        assert!(expand_with(", distributed_lock = \"no\"").is_err());
        assert!(expand_with(", distributed_lock").is_err());
    }

    /// `write_behind` is off by default, takes a bool literal, and only `true`
    /// hands the store to the write-behind path.
    #[test]
    fn write_behind_is_opt_in() {
        let expand_with = |extra: &str| {
            let args = syn::parse_str::<MacroArgs>(&format!(
                "client = cache, ttl = 60, interop = \"get_user\", namespace = \"users\"{extra}"
            ))?;
            let func: syn::ItemFn = syn::parse_quote! {
                async fn get_user(cache: &CacheKit, id: u64) -> Result<String, CachekitError> {
                    Ok(format!("User {id}"))
                }
            };
            expand(&args, func).map(|tokens| tokens.to_string())
        };
        let default = expand_with("").expect("expands");
        assert!(!default.contains("__store_behind"));
        assert_eq!(
            default,
            expand_with(", write_behind = false").expect("expands")
        );
        for extra in [", write_behind = true", ", secure, write_behind = true"] {
            let code = expand_with(extra).expect("expands");
            assert!(code.contains("__store_behind"), "{extra:?}");
        }
        assert!(expand_with(", write_behind = \"yes\"").is_err());
        assert!(expand_with(", write_behind").is_err());
    }

    /// Mirror of interop.rs's validate_segment acceptance table — the two
    /// implementations must not drift (see the NOTE on validate_segment).
    #[test]
    fn segment_grammar_table() {
        for ok in [
            "a",
            "0",
            "users",
            "users.fetch_by_id",
            "a-b_c.d",
            &"a".repeat(64),
        ] {
            assert!(segment_is_valid(ok), "{ok:?} should be accepted");
        }
        for bad in [
            "",
            ".users",
            "-users",
            "_users",
            "Users",
            "users\n",
            "users:x",
            "users/x",
            "usérs",
            &"a".repeat(65),
        ] {
            assert!(!segment_is_valid(bad), "{bad:?} should be rejected");
        }
    }

    /// Mirror of interop.rs's namespace reservation: `ns` / `nsapi` are a
    /// compile error as `namespace`, but stay valid as the operation.
    #[test]
    fn reserved_namespace_is_a_compile_error() {
        let attr = |interop: &str, namespace: &str| {
            syn::parse_str::<MacroArgs>(&format!(
                "client = cache, ttl = 60, interop = {interop:?}, namespace = {namespace:?}"
            ))
        };
        for reserved in ["ns", "nsapi"] {
            let Err(err) = attr("get_user", reserved) else {
                panic!("namespace {reserved:?} must be rejected");
            };
            assert!(
                err.to_string().contains("reserved"),
                "error must name the reservation, got: {err}"
            );
            assert!(
                attr(reserved, "users").is_ok(),
                "operation {reserved:?} must be accepted"
            );
        }
        assert!(attr("get_user", "nsx").is_ok());
        assert!(attr("get_user", "nsapi2").is_ok());
    }

    /// Mirror of interop.rs's `..` ban: a compile error in either segment,
    /// while lone dots, including a trailing one, stay valid.
    #[test]
    fn double_dot_segment_is_a_compile_error() {
        let attr = |interop: &str, namespace: &str| {
            syn::parse_str::<MacroArgs>(&format!(
                "client = cache, ttl = 60, interop = {interop:?}, namespace = {namespace:?}"
            ))
        };
        for (interop, namespace) in [("get_user", "a..b"), ("x..y", "users"), ("x..", "users")] {
            let Err(err) = attr(interop, namespace) else {
                panic!("{interop:?}/{namespace:?} must be rejected");
            };
            assert!(
                err.to_string().contains("must not contain"),
                "error must name the '..' ban, got: {err}"
            );
        }
        assert!(attr("users.fetch.by_id", "app.").is_ok());
    }
}
