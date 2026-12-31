# Changelog

All notable, user-visible changes to konserve are documented here.

## 0.9

### Added
- **Conditional deletes.** `dissoc` honours `:expected-revision`: the key is
  removed only while it still holds that revision, else the call rejects with
  `:konserve/revision-mismatch`. Supported by the memory store, both file
  stores, IndexedDB and write-through, frontend-first tiers over them; other backends keep
  refusing the option until they implement `PConditionalDeleteBackingStore`.
  Its `-conditional-delete?` answers for the instance, since some services
  behind one protocol ignore the condition of a delete.
  `konserve.core/conditional-dissoc?` tells.
- **`:write-once?` for sweeps.** `konserve.gc/sweep!` deletes each key on
  condition where the store can, which on a remote store is a read and a delete
  per key. Keys that this predicate names are never written again, so they are
  deleted in batches as before.
- **CBOR writes are checked.** A value written by the boring serializer is
  decoded and compared with the value before the blob is stored
  (`konserve.serializers/*verify-boring-writes*`, default true), as zstd frames
  already are. An error of the codec then fails the write with
  `:boring/verification-failed` and leaves the previous value in place. It costs
  about as much as the encoding. A write handler of a custom type runs twice and
  must return the same for the same value.
- **Clojurific.** The memory store, the Node filestore and the Boring
  serializer run on [Clojurific](https://github.com/WhimsicalCode/clojurific)'s
  native Node ES modules, checked in CI by `bin/test-clojurific`. See
  "Clojurific on Node" in the README for the compiler override and the Node
  `require` bridge.
- Wrap store credentials with `konserve.secret/secret` or resolve them on
  demand with `konserve.secret/ref`. Plain strings under known credential
  keys still work and now trigger a warning once per key. See
  [Credential handling](doc/credentials.md).
- **Conditional writes on IndexedDB.** `:expected-revision` and
  `:with-revision?` now work on the IndexedDB backend, with domain `:machine`:
  the compare and the write are one readwrite transaction, atomic against every
  tab and worker of the origin that runs a konserve version with this change.
  A tab still running an earlier konserve writes without moving the fence, so
  it is not ordered against conditional writers: a rollout must not leave
  old-version writers on the same database. A key gets a small `<key>.cas`
  fence record the first time a conditional write reads or creates it,
  whether that write lands or is rejected; keys no conditional write has touched are stored
  exactly as before, and existing databases need no upgrade. The backend now
  refuses `:sync-blob?` `false` or `nil` at connect: it never persisted anything without
  that flag, and a conditional write would have reported success unwritten.
  A conditional `update-in` on this backend can run `up-fn` and still be
  rejected (see `konserve.core/update-in`), so `up-fn` must be side-effect free.
- **Explicit recovery of staged files.** On a dedicated JVM file store,
  `konserve.filestore/cleanup-staging!` reclaims abandoned per-writer staging
  files after an interrupted write. The host must pin the directory identity
  and exclude writers through recovery. Ordinary open and GC are unchanged.

### Changed
- **`konserve.gc/sweep!` keeps a key that is written again between its listing
  and its deletion**, on stores with conditional deletes. Before, reusing the
  name of a deleted pointer during a sweep could delete the new value. Those
  stores now delete key by key: a file store sweep takes about as long as
  before, a memory store about 30 instead of 5 microseconds per key.
- Listing the keys of a file store while another process deletes them no longer
  leaves an empty file behind, which blocked its key.
- Tiered stores now populate the frontend for whole byte-array `:blob`
  reads. The cache owns a copy and uses the same generation check as EDN.
  Stream handles retain their existing pass-through behavior.
- Tiered EDN, binary and batch writes now use the same cache lock and
  generation across all policies. A queued read-through fill cannot restore
  an older value after a write or deletion. Write-around waits for eviction.
  An eviction failure after backend success reports
  `:konserve/tiered-cache-invalidation-failed` with `:backend-committed? true`.
  Synchronous ClojureScript writes that would overtake an active fill of
  the same key fail before committing with `:konserve/tiered-sync-cache-contention`.
  A frontend-only or write-behind write also reports contention if it
  cannot acquire the cache lock synchronously. Async writes wait.
- fress 0.4.317 -> 0.4.325, for ClojureScript: signed BigInts encode without
  assigning to immutable locals, so they work in ES modules.
- `AESGCMEncryptor` is now a type. The map constructor is gone and the
  positional constructor takes a key function. Use
  `konserve.encryptor/aes-gcm-encryptor` to construct one directly.
- **A lean JVM classpath.** The ClojureScript compiler and Closure (~25 MB)
  no longer reach JVM consumers: hasch, superv.async, geheimnis and incognito
  dropped it from their runtime dependencies, and it is excluded from the
  ClojureScript-only libraries that declare it (fress, cljs-node-io,
  cljs-cache). Those libraries stay runtime dependencies, so a ClojureScript
  consumer lists nothing new beyond the compiler its build already has; on
  the JVM they are a few KB that nothing loads. A JVM consumer's classpath
  goes from 41 jars (33.0 MB) to 34 (7.6 MB).
- **`cljs.cache` comes from `com.github.pkpkpk/cljs-cache` 1.0.21**, the
  maintained release of the namespace, instead of `org.clojars.mmb90/cljs-cache`
  0.1.4, which put a Boot test runner and core.async 0.2 on the classpath. A
  project carrying both had two jars with the same namespace.
- **lz4-java moves to `at.yawk.lz4/lz4-java` 1.15.0** (from
  `org.lz4/lz4-java` 1.8.0), where lz4-java is maintained now. 1.8.0 has
  CVE-2025-12183, CVE-2025-66566 and later advisories, one of them in
  `LZ4FrameInputStream`, which reads every `:lz4` value; the fixed releases
  exist only under the new coordinate (`org.lz4` 1.8.1 is a relocation POM).
  The `net.jpountz.lz4` packages and the LZ4 frame format are unchanged, and
  values written with 1.8.0 read back (tested against bytes 1.8.0 wrote). It
  still targets Java 7. A consumer that excludes or pins `org.lz4/lz4-java`
  should switch the coordinate, or both jars end up on the classpath.
- clojure 1.12.7, hasch 0.4.104, superv.async 0.3.56.
- **boring 0.1.45** (from 0.1.42). In stores that write CBOR, a
  `java.time.Instant` comes back as an `Instant` instead of a `Date` cut to
  milliseconds, and keywords and symbols with a slash in the namespace keep
  their two parts. Both have new names in the format, which an older boring
  returns as tagged data, so upgrade readers before writers. Values that would
  come back changed or unreadable are refused.
- **boring 0.1.42** (from 0.1.35). The JVM codec writes the same bytes; the
  releases in between bring boring to Jolt. Boring stores written on Jolt now
  hold every value type the JVM writes, doubles included, with the JVM's
  bytes, limits and error types.
- **On Jolt, stores report `:zstd` where libzstd loads.**
  `available-compressors`, and so `supported-compressors` of a store, now
  probes libzstd on Jolt instead of answering without it, so a library
  choosing a compressor for new data can choose zstd there too.

### Fixed
- **Sweeps finish outstanding deletes before reporting a failed submission or
  an interrupted JVM wait.** A caller can release its collection guard after
  `konserve.gc/sweep!` completes without a late delete racing the next write.
  Synchronous sweeps restore the caller's interrupt flag after draining.
- IndexedDB binary reads now skip the record header in `konserve.binary/to-bytes`. The shared Web stream reader also fixes a trailing zero byte in multi-chunk `read-web-stream` results.
- **`konserve.core` loads with trove 1.2.0.** Since 0.9.421 it failed to load
  on the JVM with `Method code too large!` when trove 1.2.0 was on the
  classpath, as it is through konserve-redis (carmine 3.8.0) or konserve-sync:
  the read/write path was one go block, which compiles to one JVM method, and
  trove 1.2.0's log calls expand to enough more code to take it past 64KB. Its
  read-first branch and its locked attempt are now functions of their own; the
  largest of the three is about 49KB. CI loads every namespace with trove 1.2.0.
- **`:revision` is system-managed.** A metadata fn passed to the 5-arity
  `update-in` or `assoc-in` can no longer set the stored `:revision`: konserve
  puts the freshly minted one back after the fn runs. A fn that carried an old
  revision forward let a reader holding that revision fence successfully
  against content it never saw.
- **`:expected-revision false` is refused**, like `nil`, with
  `:konserve/invalid-expected-revision`. It was accepted, and the memory and
  lock-based default stores read it as "unconditional" and overwrote the key.
- **Revision-bearing reads are refused on a store that cannot compare-and-set.**
  `get`/`get-in` with `:with-revision? true` now throw
  `:konserve/with-revision-unsupported` there, as `revision` already did,
  instead of handing back a token no write on that store can honour.
- **Create-if-absent is decided by whether the key exists.** An
  `:expected-revision` of `absent` used to be compared with the stored
  `:revision`, so a key whose metadata held the absent sentinel (possible
  through a metadata fn before `:revision` was system-managed), or no metadata,
  passed as missing and was overwritten. A stored `:revision` that is not a
  minted token (absent, `false`, `nil`, blank, not a string) now never matches:
  a token expectation against it is `:konserve/revision-unavailable`.

### Added
- **Ask a store which compressors it writes, and switch the one it writes new
  values with.** `konserve.core/supported-compressors` returns the compressor
  types a connected store can write on this platform (`:none` included), and
  `konserve.core/assoc-compressor` returns the store writing new values with
  another one; values already written keep theirs, since the compressor is
  recorded per value. Every backend built on `DefaultStore` answers without
  declaring anything. The memory store answers `#{:none}`, a tiered store
  answers for its backend, and a backend with its own encoding that does not
  implement `konserve.protocols/PEncodingSupport` answers nil, which callers
  should read as "writes uncompressed". This lets a library choose a
  compressor for new data only where it applies, instead of keeping a list of
  backends.
- **`:zstd` works on every platform.** On the JVM,
  compressor byte 2 now uses the pure-Java
  [zstd-java](https://github.com/replikativ/zstd-java), a regular dependency,
  so it no longer needs `com.github.luben/zstd-jni` and works in GraalVM native
  images. Each frame now declares its content size and carries a checksum, and
  is compressed and decompressed in one call instead of through a stream per
  blob. ClojureScript now compresses too, through the npm package
  [@replikativ/zstd](https://github.com/replikativ/zstd-js) (a port of
  zstd-java that writes the same frames), which shadow-cljs installs from
  konserve's `deps.cljs`. Blobs written through zstd-jni stay readable on both
  platforms. Every zstd frame is decompressed and compared with its input
  before the blob is stored (`konserve.compressor/*verify-zstd-writes*`,
  default true), so a compressor bug fails the write instead of losing data;
  it costs one decompression per zstd write. Requirements and changes that
  come with it:
  - zstd-java needs JDK 17, and konserve now loads it on the JVM whether or
    not `:zstd` is selected. konserve therefore needs JDK 17 or newer.
  - `@replikativ/zstd` is an ES module. Node targets need Node 20.19 or newer,
    or 22.12 or newer, to `require` it.
  - `zstd-compressor` accepts its `level` argument and ignores it: zstd-java
    has one level.
  - On Jolt, byte 2 uses the system libzstd through `jolt.ffi`, declared as an
    optional `:jolt/native`. It writes level-3 frames with content size and
    checksum, verified like the JVM's, and reads what zstd-java, the
    ClojureScript compressor and zstd-jni wrote, including concatenated and
    skippable frames. Without libzstd, konserve still loads and byte 2 throws
    `:konserve/unsupported-compressor` when used (previously
    `:konserve/missing-optional-dependency` when zstd-jni was absent).
    When konserve comes from a jar, whose `deps.edn` Jolt does not read, the
    first zstd use loads libzstd from the same candidates.
    `interop/check-jolt-encoding.sh` checks that the JVM and Node read zstd
    stores Jolt wrote and Jolt reads theirs, and that Jolt and the JVM read
    each other's AES stores.
- **Paged GC sweeps and non-atomic batch deletion.** `konserve.gc/sweep!`
  reads key metadata one page at a time where a store supports it
  (`PKeyPage`; `k/key-page`), instead of materializing every key, and deletes
  through `k/batch-dissoc` (`PBatchDelete`), a non-atomic batch independent of
  the atomic `multi-*` operations: missing keys count as deleted, and a
  partial failure throws with `:deleted` and `:failed`. `DefaultStore` serves
  it from a backing's native batch delete (`PBatchDeleteBackingStore`), or
  from its atomic `-multi-delete-blobs` in chunks of 100 keys (JDBC, Redis,
  RocksDB, DynamoDB), for in-place backings. The sweep keeps its arities and
  adds bounded fallback concurrency, cancellation and a statistics-only
  result. A scan is not a snapshot: the write-guard cutoff must still be read
  before marking.
- **Authenticated encryption with `:aes-gcm`.** AES-256-GCM encrypts complete
  serialized metadata and value segments, with fresh per-segment salt and
  associated data binding ciphertext to its layout version, key and slot.
  `konserve.core/seal` / `unseal` provide the same protection for
  materialized binary payloads; streaming binary remains explicitly raw.
- **`konserve.protocols/PEncryptor`.** Encryption is separated from streaming
  serialization so authentication completes before plaintext is decoded.
- **Metrics, without wrapping a store.** `konserve.metrics` reports every
  operation to a process-wide registry of sinks — `(add-sink! id f)` /
  `(remove-sink! id)`, each a `(fn [event])` — at three levels: `:api` (what
  a caller waits for, per public function), `:io` (the backend's own work per
  blob operation, below the lock — the S3 round trip, the fsync — with the
  bytes a write serialized), and `:lock` (the wait for the in-process key
  lock). Events carry the store's `:backend` and `:store-id`, which
  `connect-store`/`create-store` now also stamp, namespaced, into a
  `DefaultStore`'s `:config`. No store changes identity or type, every
  backend on `DefaultStore` is covered, a throwing sink is logged and never
  fails an operation, and with no sink the cost is one deref per measurement
  site.

### Fixed
- **A function literal inside `async+sync` compiles under ClojureScript.** The
  macro's rewrite of the synchronous branch added `:tag nil` to every form
  that carried metadata but no type hint. On a `(fn ...)` form, ClojureScript
  then wraps the function in `with-meta`, and in some positions (an `or`
  default, a function returning a function) emits invalid JavaScript
  (`with_meta(return (function ...`), so the namespace fails to load. The
  rewrite now translates an existing type hint and adds none.
- **A tiered write-through `multi-assoc`, `multi-dissoc` or `dissoc` is no
  longer undone by an older read-through fill.** `assoc-in` and `update-in`
  already changed the frontend under the cache lock and advanced the cache
  generation; these three did not. A fill that read a key before the write
  could then write the old value back into the frontend (a deleted key came
  back), and `:frontend-first` reads returned it from then on. They now commit
  to the backend first and change the frontend under the lock. A failed
  frontend `multi-assoc` evicts its keys instead of only logging, and a failed
  eviction throws `:konserve/tiered-cache-invalidation-failed` with
  `:backend-committed? true`, naming the keys under `:keys` (and, for one
  key, `:key` as before).
- **`batch-dissoc` on a lock-free store (LMDB) accepts every key the store
  accepts.** It ordered its per-key locks by hashing each key, also on lock-free
  stores, which take no locks: hasch cannot hash some key types, e.g.
  `java.time.Instant`, so such a key made the batch throw before the store saw
  it. A lock-free store's keys are no longer hashed; a store that takes locks
  still orders them by hash. On `DefaultStore`, logical keys that share a physical key
  (`\a` and `"a"`) were deleted but the result was then rejected as incomplete;
  the physical key's outcome is now reported for each of them. Its `:dissoc`
  write hooks run after the batch's locks are released: a hook that read another
  key of the same batch waited on a lock its own batch held.
- **konserve's in-process locks are mutexes, not token channels.** The
  per-key store locks (`locked`, `go-locked`) and the tiered store's cache lock
  were core.async channels holding one token. On the JVM a channel accepts at
  most 1024 pending takes: with 3,000 async writers on one key of a memory
  store, 987 writes ended without a result and up to 958 ran inside the "lock"
  at once. A take that failed, or an interrupted synchronous waiter, released a
  token it never held. The locks are now `konserve.impl.mutex`: an atom with a
  queue of waiters, no waiter limit, a wait that does not complete (an
  interrupted thread; on Jolt a go block or fiber interrupted or killed while
  parked) gives up its place or passes on a lock handed to it meanwhile, and
  the lock is taken before the bracket that releases it. Waiters are served in
  arrival order, synchronous and asynchronous alike, so code taking several
  keys must take them in one consistent order. `get-lock` returns
  such a lock instead of a channel. On Jolt, an interrupt that lands between
  the lock's own steps is not covered.
- **A synchronous ClojureScript operation on a key held by an asynchronous one
  throws** (`:konserve/sync-lock-contention`). It used to run inside the
  holder's critical section and then release the holder's lock. ClojureScript
  cannot wait synchronously; the asynchronous API waits. A synchronous
  single-key write-through write (`assoc`, `update` and their `-in` forms) to
  a tiered store whose cache lock is held can evict the frontend key
  after committing if no active fill is already writing that key.
- **go-checking and per-key locks:** under `clojure.core.async.go-checking`, a
  synchronous call inside a go block that would wait for a per-key lock throws,
  as `<!!` does; one that finds the lock free proceeds. The tiered cache's
  synchronous lock take checks whether or not the lock is free, as before. The
  flag is read when konserve loads; core.async reads it when it loads.
- **Write-hook `:value` is documented per operation.** For `assoc` and
  `assoc-in` it is the value written at `:key-vec` (the leaf of a nested
  write), so a consumer that follows the store replays it there with
  `assoc-in`; for `update` and `update-in` it is the key's whole value after
  the update, since the update function cannot be replayed. A consumer that
  took a nested `assoc-in`'s `:value` as the key's whole value (konserve-sync
  did) replicated the leaf as the key's value. The compliance test checks both
  shapes for every store.
- **A tiered store with `:read-policy :frontend-first` caches a key's whole
  value or nothing (reads, and `:write-through` writes).** A cold nested read
  (`get-in [:k :a]`) cached `{:a ...}` as the value of `:k`; a read whose path
  the cached value lacked wrote the backend's path into it; and a
  write-through nested write (`assoc-in`, `update-in`) to a key the frontend
  did not hold cached only the written path. Later reads of `:k` took that as
  the whole value and lost every other field. Present since the tiered store
  was added. A read is now a cache hit when the frontend holds the key,
  whatever the path finds in its value (a path the value lacks returns the
  caller's not-found value; a file-store frontend answered `nil`), and a cold
  read of a path that
  resolves caches the key's whole value; its frontend write hook reports `[k]`
  and that value. A frontend that is itself a tiered store therefore receives
  whole values, into its own backend too under `:write-through`: it is a cache
  of this store's backend. Such a frontend is asked for a nested path rather
  than the whole key, so a read of a path that resolves nowhere starts no fill
  in it either. A write-through nested write (without a revision
  option, which evicts as before) to a key the frontend does not hold leaves
  it uncached instead of replaying, and a top-level update caches the value
  the backend stored (replayed on an empty frontend, it ran the function on
  nothing: backend `10`, `(update store k (fnil inc 0))` cached `1`); a warm
  cache receives the complete value the backend committed. A persistent frontend (IndexedDB,
  a file store) keeps partial entries written before the upgrade; under
  `:write-through` or `:write-around` its entries are disposable and can be
  cleared, but under `:write-behind` or `:frontend-only` it may hold the only
  copy of recent writes. Still open: under `:write-behind` and
  `:frontend-only` a nested write or update to a key the frontend does not hold
  caches the written path alone, and a fill writes `:edn` metadata whatever
  the backend's metadata says.
- **A tiered store's cache fills no longer block core.async dispatch threads
  while they wait for the cache lock (JVM).** A `:frontend-first` read that
  misses the frontend starts a fill of the frontend that the read does not wait
  for. For a synchronous read that fill waited for the cache lock by blocking
  its core.async dispatch thread; while an asynchronous operation held the
  lock, more cold reads than dispatch threads stalled the pool, including the
  holder that would release the lock. Fills now park on the lock in either read
  mode; the frontend write is still synchronous for a synchronous read. Under
  `clojure.core.async.go-checking` the blocking wait threw, so a synchronous
  read never warmed the cache; it now warms a frontend that is not itself a
  tiered store, as it does without go-checking. Work in a fill that blocks by itself (a single-key fill into a
  write-through tiered frontend, or a write hook that writes synchronously to
  the store while the lock is held) can still hold a dispatch thread.
  ClojureScript is unchanged: a synchronous read's fill is dropped when the
  lock is held.
- **A throwing write hook never reaches the writer.** Hooks run after the write
  has committed, but the catch covered `Exception` only (JVM) and `js/Error`
  only (CLJS), so an `Error` such as core.async's `AssertionError` on an
  overfull channel, or a thrown non-Error value, escaped into the caller of a
  write that had succeeded. Any throwable is now logged and the remaining
  hooks still run.
- **IndexedDB now honors caller encoding configuration.** Its connect helper no
  longer discards the nested encryptor/compressor configuration.
- **Connecting to an existing IndexedDB store opens it again.** The previous
  fix (connect no longer writes) skipped `-create-store` for a store that
  already exists — and for the IndexedDB backing, `-create-store` *is* the open:
  `indexedDB.open` both creates and opens, and the handle it yields is what
  every later transaction needs. A reconnect to an existing store therefore
  left the handle nil, and the first access failed with "Cannot read properties
  of null (reading 'transaction')" — every datahike-in-the-browser reconnect.
  Backings whose create is also their open now implement the optional
  `PBackingOpen` (`-open-store`), which connect calls for an existing store;
  `-create-store` still runs only for a missing one, so the read-only
  existing-store path is preserved for object-store backings.
- **Connecting to an existing store no longer writes.** `connect-default-store`
  called `-create-store` unconditionally on every connect — "auto-create on
  connect" implemented as "create on connect". On an object-store backing that
  is a PUT of the store marker, so every connect to an EXISTING store performed
  a write it had no reason to perform: a reader holding read-only credentials
  could not connect at all, and (measured against S3 in
  replikativ/datahike-serverless#6) a cold datahike tenant open cost 2 PUTs —
  it probes and then connects, writing the marker twice — where the correct
  number is zero. Connect now probes `-store-exists?` first and creates only
  what is missing: the existing-store path is a HEAD/stat, read-only
  credentials work, and auto-create is untouched for a missing store. The
  first-connect race is benign and no worse than before — `-create-store` has
  always had to be idempotent, since until now it ran on every connect.

### Added
- **Conditional writes (`:expected-revision`), with an explicit capability.** A
  write can now be made conditional on the revision the caller read: it lands
  only if the stored revision is still that one, and otherwise raises
  `{:type :konserve/revision-mismatch}` having written nothing and — for
  `update-in` — WITHOUT running `up-fn`. Pass
  `konserve.core/absent` to mean "only if this key does not exist".
  `:with-revision? true` reports the revision a read saw or a write produced, so
  a fencing caller can chain writes without a re-read; on a read it returns
  `[value revision]`, on a write `[[old new] revision]`.

  The capability is EXPLICIT and a store that lacks it REFUSES rather than
  ignoring the option — silently degrading to an unconditional write is worse
  than having no fencing, because the caller asked for a guarantee and got a knob
  that reads as handled. `conditional-write-domain` reports how far a store's
  guarantee reaches (`:process`, `:machine`, `:global`) rather than a boolean,
  since the API is uniform and the guarantee is not: `true` would let someone
  running two processes against a memory store, or two machines against a
  filestore, believe they were fenced when they were only serialized against a
  narrower set of writers. `conditional-write?` compares against a domain you
  need. Backed by `konserve.compliance-test/conditional-write-compliance-test`,
  which any backend can call — a store without the capability passes it by
  refusing.
- **Simulation testing harness** (`konserve.simulation.backing`, `.crash`,
  `.memory`). A fault-injecting wrapper around any `PBackingStore` (19
  per-operation error and corruption rates, seeded from a `SplittableRandom` so
  runs replay exactly), a crash simulator that tracks sync points and discards
  unsynced state at each of the six steps of the `DefaultStore` write path, and
  an in-memory backing store for tests that should not touch a filesystem. Comes
  with 99 tests / 2427 assertions covering error propagation, atomicity,
  durability across reopen, orphaned `.new`/`.backup` handling, GC under crash,
  and concurrency and resource-exhaustion stress. Two properties carry most of
  the weight: corruption is never silently absorbed (a read returns exactly what
  was written or fails), and acknowledged writes are durable under chaos, swept
  across seeds. The suite is mutation-tested — removing fault injection, crash
  injection, resource limits, deletes or konserve's per-key lock each produces
  failures. Folded in from an out-of-tree repository so the backing
  implementations track the protocols they wrap. See
  [doc/simulation-testing.md](doc/simulation-testing.md).

  These namespaces are marked `^:no-doc` and are **internal**: they ship in the
  jar so backends and downstream projects can test against them, but they carry
  no compatibility guarantee and may change or move in any release.
- **Monotonic write stamps** — `:last-write` metadata is now issued by a
  process-global monotone clock (`utils/now` = `max(wall-clock,
  previous-stamp)`): stamps never go backwards under wall-clock retreat
  (NTP step-backs, VM suspend/resume, manual clock sets) — the stamp holds
  at its high-water mark until real time catches up. This makes
  `konserve.gc/sweep!`'s safety argument hold by construction: an object
  written under a collector's guard can no longer be stamped *before* the
  cutoff that protects it and be deleted while live. Deliberately
  non-strict (no `+1` per stamp): a strict clock would run ahead of
  physical time above 1000 writes/second and stall collection after a
  restart following a bulk import; same-millisecond ties remain possible
  and are fail-safe (the sweep spares equality — garbage retained one
  cycle, never a live deletion). Stamps still read as wall time (`Date`);
  external collectors must obtain their cutoffs from
  `utils/now`/`utils/monotonic-now-ms` (the same source) rather than raw
  clock reads. Single-process only, as before.
- **`PReadMissSafe` marker protocol** (`konserve.impl.storage-layout`). A backing
  store implements it to declare that a read of an absent key is side-effect-free
  and reports the miss cleanly — its `-read-header` throws
  `(store-key-not-found-ex store-key)` on an absent key, with no side effect. When
  a backing declares it, `io-operation` learns existence from the read itself and
  skips the separate `-blob-exists?` probe, removing a redundant round-trip (an S3
  `HEAD` before the `GET`). The default filestore deliberately does **not**
  implement it — its `-create-blob` opens with `CREATE` and would materialise an
  empty blob on a probe-free missing read — so filestore behaviour is unchanged.
  New helpers: `store-key-not-found-ex`, `store-key-not-found?`,
  `store-key-not-found`.
- **`dissoc` opt `:ignore-existence?`.** `dissoc` normally probes with
  `-blob-exists?` so it can return whether the key existed (`true`) or was absent
  (`false`) — konserve's contract, enforced by the compliance suite. A caller that
  does not need that boolean (e.g. a GC bulk sweep) can pass
  `{:ignore-existence? true}` to skip the probe on a `PReadMissSafe` backing (whose
  delete is idempotent), returning `true`. On non-miss-safe backings the hint is
  ignored and the probe stays.

- **The IndexedDB backend implements `PReadMissSafe`.** A browser read was two
  IndexedDB transactions — `.getKey` (the `-blob-exists?` probe) then `.get` — and
  is now a single `.get` (read-modify-write ops drop their `.getKey` too). Its
  `-create-blob` is side-effect-free and `read-blob` now signals
  `store-key-not-found-ex` on an absent key. (`dissoc`'s single-key fast path also
  honours `:ignore-existence?`; the multi-key GC delete path is a separate
  follow-up.)
- **`:BoringSerializer` (serializer byte 3)** — [boring](https://github.com/replikativ/boring),
  an RFC 8949 CBOR codec that runs on the JVM *and* ClojureScript from one
  implementation. Unlike `:CBORSerializer` (byte 2, clj-cbor) it accepts read
  handlers rather than throwing on them, and unlike `:FressianSerializer` it is
  not JVM-only. Because the payload is standard CBOR, a store written by
  Clojure can be read by any language with a CBOR library:
  `interop/read_konserve_blob.py` is the whole format in one file, and
  `konserve.interop-python-test` runs it against a real blob so it cannot drift
  from what konserve writes.
- **`:zstd` compressor (compressor byte 2)**, via the optional dependency
  `com.github.luben/zstd-jni`. Loaded reflectively so the native binaries stay
  out of every user's dependency graph; when absent, byte 2 resolves to a
  compressor that throws an actionable message instead of the namespace failing
  to load. On one 512-datom blob zstd-3 was 23x faster than LZ4-HC *and* about
  half the size, which is why `:lz4` stays the fast compressor rather than
  being switched to the high one.

### Fixed
- **`multi-get`, `multi-dissoc` and a copy-and-rename layout no longer drop
  `:expected-revision` silently.** Three ways the option could be asked for and
  not honoured, each of which now raises instead:

  - `multi-get` forwarded it to the backing. A read cannot be fenced, so on its
    own that is merely meaningless — but a backing that fences ITSELF has to
    remember, for the duration of one conditional write, the metadata konserve
    read under the lock, because `-sync` runs on a different blob record than the
    read did. `multi-get` takes no per-key lock and closes no rows, so such a
    read looked exactly like the read belonging to an in-flight fenced write and
    replaced the metadata that write was about to compare against. Reproduced on
    konserve-jdbc: the fenced write reported SUCCESS and overwrote the value that
    had committed in between.
  - `multi-dissoc` forwarded it into `-multi-delete-blobs`, where every backing
    ignores it, so a caller asking for a fenced batch delete was told it
    happened. `multi-assoc` has always refused; this is the same rule.
  - A backing that declares `PSelfConditionalWrite` now LOSES its domain when the
    store is configured `:in-place? false`. That layout writes `<store-key>.new`
    and renames it into place, so the storage layer's precondition is evaluated
    against a key that by construction does not exist — every such write is a
    create, and creates succeed — while the rename that follows compares nothing.
    A lock-based claim is unaffected and must be: there konserve holds the lock
    and evaluates the revision itself, across the write and the rename, which is
    how the filestore (`:in-place? false` by default) is fenced correctly.

  Every released self-fencing backend sets `:in-place? true`, so no default
  deployment was affected; `connect-default-store`'s own default is `false`, and
  a caller's `:config` is merged over a backend's, so the guarantee rested on a
  flag rather than on anything structural.

- **Compression combined with encryption never worked.** The read path nested
  the wrappers the opposite way round from the write path, so it tried to
  *decompress ciphertext*: `zstd` + `aes` failed with "Unknown frame
  descriptor", `lz4` + `aes` with "Stream unsupported". Both defaults are null,
  and null is identity, so the order was invisible in every configuration the
  tests covered — while the README documents compression and encryption
  configured together. A new `konserve.compressor-encryptor-matrix-test` walks
  every compressor × encryptor × serializer combination through a real store,
  and asserts that a compressed+encrypted blob is smaller than an
  encrypted-only one, which pins the order rather than just the round trip.
- **The LZ4 compressor truncated its own frames.** It called `.flush` rather
  than `.close`, and `LZ4FrameOutputStream.flush` does not write the frame's
  EndMark. Fressian never noticed, because it stops reading at the end of a
  value; the CBOR serializer reads to EOF and hit the truncation with "Stream
  ended prematurely". A compressor bug that only one serializer could see,
  which is why the matrix runs over both.
- **LZ4 was broken on every GraalVM JDK, not just native images.**
  `native-image-build?` tested only whether `org.graalvm.nativeimage.ImageInfo`
  was on the classpath — and that class ships with every GraalVM JDK, so an
  ordinary JVM run on GraalVM took the native-image path: NPE on write, throw
  on read. It now asks `ImageInfo/inImageCode`, which is the question that was
  meant.
- **A `:frontend-only` tiered store no longer deletes the shared backend.** `-delete-store
  :tiered` deleted the backend unconditionally. Under `:write-policy :frontend-only` the
  store is a read-through **cache** over a backend that another peer OWNS and that this
  one must never write — deleting is the most destructive write there is, so a cache peer
  calling `delete-store` (or Datahike's `delete-database`) would take the authoritative
  data with it. It now deletes only its own cache; under every other policy the store owns
  its backend and both tiers go. This was latent while tiered delete silently did nothing
  (see below) — fixing the missing await made it reachable.
- **Node file backend: `delete-store-async` was broken in three ways, and never ran.**
  Wiring `-delete-store :file` to the async variant (above) exposed it. `iofs/arm-r`
  yields **`[?err]`** — a vector — but it was bound as a bare `?err`, so the success
  value `[nil]` was truthy and the function **always took the error branch**: it
  returned `[nil]` *as if it were an error* and never reached the fsync at all. Once
  that was fixed, two more surfaced: it fsynced `base` — the directory `arm-r` had just
  deleted — where the sync twin correctly fsyncs the **parent**; and `sync-base-async`
  called `.force` on the result of `open-async-file-channel` without checking whether
  it was an `Error`. It now returns nil on success and the error on failure, matching
  the sync `delete-store`.
- **`delete-store` now honours `:sync?` — and `:tiered` actually deletes.**
  `-delete-store` was the one store method that ignored its `opts`: `:memory` and
  `:file` (JVM and Node) returned a plain value whatever `:sync?` said, so an async
  caller could not await the deletion — and `delete-store` defaults to
  `{:sync? false}`, so async is the *common* path. Worse, `:tiered` called
  `(delete-store backend-config)` with **no opts** — the async default — and then
  dropped the returned channel, so **deleting a tiered store over an async backend
  (e.g. S3) removed nothing at all**, silently, with any error swallowed into a
  channel nobody read. All four implementations now follow the same contract every
  other store method obeys: a value under `{:sync? true}`, otherwise a channel that
  delivers when the deletion is *complete*. The Node file backend now also uses its
  existing non-blocking `delete-store-async` on the async path.
  The contract is documented on the `-delete-store` multimethod and pinned by tests
  (previously `memory-store-delete` *asserted* the broken behaviour).

### Changed
- **A fenced key carries a sidecar lock file (`<key>.cas`).** It exists because
  konserve replaces a value by renaming a new file over it, which orphans a lock
  taken on the old one; the sidecar is never renamed, so it is a stable thing to
  lock. Every write to a key that has one takes it, so the fence excludes
  unconditional writers too — without that it would grant a false pass and lose
  their write. A key gets a sidecar the first time a conditional write or a
  revision-bearing read touches it, so keys that are never fenced cost one
  existence probe and no extra file. Backends that filter their own key
  enumeration must skip this suffix (see `konserve.impl.defaults/internal-artifact?`).
- **Fencing orders the writers that participate.** Conditional writes are
  optimistic concurrency control: a writer that writes unconditionally overwrites
  whatever is there, here as on S3 or against a row-version column. Fencing a key
  means every writer to it fences. Konserve does go further than that where it
  can — once a key has a sidecar, unconditional writers take its lock too — but a
  deployment that mixes fenced and unfenced writers to one key is not protected
  by any of this, and should not be read as if it were.
- **Every value's metadata now carries a `:revision`.** It is what
  `:expected-revision` compares and what `konserve.core/revision` returns — an
  OPAQUE token, minted per write, to be passed back rather than interpreted. It
  is deliberately not `:last-write`: that clock is non-decreasing and admits
  same-millisecond ties, so two writes could share one value and a fence built on
  it would pass when it should fail. The visible consequence is that metadata
  maps have one more key, so a test or tool comparing them whole (`k/keys`,
  `get-meta`) should strip `:revision` alongside `:last-write`.
- **Probe-elision now covers non-overwrite writes, not only reads.** On a
  `PReadMissSafe` backing, `update-in` / `update` / nested `assoc-in` / `bassoc`
  read the old value *read-first* (an absent key → a fresh write) instead of a
  `HEAD` probe followed by the read. A read-modify-write on an existing key drops
  from `HEAD` + `GET` + `PUT` to `GET` + `PUT`. Pure reads (`get` / `bget` /
  `get-meta`) were already a single `GET` on a miss-safe backing.
- **`konserve.gc/sweep!`** passes `:ignore-existence?` on its single-key delete
  fallback, so GC on a miss-safe store deletes each dead key without a per-key
  `HEAD` probe (the batch `multi-dissoc` path was already probe-free).
