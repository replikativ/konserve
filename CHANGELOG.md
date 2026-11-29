# Changelog

All notable, user-visible changes to konserve are documented here.

## Unreleased

### Added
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
  write-through write to a tiered store whose cache lock an async operation
  holds still succeeds and evicts the keys it wrote from the frontend. A
  synchronous write under `:write-behind` or `:frontend-only`, whose frontend
  holds the write itself, throws `:konserve/tiered-sync-cache-contention`
  instead.
- **go-checking and per-key locks:** under `clojure.core.async.go-checking`, a
  synchronous call inside a go block that would wait for a per-key lock throws,
  as `<!!` does; one that finds the lock free proceeds. The tiered cache's
  synchronous lock take checks whether or not the lock is free, as before. The
  flag is read when konserve loads; core.async reads it when it loads.
- **A tiered store caches a key's whole value, never part of it.** A cold
  nested read (`get-in [:k :a]`) cached `{:a ...}` as the value of `:k`. A
  nested write (`assoc-in`, `update-in`) to a key the frontend did not hold
  cached only the written path under `:write-through`, `:write-behind` and
  `:frontend-only`. Later reads of `:k` took that as the whole value and lost
  every other field. Present since the tiered store was added; a persistent
  frontend (IndexedDB, a file store) keeps such entries across the upgrade, so
  clear it if nested reads or writes were used. Now:
  * a read is a cache hit when the frontend holds the key, whatever the path
    finds in it; on a miss it reads and caches the key's whole value;
  * a write-through write caches the value written (top-level `assoc`), the
    backend's resulting value (top-level `update`, from its `[old new]`
    result), replays a nested `assoc-in` only onto a key the frontend holds,
    and evicts on a nested `update-in`. The update function no longer runs a
    second time against the frontend's own value (with an empty frontend and
    backend `10`, `(update store k inc)` cached `1`);
  * under `:write-behind` and `:frontend-only`, an update or nested write
    computes the key's new whole value from what a read would see (the
    frontend's value, or under `:frontend-first` the backend's) and writes that
    to the frontend, and under `:write-behind` the same value to the backend:
    the update function runs once, and never while the cache lock is held.
- **A tiered store's background cache fill no longer writes back a value a
  later write replaced or deleted.** A fill reads the backend, then writes the
  frontend under the cache lock if the cache generation has not moved; only
  write-through `assoc`/`update` advanced it. A `dissoc`, `multi-dissoc`,
  `multi-assoc` or `bassoc`, any write under `:write-around`, `:write-behind`
  or `:frontend-only`, or a write between the fill's frontend miss and its
  backend read let a fill restore the older value, which the frontend then
  served until something evicted it. Now every change to the frontend takes
  the cache lock and advances the generation when it is done, and a fill
  observes the generation before its frontend read. Two writes advance it
  without waiting for the lock (a synchronous ClojureScript write-through
  write that finds the lock held, which evicts instead, and `:write-around`,
  whose eviction runs later); a fill or frontend update that was already
  writing checks again afterwards and evicts what it wrote, and a fill that
  fails evicts too. Deletes remove the backend key, then the frontend key,
  instead of both at once; a failed frontend update after a batch or binary
  write-through write evicts the keys instead of only logging. A synchronous
  ClojureScript write under `:write-behind` or `:frontend-only` throws
  `:konserve/tiered-sync-cache-contention` when the cache lock is held, as
  reads do. Not fenced: `perform-sync`, `perform-walk-sync`, `sync-on-connect`
  and `sync-keys-to-frontend!` write the frontend without the cache lock; two
  writes to one key that bypass konserve.core's per-key lock (a batch write
  and another write) can reach the two tiers in different orders; and
  `:write-behind` backend writes to one key can land out of order.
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
