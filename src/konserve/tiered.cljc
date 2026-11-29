(ns konserve.tiered
  "Tiered store implementation with frontend and backend storage layers."
  (:refer-clojure :exclude [get get-in update update-in assoc assoc-in exists? dissoc keys])
  (:require [clojure.core.async :refer [go] :as async]
            [konserve.impl.mutex :as mutex]
            #?(:clj [konserve.nio-helpers :as nio])
            [clojure.set :as set]
            [konserve.memory :as memory]
            [konserve.protocols :as protocols :refer [PConditionalWrite -conditional-write-domain -revision
                                                      -exists? -get-meta -get-in -assoc-in
                                                      -update-in -dissoc -bget -bassoc
                                                      -keys -multi-get -multi-assoc -multi-dissoc -assoc-serializers
                                                      PEDNKeyValueStore PBinaryKeyValueStore
                                                      PKeyIterable PAssocSerializers PMultiKeySupport
                                                      PMultiKeyEDNValueStore]]
            [konserve.utils :refer [meta-update multi-key-capable? kv-keys invoke-write-hooks! #?(:clj async+sync) *default-sync-translation*]
             #?@(:cljs [:refer-macros [async+sync]])]
            [superv.async :refer [go-try- <?-]]
            [replikativ.logging :as log]))

;; TODO add supervision or other mechanism to deal with stale exxceptions
;; TODO match metadata timestamps between frontend and backend

;; Write policies
(def write-policies #{:write-through :write-behind :write-around :frontend-only})
;; :frontend-only — a read-through CACHE over a read-only backend. Writes (and
;; deletes) go to the FRONTEND only; the backend is never mutated by this peer.
;; Combine with read-policy :frontend-first so reads still fall through to the
;; backend on a miss. `-keys` reports the frontend, so this store enumerates and
;; syncs as its local cache (e.g. a konserve-sync subscriber warming an LMDB
;; frontend over a shared, writer-owned S3 backend it must not write to).

;; Read policies
(def read-policies #{:frontend-first :frontend-only})

(def ^:private core-dissoc
  "`dissoc` from the host core, which this namespace shadows with the store op."
  #?(:clj clojure.core/dissoc :cljs cljs.core/dissoc))

(def ^:private write-behind-receipt-key ::write-behind-receipt)

(defn with-write-behind-receipt
  "Add an observable backend-completion receipt to a tiered write.

   Returns `{:opts opts' :receipt ch}`. Pass `opts'` to one write on a tiered
   store configured with `:write-policy :write-behind`. After that write has
   returned successfully, `ch` delivers one outcome:

   * `{:status :succeeded :result backend-result}` after the backend accepted
     the write.
   * `{:status :failed :error error}` when the asynchronous backend write
     failed.

   For example, a caller can await durability outside its latency-sensitive
   path before publishing a reference to the value:

   ```clojure
   (let [{:keys [opts receipt]} (with-write-behind-receipt)]
     (<! (konserve.core/bassoc store key bytes opts))
     (when (= :succeeded (:status (<! receipt)))
       (publish-reference! key)))
   ```

   The ordinary write still returns as soon as the frontend write completes;
   awaiting the receipt therefore does not add backend latency to the write's
   hot path. If the frontend write itself fails, the ordinary write reports
   that failure and no backend operation (or receipt outcome) exists.

   Receipts apply to the operations that are actually asynchronous under
   `:write-behind`: `assoc`, `assoc-in`, `update`, `update-in`, `bassoc`, and
   `multi-assoc`. A receipt must be used for exactly one write. Passing the
   returned opts to another write policy is an error.

   Arguments:
   - `opts`: The ordinary Konserve operation options map.

   Returns a map containing the augmented options and a core.async promise
   channel."
  ([]
   (with-write-behind-receipt {:sync? false}))
  ([opts]
   (let [receipt (async/promise-chan)]
     {:opts (clojure.core/assoc opts write-behind-receipt-key receipt)
      :receipt receipt})))

(defn- receipt [opts]
  (clojure.core/get opts write-behind-receipt-key))

(defn- store-opts [opts]
  (core-dissoc opts write-behind-receipt-key))

(defn- write-behind-opts [opts]
  ;; The backend operation runs in `go` even when the caller selected Konserve's
  ;; synchronous API for the frontend operation.
  (clojure.core/assoc (store-opts opts) :sync? false))

(defn- deliver-receipt! [receipt outcome]
  (when receipt
    (async/put! receipt outcome (fn [_] (async/close! receipt)))))

(defn- start-write-behind! [operation log-data receipt backend-write]
  (go
    (try
      (let [result (<?- (backend-write))]
        (deliver-receipt! receipt {:status :succeeded
                                   :result result}))
      (catch #?(:clj Exception :cljs js/Error) e
        (log/warn :konserve/tiered-backend-write-failed
                  (clojure.core/assoc log-data :operation operation :error e))
        (deliver-receipt! receipt {:status :failed
                                   :error e})))))

(defn- check-receipt-policy! [write-policy opts]
  (when (and (receipt opts) (not= :write-behind write-policy))
    (throw (ex-info "Write-behind receipts require :write-policy :write-behind."
                    {:type :konserve/write-behind-receipt-unsupported
                     :write-policy write-policy}))))

(defn owns-backend?
  "Does a tiered store with this write-policy OWN its backend, or is it merely a CACHE over
   a backend that another peer owns?

   `:frontend-only` is a read-through cache: the backend is read-only to this peer and must
   never be mutated by it (see the write-policy note above). Deleting is the most destructive
   mutation there is — a cache peer deleting the shared backend would take the authoritative
   data down with it — so `delete-store` on such a store removes only its own cache. Under
   every other policy the store owns both tiers and deleting it deletes both."
  [write-policy]
  (not= :frontend-only write-policy))

(def persistent-frontend-backends
  "Frontend backends with durable storage, i.e. something to delete. A `:memory` frontend is
   ephemeral: it goes away with the process and has no store to remove."
  #{:file :indexeddb :lmdb :rocksdb})

;; Default sync strategies
(defn populate-missing-strategy
  "Sync strategy that only adds keys missing from frontend."
  [frontend-keys backend-keys]
  (set/difference backend-keys frontend-keys))

(defn full-sync-strategy
  "Sync strategy that replaces entire frontend with backend."
  [_frontend-keys backend-keys]
  backend-keys)

;; Sync utilities
;; TODO abstract this to provide any sync between two stores
;; TODO load and write in parallel
(defn- sync-keys-to-frontend
  "Copy specified keys from backend to frontend."
  [frontend-store backend-store keys-to-sync opts]
  (async+sync (:sync? opts)
              *default-sync-translation*
              (go-try-
               (if (and (multi-key-capable? frontend-store)
                        (multi-key-capable? backend-store)
                        (> (count keys-to-sync) 1))
                 ;; Use multi-get + multi-assoc for maximum efficiency
                 (let [kvs (<?- (-multi-get backend-store keys-to-sync opts))]
                   (when (seq kvs)
                     (<?- (-multi-assoc frontend-store kvs meta-update opts))))
                 ;; Fall back to individual operations - use loop for proper async waiting
                 (loop [remaining-keys (seq keys-to-sync)]
                   (when remaining-keys
                     (let [key (first remaining-keys)
                           value (<?- (-get-in backend-store [key] ::not-found opts))]
                       (when (not= value ::not-found)
                         (<?- (-assoc-in frontend-store [key] (partial meta-update key :edn) value opts)))
                       (recur (next remaining-keys)))))))))

(defn perform-sync
  "Perform synchronization between frontend and backend stores."
  [frontend-store backend-store sync-strategy opts]
  (async+sync (:sync? opts)
              *default-sync-translation*
              (go-try-
               (let [backend-keys (<?- (-keys backend-store opts))
                     backend-key-set (set (map :key backend-keys))
                     frontend-keys (<?- (-keys frontend-store opts))
                     frontend-key-set (set (map :key frontend-keys))

                     ;; Determine which keys to sync
                     keys-to-sync (sync-strategy frontend-key-set backend-key-set)]

                 (log/debug :konserve/tiered-sync {:frontend-keys (count frontend-key-set)
                                                   :backend-keys (count backend-key-set)
                                                   :keys-to-sync (count keys-to-sync)})

                 (when (seq keys-to-sync)
                   (<?- (sync-keys-to-frontend frontend-store backend-store keys-to-sync opts)))

                 {:synced-keys (count keys-to-sync)
                  :frontend-keys (count frontend-key-set)
                  :backend-keys (count backend-key-set)}))))

(defn sync-on-connect
  "Optionally perform sync when connecting to store."
  [{:keys [frontend-store backend-store]} sync-strategy opts]
  (perform-sync frontend-store backend-store sync-strategy opts))

(defn sync-keys-to-frontend!
  "Public API for syncing specific keys from backend to frontend.
   Used by walk-based sync strategies that discover keys externally."
  [frontend-store backend-store keys-to-sync opts]
  (sync-keys-to-frontend frontend-store backend-store keys-to-sync opts))

(defn perform-walk-sync
  "Sync by walking from root key(s) and discovering reachable keys.

   Arguments:
   - frontend-store: The frontend (fast) store to sync to
   - backend-store: The backend (durable) store to sync from
   - root-keys: Collection of root keys to fetch and walk from
   - walk-fn: (fn [backend-store root-values opts] -> channel-of-keys)
              Given the root values, discovers all reachable keys asynchronously.
              Should return a core.async channel that yields the set of keys to sync.
   - opts: Options map, :sync? should be false for async backends

   Returns a channel with {:synced-keys count :root-keys count}

   This is useful for tree-structured data where you want to sync only
   reachable nodes rather than all keys in the store."
  [frontend-store backend-store root-keys walk-fn opts]
  (async+sync (:sync? opts)
              *default-sync-translation*
              (go-try-
               (let [;; 1. Fetch all root values from backend
                     root-values (loop [keys (seq root-keys)
                                        values {}]
                                   (if-not keys
                                     values
                                     (let [k (first keys)
                                           v (<?- (-get-in backend-store [k] nil opts))]
                                       (recur (next keys)
                                              (if v (clojure.core/assoc values k v) values)))))

                     ;; 2. Walk to discover reachable keys
                     reachable-keys (if (seq root-values)
                                      (<?- (walk-fn backend-store root-values opts))
                                      #{})

                     ;; 3. Combine root keys with reachable keys
                     all-keys-to-sync (into (set root-keys) reachable-keys)]

                 (when (seq all-keys-to-sync)
                   (<?- (sync-keys-to-frontend frontend-store backend-store all-keys-to-sync opts)))

                 {:synced-keys (count all-keys-to-sync)
                  :root-keys (count root-keys)
                  :reachable-keys (count reachable-keys)}))))

(defn ^:private frontend-opts
  "`opts` with the fencing options removed, for a call to the FRONTEND store.

   A revision belongs to the store that minted it, and the two tiers mint their
   own. Forwarding `:expected-revision` made the frontend reject a write the
   backend had just accepted; the rejection was caught and logged, the caller was
   told the fenced write succeeded, and every later `:frontend-first` read
   returned the PRE-WRITE value indefinitely — using the fence created the
   incoherence it exists to prevent. `:with-revision?` goes too: its result shape
   is the caller's, and the frontend's token would be meaningless to them.

   The BACKEND keeps the caller's opts: it is the store whose revisions
   `-revision` reports and whose domain `-conditional-write-domain` advertises."
  [opts]
  ;; NOT `(dissoc opts ...)`: this namespace shadows `clojure.core/dissoc` with
  ;; the store operation, and `clojure.core/dissoc` cannot be written out in a
  ;; .cljc file because there it is `cljs.core/dissoc`.
  (core-dissoc opts :expected-revision :with-revision? write-behind-receipt-key))

(defn ^:private revision-sensitive?
  "Does this write participate in the backend's revision stream?

   `:expected-revision` is the conditional half; `:with-revision?` asks for the
   revision produced by an otherwise unconditional write so the caller can chain
   the next one. In both cases the backend is authoritative and the frontend must
   not independently replay the operation."
  [opts]
  (or (contains? opts :expected-revision)
      (:with-revision? opts)))

(defn ^:private make-cache-lock [] (mutex/mutex))

(defn ^:private take-cache-lock-sync!
  "Take the cache lock for a synchronous operation. ClojureScript cannot block,
   so there a lock that is taken is a contention error; nothing was acquired,
   so nothing is released."
  [cache-lock]
  #?(:cljs
     (when-not (mutex/try-acquire! cache-lock)
       (throw (ex-info "A synchronous tiered cache operation contended with an asynchronous one."
                       {:type :konserve/tiered-sync-cache-contention})))
     :default
     (do
       ;; The check `<!!` made here, whether or not the lock was free.
       (mutex/check-would-block!)
       (mutex/acquire-sync! cache-lock))))

(defn ^:private evict-frontend-keys
  "Remove `keys` from the frontend. Tries every key; a failure is rethrown
   after the rest were attempted."
  [frontend-store keys opts]
  (async+sync (:sync? opts)
              *default-sync-translation*
              (go-try-
               (let [err (loop [ks (seq keys)
                                err nil]
                           (if ks
                             (recur (next ks)
                                    (try
                                      (<?- (-dissoc frontend-store (first ks) opts))
                                      err
                                      (catch #?(:clj Exception :cljs js/Error) e
                                        (or err e))))
                             err))]
                 (when err (throw err))
                 nil))))

(defn ^:private populate-frontend
  "Run a read-through cache fill unless the frontend changed since its read.

   Every change to the frontend advances `cache-generation` under `cache-lock`
   once it is done (see `mutate-frontend`), and a fill observes the generation
   before it reads the frontend. Checked under the same lock, an unchanged
   generation means no change landed since that read, so the value the fill
   read from the backend is still current.

   Two writes advance the generation without waiting for the lock: a
   synchronous ClojureScript write-through write that finds it held, and a
   `:write-around` write. Either can land while the fill writes, and its
   eviction can run before the fill's write, so the fill checks again
   afterwards and evicts `fill-keys` if the generation moved; a fill that
   fails also evicts them. Returns whether the fill's value stayed in the
   frontend."
  [frontend-store cache-lock cache-generation observed-generation populate-fn fill-keys opts]
  ;; The lock is taken before the `try`: a failed acquisition holds nothing
  ;; and must release nothing.
  (if (:sync? opts)
    (do
      (take-cache-lock-sync! cache-lock)
      (try
        (when (= observed-generation @cache-generation)
          (try
            (populate-fn)
            (catch #?(:clj Exception :cljs js/Error) e
              (evict-frontend-keys frontend-store fill-keys (frontend-opts opts))
              (throw e)))
          (or (= observed-generation @cache-generation)
              (do (evict-frontend-keys frontend-store fill-keys (frontend-opts opts))
                  false)))
        (finally
          (mutex/release! cache-lock))))
    (go-try-
     (let [wait (mutex/acquire cache-lock)
           done (volatile! false)]
       ;; a wait that does not complete (a go block or fiber interrupted or
       ;; killed while parked, as Jolt can) gives up its place; see `go-locked`
       (try
         (async/<! (mutex/wait-chan wait))
         (vreset! done true)
         (finally
           (when-not @done (mutex/abandon! cache-lock wait)))))
     (try
       (when (= observed-generation @cache-generation)
         (let [failure (try
                         (<?- (populate-fn))
                         nil
                         (catch #?(:clj Exception :cljs js/Error) e
                           e))]
           (when failure
             (<?- (evict-frontend-keys frontend-store fill-keys (frontend-opts opts)))
             (throw failure)))
         (or (= observed-generation @cache-generation)
             (do (<?- (evict-frontend-keys frontend-store fill-keys (frontend-opts opts)))
                 false)))
       (finally
         (mutex/release! cache-lock))))))

(defn ^:private mutate-frontend
  "Run `mutate-fn`, a change to the frontend, under the cache lock, and
   advance the cache generation once it is done (whether or not it succeeded),
   so that no fill that observed the generation before it can write its older
   value over it (see `populate-frontend`). Returns what `mutate-fn` returns.

   Never runs caller code: an update function runs before, outside the lock
   (see `write-whole-value`). The lock is store-wide and not reentrant.

   ClojureScript cannot wait for the lock synchronously; there a synchronous
   call that finds it held runs `on-sync-contention` instead. The holder is an
   asynchronous operation parked on the event loop, which cannot run while
   this does."
  [cache-lock cache-generation mutate-fn on-sync-contention opts]
  ;; lock taken before the `try`, as in `populate-frontend`
  (if (:sync? opts)
    #?(:cljs
       (if (mutex/try-acquire! cache-lock)
         (try
           (mutate-fn)
           (finally
             (swap! cache-generation inc)
             (mutex/release! cache-lock)))
         (on-sync-contention))
       :default
       (do
         (take-cache-lock-sync! cache-lock)
         (try
           (mutate-fn)
           (finally
             (swap! cache-generation inc)
             (mutex/release! cache-lock)))))
    (go-try-
     (let [wait (mutex/acquire cache-lock)
           done (volatile! false)]
       ;; a wait that does not complete (a go block or fiber interrupted or
       ;; killed while parked, as Jolt can) gives up its place; see `go-locked`
       (try
         (async/<! (mutex/wait-chan wait))
         (vreset! done true)
         (finally
           (when-not @done (mutex/abandon! cache-lock wait)))))
     (try
       (<?- (mutate-fn))
       (finally
         (swap! cache-generation inc)
         (mutex/release! cache-lock))))))

(defn ^:private update-frontend-after-backend
  "Bring the frontend in line with a backend write that has committed. `keys`
   are the blobs the write touched.

   As with a fill, a write that advances the generation without the lock can
   land while this one changes the frontend, and its eviction can run first;
   if the generation moved meanwhile, `keys` are evicted afterwards.

   A synchronous ClojureScript call that finds the cache lock held cannot wait,
   and refusing would leave the frontend serving the old value after the
   backend committed. It advances the generation (a fill that has not checked
   it yet skips its write; one that has evicts afterwards) and evicts `keys`,
   so the next read goes to the backend."
  [frontend-store keys cache-lock cache-generation update-fn opts]
  (let [fopts (frontend-opts opts)]
    (mutate-frontend cache-lock cache-generation
                     (fn []
                       (let [g @cache-generation]
                         (async+sync (:sync? opts)
                                     *default-sync-translation*
                                     (go-try-
                                      (let [result (<?- (update-fn))]
                                        (when-not (= g @cache-generation)
                                          (<?- (evict-frontend-keys frontend-store keys fopts)))
                                        result)))))
                     (fn []
                       (swap! cache-generation inc)
                       (evict-frontend-keys frontend-store keys fopts))
                     opts)))

(defn ^:private write-frontend
  "A write whose target is the frontend itself (`:write-behind`,
   `:frontend-only`), under the cache lock. In ClojureScript a synchronous one
   that finds the lock held throws `:konserve/tiered-sync-cache-contention`:
   unlike a write-through write there is no committed backend value that an
   eviction could fall back to."
  [cache-lock cache-generation write-fn opts]
  (mutate-frontend cache-lock cache-generation write-fn
                   #(throw (ex-info "A synchronous tiered cache operation contended with an asynchronous one."
                                    {:type :konserve/tiered-sync-cache-contention}))
                   opts))

(defn ^:private invalidate-frontend
  "Synchronously evict `keys` from the frontend after the backend committed.

   A failed eviction is not a harmless cache error: a `:frontend-first` read
   could otherwise return the pre-write value indefinitely after the caller was
   told its durable write succeeded. Raise an explicit PARTIAL outcome instead
   of claiming coherence; the backend write has already landed."
  [frontend-store cache-lock cache-generation keys opts]
  (async+sync (:sync? opts)
              *default-sync-translation*
              (go-try-
               (try
                 (<?- (update-frontend-after-backend
                       frontend-store keys cache-lock cache-generation
                       #(evict-frontend-keys frontend-store keys (frontend-opts opts))
                       opts))
                 (catch #?(:clj Exception :cljs js/Error) e
                   (throw (ex-info "The backend write committed, but the tiered frontend could not be invalidated."
                                   (cond-> {:type               :konserve/tiered-cache-invalidation-failed
                                            :keys               keys
                                            :backend-committed? true}
                                     (= 1 (count keys)) (clojure.core/assoc :key (first keys)))
                                   e)))))))

(defn ^:private invalidate-frontend-later!
  "Evict `keys` from the frontend without waiting for it: `:write-around` does
   not wait for the frontend. The generation advances at once, without the
   lock, so a fill that has not checked it yet skips its write and one that
   has evicts afterwards; the eviction itself waits for the cache lock.
   Returns the `go` channel, which callers discard.

   A TOP-LEVEL fn rather than a `go` inlined in the record's method bodies: an inner `go`
   macroexpands into a complete state machine, and the enclosing `go-try-` then runs
   core.async's ioc transform over a body containing all of that generated code — measured at
   a ~6x compile-time multiplier per nesting, and `async+sync` compiles each body twice."
  [frontend-store cache-lock cache-generation keys opts]
  (swap! cache-generation inc)
  (let [async-opts (clojure.core/assoc (frontend-opts opts) :sync? false)]
    (go (try
          (<?- (update-frontend-after-backend
                frontend-store keys cache-lock cache-generation
                #(evict-frontend-keys frontend-store keys async-opts)
                async-opts))
          (catch #?(:clj Exception :cljs js/Error) e
            (log/warn :konserve/tiered-frontend-invalidation-failed {:keys keys :error e}))))))

(defn ^:private frontend-after-write-through
  "Bring the frontend in line with a write-through write of `key-vec` that the
   backend committed, without running the caller's update function again and
   without caching part of a value as the whole:

   * a top-level `assoc-in` caches the value written;
   * a top-level `update-in` caches the backend's resulting value, the second
     element of its `[old new]` result, or evicts the key if the result has
     another shape;
   * a nested `assoc-in` is replayed only if the frontend holds the key (its
     value is then the backend's), and otherwise leaves the frontend alone;
   * a nested `update-in` evicts the key.

   Runs under the cache lock."
  [frontend-store op key-vec meta-up-fn val backend-result opts]
  (let [k (first key-vec)
        fopts (frontend-opts opts)]
    (async+sync (:sync? opts)
                *default-sync-translation*
                (go-try-
                 (cond
                   (and (= op :assoc-in) (not (next key-vec)))
                   (<?- (-assoc-in frontend-store [k] meta-up-fn val fopts))

                   (= op :assoc-in)
                   (when (<?- (-exists? frontend-store k fopts))
                     (<?- (-assoc-in frontend-store key-vec meta-up-fn val fopts)))

                   (and (not (next key-vec))
                        (vector? backend-result)
                        (= 2 (count backend-result)))
                   (<?- (-assoc-in frontend-store [k] meta-up-fn (second backend-result) fopts))

                   :else
                   (<?- (-dissoc frontend-store k fopts)))))))

(defn ^:private visible-value
  "`k`'s whole value as a read of this store would see it, without filling the
   frontend: the frontend's, or under `:frontend-first` the backend's when the
   frontend does not hold it. `::missing` when neither does."
  [{:keys [frontend-store backend-store read-policy]} k opts]
  ;; no `:await-read-through?`: a nested tier would run its fill and its write
  ;; hooks inside this write
  (let [ropts (core-dissoc (frontend-opts opts) :await-read-through?)]
    (async+sync (:sync? opts)
                *default-sync-translation*
                (go-try-
                 (let [v (<?- (-get-in frontend-store [k] ::missing ropts))]
                   (if (and (= v ::missing) (= read-policy :frontend-first))
                     (<?- (-get-in backend-store [k] ::missing ropts))
                     v))))))

(defn ^:private write-whole-value
  "For `:write-behind` and `:frontend-only`, whose frontend takes the write: an
   update or a nested write of `k`. Computes the key's new whole value from the
   value a read would see (`visible-value`; the frontend alone may hold only
   the backend's absence) with `new-value-fn`, outside the cache lock, so a
   caller's update function never runs under the store-wide lock, then writes
   it to the frontend under the lock. Writers of `k` through konserve.core are
   serialized by its per-key lock. Returns `[old new]`, whole values, `old` nil
   when the key had none."
  [{:keys [frontend-store cache-lock cache-generation] :as store} k meta-up-fn new-value-fn opts]
  (async+sync (:sync? opts)
              *default-sync-translation*
              (go-try-
               ;; not `new`: a local by that name shadows the special form
               ;; that ClojureScript compiles the vector literal below to
               (let [old (<?- (visible-value store k opts))
                     old (when (not= old ::missing) old)
                     new-value (new-value-fn old)]
                 (<?- (write-frontend cache-lock cache-generation
                                      #(-assoc-in frontend-store [k] meta-up-fn new-value (frontend-opts opts))
                                      opts))
                 [old new-value]))))

(defn- complete-read-through
  "Populate one frontend read and run its write hook.

   Kept as an async+sync operation so a caller that needs a COMPLETE cache can
   await exactly the same generation-fenced fill that ordinary reads launch in
   the background. In a nested tier, `opts` reaches the backend read first, so
   `:await-read-through?` fills deepest-to-outermost."
  [frontend-store cache-lock cache-generation observed-generation
   populate-fn fill-keys hook-event opts]
  (async+sync (:sync? opts)
              *default-sync-translation*
              (go-try-
               (when (<?- (populate-frontend frontend-store cache-lock cache-generation
                                             observed-generation populate-fn fill-keys opts))
                 (invoke-write-hooks! frontend-store hook-event)))))

(defn- start-read-through!
  "Await a cache fill when requested; otherwise preserve fire-and-forget reads."
  [frontend-store cache-lock cache-generation observed-generation
   populate-fn fill-keys hook-event opts]
  (let [fill #(complete-read-through frontend-store cache-lock cache-generation
                                     observed-generation populate-fn fill-keys hook-event opts)]
    (if (:await-read-through? opts)
      (fill)
      (do
        (go
          (try
            (<?- (fill))
            (catch #?(:clj Exception :cljs js/Error) e
              (log/debug :konserve/tiered-frontend-populate-failed
                         {:event hook-event :error e}))))
        ;; The caller uniformly awaits this function. Deliver an immediate
        ;; completion in ordinary mode while the detached fill continues.
        (async+sync (:sync? opts) *default-sync-translation* (go-try- true))))))

(defrecord TieredStore [frontend-store backend-store write-policy read-policy locks cache-lock cache-generation config]
  PConditionalWrite
  ;; Only `:write-through` can honour this, and only if the backend can.
  ;;
  ;; `:write-behind` cannot, for a reason no implementation effort would fix: it
  ;; returns to the caller once the FRONTEND has the value and writes the backend
  ;; in a `go` afterwards, so a rejected conditional write would be discovered
  ;; after the caller was told it succeeded. There is nobody left to report it to.
  ;;
  ;; `:frontend-only` is a read-through cache over a backend another peer owns; it
  ;; must not mutate it at all, let alone fence it.
  (-conditional-write-domain [_]
    ;; The BACKEND's domain, because the backend is what decides the write. A
    ;; memory frontend over an S3 backend is :global; reporting the frontend's
    ;; :process would be exactly backwards.
    (when (= :write-through write-policy)
      (when (satisfies? PConditionalWrite backend-store)
        (-conditional-write-domain backend-store))))
  ;; ALWAYS the backend, never the read-policy's choice. The two tiers keep
  ;; INDEPENDENT revision counters — they are separate stores — so a revision read
  ;; from the frontend and compared against the backend compares two unrelated
  ;; numbers. That would fail open or closed at random, which is worse than having
  ;; no fencing, because it looks like fencing.
  (-revision [_ key opts] (-revision backend-store key opts))

  PEDNKeyValueStore
  (-exists? [_this key opts]
    (log/trace :konserve/tiered-exists? {:key key})
    (async+sync (:sync? opts)
                *default-sync-translation*
                (go-try-
                 (case read-policy
                   :frontend-first
                   (let [frontend-exists? (<?- (-exists? frontend-store key opts))]
                     (if frontend-exists?
                       true
                       (<?- (-exists? backend-store key opts))))

                   :frontend-only
                   (<?- (-exists? frontend-store key opts))))))

  (-get-meta [_this key opts]
    (log/trace :konserve/tiered-get-meta {:key key})
    (async+sync (:sync? opts)
                *default-sync-translation*
                (go-try-
                 (case read-policy
                   :frontend-first
                   (let [frontend-meta (<?- (-get-meta frontend-store key opts))]
                     (if (some? frontend-meta)
                       frontend-meta
                       (<?- (-get-meta backend-store key opts))))

                   :frontend-only
                   (<?- (-get-meta frontend-store key opts))))))

  (-get-in [_this key-vec not-found opts]
    (log/trace :konserve/tiered-get-in {:key-vec key-vec})
    (async+sync (:sync? opts)
                *default-sync-translation*
                (go-try-
                 (if (:with-revision? opts)
                   ;; STRAIGHT TO THE BACKEND, whatever the read-policy says. The
                   ;; revision must come from the tier that will EVALUATE the
                   ;; conditional write, and that is always the backend. Serving it
                   ;; from the frontend returns a token the backend has never seen —
                   ;; and because the frontend is usually a memory store, the value
                   ;; came back bare, so the caller fenced on nil and got an
                   ;; UNCONDITIONAL write from a store advertising :machine. A cache
                   ;; hit must not decide the identity of a durable value.
                   (<?- (-get-in backend-store key-vec not-found opts))
                   (case read-policy
                     :frontend-first
                     (let [k (first key-vec)
                           ;; observed BEFORE the frontend read: a write that
                           ;; lands after this miss then stops the fill
                           observed-generation @cache-generation
                           ;; The key's WHOLE value, even for a nested path: a
                           ;; hit means the frontend holds the key, whatever the
                           ;; path finds in it. Stores read the whole blob for a
                           ;; path anyway.
                           cached (<?- (-get-in frontend-store [k] ::missing opts))]
                       (if (not= cached ::missing)
                         (clojure.core/get-in cached (rest key-vec) not-found)  ;; Cache hit
                         (let [;; and the fill caches the whole value: a later
                               ;; read of the key takes what it finds as the whole
                               value (<?- (-get-in backend-store [k] ::missing opts))
                               backend-result (if (= value ::missing)
                                                ::missing
                                                (clojure.core/get-in value (rest key-vec) ::missing))]
                           (when (not= value ::missing)
                             (<?- (start-read-through!
                                   frontend-store cache-lock cache-generation observed-generation
                                   #(-assoc-in frontend-store [k]
                                               (partial meta-update k :edn)
                                               value (frontend-opts opts))
                                   [k]
                                   {:api-op :assoc-in
                                    :key k
                                    :key-vec [k]
                                    :value value}
                                   opts)))
                           (if (not= backend-result ::missing)
                             backend-result
                             not-found))))

                     :frontend-only
                     (<?- (-get-in frontend-store key-vec not-found opts)))))))

  (-update-in [this key-vec meta-up-fn up-fn opts]
    (log/trace :konserve/tiered-update-in {:key-vec key-vec})
    (check-receipt-policy! write-policy opts)
    (async+sync (:sync? opts)
                *default-sync-translation*
                (go-try-
                 (case write-policy
                   :write-through
                   ;; Write to both stores - backend first for durability
                   (let [backend-result (<?- (-update-in backend-store key-vec meta-up-fn up-fn opts))]
                     (if (revision-sensitive? opts)
                       ;; The backend evaluated `up-fn` against the value whose
                       ;; revision the caller supplied. Re-running it against a
                       ;; stale frontend can compute a DIFFERENT value (and runs
                       ;; caller code twice). Evict the whole blob; the next read
                       ;; refills it from the authoritative backend.
                       (<?- (invalidate-frontend frontend-store cache-lock cache-generation [(first key-vec)] opts))
                       (try
                         (<?- (update-frontend-after-backend
                               frontend-store [(first key-vec)] cache-lock cache-generation
                               #(frontend-after-write-through frontend-store :update-in key-vec meta-up-fn nil backend-result opts)
                               opts))
                         (catch #?(:clj Exception :cljs js/Error) e
                           (log/warn :konserve/tiered-frontend-update-failed {:key key-vec :error e})
                           (<?- (invalidate-frontend frontend-store cache-lock cache-generation [(first key-vec)] opts)))))
                     backend-result)

                   :write-behind
                   ;; Write to frontend first, then backend asynchronously (standard write-behind)
                   ;; the update function runs once, outside the cache lock;
                   ;; the backend receives the resulting whole value
                   (let [[k & rkey] key-vec
                         result (<?- (write-whole-value
                                      this k meta-up-fn
                                      (fn [old] (if rkey (clojure.core/update-in old rkey up-fn) (up-fn old)))
                                      opts))]
                     (start-write-behind!
                      :update-in {:key key-vec} (receipt opts)
                      #(-assoc-in backend-store [k] meta-up-fn (second result) (write-behind-opts opts)))
                     result)

                   :write-around
                   ;; Write only to backend, invalidate frontend
                   (let [result (<?- (-update-in backend-store key-vec meta-up-fn up-fn opts))]
                     (invalidate-frontend-later! frontend-store cache-lock cache-generation [(first key-vec)] opts)
                     result)

                   :frontend-only
                   ;; Cache mode: write to the frontend only; never touch the backend.
                   (let [[k & rkey] key-vec]
                     (<?- (write-whole-value
                           this k meta-up-fn
                           (fn [old] (if rkey (clojure.core/update-in old rkey up-fn) (up-fn old)))
                           opts)))))))

  (-assoc-in [this key-vec meta-up-fn val opts]
    (log/trace :konserve/tiered-assoc-in {:key-vec key-vec})
    (check-receipt-policy! write-policy opts)
    (async+sync (:sync? opts)
                *default-sync-translation*
                (go-try-
                 (case write-policy
                   :write-through
                   (let [backend-result (<?- (-assoc-in backend-store key-vec meta-up-fn val opts))]
                     (if (revision-sensitive? opts)
                       ;; The frontend is a cache, not a second participant in the
                       ;; backend's revision stream. Eviction is also correct for a
                       ;; nested assoc: replaying it against a stale outer value
                       ;; would preserve fields the backend no longer has.
                       (<?- (invalidate-frontend frontend-store cache-lock cache-generation [(first key-vec)] opts))
                       (try
                         (<?- (update-frontend-after-backend
                               frontend-store [(first key-vec)] cache-lock cache-generation
                               #(frontend-after-write-through frontend-store :assoc-in key-vec meta-up-fn val backend-result opts)
                               opts))
                         (catch #?(:clj Exception :cljs js/Error) e
                           (log/warn :konserve/tiered-frontend-assoc-failed {:key key-vec :error e})
                           (<?- (invalidate-frontend frontend-store cache-lock cache-generation [(first key-vec)] opts)))))
                     backend-result)

                   :write-behind
                   ;; Write to frontend first, then backend asynchronously (standard write-behind)
                   (let [[k & rkey] key-vec]
                     (if rkey
                       ;; a nested write builds on the key's whole value, so
                       ;; the frontend never holds the path alone
                       (let [result (<?- (write-whole-value
                                          this k meta-up-fn
                                          (fn [old] (clojure.core/assoc-in old rkey val))
                                          opts))]
                         (start-write-behind!
                          :assoc-in {:key key-vec} (receipt opts)
                          #(-assoc-in backend-store [k] meta-up-fn (second result) (write-behind-opts opts)))
                         result)
                       (let [frontend-result (<?- (write-frontend
                                                   cache-lock cache-generation
                                                   #(-assoc-in frontend-store [k] meta-up-fn val (frontend-opts opts))
                                                   opts))]
                         (start-write-behind!
                          :assoc-in {:key key-vec} (receipt opts)
                          #(-assoc-in backend-store [k] meta-up-fn val (write-behind-opts opts)))
                         frontend-result)))

                   :write-around
                   (let [result (<?- (-assoc-in backend-store key-vec meta-up-fn val opts))]
                     (invalidate-frontend-later! frontend-store cache-lock cache-generation [(first key-vec)] opts)
                     result)

                   :frontend-only
                   (let [[k & rkey] key-vec]
                     (if rkey
                       (<?- (write-whole-value
                             this k meta-up-fn
                             (fn [old] (clojure.core/assoc-in old rkey val))
                             opts))
                       (<?- (write-frontend
                             cache-lock cache-generation
                             #(-assoc-in frontend-store [k] meta-up-fn val (frontend-opts opts))
                             opts))))))))

  (-dissoc [_this key opts]
    (log/trace :konserve/tiered-dissoc {:key key})
    (async+sync (:sync? opts)
                *default-sync-translation*
                (go-try-
                 (if (= write-policy :frontend-only)
                   ;; Cache mode: delete from the frontend only; never touch the backend.
                   (<?- (write-frontend cache-lock cache-generation
                                        #(-dissoc frontend-store key (frontend-opts opts))
                                        opts))
                   ;; Otherwise the backend first, then the frontend under the
                   ;; cache lock, so that no fill queued before the delete
                   ;; writes the deleted value back
                   (let [backend-result (<?- (-dissoc backend-store key opts))]
                     (<?- (invalidate-frontend frontend-store cache-lock cache-generation [key] opts))
                     backend-result)))))

  PBinaryKeyValueStore
  (-bget [_this key locked-cb opts]
    (log/trace :konserve/tiered-bget {:key key})
    (async+sync (:sync? opts)
                *default-sync-translation*
                (go-try-
                 (case read-policy
                   :frontend-first
                   (if (<?- (-exists? frontend-store key opts))
                     (<?- (-bget frontend-store key locked-cb opts))
                     (<?- (-bget backend-store key locked-cb opts)))

                   :frontend-only
                   (<?- (-bget frontend-store key locked-cb opts))))))

  (-bassoc [_this key meta-up-fn val opts]
    (log/trace :konserve/tiered-bassoc {:key key})
    (check-receipt-policy! write-policy opts)
    ;; Materialize ONCE, before fanning out. Both tiers receive the same `val`,
    ;; and an InputStream is exhausted by whichever writes first — the second
    ;; tier would then store nothing, silently. `bassoc` documents streams as
    ;; input, so this is the only place that can honour that for a two-tier
    ;; write.
    (let [val #?(:clj (nio/blob->bytes val) :cljs val)]
      (async+sync (:sync? opts)
                  *default-sync-translation*
                  (go-try-
                   (case write-policy
                     :write-through
                     (let [backend-result (<?- (-bassoc backend-store key meta-up-fn val opts))]
                       (try
                         (<?- (update-frontend-after-backend
                               frontend-store [key] cache-lock cache-generation
                               #(-bassoc frontend-store key meta-up-fn val (frontend-opts opts))
                               opts))
                         (catch #?(:clj Exception :cljs js/Error) e
                           (log/warn :konserve/tiered-frontend-bassoc-failed {:key key :error e})
                           (<?- (invalidate-frontend frontend-store cache-lock cache-generation [key] opts))))
                       backend-result)

                     :write-behind
                   ;; Write to frontend first, then backend asynchronously (standard write-behind)
                     (let [frontend-result (<?- (write-frontend
                                                 cache-lock cache-generation
                                                 #(-bassoc frontend-store key meta-up-fn val (frontend-opts opts))
                                                 opts))]
                       (start-write-behind!
                        :bassoc {:key key} (receipt opts)
                        #(-bassoc backend-store key meta-up-fn val (write-behind-opts opts)))
                       frontend-result)

                     :write-around
                     (let [result (<?- (-bassoc backend-store key meta-up-fn val opts))]
                       (invalidate-frontend-later! frontend-store cache-lock cache-generation [key] opts)
                       result)

                     :frontend-only
                     (<?- (write-frontend
                           cache-lock cache-generation
                           #(-bassoc frontend-store key meta-up-fn val (frontend-opts opts))
                           opts)))))))

  PAssocSerializers
  (-assoc-serializers [this serializers]
    (clojure.core/assoc this
                        :frontend-store (-assoc-serializers (:frontend-store this) serializers)
                        :backend-store  (-assoc-serializers (:backend-store  this) serializers)))

  PKeyIterable
  (-keys [_this opts]
    (log/trace :konserve/tiered-keys {:read-policy read-policy :write-policy write-policy})
    ;; A :frontend-only WRITE store (cache mode) enumerates/syncs as its local cache,
    ;; so `-keys` reports the frontend even though reads fall through to the backend.
    ;; Otherwise respect read-policy (frontend-only reads => frontend keys).
    (if (or (= write-policy :frontend-only) (= read-policy :frontend-only))
      (-keys frontend-store opts)
      (-keys backend-store opts)))

  PMultiKeySupport
  (-supports-multi-key? [_this]
    ;; Only support multi-key if both stores support it
    (and (multi-key-capable? frontend-store)
         (multi-key-capable? backend-store)))

  PMultiKeyEDNValueStore
  (-multi-assoc [_this kvs meta-up-fn opts]
    (log/trace :konserve/tiered-multi-assoc {:key-count (count kvs)})
    (check-receipt-policy! write-policy opts)
    (when-not (and (multi-key-capable? frontend-store)
                   (multi-key-capable? backend-store))
      (throw (ex-info "Both stores must support multi-key operations for tiered multi-assoc"
                      {:frontend-supports (multi-key-capable? frontend-store)
                       :backend-supports (multi-key-capable? backend-store)})))
    (async+sync (:sync? opts)
                *default-sync-translation*
                (go-try-
                 (case write-policy
                   :write-through
                   (let [backend-result (<?- (-multi-assoc backend-store kvs meta-up-fn opts))]
                     (try
                       (<?- (update-frontend-after-backend
                             frontend-store (kv-keys kvs) cache-lock cache-generation
                             #(-multi-assoc frontend-store kvs meta-up-fn (frontend-opts opts))
                             opts))
                       (catch #?(:clj Exception :cljs js/Error) e
                         (log/warn :konserve/tiered-frontend-multi-assoc-failed {:kvs-keys (kv-keys kvs) :error e})
                         (<?- (invalidate-frontend frontend-store cache-lock cache-generation (kv-keys kvs) opts))))
                     backend-result)

                   :write-behind
                   ;; Write to frontend first, then backend asynchronously (standard write-behind)
                   (let [frontend-result (<?- (write-frontend
                                               cache-lock cache-generation
                                               #(-multi-assoc frontend-store kvs meta-up-fn (frontend-opts opts))
                                               opts))]
                     (start-write-behind!
                      :multi-assoc {:kvs-keys (kv-keys kvs)} (receipt opts)
                      #(-multi-assoc backend-store kvs meta-up-fn (write-behind-opts opts)))
                     frontend-result)

                   :write-around
                   (let [result (<?- (-multi-assoc backend-store kvs meta-up-fn opts))]
                     ;; Invalidate all affected keys from frontend
                     (invalidate-frontend-later! frontend-store cache-lock cache-generation (kv-keys kvs) opts)
                     result)

                   :frontend-only
                   (<?- (write-frontend
                         cache-lock cache-generation
                         #(-multi-assoc frontend-store kvs meta-up-fn (frontend-opts opts))
                         opts))))))

  (-multi-dissoc [_this keys-to-remove opts]
    (log/trace :konserve/tiered-multi-dissoc {:key-count (count keys-to-remove)})
    (when-not (and (multi-key-capable? frontend-store)
                   (multi-key-capable? backend-store))
      (throw (ex-info "Both stores must support multi-key operations for tiered multi-dissoc"
                      {:frontend-supports (multi-key-capable? frontend-store)
                       :backend-supports (multi-key-capable? backend-store)})))
    (async+sync (:sync? opts)
                *default-sync-translation*
                (go-try-
                 (if (= write-policy :frontend-only)
                   ;; Cache mode: delete from the frontend only; never touch the backend.
                   (<?- (write-frontend cache-lock cache-generation
                                        #(-multi-dissoc frontend-store keys-to-remove (frontend-opts opts))
                                        opts))
                   (let [backend-result (<?- (-multi-dissoc backend-store keys-to-remove opts))]
                     (try
                       (<?- (update-frontend-after-backend
                             frontend-store keys-to-remove cache-lock cache-generation
                             #(-multi-dissoc frontend-store keys-to-remove (frontend-opts opts))
                             opts))
                       (catch #?(:clj Exception :cljs js/Error) e
                         (log/warn :konserve/tiered-frontend-multi-dissoc-failed {:keys keys-to-remove :error e})
                         (<?- (invalidate-frontend frontend-store cache-lock cache-generation keys-to-remove opts))))
                     backend-result)))))

  (-multi-get [_this keys opts]
    (log/trace :konserve/tiered-multi-get {:key-count (count keys)})
    (when-not (and (multi-key-capable? frontend-store)
                   (multi-key-capable? backend-store))
      (throw (ex-info "Both stores must support multi-key operations for tiered multi-get"
                      {:frontend-supports (multi-key-capable? frontend-store)
                       :backend-supports (multi-key-capable? backend-store)})))
    (async+sync (:sync? opts)
                *default-sync-translation*
                (go-try-
                 (case read-policy
                   :frontend-first
                   (let [;; observed before the frontend read, as in `-get-in`
                         observed-generation @cache-generation
                         frontend-result (<?- (-multi-get frontend-store keys opts))
                         ;; Find keys that were not in frontend (sparse map)
                         missing-keys (remove (set (clojure.core/keys frontend-result)) keys)]
                     (if (seq missing-keys)
                       ;; Some keys missing from frontend, fetch from backend
                       (let [backend-result (<?- (-multi-get backend-store missing-keys opts))]
                         (when (seq backend-result)
                           (<?- (start-read-through!
                                 frontend-store cache-lock cache-generation observed-generation
                                 #(-multi-assoc frontend-store backend-result meta-update
                                                (frontend-opts opts))
                                 (vec (clojure.core/keys backend-result))
                                 {:api-op :multi-assoc :kvs backend-result}
                                 opts)))
                         ;; Merge frontend and backend results
                         (merge frontend-result backend-result))
                       ;; All keys found in frontend
                       frontend-result))

                   :frontend-only
                   (<?- (-multi-get frontend-store keys opts)))))))

;; Constructor function following konserve patterns
(defn connect-tiered-store
  "Create a tiered store with frontend and backend stores.

   The backend store is the authoritative source of truth for durability.
   The frontend store acts as a performance cache layer.

   Options:
   - :write-policy      #{:write-through :write-behind :write-around} (default :write-through)
   - :read-policy       #{:frontend-first :frontend-only} (default :frontend-first)
   - :sync?             Boolean for synchronous/asynchronous operation (default false)

   Write policies:
   - :write-through  Write to backend, then frontend synchronously (strong consistency)
   - :write-behind   Write to frontend first, backend asynchronously (low latency, eventual durability)
   - :write-around   Write only to backend, invalidate frontend (bypass cache)

   Read policies:
   - :frontend-first Check frontend first, fallback to backend (populates frontend)
   - :frontend-only  Only read from frontend."
  [frontend-store backend-store & {:keys [write-policy read-policy opts]
                                   :or {write-policy :write-through
                                        read-policy :frontend-first
                                        opts {:sync? false}}
                                   :as params}]
  (when-not (contains? write-policies write-policy)
    (throw (ex-info "Invalid write policy" {:provided write-policy :valid write-policies})))
  (when-not (contains? read-policies read-policy)
    (throw (ex-info "Invalid read policy" {:provided read-policy :valid read-policies})))

  (let [store (map->TieredStore
               {:frontend-store frontend-store
                :backend-store backend-store
                :write-policy write-policy
                :read-policy read-policy
                :locks (atom {})
                :cache-lock (make-cache-lock)
                :cache-generation (atom 0)
                :config params})]
    (if (:sync? opts) store (go store))))
