(ns konserve.cache
  "Provides core functions, but with additional caching. Still subject to internal
  changes. Use this namespace only if you anticipate to be the only process
  accessing the store, otherwise you should implement your own caching strategy."
  (:refer-clojure :exclude [assoc-in assoc exists? dissoc get get-in
                            keys update-in update])
  (:require [konserve.protocols :refer [-get-in -assoc-in
                                        -update-in -dissoc -get-write-hooks]]
            #?(:clj [clojure.core.cache :as cache]
               :cljs [cljs.cache :as cache])
            [konserve.core #?@(:clj (:refer [go-locked locked])) :as core]
            [konserve.utils :refer [meta-update invoke-write-hooks! read-back-value? #?(:clj async+sync) *default-sync-translation*]
             #?@(:cljs [:refer-macros [async+sync]])]
            [replikativ.logging :as log]
            [superv.async :refer [go-try- <?-]]
            [clojure.core.async])
  #?(:cljs (:require-macros [konserve.core :refer [go-locked locked]])))

(defn ensure-cache
  "Adds a cache to the store. If none is provided it takes a LRU cache with 32
  elements per default."
  ([store]
   (ensure-cache store (atom (cache/lru-cache-factory {} :threshold 32))))
  ([store cache]
   (clojure.core/assoc store :cache cache)))

(defn- refuse-revision-read!
  "A cached read cannot report a revision, so it says so instead of guessing.

   A cache HIT has no revision — only the value was stored — so the only answers
   available are to invent one or to silently miss the cache, and a revision that
   is sometimes real and sometimes invented is worse than no revision at all: it
   is the token a caller fences on. `konserve.core/get` takes the same store and
   does not consult the cache, which is the right call for a fencing read."
  [opts]
  (when (:with-revision? opts)
    (throw (ex-info (str ":with-revision? is not supported on a cached read — a cached value carries "
                         "no revision. Use konserve.core/get on the same store, which does not read "
                         "through the cache.")
                    {:type :konserve/with-revision-unsupported-on-cache}))))

(defn- split-revision
  "konserve answers a write with `[old new]`, or with `[[old new] revision]` when
   the caller asked `:with-revision? true`. Normalise to `[[old new] revision]`.

   Without this the cache destructured the revision-bearing shape as if it were
   the plain one, so `old-val` became `[old new]` and `new-val` became the
   REVISION — which was then written into the cache as the key's value. Every
   later cached read of that key returned a revision token where the caller
   expected their data."
  [res opts]
  (if (:with-revision? opts) res [res nil]))

(defn- revision-result [old-val new-val revision opts]
  (if (:with-revision? opts) [[old-val new-val] revision] [old-val new-val]))

(defn- evict-on-conflict!
  "Drop `key` from the cache when `e` is a revision mismatch, then rethrow.

   A mismatch is PROOF that the key moved under us, so it is the one moment the
   cached value is known to be wrong — and it was the one moment nothing was
   evicted, because the eviction sits after the write and a rejection propagates
   first. A read-then-CAS retry loop over this namespace could never converge: it
   re-read the same stale value from the cache and rebuilt the same doomed write.

   Takes the throwable rather than a thunk: the write parks on `<?-`, which is
   what raises, and a parking take cannot live inside a nested fn in a go block."
  [cache key e]
  (when (= :konserve/revision-mismatch (:type (ex-data e)))
    (swap! cache cache/evict key))
  (throw e))

(defn- read-through [store key opts]
  (async+sync
   (:sync? opts)
   *default-sync-translation*
   (go-try-
    (let [cache         (:cache store)]
      (if (cache/has? @cache key)
        (let [v (cache/lookup @cache key)]
          (swap! cache cache/hit key)
          v)
        (let [v (<?- (-get-in store [key] ::missing opts))]
          (swap! cache cache/miss key v)
          v))))))

(defn exists?
  "Checks whether value is in the store."
  ([store key]
   (exists? store key {:sync? false}))
  ([store key opts]
   (log/trace :konserve/cache-exists? {:key key})
   (async+sync (:sync? opts)
               *default-sync-translation*
               (go-locked
                store key
                (let [v (<?- (read-through store key opts))]
                  (not= v ::missing))))))

(defn get-in
  "Returns the value stored described by key-vec or nil if the path is
  not resolvable.

   `:with-revision?` is REFUSED here: a cached value carries no revision, so the
   only answers available are to invent one or to silently miss the cache, and a
   revision that is sometimes real and sometimes invented is worse than none —
   it is the token a caller fences on. Use `konserve.core/get` on the same store,
   which does not read through the cache. Conditional WRITES are supported."
  ([store key-vec]
   (get-in store key-vec nil))
  ([store key-vec not-found]
   (get-in store key-vec not-found {:sync? false}))
  ([store key-vec not-found opts]
   (log/trace :konserve/cache-get-in {:key-vec key-vec})
   (refuse-revision-read! opts)
   (async+sync (:sync? opts)
               *default-sync-translation*
               (go-locked
                store (first key-vec)
                (let [[fkey & rkey] key-vec
                      v (<?- (read-through store fkey opts))]
                  (if (not= v ::missing)
                    (clojure.core/get-in v rkey not-found)
                    not-found))))))

(defn get
  "Returns the value stored described by key. Returns nil if the key
   is not present, or the not-found value if supplied.

   See [[get-in]] on `:with-revision?`, which a cached read cannot answer."
  ([store key]
   (get store key nil))
  ([store key not-found]
   (get store key not-found {:sync? false}))
  ([store key not-found opts]
   (log/trace :konserve/cache-get {:key key})
   (get-in store [key] not-found opts)))

(defn update-in
  "Updates a position described by key-vec by applying up-fn and storing
  the result atomically. Returns a vector [old new] of the previous
  value and the result of applying up-fn (the newly stored value)."
  ([store key-vec up-fn]
   (update-in store key-vec up-fn {:sync? false}))
  ([store key-vec up-fn opts]
   (log/trace :konserve/cache-update-in {:key-vec key-vec})
   (core/check-conditional-supported! store opts)
   (async+sync (:sync? opts)
               *default-sync-translation*
               (go-locked
                store (first key-vec)
                (let [cache (:cache store)
                      key (first key-vec)
                      [[old-val new-val] revision] (split-revision
                                                    (try (<?- (-update-in store key-vec (partial meta-update (first key-vec) :edn) up-fn opts))
                                                         (catch #?(:clj Exception :cljs js/Error) e
                                                           (evict-on-conflict! cache key e)))
                                                    opts)
                      had-key? (cache/has? @cache key)]
                  (swap! cache cache/evict key)
                  (when had-key?
                    (swap! cache cache/miss key new-val))
                  (invoke-write-hooks! store {:api-op :update-in
                                              :key key
                                              :key-vec key-vec
                                              :old-value old-val
                                              :value new-val})
                  (revision-result old-val new-val revision opts))))))

#_{:clj-kondo/ignore [:clojure-lsp/unused-public-var]}
(defn update
  "Updates a position described by key by applying up-fn and storing
  the result atomically. Returns a vector [old new] of the previous
  value and the result of applying up-fn (the newly stored value)."
  ([store key fn]
   (update store key fn {:sync? false}))
  ([store key fn opts]
   (log/trace :konserve/cache-update {:key key})
   (update-in store [key] fn opts)))

(defn assoc-in
  "Associates the key-vec to the value, any missing collections for
  the key-vec (nested maps and vectors) are newly created."
  ([store key-vec val]
   (assoc-in store key-vec val {:sync? false}))
  ([store key-vec val opts]
   (log/trace :konserve/cache-assoc-in {:key-vec key-vec})
   (core/check-conditional-supported! store opts)
   (async+sync (:sync? opts)
               *default-sync-translation*
               (go-locked
                store (first key-vec)
                (let [cache (:cache store)
                      key (first key-vec)
                      [[old-val new-val] revision] (split-revision
                                                    (try (<?- (-assoc-in store key-vec (partial meta-update key :edn) val opts))
                                                         (catch #?(:clj Exception :cljs js/Error) e
                                                           (evict-on-conflict! cache key e)))
                                                    opts)
                      had-key? (cache/has? @cache key)]
                  (swap! cache cache/evict key)
                  (when had-key?
                    (swap! cache cache/miss key new-val))
                  ;; the key's whole value, read back for a nested write, as
                  ;; konserve.core reports it
                  (when-let [hooks (-get-write-hooks store)]
                    (when (seq @hooks)
                      (let [missing #?(:clj (Object.) :cljs (js-obj))
                            [threw? value] (if (next key-vec)
                                             (try
                                               [false (<?- (-get-in store [key] missing {:sync? (:sync? opts)}))]
                                               ;; anything thrown, also a non-error in ClojureScript
                                               (catch #?(:clj Throwable :cljs :default) e
                                                 [true e]))
                                             [false val])
                            read? (and (not threw?)
                                       (or (not (next key-vec)) (read-back-value? value missing)))]
                        (if read?
                          (invoke-write-hooks! store {:api-op :assoc-in
                                                      :key key
                                                      :key-vec key-vec
                                                      :value value})
                          (log/warn :konserve/write-hook-value-unavailable
                                    {:key-vec key-vec :error value})))))
                  (revision-result old-val new-val revision opts))))))

(defn assoc
  "Associates the key to the value. This is a simple top-level overwrite."
  ([store key val]
   (assoc store key val {:sync? false}))
  ([store key val opts]
   (log/trace :konserve/cache-assoc {:key key})
   (core/check-conditional-supported! store opts)
   (async+sync (:sync? opts)
               *default-sync-translation*
               (go-locked
                store key
                ;; Mirror konserve.core/assoc — fire :api-op :assoc, not the
                ;; :assoc-in we'd inherit by delegating to assoc-in — so hook
                ;; consumers see the same op label as the non-cache API.
                (let [cache (:cache store)
                      [[old-val new-val] revision] (split-revision
                                                    (try (<?- (-assoc-in store [key] (partial meta-update key :edn) val opts))
                                                         (catch #?(:clj Exception :cljs js/Error) e
                                                           (evict-on-conflict! cache key e)))
                                                    opts)
                      had-key? (cache/has? @cache key)]
                  (swap! cache cache/evict key)
                  (when had-key?
                    (swap! cache cache/miss key new-val))
                  (invoke-write-hooks! store {:api-op :assoc
                                              :key key
                                              :value val})
                  (revision-result old-val new-val revision opts))))))

(defn dissoc
  "Removes an entry from the store. "
  ([store key]
   (dissoc store key {:sync? false}))
  ([store key opts]
   (log/trace :konserve/cache-dissoc {:key key})
   ;; `konserve.core/dissoc` refuses this; the cached twin silently DELETED the
   ;; key instead — verbatim the failure the capability exists to remove, and
   ;; reachable by anyone who wraps their store in a cache.
   (core/refuse-conditional-unsupported! "dissoc" opts)
   (async+sync (:sync? opts)
               *default-sync-translation*
               (go-locked
                store key
                (let [cache (:cache store)
                      result (<?- (-dissoc store key opts))]
                  (swap! cache cache/evict key)
                  ;; Match konserve.core/dissoc: only fire the hook when a
                  ;; value was actually removed (-dissoc returns false for an
                  ;; absent key). Otherwise a no-op delete would emit a
                  ;; spurious hook and konserve-sync would replicate a phantom
                  ;; deletion.
                  (when result
                    (invoke-write-hooks! store {:api-op :dissoc
                                                :key key}))
                  result)))))

;; alias core functions without caching for convenience
#_{:clj-kondo/ignore [:clojure-lsp/unused-public-var]}
(def append core/append)
#_{:clj-kondo/ignore [:clojure-lsp/unused-public-var]}
(def log core/log)
#_{:clj-kondo/ignore [:clojure-lsp/unused-public-var]}
(def reduce-log core/reduce-log)

(def bassoc core/bassoc)
(def bget core/bget)
(def keys core/keys)
