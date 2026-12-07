(ns konserve.store
  "Unified multimethod-based store dispatch layer.

   This namespace provides a polymorphic interface for connecting to different
   konserve backend stores using a `:backend` key in the configuration map.

   Built-in backends:
   - :memory - In-memory store (all platforms)
   - :file - File-based store (JVM only)
   - :tiered - Tiered store with frontend cache and backend persistence (all platforms)

   External backends (register via require):
   - :file - File-based store for Node.js (konserve.node-filestore)
   - :indexeddb - Browser IndexedDB (konserve.indexeddb - browser only)
   - :s3 - AWS S3 backend (konserve-s3)
   - :dynamodb - AWS DynamoDB backend (konserve-dynamodb)
   - :redis - Redis backend (konserve-redis)
   - :lmdb - LMDB backend (konserve-lmdb)
   - :rocksdb - RocksDB backend (konserve-rocksdb)

   Example usage:

     (require '[konserve.store :as store])

     ;; Memory store
     (store/connect-store {:backend :memory :opts {:sync? true}})

     ;; File store (JVM)
     (store/connect-store {:backend :file :path \"/tmp/konserve\" :opts {:sync? true}})

     ;; After requiring konserve-s3:
     (store/connect-store {:backend :s3 :bucket \"my-bucket\" :region \"us-east-1\"})"
  (:require [konserve.memory]
            [konserve.protocols :as p]
            [konserve.secret :as secret]
            [org.replikativ.geheimnis.codec :as codec]
            [clojure.walk :as walk]
            [replikativ.logging :as log #?@(:cljs [:include-macros true])]
            [konserve.tiered :as tiered]
            [konserve.utils :refer [#?(:clj async+sync) *default-sync-translation*]
             #?@(:cljs [:refer-macros [async+sync]])]
            #?(:clj [konserve.filestore])
            [clojure.core.async :refer [go <!] :include-macros true]
            [superv.async :refer [go-try- <?-] :include-macros true]))

(def ^:private warned-credential-keys (atom #{}))

(defn- wrap-credential [k value]
  (if (string? value)
    (do
      (let [[before _] (swap-vals! warned-credential-keys conj k)]
        (when-not (contains? before k)
          (log/warn :konserve/deprecated-plain-credential
                    {:key k :message "Use konserve.secret/secret or konserve.secret/ref for credentials."})))
      (secret/secret value))
    value))

(defn- gcm-key->string
  "An :aes-gcm key given as 32 raw bytes, as its hexadecimal form, which the
   encryptor also accepts, so it can be wrapped like any other credential.
   Legacy :aes keys keep their type: the key derivation hashes the value as given."
  [type key]
  (if (and (= :aes-gcm type)
           #?(:clj (bytes? key) :cljs (instance? js/Uint8Array key))
           (= 32 (codec/blen key)))
    (codec/bytes->hex key)
    key))

(defn wrap-credentials
  "Wrap legacy credential strings in a store config without resolving refs.
   Warns once per key per process. Handles nested store and encoding configs."
  [config]
  (walk/postwalk
   (fn [value]
     (if (map? value)
       (let [wrapped (reduce-kv (fn [m k v]
                                  (if (or (contains? p/credential-keys k)
                                          (and (= k :uri) (secret/uri-userinfo? v)))
                                    (assoc m k (wrap-credential k v))
                                    m))
                                value value)]
         (cond-> wrapped
           (get-in wrapped [:encryptor :key])
           (update-in [:encryptor :key] #(wrap-credential :encryptor/key
                                                          (gcm-key->string (get-in wrapped [:encryptor :type]) %)))))
       value))
   config))

;; =============================================================================
;; Validation
;; =============================================================================

(defn validate-store-config
  "Validates that store config has a valid UUID :id.

   All stores require an :id field containing a UUID type for proper
   identification and matching across different backends and machines.

   Args:
     config - Store configuration map

   Returns:
     config if valid

   Throws:
     ex-info if :id is missing or not a UUID type"
  [config]
  (let [id (:id config)]
    (cond
      (nil? id)
      (throw (ex-info
              (str "Store :id is required. Please add :id with a UUID to your store config.\n"
                   "Generate a UUID with: #?(:clj (java.util.UUID/randomUUID) :cljs (random-uuid))\n"
                   "Example: {:backend :memory :id #uuid \"550e8400-e29b-41d4-a716-446655440000\" ...}")
              {:config config :error :missing-id}))

      (not (uuid? id))
      (throw (ex-info
              (str "Store :id must be a UUID type. Got: " (type id) "\n"
                   "Use #uuid \"...\" literal or generate with: #?(:clj (java.util.UUID/randomUUID) :cljs (random-uuid))")
              {:config config :id id :error :invalid-id-type}))

      :else config)))

;; =============================================================================
;; Store identity
;; =============================================================================

(def store-config
  "The (credential-stripped) config this store was connected with, or nil —
   see `konserve.protocols/PStoreConfig`."
  p/-store-config)

(def store-id
  "The UUID this store was connected with, or nil."
  p/store-id)

(defn- remember-config
  "Give a freshly connected store its own identity.

   Done here because this is the only place every backend passes through with
   the full config in hand, including backends that bypass `DefaultStore`
   entirely. The default `PStoreConfig` implementation reads this back, so no
   backend has to change; one that prefers a real field can implement the
   protocol and take over.

   Credentials are stripped first, AT EVERY DEPTH — see
   `konserve.protocols/strip-credentials`, and note that a `:tiered` config
   nests two whole store configs inside itself.

   LIMIT WORTH KNOWING: this attaches by `assoc`, so it only reaches a store
   that is a map or a record. A backend whose store is a `deftype` silently
   gets nothing, and `store-id` then returns nil for it — which is the one
   direction that matters, since a caller who guards under a nil id shares a
   bucket with every other such store. Such a backend should implement
   `PStoreConfig` itself rather than rely on this.

   Anything not associable — an exception delivered on the async path, say —
   passes through untouched, which is also what makes the guard above safe."
  [store config]
  (if (and config (or (map? store) (record? store)))
    (cond-> (assoc store p/store-config-key (p/strip-credentials config))
      ;; A DefaultStore hands its :config map to every blob operation as the
      ;; `env`, so the store's identity travels with it: that is how
      ;; `konserve.metrics` labels the backend's own work without any store
      ;; being wrapped. Two NAMESPACED keys, so nothing a backend keeps in that
      ;; map is touched; no credentials.
      (map? (:config store)) (update :config assoc
                                     :konserve.metrics/backend  (:backend config)
                                     :konserve.metrics/store-id (:id config)))
    store))

(defn- with-store-config
  "Apply `remember-config` across both return contracts: a value under
   `{:sync? true}`, a channel otherwise."
  [result config opts]
  (if (:sync? opts)
    (remember-config result config)
    (go (remember-config (<! result) config))))

;; =============================================================================
;; Private Multimethods (fixed arity, both config and opts)
;; =============================================================================

(defmulti -connect-store
  "Private multimethod for connecting to stores with fixed arity.

   Dispatch is based on :backend in config."
  (fn [config _opts]
    (validate-store-config config)
    (:backend config)))

(defmulti -create-store
  "Private multimethod for creating stores with fixed arity.

   Dispatch is based on :backend in config."
  (fn [config _opts]
    (validate-store-config config)
    (:backend config)))

(defmulti -store-exists?
  "Private multimethod for checking store existence with fixed arity.

   Dispatch is based on :backend in config."
  (fn [config _opts]
    (validate-store-config config)
    (:backend config)))

(defmulti -delete-store
  "Private multimethod for deleting stores with fixed arity.

   Dispatch is based on :backend in config.

   CONTRACT (the same one every other store method obeys): the return value must
   follow `opts`. With `{:sync? true}` return the value directly; otherwise return a
   CHANNEL that delivers when the deletion is COMPLETE. `delete-store` defaults to
   `{:sync? false}`, so async is the common path, not the exotic one.

   Getting this wrong is invisible in tests and catastrophic in production: a method
   that returns a plain value on the async path leaves callers unable to await it, and
   one that returns an *un-awaited* inner channel reports success while nothing has been
   deleted — with any error swallowed into a channel nobody reads. Every implementation
   here previously did one or the other."
  (fn [config _opts]
    (validate-store-config config)
    (:backend config)))

(defmulti -release-store
  "Private multimethod for releasing stores with fixed arity.

   Dispatch is based on :backend in config."
  (fn [config _store _opts]
    (validate-store-config config)
    (:backend config)))

;; =============================================================================
;; Public Functions with Variable Arity (defaults to async)
;; =============================================================================

(defmulti -secret-aware?
  "Whether this backend accepts Secret and SecretRef values in its config.
   Secret-aware backends reveal credentials only where they build clients."
  identity)

(defmethod -secret-aware? :default [_] false)
(defmethod -secret-aware? :tiered [_] true)
(defmethod -secret-aware? :memory [_] true)
#?(:clj (defmethod -secret-aware? :file [_] true))

(defn- reveal-outside-encryption
  "Apply `f` to every value of a config except encryption settings. Konserve's
   own encryptor unwraps its key where it uses it; a legacy backend that hands its
   config to DefaultStore would otherwise keep the key in plaintext."
  [config f]
  (cond
    (map? config) (reduce-kv (fn [m k v]
                               (assoc m k (if (= :encryptor k) v (reveal-outside-encryption v f))))
                             config config)
    (vector? config) (mapv #(reveal-outside-encryption % f) config)
    (set? config) (into #{} (map #(reveal-outside-encryption % f)) config)
    (seq? config) (apply list (map #(reveal-outside-encryption % f) config))
    :else (f config)))

(defn- legacy-backend? [operation backend]
  (not (or (-secret-aware? backend)
           (identical? (get-method operation backend) (get-method operation :default)))))

(defn- reveal-literal [x]
  (if (secret/secret? x) (secret/reveal x) x))

(defn- call-backend
  "Validate, adapt the config for the backend and call `f` with it. A backend that
   has not declared itself secret-aware receives plain strings, except under
   `:encryptor`; `resolve` decides what happens to credentials. Resolution errors
   follow `opts`: thrown on the sync path, delivered on the channel otherwise."
  [operation config opts resolve f]
  (validate-store-config config)
  (if (legacy-backend? operation (:backend config))
    (let [revealed (try
                     (reveal-outside-encryption config resolve)
                     (catch #?(:clj Exception :cljs :default) e
                       (if (:sync? opts) (throw e) e)))]
      (if (instance? #?(:clj Throwable :cljs js/Error) revealed)
        (go revealed)
        (f revealed)))
    (f config)))

(defn connect-store
  "Connect to a konserve store based on :backend key in config.

   Each backend expects different config keys. See documentation for specific backend
   configuration requirements.

   Args:
     config - A map with :backend key and backend-specific configuration
     opts - (optional) Runtime options map. Defaults to {:sync? false}
            Common options:
            - :sync? - true for synchronous, false for async (default: false)

   Returns:
     A store instance (or channel if async mode)"
  ([config]
   (connect-store config {:sync? false}))
  ([config opts]
   (let [opts (or opts {:sync? false})
         config (wrap-credentials config)]
     ;; Every backend dispatches through here with the full config, so this is
     ;; the one place that can hand the store its own identity — including
     ;; backends like LMDB that bypass DefaultStore entirely.
     (with-store-config (call-backend -connect-store config opts secret/reveal #(-connect-store % opts))
       config opts))))

(defn create-store
  "Create a new store.

   Note: Most backends auto-create on connect-store, so this is often equivalent.
   Use this when you explicitly want to create a new store.

   Args:
     config - A map with :backend key and backend-specific configuration
     opts - (optional) Runtime options map. Defaults to {:sync? false}

   Returns:
     A new store instance"
  ([config]
   (create-store config {:sync? false}))
  ([config opts]
   (let [opts (or opts {:sync? false})
         config (wrap-credentials config)]
     (with-store-config (call-backend -create-store config opts secret/reveal #(-create-store % opts))
       config opts))))

(defn store-exists?
  "Check if a store exists at the given configuration.

   Args:
     config - A map with :backend key and backend-specific configuration
     opts - (optional) Runtime options map. Defaults to {:sync? false}

   Returns:
     true if store exists, false otherwise (or channel in async mode)"
  ([config]
   (store-exists? config {:sync? false}))
  ([config opts]
   (let [opts (or opts {:sync? false})]
     (call-backend -store-exists? (wrap-credentials config) opts secret/reveal
                   #(-store-exists? % opts)))))

(defn delete-store
  "Delete/clean up an existing store (removes underlying storage).

   Args:
     config - A map with :backend key and backend-specific configuration
     opts - (optional) Runtime options map. Defaults to {:sync? false}

   Returns:
     nil or cleanup status"
  ([config]
   (delete-store config {:sync? false}))
  ([config opts]
   (let [opts (or opts {:sync? false})]
     (call-backend -delete-store (wrap-credentials config) opts secret/reveal
                   #(-delete-store % opts)))))

(defn release-store
  "Release connections and resources held by a store.

   Args:
     config - A map with :backend key
     store - The store instance to release
     opts - (optional) Runtime options map. Defaults to {:sync? false}

   Returns:
     nil or completion indicator"
  ([config store]
   (release-store config store {:sync? false}))
  ([config store opts]
   ;; Releasing needs no access, so refs stay unresolved: a credential that has
   ;; since become unavailable must not prevent cleanup.
   (let [opts (or opts {:sync? false})]
     (call-backend -release-store (wrap-credentials config) opts reveal-literal
                   #(-release-store % store opts)))))

;; =============================================================================
;; Built-in Backend Implementations
;; =============================================================================

;; ===== :memory Backend =====

(defmethod -connect-store :memory
  [{:keys [id] :as config} opts]
  (if id
    ;; Strict mode with :id - must exist in registry
    (let [store (konserve.memory/connect-mem-store id opts)]
      (if (:sync? opts)
        (or store
            (throw (ex-info (str "Memory store with ID '" id "' does not exist. Use create-store first.")
                            {:id id :config config})))
        (go-try- (or (<?- store)
                     (throw (ex-info (str "Memory store with ID '" id "' does not exist. Use create-store first.")
                                     {:id id :config config}))))))
    ;; No :id - ephemeral mode (backwards compatible)
    (konserve.memory/new-mem-store (atom {}) opts)))

(defmethod -create-store :memory
  [{:keys [id] :as config} opts]
  (let [existing (get @konserve.memory/memory-store-registry id)]
    (when existing
      (throw (ex-info (str "Memory store with ID '" id "' already exists.")
                      {:id id :config config})))
    (konserve.memory/new-mem-store (atom {}) (assoc opts :id id))))

(defmethod -store-exists? :memory
  [{:keys [id] :as config} opts]
  (if id
    ;; Check registry if :id provided
    (let [exists (contains? @konserve.memory/memory-store-registry id)]
      (if (:sync? opts) exists (go-try- exists)))
    ;; No :id - ephemeral stores don't "exist" in persistent sense
    (if (:sync? opts) false (go-try- false))))

(defmethod -delete-store :memory
  [{:keys [id] :as config} opts]
  ;; Only delete from registry if :id provided
  (when id
    (konserve.memory/delete-mem-store id))
  ;; Honour :sync? like every other store method — see the note on -delete-store's
  ;; contract at the multimethod definition.
  (if (:sync? opts) nil (go-try- nil)))

(defmethod -release-store :memory
  [_config _store opts]
  ;; Memory stores don't need cleanup - they're ephemeral
  ;; Don't remove from registry here; let create-store/delete-store handle it
  (if (:sync? opts) nil (go-try- nil)))

;; ===== :file Backend (JVM only) =====
;; ClojureScript/Node.js :file backend is external - require konserve.node-filestore

;; LIFECYCLE-ONLY KEYS, and everything else is forwarded.
;;
;; These methods used to hand `connect-fs-store` four keys by name -- :path,
;; :config, :filesystem, :opts -- and silently drop the rest. So a config
;; carrying `:default-serializer :BoringSerializer` produced a FRESSIAN store,
;; and `:read-handlers` produced a store with no handlers, both without a word.
;; Measured: the blob header read [1 1 1 0] -- serializer 1, fressian -- for a
;; store that asked for boring.
;;
;; Re-listing keys by hand is what made that inevitable: every option added to
;; `connect-fs-store` had to be added here too, and nothing enforced it. So the
;; list here is of keys the LIFECYCLE owns and the backend must not see, which
;; changes only when this namespace changes. Backend-specific validation is the
;; backend's job -- `connect-fs-store` is where a bad `:config` should be
;; refused, not here.
(def ^:private lifecycle-keys
  "Keys `konserve.store` consumes itself. Everything else reaches the backend."
  #{:backend :path :id})

#?(:clj
   (defn- fs-store-args
     "`connect-fs-store` arguments from a lifecycle config, as a kwarg seq."
     [all-config opts]
     (mapcat identity (-> all-config
                          (as-> c (apply dissoc c lifecycle-keys))
                          (assoc :opts opts)))))

#?(:clj
   (defmethod -connect-store :file
     [{:keys [path filesystem] :as all-config} opts]
     #?(:jolt (konserve.filestore/open-store all-config opts :connect)
        :clj (let [exists (konserve.filestore/store-exists? filesystem path)]
               (when-not exists
                 (throw (ex-info (str "File store does not exist at path: " path)
                                 {:path path :config all-config})))
               (apply konserve.filestore/connect-fs-store path
                      (fs-store-args all-config opts))))))

#?(:clj
   (defmethod -create-store :file
     [{:keys [path filesystem] :as all-config} opts]
     #?(:jolt (konserve.filestore/open-store all-config opts :create)
        :clj (let [exists (konserve.filestore/store-exists? filesystem path)]
               (when exists
                 (throw (ex-info (str "File store already exists at path: " path)
                                 {:path path :config all-config})))
               (apply konserve.filestore/connect-fs-store path
                      (fs-store-args all-config opts))))))

#?(:clj
   (defmethod -store-exists? :file
     [{:keys [path filesystem] :as config} opts]
     #?(:jolt (konserve.filestore/run-file-op opts #(konserve.filestore/store-exists? filesystem path))
        :clj (let [exists (konserve.filestore/store-exists? filesystem path)]
               (if (:sync? opts) exists (go-try- exists))))))

#?(:clj
   (defmethod -delete-store :file
     [{:keys [path filesystem] :as config} opts]
     #?(:jolt (konserve.filestore/run-file-op opts #(konserve.filestore/delete-store filesystem path))
        :clj (let [res (konserve.filestore/delete-store filesystem path)]
               (if (:sync? opts) res (go-try- res))))))

#?(:clj
   (defmethod -release-store :file
     [_config _store opts]
     ;; File stores don't need cleanup, but return proper async type
     (if (:sync? opts) nil (go-try- nil))))

;; =============================================================================
;; Default Error Handling
;; =============================================================================

(def ^:private known-backends
  "The backends a user can reach, for the unsupported-backend error.

  ONE string, FOUR call sites. It was four copies, and they had already
  drifted: `:jdbc` and `:gcs` were missing from all of them while both are
  listed in the README as available. An error message that names an incomplete
  set sends someone looking for a backend that exists."
  (str "\n\nBuilt-in backends: :memory (all platforms), :file (JVM only), :tiered"
       "\nExternal backends: :file (Node.js - konserve.node-filestore),"
       " :indexeddb (browser), :s3, :dynamodb, :redis, :lmdb, :rocksdb, :jdbc,"
       " :gcs"
       "\nMake sure the corresponding backend module is required before use."))

(defmethod -connect-store :default
  [{:keys [backend] :as config} _opts]
  (throw (ex-info
          (str "Unsupported store backend: " backend
               known-backends)
          {:backend backend :config config})))

(defmethod -create-store :default
  [{:keys [backend] :as config} _opts]
  (throw (ex-info
          (str "Unsupported store backend: " backend
               known-backends)
          {:backend backend :config config})))

(defmethod -store-exists? :default
  [{:keys [backend] :as config} _opts]
  (throw (ex-info
          (str "Unsupported store backend: " backend
               known-backends)
          {:backend backend :config config})))

;; ===== :tiered Backend (built-in) =====
;; Tiered store combines a fast frontend cache with a durable backend

(defmethod -create-store :tiered
  [{:keys [frontend-config backend-config write-policy read-policy id] :as config} opts]
  ;; Validate that frontend and backend IDs match tiered config ID
  ;; Note: Uses :frontend-config/:backend-config to avoid collision with :backend :tiered
  (when-not (= id (:id frontend-config))
    (throw (ex-info "Tiered store frontend :id must match tiered config :id"
                    {:tiered-id id
                     :frontend-id (:id frontend-config)
                     :config config})))
  (when-not (= id (:id backend-config))
    (throw (ex-info "Tiered store backend :id must match tiered config :id"
                    {:tiered-id id
                     :backend-id (:id backend-config)
                     :config config})))
  (if (:sync? opts)
    ;; Synchronous mode
    (let [frontend-store (create-store frontend-config opts)
          backend-store (create-store backend-config opts)]
      (tiered/connect-tiered-store frontend-store backend-store
                                   :write-policy (or write-policy :write-through)
                                   :read-policy (or read-policy :frontend-first)
                                   :opts opts))
    ;; Asynchronous mode
    (go-try-
     (let [frontend-store (<?- (create-store frontend-config opts))
           backend-store (<?- (create-store backend-config opts))]
       (<?- (tiered/connect-tiered-store frontend-store backend-store
                                         :write-policy (or write-policy :write-through)
                                         :read-policy (or read-policy :frontend-first)
                                         :opts opts))))))

(defmethod -connect-store :tiered
  [{:keys [frontend-config backend-config write-policy read-policy id] :as config} opts]
  ;; Validate that frontend and backend IDs match tiered config ID
  ;; Note: Uses :frontend-config/:backend-config to avoid collision with :backend :tiered
  (when-not (= id (:id frontend-config))
    (throw (ex-info "Tiered store frontend :id must match tiered config :id"
                    {:tiered-id id
                     :frontend-id (:id frontend-config)
                     :config config})))
  (when-not (= id (:id backend-config))
    (throw (ex-info "Tiered store backend :id must match tiered config :id"
                    {:tiered-id id
                     :backend-id (:id backend-config)
                     :config config})))
  ;; Frontend may be ephemeral (memory) - create if not exists, connect if exists
  ;; Backend must exist (it's the persistent/authoritative source)
  ;; After connect, caller should use ready-store/sync-on-connect to populate frontend
  (if (:sync? opts)
    ;; Synchronous mode
    (let [frontend-exists? (store-exists? frontend-config opts)
          frontend-store (if frontend-exists?
                           (connect-store frontend-config opts)
                           (create-store frontend-config opts))
          backend-store (connect-store backend-config opts)]
      (tiered/connect-tiered-store frontend-store backend-store
                                   :write-policy (or write-policy :write-through)
                                   :read-policy (or read-policy :frontend-first)
                                   :opts opts))
    ;; Asynchronous mode
    (go-try-
     (let [frontend-exists? (<?- (store-exists? frontend-config opts))
           frontend-store (if frontend-exists?
                            (<?- (connect-store frontend-config opts))
                            (<?- (create-store frontend-config opts)))
           backend-store (<?- (connect-store backend-config opts))]
       (<?- (tiered/connect-tiered-store frontend-store backend-store
                                         :write-policy (or write-policy :write-through)
                                         :read-policy (or read-policy :frontend-first)
                                         :opts opts))))))

(defmethod -store-exists? :tiered
  [{:keys [backend-config] :as config} opts]
  ;; Tiered store exists if backend exists (frontend is just a cache)
  (store-exists? backend-config opts))

(defmethod -delete-store :tiered
  [{:keys [backend-config frontend-config write-policy] :as config} opts]
  ;; Config plumbing only — WHICH tiers a delete may touch is a tiered-store question, so it
  ;; is answered by konserve.tiered (`owns-backend?`, `persistent-frontend-backends`), the
  ;; same way -create-store/-connect-store delegate construction to `connect-tiered-store`.
  ;;
  ;; Both sub-deletes MUST be awaited: an async backend (:s3, …) hands back a channel, and
  ;; dropping it deletes nothing at all.
  (async+sync
   (:sync? opts)
   *default-sync-translation*
   (go-try-
    (when (tiered/owns-backend? write-policy)
      (<?- (delete-store backend-config opts)))
    (when (and frontend-config
               (tiered/persistent-frontend-backends (:backend frontend-config)))
      (<?- (delete-store frontend-config opts)))
    nil)))

(defmethod -release-store :tiered
  [{:keys [frontend-config backend-config]} store opts]
  ;; Release both stores, respecting async/sync mode
  (async+sync
   (:sync? opts)
   *default-sync-translation*
   (go-try-
    (when frontend-config
      (<?- (release-store frontend-config (:frontend-store store) opts)))
    (when backend-config
      (<?- (release-store backend-config (:backend-store store) opts)))
    nil)))

;; ===== Default handlers for unsupported backends =====

(defmethod -delete-store :default
  [{:keys [backend] :as config} _opts]
  (throw (ex-info
          (str "Unsupported store backend: " backend
               known-backends)
          {:backend backend :config config})))

(defmethod -release-store :default
  [_config _store opts]
  ;; Default: no cleanup needed, return proper async type
  (if (:sync? opts) nil (go-try- nil)))
