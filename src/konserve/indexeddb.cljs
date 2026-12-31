(ns konserve.indexeddb
  (:require [clojure.core.async :refer [go take! put! close!] :include-macros true]
            [superv.async :refer [go-try- <?-] :include-macros true]
            [konserve.binary :as binary]
            [konserve.compressor]
            [konserve.encryptor]
            [konserve.impl.defaults :as defaults]
            [konserve.impl.storage-layout :as storage-layout
             :refer [PMultiWriteBackingStore PMultiReadBackingStore PReadMissSafe
                     PBackingOpen -open-store
                     store-key-not-found-ex store-key-not-found?]]
            [konserve.serializers]
            [konserve.protocols :as protocols]
            [konserve.store :as store]
            [konserve.utils :refer-macros [with-promise]]))

(defn connect-to-idb [db-name]
  (let [req (js/window.indexedDB.open db-name 1)]
    (with-promise out
      (set! (.-onblocked req)
            #(put! out (ex-info "connecting to indexed-db blocked"
                                {:cause %
                                 :caller 'konserve.indexeddb/connect-to-idb})))
      (set! (.-onerror req)
            #(put! out (ex-info "error connecting to indexed-db"
                                {:cause %
                                 :caller 'konserve.indexeddb/connect-to-idb})))
      (set! (.-onsuccess req)
            #(put! out (-> % .-target .-result)))
      (set! (.-onupgradeneeded req)
            (fn [ev]
              (if (== 1 (.-oldVersion ev))
                (throw (js/Error. "upgrade not supported at this time"))
                (-> ev .-target .-result (.createObjectStore ""))))))))

(defn delete-idb [db-name]
  (let [req (js/window.indexedDB.deleteDatabase db-name)]
    (with-promise out
      (set! (.-onsuccess req) #(close! out))
      (set! (.-onerror req)
            #(put! out (ex-info (str "error deleting indexed-db with name '" db-name "'")
                                {:cause %
                                 :caller 'konserve.indexeddb/delete-idb}))))))

(defn list-dbs []
  (with-promise out
    (let [p (js/window.indexedDB.databases)]
      (.then p #(put! out %))
      (.catch p #(put! out (ex-info "error listing databases"
                                    {:cause %
                                     :caller 'konserve.indexeddb/list-dbs}))))))

(defn db-exists? [db-name]
  (with-promise out
    (take! (list-dbs)
           (fn [res]
             (if (instance? js/Error res)
               (put! out false)
               (put! out (reduce (fn [acc o]
                                   (if (= db-name (goog.object.get o "name"))
                                     (reduced true)
                                     false))
                                 false
                                 res)))))))

(defn read-blob [db key]
  (let [req (.get (.objectStore (.transaction db #js[""]) "") key)]
    (with-promise out
      (set! (.-onsuccess req)
            (fn [ev]
              (if-some [v (-> ev .-target .-result)]
                (put! out v)
                ;; Absent key: signal not-found so io-operation's read-first path
                ;; (PReadMissSafe) converts it to the caller's :not-found without a
                ;; separate -blob-exists? probe. (`.get` returns undefined on a miss.)
                (put! out (store-key-not-found-ex key)))))
      (set! (.-onerror req)
            #(put! out (ex-info (str "error reading blob at key '" key "'")
                                {:cause %
                                 :caller 'konserve.indexeddb/read-blob}))))))

;;==============================================================================
;; Conditional writes
;;
;; The revision a caller fences on is konserve's own `:revision`, minted into the
;; metadata of every write (see `konserve.utils/meta-update`). konserve compares
;; it against the value its read decoded (`defaults/check-revision!`), but that
;; read and this write are separate transactions, and the metadata cannot be
;; compared INSIDE a transaction: it is serialized (possibly compressed and
;; encrypted) inside a Blob whose bytes are only reachable through a promise, and
;; awaiting one lets the transaction commit underneath us.
;;
;; So the write is fenced one level down, the way S3 fences on an ETag: next to a
;; FENCEABLE key's value lives a fence record, `<store-key>.cas`, holding an
;; opaque token. The fenced read takes the value and the token in ONE readwrite
;; transaction (minting a token if the key has none yet) and records the token in
;; the operation's `:fence-cell`; the fenced write re-reads the token and the
;; key's existence and puts value and fresh token in ONE readwrite transaction,
;; only if nothing moved. IndexedDB serializes overlapping readwrite
;; transactions across every tab and worker of the origin, so read-compare-write
;; is one step for all of them.
;;
;; WHO IS ORDERED: writers running this code. An earlier konserve in another tab
;; writes and deletes without touching the fence record, so a fenced write can
;; overwrite its work inside the window between the fenced read and the write.
;; The database version is unchanged (no upgrade, no blocked tabs), so nothing
;; keeps such a tab out; a rollout must not leave old-version writers on a
;; database that is written conditionally.
;;
;; Every request below is issued synchronously or from a request callback of the
;; same transaction. Nothing parks, nothing awaits a promise: the transaction
;; would auto-commit at the first event-loop turn with no request pending.
;;
;; Who keeps the token moving: every write and delete of this backing. A write
;; renews the token if the key has a fence record (keys never fenced — the
;; content-addressed bulk of a store — get none and pay one `.get` inside the
;; write's own transaction); a delete removes it with the value. Tokens never
;; repeat, so a key deleted and re-created is never mistaken for the one read.

(defn- fence-key
  "The fence record of `store-key`. The `.cas` suffix is konserve's sidecar
   suffix, so enumeration already skips it (`defaults/internal-artifact?`)."
  [store-key]
  (str store-key defaults/cas-lock-suffix))

(def ^:private fence-token-prefix
  "Random once per runtime: two tabs counting from 1 never mint the same token."
  (str (random-uuid)))

(def ^:private fence-token-counter (atom 0))

(defn- next-fence-token []
  (str fence-token-prefix "-" (swap! fence-token-counter inc)))

(defn- renew-fence-token!
  "Inside a readwrite transaction: give a FENCEABLE key a fresh token, so a
   conditional writer that read before this write is rejected. Keys without a
   fence record are left without one."
  [os store-key]
  (let [fk (fence-key store-key)
        req (.get os fk)]
    (set! (.-onsuccess req)
          (fn [_]
            (when-not (undefined? (.-result req))
              (.put os (next-fence-token) fk))))))

(defn- readwrite-tx
  "Run `issue!` on the object store of one fresh readwrite transaction.
   `issue!` gets the object store and a `reject!` fn: called from a request
   callback with an error, it aborts the transaction and that error is what the
   returned channel delivers. Otherwise the channel closes once the transaction
   has COMMITTED, not merely once a request succeeded."
  [db caller issue!]
  (with-promise out
    (let [tx (.transaction db #js[""] "readwrite")
          rejection (atom nil)]
      (set! (.-oncomplete tx) #(close! out))
      (set! (.-onabort tx)
            #(put! out (or @rejection
                           (ex-info "IndexedDB transaction aborted"
                                    {:cause (.-error tx)
                                     :caller caller}))))
      (issue! (.objectStore tx "")
              (fn reject! [e]
                (reset! rejection e)
                (.abort tx))))))

(defn write-blob
  "Unconditional put of `blob` at `key`, renewing its fence token if it has one."
  [db key blob]
  (readwrite-tx db 'konserve.indexeddb/write-blob
                (fn [os _]
                  (.put os blob key)
                  (renew-fence-token! os key))))

(defn- conditional-write-blob
  "Put `blob` at `key` only if the key is as the fenced read observed it:
   `expected` is the caller's revision, `observed` the fence token that
   operation's read recorded. A create (`expected` is `defaults/absent`) needs
   the key absent. Either way the key leaves with a fresh token: a key written
   conditionally is fenceable from then on."
  [db key blob expected observed logical-key]
  (if (and (not= expected defaults/absent) (nil? observed))
    ;; Nothing read in this operation, so there is nothing to compare against.
    ;; Unreachable through `io-operation`, which reads before it writes; refuse
    ;; rather than write unconditionally.
    (go (ex-info "Cannot honour :expected-revision: no fence token was read for this key, so the write cannot be made conditional."
                 {:type :konserve/conditional-write-unsupported
                  :key  logical-key}))
    (readwrite-tx
     db 'konserve.indexeddb/conditional-write-blob
     (fn [os reject!]
       (let [exists-req (.getKey os key)]
         (set! (.-onsuccess exists-req)
               (fn [_]
                 (let [exists? (not (undefined? (.-result exists-req)))
                       token-req (.get os (fence-key key))]
                   (set! (.-onsuccess token-req)
                         (fn [_]
                           (let [token (.-result token-req)]
                             (if (if (= expected defaults/absent)
                                   (not exists?)
                                   (and exists? (= observed token)))
                               (do (.put os blob key)
                                   (.put os (next-fence-token) (fence-key key)))
                               (reject! (ex-info "Conditional write rejected: the stored revision is not the one this value was derived from."
                                                 {:type     :konserve/revision-mismatch
                                                  :key      logical-key
                                                  :expected expected}))))))))))))))

(defn- conditional-delete-blob
  "Delete `key` and its fence record only if the token is still `observed`, the
   one that the read of this operation recorded."
  [db key observed expected logical-key]
  (if (nil? observed)
    (go (ex-info "Cannot honour :expected-revision: no fence token was read for this key, so the delete cannot be made conditional."
                 {:type :konserve/conditional-write-unsupported
                  :key  logical-key}))
    (readwrite-tx
     db 'konserve.indexeddb/conditional-delete-blob
     (fn [os reject!]
       ;; A delete removes the token with the value, so the token alone tells a
       ;; key that is gone, and one that was created anew, from the one read.
       (let [token-req (.get os (fence-key key))]
         (set! (.-onsuccess token-req)
               (fn [_]
                 (if (= observed (.-result token-req))
                   (do (.delete os key)
                       (.delete os (fence-key key)))
                   ;; no token does not mean no key: it can have been created
                   ;; anew, by an unconditional write
                   (let [exists-req (.getKey os key)]
                     (set! (.-onsuccess exists-req)
                           (fn [_]
                             (reject! (ex-info "Conditional delete rejected: the stored revision is not the expected one."
                                               (cond-> {:type     :konserve/revision-mismatch
                                                        :key      logical-key
                                                        :expected expected}
                                                 (undefined? (.-result exists-req))
                                                 (assoc :actual defaults/absent)))))))))))))))

(defn- read-fenced-blob
  "The value at `key` and its fence token, from ONE readwrite transaction —
   readwrite because a key read for a fenced write gets a token if it has none
   (written before this backing fenced, or only ever written unconditionally).
   Delivers `[blob token]`, or the not-found signal for an absent key."
  [db key]
  (let [result (atom nil)
        done (readwrite-tx
              db 'konserve.indexeddb/read-fenced-blob
              (fn [os _]
                (let [value-req (.get os key)]
                  (set! (.-onsuccess value-req)
                        (fn [_]
                          (let [blob (.-result value-req)]
                            (if (undefined? blob)
                              (reset! result (store-key-not-found-ex key))
                              (let [fk (fence-key key)
                                    token-req (.get os fk)]
                                (set! (.-onsuccess token-req)
                                      (fn [_]
                                        (let [token (.-result token-req)]
                                          (if (undefined? token)
                                            (let [minted (next-fence-token)]
                                              (.put os minted fk)
                                              (reset! result [blob minted]))
                                            (reset! result [blob token])))))))))))))]
    (with-promise out
      ;; Delivered only after COMMIT: a token minted by a transaction that then
      ;; aborted would be a token no write can ever match.
      (take! done (fn [err] (put! out (or err @result)))))))

;;==============================================================================

(defn flush-blob
  [^BackingBlob {:keys [db key buf snapshot-blob header metadata value]} env]
  (let [bin (cond
              (some? buf) #js[buf]
              (some? snapshot-blob) #js[snapshot-blob]
              :else #js[header metadata value])
        blob (js/Blob. bin #js{:type "application/octet-stream"})
        expected (:expected-revision env)]
    (with-promise out
      (take! (if (some? expected)
               (conditional-write-blob db key blob expected
                                       (some-> (:fence-cell env) deref)
                                       (first (:key-vec env)))
               (write-blob db key blob))
             (fn [err]
               (cond
                 (nil? err) (close! out)
                 ;; konserve's own verdicts pass through unwrapped: callers
                 ;; dispatch on their `:type`.
                 (#{:konserve/revision-mismatch :konserve/conditional-write-unsupported}
                  (:type (ex-data err)))
                 (put! out err)
                 :else
                 (put! out (ex-info (str "error writing blob to objectStore at key '" key "'")
                                    {:cause err
                                     :caller 'konserve.indexeddb/flush-blob}))))))))

(defn- get-blob
  "Batch handles retain the immutable Blob selected by their read transaction.
   Ordinary single-key handles read from IndexedDB as before. The read of a
   fenced write (`:fence-cell` in `env`) also takes the key's fence token and
   records it there for the write half of the same operation."
  [{:keys [db key snapshot-blob]} env]
  (cond
    (some? snapshot-blob) (go snapshot-blob)
    (:fence-cell env)
    (with-promise out
      (take! (read-fenced-blob db key)
             (fn [res]
               (if (instance? js/Error res)
                 (put! out res)
                 (let [[blob token] res]
                   (reset! (:fence-cell env) token)
                   (put! out blob))))))
    :else (read-blob db key)))

(defn- get-buf
  "this ensures that blobs are cached on BackingBlobs as ArrayBuffers and read
   from the db only once."
  [^BackingBlob {:keys [buf] :as bb} env]
  (with-promise out
    (if (some? buf)
      (put! out buf)
      (take! (get-blob bb env)
             (fn [res]
               (if (instance? js/Error res)
                 (put! out res)
                 (let [p (.arrayBuffer res)]
                   (.catch p #(put! out %))
                   (.then p #(do
                               (set! (.-buf ^BackingBlob bb) %)
                               (put! out %))))))))))

(defn- read-header
  [^BackingBlob {:keys [_db _key _buf] :as this} env]
  (with-promise out
    (take! (get-buf this env)
           (fn [res]
             (cond
               ;; propagate not-found un-wrapped so io-operation recognises it
               (store-key-not-found? res) (put! out res)
               (instance? js/Error res)
               (put! out (ex-info "error reading blob from objectStore"
                                  {:cause res
                                   :caller 'konserve.indexeddb/read-header}))
               :else
               (let [view (js/Uint8Array. res)
                     header (.slice view 0 storage-layout/header-size)]
                 (put! out header)))))))

(defn- read-binary
  [bb meta-size locked-cb]
  (with-promise out
    (take! (get-blob bb nil)
           (fn [res]
             (cond
               (store-key-not-found? res) (put! out res)
               (instance? js/Error res)
               (put! out (ex-info "error reading blob from objectStore"
                                  {:cause res
                                   :caller 'konserve.indexeddb/read-binary}))
               :else
               (take!
                (locked-cb {:input-stream (.stream res)
                            :size (.-size res)
                            :offset (+ meta-size storage-layout/header-size)})
                #(put! out %)))))))

(defn multi-write-blobs
  "Execute multiple write operations in a single IndexedDB transaction.
   All operations either succeed or all fail (atomic)."
  [db store-key-values]
  (with-promise out
    (let [tx (.transaction db #js[""] "readwrite")
          os (.objectStore tx "")
          remaining-count (atom (count store-key-values))
          errors (atom [])
          results (atom {})]

      ;; Set up transaction event handlers
      (set! (.-oncomplete tx)
            #(if (empty? @errors)
               (put! out @results)
               (put! out (ex-info "Error in multi-write transaction"
                                  {:type :not-supported
                                   :reason "One or more write operations failed"
                                   :errors @errors}))))

      (set! (.-onerror tx)
            #(put! out (ex-info "Transaction failed"
                                {:type :not-supported
                                 :reason "IndexedDB transaction error"
                                 :cause %})))

      ;; A transaction can abort with no request error to report — at commit,
      ;; or when aborted explicitly — and then neither handler above fires.
      ;; The channel is a promise-chan: whichever terminal event comes first wins.
      (set! (.-onabort tx)
            #(put! out (ex-info "Transaction aborted"
                                {:reason "IndexedDB transaction aborted"
                                 :cause (.-error tx)
                                 :caller 'konserve.indexeddb/multi-write-blobs})))

      ;; Process each key-value pair in the transaction
      (doseq [[store-key data] store-key-values]
        (let [{:keys [header meta value]} data
              bin #js[header meta value]
              blob (js/Blob. bin #js{:type "application/octet-stream"})
              req (.put os blob store-key)]
          ;; In this transaction, so a fenced writer that read any of these
          ;; keys before it is rejected — as with a single write.
          (renew-fence-token! os store-key)

          (set! (.-onsuccess req)
                #(do (swap! results assoc store-key true)
                     (swap! remaining-count dec)))

          (set! (.-onerror req)
                #(do (swap! errors conj {:key store-key :error %})
                     (swap! remaining-count dec))))))))

(defn multi-delete-blobs
  "Execute multiple delete operations in a single IndexedDB transaction.
   All operations either succeed or all fail (atomic).
   Returns a map of store-keys to boolean indicating if the blob existed."
  [db store-keys]
  (with-promise out
    (let [tx (.transaction db #js[""] "readwrite")
          os (.objectStore tx "")
          errors (atom [])
          results (atom {})]

      ;; Set up transaction event handlers
      (set! (.-oncomplete tx)
            #(if (empty? @errors)
               (put! out @results)
               (put! out (ex-info "Error in multi-delete transaction"
                                  {:type :not-supported
                                   :reason "One or more delete operations failed"
                                   :errors @errors}))))

      (set! (.-onerror tx)
            #(put! out (ex-info "Transaction failed"
                                {:type :not-supported
                                 :reason "IndexedDB transaction error"
                                 :cause %})))

      ;; A transaction can abort with no request error to report — at commit,
      ;; or when aborted explicitly — and then neither handler above fires.
      ;; The channel is a promise-chan: whichever terminal event comes first wins.
      (set! (.-onabort tx)
            #(put! out (ex-info "Transaction aborted"
                                {:reason "IndexedDB transaction aborted"
                                 :cause (.-error tx)
                                 :caller 'konserve.indexeddb/multi-delete-blobs})))

      ;; Process each key deletion in the transaction
      (doseq [store-key store-keys]
        ;; First check if key exists
        (let [get-req (.get os store-key)]
          (set! (.-onsuccess get-req)
                (fn []
                  (let [existed? (not (undefined? (.-result get-req)))
                        del-req (.delete os store-key)]
                    ;; The fence record goes with the value — see `-delete-blob`.
                    (.delete os (fence-key store-key))
                    (set! (.-onsuccess del-req)
                          (fn [] (swap! results assoc store-key existed?)))
                    (set! (.-onerror del-req)
                          (fn [err] (swap! errors conj {:key store-key :error err}))))))
          (set! (.-onerror get-req)
                (fn [err] (swap! errors conj {:key store-key :error err}))))))))

(defrecord ^{:doc "snapshot-blob is the immutable Blob captured by a batch read;
                   buf is cached data that has been read from the db,
                   & {header metadata value} are bin data to be written.
                   If a write begins, snapshot-blob and buf are discarded."}
 BackingBlob [db key buf header metadata value snapshot-blob]
  storage-layout/PBackingBlob
  (-get-lock [_this _env]
    (let [lock (reify
                 storage-layout/PBackingLock
                 (-release [_this _env] (go)))]
      (go lock))) ;no-op but the alternative is to overwrite defaults/update-blob
  (-sync [this env] (flush-blob this env))
  (-close [this _env] (go (.close this)))
  (-read-header [this env] (read-header this env)) ;=> ch<buf|err>
  (-read-meta [_this meta-size _env]
    (let [view (js/Uint8Array. buf)
          bytes (.slice view
                        storage-layout/header-size
                        (+ storage-layout/header-size meta-size))]
      (go bytes)))
  (-read-value [_this meta-size _env]
    (let [view (js/Uint8Array. buf)
          bytes (.slice view (+ storage-layout/header-size meta-size))]
      (go bytes)))
  (-read-binary [this meta-size locked-cb _env]
    (read-binary this meta-size locked-cb))
  (-write-header [this header _env]
    (go (set! (.-buf this) nil)
        (set! (.-snapshot-blob this) nil)
        (set! (.-header this) header)))
  (-write-meta [this meta-arr _env]
    (go (set! (.-metadata this) meta-arr)))
  (-write-value [this value-arr _meta-size _env]
    (go (set! (.-value this) value-arr)))
  (-write-binary [this _meta-size blob _env]
    (go (set! (.-value this) blob)))
  Object
  (force [this _metadata?] (flush-blob this nil))
  (close [this]
    (do
      (set! (.-db this) nil)
      (set! (.-key this) nil)
      (set! (.-buf this) nil)
      (set! (.-snapshot-blob this) nil)
      (set! (.-header this) nil)
      (set! (.-metadata this) nil)
      (set! (.-value this) nil))))

(defn open-backing-blob [db key] (BackingBlob. db key nil nil nil nil nil))

(defn multi-read-blobs
  "Execute multiple read operations in a single IndexedDB transaction.
   Returns a sparse map of {store-key -> BackingBlob} for found keys only.
   Missing keys are excluded from the result map."
  [db store-keys]
  (with-promise out
    (let [tx (.transaction db #js[""] "readonly")
          os (.objectStore tx "")
          errors (atom [])
          results (atom {})
          remaining-count (atom (count store-keys))]

      ;; Set up transaction event handlers
      (set! (.-oncomplete tx)
            #(if (empty? @errors)
               (put! out @results)
               (put! out (ex-info "Error in multi-read transaction"
                                  {:type :not-supported
                                   :reason "One or more read operations failed"
                                   :errors @errors}))))

      (set! (.-onerror tx)
            #(put! out (ex-info "Transaction failed"
                                {:type :not-supported
                                 :reason "IndexedDB transaction error"
                                 :cause %})))

      ;; Process each key read in the transaction
      (doseq [store-key store-keys]
        (let [get-req (.get os store-key)]
          (set! (.-onsuccess get-req)
                (fn []
                  (let [blob (.-result get-req)]
                    ;; Only include found keys in result (sparse map)
                    ;; Retain this transaction's immutable value. Re-reading the
                    ;; key later could observe an overwrite or deletion instead.
                    (when (not (undefined? blob))
                      (let [backing-blob (BackingBlob. db store-key nil nil nil nil blob)]
                        (swap! results assoc store-key backing-blob)))
                    (swap! remaining-count dec))))
          (set! (.-onerror get-req)
                (fn [err]
                  (swap! errors conj {:key store-key :error err})
                  (swap! remaining-count dec))))))))

(defn- close-db! [db]
  ;; IDBDatabase.close prevents new transactions immediately. The browser
  ;; finishes outstanding ones before closing the native connection.
  (when db (.close db))
  nil)

(defrecord IndexedDBackingStore [db-name db]
  Object
  ;; needed to unref conn before can cycle database construction
  (close [_] (go (close-db! db)))

  ;; IndexedDB evaluates the precondition itself, in a readwrite transaction
  ;; (see "Conditional writes" above), so konserve must take no sidecar lock of
  ;; its own — `-get-lock` here is a no-op and could not provide one anyway.
  protocols/PSelfConditionalWrite

  protocols/PConditionalWrite
  ;; :machine. Every tab and worker of the origin opens this same database, and
  ;; IndexedDB serializes their overlapping readwrite transactions, so the
  ;; compare and the write are one step against all of them — all of them that
  ;; run this code; see "Conditional writes" on earlier konserve versions.
  ;; Nothing outside this browser profile on this host can reach the database
  ;; at all, so there is no wider set of writers to claim.
  (-conditional-write-domain [_] :machine)

  storage-layout/PConditionalDeleteBackingStore
  (-conditional-delete? [_] true)
  (-delete-blob-if-unchanged [_this store-key env]
    (conditional-delete-blob db store-key @(:fence-cell env)
                             (:expected-revision env) (first (:key-vec env))))

  storage-layout/PBackingStore
  (-create-blob [_this store-key env]
    (assert (not (:sync? env)) (str "-create-blob requires async, got env: " (pr-str env)))
    (go (open-backing-blob db store-key)))
  (-delete-blob [_this key env]
    (assert (not (:sync? env)) (str "-delete-blob requires async, got env: " (pr-str env)))
    ;; Value and fence record in one transaction. A fenced writer that read
    ;; this key then finds no token and is rejected; a later re-create starts
    ;; from a token it can never have read, since tokens never repeat.
    (readwrite-tx db 'konserve.indexeddb/-delete-blob
                  (fn [os _]
                    (.delete os key)
                    (.delete os (fence-key key)))))
  (-migratable [_this _key _store-key _env] (go nil)) ;; no migration key (contract: key or nil)
  (-blob-exists? [_this key env]
    (assert (not (:sync? env)) (str "-blob-exists? requires async, got env: " (pr-str env)))
    (let [req (.getKey (.objectStore (.transaction db #js[""]) "") key)]
      (with-promise out
        (set! (.-onsuccess req) #(put! out (-> % .-target .-result boolean)))
        (set! (.-onerror req)
              #(put! out (ex-info (str "error getting key in objectStore '" key "'")
                                  {:cause %
                                   :caller 'konserve.indexeddb/-blob-exists?}))))))
  (-keys [_this env]
    (assert (not (:sync? env)) (str "-keys requires async, got env: " (pr-str env)))
    (let [req (.getAllKeys (.objectStore (.transaction db #js[""]) ""))]
      (with-promise out
        (set! (.-onsuccess req) #(put! out (-> % .-target .-result)))
        (set! (.-onerror req)
              #(put! out (ex-info "error listing keys in objectStore"
                                  {:cause %
                                   :caller 'konserve.indexeddb/-keys}))))))
  (-copy [_this from to env]
    (assert (not (:sync? env)))
    (with-promise out
      (take! (read-blob db from)
             (fn [res]
               (cond
                 ;; Error reading source blob
                 (instance? js/Error res)
                 (put! out (ex-info "error reading blob from objectStore"
                                    {:cause res
                                     :caller 'konserve.indexeddb/-copy}))
                 ;; Source blob doesn't exist (nil means key not found)
                 ;; This is OK for backup copies of new keys - just succeed
                 (nil? res)
                 (close! out)
                 ;; Source blob exists, copy it
                 :else
                 (take! (write-blob db to res)
                        (fn [?err]
                          (if ?err
                            (put! out (ex-info "error writing blob to objectStore"
                                               {:cause ?err
                                                :caller 'konserve.indexeddb/-copy}))
                            (close! out)))))))))
  ;; For IndexedDB, opening and creating are ONE operation: `indexedDB.open`
  ;; creates a missing database and opens an existing one, and the handle it
  ;; yields is what every later transaction needs. So -create-store is
  ;; -open-store, and connect calls the latter for an existing store (see
  ;; PBackingOpen): before that, an existing store was probed, create was
  ;; skipped, and `db` stayed nil — "Cannot read properties of null (reading
  ;; 'transaction')" on the first access after a reconnect.
  (-create-store [this env]
    (assert (not (:sync? env)) (str "-create-store requires async, got env: " (pr-str env)))
    (-open-store this env))
  (-delete-store [_this env]
    (assert (not (:sync? env)))
    (with-promise out
      (.close db)
      (take! (delete-idb db-name)
             (fn [?err]
               (if ?err
                 (put! out (ex-info "error deleting store"
                                    {:cause ?err
                                     :caller 'konserve.indexeddb/-delete-store}))
                 (close! out))))))
  (-store-exists? [_this env]
    (assert (not (:sync? env)))
    (db-exists? db-name))
  (-sync-store [_this env] (when-not (:sync? env) (go)))

  PBackingOpen
  (-open-store [this env]
    (assert (not (:sync? env)) (str "-open-store requires async, got env: " (pr-str env)))
    (with-promise out
      (take! (connect-to-idb db-name)
             (fn [res]
               (if (instance? js/Error res)
                 (put! out (ex-info "error connecting to database"
                                    {:cause res
                                     :caller 'konserve.indexeddb/-open-store}))
                 (do
                   (set! (.-db this) res)
                   (put! out this)))))))

  ;; Implementation for atomic multi-key operations
  PMultiWriteBackingStore
  (-multi-write-blobs [_this store-key-values env]
    (assert (not (:sync? env)))
    (multi-write-blobs db store-key-values))
  (-multi-delete-blobs [_this store-keys env]
    (assert (not (:sync? env)))
    (multi-delete-blobs db store-keys))

  PMultiReadBackingStore
  (-multi-read-blobs [_this store-keys env]
    (assert (not (:sync? env)))
    (multi-read-blobs db store-keys)))

;; IndexedDB reads are read-miss-safe: -create-blob has no side effect (it only
;; constructs a BackingBlob; unlike the filestore it never materialises the key),
;; and read-blob signals store-key-not-found-ex on an absent key. So io-operation
;; skips the -blob-exists? probe — a read is one `.get` transaction instead of
;; `.getKey` (probe) + `.get`, and update-in/assoc-in/bassoc drop their probe too.
(extend-type IndexedDBackingStore
  PReadMissSafe)

(defn read-web-stream
  "Accepts the bget locked callback arg and returns a promise-chan containing
   a concatenated byte array with the first offset bytes dropped
   `(k/bget store :key read-web-stream)`"
  [handle]
  ((binary/to-bytes) handle))

(defn connect-idb-store
  "Connect to a IndexedDB backed KV store with the given db name.

   This implementation stores all values as js/Blobs in an IndexedDB
   object store instance. The object store itself is nameless, and there
   is no use of versioning, indexing, or cursors.

   This data is stored as if indexedDB was a filesystem. Since we do not have
   file-descriptors to write with, strategy is to build a blob from components
   (js/Blobs have a nice api explicitly for this) and flush the blob to
   indexeddb storage on -sync-store calls (which doesnt concern consumers)

   + all store ops are asynchronous only

   + Release each opened store with konserve.core/release-store before
     deleting the database. An open IndexedDB connection blocks deletion.

   + As of November 2023 firefox does not support IDBFactory.databases() so
   expect list-dbs, db-exists?, & PBackingStore/-store-exists? to all throw. You
   must work around this by keeping track of each db name you intend to delete
   https://developer.mozilla.org/en-US/docs/Web/API/IDBFactory/databases#browser_compatibility

   + `konserve.core/bget` locked-cb arg is given a webstream that is *not* queued
   to the value offset in the same way that the filestore implementations are.
   See: https://developer.mozilla.org/en-US/docs/Web/API/Blob/stream
     - consumers must discard the amount of bytes found in the :offset key of
       the locked-cb arg map. These bytes are meta data for konserve and not
       part of the value you are retrieving
     - `konserve.indexeddb/read-web-stream` will accept the argument to the
       locked-cb and return a promise-chan receiving err|bytes at the cost of
       allocating a larger array for the chunks to be copied into"
  [db-name & {:keys [config] :as params}]
  (let [store-config (merge {:default-serializer :FressianSerializer
                             :compressor         konserve.compressor/null-compressor
                             :encryptor          konserve.encryptor/null-encryptor
                             :read-handlers      (atom {})
                             :write-handlers     (atom {})
                             :config             (merge {:sync-blob? true
                                                         :in-place? true
                                                         :no-backup? true
                                                         :lock-blob? true}
                                                        config)}
                            (dissoc params :config))
        backing            (IndexedDBackingStore. db-name nil)]
    (if-not (get-in store-config [:config :sync-blob?])
      ;; `-sync` is this backing's ONLY persistence point: a blob is assembled in
      ;; memory and put when synced, and `-close` discards it. Without the flag
      ;; every write was silently dropped — and a conditional one reported
      ;; success with a fresh revision for a value that was never stored.
      (go (ex-info "The IndexedDB backend requires :sync-blob? true: syncing a blob is how it writes, so without it nothing would be stored."
                   {:type       :store-configuration-error
                    :config-key :sync-blob?
                    :config     (:config store-config)}))
      (defaults/connect-default-store backing store-config))))

;; =============================================================================
;; Multimethod Registration for konserve.store dispatch
;; =============================================================================

(defmethod store/-connect-store :indexeddb
  [{:keys [name] :as config} opts]
  (assert (false? (:sync? opts))
          "IndexedDB store connections must be async (set :sync? to false)")
  (go-try-
   (let [exists (<?- (db-exists? name))]
     (when-not exists
       (throw (ex-info (str "IndexedDB store does not exist: " name)
                       {:name name :config config})))
     ;; Use connect-idb-store to get a proper DefaultStore, not raw IDBDatabase
     ;; Pass config as keyword args using apply
     (<?- (apply connect-idb-store name (apply concat (dissoc config :backend :name)))))))

(defmethod store/-create-store :indexeddb
  [{:keys [name] :as config} opts]
  (assert (false? (:sync? opts))
          "IndexedDB store creation must be async (set :sync? to false)")
  (go-try-
   (let [exists (<?- (db-exists? name))]
     (when exists
       (throw (ex-info (str "IndexedDB store already exists: " name)
                       {:name name :config config})))
     ;; Use connect-idb-store to get a proper DefaultStore, not raw IDBDatabase
     ;; Pass config as keyword args using apply
     (<?- (apply connect-idb-store name (apply concat (dissoc config :backend :name)))))))

(defmethod store/-store-exists? :indexeddb
  [{:keys [name]} opts]
  (assert (false? (:sync? opts))
          "IndexedDB store existence checks must be async (set :sync? to false)")
  (db-exists? name))

(defmethod store/-delete-store :indexeddb
  [{:keys [name]} opts]
  (delete-idb name))

(defmethod store/-release-store :indexeddb
  [_config store opts]
  (let [db (get-in store [:backing :db])]
    (if (:sync? opts)
      (close-db! db)
      (go-try- (close-db! db)))))
