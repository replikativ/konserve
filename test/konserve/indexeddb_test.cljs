(ns konserve.indexeddb-test
  (:require [clojure.core.async :refer [go <! put! take! promise-chan alts! timeout]]
            [cljs.test :refer-macros [deftest is testing async]]
            [konserve.binary :as binary]
            [konserve.cache :as kc]
            [konserve.compliance-test :refer [async-conditional-write-compliance-test]]
            [konserve.core :as k]
            [konserve.impl.defaults :as defaults]
            [konserve.tiered :as tiered]
            [konserve.gc :as gc]
            [konserve.utils :as utils :refer [multi-key-capable?]]
            [konserve.indexeddb :as idb]
            [konserve.impl.storage-layout :as layout :refer [PReadMissSafe]]
            [konserve.protocols :as p]
            [konserve.tests.cache :as ct]
            [konserve.tests.encryptor :as et]
            [konserve.tests.gc :as gct]
            [konserve.tests.serializers :as st]
            [konserve.tests.tiered :as tiered-tests]
            [konserve.memory :as memory])
  (:import [goog userAgent]))

(defn create-tiered-stores [db-name]
  (go
    (<! (idb/delete-idb db-name))
    (let [f-atom (atom {})
          frontend (<! (memory/new-mem-store f-atom))
          backend (<! (idb/connect-idb-store db-name))]
      {:frontend frontend
       :backend backend
       :db-name db-name})))

(defn cleanup-tiered-stores [{:keys [backend db-name]}]
  (go
    (when (:backing backend)
      (.close (:backing backend)))
    (<! (idb/delete-idb db-name))))

(deftest ^:browser tiered-store-compliance-test
  (async done
         (go
           (let [stores (<! (create-tiered-stores "tiered-comp-test"))]
             (<! (tiered-tests/test-tiered-compliance-async (:frontend stores) (:backend stores)))
             (<! (cleanup-tiered-stores stores))
             (done)))))

(deftest ^:browser tiered-store-write-policies-test
  (async done
         (go
           (let [stores (<! (create-tiered-stores "tiered-write-test"))]
             (<! (tiered-tests/test-write-policies-async (:frontend stores) (:backend stores)))
             (<! (cleanup-tiered-stores stores))
             (done)))))

(deftest ^:browser tiered-store-read-policies-test
  (async done
         (go
           (let [stores (<! (create-tiered-stores "tiered-read-test"))]
             (<! (tiered-tests/test-read-policies-async (:frontend stores) (:backend stores)))
             (<! (cleanup-tiered-stores stores))
             (done)))))

(deftest ^:browser tiered-store-key-operations-test
  (async done
         (go
           (let [stores (<! (create-tiered-stores "tiered-keys-test"))]
             (<! (tiered-tests/test-key-operations-async (:frontend stores) (:backend stores)))
             (<! (cleanup-tiered-stores stores))
             (done)))))

(deftest ^:browser tiered-store-binary-operations-test
  (async done
         (go
           (let [stores (<! (create-tiered-stores "tiered-binary-test"))]
             (<! (tiered-tests/test-binary-operations-async (:frontend stores) (:backend stores)))
             (<! (cleanup-tiered-stores stores))
             (done)))))

(deftest ^:browser tiered-store-sync-on-connect-test
  (async done
         (go
           (let [stores (<! (create-tiered-stores "tiered-sync-test"))]
             (<! (tiered-tests/test-sync-on-connect-async (:frontend stores) (:backend stores)))
             (<! (cleanup-tiered-stores stores))
             (done)))))

(deftest ^:browser tiered-store-error-handling-test
  (tiered-tests/test-error-handling nil nil))

(deftest ^:browser lifecycle-test
  (if ^boolean userAgent.GECKO
    (is (true? true))
    (async done
           (go
             (let [db-name "lifecycle-db"]
               (<! (idb/delete-idb db-name))
               (testing "test creation & deletion of databases"
                 (when (is (false? (<! (idb/db-exists? db-name))))
                   (let [res (<! (idb/connect-to-idb db-name))]
                     (when (is (instance? js/IDBDatabase res))
                       (is (true? (<! (idb/db-exists? db-name))))
                       (.close res)
                       (is (nil? (first (<! (idb/delete-idb db-name)))))
                       (is (false? (<! (idb/db-exists? db-name))))))))
               (<! (idb/delete-idb db-name))
               (done))))))

(deftest ^:browser PEDNKeyValueStore-async-test
  (async done
         (go
           (let [db-name "pednkv-test"
                 _ (<! (idb/delete-idb db-name))
                 opts {:sync? false}
                 store (<! (idb/connect-idb-store db-name :opts opts))]
             (is (false? (<! (p/-exists? store :bar opts))))
             (is (= :not-found (<! (p/-get-in store [:bar] :not-found opts))))
             (is (= [nil 42] (<! (p/-assoc-in store [:bar] identity 42 opts))))
             (is (true? (<! (p/-exists? store :bar opts))))
             (is (= 42 (<! (p/-get-in store [:bar] :not-found opts))))
             (is (= [42 43] (<! (p/-update-in store [:bar] identity inc opts))))
             (is (= nil (<! (p/-get-meta store :bar opts))))
             (is (= [43 44] (<! (p/-update-in store [:bar] #(assoc % :foo :baz) inc opts))))
             (is (= {:foo :baz} (<! (p/-get-meta store :bar opts))))
             (is (= [44 45] (<! (p/-update-in store [:bar] (fn [_] nil) inc opts))))
             (is (= nil (<! (p/-get-meta store :bar opts))))
             (is (= 45 (<! (p/-get-in store [:bar] :not-found opts))))
             (is (= [nil {::foo 99}] (<! (p/-assoc-in store [:bar] identity {::foo 99} opts)))) ;; assoc-in overwrites
             (is (= [{::foo 99} {::foo 100}] (<! (p/-update-in store [:bar ::foo] identity inc opts))))
             (is (= [{::foo 100} {}] (<! (p/-update-in store [:bar] identity #(dissoc % ::foo) opts))))
             (is (true? (<! (p/-dissoc store :bar opts))))
             (is (false? (<! (p/-exists? store :bar opts))))
             (<! (.close (:backing store)))
             (<! (idb/delete-idb db-name))
             (done)))))

(deftest ^:browser read-miss-safe-test
  ;; IndexedDB backing is PReadMissSafe: reads/RMW skip the -blob-exists? probe
  ;; (a `.getKey` transaction). We spy on IDBObjectStore.prototype.getKey to count
  ;; probes and assert reads/update-in/bassoc do zero, while dissoc still probes
  ;; (existed? contract).
  (async done
         (go
           (let [db-name "read-miss-safe-test"
                 _ (<! (idb/delete-idb db-name))
                 opts {:sync? false}
                 store (<! (idb/connect-idb-store db-name :opts opts))
                 proto (.-prototype js/IDBObjectStore)
                 orig-get-key (.-getKey proto)
                 probes (atom 0)]
             (is (satisfies? PReadMissSafe (:backing store)) "IndexedDB backing is PReadMissSafe")
             (set! (.-getKey proto)
                   (fn [k] (this-as this (swap! probes inc) (.call orig-get-key this k))))
             (<! (k/assoc store :a {:v 1} opts))          ;; overwrite -> no probe
             (reset! probes 0)
             ;; reads + read-modify-write: ZERO -blob-exists? probes
             (is (= {:v 1} (<! (k/get store :a nil opts))) "get hit")
             (is (nil? (<! (k/get store :missing nil opts))) "get miss -> nil (not-found handled)")
             (is (= [{:v 1} {:v 2}] (<! (k/update-in store [:a :v] inc opts))) "update-in on existing")
             (is (= [nil 1] (<! (k/update-in store [:fresh] (fnil inc 0) opts))) "update-in on absent -> fresh")
             (is (= [nil {:n 9}] (<! (k/assoc-in store [:m] {:n 9} opts))) "assoc (full)")
             (is (= [{:n 9} {:n 9 :k 2}] (<! (k/assoc-in store [:m :k] 2 opts))) "nested assoc-in")
             (is (true? (<! (k/bassoc store :b #js[1 2 3] opts))) "bassoc")
             (is (= 0 @probes) "no .getKey probe on read / update-in / assoc-in / bassoc")
             ;; dissoc keeps its probe (existed?/false-for-missing contract)
             (reset! probes 0)
             (is (true?  (<! (k/dissoc store :a opts))) "dissoc present -> true")
             (is (false? (<! (k/dissoc store :gone opts))) "dissoc absent -> false")
             (is (pos? @probes) "dissoc probes for the existed? contract")
             ;; :ignore-existence? opts out of the probe (idempotent delete)
             (reset! probes 0)
             (is (true? (<! (k/dissoc store :b {:sync? false :ignore-existence? true}))) "dissoc opt-in")
             (is (= 0 @probes) "no probe with :ignore-existence?")
             (set! (.-getKey proto) orig-get-key)
             (<! (.close (:backing store)))
             (<! (idb/delete-idb db-name))
             (done)))))

(deftest ^:browser PKeyIterable-async-test
  (async done
         (go
           (let [db-name "pkeyiterable-test"
                 _ (<! (idb/delete-idb db-name))
                 opts {:sync? false}
                 store (<! (idb/connect-idb-store db-name :opts opts))]
             (is (= #{} (<! (k/keys store opts))))
             (is (= [nil 42] (<! (k/assoc-in store [:value-blob] 42 opts))))
             (is (true? (<! (k/bassoc store :bin-blob #js[255 255 255] opts))))
             (is (= #{{:key :bin-blob :type :binary} {:key :value-blob :type :edn}}
                    (set (map #(dissoc % :last-write :revision) (<! (k/keys store opts))))))
             (is (every? inst? (map :last-write (<! (k/keys store opts)))))
             (<! (.close (:backing store)))
             (<! (idb/delete-idb db-name))
             (done)))))

(deftest ^:browser multi-key-operations-test
  (async done
         (go
           (let [db-name "multi-key-test"
                 _ (<! (idb/delete-idb db-name))
                 opts {:sync? false}
                 store (<! (idb/connect-idb-store db-name :opts opts))]

             ;; Test multi-key capabilities using konserve.core API
             (is (true? (multi-key-capable? store)))

             ;; Test multi-assoc with multiple keys
             (let [result (<! (k/multi-assoc store {:key1 "value1"
                                                    :key2 "value2"
                                                    :key3 42}
                                             opts))]
               ;; Verify all operations succeeded
               (is (= {:key1 true :key2 true :key3 true} result))

               ;; Verify each value was stored correctly
               (is (= "value1" (<! (k/get store :key1 nil opts))))
               (is (= "value2" (<! (k/get store :key2 nil opts))))
               (is (= 42 (<! (k/get store :key3 nil opts)))))

             ;; Test multi-get - retrieve multiple keys at once
             (let [result (<! (k/multi-get store [:key1 :key2 :key3] opts))]
               ;; Verify all values were retrieved correctly (sparse map with all found)
               (is (= {:key1 "value1" :key2 "value2" :key3 42} result)))

             ;; Test multi-get with some missing keys (sparse map behavior)
             (let [result (<! (k/multi-get store [:key1 :missing-key :key3] opts))]
               ;; Verify only existing keys are in result
               (is (= {:key1 "value1" :key3 42} result))
               ;; Verify missing key is not in result
               (is (not (contains? result :missing-key))))

             ;; Test multi-get with all missing keys
             (let [result (<! (k/multi-get store [:missing1 :missing2] opts))]
               ;; Should return empty map
               (is (= {} result)))

             ;; Clean up
             (<! (.close (:backing store)))
             (<! (idb/delete-idb db-name))
             (done)))))

(deftest ^:browser multi-read-snapshot-test
  (async done
         (go
           (let [db-name (str "multi-read-snapshot-" (random-uuid))
                 db (<! (idb/connect-to-idb db-name))
                 opts {:sync? false}
                 bytes (vec (range (+ layout/header-size 5)))
                 original (js/Blob. #js[(js/Uint8Array. (clj->js bytes))])
                 replacement (js/Blob. #js[(js/Uint8Array. #js[99 98 97])])
                 proto (.-prototype js/IDBObjectStore)
                 original-get (.-get proto)
                 reads (atom [])]
             (try
               (<! (idb/write-blob db "changed" original))
               (<! (idb/write-blob db "deleted" original))
               (set! (.-get proto)
                     (fn [key]
                       (this-as this
                                (when (= db-name (.. this -transaction -db -name))
                                  (swap! reads conj key))
                                (.call original-get this key))))
          ;; The channel completes only after the atomic read transaction does.
          ;; Changes below therefore deterministically precede materialization.
               (let [handles (<! (idb/multi-read-blobs db ["changed" "deleted" "absent"]))
                     changed (get handles "changed")
                     deleted (get handles "deleted")]
                 (is (= #{"changed" "deleted"} (set (keys handles))))
                 (is (= ["changed" "deleted" "absent"] @reads)
                     "one physical get per requested key")
                 (<! (idb/write-blob db "changed" replacement))
                 (<! (idb/multi-delete-blobs db ["deleted"]))
            ;; The delete helper probes too; measure only reads of the handles.
                 (reset! reads [])
                 (is (= (subvec bytes 0 layout/header-size)
                        (vec (<! (layout/-read-header changed opts)))))
                 (is (= (subvec bytes layout/header-size)
                        (vec (<! (layout/-read-value changed 0 opts)))))
                 (is (= bytes
                        (<! (layout/-read-binary deleted 0
                                                 (fn [stream]
                                                   (go (vec (<! (idb/read-web-stream (assoc stream :offset 0))))))
                                                 opts)))
                     "binary reads use the snapshot even after deletion")
                 (is (empty? @reads) "materializing captured handles never rereads IndexedDB")
                 (<! (layout/-close changed opts))
                 (<! (layout/-close deleted opts)))
               (catch :default e
                 (is false (str "snapshot test failed: " e)))
               (finally
                 (set! (.-get proto) original-get)
                 (.close db)
                 (<! (idb/delete-idb db-name))
                 (done)))))))

(deftest ^:browser multi-read-snapshot-lifecycle-test
  (async done
         (go
           (let [db-name (str "multi-read-lifecycle-" (random-uuid))
                 db (<! (idb/connect-to-idb db-name))
                 opts {:sync? false}
                 bytes (vec (range (+ layout/header-size 5)))
                 original (js/Blob. #js[(js/Uint8Array. (clj->js bytes))])]
             (try
               (<! (idb/write-blob db "key" original))
               (let [handle (get (<! (idb/multi-read-blobs db ["key"])) "key")]
                 (<! (layout/-sync handle opts))
                 (let [blob (<! (idb/read-blob db "key"))
                       buffer (promise-chan)]
                   (.then (.arrayBuffer blob) #(put! buffer %) #(put! buffer %))
                   (is (= bytes (vec (js/Uint8Array. (<! buffer))))
                       "flushing an unread snapshot preserves its bytes"))
            ;; Populate buf as well: write initialization must discard both.
                 (<! (layout/-read-header handle opts))
                 (<! (layout/-write-header handle (js/Uint8Array. #js[7 8]) opts))
                 (<! (layout/-write-meta handle (js/Uint8Array. #js[9]) opts))
                 (<! (layout/-write-value handle (js/Uint8Array. #js[10]) 1 opts))
                 (is (nil? (:snapshot-blob handle)) "write initialization releases the snapshot")
                 (<! (layout/-sync handle opts))
                 (let [blob (<! (idb/read-blob db "key"))
                       buffer (promise-chan)]
                   (.then (.arrayBuffer blob) #(put! buffer %) #(put! buffer %))
                   (is (= [7 8 9 10] (vec (js/Uint8Array. (<! buffer))))
                       "writing a snapshot handle flushes new components"))
                 (<! (layout/-close handle opts))
                 (is (nil? (:snapshot-blob handle))))
               (let [handle (get (<! (idb/multi-read-blobs db ["key"])) "key")]
                 (is (instance? js/Blob (:snapshot-blob handle)))
                 (<! (layout/-close handle opts))
                 (is (nil? (:snapshot-blob handle)) "close releases an unread snapshot"))
               (catch :default e
                 (is false (str "snapshot lifecycle test failed: " e)))
               (finally
                 (.close db)
                 (<! (idb/delete-idb db-name))
                 (done)))))))

;; Test using k/create-store multimethod dispatch path (issue #134)
(deftest ^:browser multi-key-via-create-store-test
  (async done
         (go
           (let [db-name "multi-key-create-store-test"
                 _ (<! (idb/delete-idb db-name))
                 opts {:sync? false}
                 config {:backend :indexeddb
                         :id #uuid "550e8400-e29b-41d4-a716-446655440134"
                         :name db-name}
                 ;; Use k/create-store which goes through multimethod dispatch
                 store (<! (k/create-store config opts))]

             ;; This was failing in issue #134 - multi-key-capable? returned false
             (is (true? (multi-key-capable? store)))

             ;; Test multi-assoc works via multimethod-created store
             (let [result (<! (k/multi-assoc store {:key1 "value1" :key2 "value2"} opts))]
               (is (= {:key1 true :key2 true} result)))

             ;; Clean up
             (<! (.close (:backing store)))
             (<! (idb/delete-idb db-name))
             (done)))))

(deftest ^:browser release-closes-only-the-owned-connection
  (async done
         (go
           (let [config {:backend :indexeddb :name (str "release-" (random-uuid)) :id (random-uuid)}
                 opts {:sync? false}
                 first-store (<! (k/create-store config opts))
                 second-store (<! (k/connect-store config opts))
                 first-db (get-in first-store [:backing :db])
                 second-db (get-in second-store [:backing :db])]
             (try
               (is (nil? (<! (k/release-store config first-store opts))))
               (is (thrown? js/DOMException (.transaction first-db "")))
               (is (some? (.transaction second-db "")))
               (is (nil? (k/release-store config second-store {:sync? true})))
               (is (thrown? js/DOMException (.transaction second-db "")))
               (finally
                 ;; Even a broken release must not wedge test cleanup.
                 (when first-db (.close first-db))
                 (when second-db (.close second-db))
                 (<! (idb/delete-idb (:name config)))
                 (done)))))))

(deftest ^:browser append-store-async-test
  (async done
         (go
           (let [db-name "append-test"
                 _ (<! (idb/delete-idb db-name))
                 opts {:sync? false}
                 store (<! (idb/connect-idb-store db-name :opts opts))]
             (is (uuid? (second (<! (k/append store :foolog {:bar 42} opts)))))
             (is (uuid? (second (<! (k/append store :foolog {:bar 43} opts)))))
             (is (= '({:bar 42} {:bar 43}) (<! (k/log store :foolog opts))))
             (is (=  [{:bar 42} {:bar 43}] (<! (k/reduce-log store :foolog conj [] opts))))
             (let [{:keys [key type last-write]} (<! (k/get-meta store :foolog :not-found opts))]
               (is (= key :foolog))
               (is (= type :append-log))
               (is (inst? last-write)))
             (<! (.close (:backing store)))
             (<! (idb/delete-idb db-name))
             (done)))))

#!============
#! Cache tests

(deftest cache-PEDNKeyValueStore-test
  (async done
         (go
           (<! (idb/delete-idb "cache-store"))
           (let [store (<! (idb/connect-idb-store "cache-store"))]
             (<! (ct/test-cached-PEDNKeyValueStore-async store))
             (<! (.close (:backing store)))
             (<! (idb/delete-idb "cache-store"))
             (done)))))

(deftest cache-PKeyIterable-test
  (async done
         (go
           (<! (idb/delete-idb "cache-store"))
           (let [store (<! (idb/connect-idb-store "cache-store"))]
             (<! (ct/test-cached-PKeyIterable-async store))
             (<! (.close (:backing store)))
             (<! (idb/delete-idb "cache-store"))
             (done)))))

(deftest cache-PBin-test
  (async done
         (go
           (<! (idb/delete-idb "cache-store"))
           (let [store (<! (idb/connect-idb-store "cache-store"))]
             (<! (ct/test-cached-PBin-async store idb/read-web-stream))
             (<! (.close (:backing store)))
             (<! (idb/delete-idb "cache-store"))
             (done)))))

#!============
#! GC tests

(deftest async-gc-test
  (async done
         (go
           (<! (idb/delete-idb "gc-store"))
           (let [store (<! (idb/connect-idb-store "gc-store"))]
             (<! (gct/test-gc-async store))
             (<! (.close (:backing store)))
             (<! (idb/delete-idb "gc-store"))
             (done)))))

#!==================
#! Serializers tests

(deftest fressian-serializer-test
  (async done
         (go
           (<! (st/test-fressian-serializers-async "serializers-test"
                                                   idb/connect-idb-store
                                                   idb/delete-idb
                                                   idb/read-web-stream))
           (done))))

#!==================
#! Encryptor tests

(deftest encryptor-async-test
  (async done
         (go
           (<! (et/async-encryptor-test "encryptor-test"
                                        idb/connect-idb-store
                                        idb/delete-idb))
           (done))))

(deftest aes-gcm-async-test
  (async done
         (go
           (<! (et/async-aes-gcm-test "aes-gcm-test"
                                      idb/connect-idb-store
                                      idb/delete-idb))
           (done))))
(deftest ^:browser reconnect-existing-store-opens-its-handle-test
  ;; Connect no longer writes for an existing store — it must still OPEN it.
  ;; Before PBackingOpen, the second connect below skipped -create-store (which
  ;; is where IndexedDB opens its database) and the first access failed with
  ;; "Cannot read properties of null (reading 'transaction')".
  (if ^boolean userAgent.GECKO
    (is (true? true))
    (async done
           (go
             (let [db-name "reconnect-existing-db"]
               (<! (idb/delete-idb db-name))
               (let [first-store (<! (idb/connect-idb-store db-name))]
                 (is (not (instance? js/Error first-store)))
                 (<! (konserve.core/assoc first-store :answer 42 {:sync? false}))
                 (is (true? (<! (idb/db-exists? db-name))) "precondition: the store exists now")
                 (testing "a second connect to the EXISTING store can read through it"
                   (let [again (<! (idb/connect-idb-store db-name))]
                     (is (not (instance? js/Error again))
                         (str "reconnect failed: " again))
                     (when-not (instance? js/Error again)
                       (is (= 42 (<! (konserve.core/get again :answer nil {:sync? false})))
                           "the handle is open: the value written before is readable")
                       ;; deleteDatabase blocks while any connection is open.
                       (some-> again :backing .-db .close))))
                 (some-> first-store :backing .-db .close))
               (<! (idb/delete-idb db-name))
               (done))))))

#!=====================
#! Conditional writes

(defn- mismatch? [v] (= :konserve/revision-mismatch (:type (ex-data v))))

(defn- landed?
  "Did a write succeed with `new-val` as the stored value? `[old new]` is the
   result shape of assoc and update-in; an error of any kind is not a success."
  [r new-val]
  (and (vector? r) (= new-val (second r))))

(defn- outcome [r new-val]
  (cond (mismatch? r) :rejected
        (landed? r new-val) :landed
        :else r))

(defn- with-timeout [ch ms]
  (go (let [[v port] (alts! [ch (timeout ms)])]
        (if (= port ch) v ::timeout))))

(defn- raw-keys
  "Every key in the object store, konserve's bookkeeping included."
  [store]
  (let [out (promise-chan)
        req (.getAllKeys (.objectStore (.transaction (get-in store [:backing :db]) #js[""]) ""))]
    (set! (.-onsuccess req) #(put! out (set (array-seq (.-result req)))))
    (set! (.-onerror req) #(put! out #{::error}))
    out))

(defn- fence-record? [store k]
  (go (contains? (<! (raw-keys store)) (str (defaults/key->store-key k) ".cas"))))

(defn- legacy-put!
  "Put `blob` at `k` the way konserve did before conditional writes: one put,
   fence record untouched."
  [store k blob]
  (let [out (promise-chan)
        tx (.transaction (get-in store [:backing :db]) #js[""] "readwrite")]
    (.put (.objectStore tx "") blob (defaults/key->store-key k))
    (set! (.-oncomplete tx) #(put! out true))
    (set! (.-onabort tx) #(put! out false))
    out))

(defn- stored-blob [store k]
  (idb/read-blob (get-in store [:backing :db]) (defaults/key->store-key k)))

(defn- fresh-handles
  "Two connections to one fresh database: what two tabs of an origin hold."
  [db-name]
  (go
    (<! (idb/delete-idb db-name))
    [(<! (idb/connect-idb-store db-name)) (<! (idb/connect-idb-store db-name))]))

(defn- close-handles [db-name & stores]
  (go
    (doseq [s stores]
      (when-let [backing (:backing s)] (<! (.close backing))))
    (<! (idb/delete-idb db-name))))

;; The two halves of one fenced write on a store's backing, split at the seam
;; between its two transactions — the fenced read and the conditional put.
;; konserve's own revision check is not involved: these isolate what IndexedDB
;; itself guarantees across that window. The put writes back the bytes the read
;; saw, so a write that should have been rejected shows up as another writer's
;; work being undone.

(defn- fenced-read [store k]
  (go
    (let [backing (:backing store)
          store-key (defaults/key->store-key k)
          env {:sync? false :expected-revision "some-revision" :fence-cell (atom nil) :key-vec [k]}
          blob (<! (layout/-create-blob backing store-key env))]
      (<! (layout/-read-header blob env))
      {:env env :buf (.-buf blob) :observed @(:fence-cell env)})))

(defn- fenced-put [store k {:keys [env buf]}]
  (layout/-sync (idb/->BackingBlob (get-in store [:backing :db]) (defaults/key->store-key k) buf nil nil nil nil)
                env))

(defn- fenced-write-across [store k interleave]
  (go
    (let [op (<! (fenced-read store k))]
      (<! (interleave))
      {:observed (:observed op) :result (<! (fenced-put store k op))})))

(deftest ^:browser conditional-write-compliance-test
  (async done
         (go
           (let [db-name "cas-compliance-test"
                 _ (<! (idb/delete-idb db-name))
                 store (<! (idb/connect-idb-store db-name))]
             (is (= :machine (k/conditional-write-domain store)))
             (<! (async-conditional-write-compliance-test store))
             (<! (close-handles db-name store))
             (done)))))

(deftest ^:browser conditional-write-domain-test
  (async done
         (go
           (<! (idb/delete-idb "cas-domain-test"))
           (let [in-place (<! (idb/connect-idb-store "cas-domain-test"))
                 staged (<! (idb/connect-idb-store "cas-domain-test" :config {:in-place? false}))]
             (is (= :machine (k/conditional-write-domain in-place)))
             (is (nil? (k/conditional-write-domain staged))
                 "a staged write would compare against the staging key, so no claim")
             (<! (close-handles "cas-domain-test" in-place staged))
             (done)))))

(deftest ^:browser sync-blob-required-test
  ;; `-sync` is the backend's only persistence point. Without `:sync-blob?` a
  ;; conditional write used to report success, and a revision, for nothing.
  (async done
         (go
           (let [db-name "cas-sync-blob-test"
                 _ (<! (idb/delete-idb db-name))
                 refused (<! (idb/connect-idb-store db-name :config {:sync-blob? false}))]
             (is (= :store-configuration-error (:type (ex-data refused))) (pr-str refused))
             (is (= :sync-blob? (:config-key (ex-data refused))))
             ;; nil is as falsy as false: an explicit `nil` must not slip past.
             (let [refused-nil (<! (idb/connect-idb-store db-name :config {:sync-blob? nil}))]
               (is (= :store-configuration-error (:type (ex-data refused-nil))) (pr-str refused-nil))
               (is (= :sync-blob? (:config-key (ex-data refused-nil)))))
             (doseq [flag [false nil]]
               (let [via-create (<! (k/create-store {:backend :indexeddb :name db-name :id (random-uuid)
                                                     :config {:sync-blob? flag}}
                                                    {:sync? false}))]
                 (is (= :store-configuration-error (:type (ex-data via-create))) (pr-str flag via-create))))
             (is (false? (<! (idb/db-exists? db-name))) "a refused connect creates no database")
             (testing "with the flag, a create and a replace are committed when they report success"
               (let [store (<! (idb/connect-idb-store db-name))
                     created (<! (k/assoc store :k {:v 1} {:expected-revision k/absent :with-revision? true}))
                     replaced (<! (k/assoc store :k {:v 2} {:expected-revision (second created)
                                                            :with-revision? true}))
                     fresh (<! (idb/connect-idb-store db-name))]
                 (is (landed? (first created) {:v 1}) (pr-str created))
                 (is (landed? (first replaced) {:v 2}) (pr-str replaced))
                 (is (= [{:v 2} (second replaced)] (<! (k/get fresh :k nil {:with-revision? true})))
                     "a separate connection reads the committed value and its revision")
                 (<! (close-handles db-name store fresh))))
             (done)))))

(deftest ^:browser conditional-write-two-handles-test
  (async done
         (go
           (let [db-name "cas-two-handles-test"
                 [a b] (<! (fresh-handles db-name))]
             (<! (k/assoc a :head {:v 0}))
             (testing "two tabs fencing on one revision: exactly one wins"
               (let [r0 (<! (k/revision a :head))
                     _ (is (= r0 (<! (k/revision b :head))) "both tabs read the same revision")
                     ;; Both started before either is awaited.
                     wa (k/assoc a :head {:v :a} {:expected-revision r0})
                     wb (k/assoc b :head {:v :b} {:expected-revision r0})
                     ra (<! wa)
                     rb (<! wb)]
                 (is (= #{:rejected :landed} (set [(outcome ra {:v :a}) (outcome rb {:v :b})]))
                     (pr-str [ra rb]))
                 (is (= (if (mismatch? ra) {:v :b} {:v :a})
                        (<! (k/get a :head)) (<! (k/get b :head)))
                     "the stored value is the winner's, seen alike from both tabs")))
             (testing "two tabs creating one key: exactly one create lands"
               (let [wa (k/assoc a :fresh {:by :a} {:expected-revision k/absent})
                     wb (k/assoc b :fresh {:by :b} {:expected-revision k/absent})
                     ra (<! wa)
                     rb (<! wb)]
                 (is (= #{:rejected :landed} (set [(outcome ra {:by :a}) (outcome rb {:by :b})]))
                     (pr-str [ra rb]))
                 (is (= (if (mismatch? ra) {:by :b} {:by :a}) (<! (k/get b :fresh))))))
             (testing "two fenced updates on ONE handle: exactly one wins"
               (<! (k/assoc a :one {:n 0}))
               (let [r0 (<! (k/revision a :one))
                     u1 (k/update-in a [:one :n] inc {:expected-revision r0})
                     u2 (k/update-in a [:one :n] #(+ % 10) {:expected-revision r0})
                     x1 (<! u1)
                     x2 (<! u2)]
                 (is (= #{:rejected :landed} (set [(outcome x1 {:n 1}) (outcome x2 {:n 10})]))
                     (pr-str [x1 x2]))
                 (is (= (if (mismatch? x1) {:n 10} {:n 1}) (<! (k/get b :one))))))
             (testing "no increment is lost when two tabs race fenced read-modify-writes"
               (<! (k/assoc a :counter 0))
               (let [per-handle 12
                     conflicts (atom 0)
                     increment! (fn [store]
                                  (go (loop []
                                        (let [[v rev] (<! (k/get store :counter nil {:with-revision? true}))
                                              res (<! (k/assoc store :counter (inc v) {:expected-revision rev}))]
                                          (if (mismatch? res)
                                            (do (swap! conflicts inc) (recur))
                                            res)))))
                     runs (doall (for [s [a b] _ (range per-handle)] (increment! s)))]
                 (doseq [r runs] (is (vector? (<! r)) "every increment eventually lands"))
                 (is (= (* 2 per-handle) (<! (k/get a :counter)))
                     (str "every increment counted; conflicts retried: " @conflicts))))
             (<! (close-handles db-name a b))
             (done)))))

(deftest ^:browser conditional-write-missing-and-recreated-key-test
  (async done
         (go
           (let [db-name "cas-recreate-test"
                 [a b] (<! (fresh-handles db-name))]
             (testing "a missing key"
               (is (= k/absent (<! (k/revision a :k))))
               (is (mismatch? (<! (k/assoc a :k {:v :no} {:expected-revision "never-issued"}))))
               (is (false? (<! (k/exists? a :k))) "a rejected write leaves the key missing")
               (is (false? (<! (fence-record? a :k))) "and leaves no bookkeeping behind")
               (is (landed? (<! (k/assoc a :k {:v 1} {:expected-revision k/absent})) {:v 1}))
               (is (true? (<! (fence-record? a :k))) "a conditional write makes the key fenceable"))
             (testing "deleted and re-created by an unconditional write"
               (let [r0 (<! (k/revision a :k))]
                 (is (true? (<! (k/dissoc b :k))))
                 (is (false? (<! (fence-record? a :k))) "the fence record goes with the value")
                 (<! (k/assoc b :k {:v :recreated}))
                 (is (mismatch? (<! (k/assoc a :k {:v :stale} {:expected-revision r0}))))
                 (is (= {:v :recreated} (<! (k/get a :k))))))
             (testing "deleted and re-created by a conditional create"
               (let [r0 (<! (k/revision a :k))]
                 (is (true? (<! (k/dissoc b :k))))
                 (is (landed? (<! (k/assoc b :k {:v :created} {:expected-revision k/absent})) {:v :created}))
                 (is (not= r0 (<! (k/revision a :k))) "a re-created key never reuses a revision")
                 (is (mismatch? (<! (k/assoc a :k {:v :stale} {:expected-revision r0}))))
                 (is (= {:v :created} (<! (k/get a :k))))))
             (<! (close-handles db-name a b))
             (done)))))

(deftest ^:browser conditional-write-window-test
  ;; The seam konserve's revision check cannot close: between the fenced read
  ;; and the conditional put. Every writer of this backing must move the token.
  (async done
         (go
           (let [db-name "cas-window-test"
                 [a b] (<! (fresh-handles db-name))
                 noop #(go nil)
                 value-is (fn [v] #(go (= v (<! (k/get a :k ::absent)))))]
             (<! (k/assoc a :k {:v 0}))
             (is (false? (<! (fence-record? a :k))) "unconditional writes leave unfenced keys alone")
             (let [{:keys [observed result]} (<! (fenced-write-across a :k noop))]
               (is (string? observed) "the fenced read mints a token for a key that has none")
               (is (nil? result) "nothing in between: the write lands")
               (is (= {:v 0} (<! (k/get a :k)))))
             (<! (k/assoc b :src {:v :copied}))
             (doseq [[label interleave stands?]
                     [["an unconditional write" #(k/assoc b :k {:v :b}) (value-is {:v :b})]
                      ["a fenced write" #(go (<! (k/assoc b :k {:v :fenced}
                                                          {:expected-revision (<! (k/revision b :k))})))
                       (value-is {:v :fenced})]
                      ["a competing create-if-absent after a delete"
                       #(go (<! (k/dissoc b :k)) (<! (k/assoc b :k {:v :created} {:expected-revision k/absent})))
                       (value-is {:v :created})]
                      ["a multi-key write" #(k/multi-assoc b {:k {:v :multi} :other 1}) (value-is {:v :multi})]
                      ["an update-in" #(k/update-in b [:k :v] (constantly :updated)) (value-is {:v :updated})]
                      ["a bassoc" #(k/bassoc b :k (js/Uint8Array. #js [7 8 9]))
                       #(go (= [7 8 9] (vec (js/Array.from (<! (k/bget a :k idb/read-web-stream {:sync? false}))))))]
                      ["a backing copy onto the key"
                       #(layout/-copy (:backing b) (defaults/key->store-key :src) (defaults/key->store-key :k)
                                      {:sync? false})
                       (value-is {:v :copied})]
                      ["a delete" #(k/dissoc b :k) (value-is ::absent)]
                      ["a multi-key delete" #(k/multi-dissoc b [:k :other]) (value-is ::absent)]
                      ["a delete and re-create" #(go (<! (k/dissoc b :k)) (<! (k/assoc b :k {:v :again})))
                       (value-is {:v :again})]]]
               (testing label
                 (<! (k/assoc a :k {:v :before}))
                 (let [{:keys [result]} (<! (fenced-write-across a :k interleave))]
                   (is (mismatch? result) (pr-str result))
                   (is (true? (<! (stands?))) "the interleaved writer's work stands"))))
             (testing "two overlapping operations on one handle keep their own observations"
               (<! (k/assoc a :k {:v :before}))
               (let [op1 (<! (fenced-read a :k))
                     op2 (<! (fenced-read a :k))]
                 (is (= (:observed op1) (:observed op2)) "both read the same token")
                 (is (nil? (<! (fenced-put a :k op1))) "the first lands")
                 (is (= (:observed op2) @(:fence-cell (:env op2)))
                     "the first write left the second's observation alone")
                 (is (mismatch? (<! (fenced-put a :k op2))) "the second is rejected")))
             (<! (close-handles db-name a b))
             (done)))))

(deftest ^:browser conditional-delete-window-test
  ;; The same seam for a delete: between konserve's read of the revision and
  ;; the transaction that deletes, another tab writes.
  (async done
         (go
           (let [db-name "conditional-delete-window-test"
                 [a b] (<! (fresh-handles db-name))
                 delete-across
                 (fn [interleave]
                   (go (let [{:keys [env]} (<! (fenced-read a :k))]
                         (<! (interleave))
                         (<! (layout/-delete-blob-if-unchanged (:backing a) (defaults/key->store-key :k) env)))))]
             (<! (k/assoc a :k 1))
             (is (nil? (<! (delete-across #(go nil)))) "nothing in between: the key goes")
             (is (= ::absent (<! (k/get a :k ::absent))))
             (is (= #{} (<! (raw-keys a))) "and its fence record with it")
             (doseq [[label interleave]
                     [["a write" #(k/assoc b :k 2)]
                      ["a delete and re-create" #(go (<! (k/dissoc b :k)) (<! (k/assoc b :k 2)))]]]
               (testing label
                 (<! (k/assoc a :k 1))
                 (let [e (<! (delete-across interleave))]
                   (is (mismatch? e))
                   (is (not= k/absent (:actual (ex-data e)))))
                 (is (= 2 (<! (k/get a :k))) "the other tab's value stands")))
             (testing "a delete: the rejection says that the key is gone"
               (let [e (<! (delete-across #(k/dissoc b :k)))]
                 (is (mismatch? e))
                 (is (= k/absent (:actual (ex-data e)))))
               (<! (k/assoc a :k 2)))
             (testing "a sweep leaves no fence records behind"
               (doseq [i (range 5)] (<! (k/assoc a i i)))
               (<! (timeout 10))
               (is (= #{:k 0 1 2 3 4} (<! (gc/sweep! a #{} (utils/now)))))
               (is (= #{} (<! (raw-keys a)))))
             (<! (close-handles db-name a b))
             (done)))))

(deftest ^:browser conditional-write-legacy-writer-gap-test
  ;; KNOWN GAP, pinned so it is not mistaken for coverage. A tab running a
  ;; konserve from before conditional writes puts the value and leaves the
  ;; fence record alone, so a fenced write inside the window does not see it
  ;; and overwrites it. Rollouts must not leave such writers on the database.
  (async done
         (go
           (let [db-name "cas-legacy-gap-test"
                 [a b] (<! (fresh-handles db-name))]
             (<! (k/assoc b :legacy-src {:v :legacy}))
             (let [legacy-blob (<! (stored-blob b :legacy-src))]
               (<! (k/assoc a :k {:v :before}))
               (let [{:keys [result]} (<! (fenced-write-across a :k #(legacy-put! b :k legacy-blob)))]
                 (is (nil? result) "the fenced write does not see the legacy write")
                 (is (= {:v :before} (<! (k/get a :k))) "and the legacy write is lost")))
             (<! (close-handles db-name a b))
             (done)))))

(deftest ^:browser conditional-update-late-conflict-test
  ;; A conflict IndexedDB finds in the final transaction, after konserve's own
  ;; check passed: `up-fn` has run, the write is refused, nothing is stored and
  ;; no hook fires. The documented contract for optimistic backings.
  (async done
         (go
           (let [db-name "cas-late-conflict-test"
                 [a b] (<! (fresh-handles db-name))
                 store-key (defaults/key->store-key :k)]
             (<! (k/assoc b :k {:v :winner}))
             (let [winner-blob (<! (stored-blob b :k))
                   _ (<! (k/assoc a :k {:v 0}))
                   r0 (<! (k/revision a :k))
                   ran (atom 0)
                   hooks (atom [])]
               (k/add-write-hook! a ::probe #(swap! hooks conj %))
               (let [res (<! (k/update-in a [:k]
                                          (fn [v]
                                            (swap! ran inc)
                                            ;; Another tab writes NOW. Its readwrite transaction is
                                            ;; created before this update's conditional put, so
                                            ;; IndexedDB commits it first: deterministic.
                                            (idb/write-blob (get-in b [:backing :db]) store-key winner-blob)
                                            (assoc v :v :lost))
                                          {:expected-revision r0}))]
                 (is (mismatch? res) (pr-str res))
                 (is (= 1 @ran) "up-fn ran: the conflict was found after it")
                 (is (= {:v :winner} (<! (k/get a :k))) "the other tab's value stands")
                 (is (empty? @hooks) "no hook announces a rejected write"))
               (testing "a revision already stale at the read never runs up-fn"
                 (reset! ran 0)
                 (is (mismatch? (<! (k/update-in a [:k] (fn [v] (swap! ran inc) v) {:expected-revision r0}))))
                 (is (zero? @ran)))
               (testing "a landing update does fire the hook"
                 (is (landed? (<! (k/update-in a [:k :v] (constantly :ok)
                                               {:expected-revision (<! (k/revision a :k))}))
                              {:v :ok}))
                 (is (= 1 (count @hooks)))))
             (<! (close-handles db-name a b))
             (done)))))

(deftest ^:browser conditional-write-key-vanishes-after-probe-test
  ;; The existence probe sees the key; another tab deletes it before the
  ;; fenced read. That is a key that is now absent, not a backing fault.
  (async done
         (go
           (let [db-name "cas-vanish-test"
                 [a b] (<! (fresh-handles db-name))
                 store-key (defaults/key->store-key :k)
                 proto (.-prototype js/IDBObjectStore)
                 orig-get-key (.-getKey proto)
                 arm! (fn []
                        (let [armed (atom true)]
                          (set! (.-getKey proto)
                                (fn [key]
                                  (this-as this
                                           (let [req (.call orig-get-key this key)]
                                             (when (and @armed (= key store-key))
                                               (reset! armed false)
                                               ;; Created after the probe's transaction, so it
                                               ;; commits after the probe and before the read.
                                               (layout/-delete-blob (:backing b) store-key {:sync? false}))
                                             req))))))
                 disarm! #(set! (.-getKey proto) orig-get-key)]
             (<! (k/assoc a :k {:v 1}))
             (let [r0 (<! (k/revision a :k))]
               (arm!)
               (let [res (<! (k/assoc a :k {:v :stale} {:expected-revision r0}))]
                 (disarm!)
                 (is (mismatch? res) (pr-str res))
                 (is (false? (<! (k/exists? a :k))))))
             (testing "a create-if-absent that probed the key present creates it"
               (<! (k/assoc a :k {:v 1}))
               (arm!)
               (let [res (<! (k/assoc a :k {:v :created} {:expected-revision k/absent}))]
                 (disarm!)
                 (is (landed? res {:v :created}) (pr-str res))
                 (is (= {:v :created} (<! (k/get a :k))))))
             (<! (close-handles db-name a b))
             (done)))))

(deftest ^:browser multi-write-abort-test
  ;; A batch whose transaction aborts with no request error — what a commit-
  ;; time failure such as a quota looks like — must report, not hang.
  (async done
         (go
           (let [db-name "multi-abort-test"
                 _ (<! (idb/delete-idb db-name))
                 store (<! (idb/connect-idb-store db-name))
                 proto (.-prototype js/IDBObjectStore)
                 boom-fence (str (defaults/key->store-key :boom) ".cas")
                 abort-after-success! (fn [method]
                                        (let [orig (aget proto method)]
                                          (aset proto method
                                                (fn [& args]
                                                  (this-as this
                                                           (let [req (.apply orig this (to-array args))]
                                                             (when (= boom-fence (last args))
                                                               (.addEventListener req "success"
                                                                                  #(.abort (.-transaction this))))
                                                             req))))
                                          #(aset proto method orig)))]
             (testing "multi-assoc"
               ;; Ordered pairs: :boom's fence lookup is the batch's last request,
               ;; so when it succeeds no request is left to report an error.
               (let [restore! (abort-after-success! "get")
                     res (<! (with-timeout (k/multi-assoc store [[:x 1] [:boom 2]]) 5000))]
                 (restore!)
                 (is (not= ::timeout res) "an aborted batch reports, it does not hang")
                 (is (instance? js/Error res) (pr-str res))
                 (is (nil? (<! (k/get store :x))) "and stores none of it")))
             (testing "multi-dissoc"
               (<! (k/multi-assoc store [[:x 1] [:boom 2]]))
               (let [restore! (abort-after-success! "delete")
                     res (<! (with-timeout (k/multi-dissoc store [:x :boom]) 5000))]
                 (restore!)
                 (is (not= ::timeout res) "an aborted batch reports, it does not hang")
                 (is (instance? js/Error res) (pr-str res))
                 (is (= 1 (<! (k/get store :x))) "and deletes none of it")))
             (<! (close-handles db-name store))
             (done)))))

(deftest ^:browser conditional-write-pre-existing-key-test
  ;; Stores written before this backing fenced have no fence records, and the
  ;; oldest have no revision in their metadata. Neither needs a migration.
  (async done
         (go
           (let [db-name "cas-pre-existing-test"
                 [a b] (<! (fresh-handles db-name))]
             (testing "a key with a revision but no fence record"
               (<! (k/assoc a :old {:v 1}))
               (is (false? (<! (fence-record? a :old))))
               (let [r0 (<! (k/revision a :old))]
                 (is (string? r0))
                 (<! (k/assoc b :old {:v 2}))
                 (is (mismatch? (<! (k/assoc a :old {:v :stale} {:expected-revision r0})))
                     "fenced from the first conditional write")
                 (is (landed? (<! (k/assoc a :old {:v 3} {:expected-revision (<! (k/revision a :old))}))
                              {:v 3}))
                 (is (= {:v 3} (<! (k/get b :old))))))
             (testing "a key whose metadata predates revisions"
               (<! (p/-assoc-in a [:ancient] (fn [_] {:key :ancient :type :edn :last-write (js/Date.)})
                                {:v 1} {:sync? false}))
               (is (= :konserve/revision-unavailable (:type (ex-data (<! (k/revision a :ancient)))))
                   "no token to hand out")
               ;; create-if-absent is decided by existence, so the key's missing
               ;; revision does not matter: it exists, and that is a mismatch
               (is (mismatch? (<! (k/assoc a :ancient {:v :no} {:expected-revision k/absent}))))
               (is (= :konserve/revision-unavailable
                      (:type (ex-data (<! (k/assoc a :ancient {:v :no} {:expected-revision "not-a-stored-token"})))))
                   "a token cannot be compared with a revision that is not there")
               (is (= {:v 1} (<! (k/get a :ancient))) "a refused write writes nothing")
               (<! (k/assoc b :ancient {:v 2}))
               (let [r (<! (k/revision a :ancient))]
                 (is (string? r) "one unconditional write mints a revision")
                 (is (landed? (<! (k/assoc a :ancient {:v 3} {:expected-revision r})) {:v 3}))))
             (<! (close-handles db-name a b))
             (done)))))

(deftest ^:browser tiered-conditional-write-test
  (async done
         (go
           (let [db-name "cas-tiered-test"
                 _ (<! (idb/delete-idb db-name))
                 backend (<! (idb/connect-idb-store db-name))
                 through (<! (tiered/connect-tiered-store (<! (memory/new-mem-store (atom {}))) backend
                                                          :write-policy :write-through))
                 behind (<! (tiered/connect-tiered-store (<! (memory/new-mem-store (atom {}))) backend
                                                         :write-policy :write-behind))]
             (is (= :machine (k/conditional-write-domain through))
                 "write-through reports the IndexedDB backend's domain")
             (is (nil? (k/conditional-write-domain behind))
                 "write-behind cannot report a rejection, so it claims nothing")
             (<! (async-conditional-write-compliance-test through))
             (<! (close-handles db-name backend))
             (done)))))

(deftest binary-payload-offset
  (async done
         (go
           (let [name (str "binary-" (random-uuid))
                 store (<! (idb/connect-idb-store name))]
             (try
               (doseq [size [0 7 262145]]
                 (let [data (js/Uint8Array. size)]
                   (.fill data 71)
                   (<! (k/bassoc store :payload data))
                   (doseq [read! [(binary/to-bytes) idb/read-web-stream]]
                     (let [payload (<! (k/bget store :payload read!))]
                       (is (= size (.-length payload)))
                       (is (.every payload #(= 71 %)))))))
               (let [stream #(js/ReadableStream.
                              #js {:start (fn [controller]
                                            (.enqueue controller (js/Uint8Array. #js [1 2]))
                                            (.enqueue controller (js/Uint8Array. #js [3 4 5]))
                                            (.close controller))})
                     read! (binary/to-bytes)]
                 (is (= [4 5] (vec (js/Array.from (<! (read! {:input-stream (stream) :offset 3}))))))
                 (is (= :konserve/truncated-prefix
                        (:type (ex-data (<! (read! {:input-stream (stream) :offset 6})))))))
               (catch :default e (is false (str e)))
               (finally
                 (<! (.close (:backing store)))
                 (<! (idb/delete-idb name))
                 (done)))))))
