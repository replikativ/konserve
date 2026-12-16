(ns konserve.indexeddb-test
  (:require [clojure.core.async :refer [go <! put! take! promise-chan]]
            [cljs.test :refer-macros [deftest is testing async]]
            [konserve.cache :as kc]
            [konserve.compliance-test :refer [async-conditional-write-compliance-test]]
            [konserve.core :as k]
            [konserve.impl.defaults :as defaults]
            [konserve.tiered :as tiered]
            [konserve.utils :refer [multi-key-capable?]]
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

(defn- fresh-handles
  "Two connections to one fresh database: what two tabs of an origin hold."
  [db-name]
  (go
    (<! (idb/delete-idb db-name))
    [(<! (idb/connect-idb-store db-name)) (<! (idb/connect-idb-store db-name))]))

(defn- close-handles [db-name & stores]
  (go
    (doseq [s stores] (<! (.close (:backing s))))
    (<! (idb/delete-idb db-name))))

(defn- fenced-write-across
  "One fenced write on `store`'s backing, split at the seam between its two
   transactions — the fenced read and the conditional put — with `interleave`
   run in between. konserve's own revision check is not involved: this isolates
   what IndexedDB itself guarantees across that window.

   The write puts back the bytes the read saw, so a write that should have been
   rejected shows up as the interleaved writer's work being undone."
  [store k interleave]
  (go
    (let [backing (:backing store)
          store-key (defaults/key->store-key k)
          env {:sync? false :expected-revision "some-revision" :fence-cell (atom nil) :key-vec [k]}
          read-blob (<! (layout/-create-blob backing store-key env))
          _ (<! (layout/-read-header read-blob env))
          observed @(:fence-cell env)]
      (<! (interleave))
      {:observed observed
       :result (<! (layout/-sync (idb/->BackingBlob (:db backing) store-key (.-buf read-blob) nil nil nil nil)
                                 env))})))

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
                 (is (= 1 (count (filter mismatch? [ra rb]))) (pr-str [ra rb]))
                 (is (= 1 (count (remove mismatch? [ra rb]))))
                 (is (= (if (mismatch? ra) {:v :b} {:v :a})
                        (<! (k/get a :head)) (<! (k/get b :head)))
                     "the stored value is the winner's, seen alike from both tabs")))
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
                 (doseq [r runs] (is (not (instance? js/Error (<! r))) "every increment eventually lands"))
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
               (is (not (mismatch? (<! (k/assoc a :k {:v 1} {:expected-revision k/absent})))))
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
                 (is (not (mismatch? (<! (k/assoc b :k {:v :created} {:expected-revision k/absent})))))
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
                 noop #(go nil)]
             (<! (k/assoc a :k {:v 0}))
             (is (false? (<! (fence-record? a :k))) "unconditional writes leave unfenced keys alone")
             (let [{:keys [observed result]} (<! (fenced-write-across a :k noop))]
               (is (string? observed) "the fenced read mints a token for a key that has none")
               (is (nil? result) "nothing in between: the write lands")
               (is (= {:v 0} (<! (k/get a :k)))))
             (doseq [[label interleave expected]
                     [["an unconditional write" #(k/assoc b :k {:v :b}) {:v :b}]
                      ["a fenced write" #(go (<! (k/assoc b :k {:v :fenced}
                                                          {:expected-revision (<! (k/revision b :k))})))
                       {:v :fenced}]
                      ["a multi-key write" #(k/multi-assoc b {:k {:v :multi} :other 1}) {:v :multi}]
                      ["an update-in" #(k/update-in b [:k :v] (constantly :updated)) {:v :updated}]
                      ["a delete" #(k/dissoc b :k) ::absent]
                      ["a multi-key delete" #(k/multi-dissoc b [:k :other]) ::absent]
                      ["a delete and re-create" #(go (<! (k/dissoc b :k)) (<! (k/assoc b :k {:v :again})))
                       {:v :again}]]]
               (testing label
                 (<! (k/assoc a :k {:v :before}))
                 (let [{:keys [result]} (<! (fenced-write-across a :k interleave))]
                   (is (mismatch? result) (pr-str result))
                   (is (= expected (<! (k/get a :k ::absent)))
                       "the interleaved writer's work stands"))))
             (<! (close-handles db-name a b))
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
                 (is (not (mismatch? (<! (k/assoc a :old {:v 3}
                                                  {:expected-revision (<! (k/revision a :old))})))))
                 (is (= {:v 3} (<! (k/get b :old))))))
             (testing "a key whose metadata predates revisions"
               (<! (p/-assoc-in a [:ancient] (fn [_] {:key :ancient :type :edn :last-write (js/Date.)})
                                {:v 1} {:sync? false}))
               (is (= :konserve/revision-unavailable (:type (ex-data (<! (k/revision a :ancient)))))
                   "no token to hand out")
               (is (= :konserve/revision-unavailable
                      (:type (ex-data (<! (k/assoc a :ancient {:v :no} {:expected-revision k/absent}))))))
               (is (= {:v 1} (<! (k/get a :ancient))) "a refused write writes nothing")
               (<! (k/assoc b :ancient {:v 2}))
               (let [r (<! (k/revision a :ancient))]
                 (is (string? r) "one unconditional write mints a revision")
                 (is (not (mismatch? (<! (k/assoc a :ancient {:v 3} {:expected-revision r})))))))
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
