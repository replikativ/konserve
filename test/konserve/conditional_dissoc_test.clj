(ns konserve.conditional-dissoc-test
  "`k/dissoc` with `:expected-revision`, beyond the contract in
   `konserve.compliance-test`: the lock of the file store, backings that fence
   themselves, tiers, and what a sweep deletes and leaves behind."
  (:require [clojure.core.async :refer [<!!]]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [konserve.compliance-test :refer [conditional-write-compliance-test]]
            [konserve.core :as k]
            [konserve.filestore :refer [connect-fs-store delete-store]]
            [konserve.gc :as gc]
            [konserve.impl.defaults :as defaults]
            [konserve.impl.storage-layout :as layout]
            [konserve.memory :refer [new-mem-store]]
            [konserve.protocols :as p]
            [konserve.self-fenced-backing :as sfb]
            [konserve.tests.gc :as gct]
            [konserve.tiered :as tiered]
            [konserve.utils :as utils]))

(def ^:private opts {:sync? true})

(defn- with-fs-store [f]
  (let [dir (str (System/getProperty "java.io.tmpdir") "/konserve-dissoc-" (random-uuid))]
    (try (f dir (connect-fs-store dir :opts opts))
         (finally (delete-store dir)))))

(defn- sidecars [dir]
  (count (filter #(str/ends-with? (.getName ^java.io.File %) ".cas") (file-seq (io/file dir)))))

(defn- outcome [f]
  (try (f) (catch Exception e (:type (ex-data e)))))

(deftest a-sweep-keeps-what-was-rewritten
  (testing "memory" (<!! (gct/test-sweep-keeps-rewritten-keys (new-mem-store (atom {}) opts))))
  (testing "file store" (with-fs-store (fn [_ store] (<!! (gct/test-sweep-keeps-rewritten-keys store)))))
  (testing "a backing that fences itself"
    (<!! (gct/test-sweep-keeps-rewritten-keys (sfb/connect))))
  (testing "tiered, decided by the backend"
    (<!! (gct/test-sweep-keeps-rewritten-keys
          (tiered/connect-tiered-store (new-mem-store (atom {}) opts) (new-mem-store (atom {}) opts)
                                       :write-policy :write-through :read-policy :frontend-first
                                       :opts opts)))))

(deftest a-sweep-leaves-no-sidecars-behind
  (with-fs-store
    (fn [dir store]
      (doseq [i (range 20)] (k/assoc store i i opts))
      (k/get store :pointer nil (assoc opts :with-revision? true))
      (Thread/sleep 5)
      (is (= 20 (count (gc/sweep! store #{} (utils/now) 1000 opts))))
      (is (<= (sidecars dir) 1) "at most that of the pointer")
      (testing "while a conditional delete by a caller fences like a write"
        (k/assoc store :a 1 opts)
        (let [listed (:revision (first (k/keys store opts))) n (sidecars dir)]
          (is (true? (k/dissoc store :a (assoc opts :expected-revision listed))))
          (is (= (inc n) (sidecars dir))))))))

(defrecord HookedBacking [inner hook]
  p/PConditionalWrite
  (-conditional-write-domain [_] (p/-conditional-write-domain inner)))

;; Every method calls the inner backing, and `(hook method :before/:after store-key)` around it.
(extend HookedBacking
  layout/PBackingStore
  (into {}
        (map (fn [method]
               [method (fn [{:keys [inner hook]} & args]
                         (hook method :before (first args))
                         (let [answer (apply @(ns-resolve 'konserve.impl.storage-layout (symbol (name method)))
                                             inner args)]
                           (hook method :after (first args))
                           answer))]))
        (keys (:sigs layout/PBackingStore))))

(deftest a-key-that-another-handle-deletes-during-a-sweep
  (doseq [sync? [true false]
          moment [;; opening a file creates it, so the read of a sweep must not
                  [:-blob-exists? :after]
                  ;; it is deleted twice
                  [:-delete-blob :before]]]
    (testing [sync? moment]
      (with-fs-store
        (fn [dir a]
          (k/assoc a :k 1 opts)
          (Thread/sleep 5)
          (let [b (connect-fs-store dir :opts opts)
                delete (delay (k/dissoc b :k opts))
                a (update a :backing ->HookedBacking
                          (fn [method when* store-key]
                            (when (and (= moment [method when*])
                                       (= store-key (defaults/key->store-key :k)))
                              @delete)))
                swept (gc/sweep! a #{} (utils/now) 1000 {:sync? sync?})]
            (is (= #{:k} (if sync? swept (<!! swept))))
            (is (realized? delete))
            (is (= [] (remove #(.isDirectory ^java.io.File %) (file-seq (io/file dir)))) "no empty file")))))))

(deftest a-delete-and-a-write-of-another-handle-are-ordered
  (testing "whichever comes first, the value written stays: a delete that comes
            second no longer finds the revision that it expects"
    (with-fs-store
      (fn [dir a]
        (let [b (connect-fs-store dir :opts opts)]
          (dotimes [i 40]
            (k/assoc a :k :old opts)
            (let [listed (k/revision a :k opts)
                  go     (promise)
                  delete (future @go (outcome #(k/dissoc a :k (assoc opts :expected-revision listed))))
                  write  (future @go (outcome #(k/assoc b :k i opts)))]
              (deliver go true)
              (is (contains? #{true :konserve/revision-mismatch} @delete))
              (is (= [nil i] @write))
              (is (= i (k/get a :k nil opts))))))))))

(deftest a-backing-that-fences-itself
  (testing "with a conditional delete it passes the contract"
    (conditional-write-compliance-test (sfb/connect)))
  (testing "and decides between konserve's read and its own delete"
    (let [store (sfb/connect)
          other (sfb/other-handle store)]
      (k/assoc store :k 1 opts)
      (let [r (k/revision store :k opts)]
        (sfb/before-delete! store #(k/assoc other :k 2 opts))
        (is (= :konserve/revision-mismatch
               (outcome #(k/dissoc store :k (assoc opts :expected-revision r)))))
        (is (= 2 (k/get store :k nil opts))))
      (testing "a key that goes in between is gone, for a sweep"
        (Thread/sleep 5)
        (sfb/before-delete! store #(k/dissoc other :k opts))
        (is (= #{:k} (gc/sweep! store #{} (utils/now) 1000 opts))))))
  (testing "without one the store refuses, and a sweep deletes as before"
    (doseq [store [(sfb/connect-without-conditional-delete)
                   (sfb/connect-to-service-that-ignores-the-condition)]]
      (is (k/conditional-write? store))
      (is (not (k/conditional-dissoc? store)))
      (conditional-write-compliance-test store)
      (doseq [{:keys [key]} (k/keys store opts)] (k/dissoc store key opts))
      (k/assoc store :k 1 opts)
      (Thread/sleep 5)
      (is (= #{:k} (gc/sweep! store #{} (utils/now) 1000 opts))))))

(deftest entries-without-a-revision-are-swept
  (let [store (new-mem-store (atom {}) opts)]
    (p/-assoc-in store [:legacy] (constantly {:key :legacy :type :edn :last-write (java.util.Date. 1)}) 1 opts)
    (is (= #{:legacy} (gc/sweep! store #{} (utils/now) 1000 opts)))))

(deftest tiers
  (let [front (new-mem-store (atom {}) opts)
        back  (new-mem-store (atom {}) opts)
        tier  (fn [write-policy]
                (tiered/connect-tiered-store front back :write-policy write-policy
                                             :read-policy :frontend-first :opts opts))
        store (tier :write-through)]
    (k/assoc store :k 1 opts)
    (is (true? (k/dissoc store :k (assoc opts :expected-revision (k/revision store :k opts)))))
    (is (= [nil nil] [(k/get front :k nil opts) (k/get back :k nil opts)])
        "the frontend's own revision is not asked")
    (k/assoc store :k 1 opts)
    (is (= :konserve/revision-mismatch
           (outcome #(k/dissoc store :k (assoc opts :expected-revision (k/revision front :k opts)))))
        "a frontend's revision is none of the backend's")
    (is (= 1 (k/get back :k nil opts)))
    (doseq [policy [:write-behind :write-around :frontend-only]]
      (is (not (k/conditional-dissoc? (tier policy)))))
    (testing "a store that lists its frontend still collects"
      (let [store (tiered/connect-tiered-store front back :write-policy :write-through
                                               :read-policy :frontend-only :opts opts)]
        (Thread/sleep 5)
        (is (= #{:k} (gc/sweep! store #{} (utils/now) 1000 opts)))
        (is (nil? (k/get back :k nil opts)))))))

(deftest the-lock-decides-and-not-the-flag
  (let [store #(defaults/map->DefaultStore {:backing (sfb/->LockFencedBacking (atom {})) :config %})]
    (is (k/conditional-dissoc? (store {:in-place? false :lock-blob? true})))
    (is (not (k/conditional-dissoc? (store {:in-place? false :lock-blob? false}))))
    (is (not (satisfies? layout/PConditionalDeleteBackingStore (sfb/->LockFencedBacking (atom {})))))))
