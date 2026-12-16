(ns konserve.fenced-vanished-key-test
  "A fenced write whose existence probe sees the key and whose read then misses it.

   On a backing that fences ITSELF there is no konserve lock between the two, so
   another writer can delete the key in between. The key is then absent, and
   the write must be judged as such: a revision mismatch for a token, a create
   for `absent`. Under konserve's own lock the key cannot vanish, so there a
   miss stays the fault it is. The backing here deletes the key as it answers
   the probe, which puts the delete exactly in that window."
  (:require [clojure.test :refer [deftest is testing]]
            [konserve.core :as k]
            [konserve.impl.defaults :refer [connect-default-store key->store-key]]
            [konserve.impl.storage-layout :as sl
             :refer [PBackingStore PBackingBlob PBackingLock PReadMissSafe store-key-not-found-ex]]
            [konserve.protocols :as p]
            [konserve.utils :refer [async+sync *default-sync-translation*]]
            [superv.async :refer [go-try-]])
  (:import [java.io ByteArrayInputStream]))

(defn- async [env body-fn]
  (async+sync (:sync? env) *default-sync-translation* (go-try- (body-fn))))

(defrecord MemLock []
  PBackingLock
  (-release [_ env] (async env (constantly nil))))

(defrecord MemBlob [state store-key pending]
  PBackingBlob
  (-read-header [_ env]
    (async env #(if-let [e (get @state store-key)]
                  (:header e)
                  (throw (store-key-not-found-ex store-key)))))
  (-read-meta   [_ _ env]           (async env #(:meta  (get @state store-key))))
  (-read-value  [_ _ env]           (async env #(:value (get @state store-key))))
  (-read-binary [_ _ locked-cb env]
    (async env #(let [^bytes v (:value (get @state store-key))]
                  (locked-cb {:input-stream (ByteArrayInputStream. v) :size (alength v)}))))
  (-write-header [_ arr env]        (async env #(do (swap! pending assoc :header arr) nil)))
  (-write-meta   [_ arr env]        (async env #(do (swap! pending assoc :meta arr) nil)))
  (-write-value  [_ arr _ env]      (async env #(do (swap! pending assoc :value arr) nil)))
  (-write-binary [_ _ input env]    (async env #(do (swap! pending assoc :value input) nil)))
  (-sync  [_ env] (async env (constantly nil)))
  (-close [_ env] (async env #(let [p @pending]
                                (when (seq p) (reset! pending {}) (swap! state assoc store-key p))
                                nil)))
  (-get-lock [_ env] (async env #(->MemLock))))

(def ^:private backing-impl
  {:-create-blob   (fn [{:keys [state]} sk env] (async env #(->MemBlob state sk (atom {}))))
   :-delete-blob   (fn [{:keys [state]} sk env] (async env #(do (swap! state dissoc sk) true)))
   ;; The probe answers "present" and the key is gone by the time anyone reads.
   :-blob-exists?  (fn [{:keys [state vanish]} sk env]
                     (async env #(if (contains? @vanish sk)
                                   (do (swap! vanish disj sk) (swap! state dissoc sk) true)
                                   (contains? @state sk))))
   :-migratable    (fn [_ _ _ env] (async env (constantly nil)))
   :-migrate       (fn [_ _ _ _ _ _ env] (async env (constantly nil)))
   :-copy          (fn [{:keys [state]} from to env]
                     (async env #(do (swap! state assoc to (get @state from)) nil)))
   :-atomic-move   (fn [{:keys [state]} from to env]
                     (async env #(do (swap! state (fn [s] (-> s (assoc to (get s from)) (dissoc from)))) nil)))
   :-create-store  (fn [_ env] (async env (constantly nil)))
   :-delete-store  (fn [{:keys [state]} env] (async env #(do (reset! state {}) nil)))
   :-store-exists? (fn [_ env] (async env (constantly true)))
   :-sync-store    (fn [_ env] (async env (constantly nil)))
   :-keys          (fn [{:keys [state]} env] (async env #(vec (keys @state))))
   :-handle-foreign-key (fn [_ _ _ _ _ env] (async env (constantly nil)))})

(defrecord SelfFencedBacking [state vanish]
  p/PSelfConditionalWrite
  p/PConditionalWrite
  (-conditional-write-domain [_] :machine))

(defrecord LockFencedBacking [state vanish]
  p/PConditionalWrite
  (-conditional-write-domain [_] :machine))

(extend SelfFencedBacking PBackingStore backing-impl)
(extend LockFencedBacking PBackingStore backing-impl)
(extend-type SelfFencedBacking PReadMissSafe)
(extend-type LockFencedBacking PReadMissSafe)

(def ^:private opts {:sync? true})

(defn- mk-store [ctor]
  (let [vanish (atom #{})
        store  (connect-default-store (ctor (atom {}) vanish)
                                      {:config {:in-place? true :lock-blob? true}
                                       :opts   opts})]
    [store #(swap! vanish conj (key->store-key :k))]))

(deftest a-self-fenced-write-judges-a-vanished-key-as-absent
  (let [[store vanish-on-next-probe!] (mk-store ->SelfFencedBacking)]
    (is (= :machine (k/conditional-write-domain store)))
    (testing "a token for a key that is gone is a mismatch, and writes nothing"
      (k/assoc store :k {:v 1} opts)
      (let [r0 (k/revision store :k opts)]
        (vanish-on-next-probe!)
        (let [e (try (k/assoc store :k {:v :stale} (assoc opts :expected-revision r0)) nil
                     (catch Exception e e))]
          (is (= :konserve/revision-mismatch (:type (ex-data e))) (pr-str e))
          (is (false? (k/exists? store :k opts))))))
    (testing "absent on a key that is gone is a create"
      (k/assoc store :k {:v 1} opts)
      (vanish-on-next-probe!)
      (is (= [nil {:v :created}] (k/assoc store :k {:v :created} (assoc opts :expected-revision k/absent))))
      (is (= {:v :created} (k/get store :k nil opts))))))

(deftest under-konserves-lock-a-vanished-key-stays-a-fault
  (let [[store vanish-on-next-probe!] (mk-store ->LockFencedBacking)]
    (k/assoc store :k {:v 1} opts)
    (let [r0 (k/revision store :k opts)]
      (vanish-on-next-probe!)
      (let [e (try (k/assoc store :k {:v :stale} (assoc opts :expected-revision r0)) nil
                   (catch Exception e e))]
        (is (some? e))
        (is (not= :konserve/revision-mismatch (:type (ex-data e)))
            "the miss is not silently translated where it cannot legitimately happen")
        (is (sl/store-key-not-found? (or (ex-cause e) e)) (pr-str e))))))
