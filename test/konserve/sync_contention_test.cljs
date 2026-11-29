(ns konserve.sync-contention-test
  "ClojureScript cannot wait synchronously for a lock held by an asynchronous
   operation: the holder can only finish on the event loop a waiting caller
   would occupy."
  (:require [cljs.core.async :as async :refer [go <!]]
            [cljs.test :refer [async deftest is testing]]
            [konserve.core :as k]
            [konserve.protocols :as p]
            [konserve.impl.mutex :as mutex]
            [konserve.memory :refer [new-mem-store]]
            [konserve.tiered :as tiered]))

(deftest a-taken-key-is-a-contention-error
  (let [store (new-mem-store (atom {}) {:sync? true})]
    (k/assoc store :k 1 {:sync? true})
    (let [lock (k/get-lock store :k)]
      (mutex/try-acquire! lock)                   ; held, as by a parked async op
      (try
        (is (= :konserve/sync-lock-contention
               (try (k/get store :k nil {:sync? true}) nil
                    (catch :default e (:type (ex-data e)))))
            "a synchronous operation on the taken key is refused")
        (is (mutex/held? lock) "and the holder keeps the lock")
        (finally
          (mutex/release! lock)
          (k/release-lock store :k))))
    (testing "once the key is free the synchronous operation runs"
      (is (= 1 (k/get store :k nil {:sync? true}))))))

(deftest a-write-through-write-during-a-fill-evicts-the-key
  (testing "a synchronous write-through write commits to the backend, then
            updates the frontend under the store's cache lock. If an async fill
            holds that lock, the write cannot wait for it: it evicts the key,
            so the next read goes to the backend"
    (let [frontend (new-mem-store (atom {}) {:sync? true})
          backend (new-mem-store (atom {}) {:sync? true})
          store (tiered/connect-tiered-store frontend backend :opts {:sync? true})
          lock (:cache-lock store)]
      (k/assoc store :k 1 {:sync? true})
      (is (= 1 (k/get frontend :k nil {:sync? true})) "cached")
      (mutex/try-acquire! lock)                     ; held, as by a parked async fill
      (try
        (is (some? (k/assoc store :k 2 {:sync? true})) "the write succeeds")
        (is (= 2 (k/get backend :k nil {:sync? true})))
        (is (not (k/exists? frontend :k {:sync? true})) "the key is evicted")
        (testing "an update is not replayed against the frontend's value"
          (let [runs (atom 0)]
            (k/assoc backend :n 10 {:sync? true})
            (k/update store :n (fn [v] (swap! runs inc) ((fnil inc 0) v)) {:sync? true})
            (is (= 11 (k/get backend :n nil {:sync? true})))
            (is (= 1 @runs) "the update function ran once, against the backend")
            (is (not (k/exists? frontend :n {:sync? true})))))
        (finally (mutex/release! lock)))
      (is (= 2 (k/get store :k nil {:sync? true})))
      (is (= 11 (k/get store :n nil {:sync? true}))))))

(deftype ^:private GatedStore [inner gate]
  ;; a frontend whose asynchronous writes wait until `gate` delivers
  p/PEDNKeyValueStore
  (-exists? [_ key opts] (p/-exists? inner key opts))
  (-get-meta [_ key opts] (p/-get-meta inner key opts))
  (-get-in [_ key-vec not-found opts] (p/-get-in inner key-vec not-found opts))
  (-update-in [_ key-vec meta-up-fn up-fn opts] (p/-update-in inner key-vec meta-up-fn up-fn opts))
  (-assoc-in [_ key-vec meta-up-fn val opts]
    (if (:sync? opts)
      (p/-assoc-in inner key-vec meta-up-fn val opts)
      (go (<! gate)
          (<! (p/-assoc-in inner key-vec meta-up-fn val opts)))))
  (-dissoc [_ key opts] (p/-dissoc inner key opts)))

(defn- wait-until [pred then]
  (if (pred) (then) (js/setTimeout #(wait-until pred then) 5)))

(deftest a-fill-past-its-check-does-not-outlive-a-contended-write
  (testing "a synchronous write-through write that finds the cache lock held
            cannot wait: it advances the generation and evicts the key at once.
            A fill already past its generation check, still writing, then
            lands its older value after that eviction, so the fill checks the
            generation again after writing and evicts what it wrote"
    (async done
           (let [inner (new-mem-store (atom {}) {:sync? true})
                 gate (async/promise-chan)
                 frontend (GatedStore. inner gate)
                 backend (new-mem-store (atom {}) {:sync? true})
                 store (tiered/connect-tiered-store frontend backend :opts {:sync? true})
                 lock (:cache-lock store)]
             (k/assoc backend :k :old {:sync? true})
             (go
               (is (= :old (<! (k/get store :k nil {:sync? false}))) "the read answers")
          ;; the fill holds the lock, past its check, its write held at the gate
               (wait-until
                #(mutex/held? lock)
                (fn []
                  (try
                    (k/assoc store :k :new {:sync? true})
                    (is (= :new (k/get backend :k nil {:sync? true})))
                    (finally (async/put! gate true)))
                  (wait-until
                   #(not (mutex/held? lock))
                   (fn []
                     (is (not (k/exists? inner :k {:sync? true}))
                         "the fill's older value does not stay in the frontend")
                     (is (= :new (k/get store :k nil {:sync? true})))
                     (done))))))))))

(deftest a-write-in-progress-does-not-outlive-a-contended-write
  (testing "an asynchronous write-through write has committed :older and is
            putting it in the frontend under the cache lock; a synchronous
            write of :newer cannot wait, so it advances the generation and
            evicts the key. The older put lands afterwards, so the write
            checks the generation after its put and evicts the key"
    (async done
           (let [inner (new-mem-store (atom {}) {:sync? true})
                 gate (async/promise-chan)
                 frontend (GatedStore. inner gate)
                 backend (new-mem-store (atom {}) {:sync? true})
                 store (tiered/connect-tiered-store frontend backend :opts {:sync? true})
                 lock (:cache-lock store)
                 meta-fn (fn [m] (or m {}))]
        ;; protocol calls: konserve.core's per-key lock would refuse the
        ;; synchronous write outright, but batch writes do not take it
             (let [older (p/-assoc-in store [:k] meta-fn :older {:sync? false})]
               (wait-until
                #(mutex/held? lock)
                (fn []
                  (try
                    (p/-assoc-in store [:k] meta-fn :newer {:sync? true})
                    (is (= :newer (k/get backend :k nil {:sync? true})))
                    (finally (async/put! gate true)))
                  (go
                    (<! older)
                    (wait-until
                     #(not (mutex/held? lock))
                     (fn []
                       (is (not= :older (k/get inner :k nil {:sync? true}))
                           "the older value does not stay in the frontend")
                       (is (= :newer (k/get store :k nil {:sync? true})))
                       (done)))))))))))
