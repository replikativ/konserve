(ns konserve.sync-contention-test
  "ClojureScript cannot wait synchronously for a lock held by an asynchronous
   operation: the holder can only finish on the event loop a waiting caller
   would occupy."
  (:require [cljs.test :refer [async deftest is testing]]
            [konserve.core :as k]
            [clojure.core.async :as a :refer [go <!]]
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

(deftest a-sync-read-s-fill-does-not-queue-on-a-held-cache-lock
  (testing "a synchronous cold read whose cache lock is held drops its fill
            instead of queueing it: a queued fill would take the lock on
            release, ahead of a later synchronous operation, which cannot wait
            and would throw"
    (async done
           (let [frontend (new-mem-store (atom {}) {:sync? true})
                 backend (new-mem-store (atom {}) {:sync? true})
                 store (tiered/connect-tiered-store frontend backend :opts {:sync? true})
                 lock (:cache-lock store)]
             (k/assoc backend :a 1 {:sync? true})
             (k/assoc backend :b 2 {:sync? true})
             (mutex/try-acquire! lock)                   ; held, as by a parked async op
             (is (= 1 (k/get store :a nil {:sync? true})) "the read answers")
        ;; let the fill's go block run, and queue if it would
             (js/setTimeout
              (fn []
                (try
                  (mutex/release! lock)
                  (is (not (mutex/held? lock)) "nothing took the lock on release")
                  (is (= 2 (try (k/get store :b nil {:sync? true :await-read-through? true})
                                (catch :default e (:type (ex-data e)))))
                      "an awaited synchronous read right after the release fills")
                  (is (= 2 (k/get frontend :b nil {:sync? true})))
                  (finally (done))))
              50)))))

(deftest a-local-write-cannot-be-replaced-by-eviction
  (doseq [policy [:frontend-only :write-behind]]
    (let [opts {:sync? true}
          frontend (new-mem-store (atom {}) opts)
          backend (new-mem-store (atom {}) opts)
          store (tiered/connect-tiered-store frontend backend :opts opts :write-policy policy)
          lock (:cache-lock store)]
      (k/assoc frontend :k :old opts)
      (is (mutex/try-acquire! lock))
      (try
        (is (= :konserve/tiered-sync-cache-contention
               (try (k/assoc store :k :new opts) nil
                    (catch :default e (:type (ex-data e))))))
        (is (= :old (k/get frontend :k nil opts)))
        (is (not (k/exists? backend :k opts)))
        (finally (mutex/release! lock)))
      (k/assoc store :k :new opts)
      (is (= :new (k/get frontend :k nil opts))))))

(deftest a-parked-binary-fill-refuses-a-sync-write-before-it-commits
  (async done
         (let [opts {:sync? true}
               front (new-mem-store (atom {}) opts)
               back (new-mem-store (atom {}) opts)
               started (a/promise-chan)
               resume (a/promise-chan)
               store (tiered/connect-tiered-store front back :opts opts)]
           (specify! front
                     p/PBinaryKeyValueStore
                     (-bget [_ _ _ _] (throw (js/Error. "unexpected frontend hit")))
                     (-bassoc [_ _ _ _ _]
                              (a/put! started true)
                              resume))
           (k/bassoc back :blob (js/Uint8Array. #js [1]) opts)
           (go
             (try
               (is (= :ok (<! (k/bget store :blob (fn [_] (go :ok))))))
               (is (= true (first (a/alts! [started (a/timeout 2000)]))))
               (is (= :konserve/tiered-sync-cache-contention
                      (try (k/bassoc store :blob (js/Uint8Array. #js [2]) opts) nil
                           (catch :default e (:type (ex-data e))))))
               (is (= 1 (k/bget back :blob #(aget (:blob %) 0) opts)))
               (finally
                 (a/put! resume true)
                 (done)))))))
