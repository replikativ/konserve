(ns konserve.tiered-dispatch-test
  "Cold reads on a tiered store while its cache lock is held must not stall
   core.async, and their fills must land once the lock is free."
  (:require [clojure.core.async :as a]
            [clojure.test :refer [deftest is testing]]
            [konserve.core :as k]
            [konserve.impl.mutex :as mutex]
            [konserve.memory :refer [new-mem-store]]
            [konserve.tiered :as tiered]))

(def ^:private pool-size
  "core.async's dispatch pool size, as core.async reads it."
  (Long/getLong "clojure.core.async.pool-size" 8))

(defn- dispatch-alive?
  "Whether a go block still gets to run within `ms`. Waits on a promise from a
   plain thread, since a take on a channel needs the dispatch pool itself."
  [ms]
  (let [p (promise)]
    (a/go (deliver p true))
    (deref p ms false)))

(defn- await-count [pred n ms]
  (let [deadline (+ (System/currentTimeMillis) ms)]
    (loop []
      (let [c (pred)]
        (if (or (>= c n) (> (System/currentTimeMillis) deadline))
          c
          (do (Thread/sleep 20) (recur)))))))

(defn- tiered-store
  "A tiered store over two memory stores, connected synchronously; each read
   picks its own mode."
  []
  (let [frontend (new-mem-store (atom {}) {:sync? true})
        backend (new-mem-store (atom {}) {:sync? true})]
    {:frontend frontend
     :backend backend
     :store (tiered/connect-tiered-store frontend backend :opts {:sync? true})}))

(deftest cold-reads-under-a-held-cache-lock-do-not-stall-dispatch
  (doseq [sync? [false true]]
    (testing (str ":sync? " sync? ": a cold read starts a detached cache fill.
              For a synchronous read the fill used to wait for the cache lock
              by blocking its dispatch thread, so with the lock held by an
              asynchronous operation, more cold reads than dispatch threads
              stalled the pool, and with it the holder that would release the
              lock. Releasing the lock hands it over without the pool, so a
              stall recovers at the end of the test.")
      (let [{:keys [frontend backend store]} (tiered-store)
            lock (:cache-lock store)
            ks (mapv #(keyword (str "cold-" %)) (range (* 3 pool-size)))
            cached #(count (filter (fn [kk] (k/exists? frontend kk {:sync? true})) ks))]
        (doseq [kk ks] (k/assoc backend kk kk {:sync? true}))
        ;; held as an asynchronous operation holds it
        (is (mutex/try-acquire! lock))
        (try
          (doseq [kk ks]
            (is (= kk (if sync?
                        (k/get store kk nil {:sync? true})
                        (a/<!! (k/get store kk nil {:sync? false}))))
                "the read itself answers from the backend"))
          (is (dispatch-alive? 2000) "go blocks still run while the fills wait")
          (is (zero? (cached)) "no fill lands while the lock is held")
          (finally
            (mutex/release! lock)))
        (is (= (count ks) (await-count cached (count ks) 5000))
            "every fill lands once the lock is free")
        (is (dispatch-alive? 2000))
        (is (not (mutex/held? lock)) "and the lock ends up free")))))

(deftest a-frontend-hook-may-write-to-the-store
  (testing "a detached fill runs the frontend's write hooks after releasing the
            cache lock; a hook that writes to the tiered store must not wait
            for a lock its own fill holds"
    (let [{:keys [frontend backend store]} (tiered-store)
          done (promise)]
      (k/assoc backend :cold 1 {:sync? true})
      (k/add-write-hook! frontend ::audit
                         (fn [event]
                           (when (= :cold (:key event))
                             (k/assoc store :audit 2 {:sync? true})
                             (deliver done :written))))
      (is (= 1 (k/get store :cold nil {:sync? true})))
      (is (= :written (deref done 2000 :blocked)))
      (is (= 2 (k/get backend :audit nil {:sync? true})))
      (is (not (mutex/held? (:cache-lock store)))))))

(deftest a-queued-fill-does-not-outlast-a-newer-write
  (testing "a fill queued on the lock, of a value read before a write-through
            write committed, does not leave that older value in the frontend"
    (let [{:keys [frontend backend store]} (tiered-store)
          lock (:cache-lock store)]
      (k/assoc backend :k :old {:sync? true})
      (is (mutex/try-acquire! lock))
      (is (= :old (k/get store :k nil {:sync? true})) "the fill queues")
      ;; the write commits to the backend, then waits for the lock behind the fill
      (let [w (future (k/assoc store :k :new {:sync? true}))]
        (Thread/sleep 100)
        (mutex/release! lock)
        @w)
      (is (= 1 (await-count #(if (k/exists? frontend :k {:sync? true}) 1 0) 1 2000)))
      (is (= :new (k/get frontend :k nil {:sync? true})))
      (is (= :new (k/get store :k nil {:sync? true}))))))
