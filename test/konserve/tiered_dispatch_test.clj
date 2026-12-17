(ns konserve.tiered-dispatch-test
  "Cold reads on a tiered store while its cache lock is held must not stall
   core.async, and their fills must land once the lock is free."
  (:require [clojure.core.async :as a]
            [clojure.test :refer [deftest is testing]]
            [konserve.binary :as binary]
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
          ;; on another thread, bounded: a read that waited for its fill
          ;; would wait for this lock and never get here
          (is (= ks (deref (future (mapv #(if sync?
                                            (k/get store % nil {:sync? true})
                                            (a/<!! (k/get store % nil {:sync? false})))
                                         ks))
                           5000 :read-blocked))
              "the reads answer from the backend without waiting for their fills")
          (is (dispatch-alive? 2000) "go blocks still run while the fills wait")
          (is (zero? (cached)) "no fill lands while the lock is held")
          (finally
            (mutex/release! lock)))
        (is (= (count ks) (await-count cached (count ks) 5000))
            "every fill lands once the lock is free")
        (is (dispatch-alive? 2000))
        ;; the last fill's frontend write is visible just before it releases
        (is (= 1 (await-count #(if (mutex/held? lock) 0 1) 1 2000))
            "and the lock ends up free")))))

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
                             ;; written from another thread with a bounded
                             ;; wait: if the hook ran under the lock, the write
                             ;; would wait for it, and blocking the dispatch
                             ;; thread here would strand the pool
                             (deliver done (deref (future (k/assoc store :audit 2 {:sync? true})
                                                          :written)
                                                  2000 :blocked)))))
      (is (= 1 (k/get store :cold nil {:sync? true})))
      (is (= :written (deref done 2000 :blocked)))
      (is (= 2 (k/get backend :audit nil {:sync? true})))
      (is (not (mutex/held? (:cache-lock store)))))))

(deftest a-queued-fill-skips-after-the-generation-advances
  (doseq [sync? [false true]]
    (testing (str ":sync? " sync? ": a fill queued on the cache lock checks the
              generation once it holds the lock; a write that committed after
              the fill's backend read advances the generation, and the fill
              then does not write its older value")
      (let [{:keys [frontend backend store]} (tiered-store)
            lock (:cache-lock store)]
        (k/assoc backend :k :old {:sync? true})
        (is (mutex/try-acquire! lock))
        (try
          (is (= :old (deref (future (if sync?
                                       (k/get store :k nil {:sync? true})
                                       (a/<!! (k/get store :k nil {:sync? false}))))
                             5000 :read-blocked)))
          (is (= 1 (await-count #(count (:waiters @lock)) 1 2000)) "the fill is queued")
          ;; what a fenced write does under the lock
          (swap! (:cache-generation store) inc)
          (finally
            (mutex/release! lock)))
        (is (= 1 (await-count #(if (mutex/held? lock) 0 1) 1 2000))
            "the fill took the lock and gave it back")
        (is (not (k/exists? frontend :k {:sync? true})) "and wrote nothing")))))

(defn- after-queued-fill!
  "Hold the cache lock until the read has queued its fill and the write
   has joined the queue behind it. A bypassing write finishes too early."
  [store read! write!]
  (let [lock (:cache-lock store)]
    (is (mutex/try-acquire! lock))
    (let [written (try
                    (is (not= ::timeout (deref (future (read!)) 5000 ::timeout)))
                    (is (= 1 (await-count #(count (:waiters @lock)) 1 2000)) "the fill is queued")
                    (let [f (future (write!))]
                      (await-count #(if (or (realized? f) (= 2 (count (:waiters @lock)))) 1 0)
                                   1 5000)
                      (is (= 2 (count (:waiters @lock))) "the write waits behind the fill")
                      f)
                    (finally (mutex/release! lock)))
          result (deref written 5000 ::timeout)]
      (is (not= ::timeout result))
      (is (not (instance? Throwable result)))
      (is (= 1 (await-count #(if (mutex/held? lock) 0 1) 1 2000))))))

(def ^:private policies [:write-through :write-around :write-behind :frontend-only])

(defn- run-op [sync? value]
  (if sync? value (a/<!! value)))

(deftest edn-writes-order-after-an-older-fill
  (doseq [policy policies
          [op write value] [[:assoc #(k/assoc %1 :k :new %2) :new]
                            [:update #(k/update %1 :k (constantly :new) %2) :new]
                            [:multi-assoc #(k/multi-assoc %1 {:k :new} %2) :new]
                            [:multi-dissoc #(k/multi-dissoc %1 [:k] %2) ::absent]
                            [:dissoc #(k/dissoc %1 :k %2) ::absent]]
          sync? [false true]]
    (testing (str policy " " op " sync? " sync?)
      (let [{:keys [frontend backend store]} (tiered-store)
            store (assoc store :write-policy policy)
            opts {:sync? sync?}
            expected (if (= policy :write-around) ::absent value)]
        (k/assoc backend :k :old {:sync? true})
        (after-queued-fill! store
                            #(is (= :old (run-op sync? (k/get store :k nil opts))))
                            #(run-op sync? (write store opts)))
        (is (= expected (k/get frontend :k ::absent {:sync? true})))
        (is (= (if (and (= policy :frontend-only) (= value ::absent)) :old value)
               (k/get store :k ::absent {:sync? true})))))))

(deftest binary-writes-and-deletes-order-after-an-older-fill
  (doseq [policy policies delete? [true false] sync? [false true]]
    (testing (str policy " delete? " delete? " sync? " sync?)
      (let [{:keys [frontend backend store]} (tiered-store)
            store (assoc store :write-policy policy)
            opts {:sync? sync?}
            read! #(some-> (run-op sync? (k/bget % :k (binary/to-bytes opts) opts)) vec)]
        (k/bassoc backend :k (byte-array [1]) {:sync? true})
        (after-queued-fill! store
                            #(is (= [1] (read! store)))
                            #(run-op sync? (if delete?
                                             (k/dissoc store :k opts)
                                             (k/bassoc store :k (byte-array [2]) opts))))
        (is (= (when-not (or delete? (= policy :write-around)) [2]) (read! frontend)))
        (is (= (if delete? (when (= policy :frontend-only) [1]) [2]) (read! store)))))))
