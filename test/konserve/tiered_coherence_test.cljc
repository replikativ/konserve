(ns konserve.tiered-coherence-test
  "A tiered store's frontend holds what the backend holds for every key it
   caches: whole values, never a path inside one, and never a value older than
   a write that completed."
  (:require #?(:clj [clojure.test :refer [deftest is testing]]
               :cljs [cljs.test :refer [deftest is testing]])
            [konserve.core :as k]
            [konserve.impl.mutex :as mutex]
            [konserve.memory :refer [new-mem-store]]
            [konserve.tiered :as tiered]))

(def ^:private sync-opts {:sync? true})

(defn- tiered-store
  "A tiered store over two memory stores, connected synchronously."
  ([] (tiered-store :write-through))
  ([write-policy]
   (let [frontend (new-mem-store (atom {}) sync-opts)
         backend (new-mem-store (atom {}) sync-opts)]
     {:frontend frontend
      :backend backend
      :store (tiered/connect-tiered-store frontend backend
                                          :write-policy write-policy
                                          :opts sync-opts)})))

(defn- frontend-value [frontend key]
  (k/get frontend key ::absent sync-opts))

#?(:clj
   (defn- await-value
     "Poll `f` until it returns `expected` or `ms` pass; returns the last value."
     [f expected ms]
     (let [deadline (+ (System/currentTimeMillis) ms)]
       (loop []
         (let [v (f)]
           (if (or (= v expected) (> (System/currentTimeMillis) deadline))
             v
             (do (Thread/sleep 20) (recur))))))))

(deftest a-nested-read-caches-the-whole-value
  (testing "a cold read of a path inside a key caches the key's whole value:
            a later read of the key takes what the frontend holds as the whole
            value, so caching only the path lost every other field"
    (let [{:keys [frontend backend store]} (tiered-store)]
      (k/assoc backend :root {:a 1 :b 2} sync-opts)
      (is (= 1 (k/get-in store [:root :a] nil (assoc sync-opts :await-read-through? true))))
      (is (= {:a 1 :b 2} (frontend-value frontend :root)))
      (is (= {:a 1 :b 2} (k/get store :root nil sync-opts)))
      (is (= :none (k/get-in store [:root :missing] :none sync-opts))
          "a path the value does not have is still not found"))))

(deftest a-write-through-write-caches-the-stored-value
  (testing "a write-through write puts the backend's resulting value in the
            frontend instead of replaying the write there"
    (let [{:keys [frontend backend store]} (tiered-store)]
      (k/assoc backend :root {:a 1 :b 2} sync-opts)
      (k/assoc-in store [:root :c] 3 sync-opts)
      (is (= {:a 1 :b 2 :c 3} (k/get backend :root nil sync-opts)))
      (is (= {:a 1 :b 2 :c 3} (frontend-value frontend :root))
          "a nested write to a key the frontend did not hold")
      (is (= {:a 1 :b 2 :c 3} (k/get store :root nil sync-opts))))
    (let [{:keys [frontend backend store]} (tiered-store)
          runs (atom 0)]
      (k/assoc backend :n 10 sync-opts)
      (k/update store :n (fn [v] (swap! runs inc) (inc (or v 0))) sync-opts)
      (is (= 11 (k/get backend :n nil sync-opts)))
      (is (= 11 (frontend-value frontend :n))
          "an update to a key the frontend did not hold")
      (is (= 1 @runs) "the update function ran once"))))

(deftest frontend-writes-start-from-the-stored-value
  (doseq [policy [:write-behind :frontend-only]]
    (testing (str policy ": the write goes to the frontend. An update or a
              nested write to a key the frontend does not hold first copies the
              key's value from the backend")
      (let [{:keys [frontend backend store]} (tiered-store policy)]
        (k/assoc backend :root {:a 1 :b 2} sync-opts)
        (k/assoc backend :n 10 sync-opts)
        (k/assoc-in store [:root :c] 3 sync-opts)
        (k/update store :n inc sync-opts)
        (is (= {:a 1 :b 2 :c 3} (frontend-value frontend :root)))
        (is (= {:a 1 :b 2 :c 3} (k/get store :root nil sync-opts)))
        (is (= 11 (frontend-value frontend :n)))
        (is (= 11 (k/get store :n nil sync-opts)))
        #?(:clj
           (if (= policy :write-behind)
             (do
               (is (= {:a 1 :b 2 :c 3}
                      (await-value #(k/get backend :root nil sync-opts) {:a 1 :b 2 :c 3} 2000)))
               (is (= 11 (await-value #(k/get backend :n nil sync-opts) 11 2000))))
             (is (= 10 (k/get backend :n nil sync-opts)) ":frontend-only leaves the backend alone")))))))

#?(:clj
   (defn- queued-fill-then
     "Hold the cache lock, cold-read `:k` (backend `:old`) so its fill queues
      on the lock, then run `write!` on another thread and release the lock.
      Returns once the write returned and the lock is free."
     [{:keys [backend store]} write!]
     (let [lock (:cache-lock store)
           waiters #(count (:waiters @lock))]
       (k/assoc backend :k :old sync-opts)
       (is (mutex/try-acquire! lock))
       (let [w (try
                 (is (= :old (deref (future (k/get store :k nil sync-opts)) 5000 :read-blocked)))
                 (is (= 1 (await-value waiters 1 2000)) "the fill is queued")
                 (let [w (future (write!))]
                   ;; a write that changes the frontend queues behind the fill
                   (await-value waiters 2 500)
                   w)
                 (finally
                   (mutex/release! lock)))]
         (is (not= ::blocked (deref w 5000 ::blocked)) "the write returns")
         (is (false? (await-value #(mutex/held? lock) false 2000)) "the lock ends up free")))))

#?(:clj
   (deftest a-queued-fill-never-outlives-a-write
     (testing "a fill that read the backend before a write must not leave its
               older value in the frontend after the write, whatever the write"
       (doseq [[label policy write! expected]
               [["dissoc" :write-through #(k/dissoc %1 :k sync-opts) ::absent]
                ["multi-dissoc" :write-through #(k/multi-dissoc %1 [:k] sync-opts) ::absent]
                ["multi-assoc" :write-through #(k/multi-assoc %1 {:k :new} sync-opts) :new]
                ["bassoc" :write-through #(k/bassoc %1 :k (byte-array [1 2]) sync-opts) :binary]
                ["write-around assoc" :write-around #(k/assoc %1 :k :new sync-opts) ::absent]
                ["write-behind assoc" :write-behind #(k/assoc %1 :k :new sync-opts) :new]
                ["frontend-only assoc" :frontend-only #(k/assoc %1 :k :new sync-opts) :new]
                ["frontend-only dissoc" :frontend-only #(k/dissoc %1 :k sync-opts) ::absent]]]
         (testing label
           (let [{:keys [frontend store] :as tiers} (tiered-store policy)]
             (queued-fill-then tiers #(write! store))
             (if (= expected :binary)
               (is (= [1 2] (k/bget frontend :k (fn [{:keys [blob]}] (vec blob)) sync-opts)))
               (is (= expected (frontend-value frontend :k))))))))))
