(ns konserve.tiered-coherence-test
  "A tiered store's frontend holds what the backend holds for every key it
   caches: whole values, never a path inside one, and never a value older than
   a write that completed."
  (:require #?(:clj [clojure.test :refer [deftest is testing]]
               :cljs [cljs.test :refer [deftest is testing]])
            [konserve.core :as k]
            [konserve.impl.mutex :as mutex]
            [konserve.memory :refer [new-mem-store]]
            [konserve.protocols :as p]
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
  (testing "a write-through write never replays an update function against
            the frontend, and never caches a nested path as the key's value"
    (let [{:keys [frontend backend store]} (tiered-store)]
      (k/assoc backend :root {:a 1 :b 2} sync-opts)
      (k/assoc-in store [:root :c] 3 sync-opts)
      (is (= {:a 1 :b 2 :c 3} (k/get backend :root nil sync-opts)))
      (is (#{::absent {:a 1 :b 2 :c 3}} (frontend-value frontend :root))
          "a nested write to a key the frontend did not hold caches nothing or the whole value")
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

(deftest a-nested-read-of-a-missing-path-keeps-the-cached-value
  (doseq [policy [:write-through :write-behind :frontend-only]]
    (testing (str policy ": the frontend holds the key, so a path the value
              does not have is a miss in the value, not in the cache; the read
              must not replace the cached value with the backend's")
      (let [{:keys [frontend backend store]} (tiered-store policy)]
        (k/assoc backend :root {:a 1} sync-opts)
        (k/assoc store :root {:a 99} sync-opts)
        (is (nil? (k/get-in store [:root :b] nil (assoc sync-opts :await-read-through? true))))
        (is (= {:a 99} (frontend-value frontend :root)))
        (is (= {:a 99} (k/get store :root nil sync-opts)))))))

#?(:clj
   (deftest an-update-function-may-write-to-the-store
     (doseq [policy [:write-through :write-behind :frontend-only]]
       (testing (str policy ": the update function is caller code; it must not
                 run while the store-wide cache lock is held, or a write it
                 makes to another key waits for that lock forever")
         (let [{:keys [store]} (tiered-store policy)]
           (k/assoc store :b 1 sync-opts)
           (is (= :done
                  (deref (future
                           (k/update store :a (fn [_] (k/dissoc store :b sync-opts) 1) sync-opts)
                           :done)
                         5000 :deadlocked)))
           (is (= 1 (k/get store :a nil sync-opts))))))))

#?(:clj
   (deftype ^:private Hooked [inner hooks]
     ;; a store that delegates to `inner` and calls `(hooks :op ...)` around
     ;; its operations, so a test can hold an operation at a chosen point
     p/PEDNKeyValueStore
     (-exists? [_ key opts] (p/-exists? inner key opts))
     (-get-meta [_ key opts] (p/-get-meta inner key opts))
     (-get-in [_ key-vec not-found opts]
       (let [v (p/-get-in inner key-vec not-found opts)]
         ((:after-get-in hooks identity) key-vec)
         v))
     (-update-in [_ key-vec meta-up-fn up-fn opts] (p/-update-in inner key-vec meta-up-fn up-fn opts))
     (-assoc-in [_ key-vec meta-up-fn val opts]
       ((:before-assoc-in hooks identity) key-vec)
       (let [r (p/-assoc-in inner key-vec meta-up-fn val opts)]
         ((:after-assoc-in hooks identity) key-vec)
         r))
     (-dissoc [_ key opts] (p/-dissoc inner key opts))
     p/PBinaryKeyValueStore
     (-bget [_ key locked-cb opts] (p/-bget inner key locked-cb opts))
     (-bassoc [_ key meta-up-fn val opts] (p/-bassoc inner key meta-up-fn val opts))
     p/PMultiKeySupport
     (-supports-multi-key? [_] true)
     p/PMultiKeyEDNValueStore
     (-multi-get [_ keys opts] (p/-multi-get inner keys opts))
     (-multi-assoc [_ kvs meta-up-fn opts] (p/-multi-assoc inner kvs meta-up-fn opts))
     (-multi-dissoc [_ keys opts] (p/-multi-dissoc inner keys opts))))

#?(:clj
   (defn- hooked-store
     "A tiered store, synchronous; `frontend-hooks`/`backend-hooks` as `Hooked`."
     [write-policy frontend-hooks backend-hooks]
     (let [frontend (new-mem-store (atom {}) sync-opts)
           backend (new-mem-store (atom {}) sync-opts)]
       {:frontend frontend
        :backend backend
        :store (tiered/connect-tiered-store (Hooked. frontend frontend-hooks)
                                            (Hooked. backend backend-hooks)
                                            :write-policy write-policy
                                            :opts sync-opts)})))

#?(:clj
   (deftest a-fill-of-a-value-read-before-a-write-skips-after-it
     (testing "a read misses, reads the backend's :old, and is held there; a
               write of :k completes; then the read goes on and its fill
               queues on the cache lock AFTER the write. The write advanced the
               generation, so the fill does not write :old over it. (The fill
               queued ahead of a write is covered above; this order is the one
               only the generation check protects.)"
       (doseq [[label policy write! expected]
               [["assoc" :write-through #(k/assoc %1 :k :new sync-opts) :new]
                ["dissoc" :write-through #(k/dissoc %1 :k sync-opts) ::absent]
                ["multi-dissoc" :write-through #(k/multi-dissoc %1 [:k] sync-opts) ::absent]
                ["multi-assoc" :write-through #(k/multi-assoc %1 {:k :new} sync-opts) :new]
                ["bassoc" :write-through #(k/bassoc %1 :k (byte-array [1 2]) sync-opts) :binary]
                ["write-around assoc" :write-around #(k/assoc %1 :k :new sync-opts) ::absent]
                ["write-behind assoc" :write-behind #(k/assoc %1 :k :new sync-opts) :new]
                ["frontend-only assoc" :frontend-only #(k/assoc %1 :k :new sync-opts) :new]
                ["frontend-only dissoc" :frontend-only #(k/dissoc %1 :k sync-opts) ::absent]]]
         (testing label
           (let [reached (promise)
                 gate (promise)
                 armed (atom true)
                 {:keys [frontend backend store]}
                 (hooked-store policy {}
                               {:after-get-in (fn [kv]
                                                (when (and (= [:k] kv) (compare-and-set! armed true false))
                                                  (deliver reached true)
                                                  (deref gate 5000 nil)))})]
             (k/assoc backend :k :old sync-opts)
             (let [r (future (p/-get-in store [:k] nil sync-opts))]
               (is (deref reached 5000 false) "the read has the backend's :old")
               (try
                 (is (not= ::blocked (deref (future (write! store)) 5000 ::blocked)) "the write completes")
                 (finally (deliver gate true)))
               (is (= :old (deref r 5000 :read-blocked)))
               (is (false? (await-value #(mutex/held? (:cache-lock store)) false 2000))))
             (Thread/sleep 50)
             (if (= expected :binary)
               (is (= [1 2] (k/bget frontend :k (fn [{:keys [blob]}] (vec blob)) sync-opts)))
               (is (= expected (frontend-value frontend :k))))))))))

#?(:clj
   (deftest a-batch-read-during-a-frontend-write-does-not-undo-it
     (doseq [policy [:frontend-only :write-behind]]
       (testing (str policy ": a write holds the cache lock and is about to put
                 :new in the frontend; a batch read (no per-key lock) misses,
                 reads the backend's :old and queues its fill. The fill must
                 not land :old after the write")
         (let [reached (promise)
               gate (promise)
               armed (atom true)
               {:keys [frontend backend store]}
               (hooked-store policy
                             {:before-assoc-in (fn [kv]
                                                 (when (and (= [:k] kv) (compare-and-set! armed true false))
                                                   (deliver reached true)
                                                   (deref gate 5000 nil)))}
                             {})]
           (k/assoc backend :k :old sync-opts)
           (let [w (future (k/assoc store :k :new sync-opts))]
             (is (deref reached 5000 false) "the write holds the lock, before its put")
             (try
               (is (= {:k :old} (deref (future (k/multi-get store [:k] sync-opts)) 5000 :read-blocked)))
               (finally (deliver gate true)))
             (is (not= ::blocked (deref w 5000 ::blocked))))
           (is (false? (await-value #(mutex/held? (:cache-lock store)) false 2000)))
           (Thread/sleep 50)
           (is (= :new (frontend-value frontend :k)))
           (is (= :new (k/get store :k nil sync-opts))))))))

#?(:clj
   (deftest a-fill-that-fails-evicts-what-it-wrote
     (testing "a fill whose frontend write lands and then fails leaves no value
               behind: nothing checked it after the write"
       (let [armed (atom true)
             {:keys [frontend backend store]}
             (hooked-store :write-through
                           {:after-assoc-in (fn [kv]
                                              (when (and (= [:k] kv) (compare-and-set! armed true false))
                                                (throw (ex-info "fill write failed" {}))))}
                           {})]
         (k/assoc backend :k :v sync-opts)
         (is (thrown? Exception (k/get store :k nil (assoc sync-opts :await-read-through? true))))
         (is (= ::absent (frontend-value frontend :k)))
         (is (= :v (k/get store :k nil sync-opts)))))))
