(ns konserve.write-hook-value-test
  "A write hook reports the key's whole value after a nested assoc-in, also
   for a store whose assoc-in does not return `[old new]`."
  (:require [clojure.core.async :as async :refer [<!! go]]
            [clojure.test :refer [deftest is testing]]
            [konserve.cache :as kc]
            [konserve.core :as k]
            [konserve.memory :refer [new-mem-store]]
            [konserve.protocols :as p]))

(defrecord ^:private OddStore [inner locks hooks assoc-result reads fail-reads?]
  ;; delegates to `inner`; its assoc-in answers `assoc-result`, which the
  ;; protocol allows, and it counts whole-key reads. `fail-reads?` makes reads
  ;; fail: :throw throws an AssertionError; asynchronously, :closed answers a
  ;; channel that closes empty and :deliver delivers the error as a value
  p/PEDNKeyValueStore
  (-exists? [_ key opts] (p/-exists? inner key opts))
  (-get-meta [_ key opts] (p/-get-meta inner key opts))
  (-get-in [_ key-vec not-found opts]
    (swap! reads inc)
    (case (when @fail-reads? (if (:sync? opts) :throw @fail-reads?))
      :throw (throw (AssertionError. "read failed"))
      :closed (doto (async/chan) async/close!)
      :deliver (go (AssertionError. "read failed"))
      (p/-get-in inner key-vec not-found opts)))
  (-update-in [_ key-vec meta-up-fn up-fn opts] (p/-update-in inner key-vec meta-up-fn up-fn opts))
  (-assoc-in [_ key-vec meta-up-fn val opts]
    (p/-assoc-in inner key-vec meta-up-fn val (assoc opts :sync? true))
    (if (:sync? opts) assoc-result (go assoc-result)))
  (-dissoc [_ key opts] (p/-dissoc inner key opts))
  p/PWriteHookStore
  (-get-write-hooks [_] hooks))

(defn- odd-store [assoc-result]
  (->OddStore (new-mem-store (atom {}) {:sync? true}) (atom {}) (atom {})
              assoc-result (atom 0) (atom false)))

(def ^:private sync-opts {:sync? true})

(deftest a-nested-assoc-in-reports-the-whole-value
  (doseq [[assoc-result leaf] [[true 2] [[:ok :receipt] 2] [[:ok {:b 2}] 2]
                               [[:ok {:b :konserve.core/no-path}] :konserve.core/no-path]]]
    (testing (str "with the result " (pr-str assoc-result) " the key is read back
              under its lock: the protocol does not define the result")
      (let [store (odd-store assoc-result)
            events (atom [])]
        (k/add-write-hook! store ::capture #(swap! events conj %))
        (k/assoc-in store [:root] {:a 1} sync-opts)
        (k/assoc-in store [:root :b] leaf sync-opts)
        (is (= {:a 1} (:value (first @events))) "a top-level write reports the value written")
        (is (= {:a 1 :b leaf} (:value (second @events))) "a nested write reports the key's value")))))

(deftest the-hook-value-never-fails-a-write
  (testing "a failed read-back (any throwable) is logged and that event not
            delivered; the committed write still succeeds"
    (let [store (odd-store true)
          events (atom [])]
      (k/add-write-hook! store ::capture #(swap! events conj %))
      (k/assoc-in store [:root] {:a 1} sync-opts)
      (reset! (:fail-reads? store) :throw)
      (is (= true (k/assoc-in store [:root :b] 2 sync-opts)))
      (is (= true (<!! (k/assoc-in store [:root :c] 3 {:sync? false}))) "async, thrown")
      (reset! (:fail-reads? store) :closed)
      (is (= true (<!! (k/assoc-in store [:root :d] 4 {:sync? false}))) "async, closed empty")
      (reset! (:fail-reads? store) :deliver)
      (is (= true (<!! (k/assoc-in store [:root :e] 5 {:sync? false}))) "async, error as a value")
      (reset! (:fail-reads? store) false)
      (is (= 1 (count @events)) "no event carried a wrong value")
      (is (= {:a 1 :b 2 :c 3 :d 4 :e 5} (k/get store :root nil sync-opts)))))
  (testing "without a registered hook nothing is read back"
    (let [store (odd-store true)]
      (k/assoc-in store [:root] {:a 1} sync-opts)
      (k/assoc-in store [:root :b] 2 sync-opts)
      (is (zero? @(:reads store))))))

(deftest konserve-cache-reports-the-whole-value
  (doseq [store [(kc/ensure-cache (new-mem-store (atom {}) sync-opts))
                 (kc/ensure-cache (odd-store [:ok :receipt]))]]
    (testing "konserve.cache's assoc-in reports the key's value, read back"
      (let [events (atom [])]
        (k/add-write-hook! store ::capture #(swap! events conj %))
        (kc/assoc-in store [:root] {:a 1} sync-opts)
        (kc/assoc-in store [:root :b] 2 sync-opts)
        (is (= {:a 1 :b 2} (:value (second @events)))))))
  (testing "a failed asynchronous read-back delivers no event"
    (doseq [mode [:closed :deliver]]
      (let [store (kc/ensure-cache (odd-store [:ok :receipt]))
            events (atom [])]
        (k/add-write-hook! store ::capture #(swap! events conj %))
        (kc/assoc-in store [:root] {:a 1} sync-opts)
        (reset! (:fail-reads? store) mode)
        (<!! (kc/assoc-in store [:root :b] 2 {:sync? false}))
        (reset! (:fail-reads? store) false)
        (is (= 1 (count @events)) (str mode))))))
