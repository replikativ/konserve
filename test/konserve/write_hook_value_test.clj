(ns konserve.write-hook-value-test
  "A write hook reports the key's whole value after a nested assoc-in, also
   for a store whose assoc-in does not return `[old new]`."
  (:require [clojure.test :refer [deftest is testing]]
            [konserve.core :as k]
            [konserve.memory :refer [new-mem-store]]
            [konserve.protocols :as p]))

(defrecord ^:private TrueStore [inner locks hooks]
  ;; delegates to `inner`; its assoc-in answers `true`, as the protocol allows
  p/PEDNKeyValueStore
  (-exists? [_ key opts] (p/-exists? inner key opts))
  (-get-meta [_ key opts] (p/-get-meta inner key opts))
  (-get-in [_ key-vec not-found opts] (p/-get-in inner key-vec not-found opts))
  (-update-in [_ key-vec meta-up-fn up-fn opts] (p/-update-in inner key-vec meta-up-fn up-fn opts))
  (-assoc-in [_ key-vec meta-up-fn val opts]
    (p/-assoc-in inner key-vec meta-up-fn val opts)
    true)
  (-dissoc [_ key opts] (p/-dissoc inner key opts))
  p/PWriteHookStore
  (-get-write-hooks [_] hooks))

(deftest a-nested-assoc-in-reports-the-whole-value
  (testing "the result is not [old new], so the value is read back under the
            key's lock"
    (let [store (->TrueStore (new-mem-store (atom {}) {:sync? true}) (atom {}) (atom {}))
          events (atom [])]
      (k/add-write-hook! store ::capture #(swap! events conj %))
      (k/assoc-in store [:root] {:a 1} {:sync? true})
      (k/assoc-in store [:root :b] 2 {:sync? true})
      (is (= {:a 1} (:value (first @events))) "a top-level write reports the value written")
      (is (= {:a 1 :b 2} (:value (second @events))) "a nested write reports the key's value"))))
