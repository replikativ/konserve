(ns konserve.write-hook-value-cljs-test
  "In ClojureScript anything can be thrown and any object delivered; a write
   hook must never report such a failed read-back as the key's value."
  (:require [cljs.core.async :refer [go <!]]
            [cljs.test :refer [async deftest is]]
            [konserve.core :as k]
            [konserve.memory :refer [new-mem-store]]
            [konserve.protocols :as p]))

(defrecord OddReadStore [inner locks hooks fail]
  ;; delegates to `inner`; once `fail` is set, a read throws or delivers it
  p/PEDNKeyValueStore
  (-exists? [_ key opts] (p/-exists? inner key opts))
  (-get-meta [_ key opts] (p/-get-meta inner key opts))
  (-get-in [_ key-vec not-found opts]
    (if-let [[how v] @fail]
      (if (= how :throw) (throw v) (go v))
      (p/-get-in inner key-vec not-found opts)))
  (-update-in [_ key-vec meta-up-fn up-fn opts] (p/-update-in inner key-vec meta-up-fn up-fn opts))
  (-assoc-in [_ key-vec meta-up-fn val opts] (p/-assoc-in inner key-vec meta-up-fn val opts))
  (-dissoc [_ key opts] (p/-dissoc inner key opts))
  p/PWriteHookStore
  (-get-write-hooks [_] hooks))

(deftest a-failed-read-back-is-never-a-hook-value
  (async done
         (go
           (doseq [[how v] [[:throw "a string"] [:throw false] [:deliver #js {:not "a value"}]]]
             (let [store (->OddReadStore (new-mem-store (atom {}) {:sync? true}) (atom {}) (atom {}) (atom nil))
                   events (atom [])]
               (k/add-write-hook! store ::capture #(swap! events conj %))
               (k/assoc-in store [:root] {:a 1} {:sync? true})
               (reset! (:fail store) [how v])
               (if (= how :throw)
                 (k/assoc-in store [:root :b] 2 {:sync? true})
                 (<! (k/assoc-in store [:root :b] 2 {:sync? false})))
               (reset! (:fail store) nil)
               (is (= 1 (count @events)) (str how " " (pr-str v)))
               (is (= {:a 1 :b 2} (k/get store :root nil {:sync? true})))))
           (done))))
