(ns konserve.gc-drain-test
  "A caller may release its collection guard as soon as sweep! returns or throws."
  (:require [clojure.core.async :as a]
            [clojure.main :as main]
            [clojure.test :refer [deftest is testing]]
            [konserve.core :as k]
            [konserve.gc :as gc]
            [konserve.memory :refer [new-mem-store]]
            [konserve.utils :as utils])
  (:import [java.util.concurrent RejectedExecutionException]))

(defn- cutoff [] (java.util.Date. (inc (inst-ms (utils/now)))))

(defn- fixture []
  (let [store (new-mem-store (atom {}) {:sync? true})]
    (doseq [key [:a :b :c]] (k/assoc store key :old {:sync? true}))
    store))

(defn- dispatch-failure [sync?]
  (let [store (fixture)
        started (promise)
        resume (promise)
        finished (promise)
        rejected (promise)
        reject (RejectedExecutionException. "second submission")
        calls (atom 0)
        submit future-call
        delete @#'gc/delete-one!
        gate (fn [f]
               (deliver started true)
               @resume
               (try (f) (finally (deliver finished true))))
        fail! (fn [] (deliver rejected true) (throw reject))
        run (future
              (let [caller (Thread/currentThread)]
                (try
                  (if sync?
                    (with-redefs [future-call
                                  (fn [f]
                                    (cond
                                      (not (identical? caller (Thread/currentThread))) (submit f)
                                      (= 1 (swap! calls inc)) (submit #(gate f))
                                      :else (fail!)))]
                      (gc/sweep! store #{} (cutoff) 10 {:sync? true :concurrency 3}))
                    (with-redefs-fn
                      {#'gc/delete-one! (fn [& args]
                                          (if (= 1 (swap! calls inc))
                                            (a/thread (gate #(a/<!! (apply delete args))))
                                            (fail!)))}
                      #(a/<!! (gc/sweep! store #{} (cutoff) 10 {:concurrency 3}))))
                  (catch Throwable e e))))]
    (try
      (is (= true (deref started 5000 nil)))
      (is (= true (deref rejected 5000 nil)))
      (is (= :waiting (deref run 100 :waiting)))
      (finally (deliver resume true)))
    (let [error (deref run 5000 :timeout)]
      (is (and (instance? Throwable error) (identical? reject (main/root-cause error)))))
    (is (= true (deref finished 5000 nil)))
    (is (= 2 @calls) "never submit the third delete")
    (is (= 2 (count (k/keys store {:sync? true}))))))

(deftest partial-submission-drains-earlier-deletes
  (testing "JVM future rejection" (dispatch-failure true))
  (testing "failure to obtain a delete channel" (dispatch-failure false)))

(deftest interruption-does-not-abandon-a-future
  (let [store (fixture)
        started (promise)
        resume (promise)
        caller (promise)
        delete @#'gc/delete-one!
        calls (atom 0)]
    (with-redefs-fn
      {#'gc/delete-one! (fn [& args]
                          (swap! calls inc)
                          (deliver started true)
                          @resume
                          (apply delete args))}
      (fn []
        (let [run (future
                    (deliver caller (Thread/currentThread))
                    (try
                      (gc/sweep! store #{} (cutoff) 10 {:sync? true :concurrency 1})
                      (catch InterruptedException _ [:interrupted (Thread/interrupted)])))]
          (try
            (is (= true (deref started 5000 nil)))
            (.interrupt ^Thread @caller)
            (is (= :waiting (deref run 100 :waiting)))
            (finally (deliver resume true)))
          (is (= [:interrupted true] (deref run 5000 :timeout)))
          (is (= 1 @calls))
          (is (= 2 (count (k/keys store {:sync? true})))))))))

(deftest an-unanswered-delete-still-drains-the-next
  (let [store (fixture)
        first-answer (a/chan)
        second-answer (a/chan)
        submitted (promise)
        i (atom 0)]
    (with-redefs-fn
      {#'gc/delete-one! (fn [& _]
                          (case (swap! i inc)
                            1 first-answer
                            2 (do (deliver submitted true) second-answer)))}
      (fn []
        (let [run (future (a/<!! (gc/sweep! store #{} (cutoff) 10 {:concurrency 2})))]
          (try
            (is (= true (deref submitted 5000 nil)))
            (a/close! first-answer)
            (is (= :waiting (deref run 100 :waiting)))
            (finally (a/close! second-answer)))
          (is (= :konserve/sweep-unanswered-delete
                 (:type (ex-data (deref run 5000 nil)))))
          (is (= 2 @i)))))))
