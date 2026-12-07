(ns memory-test
  (:require [clojure.core.async :as async]
            [clojure.test :refer [deftest is run-tests testing]]
            [konserve.core :as k]
            [konserve.secret :as secret]
            [konserve.secret.cbor :as transport]
            [konserve.impl.mutex :as mutex]))

(deftest public-memory-api
  (doseq [sync? [true false]]
    (let [opts {:sync? sync?}
          result (fn [op]
                   (let [v (if sync? op (async/<!! op))]
                     (if (instance? Throwable v) (throw v) v)))
          config {:backend :memory :id (random-uuid)}
          store (result (k/create-store config opts))]
      (try
        (result (k/assoc store :item 42 (assoc opts :expected-revision k/absent)))
        (is (= 42 (result (k/get store :item nil opts))))
        (is (= 42 (result (k/get (result (k/connect-store config opts)) :item nil opts))))
        (is (= :konserve/revision-mismatch
               (try
                 (result (k/assoc store :item 0 (assoc opts :expected-revision k/absent)))
                 nil
                 (catch Exception e (:type (ex-data e))))))
        (is (= 42 (result (k/get store :item nil opts))))
        (result (k/multi-assoc store [[:a 1] [:b 2]] opts))
        (is (= {:a 1 :b 2} (result (k/multi-get store [:a :b :missing] opts))))
        (result (k/multi-dissoc store [:a :b] opts))
        (is (= {} (result (k/multi-get store [:a :b] opts))))
        (finally (result (k/delete-store config opts)))))))

(deftest repeated-key-lock-releases
  (let [store {:locks (atom {})}]
    (dotimes [_ 16]
      (let [lock (k/get-lock store :key)]
        (try
          (is (true? (mutex/try-acquire! lock)))
          (is (nil? (mutex/release! lock)))
          (is (not (mutex/held? lock)))
          (finally (k/release-lock store :key)))))
    (is (empty? @(:locks store)))))

(deftest secret-values-on-jolt
  (let [literal (secret/secret "jolt-password")
        reference (secret/ref {:file "/credentials/test"})
        config {:password literal :reference reference}
        channel {:operation :create-database :encrypted? true :authenticated? true}]
    (is (= literal (secret/secret "jolt-password")))
    (is (not= literal (secret/secret "jolt-Password")))
    (is (= (hash literal) (hash (secret/secret "other"))))
    (is (= "#<Secret redacted>" (str literal) (pr-str literal)))
    (is (= literal (read-string "#konserve/secret \"jolt-password\"")))
    (testing "a decoded reference keeps its descriptor but is untrusted"
      (let [decoded (transport/decode-request (transport/encode-request config channel) channel)]
        (is (= literal (:password decoded)))
        (is (= (secret/data-ref {:file "/credentials/test"}) (:reference decoded)))
        (is (not (secret/trusted-ref? (:reference decoded))))
        (is (= ::secret/ref-not-approved
               (try (secret/reveal (:reference decoded))
                    (catch Exception e (:type (ex-data e))))))))))

(defn -main [& _]
  (let [{:keys [fail error]} (run-tests 'memory-test)]
    (shutdown-agents)
    (System/exit (if (zero? (+ fail error)) 0 1))))
