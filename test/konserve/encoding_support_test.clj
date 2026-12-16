(ns konserve.encoding-support-test
  "Asking a connected store which compressors it writes, and switching the one
  it writes new values with. Assertions are on the blob header, which is what
  a later reader dispatches on."
  (:require [clojure.test :refer [deftest testing is]]
            [konserve.core :as k]
            [konserve.store :as st]
            [konserve.tiered :as tiered])
  (:import [java.io File FileInputStream]))

(defn- fresh-dir [n]
  (let [d (str (System/getProperty "java.io.tmpdir") "/konserve-encsup-" n)]
    (when (.exists (File. d))
      (run! #(.delete ^File %) (reverse (file-seq (File. d)))))
    d))

(defn- compressor-bytes
  "The compressor byte of each blob in `dir`, by file name."
  [dir]
  (into {}
        (for [^File f (file-seq (File. dir))
              :when (and (.isFile f) (.endsWith (.getName f) ".ksv"))]
          (with-open [in (FileInputStream. f)]
            (let [b (byte-array 4)]
              (.read in b)
              [(.getName f) (bit-and (aget b 2) 0xff)])))))

(defn- file-config [dir id] {:backend :file :path dir :id id})

(deftest default-store-backends-answer
  (let [store (st/create-store (file-config (fresh-dir "file") (random-uuid)) {:sync? true})]
    (is (= #{:none :lz4 :zstd} (k/supported-compressors store))
        "a DefaultStore backend declares nothing and still answers")))

(deftest switching-the-compressor-applies-to-new-values
  (let [dir (fresh-dir "switch")
        id (random-uuid)
        store (st/create-store (file-config dir id) {:sync? true})
        _ (k/assoc store :before {:v (vec (range 200))} {:sync? true})
        before (compressor-bytes dir)
        zstore (k/assoc-compressor store :zstd)
        _ (k/assoc zstore :after {:v (vec (range 200))} {:sync? true})
        after (compressor-bytes dir)
        new-blob (first (remove (set (keys before)) (keys after)))]
    (testing "values written before keep their compressor"
      (is (= #{0} (set (vals before))))
      (is (= before (select-keys after (keys before)))))
    (testing "new values are written with the new one"
      (is (= 2 (get after new-blob))))
    (testing "a fresh connection with no compressor configured reads both"
      (let [s (st/connect-store (file-config dir id) {:sync? true})]
        (is (= {:v (vec (range 200))} (k/get s :before nil {:sync? true})))
        (is (= {:v (vec (range 200))} (k/get s :after nil {:sync? true})))))
    (testing "and :none switches back"
      (k/assoc (k/assoc-compressor zstore :none) :back {:v 1} {:sync? true})
      (is (= #{0 2} (set (vals (compressor-bytes dir))))))))

(deftest refusals
  (let [dir (fresh-dir "refuse")
        store (st/create-store (file-config dir (random-uuid)) {:sync? true})]
    (testing "an unknown compressor type"
      (is (= :konserve/unsupported-compressor
             (try (k/assoc-compressor store :brotli) nil
                  (catch clojure.lang.ExceptionInfo e (:type (ex-data e))))))))
  (let [mem (st/create-store {:backend :memory :id (random-uuid)} {:sync? true})]
    (testing "the memory store keeps values as they are"
      (is (= #{:none} (k/supported-compressors mem)))
      (is (identical? mem (k/assoc-compressor mem :none)))
      (is (= :konserve/unsupported-compressor
             (try (k/assoc-compressor mem :zstd) nil
                  (catch clojure.lang.ExceptionInfo e (:type (ex-data e))))))))
  (testing "a store that does not implement the protocol does not say"
    (let [opaque (reify Object)]
      (is (nil? (k/supported-compressors opaque)))
      (is (identical? opaque (k/assoc-compressor opaque :none)))
      (is (= :konserve/unsupported-compressor
             (try (k/assoc-compressor opaque :zstd) nil
                  (catch clojure.lang.ExceptionInfo e (:type (ex-data e)))))))))

(deftest tiered-follows-its-backend
  (let [dir (fresh-dir "tiered")
        id (random-uuid)
        cfg {:backend :tiered :id id
             :frontend-config {:backend :memory :id id}
             :backend-config (file-config dir id)}
        store (st/create-store cfg {:sync? true})]
    (is (= #{:none :lz4 :zstd} (k/supported-compressors store)))
    (let [z (k/assoc-compressor store :zstd)]
      (k/assoc z :x {:v (vec (range 200))} {:sync? true})
      (is (= #{2} (set (vals (compressor-bytes dir))))
          "the backend writes zstd; the memory frontend keeps values as they are")
      (is (= {:v (vec (range 200))} (k/get z :x nil {:sync? true}))))))

(deftest tiered-over-a-backend-that-does-not-say
  (testing "a backend without the protocol (konserve-lmdb, say) answers nil
            through the tiered store, takes :none and refuses compression"
    (let [front (st/create-store {:backend :memory :id (random-uuid)} {:sync? true})
          ts (tiered/connect-tiered-store front (reify Object) :opts {:sync? true})]
      (is (nil? (k/supported-compressors ts)))
      (is (some? (k/assoc-compressor ts :none)))
      (is (some? (k/assoc-compressor ts nil)))
      (is (= :konserve/unsupported-compressor
             (try (k/assoc-compressor ts :zstd) nil
                  (catch clojure.lang.ExceptionInfo e (:type (ex-data e)))))))))
