(ns konserve.compressor-zstd-test
  "Compressor byte 2 in ClojureScript: reading what the JVM writes, and writing
  frames every zstd decoder reads."
  (:require [cljs.test :refer [deftest is testing]]
            ["@replikativ/zstd" :as zstd]
            ["@replikativ/zstd/compress" :as zstd-compress]
            [konserve.compressor :as c]
            [konserve.protocols :as p]
            [konserve.serializers :as ser]))

(defn- unbase64 [s]
  (let [bin (js/atob s)
        out (js/Uint8Array. (.-length bin))]
    (dotimes [i (.-length bin)] (aset out i (.charCodeAt bin i)))
    out))

(defn- compressor [] (c/zstd-compressor (ser/fressian-serializer)))

(def ^:private zstd-java-frame
  ;; written by the JVM compressor (zstd-java 0.1.15): content size and checksum
  "KLUv/WQkA20QAPZlfywQqCuCABSbwEqjDocLBsMwDMNwTDKNeFRZzc/LhmF4gCpVVVVVVVVVmplKGYgAZgBoAJeYxCMW8f4hBvGHPdxhDm9YwxnG8IUtXGEKT1jCESA8cNCAwQIFCRAcMFCAwAABAQAYFhIOCgYC/vn18e3p5eHd2dXRzcnFwb25tbGtqaWhnZmVkY2JNcPAvry6uLa0Cpcr0Sl9vMx8Wq7V6aH0kNFQMQqdFKNKIho+ndHoImTkGHWtTpuYlAF/2ctd5vKWtZxlLF/ZylWm8pSlHGUoP9nJTWbykpWcZCQf2chFJvKQhRxkIP/Yxz3m8Y51nOPJJcdx5NJvHB065DZ+3PHnNaZx44wvPmMZx9i54okjfjiMX+ziFrN4xSpOMYpPbCKPGnNRhxrUn/Z0pzm9aeqazjSmL325pSttOaUnLelIQ/rRjm40oxet6EQjev3Qhp5eaEIPWtCBBvSfK/cz5X3m8571nGc839nOdabznOUcZzi/2c1tZvOa1ZxmNJ/ZzGUm85jFHGYwAXmVS4UqRqGTl6tTCumEPh0bm9R12mi5VqeEO7iCG7iA+7d+27d8u7d6m7d4e7d2W7d0O7dyG7dw+7Zu27Zsu7Zqm7Zoe7ZmW7ZkO7Zi29ywBduv9dqu5dqt1dpZyzrWsH61q1vN6uqrVnWqUX1qU5c6c1IBAwC2LErkfEILkFWkAR619Gs=")

(def ^:private zstd-jni-frame
  ;; written by konserve's earlier zstd-jni compressor: a stream frame with no
  ;; content size and no checksum
  "KLUv/QBYsQMAwOrK983gbGVnYWN54yJ3cml0dGVuIGJ5IHRoZSB6c3RkLWpuaSBjb21wcmVzc29yyvfN227sKAABAgMEBQYHCAkKCwwNDg8QERITFBUWFxgZGhscHR4fICEiIyQlJifK983ba8rN4whrb25zZXJ2Zc3eenN0ZA==")

(deftest reads-what-the-jvm-writes
  (testing "zstd-java frames"
    (is (= {:written-by "zstd-java" :n (vec (range 300)) :k :konserve/zstd
            :s (apply str (repeat 50 "konserve "))}
           (p/-deserialize (compressor) (atom {}) (unbase64 zstd-java-frame)))))
  (testing "and frames from the earlier zstd-jni compressor"
    (is (= {:legacy "written by the zstd-jni compressor" :n (range 40) :k :konserve/zstd}
           (p/-deserialize (compressor) (atom {}) (unbase64 zstd-jni-frame))))))

(def ^:private reference-zstd
  ;; node:zlib carries the reference library from Node 22.15; absent in browsers
  (when (exists? js/require)
    (let [zlib (try (js/require "zlib") (catch :default _ nil))]
      (when (and zlib (.-zstdDecompressSync zlib)) zlib))))

(deftest writes-standard-frames
  (testing "round trips across the content-size field widths (1, 2 and 4 bytes)
            and the 128 KiB block boundary"
    (doseq [n [0 1 200 255 256 1000 65791 65792 131072 131073 300000]]
      (let [v (apply str (repeat n "x"))
            frame (p/-serialize (compressor) nil (atom {}) v)]
        (is (= [0x28 0xb5 0x2f 0xfd] (vec (js/Array.from (.subarray frame 0 4)))) "zstd magic")
        (is (= v (p/-deserialize (compressor) (atom {}) frame)) (str n " chars"))
        (when reference-zstd
          (is (= (vec (js/Array.from (p/-serialize (ser/fressian-serializer) nil (atom {}) v)))
                 (vec (js/Array.from (.zstdDecompressSync reference-zstd frame))))
              (str n " chars: the reference library reads the frame"))))))
  (testing "the checksum catches corruption"
    (let [frame (p/-serialize (compressor) nil (atom {}) {:a (vec (range 100))})
          i (quot (.-length frame) 2)]
      (aset frame i (bit-xor (aget frame i) 0x55))
      (is (thrown? js/Error (p/-deserialize (compressor) (atom {}) frame))))))

(defn- base64 [^js b]
  (js/btoa (apply str (map #(js/String.fromCharCode %) (js/Array.from b)))))

(deftest writes-the-frames-the-jvm-writes
  (testing "@replikativ/zstd's compressor is a port of zstd-java's: the same
            bytes give the same frame on both platforms"
    (let [jvm-frame (unbase64 zstd-java-frame)
          content (zstd/decompress jvm-frame)]
      (is (= zstd-java-frame (base64 (zstd-compress/compress content)))))))

(deftest compresses-and-verifies
  (testing "ClojureScript writes compressed frames, verified by default"
    (is (true? c/*verify-zstd-writes*))
    (let [v (vec (repeat 2000 {:a 1 :b "konserve"}))
          raw (p/-serialize (ser/fressian-serializer) nil (atom {}) v)
          frame (p/-serialize (compressor) nil (atom {}) v)]
      (is (< (.-length frame) (/ (.-length raw) 10)) "actually compressed")
      (is (= v (p/-deserialize (compressor) (atom {}) frame))))))

(defn- bytes-serializer
  "Serializes a length n to n bytes, so frames of exact sizes can be written."
  []
  (reify p/PStoreSerializer
    (-serialize [_ _ _ n] (let [b (js/Uint8Array. n)] (dotimes [i n] (aset b i (mod (* i 7) 251))) b))
    (-deserialize [_ _ bytes] (.-length bytes))))

(deftest exact-frame-sizes
  (testing "the content-size field widths and the block boundary, at the frame
            itself rather than through a serializer's few bytes of framing"
    (doseq [n [0 1 255 256 65791 65792 131071 131072 131073 262144]]
      (let [c (c/zstd-compressor (bytes-serializer))
            frame (p/-serialize c nil (atom {}) n)]
        (is (= n (p/-deserialize c (atom {}) frame)) (str n " bytes"))
        (when reference-zstd
          (is (= n (.-length (.zstdDecompressSync reference-zstd frame)))
              (str n " bytes: the reference library reads the frame")))))))

(deftest needs-a-byte-serializer
  (testing "a serializer producing strings cannot be framed; that is a typed
            error, not a TypeError"
    (let [e (try (p/-serialize (c/zstd-compressor (ser/string-serializer)) nil (atom {}) {:a 1})
                 nil
                 (catch :default e e))]
      (is (= :konserve/unsupported-compressor (:type (ex-data e)))))))
