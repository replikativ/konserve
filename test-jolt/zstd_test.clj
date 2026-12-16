(ns zstd-test
  "Compressor byte 2 on Jolt (libzstd through jolt.ffi): reading what the JVM,
  ClojureScript and konserve's earlier zstd-jni writer produced, and writing
  frames that declare their size and checksum."
  (:require [clojure.test :refer [deftest is testing run-tests]]
            [konserve.compressor :as c]
            [konserve.compressor.zstd :as zstd]
            [konserve.protocols :as p]
            [konserve.serializers :as ser])
  (:import [java.io ByteArrayInputStream ByteArrayOutputStream]
           [java.util Arrays Base64]))

(defn- unbase64 ^bytes [^String s] (.decode (Base64/getDecoder) s))

(defn- compressor [] (c/zstd-compressor (ser/fressian-serializer)))

(defn- frame-of [c v]
  (let [baos (ByteArrayOutputStream.)]
    (p/-serialize c baos (atom {}) v)
    (.toByteArray baos)))

(defn- read-frame [c ^bytes frame]
  (p/-deserialize c (atom {}) (ByteArrayInputStream. frame)))

(def ^:private raw-bytes-serializer
  (reify p/PStoreSerializer
    (-serialize [_ out _ v] (.write ^java.io.OutputStream out ^bytes v 0 (alength ^bytes v)))
    (-deserialize [_ _ in] (.readAllBytes ^java.io.InputStream in))))

(def ^:private zstd-java-frame
  ;; written by the JVM compressor (zstd-java 0.1.15): content size and checksum
  "KLUv/WQkA20QAPZlfywQqCuCABSbwEqjDocLBsMwDMNwTDKNeFRZzc/LhmF4gCpVVVVVVVVVmplKGYgAZgBoAJeYxCMW8f4hBvGHPdxhDm9YwxnG8IUtXGEKT1jCESA8cNCAwQIFCRAcMFCAwAABAQAYFhIOCgYC/vn18e3p5eHd2dXRzcnFwb25tbGtqaWhnZmVkY2JNcPAvry6uLa0Cpcr0Sl9vMx8Wq7V6aH0kNFQMQqdFKNKIho+ndHoImTkGHWtTpuYlAF/2ctd5vKWtZxlLF/ZylWm8pSlHGUoP9nJTWbykpWcZCQf2chFJvKQhRxkIP/Yxz3m8Y51nOPJJcdx5NJvHB065DZ+3PHnNaZx44wvPmMZx9i54okjfjiMX+ziFrN4xSpOMYpPbCKPGnNRhxrUn/Z0pzm9aeqazjSmL325pSttOaUnLelIQ/rRjm40oxet6EQjev3Qhp5eaEIPWtCBBvSfK/cz5X3m8571nGc839nOdabznOUcZzi/2c1tZvOa1ZxmNJ/ZzGUm85jFHGYwAXmVS4UqRqGTl6tTCumEPh0bm9R12mi5VqeEO7iCG7iA+7d+27d8u7d6m7d4e7d2W7d0O7dyG7dw+7Zu27Zsu7Zqm7Zoe7ZmW7ZkO7Zi29ywBduv9dqu5dqt1dpZyzrWsH61q1vN6uqrVnWqUX1qU5c6c1IBAwC2LErkfEILkFWkAR619Gs=")

(def ^:private zstd-jni-frame
  ;; written by konserve's earlier zstd-jni compressor: a stream frame with no
  ;; content size and no checksum
  "KLUv/QBYsQMAwOrK983gbGVnYWN54yJ3cml0dGVuIGJ5IHRoZSB6c3RkLWpuaSBjb21wcmVzc29yyvfN227sKAABAgMEBQYHCAkKCwwNDg8QERITFBUWFxgZGhscHR4fICEiIyQlJifK983ba8rN4whrb25zZXJ2Zc3eenN0ZA==")

(def ^:private raw-block-frame
  ;; uncompressed (raw) blocks with a checksum
  "KLUv/SRBCQIAwOjK983jCndyaXR0ZW4tYnnjDWNsb2p1cmVzY3JpcHTK983bbu/ecHZlYwIUAAECAwQFBgcICQoLDA0ODxAREhNRzbQu")

(deftest byte-2-is-the-libzstd-compressor
  (is (= c/zstd-compressor (get c/byte->compressor 2)))
  (is (instance? konserve.compressor.zstd.ZstdCompressor (compressor))))

(deftest reads-what-other-writers-wrote
  (testing "zstd-java frames"
    (is (= {:written-by "zstd-java" :n (vec (range 300)) :k :konserve/zstd
            :s (apply str (repeat 50 "konserve "))}
           (read-frame (compressor) (unbase64 zstd-java-frame)))))
  (testing "sizeless stream frames from the earlier zstd-jni compressor"
    (let [frame (unbase64 zstd-jni-frame)]
      (is (zero? (aget frame 4)) "the fixture really is a sizeless frame")
      (is (= {:legacy "written by the zstd-jni compressor" :n (range 40) :k :konserve/zstd}
             (read-frame (compressor) frame)))))
  (testing "raw-block frames"
    (is (= {:written-by "clojurescript" :n (vec (range 20))}
           (read-frame (compressor) (unbase64 raw-block-frame))))))

(deftest reads-concatenated-and-skippable-frames
  (let [c (c/zstd-compressor raw-bytes-serializer)
        a (byte-array (map byte (range 100)))
        b (byte-array (map byte (range 50 120)))
        fa (frame-of c a) fb (frame-of c b)
        ;; a skippable frame: magic 0x184D2A50, a 4-byte length, the payload
        skip (byte-array (concat [0x50 0x2A 0x4D 0x18 3 0 0 0] [1 2 3]))
        legacy (unbase64 zstd-jni-frame)]
    (testing "two frames with sizes"
      (is (= (concat a b) (seq (read-frame c (byte-array (concat fa fb)))))))
    (testing "a skippable frame between them"
      (is (= (concat a b) (seq (read-frame c (byte-array (concat fa skip fb)))))))
    (testing "a sizeless frame among them: the stream decoder"
      (let [legacy-content (read-frame c legacy)]
        (is (= (concat a legacy-content b)
               (seq (read-frame c (byte-array (concat fa legacy fb))))))))))

(deftest writes-frames-with-size-and-checksum
  (let [v (vec (for [i (range 500)] {:person/name (str "person-" i) :person/city "Berlin"}))
        frame (frame-of (compressor) v)
        fhd (aget frame 4)]
    (is (= [0x28 -75 0x2f -3] (vec (take 4 frame))) "zstd magic")
    (is (pos? (bit-and fhd 0x04)) "checksum flag")
    (is (or (pos? (bit-and fhd 0xC0)) (pos? (bit-and fhd 0x20))) "content size present")
    (is (= v (read-frame (compressor) frame)))
    (let [raw (frame-of (c/null-compressor (ser/fressian-serializer)) v)]
      (is (< (alength frame) (/ (alength raw) 4)) "actually compressed"))
    (testing "a flipped byte in the body is rejected"
      (let [bad (aclone frame) i (quot (alength bad) 2)]
        (aset bad i (unchecked-byte (bit-xor (aget bad i) 0x55)))
        (is (thrown? Exception (read-frame (compressor) bad)))))
    (testing "a truncated frame is rejected, with and without its size"
      (is (thrown? Exception (read-frame (compressor) (Arrays/copyOf frame (- (alength frame) 10)))))
      (let [legacy (unbase64 zstd-jni-frame)]
        (is (thrown? Exception (read-frame (compressor) (Arrays/copyOf legacy (- (alength legacy) 5)))))))))

(deftest exact-sizes
  (testing "the content-size field widths and the 128 KiB block boundary"
    (let [c (c/zstd-compressor raw-bytes-serializer)]
      (doseq [n [0 1 200 255 256 1000 65791 65792 131072 131073 300000]]
        (let [b (byte-array n)]
          (dotimes [i n] (aset b i (unchecked-byte (mod (* i 7) 251))))
          (is (Arrays/equals b ^bytes (read-frame c (frame-of c b))) (str n " bytes")))))))

(deftest distrusts-a-corrupted-size
  (testing "a declared size of 2 GiB is not allocated: the frame is streamed and
            the blocks and checksum decide"
    (let [frame (frame-of (compressor) (vec (range 100000)))
          fhd (aget frame 4)
          fcf (bit-and (bit-shift-right fhd 6) 3)
          at (+ 5 (if (pos? (bit-and fhd 0x20)) 0 1))]
      (is (= 2 fcf) "a 4-byte size field")
      (doseq [[i b] (map-indexed vector [0xF0 0xFF 0xFF 0x7F])]
        (aset frame (+ at i) (unchecked-byte b)))
      (is (contains? #{::rejected (vec (range 100000))}
                     (try (read-frame (compressor) frame) (catch Exception _ ::rejected)))))))

(defn- patterned ^bytes [n seed]
  (let [b (byte-array n)]
    (dotimes [i n] (aset b i (unchecked-byte (mod (+ seed (* i 7) (quot i 1000)) 251))))
    b))

(deftest streams-across-output-chunks
  (testing "concatenated frames are streamed, a 128 KiB output chunk at a time:
            large ones, and one whose content exactly fills a chunk"
    (let [c (c/zstd-compressor raw-bytes-serializer)]
      (doseq [[na nb] [[300000 300000] [131072 5] [131072 131072]]]
        (let [a (patterned na 1) b (patterned nb 2)]
          (is (Arrays/equals (byte-array (concat a b))
                             ^bytes (read-frame c (byte-array (concat (frame-of c a) (frame-of c b)))))
              (str na " + " nb " bytes")))))))

(deftest writes-are-verified
  (is (true? c/*verify-zstd-writes*) "on by default")
  (with-redefs [zstd/decompress-all (fn [_] (byte-array 3))]
    (let [e (try (frame-of (compressor) {:a 1}) nil
                 (catch clojure.lang.ExceptionInfo e e))]
      (is (= :konserve/zstd-verification-failed (:type (ex-data e)))))
    (alter-var-root #'c/*verify-zstd-writes* (constantly false))
    (try
      (is (pos? (alength ^bytes (frame-of (compressor) {:a 1}))) "off: written without the check")
      (finally (alter-var-root #'c/*verify-zstd-writes* (constantly true))))))

(deftest without-libzstd-the-error-is-typed
  (is (true? (zstd/available?)))
  (is (= #{:none :zstd} (c/available-compressors))
      "stores report zstd where libzstd loads, so new data may choose it")
  (with-redefs [zstd/native-zstd (delay {:error (ex-info "libzstd did not load" {})})]
    (is (false? (zstd/available?)))
    (is (= #{:none} (c/available-compressors)))
    (doseq [f [#(frame-of (compressor) {:a 1})
               #(read-frame (compressor) (unbase64 zstd-java-frame))]]
      (let [e (try (f) nil (catch clojure.lang.ExceptionInfo e e))]
        (is (= {:type :konserve/unsupported-compressor :compressor :zstd} (ex-data e)))))))

(defn -main [& _]
  (let [{:keys [fail error]} (run-tests 'zstd-test)]
    (System/exit (if (zero? (+ fail error)) 0 1))))
