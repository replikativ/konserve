(ns konserve.compressor-test
  "Compressors, through real bytes and a real store.

  Two things here are durable-format assertions rather than behaviour tests:
  the compressor id lives in every blob header, and LZ4 byte 1 must keep
  meaning exactly what it meant before its writer switched to the high
  compressor."
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest testing is]]
            [konserve.compressor :as c]
            [konserve.core :as k]
            [konserve.filestore :refer [connect-fs-store delete-store]]
            [konserve.protocols :as p]
            [konserve.serializers :as ser])
  (:import [java.io ByteArrayInputStream ByteArrayOutputStream]
           [java.util Base64]
           [net.jpountz.lz4 LZ4FrameInputStream LZ4FrameOutputStream]))

(defn- round-trip
  "Serialize through `compressor` and read the bytes back."
  [compressor v]
  (let [baos (ByteArrayOutputStream.)]
    (p/-serialize compressor baos (atom {}) v)
    [(count (.toByteArray baos))
     (p/-deserialize compressor (atom {})
                     (ByteArrayInputStream. (.toByteArray baos)))]))

(def ^:private payload
  ;; Repetitive the way serialized data actually is: the same keys over and
  ;; over. A random payload would measure nothing about a compressor.
  (vec (for [i (range 500)]
         {:person/name (str "person-" i)
          :person/city "Berlin"
          :person/role :engineer
          :person/tx (+ 536870912 i)})))

(deftest compressor-ids-are-durable
  (testing "the id is written into every blob header, so it must be stable and
            a new compressor must take the next free id rather than reuse one"
    (is (= 3 (count c/byte->compressor)))
    (is (= c/null-compressor (get c/byte->compressor 0)))
    (is (some? (get c/byte->compressor 1)) "LZ4 keeps byte 1")
    (is (= c/zstd-compressor (get c/byte->compressor 2)) "zstd is byte 2, not 1")))

(deftest lz4-resolves-on-graalvm
  (testing "konserve's native-image? test checked only whether
            org.graalvm.nativeimage.ImageInfo was on the classpath. That class
            ships with every GraalVM JDK, not just image builds, so on GraalVM
            byte 1 resolved to the UNSUPPORTED lz4 stub -- writing threw an NPE
            from create-header (nil compressor id) and reading an existing lz4
            blob threw outright. LZ4 was broken in both directions on a whole
            JDK family, silently.

            Assert the round trip through the id map, which is what actually
            broke, rather than that the constructor exists."
    (is (= 1 (get c/compressor->byte (c/get-compressor :lz4)))
        "the lz4 constructor must be findable in the inverted id map")
    (is (= 2 (get c/compressor->byte (c/get-compressor :zstd))))
    (is (= 0 (get c/compressor->byte (c/get-compressor :none))))))

(deftest lz4-byte-1-still-means-lz4-frame
  (testing "byte 1 is LZ4 Frame and must stay readable across versions. Asserted
            against a frame built by the convenience constructor rather than by
            round-tripping our own writer, so a change to how we WRITE cannot
            quietly make older blobs unreadable."
    (let [raw (.getBytes (apply str (repeat 500 "repeated-chunk ")))
          old-frame (let [baos (ByteArrayOutputStream.)
                          o (LZ4FrameOutputStream. baos)]
                      (.write o raw) (.close o) (.toByteArray baos))
          ;; fressian, not string: the string serializer binds *out* and needs a
          ;; Writer, while a compressor hands its wrapped OutputStream through.
          via-konserve (let [baos (ByteArrayOutputStream.)]
                         (p/-serialize (c/lz4-compressor (ser/fressian-serializer))
                                       baos (atom {}) "x")
                         (.toByteArray baos))]
      (testing "a frame written the OLD way still decompresses"
        (let [in (LZ4FrameInputStream. (ByteArrayInputStream. old-frame))
              out (ByteArrayOutputStream.)]
          (.transferTo in out)
          (is (= (seq raw) (seq (.toByteArray out))))))
      (testing "and what konserve writes now is readable by the same reader"
        (is (= "x" (p/-deserialize (c/lz4-compressor (ser/fressian-serializer))
                                   (atom {})
                                   (ByteArrayInputStream. via-konserve))))))))

(deftest lz4-reads-blobs-written-by-lz4-java-1-8-0
  (testing "konserve moved from org.lz4/lz4-java 1.8.0 to at.yawk.lz4/lz4-java.
            These bytes were written through konserve's LZ4 compressor and the
            Fressian serializer on konserve 0.9.414, i.e. by lz4-java 1.8.0
            (one frame block, and several), and must keep reading."
    (let [fixture (edn/read-string (slurp (io/resource "konserve/fixtures/lz4_java_1_8_0.edn")))
          read-back (fn [k]
                      (p/-deserialize (c/lz4-compressor (ser/fressian-serializer))
                                      (atom {})
                                      (ByteArrayInputStream.
                                       (.decode (Base64/getDecoder) ^String (get fixture k)))))]
      (is (= payload (read-back :maps)))
      (is (= (apply str (repeat 20000 "repeated-chunk ")) (read-back :multi-block))))))

(deftest zstd-is-always-available-on-the-jvm
  (testing "zstd-java is a regular dependency, required statically -- so it
            is compiled into native images too -- and byte 2 is the real
            compressor, not the unsupported stub"
    (is (= "konserve.compressor.zstd.ZstdCompressor"
           (.getName (class (c/zstd-compressor (ser/fressian-serializer))))))))

(def ^:private zstd-jni-frame
  ;; What the zstd-jni compressor (konserve before zstd-java) wrote for
  ;; {:legacy "written by the zstd-jni compressor" :n (range 40) :k :konserve/zstd}
  ;; through fressian: a frame from a streaming writer, so it declares no
  ;; content size (frame header descriptor 0x00) and has no checksum.
  "KLUv/QBYsQMAwOrK983gbGVnYWN54yJ3cml0dGVuIGJ5IHRoZSB6c3RkLWpuaSBjb21wcmVzc29yyvfN227sKAABAgMEBQYHCAkKCwwNDg8QERITFBUWFxgZGhscHR4fICEiIyQlJifK983ba8rN4whrb25zZXJ2Zc3eenN0ZA==")

(deftest zstd-reads-frames-written-by-zstd-jni
  (testing "stores written before the switch to zstd-java stay readable: their
            frames carry no content size, so they take the streaming path"
    (let [frame (.decode (Base64/getDecoder) ^String zstd-jni-frame)]
      (is (zero? (aget frame 4)) "the fixture really is a sizeless stream frame")
      (is (= {:legacy "written by the zstd-jni compressor" :n (range 40) :k :konserve/zstd}
             (p/-deserialize (c/zstd-compressor (ser/fressian-serializer)) (atom {})
                             (ByteArrayInputStream. frame)))))))

(deftest zstd-reads-raw-block-frames
  (testing "a frame of uncompressed (raw) blocks with a checksum, as other zstd
            writers produce for incompressible data"
    (let [frame (.decode (Base64/getDecoder)
                         "KLUv/SRBCQIAwOjK983jCndyaXR0ZW4tYnnjDWNsb2p1cmVzY3JpcHTK983bbu/ecHZlYwIUAAECAwQFBgcICQoLDA0ODxAREhNRzbQu")]
      (is (= {:written-by "clojurescript" :n (vec (range 20))}
             (p/-deserialize (c/zstd-compressor (ser/fressian-serializer)) (atom {})
                             (ByteArrayInputStream. frame)))))))

(defn- zstd-frame [v]
  (let [baos (ByteArrayOutputStream.)]
    (p/-serialize (c/zstd-compressor (ser/fressian-serializer)) baos (atom {}) v)
    (.toByteArray baos)))

(defn- zstd-read [^bytes frame]
  (p/-deserialize (c/zstd-compressor (ser/fressian-serializer)) (atom {})
                  (ByteArrayInputStream. frame)))

(deftest zstd-reads-concatenated-frames
  (testing "concatenated frames are valid zstd that the one-shot decoder
            rejects, so they are streamed. (Skippable frames are not read on
            the JVM yet: zstd-java's stream decoder does not skip them.)"
    (let [a (zstd-frame {:first 1}) b (zstd-frame {:second 2})]
      (is (= {:first 1} (zstd-read (byte-array (concat a b))))
          "fressian reads the first value of the concatenated content"))))

(deftest zstd-distrusts-a-corrupted-size
  (testing "the content-size field is outside the checksum. Set to 2 GiB, it
            used to be allocated before decoding and ended in an
            OutOfMemoryError. Now such a frame is streamed: the blocks and the
            checksum decide, and the result is the value or an exception"
    (let [frame (zstd-frame (vec (range 100000)))
          fhd (aget frame 4)
          fcf (bit-and (bit-shift-right fhd 6) 3)
          at (+ 5 (if (pos? (bit-and fhd 0x20)) 0 1))]
      (is (= 2 fcf) "a 4-byte size field")
      (doseq [[i b] (map-indexed vector [0xF0 0xFF 0xFF 0x7F])]
        (aset frame (+ at i) (unchecked-byte b)))
      (is (contains? #{::rejected (vec (range 100000))}
                     (try (zstd-read frame) (catch Exception _ ::rejected)))))))

(defn- stale-huffman-input
  "Three 128 KiB blocks on which zstd-java 0.1.13 (and aircompressor 3.16) wrote
  a frame no decoder accepts: block 1 builds a Huffman table but is stored raw,
  block 3 then reused that table. Generated with mulberry32, seed 7, as in
  zstd-java's compat test (replikativ/zstd-java#1)."
  ^bytes []
  (let [s (atom (int 7))
        imul (fn [a b] (unchecked-int (unchecked-multiply (long a) (long b))))
        u>>> (fn [x n] (unchecked-int (unsigned-bit-shift-right (bit-and (long x) 0xffffffff) n)))
        rand (fn []
               (let [s' (swap! s #(unchecked-int (+ (long %) 0x6d2b79f5)))
                     t (imul (bit-xor s' (u>>> s' 15)) (bit-or 1 s'))
                     t (bit-xor (unchecked-int (+ t (imul (bit-xor t (u>>> t 7)) (bit-or 61 t)))) t)]
                 (/ (double (bit-and (bit-xor t (u>>> t 14)) 0xffffffff)) 4294967296.0)))
        block 131072
        b (byte-array (* 3 block))]
    (dotimes [i block]
      (aset b i (unchecked-byte (if (< (rand) 0.15961) (long (Math/floor (* (rand) 16))) (long (Math/floor (* (rand) 256)))))))
    (dotimes [i 600]
      (aset b (+ (* 2 block) i) (unchecked-byte (long (Math/floor (* (Math/pow (rand) 3) 256))))))
    b))

(def ^:private raw-bytes-serializer
  ;; writes a byte array as it is, so the compressor sees exactly these bytes
  (reify p/PStoreSerializer
    (-serialize [_ out _ v] (.write ^java.io.OutputStream out ^bytes v))
    (-deserialize [_ _ in] (.readAllBytes ^java.io.InputStream in))))

(deftest zstd-writes-decodable-frames-for-large-values
  (testing "values over 256 KiB with a nearly incompressible block: zstd-java
            0.1.13 wrote an undecodable frame for this input (data loss);
            0.1.14 discards the table of a block it stores raw"
    (let [b (stale-huffman-input)
          c (c/zstd-compressor raw-bytes-serializer)
          baos (ByteArrayOutputStream.)]
      (p/-serialize c baos (atom {}) b)
      (is (java.util.Arrays/equals b ^bytes (p/-deserialize c (atom {}) (ByteArrayInputStream. (.toByteArray baos))))))))

(deftest zstd-writes-are-verified
  (testing "a frame that does not decompress to what was compressed fails the
            write, so a compressor bug cannot lose data silently; the switch
            turns it off"
    (is (true? c/*verify-zstd-writes*) "on by default")
    (let [write #(let [baos (ByteArrayOutputStream.)]
                   (p/-serialize (c/zstd-compressor (ser/fressian-serializer)) baos (atom {}) {:a 1})
                   (.toByteArray baos))]
      (with-redefs [konserve.compressor.zstd/decompress-all (fn [_] (byte-array 3))]
        (let [e (try (write) nil (catch clojure.lang.ExceptionInfo e e))]
          (is (= :konserve/zstd-verification-failed (:type (ex-data e)))))
        (alter-var-root #'c/*verify-zstd-writes* (constantly false))
        (try
          (is (pos? (alength ^bytes (write))) "off: written without the check")
          (finally (alter-var-root #'c/*verify-zstd-writes* (constantly true))))))))

(deftest zstd-frames-declare-size-and-checksum
  (testing "a frame now carries its content size, so readers decompress it in
            one call, and an XXH64 checksum, so corruption is detected"
    (let [baos (ByteArrayOutputStream.)
          _ (p/-serialize (c/zstd-compressor (ser/fressian-serializer)) baos (atom {}) payload)
          frame (.toByteArray baos)
          fhd (aget frame 4)]
      (is (pos? (bit-and fhd 0x04)) "checksum flag")
      (is (or (pos? (bit-and fhd 0xC0)) (pos? (bit-and fhd 0x20))) "content size present")
      (testing "and a flipped byte in the compressed body is rejected"
        (let [bad (aclone frame)
              i (quot (alength bad) 2)]
          (aset bad i (unchecked-byte (bit-xor (aget bad i) 0x55)))
          (is (thrown? Exception
                       (p/-deserialize (c/zstd-compressor (ser/fressian-serializer)) (atom {})
                                       (ByteArrayInputStream. bad)))))))))

(deftest compressors-round-trip-and-actually-compress
  (doseq [[label compressor] [["null" (c/null-compressor (ser/fressian-serializer))]
                              ["lz4"  (c/lz4-compressor (ser/fressian-serializer))]
                              ["zstd" (c/zstd-compressor (ser/fressian-serializer))]]]
    (testing label
      (let [[n back] (round-trip compressor payload)]
        (is (= payload back) "value survives")
        (when-not (= "null" label)
          (let [[raw _] (round-trip (c/null-compressor (ser/fressian-serializer)) payload)]
            (is (< n (* 0.5 raw))
                (format "%s: %d B vs %d B uncompressed" label n raw))))))))

(deftest zstd-beats-lz4-on-serialized-data
  (testing "the reason byte 2 exists. zstd-3 is both smaller and faster than
            LZ4 here -- on one 512-datom blob, 2507 B in 69 us against lz4-hc's
            4767 B in 1602 us. That measurement is why :lz4 stayed the FAST
            compressor: whoever picks it wants speed, and ratio is what :zstd
            is for."
    (do
      (let [ser (ser/fressian-serializer)
            [lz4-n _] (round-trip (c/lz4-compressor ser) payload)
            [zstd-n _] (round-trip (c/zstd-compressor ser) payload)]
        (is (<= zstd-n lz4-n)
            (format "zstd %d B vs lz4-hc %d B" zstd-n lz4-n))))))

(deftest a-filestore-writes-the-compressor-id-it-was-given
  (testing "end to end: the id in the header on disk is the one selected, and
            the value reads back through it"
    ;; The selection path is :config {:compressor {:type kw}}, resolved through
    ;; konserve.compressor/get-compressor. Two earlier spellings of this test
    ;; silently produced header byte 0 -- the default null compressor -- and
    ;; still "passed" the round trip, which is why the header byte is asserted
    ;; rather than just the value coming back.
    (doseq [[label kw expected-byte] [["lz4" :lz4 1] ["zstd" :zstd 2]]]
      (let [dir (str (System/getProperty "java.io.tmpdir") "/konserve-compressor-" label)]
        (delete-store dir)
        (try
          (let [store (connect-fs-store dir :opts {:sync? true}
                                        :config {:compressor {:type kw}})]
            (k/assoc store "k" payload {:sync? true})
            (is (= payload (k/get store "k" nil {:sync? true})) label)
            (let [f (->> (file-seq (io/file dir))
                         (filter #(.isFile ^java.io.File %))
                         (filter #(re-find #"\.ksv$" (.getName ^java.io.File %)))
                         first)
                  head (byte-array 4)]
              (is (some? f) "a blob was written")
              (with-open [in (io/input-stream f)] (.read in head))
              (is (= expected-byte (aget head 2))
                  (str label ": header byte 2 is the compressor id"))))
          (finally (delete-store dir)))))))
