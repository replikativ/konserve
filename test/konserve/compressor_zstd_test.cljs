(ns konserve.compressor-zstd-test
  "Compressor byte 2 in ClojureScript: reading what the JVM writes, and writing
  frames every zstd decoder reads."
  (:require [cljs.test :refer [deftest is testing]]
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
  ;; written by the JVM compressor (zstd-java): content size and checksum
  "KLUv/WQkA4URAPYliCMQyBUFzAQGxwYDDMMwvKQz84I1jAmAJUGPJEmSJEkYlmUjPY8AcQByAM1RHL1RGz3b1iiNzqiMxiiMvqiLtiiLrqiKpiiKnqiJliAxQkQIEB88dOCwQUMGDBcsVKAQOEFCBAgPHDRgsEBBAgSABwwUIDBAQAAAf359fHt6eXh3dnV0c3JxRbg3tza2NbUnnGtGjMoniMSOh8zEpaBScEngYBJpGNekUiTwaEwmlRRKkWsyE5fFYJoC3VM9zVM8vVM7rVM6nVM5jVM4fVM3bVM2XVM1TVM0PVMzLVMyHVMxDVMw/VIv7VIu3VItzVIsvVIrrVLDUumUSqmyUZossoWF0id10mOblEkJu6RKmqRIeqTGDtZIi1SwRDqkQhqkQPqjPtqjPLqjOgIV1mAF1l/11V7l1V3V1VxtFldv1VZrFbG0OquHldVYhdVXddVWZdVVVdVURdVTNVVmS5VUlx1VUQ1VUP1UT+1UTt1UTc1UTL1US61USp1USY1USH1UR21URl1URU1URD1UQy1UQh1UQQ1UQP1TP+1TPgGAnM4mcjCJNERkGpWFRuTRCWGxyVwSHjITlxLOCCeE88Hp4GxwMjgXnArOBCeCE/A8cBo4C5wEzgGngDPACeD8O/3OvpPv3Dv1zrwT77w77c66k+6cO+XOuLN4wp1vp9vZdrKda6fa+Tmt0hqt0PqsztqszJrYZVXWZEXWYzXWYiXWYQEDALYsSuR8QguQVaQBHrX0aw==")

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
