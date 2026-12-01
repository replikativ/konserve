(ns konserve.compressor.zstd
  "Zstandard compressor, compressor byte **2**, on zstd-java: a pure-Java zstd
  with no native binaries, so it is a regular dependency and byte 2 works on
  every JVM, including GraalVM native images.

  Why it exists alongside LZ4 (byte 1): the two occupy genuinely different
  points, and after measuring, nothing sensible sits between them.

  On one 512-datom konserve blob, encode time and resulting size:

      lz4 (fast)     fast, weak
      lz4-hc       1602 us -> 4767 B
      zstd-3         69 us -> 2507 B

  zstd-3 is 23x faster than lz4-hc AND roughly half the size, which is why
  konserve's LZ4 stays the FAST compressor rather than the high one: whoever
  selects :lz4 wants speed, and ratio is what this compressor is for. zstd-java
  has one level, which matches zstd's default level 3 in ratio.

  Each part (metadata, value) is one standard zstd frame with its content size
  and an XXH64 checksum, compressed and decompressed in one call. Frames that
  earlier versions wrote through zstd-jni's streaming writer carry no content
  size; those are read through a stream."
  (:require [konserve.protocols :refer [PStoreSerializer -serialize -deserialize]])
  (:import [org.replikativ.zstd ZstdJavaCompressor ZstdJavaDecompressor ZstdJavaInputStream]
           [java.io ByteArrayInputStream ByteArrayOutputStream InputStream OutputStream]
           [java.util.concurrent ConcurrentLinkedQueue]))

(def ^:private ^ZstdJavaCompressor compressor
  ;; thread-safe: it pools its contexts
  (ZstdJavaCompressor.))

(def ^:private ^ConcurrentLinkedQueue decompressors
  ;; a decompressor keeps per-call state, so each call takes its own
  (ConcurrentLinkedQueue.))

(defn- decompress
  "The content of the frame in `in`, or nil when the frame does not declare its
  size (written as a stream)."
  ^bytes [^bytes in]
  (let [^ZstdJavaDecompressor d (or (.poll decompressors) (ZstdJavaDecompressor.))]
    (try
      (let [n (.getDecompressedSize d in 0 (alength in))]
        (when-not (neg? n)
          (let [out (byte-array n)
                m (.decompress d in 0 (alength in) out 0 (alength out))]
            (when-not (== m n)
              (throw (ex-info "zstd frame decompressed to a different size than it declares"
                              {:declared n :actual m})))
            out)))
      (finally (.offer decompressors d)))))

(defrecord ZstdCompressor [serializer]
  PStoreSerializer
  (-deserialize [_ read-handlers bytes]
    (let [in (.readAllBytes ^InputStream bytes)]
      (-deserialize serializer read-handlers
                    (if-let [out (decompress in)]
                      (ByteArrayInputStream. out)
                      (ZstdJavaInputStream. (ByteArrayInputStream. in))))))
  (-serialize [_ bytes write-handlers val]
    (let [bos (ByteArrayOutputStream.)
          _ (-serialize serializer bos write-handlers val)
          raw (.toByteArray bos)
          out (byte-array (.maxCompressedLength compressor (alength raw)))
          n (.compress compressor raw 0 (alength raw) out 0 (alength out))]
      (.write ^OutputStream bytes out 0 n))))

(defn zstd-compressor
  "A zstd compressor wrapping `serializer`. The `level` arity is kept for
  compatibility and ignored: zstd-java compresses at one level."
  ([serializer] (->ZstdCompressor serializer))
  ([serializer _level] (->ZstdCompressor serializer)))
