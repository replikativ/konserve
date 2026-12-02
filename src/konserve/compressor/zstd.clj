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
  and an XXH64 checksum, compressed and decompressed in one call. Everything
  else is read through a stream: frames that earlier versions wrote through
  zstd-jni's streaming writer (no content size), input the one-shot decoder
  does not take (concatenated or skippable frames), and frames declaring a size
  implausible for their length."
  (:require [konserve.protocols :refer [PStoreSerializer -serialize -deserialize]])
  (:import [org.replikativ.zstd ZstdJavaCompressor ZstdJavaDecompressor ZstdJavaInputStream]
           [java.io ByteArrayInputStream ByteArrayOutputStream InputStream OutputStream]
           [java.util.concurrent ArrayBlockingQueue]))

(def ^:private ^ZstdJavaCompressor compressor
  ;; thread-safe: it pools its contexts
  (ZstdJavaCompressor.))

(def ^:private ^ArrayBlockingQueue decompressors
  ;; A decompressor keeps per-call state (about 135 KB), so each call takes
  ;; its own; at most this many stay pooled.
  (ArrayBlockingQueue. (max 4 (* 2 (.availableProcessors (Runtime/getRuntime))))))

(defn- one-shot-limit
  "The largest declared size decompressed in one call for `n` bytes of input.
  The size field is not covered by the checksum, so a corrupted one must not
  decide an allocation: above this, the stream decoder runs, which allocates
  as it goes."
  ^long [^long n]
  (max (bit-shift-left 1 20) (* 64 n)))

(defn- decompress
  "The content of `in` decompressed in one call, or nil when that does not
  apply and the caller should stream: no declared size, an implausible one,
  or input the one-shot decoder rejects (concatenated or skippable frames --
  and corrupt input, which the stream then rejects with its own error)."
  ^bytes [^bytes in]
  (let [^ZstdJavaDecompressor d (or (.poll decompressors) (ZstdJavaDecompressor.))]
    (try
      (let [n (try (.getDecompressedSize d in 0 (alength in))
                   (catch RuntimeException _ -1))]
        (when (and (<= 0 n) (<= n (one-shot-limit (alength in))))
          (let [out (byte-array n)]
            (try
              (when (== n (.decompress d in 0 (alength in) out 0 (alength out)))
                out)
              (catch RuntimeException _ nil)))))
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
