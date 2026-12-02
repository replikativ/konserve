(ns konserve.compressor
  (:require [konserve.protocols :refer [PStoreSerializer -serialize -deserialize]]
            [konserve.utils :refer [invert-map]]
            ;; Jolt reads :clj branches but has no Java classes, so it skips
            ;; the JVM compressor; :jolt has to come first.
            #?@(:jolt [] :clj [[konserve.compressor.zstd :as zstd-jvm]])
            #?(:cljs ["@replikativ/zstd" :as zstd]))
  #?(:clj (:import [net.jpountz.lz4 LZ4FrameOutputStream LZ4FrameInputStream])))

(defrecord NullCompressor [serializer]
  PStoreSerializer
  (-deserialize [_ read-handlers bytes]
    (-deserialize serializer read-handlers bytes))
  (-serialize [_ bytes write-handlers val]
    (-serialize serializer bytes write-handlers val)))

(defrecord UnsupportedLZ4Compressor [serializer]
  PStoreSerializer
  (-deserialize [_ _read-handlers bytes]
    (throw (ex-info "Unsupported LZ4 compressor." {:bytes bytes})))
  (-serialize [_ bytes _write-handlers _val]
    (throw (ex-info "Unsupported LZ4 compressor." {:bytes bytes}))))

(defrecord UnsupportedZstdCompressor [serializer]
  PStoreSerializer
  (-deserialize [_ _read-handlers _bytes]
    (throw (ex-info "zstd compressor unavailable on this platform"
                    {:type :konserve/unsupported-compressor :compressor :zstd})))
  (-serialize [_ _bytes _write-handlers _val]
    (throw (ex-info "zstd compressor unavailable on this platform"
                    {:type :konserve/unsupported-compressor :compressor :zstd}))))

#?(:clj
   ;; LZ4 stays the FAST compressor.
   ;;
   ;; This was briefly switched to the high compressor, on the argument that
   ;; lz4-fast is weak enough on serialized output to be counterproductive --
   ;; measured against fressian it left CBOR 17.3% larger where the raw gap was
   ;; 12.4%, i.e. it compressed the tighter input better and WIDENED the
   ;; difference. That observation is real but the conclusion was wrong,
   ;; because the speed of lz4-hc was never measured. On one 512-datom konserve
   ;; blob, encode:
   ;;
   ;;   lz4-hc   1602 us -> 4767 B
   ;;   zstd-3     69 us -> 2507 B
   ;;
   ;; zstd-3 is 23x faster AND roughly half the size. lz4-hc is dominated on
   ;; both axes at once, so it has no niche: whoever picks :lz4 wants speed,
   ;; and whoever wants ratio should pick :zstd (byte 2).
   (defrecord Lz4Compressor [serializer]
     PStoreSerializer
     (-deserialize [_ read-handlers bytes]
       (let [lz4-byte (LZ4FrameInputStream. bytes)]
         (-deserialize serializer read-handlers lz4-byte)))
     (-serialize [_ bytes write-handlers val]
       ;; close, not flush -- the same requirement zstd has, for the same
       ;; reason. `flush` does NOT write the LZ4 frame's EndMark, so the frame
       ;; is truncated and LZ4FrameInputStream reports "Stream ended
       ;; prematurely" on read.
       ;;
       ;; This was invisible with the Fressian serializer, which stops reading
       ;; as soon as it has a complete value and never reaches the missing
       ;; EndMark. The CBOR serializer reads the stream to EOF, so it hit the
       ;; truncation -- a compressor bug that only one serializer could see.
       ;;
       ;; Closing the wrapper closes `bytes` too; konserve hands each blob a
       ;; fresh stream, which is what makes that safe.
       (let [lz4-byte (LZ4FrameOutputStream. bytes)]
         (-serialize serializer lz4-byte write-handlers val)
         (.close lz4-byte)))))

(defn null-compressor [serializer]
  (NullCompressor. serializer))

(defn unsupported-lz4-compressor [serializer]
  (UnsupportedLZ4Compressor. serializer))

(defn unsupported-zstd-compressor [serializer]
  (UnsupportedZstdCompressor. serializer))

#?(:cljs
   (defn- stored-zstd-frame
     "A standard zstd frame holding `data` uncompressed: raw blocks of at most
     128 KiB, the content size and an XXH64 checksum. @replikativ/zstd only
     decompresses, so ClojureScript writes byte-2 blobs this way. They stay
     byte 2 -- the header remains true -- and every zstd decoder reads them."
     [^js data]
     (let [n (.-length data)
           ;; single-segment frame: the content size replaces the window size
           [fcf fcs-len] (cond (< n 256) [0 1] (< n 65792) [1 2]
                               (< n 4294967296) [2 4] :else [3 8])
           head (+ 5 fcs-len)
           blocks (max 1 (js/Math.ceil (/ n 131072)))
           out (js/Uint8Array. (+ head (* 3 blocks) n 4))
           dv (js/DataView. (.-buffer out))]
       (.setUint32 dv 0 0xFD2FB528 true)
       ;; frame header descriptor: content size flag, single segment, checksum
       (aset out 4 (bit-or (bit-shift-left fcf 6) 0x20 0x04))
       (case fcf
         0 (aset out 5 n)
         1 (.setUint16 dv 5 (- n 256) true)
         2 (.setUint32 dv 5 n true)
         3 (do (.setUint32 dv 5 (mod n 4294967296) true)
               (.setUint32 dv 9 (js/Math.floor (/ n 4294967296)) true)))
       (loop [i 0 p head]
         (let [len (min 131072 (- n i))
               last? (>= (+ i len) n)
               ;; block header: last flag, type 0 (raw), size
               h (bit-or (if last? 1 0) (bit-shift-left len 3))]
           (aset out p (bit-and h 255))
           (aset out (+ p 1) (bit-and (unsigned-bit-shift-right h 8) 255))
           (aset out (+ p 2) (unsigned-bit-shift-right h 16))
           (.set out (.subarray data i (+ i len)) (+ p 3))
           (if last?
             (.setUint32 dv (+ p 3 len) (zstd/xxh64lo data 0 n) true)
             (recur (+ i len) (+ p 3 len)))))
       out)))

#?(:cljs
   (defrecord ZstdCompressor [serializer]
     PStoreSerializer
     (-deserialize [_ read-handlers bytes]
       (-deserialize serializer read-handlers (zstd/decompress bytes)))
     (-serialize [_ _bytes write-handlers val]
       (let [raw (-serialize serializer nil write-handlers val)]
         (if (instance? js/Uint8Array raw)
           (stored-zstd-frame raw)
           (throw (ex-info "the zstd compressor needs a serializer that produces bytes"
                           {:type :konserve/unsupported-compressor :compressor :zstd
                            :serializer (type serializer)})))))))

(defn zstd-compressor
  "A zstd compressor (byte 2). On the JVM it compresses with zstd-java. In
  ClojureScript it reads any zstd frame with @replikativ/zstd and writes
  uncompressed zstd frames; it does not compress there. On Jolt it throws a
  typed error when used."
  [serializer]
  #?(:jolt (unsupported-zstd-compressor serializer)
     :clj (zstd-jvm/zstd-compressor serializer)
     :cljs (->ZstdCompressor serializer)))

#?(:clj
   (defn lz4-compressor [serializer]
     (Lz4Compressor. serializer)))

#?(:clj
   (defmacro native-image-build?
     "True only while a GraalVM native image is actually being BUILT.

     This used to test `(Class/forName \"org.graalvm.nativeimage.ImageInfo\")`
     alone. That class is present on every GraalVM JDK, not just during an image
     build, so on a GraalVM JVM the test was always true and `byte->compressor`
     mapped compressor id 1 to the UNSUPPORTED lz4 stub. The consequences were
     silent and total: `compressor->byte` could no longer find the real
     lz4-compressor, so writing an lz4 blob died with a NullPointerException
     from `create-header` (nil compressor id -> `byte-array`), and reading an
     existing lz4 blob threw \"Unsupported LZ4 compressor\". LZ4 simply did not
     work on GraalVM, in either direction.

     `inImageBuildtimeCode` is the predicate that actually answers the question,
     and it has to be evaluated at RUNTIME -- the class being on the compile-time
     classpath is exactly the thing that misled the old version. The TODO left in
     the original code proposed precisely this."
     []
     (if (try (Class/forName "org.graalvm.nativeimage.ImageInfo")
              (catch Throwable _ nil))
       `(try (org.graalvm.nativeimage.ImageInfo/inImageBuildtimeCode)
             (catch Throwable _# false))
       false)))

(def byte->compressor
  "Compressor id -> constructor. THE ID IS PERSISTED IN EVERY BLOB HEADER, so
  this map is durable state: an id's meaning must never change and a new
  compressor takes the next free id. Byte 1 stays LZ4 Frame -- switching its
  writer to the high compressor does not change the format it emits."
  {0 null-compressor
   1 #?(:clj (if (native-image-build?)
               unsupported-lz4-compressor
               lz4-compressor)
        :cljs unsupported-lz4-compressor)
   2 zstd-compressor})

(def compressor->byte
  (invert-map byte->compressor))

(defn get-compressor [type]
  (case type
    :lz4 #?(:clj lz4-compressor
            :cljs unsupported-lz4-compressor)
    :zstd zstd-compressor
    null-compressor))
