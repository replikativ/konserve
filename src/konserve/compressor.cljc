(ns konserve.compressor
  (:require [konserve.protocols :refer [PStoreSerializer -serialize -deserialize]]
            [konserve.utils :refer [invert-map]]
            ;; Jolt reads :clj branches but has no Java classes, so it skips
            ;; the JVM compressor; :jolt has to come first.
            #?@(:jolt [] :clj [[konserve.compressor.zstd :as zstd-jvm]])
            #?(:cljs ["@replikativ/zstd" :as zstd])
            #?(:cljs ["@replikativ/zstd/compress" :as zstd-compress]))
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

(def ^:dynamic *verify-zstd-writes*
  "Whether a zstd frame is decompressed and compared with its input right after
  it is written, before the blob is stored (default true). A compressor bug
  that writes an undecodable or wrong frame then fails the write, with the
  previous value still in place, instead of losing data at the next read.
  zstd-java 0.1.13 had such a bug. It costs one decompression per zstd write,
  roughly a third to a half of the compression time. Change it process-wide
  with alter-var-root; a binding does not reach konserve's asynchronous write
  path."
  true)

#?(:cljs
   (defn- verify-zstd-frame! [^js frame ^js raw]
     (let [back (try (zstd/decompress frame)
                     (catch :default e
                       (throw (ex-info "zstd frame failed verification: it does not decompress"
                                       {:type :konserve/zstd-verification-failed
                                        :size (.-length raw)}
                                       e))))
           n (.-length raw)]
       (when-not (and (== n (.-length back))
                      (loop [i 0]
                        (or (== i n)
                            (and (== (aget back i) (aget raw i)) (recur (inc i))))))
         (throw (ex-info "zstd frame failed verification: it decompresses to different bytes"
                         {:type :konserve/zstd-verification-failed :size n}))))))

#?(:cljs
   (defrecord ZstdCompressor [serializer]
     PStoreSerializer
     (-deserialize [_ read-handlers bytes]
       (-deserialize serializer read-handlers (zstd/decompress bytes)))
     (-serialize [_ _bytes write-handlers val]
       (let [raw (-serialize serializer nil write-handlers val)]
         (if (instance? js/Uint8Array raw)
           (let [frame (zstd-compress/compress raw)]
             (when *verify-zstd-writes* (verify-zstd-frame! frame raw))
             frame)
           (throw (ex-info "the zstd compressor needs a serializer that produces bytes"
                           {:type :konserve/unsupported-compressor :compressor :zstd
                            :serializer (type serializer)})))))))

(defn zstd-compressor
  "A zstd compressor (byte 2). On the JVM it uses zstd-java, in ClojureScript
  the npm package replikativ/zstd, a port of zstd-java's compressor that
  writes the same frames. Frames are verified after writing unless *verify-zstd-writes* is
  false. On Jolt it throws a typed error when used."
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

(defn available-compressors
  "The compressor types that work here, `:none` included. LZ4 follows the id
  table, which holds the unsupported stub in ClojureScript and in a native
  image; Jolt has neither LZ4 nor, yet, zstd. A function rather than a value so a platform can probe at run time
  (on Jolt, zstd will depend on whether the system libzstd loads)."
  []
  (cond-> #{:none}
    #?(:jolt false :default (not= unsupported-lz4-compressor (byte->compressor 1))) (conj :lz4)
    #?(:jolt false :default true) (conj :zstd)))

(defn get-compressor [type]
  (case type
    :lz4 #?(:clj lz4-compressor
            :cljs unsupported-lz4-compressor)
    :zstd zstd-compressor
    null-compressor))
