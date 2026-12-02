(ns konserve.encoding-parity
  "Compressed and encrypted stores written by one runtime and read by another.
  zstd frames differ in their bytes between libzstd (Jolt) and zstd-java (JVM,
  ClojureScript), so this checks that each reads what the others wrote rather
  than diffing the files."
  (:require [konserve.protocols :as p]
            #?(:clj [konserve.filestore :as fs] :cljs [konserve.node-filestore :as fs])))

(def opts {:sync? true})

(def encodings
  ;; ClojureScript has no synchronous AEAD, so it checks zstd alone
  #?(:cljs {"zstd" {:compressor {:type :zstd}}}
     :clj {"zstd" {:compressor {:type :zstd}}
           "aes" {:encryptor {:type :aes :key "parity-s3cr3t"}}
           "zstd-aes" {:compressor {:type :zstd}
                       :encryptor {:type :aes :key "parity-s3cr3t"}}}))

(def codecs ["boring" "fressian"])

(def edn-key [:parity :edn])

(def value
  ;; repetitive, and past zstd's 128 KiB block size once serialized
  {:name "café"
   :items [nil true -42 256 "x"]
   :at #inst "2026-12-01T10:15:30.123-00:00"
   :rows (vec (for [i (range 4000)]
                {:row/id i :row/city "Berlin" :row/tags #{:a :b}}))})

(defn- value-for
  "The value a `codec` store holds. Boring's also holds a double, which keeps
  its width across all three runtimes. Fressian's does not: written on Node,
  19.99 comes back a Float, 19.989999771118164."
  [codec]
  (cond-> value (= codec "boring") (assoc :price 19.99)))

(defn- open [dir codec encoding]
  (fs/connect-fs-store dir :opts opts
                       :config {:encoding (assoc (get encodings encoding)
                                                 :serializer (if (= codec "boring")
                                                               :BoringSerializer
                                                               :FressianSerializer))}))

(defn- store-dir [root writer codec encoding]
  (str root "/" writer "-" codec "-" encoding))

(defn write-stores [root writer]
  (doseq [codec codecs encoding (keys encodings)]
    (p/-assoc-in (open (store-dir root writer codec encoding) codec encoding)
                 [edn-key] (constantly {:key edn-key :type :edn}) (value-for codec) opts)))

(defn read-stores [root writer only]
  (doseq [codec codecs
          encoding (if (seq only) only (keys encodings))]
    (let [dir (store-dir root writer codec encoding)
          got (p/-get-in (open dir codec encoding) [edn-key] nil opts)]
      (when-not (= (value-for codec) got)
        (throw (ex-info (str "could not read " dir) {:dir dir})))
      (println "read" dir))))

(defn -main
  "write ROOT WRITER, or read ROOT WRITER [ENCODING...], by default every
  encoding this runtime writes."
  [mode root writer & only]
  (case mode
    "write" (write-stores root writer)
    "read" (read-stores root writer only))
  #?(:cljs (js/process.exit 0)))
