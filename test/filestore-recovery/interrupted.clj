;; Run via bin/test-staging-recovery. The writer halts after one chunk,
;; bypassing the cleanup that a thrown exception would still run.
(require '[konserve.core :as k]
         '[konserve.binary :as kb]
         '[konserve.filestore :as fs])
(import '[java.io ByteArrayInputStream]
        '[java.nio.file Files LinkOption Paths]
        '[java.nio.file.attribute BasicFileAttributes])

(let [[mode base] *command-line-args*
      dir (.resolve (Paths/get base (make-array String 0)) "store")
      id-path (str (.resolveSibling dir "directory-id"))
      opts {:sync? true}
      store (fs/connect-fs-store (str dir) :opts opts :buffer-size 8192)
      data (byte-array (map unchecked-byte (range 32768)))]
  (case mode
    "write"
    (let [attrs (Files/readAttributes dir BasicFileAttributes (into-array [LinkOption/NOFOLLOW_LINKS]))
          chunks (atom 0)
          input (proxy [ByteArrayInputStream] [data]
                  (read
                    ([] (proxy-super read))
                    ([buf off len]
                     (when (= 2 (swap! chunks inc))
                       (.halt (Runtime/getRuntime) 97))
                     (proxy-super read buf off len))))]
      (spit id-path (str (.fileKey attrs)))
      (k/assoc store :sentinel :intact opts)
      (k/bassoc store :segment input opts)
      (throw (ex-info "The writer did not halt" {})))

    "recover"
    (let [ownership {:exclusive? true :directory-id (slurp id-path)}]
      (assert (false? (k/exists? store :segment opts)))
      ;; Retry before sweeping. The interrupted upload and the committed
      ;; value share a key, and the latter must survive the sweep.
      (k/bassoc store :segment data opts)
      (let [{:keys [deleted bytes]} (fs/cleanup-staging! store ownership)]
        (assert (= 1 deleted))
        (assert (<= 8192 bytes)))
      (assert (= {:deleted 0 :bytes 0} (fs/cleanup-staging! store ownership)))
      (assert (= :intact (k/get store :sentinel nil opts)))
      (assert (= (seq data) (seq (k/bget store :segment (kb/to-bytes opts) opts))))
      (println "PASS interrupted file upload, retry and staging cleanup"))))
(shutdown-agents)
