(ns konserve.filestore
  (:require
   [clojure.core.async :refer [go <! <!! chan close! put! timeout]]
   [clojure.java.io :as io]
   [konserve.directory-sync :as directory-sync]
   [clojure.string :refer [includes? ends-with?]]
   [konserve.impl.defaults :as kd :refer [update-blob connect-default-store key->store-key store-key->uuid-key normalize-store-config]]
   [konserve.impl.storage-layout :refer [PBackingStore
                                         PBackingBlob -close
                                         PBackingLock header-size store-key-not-found-ex
                                         PStreamingBinaryWrite]]
   [konserve.nio-helpers :refer [blob->channel]]
   [konserve.protocols :as kp]
   [konserve.utils :refer [async+sync *default-sync-translation*]]
   [superv.async :refer [go-try- <?-]]
   [replikativ.logging :as log])
  (:import
   [java.io ByteArrayInputStream FileInputStream InputStream Closeable]
   [java.nio.channels FileChannel AsynchronousFileChannel CompletionHandler FileLock]
   [java.nio ByteBuffer]
   [java.nio.file CopyOption Files StandardCopyOption FileSystem FileSystems Path Paths OpenOption LinkOption StandardOpenOption]
   [java.nio.file.attribute BasicFileAttributes]
   [java.util Date UUID]))

(defn- channel-input-stream
  "Return a bounded, positional InputStream over a file channel.

  Closing this view is intentionally a no-op: Konserve owns the channel and keeps
  it locked until the bget callback (or its returned channel) completes. Positional
  reads avoid mutating the channel's shared position."
  ^InputStream [channel start end]
  (let [position (atom (long start))
        read-at (if (instance? FileChannel channel)
                  (fn [^ByteBuffer buffer pos]
                    (.read ^FileChannel channel buffer (long pos)))
                  (fn [^ByteBuffer buffer pos]
                    (.get (.read ^AsynchronousFileChannel channel buffer (long pos)))))]
    (proxy [InputStream] []
      (read
        ([]
         (let [one (byte-array 1)
               n (.read ^InputStream this one 0 1)]
           (if (neg? n) -1 (bit-and 0xff (aget one 0)))))
        ([buffer]
         (.read ^InputStream this buffer 0 (alength ^bytes buffer)))
        ([buffer offset length]
         (let [remaining (- (long end) @position)]
           (if (or (not (pos? remaining)) (zero? length))
             (if (zero? length) 0 -1)
             (let [requested (int (min remaining (long length)))
                   n (long (read-at (ByteBuffer/wrap ^bytes buffer
                                                     (int offset) requested)
                                    @position))]
               (when (pos? n) (swap! position + n))
               n)))))
      (available []
        (int (min Integer/MAX_VALUE (max 0 (- (long end) @position)))))
      (close [] nil))))

;; =============================================================================
;; Path Helpers - Support for custom FileSystems (e.g., Jimfs for testing)
;; =============================================================================

(defn- get-path
  "Get a Path from the given filesystem. If filesystem is nil, uses default."
  ^Path [^FileSystem filesystem ^String base & parts]
  (if filesystem
    (.getPath filesystem base (into-array String (or parts [])))
    (Paths/get base (into-array String (or parts [])))))

(defn- copy-path! [^Path from ^Path to]
  (let [^"[Ljava.nio.file.CopyOption;" options
        (into-array CopyOption [StandardCopyOption/REPLACE_EXISTING])]
    (Files/copy from to options)))

(def ^:dynamic *sync-translation*
  (merge *default-sync-translation*
         '{AsynchronousFileChannel FileChannel}))

(defn- windows? []
  (.startsWith (System/getProperty "os.name" "") "Windows"))

(defn- open-directory-channel [filesystem base]
  (FileChannel/open (get-path filesystem base) (into-array OpenOption [])))

(defn- force-directory-channel! [^FileChannel channel]
  (.force channel true))

(defn- sync-base
  "Synchronize directory entries; skipping an unsupported barrier requires
   explicit unsafe consent. Jimfs has no directory-sync implementation."
  ([base] (sync-base nil base))
  ([filesystem base] (sync-base filesystem base false))
  ([filesystem base allow-unsafe?]
   (when (and filesystem (not allow-unsafe?))
     (throw (ex-info "Strict directory sync requires the default filesystem"
                     {:type :konserve/unsupported-directory-sync})))
   ;; Only sync directories on the default filesystem (Jimfs doesn't support this).
   ;;
   ;; Windows compatibility requires an explicit unsafe opt-in. Skipping this
   ;; operation is not equivalent to completing a directory durability barrier.
   ;; POSIX directory-open failures always propagate. A `force` that
   ;; fails on a directory that did open (EIO on POSIX) is the durability loss
   ;; this sync exists to surface, and propagates; `with-open` closes the
   ;; channel either way.
   (when-not filesystem
     (if (and (windows?) (not allow-unsafe?))
       (directory-sync/sync-directory! (get-path filesystem base))
       (when-let [fc (try (open-directory-channel filesystem base)
                          (catch java.nio.file.AccessDeniedException cause
                            (when (or (not allow-unsafe?) (not (windows?)))
                              (throw cause))))]
         (with-open [^FileChannel fc fc]
           (force-directory-channel! fc)))))))

(defn- check-and-create-backing-store
  "Helper Function to Check if Base is not writable"
  ([base] (check-and-create-backing-store nil base))
  ([filesystem base]
   (if filesystem
     ;; For custom filesystems (like Jimfs), use NIO APIs
     (let [base-path (get-path filesystem base)
           test-path (.resolve base-path (str (UUID/randomUUID)))]
       (when-not (Files/exists base-path (into-array LinkOption []))
         (Files/createDirectories base-path (into-array java.nio.file.attribute.FileAttribute [])))
       (Files/createFile test-path (into-array java.nio.file.attribute.FileAttribute []))
       (Files/delete test-path))
     ;; For default filesystem, use io/file for compatibility
     (let [f         (io/file base)
           test-file (io/file (str base "/" (UUID/randomUUID)))]
       (when-not (.exists f)
         (.mkdirs f))
       (when-not (.createNewFile test-file)
         (throw (ex-info "Cannot write to base." {:type   :not-writable
                                                  :base base})))
       (.delete test-file)))))

(defn delete-store
  "Permanently deletes the base of the store with all files."
  ([base] (delete-store nil base))
  ([filesystem base]
   (if filesystem
     ;; For custom filesystems, use NIO APIs
     (let [base-path (get-path filesystem base)
           parent-path (.getParent base-path)]
       (when (Files/exists base-path (into-array LinkOption []))
         (let [ds (Files/newDirectoryStream base-path)]
           (doseq [child ds]
             (Files/delete child))
           (.close ds))
         (Files/delete base-path))
       (when parent-path
         ;; Return nil, not the exception: a Throwable returned as a VALUE is
         ;; put on the go-try- channel and re-thrown by the caller's <?-, so
         ;; this catch never swallowed anything. sync-base is tolerant now
         ;; anyway; the guard stays against anything else it could raise.
         (try
           (sync-base filesystem (str parent-path))
           (catch Exception _ nil))))
     ;; For default filesystem, use io/file
     (let [f           (io/file base)
           parent-base (.getParent f)]
       (doseq [c (.list (io/file base))]
         (.delete (io/file (str base "/" c))))
       (.delete f)
       ;; nil, not e — see the custom-filesystem branch above.
       (try
         (sync-base parent-base)
         (catch Exception _ nil))))))

(defn list-files
  "Lists all files on the first level of a directory."
  ([directory]
   (list-files nil directory (fn [_] false)))
  ([directory ephemeral?]
   (list-files nil directory ephemeral?))
  ([filesystem directory ephemeral?]
   (let [root (get-path filesystem directory)
         ds (Files/newDirectoryStream root)
         files (mapv (fn [^Path path] (str (.relativize root path)))
                     (remove ephemeral? ds))]
     (.close ds)
     files)))

(defn count-konserve-keys
  "Counts konserve files in the directory."
  ([dir] (count-konserve-keys nil dir))
  ([filesystem dir]
   (reduce (fn [c path] (if (.endsWith ^String path ".ksv") (inc c) c))
           0
           (list-files filesystem dir (fn [_] false)))))

(defn store-exists?
  "Checks if path exists."
  ([base] (store-exists? nil base))
  ([filesystem base]
   (let [exists? (if filesystem
                   (Files/exists (get-path filesystem base) (into-array LinkOption []))
                   (.exists (io/file base)))]
     (if exists?
       (do (log/trace :konserve/store-exists {:base (str base) :key-count (count-konserve-keys filesystem base)})
           true)
       (do (log/trace :konserve/store-not-found {:base (str base)})
           false)))))

(declare migrate-old-files migrate-file-v2 migrate-file-v1)

(defn- write-fully!
  "Write every remaining byte of `buffer` at `pos`.

   A positional write may return short — the count it returns is the only
   thing that says so — and a write that stops early leaves the tail of the
   region unwritten. Every caller here used to ignore that count."
  [^FileChannel ch ^ByteBuffer buffer ^long pos]
  (loop [p pos]
    (when (.hasRemaining buffer)
      (recur (+ p (long (.write ch buffer p)))))))

(defn- write-fully-async
  "`write-fully!` for an AsynchronousFileChannel: a channel that closes once
   every remaining byte is written, or carries the error. Re-issues from the
   completed count, which is what the three hand-written completion handlers
   this replaces never looked at."
  [^AsynchronousFileChannel ch ^ByteBuffer buffer ^long pos msg]
  (let [out (chan)]
    (letfn [(step [^long p]
              (if (.hasRemaining buffer)
                (.write ch buffer p nil
                        (proxy [CompletionHandler] []
                          (completed [n _] (step (+ p (long n))))
                          (failed [t _]
                            (put! out (ex-info "Could not write key file."
                                               (assoc msg :exception t)))
                            (close! out))))
                (close! out)))]
      (step pos))
    out))

(def ^:private max-move-attempts
  "Upper bound on `-atomic-move` retries against a Windows AccessDenied — about
   a second of jittered waiting, the same budget `get-lock` gives contention."
  60)

(defrecord BackingFilestore [base detected-old-blobs ephemeral? filesystem]
  konserve.protocols/PConditionalWrite
  ;; :machine. `-get-lock` takes a java.nio FileLock, which the OS holds on behalf
  ;; of the whole JVM against every other process that opens the same file — so
  ;; the compare and the write are one step for processes sharing this filesystem.
  ;; NOT further: the lock file is local, so nothing coordinates two machines, and
  ;; advisory locks over NFS are not dependable.
  (-conditional-write-domain [_] :machine)
  PBackingStore
  (-create-blob [_this store-key env]
    (let [{:keys [sync? must-exist?]} env
          path (get-path filesystem base store-key)
          standard-open-option (into-array StandardOpenOption
                                           (cond-> [StandardOpenOption/WRITE
                                                    StandardOpenOption/READ]
                                             (not must-exist?) (conj StandardOpenOption/CREATE)))
          ac               (try
                             (if sync?
                               (FileChannel/open path standard-open-option)
                               (AsynchronousFileChannel/open path standard-open-option))
                             (catch java.nio.file.NoSuchFileException e
                               (throw (if must-exist? (store-key-not-found-ex store-key) e))))]
      (if sync? ac (go ac))))
  (-delete-blob [_this store-key env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try- (Files/delete (get-path filesystem base store-key)))))
  (-blob-exists? [_this store-key env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try- (Files/exists (get-path filesystem base store-key) (into-array LinkOption [])))))

  (-migratable [_this _key store-key env]                    ;; or importable
    (async+sync (:sync? env) *default-sync-translation*
                (go-try- (when detected-old-blobs
                           (let [uuid-key (store-key->uuid-key store-key)]
                             (or (@detected-old-blobs (str base "/meta/" uuid-key))
                                 (@detected-old-blobs (str base "/" uuid-key))
                                 (@detected-old-blobs (str base "/B_" uuid-key))))))))

  (-migrate [this old-path key-vec serializer read-handlers write-handlers env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try- (if detected-old-blobs
                           (if (clojure.string/includes? old-path "meta")
                             (<?- (migrate-file-v2 this old-path serializer read-handlers write-handlers env))
                             (if (or key-vec (includes? old-path "B_"))
                               (<?- (migrate-file-v1 this old-path key-vec serializer read-handlers write-handlers env))
                               (do (log/info :konserve/migration-not-possible {:old-path old-path :msg "Migration not possible without knowing original key."})
                                   false)))
                           false))))

  (-handle-foreign-key [this file-or-dir serializer read-handlers write-handlers env]
    (migrate-old-files this file-or-dir serializer read-handlers write-handlers env))

  (-keys [_this env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try- (into [] (list-files filesystem base ephemeral?)))))

  (-copy [_this from to env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try-
                 (if filesystem
                   ;; For custom filesystems, use NIO copy
                   (copy-path! (get-path filesystem base from)
                               (get-path filesystem base to))
                   ;; For default filesystem, use io/copy (native-image compatible)
                   (io/copy (.toFile (get-path nil base from))
                            (.toFile (get-path nil base to)))))))
  (-atomic-move [_this from to env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try-
                 (let [src  (get-path filesystem base from)
                       dst  (get-path filesystem base to)
                       opts (into-array [StandardCopyOption/ATOMIC_MOVE
                                         StandardCopyOption/REPLACE_EXISTING])]
                   ;; Retried on AccessDeniedException, for Windows. POSIX renames
                   ;; over a file that another process still has open; Windows
                   ;; refuses until every handle on the target is gone. Our own
                   ;; handle is closed before this is called (see the write path
                   ;; in impl.defaults), so what remains is a READER in another
                   ;; process, which is short-lived — hence a bounded wait rather
                   ;; than an immediate failure. Bounded, because a handle held
                   ;; indefinitely should surface as the error it is.
                   (loop [attempt 0]
                     (let [denied (try (Files/move src dst opts) nil
                                       (catch java.nio.file.AccessDeniedException e e))]
                       (when denied
                         (if (< attempt max-move-attempts)
                           (do (if (:sync? env)
                                 (Thread/sleep (long (+ 5 (rand-int 20))))
                                 (<! (timeout (+ 5 (rand-int 20)))))
                               (recur (inc attempt)))
                           (throw denied)))))))))
  (-create-store [_this env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try-
                 (check-and-create-backing-store filesystem base))))
  (-delete-store [_this env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try-
                 (delete-store filesystem base))))
  (-store-exists? [_this env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try-
                 (store-exists? filesystem base))))
  (-sync-store [_this env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try-
                 (sync-base filesystem base
                            (true? (get-in env [:config :allow-unsafe-directory-sync?])))))))

;; Only names produced by update-blob* (a hasch UUID and a writer UUID).
;; Never infer from an empty final file that its contents can be discarded.
(def ^:private staging-name
  #"[0-9a-f]{8}-[0-9a-f]{4}-5[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\.ksv\.[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\.new")

(defn- file-attributes ^BasicFileAttributes [^Path path]
  (let [^"[Ljava.nio.file.LinkOption;" opts (into-array [LinkOption/NOFOLLOW_LINKS])]
    (Files/readAttributes path BasicFileAttributes opts)))

(defn- check-cleanup-directory! [^Path root directory-id]
  (when-not (and (.isAbsolute root) (.getParent root) (= root (.normalize root)))
    (throw (ex-info "Require an absolute normalized store path" {:type ::invalid-directory})))
  ;; Check each component before descending, including ancestors of the store.
  (reduce (fn [^Path parent ^Path part]
            (let [dir (.resolve parent part)
                  attrs (file-attributes dir)]
              (when-not (and (.isDirectory attrs)
                             (or (not= dir root)
                                 (and (.fileKey attrs) (= directory-id (str (.fileKey attrs))))))
                (throw (ex-info "Unexpected store directory" {:type ::invalid-directory})))
              dir))
          (.getRoot root) root))

(defn cleanup-staging!
  "Synchronously discard abandoned per-writer staging files in a dedicated
   local file store. Requires {:exclusive? true :directory-id id}, where id
   is the string of the directory's BasicFileAttributes.fileKey recorded at
   enrollment. The host must authenticate the store, exclude all other access
   and path changes, and join every writer before calling. Konserve cannot
   distinguish an interrupted writer from a live one by inspecting filenames.

   Returns {:deleted count :bytes size}. An I/O failure may have removed a
   subset. Retry under the same exclusion to complete the directory sync."
  [{:keys [backing config locks] :as store} {:keys [exclusive? directory-id]}]
  (when-not (and (true? exclusive?) (string? directory-id) (seq directory-id))
    (throw (ex-info "Exclusive ownership and directory identity required" {:type ::ownership-required})))
  (when-not (and (instance? konserve.impl.defaults.DefaultStore store)
                 (instance? BackingFilestore backing)
                 (string? (:base backing))
                 (nil? (:filesystem backing))
                 (nil? (:detected-old-blobs backing))
                 (false? (:in-place? config))
                 (true? (:sync-blob? config))
                 (true? (:lock-blob? config))
                 (not (:allow-unsafe-directory-sync? config)))
    (throw (ex-info "Require a local file store with durable staged writes" {:type ::unsupported-store})))
  (when (seq @locks)
    (throw (ex-info "Store still has active operations" {:type ::store-busy})))
  (let [base (:base backing)
        root (get-path nil base)]
    (check-cleanup-directory! root directory-id)
    (let [files (with-open [entries (Files/newDirectoryStream root "*.new")]
                  (into []
                        (keep (fn [^Path path]
                                (when (re-matches staging-name (str (.getFileName path)))
                                  (let [attrs (file-attributes path)]
                                    (when-not (.isRegularFile attrs)
                                      (throw (ex-info "Unexpected staging entry" {:type ::invalid-staging-entry})))
                                    [path (.size attrs)]))))
                        entries))]
      (doseq [[path _] files]
        (Files/delete path))
      ;; Even an empty retry must force a previous, unacknowledged sweep.
      (sync-base base)
      {:deleted (count files) :bytes (reduce + 0 (map second files))})))

(extend-type AsynchronousFileChannel
  PBackingBlob
  (-sync [this _env] (go-try- (.force this true)))
  (-close [this _env] (go-try- (.close this)))
  (-get-lock [this _env] (go-try- (.get (.lock this))))
  (-write-header [this header env]
    (write-fully-async this (ByteBuffer/wrap header) 0 (:msg env)))
  (-write-meta [this meta-arr env]
    (write-fully-async this (ByteBuffer/wrap meta-arr) header-size (:msg env)))
  (-write-value [this value-arr meta-size env]
    (let [start (+ header-size meta-size)
          end   (+ start (alength ^bytes value-arr))]
      (go-try-
       (<?- (write-fully-async this (ByteBuffer/wrap value-arr) start (:msg env)))
       ;; The value is the last segment, so the file ends here. Without this a
       ;; shorter value written over a longer one keeps the old tail — reachable
       ;; in `:in-place?` mode, where the file is reused.
       (.truncate this (long end))
       nil)))
  (-write-binary [this meta-size blob env]
    (let [{:keys [msg buffer-size]} env
          [bis read] (blob->channel blob buffer-size)
          buffer     (ByteBuffer/allocate buffer-size)]
      (go-try-
       ;; Advance by what the read actually PUT in the buffer, not by its
       ;; capacity: a channel read may return short at any point, and a fixed
       ;; stride then leaves a hole and shifts everything after it.
       (loop [pos (+ header-size meta-size)]
         (let [size (read bis buffer)]
           (.flip buffer)
           (if (= size -1)
             (.truncate this (long pos))
             (let [n (.remaining buffer)]
               (<?- (write-fully-async this buffer pos msg))
               (.clear buffer)
               (recur (+ pos n))))))
       (catch Exception e
         (log/trace :konserve/write-binary-error {:error e})
         e)
       (finally
         (.close ^Closeable bis)))))
  (-read-header [this env]
    (let [{:keys [msg]} env
          ch (chan)
          buffer (ByteBuffer/allocate header-size)]
      (.read this buffer 0 header-size
             (proxy [CompletionHandler] []
               (completed [bytes-read _att]
                 (if (or (= 20 bytes-read) (= 8 bytes-read))
                   (put! ch (.array buffer))
                   (put! ch (ex-info "Header size mismatch"
                                     (assoc msg :expected [20 8] :actual bytes-read)))))
               (failed [t _att]
                 (put! ch (ex-info "Could not read key."
                                   (assoc msg :exception t))))))
      ch))
  (-read-meta [this meta-size env]
    (let [{:keys [msg header-size]} env
          ch (chan)
          buffer (ByteBuffer/allocate meta-size)]
      (.read this buffer header-size (+ header-size meta-size)
             (proxy [CompletionHandler] []
               (completed [_res _]
                 (put! ch (.array buffer)))
               (failed [t _att]
                 (put! ch (ex-info "Could not read key."
                                   (assoc msg :exception t))))))
      ch))
  (-read-value [this meta-size env]
    (let [{:keys [msg header-size]} env
          total-size (.size this)
          ch (chan)
          buffer (ByteBuffer/allocate (- total-size
                                         meta-size
                                         header-size))]
      (.read this buffer (+ header-size meta-size)
             (- total-size
                meta-size
                header-size)
             (proxy [CompletionHandler] []
               (completed [_res _]
                 (put! ch (.array buffer)))
               (failed [t _att]
                 (put! ch (ex-info "Could not read key."
                                   (assoc msg :exception t))))))
      ch))
  (-read-binary [this meta-size locked-cb env]
    (let [{:keys [msg header-size streaming?]} env
          total-size (.size this)
          payload-start (+ header-size meta-size)]
      (go-try-
       (<?-
        (locked-cb
         {:input-stream
          (if streaming?
            (channel-input-stream this payload-start total-size)
            (ByteArrayInputStream.
             (<?-
              (let [ch (chan)
                    buffer (ByteBuffer/allocate (- total-size payload-start))]
                (.read this buffer payload-start total-size
                       (proxy [CompletionHandler] []
                         (completed [_res _]
                           (put! ch (.array buffer)))
                         (failed [t _att]
                           (put! ch (ex-info "Could not read key."
                                             (assoc msg :exception t))))))
                ch))))
          :size (- total-size payload-start)}))
       (catch Exception e
         (log/trace :konserve/read-binary-error {:error e})
         e)))))

(extend-type FileChannel
  PBackingBlob
  (-sync [this _env] (.force this true))
  (-close [this _env] (.close this))
  (-get-lock [this _env] (.lock this))
  (-write-header [this header _env]
    (write-fully! this (ByteBuffer/wrap header) 0))
  (-write-meta [this meta-arr _env]
    (write-fully! this (ByteBuffer/wrap meta-arr) header-size))
  (-write-value [this value-arr meta-size _env]
    (let [start (+ header-size meta-size)]
      (write-fully! this (ByteBuffer/wrap value-arr) start)
      ;; See the async twin: the value is the last segment.
      (.truncate this (long (+ start (alength ^bytes value-arr))))
      nil))
  (-write-binary [this meta-size blob env]
    (let [{:keys [buffer-size]} env
          [bis read] (blob->channel blob buffer-size)
          buffer     (ByteBuffer/allocate buffer-size)]
      (try
        ;; See the async twin: advance by what was buffered, not the capacity.
        (loop [pos (+ header-size meta-size)]
          (let [size (read bis buffer)]
            (.flip buffer)
            (if (= size -1)
              (.truncate this (long pos))
              (let [n (.remaining buffer)]
                (write-fully! this buffer pos)
                (.clear buffer)
                (recur (+ pos n))))))
        (finally
          (.close ^Closeable bis)))))
  (-read-header [this _env]
    (let [buffer (ByteBuffer/allocate header-size)
          len (.read this buffer 0)]
      (when (= len -1)
        (throw (ex-info "File is empty or deleted during read"
                        {:length len :expected [20 8]})))
      (when-not (or (= 20 len) (= 8 len))
        (throw (ex-info "Header size mismatch"
                        {:expected [20 8] :actual len})))
      (.array buffer)))
  (-read-meta [this meta-size env]
    (let [{:keys [header-size]} env
          buffer (ByteBuffer/allocate meta-size)]
      (.read this buffer header-size)
      (.array buffer)))
  (-read-value [this meta-size env]
    (let [{:keys [header-size]} env
          total-size (.size this)
          buffer (ByteBuffer/allocate (- total-size
                                         meta-size
                                         header-size))]
      (.read this buffer (+ header-size meta-size))
      (.array buffer)))
  (-read-binary [this meta-size locked-cb env]
    (let [{:keys [header-size streaming?]} env
          total-size (.size this)
          payload-start (+ header-size meta-size)]
      (locked-cb {:input-stream (if streaming?
                                  (channel-input-stream this payload-start total-size)
                                  (ByteArrayInputStream.
                                   (let [buffer (ByteBuffer/allocate
                                                 (- total-size payload-start))]
                                     (.read this buffer payload-start)
                                     (.array buffer))))
                  :size         (- total-size payload-start)}))))

;; The filestore drains `-write-binary` input through a fixed buffer, so it takes
;; the caller's blob untouched rather than a materialized byte array. That is what
;; lets it store a value larger than the heap — and it has to, because Lucene's
;; default merge policy produces segments up to 5 GB while a byte array stops at 2.
(extend-protocol PStreamingBinaryWrite
  AsynchronousFileChannel
  (-streaming-binary-write? [_] true)
  FileChannel
  (-streaming-binary-write? [_] true))

(extend-type FileLock
  PBackingLock
  (-release [this env]
    (if (:sync? env)
      (.release this)
      (go-try- (.release this)))))

;; ====================== Migration code ======================

(defn- -read [this start-byte stop-byte msg env]
  (if (:sync? env)
    (let [buffer (ByteBuffer/allocate (- stop-byte start-byte))]
      (.read ^FileChannel this buffer start-byte)
      (.array buffer))
    (let [buffer (ByteBuffer/allocate (- stop-byte start-byte))
          res-ch (chan)
          handler (proxy [CompletionHandler] []
                    (completed [_res _]
                      (put! res-ch (.array buffer)))
                    (failed [t _att]
                      (put! res-ch (ex-info "Could not read key."
                                            (assoc msg :exception t)))))]
      (.read ^AsynchronousFileChannel this buffer start-byte stop-byte handler)
      res-ch)))

(defn get-file-channel [path sync?]
  (let [standard-open-option (into-array StandardOpenOption [StandardOpenOption/READ])]
    (if sync?
      (let [channel (FileChannel/open path standard-open-option)]
        [channel (.size channel)])
      (let [channel (AsynchronousFileChannel/open path standard-open-option)]
        [channel (.size channel)]))))

(defn- migrate-file-v1
  "Migration function for konserve version with old file-schema."
  [{:keys [base detected-old-blobs] :as backing}
   old-path key-vec
   serializer read-handlers write-handlers
   {:keys [version input up-fn compressor encryptor operation locked-cb buffer-size sync?]
    :as env}]
  (let [key (first key-vec)
        store-key (key->store-key key)
        data-path            (Paths/get old-path (into-array String []))
        [c-data-file size-data] (get-file-channel data-path sync?)
        binary?              (includes? old-path "B_")]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try-
                 (let [[[nkey] data] (if binary?
                                       [[key] true]
                                       (->>
                                        (<?- (-read c-data-file 0 size-data
                                                    {:type :read-data-old-error
                                                     :path data-path}
                                                    env))
                                        (ByteArrayInputStream.)
                                        (kp/-deserialize serializer read-handlers)))
                       [meta old]    (if binary?
                                       [{:key key :type :binary :last-write (Date.)}
                                        {:operation :write-binary
                                         :input     (if input input (FileInputStream. ^String old-path))
                                         :msg       {:type :write-binary-error
                                                     :key  key}}]
                                       [{:key nkey :type :edn :last-write (Date.)}
                                        {:operation :write-edn
                                         :up-fn     (if up-fn (up-fn data) (fn [_] data))
                                         :msg       {:type :write-edn-error
                                                     :key  key}}])
                       env           (merge {:version    version
                                             :compressor compressor
                                             :encryptor  encryptor
                                             :store-key  store-key
                                             :buffer-size buffer-size
                                             ;; The store's config and mode travel
                                             ;; with the env: `update-blob` picks
                                             ;; its arm and its metrics labels there.
                                             :config     (:config env)
                                             :sync?      sync?
                                             :base base
                                             :key-vec [nkey]
                                             :up-fn-meta (fn [_] meta)}
                                            old)
                       return-value  (fn [r]
                                       (Files/delete data-path)
                                       (swap! detected-old-blobs disj old-path)
                                       r)]
                   (if (contains? #{:write-binary :write-edn} operation)
                     (<?- (update-blob backing store-key serializer write-handlers env [nil nil]))
                     (let [value (<?- (update-blob backing store-key serializer write-handlers env [nil nil]))]
                       (if (= operation :read-meta)
                         (return-value meta)
                         (if (= operation :read-binary)
                           (let [start-byte 0
                                 stop-byte size-data
                                 res (<?- (-read c-data-file start-byte stop-byte
                                                 {:type :migration-v1-read-binary-error
                                                  :key key}
                                                 (assoc env
                                                        :locked-cb locked-cb
                                                        :operation :read-binary)))]
                             (<?- (locked-cb {:input-stream (ByteArrayInputStream. res)})))
                           (return-value (second value)))))))
                 (finally
                   (when binary?
                     (Files/delete data-path))
                   ;; A FileChannel on the synchronous path, an
                   ;; AsynchronousFileChannel otherwise: both are Channels.
                   ;; The cast to the async one made every synchronous v1
                   ;; migration throw ClassCastException at its close.
                   (.close ^java.nio.channels.Channel c-data-file))))))

(defn- migrate-file-v2
  "Migration Function For Konserve Version, who has Meta and Data Bases.
   Write old file into new Konserve directly."
  [{:keys [base detected-old-blobs] :as backing}
   old-path
   serializer read-handlers write-handlers
   {:keys [version input up-fn locked-cb operation compressor encryptor sync? buffer-size] :as env}]
  (let [meta-path            (Paths/get old-path (into-array String []))
        data-store-key       (clojure.string/replace old-path #"meta" "data")
        data-path            (Paths/get data-store-key (into-array String []))
        [c-meta-file size-meta] (get-file-channel meta-path sync?)
        [c-data-file size-data] (get-file-channel data-path sync?)]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try-
                 (let [{:keys [format key]} (->> (<?- (-read c-meta-file 0 size-meta
                                                             {:type :read-meta-old-error
                                                              :path meta-path}
                                                             env))
                                                 (ByteArrayInputStream.)
                                                 (kp/-deserialize serializer read-handlers))
                       store-key (key->store-key key)
                       data         (when (= :edn format)
                                      (->> (<?- (-read c-data-file 0 size-data
                                                       {:type :read-data-old-error
                                                        :path data-path}
                                                       env))
                                           (ByteArrayInputStream.)
                                           (kp/-deserialize serializer read-handlers)))
                       [meta old]   (if (= :binary format)
                                      [{:key key :type :binary :last-write (Date.)}
                                       {:operation :write-binary
                                        :input     (if input input (FileInputStream. data-store-key))
                                        :msg       {:type :write-binary-error
                                                    :key  key}}]
                                      [{:key key :type :edn :last-write (Date.)}
                                       {:operation :write-edn
                                        :up-fn     (if up-fn (up-fn data) (fn [_] data))
                                        :msg       {:type :write-edn-error
                                                    :key  key}}])
                       env          (merge {:version    version
                                            :compressor compressor
                                            :encryptor  encryptor
                                            :buffer-size buffer-size
                                            :config     (:config env)
                                            :sync?      sync?
                                            :base base
                                            :store-key  store-key
                                            :key-vec [key]
                                            :up-fn-meta (fn [_] meta)}
                                           old)
                       return-value (fn [r]
                                      (Files/delete meta-path)
                                      (Files/delete data-path)
                                      (swap! detected-old-blobs disj old-path) r)]
                   (if (contains? #{:write-binary :write-edn} operation)
                     (<?- (update-blob backing store-key serializer write-handlers env [nil nil]))
                     (let [value (<?- (update-blob backing store-key serializer write-handlers env [nil nil]))]
                       (if (= operation :read-meta)
                         (return-value meta)
                         (if (= operation :read-binary)
                           (let [start-byte 0
                                 stop-byte size-data
                                 res (<?- (-read c-data-file start-byte stop-byte
                                                 {:type :migration-v2-binary-read-error
                                                  :key key}
                                                 (assoc env
                                                        :locked-cb locked-cb
                                                        :operation :read-binary)))]
                             (<?- (locked-cb {:input-stream (ByteArrayInputStream. res)}))
                             (Files/delete meta-path)
                             (Files/delete data-path))
                           (return-value (second value)))))))
                 (finally
                   (<?- (-close c-data-file env))
                   (<?- (-close c-meta-file env)))))))

(defn migrate-old-files [{:keys [base] :as backing} old-store-key serializer read-handlers write-handlers {:keys [sync?] :as env}]
  (async+sync
   sync? *sync-translation*
   (go-try-
    (let [env       (update-in env [:msg :keys] (fn [_] old-store-key))]
      (cond
      ;; ignore the data base
        (includes? old-store-key "data") (do "data" [])

        (includes? old-store-key "meta")
        (vec
         (let [meta-base (str base "/meta")]
           (loop [meta-list-keys #{}
                  [meta-key & meta-store-keys] (list-files meta-base)]
             (if meta-key
               (let [old-path (str meta-base "/" meta-key)
                     env           (assoc-in env [:msg :keys] old-path)
                     env           (assoc env :operation :read-meta)]
                 (recur
                  (conj meta-list-keys
                        (<?- (migrate-file-v2 backing
                                              old-path
                                              serializer read-handlers write-handlers
                                              env)))
                  meta-store-keys))
               meta-list-keys))))
        (includes? old-store-key "B_")
        [{:store-key old-store-key
          :type      :stale-binary
          :msg       "Old binary file detected. Use bget instead of keys for migration."}]

        :else
        [(let [old-path (str base "/" old-store-key)
               key-vec nil
               key (<?- (migrate-file-v1 backing
                                         old-path key-vec
                                         serializer read-handlers write-handlers
                                         env))]
           key)])))))

(defn detect-old-file-schema
  "Detect files using old storage schema for migration.

   konserve's own bookkeeping is not a value in any layout, so it is skipped —
   the fenced-write sidecar otherwise fell through to the `:else` arm and a store
   with `:detect-old-file-schema? true` logged a phantom migration on every
   connect, forever, with a count that never dropped."
  ([base] (detect-old-file-schema nil base))
  ([filesystem base]
   (reduce
    (fn [old-list path]
      (let [store-key (-> ^Path path .toString)]
        (cond
          (or
           (includes? store-key "data")
           (ends-with? store-key ".ksv")
           (kd/internal-artifact? store-key)) old-list
          (re-find #"meta(?!\S)" store-key) (into old-list (detect-old-file-schema filesystem store-key))
          :else                             (into old-list [store-key]))))
    #{}
    (Files/newDirectoryStream (get-path filesystem base)))))

(defn connect-fs-store
  "Create Filestore in given path.
  Optional serializer, read-handlers, write-handlers, buffer-size and config (for fsync) can be changed.

  The :filesystem option allows using a custom java.nio.file.FileSystem (e.g., Jimfs for testing).
  When provided, all path operations will use that filesystem instead of the default.

  Synced writes fail on directory open/force errors on every OS by default.
  :config :allow-unsafe-directory-sync? true explicitly permits skipping directory
  sync on custom filesystems or Windows directory-open AccessDeniedException.
  This unsafe compatibility mode can lose acknowledged writes on system failure.
  This qualifies directory syncing of entries, not hardware power-loss behavior
  or durability of externally created parent directories. delete-store is an
  independent best-effort administrative operation, not a strict deletion receipt.

  Compression and encryption are set UNDER :config, as a type keyword:

      (connect-fs-store path :config {:compressor {:type :lz4}})

  A top-level :compressor/:encryptor is refused rather than ignored -- it used
  to be silently dropped, leaving the store uncompressed while the caller
  believed otherwise.

  Defaults are
  {:base           path
   :serializer     fressian-serializer
   :read-handlers  empty
   :write-handlers empty
   :buffer-size    1 MB
   :filesystem     nil (uses default filesystem)
   :config         config} "
  [path & {:keys [detect-old-file-schema? ephemeral? config filesystem]
           :or {detect-old-file-schema? false
                ephemeral? (fn [^Path path]
                             (some #(re-matches % (-> path .getFileName .toString))
                                   [#"\.nfs.*"]))
                filesystem nil}
           :as params}]
  ;; check config
  ;; NO :compressor / :encryptor here. They were defaults that
  ;; `connect-default-store` never read -- it derives both from
  ;; `(get-in config [:compressor :type])` -- so they were dead, and worse,
  ;; they made a top-level `:compressor` look supported when passing one did
  ;; nothing at all. That path now throws; see connect-default-store.
  ;; CANONICAL SHAPE. The codec group lives under `:config :encoding` -- see
  ;; `konserve.impl.defaults/normalize-store-config`. Emitting it here rather
  ;; than the old spellings is what makes the deprecation warnings mean
  ;; something: konserve's own defaults would otherwise trip them on every
  ;; connect, for every caller, whatever they wrote.
  (let [;; NORMALISE THE CALLER FIRST, then fill defaults into the gaps.
        ;; Order matters and got this wrong once: applying our own
        ;; `:encoding {:serializer :FressianSerializer}` default before
        ;; normalising meant a caller's older `:default-serializer
        ;; :BoringSerializer` found the slot already taken and was dropped --
        ;; reintroducing the exact silent-override bug this shape exists to
        ;; end. Caught by the old-spelling test asserting header byte 3.
        store-config (-> (dissoc params :filesystem)
                         (assoc :config (or config {}))
                         normalize-store-config
                         (update :config #(merge {:sync-blob? true
                                                  :in-place? false
                                                  :lock-blob? true}
                                                 %))
                         (update-in [:config :encoding]
                                    #(merge {:serializer     :FressianSerializer
                                             :read-handlers  (atom {})
                                             :write-handlers (atom {})}
                                            %))
                         (update :buffer-size #(or % (* 1024 1024)))
                         (update :opts #(or % {:sync? false})))
        allow-unsafe? (get-in store-config [:config :allow-unsafe-directory-sync?] false)
        _ (when-not (and (boolean? allow-unsafe?)
                         (not (contains? (:config store-config) :strict-directory-sync?))
                         (or (nil? filesystem) allow-unsafe?
                             (false? (get-in store-config [:config :sync-blob?]))))
            (throw (ex-info "Invalid directory-sync configuration"
                            {:type :konserve/invalid-directory-sync-config})))
        _ (when allow-unsafe?
            (log/warn :konserve/unsafe-directory-sync
                      {:base path
                       :msg "Directory sync may be skipped; acknowledged writes may be lost on system failure."}))
        detect-old-blob (when detect-old-file-schema?
                          (atom (detect-old-file-schema filesystem path)))
        _                  (when detect-old-file-schema?
                             (when-not (empty? @detect-old-blob)
                               (log/info :konserve/old-schema-detected {:count (count @detect-old-blob) :msg "Files in old storage schema detected. Migration for each key will happen transparently the first time a key is accessed. Invoke konserve.core/keys to do so at once. Once all keys are migrated you can deactivate this initial check by setting detect-old-file-schema to false."})))
        backing            (BackingFilestore. path detect-old-blob ephemeral? filesystem)]
    (connect-default-store backing store-config)))

(comment
  (defn reader-helper [start-byte stop-byte store-key]
    (let [path      (Paths/get store-key (into-array String []))
          ac        (AsynchronousFileChannel/open path (into-array StandardOpenOption [StandardOpenOption/READ]))
          bb        (ByteBuffer/allocate (- stop-byte start-byte))]
      (.read
       ac
       bb
       start-byte
       stop-byte
       (proxy [CompletionHandler] []
         (completed [res att]
           (let [arr-bb    (.array bb)]
             (prn (map #(get arr-bb %) (range 0 4)))))
         (failed [t att]
           (prn "fail"))))))

  (reader-helper 0 4 "/tmp/konserve/2c8e57a6-ed4e-5746-9f7e-af7ff2ac25c5.ksv")

  (require '[konserve.core :as k])

  ;; sync

  (def store (connect-fs-store "/tmp/store" :opts {:sync? true}))

  (k/assoc-in store ["foo" :bar] {:foo "baz"} {:sync? true})
  (k/get-in store ["foo"] nil {:sync? true})
  (k/exists? store "foo" {:sync? true})

  (k/assoc-in store [:bar] 42 {:sync? true})
  (k/update-in store [:bar] inc {:sync? true})
  (k/get-in store [:bar] nil {:sync? true})
  (k/dissoc store :bar {:sync? true})

  (k/append store :error-log {:type :horrible} {:sync? true})
  (k/log store :error-log {:sync? true})

  (k/bassoc store :binbar (byte-array (range 10)) {:sync? true})
  (k/bget store :binbar (fn [{:keys [input-stream]}]
                          (map byte (slurp input-stream)))
          {:sync? true})

  ;; async

  (def store (<!! (connect-fs-store "/tmp/store")))

  (<!! (k/assoc-in store ["foo" :bar] {:foo "baz"}))
  (<!! (k/get-in store ["foo"]))
  (<!! (k/exists? store "foo"))

  (<!! (k/assoc-in store [:bar] 42))
  (<!! (k/update-in store [:bar] inc))
  (<!! (k/get-in store [:bar]))
  (<!! (k/dissoc store :bar))

  (<!! (k/append store :error-log {:type :horrible}))
  (<!! (k/log store :error-log))

  (<!! (k/bassoc store :binbar (byte-array (range 10)) {:sync? false}))
  (<!! (k/bget store :binbar (fn [{:keys [input-stream]}]
                               (map byte (slurp input-stream)))
               {:sync? false})))
