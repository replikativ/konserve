(ns konserve.node-filestore
  (:require-macros [cljs.core.async.macros :refer [go]])
  (:require [cljs.core.async :refer [take! <! put! take! close!]]
            [cljs.nodejs :as node]
            [cljs-node-io.core :as io]
            [cljs-node-io.fs :as iofs]
            [clojure.string :as string]
            [konserve.compressor]
            [konserve.encryptor]
            [konserve.impl.defaults :as defaults]
            [konserve.impl.storage-layout :as storage-layout]
            [konserve.protocols :as protocols]
            [konserve.serializers]
            [konserve.store :as store]
            [konserve.utils :refer-macros [with-promise]]
            [replikativ.logging :as log]))

(def stream (node/require "stream"))
(def path (node/require "path"))
(def fs (node/require "fs"))

;;==============================================================================
;; synchronous FileChannel

(defn- _lock
  "Tries to open a .lock file exclusively.
   If fails --> throws
   If succeeds --> returns a reified IPBackingLock impl which can delete the .lock file"
  [^FileChannel this]
  (let [lock (iofs/lock-file (.-path this))
        release #(when (some? (.-locked this))
                   (.release lock)
                   (set! (.-locked this) nil))
        lock (reify
               Object
               (release [_] (release))
               storage-layout/PBackingLock
               (-release [_ env]
                 (if (:sync? env)
                   (release)
                   (go (release)))))]
    (set! (.-locked this) lock)
    lock))

(defn verify-read-size
  [expected actual]
  (when-not (== expected actual)
    (throw (js/Error. (str "Expected " expected " bytes, but read " actual)))))

(defn verify-write-size
  [expected actual]
  (when-not (== expected actual)
    (throw (js/Error. (str "Expected to write " expected " bytes, but wrote " actual)))))

(deftype FileChannel [path fd open? locked]
  storage-layout/PBackingBlob
  (-sync [this _env] (.force this true))
  (-close [this _env] (.close this))
  (-get-lock [this _env] (.lock this))
  (-read-header [_this _env]
    (let [buf (js/Buffer.alloc storage-layout/header-size)
          bytes-read (iofs/read fd buf {:position 0})]
      (verify-read-size storage-layout/header-size bytes-read)
      buf))
  (-read-meta [_this meta-size _env]
    (let [buf (js/Buffer.alloc meta-size)
          bytes-read (iofs/read fd buf {:position storage-layout/header-size})]
      (verify-read-size meta-size bytes-read)
      buf))
  (-read-value [_this meta-size _env]
    (let [blob-size ^number (.-size (fs.fstatSync fd))
          value-size (- blob-size meta-size storage-layout/header-size)
          buf (js/Buffer.alloc value-size)
          pos (+ meta-size storage-layout/header-size)
          bytes-read (iofs/read fd buf {:position pos :length (alength buf)})]
      (verify-read-size value-size bytes-read)
      buf))
  (-read-binary [_this meta-size locked-cb _env]
    ;; `iofs/read`'s positional arity is (fd buffer BUFFER-offset length
    ;; FILE-position). This passed the file offset as the buffer offset and read
    ;; from position 0 — both arguments in the wrong place. Since the header
    ;; guarantees offset > 0, buffer-offset + length always exceeded the buffer,
    ;; so every sync bget raised ERR_OUT_OF_RANGE; no test caught it because the
    ;; existing coverage goes through the async path. Uses the options-map arity
    ;; now, like -read-value directly above, where the two cannot be confused.
    (let [blob-size ^number (.-size (fs.fstatSync fd))
          offset (+ meta-size storage-layout/header-size)
          value-len (- blob-size offset)
          blob (js/Buffer.alloc value-len)
          bytes-read (iofs/read fd blob {:position offset :length value-len})]
      (verify-read-size value-len bytes-read)
      (locked-cb {:blob blob})))
  (-write-header [_this header _env]
    (let [buffer (js/Buffer.from header)
          bytes-written (iofs/write fd buffer {:position 0})]
      (verify-write-size (alength header) bytes-written)))
  (-write-meta [_this meta-arr _env]
    (let [buffer (js/Buffer.from meta-arr)
          pos storage-layout/header-size
          bytes-written (iofs/write fd buffer {:position pos})]
      (verify-write-size (alength buffer) bytes-written)))
  (-write-value [_this value-arr meta-size _env]
    (let [buffer (js/Buffer.from value-arr)
          pos (+ storage-layout/header-size meta-size)
          bytes-written (iofs/write fd buffer {:position pos})]
      (verify-write-size (alength buffer) bytes-written)
      ;; The value is the last segment, so the file ends here.
      (fs.ftruncateSync fd (+ pos (alength buffer)))))
  (-write-binary [_this meta-size blob _env]
    (let [buffer  (js/Buffer.from blob)
          pos     (+ storage-layout/header-size meta-size)
          bytes-written (iofs/write fd buffer {:position pos})]
      (verify-write-size (alength buffer) bytes-written)
      (fs.ftruncateSync fd (+ pos (alength buffer)))))
  Object
  (force [_this _] (fs.fsyncSync fd))
  (close [this]
    (when (.-open? this)
      (fs.closeSync (.-fd this))
      (when locked
        (.release locked))
      (set! (.-open? this) false)))
  (lock [this] (_lock this)))

(defn ^FileChannel open-file-channel
  ([path] (open-file-channel path {}))
  ([path {flags :flags}]
   (let [fd (if flags
              (fs.openSync path flags)
              (try
                (fs.openSync path "wx+")
                (catch js/Error _
                  (fs.openSync path "a+"))))]
     (FileChannel. path fd true nil))))

;;==============================================================================
;; AsyncFileChannel

(defn- _force-async
  [^AsyncFileChannel this _]
  (with-promise out
    (fs.fsync (.-fd this)
              (fn [?err]
                (if (some? ?err)
                  (put! out ?err)
                  (close! out))))))

(defn- _close-async
  "close fd, cleanup lockfile if any"
  [^AsyncFileChannel this]
  (with-promise out
    (if-not (.-open? this)
      (close! out)
      (fs.close (.-fd this)
                (fn [?err]
                  (if (some? ?err)
                    (put! out ?err)
                    (do
                      (set! (.-open? this) false)
                      (if (.-locked this)
                        (take! (.release (.-locked this))
                               (fn [?err]
                                 (if ?err
                                   (put! out ?err)
                                   (close! out))))
                        (close! out)))))))))

(defn- _lock-async
  [^AsyncFileChannel fc]
  (with-promise out
    (take! (iofs/alock-file (.-path fc))
           (fn [[?err lock]]
             (if (some? ?err)
               (put! out ?err)
               (let [release #(go (or (first (<! (.release lock)))
                                      (set! (.-locked fc) nil)))
                     lock  (reify
                             storage-layout/PBackingLock
                             (-release [this env] (release))
                             Object
                             (release [this] (release)))]
                 (set! (.-locked fc) lock)
                 (put! out lock)))))))

(defn- afread
  "Read data from the fd into a chan. yields err|buf"
  [fd buf pos]
  (with-promise out
    (fs.read fd buf 0 (alength buf) pos
             (fn [?err bytes-read]
               (if (some? ?err)
                 (put! out ?err)
                 (do
                   (assert (== bytes-read (alength buf)))
                   (put! out buf)))))))

(defn- afwrite
  "Write ALL of `buf` at `pos`. yields ?err

   A short write is re-issued from where it stopped. `?byte-count` used to be
   ignored, so a short `fs.write` published a truncated staging blob as a
   success — the async twin of what the sync path's `verify-write-size` catches."
  [fd buf pos]
  (let [buf (js/Buffer.from buf)
        len (alength buf)]
    (with-promise out
      (letfn [(step [offset p]
                (if (< offset len)
                  (fs.write fd buf offset (- len offset) p
                            (fn [?err ?n _]
                              (if ?err
                                (put! out ?err)
                                (step (+ offset ?n) (+ p ?n)))))
                  (close! out)))]
        (step 0 pos)))))

(defn- aftruncate
  "Cut the file at `size`. yields ?err"
  [fd size]
  (with-promise out
    (fs.ftruncate fd size
                  (fn [?err]
                    (if ?err (put! out ?err) (close! out))))))

(defn- afsize
  "The size of the file in bytes. yields ;=> [?err ?size]"
  [fd]
  (with-promise out
    (fs.fstat fd
              (fn [?err ?stat]
                (if ?err
                  (put! out [?err])
                  (put! out [nil (.-size ?stat)]))))))

(defn- afread-binary ;=> ch<readable|err>
  [fd meta-size locked-cb _env]
  (with-promise out
    (take! (afsize fd)
           (fn [[?err total-size]]
             (if (some? ?err)
               (put! out ?err)
               (try
                 (let [opts #js{:fd fd
                                :encoding ""
                                :start (+ meta-size storage-layout/header-size)
                                :autoClose false}
                       _readable-fired? (atom false)
                       rstream ^fs.ReadStream (fs.createReadStream nil opts)]
                   (.on rstream "readable"
                        (fn []
                          (when-not @_readable-fired?
                            (reset! _readable-fired? true)
                            (let [ret (locked-cb {:input-stream rstream :size total-size})]
                              (take! ret (fn [res] (put! out res)))))))
                   (.on rstream "error"
                        (fn [err]
                          (put! out (ex-info "error reading from stream" {:cause err})))))
                 (catch js/Error err
                   (put! out (ex-info "error creating readstream" {:cause err})))))))))

(defn- afwrite-binary ;  => ch<?err>
  [fd meta-size blob _env]
  (with-promise out
    (try
      (let [pos     (+ storage-layout/header-size meta-size)
            rstream (io/readable blob)
            wstream (fs.createWriteStream nil #js{:fd fd
                                                  :start pos
                                                  :encoding ""
                                                  :autoClose false})]
        (stream.pipeline rstream wstream
                         (fn [?err]
                           (if (some? ?err)
                             (put! out ?err)
                             ;; See -write-value: the file ends where the stream did.
                             (fs.ftruncate fd (+ pos (.-bytesWritten wstream))
                                           (fn [?err]
                                             (if ?err (put! out ?err) (close! out))))))))
      (catch js/Error e
        (put! out e)))))

(deftype AsyncFileChannel [path fd open? locked]
  storage-layout/PBackingBlob
  (-sync [this _env] (.force this true))
  (-close [this _env] (.close this))
  (-get-lock [this _env] (.lock this))
  (-read-header [_this _env] ;=> ch<buf|err>
    (let [buf (js/Buffer.alloc storage-layout/header-size)]
      (afread fd buf 0)))
  (-read-meta [_this meta-size _env] ;=> ch<buf|err>
    (let [buf (js/Buffer.alloc meta-size)]
      (afread fd buf storage-layout/header-size)))
  (-read-value [_this meta-size _env] ;=> ch<buf|err>
    (go
      (let [[?err blob-size] (<! (afsize fd))]
        (or ?err
            (let [size (- blob-size meta-size storage-layout/header-size)
                  pos (+ meta-size storage-layout/header-size)
                  buf (js/Buffer.alloc size)]
              (<! (afread fd buf pos)))))))
  (-read-binary [_this meta-size locked-cb _env]
    (afread-binary fd meta-size locked-cb _env))
  (-write-header [_this header _env]
    (afwrite fd header 0))
  (-write-meta [_this meta-arr _env]
    (let [buffer (js/Buffer.from meta-arr)]
      (afwrite fd buffer storage-layout/header-size)))
  (-write-value [_this value-arr meta-size _env] ;=> ch<?err>
    (let [buffer (js/Buffer.from value-arr)
          pos (+ storage-layout/header-size meta-size)]
      ;; The value is the last segment, so the file ends here — in `:in-place?`
      ;; mode the file is reused, and a shorter value kept the old tail.
      (go (or (<! (afwrite fd buffer pos))
              (<! (aftruncate fd (+ pos (alength buffer))))))))
  (-write-binary [_this meta-size blob env]
    (afwrite-binary fd meta-size blob env)) ;=> ch<?err>
  Object
  (force [this metadata?] (_force-async this metadata?))
  (close [this] (_close-async this))
  (lock [this] (_lock-async this)))

(defn open-async-file-channel ;=> ch<err|fc>
  ([path] (open-async-file-channel path {}))
  ([path {flags :flags}]
   (go
     (if flags
       (let [[?err fd] (<! (iofs/aopen path flags))]
         (or ?err (AsyncFileChannel. path fd true nil)))
       (let [[?err fd] (<! (iofs/aopen path "wx+"))]
        ;; if file exists expect this to fail, so we retry with append else
        ;; we clobber contents. On node this is necessary because an existence
        ;; check can create race condition between io ticks, better to fail
         (if (nil? ?err)
           (AsyncFileChannel. path fd true nil)
           (let [[?err fd] (<! (iofs/aopen path "a+"))]
             (or ?err (AsyncFileChannel. path fd true nil)))))))))

;;==============================================================================
;;  synchronous backing impl

(defn list-files ;=> Vector<String>
  "Lists all files on the first level of a directory."
  ([directory]
   (list-files directory (fn [_] false)))
  ([directory ephemeral?]
   (into []
         (remove ephemeral?)
         (iofs/readdir directory))))

(defn count-konserve-keys
  "Counts konserve files in the directory."
  [dir]
  (reduce (fn [c p] (if (string/ends-with? p ".ksv") (inc c) c))
          0
          (list-files dir)))

(defn- copy
  "Copy a blob from one key to another."
  [base from to _env]
  (fs.copyFileSync (path.join base from) (path.join base to)))

(defn- atomic-move
  "Atomically move (rename) a blob."
  [^string base from to _env]
  ;; https://stackoverflow.com/questions/66780210/is-fs-renamesync-an-atomic-operation-that-is-resistant-to-corruption
  (let [current-path (path.join base from)
        next-path (path.join base to)]
    (iofs/rename current-path next-path)))

(defn check-and-create-backing-store
  "Helper Function to Check if Base is not writable"
  [^string base]
  (let [f         ^fs.File (io/file base)
        test-file ^fs.File (io/file (path.join base (str (random-uuid))))]
    (when-not (.exists f)
      (.mkdir f))
    (when-not (.createNewFile test-file)
      (throw (ex-info "Cannot write to base." {:type   :not-writable
                                               :base base})))
    (.delete test-file)))

(defn store-exists?
  "Check if underlying store already exists."
  [^string base]
  (let [f ^fs.File (io/file base)]
    (if (.exists f)
      (do (log/info :konserve/store-exists {:base (str base) :key-count (count-konserve-keys base)})
          true)
      (do (log/info :konserve/store-not-found {:base (str base)})
          false))))

(defn- sync-base
  "Helper Function to synchronize the base of the filestore"
  [^string base]
  ;; https://www.reddit.com/r/node/comments/4r8k11/how_to_call_fsync_on_a_directory/
  (let [fc (open-file-channel base {:flags "r"})]
    (.force fc true)
    (.close fc)))

(defn delete-store
  "Permanently deletes the base of the store with all files."
  [^string base]
  (let [f             (io/file base)
        parent-base (.getParent f)]
    (doseq [c (.list (io/file base))]
      (.delete (io/file (path.join base c))))
    (.delete f)
    (try
      (sync-base parent-base)
      nil
      (catch js/Error e
        e))))

;;==============================================================================
;;  async backing impl

(defn list-files-async
  ([directory]
   (list-files-async directory (fn [_] false)))
  ([directory ephemeral?]
   (with-promise out
     (take! (iofs/areaddir directory)
            (fn [[?err ?files :as res]]
              (put! out (or ?err (into [] (remove ephemeral?) ?files))))))))

(defn- copy-async
  "Copy a blob from one key to another."
  [^string base from to _env]
  (with-promise out
    (fs.copyFile (path.join base from) (path.join base to)
                 (fn [?err]
                   (if (some? ?err)
                     (put! out ?err)
                     (close! out))))))

(defn- atomic-move-async
  "Atomically move (rename) a blob."
  [^string base from to _env]
  ;; https://stackoverflow.com/questions/66780210/is-fs-renamesync-an-atomic-operation-that-is-resistant-to-corruption
  (with-promise out
    (take! (iofs/arename (path.join base from) (path.join base to))
           (fn [[?err]]
             (if (some? ?err)
               (put! out ?err)
               (close! out))))))

(defn check-and-create-backing-store-async
  "Helper Function to Check if Base is not writable"
  [^string base]
  (let [test-path (path.join base (str (random-uuid)))]
    (go
      (or (and (not (<! (iofs/aexists? base)))
               (first (<! (iofs/amkdir base))))
          (first (<! (iofs/awrite-file test-path "" {:flags "w"})))
          (first (<! (iofs/aunlink test-path)))))))

(defn- sync-base-async
  "Helper Function to synchronize the base of the filestore.

   `open-async-file-channel` yields `err | fc`, so the error has to be checked before
   the channel is used — calling `.force` on an Error is a TypeError. This went
   unnoticed because the only caller (`delete-store-async`) never actually reached it."
  [^string base]
  ;; https://www.reddit.com/r/node/comments/4r8k11/how_to_call_fsync_on_a_directory/
  (go
    (let [fc (<! (open-async-file-channel base {:flags "r"}))]
      (if (instance? js/Error fc)
        fc
        (or (<! (.force fc true))
            (<! (.close fc)))))))

(defn- store-exists?-async
  "Checks if path exists."
  [base]
  (with-promise out
    (take! (iofs/aexists? base)
           (fn [yes?]
             (if yes?
               (log/info :konserve/store-exists {:base (str base) :key-count (count-konserve-keys base)})
               (log/info :konserve/store-not-found {:base (str base)}))
             (put! out yes?)))))

(defn delete-store-async
  "Permanently deletes the base of the store with all files.

   Returns nil on success and the error on failure — the same contract as the sync
   `delete-store` above.

   Two bugs lived here, both hidden because `-delete-store :file` only ever called the
   SYNC variant until the store multimethod was taught to honour `:sync?`:

   1. `iofs/arm-r` yields **`[?err]`** — a vector (see its docstring) — not a bare err.
      Binding it as `?err` made the success value `[nil]`, which is truthy, so this
      ALWAYS took the error branch: it returned `[nil]` as if it were an error, and
      `sync-base-async` was never called — the parent directory was never fsynced.
      Sibling helpers here already destructure it correctly (`_lock-async`).
   2. It fsynced `base` — the directory `arm-r` had just deleted — where the sync twin
      correctly fsyncs the PARENT (that is the point: you fsync the parent after
      removing a child). Opening the deleted dir failed, and `sync-base-async` then
      called `.force` on the resulting Error.
   3. Even on the intended path it piped `sync-base-async`'s value straight through
      instead of normalising to nil like the sync twin does."
  [^string base]
  (let [parent-base (.getParent (io/file base))]
    (with-promise out
      (take! (iofs/arm-r base)
             (fn [[?err]]
               (if (some? ?err)
                 (put! out ?err)
                 (take! (sync-base-async parent-base)
                        (fn [?sync-err]
                          (if (some? ?sync-err)
                            (put! out ?sync-err)
                            (close! out))))))))))

;;==============================================================================

(defn- _delete-blob
  "Delete a blob object under path."
  [^NodejsBackingFilestore this store-key env]
  (let [store-path (path.join (.-base this) store-key)]
    (if (:sync? env)
      (iofs/unlink store-path)
      (with-promise out
        (take! (iofs/aunlink store-path)
               (fn [[?err]]
                 (if (some? ?err)
                   (put! out ?err)
                   (close! out))))))))

(defn- _migratable
  "Check if blob exists elsewhere and return a migration key or nil."
  [^NodejsBackingFilestore this _key store-key _]
  (when-let [detected-old-blobs (.-detected-old-blobs this)]
    (let [uuid-key (defaults/store-key->uuid-key store-key)]
      (or (@detected-old-blobs (path.join (.-base this) "meta" uuid-key))
          (@detected-old-blobs (path.join (.-base this) uuid-key))
          (@detected-old-blobs (path.join (.-base this) (str "B_" uuid-key)))))))

(defrecord NodejsBackingFilestore
           [base detected-old-blobs ephemeral?]
  protocols/PConditionalWrite
  ;; :machine. `_lock` opens an exclusive `.lock` FILE, so a second process
  ;; attempting the same path fails and the compare-and-write is one step for
  ;; processes on this filesystem. Not beyond it.
  (-conditional-write-domain [_] :machine)

  storage-layout/PBackingStore
  (-create-blob [_this store-key env]
    (let [store-path (path.join base store-key)]
      (cond
        (not (:must-exist? env))
        (if (:sync? env)
          (open-file-channel store-path)
          (open-async-file-channel store-path))

        (:sync? env)
        (try (open-file-channel store-path {:flags "r+"})
             (catch js/Error e
               (throw (if (= "ENOENT" (.-code e)) (storage-layout/store-key-not-found-ex store-key) e))))

        :else
        (go (let [res (<! (open-async-file-channel store-path {:flags "r+"}))]
              (if (and (instance? js/Error res) (= "ENOENT" (.-code res)))
                (storage-layout/store-key-not-found-ex store-key)
                res))))))
  (-delete-blob [this store-key env] (_delete-blob this store-key env))
  (-blob-exists? [this store-key env]
    (let [store-path (path.join (.-base this) store-key)]
      (if (:sync? env)
        (iofs/exists? store-path)
        (iofs/aexists? store-path))))
  (-migratable [this key store-key env]
    (cond-> (_migratable this key store-key env) (not (:sync? env)) go))
  (-migrate [_this _migration-key _key-vec _serializer _read-handlers _write-handlers _env] (throw (js/Error "TODO")))
  (-handle-foreign-key [_this _migration-key _serializer _read-handlers _write-handlers _env] (throw (js/Error "TODO")))
  (-keys [this env]
    (if (:sync? env)
      (list-files base (.-ephemeral? this))
      (list-files-async base (.-ephemeral? this))))
  (-copy [_this from to env]
    ;; `base`, as `-atomic-move` passes: `this` is the record, and every
    ;; in-place write (which copies a `.backup` first) died on it.
    (if (:sync? env)
      (copy base from to env)
      (copy-async base from to env)))
  (-atomic-move [_this from to env]
    (if (:sync? env)
      (atomic-move base from to env)
      (atomic-move-async base from to env)))
  (-create-store [_this env]
    (if (:sync? env)
      (check-and-create-backing-store base)
      (check-and-create-backing-store-async base)))
  (-delete-store [_this env]
    (if (:sync? env)
      (delete-store (:base env))
      (delete-store-async (:base env))))
  (-store-exists? [_this env]
    (if (:sync? env)
      (store-exists? base)
      (store-exists?-async base)))
  (-sync-store [_this env]
    (if (:sync? env)
      (sync-base base)
      (sync-base-async base))))

(defn detect-old-file-schema [& _args] (throw (js/Error "TODO detect-old-file-schema")))

(defn connect-fs-store
  "Create Filestore in given path.
   Optional serializer, read-handlers, write-handlers, buffer-size and config (for fsync) can be changed.

   + the `k/bget` callback gets different args depending on `:sync?`
     - async bget callbacks recieve `{:input-stream <fs.readStream>}` akin to
       the same call on the JVM filestore impl. These streams are opened to the
       same fd that konserve is managing for the blob, so users should not call
       destroy() or it will raise an error
     - sync bget callbacks are called with `{:blob <js/Buffer>}`

   {:base           path
    :serializer     fressian-serializer
    :read-handlers  empty
    :write-handlers empty
    :buffer-size    1 MB
    :config         config} "
  [path & {:keys [detect-old-file-schema? ephemeral? config]
           :or {detect-old-file-schema? false
                ephemeral? (fn [pathstr]
                             (some #(re-matches % pathstr)
                                   [#"\.nfs.*"]))}
           :as params}]
  ;; check config
  (let [store-config (merge {:default-serializer :FressianSerializer
                             :compressor         konserve.compressor/null-compressor
                             :encryptor          konserve.encryptor/null-encryptor
                             :read-handlers      (atom {})
                             :write-handlers     (atom {})
                             :buffer-size        (* 1024 1024)
                             :opts               {:sync? false}
                             :config             (merge {:sync-blob? true
                                                         :in-place? false
                                                         :lock-blob? true}
                                                        config)}
                            (dissoc params :config))
        detect-old-blob (when detect-old-file-schema?
                          (atom (detect-old-file-schema path)))
        _                  (when detect-old-file-schema?
                             (when-not (empty? @detect-old-blob)
                               (log/info :konserve/old-schema-detected {:count (count @detect-old-blob) :msg "Files in old storage schema detected. Migration for each key will happen transparently the first time a key is accessed. Invoke konserve.core/keys to do so at once. Once all keys are migrated you can deactivate this initial check by setting detect-old-file-schema to false."})))
        backing            (NodejsBackingFilestore. path detect-old-blob ephemeral?)]
    (defaults/connect-default-store backing store-config)))

;; =============================================================================
;; Multimethod Registration for konserve.store dispatch
;; =============================================================================

(defmethod store/-connect-store :file
  [{:keys [path config] :as all-config} opts]
  (let [opts (or opts {:sync? false})
        exists (store-exists? path)]
    (when-not exists
      (throw (ex-info (str "File store does not exist at path: " path)
                      {:path path :config all-config})))
    (connect-fs-store path
                      :config config
                      :opts opts)))

(defmethod store/-create-store :file
  [{:keys [path config] :as all-config} opts]
  (let [opts (or opts {:sync? false})
        exists (store-exists? path)]
    (when exists
      (throw (ex-info (str "File store already exists at path: " path)
                      {:path path :config all-config})))
    (connect-fs-store path
                      :config config
                      :opts opts)))

(defmethod store/-store-exists? :file
  [{:keys [path]} opts]
  (let [exists (store-exists? path)]
    (if (:sync? opts)
      exists
      (go exists))))

(defmethod store/-delete-store :file
  [{:keys [path]} opts]
  ;; Honour :sync? like -store-exists?/-release-store do. This used to call the
  ;; blocking `delete-store` and ignore opts entirely, so an async caller got a plain
  ;; value where the contract promises a channel — and the non-blocking variant that
  ;; already existed went unused.
  (if (:sync? opts)
    (delete-store path)
    (delete-store-async path)))

(defmethod store/-release-store :file
  [_config _store opts]
  (if (:sync? opts) nil (go nil)))
