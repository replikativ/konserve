(ns konserve.secret
  "Credentials that redact in diagnostics and require explicit access.

   Read `#konserve/secret` at runtime, from configuration files through
   `clojure.edn/read-string` with `{:readers {'konserve/secret read-secret}}`,
   not as a literal in source code: AOT compilation cannot embed a Secret's
   closure, and ClojureScript cannot emit the value at compile time. The reader
   makes trusted references, so pass it only when reading the deployment's
   own configuration, never untrusted data. ClojureScript does not register it
   globally; on the JVM, `data_readers.cljc` makes it available to
   `clojure.core/read`, which is not for untrusted data either."
  (:refer-clojure :exclude [ref])
  (:require [clojure.walk :as walk]))

(def ^:private redacted "#<Secret redacted>")

(defn- code-unit [s i]
  #?(:cljs (.charCodeAt ^string s i)
     :default (int (nth s i))))

(defn- same-value?
  "Compare equal-length strings without branching on their contents."
  [a b]
  (let [n (count a)]
    (and (= n (count b))
         (loop [i 0 diff 0]
           (if (= i n)
             (zero? diff)
             (recur (inc i) (bit-or diff (bit-xor (code-unit a i) (code-unit b i)))))))))

(deftype Secret [value-fn]
  Object
  (toString [_] redacted)
  #?@(:cljs
      [(toJSON [_] redacted)
       IPrintWithWriter
       (-pr-writer [_ writer _] (-write writer redacted))
       IEquiv
       (-equiv [_ other]
               (and (instance? Secret other)
                    (same-value? (value-fn) ((.-value-fn ^Secret other)))))
       IHash
       (-hash [_] 16387)]
      :clj
      [(equals [_ other]
               (and (instance? Secret other)
                    (same-value? (value-fn) ((.-value-fn ^Secret other)))))
       (hashCode [_] 16387)
       clojure.lang.IHashEq
       (hasheq [_] 16387)]))

(defn- ref-text [source]
  (if (map? source)
    (str "#konserve/secret " (pr-str source))
    "#<SecretRef in-process>"))

(deftype SecretRef [source trusted?]
  Object
  (toString [_] (ref-text source))
  #?@(:cljs
      [(toJSON [_] (when (map? source) (clj->js source)))
       IPrintWithWriter
       (-pr-writer [_ writer _] (-write writer (ref-text source)))
       IEquiv
       (-equiv [_ other]
               (and (instance? SecretRef other)
                    (= source (.-source ^SecretRef other))
                    (= trusted? (.-trusted? ^SecretRef other))))
       IHash
       (-hash [_] 16391)]
      :clj
      [(equals [_ other]
               (and (instance? SecretRef other)
                    (= source (.-source ^SecretRef other))
                    (= trusted? (.-trusted? ^SecretRef other))))
       (hashCode [_] 16391)
       clojure.lang.IHashEq
       (hasheq [_] 16391)]))

#?(:clj
   (do
     (defmethod print-method #?(:jolt "konserve.secret.Secret" :clj Secret)
       [_ ^java.io.Writer w]
       (.write w redacted))
     (defmethod print-dup #?(:jolt "konserve.secret.Secret" :clj Secret)
       [s w]
       (print-method s w))
     (defmethod print-method #?(:jolt "konserve.secret.SecretRef" :clj SecretRef)
       [s ^java.io.Writer w]
       (.write w (str s)))
     (defmethod print-dup #?(:jolt "konserve.secret.SecretRef" :clj SecretRef)
       [s w]
       (print-method s w))))

(defn secret?
  "True for a literal Secret."
  [x]
  (instance? Secret x))

(defn ref?
  "True for a deferred credential."
  [x]
  (instance? SecretRef x))

(defn credential?
  "True for a literal or deferred credential."
  [x]
  (or (secret? x) (ref? x)))

(defn secret
  "Wrap a literal string. A Secret passed in is returned unchanged."
  [x]
  (cond
    (secret? x) x
    (string? x) (Secret. (fn [] x))
    :else (throw (ex-info "A Secret requires a string." {:type ::invalid-secret}))))

(defn- descriptor? [source]
  (and (map? source)
       (= 1 (count source))
       (let [[k v] (first source)]
         (and (#{:env :file} k) (string? v) (seq v)))))

(defn ref
  "Make a deferred credential from {:env name}, {:file path}, or a zero-argument function.
   Use it for references the deployment itself configures. A reference decoded from
   data that crossed a process boundary is untrusted; see `data-ref`."
  [source]
  (when-not (or (fn? source) (descriptor? source))
    (throw (ex-info "A SecretRef requires an environment name, file path, or function."
                    {:type ::invalid-ref})))
  (SecretRef. source true))

(defn data-ref
  "Make an untrusted reference from a descriptor decoded from data: a request, a
   message or a stored value. It prints and serializes like any reference, but
   `reveal` refuses it. A server replaces it with a reference or value its own
   allowlist approves; otherwise a caller could name the server's environment
   variables or files and receive their contents through a backend it controls."
  [source]
  (when-not (descriptor? source)
    (throw (ex-info "A SecretRef requires an environment name or file path."
                    {:type ::invalid-ref})))
  (SecretRef. source false))

(defn trusted-ref?
  "True for a reference made by `ref`, false for one decoded from data."
  [x]
  (and (instance? SecretRef x) (true? (.-trusted? ^SecretRef x))))

(defn from-fn
  "Make a deferred credential from a zero-argument in-process function."
  [f]
  (when-not (fn? f)
    (throw (ex-info "Expected a credential function." {:type ::invalid-ref})))
  (ref f))

(defn descriptor
  "Return the data descriptor of a SecretRef, or nil for an in-process function."
  [^SecretRef x]
  (let [source (.-source x)]
    (when (map? source) source)))

(def max-file-bytes
  "The largest credential file a {:file path} reference reads."
  65536)

(defn- local-path? [path]
  ;; A scheme of two or more characters marks a URL; one letter is a Windows drive.
  (not (re-find #"^[A-Za-z][A-Za-z0-9+.-]+:" path)))

#?(:jolt nil
   :clj
   (defn- read-local-file [^String path]
     (let [file (java.io.File. path)]
       (when-not (.isFile file)
         (throw (ex-info "Not a regular file." {})))
       (with-open [in (java.io.FileInputStream. file)]
         (let [out (java.io.ByteArrayOutputStream.)
               buf (byte-array 4096)]
           (loop []
             (let [n (.read in buf)]
               (when (pos? n)
                 (.write out buf 0 n)
                 (when (> (.size out) max-file-bytes)
                   (throw (ex-info "Credential file too large." {})))
                 (recur))))
           (String. (.toByteArray out) "UTF-8"))))))

#?(:cljs
   (defn- read-local-file [path]
     (let [fs (js/require "fs")
           ;; Refuse a FIFO or device before opening it, and open without
           ;; blocking in case the path changed in between; the descriptor's
           ;; own type is checked again below.
           _ (when-not (.isFile (.statSync fs path))
               (throw (ex-info "Not a regular file." {})))
           fd (.openSync fs path (bit-or (.. fs -constants -O_RDONLY)
                                         (or (.. fs -constants -O_NONBLOCK) 0)))]
       (try
         (when-not (.isFile (.fstatSync fs fd))
           (throw (ex-info "Not a regular file." {})))
         ;; Count what is read rather than trust the reported size: a growing
         ;; file or a /proc entry reports less than it yields.
         (let [buf (.alloc js/Buffer (inc max-file-bytes))]
           (loop [n 0]
             (let [r (.readSync fs fd buf n (- (.-length buf) n) nil)]
               (cond
                 (zero? r) (.toString buf "utf8" 0 n)
                 (> (+ n r) max-file-bytes) (throw (ex-info "Credential file too large." {}))
                 :else (recur (+ n r))))))
         (finally (.closeSync fs fd))))))

(defn- read-file
  "Read a credential file from the local file system only: never a URL, a device
   or more than `max-file-bytes`. On the JVM and Node; Jolt reads with `slurp`,
   without the regular-file check or the bound. Symbolic links are followed, so
   a deployment that approves a path approves what it points to."
  [path]
  (when-not (local-path? path)
    (throw (ex-info "A {:file ...} reference must name a local path." {})))
  #?(:jolt (slurp path)
     :clj (read-local-file path)
     :cljs (when (exists? js/require)
             (read-local-file path))))

(defn reveal
  "Read a literal Secret or resolve a SecretRef on demand. Pass other values through.
   An untrusted reference (see `data-ref`) is refused."
  [x]
  (cond
    (secret? x) ((.-value-fn ^Secret x))
    (ref? x)
    (let [source (.-source ^SecretRef x)
          _ (when-not (trusted-ref? x)
              (throw (ex-info "This SecretRef came from external data and needs deployment approval."
                              {:type ::ref-not-approved :ref source})))
          value (try
                  (cond
                    (fn? source) (source)
                    (:env source) #?(:clj (System/getenv (:env source))
                                     :cljs (when (exists? js/process)
                                             (some-> js/process .-env (aget (:env source)))))
                    (:file source) (read-file (:file source)))
                  (catch #?(:clj Exception :cljs :default) _
                    (throw (ex-info "Could not resolve SecretRef." {:type ::resolution-failed}))))]
      (if (string? value)
        value
        (throw (ex-info "SecretRef did not resolve to a string." {:type ::resolution-failed}))))
    :else x))

(defn read-secret
  "Reader for #konserve/secret. A map describes a reference."
  [form]
  (if (map? form) (ref form) (secret form)))

(defn refuse-serialization
  "Reject a literal or an in-process reference on a data channel."
  [_]
  (throw (ex-info "Cannot serialize a literal Secret or an in-process SecretRef."
                  {:type ::serialization-refused})))

(defn ref-data
  "Return the serializable descriptor of a SecretRef."
  [x]
  (or (descriptor x) (refuse-serialization x)))

#?(:jolt nil
   :default
   (defn- deref-value
     "What the printer shows of a reference, as a one-element seq: an atom,
      agent or volatile, or a delay, future or promise once realized and not
      failed. A var prints its name, not its value."
     [x]
     (when (and #?(:clj (instance? clojure.lang.IDeref x) :cljs (satisfies? IDeref x))
                (not (var? x))
                (or (not #?(:clj (instance? clojure.lang.IPending x) :cljs (satisfies? IPending x)))
                    (realized? x)))
       (try [@x]
            (catch #?(:clj Throwable :cljs :default) _ nil)))))

(defn- printed-children
  "What the printer may write for x besides x itself: collection elements
   (Java maps and collections on the JVM), a tagged literal's form, metadata
   (with *print-meta*), and exception data."
  [x]
  (concat (cond
            (coll? x) (seq x)
            (tagged-literal? x) [(:form x)]
            #?@(:cljs [(array? x) (seq x)
                       ;; js-keys enumerates inherited properties too, as the
                       ;; printer does.
                       (object? x) (map #(unchecked-get x %) (js-keys x))
                       (satisfies? IDeref x) (deref-value x)])
            #?@(:jolt []
                :clj [(instance? java.util.Map x)
                      (mapcat (fn [^java.util.Map$Entry e] [(.getKey e) (.getValue e)])
                              (.entrySet ^java.util.Map x))
                      (instance? java.util.Collection x) (seq x)
                      (reader-conditional? x) [(:form x)]
                      (instance? clojure.lang.IDeref x) (deref-value x)]))
          (when-let [m (meta x)] [m])
          (when-let [d (ex-data x)] [d])
          (when-let [c (ex-cause x)] [c])))

(defn- printed-branch? [x]
  (or (coll? x) (tagged-literal? x)
      #?(:jolt false
         :clj (or (instance? java.util.Map x) (instance? java.util.Collection x)
                  (reader-conditional? x) (instance? clojure.lang.IDeref x))
         :cljs (or (array? x) (object? x) (satisfies? IDeref x)))
      (meta x) (ex-data x) (ex-cause x)))

(defn check-edn-data!
  "Reject values that can print only in diagnostic form before writing EDN data.
   Walks what the printer walks; a mutable collection that contains itself
   would not terminate here, as it would not when printed."
  [value]
  (doseq [x (tree-seq printed-branch? printed-children value)]
    (cond
      (secret? x) (refuse-serialization x)
      (ref? x) (ref-data x))))

(defn redact
  "Replace Secrets with a diagnostic string and refs with their descriptors."
  [value]
  (walk/postwalk (fn [x]
                   (cond
                     (secret? x) redacted
                     (ref? x) (or (descriptor x) "#<SecretRef in-process>")
                     :else x))
                 value))

(defn contains-credential?
  "Whether a data structure contains a Secret or SecretRef."
  [value]
  (boolean (some credential? (tree-seq coll? seq value))))

(defn uri-userinfo?
  "Whether a URI string contains userinfo in its authority."
  [value]
  (and (string? value)
       (boolean (re-find #"(?i)^[a-z][a-z0-9+.-]*:(?:[a-z][a-z0-9+.-]*:)?//[^/?#]*@" value))))
