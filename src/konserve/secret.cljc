(ns konserve.secret
  "Credentials that redact in diagnostics and require explicit access."
  (:refer-clojure :exclude [ref])
  (:require [clojure.walk :as walk]
            #?(:cljs [cljs.reader :as reader])))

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

(deftype SecretRef [source]
  Object
  (toString [_] (ref-text source))
  #?@(:cljs
      [(toJSON [_] (when (map? source) (clj->js source)))
       IPrintWithWriter
       (-pr-writer [_ writer _] (-write writer (ref-text source)))
       IEquiv
       (-equiv [_ other]
               (and (instance? SecretRef other) (= source (.-source ^SecretRef other))))
       IHash
       (-hash [_] 16391)]
      :clj
      [(equals [_ other]
               (and (instance? SecretRef other) (= source (.-source ^SecretRef other))))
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

(defn ref
  "Make a deferred credential from {:env name}, {:file path}, or a zero-argument function."
  [source]
  (when-not (or (fn? source)
                (and (map? source)
                     (= 1 (count source))
                     (let [[k v] (first source)]
                       (and (#{:env :file} k) (string? v) (seq v)))))
    (throw (ex-info "A SecretRef requires an environment name, file path, or function."
                    {:type ::invalid-ref})))
  (SecretRef. source))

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

(defn reveal
  "Read a literal Secret or resolve a SecretRef on demand. Pass other values through."
  [x]
  (cond
    (secret? x) ((.-value-fn ^Secret x))
    (ref? x)
    (let [source (.-source ^SecretRef x)
          value (try
                  (cond
                    (fn? source) (source)
                    (:env source) #?(:clj (System/getenv (:env source))
                                     :cljs (when (exists? js/process)
                                             (some-> js/process .-env (aget (:env source)))))
                    (:file source) #?(:clj (slurp (:file source))
                                      :cljs (when (exists? js/require)
                                              (.readFileSync (js/require "fs") (:file source) "utf8"))))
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

#?(:cljs (reader/register-tag-parser! 'konserve/secret read-secret))

(defn refuse-serialization
  "Reject a literal or an in-process reference on a data channel."
  [_]
  (throw (ex-info "Cannot serialize a literal Secret or an in-process SecretRef."
                  {:type ::serialization-refused})))

(defn ref-data
  "Return the serializable descriptor of a SecretRef."
  [x]
  (or (descriptor x) (refuse-serialization x)))

(defn check-edn-data!
  "Reject values that can print only in diagnostic form before writing EDN data."
  [value]
  (doseq [x (tree-seq coll? seq value)]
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
