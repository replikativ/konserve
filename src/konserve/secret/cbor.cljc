(ns konserve.secret.cbor
  "Credential handlers for ordinary boring registries and authenticated requests."
  (:require [boring.core :as boring]
            [org.replikativ.geheimnis.codec :as codec]
            #?(:clj [konserve.secret :as secret]
               :cljs [konserve.secret :as secret :refer [Secret SecretRef]]))
  #?(:clj (:import [konserve.secret Secret SecretRef])))

(def ^:private literal-name "konserve.secret/Secret")
(def ^:private ref-name "konserve.secret/SecretRef")
(def ^:private frame-name "konserve.secret/TransportFrame")

(def operations
  "The requests that may carry literal credentials: creating, deleting and
   connecting to a store, and writing to one, when the receiving server does
   not hold its access."
  #{:create-database :delete-database :connect-database :transact})

(defn install
  "Refuse literal credentials and serialize refs by descriptor. Refs decode as
   untrusted (`konserve.secret/data-ref`)."
  [registry]
  (-> registry
      (boring/register-tag 27 Secret secret/refuse-serialization nil)
      (boring/register-record literal-name secret/refuse-serialization)
      (boring/register-tag 27 SecretRef (fn [x] [ref-name (secret/ref-data x)]) nil)
      (boring/register-record ref-name secret/data-ref)))

(defn- require-channel! [{:keys [operation encrypted? authenticated?]}]
  (when-not (and (contains? operations operation)
                 (true? encrypted?)
                 (true? authenticated?))
    (throw (ex-info "Secret transport requires an authenticated, encrypted create, delete, connect or transact request."
                    {:type ::transport-refused}))))

(defn- byte-payload? [payload]
  (and (vector? payload)
       (= 1 (count payload))
       #?(:clj (bytes? (first payload))
          :cljs (instance? js/Uint8Array (first payload)))))

(defn- transport-registry []
  ;; Literals travel as UTF-8 bytes, so a decoder without this registry yields
  ;; a byte array rather than a readable string. Such a decoder can still keep
  ;; and re-encode the bytes: frames belong in the request transport only.
  (-> (install (boring/tag-registry))
      (boring/register-tag 27 Secret (fn [x] [literal-name [(codec/str->bytes (secret/reveal x))]]) nil)
      (boring/register-record literal-name
                              (fn [payload]
                                (if (byte-payload? payload)
                                  (secret/secret (codec/bytes->str (first payload)))
                                  (throw (ex-info "Invalid Secret transport value." {:type ::invalid-payload})))))))

(defn encode-request
  "Encode a create, delete, connect or transact request payload. `opts` holds channel facts the caller
   has verified on the connection that will carry the bytes: `:operation`, and
   `:encrypted?` and `:authenticated?` as true. The frame names its operation and
   decodes only for that operation. Keep the bytes within the request transport."
  [payload opts]
  (require-channel! opts)
  (boring/encode [frame-name (:operation opts) payload] {:registry (transport-registry)}))

(defn decode-request
  "Decode a create, delete, connect or transact request frame with channel facts verified by the caller.
   The frame must name the same operation. Returns credential wrappers; refs stay
   untrusted until the server's allowlist approves them."
  [bytes opts]
  (require-channel! opts)
  (let [decoded (try
                  (boring/decode bytes {:registry (transport-registry) :on-unknown-record :error})
                  (catch #?(:clj Exception :cljs :default) _
                    (throw (ex-info "Invalid Secret transport payload." {:type ::invalid-payload}))))]
    (if (and (vector? decoded) (= 3 (count decoded)) (= frame-name (first decoded)))
      (let [[_ operation payload] decoded]
        (when-not (= operation (:operation opts))
          (throw (ex-info "This Secret transport frame belongs to another operation."
                          {:type ::operation-mismatch})))
        payload)
      (throw (ex-info "Invalid Secret transport payload." {:type ::invalid-payload})))))
