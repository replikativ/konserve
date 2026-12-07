(ns konserve.secret.cbor
  "Credential handlers for ordinary boring registries and authenticated requests."
  (:require [boring.core :as boring]
            #?(:clj [konserve.secret :as secret]
               :cljs [konserve.secret :as secret :refer [Secret SecretRef]]))
  #?(:clj (:import [konserve.secret Secret SecretRef])))

(def ^:private literal-name "konserve.secret/Secret")
(def ^:private ref-name "konserve.secret/SecretRef")

(defn install
  "Refuse literal credentials and serialize refs by descriptor."
  [registry]
  (-> registry
      (boring/register-tag 27 Secret secret/refuse-serialization nil)
      (boring/register-record literal-name secret/refuse-serialization)
      (boring/register-tag 27 SecretRef (fn [x] [ref-name (secret/ref-data x)]) nil)
      (boring/register-record ref-name secret/ref)))

(defn- transport-registry [opts]
  (when-not (and (#{:create-database :delete-database} (:operation opts))
                 (true? (:encrypted? opts))
                 (true? (:authenticated? opts)))
    (throw (ex-info "Secret transport requires an authenticated, encrypted create or delete request."
                    {:type ::transport-refused})))
  (-> (install (boring/tag-registry))
      (boring/register-tag 27 Secret (fn [x] [literal-name [(secret/reveal x)]]) nil)
      (boring/register-record literal-name
                              (fn [payload]
                                (if (and (vector? payload) (= 1 (count payload)))
                                  (secret/secret (first payload))
                                  (throw (ex-info "Invalid Secret transport value." {:type ::invalid-payload})))))))

(defn encode-request
  "Encode a create/delete request using verified channel facts supplied by the caller.
   Keep the returned bytes within the request transport."
  [payload opts]
  (boring/encode payload {:registry (transport-registry opts)}))

(defn decode-request
  "Decode a create/delete request using verified channel facts supplied by the caller.
   Returns credential wrappers without resolving refs."
  [bytes opts]
  (let [registry (transport-registry opts)]
    (try
      (boring/decode bytes {:registry registry :on-unknown-record :error})
      (catch #?(:clj Exception :cljs :default) _
        (throw (ex-info "Invalid Secret transport payload." {:type ::invalid-payload}))))))
