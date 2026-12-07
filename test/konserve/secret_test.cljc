(ns konserve.secret-test
  (:require [clojure.test :refer [deftest is testing]]
            [clojure.string :as str]
            #?(:clj [clojure.edn :as edn] :cljs [cljs.reader :as edn])
            [konserve.core :as k]
            [konserve.protocols :as p]
            [konserve.secret :as secret]
            [konserve.secret.cbor :as transport]
            [konserve.serializers :as serializers]
            [konserve.store :as store]
            #?(:clj [taoensso.trove :as trove]))
  #?(:clj (:import [java.io ByteArrayOutputStream ByteArrayInputStream StringWriter])))

(defn- error-type [f]
  (try
    (f)
    nil
    (catch #?(:clj Exception :cljs :default) e
      (:type (ex-data e)))))

(deftest credentials-are-values-with-redacted-diagnostics
  (let [value "test-password-α😀"
        s (secret/secret value)
        r (secret/ref {:env "DATABASE_PASSWORD"})
        diagnostics [(str s) (pr-str s) (pr-str {:password s})
                     (pr-str (ex-info (str s) {:nested [s]}))
                     #?(:cljs (js/JSON.stringify #js {:password s})
                        :clj (binding [*print-dup* true] (pr-str s)))]]
    (is (= value (secret/reveal s) (secret/reveal value)))
    (is (every? #(not (str/includes? % value)) diagnostics))
    (is (every? #(str/includes? % "redacted") diagnostics))
    (is (= s (secret/secret value)))
    (is (not= s (secret/secret "test-password-β😀")))
    (is (not= s value))
    (is (= (hash s) (hash (secret/secret "other"))))
    (is (= {s :found} {(secret/secret value) :found}))
    (is (= r (secret/ref {:env "DATABASE_PASSWORD"})))
    (is (not= r (secret/ref {:file "DATABASE_PASSWORD"})))
    (is (= (hash r) (hash (secret/ref {:file "different"}))))
    (is (= s (#?(:clj read-string :cljs edn/read-string)
              (str "#konserve/secret " (pr-str value)))))
    (is (= r (#?(:clj read-string :cljs edn/read-string) (pr-str r))))
    (is (thrown? #?(:clj Exception :cljs js/Error) (edn/read-string (pr-str s))))))

(defn- serialize [serializer v]
  #?(:clj (let [out (if (instance? konserve.serializers.StringSerializer serializer)
                      (StringWriter.)
                      (ByteArrayOutputStream.))]
            (p/-serialize serializer out (atom {}) v)
            (if (instance? StringWriter out) (str out) (.toByteArray out)))
     :cljs (p/-serialize serializer nil (atom {}) v)))

(defn- unserialize [serializer encoded]
  (p/-deserialize serializer (atom {})
                  #?(:clj (if (string? encoded) encoded (ByteArrayInputStream. encoded))
                     :cljs encoded)))

(deftest ordinary-serializers-refuse-literals-and-preserve-reference-descriptors
  (doseq [serializer (vals serializers/byte->serializer)]
    (let [r {:nested [(secret/ref {:env "DATABASE_PASSWORD"})]}]
      (is (= r (unserialize serializer (serialize serializer r))))
      (doseq [credential [(secret/secret "write-test") (secret/from-fn (constantly "write-test"))]]
        (is (= ::secret/serialization-refused
               (error-type #(serialize serializer {:nested [credential]}))))))))

(deftest credential-transport-is-explicit
  (let [opts {:operation :create-database :authenticated? true :encrypted? true}
        payload {:password (secret/secret "test-pw")
                 :token (secret/ref {:file "/run/credentials/file"})}
        frame (transport/encode-request payload opts)]
    (is (= payload (transport/decode-request frame opts)))
    (is (= payload (transport/decode-request frame (assoc opts :operation :delete-database))))
    (is (= ::secret/serialization-refused
           (error-type #(unserialize (serializers/boring-serializer) frame))))
    (doseq [changed [{:authenticated? false} {:encrypted? false} {:operation :transact}]]
      (is (= ::transport/transport-refused
             (error-type #(transport/encode-request payload (merge opts changed)))))
      (is (= ::transport/transport-refused
             (error-type #(transport/decode-request frame (merge opts changed))))))))

(def ^:private received (atom []))

(defmethod store/-connect-store ::legacy [config _]
  (swap! received conj config)
  {})
(defmethod store/-create-store ::legacy [config _]
  (swap! received conj config)
  {})
(defmethod store/-store-exists? ::legacy [config _]
  (swap! received conj config)
  true)
(defmethod store/-delete-store ::legacy [config _]
  (swap! received conj config)
  nil)

(deftest backend-boundary-resolves-credentials-and-preserves-safe-config
  (let [resolutions (atom 0)
        cfg {:backend ::legacy :id (random-uuid)
             :password "legacy-pw" :uri "redis://user:encoded%2F@localhost:6379"
             :nested {:custom (secret/from-fn #(do (swap! resolutions inc) "resolved"))}}
        wrapped (store/wrap-credentials cfg)
        opts {:sync? true}]
    (reset! received [])
    (is (zero? @resolutions))
    (is (secret/secret? (:password wrapped)))
    (is (secret/secret? (:uri wrapped)))
    (is (= "redis://localhost" (:uri (store/wrap-credentials {:uri "redis://localhost"}))))
    (let [connected (store/connect-store wrapped opts)]
      (is (= (:id cfg) (p/store-id connected)))
      (is (not (contains? (store/store-config connected) :password)))
      (is (not (contains? (store/store-config connected) :uri))))
    (store/create-store cfg opts)
    (is (store/store-exists? wrapped opts))
    (store/delete-store wrapped opts)
    (is (= 4 @resolutions))
    (is (= (repeat 4 (assoc-in cfg [:nested :custom] "resolved")) @received))
    (is (= ::secret/resolution-failed
           (error-type #(secret/reveal (secret/from-fn (fn [] (throw (ex-info "test" {}))))))))))

#?(:clj
   (deftest legacy-string-warning-is-once-per-key
     (let [events (atom [])]
       (binding [trove/*log-fn* (fn [_ _ _ id payload] (swap! events conj [id (force payload)]))]
         (let [cfg {:backend :memory :id (random-uuid) :secret-access-key "test-access-key"}
               opts {:sync? true}]
           (try
             (store/create-store cfg opts)
             (is (some? (store/connect-store cfg opts)))
             (store/store-exists? cfg opts)
             (finally (store/delete-store cfg opts)))))
       (is (= 1 (count @events)))
       (is (str/includes? (pr-str @events) "deprecated-plain-credential"))
       (is (not (str/includes? (pr-str @events) "test-access-key"))))))

#?(:clj
   (deftest file-store-aes-works-with-a-secret-key
     (let [dir (.toFile (java.nio.file.Files/createTempDirectory
                         "konserve-credential-test"
                         (make-array java.nio.file.attribute.FileAttribute 0)))
           path (str (java.io.File. dir "store"))
           cfg {:backend :file :id (random-uuid) :path path
                :config {:encoding {:encryptor {:type :aes :key (secret/secret "test AES key")}}}}
           opts {:sync? true}]
       (try
         (let [s (store/create-store cfg opts)]
           (k/assoc s :key {:value 42} opts)
           (is (= {:value 42} (k/get (store/connect-store cfg opts) :key nil opts)))
           (is (not (str/includes? (pr-str s) "test AES key"))))
         (finally
           (store/delete-store cfg opts)
           (.delete dir))))))
