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
            [boring.core :as boring]
            [konserve.encryptor]
            [org.replikativ.geheimnis.codec]
            [clojure.core.async :as async]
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
    (is (= s (#?(:clj read-string :cljs #(edn/read-string {:readers {'konserve/secret secret/read-secret}} %))
              (str "#konserve/secret " (pr-str value)))))
    (is (= r (#?(:clj read-string :cljs #(edn/read-string {:readers {'konserve/secret secret/read-secret}} %)) (pr-str r))))
    #?(:cljs
       (testing "ClojureScript's reader does not make trusted references unless asked"
         (is (thrown? js/Error (edn/read-string (pr-str r))))))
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
    (let [descriptor {:env "DATABASE_PASSWORD"}
          decoded (unserialize serializer (serialize serializer {:nested [(secret/ref descriptor)]}))
          r (get-in decoded [:nested 0])]
      (testing "a reference read back from data keeps its descriptor but is untrusted"
        (is (= {:nested [(secret/data-ref descriptor)]} decoded))
        (is (secret/ref? r))
        (is (not (secret/trusted-ref? r)))
        (is (= descriptor (secret/descriptor r)))
        (is (= ::secret/ref-not-approved (error-type #(secret/reveal r)))))
      (doseq [credential [(secret/secret "write-test") (secret/from-fn (constantly "write-test"))]]
        (is (= ::secret/serialization-refused
               (error-type #(serialize serializer {:nested [credential]}))))))))

(deftest credential-transport-is-explicit
  (let [opts {:operation :create-database :authenticated? true :encrypted? true}
        payload {:password (secret/secret "test-pw")
                 :token (secret/ref {:file "/run/credentials/file"})}
        frame (transport/encode-request payload opts)
        decoded (transport/decode-request frame opts)]
    (testing "literals round-trip; refs arrive untrusted"
      (is (= (:password payload) (:password decoded)))
      (is (= (secret/data-ref {:file "/run/credentials/file"}) (:token decoded)))
      (is (not (secret/trusted-ref? (:token decoded)))))
    (testing "a frame decodes only for the operation it names"
      (is (= ::transport/operation-mismatch
             (error-type #(transport/decode-request frame (assoc opts :operation :delete-database)))))
      (let [tx-opts (assoc opts :operation :transact)
            tx-frame (transport/encode-request payload tx-opts)]
        (is (= (:password payload) (:password (transport/decode-request tx-frame tx-opts))))
        (is (= ::transport/operation-mismatch
               (error-type #(transport/decode-request tx-frame opts))))))
    (testing "ordinary and bare decoders never yield the plaintext as a string"
      (is (= ::secret/serialization-refused
             (error-type #(unserialize (serializers/boring-serializer) frame))))
      (is (not (str/includes? (pr-str (boring/decode frame)) "test-pw"))))
    (testing "a literal whose payload is not bytes is refused"
      (let [registry (boring/register-tag (boring/tag-registry) 27 #?(:clj konserve.secret.Secret :cljs secret/Secret)
                                          (fn [_] ["konserve.secret/Secret" ["test-pw"]]) nil)
            forged (boring/encode ["konserve.secret/TransportFrame" :create-database (select-keys payload [:password])]
                                  {:registry registry})]
        (is (= ::transport/invalid-payload (error-type #(transport/decode-request forged opts))))))
    (doseq [changed [{:authenticated? false} {:encrypted? false} {:operation :query}]]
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
(defmethod store/-release-store ::legacy [config _ _]
  (swap! received conj config)
  nil)

(deftest added-credential-keys-wrap-dispatch-and-strip
  (doseq [k [:account-key :sas-token :client-secret :credential]]
    (testing (str k)
      (is (secret/secret? (get (store/wrap-credentials {:backend :memory k "fixture"}) k)))
      (is (= {:backend :memory :nested {}}
             (p/strip-credentials {:backend :memory k "fixture" :nested {k "fixture"}})))
      (reset! received [])
      (store/connect-store {:backend ::legacy :id (random-uuid) k "fixture"} {:sync? true})
      (is (= "fixture" (get (first @received) k)))))
  (testing "credentials inside a list reach a legacy backend as strings"
    (reset! received [])
    (store/connect-store {:backend ::legacy :id (random-uuid) :servers (list {:password "fixture"})} {:sync? true})
    (is (= "fixture" (-> @received first :servers first :password)))))

#?(:cljs
   (deftest async-resolution-errors-arrive-on-the-channel
     (clojure.test/async
      done
      (async/go
        (try
          (let [cfg {:backend ::legacy :id (random-uuid) :password (secret/data-ref {:env "HOME"})}
                result (async/<! (store/connect-store cfg {:sync? false}))]
            (is (= ::secret/ref-not-approved (:type (ex-data result)))))
          (catch :default e
            (is (nil? e)))
          (finally (done)))))))

(deftest legacy-backends-keep-encryption-wrapped-and-refuse-untrusted-refs
  (let [opts {:sync? true}
        key-secret (secret/secret "aes-key")
        cfg {:backend ::legacy :id (random-uuid) :password (secret/secret "pw")
             :config {:encoding {:encryptor {:type :aes :key key-secret}}}}]
    (reset! received [])
    (store/connect-store cfg opts)
    (testing "credentials reach the legacy backend as strings, the encryption key stays wrapped"
      (is (= "pw" (:password (first @received))))
      (is (= key-secret (get-in (first @received) [:config :encoding :encryptor :key]))))
    (testing "an untrusted reference is refused before dispatch"
      (reset! received [])
      (let [untrusted (assoc cfg :password (secret/data-ref {:env "HOME"}))]
        (is (= ::secret/ref-not-approved (error-type #(store/connect-store untrusted opts))))
        (is (empty? @received))
        (testing "on the async path as a value on the channel, not a throw"
          (let [ch (store/connect-store untrusted {:sync? false})
                result #?(:clj (async/<!! ch) :cljs nil)]
            (is (some? ch))
            #?(:clj (is (= ::secret/ref-not-approved (:type (ex-data result))))))))
      (testing "release does not resolve references"
        (let [missing (assoc cfg :password (secret/ref {:env "KONSERVE_TEST_UNSET_VARIABLE"}))]
          (store/release-store missing nil opts)
          (is (secret/ref? (:password (last @received)))))))))

(deftest file-references-read-bounded-local-files-only
  (is (= ::secret/resolution-failed
         (error-type #(secret/reveal (secret/ref {:file "https://example.invalid/credential"})))))
  (is (= ::secret/resolution-failed
         (error-type #(secret/reveal (secret/ref {:file "file:///etc/hostname"})))))
  #?(:clj
     (let [f (java.io.File/createTempFile "konserve-credential" ".txt")
           dir (.getParentFile f)]
       (try
         (spit f "file-credential")
         (is (= "file-credential" (secret/reveal (secret/ref {:file (str f)}))))
         (is (= ::secret/resolution-failed (error-type #(secret/reveal (secret/ref {:file (str dir)})))))
         (spit f (apply str (repeat secret/max-file-bytes "x")))
         (is (= secret/max-file-bytes (count (secret/reveal (secret/ref {:file (str f)})))))
         (spit f (apply str (repeat (inc secret/max-file-bytes) "x")))
         (is (= ::secret/resolution-failed (error-type #(secret/reveal (secret/ref {:file (str f)})))))
         (is (= ::secret/resolution-failed (error-type #(secret/reveal (secret/ref {:file "/dev/null"})))))
         (testing "a size the file system understates still reads"
           (let [proc (java.io.File. "/proc/self/status")]
             (when (and (.exists proc) (zero? (.length proc)))
               (is (pos? (count (secret/reveal (secret/ref {:file (str proc)}))))))))
         (testing "a FIFO is refused without blocking"
           (let [fifo (java.io.File. dir (str "konserve-fifo-" (random-uuid)))]
             (try
               (when (try (zero? (.waitFor (.start (ProcessBuilder. ["mkfifo" (str fifo)]))))
                          (catch java.io.IOException _ false))
                 (is (= ::secret/resolution-failed
                        (deref (future (error-type #(secret/reveal (secret/ref {:file (str fifo)})))) 5000 ::blocked))))
               (finally (.delete fifo)))))
         (finally (.delete f)))))
  #?(:cljs
     (when (exists? js/require)
       (let [fs (js/require "fs")
             os (js/require "os")
             path (js/require "path")
             dir (.mkdtempSync fs (.join path (.tmpdir os) "konserve-credential-"))
             f (.join path dir "credential.txt")]
         (try
           (.writeFileSync fs f "file-credential")
           (is (= "file-credential" (secret/reveal (secret/ref {:file f}))))
           (is (= ::secret/resolution-failed (error-type #(secret/reveal (secret/ref {:file dir})))))
           (.writeFileSync fs f (apply str (repeat secret/max-file-bytes "x")))
           (is (= secret/max-file-bytes (count (secret/reveal (secret/ref {:file f})))))
           (.writeFileSync fs f (apply str (repeat (inc secret/max-file-bytes) "x")))
           (is (= ::secret/resolution-failed (error-type #(secret/reveal (secret/ref {:file f})))))
           (testing "a FIFO is refused before it is opened"
             (let [fifo (.join path dir "fifo")]
               (when (try (.execFileSync (js/require "child_process") "mkfifo" #js [fifo]) true
                          (catch :default _ false))
                 (is (= ::secret/resolution-failed (error-type #(secret/reveal (secret/ref {:file fifo}))))))))
           (testing "a device is refused before it is read"
             (is (= ::secret/resolution-failed (error-type #(secret/reveal (secret/ref {:file "/dev/zero"}))))))
           (testing "a file whose reported size understates its content is still bounded"
             (when (.existsSync fs "/proc/self/maps")
               (is (zero? (.-size (.statSync fs "/proc/self/maps"))))
               (let [r (try {:value (secret/reveal (secret/ref {:file "/proc/self/maps"}))}
                            (catch :default e {:type (:type (ex-data e))}))]
                 (is (or (= ::secret/resolution-failed (:type r))
                         (<= (.byteLength js/Buffer (:value r) "utf8") secret/max-file-bytes))))))
           (finally (.rmSync fs dir #js {:recursive true})))))))

(deftest edn-check-covers-metadata-and-exception-data
  (let [s (secret/secret "edn-pw")]
    (is (= ::secret/serialization-refused
           (error-type #(secret/check-edn-data! (with-meta [1] {:password s})))))
    (is (= ::secret/serialization-refused
           (error-type #(secret/check-edn-data! {:error (ex-info "boom" {:password s})}))))
    (is (= ::secret/serialization-refused
           (error-type #(secret/check-edn-data! (ex-info "outer" {} (ex-info "inner" {:p s}))))))
    (is (= ::secret/serialization-refused
           (error-type #(secret/check-edn-data! (tagged-literal 'x {:password s})))))
    #?(:clj
       (is (= ::secret/serialization-refused
              (error-type #(secret/check-edn-data! {:m (java.util.HashMap. {:password s})})))))
    #?(:clj
       (is (= ::secret/serialization-refused
              (error-type #(secret/check-edn-data! (java.util.ArrayList. [s]))))))
    #?(:clj
       (do
         (is (= ::secret/serialization-refused
                (error-type #(secret/check-edn-data! {:a (reader-conditional (list :clj s) false)}))))
         (testing "references are not dereferenced, so the check cannot block"
           (let [derefs (atom 0)
                 ref (reify clojure.lang.IDeref (deref [_] (swap! derefs inc) (secret/secret "x")))]
             (is (nil? (secret/check-edn-data! {:r ref})))
             (is (zero? @derefs))))))
    #?(:cljs
       (do
         (is (= ::secret/serialization-refused
                (error-type #(secret/check-edn-data! {:i (js/Object.create (js-obj "password" s))}))))

         (is (= ::secret/serialization-refused
                (error-type #(secret/check-edn-data! {:a (array 1 s)}))))
         (is (= ::secret/serialization-refused
                (error-type #(secret/check-edn-data! {:o (js-obj "password" s)}))))))
    (is (nil? (secret/check-edn-data! (with-meta [1] {:ok true}))))))

(deftest raw-aes-gcm-keys-and-azure-connection-strings-are-wrapped
  (let [hex (apply str (repeat 64 "a"))
        raw (org.replikativ.geheimnis.codec/hex->bytes hex)
        wrapped (store/wrap-credentials {:backend :memory
                                         :config {:encryptor {:type :aes-gcm :key raw}}
                                         :connection-string "AccountKey=azure-test-key"})]
    (is (secret/secret? (get-in wrapped [:config :encryptor :key])))
    (is (= hex (secret/reveal (get-in wrapped [:config :encryptor :key]))))
    (is (secret/secret? (:connection-string wrapped)))
    (is (not (str/includes? (pr-str wrapped) "azure-test-key")))
    (let [enc (konserve.encryptor/aes-gcm-encryptor {:key hex})]
      (is (not (map? enc)))
      (is (not (str/includes? (pr-str enc) hex)))
      #?(:cljs
         (testing "JavaScript diagnostics do not see the key bytes"
           (is (not (str/includes? (js/JSON.stringify enc) "170")))
           (when (exists? js/require)
             (is (not (str/includes? (.inspect (js/require "util") enc #js {:depth 10}) "170")))))))))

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
