(ns konserve.staging-test
  (:require [clojure.test :refer [deftest is testing]]
            [konserve.core :as k]
            [konserve.filestore :as fs]
            [konserve.impl.defaults :as d])
  (:import [java.nio.file Files LinkOption Path]
           [java.nio.file.attribute BasicFileAttributes FileAttribute]))

(defn- error-type [f]
  (try (f) nil (catch clojure.lang.ExceptionInfo e (:type (ex-data e)))))

(defn- stage-name []
  (str (d/key->store-key (random-uuid)) "." (random-uuid) ".new"))

(defn- fixture [f]
  (let [tmp (Files/createTempDirectory "staging-test" (make-array FileAttribute 0))
        dir (.resolve tmp "store")
        store (fs/connect-fs-store (str dir) :opts {:sync? true})
        attrs (Files/readAttributes dir BasicFileAttributes (make-array LinkOption 0))]
    (try
      (f dir store {:exclusive? true :directory-id (str (.fileKey attrs))})
      (finally
        (fs/delete-store (str dir))
        (Files/delete tmp)))))

(deftest only-per-writer-staging-files
  (fixture
   (fn [^Path dir store opts]
     (let [key (d/key->store-key :item)
           keep [key (str key ".new") (str key ".backup") (str key ".cas")
                 (str key ".not-a-uuid.new") (str "notes." (random-uuid) ".new")]
           file #(.toFile (.resolve dir ^String %))
           stage (file (stage-name))]
       (doseq [n keep] (spit (file n) "preserve"))
       (spit stage "partial")
       (doseq [bad [nil {} (dissoc opts :exclusive?) (assoc opts :exclusive? :yes)]]
         (is (= ::fs/ownership-required (error-type #(fs/cleanup-staging! store bad)))))
       (is (= ::fs/invalid-directory
              (error-type #(fs/cleanup-staging! store (assoc opts :directory-id "other")))))
       (is (= ::fs/unsupported-store
              (error-type #(fs/cleanup-staging! (assoc-in store [:config :in-place?] true) opts))))
       (is (= ::fs/store-busy
              (error-type #(fs/cleanup-staging! (assoc store :locks (atom {:active true})) opts))))
       (is (.exists stage))
       (is (= {:deleted 1 :bytes 7} (fs/cleanup-staging! store opts)))
       (is (not (.exists stage)))
       (is (= {:deleted 0 :bytes 0} (fs/cleanup-staging! store opts)))
       (doseq [n keep] (is (= "preserve" (slurp (file n)))))))))

(deftest refuse-unexpected-staging-entries-before-any-deletion
  (fixture
   (fn [^Path dir store opts]
     (let [stage (.resolve dir ^String (stage-name))
           other (.resolve dir ^String (stage-name))
           attrs (make-array FileAttribute 0)]
       (spit (.toFile stage) "partial")
       (doseq [kind [:directory :symlink]]
         (testing (name kind)
           (case kind
             :directory (Files/createDirectory other attrs)
             :symlink (Files/createSymbolicLink other stage attrs))
           (try
             (is (= ::fs/invalid-staging-entry (error-type #(fs/cleanup-staging! store opts))))
             (is (= "partial" (slurp (.toFile stage))))
             (finally (Files/delete other)))))
       (k/assoc store :sentinel :intact {:sync? true})
       (is (= {:deleted 1 :bytes 7} (fs/cleanup-staging! store opts)))
       (is (= :intact (k/get store :sentinel nil {:sync? true})))))))
