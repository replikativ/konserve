(ns konserve.tiered-whole-values-test
  "A tiered store with `:read-policy :frontend-first` caches a key's whole
   value or nothing: never a path inside the value as if it were the value."
  (:require #?(:clj [clojure.test :refer [deftest is testing]]
               :cljs [cljs.test :refer [deftest is testing]])
            [konserve.core :as k]
            [konserve.memory :refer [new-mem-store]]
            [konserve.tiered :as tiered]))

(def ^:private sync-opts {:sync? true})

(def ^:private awaited (assoc sync-opts :await-read-through? true))

(defn- tiered-store
  [& {:keys [write-policy read-policy]
      :or {write-policy :write-through read-policy :frontend-first}}]
  (let [frontend (new-mem-store (atom {}) sync-opts)
        backend (new-mem-store (atom {}) sync-opts)]
    {:frontend frontend
     :backend backend
     :store (tiered/connect-tiered-store frontend backend
                                         :write-policy write-policy
                                         :read-policy read-policy
                                         :opts sync-opts)}))

(defn- cached [frontend key]
  (k/get frontend key ::absent sync-opts))

(deftest a-nested-read-caches-the-whole-value
  (testing "a cold read of a path inside a key caches the key's whole value;
            caching the path made a later read of the key return only it"
    (let [{:keys [frontend backend store]} (tiered-store)]
      (k/assoc backend :root {:a 1 :b 2} sync-opts)
      (is (= 1 (k/get-in store [:root :a] nil awaited)))
      (is (= {:a 1 :b 2} (cached frontend :root)))
      (is (= {:a 1 :b 2} (k/get store :root nil sync-opts)))
      (is (= :none (k/get-in store [:root :missing] :none sync-opts))
          "a path the value does not have is not found")))
  (testing "a cold read of a path the value does not have fills nothing: a
            fill is a write to the frontend, and under :frontend-only writes it
            could land over a local write"
    (let [{:keys [frontend backend store]} (tiered-store)]
      (k/assoc backend :root {:a 1} sync-opts)
      (is (= :none (k/get-in store [:root :missing] :none awaited)))
      (is (= ::absent (cached frontend :root)))))
  (testing "the shape datahike's GC reads: a branch head's commit id"
    (let [{:keys [backend store]} (tiered-store)
          head {:meta {:datahike/commit-id 42} :eavt-key :x :schema {}}]
      (k/assoc backend :db head sync-opts)
      (is (= 42 (k/get-in store [:db :meta :datahike/commit-id] nil awaited)))
      (is (= head (k/get store :db nil sync-opts))))))

(deftest a-path-missing-from-a-cached-value-is-a-hit
  (testing "the frontend holds the key; a path its value lacks is answered
            from that value, not by reading the path from the backend and
            writing it into the cached value"
    (let [{:keys [frontend backend store]} (tiered-store :write-policy :frontend-only)]
      (k/assoc backend :root {:a 1 :b 2} sync-opts)
      (k/assoc store :root {:a 99} sync-opts)
      (is (nil? (k/get-in store [:root :b] nil awaited)))
      (is (= {:a 99} (cached frontend :root))))))

(deftest write-through-replaces-a-stale-cached-root
  (let [{:keys [frontend backend store]} (tiered-store)
        calls (atom 0)]
    (k/assoc store :row {:n 0 :other true} sync-opts)
    (k/assoc backend :row {:n 10 :other false} sync-opts)
    (k/update-in store [:row :n] (fn [v] (swap! calls inc) (inc v)) sync-opts)
    (is (= 1 @calls))
    (is (= {:n 11 :other false} (cached frontend :row) (cached backend :row)))
    (k/assoc backend :row {:n 12 :other true} sync-opts)
    (k/assoc-in store [:row :other] false sync-opts)
    (is (= {:n 12 :other false} (cached frontend :row) (cached backend :row)))
    (k/assoc backend :row {:n 13} sync-opts)
    (k/update store :row #(update % :n inc) sync-opts)
    (is (= {:n 14} (cached frontend :row) (cached backend :row)))))

(deftest a-write-through-write-caches-no-part-of-a-value
  (testing "a nested write to a key the frontend does not hold leaves it
            uncached; replaying it cached the written path as the value"
    (let [{:keys [frontend backend store]} (tiered-store)]
      (k/assoc backend :root {:a 1 :b 2} sync-opts)
      (k/assoc-in store [:root :c] 3 sync-opts)
      (is (= {:a 1 :b 2 :c 3} (k/get backend :root nil sync-opts)))
      (is (= ::absent (cached frontend :root)))
      (is (= {:a 1 :b 2 :c 3} (k/get store :root nil sync-opts)))))
  (testing "an update of a key the frontend does not hold caches the value
            the backend stored; replaying it ran the function on nothing. A
            nested update of such a key leaves it uncached"
    (let [{:keys [frontend backend store]} (tiered-store)]
      (k/assoc backend :n 10 sync-opts)
      (k/update store :n #(inc (or % 0)) sync-opts)
      (is (= 11 (k/get backend :n nil sync-opts)))
      (is (= 11 (cached frontend :n)))
      (is (= 11 (k/get store :n nil sync-opts)))
      (k/assoc backend :m {:a 1 :b 2} sync-opts)
      ;; `fnil`: main replayed this on the empty frontend, where plain `inc`
      ;; throws and evicts instead of caching `{:a 1}`
      (k/update-in store [:m :a] (fnil inc 0) sync-opts)
      (is (= ::absent (cached frontend :m)))
      (is (= {:a 2 :b 2} (k/get store :m nil sync-opts)))))
  (testing "a warm key receives the whole backend result"
    (let [{:keys [frontend store]} (tiered-store)]
      (k/assoc store :root {:a 1 :b 2} sync-opts)
      (k/assoc-in store [:root :c] 3 sync-opts)
      (k/update-in store [:root :a] inc sync-opts)
      (is (= {:a 2 :b 2 :c 3} (cached frontend :root)))
      (k/assoc store :top 1 sync-opts)
      (is (= 1 (cached frontend :top)) "a top-level assoc writes the whole value")))
  (testing "with :read-policy :frontend-only reads see only the frontend, so
            the write is replayed there whatever it holds"
    (let [{:keys [frontend store]} (tiered-store :read-policy :frontend-only)]
      (k/assoc-in store [:fresh :a] 1 sync-opts)
      (is (= {:a 1} (cached frontend :fresh)))
      (is (= {:a 1} (k/get store :fresh nil sync-opts))))))

(deftest a-missing-path-starts-no-fill-in-a-tiered-frontend
  (testing "the frontend is itself a tiered store (here with local writes,
            :frontend-only). A read of a path that resolves nowhere asks it for
            the path, so it fills nothing either; asking it for the whole key
            started its own fill, which could land over a local write"
    (let [inner-front (new-mem-store (atom {}) sync-opts)
          inner-back (new-mem-store (atom {}) sync-opts)
          inner (tiered/connect-tiered-store inner-front inner-back
                                             :write-policy :frontend-only
                                             :opts sync-opts)
          outer-back (new-mem-store (atom {}) sync-opts)
          outer (tiered/connect-tiered-store inner outer-back :opts sync-opts)]
      (k/assoc inner-back :k {:old 1} sync-opts)
      (k/assoc outer-back :k {:old 1} sync-opts)
      (is (= :none (k/get-in outer [:k :missing] :none awaited)))
      (is (= ::absent (cached inner-front :k)))
      (testing "and a path that resolves is answered and cached"
        (is (= 1 (k/get-in outer [:k :old] nil awaited)))
        (is (= {:old 1} (cached inner-front :k)))))))

#?(:clj
   (deftest a-missing-path-in-a-cached-value-returns-the-fallback
     (testing "a file store answers a missing nested path with nil whatever
               the fallback; the tiered store reads the cached key whole and
               applies the caller's fallback itself"
       (let [dir (str (java.nio.file.Files/createTempDirectory
                       "tiered-whole-values" (make-array java.nio.file.attribute.FileAttribute 0)))
             frontend ((requiring-resolve 'konserve.filestore/connect-fs-store) dir :opts sync-opts)
             backend (new-mem-store (atom {}) sync-opts)
             store (tiered/connect-tiered-store frontend backend :opts sync-opts)]
         (try
           (k/assoc store :k {:a 1 :leaf :konserve.tiered/path-missing} sync-opts)
           (is (= {:a 1 :leaf :konserve.tiered/path-missing} (k/get frontend :k nil sync-opts)) "cached")
           (is (= :none (k/get-in store [:k :missing] :none sync-opts)))
           (is (= :konserve.tiered/path-missing (k/get-in store [:k :leaf] :none sync-opts))
               "a stored keyword is a value, not cache state")
           (finally
             ((requiring-resolve 'konserve.filestore/delete-store) dir)))))))

(deftest binary-cache-owns-the-complete-value
  (let [{:keys [frontend backend store]} (tiered-store)
        payload #?(:clj (byte-array [1 2 3]) :cljs (js/Uint8Array. #js [1 2 3]))]
    (k/bassoc backend :blob payload sync-opts)
    (is (= :ok (k/bget store :blob (fn [{:keys [blob]}]
                                     #?(:clj (aset-byte blob 0 (byte 9)) :cljs (aset blob 0 9))
                                     :ok) awaited)))
    (is (k/exists? frontend :blob sync-opts))
    (is (= 1 (k/bget frontend :blob #(aget (:blob %) 0) sync-opts)))
    (k/bget store :missing (constantly nil) awaited)
    (is (not (k/exists? frontend :missing sync-opts)))))

(deftest a-binary-fill-observes-the-generation-before-the-callback
  (let [{:keys [frontend backend store]} (tiered-store)]
    (k/bassoc backend :blob #?(:clj (byte-array [1]) :cljs (js/Uint8Array. #js [1])) sync-opts)
    (is (= :ok (k/bget store :blob (fn [_]
                                     (swap! (:cache-generation store) inc)
                                     :ok)
                       awaited)))
    (is (not (k/exists? frontend :blob sync-opts)))))
