(ns konserve.compliance-test
  (:require [clojure.core.async :refer [#?(:clj <!!) <! go]]
            [konserve.core :as k]
            [konserve.impl.defaults]
            [konserve.protocols :as p]
            [konserve.utils :as utils]
            #?(:cljs [cljs.test :refer [is testing]])
            #?(:clj [clojure.test :refer [are is testing]])))

#_(deftype UnknownType [])

#_(:clj (defn exception? [thing]
          (instance? Throwable thing)))

(defn- conditional-dissoc-compliance
  "`:expected-revision` on `dissoc`: the key goes only while it holds the
   revision. A store may fence its writes and refuse this; it must not delete."
  [store opts <!! rejected? error-type]
  (let [k*   (keyword (str "cas-dissoc-" (if (:sync? opts) "sync" "async")))
        gone (keyword (str (name k*) "-never"))]
    (<!! (k/assoc store k* {:v 1} opts))
    (if-not (k/conditional-dissoc? store)
      (testing "a store that cannot make a delete conditional REFUSES"
        (is (= :konserve/conditional-write-unsupported
               (error-type #(k/dissoc store k* (assoc opts :expected-revision
                                                      (<!! (k/revision store k* opts)))))))
        (is (= {:v 1} (<!! (k/get store k* nil opts))) "and deletes nothing"))
      (testing "conditional deletes"
        (let [r0 (<!! (k/revision store k* opts))]
          (<!! (k/assoc store k* {:v 2} opts))
          (is (rejected? #(k/dissoc store k* (assoc opts :expected-revision r0)))
              "the key was written since")
          (is (rejected? #(k/dissoc store k* (assoc opts :expected-revision k/absent)))
              "absent does not match an entry")
          (is (= :konserve/invalid-expected-revision
                 (error-type #(k/dissoc store k* (assoc opts :expected-revision nil)))))
          (is (= {:v 2} (<!! (k/get store k* nil opts))) "a rejected delete deletes nothing")
          (let [r1 (<!! (k/revision store k* opts))]
            (is (= r1 (some #(when (= k* (:key %)) (:revision %)) (<!! (k/keys store opts))))
                "the listing names the revision, on which a sweep deletes")
            (is (true? (<!! (k/dissoc store k* (assoc opts :expected-revision r1)))))
            (is (false? (<!! (k/exists? store k* opts))))
            (is (rejected? #(k/dissoc store k* (assoc opts :expected-revision r1)))
                "the entry is gone")
            (is (rejected? #(k/assoc store k* {:v :lost} (assoc opts :expected-revision r1)))
                "and a write fenced on it is rejected")
            (<!! (k/assoc store k* {:v 3} (assoc opts :expected-revision k/absent)))
            (is (rejected? #(k/dissoc store k* (assoc opts :expected-revision r1)))
                "a key that was created anew is not the one that was read")
            (is (= {:v 3} (<!! (k/get store k* nil opts))))))
        (is (false? (<!! (k/dissoc store gone (assoc opts :expected-revision k/absent)))))
        (is (rejected? #(k/dissoc store gone (assoc opts :expected-revision "a-token"))))
        (is (false? (<!! (k/exists? store gone opts))) "a rejection leaves no trace")
        (is (not (contains? (set (map :key (<!! (k/keys store opts)))) gone)))))
    (<!! (k/dissoc store k* opts))))

(defn conditional-write-compliance-test
  "The `:expected-revision` contract, for any backend that claims to support it.

      A backend that does NOT implement `PConditionalWrite` passes trivially — that
      is the point of the capability: not supporting fencing is a legitimate state,
      SILENTLY IGNORING a request for it is not. So the one thing checked for such a
      store is that it refuses rather than writes.

      Call this from your backend's test suite with a connected, empty store."
  [store]
  ;; The ASYNC arm is JVM-only: resolving a channel to a value needs `<!!`, which
  ;; ClojureScript has no equivalent of. The sync arm covers cljs, where konserve
  ;; does have synchronous IO (node-filestore, memory) — which is the arm that
  ;; matters there anyway. Written as one function rather than two so the contract
  ;; cannot drift between platforms; it was previously wrapped whole in
  ;; `#?(:clj ...)` while `memory_test` referred it unconditionally, so the cljs
  ;; build simply did not compile.
  (doseq [opts #?(:clj [{:sync? false} {:sync? true}] :cljs [{:sync? true}])
          :let [<!! (if (:sync? opts) identity #?(:clj <!! :cljs identity))
                k*  (keyword (str "cas-" (if (:sync? opts) "sync" "async")))
                   ;; A rejection arrives DIFFERENTLY in the two arms: synchronously
                   ;; it is thrown, asynchronously konserve delivers the exception
                   ;; as a VALUE on the channel. `(is (thrown? ...))` around `<!!`
                   ;; therefore cannot pass in the async arm — the first version of
                   ;; this test asserted exactly that and failed 3/18 the first time
                   ;; anyone ran it. Normalise, then assert on the type.
                rejected? (fn [f]
                            (let [r (try (<!! (f)) (catch #?(:clj Exception :cljs js/Error) e e))]
                              (= :konserve/revision-mismatch
                                 (:type (ex-data r)))))
                ;; The `:type` of the refusal, thrown or delivered. Asserting the
                ;; exact type, not just "an error": a refusal for the wrong reason
                ;; (a mismatch where the token itself was invalid) passes "an
                ;; error" and hides that the check it was meant to hit is gone.
                error-type (fn [f]
                             (:type (ex-data (try (<!! (f))
                                                  (catch #?(:clj Exception :cljs js/Error) e e)))))
                arm (if (:sync? opts) "sync" "async")]]
    (if-not (k/conditional-write? store)
      (testing "a store without the capability REFUSES, it does not ignore"
        (is (= :konserve/conditional-write-unsupported
               (error-type #(k/assoc store k* {:v 1} (assoc opts :expected-revision :anything)))))
        (testing "and that includes revision-bearing reads: no token without a fence"
          (is (= :konserve/with-revision-unsupported
                 (error-type #(k/get store k* nil (assoc opts :with-revision? true)))))
          (is (= :konserve/with-revision-unsupported
                 (error-type #(k/get-in store [k*] nil (assoc opts :with-revision? true)))))))
      (testing "conditional writes"
        (testing "create-if-absent succeeds on a missing key"
          (<!! (k/assoc store k* {:v 1} (assoc opts :expected-revision k/absent)))
          (is (= {:v 1} (<!! (k/get store k* nil opts)))))

        (testing "create-if-absent is rejected once the key exists"
          (is (rejected? #(k/assoc store k* {:v :no} (assoc opts :expected-revision k/absent)))))

        (let [r0 (<!! (k/revision store k* opts))]
          (testing "a write on the revision we read succeeds and MOVES the revision"
            (<!! (k/assoc store k* {:v 2} (assoc opts :expected-revision r0)))
            (is (= {:v 2} (<!! (k/get store k* nil opts))))
            (is (not= r0 (<!! (k/revision store k* opts)))))

          (testing "the same revision a second time is rejected, and writes nothing"
            (is (rejected? #(k/assoc store k* {:v :lost} (assoc opts :expected-revision r0))))
            (is (= {:v 2} (<!! (k/get store k* nil opts)))
                "the loser must not have overwritten the winner"))

          (testing "update-in is fenced too, and up-fn does not run when rejected"
            (let [ran (atom 0)]
              (is (rejected? #(k/update-in store [k*] (fn [v] (swap! ran inc) (assoc v :v :lost))
                                           (assoc opts :expected-revision r0))))
              (is (zero? @ran) "a rejected update must not run the caller's function"))))

           ;; The rejection must leave NO trace. A backing that creates its blob
           ;; before it can compare revisions leaves an empty one behind when the
           ;; comparison fails, and an empty blob is worse than a missing key: it
           ;; is not absent (so `create-if-absent` can never succeed again) and it
           ;; is not readable (a header-size error, not not-found). One ordinary
           ;; conflict on a key that never existed would brick that key forever.
        (testing "a REJECTED write on a missing key leaves the key missing"
          (let [ghost (keyword (str "cas-ghost-" (if (:sync? opts) "sync" "async")))]
            (is (rejected? #(k/assoc store ghost {:v :no}
                                     (assoc opts :expected-revision :a-revision-that-never-existed))))
            (is (false? (<!! (k/exists? store ghost opts)))
                "the key must not have come into existence")
            (is (= :missing (<!! (k/get store ghost :missing opts)))
                "and reading it reports not-found rather than raising")
            (testing "so create-if-absent still succeeds afterwards"
              (<!! (k/assoc store ghost {:v 1} (assoc opts :expected-revision k/absent)))
              (is (= {:v 1} (<!! (k/get store ghost nil opts)))))))

        ;; `:with-revision?` IS HALF THE PUBLIC SURFACE and had no coverage at
        ;; all, which is how konserve's own memory store — the honest reference
        ;; this suite is usually pointed at — came to accept the option and
        ;; return the plain shape. A caller destructuring `[[old new] rev]` then
        ;; binds the VALUE as the token and fences the next write on it.
        (testing "a write reports the revision it produced, and that revision chains"
          (let [res (<!! (k/assoc store k* {:v 4} (assoc opts :with-revision? true)))
                [[_ new-val] rev] res]
            (is (= {:v 4} new-val)
                (str "the new VALUE belongs in the second slot, not the token: " (pr-str res)))
            (is (some? rev) "and a revision beside it")
            (is (= rev (<!! (k/revision store k* opts)))
                "the reported revision must be the one that was stored")
            (testing "so it can be handed straight back without a re-read"
              (let [[[_ newer] rev2] (<!! (k/update-in store [k*] #(assoc % :v 5)
                                                       (assoc opts :expected-revision rev
                                                              :with-revision? true)))]
                (is (= {:v 5} newer) "update-in reports the same shape")
                (is (some? rev2))
                (is (not= rev rev2) "and the revision moved")))))

        ;; ENUMERATION MUST SURVIVE A FENCED WRITE. A backing may leave
        ;; bookkeeping of its own behind — the default one takes its lock on a
        ;; `.cas` sidecar that persists — and anything not recognised as
        ;; bookkeeping is read as a value from an older layout and MIGRATED. That
        ;; broke `k/keys`, and `konserve.gc/sweep!` through it, from the first
        ;; fenced write onwards, permanently, on every default-backing store.
        ;; Checked here rather than in one backend's suite because every backend
        ;; that filters its own enumeration has to get this right.
        (testing "keys still enumerate after a fenced write"
          (let [ks (<!! (k/keys store opts))]
            (is (every? map? ks) "no artifact leaked in as a key")
            (is (contains? (set (map :key ks)) k*)
                "and the key that was written is there")))

        (testing "an unconditional write still works"
          (<!! (k/assoc store k* {:v 3} opts))
          (is (= {:v 3} (<!! (k/get store k* nil opts)))))

        ;; `false` is as falsy as nil, so a truthiness gate anywhere on the way
        ;; down would have read it as "unconditional" and overwritten the key.
        (testing ":expected-revision false is refused and writes nothing"
          (let [ghost (keyword (str "cas-false-" (if (:sync? opts) "sync" "async")))]
            (is (= :konserve/invalid-expected-revision
                   (error-type #(k/assoc store k* {:v :false} (assoc opts :expected-revision false)))))
            (is (= :konserve/invalid-expected-revision
                   (error-type #(k/update-in store [k*] (constantly {:v :false})
                                             (assoc opts :expected-revision false)))))
            (is (= :konserve/invalid-expected-revision
                   (error-type #(k/assoc store ghost {:v :false} (assoc opts :expected-revision false)))))
            (is (= :konserve/invalid-expected-revision
                   (error-type #(k/assoc store ghost {:v :nil} (assoc opts :expected-revision nil)))))
            (is (= {:v 3} (<!! (k/get store k* nil opts))) "the existing key is untouched")
            (is (false? (<!! (k/exists? store ghost opts))) "and the missing one stays missing")))

        ;; `:revision` is system-managed. A metadata fn that handed back an old
        ;; revision would store new content under a token another reader holds,
        ;; and that reader's fenced write would then compare equal.
        (testing "a metadata fn cannot carry a revision forward"
          (let [r-old (<!! (k/revision store k* opts))]
            (<!! (k/assoc-in store [k*] {:v :meta-a} #(assoc % :revision r-old) opts))
            (is (not= r-old (<!! (k/revision store k* opts))) "assoc-in mints its own")
            (is (rejected? #(k/assoc store k* {:v :stale} (assoc opts :expected-revision r-old))))
            (let [r1 (<!! (k/revision store k* opts))]
              (<!! (k/update-in store [k*] #(assoc % :v :meta-u) #(assoc % :revision r1) opts))
              (is (not= r1 (<!! (k/revision store k* opts))) "update-in mints its own")
              (is (rejected? #(k/assoc store k* {:v :stale} (assoc opts :expected-revision r1)))))
            (is (= {:v :meta-u} (<!! (k/get store k* nil opts))) "the fenced writes wrote nothing"))
          (testing "while the rest of what the fn returns is kept"
            (<!! (k/assoc-in store [k*] {:v 3} #(assoc % :custom 42) opts))
            (is (= 42 (:custom (<!! (k/get-meta store k* nil opts))))))
          (testing "and a 5-arity write reports the revision it STORED, which chains"
            (let [[[_ v1] rev1] (<!! (k/assoc-in store [k*] {:v :m1} #(assoc % :revision "forged")
                                                 (assoc opts :with-revision? true)))]
              (is (= {:v :m1} v1))
              (is (not= "forged" rev1))
              (is (= rev1 (<!! (k/revision store k* opts))) "assoc-in reports the stored revision")
              (let [[[_ v2] rev2] (<!! (k/update-in store [k*] #(assoc % :v :m2) #(assoc % :revision rev1)
                                                    (assoc opts :expected-revision rev1 :with-revision? true)))]
                (is (= {:v :m2} v2))
                (is (= rev2 (<!! (k/revision store k* opts))) "update-in reports the stored revision")
                (is (not= rev1 rev2))
                (is (= {:v 3} (second (<!! (k/assoc store k* {:v 3} (assoc opts :expected-revision rev2)))))
                    "a conditional write chained on the reported token lands")))))

        ;; A STORED `:revision` THAT IS NOT A TOKEN. Metadata fns could set the
        ;; field before konserve reserved it, so stores hold such keys. Written
        ;; here below the public API, as they were then. `absent` must be judged
        ;; by existence, never by the stored value: a key whose metadata held the
        ;; sentinel used to pass a create-if-absent and be overwritten.
        (testing "a stored :revision that is not a token never matches"
          (doseq [[i bad] (map-indexed vector [{:revision k/absent} {:revision false} {:revision nil}
                                               {:revision ""} {:revision 42} {} ::no-metadata])]
            (let [bk   (keyword (str "cas-bad-" i "-" arm))
                  meta (when (map? bad) (assoc bad :key bk :type :edn))]
              (<!! (p/-assoc-in store [bk] (constantly meta) {:v :kept} opts))
              (is (= :konserve/revision-mismatch
                     (error-type #(k/assoc store bk {:v :lost} (assoc opts :expected-revision k/absent))))
                  (str "create-if-absent on an existing key with metadata " (pr-str meta)))
              (is (= :konserve/revision-unavailable
                     (error-type #(k/assoc store bk {:v :lost} (assoc opts :expected-revision "a-token"))))
                  (str "a token against metadata " (pr-str meta)))
              (let [stored (:revision meta)]
                (when (and (some? stored) (not (false? stored)) (not= k/absent stored))
                  (is (= :konserve/revision-unavailable
                         (error-type #(k/assoc store bk {:v :lost} (assoc opts :expected-revision stored))))
                      (str "not even against itself: " (pr-str stored)))))
              (is (= {:v :kept} (<!! (k/get store bk nil opts))) "and nothing was written")
              (<!! (k/dissoc store bk opts)))))

        (conditional-dissoc-compliance store opts <!! rejected? error-type)

        (testing "multi-assoc refuses to be made conditional"
          (when (utils/multi-key-capable? store)
            (is (thrown? #?(:clj clojure.lang.ExceptionInfo :cljs js/Error)
                         (<!! (k/multi-assoc store {:cas-m1 1} (assoc opts :expected-revision :x)))))))

        ;; The other two multi-key entry points, for the same reason and with a
        ;; sharper edge on `multi-get`: a backing that fences itself must remember
        ;; what its read saw for the duration of one conditional write, and an
        ;; unlocked multi-read carrying this option could replace that memory with
        ;; metadata that had already overtaken it — turning the fenced write into
        ;; the silent overwrite the option exists to prevent.
        (testing "multi-dissoc refuses to be made conditional"
          (when (utils/multi-key-capable? store)
            (is (thrown? #?(:clj clojure.lang.ExceptionInfo :cljs js/Error)
                         (<!! (k/multi-dissoc store [:cas-m1] (assoc opts :expected-revision :x)))))))

        (testing "multi-get refuses to be made conditional"
          (when (utils/multi-key-capable? store)
            (is (thrown? #?(:clj clojure.lang.ExceptionInfo :cljs js/Error)
                         (<!! (k/multi-get store [:cas-m1] (assoc opts :expected-revision :x)))))))))))

#?(:clj
   (defn compliance-test [store]
     (doseq [opts [{:sync? false} {:sync? true}]
             :let [<!! (if (:sync? opts) identity <!!)
                   bin-opts (cond-> opts
                              (k/encrypted? store)
                              (clojure.core/assoc :raw? true))]]

       (testing "Testing the append store functionality."
         (<!! (k/append store :foolog {:bar 42} opts))
         (<!! (k/append store :foolog {:bar 43} opts))
         (is (= (<!! (k/log store :foolog opts))
                '({:bar 42}
                  {:bar 43})))
         (is (= (<!! (k/reduce-log store
                                   :foolog
                                   (fn [acc elem]
                                     (conj acc elem))
                                   []
                                   opts))
                [{:bar 42} {:bar 43}]))
         (let [{:keys [key type last-write]} (<!! (k/get-meta store :foolog nil opts))]
           (are [x y] (= x y)
             :foolog        key
             :append-log    type
             java.util.Date (clojure.core/type last-write))))

       (testing "Test the core API."
         (is (= nil (<!! (k/get store :foo nil opts))))
         (is (false? (<!! (k/exists? store :foo opts))))
         (<!! (k/assoc store :foo :bar opts))
         (is (<!! (k/exists? store :foo opts)))
         (is (= :bar (<!! (k/get store :foo nil opts))))
         (<!! (k/assoc-in store [:foo] :bar2 opts))
         (is (= :bar2 (<!! (k/get store :foo nil opts))))
         (is (= :default (<!! (k/get-in store [:fuu] :default opts))))
         (is (= :bar2 (<!! (k/get store :foo nil opts))))
         (is (= :default (<!! (k/get-in store [:fuu] :default opts))))
         (<!! (k/update-in store [:foo] name opts))
         (is (= "bar2" (<!! (k/get store :foo nil opts))))
         (<!! (k/assoc-in store [:baz] {:bar 42} opts))
         (<!! (k/assoc-in store [:baz :barf] 43 opts))
         (is (= 42 (<!! (k/get-in store [:baz :bar] nil opts))))
         (<!! (k/update-in store [:baz :bar] inc opts))
         (is (= 43 (<!! (k/get-in store [:baz :bar] nil opts))))
         (<!! (k/update-in store [:baz :bar] (fn [x] (+ x 2 3)) opts))
         (is (= 48 (<!! (k/get-in store [:baz :bar] nil opts))))
         (is (= true (<!! (k/dissoc store :foo opts))))
         (is (= false (<!! (k/dissoc store :not-there opts))))
         (is (= nil (<!! (k/get-in store [:foo] nil opts))))
         (<!! (k/bassoc store :binbar (byte-array (range 10)) bin-opts))
         (<!! (k/bget store :binbar (fn [{:keys [input-stream]}]
                                      (go
                                        (is (= (map byte (slurp input-stream))
                                               (range 10)))
                                        true))
                      bin-opts))
         ;; EVERY DOCUMENTED INPUT SHAPE, not just the byte array. `bassoc`
         ;; promises an InputStream, a File, a String and a byte array, and
         ;; before this only the filestore handled any but the last — every
         ;; other backing mishandled four of them, undetected, because this
         ;; suite only ever passed bytes. konserve-s3 stashes the blob and
         ;; later calls `(.write baos value)`, which needs an array.
         #?(:clj
            (let [expected (map byte (range 10))]
              (<!! (k/bassoc store :bin-stream
                             (java.io.ByteArrayInputStream. (byte-array (range 10))) bin-opts))
              (<!! (k/bget store :bin-stream
                           (fn [{:keys [input-stream]}]
                             (go (is (= expected (map byte (slurp input-stream)))
                                     "bassoc must accept an InputStream")
                                 true))
                           bin-opts))
              (let [f (java.io.File/createTempFile "konserve-compliance" ".bin")]
                (try
                  (with-open [o (java.io.FileOutputStream. f)]
                    (.write o (byte-array (range 10))))
                  (<!! (k/bassoc store :bin-file f bin-opts))
                  (<!! (k/bget store :bin-file
                               (fn [{:keys [input-stream]}]
                                 (go (is (= expected (map byte (slurp input-stream)))
                                         "bassoc must accept a File")
                                     true))
                               bin-opts))
                  (finally (.delete f))))
              (<!! (k/bassoc store :bin-string "hello konserve" bin-opts))
              (<!! (k/bget store :bin-string
                           (fn [{:keys [input-stream]}]
                             (go (is (= "hello konserve" (slurp input-stream))
                                     "bassoc must accept a String")
                                 true))
                           bin-opts))
              ;; cleaned up so the key-listing assertion below still describes
              ;; the same store it always did
              (doseq [kk [:bin-stream :bin-file :bin-string]]
                (<!! (k/dissoc store kk opts)))))
         (let  [list-keys (<!! (k/keys store opts))]
           (are [x y] (= x y)
             #{{:key :baz
                :type :edn}
               {:key :binbar
                :type :binary}
               {:key :foolog
                :type :append-log}}
             ;; `:revision` is dropped for the same reason as `:last-write`: both
             ;; are bookkeeping the store maintains, not part of what the caller
             ;; stored, and neither is stable across the writes this test makes.
             (->> list-keys (map #(clojure.core/dissoc % :last-write :revision)) set)
             true
             (every?
              (fn [{:keys [:last-write]}]
                (= (type (java.util.Date.)) (type last-write)))
              list-keys)))

         (doseq [to-delete [:baz :binbar :foolog]]
           (<!! (k/dissoc store to-delete opts)))

        ;; TODO fix by adding spec to core and cache namespace
         #_(let [params (clojure.core/keys store)
                 corruptor (fn [s k]
                             (if (= (type (k s)) clojure.lang.Atom)
                               (clojure.core/assoc-in s [k] (atom {}))
                               (clojure.core/assoc-in s [k] (UnknownType.))))
                 corrupt (reduce corruptor store params)]
             (is (exception? (<!! (get corrupt :bad))))
             (is (exception? (<!! (get-meta corrupt :bad))))
             (is (exception? (<!! (assoc corrupt :bad 10))))
             (is (exception? (<!! (dissoc corrupt :bad))))
             (is (exception? (<!! (assoc-in corrupt [:bad :robot] 10))))
             (is (exception? (<!! (update-in corrupt [:bad :robot] inc))))
             (is (exception? (<!! (exists? corrupt :bad))))
             (is (exception? (<!! (keys corrupt))))
             (is (exception? (<!! (bget corrupt :bad (fn [_] nil)))))
             (is (exception? (<!! (bassoc corrupt :binbar (byte-array (range 10))))))))

       ;; Optional test for multi-key operations - runs if store supports it
       (when (utils/multi-key-capable? store)
         (testing "Testing multi-key operations"
             ;; Test multi-assoc with flat keys
           (let [result (<!! (k/multi-assoc store {:multi1 42 :multi2 "value"} opts))]
             (is (= result {:multi1 true :multi2 true}))
             (is (= 42 (<!! (k/get store :multi1 nil opts))))
             (is (= "value" (<!! (k/get store :multi2 nil opts)))))

             ;; multi-assoc also takes an ORDERED seq of [k v] pairs — the form used when a
             ;; batch writes immutable values plus a mutable pointer that makes them
             ;; reachable, with the pointer LAST (see konserve.core/multi-assoc).
           (let [batch  [[:ord-a 1] [:ord-b 2] [:ord-root {:refs [:ord-a :ord-b]}]]
                 result (<!! (k/multi-assoc store batch
                                            (k/uniform-meta [[:ord-a 1] [:ord-b 2]]
                                                            {:immutable? true})
                                            opts))]
             (is (= result {:ord-a true :ord-b true :ord-root true}))
             (is (= 1 (<!! (k/get store :ord-a nil opts))))
             (is (= 2 (<!! (k/get store :ord-b nil opts))))
             (is (= {:refs [:ord-a :ord-b]} (<!! (k/get store :ord-root nil opts))))
             ;; per-key meta applied only to the pair-seq keys we named
             (is (true? (:immutable? (<!! (k/get-meta store :ord-a nil opts)))))
             (is (nil? (:immutable? (<!! (k/get-meta store :ord-root nil opts))))
                 "the mutable pointer is not marked immutable"))
           (<!! (k/multi-dissoc store [:ord-a :ord-b :ord-root] opts))

             ;; Test multi-dissoc with existing keys
           (let [result (<!! (k/multi-dissoc store [:multi1 :multi2] opts))]
             (is (= result {:multi1 true :multi2 true}))
             (is (= nil (<!! (k/get store :multi1 nil opts))))
             (is (= nil (<!! (k/get store :multi2 nil opts)))))

             ;; Test multi-dissoc with non-existing keys
           (let [result (<!! (k/multi-dissoc store [:nonexistent1 :nonexistent2] opts))]
             (is (= result {:nonexistent1 false :nonexistent2 false})))

             ;; Test multi-dissoc with mix of existing and non-existing keys
           (<!! (k/multi-assoc store {:multi3 "test3" :multi4 "test4"} opts))
           (let [result (<!! (k/multi-dissoc store [:multi3 :multi4 :nonexistent3] opts))]
             (is (= result {:multi3 true :multi4 true :nonexistent3 false}))
             (is (= nil (<!! (k/get store :multi3 nil opts))))
             (is (= nil (<!! (k/get store :multi4 nil opts)))))

             ;; Test multi-get with existing keys
           (<!! (k/multi-assoc store {:multi5 "value5" :multi6 {:nested "data"} :multi7 123} opts))
           (let [result (<!! (k/multi-get store [:multi5 :multi6 :multi7] opts))]
             (is (= result {:multi5 "value5" :multi6 {:nested "data"} :multi7 123})))

             ;; Test multi-get with some missing keys (sparse map behavior)
           (let [result (<!! (k/multi-get store [:multi5 :nonexistent :multi7] opts))]
             ;; Should only contain found keys
             (is (= result {:multi5 "value5" :multi7 123}))
             ;; Verify missing key is not in result
             (is (not (contains? result :nonexistent))))

             ;; Test multi-get with all missing keys
           (let [result (<!! (k/multi-get store [:missing1 :missing2 :missing3] opts))]
             ;; Should return empty map
             (is (= result {})))

             ;; Test multi-get with empty key list
           (let [result (<!! (k/multi-get store [] opts))]
             ;; Should return empty map
             (is (= result {})))

             ;; Clean up multi-get test keys
           (<!! (k/multi-dissoc store [:multi5 :multi6 :multi7] opts))))

      ;; Optional test for write hooks - runs if store supports it
       (when (utils/write-hooks-capable? store)
         (testing "Testing write hooks"
           (let [hook-events (atom [])]
            ;; Register a hook that captures events
             (k/add-write-hook! store ::test-hook
                                (fn [event]
                                  (swap! hook-events conj event)))

            ;; Test assoc-in triggers hook
             (<!! (k/assoc-in store [:hook-test] {:value 42} opts))
             (is (= 1 (count @hook-events)))
             (is (= :assoc-in (:api-op (first @hook-events))))
             (is (= :hook-test (:key (first @hook-events))))
             (is (= {:value 42} (:value (first @hook-events))))
             (is (= [:hook-test] (:key-vec (first @hook-events))))

            ;; Test update-in triggers hook
             (<!! (k/update-in store [:hook-test :value] inc opts))
             (is (= 2 (count @hook-events)))
             (is (= :update-in (:api-op (second @hook-events))))
             (is (= :hook-test (:key (second @hook-events))))
             (is (= [:hook-test :value] (:key-vec (second @hook-events))))
             (is (= {:value 43} (:value (second @hook-events)))
                 "an update reports the key's whole value: its function cannot be replayed")

            ;; A nested assoc-in reports what it wrote at :key-vec, the leaf: a
            ;; consumer that follows the store replays it there
             (<!! (k/assoc-in store [:hook-test :extra] 7 opts))
             (is (= 3 (count @hook-events)))
             (is (= [:hook-test :extra] (:key-vec (nth @hook-events 2))))
             (is (= 7 (:value (nth @hook-events 2))))

            ;; Test dissoc triggers hook
             (<!! (k/dissoc store :hook-test opts))
             (is (= 4 (count @hook-events)))
             (is (= :dissoc (:api-op (nth @hook-events 3))))
             (is (= :hook-test (:key (nth @hook-events 3))))

            ;; Test bassoc triggers hook
             (<!! (k/bassoc store :hook-bin (byte-array [1 2 3]) bin-opts))
             (is (= 5 (count @hook-events)))
             (is (= :bassoc (:api-op (nth @hook-events 4))))
             (is (= :hook-bin (:key (nth @hook-events 4))))

            ;; Test multi-assoc triggers hook (if supported)
             (when (utils/multi-key-capable? store)
               (<!! (k/multi-assoc store {:hook-m1 1 :hook-m2 2} opts))
               (is (= 6 (count @hook-events)))
               (is (= :multi-assoc (:api-op (nth @hook-events 5))))
               (is (= {:hook-m1 1 :hook-m2 2} (:kvs (nth @hook-events 5))))
              ;; Clean up multi-assoc keys
               (<!! (k/dissoc store :hook-m1 opts))
               (<!! (k/dissoc store :hook-m2 opts))

              ;; An ORDERED batch must reach the hook VERBATIM, order intact — a sync layer
              ;; relays it in this order so a subscriber applies the mutable pointer last.
               (let [batch [[:hook-o1 1] [:hook-o2 2] [:hook-root 3]]
                     before (count @hook-events)]
                 (<!! (k/multi-assoc store batch opts))
                 (let [ev (nth @hook-events before)]
                   (is (= :multi-assoc (:api-op ev)))
                   (is (= batch (:kvs ev)) "ordered kvs forwarded verbatim")
                   (is (= [:hook-o1 :hook-o2 :hook-root] (mapv first (:kvs ev)))
                       "batch order preserved onto the write hook")))
               (<!! (k/multi-dissoc store [:hook-o1 :hook-o2 :hook-root] opts)))

            ;; Test removing hook - should stop receiving events
             (k/remove-write-hook! store ::test-hook)
             (let [count-before (count @hook-events)]
               (<!! (k/assoc-in store [:hook-after-remove] "test" opts))
               (is (= count-before (count @hook-events))
                   "No new events after hook removal"))

            ;; Clean up
             (<!! (k/dissoc store :hook-bin opts))
             (<!! (k/dissoc store :hook-after-remove opts))))))))

(defn- async-revision-hygiene
  "Part of `async-conditional-write-compliance-test`, split out only because one
   `go` block holding all of it exceeds the JVM's method size limit. Expects
   `:cas-async` to hold `{:v 4}` and leaves it so. See the sync arm for the why
   of each rule: a metadata fn cannot carry `:revision`, a 5-arity write reports
   the revision it stored, and a stored `:revision` that is not a token never
   matches."
  [store rejected? settle refused-as?]
  (go
    (let [r-old (<! (k/revision store :cas-async))]
      (<! (k/assoc-in store [:cas-async] {:v :meta-a} #(assoc % :revision r-old) {:sync? false}))
      (is (not= r-old (<! (k/revision store :cas-async))) "assoc-in mints its own revision")
      (is (rejected? (<! (k/assoc store :cas-async {:v :stale} {:expected-revision r-old}))))
      (let [r1 (<! (k/revision store :cas-async))]
        (<! (k/update-in store [:cas-async] #(assoc % :v :meta-u) #(assoc % :revision r1) {:sync? false}))
        (is (not= r1 (<! (k/revision store :cas-async))) "update-in mints its own revision")
        (is (rejected? (<! (k/assoc store :cas-async {:v :stale} {:expected-revision r1})))))
      (is (= {:v :meta-u} (<! (k/get store :cas-async nil)))))
    (<! (k/assoc-in store [:cas-async] {:v 4} #(assoc % :custom 42) {:sync? false}))
    (is (= 42 (:custom (<! (k/get-meta store :cas-async nil)))) "other metadata is kept")
    (let [[[_ v1] rev1] (<! (k/assoc-in store [:cas-async] {:v :m1} #(assoc % :revision "forged")
                                        {:sync? false :with-revision? true}))]
      (is (= {:v :m1} v1))
      (is (not= "forged" rev1))
      (is (= rev1 (<! (k/revision store :cas-async))) "assoc-in reports the stored revision")
      (let [[[_ v2] rev2] (<! (k/update-in store [:cas-async] #(assoc % :v :m2) #(assoc % :revision rev1)
                                           {:sync? false :expected-revision rev1 :with-revision? true}))]
        (is (= {:v :m2} v2))
        (is (= rev2 (<! (k/revision store :cas-async))) "update-in reports the stored revision")
        (is (not= rev1 rev2))
        (is (= {:v 4} (second (<! (k/assoc store :cas-async {:v 4} {:expected-revision rev2}))))
            "a conditional write chained on the reported token lands")))
    ;; See the sync arm: a stored `:revision` that is not a token never matches.
    (doseq [[i bad] (map-indexed vector [{:revision k/absent} {:revision false} {:revision nil}
                                         {:revision ""} {:revision 42} {} ::no-metadata])]
      (let [bk   (keyword (str "cas-async-bad-" i))
            meta (when (map? bad) (assoc bad :key bk :type :edn))]
        (<! (p/-assoc-in store [bk] (constantly meta) {:v :kept} {:sync? false}))
        (is (refused-as? :konserve/revision-mismatch
                         (<! (settle #(k/assoc store bk {:v :lost} {:expected-revision k/absent}))))
            (str "create-if-absent on an existing key with metadata " (pr-str meta)))
        (is (refused-as? :konserve/revision-unavailable
                         (<! (settle #(k/assoc store bk {:v :lost} {:expected-revision "a-token"}))))
            (str "a token against metadata " (pr-str meta)))
        (is (= {:v :kept} (<! (k/get store bk nil))) "and nothing was written")
        (<! (k/dissoc store bk))))))

(defn- async-conditional-dissoc
  "See `conditional-dissoc-compliance`."
  [store rejected? settle refused-as?]
  (go
    (<! (k/assoc store :cas-async-del {:v 1}))
    (let [r0 (<! (k/revision store :cas-async-del))
          del #(settle (fn [] (k/dissoc store %1 {:expected-revision %2})))]
      (if-not (k/conditional-dissoc? store)
        (do (is (refused-as? :konserve/conditional-write-unsupported (<! (del :cas-async-del r0))))
            (is (= {:v 1} (<! (k/get store :cas-async-del nil))) "a refused delete deletes nothing"))
        (do
          (<! (k/assoc store :cas-async-del {:v 2}))
          (is (rejected? (<! (del :cas-async-del r0))) "the key was written since")
          (is (rejected? (<! (del :cas-async-del k/absent))) "absent does not match an entry")
          (is (refused-as? :konserve/invalid-expected-revision (<! (del :cas-async-del nil))))
          (is (= {:v 2} (<! (k/get store :cas-async-del nil))) "a rejected delete deletes nothing")
          (let [r1 (<! (k/revision store :cas-async-del))]
            (is (= r1 (some #(when (= :cas-async-del (:key %)) (:revision %)) (<! (k/keys store))))
                "the listing names the revision, on which a sweep deletes")
            (is (true? (<! (del :cas-async-del r1))))
            (is (false? (<! (k/exists? store :cas-async-del))))
            (is (rejected? (<! (del :cas-async-del r1))) "the entry is gone")
            (<! (k/assoc store :cas-async-del {:v 3} {:expected-revision k/absent}))
            (is (rejected? (<! (del :cas-async-del r1)))
                "a key that was created anew is not the one that was read")
            (is (= {:v 3} (<! (k/get store :cas-async-del nil)))))
          (is (false? (<! (del :cas-async-never k/absent))))
          (is (rejected? (<! (del :cas-async-never "a-token"))))
          (is (false? (<! (k/exists? store :cas-async-never))) "a rejection leaves no trace"))))
    (<! (k/dissoc store :cas-async-del))))

(defn async-conditional-write-compliance-test
  "The `:expected-revision` contract for ASYNC-ONLY backends. Returns a channel.

   The same contract as [[conditional-write-compliance-test]], and a separate
   function for the same reason `async-compliance-test` is: resolving a result to
   a value needs `<!!` in the sync suite, and ClojureScript has no blocking take,
   so a shared body cannot serve both. That leaves the suite unable to reach a
   backend that is async-only under cljs — konserve-s3's ClojureScript backing is
   exactly that, and it claims `:global`. An unenforced claim is what this whole
   capability exists to prevent, so the suite has to be able to get at it.

   Assertions are kept in step with the sync version by hand; if you add a rule
   to one, add it to the other."
  [store]
  (go
    (let [rejected? (fn [v] (= :konserve/revision-mismatch (:type (ex-data v))))
          ;; Some refusals are thrown before a channel exists (konserve checks
          ;; the options up front), others arrive on it; take either as a value.
          settle (fn [f] (go (try (<! (f)) (catch #?(:clj Throwable :cljs :default) e e))))
          refused-as? (fn [type v] (= type (:type (ex-data v))))]
      (if-not (k/conditional-write? store)
        (testing "a store without the capability REFUSES, it does not ignore"
          ;; Async failures arrive as a VALUE on the channel rather than thrown,
          ;; so this asserts on what was delivered. `(is (thrown? ...))` around a
          ;; take cannot pass here — the sync suite asserted exactly that once and
          ;; failed 3 of its own assertions the first time anyone ran it.
          (is (refused-as? :konserve/conditional-write-unsupported
                           (<! (settle #(k/assoc store :cas-async {:v 1}
                                                 {:expected-revision :anything}))))
              "an unsupported :expected-revision must come back as an error")
          (is (refused-as? :konserve/with-revision-unsupported
                           (<! (settle #(k/get store :cas-async nil {:with-revision? true}))))
              "and so must a revision-bearing read")
          (is (refused-as? :konserve/with-revision-unsupported
                           (<! (settle #(k/get-in store [:cas-async] nil {:with-revision? true}))))))
        (testing "conditional writes"
          (is (not (rejected? (<! (k/assoc store :cas-async {:v 1}
                                           {:expected-revision k/absent}))))
              "create-if-absent succeeds on a missing key")
          (is (= {:v 1} (<! (k/get store :cas-async nil))))

          (is (rejected? (<! (k/assoc store :cas-async {:v :no}
                                      {:expected-revision k/absent})))
              "create-if-absent is rejected once the key exists")

          (let [r0 (<! (k/revision store :cas-async))]
            (is (not (rejected? (<! (k/assoc store :cas-async {:v 2}
                                             {:expected-revision r0}))))
                "a write on the revision we read succeeds")
            (is (= {:v 2} (<! (k/get store :cas-async nil))))
            (is (not= r0 (<! (k/revision store :cas-async)))
                "and MOVES the revision")

            (is (rejected? (<! (k/assoc store :cas-async {:v :lost}
                                        {:expected-revision r0})))
                "the same revision a second time is rejected")
            (is (= {:v 2} (<! (k/get store :cas-async nil)))
                "the loser must not have overwritten the winner")

            (let [ran (atom 0)]
              (is (rejected? (<! (k/update-in store [:cas-async]
                                              (fn [v] (swap! ran inc) (assoc v :v :lost))
                                              {:expected-revision r0})))
                  "update-in is fenced too")
              (is (zero? @ran) "a rejected update must not run the caller's function")))

          ;; See the sync arm on why `:with-revision?` is part of the contract.
          (let [res (<! (k/assoc store :cas-async {:v 4} {:with-revision? true}))
                [[_ new-val] rev] res]
            (is (= {:v 4} new-val)
                (str "the new VALUE belongs in the second slot, not the token: " (pr-str res)))
            (is (some? rev) "and a revision beside it")
            (is (= rev (<! (k/revision store :cas-async)))
                "the reported revision must be the one that was stored"))

          ;; See the sync arm on `false` and on metadata fns and `:revision`.
          (is (refused-as? :konserve/invalid-expected-revision
                           (<! (settle #(k/assoc store :cas-async {:v :false} {:expected-revision false})))))
          (is (refused-as? :konserve/invalid-expected-revision
                           (<! (settle #(k/update-in store [:cas-async] (constantly {:v :false})
                                                     {:expected-revision false})))))
          (is (refused-as? :konserve/invalid-expected-revision
                           (<! (settle #(k/assoc store :cas-async-false {:v :false} {:expected-revision false})))))
          (is (refused-as? :konserve/invalid-expected-revision
                           (<! (settle #(k/assoc store :cas-async-false {:v :nil} {:expected-revision nil})))))
          (is (= {:v 4} (<! (k/get store :cas-async nil))) ":expected-revision false wrote nothing")
          (is (false? (<! (k/exists? store :cas-async-false))))
          (<! (async-revision-hygiene store rejected? settle refused-as?))
          (<! (async-conditional-dissoc store rejected? settle refused-as?))

          ;; See the sync arm: a backing's own bookkeeping must not be read back
          ;; as a value, or `k/keys` and the GC that walks it break permanently.
          (let [ks (<! (k/keys store))]
            (is (every? map? ks) "keys still enumerate after a fenced write")
            (is (contains? (set (map :key ks)) :cas-async)
                "and the key that was written is there"))

          ;; A rejection must leave no trace on a key that never existed — an
          ;; empty blob is neither absent nor readable, which bricks the key.
          (is (rejected? (<! (k/assoc store :cas-async-ghost {:v :no}
                                      {:expected-revision :a-revision-that-never-existed}))))
          (is (false? (<! (k/exists? store :cas-async-ghost)))
              "a rejected write on a missing key leaves the key missing")
          (is (not (rejected? (<! (k/assoc store :cas-async-ghost {:v 1}
                                           {:expected-revision k/absent}))))
              "so create-if-absent still succeeds afterwards"))))))

(defn async-compliance-test [store]
  (go
    (and
     (is (= nil (<! (k/get store :foo))))
     (is (= [nil :bar] (<! (k/assoc store :foo :bar))))
     (is (= :bar (<! (k/get store :foo))))
     (is (= [nil :bar2] (<! (k/assoc-in store [:foo] :bar2))))
     (is (= :bar2 (<! (k/get store :foo))))
     (is (= :default (<! (k/get-in store [:fuu] :default))))
     (<! (k/update-in store [:foo] name))
     (is (= "bar2" (<! (k/get store :foo))))
     (<! (k/assoc-in store [:baz] {:bar 42}))
     (is (= (<! (k/get-in store [:baz :bar])) 42))
     (<! (k/update-in store [:baz :bar] inc))
     (is (= (<! (k/get-in store [:baz :bar])) 43))
     (<! (k/update-in store [:baz :bar] #(+ % 2 3)))
     (is (= (<! (k/get-in store [:baz :bar])) 48))
     (<! (k/dissoc store :foo))
     (is (= (<! (k/get-in store [:foo])) nil))

     ;; Optional test for multi-key operations - runs if store supports it
     (if (utils/multi-key-capable? store)
       (do
         ;; Test multi-assoc
         (is (= {:multi1 true :multi2 true}
                (<! (k/multi-assoc store {:multi1 42 :multi2 "value"}))))
         (is (= 42 (<! (k/get store :multi1))))
         (is (= "value" (<! (k/get store :multi2))))

         ;; Test multi-get with existing keys
         (<! (k/multi-assoc store {:multi5 "value5" :multi6 {:nested "data"} :multi7 123}))
         (is (= {:multi5 "value5" :multi6 {:nested "data"} :multi7 123}
                (<! (k/multi-get store [:multi5 :multi6 :multi7]))))

         ;; Test multi-get with some missing keys (sparse map)
         (is (= {:multi5 "value5" :multi7 123}
                (<! (k/multi-get store [:multi5 :nonexistent :multi7]))))

         ;; Test multi-get with all missing keys
         (is (= {} (<! (k/multi-get store [:missing1 :missing2]))))

         ;; Test multi-dissoc
         (is (= {:multi1 true :multi2 true}
                (<! (k/multi-dissoc store [:multi1 :multi2]))))
         (is (= nil (<! (k/get store :multi1))))
         (is (= nil (<! (k/get store :multi2))))

         ;; Clean up
         (<! (k/multi-dissoc store [:multi5 :multi6 :multi7]))
         true)
       true))))
