(ns konserve.gc
  (:require [clojure.core.async :as async]
            [konserve.core :as k]
            [konserve.impl.defaults :as defaults]
            #?(:clj [konserve.utils :as utils :refer [async+sync *default-sync-translation*]]
               :cljs [konserve.utils :as utils :refer [*default-sync-translation*]
                      :refer-macros [async+sync]])
            [replikativ.logging :as log]
            [superv.async :refer [go-try- <?-]])
  #?(:clj (:import [java.util Date])))

(defn- epoch-ms ^long [d]
  #?(:clj (.getTime ^Date d) :cljs (.getTime d)))

(defn- cancelled! [opts]
  (when (and (:cancel? opts) ((:cancel? opts)))
    (throw (ex-info "Sweep cancelled; completed deletions are not rolled back."
                    {:type :konserve/sweep-cancelled}))))

(defn- delete-one!
  "Delete the entry that `candidate` lists. With a revision only that very
   entry: the key may have been written again since it was listed, and then
   holds a value that this sweep has not judged. Returns [key gone?]; a key
   that is already missing is gone, as in a batch."
  [store {:keys [key revision]} conditional? opts]
  (async+sync (:sync? opts) *default-sync-translation*
              (go-try-
               (if conditional?
                 (try
                   (<?- (k/dissoc store key {:sync? (:sync? opts)
                                             :expected-revision revision
                                             ::defaults/existing-sidecar-only? true}))
                   [key true]
                   (catch #?(:clj Exception :cljs js/Error) e
                     (let [{:keys [type actual]} (ex-data e)]
                       (cond
                         (not= :konserve/revision-mismatch type) (throw e)
                         (= k/absent actual) [key true]
                         :else (do (log/debug :konserve/sweep-kept-rewritten-key {:key key})
                                   [key false])))))
                 (do (<?- (k/dissoc store key {:sync? (:sync? opts) :ignore-existence? true}))
                     [key true])))))

(defn- submit-group
  "Stop on the first rejected submission, retaining every earlier handle.
   The collector must drain these before its caller can release the guard."
  [submit group]
  (loop [remaining (seq group) pending []]
    (if remaining
      (let [op (try (submit (first remaining))
                    (catch #?(:clj Throwable :cljs :default) e
                      #?(:clj e :cljs (if (instance? js/Error e) e
                                          (ex-info "Sweep dispatch failed." {:cause e})))))]
        (if (instance? #?(:clj Throwable :cljs js/Error) op)
          [pending op]
          (recur (next remaining) (conj pending op))))
      [pending nil])))

#?(:clj
   (defn- sync-group! [delete! group]
     (let [[pending rejected] (submit-group #(future (delete! %)) group)
           interrupted (volatile! nil)
           ;; InterruptedException means THIS wait stopped. The worker still
           ;; owns a delete. Rejoin it before moving on, and restore the flag
           ;; only once all waits are over.
           results (mapv (fn [f]
                           (loop []
                             (let [r (try @f
                                          (catch InterruptedException e
                                            (vreset! interrupted e)
                                            ::retry)
                                          (catch Throwable e e))]
                               (if (= ::retry r) (recur) r))))
                         pending)]
       (when @interrupted (.interrupt (Thread/currentThread)))
       (when-let [e (or rejected @interrupted)] (throw e))
       results)))

(defn- async-group! [delete! group]
  (go-try-
   (let [[pending rejected] (submit-group delete! group)]
     ;; All operations are already running. Take their answers directly:
     ;; a failure is a value here, and must not short-circuit later waits.
     (loop [remaining (seq pending) results []]
       (if remaining
         (let [r (async/<! (first remaining))]
           (recur (next remaining) (cond-> results (some? r) (conj r))))
         (if rejected (throw rejected) results))))))

(defn- delete-individually!
  "Delete `candidates`, `concurrency` at a time. Returns the keys that are gone."
  [store candidates concurrency conditional? opts]
  (async+sync (:sync? opts) *default-sync-translation*
              (go-try-
               (loop [groups (partition-all concurrency candidates) gone []]
                 (if-let [group (first groups)]
                   (let [_ (cancelled! opts)
                         delete! #(delete-one! store % conditional? opts)
                         results (if (:sync? opts)
                                   #?(:clj (sync-group! delete! group)
                                      :cljs (mapv delete! group))
                                   (<?- (async-group! delete! group)))]
                     (doseq [r results]
                       (when (instance? #?(:clj Throwable :cljs js/Error) r) (throw r)))
                     ;; A closed channel without a result is also a failure.
                     (when (not= (count results) (count group))
                       (throw (ex-info "A delete of the sweep ended without a result."
                                       {:type :konserve/sweep-unanswered-delete})))
                     (recur (next groups)
                            (into gone (keep (fn [[key gone?]] (when gone? [key]))) results)))
                   (into [] cat gone))))))

(defn- sweep-batches! [store candidates batch-size opts report]
  (async+sync (:sync? opts) *default-sync-translation*
              (go-try-
               (loop [batches (seq (partition-all batch-size candidates)) report report]
                 (if-let [batch (first batches)]
                   (let [_ (cancelled! opts)
                         conditional? (k/conditional-dissoc? store)
                         write-once? (:write-once? opts (constantly false))
                         ;; an entry written before revisions existed has none
                         {fenced true others false}
                         (group-by #(and conditional?
                                         (defaults/valid-revision? (:revision %))
                                         (not (write-once? (:key %))))
                                   batch)
                         gone (<?- (delete-individually! store fenced (:concurrency opts 32) true opts))
                         other-keys (mapv :key others)
                         _ (cond
                             (empty? others) nil
                             (k/batch-delete-capable? store) (<?- (k/batch-dissoc store other-keys (select-keys opts [:sync?])))
                             (utils/multi-key-capable? store) (<?- (k/multi-dissoc store other-keys (select-keys opts [:sync?])))
                             :else (<?- (delete-individually! store others (:concurrency opts 32) false opts)))
                         keys (into gone other-keys)
                         report (if (:collect-deleted? opts true)
                                  (into report keys)
                                  (-> report (update :deleted-count + (count keys)) (update :batches inc)))]
                     (recur (next batches) report))
                   report)))))

(defn sweep!
  "Delete keys outside whitelist whose logical last-write precedes cutoff.

   Capture the guard cutoff BEFORE marking. This primitive does not serialize
   root publication with deletion; the caller owns that coordination contract.
   Age floors do not protect old objects promoted into roots after the mark.

   A key that is written again between its listing and its deletion is kept,
   where the store supports it (`konserve.core/conditional-dissoc?`): each
   delete is then conditional on the listed revision and is issued on its own.
   Other stores delete by key, natively in batches where they can.

   `:write-once?` (key -> boolean, default none) names the keys that are never
   written again once they are listed, for example random ones. They need no
   condition and are deleted in batches on every store. A key that it names
   wrongly loses its new value if it is written during the sweep.

   Options: :sync?, :concurrency (default 32, bounds individual deletes),
   :page-size (default 1000), :collect-deleted? (default true, returns a set;
   false returns {:deleted-count n :batches n}), :write-once?, and :cancel?
   (zero-arg predicate).
   Cancellation/failure may follow partial deletion and never rolls it back.
   Waits for individually submitted deletes before reporting a dispatch failure
   or an interrupted JVM wait. In the latter case it restores the interrupt flag.
   Paginated stores are scanned one metadata page at a time. Other stores retain
   their existing keys enumeration; statistics-only results do not bound that
   backend's listing memory. Native batch deletion is non-atomic."
  ([store whitelist cutoff] (sweep! store whitelist cutoff 1000 {}))
  ([store whitelist cutoff batch-size] (sweep! store whitelist cutoff batch-size {}))
  ([store whitelist cutoff batch-size opts]
   (doseq [[k v] [[:batch-size batch-size] [:concurrency (:concurrency opts 32)] [:page-size (:page-size opts 1000)]]]
     (when-not (pos-int? v)
       (throw (ex-info "Sweep limits must be positive integers." {:type :konserve/sweep-invalid-limit :option k :value v}))))
   (async+sync (:sync? opts) *default-sync-translation*
               (go-try-
                (let [candidate? (fn [{:keys [key last-write] :as meta}]
                                   (and (not (contains? whitelist key))
                                        (< (epoch-ms (or last-write (:konserve.core/timestamp meta))) (epoch-ms cutoff))))
                      initial (if (:collect-deleted? opts true) #{} {:deleted-count 0 :batches 0})]
                  (if (k/paged-keys? store)
                    (loop [cursor nil report initial]
                      (cancelled! opts)
                      (let [page (<?- (k/key-page store cursor (assoc (select-keys opts [:sync?]) :limit (:page-size opts 1000))))
                            report (<?- (sweep-batches! store (filter candidate? (:keys page)) batch-size opts report))]
                        (if-let [next-cursor (:cursor page)]
                          (recur next-cursor report)
                          report)))
                    (let [_ (cancelled! opts)
                          keys (<?- (k/keys store (select-keys opts [:sync?])))]
                      (<?- (sweep-batches! store (filter candidate? keys) batch-size opts initial)))))))))
