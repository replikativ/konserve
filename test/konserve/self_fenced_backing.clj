(ns konserve.self-fenced-backing
  "An in-memory backing that evaluates its preconditions itself, as S3 does with
   an ETag: every blob has a tag, a fenced read records it in `:fence-cell`, and
   the write or delete of that operation happens only if the tag still stands."
  (:require [konserve.impl.defaults :refer [absent connect-default-store]]
            [konserve.impl.storage-layout :as sl
             :refer [PBackingStore PBackingBlob PBackingLock PReadMissSafe store-key-not-found-ex]]
            [konserve.protocols :as p]
            [konserve.utils :refer [async+sync *default-sync-translation*]]
            [superv.async :refer [go-try-]])
  (:import [java.io ByteArrayInputStream]))

(defn- async [env body-fn]
  (async+sync (:sync? env) *default-sync-translation* (go-try- (body-fn))))

(defn- mismatch [env entry]
  (ex-info "Precondition failed." (cond-> {:type :konserve/revision-mismatch
                                           :key (first (:key-vec env))
                                           :expected (:expected-revision env)}
                                    (nil? entry) (assoc :actual absent))))

(defrecord NoLock []
  PBackingLock
  (-release [_ env] (async env (constantly nil))))

(defrecord Blob [state store-key pending]
  PBackingBlob
  (-read-header [_ env]
    (async env #(if-let [e (get @state store-key)]
                  (do (some-> (:fence-cell env) (reset! (:tag e)))
                      (:header e))
                  (throw (store-key-not-found-ex store-key)))))
  (-read-meta   [_ _ env] (async env #(:meta (get @state store-key))))
  (-read-value  [_ _ env] (async env #(:value (get @state store-key))))
  (-read-binary [_ _ locked-cb env]
    (async env #(let [^bytes v (:value (get @state store-key))]
                  (locked-cb {:input-stream (ByteArrayInputStream. v) :size (alength v)}))))
  (-write-header [_ arr env]     (async env #(do (swap! pending assoc :header arr) nil)))
  (-write-meta   [_ arr env]     (async env #(do (swap! pending assoc :meta arr) nil)))
  (-write-value  [_ arr _ env]   (async env #(do (swap! pending assoc :value arr) nil)))
  (-write-binary [_ _ input env] (async env #(do (swap! pending assoc :value input) nil)))
  (-sync [_ env]
    (async env #(let [entry (assoc @pending :tag (random-uuid))
                      fence (:fence-cell env)]
                  (swap! state (fn [s]
                                 (when (and fence (not= @fence (:tag (get s store-key))))
                                   (throw (mismatch env (get s store-key))))
                                 (assoc s store-key entry)))
                  nil)))
  (-close [_ env] (async env (constantly nil)))
  (-get-lock [_ env] (async env #(->NoLock))))

(def ^:private backing-impl
  {:-create-blob   (fn [{:keys [state]} sk env] (async env #(->Blob state sk (atom {}))))
   :-delete-blob   (fn [{:keys [state]} sk env] (async env #(do (swap! state dissoc sk) true)))
   :-blob-exists?  (fn [{:keys [state]} sk env] (async env #(contains? @state sk)))
   :-migratable    (fn [_ _ _ env] (async env (constantly nil)))
   :-migrate       (fn [_ _ _ _ _ _ env] (async env (constantly nil)))
   :-copy          (fn [{:keys [state]} from to env]
                     (async env #(do (swap! state assoc to (get @state from)) nil)))
   :-atomic-move   (fn [{:keys [state]} from to env]
                     (async env #(do (swap! state (fn [s] (-> s (assoc to (get s from)) (dissoc from)))) nil)))
   :-create-store  (fn [_ env] (async env (constantly nil)))
   :-delete-store  (fn [{:keys [state]} env] (async env #(do (reset! state {}) nil)))
   :-store-exists? (fn [_ env] (async env (constantly true)))
   :-sync-store    (fn [_ env] (async env (constantly nil)))
   :-keys          (fn [{:keys [state]} env] (async env #(vec (keys @state))))
   :-handle-foreign-key (fn [_ _ _ _ _ env] (async env (constantly nil)))})

(defrecord FencedBacking [state hook]
  p/PSelfConditionalWrite
  p/PConditionalWrite
  (-conditional-write-domain [_] :global)
  sl/PConditionalDeleteBackingStore
  (-conditional-delete? [this] (not (:ignores-condition? this)))
  (-delete-blob-if-unchanged [_ store-key env]
    (async env #(do (when-let [f (first (reset-vals! hook nil))] (f))
                    (swap! state (fn [s]
                                   (when (not= @(:fence-cell env) (:tag (get s store-key)))
                                     (throw (mismatch env (get s store-key))))
                                   (dissoc s store-key)))
                    nil))))

(defrecord WriteFencedBacking [state]
  p/PSelfConditionalWrite
  p/PConditionalWrite
  (-conditional-write-domain [_] :global))

(defrecord LockFencedBacking [state]
  p/PConditionalWrite
  (-conditional-write-domain [_] :machine))

(doseq [c [FencedBacking WriteFencedBacking LockFencedBacking]]
  (extend c PBackingStore backing-impl PReadMissSafe {}))

(def ^:private config {:config {:in-place? true :lock-blob? true} :opts {:sync? true}})

(defn connect [] (connect-default-store (->FencedBacking (atom {}) (atom nil)) config))

(defn connect-without-conditional-delete []
  (connect-default-store (->WriteFencedBacking (atom {})) config))

(defn connect-to-service-that-ignores-the-condition []
  (connect-default-store (assoc (->FencedBacking (atom {}) (atom nil)) :ignores-condition? true) config))

(defn other-handle
  "A second store over the same blobs, with locks of its own like another process."
  [store]
  (connect-default-store (->FencedBacking (:state (:backing store)) (atom nil)) config))

(defn before-delete!
  "Run `f` once, after konserve's read and before the next conditional delete."
  [store f]
  (reset! (:hook (:backing store)) f))
