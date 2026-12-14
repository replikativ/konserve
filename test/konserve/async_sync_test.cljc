(ns konserve.async-sync-test
  "`async+sync` must leave the metadata of forms it does not translate alone."
  (:require [clojure.test :refer [deftest is testing]]
            [konserve.utils :refer [#?(:clj async+sync) *default-sync-translation*]
             #?@(:cljs [:refer-macros [async+sync]])]))

;; The translation is a map, so the walked sync branch differs from the async
;; branch only by what the walk does to metadata. Both shapes below compiled
;; to invalid JavaScript (`with_meta(return (function ...`) while the walk
;; added `:tag nil` to every form: under ClojureScript this namespace failed
;; to load.
(defn- or-default [sync? f]
  (async+sync sync? {'identity 'identity}
              (identity (or f (fn [x] [:default x])))))

(defn- fn-returning-fn [sync?]
  (async+sync sync? {'identity 'identity}
              (identity (fn [x] (fn [y] [x y])))))

(deftest fn-literals-in-the-sync-branch
  (doseq [sync? [true false]]
    (testing (str "sync? " sync?)
      (is (= [:default 1] ((or-default sync? nil) 1)))
      (is (= [:given 1] ((or-default sync? (fn [x] [:given x])) 1)))
      (is (= [1 2] (((fn-returning-fn sync?) 1) 2))))))

#?(:clj
   (deftest no-tag-is-added
     (let [;; The reader gives forms position metadata; build them that way,
           ;; with distinct metadata per form so each one is checked.
           f (with-meta '(fn [x] [:default x]) {:line 3 :column 5})
           or-form (with-meta (list 'or nil f) {:line 2 :column 3})
           body (with-meta (list 'go-try- or-form) {:line 1 :column 1})
           form (macroexpand-1 (list `async+sync true `*default-sync-translation* body))
           sync-branch (nth form 2)
           [_ or-form'] sync-branch
           [_ _ f'] or-form']
       (testing "every form keeps exactly its metadata, without a :tag"
         (is (= {:line 1 :column 1} (meta sync-branch)))
         (is (= {:line 2 :column 3} (meta or-form')))
         (is (= {:line 3 :column 5} (meta f'))))
       (testing "go-try- is translated"
         (is (= 'try (first sync-branch)))))
     (testing "an existing type hint is translated and other metadata kept"
       (let [hinted (with-meta '(go-try- x) {:tag 'go-try- :line 7})
             form (macroexpand-1 (list `async+sync true `*default-sync-translation* hinted))
             sync-branch (nth form 2)]
         (is (= {:tag 'try :line 7} (meta sync-branch)))))))
