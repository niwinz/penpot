;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.component-usage-extraction-test
  (:require
   [app.common.test-helpers.components :as thc]
   [app.common.test-helpers.compositions :as tho]
   [app.common.test-helpers.files :as thf]
   [app.common.test-helpers.ids-map :as thi]
   [app.common.test-helpers.shapes :as ths]
   [app.common.test-helpers.variants :as thv]
   [app.common.time :as ct]
   [app.common.uuid :as uuid]
   [app.features.component-usage :as usage]
   [app.util.objects-map :as omap]
   [app.util.pointer-map :as pmap]
   [clojure.test :as t]))

(t/use-fixtures :each thi/test-fixture)

(defn- extract-main
  ([file]
   (extract-main file (fn [owner id]
                        (throw (ex-info "Unexpected fragment read" {:owner owner :id id})))))
  ([{:keys [id data]} load-fragment]
   (usage/extract-source {:file-id id :id id :type "main"} data load-fragment)))

(defn- get-shape-evidence
  [index part-path container-kind container-label shape-label]
  (get-in index [:parts part-path :shapes [container-kind (thi/id container-label)] (thi/id shape-label)]))

(defn- get-page-shape-evidence
  [index shape-label]
  (get-shape-evidence index [] :page :page shape-label))

(defn- fragment-pointer
  [file-id fragment-id metadata]
  (pmap/create fragment-id (assoc metadata :file-id file-id :created-at (ct/now))))

(t/deftest live-definition-and-local-copy-have-different-roles
  (let [file  (-> (thf/sample-file :file :page-label :page)
                  (tho/add-simple-component-with-copy :icon :icon-main :icon-leaf :icon-copy))
        index (extract-main file)
        pair  [(:id file) (thi/id :icon)]]
    (t/is (= :complete (:status index)))
    (t/is (= {:root [[:page (thi/id :page)] (thi/id :icon-main)] :deleted false}
             (get-in index [:parts [] :definitions (thi/id :icon)])))
    (t/is (= {:component pair :role :definition}
             (:head (get-page-shape-evidence index :icon-main))))
    (t/is (= {:component pair :role :use}
             (:head (get-page-shape-evidence index :icon-copy))))))

(t/deftest a-stored-definition-keeps-its-nested-external-use
  (let [icons (-> (thf/sample-file :icons)
                  (tho/add-simple-component :icon :icon-main :icon-leaf))
        file  (-> (thf/sample-file :file :page-label :page)
                  (tho/add-frame :card-main)
                  (thc/instantiate-component :icon :card-icon :parent-label :card-main :library icons)
                  (thc/make-component :card :card-main)
                  (tho/delete-shape :card-main))
        index (extract-main file)]
    (t/is (= :complete (:status index)))
    (t/is (= {:root [[:component (thi/id :card)] (thi/id :card-main)] :deleted true}
             (get-in index [:parts [] :definitions (thi/id :card)])))
    (t/is (= {:component [(:id file) (thi/id :card)] :role :definition}
             (:head (get-shape-evidence index [] :component :card :card-main))))
    (t/is (= {:component [(:id icons) (thi/id :icon)] :role :use}
             (:head (get-shape-evidence index [] :component :card :card-icon))))
    (t/is (nil? (get-page-shape-evidence index :card-main)))))

(t/deftest a-corrupt-head-without-a-library-does-not-name-a-local-component
  (let [file  (-> (thf/sample-file :file :page-label :page)
                  (tho/add-simple-component-with-copy :icon :icon-main :icon-leaf :icon-copy)
                  (thc/instantiate-component :icon :valid-copy)
                  (ths/update-shape :icon-copy :component-file nil))
        index (extract-main file)
        shape (get-page-shape-evidence index :icon-copy)]
    (t/is (= :complete (:status index)))
    (t/is (empty? (:read-errors index)))
    (t/is (= {:role :unresolved} (:head shape)))
    (t/is (= {:kind :shape-ref :shape-id (thi/id :icon-main)}
             (get-in shape [:refs :content-and-position])))
    (t/is (= {:component [(:id file) (thi/id :icon)] :role :use}
             (:head (get-page-shape-evidence index :valid-copy))))))

(t/deftest a-conflicting-main-flag-keeps-the-named-target-but-not-a-positive
  (let [file  (-> (thf/sample-file :file :page-label :page)
                  (tho/add-simple-component-with-copy :icon :icon-main :icon-leaf :icon-copy)
                  (assoc-in [:data :pages-index (thi/id :page) :objects (thi/id :icon-copy) :main-instance] true))
        index (extract-main file)]
    (t/is (= :complete (:status index)))
    (t/is (= {:component [(:id file) (thi/id :icon)] :role :ambiguous}
             (:head (get-page-shape-evidence index :icon-copy))))))

(defn- make-swapped-copy
  [as-slot?]
  (let [library (-> (thf/sample-file :library)
                    (tho/add-nested-component :star :star-main :star-leaf
                                              :card :card-main :card-star)
                    (tho/add-simple-component :heart :heart-main :heart-leaf))
        file    (-> (thf/sample-file :file :page-label :page)
                    (thc/instantiate-component :card :card-copy :library library :children-labels [:icon-copy])
                    (tho/swap-component-in-shape :icon-copy :heart :library library :as-slot? as-slot?))]
    [library file]))

(t/deftest a-modern-swap-keeps-unresolved-position-and-named-content-edges
  (let [[library file] (make-swapped-copy false)
        index          (extract-main file)
        pair           [(:id library) (thi/id :heart)]
        shape          (get-page-shape-evidence index :icon-copy)]
    (t/is (= :complete (:status index)))
    (t/is (= {:component pair :role :use} (:head shape)))
    (t/is (= (thi/id :card-copy) (:parent-id shape)))
    (t/is (= {:position {:kind :shape-ref :shape-id (thi/id :card-star)}
              :content {:kind :component-root :component pair}}
             (:refs shape)))))

(t/deftest a-legacy-swap-slot-is-not-a-near-main-shape-ref
  (let [[library file] (make-swapped-copy true)
        index          (extract-main file)
        pair           [(:id library) (thi/id :heart)]
        shape          (get-page-shape-evidence index :icon-copy)]
    (t/is (= :complete (:status index)))
    (t/is (= {:component pair :role :use} (:head shape)))
    (t/is (= {:position {:kind :legacy-swap-slot :shape-id (thi/id :card-star)}
              :content {:kind :component-shape :component pair :shape-id (thi/id :heart-main)}}
             (:refs shape)))))

(t/deftest each-hop-of-an-indirect-ref-has-its-own-source-and-container
  (let [a           (-> (thf/sample-file :a :page-label :a-page)
                        (tho/add-simple-component :icon :icon-main :icon-leaf))
        b           (-> (thf/sample-file :b :page-label :b-page)
                        (tho/add-frame :card-main)
                        (thc/instantiate-component :icon :card-icon :library a
                                                   :parent-label :card-main :children-labels [:card-icon-leaf])
                        (thc/make-component :card :card-main))
        c           (-> (thf/sample-file :c :page-label :page)
                        (thc/instantiate-component :card :card-copy :library b
                                                   :children-labels [:copy-icon :copy-icon-leaf]))
        snapshot-id (uuid/next)
        snapshot    {:file-id (:id b) :id snapshot-id :type "snapshot"}
        b-index     (usage/extract-source snapshot (:data b) (constantly nil))
        c-index     (extract-main c)
        c-leaf      (get-page-shape-evidence c-index :copy-icon-leaf)
        b-leaf      (get-shape-evidence b-index [] :page :b-page :card-icon-leaf)]
    (t/is (= snapshot (:source b-index)))
    (t/is (= {:file-id (:id c) :id (:id c) :type "main"} (:source c-index)))
    (t/is (= (thi/id :copy-icon) (:parent-id c-leaf)))
    (t/is (= (thi/id :card-icon-leaf) (get-in c-leaf [:refs :content-and-position :shape-id])))
    (t/is (= {:component [(:id a) (thi/id :icon)] :role :use}
             (:head (get-shape-evidence b-index [] :page :b-page :card-icon))))
    (t/is (= (thi/id :card-icon) (:parent-id b-leaf)))
    (t/is (= (thi/id :icon-leaf) (get-in b-leaf [:refs :content-and-position :shape-id])))
    (t/is (= {:root [[:page (thi/id :b-page)] (thi/id :card-main)] :deleted false}
             (get-in b-index [:parts [] :definitions (thi/id :card)])))))

(t/deftest a-variant-copy-names-the-member-not-its-container
  (let [library       (-> (thf/sample-file :library :page-label :library-page)
                          (thv/add-variant :set :enabled :enabled-main :disabled :disabled-main))
        file          (-> (thf/sample-file :file :page-label :page)
                          (thc/instantiate-component :enabled :copy :library library))
        library-index (extract-main library)
        index         (extract-main file)
        container     (get-shape-evidence library-index [] :page :library-page :set)]
    (t/is (= :complete (:status index)))
    (t/is (= {:component [(:id library) (thi/id :enabled)] :role :use}
             (:head (get-page-shape-evidence index :copy))))
    (t/is (some? container))
    (t/is (nil? (:head container)))))

(t/deftest cyclic-shape-structure-is-recorded-without-following-it
  (let [file     (-> (thf/sample-file :file :page-label :page)
                     (tho/add-simple-component-with-copy :icon :icon-main :icon-leaf :icon-copy))
        objects  [:data :pages-index (thi/id :page) :objects]
        main-id  (thi/id :icon-main)
        leaf-id  (thi/id :icon-leaf)
        damaged  (-> file
                     (assoc-in (conj objects main-id :parent-id) leaf-id)
                     (assoc-in (conj objects leaf-id :shapes) [main-id]))
        index    (extract-main damaged)]
    (t/is (= :complete (:status index)))
    (t/is (= leaf-id (:parent-id (get-page-shape-evidence index :icon-main))))
    (t/is (= [main-id] (:children (get-page-shape-evidence index :icon-leaf))))
    (t/is (= :use (get-in (get-page-shape-evidence index :icon-copy) [:head :role])))))

(t/deftest extraction-does-not-inspect-plugin-data
  (let [file    (-> (thf/sample-file :file :page-label :page)
                    (ths/add-sample-shape :rectangle :name (str (uuid/next))))
        payload {:component-id (uuid/next) :component-file (uuid/next) :shape-ref (uuid/next)}
        pointer (fragment-pointer (:id file) (uuid/next) {:kind :components})
        file    (-> file
                    (assoc-in [:data :plugin-data] pointer)
                    (assoc-in [:data :pages-index (thi/id :page) :plugin-data] pointer)
                    (assoc-in [:data :pages-index (thi/id :page) :objects (thi/id :rectangle) :plugin-data] payload))
        index   (extract-main file)
        shape   (get-page-shape-evidence index :rectangle)]
    (t/is (= :complete (:status index)))
    (t/is (empty? (:fragments index)))
    (t/is (and (nil? (:head shape)) (nil? (:refs shape))))))

(t/deftest fragment-parts-keep-positional-provenance-and-the-explicit-owner
  (let [file          (-> (thf/sample-file :file :page-label :page)
                          (tho/add-simple-component-with-copy :icon :icon-main :icon-leaf :icon-copy))
        owner         (uuid/next)
        page-id       (thi/id :page)
        objects-path  [:pages-index page-id :objects]
        pages-key     [owner (uuid/next)]
        page-key      [owner (uuid/next)]
        objects-key   [owner (uuid/next)]
        component-key [(:id file) (uuid/next)]
        pages-pointer (fragment-pointer owner (second pages-key) {:kind :page :page-id page-id})
        page-pointer  (fragment-pointer owner (second page-key) {:kind :page :page-id page-id})
        objects       (omap/wrap (get-in file [:data :pages-index page-id :objects]))
        objects-ptr   (fragment-pointer owner (second objects-key) {:kind :page :page-id page-id})
        component-ptr (fragment-pointer (:id file) (second component-key) {:kind :components})
        bodies        {pages-key {page-id page-pointer}
                       page-key (assoc (thf/current-page file) :objects objects-ptr)
                       objects-key objects
                       component-key (get-in file [:data :components])}
        file          (-> file
                          (assoc-in [:data :pages-index] pages-pointer)
                          (assoc-in [:data :components] component-ptr))
        reads         (atom #{})
        index         (extract-main file (fn [owner id]
                                           (swap! reads conj [owner id])
                                           (get bodies [owner id])))]
    (t/is (= :complete (:status index)))
    (t/is (= (set (keys bodies)) @reads))
    (t/is (= {[:pages-index] pages-key
              [:pages-index page-id] page-key
              objects-path objects-key
              [:components] component-key}
             (:fragments index)))
    (t/is (= objects-key (get-in index [:parts objects-path :fragment])))
    (t/is (= component-key (get-in index [:parts [:components] :fragment])))
    (t/is (= :definition (get-in (get-shape-evidence index objects-path :page :page :icon-main) [:head :role])))
    (t/is (= :use (get-in (get-shape-evidence index objects-path :page :page :icon-copy) [:head :role])))
    (t/is (= [[:page page-id] (thi/id :icon-main)]
             (get-in index [:parts [:components] :definitions (thi/id :icon) :root])))))

(t/deftest observed-fragment-errors-do-not-erase-readable-positive-evidence
  (let [library    (-> (thf/sample-file :library)
                       (tho/add-simple-component :icon :icon-main :icon-leaf))
        file       (-> (thf/sample-file :file :page-label :page)
                       (thc/instantiate-component :icon :icon-copy :library library))
        file-id    (:id file)
        missing-id (uuid/next)
        unread-id  (uuid/next)
        invalid-id (uuid/next)
        missing    (uuid/next)
        unread     (uuid/next)
        invalid    (uuid/next)
        file       (-> file
                       (assoc-in [:data :pages-index missing] (fragment-pointer file-id missing-id {:kind :page :page-id missing}))
                       (assoc-in [:data :pages-index unread] (fragment-pointer file-id unread-id {:kind :page :page-id unread}))
                       (assoc-in [:data :pages-index invalid] (fragment-pointer file-id invalid-id {:kind :page :page-id invalid})))
        index      (extract-main file (fn [_ id]
                                        (cond
                                          (= id missing-id) nil
                                          (= id unread-id) (throw (ex-info "Unsupported" {:code :unsupported-blob-version}))
                                          (= id invalid-id) [:wrong-format])))]
    (t/is (= :read-error (:status index)))
    (t/is (= {:component [(:id library) (thi/id :icon)] :role :use}
             (:head (get-page-shape-evidence index :icon-copy))))
    (t/is (= #{{:path [:pages-index missing] :fragment [file-id missing-id] :code :fragment-not-found}
               {:path [:pages-index unread] :fragment [file-id unread-id] :code :unsupported-blob-version}
               {:path [:pages-index invalid] :fragment [file-id invalid-id] :code :invalid-fragment-payload}}
             (set (:read-errors index))))))

(t/deftest unreadable-root-is-not-an-empty-source
  (let [file  (thf/sample-file :file)
        index (extract-main (assoc file :data nil))]
    (t/is (= :read-error (:status index)))
    (t/is (= [{:path [] :code :invalid-source-payload}] (:read-errors index)))))

(t/deftest interruption-is-not-a-read-error
  (let [file     (thf/sample-file :file :page-label :page)
        page-id  (thi/id :page)
        pointer  (fragment-pointer (:id file) (uuid/next) {:kind :page :page-id page-id})
        file     (assoc-in file [:data :pages-index page-id] pointer)
        load     (fn [_ _] (throw (InterruptedException. "Indexing interrupted")))]
    (t/is (thrown? InterruptedException (extract-main file load)))))

(t/deftest an-empty-readable-source-has-complete-coverage
  (let [index (extract-main (thf/sample-file :file))]
    (t/is (= :complete (:status index)))
    (t/is (empty? (:read-errors index)))))

(t/deftest revision-payloads-are-not-usage-sources
  (let [file-id (uuid/next)
        source  {:file-id file-id :id (uuid/next) :type "revision"}
        index   (usage/extract-source source {:commits []} (constantly nil))]
    (t/is (= :read-error (:status index)))
    (t/is (= [{:path [] :code :unsupported-source-type}] (:read-errors index)))
    (t/is (empty? (:parts index)))))
