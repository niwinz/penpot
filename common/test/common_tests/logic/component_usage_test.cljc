;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns common-tests.logic.component-usage-test
  (:require
   [app.common.files.changes-builder :as pcb]
   [app.common.files.comp-processors :as cfcp]
   [app.common.files.swap-slots :as cfss]
   [app.common.logic.instances :as cli]
   [app.common.test-helpers.components :as thc]
   [app.common.test-helpers.compositions :as tho]
   [app.common.test-helpers.files :as thf]
   [app.common.test-helpers.ids-map :as thi]
   [app.common.test-helpers.shapes :as ths]
   [app.common.test-helpers.variants :as thv]
   [app.common.types.component :as ctk]
   [app.common.types.container :as ctn]
   [app.common.types.file :as ctf]
   [clojure.test :as t]))

(t/use-fixtures :each thi/test-fixture)

(t/deftest direct-component-identity-includes-the-file
  (let [library       (-> (thf/sample-file :library)
                          (tho/add-simple-component :icon :icon-main :icon-leaf))
        icon          (thc/get-component library :icon)
        remote-file   (-> (thf/sample-file :consumer)
                          (thc/instantiate-component :icon :icon-copy :library library))
        local-file    (ctf/update-file-data remote-file #(ctf/absorb-assets % (:data library)))
        local-icon    (thc/get-component local-file :icon)
        remote-copy   (ths/get-shape remote-file :icon-copy)
        local-copy    (ths/get-shape local-file :icon-copy)
        remote-ref    (ctf/find-ref-shape remote-file (thf/current-page remote-file)
                                          {(:id library) library} remote-copy :with-context? true)
        local-ref     (ctf/find-ref-shape local-file (thf/current-page local-file)
                                          {(:id library) library} local-copy :with-context? true)]
    ;; Absorption preserves both IDs but establishes a new local definition.
    (t/is (= (:id icon) (:id local-icon)))
    (t/is (= (thi/id :icon-main) (:shape-ref remote-copy) (:shape-ref local-copy)
             (:id remote-ref) (:id local-ref)))
    (t/is (= (:id library) (get-in (meta remote-ref) [:file :id])))
    (t/is (= (:id local-file) (get-in (meta local-ref) [:file :id])))
    (t/is (ctf/used-in? (:data remote-file) (:id library) icon :component))
    (t/is (not (ctf/used-in? (:data local-file) (:id library) icon :component)))
    (t/is (ctk/instance-of? local-copy (:id local-file) (:id local-icon)))))

(t/deftest an-incomplete-head-does-not-resolve-as-local
  (let [file (-> (thf/sample-file :file)
                 (tho/add-simple-component-with-copy :icon :icon-main :icon-leaf :icon-copy)
                 ;; Model persisted legacy data without running migrations.
                 (ths/update-shape :icon-copy :component-file nil))
        page (thf/current-page file)
        head (ths/get-shape file :icon-copy)]
    (t/is (= (thi/id :icon) (:component-id head)))
    (t/is (= (thi/id :icon-main) (:shape-ref head)))
    (t/is (not (contains? head :component-file)))
    (t/is (ctk/instance-head? head))
    (t/is (not (ctk/instance-of? head (:id file) (thi/id :icon))))
    (t/is (nil? (ctf/resolve-component head file {})))
    (t/is (nil? (ctf/find-ref-shape file page {} head)))))

(t/deftest a-nested-leaf-refers-through-two-libraries
  (let [icons     (-> (thf/sample-file :icons)
                      (tho/add-simple-component :icon :icon-main :icon-leaf))
        cards     (-> (thf/sample-file :cards)
                      (tho/add-frame :card-main :name "Card")
                      (thc/instantiate-component :icon :card-icon :library icons
                                                 :parent-label :card-main :children-labels [:card-leaf])
                      (thc/make-component :card :card-main))
        file      (-> (thf/sample-file :consumer)
                      (thc/instantiate-component :card :card-copy :library cards
                                                 :children-labels [:icon-copy :icon-copy-leaf]))
        libraries {(:id icons) icons (:id cards) cards}
        page      (thf/current-page file)
        leaf      (ths/get-shape file :icon-copy-leaf)
        card-ref  (ctf/find-ref-shape file page libraries leaf :with-context? true)
        context   (meta card-ref)
        icon-ref  (ctf/find-ref-shape (:file context) (:container context) libraries card-ref
                                      :with-context? true)]
    (t/is (= [(thi/id :card-copy) (thi/id :icon-copy)]
             (mapv :id (ctn/get-parent-heads (:objects page) leaf))))
    (t/is (empty? (select-keys leaf [:component-file :component-id])))
    (t/is (= (thi/id :card-leaf) (:shape-ref leaf) (:id card-ref)))
    (t/is (= (:id cards) (get-in context [:file :id])))
    (t/is (= (thi/id :icon-leaf) (:shape-ref card-ref) (:id icon-ref)))
    (t/is (= (:id icons) (get-in (meta icon-ref) [:file :id])))))

(defn- make-swapped-copy
  [as-slot?]
  (let [library (-> (thf/sample-file :library)
                    (tho/add-nested-component :star :star-main :star-leaf
                                              :card :card-main :card-star)
                    (tho/add-simple-component :heart :heart-main :heart-leaf))
        file    (-> (thf/sample-file :consumer)
                    (thc/instantiate-component :card :card-copy :library library
                                               :children-labels [:icon-copy])
                    (tho/swap-component-in-shape :icon-copy :heart :library library :as-slot? as-slot?))]
    [library file]))

(t/deftest a-modern-swap-separates-position-from-content
  (let [[library file] (make-swapped-copy false)
        page           (thf/current-page file)
        head           (ths/get-shape file :icon-copy)
        libraries      {(:id library) library}
        position       (ctf/find-ref-shape file page libraries head)
        content        (ctf/find-content-ref-shape file page libraries head)]
    (t/is (ctk/swapped? head))
    (t/is (ctk/instance-of? head (:id library) (thi/id :heart)))
    (t/is (= (thi/id :card-star) (:shape-ref head) (:id position)))
    (t/is (ctk/instance-of? position (:id library) (thi/id :star)))
    (t/is (= (thi/id :heart-main) (:id content)))))

(t/deftest a-modern-swap-can-resolve-content-after-losing-its-position
  (let [[library file] (make-swapped-copy false)
        library        (tho/delete-shape library :card-star)
        page           (thf/current-page file)
        head           (ths/get-shape file :icon-copy)
        libraries      {(:id library) library}]
    ;; The saved copy still names the old position, even though the current
    ;; library can only establish the identity of the replacement content.
    (t/is (= (thi/id :card-star) (:shape-ref head)))
    (t/is (nil? (ctf/find-ref-shape file page libraries head)))
    (t/is (= (thi/id :heart-main)
             (:id (ctf/find-content-ref-shape file page libraries head))))))

(t/deftest a-pre-0045-swap-stores-the-position-in-its-slot
  (let [[library file] (make-swapped-copy true)
        page           (thf/current-page file)
        head           (ths/get-shape file :icon-copy)
        libraries      {(:id library) library}
        newer-library  (tho/delete-shape library :card-star)]
    (t/is (not (ctk/swapped? head)))
    (t/is (ctk/instance-of? head (:id library) (thi/id :heart)))
    (t/is (= (thi/id :heart-main) (:shape-ref head)
             (:id (ctf/find-ref-shape file page libraries head))
             (:id (ctf/find-content-ref-shape file page libraries head))))
    (t/is (= (thi/id :card-star)
             (cfss/get-swap-slot head)
             (cfcp/find-ref-id-for-swapped head page libraries)))
    ;; Reading the stored slot does not prove that its shape still exists.
    (t/is (nil? (cfcp/find-ref-id-for-swapped head page {(:id library) newer-library})))))

(t/deftest restoring-a-deleted-definition-preserves-its-nested-reference
  (let [icons          (-> (thf/sample-file :icons)
                           (tho/add-simple-component :icon :icon-main :icon-leaf))
        card-file      (-> (thf/sample-file :cards)
                           (tho/add-frame :card-main :name "Card")
                           (thc/instantiate-component :icon :card-icon :library icons :parent-label :card-main)
                           (thc/make-component :card :card-main))
        card           (thc/get-component card-file :card)
        main           (ths/get-shape card-file :card-main)
        consumer       (-> (thf/sample-file :consumer)
                           (thc/instantiate-component :card :card-copy :library card-file))
        copy           (ths/get-shape consumer :card-copy)
        deleted        (tho/delete-shape card-file :card-main)
        stored-card    (thc/get-component deleted :card :include-deleted? true)
        stored-main    (ctf/get-component-root (:data deleted) stored-card)
        libraries      {(:id deleted) deleted (:id icons) icons}
        consumer-page  (thf/current-page consumer)
        deleted-page   (thf/current-page deleted)
        restore        (cli/generate-restore-component (pcb/empty-changes) (:data deleted) (:id card)
                                                       (:id deleted) deleted-page (:objects deleted-page))
        restored       (thf/apply-changes deleted restore)]
    (t/testing "the page main, stored main and copy match the same identity but have different roles"
      (t/is (ctk/main-instance-of? (:id main) (:id deleted-page) card))
      (t/is (ctf/used-in? (:data card-file) (:id card-file) card :component))
      (t/is (true? (:deleted stored-card)))
      (t/is (nil? (ths/get-shape deleted :card-main)))
      (t/is (= (:id main) (:id stored-main)))
      (t/is (ctk/main-instance? stored-main))
      (t/is (ctf/uses-asset? :component stored-main (:id card-file) card))
      (t/is (not (ctf/used-in? (:data deleted) (:id card-file) card :component)))
      (t/is (not (ctk/main-instance? copy)))
      (t/is (ctf/uses-asset? :component copy (:id card-file) card))
      (t/is (nil? (ctf/find-ref-shape consumer consumer-page libraries copy)))
      (t/is (= (:id stored-main)
               (:id (ctf/find-ref-shape consumer consumer-page libraries copy :include-deleted? true)))))
    (t/testing "a page-only lookup misses the external reference in the stored definition"
      (let [icon                           (thc/get-component icons :icon)
            [[asset [[container shapes]]]] (ctf/find-asset-type-usages (:data deleted) (:data icons) :component)]
        (t/is (not (ctf/used-in? (:data deleted) (:id icons) icon :component)))
        (t/is (= (:id icon) (:id asset)))
        (t/is (ctn/component? container))
        (t/is (= (:id stored-card) (:id container)))
        (t/is (= [(thi/id :card-icon)] (mapv :id shapes)))))
    (t/testing "restore moves the definition and its nested reference back to the page"
      (let [restored-card (thc/get-component restored :card)
            restored-main (ths/get-shape restored :card-main)
            nested        (ths/get-shape restored :card-icon)]
        (t/is (some? restored-card))
        (t/is (not (contains? restored-card :objects)))
        (t/is (= (:id main) (:id restored-main) (:parent-id nested)))
        (t/is (ctk/instance-of? nested (:id icons) (thi/id :icon)))
        (t/is (= (thi/id :icon-main) (:shape-ref nested)))))))

(t/deftest a-variant-copy-uses-one-member-not-the-variant-container
  (let [library   (-> (thf/sample-file :library)
                      (thv/add-variant :set :enabled :enabled-main :disabled :disabled-main))
        enabled   (thc/get-component library :enabled)
        disabled  (thc/get-component library :disabled)
        container (ths/get-shape library :set)
        file      (-> (thf/sample-file :consumer)
                      (thc/instantiate-component :enabled :copy :library library))
        copy      (ths/get-shape file :copy)]
    (t/is (= (:id container) (:variant-id enabled) (:variant-id disabled)))
    (t/is (not (ctk/instance-head? container)))
    (t/is (ctk/instance-of? copy (:id library) (:id enabled)))
    (t/is (= (thi/id :enabled-main) (:shape-ref copy)))
    (t/is (not (ctf/used-in? (:data file) (:id library) disabled :component)))))

(t/deftest component-ids-in-plugin-data-are-not-shape-links
  (let [library (-> (thf/sample-file :library)
                    (tho/add-simple-component :icon :icon-main :icon-leaf))
        file    (-> (thf/sample-file :consumer)
                    (ths/add-sample-shape :rectangle :name (str (thi/id :icon))))
        page    (thf/current-page file)
        payload (str "{\"component-file\":\"" (:id library)
                     "\",\"component-id\":\"" (thi/id :icon)
                     "\",\"shape-ref\":\"" (thi/id :icon-main) "\"}")
        changes (-> (pcb/empty-changes nil (:id page))
                    (pcb/with-file-data (:data file))
                    (pcb/set-plugin-data :shape (thi/id :rectangle) (:id page) :example "payload" payload))
        file    (thf/apply-changes file changes)
        shape   (ths/get-shape file :rectangle)]
    (t/is (= payload (get-in shape [:plugin-data :example "payload"])))
    (t/is (not (ctk/instance-head? shape)))
    (t/is (nil? (:shape-ref shape)))
    (t/is (not (ctf/used-in? (:data file) (:id library) (thc/get-component library :icon) :component)))))
