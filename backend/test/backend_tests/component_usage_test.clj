;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS INC Sucursal en España SL

(ns backend-tests.component-usage-test
  (:require
   [app.binfile.common :as bfc]
   [app.common.exceptions :as ex]
   [app.common.files.helpers :as cfh]
   [app.common.files.migrations :as fmg]
   [app.common.files.swap-slots :as cfss]
   [app.common.test-helpers.components :as thc]
   [app.common.test-helpers.compositions :as tho]
   [app.common.test-helpers.files :as thf]
   [app.common.test-helpers.ids-map :as thi]
   [app.common.test-helpers.shapes :as ths]
   [app.common.time :as ct]
   [app.common.types.file :as ctf]
   [app.common.uuid :as uuid]
   [app.config :as cf]
   [app.db :as db]
   [app.features.component-usage-query :as query]
   [app.features.fdata :as fdata]
   [app.features.file-data-component-usage :as store]
   [app.features.file-snapshots :as fsnap]
   [app.rpc :as-alias rpc]
   [app.tasks.index-file-data-refs :as index]
   [app.util.blob :as blob]
   [backend-tests.helpers :as th]
   [clojure.test :as t]))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset thi/test-fixture)

(defn- link-library
  [profile consumer library]
  (let [out (th/command! {::th/type :link-file-to-library
                          ::rpc/profile-id (:id profile)
                          :file-id (:id consumer)
                          :library-id (:id library)})]
    (t/is (th/success? out))))

(defn- get-main
  [cfg file-id & {:as options}]
  (bfc/get-file cfg file-id (merge {:migrate? false :realize? true} options)))

(defn- save-fixture-files
  [profile files]
  (db/tx-run! th/*system*
              (fn [cfg]
                (doseq [file files]
                  (bfc/insert-file! cfg (assoc file
                                               :project-id (:default-project-id profile)
                                               :migrations fmg/available-migrations))))))

(defn- replace-fixture-main
  [{:keys [id data]}]
  (db/tx-run! th/*system*
              (fn [cfg]
                (let [file (get-main cfg id :lock-for-update? true)]
                  (bfc/update-file! cfg file :data data)))))

(defn- get-page
  [file label]
  (get-in file [:data :pages-index (thi/id label)]))

(defn- get-shape
  [file page-label shape-label]
  (get-in (get-page file page-label) [:objects (thi/id shape-label)]))

(defn- take-snapshot
  [{:keys [id]}]
  (:id (db/tx-run! th/*system*
                   (fn [cfg]
                     (fsnap/create cfg (get-main cfg id :lock-for-update? true))))))

(defn- index-source
  ([file]
   (index-source file (:id file)))
  ([file source-id]
   (index/index-payload th/*system* (:id file) source-id)))

(defn- get-usage
  [file component-label]
  (query/get-component-usage th/*system* (:id file) (thi/id component-label)))

(defn- unlink-library
  [profile consumer library]
  (t/is (th/success? (th/command! {::th/type :unlink-file-from-library
                                   ::rpc/profile-id (:id profile)
                                   :file-id (:id consumer)
                                   :library-id (:id library)}))))

(t/deftest retained-snapshot-can-have-proven-uses-while-the-current-reference-chain-is-incomplete
  (let [profile (th/create-profile* 1)
        a       (-> (thf/sample-file :a :page-label :a-page)
                    (tho/add-simple-component :icon :icon-main :icon-leaf)
                    (tho/add-simple-component :badge :badge-main :badge-leaf)
                    (assoc :is-shared true))
        b       (-> (thf/sample-file :b :page-label :b-page)
                    (tho/add-frame :card-main)
                    (thc/instantiate-component :icon :card-icon
                                               :parent-label :card-main :library a
                                               :children-labels [:card-icon-leaf])
                    (thc/make-component :card :card-main)
                    (assoc :is-shared true))
        c       (-> (thf/sample-file :c :page-label :c-page)
                    (thc/instantiate-component :card :card-copy :library b
                                               :children-labels [:copy-icon :copy-icon-leaf]))]
    (save-fixture-files profile [a b c])
    (link-library profile b a)
    (link-library profile c b)
    (let [snapshot-id (take-snapshot b)
          consumer    (get-main th/*system* (:id c))
          leaf        (get-shape consumer :c-page :copy-icon-leaf)
          page        (get-page consumer :c-page)]
      (t/is (= #{(:id a) (:id b)}
               (set (map :id (bfc/get-file-library-dependencies th/*system* (:id c))))))
      (t/is (not-any? #(contains? leaf %) [:component-id :component-file]))
      (let [libraries {(:id a) a (:id b) b}
            bridge    (ctf/find-content-ref-shape consumer page libraries leaf :with-context? true)]
        (t/is (= (thi/id :card-icon-leaf) (:id bridge)))
        (t/is (= (thi/id :icon-leaf)
                 (:id (ctf/find-content-ref-shape b (:container (meta bridge)) libraries bridge)))))
      (replace-fixture-main (tho/swap-component-in-shape b :card-icon :badge :library a))
      (replace-fixture-main (tho/delete-shape a :icon-leaf))
      (let [live-a (get-main th/*system* (:id a))
            live-b (get-main th/*system* (:id b))
            saved  (fsnap/get-snapshot th/*system* (:id b) snapshot-id)]
        (t/is (nil? (get-shape live-a :a-page :icon-leaf)))
        (t/is (= (thi/id :badge) (:component-id (get-shape live-b :b-page :card-icon))))
        (t/is (= [(:id a) (thi/id :icon)]
                 ((juxt :component-file :component-id) (get-shape saved :b-page :card-icon))))
        (t/is (= (thi/id :icon-leaf) (:shape-ref (get-shape saved :b-page :card-icon-leaf))))
        (t/is (nil? (ctf/find-content-ref-shape consumer page {(:id a) live-a (:id b) live-b} leaf)))
        (index-source a)
        (index-source b)
        (index-source c)
        (index-source b snapshot-id)
        (let [result (get-usage a :icon)]
          (t/is (= :used (:status result)))
          (t/is (some #(and (= snapshot-id (get-in % [:source :id]))
                            (= (thi/id :card-icon) (:shape-id %)))
                      (:uses result))))))))

(t/deftest unlinking-the-last-path-removes-the-dependency-without-rewriting-the-consumer
  (let [profile  (th/create-profile* 1)
        opts     {:profile-id (:id profile) :project-id (:default-project-id profile)}
        library  (th/create-file* 1 (assoc opts :is-shared true))
        bridge   (th/create-file* 2 (assoc opts :is-shared true))
        consumer (th/create-file* 3 opts)
        deps     #(set (map :id (bfc/get-file-library-dependencies th/*system* (:id consumer))))]
    (link-library profile bridge library)
    (link-library profile consumer bridge)
    (th/db-update! :file {:deleted-at (ct/in-future "1h")} {:id (:id bridge)})
    (let [before (:data (get-main th/*system* (:id consumer)))]
      (t/is (= #{(:id library) (:id bridge)} (deps)))
      (th/db-update! :file {:deleted-at nil} {:id (:id bridge)})
      (unlink-library profile bridge library)
      (t/is (= #{(:id bridge)} (deps)))
      (t/is (= before (:data (get-main th/*system* (:id consumer))))))))

(t/deftest a-dependency-path-cannot-return-through-another-team
  (let [profile  (th/create-profile* 1)
        other    (th/create-profile* 2)
        opts     {:profile-id (:id profile) :project-id (:default-project-id profile)}
        library  (th/create-file* 1 (assoc opts :is-shared true))
        foreign  (th/create-file* 2 {:profile-id (:id other)
                                     :project-id (:default-project-id other)
                                     :is-shared true})
        consumer (th/create-file* 3 opts)]
    ;; Reproduce two historical links which the public RPC would not admit.
    (th/db-insert! :file-library-rel {:file-id (:id consumer) :library-file-id (:id foreign)})
    (th/db-insert! :file-library-rel {:file-id (:id foreign) :library-file-id (:id library)})
    (t/is (empty? (bfc/get-file-library-dependencies th/*system* (:id consumer))))))

(defn- library-and-consumer
  []
  (let [profile (th/create-profile* 1)
        library (-> (thf/sample-file :library)
                    (tho/add-simple-component :icon :icon-main :icon-leaf)
                    (assoc :is-shared true))
        file    (-> (thf/sample-file :consumer)
                    (thc/instantiate-component :icon :copy :library library))]
    (save-fixture-files profile [library file])
    (link-library profile file library)
    [profile library file]))

(t/deftest the-own-definition-and-the-own-historical-copy-do-not-count
  (let [profile (th/create-profile* 1)
        library (-> (thf/sample-file :library)
                    (tho/add-simple-component-with-copy :icon :icon-main :icon-leaf :own-copy))]
    (save-fixture-files profile [library])
    (take-snapshot library)
    (replace-fixture-main (tho/delete-shape library :own-copy))
    (t/is (= :unknown (:status (get-usage library :icon))))
    (index-source library)
    (t/is (= {:status :not-used-in-verified-scope :uses [] :unverified-sources []}
             (get-usage library :icon)))))

(t/deftest a-marked-consumer-snapshot-keeps-a-use-until-physical-purge
  (let [[_ library file] (library-and-consumer)
        snapshot (take-snapshot file)]
    (replace-fixture-main (tho/delete-shape file :copy))
    (th/db-update! :file-change {:deleted-at (ct/in-past "1h")}
                   {:file-id (:id file) :id snapshot})
    (index-source library)
    (index-source file)
    (t/is (= :unknown (:status (get-usage library :icon))))
    (index-source file snapshot)
    (let [{:keys [status uses]} (get-usage library :icon)]
      (t/is (= :used status))
      (t/is (= #{snapshot} (into #{} (map #(get-in % [:source :id])) uses))))
    (th/run-task! :purge-file-snapshot {:file-id (:id file) :snapshot-id snapshot})
    (t/is (nil? (th/db-get :file-change {:file-id (:id file) :id snapshot}
                           {::db/remove-deleted false})))
    (t/is (= :not-used-in-verified-scope (:status (get-usage library :icon))))))

(t/deftest an-intermediate-revision-is-not-a-retained-usage-source
  (binding [cf/flags (disj cf/flags :auto-file-snapshot)]
    (let [profile (th/create-profile* 1)
          library (-> (thf/sample-file :library)
                      (tho/add-simple-component :icon :icon-main :icon-leaf)
                      (assoc :is-shared true))
          file    (th/create-file* 1 {:profile-id (:id profile)
                                      :project-id (:default-project-id profile)})
          page-id (first (get-in file [:data :pages]))
          sample  (-> (get-main th/*system* (:id file))
                      (with-meta {:current-page-id page-id})
                      (thc/instantiate-component :icon :copy :library library))
          copy-id (thi/id :copy)
          objects (:objects (thf/current-page sample))
          add     (mapv (fn [{:keys [id frame-id parent-id] :as shape}]
                          {:type :add-obj :id id :page-id page-id :frame-id frame-id
                           :parent-id parent-id :components-v2 true :obj shape})
                        (cfh/get-children-with-self objects copy-id))]
      (save-fixture-files profile [library])
      (link-library profile file library)
      (doseq [{:keys [id]} (th/db-query :file-change {:file-id (:id file) :kind 1})]
        (index-source file id))
      (th/update-file! :profile-id (:id profile) :file-id (:id file) :changes add)
      (index-source library)
      (index-source file)
      (t/is (= :used (:status (get-usage library :icon))))
      (th/update-file! :profile-id (:id profile) :file-id (:id file) :revn 1
                       :changes [{:type :del-obj :page-id page-id :id copy-id}])
      (index-source file)
      (t/is (= #{1 2} (into #{} (comp (map :revn) (filter pos?))
                            (th/db-query :file-change {:file-id (:id file) :kind 2}))))
      (t/is (= :not-used-in-verified-scope (:status (get-usage library :icon)))))))

(t/deftest an-incomplete-link-does-not-prove-use-by-a-matching-component-uuid
  (let [[_ library file] (library-and-consumer)]
    (replace-fixture-main (ths/update-shape file :copy :component-file nil))
    (index-source library)
    (index-source file)
    (t/is (= :not-used-in-verified-scope (:status (get-usage library :icon))))))

(t/deftest an-ambiguous-role-for-a-known-target-does-not-prove-absence
  (let [[_ library file] (library-and-consumer)
        page-id          (thf/current-page-id file)]
    (replace-fixture-main (ths/update-shape file :copy :main-instance true))
    (index-source library)
    (index-source file)
    (let [result (get-usage library :icon)]
      (t/is (= :unknown (:status result)))
      (t/is (empty? (:uses result)))
      (t/is (empty? (:unverified-sources result)))
      (t/is (= [{:source {:file-id (:id file) :id (:id file) :type "main"}
                 :container [:page page-id]
                 :shape-id (thi/id :copy)}]
               (:unverified-references result))))))

(t/deftest reverse-scope-terminates-a-cycle-and-does-not-cross-another-team
  (let [[profile library file] (library-and-consumer)
        other                  (th/create-profile* 2)
        foreign                (th/create-file* 2 {:profile-id (:id other)
                                                   :project-id (:default-project-id other)})
        outside                (th/create-file* 3 {:profile-id (:id profile)
                                                   :project-id (:default-project-id profile)})]
    (th/db-insert! :file-library-rel {:file-id (:id library) :library-file-id (:id file)})
    (th/db-insert! :file-library-rel {:file-id (:id foreign) :library-file-id (:id library)})
    (th/db-insert! :file-library-rel {:file-id (:id outside) :library-file-id (:id foreign)})
    (index-source library)
    (index-source file)
    (let [{:keys [status uses unverified-sources]} (get-usage library :icon)]
      (t/is (= :used status))
      (t/is (= #{(:id file)} (into #{} (map #(get-in % [:source :file-id])) uses)))
      (t/is (empty? unverified-sources)))))

(t/deftest swap-position-does-not-name-the-swapped-content
  (let [profile (th/create-profile* 1)
        library (-> (thf/sample-file :library)
                    (tho/add-nested-component :star :star-main :star-leaf
                                              :card :card-main :card-star)
                    (tho/add-simple-component :heart :heart-main :heart-leaf)
                    (assoc :is-shared true))
        file    (-> (thf/sample-file :consumer)
                    (thc/instantiate-component :card :card-copy :library library
                                               :children-labels [:icon-copy])
                    (tho/swap-component-in-shape :icon-copy :heart :library library))
        copies  (fn [component]
                  (filter #(and (= (:id file) (get-in % [:source :file-id]))
                                (= (thi/id :icon-copy) (:shape-id %)))
                          (:uses (get-usage library component))))]
    (save-fixture-files profile [library file])
    (link-library profile file library)
    (index-source library)
    (index-source file)
    (t/is (= [[:indirect :position]] (mapv (juxt :kind :edge) (copies :star))))
    (t/is (= [[:direct nil]] (mapv (juxt :kind :edge) (copies :heart))))))

(t/deftest a-legacy-swap-position-is-resolved-under-its-immediate-parent
  (let [profile (th/create-profile* 1)
        library (-> (thf/sample-file :library)
                    (tho/add-simple-component :star :star-main :star-leaf)
                    (tho/add-simple-component :heart :heart-main :heart-leaf)
                    (tho/add-frame :card-main)
                    (tho/add-group :card-group :parent-label :card-main)
                    (thc/instantiate-component :star :card-star :parent-label :card-group)
                    (tho/fit-group :card-group)
                    (thc/make-component :card :card-main)
                    (assoc :is-shared true))
        file    (-> (thf/sample-file :consumer)
                    (thc/instantiate-component :card :card-copy :library library
                                               :children-labels [:copy-group :icon-copy])
                    (tho/swap-component-in-shape :icon-copy :heart :library library :as-slot? true))]
    (save-fixture-files profile [library file])
    (link-library profile file library)
    (index-source library)
    (index-source file)
    (t/is (some #(and (= (thi/id :icon-copy) (:shape-id %))
                      (= :indirect (:kind %))
                      (= :position (:edge %)))
                (:uses (get-usage library :star))))))

(t/deftest a-legacy-swap-can-replace-another-legacy-swap-at-the-same-slot
  (let [profile (th/create-profile* 1)
        library (-> (thf/sample-file :library :page-label :library-page)
                    (tho/add-simple-component :star :star-main :star-leaf)
                    (tho/add-simple-component :heart :heart-main :heart-leaf)
                    (tho/add-simple-component :badge :badge-main :badge-leaf)
                    (tho/add-frame :card-main)
                    (thc/instantiate-component :star :card-star :parent-label :card-main)
                    (thc/make-component :card :card-main)
                    (tho/add-frame :page-main)
                    (thc/instantiate-component :card :inner-copy :parent-label :page-main
                                               :children-labels [:inner-star])
                    (thc/make-component :page :page-main)
                    (tho/swap-component-in-shape :inner-star :heart :as-slot? true)
                    (assoc :is-shared true))
        file    (-> (thf/sample-file :consumer :page-label :consumer-page)
                    (thc/instantiate-component :page :outer-copy :library library
                                               :children-labels [:outer-inner :outer-star])
                    (tho/swap-component-in-shape :outer-star :badge :library library :as-slot? true))]
    (t/is (= (thi/id :card-star)
             (cfss/get-swap-slot (get-shape library :library-page :inner-star))
             (cfss/get-swap-slot (get-shape file :consumer-page :outer-star))))
    (save-fixture-files profile [library file])
    (link-library profile file library)
    (index-source library)
    (index-source file)
    (t/is (some #(and (= (thi/id :outer-star) (:shape-id %))
                      (= :indirect (:kind %))
                      (= :position (:edge %)))
                (:uses (get-usage library :heart))))))

(t/deftest a-confirmed-source-failure-is-an-error-even-when-main-proves-a-use
  (let [[_ library file] (library-and-consumer)
        snapshot         (take-snapshot file)]
    (index-source library)
    (index-source file)
    (t/is (= :used (:status (get-usage library :icon))))
    (th/db-update! :file-data {:type "fragment"} {:file-id (:id file) :id snapshot})
    (let [error (ex-data (ex/try! (get-usage library :icon)))]
      (t/is (= :component-usage-source-unreadable (:code error)))
      (t/is (= [{:source {:file-id (:id file) :id snapshot :type "snapshot"}
                 :read-errors [{:path [] :code :unexpected-source-type :actual-type "fragment"}]}]
               (:sources error)))
      (t/is (= #{(:id file)} (into #{} (map #(get-in % [:source :id])) (:uses error)))))))

(th/deftest-before-payload-fk a-retained-legacy-snapshot-without-a-canonical-payload-is-an-error
  (let [[_ library file] (library-and-consumer)
        snapshot         (uuid/next)]
    (th/db-insert! :file-change {:file-id (:id file) :id snapshot :kind 1 :revn 1
                                 :label "Legacy snapshot" :data (blob/encode (:data file))})
    (index-source library)
    (index-source file)
    (let [error (ex-data (ex/try! (get-usage library :icon)))]
      (t/is (= :component-usage-source-unreadable (:code error)))
      (t/is (= [{:source {:file-id (:id file) :id snapshot :type "snapshot"}
                 :read-errors [{:path [] :code :source-not-found}]}]
               (:sources error))))))

(t/deftest key-and-coverage-reads-never-read-payloads
  (let [[_ library file] (library-and-consumer)
        sql-statements (atom [])
        exec           db/exec!
        unexpected     (fn [& _] (throw (AssertionError. "The query opened a payload")))]
    (index-source library)
    (index-source file)
    (with-redefs [fdata/decode-file-data unexpected
                  fdata/resolve-file-data unexpected
                  fdata/load-pointer unexpected
                  db/exec! (fn [cfg [sql :as statement] & [opts]]
                             (swap! sql-statements conj sql)
                             (exec cfg statement opts))]
      (t/is (= :used (:status (get-usage library :icon)))))
    (t/is (= 2 (count @sql-statements)))
    (t/is (not-any? #(re-find #"(?i)\.\s*(data|changes)\b|SELECT\s+\*" %) @sql-statements))))

(defn- await-observation
  [signal]
  (let [value (deref signal 10000 ::timeout)]
    (when (= ::timeout value)
      (throw (ex-info "Timed out waiting for the diagnostic observation" {})))
    value))

(t/deftest scope-and-coverage-see-the-same-observation-during-concurrent-changes
  (let [[profile library file] (library-and-consumer)
        snapshot   (take-snapshot file)
        scope-read (promise)
        unlinked   (promise)
        sources    store/get-sources]
    (th/db-update! :file-change {:deleted-at (ct/in-past "1h")}
                   {:file-id (:id file) :id snapshot})
    (index-source library)
    (index-source file)
    (index-source file snapshot)
    (with-redefs [store/get-sources (fn [cfg scope]
                                      (deliver scope-read true)
                                      (await-observation unlinked)
                                      (sources cfg scope))]
      (let [result (future (get-usage library :icon))]
        (try
          (await-observation scope-read)
          (unlink-library profile file library)
          (replace-fixture-main (tho/delete-shape file :copy))
          (th/run-task! :purge-file-snapshot {:file-id (:id file) :snapshot-id snapshot})
          (finally (deliver unlinked true)))
        (let [{:keys [status uses]} (await-observation result)]
          (t/is (= :used status))
          (t/is (= #{(:id file) snapshot} (into #{} (map #(get-in % [:source :id])) uses))))))
    (t/is (= :not-used-in-verified-scope (:status (get-usage library :icon))))))
