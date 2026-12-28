;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.file-data-refs-test
  (:require
   [app.binfile.common :as bfc]
   [app.common.exceptions :as ex]
   [app.common.files.helpers :as cfh]
   [app.common.time :as ct]
   [app.common.uuid :as uuid]
   [app.config :as cf]
   [app.db :as db]
   [app.features.fdata :as fdata]
   [app.features.file-change-media-refs :as media]
   [app.features.file-changes :as fchanges]
   [app.features.file-data-refs :as refs]
   [app.storage :as sto]
   [app.storage.impl :as stimpl]
   [app.tasks.index-file-data-refs :as index]
   [app.util.blob :as blob]
   [app.util.pointer-map :as pmap]
   [app.worker :as wrk]
   [backend-tests.fixtures.blobs :as fixtures]
   [backend-tests.helpers :as th]
   [clojure.test :as t])
  (:import
   java.net.SocketTimeoutException
   java.nio.file.Files
   java.nio.file.Path))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset)

(defn- create-file
  [i & {:keys [keep-base] :as opts}]
  (let [profile (th/create-profile* i)
        file-id (:id (th/create-file* i (assoc (dissoc opts :keep-base)
                                               :profile-id (:id profile)
                                               :project-id (:default-project-id profile))))]
    ;; Most cases specify the complete history of a pre-base file.
    (when-not keep-base
      (th/delete-initial-file-base file-id))
    file-id))

(defn- change-key
  [file-id change-id]
  {:file-id file-id :id change-id})

(defn- create-snapshot
  [file-id params]
  (let [id (uuid/next)]
    (th/insert-history (merge (change-key file-id id)
                              {:kind fchanges/snapshot-kind :label "snapshot"}
                              params)
                       {:type "snapshot" :deleted-at nil})
    id))

(defn- put-snapshot-data
  [file-id change-id backend payload & {:as params}]
  (fdata/upsert! th/*system*
                 (merge (change-key file-id change-id)
                        {:type "snapshot"
                         :backend backend
                         :storage-object-id nil
                         :data payload}
                        params)))

(defn- put-revision-data
  [file-id change-id backend commits]
  (fdata/upsert! th/*system*
                 (assoc (change-key file-id change-id)
                        :type "revision"
                        :backend backend
                        :storage-object-id nil
                        :data (blob/encode {:commits commits}))))

(defn- insert-revision
  [file-id id attrs]
  (th/insert-history (merge (change-key file-id id) {:kind fchanges/revision-kind} attrs)
                     {:type "revision" :deleted-at nil}))

(defn- put-fragment
  [file-id id payload & {:as params}]
  (th/db-insert! :file-data
                 (merge (change-key file-id id)
                        {:type "fragment" :backend "db" :data (blob/encode payload)}
                        params)))

(defn- put-stored-fragment
  [file-id fragment-id payload]
  (let [key       (change-key file-id fragment-id)
        object-id (fdata/upload-file-data th/*system* (assoc key :data (blob/encode payload)))]
    (put-fragment file-id fragment-id nil :backend "storage" :data nil :storage-object-id object-id)
    object-id))

(defn- page-with-media
  [media-id]
  {:objects {(uuid/next) {:metadata {:id media-id}}}})

(defn- put-page-snapshot
  [file-id change-id fragment-ids & {:keys [inline]}]
  (let [pages (into (or inline {})
                    (map (fn [fragment-id]
                           (let [page-id (uuid/next)]
                             [page-id (th/fragment-pointer file-id fragment-id page-id)])))
                    fragment-ids)]
    (put-snapshot-data file-id change-id "db" (blob/encode {:pages-index pages}))))

(defn- get-coverage
  [file-id change-id]
  (th/db-get :file-data-refs {:file-id file-id :file-data-id change-id}))

(defn- get-ids
  [file-id change-id field]
  (some-> (get-coverage file-id change-id)
          (get field)
          db/pgarray->vector))

(defn- get-fragment-ids [file-id change-id]
  (get-ids file-id change-id :fragment-ids))

(defn- get-media-ids [file-id change-id]
  (get-ids file-id change-id :media-ids))

(defn- index-payload
  [file-id change-id]
  (index/index-payload th/*system* file-id change-id))

(defn- run-index
  [file-id change-id]
  (th/run-task! :index-file-data-refs {:file-id file-id :file-data-id change-id}))

(defn- get-missing-ids
  [file-id]
  ;; Compare only legacy work in these assertions. A covered main or
  ;; snapshot can also be admitted for component usage alone.
  (let [candidates (db/tx-run! th/*system*
                               (fn [cfg]
                                 (into [] (comp (filter #(= file-id (:file-id %)))
                                                (map :file-data-id))
                                       (refs/plan-missing-keys cfg))))]
    (into [] (filter #(:index-refs (refs/get-source th/*system* file-id %))) candidates)))

(t/deftest creation-publishes-the-pointers-in-the-normalized-main
  (binding [cf/flags (conj cf/flags :feature-fdata-pointer-map)]
    (let [file-id (create-file 1)
          data    (:data (bfc/get-file th/*system* file-id :migrate? false))
          ids     (fdata/get-used-pointer-ids data)]
      (t/is (seq ids))
      (t/is (= ids (set (get-fragment-ids file-id file-id))))
      (t/is (= [] (get-media-ids file-id file-id)))
      (t/is (nil? (:media-complete (get-coverage file-id file-id))))
      (t/is (empty? (get-missing-ids file-id))))))

(t/deftest a-main-rewrite-at-the-same-revn-replaces-its-coverage-without-opening-fragments
  (binding [cf/flags (disj cf/flags :feature-fdata-pointer-map :feature-fdata-objects-map)]
    (let [file-id  (create-file 1 :create-page false)
          pointer  (uuid/next)
          rewrite  (fn [change]
                     (db/tx-run! th/*system*
                                 (fn [cfg]
                                   (let [file (bfc/get-file cfg file-id :lock-for-update? true :migrate? false)]
                                     (bfc/update-file! cfg (update file :data change))))))]
      (put-fragment file-id pointer {})
      (t/is (= [] (get-fragment-ids file-id file-id)))
      (with-redefs [fdata/load-pointer (fn [& _] (throw (ex-info "unexpected fragment load" {})))]
        (rewrite #(assoc % :components (th/fragment-pointer file-id pointer)))
        (t/is (= [pointer] (get-fragment-ids file-id file-id)))
        (rewrite #(dissoc % :components))
        (t/is (= [] (get-fragment-ids file-id file-id))))
      (t/is (= 0 (:revn (th/db-get :file {:id file-id})))))))

(t/deftest a-write-without-a-computed-main-result-invalidates-coverage
  (let [file-id (create-file 1)
        row     (th/db-get :file-data (change-key file-id file-id))]
    (t/is (= [] (get-media-ids file-id file-id)))
    (fdata/upsert! th/*system* (assoc (change-key file-id file-id)
                                      :type "main" :backend "db" :data (blob/encode {})
                                      :storage-object-id (:storage-object-id row)))
    (t/is (nil? (get-fragment-ids file-id file-id)))
    (t/is (= [file-id] (get-missing-ids file-id)))))

(t/deftest a-stale-main-write-does-not-publish-coverage
  (let [file-id   (create-file 1)
        key       (change-key file-id file-id)
        row       (th/db-get :file-data key)
        stored    (fdata/upsert! th/*system*
                                 (assoc key :type "main" :backend "storage"
                                        :data (blob/encode {})
                                        :storage-object-id (:storage-object-id row))
                                 ::fdata/fragment-ids [])
        pointer   (uuid/next)
        payload   (blob/encode {:components (th/fragment-pointer file-id pointer)})
        attempt   (ex/try!
                   (fdata/upsert! th/*system*
                                  (assoc key :type "main" :backend "db"
                                         :data payload :storage-object-id nil)
                                  ::fdata/fragment-ids [pointer]))]
    (t/is (th/ex-of-code? attempt :stale-file-data-pointer))
    (t/is (= (:storage-object-id stored) (:storage-object-id (th/db-get :file-data key))))
    (t/is (= [] (get-fragment-ids file-id file-id)))))

(t/deftest recreates-main-coverage-from-root-and-direct-page-pointers-only
  (let [file-id  (create-file 1)
        row      (th/db-get :file-data (change-key file-id file-id))
        outer-id (uuid/next)
        page-id  (uuid/next)
        page-ref (uuid/next)
        nested   (uuid/next)
        data     {:unused (th/fragment-pointer file-id outer-id)
                  :pages-index {page-id (th/fragment-pointer file-id page-ref page-id)
                                (uuid/next) {:objects (th/fragment-pointer file-id nested)}}
                  :media {"not-a-media-uuid" {}}}]
    (fdata/upsert! th/*system* (assoc (change-key file-id file-id)
                                      :type "main" :backend "db" :data (blob/encode data)
                                      :storage-object-id (:storage-object-id row)))
    (with-redefs [fdata/load-pointer (fn [& _] (throw (ex-info "unexpected fragment load" {})))]
      (t/is (th/ex-of-code? (ex/try! (index-payload file-id file-id)) :fragment-not-found)))
    (t/is (= #{outer-id page-ref} (set (get-fragment-ids file-id file-id))))
    (t/is (= [] (get-media-ids file-id file-id)))
    (t/is (nil? (:media-complete (get-coverage file-id file-id))))))

(t/deftest reads-media-from-the-persisted-main-without-publishing-media-coverage
  (let [file-id   (create-file 1)
        key       (change-key file-id file-id)
        pointer   (uuid/next)
        page-id   (uuid/next)
        media-id  (uuid/next)
        asset-id  (uuid/next)
        source    (th/db-get :file-data key)
        payload   (blob/encode {:pages-index {page-id (th/fragment-pointer file-id pointer page-id)}
                                :media {asset-id {}}})]
    (put-fragment file-id pointer (page-with-media media-id))
    (fdata/upsert! th/*system*
                   (assoc key :type "main"
                          :backend "storage" :data payload
                          :storage-object-id (:storage-object-id source))
                   ::fdata/fragment-ids [pointer])
    (let [source (th/db-get :file-data key)]
      (t/is (= "storage" (:backend source)))
      (t/is (= #{media-id asset-id} (db/run! th/*system* index/get-main-media-ids source))))
    (t/is (= [pointer] (get-fragment-ids file-id file-id)))
    (t/is (= [] (get-media-ids file-id file-id)))
    (t/is (nil? (:media-complete (get-coverage file-id file-id))))))

(t/deftest main-media-extraction-rejects-a-missing-fragment-in-an-unused-section
  (let [file-id (create-file 1)
        source  (th/db-get :file-data (change-key file-id file-id))
        data    {:unused (th/fragment-pointer file-id (uuid/next))
                 :media {(uuid/next) {}}}]
    (t/is (th/ex-of-code? (ex/try! (index/get-main-media-ids
                                    th/*system* (assoc source :backend "db" :data (blob/encode data))))
                          :fragment-not-found))))

(t/deftest main-media-extraction-rejects-a-missing-implicit-fragment
  (let [file-id (create-file 1)
        source  (th/db-get :file-data (change-key file-id file-id))
        data    {:pages-index {(uuid/next) {:objects (th/fragment-pointer file-id (uuid/next))}}}]
    (t/is (th/ex-of-code? (ex/try! (index/get-main-media-ids
                                    th/*system* (assoc source :backend "db" :data (blob/encode data))))
                          :fragment-not-found))))

(t/deftest main-media-extraction-rejects-an-invalid-root
  (let [file-id (create-file 1)
        source  (th/db-get :file-data (change-key file-id file-id))
        data    {:pages-index []}]
    (t/is (th/ex-of-code? (ex/try! (index/get-main-media-ids
                                    th/*system* (assoc source :backend "db" :data (blob/encode data))))
                          :invalid-main-payload))))

(t/deftest recertifies-a-snapshot-without-replacing-its-fragment-coverage
  (let [file-id   (create-file 1)
        id        (create-snapshot file-id {})
        pointer   (uuid/next)
        media-id  (uuid/next)]
    (put-fragment file-id pointer (page-with-media media-id))
    (put-page-snapshot file-id id [pointer])
    (th/db-exec! ["INSERT INTO file_data_refs (file_id, file_data_id, fragment_ids, media_ids)
                   VALUES (?, ?, ARRAY[?]::uuid[], '{}'::uuid[])" file-id id pointer])
    (t/is (nil? (:media-complete (get-coverage file-id id))))
    (t/is (= [id] (get-missing-ids file-id)))
    (t/is (true? (index-payload file-id id)))
    (t/is (true? (:media-complete (get-coverage file-id id))))
    (t/is (= [pointer] (get-fragment-ids file-id id)))
    (t/is (= [media-id] (get-media-ids file-id id)))
    (t/is (empty? (get-missing-ids file-id)))))

(t/deftest partial-recertification-keeps-previously-observed-media
  (let [file-id   (create-file 1)
        id        (create-snapshot file-id {})
        pointer   (uuid/next)
        known-id  (uuid/next)
        inline-id (uuid/next)]
    (put-page-snapshot file-id id [pointer] :inline {(uuid/next) (page-with-media inline-id)})
    (th/db-exec! ["INSERT INTO file_data_refs (file_id, file_data_id, fragment_ids, media_ids)
                   VALUES (?, ?, ARRAY[?]::uuid[], ARRAY[?]::uuid[])" file-id id pointer known-id])
    (t/is (th/ex-of-code? (ex/try! (index-payload file-id id)) :fragment-not-found))
    (t/is (false? (:media-complete (get-coverage file-id id))))
    (t/is (= [pointer] (get-fragment-ids file-id id)))
    (t/is (= #{known-id inline-id} (set (get-media-ids file-id id))))
    (t/is (empty? (get-missing-ids file-id)))))

(t/deftest replacing-snapshot-bytes-invalidates-coverage-atomically
  (let [file-id   (create-file 1)
        id        (create-snapshot file-id {})
        media-id  (uuid/next)
        payload   (blob/encode {:pages-index {} :media {media-id {}}})
        rewritten (blob/encode {:pages-index {}})]
    (put-snapshot-data file-id id "db" payload)
    (t/is (true? (index-payload file-id id)))
    (db/tx-run! (assoc th/*system* ::db/rollback true)
                (fn [cfg]
                  (fdata/upsert! cfg (assoc (change-key file-id id)
                                            :type "snapshot" :backend "db"
                                            :storage-object-id nil :data rewritten))
                  (t/is (nil? (db/get* cfg :file-data-refs {:file-id file-id :file-data-id id})))))
    (t/is (= [media-id] (get-media-ids file-id id)))
    (put-snapshot-data file-id id "db" rewritten)
    (t/is (nil? (get-media-ids file-id id)))
    (t/is (= [id] (get-missing-ids file-id)))
    (t/is (true? (index-payload file-id id)))
    (t/is (= [] (get-media-ids file-id id)))))

(t/deftest indexes-a-snapshot-without-a-label
  (let [file-id (create-file 1)
        id      (create-snapshot file-id {:label nil})
        pointer (uuid/next)
        payload (blob/encode {:pages-index {} :components (th/fragment-pointer file-id pointer)})]
    (put-fragment file-id pointer {})
    (put-snapshot-data file-id id "db" payload)
    (index-payload file-id id)
    (t/is (= [pointer] (get-fragment-ids file-id id)))))

(t/deftest a-snapshot-with-a-retired-blob-version-stays-uncovered
  (let [file-id (create-file 1)
        id      (create-snapshot file-id {})]
    (put-snapshot-data file-id id "db" (fixtures/retired-blob 3))
    (t/is (th/ex-of-code? (ex/try! (index-payload file-id id)) :unsupported-blob-version))
    (t/is (nil? (get-fragment-ids file-id id)))
    (t/is (= [id] (get-missing-ids file-id)))))

(t/deftest indexes-a-revision-even-with-a-label
  (let [file-id (create-file 1)
        id      (uuid/next)]
    (insert-revision file-id id {:label "not a snapshot"})
    (put-revision-data file-id id "db" [{:redo-changes []}])
    (index-payload file-id id)
    (t/is (= [] (get-fragment-ids file-id id)))
    (t/is (= [] (get-media-ids file-id id)))
    (t/is (true? (:media-complete (get-coverage file-id id))))))

(t/deftest indexes-fragments-and-media-from-a-marked-snapshot
  (let [file-id      (create-file 1)
        expired-at   (ct/in-past "1h")
        change-id    (create-snapshot file-id {:deleted-at expired-at :created-by "user"})
        page-media   (uuid/next)
        inline-media (uuid/next)
        color-media  (uuid/next)
        asset-media  (uuid/next)
        text-media   (uuid/next)
        component-id (uuid/next)
        page-id      (uuid/next)
        page-pointer (uuid/next)
        payload      (blob/encode {:components (th/fragment-pointer file-id component-id)
                                   :pages-index {page-id (th/fragment-pointer file-id page-pointer page-id)
                                                 (uuid/next) {:objects {(uuid/next) {:metadata {:id inline-media}}}}}
                                   :media {asset-media {:media-id (uuid/next)}}
                                   :colors {(uuid/next) {:image {:id color-media}}}}
                                  {:version 4})]
    (put-fragment file-id component-id
                  {(uuid/next) {:deleted true
                                :objects {(uuid/next) {:position-data [{:fills [{:fill-image {:id text-media}}]}]}}}}
                  :deleted-at expired-at)
    (put-fragment file-id page-pointer
                  {:objects {(uuid/next) {:fills [{:fill-image {:id page-media}}
                                                  {:fill-image {:id inline-media}}]}}})
    (put-snapshot-data file-id change-id "db" payload :deleted-at expired-at)

    (t/is (= [change-id] (get-missing-ids file-id)))
    (t/is (true? (index-payload file-id change-id)))
    (t/is (false? (index-payload file-id change-id)))

    (t/is (= #{component-id page-pointer} (set (get-fragment-ids file-id change-id))))
    (t/is (= #{page-media inline-media color-media asset-media text-media}
             (set (get-media-ids file-id change-id))))
    (t/is (= [] (get-missing-ids file-id)))))

(t/deftest consumes-each-explicit-page-before-reading-the-next-without-caching
  (let [file-id       (create-file 1)
        owner-id      (create-file 2)
        change-id     (create-snapshot file-id {})
        components-id (uuid/next)
        component     (th/fragment-pointer owner-id components-id)
        page-media    (into {} (repeatedly 2 #(vector (uuid/next) (uuid/next))))
        inline-media  (uuid/next)
        comp-media    (uuid/next)
        pages         (into {(uuid/next) (page-with-media inline-media)}
                            (map (fn [fragment-id]
                                   (let [page-id (uuid/next)]
                                     [page-id (th/fragment-pointer file-id fragment-id page-id)])))
                            (keys page-media))
        events        (atom [])
        collect-media media/get-snapshot-media-ids
        load-pointer  fdata/load-pointer
        collect       cfh/collect-shape-media-refs]
    (doseq [[fragment-id media-id] page-media]
      (put-fragment file-id fragment-id (assoc-in (page-with-media media-id)
                                                  [:objects (uuid/next) :metadata :id] inline-media)))
    (put-fragment owner-id components-id {(uuid/next) (page-with-media comp-media)})
    (put-snapshot-data file-id change-id "db" (blob/encode {:components component :pages-index pages}))
    (with-redefs [media/get-snapshot-media-ids
                  (fn [root resolve-value]
                    (let [ids      (collect-media root resolve-value)
                          pointers (cons (:components root)
                                         (filter pmap/pointer-map? (vals (:pages-index root))))]
                      (t/is (= (inc (count page-media)) (count pointers)))
                      (t/is (every? pmap/pointer-map? pointers))
                      (t/is (not-any? pmap/loaded? (filter pmap/pointer-map? pointers)))
                      ids))
                  fdata/load-pointer (fn [cfg owner id]
                                       (swap! events conj [:read id])
                                       (load-pointer cfg owner id))
                  cfh/collect-shape-media-refs (fn [shape]
                                                 (swap! events conj [:collect (get-in shape [:metadata :id])])
                                                 (collect shape))]
      (t/is (:indexed (run-index file-id change-id))))
    (let [fragment-ids (conj (set (keys page-media)) components-id)
          reads        (keep (fn [[event id]] (when (= event :read) id)) @events)
          page-events  (filter (fn [[event id]]
                                 (case event
                                   :read (contains? page-media id)
                                   :collect (some #{id} (vals page-media))))
                               @events)]
      (t/is (= fragment-ids (set (get-fragment-ids file-id change-id))))
      (t/is (= (conj (set (vals page-media)) comp-media inline-media)
               (set (get-media-ids file-id change-id))))
      (t/is (= (count fragment-ids) (count reads)))
      (t/is (= fragment-ids (set reads)))
      (t/is (= (set (map (fn [[fragment-id media-id]] [[:read fragment-id] [:collect media-id]]) page-media))
               (set (partition-all 2 page-events)))))))

(t/deftest an-invalid-snapshot-media-id-does-not-publish-partial-coverage
  (let [file-id   (create-file 1)
        change-id (create-snapshot file-id {})
        page-id   (uuid/next)
        pointer   (uuid/next)]
    (put-fragment file-id pointer {:objects {(uuid/next) {:fills [{:fill-image {:id "not-a-uuid"}}]}}})
    (put-snapshot-data file-id change-id "db"
                       (blob/encode {:pages-index {page-id (th/fragment-pointer file-id pointer page-id)}}))
    (t/is (th/ex-of-code? (ex/try! (index-payload file-id change-id)) :invalid-file-change-media-id))
    (t/is (nil? (get-fragment-ids file-id change-id)))
    (t/is (= [change-id] (get-missing-ids file-id)))))

(t/deftest a-nil-fragment-does-not-publish-partial-coverage
  (let [file-id   (create-file 1)
        change-id (create-snapshot file-id {})
        pointer   (uuid/next)]
    (put-fragment file-id pointer nil)
    (put-snapshot-data file-id change-id "db" (blob/encode {:components (th/fragment-pointer file-id pointer)}))
    (t/is (th/ex-of-code? (ex/try! (index-payload file-id change-id)) :invalid-fragment-payload))
    (t/is (nil? (get-fragment-ids file-id change-id)))
    (t/is (= [change-id] (get-missing-ids file-id)))))

(t/deftest a-wrapped-fragment-not-found-does-not-publish-coverage
  (let [file-id   (create-file 1)
        change-id (create-snapshot file-id {})
        pointer   (uuid/next)
        wrapped   (ex-info "fragment read failed" {}
                           (ex-info "fragment not found" {:type :internal :code :fragment-not-found}))]
    (put-page-snapshot file-id change-id [pointer])
    (with-redefs [fdata/load-pointer (fn [& _] (throw wrapped))]
      (t/is (identical? wrapped (ex/try! (index-payload file-id change-id)))))
    (t/is (nil? (get-fragment-ids file-id change-id)))))

(t/deftest indexes-a-snapshot-after-a-fragment-is-purged
  (let [file-id   (create-file 1)
        change-id (create-snapshot file-id {})
        pointer   (uuid/next)]
    (put-fragment file-id pointer {} :deleted-at (ct/in-past "1h"))
    (put-snapshot-data file-id change-id "db" (blob/encode {:components (th/fragment-pointer file-id pointer)}))
    ;; A retained snapshot should prevent fresh GC from removing this
    ;; fragment. Reproduce a dangling pointer from a legacy purge.
    (th/db-force-delete :file-data (change-key file-id pointer))
    (t/is (nil? (th/db-get :file-data (change-key file-id pointer) {::db/remove-deleted false})))
    (t/is (th/ex-of-code? (ex/try! (run-index file-id change-id)) :fragment-not-found))
    (t/is (= [pointer] (get-fragment-ids file-id change-id)))
    (t/is (= [] (get-media-ids file-id change-id)))
    (t/is (false? (:media-complete (get-coverage file-id change-id))))
    (t/is (= [] (get-missing-ids file-id)))
    (t/is (th/ex-of-code? (ex/try! (run-index file-id change-id)) :fragment-not-found))))

(t/deftest collects-media-after-the-first-page-fragment-is-missing
  (let [file-id      (create-file 1)
        change-id    (create-snapshot file-id {})
        page-media   (into {} (repeatedly 2 #(vector (uuid/next) (uuid/next))))
        inline-media (uuid/next)
        missing-id   (atom nil)
        get-row      db/get*]
    (doseq [[fragment-id media-id] page-media]
      (put-fragment file-id fragment-id (page-with-media media-id)))
    (put-page-snapshot file-id change-id (keys page-media) :inline {(uuid/next) (page-with-media inline-media)})
    (with-redefs [db/get* (fn [conn table params & opts]
                            (when (and (= :file-data table)
                                       (= "fragment" (:type params))
                                       (compare-and-set! missing-id nil (:id params)))
                              (th/db-force-delete :file-data (change-key file-id (:id params))))
                            (apply get-row conn table params opts))]
      (t/is (th/ex-of-code? (ex/try! (run-index file-id change-id)) :fragment-not-found)))
    (t/is (contains? page-media @missing-id))
    (t/is (= (set (keys page-media)) (set (get-fragment-ids file-id change-id))))
    (t/is (= (conj (set (vals (dissoc page-media @missing-id))) inline-media)
             (set (get-media-ids file-id change-id))))))

(t/deftest a-timeout-after-reading-a-page-retries-without-coverage
  (let [file-id      (create-file 1)
        change-id    (create-snapshot file-id {})
        fragment-ids [(uuid/next) (uuid/next)]
        events       (atom [])
        get-bytes    sto/get-object-bytes
        collect      cfh/collect-shape-media-refs
        timeout      (SocketTimeoutException. "fixture timeout")]
    (doseq [fragment-id fragment-ids]
      (put-stored-fragment file-id fragment-id (page-with-media (uuid/next))))
    (put-page-snapshot file-id change-id fragment-ids)
    (with-redefs [sto/get-object-bytes (fn [storage object]
                                         (if (= [:read] (swap! events conj :read))
                                           (get-bytes storage object)
                                           (throw timeout)))
                  cfh/collect-shape-media-refs (fn [shape]
                                                 (swap! events conj :collect)
                                                 (collect shape))]
      (let [failure (ex/try! (run-index file-id change-id))]
        (t/is (= {:type ::wrk/retry :code :file-data-index-failed}
                 (select-keys (ex-data failure) [:type :code])))
        (t/is (identical? timeout (ex-cause failure)))))
    (t/is (= [:read :collect :read] (take 3 @events)))
    (t/is (nil? (get-fragment-ids file-id change-id)))
    (t/is (= [change-id] (get-missing-ids file-id)))))

(t/deftest a-recertification-timeout-leaves-the-old-coverage-unchanged
  (let [file-id   (create-file 1)
        change-id (create-snapshot file-id {})
        pointer   (uuid/next)
        media-id  (uuid/next)
        timeout   (SocketTimeoutException. "fixture timeout")]
    (put-stored-fragment file-id pointer (page-with-media media-id))
    (put-page-snapshot file-id change-id [pointer])
    (th/db-exec! ["INSERT INTO file_data_refs (file_id, file_data_id, fragment_ids, media_ids)
                   VALUES (?, ?, ARRAY[?]::uuid[], ARRAY[?]::uuid[])" file-id change-id pointer media-id])
    (with-redefs [sto/get-object-bytes (fn [& _] (throw timeout))]
      (t/is (identical? timeout (ex/try! (index-payload file-id change-id)))))
    (t/is (= [pointer] (get-fragment-ids file-id change-id)))
    (t/is (= [media-id] (get-media-ids file-id change-id)))
    (t/is (nil? (:media-complete (get-coverage file-id change-id))))
    (t/is (= [change-id] (get-missing-ids file-id)))))

(t/deftest an-interruption-reading-a-fragment-propagates-unchanged
  (let [file-id   (create-file 1)
        change-id (create-snapshot file-id {})
        pointer   (uuid/next)
        interrupt (InterruptedException. "fixture interruption")]
    (put-stored-fragment file-id pointer {})
    (put-page-snapshot file-id change-id [pointer])
    (with-redefs [sto/get-object-bytes (fn [_ _] (throw interrupt))]
      (t/is (identical? interrupt (ex/try! (run-index file-id change-id)))))
    (t/is (nil? (get-fragment-ids file-id change-id)))))

(t/deftest invalid-media-stops-the-index-before-the-next-fragment-read
  (let [file-id   (create-file 1)
        change-id (create-snapshot file-id {})
        reads     (atom 0)]
    (put-page-snapshot file-id change-id [(uuid/next) (uuid/next)])
    (with-redefs [fdata/load-pointer (fn [_ _ _]
                                       (if (= 1 (swap! reads inc))
                                         (page-with-media "not-a-uuid")
                                         (throw (SocketTimeoutException. "unexpected second read"))))]
      (t/is (th/ex-of-code? (ex/try! (index-payload file-id change-id)) :invalid-file-change-media-id)))
    (t/is (= 1 @reads))
    (t/is (nil? (get-fragment-ids file-id change-id)))
    (t/is (= [change-id] (get-missing-ids file-id)))))

(t/deftest an-invalid-canonical-snapshot-does-not-use-the-legacy-payload
  (let [file-id   (create-file 1)
        change-id (create-snapshot file-id {:data (blob/encode {})})]
    (put-snapshot-data file-id change-id "db" (blob/encode nil))
    (t/is (th/ex-of-code? (ex/try! (index-payload file-id change-id)) :invalid-snapshot-payload))
    (t/is (nil? (get-media-ids file-id change-id)))))

(t/deftest a-missing-canonical-fragment-does-not-use-the-legacy-payload
  (let [file-id      (create-file 1)
        inline-media (uuid/next)
        legacy-media (uuid/next)
        change-id    (create-snapshot file-id {:data (blob/encode {:media {legacy-media {}}})})
        fragment-id  (uuid/next)]
    (put-snapshot-data file-id change-id "db"
                       (blob/encode {:pages-index {}
                                     :components (th/fragment-pointer file-id fragment-id)
                                     :media {inline-media {}}}))
    (t/is (th/ex-of-code? (ex/try! (run-index file-id change-id)) :fragment-not-found))
    (t/is (= [fragment-id] (get-fragment-ids file-id change-id)))
    (t/is (= [inline-media] (get-media-ids file-id change-id)))))

(t/deftest indexes-legacy-outer-sections-without-adding-new-fragment-ids
  (let [file-id      (create-file 1)
        change-id    (create-snapshot file-id {})
        pages-id     (uuid/next)
        page-id      (uuid/next)
        fragment-id  (uuid/next)
        media-id     (uuid/next)
        colors-id    (uuid/next)
        unused-id    (uuid/next)
        asset-ref    (uuid/next)
        color-ref    (uuid/next)
        page-ref     (uuid/next)
        inline-ref   (uuid/next)
        ignored-ref  (uuid/next)]
    (put-fragment file-id fragment-id (page-with-media page-ref))
    (put-fragment file-id pages-id {page-id (th/fragment-pointer file-id fragment-id page-id)
                                    (uuid/next) (page-with-media inline-ref)})
    (put-fragment file-id media-id {asset-ref {}})
    (put-fragment file-id colors-id {(uuid/next) {:image {:id color-ref}}})
    (put-fragment file-id unused-id {ignored-ref {}})
    (put-snapshot-data file-id change-id "db"
                       (blob/encode {:pages-index (th/fragment-pointer file-id pages-id)
                                     :media (th/fragment-pointer file-id media-id)
                                     :colors (th/fragment-pointer file-id colors-id)
                                     :unused (th/fragment-pointer file-id unused-id)}))
    (t/is (:indexed (run-index file-id change-id)))
    (t/is (= #{pages-id media-id colors-id unused-id} (set (get-fragment-ids file-id change-id))))
    (t/is (= #{asset-ref color-ref page-ref inline-ref} (set (get-media-ids file-id change-id))))))

(t/deftest indexes-the-rest-of-the-snapshot-when-an-unused-outer-fragment-is-missing
  (let [file-id      (create-file 1)
        change-id    (create-snapshot file-id {})
        unused-id    (uuid/next)
        inline-media (uuid/next)]
    (put-snapshot-data file-id change-id "db"
                       (blob/encode {:pages-index {}
                                     :unused (th/fragment-pointer file-id unused-id)
                                     :media {inline-media {}}}))
    (t/is (:indexed (run-index file-id change-id)))
    (t/is (= [unused-id] (get-fragment-ids file-id change-id)))
    (t/is (= [inline-media] (get-media-ids file-id change-id)))))

(t/deftest does-not-index-a-vector-of-page-entries
  (let [file-id   (create-file 1)
        change-id (create-snapshot file-id {})]
    (put-snapshot-data file-id change-id "db"
                       (blob/encode {:pages-index [[(uuid/next) (page-with-media (uuid/next))]]}))
    (t/is (thrown? Exception (index-payload file-id change-id)))
    (t/is (nil? (get-fragment-ids file-id change-id)))
    (t/is (= [change-id] (get-missing-ids file-id)))))

(defn- put-snapshot-with-implicit-objects
  [file-id change-id fragment-id inline-media]
  (let [page-id (uuid/next)]
    (put-snapshot-data file-id change-id "db"
                       (blob/encode {:pages-index {page-id {:objects (th/fragment-pointer file-id fragment-id)}
                                                   (uuid/next) (page-with-media inline-media)}}))))

(t/deftest collects-implicit-fragment-media-without-indexing-the-pointer
  (let [file-id        (create-file 1)
        change-id      (create-snapshot file-id {})
        fragment-id    (uuid/next)
        fragment-media (uuid/next)
        inline-media   (uuid/next)]
    (put-fragment file-id fragment-id (:objects (page-with-media fragment-media)))
    (put-snapshot-with-implicit-objects file-id change-id fragment-id inline-media)
    (t/is (:indexed (run-index file-id change-id)))
    (t/is (= [] (get-fragment-ids file-id change-id)))
    (t/is (= #{fragment-media inline-media} (set (get-media-ids file-id change-id))))))

(t/deftest indexes-inline-media-when-an-implicit-fragment-is-missing
  (let [file-id      (create-file 1)
        change-id    (create-snapshot file-id {})
        inline-media (uuid/next)]
    (put-snapshot-with-implicit-objects file-id change-id (uuid/next) inline-media)
    (t/is (th/ex-of-code? (ex/try! (run-index file-id change-id)) :fragment-not-found))
    (t/is (= [] (get-fragment-ids file-id change-id)))
    (t/is (= [inline-media] (get-media-ids file-id change-id)))
    (t/is (false? (:media-complete (get-coverage file-id change-id))))))

(t/deftest a-media-reference-array-cannot-contain-null
  (let [file-id   (create-file 1)
        change-id (create-snapshot file-id {})]
    (put-snapshot-data file-id change-id "db" (blob/encode {}))
    (t/is (thrown? java.sql.SQLException
                   (th/db-exec! ["INSERT INTO file_data_refs (file_id, file_data_id, fragment_ids, media_ids)
                                  VALUES (?, ?, '{}'::uuid[], '{NULL}'::uuid[])"
                                 file-id change-id])))
    (t/is (nil? (get-fragment-ids file-id change-id)))))

(t/deftest only-file-data-is-indexed-and-an-empty-result-is-covered
  (let [file-id   (create-file 1)
        pointer   (uuid/next)
        legacy-id (create-snapshot file-id {:data (blob/encode {:components (th/fragment-pointer file-id pointer)})})
        empty-id  (create-snapshot file-id {:revn 1})]
    (put-fragment file-id pointer {})
    (put-snapshot-data file-id empty-id "db" (blob/encode {:pages-index {}}))

    (t/is (th/ex-of-code? (ex/try! (index-payload file-id legacy-id)) :invalid-snapshot-payload))
    (t/is (nil? (get-fragment-ids file-id legacy-id)))
    (t/is (nil? (get-fragment-ids file-id empty-id)))
    (t/is (true? (index-payload file-id empty-id)))
    (t/is (= [] (get-fragment-ids file-id empty-id)))
    (t/is (= [] (get-media-ids file-id empty-id)))
    (t/is (true? (:media-complete (get-coverage file-id empty-id))))
    (t/is (= [legacy-id] (get-missing-ids file-id)))))

(t/deftest offload-preserves-the-references-of-the-same-persisted-payload
  (let [file-id   (create-file 1)
        hot-id    (create-snapshot file-id {})
        cold-id   (create-snapshot file-id {:revn 1})
        pointer   (uuid/next)
        media     (uuid/next)
        payload   (blob/encode {:pages-index {} :components (th/fragment-pointer file-id pointer)} {:version 5})]
    (put-fragment file-id pointer {(uuid/next) {:objects {(uuid/next) {:fill-image {:id media}}}}})
    (put-snapshot-data file-id hot-id "db" payload)
    (put-snapshot-data file-id cold-id "db" payload)
    (index-payload file-id hot-id)

    (th/run-task! :offload-file-data {:file-id file-id})
    (t/is (= "storage" (:backend (th/db-get :file-data (change-key file-id cold-id)))))
    (index-payload file-id cold-id)

    (t/is (= [pointer] (get-fragment-ids file-id hot-id)))
    (t/is (= [pointer] (get-fragment-ids file-id cold-id)))
    (t/is (= [media] (get-media-ids file-id hot-id)))
    (t/is (= [media] (get-media-ids file-id cold-id)))))

(t/deftest coverage-and-cascade-use-the-full-payload-key
  (let [file-a   (create-file 1)
        file-b   (create-file 2)
        id       (uuid/next)
        media-a  (uuid/next)
        media-b  (uuid/next)]
    (put-snapshot-data file-a id "db" (blob/encode {:media {media-a {}}}))
    (put-snapshot-data file-b id "db" (blob/encode {:media {media-b {}}}))
    (t/is (true? (index-payload file-a id)))
    (t/is (= [id] (get-missing-ids file-b)))
    (t/is (true? (index-payload file-b id)))
    (t/is (= [media-a] (get-media-ids file-a id)))
    (th/db-force-delete :file-data (change-key file-a id))
    (t/is (nil? (get-media-ids file-a id)))
    (t/is (= [media-b] (get-media-ids file-b id)))))

(t/deftest does-not-count-invalid-snapshot-payloads-as-covered
  (let [file-id (create-file 1)]
    (doseq [[revn label payload] [[0 "encoded nil" (blob/encode nil)]
                                  [1 "encoded vector" (blob/encode [])]
                                  [2 "invalid bytes" (byte-array [1])]]]
      (t/testing label
        (let [id (create-snapshot file-id {:revn revn :label label})]
          (put-snapshot-data file-id id "db" payload)
          (t/is (thrown? Exception (index-payload file-id id)))
          (t/is (nil? (get-fragment-ids file-id id)))
          (t/is (some #{id} (get-missing-ids file-id))))))))

(t/deftest does-not-count-an-unreadable-storage-object-as-covered
  (let [file-id (create-file 1)
        id      (create-snapshot file-id {})
        object  (:storage-object-id (put-snapshot-data file-id id "storage" (blob/encode {})))]
    (sto/del-object! (::sto/storage th/*system*) object)

    (t/is (thrown-with-msg? Exception #"no readable storage object"
                            (index-payload file-id id)))
    (t/is (= [id] (get-missing-ids file-id)))))

(t/deftest a-fragment-row-with-missing-storage-bytes-stays-uncovered
  (let [file-id     (create-file 1)
        change-id   (create-snapshot file-id {})
        fragment-id (uuid/next)
        object-id   (put-stored-fragment file-id fragment-id (page-with-media (uuid/next)))
        storage     (::sto/storage th/*system*)
        object      (sto/get-object storage object-id)]
    (put-page-snapshot file-id change-id [fragment-id])
    (Files/delete ^Path (sto/get-object-path storage object))
    (t/is (= object-id (:storage-object-id (th/db-get :file-data (change-key file-id fragment-id)))))
    (t/is (= object-id (:id (sto/get-object storage object-id))))
    (let [failure (ex/try! (run-index file-id change-id))]
      (t/is (= ::wrk/retry (:type (ex-data failure))))
      (t/is (= ::stimpl/object-bytes-not-found (:code (ex-data failure)))))
    (t/is (nil? (get-fragment-ids file-id change-id)))
    (t/is (= [change-id] (get-missing-ids file-id)))))

(t/deftest a-fragment-row-with-unavailable-storage-metadata-stays-uncovered
  (let [file-id     (create-file 1)
        change-id   (create-snapshot file-id {})
        fragment-id (uuid/next)
        object-id   (put-stored-fragment file-id fragment-id (page-with-media (uuid/next)))]
    (put-page-snapshot file-id change-id [fragment-id])
    (sto/del-object! (::sto/storage th/*system*) object-id)
    (t/is (= object-id (:storage-object-id (th/db-get :file-data (change-key file-id fragment-id)))))
    (let [failure (ex/try! (run-index file-id change-id))]
      (t/is (= ::wrk/retry (:type (ex-data failure))))
      (t/is (= :missing-storage-object (:code (ex-data failure)))))
    (t/is (nil? (get-fragment-ids file-id change-id)))
    (t/is (= [change-id] (get-missing-ids file-id)))))

(t/deftest skips-a-row-purged-after-reading-its-payload
  (let [file-id    (create-file 1)
        expired-at (ct/in-past "1h")
        id         (create-snapshot file-id {:deleted-at expired-at})
        payload    (blob/encode {:components (th/fragment-pointer file-id (uuid/next))})
        get-bytes  sto/get-object-bytes]
    (put-snapshot-data file-id id "storage" payload :deleted-at expired-at)
    ;; Interleave at the storage boundary, with actual bytes and a purge on
    ;; independent connections. The source is gone before publication.
    (with-redefs [sto/get-object-bytes (fn [storage object]
                                         (let [result (get-bytes storage object)]
                                           (th/run-task! :purge-file-snapshot {:file-id file-id :snapshot-id id})
                                           result))]
      (t/is (false? (:indexed (run-index file-id id)))))

    (t/is (nil? (th/db-get :file-data (change-key file-id id) {::db/remove-deleted false})))
    (t/is (nil? (get-fragment-ids file-id id)))
    (t/is (= [] (get-missing-ids file-id)))))

(t/deftest skips-a-snapshot-rewritten-at-the-same-revn-during-a-storage-read
  (let [file-id    (create-file 1)
        id         (create-snapshot file-id {})
        old-media  (uuid/next)
        new-media  (uuid/next)
        old        (put-snapshot-data file-id id "storage" (blob/encode {:pages-index {} :media {old-media {}}}))
        get-bytes  sto/get-object-bytes]
    (th/db-exec! ["INSERT INTO file_data_refs (file_id, file_data_id, fragment_ids, media_ids)
                   VALUES (?, ?, '{}'::uuid[], ARRAY[?]::uuid[])" file-id id old-media])
    (with-redefs [sto/get-object-bytes (fn [storage object]
                                         (let [bytes (get-bytes storage object)]
                                           (put-snapshot-data file-id id "db" (blob/encode {:pages-index {} :media {new-media {}}})
                                                              :storage-object-id (:storage-object-id old))
                                           bytes))]
      (t/is (false? (:indexed (run-index file-id id)))))
    (t/is (nil? (get-media-ids file-id id)))
    (t/is (:indexed (run-index file-id id)))
    (t/is (= [new-media] (get-media-ids file-id id)))
    (t/is (true? (:media-complete (get-coverage file-id id))))))

(t/deftest propagates-a-storage-read-failure-even-if-the-snapshot-is-purged
  (let [file-id    (create-file 1)
        expired-at (ct/in-past "1h")
        id         (create-snapshot file-id {:deleted-at expired-at})
        failure    (ex-info "snapshot payload disappeared" {})]
    (put-snapshot-data file-id id "storage" (blob/encode {}) :deleted-at expired-at)
    (with-redefs [sto/get-object-bytes (fn [_ _]
                                         (th/run-task! :purge-file-snapshot {:file-id file-id :snapshot-id id})
                                         (throw failure))]
      (let [error (ex/try! (index-payload file-id id))]
        (t/is (= ::fdata/read-failed (:type (ex-data error))))
        (t/is (identical? failure (ex-cause error)))))

    (t/is (nil? (get-fragment-ids file-id id)))
    (t/is (empty? (get-missing-ids file-id)))))

(t/deftest purging-revisions-snapshots-and-their-file-removes-derived-rows
  (let [file-id    (create-file 1)
        expired-at (ct/in-past "1h")
        snapshot   (create-snapshot file-id {:deleted-at expired-at})
        revision   (uuid/next)]
    (put-snapshot-data file-id snapshot "db" (blob/encode {:pages-index {}}) :deleted-at expired-at)
    (insert-revision file-id revision {:deleted-at expired-at})
    (put-revision-data file-id revision "db" [{:redo-changes []}])
    (th/db-update! :file-data {:deleted-at expired-at} {:file-id file-id})
    (th/db-update! :file {:deleted-at expired-at} {:id file-id})
    (index-payload file-id snapshot)
    (index-payload file-id revision)
    (t/is (= [] (get-fragment-ids file-id snapshot)))
    (t/is (= [] (get-fragment-ids file-id revision)))

    (t/is (= {:deleted true} (:result (th/run-file-purge file-id))))
    (index-payload file-id snapshot)
    (index-payload file-id revision)

    (t/is (nil? (th/db-get :file {:id file-id} {::db/remove-deleted false})))
    (t/is (empty? (th/db-query :file-data-refs {:file-id file-id})))))

(t/deftest indexes-media-from-the-canonical-redo-in-storage
  (let [file-id   (create-file 1)
        change-id (uuid/next)
        media     (repeatedly 12 uuid/next)
        [image path page deleted fill stroke text position asset color copy author] media
        changes   [{:type :add-obj :obj {:metadata {:id image}}}
                   {:type :mod-obj :operations [{:type :set :attr :fill-image :val {:id path}}
                                                {:type :assign :value {:fills [{:fill-image {:id (str fill)}}]
                                                                       :strokes [{:stroke-image {:id stroke}}]}}
                                                {:type :set :attr :content :val [{:command :close-path}]}
                                                {:type :set :attr :content :val {:children [{:fills [{:fill-image {:id text}}]}]}}]}
                   {:type :add-page :page {:objects {(uuid/next) {:fill-image {:id page}}}}}
                   {:type :add-page :id (uuid/next) :name "Empty page"}
                   {:type :mod-component :objects nil}
                   {:type :mod-component :objects {(uuid/next) {:metadata {:id deleted}}}}
                   {:type :add-media :object {:id asset :media-id author}}]
        derived   [{:type :mod-obj :component-id (uuid/next)
                    :operations [{:type :set :attr :position-data :val [{:fills [{:fill-image {:id position}}]}]}]}
                   {:type :mod-media :object {:id copy :media-id author}}
                   {:type :mod-color :color {:id author :image {:id color}}}
                   {:type :set-plugin-data :value (str author)}]]
    (insert-revision file-id change-id {:changes (byte-array [1])})
    (put-revision-data file-id change-id "storage" [{:redo-changes changes}
                                                    {:redo-changes derived}])
    (t/is (true? (index-payload file-id change-id)))
    (t/is (= [] (get-fragment-ids file-id change-id)))
    (t/is (= (disj (set media) author) (set (get-media-ids file-id change-id))))
    (with-redefs [sto/get-object-bytes (fn [& _] (throw (ex-info "Unexpected storage read" {})))]
      (t/is (false? (index-payload file-id change-id))))))

(t/deftest indexes-valid-media-from-a-partial-assign-operation
  (let [file-id   (create-file 1)
        change-id (uuid/next)
        stroke-id (uuid/next)
        text-id   (uuid/next)
        glyph-id  (uuid/next)
        attrs     {:fills 3
                   :strokes [{:stroke-image {:id "not-a-uuid"}}
                             {:stroke-image {:id (str stroke-id)}}]
                   :content {:children [{:children 3}
                                        {:fills [{:fill-image {:id text-id}}]}]}
                   :position-data [{:fills 3}
                                   {:fills [{:fill-image {:id glyph-id}}]}]}
        change    {:type :mod-obj :operations [{:type :assign :value attrs}]}]
    (insert-revision file-id change-id {})
    (put-revision-data file-id change-id "db" [{:redo-changes [change]}])
    (t/is (true? (index-payload file-id change-id)))
    (t/is (= [] (get-fragment-ids file-id change-id)))
    (t/is (= #{stroke-id text-id glyph-id} (set (get-media-ids file-id change-id))))))

(t/deftest unknown-revision-operation-does-not-publish-partial-coverage
  (let [file-id   (create-file 1)
        change-id (uuid/next)]
    (insert-revision file-id change-id {})
    (put-revision-data file-id change-id "db"
                       [{:redo-changes [{:type :add-obj :obj {:metadata {:id (uuid/next)}}}
                                        {:type :mod-obj :operations [{:type :unknown}]}]}])
    (t/is (th/ex-of-code? (ex/try! (index-payload file-id change-id)) :invalid-revision-media-change))
    (t/is (nil? (get-fragment-ids file-id change-id)))
    (t/is (= [change-id] (get-missing-ids file-id)))))

(t/deftest a-canonical-revision-without-bytes-stays-uncovered
  (let [file-id   (create-file 1)
        change-id (uuid/next)]
    (insert-revision file-id change-id {:changes (blob/encode [])})
    (t/is (th/ex-of-code? (ex/try! (index-payload file-id change-id)) :invalid-revision-payload))
    (t/is (nil? (get-fragment-ids file-id change-id)))
    (t/is (= [change-id] (get-missing-ids file-id)))))

(t/deftest a-metadata-only-base-revision-has-complete-empty-coverage
  (let [file-id (create-file 1 :keep-base true)
        base    (th/db-get :file-change {:file-id file-id :branch-id uuid/zero
                                         :revn 0 :kind fchanges/revision-kind})
        id      (:id base)
        payload (th/db-get :file-data {:file-id file-id :id id})]
    (t/is (uuid? (:base-source-change-id base)))
    (t/is (nil? (:data payload)))
    (t/is (nil? (get-coverage file-id id)))
    (t/is (true? (index-payload file-id id)))
    (t/is (= [] (get-fragment-ids file-id id)))
    (t/is (= [] (get-media-ids file-id id)))
    (t/is (true? (:media-complete (get-coverage file-id id))))
    (t/is (nil? (get-coverage file-id (:base-source-change-id base))))))

(defn- get-partition-bounds
  [table]
  (set (map :bounds (th/db-exec! ["SELECT pg_get_expr(c.relpartbound, c.oid) AS bounds
                                    FROM pg_inherits i
                                    JOIN pg_class c ON c.oid = i.inhrelid
                                   WHERE i.inhparent = ?::regclass"
                                  table]))))

(t/deftest partition-bounds-match-file-data
  (let [bounds (get-partition-bounds "file_data_refs")]
    (t/is (= 16 (count bounds)))
    (t/is (= (get-partition-bounds "file_data") bounds))))
