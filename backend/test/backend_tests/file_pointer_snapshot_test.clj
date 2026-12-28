;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.file-pointer-snapshot-test
  "Snapshots share fragment rows with the live file (fdata/pointer-map),
  so file-gc must keep fragments referenced by any live snapshot."
  (:require
   [app.binfile.common :as bfc]
   [app.common.exceptions :as ex]
   [app.common.features :as cfeat]
   [app.common.files.changes-builder :as pcb]
   [app.common.files.defaults :as cfd]
   [app.common.files.migrations :as fmg]
   [app.common.time :as ct]
   [app.common.types.objects-map :as omap]
   [app.common.types.shape :as cts]
   [app.common.uuid :as uuid]
   [app.config :as cf]
   [app.db :as db]
   [app.features.fdata :as fdata]
   [app.features.file-changes :as fchanges]
   [app.features.file-snapshots :as fsnap]
   [app.rpc :as-alias rpc]
   [app.util.blob :as blob]
   [app.util.pointer-map :as pmap]
   [backend-tests.helpers :as th]
   [clojure.set :as set]
   [clojure.test :as t]))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset)

(def ^:private update-file! th/update-file!)

(defn- fragment-rows
  [file-id]
  (th/db-query :file-data {:file-id file-id :type "fragment"}))

(defn- live-fragment-ids
  [file-id]
  (into #{} (map :id) (filter #(nil? (:deleted-at %)) (fragment-rows file-id))))

(defn- add-rect-change
  [page-id shape-id]
  [{:type :add-obj
    :page-id page-id
    :id shape-id
    :parent-id uuid/zero
    :frame-id uuid/zero
    :components-v2 true
    :obj (cts/setup-shape {:id shape-id
                           :name "rect"
                           :frame-id uuid/zero
                           :parent-id uuid/zero
                           :type :rect})}])

(defn- add-rect-changes
  [page-id n]
  (mapv #(first (add-rect-change page-id %)) (repeatedly n uuid/random)))

(defn- page-pointer-ids
  [file-id & {:as opts}]
  (let [f (apply bfc/get-file th/*system* file-id (mapcat identity opts))]
    (into {} (map (fn [[pid p]] [pid (pmap/get-id p)]))
          (:pages-index (:data f)))))

(defn- fragment-objects
  [file-id fragment-id]
  (some-> (th/db-get :file-data {:file-id file-id
                                 :id fragment-id
                                 :type "fragment"})
          :data blob/decode :objects))

(defn- snapshots-by-revn
  [file-id revn]
  (th/db-exec! ["select id, label, revn from file_change
                  where file_id = ? and branch_id = ? and kind = ? and revn = ?"
                file-id uuid/zero fchanges/snapshot-kind revn]))

(t/deftest file-read-rejects-pointers-without-a-stored-owner
  (let [profile (th/create-profile* 1)
        file (th/create-file* 1 {:profile-id (:id profile)
                                 :project-id (:default-project-id profile)
                                 :is-shared false})
        file-id (:id file)
        current (bfc/get-file th/*system* file-id)
        pointer-ids (fdata/get-used-pointer-ids (:data current))
        legacy (fdata/process-pointers (:data current)
                                       #(pmap/->PointerMap (pmap/get-id %) (dissoc (meta %) :file-id)
                                                           {} false false))]
    (t/is (seq pointer-ids))
    (th/db-exec! ["UPDATE file_data SET data = ? WHERE file_id = ? AND id = ? AND type = 'main'"
                  (blob/encode legacy) file-id file-id])
    (t/is (th/ex-of-code? (ex/try! (bfc/get-file th/*system* file-id :migrate? false))
                          :pointer-without-file-id))))

(defn- caused-by-code?
  [result code]
  ;; Transit can wrap a pointer guard failure while serializing an ObjectsMap.
  (boolean (some #(th/ex-of-code? % code)
                 (take-while ex/exception? (iterate ex-cause result)))))

(defn- check-rejected-fragment-write
  [mutate-data code & {:keys [snapshot-code prepare]}]
  (let [profile (th/create-profile* 1)
        file-id (:id (th/create-file* 1 {:profile-id (:id profile)
                                         :project-id (:default-project-id profile)}))
        rows    (fn []
                  (into #{} (map (juxt :id :type))
                        (th/db-query :file-data {:file-id file-id})))
        read-main (fn []
                    (seq (:data (bfc/get-file th/*system* file-id :migrate? false :decode? false))))
        _         (th/db-update! :file {:revn 1} {:id file-id})
        _         (when prepare
                    (prepare (bfc/get-file th/*system* file-id :migrate? false)))
        before    (rows)
        main      (read-main)]
    (t/testing "writing the main file"
      (t/is (caused-by-code?
             (ex/try!
              (db/tx-run! th/*system*
                          (fn [cfg]
                            (let [file (bfc/get-file cfg file-id :lock-for-update? true :migrate? false)]
                              (bfc/update-file! cfg (mutate-data file))))))
             code))
      (t/is (= main (read-main)))
      (t/is (= before (rows))))
    (t/testing "writing a snapshot"
      (t/is (caused-by-code?
             (ex/try!
              (db/tx-run! th/*system*
                          (fn [cfg]
                            (let [file (bfc/get-file cfg file-id :lock-for-update? true :migrate? false)]
                              (fsnap/create cfg (mutate-data file) {:profile-id (:id profile)})))))
             (or snapshot-code code)))
      (t/is (= main (read-main)))
      (t/is (empty? (snapshots-by-revn file-id 1)))
      (t/is (= before (rows))))))

(t/deftest writers-reject-a-pointer-owned-by-another-file
  (check-rejected-fragment-write
   (fn [file]
     (assoc-in file [:data :components] (th/fragment-pointer (uuid/next) (uuid/next))))
   :foreign-file-fragment))

(t/deftest writers-reject-a-pointer-without-an-owner
  (check-rejected-fragment-write
   #(assoc-in % [:data :components] (with-meta (th/fragment-pointer (:id %) (uuid/next)) {}))
   :pointer-without-file-id))

(t/deftest writers-reject-components-pointer-metadata-with-a-page-id
  (check-rejected-fragment-write
   #(assoc-in % [:data :components]
              (vary-meta (th/fragment-pointer (:id %) (uuid/next)) assoc :page-id (uuid/next)))
   :invalid-pointer-metadata))

(t/deftest writers-reject-a-published-page-pointer-in-components
  (check-rejected-fragment-write
   (fn [file]
     (let [page-id (first (get-in file [:data :pages]))]
       (assoc-in file [:data :components] (get-in file [:data :pages-index page-id]))))
   :fragment-identity-mismatch))

(defn- set-first-page-fragment-metadata
  [{:keys [id data]} metadata]
  (let [page-id (first (:pages data))
        pointer (get-in data [:pages-index page-id])]
    (th/db-update! :file-data {:metadata metadata}
                   {:file-id id :id (pmap/get-id pointer) :type "fragment"})))

(t/deftest writers-reject-a-pointer-at-a-different-page-id-without-row-identity
  (check-rejected-fragment-write
   (fn [file]
     (let [page-id (first (get-in file [:data :pages]))]
       (assoc-in file [:data :pages-index (uuid/next)] (get-in file [:data :pages-index page-id]))))
   :fragment-identity-mismatch
   :prepare #(set-first-page-fragment-metadata % nil)))

(t/deftest writers-reject-pointer-metadata-that-disagrees-with-the-published-row
  (check-rejected-fragment-write
   identity
   :fragment-identity-mismatch
   :prepare #(set-first-page-fragment-metadata % (db/json {:kind :page :page-id (uuid/next)}))))

(t/deftest writers-reject-a-local-pointer-in-an-invalid-position
  (check-rejected-fragment-write
   (fn [file]
     (let [page-id (first (get-in file [:data :pages]))]
       (assoc-in file [:data :colors] (get-in file [:data :pages-index page-id]))))
   :invalid-fragment-position))

(t/deftest writers-reject-a-pointer-nested-outside-the-supported-positions
  (check-rejected-fragment-write
   (fn [file]
     (let [page-id (first (get-in file [:data :pages]))]
       (assoc-in file [:data :options :nested] (get-in file [:data :pages-index page-id]))))
   :invalid-fragment-position))

(t/deftest writers-reject-a-pointer-inside-page-objects
  (check-rejected-fragment-write
   (fn [{:keys [id data] :as file}]
     (let [page-id (first (:pages data))
           page    (fdata/with-pointers th/*system*
                     @(get-in data [:pages-index page-id]))
           pointer (th/fragment-pointer id (uuid/next))]
       (assoc-in file [:data :pages-index page-id]
                 (assoc-in page [:objects uuid/zero :nested] pointer))))
   :invalid-fragment-position))

(t/deftest writers-reject-a-pointer-inside-a-new-fragment-body
  (check-rejected-fragment-write
   (fn [{:keys [id] :as file}]
     (let [nested (th/fragment-pointer id (uuid/next))]
       (binding [pmap/*metadata* {:file-id id :kind :components}]
         (assoc-in file [:data :components] (pmap/wrap {:nested nested})))))
   :invalid-fragment-position
   :snapshot-code :modified-fragment-reference))

(t/deftest writers-reject-a-new-clean-pointer-with-no-fragment-row
  (check-rejected-fragment-write
   #(assoc-in % [:data :components] (th/fragment-pointer (:id %) (uuid/next)))
   :fragment-not-found))

(t/deftest writers-reject-a-clean-pointer-to-a-non-fragment-row
  (check-rejected-fragment-write
   #(assoc-in % [:data :components] (th/fragment-pointer (:id %) (:id %)))
   :fragment-not-found))

(t/deftest writers-reject-a-clean-pointer-to-a-marked-fragment
  (let [profile  (th/create-profile* 1)
        file-id  (:id (th/create-file* 1 {:profile-id (:id profile)
                                          :project-id (:default-project-id profile)}))
        fragment (uuid/next)]
    (th/db-update! :file {:revn 1} {:id file-id})
    (th/db-insert! :file-data {:file-id file-id :id fragment :type "fragment"
                               :backend "db" :data (blob/encode {})
                               :deleted-at (ct/in-future {:days 1})})
    (let [attempt (fn [write]
                    (try
                      (db/tx-run! th/*system*
                                  (fn [cfg]
                                    (let [file (bfc/get-file cfg file-id :lock-for-update? true :migrate? false)]
                                      (write cfg (assoc-in file [:data :components]
                                                           (th/fragment-pointer file-id fragment))))))
                      (catch clojure.lang.ExceptionInfo cause cause)))]
      (t/is (th/ex-of-code? (attempt bfc/update-file!) :fragment-not-found))
      (t/is (th/ex-of-code?
             (attempt #(fsnap/create %1 %2 {:profile-id (:id profile)}))
             :fragment-not-found))
      (t/is (nil? (get-in (bfc/get-file th/*system* file-id :migrate? false) [:data :components])))
      (t/is (empty? (snapshots-by-revn file-id 1))))))

(t/deftest writers-reject-a-new-fragment-without-content
  (check-rejected-fragment-write
   (fn [file]
     (binding [pmap/*metadata* {:file-id (:id file) :kind :components}]
       (assoc-in file [:data :components] (pmap/wrap nil))))
   :invalid-fragment-payload
   :snapshot-code :modified-fragment-reference))

(t/deftest writers-reject-nil-page-content-before-wrapping-objects
  (check-rejected-fragment-write
   (fn [file]
     (let [page-id (first (get-in file [:data :pages]))]
       (binding [pmap/*metadata* {:file-id (:id file) :kind :page :page-id page-id}]
         (assoc-in file [:data :pages-index page-id] (pmap/wrap nil)))))
   :invalid-fragment-payload
   :snapshot-code :modified-fragment-reference))

(t/deftest writer-persists-an-empty-components-map-and-snapshot-reuses-it
  (let [profile (th/create-profile* 1)
        file-id (:id (th/create-file* 1 {:profile-id (:id profile)
                                         :project-id (:default-project-id profile)}))]
    (th/db-update! :file {:revn 1} {:id file-id})
    (db/tx-run! th/*system*
                (fn [cfg]
                  (let [file       (bfc/get-file cfg file-id :lock-for-update? true :migrate? false)
                        components (with-meta {} {:kind :page :page-id (uuid/next)
                                                  :file-id (uuid/next)})]
                    (bfc/update-file! cfg (assoc-in file [:data :components] components)))))
    (db/tx-run! th/*system*
                (fn [cfg]
                  (let [file     (bfc/get-file cfg file-id :lock-for-update? true :migrate? false)
                        pointer  (get-in file [:data :components])
                        snapshot (fsnap/create cfg file {:profile-id (:id profile)})
                        stored   (fsnap/get-snapshot cfg file-id (:id snapshot))]
                    (t/is (pmap/pointer-map? pointer))
                    (t/is (= {:file-id file-id :kind :components}
                             (select-keys (meta pointer) [:file-id :kind :page-id])))
                    (t/is (= {:kind "components"}
                             (-> (th/db-get :file-data {:file-id file-id :id (pmap/get-id pointer)})
                                 :metadata
                                 db/decode-json-pgobject)))
                    (t/is (= (pmap/get-id pointer)
                             (pmap/get-id (get-in stored [:data :components]))))
                    (t/is (= {} (fdata/load-pointer cfg file-id (pmap/get-id pointer)))))))))

(t/deftest snapshot-rejects-modified-content-with-an-already-published-fragment-id
  (let [profile (th/create-profile* 1)
        file-id (:id (th/create-file* 1 {:profile-id (:id profile)
                                         :project-id (:default-project-id profile)}))
        _       (th/db-update! :file {:revn 1} {:id file-id})
        page-id (first (get-in (bfc/get-file th/*system* file-id) [:data :pages]))
        path    [:data :pages-index page-id]
        pointer (db/tx-run! th/*system*
                            (fn [cfg]
                              (fdata/with-pointers cfg
                                (let [file    (bfc/get-file cfg file-id :lock-for-update? true :migrate? false)
                                      pointer (assoc (get-in file path) :name "Published page")]
                                  (bfc/update-file! cfg (assoc-in file path pointer))
                                  pointer))))
        id      (pmap/get-id pointer)
        edit    (assoc pointer :name "Edited only in memory")
        where   {:file-id file-id :id id :type "fragment"}
        bytes   #(vec (:data (th/db-get :file-data where)))
        before  (bytes)
        _       (t/is (= "Published page" (:name (blob/decode (byte-array before)))))
        _       (t/is (pmap/modified? edit))
        _       (t/is (= id (pmap/get-id edit)))
        result  (try
                  (db/tx-run! th/*system*
                              (fn [cfg]
                                (let [file (bfc/get-file cfg file-id :lock-for-update? true :migrate? false)]
                                  (t/is (= id (pmap/get-id (get-in file path))))
                                  (fsnap/create cfg (assoc-in file path edit) {:profile-id (:id profile)}))))
                  (catch clojure.lang.ExceptionInfo cause cause))]
    (t/is (th/ex-of-code? result :modified-fragment-reference))
    (when (map? result)
      ;; If publication succeeds, compare with what the caller submitted.
      (let [snapshot (fsnap/get-snapshot th/*system* file-id (:id result))
            page     (get-in (fdata/realize th/*system* snapshot) path)]
        (t/is (= (:name edit) (:name page)))))
    (t/is (= before (bytes)))
    (t/is (empty? (snapshots-by-revn file-id 1)))
    (t/is (= 1 (count (th/db-query :file-data {:file-id file-id :type "snapshot"}))))

    (t/testing "a fresh reference can reuse the fragment without loading its body"
      (with-redefs [fdata/load-pointer (fn [& _] (throw (ex-info "Unexpected fragment load" {})))]
        (db/tx-run! th/*system*
                    (fn [cfg]
                      (let [file     (bfc/get-file cfg file-id :lock-for-update? true :migrate? false)
                            clean    (get-in file path)
                            snapshot (fsnap/create cfg file {:profile-id (:id profile)})
                            stored   (fsnap/get-snapshot cfg file-id (:id snapshot))]
                        (t/is (not (pmap/modified? clean)))
                        (t/is (not (pmap/loaded? clean)))
                        (t/is (= id (pmap/get-id (get-in stored path)))))))))))

(t/deftest editing-a-legacy-fragment-adds-identity-without-changing-the-new-id
  (let [profile (th/create-profile* 1)
        file-id (:id (th/create-file* 1 {:profile-id (:id profile)
                                         :project-id (:default-project-id profile)}))
        data    (:data (bfc/get-file th/*system* file-id))
        page-id (first (:pages data))
        path    [:data :pages-index page-id]
        old-id  (pmap/get-id (get-in data [:pages-index page-id]))
        edit-id (uuid/next)]
    (th/db-update! :file-data {:metadata nil} {:file-id file-id :id old-id})
    (db/tx-run! th/*system*
                (fn [cfg]
                  (fdata/with-tracked-pointers cfg
                    (let [file    (bfc/get-file cfg file-id :lock-for-update? true)
                          pointer (get-in file path)
                          edited  (with-redefs [uuid/next (constantly edit-id)]
                                    (assoc pointer :name "Renamed"))]
                      (bfc/update-file! cfg (assoc-in file path edited))))))
    (let [current (get-in (bfc/get-file th/*system* file-id) path)]
      (t/is (= edit-id (pmap/get-id current)))
      (t/is (= {:kind :page :page-id page-id :file-id file-id}
               (select-keys (meta current) [:kind :page-id :file-id])))
      (t/is (= {:kind "page" :page-id (str page-id)}
               (-> (th/db-get :file-data {:file-id file-id :id edit-id})
                   :metadata db/decode-json-pgobject)))
      (t/is (nil? (:metadata (th/db-get :file-data {:file-id file-id :id old-id})))))))

(t/deftest writers-reuse-a-valid-pointer-without-backfilling-row-identity
  (let [profile (th/create-profile* 1)
        file-id (:id (th/create-file* 1 {:profile-id (:id profile)
                                         :project-id (:default-project-id profile)}))
        data    (:data (bfc/get-file th/*system* file-id))
        page-id (first (:pages data))
        id      (pmap/get-id (get-in data [:pages-index page-id]))
        where   {:file-id file-id :id id}]
    ;; Row identity and pointer metadata are independent.
    (th/db-update! :file-data {:metadata nil} where)
    (db/tx-run! th/*system*
                (fn [cfg]
                  (let [file (bfc/get-file cfg file-id :lock-for-update? true)]
                    (bfc/update-file! cfg file)
                    (fsnap/create cfg file {:profile-id (:id profile)}))))
    (t/is (nil? (:metadata (th/db-get :file-data where))))
    (t/is (= id (get (page-pointer-ids file-id) page-id)))
    (t/is (= 1 (count (snapshots-by-revn file-id 0))))))

(t/deftest duplicate-file-writes-own-fragments
  (let [profile (th/create-profile* 1)
        source  (th/create-file* 1 {:profile-id (:id profile)
                                    :project-id (:default-project-id profile)})
        out     (th/command! {::th/type :duplicate-file
                              ::rpc/profile-id (:id profile)
                              :file-id (:id source)})
        file-id (get-in out [:result :id])
        data    (:data (bfc/get-file th/*system* file-id :migrate? false))
        pointer (get-in data [:pages-index (first (:pages data))])]
    (t/is (nil? (:error out)))
    (t/is (not= (:id source) file-id))
    (t/is (pmap/pointer-map? pointer))
    (t/is (= {:file-id file-id :kind :page :page-id (first (:pages data))}
             (select-keys (meta pointer) [:file-id :kind :page-id])))
    (t/is (= {:kind "page" :page-id (str (first (:pages data)))}
             (-> (th/db-get :file-data {:file-id file-id :id (pmap/get-id pointer)})
                 :metadata db/decode-json-pgobject)))
    (t/is (= #{(pmap/get-id pointer)} (live-fragment-ids file-id)))
    (t/is (not (contains? (live-fragment-ids (:id source)) (pmap/get-id pointer))))))

(t/deftest snapshot-shares-fragments-without-duplicates
  (let [profile (th/create-profile* 1)
        file    (th/create-file* 1 {:profile-id (:id profile)
                                    :project-id (:default-project-id profile)
                                    :is-shared false})
        file-id (:id file)
        before  (live-fragment-ids file-id)]
    (t/is (pos? (count before)))

    (let [f0       (bfc/get-file th/*system* file-id)
          snapshot (fsnap/create th/*system* f0 {:profile-id (:id profile)})
          after    (live-fragment-ids file-id)]
      ;; No new fragment rows: the snapshot reuses the live ones.
      (t/is (= before after))
      (t/is (some? (:id snapshot)))

      ;; Snapshot pointers are a subset of the live pointers.
      (let [main-ids (fdata/get-used-pointer-ids (:data f0))
            snap     (fsnap/get-snapshot th/*system* file-id (:id snapshot))
            snap-ids (fdata/get-used-pointer-ids (:data snap))]
        (t/is (pos? (count snap-ids)))
        (t/is (every? #(contains? main-ids %) snap-ids))))))

(t/deftest gc-keeps-fragments-referenced-by-live-snapshot
  (let [profile (th/create-profile* 1)
        file    (th/create-file* 1 {:profile-id (:id profile)
                                    :project-id (:default-project-id profile)
                                    :is-shared false})
        file-id (:id file)
        f0      (bfc/get-file th/*system* file-id)
        page-id (first (:pages (:data f0)))
        snap    (fsnap/create th/*system* f0 {:profile-id (:id profile)})
        old-ids (fdata/get-used-pointer-ids (:data f0))]

    ;; Modify the page: its fragment id changes, the old row is now only
    ;; referenced by the snapshot.
    (update-file! :profile-id (:id profile)
                  :file-id file-id
                  :revn 0
                  :changes (add-rect-change page-id (uuid/random)))

    (let [f1      (bfc/get-file th/*system* file-id)
          new-ids (fdata/get-used-pointer-ids (:data f1))
          orphan  (first (remove #(contains? new-ids %) old-ids))]
      (t/is (some? orphan))

      (t/is (true? (th/run-legacy-file-gc {:file-id file-id})))

      ;; The old fragment is still alive because the snapshot needs it.
      (let [rows (fragment-rows file-id)
            row  (first (filter #(= orphan (:id %)) rows))]
        (t/is (some? row))
        (t/is (nil? (:deleted-at row))))

      ;; The snapshot still restores the pre-change content.
      (let [snap-data (:data (fsnap/get-snapshot th/*system* file-id (:id snap)))
            snap-ids  (fdata/get-used-pointer-ids snap-data)]
        (t/is (contains? snap-ids orphan))))))

(t/deftest snapshot-release-frees-fragments
  ;; The replaced fragment stays alive while the revision 1 snapshot exists.
  ;; Once history GC removes that snapshot, the legacy marker can mark the
  ;; fragment. The initial base remains intact throughout.
  (let [profile (th/create-profile* 1)
        file    (th/create-file* 1 {:profile-id (:id profile)
                                    :project-id (:default-project-id profile)
                                    :is-shared false})
        file-id (:id file)
        f0      (bfc/get-file th/*system* file-id)
        page-id (first (:pages (:data f0)))]

    (update-file! :profile-id (:id profile)
                  :file-id file-id
                  :revn 0
                  :changes (add-rect-change page-id (uuid/random)))

    (let [f1   (bfc/get-file th/*system* file-id)
          snap (fsnap/create th/*system* f1 {:profile-id (:id profile)})]
      (t/is (uuid? (:id snap)))

      (update-file! :profile-id (:id profile)
                    :file-id file-id
                    :revn 1
                    :changes (add-rect-change page-id (uuid/random)))

      (let [f2      (bfc/get-file th/*system* file-id)
            new-ids (fdata/get-used-pointer-ids (:data f2))
            old-ids (fdata/get-used-pointer-ids (:data f1))
            orphan  (first (remove #(contains? new-ids %) old-ids))]
        (t/is (some? orphan))

        (th/db-update! :file-change {:label nil} {:file-id file-id :kind fchanges/snapshot-kind})
        (t/is (true? (th/run-legacy-file-gc {:file-id file-id})))
        (t/is (nil? (:deleted-at (first (filter #(= orphan (:id %))
                                                (fragment-rows file-id))))))

        (let [key      {:file-id file-id :id (:id snap)}
              opts     {::db/remove-deleted false}
              base     (th/db-get :file-change {:file-id file-id :kind 2 :revn 0})
              base-key {:file-id file-id :id (:base-source-change-id base)}]
          (t/is (= 1 (:revn (th/db-get :file-change key opts))))
          (t/is (true? (fsnap/delete th/*system* (assoc key :deleted-at (ct/in-past "1h")))))
          (th/run-task! :purge-file-snapshot {:file-id file-id :snapshot-id (:id snap)})
          (t/is (nil? (th/db-get :file-change key opts)))
          (t/is (nil? (th/db-get :file-data key opts)))
          (t/is (some? (th/db-get :file-change base-key opts)))
          (t/is (some? (th/db-get :file-data base-key opts))))

        (t/is (true? (th/run-legacy-file-gc {:file-id file-id})))
        (let [row (first (filter #(= orphan (:id %)) (fragment-rows file-id)))]
          (t/is (some? row))
          (t/is (some? (:deleted-at row))))))))

(t/deftest file-gc-is-idempotent-on-unchanged-file
  ;; A file-gc pass over an unchanged file must not create fragment
  ;; rows nor mark any: unchanged pages keep their ids.
  (let [profile (th/create-profile* 1)
        file    (th/create-file* 1 {:profile-id (:id profile)
                                    :project-id (:default-project-id profile)
                                    :is-shared false})
        file-id (:id file)
        before  (live-fragment-ids file-id)]
    (t/is (pos? (count before)))
    (t/is (true? (th/run-legacy-file-gc {:file-id file-id})))
    (let [after-first (live-fragment-ids file-id)]
      (t/is (= before after-first))
      (t/is (true? (th/run-legacy-file-gc {:file-id file-id})))
      (t/is (= after-first (live-fragment-ids file-id)))
      (t/is (every? #(nil? (:deleted-at %)) (fragment-rows file-id))))))

(t/deftest gc-marks-fragments-without-live-reference
  (let [profile (th/create-profile* 1)
        file    (th/create-file* 1 {:profile-id (:id profile)
                                    :project-id (:default-project-id profile)
                                    :is-shared false})
        file-id (:id file)
        f0      (bfc/get-file th/*system* file-id)
        page-id (first (:pages (:data f0)))
        old-ids (fdata/get-used-pointer-ids (:data f0))]

    (update-file! :profile-id (:id profile)
                  :file-id file-id
                  :revn 0
                  :changes (add-rect-change page-id (uuid/random)))

    (let [f1      (bfc/get-file th/*system* file-id)
          new-ids (fdata/get-used-pointer-ids (:data f1))
          orphan  (first (remove #(contains? new-ids %) old-ids))]
      (t/is (some? orphan))
      ;; The update above may have left an automatic snapshot sharing the
      ;; replaced fragment; drop snapshot rows first so the fragment is
      ;; really unreferenced (same cleanup the rpc-file-test fragment
      ;; test performs before asserting GC marking).
      (th/delete-file-snapshots file-id)
      (t/is (true? (th/run-legacy-file-gc {:file-id file-id})))
      (let [row (first (filter #(= orphan (:id %)) (fragment-rows file-id)))]
        (t/is (some? row))
        (t/is (some? (:deleted-at row)))))))

(t/deftest pointer-context-contract
  ;; The invariant the whole backend relies on: a pointer can only be
  ;; derefed while a loader is bound; `with-pointers` binds it, and the
  ;; loader takes the file from the pointer's own metadata.
  (let [file-id (uuid/next)
        pointer (th/fragment-pointer file-id (uuid/next))]
    (t/is (thrown? UnsupportedOperationException (deref pointer)))
    (fdata/with-pointers th/*system*
      (try
        (deref pointer)
        (t/is false "expected a fragment-not-found error")
        (catch clojure.lang.ExceptionInfo cause
          (t/is (= :fragment-not-found (:code (ex-data cause)))))))
    (t/testing "a pointer without :file-id fails before asking the loader"
      (let [pointer (with-meta pointer {})]
        (fdata/with-pointers th/*system*
          (try
            (deref pointer)
            (t/is false "expected a pointer-without-file-id error")
            (catch clojure.lang.ExceptionInfo cause
              (t/is (= :pointer-without-file-id (:code (ex-data cause)))))))))))

(t/deftest restore-returns-snapshot-content
  ;; Snapshot, modify the page so the old fragment is snapshot-only,
  ;; restore, and compare fully resolved content with the snapshot.
  (let [profile (th/create-profile* 1)
        file    (th/create-file* 1 {:profile-id (:id profile)
                                    :project-id (:default-project-id profile)
                                    :is-shared false})
        file-id (:id file)
        f0      (bfc/get-file th/*system* file-id)
        snap    (fsnap/create th/*system* f0 {:profile-id (:id profile)})]

    (update-file! :profile-id (:id profile)
                  :file-id file-id
                  :revn 0
                  :changes (add-rect-change
                            (first (:pages (:data f0)))
                            (uuid/random)))

    (db/tx-run! th/*system*
                (fn [cfg] (fsnap/restore cfg file-id (:id snap))))

    (let [snap-data (:data (fsnap/get-snapshot th/*system* file-id (:id snap)))
          snap-content (:data (fdata/realize th/*system*
                                             {:id file-id :data snap-data}))
          live-content (:data (bfc/get-file th/*system* file-id
                                            :realize? true))]
      (t/is (= snap-content live-content)))))

(t/deftest restore-materializes-pointers-when-feature-disabled
  (let [profile (th/create-profile* 1)
        file (th/create-file* 1 {:profile-id (:id profile)
                                 :project-id (:default-project-id profile)})
        file-id (:id file)
        original (bfc/get-file th/*system* file-id)
        snapshot (fsnap/create th/*system* original {:profile-id (:id profile)})
        expected (:data (fdata/realize-pointers th/*system* original))]
    (t/is (seq (fdata/get-used-pointer-ids (:data original))))
    (th/db-exec! ["UPDATE team SET features = array_remove(array_remove(features, 'fdata/pointer-map'), 'storage/pointer-map') WHERE id = (SELECT p.team_id FROM project p JOIN file f ON f.project_id = p.id WHERE f.id = ?)" file-id])
    (binding [cf/flags (disj cf/flags :feature-fdata-pointer-map)]
      (with-redefs [cfeat/get-enabled-features (constantly #{})]
        (db/tx-run! th/*system* #(fsnap/restore % file-id (:id snapshot)))))
    (let [restored (bfc/get-file th/*system* file-id :migrate? false)]
      (t/is (empty? (fdata/get-used-pointer-ids (:data restored))))
      (t/is (not (contains? (:features restored) "fdata/pointer-map")))
      (t/is (= expected (:data restored))))
    (t/is (seq (fdata/get-used-pointer-ids
                (:data (fsnap/get-snapshot th/*system* file-id (:id snapshot))))))))

(t/deftest restore-keeps-pointers-when-feature-enabled
  (let [profile (th/create-profile* 1)
        file (th/create-file* 1 {:profile-id (:id profile)
                                 :project-id (:default-project-id profile)})
        file-id (:id file)
        original (bfc/get-file th/*system* file-id)
        snapshot (fsnap/create th/*system* original {:profile-id (:id profile)})
        pointer-ids (fdata/get-used-pointer-ids (:data original))]
    (t/is (seq pointer-ids))
    (binding [cf/flags (conj cf/flags :feature-fdata-pointer-map)]
      (with-redefs [cfeat/get-enabled-features (constantly #{"fdata/pointer-map"})]
        (db/tx-run! th/*system* #(fsnap/restore % file-id (:id snapshot)))))
    (let [restored (bfc/get-file th/*system* file-id :migrate? false)]
      (t/is (= pointer-ids (fdata/get-used-pointer-ids (:data restored))))
      (t/is (contains? (:features restored) "fdata/pointer-map")))))

(t/deftest restore-keeps-pointers-when-team-feature-enabled
  (let [profile (th/create-profile* 1)
        file (th/create-file* 1 {:profile-id (:id profile)
                                 :project-id (:default-project-id profile)})
        file-id (:id file)
        original (bfc/get-file th/*system* file-id)
        snapshot (fsnap/create th/*system* original {:profile-id (:id profile)})
        pointer-ids (fdata/get-used-pointer-ids (:data original))]
    (t/is (seq pointer-ids))
    (th/db-exec! ["UPDATE team SET features = array_append(array_remove(features, 'fdata/pointer-map'), 'fdata/pointer-map') WHERE id = (SELECT p.team_id FROM project p JOIN file f ON f.project_id = p.id WHERE f.id = ?)" file-id])
    (binding [cf/flags (disj cf/flags :feature-fdata-pointer-map)]
      (with-redefs [cfeat/get-enabled-features (constantly #{})]
        (db/tx-run! th/*system* #(fsnap/restore % file-id (:id snapshot)))))
    (t/is (= pointer-ids
             (fdata/get-used-pointer-ids (:data (bfc/get-file th/*system* file-id :migrate? false)))))))

(t/deftest restore-with-missing-fragment-rolls-back
  (let [profile (th/create-profile* 1)
        file (th/create-file* 1 {:profile-id (:id profile)
                                 :project-id (:default-project-id profile)})
        file-id (:id file)
        original (bfc/get-file th/*system* file-id)
        snapshot (fsnap/create th/*system* original {:profile-id (:id profile)})
        fragment-id (first (fdata/get-used-pointer-ids (:data original)))]
    (t/is (some? fragment-id))
    (th/db-exec! ["UPDATE team SET features = array_remove(array_remove(features, 'fdata/pointer-map'), 'storage/pointer-map') WHERE id = (SELECT p.team_id FROM project p JOIN file f ON f.project_id = p.id WHERE f.id = ?)" file-id])
    (th/db-delete! :file-data {:file-id file-id :id fragment-id :type "fragment"})
    (binding [cf/flags (disj cf/flags :feature-fdata-pointer-map)]
      (with-redefs [cfeat/get-enabled-features (constantly #{})]
        (t/is (thrown? clojure.lang.ExceptionInfo
                       (db/tx-run! th/*system* #(fsnap/restore % file-id (:id snapshot)))))))
    (let [current (bfc/get-file th/*system* file-id :migrate? false)]
      (t/is (= (:revn original) (:revn current)))
      (t/is (= (fdata/get-used-pointer-ids (:data original))
               (fdata/get-used-pointer-ids (:data current)))))))

(def ^:private stroke-token-migration
  "0031-migrate-stroke-width-token-attr")

(defn- create-user-snapshot
  [profile-id file-id]
  (let [out (th/command! {::th/type :create-file-snapshot
                          ::rpc/profile-id profile-id
                          :file-id file-id
                          :label "Before restore"})]
    (t/is (nil? (:error out)))
    (get-in out [:result :id])))

(defn- prepare-stroke-token-migration
  [profile-id file-id]
  (let [page-id  (first (get-in (bfc/get-file th/*system* file-id) [:data :pages]))
        shape-id (uuid/next)
        change   (-> (first (add-rect-change page-id shape-id))
                     (update :obj assoc :applied-tokens {:stroke-width "token"}))]
    (update-file! :profile-id profile-id :file-id file-id :changes [change])
    (th/db-delete! :file-migration {:file-id file-id :name stroke-token-migration})
    (let [file (bfc/get-file th/*system* file-id :migrate? false :realize? true)]
      (t/is (fmg/need-migration? file))
      (t/is (= {:stroke-width "token"}
               (get-in file [:data :pages-index page-id :objects shape-id :applied-tokens])))
      {:page-id page-id :shape-id shape-id :revn (:revn file)})))

(defn- get-snapshot-stroke-tokens
  [file-id snapshot-id page-id shape-id]
  (let [snapshot (fsnap/get-snapshot th/*system* file-id snapshot-id)]
    (t/is (contains? (:migrations snapshot) stroke-token-migration))
    (get-in (fdata/realize th/*system* snapshot)
            [:data :pages-index page-id :objects shape-id :applied-tokens])))

(t/deftest user-snapshot-keeps-content-from-a-migration-that-rewrites-a-page
  (let [profile (th/create-profile* 1)
        file-id (:id (th/create-file* 1 {:profile-id (:id profile)
                                         :project-id (:default-project-id profile)}))
        {:keys [page-id shape-id]} (prepare-stroke-token-migration (:id profile) file-id)
        old-id  (get (page-pointer-ids file-id :migrate? false) page-id)
        snap-id (create-user-snapshot (:id profile) file-id)
        new-id  (get (page-pointer-ids file-id :migrate? false) page-id)
        tokens  (get-snapshot-stroke-tokens file-id snap-id page-id shape-id)]
    (t/is (uuid? new-id))
    (t/is (not= old-id new-id))
    (t/is (= tokens (get-in (fragment-objects file-id new-id) [shape-id :applied-tokens])))
    (t/is (= "token" (:stroke-width-top tokens)))
    (t/is (not (contains? tokens :stroke-width)))))

(t/deftest restore-does-not-back-up-the-head-even-with-pending-migrations
  (let [profile (th/create-profile* 1)
        file-id (:id (th/create-file* 1 {:profile-id (:id profile)
                                         :project-id (:default-project-id profile)}))
        target  (create-user-snapshot (:id profile) file-id)
        {:keys [page-id shape-id revn]} (prepare-stroke-token-migration (:id profile) file-id)
        out     (th/command! {::th/type :restore-file-snapshot
                              ::rpc/profile-id (:id profile)
                              :file-id file-id
                              :id target})
        live    (bfc/get-file th/*system* file-id :migrate? false :realize? true)]
    (t/is (nil? (:error out)))
    (t/is (empty? (snapshots-by-revn file-id revn)))
    (t/is (nil? (get-in live [:data :pages-index page-id :objects shape-id])))))

(t/deftest migrating-save-keeps-snapshot-on-pre-save-content
  ;; A save that triggers a file migration must attach the automatic
  ;; snapshot before migrating. Otherwise the migration gives the page
  ;; pointer a fresh id and `modified?`, the save's change `assoc`s on
  ;; that same pointer (which then keeps its id) and the snapshot ends
  ;; up naming the fragment the save writes with the post-save content.
  (let [profile (th/create-profile* 1)
        file    (th/create-file* 1 {:profile-id (:id profile)
                                    :project-id (:default-project-id profile)
                                    :is-shared false})
        file-id (:id file)
        page-a  (uuid/random)
        page-b  (uuid/random)
        shape-1 (uuid/random)
        shape-2 (uuid/random)]

    (update-file! :profile-id (:id profile)
                  :file-id file-id
                  :revn 0
                  :changes [{:type :add-page :name "a" :id page-a}
                            {:type :add-page :name "b" :id page-b}])

    (update-file! :profile-id (:id profile)
                  :file-id file-id
                  :revn 1
                  :changes (add-rect-change page-a shape-1))

    ;; Force a pending migration on the next save: drop one applied
    ;; migration row so `need-migration?` is true again.
    (th/db-delete! :file-migration {:file-id file-id
                                    :name "0031-migrate-stroke-width-token-attr"})

    (update-file! :profile-id (:id profile)
                  :file-id file-id
                  :revn 2
                  :changes (add-rect-change page-a shape-2))

    (let [snapshot  (first (snapshots-by-revn file-id 2))
          snap-data (:data (fsnap/get-snapshot th/*system* file-id (:id snapshot)))
          snap-id   (pmap/get-id (get-in snap-data [:pages-index page-a]))
          main-id   (pmap/get-id (get-in (:data (bfc/get-file th/*system* file-id))
                                         [:pages-index page-a]))
          snap-objs (:objects (blob/decode
                               (:data (th/db-get :file-data {:file-id file-id
                                                             :id snap-id
                                                             :type "fragment"}))))]

      (t/is (uuid? (:id snapshot)))
      ;; The snapshot must not share the fragment the save rewrites.
      (t/is (not= snap-id main-id))
      (t/is (contains? snap-objs shape-1))
      (t/is (not (contains? snap-objs shape-2)))

      ;; Restoring it gives the pre-save page on a fully migrated file.
      (let [out      (th/command! {::th/type :restore-file-snapshot
                                   ::rpc/profile-id (:id profile)
                                   :file-id file-id
                                   :id (:id snapshot)})
            restored (bfc/get-file th/*system* file-id :realize? true)
            objects  (get-in restored [:data :pages-index page-a :objects])]
        (t/is (nil? (:error out)))
        (t/is (contains? objects shape-1))
        (t/is (not (contains? objects shape-2)))
        (t/is (not (fmg/need-migration? restored)))))))

(t/deftest offload-keeps-fragment-semantics
  ;; Live file_data rows (main, snapshot, fragments and revisions) move
  ;; to storage without changing ids, and reads keep working.
  (let [profile (th/create-profile* 1)
        file    (th/create-file* 1 {:profile-id (:id profile)
                                    :project-id (:default-project-id profile)
                                    :is-shared false})
        file-id (:id file)
        f0      (bfc/get-file th/*system* file-id)
        snap    (fsnap/create th/*system* f0 {:profile-id (:id profile)})
        _       (update-file! :profile-id (:id profile)
                              :file-id file-id
                              :revn 0
                              :changes (add-rect-change
                                        (first (:pages (:data f0)))
                                        (uuid/random)))
        before  (into {} (map (juxt :id identity))
                      (th/db-query :file-data {:file-id file-id}))
        ;; Snapshot expiration lives on file_change, not on new payloads.
        live-before (into {} (filter (comp :data val)) before)
        main-before (fdata/get-used-pointer-ids
                     (:data (bfc/get-file th/*system* file-id)))]
    (t/is (pos? (count before)))
    (t/is (every? #(= "db" (:backend %)) (vals before)))

    (let [result (th/run-task! :offload-file-data {:file-id file-id})]
      (t/is (zero? (:skipped result)))
      (t/is (= (count live-before) (:offloaded result))))

    (let [after (into {} (map (juxt :id identity))
                      (th/db-query :file-data {:file-id file-id}))
          live-after (select-keys after (keys live-before))]
      (t/is (= (set (keys live-before)) (set (keys live-after))))
      (t/is (every? #(= "storage" (:backend %)) (vals live-after)))
      ;; Same pointers after the move, and the shared snapshot loads.
      (t/is (= main-before
               (fdata/get-used-pointer-ids
                (:data (bfc/get-file th/*system* file-id)))))
      (t/is (some? (:data (db/tx-run! th/*system* fsnap/get-snapshot file-id (:id snap))))))))

(t/deftest gc-reattaches-unchanged-pages-and-marks-orphan
  ;; No-churn boundary when content changes: modify exactly one page of
  ;; a two-page file and run file-gc. Unmodified pages must keep their
  ;; fragment ids (reattach), the replaced fragment must be marked, a
  ;; marked fragment must remain present, and the live file must still
  ;; resolve fully.
  (let [profile (th/create-profile* 1)
        file    (th/create-file* 1 {:profile-id (:id profile)
                                    :project-id (:default-project-id profile)
                                    :is-shared false})
        file-id (:id file)
        f0      (bfc/get-file th/*system* file-id)
        page-1  (first (:pages (:data f0)))
        page-2  (uuid/next)
        shape-2 (uuid/random)]
    ;; Second page so "unchanged" has a witness.
    (update-file! :profile-id (:id profile)
                  :file-id file-id
                  :revn 0
                  :changes [{:type :add-page
                             :name "second"
                             :id page-2}
                            {:type :add-obj
                             :page-id page-2
                             :id shape-2
                             :parent-id uuid/zero
                             :frame-id uuid/zero
                             :components-v2 true
                             :obj (cts/setup-shape
                                   {:id shape-2
                                    :name "rect"
                                    :frame-id uuid/zero
                                    :parent-id uuid/zero
                                    :type :rect})}])
    (let [f1        (bfc/get-file th/*system* file-id)
          pages-1   (:pages-index (:data f1))
          id-1-before (pmap/get-id (get pages-1 page-1))
          id-2-before (pmap/get-id (get pages-1 page-2))]
      (t/is (some? id-1-before))
      (t/is (some? id-2-before))
      (t/is (not= id-1-before id-2-before))
      ;; Modify exactly page-1.
      (update-file! :profile-id (:id profile)
                    :file-id file-id
                    :revn 1
                    :changes (add-rect-change page-1 (uuid/random)))
      (let [f2          (bfc/get-file th/*system* file-id)
            pages-2     (:pages-index (:data f2))
            id-1-after  (pmap/get-id (get pages-2 page-1))
            id-2-after  (pmap/get-id (get pages-2 page-2))
            orphan      id-1-before]
        (t/is (not= id-1-before id-1-after))
        (t/is (= id-2-before id-2-after))
        ;; Updates take automatic snapshots that would pin the orphan;
        ;; drop them so it is really unreferenced (same cleanup the
        ;; gc-marks test performs before asserting marking).
        (th/delete-file-snapshots file-id)
        (t/is (true? (th/run-legacy-file-gc {:file-id file-id})))
        ;; Unchanged page kept its id through the pass.
        (let [f3     (bfc/get-file th/*system* file-id)
              pages-3 (:pages-index (:data f3))]
          (t/is (= id-2-after (pmap/get-id (get pages-3 page-2)))))
        ;; Orphan marked, nothing else touched.
        (let [rows   (fragment-rows file-id)
              marked (filter #(some? (:deleted-at %)) rows)]
          (t/is (= 1 (count marked)))
          (t/is (= orphan (:id (first marked)))))
        ;; Marked fragments are retained until their future owner rechecks them.
        (let [rows (fragment-rows file-id)]
          (t/is (some #(= orphan (:id %)) rows))
          (t/is (= #{id-1-after id-2-after} (live-fragment-ids file-id))))
        ;; Live file still resolves fully.
        (let [live (:data (bfc/get-file th/*system* file-id :realize? true))]
          (t/is (empty? (fdata/get-used-pointer-ids live))))))))

(t/deftest snapshot-preview-resolves-storage-backed-payload-and-fragment
  (let [profile     (th/create-profile* 1)
        file        (th/create-file* 1 {:profile-id (:id profile)
                                        :project-id (:default-project-id profile)
                                        :is-shared false})
        file-id     (:id file)
        f0          (bfc/get-file th/*system* file-id)
        snap-id     (:id (fsnap/create th/*system* f0 {:profile-id (:id profile)}))
        snapshot    (fsnap/get-snapshot th/*system* file-id snap-id)
        page-id     (first (get-in snapshot [:data :pages]))
        fragment-id (pmap/get-id (get-in snapshot [:data :pages-index page-id]))
        new-shape   (uuid/random)]
    (t/is (uuid? snap-id))
    (t/is (uuid? fragment-id))
    (update-file! :profile-id (:id profile)
                  :file-id file-id
                  :revn 0
                  :changes (add-rect-change page-id new-shape))
    (doseq [id [snap-id fragment-id]]
      (th/store-file-data-in-storage file-id id)
      (t/is (uuid? (:storage-object-id (th/db-get :file-data {:file-id file-id :id id})))))
    (let [out  (th/command! {::th/type :get-file-snapshot
                             ::rpc/profile-id (:id profile)
                             :file-id file-id
                             :id snap-id
                             :features cfeat/supported-features})
          data (get-in out [:result :data])
          page (get-in data [:pages-index page-id])]
      (t/is (nil? (:error out)))
      (t/is (= page-id (:id page)))
      (t/is (not (contains? (:objects page) new-shape)))
      (t/is (empty? (fdata/get-used-pointer-ids data))))))

(t/deftest snapshot-preview-pointer-opt-in
  (let [profile (th/create-profile* 1)
        file    (th/create-file* 1 {:profile-id (:id profile)
                                    :project-id (:default-project-id profile)})
        file-id (:id file)
        page-id (first (get-in file [:data :pages]))
        stored  (bfc/get-file th/*system* file-id)
        snap    (fsnap/create th/*system* stored {:profile-id (:id profile)})
        params  {::th/type :get-file-snapshot
                 ::rpc/profile-id (:id profile)
                 :file-id file-id
                 :id (:id snap)
                 :features cfeat/supported-features}
        old     (th/command! params)
        opted   (th/command! (assoc params :include-pointers true))
        page    (get-in opted [:result :data :pages-index page-id])]
    (t/is (nil? (:error old)))
    (t/is (nil? (:error opted)))
    (t/is (not (pmap/pointer-map? (get-in old [:result :data :pages-index page-id]))))
    (t/is (pmap/pointer-map? page))
    (when (pmap/pointer-map? page)
      (let [fragment (th/command! {::th/type :get-file-fragment
                                   ::rpc/profile-id (:id profile)
                                   :file-id file-id
                                   :fragment-id (pmap/get-id page)})]
        (t/is (nil? (:error fragment)))
        (t/is (= page-id (get-in fragment [:result :data :id])))))))

(defn- preview-pointer-fixture
  []
  (let [profile (th/create-profile* 1)
        file    (th/create-file* 1 {:profile-id (:id profile)
                                    :project-id (:default-project-id profile)})
        file-id (:id file)
        page-id (first (get-in file [:data :pages]))
        stored  (bfc/get-file th/*system* file-id)
        page    (get-in stored [:data :pages-index page-id])
        snap    (fsnap/create th/*system* stored {:profile-id (:id profile)})]
    {:file-id file-id
     :page-id page-id
     :fragment-id (pmap/get-id page)
     :snapshot-id (:id snap)
     :params {::th/type :get-file-snapshot
              ::rpc/profile-id (:id profile)
              :file-id file-id
              :id (:id snap)
              :include-pointers true}}))

(t/deftest snapshot-preview-keeps-page-fragments-unloaded
  (let [{:keys [page-id params]} (preview-pointer-fixture)
        loaded (atom [])
        load-pointer fdata/load-pointer]
    (with-redefs [fdata/load-pointer (fn [cfg owner id]
                                       (swap! loaded conj id)
                                       (load-pointer cfg owner id))]
      (let [out (th/command! params)]
        (t/is (nil? (:error out)))
        (t/is (pmap/pointer-map? (get-in out [:result :data :pages-index page-id])))
        (t/is (empty? @loaded))))))

(t/deftest snapshot-preview-materializes-marked-fragments
  (let [{:keys [file-id page-id fragment-id params]} (preview-pointer-fixture)]
    (th/db-update! :file-data {:deleted-at (ct/now)}
                   {:file-id file-id :id fragment-id})
    (let [out  (th/command! params)
          page (get-in out [:result :data :pages-index page-id])]
      (t/is (nil? (:error out)))
      (t/is (not (pmap/pointer-map? page)))
      (t/is (= page-id (:id page))))))

(t/deftest snapshot-preview-materializes-mismatched-fragment-identity
  (let [{:keys [file-id page-id fragment-id params]} (preview-pointer-fixture)]
    (th/db-update! :file-data {:metadata (db/json {:kind :page :page-id (uuid/next)})}
                   {:file-id file-id :id fragment-id})
    (let [out  (th/command! params)
          page (get-in out [:result :data :pages-index page-id])]
      (t/is (nil? (:error out)))
      (t/is (not (pmap/pointer-map? page)))
      (t/is (= page-id (:id page))))))

(t/deftest snapshot-preview-materializes-before-migration-with-opt-in
  (let [{:keys [page-id snapshot-id params]} (preview-pointer-fixture)]
    (th/db-exec! ["UPDATE file_change SET migrations = NULL, version = 60 WHERE id = ?"
                  snapshot-id])
    (let [out (th/command! params)]
      (t/is (nil? (:error out)))
      (t/is (not (pmap/pointer-map? (get-in out [:result :data :pages-index page-id]))))
      (t/is (= cfd/version (get-in out [:result :version]))))))

(defn- replace-snapshot-data
  [file-id snapshot-id f]
  (let [data (:data (fsnap/get-snapshot th/*system* file-id snapshot-id))]
    (th/db-update! :file-data {:backend "db" :storage-object-id nil :data (blob/encode (f data))}
                   {:file-id file-id :id snapshot-id :type "snapshot"})))

(defn- pending-migration-with-inaccessible-fragment
  []
  (let [{:keys [file-id page-id snapshot-id] :as fixture} (preview-pointer-fixture)
        profile (th/create-profile* 2)
        foreign (th/create-file* 2 {:profile-id (:id profile)
                                    :project-id (:default-project-id profile)})
        stored (bfc/get-file th/*system* (:id foreign))
        foreign-page-id (first (get-in stored [:data :pages]))
        pointer (get-in stored [:data :pages-index foreign-page-id])]
    (replace-snapshot-data file-id snapshot-id #(assoc-in % [:pages-index page-id] pointer))
    (th/db-exec! ["UPDATE file_change SET migrations = NULL, version = 60 WHERE id = ?" snapshot-id])
    (assoc fixture :foreign-id (:id foreign))))

(defn- implicit-migration-fragment-fixture
  [access]
  (let [{:keys [file-id page-id fragment-id snapshot-id params] :as fixture} (preview-pointer-fixture)
        other-profile (th/create-profile* 2)
        other (th/create-file* 2 {:profile-id (:id other-profile)
                                  :project-id (:default-project-id other-profile)})
        foreign (bfc/get-file th/*system* (:id other))
        foreign-page-id (first (get-in foreign [:data :pages]))
        pointer (get-in foreign [:data :pages-index foreign-page-id])
        foreign-fragment-id (pmap/get-id pointer)
        foreign-page (fdata/load-pointer th/*system* (:id other) foreign-fragment-id)
        owner (if (= access :missing) (uuid/next) (:id other))
        pointer (if (contains? #{:missing :missing-fragment} access)
                  (th/fragment-pointer owner (uuid/next))
                  pointer)
        page (fdata/load-pointer th/*system* file-id fragment-id)]
    (when (contains? #{:allowed :missing-fragment} access)
      (th/db-insert! :team-profile-rel {:team-id (:default-team-id other-profile)
                                        :profile-id (::rpc/profile-id params)
                                        :is-owner false :is-admin false :can-edit false})
      (th/db-insert! :file-profile-rel {:file-id (:id other)
                                        :profile-id (::rpc/profile-id params)
                                        :is-owner false :is-admin false :can-edit false}))
    (th/db-update! :file-data {:backend "db" :storage-object-id nil
                               :data (blob/encode (into {} (:objects foreign-page)))}
                   {:file-id (:id other) :id foreign-fragment-id})
    (replace-snapshot-data file-id snapshot-id
                           #(assoc-in % [:pages-index page-id] (assoc page :objects pointer)))
    (db/run! th/*system*
             (fn [{:keys [::db/conn]}]
               (db/update! conn :file-change
                           {:migrations (db/create-array conn "text" (disj fmg/available-migrations "legacy-14"))}
                           {:file-id file-id :id snapshot-id})))
    (assoc fixture :foreign-id owner :params (dissoc params :include-pointers))))

(defn- assert-implicit-foreign-denied
  [{:keys [params foreign-id]}]
  (let [loaded (atom [])
        load-pointer fdata/load-pointer]
    (with-redefs [fdata/load-pointer (fn [cfg owner id]
                                       (swap! loaded conj owner)
                                       (load-pointer cfg owner id))]
      (let [out (th/command! params)]
        (t/is (th/ex-of-type? (:error out) :not-found))
        (t/is (nil? (:result out)))
        (t/is (not (some #{foreign-id} @loaded)))))))

(t/deftest legacy-preview-migration-rejects-implicit-inaccessible-fragment
  (assert-implicit-foreign-denied (implicit-migration-fragment-fixture :denied)))

(t/deftest legacy-preview-migration-rejects-implicit-missing-owner
  (assert-implicit-foreign-denied (implicit-migration-fragment-fixture :missing)))

(t/deftest legacy-preview-migration-reports-implicit-missing-fragment
  (let [{:keys [params]} (implicit-migration-fragment-fixture :missing-fragment)
        out (th/command! params)]
    (t/is (= :fragment-not-found (th/ex-code (:error out))))
    (t/is (nil? (:result out)))))

(t/deftest opt-in-preview-migration-rejects-implicit-inaccessible-fragment
  (assert-implicit-foreign-denied
   (update (implicit-migration-fragment-fixture :denied) :params assoc :include-pointers true)))

(t/deftest fallback-preview-migration-rejects-implicit-inaccessible-fragment
  (assert-implicit-foreign-denied
   (update (implicit-migration-fragment-fixture :denied) :params assoc :materialize-nested true)))

(t/deftest legacy-preview-migration-loads-implicit-authorized-fragment
  (let [{:keys [params page-id file-id snapshot-id]} (implicit-migration-fragment-fixture :allowed)
        out (th/command! params)]
    (t/is (nil? (:error out)))
    (t/is (contains? (set (get-in out [:result :migrations])) "legacy-14"))
    (t/is (map? (get-in out [:result :data :pages-index page-id :objects uuid/zero])))
    (t/is (not (contains? (:migrations (fsnap/get-snapshot th/*system* file-id snapshot-id))
                          "legacy-14")))))

(t/deftest opt-in-preview-migration-loads-authorized-nested-fragment
  (let [{:keys [params page-id]} (implicit-migration-fragment-fixture :allowed)
        out (th/command! (assoc params :include-pointers true))]
    (t/is (nil? (:error out)))
    (t/is (contains? (set (get-in out [:result :migrations])) "legacy-14"))
    (t/is (map? (get-in out [:result :data :pages-index page-id :objects uuid/zero])))))

(t/deftest fallback-preview-migration-loads-authorized-nested-fragment
  (let [{:keys [params page-id]} (implicit-migration-fragment-fixture :allowed)
        out (th/command! (assoc params :materialize-nested true))]
    (t/is (nil? (:error out)))
    (t/is (contains? (set (get-in out [:result :migrations])) "legacy-14"))
    (t/is (map? (get-in out [:result :data :pages-index page-id :objects uuid/zero])))))

(defn- legacy-preview-foreign-fixture
  [allowed migration]
  (let [{:keys [file-id page-id snapshot-id params] :as fixture} (preview-pointer-fixture)
        other-profile (th/create-profile* 2)
        other (th/create-file* 2 {:profile-id (:id other-profile)
                                  :project-id (:default-project-id other-profile)})
        foreign (bfc/get-file th/*system* (:id other))
        foreign-page-id (first (get-in foreign [:data :pages]))
        pointer (get-in foreign [:data :pages-index foreign-page-id])]
    (when allowed
      (th/db-insert! :team-profile-rel {:team-id (:default-team-id other-profile)
                                        :profile-id (::rpc/profile-id params)
                                        :is-owner false :is-admin false :can-edit false})
      (th/db-insert! :file-profile-rel {:file-id (:id other)
                                        :profile-id (::rpc/profile-id params)
                                        :is-owner false :is-admin false :can-edit false}))
    (replace-snapshot-data file-id snapshot-id #(assoc-in % [:pages-index page-id] pointer))
    (when migration
      (th/db-exec! ["UPDATE file_change SET migrations = NULL, version = 60 WHERE id = ?" snapshot-id]))
    (assoc fixture :foreign-id (:id other) :foreign-page-id foreign-page-id
           :params (-> params
                       (dissoc :include-pointers)
                       (assoc :features cfeat/supported-features)))))

(defn- assert-legacy-foreign-rejected
  [{:keys [params foreign-id]}]
  (let [loaded (atom [])
        load-pointer fdata/load-pointer]
    (with-redefs [fdata/load-pointer (fn [cfg owner id]
                                       (swap! loaded conj owner)
                                       (load-pointer cfg owner id))]
      (let [out (th/command! params)]
        (t/is (th/ex-of-type? (:error out) :not-found))
        (t/is (nil? (:result out)))
        (t/is (not (some #{foreign-id} @loaded)))))))

(t/deftest legacy-preview-rejects-inaccessible-foreign-fragment
  (assert-legacy-foreign-rejected (legacy-preview-foreign-fixture false false)))

(t/deftest legacy-preview-migration-rejects-inaccessible-foreign-fragment
  (assert-legacy-foreign-rejected (legacy-preview-foreign-fixture false true)))

(t/deftest legacy-preview-rejects-inaccessible-root-fragment
  (let [{:keys [file-id page-id snapshot-id] :as fixture} (legacy-preview-foreign-fixture false false)
        local (get-in (bfc/get-file th/*system* file-id) [:data :pages-index page-id])]
    (replace-snapshot-data file-id snapshot-id
                           #(-> %
                                (assoc :components (get-in % [:pages-index page-id]))
                                (assoc-in [:pages-index page-id] local)))
    (assert-legacy-foreign-rejected fixture)))

(t/deftest legacy-preview-rejects-inaccessible-data-root-pointer
  (let [{:keys [file-id page-id snapshot-id] :as fixture} (legacy-preview-foreign-fixture false false)]
    (replace-snapshot-data file-id snapshot-id #(get-in % [:pages-index page-id]))
    (assert-legacy-foreign-rejected fixture)))

(t/deftest legacy-preview-materializes-authorized-foreign-fragment
  (let [{:keys [params page-id foreign-page-id]} (legacy-preview-foreign-fixture true false)
        out (th/command! params)
        page (get-in out [:result :data :pages-index page-id])]
    (t/is (nil? (:error out)))
    (t/is (not (pmap/pointer-map? page)))
    (t/is (= foreign-page-id (:id page)))
    (t/is (omap/objects-map? (:objects page)))))

(t/deftest legacy-preview-migration-materializes-authorized-foreign-fragment
  (let [{:keys [params page-id foreign-page-id]} (legacy-preview-foreign-fixture true true)
        out (th/command! params)
        page (get-in out [:result :data :pages-index page-id])]
    (t/is (nil? (:error out)))
    (t/is (not (pmap/pointer-map? page)))
    (t/is (= foreign-page-id (:id page)))
    (t/is (= cfd/version (get-in out [:result :version])))))

(t/deftest pending-migration-opt-in-rejects-inaccessible-foreign-fragment
  (let [{:keys [params foreign-id]} (pending-migration-with-inaccessible-fragment)
        loaded (atom [])
        load-pointer fdata/load-pointer]
    (with-redefs [fdata/load-pointer (fn [cfg owner id]
                                       (swap! loaded conj owner)
                                       (load-pointer cfg owner id))]
      (let [out (th/command! params)]
        (t/is (th/ex-of-type? (:error out) :not-found))
        (t/is (nil? (:result out)))
        (t/is (not (some #{foreign-id} @loaded)))))))

(t/deftest pending-migration-fallback-rejects-inaccessible-foreign-fragment
  (let [{:keys [params foreign-id]} (pending-migration-with-inaccessible-fragment)
        loaded (atom [])
        load-pointer fdata/load-pointer]
    (with-redefs [fdata/load-pointer (fn [cfg owner id]
                                       (swap! loaded conj owner)
                                       (load-pointer cfg owner id))]
      (let [out (th/command! (-> params (dissoc :include-pointers) (assoc :materialize-nested true)))]
        (t/is (th/ex-of-type? (:error out) :not-found))
        (t/is (nil? (:result out)))
        (t/is (not (some #{foreign-id} @loaded)))))))

(t/deftest pending-migration-fallback-materializes-nested-fragments
  (let [{:keys [file-id page-id fragment-id snapshot-id params]} (preview-pointer-fixture)
        profile-id (::rpc/profile-id params)
        project-id (:default-project-id (th/db-get :profile {:id profile-id}))
        foreign (th/create-file* 2 {:profile-id profile-id :project-id project-id})
        stored (bfc/get-file th/*system* (:id foreign))
        foreign-page-id (first (get-in stored [:data :pages]))
        pointer (get-in stored [:data :pages-index foreign-page-id])
        page (fdata/load-pointer th/*system* file-id fragment-id)]
    (th/db-update! :file-data {:backend "db" :storage-object-id nil
                               :data (blob/encode (assoc page :nested pointer))}
                   {:file-id file-id :id fragment-id})
    (th/db-exec! ["UPDATE file_change SET migrations = NULL, version = 60 WHERE id = ?" snapshot-id])
    (let [out (th/command! (-> params (dissoc :include-pointers) (assoc :materialize-nested true)))]
      (t/is (nil? (:error out)))
      (t/is (= cfd/version (get-in out [:result :version])))
      (t/is (= foreign-page-id (get-in out [:result :data :pages-index page-id :nested :id]))))))

(t/deftest snapshot-preview-materializes-foreign-and-misplaced-pointers
  (let [{:keys [file-id page-id snapshot-id params]} (preview-pointer-fixture)
        foreign-file (th/create-file* 2 {:profile-id (::rpc/profile-id params)
                                         :project-id (:default-project-id
                                                      (th/db-get :profile {:id (::rpc/profile-id params)}))})
        foreign (bfc/get-file th/*system* (:id foreign-file))
        foreign-page-id (first (get-in foreign [:data :pages]))
        pointer (get-in foreign [:data :pages-index foreign-page-id])]
    (replace-snapshot-data file-id snapshot-id
                           #(-> %
                                (assoc-in [:extra :local] (get-in % [:pages-index page-id]))
                                (assoc-in [:pages-index page-id] pointer)
                                (assoc-in [:extra :nested] pointer)))
    (let [out (th/command! params)]
      (t/is (nil? (:error out)))
      (t/is (= foreign-page-id (get-in out [:result :data :pages-index page-id :id])))
      (t/is (= foreign-page-id (get-in out [:result :data :extra :nested :id])))
      (t/is (= page-id (get-in out [:result :data :extra :local :id])))
      (t/is (not (pmap/pointer-map? (get-in out [:result :data :extra :local]))))
      (t/is (not (pmap/pointer-map? (get-in out [:result :data :extra :nested])))))))

(t/deftest snapshot-preview-materializes-whole-pages-index-pointer
  (let [{:keys [file-id page-id snapshot-id params]} (preview-pointer-fixture)]
    (replace-snapshot-data file-id snapshot-id
                           #(assoc % :pages-index (get-in % [:pages-index page-id])))
    (let [out   (th/command! params)
          pages (get-in out [:result :data :pages-index])]
      (t/is (nil? (:error out)))
      (t/is (not (pmap/pointer-map? pages)))
      (t/is (= page-id (:id pages))))))

(t/deftest snapshot-preview-preserves-components-pointer
  (let [profile (th/create-profile* 1)
        file-id (:id (th/create-file* 1 {:profile-id (:id profile)
                                         :project-id (:default-project-id profile)}))]
    (th/db-update! :file {:revn 1} {:id file-id})
    (db/tx-run! th/*system*
                (fn [cfg]
                  (let [file (bfc/get-file cfg file-id :lock-for-update? true :migrate? false)]
                    (bfc/update-file! cfg (assoc-in file [:data :components] {})))))
    (let [file (bfc/get-file th/*system* file-id)
          snap (fsnap/create th/*system* file {:profile-id (:id profile)})
          out  (th/command! {::th/type :get-file-snapshot
                             ::rpc/profile-id (:id profile)
                             :file-id file-id
                             :id (:id snap)
                             :include-pointers true})
          pointer (get-in out [:result :data :components])]
      (t/is (nil? (:error out)))
      (t/is (pmap/pointer-map? pointer))
      (when (pmap/pointer-map? pointer)
        (t/is (th/success? (th/command! {::th/type :get-file-fragment
                                         ::rpc/profile-id (:id profile)
                                         :file-id file-id
                                         :fragment-id (pmap/get-id pointer)})))))))

(t/deftest snapshot-preview-defers-nested-fragment-pointers-to-the-client
  (let [{:keys [file-id page-id fragment-id params]} (preview-pointer-fixture)
        profile-id (::rpc/profile-id params)
        project-id (:default-project-id (th/db-get :profile {:id profile-id}))
        other (th/create-file* 2 {:profile-id profile-id :project-id project-id})
        other-file (bfc/get-file th/*system* (:id other))
        other-page-id (first (get-in other-file [:data :pages]))
        nested (get-in other-file [:data :pages-index other-page-id])
        page (fdata/load-pointer th/*system* file-id fragment-id)]
    (th/db-update! :file-data {:backend "db" :storage-object-id nil
                               :data (blob/encode (assoc page :nested nested))}
                   {:file-id file-id :id fragment-id})
    (let [out  (th/command! params)
          page (get-in out [:result :data :pages-index page-id])
          fragment (th/command! {::th/type :get-file-fragment
                                 ::rpc/profile-id profile-id
                                 :file-id file-id :fragment-id fragment-id})
          fallback (th/command! (-> params (dissoc :include-pointers) (assoc :materialize-nested true)))]
      (t/is (nil? (:error out)))
      (t/is (pmap/pointer-map? page))
      (t/is (nil? (:error fragment)))
      (t/is (= (:id other) (:file-id (meta (get-in fragment [:result :data :nested])))))
      (t/is (nil? (:error fallback)))
      (t/is (= other-page-id (get-in fallback [:result :data :pages-index page-id :nested :id]))))))

(t/deftest snapshot-preview-does-not-load-inaccessible-nested-foreign-fragment
  (let [{:keys [file-id page-id fragment-id params]} (preview-pointer-fixture)
        other-profile (th/create-profile* 2)
        other (th/create-file* 2 {:profile-id (:id other-profile)
                                  :project-id (:default-project-id other-profile)})
        other-file (bfc/get-file th/*system* (:id other))
        other-page-id (first (get-in other-file [:data :pages]))
        nested (get-in other-file [:data :pages-index other-page-id])
        page (fdata/load-pointer th/*system* file-id fragment-id)
        load-pointer fdata/load-pointer
        loaded (atom [])]
    (th/db-update! :file-data {:backend "db" :storage-object-id nil
                               :data (blob/encode (assoc page :nested nested))}
                   {:file-id file-id :id fragment-id})
    (with-redefs [fdata/load-pointer (fn [cfg owner id]
                                       (swap! loaded conj owner)
                                       (load-pointer cfg owner id))]
      (let [out (th/command! params)]
        (t/is (nil? (:error out)))
        (t/is (pmap/pointer-map? (get-in out [:result :data :pages-index page-id])))
        (t/is (not (some #{(:id other)} @loaded))))
      (let [fallback (th/command! (-> params (dissoc :include-pointers) (assoc :materialize-nested true)))]
        (t/is (th/ex-of-type? (:error fallback) :not-found))
        (t/is (nil? (:result fallback)))
        (t/is (not (some #{(:id other)} @loaded)))))))

(t/deftest snapshot-preview-materializes-nested-pointers-inside-objects-map
  (let [{:keys [file-id page-id fragment-id snapshot-id params]} (preview-pointer-fixture)
        profile-id (::rpc/profile-id params)
        project-id (:default-project-id (th/db-get :profile {:id profile-id}))
        other (th/create-file* 2 {:profile-id profile-id :project-id project-id})
        other-file (bfc/get-file th/*system* (:id other))
        other-page-id (first (get-in other-file [:data :pages]))
        nested (get-in other-file [:data :pages-index other-page-id])
        shape-id uuid/zero
        page (fdata/load-pointer th/*system* file-id fragment-id)]
    (th/db-update! :file-data {:backend "db" :storage-object-id nil
                               :data (blob/encode (assoc-in page [:objects shape-id :nested] nested))}
                   {:file-id file-id :id fragment-id})
    (let [out (th/command! (-> params (dissoc :include-pointers) (assoc :materialize-nested true)))
          objects (get-in out [:result :data :pages-index page-id :objects])]
      (t/is (nil? (:error out)))
      (t/is (omap/objects-map? objects))
      (t/is (= other-page-id (get-in objects [shape-id :nested :id]))))
    (th/db-exec! ["UPDATE file_change SET migrations = NULL, version = 60 WHERE id = ?" snapshot-id])
    (let [out (th/command! (-> params (dissoc :include-pointers) (assoc :materialize-nested true)))]
      (t/is (nil? (:error out)))
      (t/is (= other-page-id (get-in out [:result :data :pages-index page-id :objects shape-id :nested :id]))))))

(t/deftest snapshot-preview-rejects-cyclic-nested-pointers
  (let [{:keys [file-id page-id fragment-id params]} (preview-pointer-fixture)
        stored (bfc/get-file th/*system* file-id)
        pointer (get-in stored [:data :pages-index page-id])
        page (fdata/load-pointer th/*system* file-id fragment-id)]
    (th/db-update! :file-data {:backend "db" :storage-object-id nil
                               :data (blob/encode (assoc page :nested pointer))}
                   {:file-id file-id :id fragment-id})
    (let [out (th/command! (-> params (dissoc :include-pointers) (assoc :materialize-nested true)))]
      (t/is (= :cyclic-snapshot-fragment (th/ex-code (:error out))))
      (t/is (nil? (:result out))))))

(t/deftest with-tracked-tracks-and-fails-loud-without-loader
  ;; Direct pin of the with-tracked contract: wrapping tracks the new
  ;; pointer, and a pointer that needs loading raises loudly because
  ;; no loader is bound. (`wrap` carries its value inline so it
  ;; derefs fine; `create` with an id starts unloaded, so it must
  ;; load — and there is nothing to load from.)
  (fdata/with-tracked
    (let [wrapped  (pmap/wrap {:a 1})
          unloaded (th/fragment-pointer (uuid/next) (uuid/next))]
      (t/is (pmap/pointer-map? wrapped))
      (t/is (pmap/pointer-map? unloaded))
      (t/is (contains? @pmap/*tracked* (pmap/get-id wrapped)))
      (t/is (contains? @pmap/*tracked* (pmap/get-id unloaded)))
      (t/is (= {:a 1} @wrapped))
      (t/is (thrown? UnsupportedOperationException @unloaded)))))

(th/deftest-before-payload-fk legacy-snapshot-does-not-break-liveness
  ;; Snapshots written before the feature carry materialized data in
  ;; file_change.data (backend "legacy-db") instead of a file_data row.
  ;; file-gc must scan them without failing, and the legacy preview must
  ;; still resolve. Setup pins the legacy shape: file_change row with
  ;; data, no file_data snapshot row.
  (let [profile (th/create-profile* 1)
        file    (th/create-file* 1 {:profile-id (:id profile)
                                    :project-id (:default-project-id profile)
                                    :is-shared false})
        file-id (:id file)
        f0      (bfc/get-file th/*system* file-id)
        page-id (first (:pages (:data f0)))]
    (update-file! :profile-id (:id profile)
                  :file-id file-id
                  :revn 0
                  :changes (add-rect-change page-id (uuid/random)))
    ;; Drop every snapshot row so only the manual one below exists.
    (th/delete-file-snapshots file-id)
    (let [f1       (bfc/get-file th/*system* file-id)
          snap     (fsnap/create th/*system* f1 {:profile-id (:id profile)})
          snap-id  (:id snap)
          realized (:data (fdata/realize th/*system* {:id file-id :data (:data (fsnap/get-snapshot th/*system* file-id snap-id))}))]
      ;; Convert to the legacy shape: materialize into file_change.data,
      ;; drop the file_data snapshot row.
      (th/db-delete! :file-data {:file-id file-id :type "snapshot"})
      (th/db-update! :file-change {:data (blob/encode realized)} {:id snap-id})
      ;; Pin the legacy shape: data on file_change, no file_data row.
      ;; (db-get filters rows with deleted_at set, and system snapshots
      ;; carry a future one, so opt out of that filter explicitly.)
      (t/is (nil? (seq (th/db-query :file-data {:file-id file-id :type "snapshot"}))))
      (t/is (some? (:data (th/db-get :file-change {:id snap-id} {::db/remove-deleted false})))))
    ;; file-gc scans the legacy snapshot without failing...
    (t/is (true? (th/run-legacy-file-gc {:file-id file-id})))
    ;; ...the live file still resolves fully...
    (let [live (:data (bfc/get-file th/*system* file-id :realize? true))]
      (t/is (empty? (fdata/get-used-pointer-ids live))))
    ;; ...and the legacy preview resolves with no leftover pointers.
    (let [snap-data (:data (fsnap/get-snapshot th/*system* file-id
                                               (->> (th/db-query :file-change {:file-id file-id})
                                                    (filter #(some? (:data %)))
                                                    (first)
                                                    (:id))))]
      (t/is (some? snap-data))
      (t/is (empty? (fdata/get-used-pointer-ids snap-data))))))

(t/deftest offload-edit-gc-cycle-keeps-liveness
  ;; Full cycle on one file: offload to cold storage, edit (which brings
  ;; rows back hot), file-gc. Liveness must stay correct throughout and
  ;; the file must resolve fully at the end. (R1's fix is what lets
  ;; metadata-bearing files survive the first step; this file carries no
  ;; metadata, so the cycle also passes without it.)
  (let [profile (th/create-profile* 1)
        file    (th/create-file* 1 {:profile-id (:id profile)
                                    :project-id (:default-project-id profile)
                                    :is-shared false})
        file-id (:id file)
        f0      (bfc/get-file th/*system* file-id)
        page-id (first (:pages (:data f0)))
        before  (into {} (map (juxt :id identity))
                      (th/db-query :file-data {:file-id file-id}))]
    (t/is (pos? (count before)))
    (let [result (th/run-task! :offload-file-data {:file-id file-id})]
      (t/is (zero? (:skipped result)))
      (t/is (pos? (:offloaded result))))
    (update-file! :profile-id (:id profile)
                  :file-id file-id
                  :revn 0
                  :changes (add-rect-change page-id (uuid/random)))
    ;; The edit wrote hot rows back: some file_data is db-backed again.
    (t/is (pos? (count (filter #(= "db" (:backend %))
                               (th/db-query :file-data {:file-id file-id})))))
    (th/delete-file-snapshots file-id)
    (t/is (true? (th/run-legacy-file-gc {:file-id file-id})))
    (let [live (:data (bfc/get-file th/*system* file-id :realize? true))]
      (t/is (empty? (fdata/get-used-pointer-ids live))))
    ;; Every referenced fragment is live.
    (let [used (fdata/get-used-pointer-ids (:data (bfc/get-file th/*system* file-id)))
          live (live-fragment-ids file-id)]
      (t/is (pos? (count used)))
      (t/is (every? live used)))))

(defn- check-save-fragment-delta
  [{:keys [snapshot partial]}]
  (let [profile     (th/create-profile* 1)
        file        (th/create-file* 1 {:profile-id (:id profile)
                                        :project-id (:default-project-id profile)})
        file-id     (:id file)
        untouched   (first (get-in file [:data :pages]))
        removed     (uuid/next)
        edited      (uuid/next)
        kept-shape  (uuid/next)
        changes     [(first (add-rect-change removed (uuid/next)))
                     {:type :del-page :id removed}
                     (first (add-rect-change edited kept-shape))]
        rejected-id (uuid/next)]
    (update-file! :profile-id (:id profile)
                  :file-id file-id
                  :changes [{:type :add-page :name "Removed" :id removed}
                            {:type :add-page :name "Edited" :id edited}])
    (let [before       (into #{} (map :id) (fragment-rows file-id))
          main-before  (:data (bfc/get-file th/*system* file-id :migrate? false))
          refs-before  (fdata/get-used-pointer-ids main-before)
          result       (with-redefs [cf/flags (cond-> (disj cf/flags :auto-file-snapshot)
                                                snapshot (conj :auto-file-snapshot))]
                         (let [commits (cond-> [(th/editor-commit changes 1)]
                                         partial (conj (assoc (th/editor-commit
                                                               [(first (add-rect-change untouched (uuid/next)))
                                                                ;; A move to a missing parent fails on apply.
                                                                {:type :mov-objects :page-id untouched
                                                                 :parent-id (uuid/next) :shapes [(uuid/next)]
                                                                 :index 0}]
                                                               1)
                                                              :commit-id rejected-id)))
                               out     (th/command! {::th/type :update-file-v2
                                                     ::rpc/profile-id (:id profile)
                                                     :id file-id :revn 1 :vern 0
                                                     :session-id (uuid/next)
                                                     :features cfeat/supported-features
                                                     :commits commits})]
                           (t/is (th/success? out))
                           (:result out)))
          main-after   (:data (bfc/get-file th/*system* file-id :migrate? false))
          snapshot-ids (mapv :id (snapshots-by-revn file-id 1))
          snap-refs    (into #{}
                             (mapcat (fn [id]
                                       (->> (fsnap/get-snapshot th/*system* file-id id)
                                            :data
                                            fdata/get-used-pointer-ids)))
                             snapshot-ids)
          refs         (into (fdata/get-used-pointer-ids main-after) snap-refs)
          after        (into #{} (map :id) (fragment-rows file-id))
          kept-id      (pmap/get-id (get-in main-after [:pages-index edited]))]
      (t/is (= (when partial [rejected-id]) (get-in result [:rejected :commit-ids])))
      (t/is (= #{untouched edited} (set (keys (:pages-index main-after)))))
      (t/is (= (pmap/get-id (get-in main-before [:pages-index untouched]))
               (pmap/get-id (get-in main-after [:pages-index untouched]))))
      (t/is (not (contains? before kept-id)))
      (t/is (contains? (fragment-objects file-id kept-id) kept-shape))
      (t/is (= (if snapshot 1 0) (count snapshot-ids)))
      (t/is (= (if snapshot refs-before #{}) snap-refs))
      (t/is (= (set/difference refs before) (set/difference after before))
            "Every new row must be referenced by the published file or snapshot"))))

(t/deftest save-skips-discarded-fragments-without-auto-snapshot
  (check-save-fragment-delta {:snapshot false}))

(t/deftest save-skips-discarded-fragments-with-auto-snapshot
  (check-save-fragment-delta {:snapshot true}))

(t/deftest partial-save-skips-discarded-fragments-from-the-accepted-prefix
  (check-save-fragment-delta {:snapshot true :partial true}))

(t/deftest save-keeps-untouched-page-fragments
  ;; A save must not rewrite the fragments of pages it does not touch,
  ;; even when the page's :objects map is a hash map (45 shapes), the
  ;; page itself has more than 8 keys (PersistentHashMap) and the
  ;; :pages-index is a hash map (9 pages). Re-assoc with an identical
  ;; value keeps map and pointer identity in array and hash maps alike.
  (let [profile (th/create-profile* 1)
        file    (th/create-file* 1 {:profile-id (:id profile)
                                    :project-id (:default-project-id profile)
                                    :is-shared false})
        file-id (:id file)
        page-a  (uuid/random)
        others  (vec (repeatedly 8 uuid/random))
        page-b  (first others)
        guide   (uuid/random)
        flow    (uuid/random)
        board   (uuid/random)
        thread  (uuid/random)]

    (update-file! :profile-id (:id profile)
                  :file-id file-id
                  :revn 0
                  :changes (into [{:type :add-page :name "a" :id page-a}]
                                 (map-indexed (fn [i pid]
                                                {:type :add-page
                                                 :name (str "p" i)
                                                 :id pid})
                                              others)))

    (update-file! :profile-id (:id profile)
                  :file-id file-id
                  :revn 1
                  :changes (into [{:type :mod-page
                                   :id page-a
                                   :background "#ffffff"
                                   :background-token "token"
                                   :pixel-grid-color "#000000"
                                   :pixel-grid-opacity 0.5}
                                  {:type :set-plugin-data
                                   :object-type :page
                                   :object-id page-a
                                   :page-id page-a
                                   :namespace "probe"
                                   :key "k"
                                   :value "1"}
                                  {:type :set-guide
                                   :page-id page-a
                                   :id guide
                                   :params {:id guide :axis :x :position 10}}
                                  {:type :set-flow
                                   :page-id page-a
                                   :id flow
                                   :params {:id flow
                                            :name "flow"
                                            :starting-frame board}}
                                  {:type :add-obj
                                   :page-id page-a
                                   :id board
                                   :parent-id uuid/zero
                                   :frame-id uuid/zero
                                   :components-v2 true
                                   :obj (cts/setup-shape {:id board
                                                          :name "board"
                                                          :frame-id uuid/zero
                                                          :parent-id uuid/zero
                                                          :type :frame})}
                                  {:type :set-comment-thread-position
                                   :page-id page-a
                                   :comment-thread-id thread
                                   :frame-id uuid/zero
                                   :position {:x 10 :y 10}}]
                                 (add-rect-changes page-a 44)))

    (let [ids-before (page-pointer-ids file-id)
          page       (fdata/with-pointers th/*system*
                       (deref (get-in (:data (bfc/get-file th/*system* file-id))
                                      [:pages-index page-a])))]

      ;; The page is a hash map and its objects map is a hash map: the
      ;; scenario the churn suspicion was about.
      (t/is (instance? clojure.lang.PersistentHashMap page))
      (t/is (= 46 (count (:objects page))))

      (update-file! :profile-id (:id profile)
                    :file-id file-id
                    :revn 2
                    :changes (add-rect-change page-b (uuid/random)))

      (let [ids-after (page-pointer-ids file-id)]
        (t/is (= (get ids-before page-a) (get ids-after page-a)))
        (t/is (not= (get ids-before page-b) (get ids-after page-b))))

      (update-file! :profile-id (:id profile)
                    :file-id file-id
                    :revn 3
                    :changes (add-rect-change page-b (uuid/random)))

      (t/is (= (get ids-before page-a)
               (get (page-pointer-ids file-id) page-a))))))

(t/deftest objects-map-flip-leaves-unloaded-pages-until-edited
  ;; A data-level flip of `fdata/objects-map` does not rewrite pages the
  ;; save does not load: `enable-objects-map` skips unloaded pointers, so
  ;; the page keeps its plain fragment until it is edited. The first edit
  ;; wraps it once and later saves keep the new id.
  (let [profile (th/create-profile* 1)
        file    (th/create-file* 1 {:profile-id (:id profile)
                                    :project-id (:default-project-id profile)
                                    :is-shared false})
        file-id (:id file)
        page-a  (uuid/random)
        page-b  (uuid/random)]

    (update-file! :profile-id (:id profile)
                  :file-id file-id
                  :revn 0
                  :changes (into [{:type :add-page :name "a" :id page-a}
                                  {:type :add-page :name "b" :id page-b}]
                                 (add-rect-changes page-a 45)))

    ;; Simulate a file created with pointer-map only: strip the objects
    ;; maps, drop the feature and persist through the same encode path.
    (db/tx-run! th/*system*
                (fn [cfg]
                  (fdata/with-tracked-pointers cfg
                    (let [file (bfc/get-file cfg file-id)
                          file (fdata/disable-objects-map file)]
                      (bfc/update-file! cfg file)))))

    (let [page-plain (get (page-pointer-ids file-id) page-a)]
      (t/is (not (omap/objects-map? (fragment-objects file-id page-plain))))

      ;; Add the feature at data level, the way a migration would.
      (th/db-exec! ["update file
                        set features = array_append(features, 'fdata/objects-map')
                      where id = ?"
                    file-id])

      ;; A save on another page must leave the unloaded page alone.
      (update-file! :profile-id (:id profile)
                    :file-id file-id
                    :revn 1
                    :changes (add-rect-change page-b (uuid/random)))

      (t/is (= page-plain (get (page-pointer-ids file-id) page-a)))
      (t/is (not (omap/objects-map? (fragment-objects file-id page-plain))))

      ;; The first edit of page A loads it and wraps it once.
      (update-file! :profile-id (:id profile)
                    :file-id file-id
                    :revn 2
                    :changes (add-rect-change page-a (uuid/random)))

      (let [page-wrapped (get (page-pointer-ids file-id) page-a)]
        (t/is (not= page-plain page-wrapped))
        (t/is (omap/objects-map? (fragment-objects file-id page-wrapped)))

        (update-file! :profile-id (:id profile)
                      :file-id file-id
                      :revn 3
                      :changes (add-rect-change page-b (uuid/random)))

        ;; Converged: no further rewrite.
        (t/is (= page-wrapped (get (page-pointer-ids file-id) page-a)))))))

(t/deftest save-loads-only-edited-page
  ;; With objects-map enabled, encoding a save must not load the
  ;; fragments of pages the change does not touch: each fragment was
  ;; already wrapped when it was written. A three-page file with a
  ;; one-page edit loads exactly one fragment (the edited page).
  (let [profile (th/create-profile* 1)
        file    (th/create-file* 1 {:profile-id (:id profile)
                                    :project-id (:default-project-id profile)
                                    :is-shared false})
        file-id (:id file)
        f0      (bfc/get-file th/*system* file-id)
        page-1  (first (:pages (:data f0)))
        page-2  (uuid/random)
        page-3  (uuid/random)]

    (update-file! :profile-id (:id profile)
                  :file-id file-id
                  :revn 0
                  :changes [{:type :add-page :name "b" :id page-2}
                            {:type :add-page :name "c" :id page-3}
                            (first (add-rect-change page-2 (uuid/random)))])

    (let [loads (atom 0)
          load  fdata/load-pointer]
      (with-redefs [fdata/load-pointer
                    (fn [cfg file-id id]
                      (swap! loads inc)
                      (load cfg file-id id))]
        (update-file! :profile-id (:id profile)
                      :file-id file-id
                      :revn 1
                      :changes (add-rect-change page-2 (uuid/random))))

      (t/is (= 1 @loads))

      (let [ids (page-pointer-ids file-id)]
        (t/is (some? (get ids page-1)))
        (t/is (some? (get ids page-3)))))))

(t/deftest restore-validates-shared-pages-without-rewriting-them
  ;; A system snapshot has its own expiry. Verify its page bytes in storage
  ;; without dereferencing or replacing the pointers during encoding.
  (let [profile (th/create-profile* 1)
        file    (th/create-file* 1 {:profile-id (:id profile)
                                    :project-id (:default-project-id profile)
                                    :is-shared false})
        file-id (:id file)
        page-1  (first (:pages (:data (bfc/get-file th/*system* file-id))))
        page-2  (uuid/random)]

    (update-file! :profile-id (:id profile)
                  :file-id file-id
                  :revn 0
                  :changes [{:type :add-page :name "b" :id page-2}
                            (first (add-rect-change page-2 (uuid/random)))])

    (let [f1       (bfc/get-file th/*system* file-id)
          snap     (fsnap/create th/*system* f1 {:profile-id (:id profile)})
          page-ids (page-pointer-ids file-id)]

      (update-file! :profile-id (:id profile)
                    :file-id file-id
                    :revn 1
                    :changes (add-rect-change page-1 (uuid/random)))

      (let [offloaded (th/run-task! :offload-file-data {:file-id file-id})
            reads     (atom #{})
            loads     (atom 0)
            load      fdata/load-pointer
            resolve   fdata/resolve-file-data]
        (t/is (pos? (:offloaded offloaded)))
        (t/is (every? #(= "storage" (:backend %)) (fragment-rows file-id)))
        (t/is (ct/is-before? (ct/now) (:deleted-at snap)))
        (with-redefs [fdata/resolve-file-data
                      (fn [cfg row]
                        (swap! reads conj (:id row))
                        (resolve cfg row))
                      fdata/load-pointer
                      (fn [cfg file-id id]
                        (swap! loads inc)
                        (load cfg file-id id))]
          (db/tx-run! th/*system*
                      (fn [cfg] (fsnap/restore cfg file-id (:id snap)))))

        (t/is (every? @reads (vals page-ids)))
        (t/is (zero? @loads))
        (t/is (= page-ids (page-pointer-ids file-id)))))))

(t/deftest migration-keeps-unchanged-page-fragments
  ;; Applying a pending migration on read keeps the fragment ids of the
  ;; pages the migration does not change; a page it changes gets a new
  ;; id. The read returns decoded data with pointers for the pages the
  ;; migration does not change; `:realize?` is what returns it plain.
  (let [profile (th/create-profile* 1)
        file    (th/create-file* 1 {:profile-id (:id profile)
                                    :project-id (:default-project-id profile)
                                    :is-shared false})
        file-id (:id file)
        page-a  (uuid/random)
        page-b  (uuid/random)
        shape-b (uuid/random)]

    (update-file! :profile-id (:id profile)
                  :file-id file-id
                  :revn 0
                  :changes [{:type :add-page :name "a" :id page-a}
                            {:type :add-page :name "b" :id page-b}
                            (first (add-rect-change page-a (uuid/random)))
                            (-> (first (add-rect-change page-b shape-b))
                                (update :obj assoc :applied-tokens
                                        {:stroke-width "token"}))])

    (let [ids-before (page-pointer-ids file-id)]
      ;; Force the 0031 migration on the next read.
      (th/db-delete! :file-migration
                     {:file-id file-id
                      :name "0031-migrate-stroke-width-token-attr"})

      (let [returned (db/tx-run! th/*system*
                                 (fn [cfg] (bfc/get-file cfg file-id)))]
        ;; The migration changed page-b, so it comes plain; page-a keeps
        ;; its pointer (and its fragment id) until someone realizes it.
        (t/is (pmap/pointer-map? (get-in returned [:data :pages-index page-a])))
        (t/is (not (pmap/pointer-map? (get-in returned [:data :pages-index page-b]))))
        (t/is (not (fmg/need-migration? returned)))

        (let [tokens (get-in returned [:data :pages-index page-b
                                       :objects shape-b :applied-tokens])]
          (t/is (contains? tokens :stroke-width-top))
          (t/is (not (contains? tokens :stroke-width)))))

      (let [ids-after (page-pointer-ids file-id)]
        (t/is (= (get ids-before page-a) (get ids-after page-a)))
        (t/is (not= (get ids-before page-b) (get ids-after page-b))))

      ;; A second read neither migrates nor changes ids again.
      (let [ids-after (page-pointer-ids file-id)
            returned  (db/tx-run! th/*system*
                                  (fn [cfg] (bfc/get-file cfg file-id)))]
        (t/is (= ids-after (page-pointer-ids file-id)))
        (t/is (not (fmg/need-migration? returned)))))))

(t/deftest save-migration-keeps-unchanged-page-fragments
  ;; A save that triggers a pending migration keeps the fragment ids of pages
  ;; the migration does not change, persists pages changed by the migration,
  ;; and does not write fragments for discarded intermediate pointers.
  ;; `update-file` reads with `:decode? false`, so the migration runs on save.
  (let [profile (th/create-profile* 1)
        file    (th/create-file* 1 {:profile-id (:id profile)
                                    :project-id (:default-project-id profile)
                                    :is-shared false})
        file-id (:id file)
        page-a  (uuid/random)
        page-b  (uuid/random)
        page-c  (uuid/random)
        shape-b (uuid/random)]

    (update-file! :profile-id (:id profile)
                  :file-id file-id
                  :revn 0
                  :changes [{:type :add-page :name "a" :id page-a}
                            {:type :add-page :name "b" :id page-b}
                            {:type :add-page :name "c" :id page-c}
                            (first (add-rect-change page-a (uuid/random)))
                            (-> (first (add-rect-change page-b shape-b))
                                (update :obj assoc :applied-tokens
                                        {:stroke-width "token"}))
                            (first (add-rect-change page-c (uuid/random)))])

    (let [ids-before (page-pointer-ids file-id)]
      (t/is (contains? ids-before page-a))
      (t/is (contains? ids-before page-b))
      (t/is (contains? ids-before page-c))

      ;; Force the 0031 migration on the next save.
      (th/db-delete! :file-migration
                     {:file-id file-id
                      :name "0031-migrate-stroke-width-token-attr"})

      (let [fragments-before (live-fragment-ids file-id)]
        (update-file! :profile-id (:id profile)
                      :file-id file-id
                      :revn 1
                      :changes (add-rect-change page-c (uuid/random)))

        (let [main             (bfc/get-file th/*system* file-id :migrate? false)
              snapshot         (first (snapshots-by-revn file-id 1))
              snapshot-data    (when snapshot
                                 (:data (fsnap/get-snapshot th/*system*
                                                            file-id
                                                            (:id snapshot))))
              refs             (into (fdata/get-used-pointer-ids (:data main))
                                     (when snapshot-data
                                       (fdata/get-used-pointer-ids snapshot-data)))
              fragments-after  (live-fragment-ids file-id)
              ids-after        (into {} (map (fn [[pid pointer]]
                                               [pid (pmap/get-id pointer)]))
                                     (:pages-index (:data main)))
              migrated-page-id (get ids-after page-b)]

          ;; Use the same non-migrating read for both assertions. A normal
          ;; read here could apply a migration that the save failed to record.
          (t/is (not (fmg/need-migration? main)))
          (t/is (= (get ids-before page-a) (get ids-after page-a)))
          (t/is (not= (get ids-before page-b) (get ids-after page-b)))
          (t/is (not= (get ids-before page-c) (get ids-after page-c)))
          (t/is (some? snapshot) "the save should keep its pre-migration snapshot")
          (t/is (= (get ids-before page-b)
                   (pmap/get-id (get-in snapshot-data [:pages-index page-b]))))
          (t/is (= {:stroke-width "token"}
                   (get-in (fragment-objects file-id (get ids-before page-b))
                           [shape-b :applied-tokens])))

          ;; Every newly written fragment must be referenced by the saved
          ;; main file or this save's snapshot. An unreferenced migration
          ;; pointer would add an id to fragments-after but not refs.
          (t/is (= (set/difference fragments-after fragments-before)
                   (set/difference refs fragments-before)))

          ;; The migration-only change must still be persisted even though
          ;; tracking is disabled while the migration runs.
          (let [tokens (get-in (fragment-objects file-id migrated-page-id)
                               [shape-b :applied-tokens])]
            (t/is (contains? tokens :stroke-width-top))
            (t/is (not (contains? tokens :stroke-width)))))))))

(t/deftest migration-read-only-keeps-fragments-untouched
  ;; A read-only migration returns realized data but does not persist:
  ;; the stored pointers and the pending migration stay as they were.
  (let [profile (th/create-profile* 1)
        file    (th/create-file* 1 {:profile-id (:id profile)
                                    :project-id (:default-project-id profile)
                                    :is-shared false})
        file-id (:id file)
        page-1  (first (:pages (:data (bfc/get-file th/*system* file-id))))]

    (update-file! :profile-id (:id profile)
                  :file-id file-id
                  :revn 0
                  :changes (add-rect-change page-1 (uuid/random)))

    (th/db-delete! :file-migration
                   {:file-id file-id
                    :name "0031-migrate-stroke-width-token-attr"})

    (let [ids-before (page-pointer-ids file-id {:migrate? false})
          returned   (db/tx-run! th/*system*
                                 (fn [cfg] (bfc/get-file cfg file-id
                                                         :read-only? true)))]
      (t/is (not (pmap/pointer-map? (get-in returned [:data :pages-index page-1]))))
      (t/is (empty? (th/db-query :file-migration
                                 {:file-id file-id
                                  :name "0031-migrate-stroke-width-token-attr"})))
      (t/is (= ids-before (page-pointer-ids file-id {:migrate? false}))))

    ;; A normal read migrates, and the unchanged page keeps its id.
    (let [ids-before (page-pointer-ids file-id {:migrate? false})]
      (db/tx-run! th/*system* (fn [cfg] (bfc/get-file cfg file-id)))
      (t/is (= ids-before (page-pointer-ids file-id)))
      (t/is (seq (th/db-query :file-migration
                              {:file-id file-id
                               :name "0031-migrate-stroke-width-token-attr"}))))))

(t/deftest libraries-stay-lazy-and-resolve-their-own-fragments
  ;; A library is read lazily: its pages stay as pointers until something
  ;; walks them, and each pointer resolves itself with the file id in its
  ;; metadata (fragment rows are keyed by (file_id, id)).
  (let [profile  (th/create-profile* 1)
        library  (th/create-file* 1 {:profile-id (:id profile)
                                     :project-id (:default-project-id profile)
                                     :is-shared true})
        file     (th/create-file* 2 {:profile-id (:id profile)
                                     :project-id (:default-project-id profile)
                                     :is-shared false})
        lib-page (uuid/random)]

    (th/link-file-to-library* {:file-id (:id file) :library-id (:id library)})
    (update-file! :profile-id (:id profile)
                  :file-id (:id library)
                  :changes (-> (pcb/empty-changes nil)
                               (pcb/with-library-data (:data library))
                               (pcb/add-empty-page lib-page "library page")
                               (:redo-changes)))

    ;; Precondition: the library stores the page as a fragment pointer.
    (t/is (contains? (page-pointer-ids (:id library)) lib-page))

    (db/tx-run! th/*system*
                (fn [cfg]
                  (let [loads (atom 0)
                        load  fdata/load-pointer]
                    (with-redefs [fdata/load-pointer
                                  (fn [cfg file-id id]
                                    (swap! loads inc)
                                    (load cfg file-id id))]
                      (fdata/with-pointers cfg
                        (let [consumer (bfc/get-file cfg (:id file))
                              libs     (bfc/get-resolved-file-libraries cfg consumer)
                              page     (get-in (get libs (:id library))
                                               [:data :pages-index lib-page])]
                          ;; Resolving the library does not materialize it.
                          (t/is (pmap/pointer-map? page))
                          (t/is (not (pmap/loaded? page)))
                          ;; The page resolves with the library's own file id:
                          ;; exactly one fragment is loaded, not the whole
                          ;; library.
                          (t/is (= lib-page (:id @page)))
                          (t/is (= 1 @loads))))))))))

(t/deftest feature-off-keeps-plain-snapshots-and-gc
  ;; The feature is disabled by default (`fdata/pointer-map` is not in
  ;; `cfeat/default-features`, only an explicit flag or team feature
  ;; enables it). Pin that the paths this branch touches stay plain for
  ;; such a file: a save takes a snapshot without pointers, no fragment
  ;; rows appear, file-gc writes nothing, and the preview still resolves.
  (with-redefs [cfeat/get-enabled-features (fn [& _] cfeat/default-features)]
    (let [features (disj cfeat/supported-features
                         "fdata/pointer-map"
                         "fdata/objects-map")
          profile  (th/create-profile* 1)
          file     (th/create-file* 1 {:profile-id (:id profile)
                                       :project-id (:default-project-id profile)
                                       :is-shared false})
          file-id  (:id file)
          page-id  (first (get-in file [:data :pages]))]

      (t/is (not (contains? (:features file) "fdata/pointer-map")))
      (t/is (not (contains? (:features file) "fdata/objects-map")))
      (t/is (empty? (fragment-rows file-id)))

      (update-file! :profile-id (:id profile)
                    :file-id file-id
                    :revn 0
                    :features features
                    :changes (add-rect-change page-id (uuid/random)))

      (t/is (empty? (fragment-rows file-id)))

      (let [snapshot (first (snapshots-by-revn file-id 0))
            snap     (fsnap/get-snapshot th/*system* file-id (:id snapshot))]
        (t/is (uuid? (:id snapshot)))
        (t/is (empty? (fdata/get-used-pointer-ids (:data snap))))
        (t/is (true? (th/run-legacy-file-gc {:file-id file-id})))
        (t/is (empty? (fragment-rows file-id)))

        (let [out (th/command! {::th/type :get-file-snapshot
                                ::rpc/profile-id (:id profile)
                                :file-id file-id
                                :id (:id snapshot)
                                :features features})]
          (t/is (nil? (:error out)))
          (t/is (map? (get-in out [:result :data])))
          (t/is (empty? (fdata/get-used-pointer-ids
                         (get-in out [:result :data])))))))))
