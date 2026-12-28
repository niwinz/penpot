;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.file-media-gc-test
  (:require
   [app.binfile.common :as bfc]
   [app.common.exceptions :as ex]
   [app.common.features :as cfeat]
   [app.common.time :as ct]
   [app.common.types.shape :as cts]
   [app.common.uuid :as uuid]
   [app.config :as cf]
   [app.db :as db]
   [app.features.fdata :as fdata]
   [app.features.file-change-media-refs :as media-refs]
   [app.features.file-gc-pending :as pending]
   [app.features.file-media-gc :as media]
   [app.jobs :as jobs]
   [app.rpc :as-alias rpc]
   [app.tasks.file-media-gc :as media-task]
   [app.util.blob :as blob]
   [app.worker.runner :as runner]
   [backend-tests.helpers :as th]
   [clojure.test :as t]
   [integrant.core :as ig])
  (:import
   com.zaxxer.hikari.HikariConfig
   com.zaxxer.hikari.HikariDataSource
   java.sql.SQLException))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset)

(defn- create-file
  [n profile]
  (let [file-id (:id (th/create-file* n {:profile-id (:id profile)
                                         :project-id (:default-project-id profile)}))
        old     (ct/in-past "72h")]
    (th/db-update! :file {:modified-at old} {:id file-id})
    ;; Fix the synthetic file's initial history before adding individual sources.
    (doseq [id (map :id (th/db-query :file-change {:file-id file-id}))]
      (th/run-task! :index-file-data-refs {:file-id file-id :file-data-id id}))
    (th/db-insert! :file-gc-pending {:file-id file-id :gc "media" :next-attempt-at old})
    file-id))

(defn- insert-media
  [file-id]
  (let [object-id (uuid/next)
        old       (ct/in-past "72h")]
    (th/db-insert! :storage-object {:id object-id :size 1 :backend "test"})
    (let [row (th/create-file-media-object* {:file-id file-id :media-id object-id :mtype "image/png"})]
      (th/db-update! :file-media-object {:created-at old} {:id (:id row)})
      (:id row))))

(defn- get-media
  [id]
  (th/db-get :file-media-object {:id id} {::db/remove-deleted false}))

(defn- insert-media-batch
  [file-id storage-id n]
  (th/db-exec-one!
   ["INSERT INTO file_media_object
       (id, file_id, media_id, is_local, name, width, height, mtype, created_at)
     SELECT gen_random_uuid(), ?, ?, true, 'batch', 1, 1, 'image/png', ?
       FROM generate_series(1, ?::integer)"
    file-id storage-id (ct/in-past "72h") n]))

(defn- get-batch-counts
  [file-id]
  (th/db-exec-one!
   ["SELECT count(*) AS total, count(deleted_at) AS marked
       FROM file_media_object WHERE file_id = ? AND name = 'batch'" file-id]))

(defn- get-pending
  [file-id]
  (th/db-get :file-gc-pending {:file-id file-id :gc "media"}))

(defn- get-pending-version
  [file-id]
  (th/db-exec-one! ["SELECT xmin::text AS row_xid, ctid::text AS row_tid
                       FROM file_gc_pending WHERE file_id = ? AND gc = 'media'" file-id]))

(defn- mark
  [file-id]
  (binding [cf/flags (-> cf/flags (disj :feature-fdata-pointer-map) (conj :file-media-gc :file-media-gc-mark))]
    (th/run-task! :file-media-gc {:file-id file-id})))

(defn- insert-revision
  [file-id media-id]
  (let [revision (uuid/next)
        commit   {:id (uuid/next) :tags [] :redo-changes [{:type :add-media :object {:id media-id}}]}]
    (th/db-insert! :file-data {:file-id file-id :id revision :type "revision" :backend "db"
                               :data (blob/encode {:commits [commit]})})
    revision))

(defn- write-main
  [file-id data]
  (th/db-update! :file-data {:data (blob/encode data) :backend "db" :storage-object-id nil}
                 {:file-id file-id :id file-id}))

(defn- get-payload-version
  [file-id id]
  (th/db-exec-one! ["SELECT xmin::text AS row_xid, ctid::text AS row_tid
                      FROM file_data WHERE file_id = ? AND id = ?" file-id id]))

(defn- with-speculative-mark
  [id before-proof run]
  (let [lock-scope media/with-locked-scope
        calls     (volatile! 0)]
    (with-redefs [media/with-locked-scope
                  (fn [cfg source f]
                    (vswap! calls inc)
                    (t/is (db/connection? (::db/conn cfg)))
                    (t/is (some? (:deleted-at (db/get* cfg :file-media-object {:id id}
                                                       {::db/remove-deleted false}))))
                    (t/is (nil? (:deleted-at (get-media id))))
                    (before-proof cfg #(lock-scope cfg source f)))]
      (try
        (run)
        (finally
          (t/is (= 1 @calls)))))))

(t/deftest claimed-job-releases-single-connection-before-fragment-heartbeat
  (let [file-id  (create-file 1 (th/create-profile* 1))
        used     (insert-media file-id)
        unused   (insert-media file-id)
        page-id  (uuid/next)
        fragment (uuid/next)
        parent   ^HikariDataSource th/*pool*
        config   (HikariConfig.)
        beats    (atom 0)]
    (th/db-insert! :file-data {:file-id file-id :id fragment :type "fragment" :backend "db"
                               :data (blob/encode {:objects {(uuid/next) {:fills [{:fill-image {:id used}}]}}})})
    (write-main file-id {:pages-index {page-id (th/fragment-pointer file-id fragment page-id)}})
    (t/is (pos? (:offloaded (th/run-task! :offload-file-data {:file-id file-id}))))
    (t/is (= "storage" (:backend (th/db-get :file-data {:file-id file-id :id file-id}))))
    (t/is (= "storage" (:backend (th/db-get :file-data {:file-id file-id :id fragment}))))
    (doto config
      (.setJdbcUrl (.getJdbcUrl parent))
      (.setUsername (.getUsername parent))
      (.setPassword (.getPassword parent))
      (.setSchema (.getSchema parent))
      (.setMaximumPoolSize 1)
      (.setMinimumIdle 0)
      (.setConnectionTimeout 1000))
    (with-open [pool (HikariDataSource. config)]
      (let [cfg    (assoc th/*system* ::db/pool pool)
            version (get-payload-version file-id file-id)
            job-id (jobs/submit th/*system* {::jobs/name :file-media-gc
                                             ::jobs/params {:file-id file-id}})
            job    (th/claim-job th/*system* job-id)
            runner-cfg (assoc-in cfg [::jobs/defs :file-media-gc]
                                 (ig/init-key ::media-task/job-def cfg))]
        (binding [cf/flags (conj cf/flags :file-media-gc :file-media-gc-mark)]
          (#'runner/run-job runner-cfg job
                            {:heartbeat-sink (fn [_]
                                               ;; Check that the only connection is free at each checkpoint.
                                               (db/exec-one! cfg ["SELECT 1"])
                                               (swap! beats inc)
                                               true)}))
        (t/is (pos? @beats))
        (t/is (= "completed" (:status (jobs/get-job th/*system* job-id))))
        (t/is (= version (get-payload-version file-id file-id)))
        (t/is (nil? (:deleted-at (get-media used))))
        (t/is (some? (:deleted-at (get-media unused))))
        (t/is (nil? (get-pending file-id)))))))

(t/deftest offload-during-fragment-read-invalidates-the-main-proof
  (let [file-id  (create-file 1 (th/create-profile* 1))
        unused   (insert-media file-id)
        page-id  (uuid/next)
        fragment (uuid/next)
        check    (get-pending file-id)
        load     fdata/load-pointer]
    (th/db-insert! :file-data {:file-id file-id :id fragment :type "fragment" :backend "db"
                               :data (blob/encode {:objects {}})})
    (write-main file-id {:pages-index {page-id (th/fragment-pointer file-id fragment page-id)}})
    (with-redefs [fdata/load-pointer
                  (fn [& args]
                    (let [body (apply load args)]
                      (t/is (pos? (:offloaded (th/run-task! :offload-file-data {:file-id file-id}))))
                      body))]
      (t/is (= "scope-or-version-changed" (:status (mark file-id)))))
    (t/is (= "storage" (:backend (th/db-get :file-data {:file-id file-id :id file-id}))))
    (t/is (nil? (:deleted-at (get-media unused))))
    (t/is (= check (get-pending file-id)))))

(t/deftest marks-old-media-but-keeps-a-recent-clone-in-an-idle-file
  (let [file-id (create-file 1 (th/create-profile* 1))
        old     (insert-media file-id)
        fresh   (insert-media file-id)]
    (th/db-update! :file-media-object {:created-at (ct/now)} {:id fresh})
    (t/is (= {:status "checked" :candidates 1 :marked 1} (mark file-id)))
    (t/is (some? (:deleted-at (get-media old))))
    (t/is (nil? (:deleted-at (get-media fresh))))
    (t/is (ct/is-after? (:next-attempt-at (get-pending file-id)) (ct/now)))))

(t/deftest diagnosis-samples-at-most-100-rows-and-leaves-the-check-untouched
  (let [file-id (create-file 1 (th/create-profile* 1))
        id      (insert-media file-id)
        check   (get-pending file-id)
        version (get-pending-version file-id)]
    (insert-media-batch file-id (:media-id (get-media id)) 101)
    (binding [cf/flags (-> cf/flags (disj :file-media-gc-mark) (conj :file-media-gc))]
      (t/is (= {:status "diagnostic" :candidates 100 :marked 0}
               (th/run-task! :file-media-gc {:file-id file-id}))))
    (t/is (nil? (:deleted-at (get-media id))))
    (t/is (= {:total 101 :marked 0} (get-batch-counts file-id)))
    (t/is (= check (get-pending file-id)))
    (t/is (= version (get-pending-version file-id)))))

(t/deftest a-second-file-in-trash-prevents-proving-local-media-scope
  (let [profile (th/create-profile* 1)
        file-id (create-file 1 profile)
        other   (create-file 2 profile)
        id      (insert-media file-id)]
    (th/db-update! :file {:deleted-at (ct/now)} {:id other})
    (t/is (= "unverified-scope" (:status (mark file-id))))
    (t/is (nil? (:deleted-at (get-media id))))
    (t/is (some? (get-pending file-id)))))

(t/deftest history-protects-the-exact-media-id
  (let [file-id  (create-file 1 (th/create-profile* 1))
        used     (insert-media file-id)
        unused   (insert-media file-id)
        revision (insert-revision file-id used)
        check    (get-pending file-id)
        version  (get-pending-version file-id)]
    (t/is (= "incomplete-history" (:status (mark file-id))))
    (t/is (nil? (:deleted-at (get-media unused))))
    (t/is (nil? (:deleted-at (get-media used))))
    (t/is (= check (get-pending file-id)))
    (t/is (= version (get-pending-version file-id)))
    (th/run-task! :index-file-data-refs {:file-id file-id :file-data-id revision})
    (t/is (= 1 (:marked (mark file-id))))
    (t/is (nil? (:deleted-at (get-media used))))
    (t/is (some? (:deleted-at (get-media unused))))
    (t/is (nil? (get-pending file-id)))))

(t/deftest a-foreign-historical-use-keeps-the-original-id
  (let [profile  (th/create-profile* 1)
        owner    (create-file 1 profile)
        other    (create-file 2 profile)
        id       (insert-media owner)
        revision (insert-revision other id)]
    (th/run-task! :index-file-data-refs {:file-id other :file-data-id revision})
    (t/is (= {:complete true :used #{id}}
             (db/run! th/*system* media/get-historical-uses [id])))))

(t/deftest a-revision-without-canonical-bytes-cannot-prove-media-is-unused
  (let [file-id (create-file 1 (th/create-profile* 1))
        dated   (insert-media file-id)
        undated (insert-media file-id)]
    (th/insert-history {:file-id file-id :kind 2 :revn 1
                        :changes (blob/encode [{:type :add-media :object {:id dated}}])
                        :deleted-at (ct/in-future "1h")}
                       {:type "revision"})
    (th/insert-history {:file-id file-id :kind 2 :revn 2
                        :changes (blob/encode [{:type :add-media :object {:id undated}}])}
                       {:type "revision"})
    (t/is (= "incomplete-history" (:status (mark file-id))))
    (t/is (nil? (:deleted-at (get-media dated))))
    (t/is (nil? (:deleted-at (get-media undated))))
    (t/is (some? (get-pending file-id)))))

(t/deftest clearing-a-legacy-revision-date-does-not-invalidate-the-proof
  (let [file-id (create-file 1 (th/create-profile* 1))
        id      (insert-media file-id)
        key     {:file-id file-id :id (uuid/next)}]
    (th/insert-history (assoc key :kind 2 :revn 1 :deleted-at (ct/in-future "1h")))
    (th/run-task! :index-file-data-refs {:file-id file-id :file-data-id (:id key)})
    (with-speculative-mark id
      (fn [_ lock-scope]
        (th/db-update! :file-change {:deleted-at nil} key)
        (lock-scope))
      #(t/is (= {:status "checked" :candidates 1 :marked 1} (mark file-id))))
    (t/is (some? (:deleted-at (get-media id))))
    (t/is (nil? (get-pending file-id)))))

(t/deftest a-retained-snapshot-without-coverage-keeps-the-check-pending
  (let [file-id (create-file 1 (th/create-profile* 1))
        id      (insert-media file-id)
        check   (get-pending file-id)]
    (th/insert-history {:file-id file-id :kind 1 :revn 1
                        :deleted-at (ct/in-future "1h")})
    (t/is (= "incomplete-history" (:status (mark file-id))))
    (t/is (nil? (:deleted-at (get-media id))))
    (t/is (= check (get-pending file-id)))))

(t/deftest a-claimed-pass-marks-more-than-five-thousand-unused-rows
  (let [file-id  (create-file 1 (th/create-profile* 1))
        live     (insert-media file-id)
        history  (insert-media file-id)
        dated    (insert-media file-id)
        young    (insert-media file-id)
        overlap  (insert-revision file-id history)
        disjoint (insert-revision file-id (uuid/next))
        delay    (ct/duration "48h")]
    ;; Candidate and protected media IDs can share the same storage object.
    (insert-media-batch file-id (:media-id (get-media history)) 5001)
    (write-main file-id {:pages-index {} :media {live {:id live}}})
    (th/db-update! :file-media-object {:deleted-at (ct/in-past "1h")} {:id dated})
    (th/db-update! :file-media-object {:created-at (ct/in-past "47h")} {:id young})
    (th/run-task! :index-file-data-refs {:file-id file-id :file-data-id overlap})
    (th/run-task! :index-file-data-refs {:file-id file-id :file-data-id disjoint})
    (let [date     (:deleted-at (get-media dated))
          deadline (ct/plus (:created-at (get-media young)) delay)
          job-id   (jobs/submit th/*system* {::jobs/name :file-media-gc
                                             ::jobs/params {:file-id file-id}})]
      (t/is (= {:total 5001 :marked 0} (get-batch-counts file-id)))
      (binding [cf/flags (conj cf/flags :file-media-gc :file-media-gc-mark)]
        (with-redefs [cf/get-file-clean-delay (constantly delay)]
          (let [job (th/execute-job th/*system* {:id job-id})]
            (t/is (= "completed" (:status job)))
            (t/is (= {:status "checked" :candidates 5001 :marked 5001} (:result job))))))
      (t/is (= {:total 5001 :marked 5001} (get-batch-counts file-id)))
      (t/is (nil? (:deleted-at (get-media live))))
      (t/is (nil? (:deleted-at (get-media history))))
      (t/is (nil? (:deleted-at (get-media young))))
      (t/is (= date (:deleted-at (get-media dated))))
      (t/is (= deadline (:next-attempt-at (get-pending file-id)))))))

(t/deftest a-pass-defers-until-the-earliest-young-media-deadline
  (let [file-id  (create-file 1 (th/create-profile* 1))
        old      (insert-media file-id)
        young    (insert-media file-id)
        younger  (insert-media file-id)
        now      (th/get-db-time)
        created  (ct/minus now (ct/duration "47h"))
        delay    (ct/duration "48h")]
    (th/db-update! :file-media-object {:created-at created} {:id young})
    (th/db-update! :file-media-object {:created-at now} {:id younger})
    (with-redefs [cf/get-file-clean-delay (constantly delay)]
      (binding [ct/*clock* (ct/fixed-clock now)]
        (t/is (= {:status "checked" :candidates 1 :marked 1} (mark file-id)))))
    (t/is (some? (:deleted-at (get-media old))))
    (t/is (nil? (:deleted-at (get-media young))))
    (t/is (nil? (:deleted-at (get-media younger))))
    (t/is (= (ct/plus created delay) (:next-attempt-at (get-pending file-id))))))

(t/deftest a-recent-edit-defers-the-check-without-marking-media
  (let [file-id (create-file 1 (th/create-profile* 1))
        id      (insert-media file-id)
        now     (th/get-db-time)
        delay   (ct/duration "48h")]
    (th/db-update! :file {:modified-at now} {:id file-id})
    (with-redefs [cf/get-file-clean-delay (constantly delay)]
      (t/is (= "recent-edit" (:status (mark file-id)))))
    (t/is (nil? (:deleted-at (get-media id))))
    (t/is (= (ct/plus now delay) (:next-attempt-at (get-pending file-id))))))

(t/deftest a-main-rewrite-at-the-same-revision-rolls-back-speculative-marks
  (let [file-id (create-file 1 (th/create-profile* 1))
        id      (insert-media file-id)
        check   (get-pending file-id)
        revn    (:revn (th/db-get :file {:id file-id}))
        version (get-payload-version file-id file-id)]
    (with-speculative-mark id
      (fn [_ lock-scope]
        (write-main file-id {:pages-index {} :media {id {:id id}}})
        (lock-scope))
      #(t/is (= "scope-or-version-changed" (:status (mark file-id)))))
    (t/is (= revn (:revn (th/db-get :file {:id file-id}))))
    (t/is (not= version (get-payload-version file-id file-id)))
    (t/is (nil? (:deleted-at (get-media id))))
    (t/is (= check (get-pending file-id)))
    (t/is (= {:status "checked" :candidates 0 :marked 0} (mark file-id)))
    (t/is (nil? (:deleted-at (get-media id))))))

(t/deftest an-effective-save-rolls-back-speculative-marks
  (let [profile (th/create-profile* 1)
        file-id (create-file 1 profile)
        id      (insert-media file-id)
        check   (get-pending file-id)
        file    (bfc/get-file th/*system* file-id :migrate? false)
        change  {:type :mod-page :id (first (get-in file [:data :pages])) :name "Saved page"}]
    (with-speculative-mark id
      (fn [_ lock-scope]
        (binding [cf/flags (disj cf/flags :auto-file-snapshot)]
          (let [out (th/command! {::th/type :update-file-v2
                                  ::rpc/profile-id (:id profile)
                                  :id file-id
                                  :session-id (uuid/next)
                                  :features cfeat/supported-features
                                  :revn (:revn file)
                                  :vern (:vern file)
                                  :commits [(th/editor-commit [change] (:revn file))]})]
            (t/is (nil? (:error out)))
            (t/is (= (inc (:revn file)) (get-in out [:result :written 0 :revn])))))
        (lock-scope))
      #(t/is (= "scope-or-version-changed" (:status (mark file-id)))))
    (t/is (= (inc (:revn file)) (:revn (th/db-get :file {:id file-id}))))
    (t/is (nil? (:deleted-at (get-media id))))
    (t/is (= check (get-pending file-id)))))

(t/deftest a-second-file-committed-before-the-final-lock-rolls-back-speculative-marks
  (let [profile (th/create-profile* 1)
        file-id (create-file 1 profile)
        id      (insert-media file-id)
        check   (get-pending file-id)]
    (with-speculative-mark id
      (fn [_ lock-scope]
        (th/create-file* 2 {:profile-id (:id profile) :project-id (:default-project-id profile)})
        (lock-scope))
      #(t/is (= "scope-or-version-changed" (:status (mark file-id)))))
    (t/is (nil? (:deleted-at (get-media id))))
    (t/is (= check (get-pending file-id)))))

(defn- probe-insert-lock
  []
  (try
    (db/tx-run! th/*system* (fn [cfg] (db/exec-one! cfg ["LOCK TABLE file IN ROW EXCLUSIVE MODE NOWAIT"])))
    nil
    (catch SQLException cause
      (.getSQLState cause))))

(t/deftest the-locked-proof-excludes-another-file-insert-until-commit
  (let [file-id    (create-file 1 (th/create-profile* 1))
        id         (insert-media file-id)
        lock-scope media/with-locked-scope]
    (with-redefs [media/with-locked-scope
                  (fn [cfg source f]
                    (t/is (nil? (probe-insert-lock)))
                    (lock-scope cfg source
                                (fn [locked-cfg file]
                                  (t/is (identical? (::db/conn cfg) (::db/conn locked-cfg)))
                                  (t/is (= "55P03" (probe-insert-lock)))
                                  (f locked-cfg file))))]
      (t/is (= 1 (:marked (mark file-id)))))
    (t/is (some? (:deleted-at (get-media id))))
    (t/is (nil? (probe-insert-lock)))))

(t/deftest a-new-media-signal-with-the-same-due-date-rolls-back-speculative-marks
  (let [file-id (create-file 1 (th/create-profile* 1))
        id      (insert-media file-id)]
    (th/db-update! :file-gc-pending {:next-attempt-at (ct/in-past "1h")} {:file-id file-id :gc "media"})
    (let [check      (get-pending file-id)
          original   (get-pending-version file-id)
          superseded (volatile! nil)]
      (with-speculative-mark id
        (fn [_ lock-scope]
          (db/tx-run! th/*system* pending/register-media file-id)
          (vreset! superseded (get-pending-version file-id))
          (lock-scope))
        #(t/is (= "superseded" (:status (mark file-id)))))
      (t/is (not= original @superseded))
      (t/is (= @superseded (get-pending-version file-id)))
      (t/is (= check (get-pending file-id)))
      (t/is (nil? (:deleted-at (get-media id)))))))

(t/deftest a-project-trashed-before-the-final-lock-rolls-back-speculative-marks
  (let [profile    (th/create-profile* 1)
        project-id (:default-project-id profile)
        file-id    (create-file 1 profile)
        id         (insert-media file-id)
        check      (get-pending file-id)]
    (with-speculative-mark id
      (fn [_ lock-scope]
        (th/db-update! :project {:deleted-at (ct/in-future "1h")} {:id project-id})
        (lock-scope))
      #(t/is (= "scope-or-version-changed" (:status (mark file-id)))))
    (t/is (nil? (:deleted-at (get-media id))))
    (t/is (= check (get-pending file-id)))))

(t/deftest a-file-that-becomes-recent-before-the-final-lock-rolls-back-speculative-marks
  (let [file-id (create-file 1 (th/create-profile* 1))
        id      (insert-media file-id)
        check   (get-pending file-id)]
    (with-speculative-mark id
      (fn [_ lock-scope]
        (th/db-update! :file {:modified-at (ct/now)} {:id file-id})
        (lock-scope))
      #(t/is (= "recent-edit" (:status (mark file-id)))))
    (t/is (nil? (:deleted-at (get-media id))))
    (t/is (= check (get-pending file-id)))))

(t/deftest an-aborted-attempt-rolls-back-speculative-marks
  (let [file-id (create-file 1 (th/create-profile* 1))
        id      (insert-media file-id)
        check   (get-pending file-id)
        params  {:file-id file-id}
        job-id  (jobs/submit th/*system* {::jobs/name :file-media-gc ::jobs/params params})]
    (t/is (= job-id (:id (th/claim-job th/*system* job-id))))
    (binding [cf/flags (conj cf/flags :file-media-gc :file-media-gc-mark)]
      (with-speculative-mark id
        (fn [_ lock-scope]
          (th/db-update! :job {:status "aborted"} {:id job-id})
          (lock-scope))
        (fn []
          (let [failure (ex/try! (th/run-claimed-handler th/*system* job-id params))]
            (t/is (= :interrupt (:type (ex-data failure))))))))
    (t/is (nil? (:deleted-at (get-media id))))
    (t/is (= check (get-pending file-id)))))

(t/deftest a-busy-file-table-rolls-back-speculative-marks-without-waiting
  (let [file-id (create-file 1 (th/create-profile* 1))
        id      (insert-media file-id)
        check   (get-pending file-id)
        version (get-pending-version file-id)]
    (with-speculative-mark id
      (fn [cfg lock-scope]
        ;; Fail with a different SQLSTATE if the final lock waits instead of using NOWAIT.
        (db/exec-one! cfg ["SET LOCAL lock_timeout = 0"])
        (db/exec-one! cfg ["SET LOCAL statement_timeout = '3s'"])
        (db/tx-run! th/*system*
                    (fn [other]
                      (db/exec-one! other ["LOCK TABLE file IN ROW EXCLUSIVE MODE"])
                      (lock-scope))))
      (fn []
        (let [failure (ex/try! (mark file-id))]
          (t/is (instance? SQLException failure))
          (when (instance? SQLException failure)
            (t/is (some #(and (instance? SQLException %)
                              (= "55P03" (.getSQLState ^SQLException %)))
                        (take-while some? (iterate ex-cause failure))))))))
    (t/is (nil? (:deleted-at (get-media id))))
    (t/is (= check (get-pending file-id)))
    (t/is (= version (get-pending-version file-id)))))

(t/deftest a-snapshot-of-unchanged-main-does-not-invalidate-speculative-marks
  (let [profile  (th/create-profile* 1)
        file-id  (create-file 1 profile)
        used     (insert-media file-id)
        unused   (insert-media file-id)
        {:keys [data]} (bfc/get-file th/*system* file-id :migrate? false)
        snapshot (volatile! nil)]
    ;; Leave the initial snapshot at revision 0 and use a free snapshot slot.
    (th/db-update! :file {:revn 1} {:id file-id})
    (write-main file-id (assoc-in data [:media used]
                                  {:id used :name "Protected image" :width 1 :height 1 :mtype "image/png"}))
    (let [version (get-payload-version file-id file-id)]
      (with-speculative-mark unused
        (fn [_ lock-scope]
          (let [out (th/command! {::th/type :create-file-snapshot
                                  ::rpc/profile-id (:id profile)
                                  :file-id file-id
                                  :label "During media GC"})]
            (t/is (nil? (:error out)))
            (vreset! snapshot (:result out))
            (t/is (= :created (:snapshot-result @snapshot))))
          (lock-scope))
        #(t/is (= {:status "checked" :candidates 1 :marked 1} (mark file-id))))
      (t/is (= version (get-payload-version file-id file-id))))
    (let [params {:file-id file-id :file-data-id (:id @snapshot)}]
      (t/is (true? (:indexed (th/run-task! :index-file-data-refs params))))
      (let [coverage (th/db-get :file-data-refs params)]
        (t/is (true? (:media-complete coverage)))
        (t/is (= [used] (db/pgarray->vector (:media-ids coverage))))))
    (t/is (nil? (:deleted-at (get-media used))))
    (t/is (some? (:deleted-at (get-media unused))))
    (t/is (nil? (get-pending file-id)))))

(t/deftest a-missing-main-fragment-cannot-authorize-a-mark
  (let [file-id (create-file 1 (th/create-profile* 1))
        unused  (insert-media file-id)
        page-id (uuid/next)
        check   (get-pending file-id)]
    (write-main file-id {:pages-index {page-id (th/fragment-pointer file-id (uuid/next) page-id)}})
    (let [failure (ex/try! (mark file-id))]
      (t/is (= :fragment-not-found (:code (ex-data failure)))))
    (t/is (nil? (:deleted-at (get-media unused))))
    (t/is (= check (get-pending file-id)))))

(def ^:private legacy-fill-migration "0013-clear-invalid-strokes-and-fills")

(defn- legacy-fills
  [id]
  [{:fills [{:fill-image {:id id :width 1 :height 1 :mtype "image/png"}}]}])

(t/deftest legacy-fills-in-main-keep-their-media-without-rewriting-the-source
  (let [file-id       (create-file 1 (th/create-profile* 1))
        shape-media   (insert-media file-id)
        glyph-media   (insert-media file-id)
        text-media    (insert-media file-id)
        unused        (insert-media file-id)
        {:keys [data]} (bfc/get-file th/*system* file-id :migrate? false :realize? true)
        page-id       (first (:pages data))
        shape-id      (uuid/next)
        path          [:pages-index page-id :objects shape-id]
        text-node     {:text "Image" :fills (legacy-fills text-media)}
        paragraph     {:type "paragraph" :children [text-node]}
        paragraph-set {:type "paragraph-set" :children [paragraph]}
        shape         (-> (cts/setup-shape {:type :text :id shape-id})
                          (assoc :fills (legacy-fills shape-media)
                                 :position-data [{:x 0 :y 0 :width 1 :height 1
                                                  :fills (legacy-fills glyph-media)}]
                                 :content {:type "root" :children [paragraph-set]}))
        data          (-> data
                          (assoc-in path shape)
                          (update-in [:pages-index page-id :objects uuid/zero :shapes] conj shape-id))
        migration     {:file-id file-id :name legacy-fill-migration}]
    (th/db-delete! :file-migration migration)
    (th/db-update! :file-data {:data (blob/encode data) :backend "db" :storage-object-id nil}
                   {:file-id file-id :id file-id})
    (let [version    (get-payload-version file-id file-id)
          migrated   (bfc/get-file th/*system* file-id :read-only? true :realize? true)
          read-shape (get-in (:data migrated) path)]
      (t/is (= shape-media (get-in read-shape [:fills 0 :fill-image :id])))
      (t/is (= glyph-media (get-in read-shape [:position-data 0 :fills 0 :fill-image :id])))
      (t/is (= text-media (get-in read-shape [:content :children 0 :children 0 :children 0 :fills 0 :fill-image :id])))
      (t/is (= version (get-payload-version file-id file-id)))
      (mark file-id)
      (t/is (nil? (:deleted-at (get-media shape-media))))
      (t/is (nil? (:deleted-at (get-media glyph-media))))
      (t/is (nil? (:deleted-at (get-media text-media))))
      (t/is (some? (:deleted-at (get-media unused))))
      (t/is (= version (get-payload-version file-id file-id)))
      (t/is (nil? (th/db-get :file-migration migration {::db/throw-if-not-exists false}))))))

(t/deftest an-indexed-legacy-fill-in-a-retained-snapshot-keeps-its-media
  (let [profile   (th/create-profile* 1)
        file-id   (create-file 1 profile)
        used      (insert-media file-id)
        unused    (insert-media file-id)
        snap-id   (uuid/next)
        component (uuid/next)
        shape-id  (uuid/next)
        path      [:components component :objects shape-id]
        {:keys [data version migrations]}
        (bfc/get-file th/*system* file-id :migrate? false :realize? true)
        page-id   (first (:pages data))
        shape     (assoc (cts/setup-shape {:type :rect :id shape-id})
                         :fills (legacy-fills used))
        payload   (assoc-in data [:components component]
                            {:id component :name "Component" :path ""
                             :main-instance-id shape-id :main-instance-page page-id
                             :objects {shape-id shape}})
        key       {:file-id file-id :id snap-id}]
    (db/tx-run! th/*system*
                (fn [{:keys [::db/conn]}]
                  (db/insert! conn :file-change
                              (assoc key :kind 1 :revn 1 :created-by "user" :version version
                                     :migrations (db/create-array conn "text" (disj migrations legacy-fill-migration))))
                  (db/insert! conn :file-data (assoc key :type "snapshot" :backend "db" :data (blob/encode payload)))))
    (let [version (get-payload-version file-id snap-id)
          preview (th/command! {::th/type :get-file-snapshot
                                :app.rpc/profile-id (:id profile)
                                :file-id file-id :id snap-id})
          data    (get-in preview [:result :data])]
      (t/is (nil? (:error preview)))
      (t/is (= used (get-in data (conj path :fills 0 :fill-image :id))))
      (t/is (= version (get-payload-version file-id snap-id)))
      (t/is (true? (:indexed (th/run-task! :index-file-data-refs {:file-id file-id :file-data-id snap-id}))))
      (let [coverage (th/db-get :file-data-refs {:file-id file-id :file-data-id snap-id})]
        (t/is (true? (:media-complete coverage)))
        (t/is (= [used] (db/pgarray->vector (:media-ids coverage)))))
      (mark file-id)
      (t/is (nil? (:deleted-at (get-media used))))
      (t/is (some? (:deleted-at (get-media unused))))
      (t/is (= version (get-payload-version file-id snap-id))))))

(t/deftest a-partial-snapshot-does-not-prove-media-is-unused
  (let [file-id (create-file 1 (th/create-profile* 1))
        unused  (insert-media file-id)
        snap-id (uuid/next)
        page-id (uuid/next)
        payload {:pages-index {page-id (th/fragment-pointer file-id (uuid/next) page-id)}}
        params  {:file-id file-id :file-data-id snap-id}]
    (th/insert-history {:file-id file-id :id snap-id :kind 1 :revn 1 :created-by "user"}
                       {:type "snapshot" :data (blob/encode payload)})
    (t/is (th/ex-of-code? (ex/try! (th/run-task! :index-file-data-refs params)) :fragment-not-found))
    (t/is (false? (:media-complete (th/db-get :file-data-refs params))))
    (t/is (= "incomplete-history" (:status (mark file-id))))
    (t/is (nil? (:deleted-at (get-media unused))))))

(t/deftest legacy-fill-extraction-does-not-follow-other-nested-layouts
  (let [fills   (legacy-fills (uuid/next))
        shapes  [{:fills (conj fills {:fill-color "#ffffff"})}
                 {:fills [{:fills fills}]}
                 {:type :rect :content {:type "root" :fills fills}}
                 {:type :text
                  :content {:type "root"
                            :plugin-data {:type "root" :fills fills}
                            :children [{:type "paragraph-set" :fills fills}]}}]
        objects (zipmap (repeatedly uuid/next) shapes)
        root    {:pages-index {(uuid/next) {:objects objects}}}]
    (t/is (= #{} (media-refs/get-snapshot-media-ids root identity)))))
