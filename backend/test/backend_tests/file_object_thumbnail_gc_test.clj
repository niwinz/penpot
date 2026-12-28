;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.file-object-thumbnail-gc-test
  (:require
   [app.common.thumbnails :as thumbnails]
   [app.common.time :as ct]
   [app.common.uuid :as uuid]
   [app.config :as cf]
   [app.db :as db]
   [app.features.fdata :as fdata]
   [app.features.file-object-thumbnail-gc :as object-gc]
   [app.jobs :as jobs]
   [app.rpc :as-alias rpc]
   [app.storage :as sto]
   [app.tasks.file-object-thumbnail-gc :as object-task]
   [app.util.blob :as blob]
   [app.worker.runner :as runner]
   [backend-tests.helpers :as th]
   [clojure.string :as str]
   [clojure.test :as t]
   [integrant.core :as ig])
  (:import [com.zaxxer.hikari HikariConfig HikariDataSource]
           [java.time Clock ZoneOffset]))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset th/clean-storage)

(defn- create-file
  [profile n]
  (let [file-id (:id (th/create-file* n {:profile-id (:id profile)
                                         :project-id (:default-project-id profile)}))]
    (th/db-update! :file {:modified-at (ct/in-past "72h")} {:id file-id})
    file-id))

(defn- write-main
  [file-id pages]
  (th/db-update! :file-data {:backend "db" :storage-object-id nil
                             :data (blob/encode {:pages (vec (keys pages)) :pages-index pages})}
                 {:file-id file-id :id file-id}))

(defn- create-storage
  []
  (:id (sto/put-object! (::sto/storage th/*system*)
                        {::sto/content (sto/content (str (uuid/next)))
                         :content-type "application/octet-stream"
                         :bucket "file-object-thumbnail"})))

(defn- insert-thumbnail
  [file-id object-id tag storage-id & [attrs]]
  (let [key {:file-id file-id :object-id object-id :tag tag}]
    (th/db-insert! :file-tagged-object-thumbnail
                   (merge key {:media-id storage-id :created-at (ct/in-past "72h")} attrs))
    key))

(defn- get-thumbnail
  [key]
  (th/db-get :file-tagged-object-thumbnail key {::db/remove-deleted false}))

(defn- register-check
  [file-id deadline]
  (th/db-insert! :file-gc-pending {:file-id file-id :gc "object-thumbnail"
                                   :next-attempt-at deadline}))

(defn- get-check
  [file-id]
  (th/db-get :file-gc-pending {:file-id file-id :gc "object-thumbnail"}))

(defn- submit-job
  [file-id]
  (jobs/submit th/*system* {::jobs/name :file-object-thumbnail-gc
                            ::jobs/params {:file-id file-id}}))

(defn- run-check
  [file-id]
  (th/execute-job th/*system* {:id (submit-job file-id)}))

(t/deftest claimed-job-releases-single-connection-before-fragment-heartbeats
  (let [file-id  (create-file (th/create-profile* 1) 1)
        page-id  (uuid/next)
        fragment (uuid/next)
        shape    (uuid/next)
        storage  (create-storage)
        kept     (insert-thumbnail file-id (thumbnails/fmt-object-id file-id page-id shape "frame") "frame" storage)
        absent   (insert-thumbnail file-id (thumbnails/fmt-object-id file-id page-id (uuid/next) "frame") "frame" storage)
        parent   ^HikariDataSource th/*pool*
        config   (HikariConfig.)
        beats    (atom 0)]
    (th/db-insert! :file-data {:file-id file-id :id fragment :type "fragment" :backend "db"
                               :data (blob/encode {:objects {shape {:id shape :type :rect}}})})
    (write-main file-id {page-id (th/fragment-pointer file-id fragment page-id)})
    (register-check file-id (ct/in-past "1h"))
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
      (let [cfg        (assoc th/*system* ::db/pool pool)
            job-id     (submit-job file-id)
            job        (th/claim-job th/*system* job-id)
            runner-cfg (assoc-in cfg [::jobs/defs :file-object-thumbnail-gc]
                                 (ig/init-key ::object-task/job-def cfg))]
        (#'runner/run-job runner-cfg job
                          {:heartbeat-sink (fn [_]
                                             ;; Check that the only connection is free at each checkpoint.
                                             (db/exec-one! cfg ["SELECT 1"])
                                             (swap! beats inc)
                                             true)})
        (t/is (pos? @beats))
        (t/is (= "completed" (:status (jobs/get-job th/*system* job-id))))
        (t/is (nil? (:deleted-at (get-thumbnail kept))))
        (t/is (some? (:deleted-at (get-thumbnail absent))))
        (t/is (nil? (get-check file-id)))))))

(t/deftest offload-during-fragment-read-invalidates-main-tuple
  (let [file-id  (create-file (th/create-profile* 1) 1)
        page-id  (uuid/next)
        fragment (uuid/next)
        row      (insert-thumbnail file-id (thumbnails/fmt-object-id file-id page-id (uuid/next) "frame")
                                   "frame" (create-storage))
        resolve  fdata/resolve-file-data
        offloaded (atom false)]
    (th/db-insert! :file-data {:file-id file-id :id fragment :type "fragment" :backend "db"
                               :data (blob/encode {:objects {}})})
    (write-main file-id {page-id (th/fragment-pointer file-id fragment page-id)})
    (register-check file-id (ct/in-past "1h"))
    (let [check (get-check file-id)]
      (with-redefs [fdata/resolve-file-data
                    (fn [cfg source]
                      (let [result (resolve cfg source)]
                        (when (and (= fragment (:id source))
                                   (compare-and-set! offloaded false true))
                          (t/is (pos? (:offloaded (th/run-task! :offload-file-data {:file-id file-id})))))
                        result))]
        (t/is (= "completed" (:status (run-check file-id)))))
      (t/is @offloaded)
      (t/is (= "storage" (:backend (th/db-get :file-data {:file-id file-id :id file-id}))))
      (t/is (= check (get-check file-id)))
      (t/is (nil? (:deleted-at (get-thumbnail row)))))))

(t/deftest main-read-uses-the-caller-transaction
  (let [file-id (create-file (th/create-profile* 1) 1)
        page-id (uuid/next)
        shape   (uuid/next)]
    (write-main file-id {page-id {:objects {}}})
    (db/tx-run! {::db/pool th/*pool* ::db/rollback true}
                (fn [cfg]
                  (db/update! cfg :file-data
                              {:data (blob/encode {:pages [page-id]
                                                   :pages-index {page-id {:objects {shape {}}}}})}
                              {:file-id file-id :id file-id})
                  (t/is (= #{shape} (get-in (object-gc/get-main cfg file-id)
                                            [:page-objects page-id])))))
    (t/is (= #{} (get-in (object-gc/get-main th/*system* file-id)
                         [:page-objects page-id])))))

(t/deftest marks-only-canonical-absent-shapes-and-preserves-other-rows
  (let [profile  (th/create-profile* 1)
        file-id  (create-file profile 1)
        other    (create-file profile 2)
        page-id  #uuid "aaaaaaaa-aaaa-4aaa-aaaa-aaaaaaaaaaaa"
        present  (uuid/next)
        absent   (uuid/next)
        storage  (create-storage)
        date     (ct/truncate (ct/in-past "2h") :micros)
        frame-id (thumbnails/fmt-object-id file-id page-id absent "frame")
        frame    (insert-thumbnail file-id frame-id "frame" storage)
        comp     (insert-thumbnail file-id (thumbnails/fmt-object-id file-id page-id absent "component") "component" storage)
        kept-f   (insert-thumbnail file-id (thumbnails/fmt-object-id file-id page-id present "frame") "frame" storage)
        kept-c   (insert-thumbnail file-id (thumbnails/fmt-object-id file-id page-id present "component") "component" storage)
        mismatch (insert-thumbnail file-id frame-id "component" storage)
        unknown  (insert-thumbnail file-id (thumbnails/fmt-object-id file-id page-id absent "other") "other" storage)
        malformed (insert-thumbnail file-id (str frame-id "/extra") "frame" storage)
        invalid  (insert-thumbnail file-id "not-a-uuid/broken/id/frame" "frame" storage)
        noncanonical (insert-thumbnail file-id (str file-id "/" (str/upper-case (str page-id)) "/" absent "/frame") "frame" storage)
        cross    (insert-thumbnail file-id (thumbnails/fmt-object-id other page-id absent "frame") "frame" storage)
        no-page  (insert-thumbnail file-id (thumbnails/fmt-object-id file-id (uuid/next) present "frame") "frame" storage)
        otherrow (insert-thumbnail other frame-id "frame" storage)
        dated    (insert-thumbnail file-id (thumbnails/fmt-object-id file-id page-id (uuid/next) "frame")
                                   "frame" storage {:deleted-at date})]
    (write-main file-id {page-id {:objects {present {:id present :type :rect}}}})
    (register-check file-id (ct/in-past "1h"))
    (th/db-insert! :file-gc-pending {:file-id file-id :gc "media" :next-attempt-at (ct/in-past "1h")})
    (binding [cf/flags (disj cf/flags :file-media-gc :feature-fdata-pointer-map)]
      (t/is (= "completed" (:status (run-check file-id)))))
    (t/is (some? (:deleted-at (get-thumbnail frame))))
    (t/is (some? (:deleted-at (get-thumbnail comp))))
    (t/is (nil? (:deleted-at (get-thumbnail kept-f))))
    (t/is (nil? (:deleted-at (get-thumbnail kept-c))))
    (t/is (nil? (:deleted-at (get-thumbnail mismatch))))
    (t/is (nil? (:deleted-at (get-thumbnail unknown))))
    (t/is (nil? (:deleted-at (get-thumbnail malformed))))
    (t/is (nil? (:deleted-at (get-thumbnail invalid))))
    (t/is (nil? (:deleted-at (get-thumbnail noncanonical))))
    (t/is (nil? (:deleted-at (get-thumbnail cross))))
    (t/is (some? (:deleted-at (get-thumbnail no-page))))
    (t/is (nil? (:deleted-at (get-thumbnail otherrow))))
    (t/is (= date (:deleted-at (get-thumbnail dated))))
    (t/is (nil? (get-check file-id)))
    (t/is (some? (th/db-get :file-gc-pending {:file-id file-id :gc "media"})))))

(t/deftest young-uploads-defer-to-the-later-of-created-and-updated
  (let [file-id (create-file (th/create-profile* 1) 1)
        page-id (uuid/next)
        storage (create-storage)
        now     (th/get-db-time)
        updated (ct/minus now (ct/duration "47h"))
        created (ct/minus now (ct/duration "46h"))
        delay   (ct/duration "48h")
        old     (insert-thumbnail file-id (thumbnails/fmt-object-id file-id page-id (uuid/next) "frame") "frame" storage)
        young   (insert-thumbnail file-id (thumbnails/fmt-object-id file-id page-id (uuid/next) "frame")
                                  "frame" storage {:updated-at updated})
        younger (insert-thumbnail file-id (thumbnails/fmt-object-id file-id page-id (uuid/next) "component")
                                  "component" storage {:created-at created})]
    (write-main file-id {page-id {:objects {}}})
    (register-check file-id (ct/in-past "1h"))
    (with-redefs [cf/get-file-clean-delay (constantly delay)]
      (t/is (= "completed" (:status (run-check file-id)))))
    (t/is (some? (:deleted-at (get-thumbnail old))))
    (t/is (nil? (:deleted-at (get-thumbnail young))))
    (t/is (nil? (:deleted-at (get-thumbnail younger))))
    (t/is (= (ct/plus updated delay) (:next-attempt-at (get-check file-id))))))

(t/deftest a-recent-file-defers-all-marks
  (let [file-id (create-file (th/create-profile* 1) 1)
        page-id (uuid/next)
        row     (insert-thumbnail file-id (thumbnails/fmt-object-id file-id page-id (uuid/next) "frame")
                                  "frame" (create-storage))
        now     (th/get-db-time)
        delay   (ct/duration "48h")]
    (write-main file-id {page-id {:objects {}}})
    (th/db-update! :file {:modified-at now} {:id file-id})
    (register-check file-id (ct/in-past "1h"))
    (with-redefs [cf/get-file-clean-delay (constantly delay)]
      (run-check file-id))
    (t/is (nil? (:deleted-at (get-thumbnail row))))
    (t/is (= (ct/plus now delay) (:next-attempt-at (get-check file-id))))))

(t/deftest future-check-and-trash-preserve-the-row-and-check
  (let [profile (th/create-profile* 1)
        file-id (create-file profile 1)
        page-id (uuid/next)
        row     (insert-thumbnail file-id (thumbnails/fmt-object-id file-id page-id (uuid/next) "frame")
                                  "frame" (create-storage))]
    (write-main file-id {page-id {:objects {}}})
    (register-check file-id (ct/in-future "1h"))
    (let [check (get-check file-id)]
      (run-check file-id)
      (t/is (= check (get-check file-id)))
      (t/is (nil? (:deleted-at (get-thumbnail row)))))
    (th/db-update! :file-gc-pending {:next-attempt-at (ct/in-past "1h")}
                   {:file-id file-id :gc "object-thumbnail"})
    (th/db-update! :project {:deleted-at (ct/in-future "1h")} {:id (:default-project-id profile)})
    (let [check (get-check file-id)]
      (run-check file-id)
      (t/is (= check (get-check file-id)))
      (t/is (nil? (:deleted-at (get-thumbnail row)))))))

(t/deftest missing-canonical-main-keeps-the-check
  (let [file-id (create-file (th/create-profile* 1) 1)
        page-id (uuid/next)
        row     (insert-thumbnail file-id (thumbnails/fmt-object-id file-id page-id (uuid/next) "frame")
                                  "frame" (create-storage))]
    (register-check file-id (ct/in-past "1h"))
    (th/db-delete! :file-data {:file-id file-id :id file-id})
    (let [check (get-check file-id)]
      (run-check file-id)
      (t/is (= check (get-check file-id)))
      (t/is (nil? (:deleted-at (get-thumbnail row)))))))

(t/deftest fragmented-page-protects-its-shapes
  (let [file-id     (create-file (th/create-profile* 1) 1)
        page-id     (uuid/next)
        fragment-id (uuid/next)
        shape-id    (uuid/next)
        storage     (create-storage)
        kept        (insert-thumbnail file-id (thumbnails/fmt-object-id file-id page-id shape-id "component")
                                      "component" storage)
        absent      (insert-thumbnail file-id (thumbnails/fmt-object-id file-id page-id (uuid/next) "frame")
                                      "frame" storage)]
    (th/db-insert! :file-data {:file-id file-id :id fragment-id :type "fragment" :backend "db"
                               :data (blob/encode {:objects {shape-id {:id shape-id :type :rect}}})})
    (write-main file-id {page-id (th/fragment-pointer file-id fragment-id page-id)})
    (register-check file-id (ct/in-past "1h"))
    (t/is (= "completed" (:status (run-check file-id))))
    (t/is (nil? (:deleted-at (get-thumbnail kept))))
    (t/is (some? (:deleted-at (get-thumbnail absent))))
    (t/is (nil? (get-check file-id)))))

(t/deftest matching-fragment-row-identity-allows-a-check
  (let [file-id  (create-file (th/create-profile* 1) 1)
        page-id  (uuid/next)
        fragment (uuid/next)
        row      (insert-thumbnail file-id (thumbnails/fmt-object-id file-id page-id (uuid/next) "frame")
                                   "frame" (create-storage))]
    (th/db-insert! :file-data {:file-id file-id :id fragment :type "fragment" :backend "db"
                               :metadata (db/json {:kind :page :page-id page-id})
                               :data (blob/encode {:objects {}})})
    (write-main file-id {page-id (th/fragment-pointer file-id fragment page-id)})
    (register-check file-id (ct/in-past "1h"))
    (t/is (= "completed" (:status (run-check file-id))))
    (t/is (some? (:deleted-at (get-thumbnail row))))
    (t/is (nil? (get-check file-id)))))

(t/deftest missing-page-fragment-cannot-authorize-any-mark
  (let [file-id (create-file (th/create-profile* 1) 1)
        page-id (uuid/next)
        row     (insert-thumbnail file-id (thumbnails/fmt-object-id file-id page-id (uuid/next) "frame")
                                  "frame" (create-storage))]
    (write-main file-id {page-id (th/fragment-pointer file-id (uuid/next) page-id)})
    (register-check file-id (ct/in-past "1h"))
    (let [check (get-check file-id)]
      (run-check file-id)
      (t/is (= check (get-check file-id)))
      (t/is (nil? (:deleted-at (get-thumbnail row)))))))

(t/deftest foreign-page-pointer-cannot-authorize-any-mark
  (let [profile  (th/create-profile* 1)
        file-id  (create-file profile 1)
        other-id (create-file profile 2)
        page-id  (uuid/next)
        fragment (uuid/next)
        row      (insert-thumbnail file-id (thumbnails/fmt-object-id file-id page-id (uuid/next) "frame")
                                   "frame" (create-storage))]
    (th/db-insert! :file-data {:file-id other-id :id fragment :type "fragment" :backend "db"
                               :data (blob/encode {:objects {}})})
    (write-main file-id {page-id (th/fragment-pointer other-id fragment page-id)})
    (register-check file-id (ct/in-past "1h"))
    (let [check (get-check file-id)]
      (t/is (= "failed" (:status (run-check file-id))))
      (t/is (= check (get-check file-id)))
      (t/is (nil? (:deleted-at (get-thumbnail row)))))))

(t/deftest pointer-for-a-different-page-cannot-authorize-any-mark
  (let [file-id  (create-file (th/create-profile* 1) 1)
        page-id  (uuid/next)
        fragment (uuid/next)
        row      (insert-thumbnail file-id (thumbnails/fmt-object-id file-id page-id (uuid/next) "frame")
                                   "frame" (create-storage))]
    (th/db-insert! :file-data {:file-id file-id :id fragment :type "fragment" :backend "db"
                               :data (blob/encode {:objects {}})})
    (write-main file-id {page-id (th/fragment-pointer file-id fragment (uuid/next))})
    (register-check file-id (ct/in-past "1h"))
    (let [check (get-check file-id)]
      (t/is (= "failed" (:status (run-check file-id))))
      (t/is (= check (get-check file-id)))
      (t/is (nil? (:deleted-at (get-thumbnail row)))))))

(t/deftest fragment-row-for-a-different-page-cannot-authorize-any-mark
  (let [file-id  (create-file (th/create-profile* 1) 1)
        page-id  (uuid/next)
        fragment (uuid/next)
        row      (insert-thumbnail file-id (thumbnails/fmt-object-id file-id page-id (uuid/next) "frame")
                                   "frame" (create-storage))]
    (th/db-insert! :file-data {:file-id file-id :id fragment :type "fragment" :backend "db"
                               :metadata (db/json {:kind :page :page-id (uuid/next)})
                               :data (blob/encode {:objects {}})})
    (write-main file-id {page-id (th/fragment-pointer file-id fragment page-id)})
    (register-check file-id (ct/in-past "1h"))
    (let [check (get-check file-id)]
      (t/is (= "failed" (:status (run-check file-id))))
      (t/is (= check (get-check file-id)))
      (t/is (nil? (:deleted-at (get-thumbnail row)))))))

(t/deftest missing-listed-page-cannot-authorize-any-mark
  (let [file-id (create-file (th/create-profile* 1) 1)
        page-id (uuid/next)
        row     (insert-thumbnail file-id (thumbnails/fmt-object-id file-id page-id (uuid/next) "frame")
                                  "frame" (create-storage))]
    (th/db-update! :file-data {:backend "db" :data (blob/encode {:pages [page-id] :pages-index {}})}
                   {:file-id file-id :id file-id})
    (register-check file-id (ct/in-past "1h"))
    (let [check (get-check file-id)]
      (t/is (= "failed" (:status (run-check file-id))))
      (t/is (= check (get-check file-id)))
      (t/is (nil? (:deleted-at (get-thumbnail row)))))))

(t/deftest a-lost-attempt-does-not-commit-marks-or-acknowledge
  (let [file-id (create-file (th/create-profile* 1) 1)
        page-id (uuid/next)
        row     (insert-thumbnail file-id (thumbnails/fmt-object-id file-id page-id (uuid/next) "frame")
                                  "frame" (create-storage))
        protect jobs/protect-attempt]
    (write-main file-id {page-id {:objects {}}})
    (register-check file-id (ct/in-past "1h"))
    (let [check  (get-check file-id)
          job-id (submit-job file-id)]
      (with-redefs [jobs/protect-attempt
                    (fn [cfg id]
                      (when (= job-id id)
                        (th/db-update! :job {:status "aborted"} {:id id}))
                      (protect cfg id))]
        (t/is (= "interrupted" (:status (th/execute-job th/*system* {:id job-id})))))
      (t/is (= check (get-check file-id)))
      (t/is (nil? (:deleted-at (get-thumbnail row)))))))

(t/deftest a-main-rewrite-without-a-revision-change-preserves-the-check
  (let [file-id (create-file (th/create-profile* 1) 1)
        page-id (uuid/next)
        shape   (uuid/next)
        row     (insert-thumbnail file-id (thumbnails/fmt-object-id file-id page-id shape "frame")
                                  "frame" (create-storage))
        read    object-gc/get-main]
    (write-main file-id {page-id {:objects {}}})
    (register-check file-id (ct/in-past "1h"))
    (let [check (get-check file-id)
          revn  (:revn (th/db-get :file {:id file-id}))]
      (with-redefs [object-gc/get-main
                    (fn [cfg id]
                      (let [source (read cfg id)]
                        (write-main file-id {page-id {:objects {shape {:id shape :type :rect}}}})
                        source))]
        (t/is (= "completed" (:status (run-check file-id)))))
      (t/is (= revn (:revn (th/db-get :file {:id file-id}))))
      (t/is (= check (get-check file-id)))
      (t/is (nil? (:deleted-at (get-thumbnail row)))))))

(t/deftest a-thumbnail-published-after-the-main-read-keeps-its-new-deadline
  (let [profile (th/create-profile* 1)
        file-id (create-file profile 1)
        page-id (uuid/next)
        id      (thumbnails/fmt-object-id file-id page-id (uuid/next) "frame")
        row     (insert-thumbnail file-id id "frame" (create-storage))
        read    object-gc/get-main]
    (write-main file-id {page-id {:objects {}}})
    (register-check file-id (ct/in-past "1h"))
    (with-redefs [object-gc/get-main
                  (fn [cfg id]
                    (let [source (read cfg id)
                          upload (th/multipart-command!
                                  {::th/type :create-file-object-thumbnail
                                   ::rpc/profile-id (:id profile)
                                   :file-id file-id
                                   :object-id (:object-id row)
                                   :tag "frame"
                                   :media {:filename "sample.jpg"
                                           :size 7923
                                           :path (th/tempfile "backend_tests/test_files/sample2.jpg")
                                           :mtype "image/jpeg"}})]
                      (t/is (th/success? upload))
                      source))]
      (t/is (= "completed" (:status (run-check file-id)))))
    (t/is (nil? (:deleted-at (get-thumbnail row))))
    (t/is (ct/is-after? (:next-attempt-at (get-check file-id)) (ct/now)))))

(t/deftest a-slow-thumbnail-upload-gets-a-full-delay-after-publication
  (let [profile (th/create-profile* 1)
        file-id (create-file profile 1)
        page-id (uuid/next)
        id      (thumbnails/fmt-object-id file-id page-id (uuid/next) "frame")
        row     (insert-thumbnail file-id id "frame" (create-storage))
        start   (th/get-db-time)
        finish  (ct/plus start (ct/duration "49h"))
        now     (atom start)
        clock   (proxy [Clock] []
                  (getZone [] ZoneOffset/UTC)
                  (withZone [_] this)
                  (instant [] @now))
        put     sto/put-object!]
    (binding [ct/*clock* clock]
      (with-redefs [sto/put-object! (fn [& args]
                                      (let [result (apply put args)]
                                        (reset! now finish)
                                        result))]
        (t/is (th/success?
               (th/multipart-command!
                {::th/type :create-file-object-thumbnail
                 ::rpc/profile-id (:id profile)
                 :file-id file-id :object-id id :tag "frame"
                 :media {:filename "sample.jpg"
                         :size 7923
                         :path (th/tempfile "backend_tests/test_files/sample2.jpg")
                         :mtype "image/jpeg"}})))))
    (t/is (= finish (:updated-at (get-thumbnail row))))
    (t/is (= (ct/plus finish (cf/get-file-clean-delay))
             (:next-attempt-at (get-check file-id))))))

(t/deftest failure-after-mark-rolls-back-the-dates-and-pending
  (let [file-id (create-file (th/create-profile* 1) 1)
        page-id (uuid/next)
        row     (insert-thumbnail file-id (thumbnails/fmt-object-id file-id page-id (uuid/next) "frame")
                                  "frame" (create-storage))
        delete  db/delete!]
    (write-main file-id {page-id {:objects {}}})
    (register-check file-id (ct/in-past "1h"))
    (let [check (get-check file-id)]
      (with-redefs [db/delete! (fn [conn table & args]
                                 (if (= :file-gc-pending table)
                                   (throw (ex-info "simulated failure" {}))
                                   (apply delete conn table args)))]
        (t/is (= "failed" (:status (run-check file-id)))))
      (t/is (= check (get-check file-id)))
      (t/is (nil? (:deleted-at (get-thumbnail row)))))))

(t/deftest scans-beyond-preserved-and-marked-rows
  (let [file-id (create-file (th/create-profile* 1) 1)
        page-id (uuid/next)
        storage (create-storage)
        present (uuid/next)
        delay   (ct/duration "48h")
        young-at (ct/truncate (ct/in-past "1h") :micros)
        kept    (insert-thumbnail file-id (thumbnails/fmt-object-id file-id page-id present "frame") "frame" storage)
        absent  (insert-thumbnail file-id (thumbnails/fmt-object-id file-id page-id (uuid/next) "frame") "frame" storage)
        young   (insert-thumbnail file-id (thumbnails/fmt-object-id file-id page-id (uuid/next) "frame")
                                  "frame" storage {:created-at young-at})]
    (dotimes [n 110]
      (insert-thumbnail file-id (format "unknown-%03d" n) "aaa" storage
                        (when (even? n) {:deleted-at (ct/in-past "1h")})))
    (write-main file-id {page-id {:objects {present {:id present :type :rect}}}})
    (register-check file-id (ct/in-past "1h"))
    (with-redefs [cf/get-file-clean-delay (constantly delay)]
      (t/is (= "completed" (:status (run-check file-id)))))
    (t/is (nil? (:deleted-at (get-thumbnail kept))))
    (t/is (some? (:deleted-at (get-thumbnail absent))))
    (t/is (nil? (:deleted-at (get-thumbnail young))))
    (t/is (= (ct/plus young-at delay) (:next-attempt-at (get-check file-id))))))

(t/deftest a-publication-during-a-scan-preserves-the-new-signal
  (let [profile (th/create-profile* 1)
        file-id (create-file profile 1)
        page-id (uuid/next)
        storage (create-storage)
        row     (insert-thumbnail file-id (thumbnails/fmt-object-id file-id page-id (uuid/next) "frame")
                                  "frame" storage)
        exec    db/exec!
        once    (atom false)]
    (write-main file-id {page-id {:objects {}}})
    (register-check file-id (ct/in-past "1h"))
    (with-redefs [db/exec!
                  (fn [cfg sql & args]
                    (let [result (apply exec cfg sql args)]
                      (when (and (string? (first sql))
                                 (str/includes? (first sql) "ORDER BY tag, object_id LIMIT")
                                 (compare-and-set! once false true))
                        (t/is (th/success?
                               (th/multipart-command!
                                {::th/type :create-file-object-thumbnail
                                 ::rpc/profile-id (:id profile)
                                 :file-id file-id :object-id (:object-id row) :tag "frame"
                                 :media {:filename "sample.jpg" :size 7923
                                         :path (th/tempfile "backend_tests/test_files/sample2.jpg")
                                         :mtype "image/jpeg"}}))))
                      result))]
      (t/is (= "completed" (:status (run-check file-id)))))
    (t/is @once)
    (t/is (nil? (:deleted-at (get-thumbnail row))))
    (t/is (ct/is-after? (:next-attempt-at (get-check file-id)) (ct/now)))))

(t/deftest a-publication-behind-the-cursor-is-revisited
  (let [profile (th/create-profile* 1)
        file-id (create-file profile 1)
        page-id (uuid/next)
        storage (create-storage)
        rows    (mapv (fn [n]
                        (let [shape (uuid/parse (format "00000000-0000-4000-8000-%012d" n))]
                          (insert-thumbnail file-id (thumbnails/fmt-object-id file-id page-id shape "frame")
                                            "frame" storage)))
                      (range 105))
        first-row (first rows)
        exec    db/exec!
        once    (atom false)]
    (write-main file-id {page-id {:objects {}}})
    (register-check file-id (ct/in-past "1h"))
    (with-redefs [db/exec!
                  (fn [cfg sql & args]
                    (let [result (apply exec cfg sql args)]
                      (when (and (string? (first sql))
                                 (str/includes? (first sql) "AND (tag, object_id) >")
                                 (compare-and-set! once false true))
                        (t/is (th/success?
                               (th/multipart-command!
                                {::th/type :create-file-object-thumbnail
                                 ::rpc/profile-id (:id profile)
                                 :file-id file-id :object-id (:object-id first-row) :tag "frame"
                                 :media {:filename "sample.jpg" :size 7923
                                         :path (th/tempfile "backend_tests/test_files/sample2.jpg")
                                         :mtype "image/jpeg"}}))))
                      result))]
      (t/is (= "completed" (:status (run-check file-id)))))
    (t/is @once)
    (t/is (nil? (:deleted-at (get-thumbnail first-row))))
    (t/is (ct/is-after? (:next-attempt-at (get-check file-id)) (ct/now)))
    (th/db-update! :file-tagged-object-thumbnail {:updated-at (ct/in-past "72h")} first-row)
    (th/db-update! :file-gc-pending {:next-attempt-at (ct/in-past "1h")}
                   {:file-id file-id :gc "object-thumbnail"})
    (t/is (= "completed" (:status (run-check file-id))))
    (t/is (some? (:deleted-at (get-thumbnail first-row))))
    (t/is (nil? (get-check file-id)))))

(t/deftest candidate-dates-are-rechecked-under-the-file-lock
  (let [file-id (create-file (th/create-profile* 1) 1)
        page-id (uuid/next)
        row     (insert-thumbnail file-id (thumbnails/fmt-object-id file-id page-id (uuid/next) "frame")
                                  "frame" (create-storage))
        updated (ct/truncate (ct/in-past "1h") :micros)
        delay   (ct/duration "48h")
        exec    db/exec!
        once    (atom false)]
    (write-main file-id {page-id {:objects {}}})
    (register-check file-id (ct/in-past "1h"))
    (with-redefs [cf/get-file-clean-delay (constantly delay)
                  db/exec! (fn [cfg sql & args]
                             (let [result (apply exec cfg sql args)]
                               (when (and (string? (first sql))
                                          (str/includes? (first sql) "ORDER BY tag, object_id LIMIT")
                                          (compare-and-set! once false true))
                                 (th/db-update! :file-tagged-object-thumbnail {:updated-at updated} row))
                               result))]
      (t/is (= "completed" (:status (run-check file-id)))))
    (t/is @once)
    (t/is (nil? (:deleted-at (get-thumbnail row))))
    (t/is (= (ct/plus updated delay) (:next-attempt-at (get-check file-id))))))
