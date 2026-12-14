;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.purge-file-media-objects-test
  (:require
   [app.common.exceptions :as ex]
   [app.common.time :as ct]
   [app.common.uuid :as uuid]
   [app.config :as cf]
   [app.db :as db]
   [app.features.file-changes :as fchanges]
   [app.features.file-media-gc :as media-gc]
   [app.jobs :as jobs]
   [app.storage :as sto]
   [app.tasks.purge-storage :as purge-storage]
   [app.util.blob :as blob]
   [backend-tests.helpers :as th]
   [clojure.test :as t]))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset th/clean-storage)

(defn- create-file
  [profile n]
  (:id (th/create-file* n {:profile-id (:id profile)
                           :project-id (:default-project-id profile)})))

(defn- create-object
  [bucket]
  (:id (sto/put-object! (::sto/storage th/*system*)
                        {::sto/content (sto/content (str (uuid/next)))
                         :content-type "application/octet-stream"
                         :bucket bucket})))

(defn- create-media
  [file-id media-id thumbnail-id deadline gc-marked]
  (let [{:keys [id]} (th/create-file-media-object* {:file-id file-id :media-id media-id})]
    (th/db-update! :file-media-object
                   {:thumbnail-id thumbnail-id :deleted-at deadline :gc-marked gc-marked}
                   {:id id})
    id))

(defn- get-media
  [id]
  (th/db-get :file-media-object {:id id} {::db/remove-deleted false}))

(defn- get-touched-at
  [id]
  (:touched-at (th/db-get :storage-object {:id id} {::db/remove-deleted false})))

(defn- submit-purge
  [params]
  (jobs/submit th/*system* {::jobs/name :purge-file-media-objects
                            ::jobs/queue :cron
                            ::jobs/params params}))

(defn- publish-main-media
  [file-id media-id]
  (let [key  {:file-id file-id :id file-id}
        data (blob/decode (:data (th/db-get :file-data key)))]
    (th/db-update! :file-data {:data (blob/encode (assoc data :media {media-id {}}))} key)))

(defn- create-snapshot
  [file-id revn data]
  (let [id (uuid/next)]
    (th/db-insert! :file-change {:file-id file-id :id id :revn revn
                                 :kind fchanges/snapshot-kind :label "snapshot"})
    (th/db-insert! :file-data {:file-id file-id :id id :type "snapshot"
                               :backend "db" :data (blob/encode data)})
    id))

(t/deftest a-claimed-sweep-purges-legacy-pages-with-the-gc-flag-off
  (let [file-id (create-file (th/create-profile* 1) 1)
        blob-id (create-object "file-media-object")
        due     (ct/in-past "1h")
        legacy  (vec (repeatedly 3 #(create-media file-id blob-id nil due false)))
        marked  (create-media file-id blob-id nil due true)
        future  (create-media file-id blob-id nil (ct/in-future "1h") false)
        job-id  (submit-purge {:chunk-size 1})]
    (binding [cf/flags (disj cf/flags :file-media-gc-purge)]
      (let [{:keys [status result]} (th/execute-job th/*system* {:id job-id})]
        (t/is (= "completed" status))
        (t/is (= {:processed 3} result))))
    (t/is (every? (comp nil? get-media) legacy))
    (t/is (true? (:gc-marked (get-media marked))))
    (t/is (some? (get-media future)))
    (t/is (= [job-id] (mapv :id (th/db-exec! ["SELECT id FROM job"]))))))

(t/deftest file-assets-gc-purges-both-thumbnail-types-but-no-media
  (let [file-id   (create-file (th/create-profile* 1) 1)
        due       (ct/in-past "1h")
        media-id  (create-object "file-media-object")
        thumb-id  (create-object "file-thumbnail")
        object-id (create-object "file-object-thumbnail")
        legacy    (create-media file-id media-id nil due false)
        marked    (create-media file-id media-id nil due true)
        file-key  {:file-id file-id :revn 1}
        shape-key {:file-id file-id :object-id "frame-1"}]
    (th/db-insert! :file-thumbnail (assoc file-key :media-id thumb-id :deleted-at due))
    (th/db-insert! :file-tagged-object-thumbnail (assoc shape-key :media-id object-id :deleted-at due))
    (binding [cf/flags (conj cf/flags :file-media-gc-purge)]
      (t/is (= {:processed 2} (th/run-task! :file-assets-gc))))
    (t/is (nil? (th/db-get :file-thumbnail file-key {::db/remove-deleted false})))
    (t/is (nil? (th/db-get :file-tagged-object-thumbnail shape-key {::db/remove-deleted false})))
    (t/is (some? (get-touched-at thumb-id)))
    (t/is (some? (get-touched-at object-id)))
    (t/is (some? (get-media legacy)))
    (t/is (some? (get-media marked)))
    (t/is (nil? (get-touched-at media-id)))))

(t/deftest a-failed-batch-rolls-back-and-later-batches-still-commit
  (let [file-id (create-file (th/create-profile* 1) 1)
        base-id (create-object "file-media-object")
        failed  (create-object "file-media-object")
        first   (create-media file-id base-id nil (ct/in-past "3h") false)
        middle  (create-media file-id failed nil (ct/in-past "2h") false)
        last    (create-media file-id base-id nil (ct/in-past "1h") false)
        touch   purge-storage/touch-released]
    (with-redefs [purge-storage/touch-released
                  (fn [cfg ids]
                    (touch cfg ids)
                    (when (contains? ids failed)
                      (throw (ex-info "storage touch failed" {}))))]
      (t/is (= {:processed 2} (th/run-task! :purge-file-media-objects {:chunk-size 1}))))
    (t/is (nil? (get-media first)))
    (t/is (some? (get-media middle)))
    (t/is (nil? (get-media last)))
    (t/is (nil? (get-touched-at failed)))
    (t/is (= {:processed 1} (th/run-task! :purge-file-media-objects)))
    (t/is (nil? (get-media middle)))
    (t/is (some? (get-touched-at failed)))))

(t/deftest losing-the-attempt-between-batches-leaves-the-next-batch-unchanged
  (let [file-id (create-file (th/create-profile* 1) 1)
        first   (create-media file-id (create-object "file-media-object") nil (ct/in-past "2h") false)
        blob-id (create-object "file-media-object")
        second  (create-media file-id blob-id nil (ct/in-past "1h") false)
        params  {:chunk-size 1}
        job-id  (submit-purge params)
        touch   purge-storage/touch-released]
    (t/is (= job-id (:id (th/claim-job th/*system* job-id))))
    ;; Disable the advisory heartbeat so only the write fence can stop the batch.
    (with-redefs [jobs/heartbeat (constantly nil)
                  purge-storage/touch-released
                  (fn [cfg ids]
                    (touch cfg ids)
                    (db/after-commit #(th/expire-job-attempt job-id)))]
      (let [failure (ex/try! (th/run-claimed-handler th/*system* job-id params))]
        (t/is (= :job-interrupted (:code (ex-data failure))))))
    (t/is (nil? (get-media first)))
    (t/is (some? (get-media second)))
    (t/is (nil? (get-touched-at blob-id)))))

(t/deftest an-interrupted-batch-does-not-continue-the-sweep
  (let [file-id (create-file (th/create-profile* 1) 1)
        blob-id (create-object "file-media-object")
        first   (create-media file-id blob-id nil (ct/in-past "2h") false)
        second  (create-media file-id blob-id nil (ct/in-past "1h") false)
        stops   (InterruptedException. "stop purge")]
    (with-redefs [purge-storage/touch-released (fn [_ _] (throw stops))]
      (t/is (identical? stops (ex/try! (th/run-task! :purge-file-media-objects {:chunk-size 1})))))
    (t/is (some? (get-media first)))
    (t/is (some? (get-media second)))
    (t/is (nil? (get-touched-at blob-id)))))

(t/deftest different-media-ids-sharing-both-blobs-do-not-block-purge
  (let [file-id  (create-file (th/create-profile* 1) 1)
        blob-id  (create-object "file-media-object")
        thumb-id (create-object "file-media-object")
        marked   (create-media file-id blob-id thumb-id (ct/in-past "1h") true)
        sibling  (create-media file-id blob-id thumb-id nil false)]
    (publish-main-media file-id sibling)
    (binding [cf/flags (conj cf/flags :file-media-gc-purge)]
      (t/is (= {:processed 1} (th/run-task! :purge-file-media-objects))))
    (t/is (not= marked sibling))
    (t/is (nil? (get-media marked)))
    (t/is (some? (get-media sibling)))
    (t/is (some? (get-touched-at blob-id)))
    (t/is (some? (get-touched-at thumb-id)))
    (th/run-task! :storage-gc-touched {:skip-delay true})
    (let [storage (::sto/storage th/*system*)
          media   (sto/get-object storage blob-id)
          thumb   (sto/get-object storage thumb-id)]
      (t/is (some? media))
      (t/is (some? thumb))
      (when (and media thumb)
        (t/is (bytes? (sto/get-object-bytes storage media)))
        (t/is (bytes? (sto/get-object-bytes storage thumb)))))))

(t/deftest a-main-use-clears-a-gc-mark-without-touching-storage
  (let [file-id (create-file (th/create-profile* 1) 1)
        blob-id (create-object "file-media-object")
        marked  (create-media file-id blob-id nil (ct/in-past "1h") true)]
    (publish-main-media file-id marked)
    (binding [cf/flags (conj cf/flags :file-media-gc-purge)]
      (t/is (= {:processed 0} (th/run-task! :purge-file-media-objects))))
    (t/is (false? (:gc-marked (get-media marked))))
    (t/is (nil? (:deleted-at (get-media marked))))
    (t/is (nil? (get-touched-at blob-id)))))

(t/deftest an-unproven-scope-keeps-gc-marks-without-reading-main
  (let [profile  (th/create-profile* 1)
        file-id  (create-file profile 1)
        another  (create-file profile 2)
        blob-id  (create-object "file-media-object")
        marked   (create-media file-id blob-id nil (ct/in-past "1h") true)
        deadline (:deleted-at (get-media marked))]
    (publish-main-media another marked)
    (binding [cf/flags (conj cf/flags :file-media-gc-purge)]
      (with-redefs [media-gc/read-main (fn [_ _] (t/is false "unproven scope should not read main"))]
        (t/is (= {:processed 0} (th/run-task! :purge-file-media-objects)))))
    (t/is (true? (:gc-marked (get-media marked))))
    (t/is (= deadline (:deleted-at (get-media marked))))
    (t/is (nil? (get-touched-at blob-id)))))

(t/deftest a-main-rewrite-at-the-same-revision-invalidates-the-sweep-read
  (let [file-id   (create-file (th/create-profile* 1) 1)
        blob-id   (create-object "file-media-object")
        marked    (create-media file-id blob-id nil (ct/in-past "1h") true)
        deadline  (:deleted-at (get-media marked))
        read-main media-gc/read-main]
    (binding [cf/flags (conj cf/flags :file-media-gc-purge)]
      (with-redefs [media-gc/read-main (fn [cfg file-id]
                                         (let [source (read-main cfg file-id)]
                                           (t/is (= #{} (:media-ids source)))
                                           (publish-main-media file-id marked)
                                           source))]
        (t/is (= {:processed 0} (th/run-task! :purge-file-media-objects))))
      (t/is (true? (:gc-marked (get-media marked))))
      (t/is (= deadline (:deleted-at (get-media marked))))
      (t/is (= {:processed 0} (th/run-task! :purge-file-media-objects)))
      (t/is (false? (:gc-marked (get-media marked))))
      (t/is (nil? (:deleted-at (get-media marked)))))
    (t/is (nil? (get-touched-at blob-id)))))

(t/deftest a-fresh-positive-historical-use-clears-only-that-gc-mark
  (let [file-id    (create-file (th/create-profile* 1) 1)
        blob-id    (create-object "file-media-object")
        due        (ct/in-past "1h")
        used       (create-media file-id blob-id nil due true)
        uncertain  (create-media file-id blob-id nil due true)
        deadline   (:deleted-at (get-media uncertain))
        with-scope media-gc/with-locked-scope]
    ;; An unindexed payload makes a negative lookup inconclusive. The positive
    ;; use is indexed after discovery but before the batch enters its write tx.
    (create-snapshot file-id 1 {})
    (binding [cf/flags (conj cf/flags :file-media-gc-purge)]
      (with-redefs [media-gc/with-locked-scope
                    (fn [cfg source f]
                      (let [snapshot-id (create-snapshot file-id 2 {:media {used {}}})]
                        (t/is (:indexed (th/run-task! :index-file-data-refs
                                                      {:file-id file-id :file-data-id snapshot-id}))))
                      (with-scope cfg source f))]
        (t/is (= {:processed 0} (th/run-task! :purge-file-media-objects)))))
    (t/is (false? (:gc-marked (get-media used))))
    (t/is (nil? (:deleted-at (get-media used))))
    (t/is (true? (:gc-marked (get-media uncertain))))
    (t/is (= deadline (:deleted-at (get-media uncertain))))
    (t/is (nil? (get-touched-at blob-id)))))

(t/deftest whole-file-purge-can-win-without-a-second-touch
  (let [file-id   (create-file (th/create-profile* 1) 1)
        blob-id   (create-object "file-media-object")
        due       (ct/in-past "1h")
        marked    (create-media file-id blob-id nil due true)
        read-main media-gc/read-main
        touch     purge-storage/touch-released
        calls     (atom [])]
    (binding [cf/flags (conj cf/flags :file-media-gc-purge)]
      (with-redefs [media-gc/read-main
                    (fn [cfg id]
                      (let [source (read-main cfg id)]
                        (t/is (some? source))
                        (th/db-update! :file {:deleted-at due} {:id id})
                        (t/is (= {:deleted true} (:result (th/run-file-purge id))))
                        source))
                    purge-storage/touch-released
                    (fn [cfg ids]
                      (swap! calls conj ids)
                      (touch cfg ids))]
        (t/is (= {:processed 0} (th/run-task! :purge-file-media-objects)))))
    (t/is (nil? (get-media marked)))
    (t/is (= [#{blob-id}] (mapv set @calls)))))
