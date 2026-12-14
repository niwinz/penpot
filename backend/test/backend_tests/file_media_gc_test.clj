;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.file-media-gc-test
  (:require
   [app.common.exceptions :as ex]
   [app.common.time :as ct]
   [app.common.uuid :as uuid]
   [app.config :as cf]
   [app.db :as db]
   [app.features.file-media-gc :as media]
   [app.jobs :as jobs]
   [app.util.blob :as blob]
   [backend-tests.helpers :as th]
   [clojure.test :as t]))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset)

(defn- create-file
  [n profile]
  (let [file-id (:id (th/create-file* n {:profile-id (:id profile)
                                         :project-id (:default-project-id profile)}))
        old     (ct/in-past "72h")]
    (th/db-update! :file {:modified-at old} {:id file-id})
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

(defn- get-pending
  [file-id]
  (th/db-get :file-gc-pending {:file-id file-id :gc "media"}))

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

(t/deftest marks-old-media-but-keeps-a-recent-clone-in-an-idle-file
  (let [file-id (create-file 1 (th/create-profile* 1))
        old     (insert-media file-id)
        fresh   (insert-media file-id)]
    (th/db-update! :file-media-object {:created-at (ct/now)} {:id fresh})
    (t/is (= {:status "checked" :candidates 1 :marked 1} (mark file-id)))
    (t/is (:gc-marked (get-media old)))
    (t/is (some? (:deleted-at (get-media old))))
    (t/is (nil? (:deleted-at (get-media fresh))))
    (t/is (ct/is-after? (:next-attempt-at (get-pending file-id)) (ct/now)))))

(t/deftest diagnosis-leaves-an-unused-object-and-its-pending-check-untouched
  (let [file-id (create-file 1 (th/create-profile* 1))
        id      (insert-media file-id)
        pending (get-pending file-id)]
    (binding [cf/flags (-> cf/flags (disj :file-media-gc-mark) (conj :file-media-gc))]
      (t/is (= {:status "diagnostic" :candidates 1 :marked 0}
               (th/run-task! :file-media-gc {:file-id file-id}))))
    (t/is (nil? (:deleted-at (get-media id))))
    (t/is (= pending (get-pending file-id)))))

(t/deftest a-second-file-in-trash-prevents-proving-local-media-scope
  (let [profile (th/create-profile* 1)
        file-id (create-file 1 profile)
        other   (create-file 2 profile)
        id      (insert-media file-id)]
    (th/db-update! :file {:deleted-at (ct/now)} {:id other})
    (t/is (= "unverified-scope" (:status (mark file-id))))
    (t/is (nil? (:deleted-at (get-media id))))
    (t/is (some? (get-pending file-id)))))

(t/deftest a-main-rewrite-at-the-same-revision-does-not-authorize-marks
  (let [file-id (create-file 1 (th/create-profile* 1))
        id      (insert-media file-id)
        read    media/read-main]
    (with-redefs [media/read-main (fn [cfg id]
                                    (let [source (read cfg id)]
                                      (th/db-exec-one! ["UPDATE file_data SET data = data WHERE file_id = ? AND id = ?" id id])
                                      source))]
      (t/is (= "scope-or-version-changed" (:status (mark file-id)))))
    (t/is (nil? (:deleted-at (get-media id))))
    (t/is (some? (get-pending file-id)))
    (t/is (= 1 (:marked (mark file-id))))))

(t/deftest history-protects-the-exact-media-id
  (let [file-id  (create-file 1 (th/create-profile* 1))
        used     (insert-media file-id)
        unused   (insert-media file-id)
        revision (insert-revision file-id used)]
    (t/is (= "incomplete-history" (:status (mark file-id))))
    (t/is (nil? (:deleted-at (get-media unused))))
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

(t/deftest an-undated-revision-without-its-payload-keeps-the-check-pending
  (let [file-id (create-file 1 (th/create-profile* 1))
        id      (insert-media file-id)
        revision (:id (th/db-insert! :file-change {:file-id file-id :kind 2 :revn 1}))]
    (t/is (= "incomplete-history" (:status (mark file-id))))
    (t/is (nil? (:deleted-at (get-media id))))
    (t/is (some? (get-pending file-id)))
    (th/db-update! :file-change {:deleted-at (ct/in-future "1h")} {:file-id file-id :id revision})
    (t/is (= 1 (:marked (mark file-id))))))

(t/deftest marking-does-not-commit-after-its-attempt-aborts
  (let [file-id (create-file 1 (th/create-profile* 1))
        id      (insert-media file-id)
        params  {:file-id file-id}
        job-id  (jobs/submit th/*system* {::jobs/name :file-media-gc ::jobs/params params})
        read    media/read-main]
    (t/is (= job-id (:id (th/claim-job th/*system* job-id))))
    (binding [cf/flags (conj cf/flags :file-media-gc :file-media-gc-mark)]
      (with-redefs [media/read-main (fn [cfg id]
                                      (let [source (read cfg id)]
                                        (th/db-update! :job {:status "aborted"} {:id job-id})
                                        source))]
        (let [failure (ex/try! (th/run-claimed-handler th/*system* job-id params))]
          (t/is (= :interrupt (:type (ex-data failure)))))))
    (t/is (nil? (:deleted-at (get-media id))))
    (t/is (some? (get-pending file-id)))))
