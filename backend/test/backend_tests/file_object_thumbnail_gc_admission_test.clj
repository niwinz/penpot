;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.file-object-thumbnail-gc-admission-test
  (:require
   [app.common.time :as ct]
   [app.common.uuid :as uuid]
   [app.db :as db]
   [backend-tests.helpers :as th]
   [clojure.java.io :as io]
   [clojure.test :as t])
  (:import java.util.UUID))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset)

(defn- admit-page
  [after-id through-id]
  (let [sql (slurp (io/file ".." "operations" "2.21.0-file-object-thumbnail-gc-admission.sql"))]
    (db/tx-run! th/*system*
                (fn [cfg]
                  (db/exec-one! cfg ["SELECT set_config('penpot.object_thumbnail_gc_after_file_id', ?, true),
                                             set_config('penpot.object_thumbnail_gc_through_file_id', ?, true),
                                             set_config('penpot.object_thumbnail_gc_batch_size', '1', true),
                                             set_config('penpot.object_thumbnail_gc_clean_delay', '48 hours', true)"
                                     (str after-id) (str through-id)])
                  (db/exec-one! cfg [sql])))))

(t/deftest admission-advances-empty-pages-and-preserves-existing-checks
  (let [profile (th/create-profile* 1)
        empty-id (UUID. 0 1)
        file-id (UUID. 0 2)
        storage-id (uuid/next)]
    (th/create-file* 1 {:id empty-id :profile-id (:id profile) :project-id (:default-project-id profile)})
    (th/create-file* 2 {:id file-id :profile-id (:id profile) :project-id (:default-project-id profile)})
    (th/db-insert! :storage-object {:id storage-id :size 1 :backend "test"})
    (th/db-insert! :file-tagged-object-thumbnail {:file-id file-id :object-id "object"
                                                  :tag "frame" :media-id storage-id})
    (let [modified (:modified-at (th/db-get :file {:id file-id}))
          deadline (ct/plus modified (ct/duration "48h"))]
      (t/is (= {:scanned 1 :inserted 0 :next-file-id empty-id} (admit-page nil file-id)))
      (t/is (= {:scanned 1 :inserted 1 :next-file-id file-id} (admit-page empty-id file-id)))
      (t/is (= {:scanned 1 :inserted 0 :next-file-id file-id} (admit-page empty-id file-id)))
      (t/is (= deadline (:next-attempt-at (th/db-get :file-gc-pending {:file-id file-id :gc "object-thumbnail"}))))
      (t/is (= 0 (:scanned (admit-page file-id file-id))))
      (t/is (empty? (th/db-exec! ["SELECT id FROM job"]))))))

(t/deftest admission-retries-an-entire-locked-page
  (let [profile (th/create-profile* 1)
        file-id (UUID. 0 1)
        storage-id (uuid/next)]
    (th/create-file* 1 {:id file-id :profile-id (:id profile) :project-id (:default-project-id profile)})
    (th/db-insert! :storage-object {:id storage-id :size 1 :backend "test"})
    (th/db-insert! :file-tagged-object-thumbnail {:file-id file-id :object-id "object"
                                                  :tag "frame" :media-id storage-id})
    (db/tx-run! th/*system*
                (fn [cfg]
                  (db/exec-one! cfg ["SELECT id FROM file WHERE id = ? FOR UPDATE" file-id])
                  (t/is (thrown? Exception (admit-page nil file-id)))
                  (t/is (nil? (th/db-get :file-gc-pending {:file-id file-id :gc "object-thumbnail"})))))
    (t/is (= {:scanned 1 :inserted 1 :next-file-id file-id} (admit-page nil file-id)))))
