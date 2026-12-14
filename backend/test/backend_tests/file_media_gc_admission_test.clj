;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.file-media-gc-admission-test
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
  (let [sql (slurp (io/file ".." "operations" "2.21.0-file-media-gc-admission.sql"))]
    (db/tx-run! th/*system*
                (fn [cfg]
                  (db/exec-one! cfg ["SELECT set_config('penpot.media_gc_after_file_id', ?, true),
                                             set_config('penpot.media_gc_through_file_id', ?, true),
                                             set_config('penpot.media_gc_batch_size', '1', true),
                                             set_config('penpot.media_gc_clean_delay', '48 hours', true)"
                                     (str after-id) (str through-id)])
                  (db/exec-one! cfg [sql])))))

(t/deftest admission-resumes-after-a-page-with-no-media-and-keeps-existing-pending-work
  (let [profile   (th/create-profile* 1)
        empty-id  (UUID. 0 1)
        media-id  (UUID. 0 2)
        outside   (UUID. 0 3)
        object-id (uuid/next)]
    (doseq [[n id] (map-indexed vector [empty-id media-id outside])]
      (th/create-file* n {:id id :profile-id (:id profile) :project-id (:default-project-id profile)}))
    (th/db-insert! :storage-object {:id object-id :size 1 :backend "test"})
    (let [row      (th/create-file-media-object* {:file-id media-id :media-id object-id})
          modified (:modified-at (th/db-get :file {:id media-id}))
          deadline (ct/plus modified (ct/duration {:hours 48}))]
      (t/is (= {:scanned 1 :inserted 0 :next-file-id empty-id} (admit-page nil media-id)))
      (t/is (= {:scanned 1 :inserted 1 :next-file-id media-id} (admit-page empty-id media-id)))
      (t/is (= {:scanned 1 :inserted 0 :next-file-id media-id} (admit-page empty-id media-id)))
      (t/is (= deadline (:next-attempt-at (th/db-get :file-gc-pending {:file-id media-id :gc "media"}))))
      (t/is (= 0 (:scanned (admit-page media-id media-id))))
      (t/is (nil? (:deleted-at (th/db-get :file-media-object {:id (:id row)}))))
      (t/is (empty? (th/db-exec! ["SELECT id FROM job"]))))))
