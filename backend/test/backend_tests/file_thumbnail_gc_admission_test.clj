;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.file-thumbnail-gc-admission-test
  (:require
   [app.common.time :as ct]
   [app.db :as db]
   [backend-tests.helpers :as th]
   [clojure.java.io :as io]
   [clojure.string :as str]
   [clojure.test :as t])
  (:import java.util.UUID))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset)

(defn- get-statements
  []
  (str/split (slurp (io/file ".." "operations" "2.21.0-file-thumbnail-gc-admission.sql"))
             #"-- NEXT STATEMENT:"))

(defn- configure-page
  [cfg after-id size]
  (db/exec-one! cfg ["SELECT set_config('penpot.thumbnail_gc_after_file_id', ?, true),
                            set_config('penpot.thumbnail_gc_batch_size', ?, true)"
                     (str after-id) (str size)]))

(defn- admit-page
  [after-id size]
  (let [[lock-sql admit-sql] (get-statements)]
    (db/tx-run! th/*system*
                (fn [cfg]
                  (configure-page cfg after-id size)
                  (db/exec-one! cfg [lock-sql])
                  (db/exec-one! cfg [(str "--" admit-sql)])))))

(defn- create-file
  [profile n id]
  (th/create-file* n {:id id :profile-id (:id profile) :project-id (:default-project-id profile)})
  (th/db-update! :file {:revn 43} {:id id}))

(defn- insert-thumbnail
  [file-id revn deleted-at]
  (th/db-insert! :file-thumbnail {:file-id file-id :revn revn :deleted-at deleted-at}))

(t/deftest pages-advance-and-retries-preserve-existing-work
  (let [profile  (th/create-profile* 1)
        empty-id (UUID. 0 1)
        file-id  (UUID. 0 2)
        deadline (ct/truncate (ct/in-future "2h") :micros)]
    (create-file profile 1 empty-id)
    (create-file profile 2 file-id)
    (insert-thumbnail file-id 41 nil)
    (insert-thumbnail file-id 42 nil)
    (th/db-insert! :file-gc-pending {:file-id file-id :gc "file-thumbnail" :next-attempt-at deadline})
    (t/is (= {:scanned 1 :inserted 0 :next-file-id empty-id} (admit-page nil 1)))
    (t/is (= {:scanned 1 :inserted 0 :next-file-id file-id} (admit-page empty-id 1)))
    (t/is (= {:scanned 1 :inserted 0 :next-file-id file-id} (admit-page empty-id 1)))
    (t/is (= deadline (:next-attempt-at (th/db-get :file-gc-pending {:file-id file-id :gc "file-thumbnail"}))))
    (t/is (= 0 (:scanned (admit-page file-id 1))))
    (t/is (every? (comp nil? :deleted-at) (th/db-query :file-thumbnail {:file-id file-id})))
    (t/is (empty? (th/db-exec! ["SELECT id FROM job"])))))

(t/deftest candidates-require-two-unmarked-revisions-below-the-correct-boundaries
  (let [profile (th/create-profile* 1)
        ids     (mapv #(UUID. 0 %) (range 1 6))]
    (doseq [[n id] (map-indexed vector ids)]
      (create-file profile n id))
    (insert-thumbnail (ids 0) 42 nil)
    (insert-thumbnail (ids 0) 44 (ct/in-past "1h"))
    (insert-thumbnail (ids 1) 43 nil)
    (insert-thumbnail (ids 1) 44 nil)
    (insert-thumbnail (ids 2) 42 nil)
    (insert-thumbnail (ids 2) 44 nil)
    (insert-thumbnail (ids 3) 40 nil)
    (insert-thumbnail (ids 3) 41 nil)
    (insert-thumbnail (ids 4) 42 nil)
    (insert-thumbnail (ids 4) 43 nil)
    (t/is (= {:scanned 5 :inserted 3 :next-file-id (ids 4)} (admit-page nil 5)))
    (t/is (= (set (subvec ids 2)) (set (map :file-id (th/db-query :file-gc-pending {:gc "file-thumbnail"})))))))

(t/deftest busy-file-aborts-the-entire-page-and-can-be-retried
  (let [profile (th/create-profile* 1)
        first-id (UUID. 0 1)
        busy-id (UUID. 0 2)]
    (create-file profile 1 first-id)
    (create-file profile 2 busy-id)
    (insert-thumbnail first-id 41 nil)
    (insert-thumbnail first-id 42 nil)
    (db/tx-run! th/*system*
                (fn [cfg]
                  (db/exec-one! cfg ["SELECT id FROM file WHERE id = ? FOR UPDATE" busy-id])
                  (t/is (thrown? Exception (admit-page nil 2)))
                  (t/is (empty? (th/db-query :file-gc-pending {:gc "file-thumbnail"})))))
    (t/is (= {:scanned 2 :inserted 1 :next-file-id busy-id} (admit-page nil 2)))))

(t/deftest admission-uses-a-new-snapshot-after-locking
  (let [profile (th/create-profile* 1)
        file-id (UUID. 0 1)
        [lock-sql admit-sql] (get-statements)]
    (create-file profile 1 file-id)
    (insert-thumbnail file-id 41 nil)
    (db/tx-run! th/*system*
                (fn [cfg]
                  (configure-page cfg nil 1)
                  (db/exec-one! cfg [lock-sql])
                  (insert-thumbnail file-id 42 nil)
                  (t/is (= {:scanned 1 :inserted 1 :next-file-id file-id}
                           (db/exec-one! cfg [(str "--" admit-sql)])))))))
