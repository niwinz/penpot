;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARIA SL

(ns backend-tests.file-snapshots-gc-test
  (:require
   [app.common.time :as ct]
   [app.common.uuid :as uuid]
   [app.db :as db]
   [app.features.file-changes :as fchanges]
   [backend-tests.helpers :as th]
   [clojure.test :as t]))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset)

(defn- create-file
  [profile n]
  (:id (th/create-file* n {:profile-id (:id profile)
                           :project-id (:default-project-id profile)})))

(defn- get-jobs
  []
  (th/db-query :job {:name "purge-file-snapshot"}))

(t/deftest schedules-only-due-snapshots-by-complete-identity
  (let [profile  (th/create-profile* 1)
        file-a   (create-file profile 1)
        file-b   (create-file profile 2)
        due      (uuid/next)
        later    (uuid/next)
        revision (uuid/next)
        now      (ct/truncate (ct/now) :millisecond)]
    ;; Equal deadlines are due, even for an unlabelled snapshot. Identical
    ;; snapshot IDs in different partitions must not suppress one another.
    (th/insert-history {:file-id file-a :id due :kind fchanges/snapshot-kind :revn 1 :deleted-at now})
    (th/insert-history {:file-id file-b :id due :kind fchanges/snapshot-kind :revn 1 :deleted-at now})
    (th/insert-history {:file-id file-a :id later :kind fchanges/snapshot-kind
                        :revn 2 :deleted-at (ct/plus now "1h")}
                       {:type "snapshot" :deleted-at now})
    (th/insert-history {:file-id file-a :id revision :kind fchanges/revision-kind
                        :revn 1 :label "Named revision" :deleted-at now})
    (binding [ct/*clock* (ct/fixed-clock now)]
      (th/run-task! :file-snapshots-gc)
      (th/run-task! :file-snapshots-gc))
    (let [jobs (get-jobs)]
      (t/is (= 2 (count jobs)))
      (t/is (every? :exclusive jobs))
      (t/is (= #{(str file-a "/" due) (str file-b "/" due)} (into #{} (map :label) jobs)))
      (t/is (= #{{:file-id (str file-a) :snapshot-id (str due)}
                 {:file-id (str file-b) :snapshot-id (str due)}}
               (into #{} (map (comp db/decode-json-pgobject :params)) jobs))))
    (t/is (= 8 (count (th/db-exec! ["SELECT id FROM file_change WHERE file_id IN (?, ?)" file-a file-b]))))
    (t/is (some? (th/db-get :file-data {:file-id file-a :id later} {::db/remove-deleted false})))
    (t/is (empty? (th/db-query :audit-log {:source "worker"})))))

(t/deftest a-terminal-job-does-not-hide-a-still-expired-snapshot
  (let [file-id (create-file (th/create-profile* 1) 1)
        past    (ct/in-past "1h")
        failed  (uuid/next)
        aborted (uuid/next)]
    (th/insert-history {:file-id file-id :id failed :kind fchanges/snapshot-kind :deleted-at past :revn 1})
    (th/insert-history {:file-id file-id :id aborted :kind fchanges/snapshot-kind :deleted-at past :revn 2})
    (th/run-task! :file-snapshots-gc)
    (th/db-update! :job {:status "failed"} {:name "purge-file-snapshot" :label (str file-id "/" failed)})
    (th/db-update! :job {:status "aborted"} {:name "purge-file-snapshot" :label (str file-id "/" aborted)})
    (th/run-task! :file-snapshots-gc)
    (t/is (= {[(str file-id "/" failed) "failed"] 1
              [(str file-id "/" failed) "new"] 1
              [(str file-id "/" aborted) "aborted"] 1
              [(str file-id "/" aborted) "new"] 1}
             (frequencies (map (juxt :label :status) (get-jobs)))))))

(t/deftest schedules-unreferenced-snapshots-but-not-marked-branch-or-base-dependencies
  (let [file-id (create-file (th/create-profile* 1) 1)
        due     (ct/in-past "1h")
        origin  (:id (th/insert-history {:file-id file-id :kind fchanges/snapshot-kind
                                         :revn 1 :deleted-at due}))
        other   (:id (th/insert-history {:file-id file-id :kind fchanges/snapshot-kind
                                         :revn 2 :deleted-at due}))
        base    (th/db-get :file-change {:file-id file-id :branch-id uuid/zero
                                         :revn 0 :kind fchanges/revision-kind})]
    (th/db-insert! :file-branch {:file-id file-id :id (uuid/next) :name "Draft" :revn 1 :vern 0
                                 :branch-point-id origin :deleted-at due})
    (th/db-update! :file-change {:deleted-at due} {:file-id file-id :id (:id base)})
    (th/db-update! :file-change {:deleted-at due} {:file-id file-id :id (:base-source-change-id base)})
    (t/is (= {:scheduled 1} (th/run-task! :file-snapshots-gc)))
    (t/is (= [(str file-id "/" other)] (mapv :label (get-jobs))))))
