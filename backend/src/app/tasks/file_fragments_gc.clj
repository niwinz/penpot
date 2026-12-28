;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.tasks.file-fragments-gc
  "Mark unreferenced fragments in one file without reading its payloads."
  (:require
   [app.common.schema :as sm]
   [app.common.time :as ct]
   [app.config :as cf]
   [app.db :as db]
   [app.features.deletion-model :as deletion-model]
   [app.features.file-gc-pending :as pending]
   [app.features.file-lifecycle :as lifecycle]
   [app.jobs :as jobs]
   [integrant.core :as ig]))

(def ^:private mark-limit 100)

(def ^:private sql:lock-live-file
  "SELECT f.modified_at
     FROM file AS f
     JOIN project AS p ON p.id = f.project_id
     JOIN team AS t ON t.id = p.team_id
    WHERE f.id = ? AND f.deleted_at IS NULL AND p.deleted_at IS NULL AND t.deleted_at IS NULL
      FOR UPDATE OF f SKIP LOCKED")

(def ^:private sql:has-coverage
  "WITH target AS (SELECT ?::uuid AS file_id)
   SELECT EXISTS (
     SELECT 1 FROM file_data AS d JOIN target AS t USING (file_id)
      WHERE d.id = t.file_id AND d.type = 'main' AND d.deleted_at IS NULL
   ) AND NOT EXISTS (
     SELECT 1 FROM file_change AS c JOIN target USING (file_id)
      WHERE c.kind = 1 AND NOT EXISTS (
        SELECT 1 FROM file_data AS d
         WHERE d.file_id = c.file_id AND d.id = c.id AND d.type = 'snapshot'
      )
   ) AND NOT EXISTS (
     SELECT 1 FROM file_data AS d JOIN target USING (file_id)
      WHERE d.type IN ('main', 'snapshot', 'revision') AND NOT EXISTS (
        SELECT 1 FROM file_data_refs AS r WHERE r.file_id = d.file_id AND r.file_data_id = d.id
      )
   ) AS covered")

(def ^:private sql:get-unreferenced
  "SELECT d.id FROM file_data AS d
    WHERE d.file_id = ? AND d.type = 'fragment' AND d.deleted_at IS NULL
      AND NOT EXISTS (
        SELECT 1 FROM file_data_refs AS r
         WHERE r.file_id = d.file_id AND d.id = ANY(r.fragment_ids)
      )
    ORDER BY d.id
    LIMIT ?")

(defn- check-file
  [{:keys [::db/conn] :as cfg} file-id]
  ;; Keep each transaction short; a full batch retains its pending row.
  (db/exec-one! conn ["SET LOCAL statement_timeout = '1s'"])
  (db/exec-one! conn ["SET LOCAL lock_timeout = '1s'"])
  (when-let [file (db/exec-one! conn [sql:lock-live-file file-id])]
    (let [where    {:file-id file-id :gc "fragments"}
          check    (db/get* cfg :file-gc-pending where)
          deadline (pending/get-fragment-deadline file)]
      (when check
        (if (ct/is-after? deadline (ct/now))
          (db/update! cfg :file-gc-pending {:next-attempt-at deadline} where)
          (let [{:keys [team-id]} (lifecycle/lock-live-file-path conn file-id :maintenance)]
            (deletion-model/lock-team-visibility conn team-id)
            (when (and (not (deletion-model/profile-root-hidden-team? conn team-id))
                       (:covered (db/exec-one! conn [sql:has-coverage file-id])))
              (let [candidates (db/exec! conn [sql:get-unreferenced file-id (inc mark-limit)])]
                (when-let [job-id jobs/*job-id*]
                  (jobs/protect-attempt cfg job-id))
                (when (seq candidates)
                  (db/exec-one! conn ["UPDATE file_data SET deleted_at = now()
                                       WHERE file_id = ? AND id = ANY(?::uuid[])
                                         AND type = 'fragment' AND deleted_at IS NULL"
                                      file-id (db/create-array conn "uuid" (map :id (take mark-limit candidates)))]))
                ;; The file lock also excludes signals until commit, so a
                ;; complete check cannot acknowledge a newer registration.
                (when (<= (count candidates) mark-limit)
                  (db/delete! cfg :file-gc-pending where)))))))))
  nil)

(def ^:private schema:params [:map {:closed true} [:file-id ::sm/uuid]])

(defmethod ig/assert-key ::job-def
  [_ cfg]
  (assert (db/pool? (::db/pool cfg)) "expected a valid database pool"))

(defmethod ig/init-key ::job-def
  [_ cfg]
  {::jobs/name      :file-fragments-gc
   ::jobs/schema    schema:params
   ::jobs/handler   (fn [_ {:keys [file-id]}]
                      (when (contains? cf/flags :feature-fdata-pointer-map)
                        (db/tx-run! cfg check-file file-id)))
   ::jobs/decoder   (sm/decoder schema:params sm/json-transformer)
   ::jobs/validator (sm/validator schema:params)})
