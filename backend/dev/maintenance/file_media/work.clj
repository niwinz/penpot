;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns maintenance.file-media.work
  (:require
   [app.db :as db]
   [maintenance.file-media.source :as src]))

(defn init
  [cfg]
  (db/exec! cfg ["CREATE SCHEMA IF NOT EXISTS penpot_ops"])
  (db/exec! cfg
            ["CREATE UNLOGGED TABLE IF NOT EXISTS penpot_ops.file_media_repair_work (
                run_id text NOT NULL, type text NOT NULL, file_id uuid NOT NULL, id uuid NOT NULL,
                status text NOT NULL, updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                attempts integer NOT NULL DEFAULT 0, last_error_code text, next_attempt_at timestamptz,
                result text, foreign_media_ids uuid[], missing_media_ids uuid[],
                target text, layout text, lower_file_id uuid, upper_file_id uuid, scan_max_file_id uuid,
                scan_type text, cursor_file_id uuid, cursor_id uuid, scanned bigint NOT NULL DEFAULT 0,
                blank_storage_id uuid, max_payload_bytes integer,
                PRIMARY KEY (run_id, type, file_id, id),
                CHECK ((type = 'run' AND file_id = '00000000-0000-0000-0000-000000000000' AND id = file_id
                          AND status IN ('scanning','ready'))
                       OR (type IN ('file','snapshot') AND status IN ('pending','done','skipped','failed')
                          AND (type <> 'file' OR id = file_id)))
              )"])
  (db/exec! cfg
            ["CREATE INDEX IF NOT EXISTS file_media_repair_work_candidate_idx
                ON penpot_ops.file_media_repair_work (run_id, type, file_id, id)
                WHERE status IN ('pending','failed')"]))

(defn check-table
  [cfg]
  (let [{:keys [persistence named-run]}
        (db/exec-one! cfg ["SELECT relpersistence::text AS persistence,
                                    EXISTS (SELECT 1 FROM pg_attribute
                                             WHERE attrelid = pg_class.oid AND attname = 'run_id'
                                               AND atttypid = 'text'::regtype AND NOT attisdropped) AS named_run
                               FROM pg_class WHERE oid = to_regclass('penpot_ops.file_media_repair_work')"])]
    (when-not (and (= "u" persistence) named-run)
      (src/fail :missing-or-incompatible-work-table))))

(defn get-run
  [cfg run-id lock?]
  (or (db/exec-one! cfg [(str "SELECT * FROM penpot_ops.file_media_repair_work
                               WHERE run_id = ? AND type = 'run'"
                              (when lock? " FOR UPDATE NOWAIT"))
                         run-id])
      (src/fail :unknown-or-lost-run)))

(defn verify-run
  [{:keys [adapter target max-payload-bytes]} run]
  (when-not (and (= (:layout adapter) (:layout run))
                 (= target (:target run))
                 (= max-payload-bytes (:max-payload-bytes run)))
    (src/fail :run-context-mismatch))
  run)

(defn begin-run
  [{:keys [adapter target max-payload-bytes] :as cfg}
   {:keys [run-id lower-file-id upper-file-id]}]
  (when (and lower-file-id upper-file-id
             (not (:valid (db/exec-one! cfg ["SELECT ?::uuid <= ?::uuid AS valid"
                                             lower-file-id upper-file-id]))))
    (src/fail :invalid-inventory-range))
  (db/exec! cfg
            ["INSERT INTO penpot_ops.file_media_repair_work
                (run_id, type, file_id, id, status, layout, target, lower_file_id, upper_file_id,
                 scan_max_file_id, scan_type, max_payload_bytes)
              VALUES (?, 'run', '00000000-0000-0000-0000-000000000000',
                      '00000000-0000-0000-0000-000000000000', 'scanning', ?, ?, ?, ?,
                      (SELECT id FROM public.file ORDER BY id DESC LIMIT 1), 'file', ?)
              ON CONFLICT (run_id, type, file_id, id) DO NOTHING"
             run-id (:layout adapter) target lower-file-id upper-file-id max-payload-bytes])
  (let [row (verify-run cfg (get-run cfg run-id true))]
    (when-not (= [lower-file-id upper-file-id] ((juxt :lower-file-id :upper-file-id) row))
      (src/fail :inventory-range-mismatch))))

(defn stage
  [cfg {:keys [run-id]} {:keys [type file-id id]}
   {:keys [error foreign-media-ids missing-media-ids]}]
  (let [conn (::db/conn cfg)]
    (db/exec! cfg
              ["INSERT INTO penpot_ops.file_media_repair_work
                  (run_id, type, file_id, id, status, foreign_media_ids, missing_media_ids, last_error_code)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
               run-id type file-id id (if error "failed" "pending")
               (some->> foreign-media-ids (db/create-array conn "uuid"))
               (some->> missing-media-ids (db/create-array conn "uuid"))
               error])))

(defn checkpoint
  [cfg {:keys [run-id]} {:keys [type file-id id]} scanned]
  (db/exec! cfg ["UPDATE penpot_ops.file_media_repair_work
                    SET scan_type = ?, cursor_file_id = ?, cursor_id = ?, scanned = scanned + ?,
                        updated_at = clock_timestamp(), status = ?
                  WHERE run_id = ? AND type = 'run'"
                 type file-id id scanned (if type "scanning" "ready") run-id]))

(defn bind-blank
  [cfg {:keys [run-id blank-storage-id]} run]
  (when (and (:blank-storage-id run) (not= blank-storage-id (:blank-storage-id run)))
    (src/fail :blank-storage-id-changed))
  (when-not (:blank-storage-id run)
    (db/exec! cfg ["UPDATE penpot_ops.file_media_repair_work SET blank_storage_id = ?
                    WHERE run_id = ? AND type = 'run'"
                   blank-storage-id run-id])))

(defn- selection
  [{:keys [run-id type file-id id]}]
  (cond-> ["WHERE run_id = ? AND type IN ('file','snapshot')" [run-id]]
    type (-> (update 0 str " AND type = ?") (update 1 conj type))
    file-id (-> (update 0 str " AND file_id = ?") (update 1 conj file-id))
    id (-> (update 0 str " AND id = ?") (update 1 conj id))))

(defn claim
  [cfg {:keys [retry-failed started-at] :as options}]
  (let [[where params] (selection options)
        sql (str "SELECT run_id, type, file_id, id FROM penpot_ops.file_media_repair_work " where
                 " AND status IN ('pending','failed')
                   AND (status = 'pending' OR (updated_at < ?
                          AND ((next_attempt_at IS NOT NULL AND next_attempt_at <= clock_timestamp())
                            OR (? AND next_attempt_at IS NULL))))
                   ORDER BY type, file_id, id LIMIT 1 FOR UPDATE SKIP LOCKED")]
    (db/exec-one! cfg (into [sql] (conj params started-at (boolean retry-failed))))))

(defn settle
  [cfg {:keys [run-id type file-id id]} {:keys [error retry outcome]}]
  (db/exec! cfg ["UPDATE penpot_ops.file_media_repair_work
                     SET status = ?, result = ?, last_error_code = ?, attempts = attempts + 1,
                         updated_at = clock_timestamp(),
                         next_attempt_at = CASE WHEN ? THEN clock_timestamp() + interval '30 seconds' END
                   WHERE run_id = ? AND type = ? AND file_id = ? AND id = ?"
                 (cond error "failed" (= outcome "gone") "skipped" :else "done")
                 outcome error (boolean retry) run-id type file-id id]))

(defn summarize
  [cfg options]
  (let [[where params] (selection options)
        rows (db/exec! cfg (into [(str "SELECT status, count(*) AS count
                                         FROM penpot_ops.file_media_repair_work " where " GROUP BY status")]
                                 params))
        counts (into {:pending 0 :failed 0 :done 0 :skipped 0}
                     (map (juxt (comp keyword :status) :count)) rows)]
    (assoc counts :incomplete (pos? (+ (:pending counts) (:failed counts))))))
