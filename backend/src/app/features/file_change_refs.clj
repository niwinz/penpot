;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.features.file-change-refs
  (:require
   [app.common.exceptions :as ex]
   [app.common.logging :as l]
   [app.db :as db]
   [app.features.fdata :as fdata]
   [app.features.file-change-media-refs :as media]
   [app.features.file-changes :as fchanges]
   [app.util.pointer-map :as pmap]))

(def ^:private sql:history-source
  ;; Snapshots may have a legacy payload. Only canonical revisions count.
  (str "FROM file_change c
        LEFT JOIN file_data fd ON (fd.file_id = c.file_id
                                  AND fd.id = c.id
                                  AND fd.type = CASE c.kind
                                    WHEN " fchanges/snapshot-kind " THEN 'snapshot'
                                    WHEN " fchanges/revision-kind " THEN 'revision'
                                  END)
        WHERE c.file_id = ?
          AND (c.kind = " fchanges/snapshot-kind " OR fd.id IS NOT NULL)
          AND NOT EXISTS (
            SELECT 1 FROM file_change_refs r
             WHERE r.file_id = c.file_id AND r.file_change_id = c.id
          )"))

(def ^:private sql:get-file-change-for-indexing
  (str "SELECT c.id, c.file_id, c.kind,
               CASE WHEN fd.id IS NULL THEN c.data END AS legacy_data,
               fd.data, COALESCE(fd.backend, 'legacy-db') AS backend, fd.storage_object_id
        " sql:history-source " AND c.id = ?"))

(def ^:private sql:insert-refs
  ;; Take the row lock only at publication, not during the payload read.
  ;; When a concurrent purge won, the locking SELECT yields no row; when
  ;; this insert wins, the FK removes its result with the source.
  "INSERT INTO file_change_refs (file_id, file_change_id, fragment_ids, media_ids)
   SELECT c.file_id, c.id, ?::uuid[], ?::uuid[]
     FROM file_change c
    WHERE c.file_id = ? AND c.id = ?
      FOR KEY SHARE OF c
   ON CONFLICT (file_id, file_change_id) DO NOTHING
   RETURNING file_change_id")

(defn- get-fragment-content
  [cfg file-id change-id fragment-file-id fragment-id]
  ;; A PointerMap retains its initial empty map when its loader returns nil.
  ;; Check the stored content before handing it to the pointer.
  (let [content (try
                  (fdata/load-pointer cfg fragment-file-id fragment-id)
                  (catch clojure.lang.ExceptionInfo cause
                    (let [{:keys [type code]} (ex-data cause)]
                      (if (and (= :internal type) (= :fragment-not-found code))
                        (do
                          (l/wrn :hint "snapshot fragment not found while indexing references"
                                 :code code
                                 :file-id file-id
                                 :change-id change-id
                                 :fragment-id fragment-id
                                 :fragment-file-id fragment-file-id)
                          {})
                        (throw cause)))))]
    (when-not (map? content)
      (ex/raise :type :internal
                :code :invalid-fragment-payload
                :hint "fragment content must be a map"
                :file-id fragment-file-id
                :fragment-id fragment-id))
    content))

(defn- resolve-fragment
  [load-fragment value]
  (if (pmap/pointer-map? value)
    (let [id       (pmap/get-id value)
          metadata (meta value)]
      (pmap/validate-metadata id metadata)
      (load-fragment (:file-id metadata) id))
    value))

(defn- get-snapshot-refs
  [cfg {:keys [file-id id] :as source}]
  (let [file-data (fdata/resolve-file-data cfg source)]
    (when (fdata/has-payload? file-data)
      (let [{:keys [data]} (fdata/decode-file-data cfg file-data)]
        (when-not (map? data)
          (ex/raise :type :internal
                    :code :invalid-snapshot-payload
                    :hint "snapshot payload is not a map"
                    :file-id file-id
                    :id id))
        (let [fragment-ids  (fdata/get-used-pointer-ids data)
              load-fragment (partial get-fragment-content cfg file-id id)
              media-ids     (binding [pmap/*load-fn* load-fragment]
                              (media/get-snapshot-media-ids data (partial resolve-fragment load-fragment)))]
          {:fragment-ids fragment-ids :media-ids media-ids})))))

(defn- get-revision-refs
  [cfg source]
  {:fragment-ids []
   :media-ids (->> (fdata/resolve-file-data cfg source)
                   (fdata/decode-file-data cfg)
                   :data
                   (media/get-revision-media-ids))})

(defn index-change
  "Index fragment and media references from a snapshot or canonical revision.
  Returns true only if a coverage row was inserted. A confirmed absent
  snapshot fragment contributes no media; fragment IDs from the unresolved
  root are unchanged. Malformed payloads and other read errors propagate
  without publishing coverage."
  [{:keys [::db/conn] :as cfg} file-id change-id]
  (boolean
   (when-let [{:keys [kind] :as source} (db/exec-one! cfg [sql:get-file-change-for-indexing file-id change-id])]
     (when-let [{:keys [fragment-ids media-ids]} (if (= kind fchanges/snapshot-kind)
                                                   (get-snapshot-refs cfg source)
                                                   (get-revision-refs cfg source))]
       (db/exec-one! conn [sql:insert-refs
                           (db/create-array conn "uuid" fragment-ids)
                           (db/create-array conn "uuid" media-ids)
                           file-id change-id])))))

(defn plan-missing-change-ids
  "Plan a scan of uncovered snapshot and canonical revision IDs, including marked rows."
  [cfg file-id]
  (db/plan cfg [(str "SELECT c.id " sql:history-source) file-id]))

(defn get-missing-change-ids
  "Return up to `limit` uncovered snapshot and canonical revision IDs in UUID order."
  [cfg file-id limit & {:keys [after-id]}]
  (let [sql (str "SELECT c.id " sql:history-source
                 (when after-id " AND c.id > ?")
                 " ORDER BY c.id LIMIT ?")]
    (->> (if after-id
           (db/exec! cfg [sql file-id after-id limit])
           (db/exec! cfg [sql file-id limit]))
         (mapv :id))))
