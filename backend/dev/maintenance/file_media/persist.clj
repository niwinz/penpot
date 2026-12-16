;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns maintenance.file-media.persist
  (:require
   [app.binfile.common :as bfc]
   [app.common.files.migrations :as fmg]
   [app.db :as db]
   [app.features.fdata :as fdata]
   [maintenance.file-media.source :as src]))

(defn- next-vern
  [old]
  (let [value (rand-int Integer/MAX_VALUE)]
    (if (= value old) (recur old) value)))

(defn write-main
  [cfg {:keys [file-id]} {:keys [payload-row metadata]} data boundary opts]
  (let [file    (bfc/get-file cfg file-id :include-deleted? true :load-data? false)
        ;; Older roots can represent their applied migrations only as a version.
        ;; Translate that baseline as the normal reader does, without applying
        ;; pending migrations or changing the stored version.
        version (or (:version file) (:version data))
        applied (or (not-empty (:migrations file))
                    (when (and (integer? version) (pos? version))
                      (not-empty (fmg/generate-migrations-from-version version)))
                    (src/fail :missing-migrations))
        updated (-> file
                    (assoc :data data
                           :metadata metadata
                           :migrations applied
                           :storage-object-id (:storage-object-id payload-row))
                    (update :revn inc)
                    (update :vern next-vern)
                    (boundary))]
    (fdata/with-pointers cfg
      (when-not (:written (apply bfc/update-file! cfg updated opts))
        (src/fail :main-write-not-confirmed)))
    ;; The ordinary main writer publishes live data and uses file.modified_at.
    ;; Keep any independent logical dates of the previously locked payload.
    (db/exec-one! cfg ["UPDATE public.file_data SET deleted_at = ?, modified_at = ?
                        WHERE file_id = ? AND id = ? AND type = 'main'
                          AND (deleted_at, modified_at) IS DISTINCT FROM (?, ?)"
                       (:deleted-at payload-row) (:modified-at payload-row)
                       file-id file-id (:deleted-at payload-row) (:modified-at payload-row)])))

(defn write-snapshot
  [cfg {:keys [file-id id]} {:keys [payload-row metadata]} data encode]
  (let [params (cond-> (assoc (select-keys payload-row
                                           [:created-at :modified-at :deleted-at :storage-object-id])
                              :file-id file-id :id id :type "snapshot"
                              :storage-object-id (:storage-object-id payload-row)
                              :data (encode cfg file-id data))
                 (some? metadata) (assoc :metadata metadata))]
    (when-not (:written (fdata/upsert! cfg params))
      (src/fail :snapshot-write-not-confirmed))))
