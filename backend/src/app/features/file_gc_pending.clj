;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.features.file-gc-pending
  (:require
   [app.common.time :as ct]
   [app.config :as cf]
   [app.db :as db]))

(defn get-fragment-deadline
  [file]
  (ct/plus (:modified-at file) (cf/get-file-clean-delay)))

(defn- register
  [cfg file-id gc deadline]
  (db/exec-one! cfg ["INSERT INTO file_gc_pending (file_id, gc, next_attempt_at)
                      VALUES (?, ?, ?)
                      ON CONFLICT (file_id, gc) DO UPDATE
                        SET next_attempt_at = greatest(file_gc_pending.next_attempt_at,
                                                       excluded.next_attempt_at)"
                     file-id gc deadline]))

(defn register-fragments
  "Register a fragment check in the audit cursor transaction."
  [cfg file-id]
  ;; A busy file must abort the cursor chunk, not discard its signal.
  (when-let [file (db/exec-one! cfg ["SELECT modified_at FROM file WHERE id = ? FOR SHARE NOWAIT"
                                     file-id])]
    ;; Use a fresh snapshot after locking the file. Already marked rows
    ;; are the purge scheduler's work, even when pointer maps are disabled.
    (when (:present (db/exec-one! cfg ["SELECT EXISTS (
                                         SELECT 1 FROM file_data
                                          WHERE file_id = ? AND type = 'fragment' AND deleted_at IS NULL
                                       ) AS present" file-id]))
      (register cfg file-id "fragments" (get-fragment-deadline file)))))

(defn- register-media-deadline
  [cfg file-id deadline]
  (db/exec-one! cfg ["INSERT INTO file_gc_pending (file_id, gc, next_attempt_at)
                      VALUES (?, 'media', ?)
                      ON CONFLICT (file_id, gc) DO UPDATE
                        SET next_attempt_at = greatest(file_gc_pending.next_attempt_at,
                                                       excluded.next_attempt_at),
                            media_after_id = NULL,
                            media_main_xid = NULL,
                            media_main_tid = NULL,
                            media_age_cutoff = NULL,
                            media_clean_delay = NULL,
                            media_young_deadline = NULL"
                     file-id deadline]))

(defn register-media
  "Register a media check. An attachment may also set its own inactivity floor."
  ([cfg file-id] (register-media cfg file-id nil))
  ([cfg file-id attached-at]
   (when (contains? cf/flags :file-media-gc)
     (when-let [{:keys [modified-at]} (db/exec-one! cfg ["SELECT modified_at FROM file WHERE id = ? FOR SHARE NOWAIT"
                                                         file-id])]
       (when (:present (db/exec-one! cfg ["SELECT EXISTS (
                                            SELECT 1 FROM file_media_object
                                             WHERE file_id = ? AND deleted_at IS NULL
                                          ) AS present" file-id]))
         (let [start (if (and attached-at (ct/is-after? attached-at modified-at))
                       attached-at
                       modified-at)]
           (register-media-deadline cfg file-id (ct/plus start (cf/get-file-clean-delay)))))))))
