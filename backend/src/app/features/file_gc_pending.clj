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
      (db/exec-one! cfg ["INSERT INTO file_gc_pending (file_id, gc, next_attempt_at)
                          VALUES (?, 'fragments', ?)
                          ON CONFLICT (file_id, gc) DO UPDATE
                            SET next_attempt_at = greatest(file_gc_pending.next_attempt_at,
                                                           excluded.next_attempt_at)"
                         file-id (get-fragment-deadline file)]))))
