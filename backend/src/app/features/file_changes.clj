;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.features.file-changes
  "`file_change.kind` identifies a snapshot or a revision. The label is a name, not a type.

  A snapshot stores the state of a file at a point in time. Its payload
  lives in `file_data`. A revision records either commits from a save or
  the history row that establishes a base.")

(def sql:unreferenced-snapshot
  "NOT EXISTS (SELECT 1 FROM file_branch b
                WHERE b.file_id = c.file_id AND b.branch_point_id = c.id)
   AND NOT EXISTS (SELECT 1 FROM file_change r
                    WHERE r.file_id = c.file_id AND r.base_source_change_id = c.id)")

(def snapshot-kind
  "The kind of a snapshot row."
  1)

(def revision-kind
  "The kind of a revision row."
  2)
