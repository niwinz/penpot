;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns maintenance.file-media.compat-221
  (:require
   [app.binfile.common :as bfc]
   [app.common.uuid :as uuid]
   [app.db :as db]
   [app.features.fdata :as fdata]
   [app.util.pointer-map :as pmap]
   [maintenance.file-media.persist :as persist]
   [maintenance.file-media.source :as src]))

(defn- validate-pointer
  [pointer [attr page-id :as path] row]
  (let [meta      (meta pointer)
        attrs     [:kind :page-id]
        identity  (select-keys meta attrs)
        stored    (select-keys (fdata/decode-fragment-metadata (:metadata row)) attrs)
        expected  (cond
                    (and (= attr :components) (= 1 (count path))) {:kind :components}
                    (and (= attr :pages-index) (= 2 (count path)) (uuid? page-id))
                    {:kind :page :page-id page-id})]
    (pmap/validate-metadata (pmap/get-id pointer) meta)
    (when (or (not= identity expected) (and (seq stored) (not= stored expected)))
      (src/fail :fragment-identity-mismatch))))

(defn- write-main
  [cfg {:keys [file-id] :as target} design data]
  (persist/write-main cfg target design data identity [::bfc/preserve-project? true])
  ;; The mechanical rewrite has no redo. Do not certify it as a continuation
  ;; of the old history; a normal save can establish a new base.
  (db/update! cfg :file-branch {:replay-base-revn nil :replay-base-vern nil}
              {:file-id file-id :id uuid/zero} {::db/return-keys false}))

(defn- write-snapshot
  [cfg {:keys [file-id id] :as target} design data]
  (when (:protected
         (db/exec-one! cfg ["SELECT (EXISTS (
                              SELECT 1 FROM public.file_change
                               WHERE file_id = ? AND base_snapshot_id = ?
                            ) OR EXISTS (
                              SELECT 1 FROM public.file_branch
                               WHERE file_id = ? AND parent_change_id = ?
                            )) AS protected" file-id id file-id id]))
    (src/fail :snapshot-is-history-base))
  (persist/write-snapshot cfg target design data fdata/encode-file-data))

(def adapter
  {:layout "2.21"
   :snapshot-predicate "kind = 1"
   :with-owner (fn [_ f] (f))
   :validate-pointer validate-pointer
   :write-main write-main
   :write-snapshot write-snapshot})
