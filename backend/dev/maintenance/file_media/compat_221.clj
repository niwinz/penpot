;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns maintenance.file-media.compat-221
  (:require
   [app.binfile.common :as bfc]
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

(def adapter
  {:layout "2.21"
   :snapshot-predicate "kind = 1"
   :with-owner (fn [_ f] (f))
   :validate-pointer validate-pointer
   :write-main (fn [cfg target design data]
                 (persist/write-main cfg target design data
                                     (fn [{:keys [vern revn] :as file}]
                                       (bfc/with-catch-up-boundary file
                                         {:kind "restore" :vern vern :revn revn}))
                                     [::bfc/preserve-project? true]))
   :write-snapshot (fn [cfg target design data]
                     (persist/write-snapshot cfg target design data fdata/encode-file-data))})
