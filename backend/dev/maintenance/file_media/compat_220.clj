;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns maintenance.file-media.compat-220
  (:require
   [app.util.blob :as blob]
   [app.util.pointer-map]
   [maintenance.file-media.persist :as persist]))

(def adapter
  {:layout "2.20"
   :snapshot-predicate "label IS NOT NULL"
   :with-owner (fn [file-id f]
                 (with-bindings {(ns-resolve 'app.util.pointer-map '*legacy-file-id*) file-id}
                   (f)))
   :validate-pointer (constantly nil)
   :write-main (fn [cfg target design data]
                 (persist/write-main cfg target design data identity []))
   :write-snapshot (fn [cfg target design data]
                     (persist/write-snapshot cfg target design data
                                             (fn [_ _ data] (blob/encode data))))})
