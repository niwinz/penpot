;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.loggers.audit.consumers.file-change
  (:require
   [app.config :as cf]
   [app.db :as db]
   [app.features.file-gc-pending :as pending]
   [app.loggers.audit.consumers :as consumers]
   [app.metrics :as mtx]
   [integrant.core :as ig]))

(defn- make-file-event-xf
  [event-name get-file-id]
  (comp
   (filter #(and (= "backend" (:source %))
                 (= event-name (:name %))))
   (map consumers/decode-row)
   (filter #(= "app" (get-in % [:context :initiator])))
   (map (comp get-file-id :props))
   (filter uuid?)))

(def ^:private xf:saved-file-ids
  (make-file-event-xf "update-file"
                      (fn [{:keys [id outcome]}]
                        (when (contains? #{"saved" "partial"} outcome)
                          id))))

(def ^:private xf:migrated-file-ids
  (comp
   (filter #(and (= "backend" (:source %)) (= "get-file" (:name %))))
   (keep (fn [row]
           ;; Most reads do not migrate. Decode their context only.
           (let [{:keys [context]} (consumers/decode-row (select-keys row [:context]))]
             (when (and (= "app" (:initiator context))
                        (true? (:fragment-gc-needed context)))
               (get-in (consumers/decode-row (select-keys row [:props])) [:props :id])))))
   (filter uuid?)))

(def ^:private xf:purged-snapshot-props
  (comp
   (filter #(and (= "worker" (:source %))
                 (= "action" (:type %))
                 (= "purge-file-snapshot" (:name %))))
   (map consumers/decode-row)
   (map :props)
   (filter (comp uuid? :file-id))))

(defn- process-chunk
  [cfg rows]
  (let [saved        (into #{} xf:saved-file-ids rows)
        purges       (into [] xf:purged-snapshot-props rows)
        fragment-ids (-> saved
                         (into xf:migrated-file-ids rows)
                         (into (map :file-id) purges))
        media-ids    (when (contains? cf/flags :file-media-gc)
                       (-> saved
                           (into (map :file-id) purges)
                           (into (comp (mapcat :media-file-ids) (filter uuid?)) purges)))]
    (doseq [file-id (sort (into fragment-ids media-ids))]
      (when (contains? fragment-ids file-id)
        (pending/register-fragments cfg file-id))
      (when (contains? media-ids file-id)
        (pending/register-media cfg file-id))
      (when (contains? saved file-id)
        (pending/register-file-thumbnail-if-needed cfg file-id)
        (pending/register-object-thumbnail cfg file-id)))
    {:processed (count rows)}))

(def consumer
  {:id      consumers/file-change-refs
   :always  true
   :label   "file-change-refs"
   :process process-chunk})

(defmethod ig/assert-key ::consumer
  [_ cfg]
  (assert (db/pool? (::db/pool cfg)) "expected a valid database pool")
  (assert (mtx/metrics? (::mtx/metrics cfg)) "expected a valid metrics instance"))

(defmethod ig/init-key ::consumer
  [_ cfg]
  (consumers/init cfg consumer))

(defmethod ig/halt-key! ::consumer
  [_ thread]
  (consumers/halt thread))
