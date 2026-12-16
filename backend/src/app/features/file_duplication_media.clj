;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.features.file-duplication-media
  (:require
   [app.common.exceptions :as ex]
   [app.common.files.media-refs :as media]
   [app.common.uuid :as uuid]
   [app.features.file-media-availability :as availability]))

(defn- reject-unavailable-media
  []
  (ex/raise :type :validation
            :code :duplicate-media-unavailable
            :hint "a duplicate image is unavailable"))

(defn- media-id
  [id]
  (or (media/parse-id id)
      (reject-unavailable-media)))

(defn get-reference-ids
  [data]
  (let [ids (volatile! #{})]
    (media/map-references
     data
     (fn [{:keys [id] :as image}]
       (when (some? id)
         (vswap! ids conj (media-id id)))
       image)
     (fn [entries]
       (doseq [[id entry] entries]
         (let [id (media-id id)]
           (when-not (= id (media-id (:id entry)))
             (reject-unavailable-media))
           (vswap! ids conj id)))
       entries))
    @ids))

(defn get-media-rows
  [cfg references lock]
  (availability/get-media-rows cfg (into #{} cat (vals references)) lock reject-unavailable-media))

(defn get-foreign-owners
  [references rows]
  (let [owners (into {} (map (juxt :id :file-id)) rows)]
    (into #{}
          (mapcat (fn [[file-id ids]]
                    (remove #{file-id} (map owners ids))))
          references)))

(defn check-owners
  [owners can-read-source?]
  (doseq [owner (sort owners)]
    (when-not (can-read-source? owner)
      (reject-unavailable-media))))

(defn get-object-plan
  [cfg rows lock]
  (availability/get-object-plan cfg rows rows lock reject-unavailable-media))

(defn probe-objects
  [cfg plan]
  (availability/probe-objects cfg plan reject-unavailable-media))

(defn revalidate-plan
  [preflight plan]
  (availability/revalidate-plan preflight plan reject-unavailable-media))

(defn prepare-copy
  "Give this destination its own media IDs and reuse the verified storage bytes.
   Return the remapped file and the rows to insert after it."
  [{:keys [id data] :as file} timestamp plan ids]
  (let [copies  (into {}
                      (map (fn [source-id]
                             (let [{:keys [thumbnail-id] :as row} (get-in plan [:media source-id])]
                               [source-id (assoc row :id (uuid/next) :file-id id
                                                 :created-at timestamp
                                                 :thumbnail-id (when (get (:objects plan) thumbnail-id)
                                                                 thumbnail-id))])))
                      (sort ids))
        data    (media/map-references
                 data
                 (fn [{:keys [id] :as image}]
                   (if-some [id id]
                     (assoc image :id (:id (get copies (media-id id))))
                     image))
                 (fn [entries]
                   (reduce-kv
                    (fn [result id entry]
                      (let [row (get copies (media-id id))]
                        (assoc result (:id row)
                               (cond-> (merge entry (select-keys row [:id :file-id :media-id :thumbnail-id]))
                                 (nil? (:thumbnail-id row)) (dissoc :thumbnail-id)))))
                    (empty entries)
                    entries)))]
    [(assoc file :data data) (vals copies)]))
