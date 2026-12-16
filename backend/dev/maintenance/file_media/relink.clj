;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns maintenance.file-media.relink
  (:require
   [app.common.files.media-refs :as media]
   [app.common.uuid :as uuid]
   [app.db :as db]
   [app.storage :as sto]
   [app.storage.impl :as impl]
   [datoteka.fs :as fs]
   [maintenance.file-media.source :as src])
  (:import
   (java.io ByteArrayInputStream InputStream)
   (java.nio.file Files LinkOption NoSuchFileException Path)
   (java.nio.file.attribute BasicFileAttributes)
   (javax.imageio ImageIO)
   (javax.imageio.stream MemoryCacheImageInputStream)))

(defn- confirm-file
  [storage object]
  (let [backend (impl/resolve-backend storage (:backend object))
        ^Path root (fs/path (:app.storage.fs/directory backend))
        ^Path path (sto/get-object-path storage object)
        attrs      (make-array LinkOption 0)]
    ;; A missing or inaccessible mount must not look like a missing thumbnail.
    (when-not (.isDirectory ^BasicFileAttributes (Files/readAttributes root BasicFileAttributes attrs))
      (src/fail :unavailable-storage-directory))
    (try
      (when-not (.isRegularFile ^BasicFileAttributes (Files/readAttributes path BasicFileAttributes attrs))
        (src/fail :invalid-storage-file))
      true
      (catch NoSuchFileException _
        (Files/readAttributes root BasicFileAttributes attrs)
        false))))

(defn- image-object
  [storage id]
  (when-let [object (sto/get-object storage id)]
    (when-not (= "file-media-object" (or (:bucket (meta object)) "file-media-object"))
      (src/fail :unexpected-image-bucket))
    (when (or (not (contains? #{:fs :assets-fs} (:backend object)))
              (confirm-file storage object))
      (try
        (with-open [^InputStream input (or (sto/get-object-data storage object)
                                           (src/fail :unreadable-image))]
          (when (= -1 (.read input))
            (src/fail :empty-image))
          object)
        (catch clojure.lang.ExceptionInfo cause
          (when-not (= :object-not-found (:code (ex-data cause)))
            (throw cause)))))))

(defn- lock-objects
  [cfg ids]
  (doseq [bulk (partition-all 1000 (sort-by str ids))]
    (db/exec! cfg ["SELECT id FROM public.storage_object WHERE id = ANY(?) ORDER BY id FOR SHARE"
                   (db/create-array (::db/conn cfg) "uuid" bulk)])))

(defn- lock-blank-reference
  [cfg id]
  (when-not (db/exec-one! cfg ["SELECT id FROM public.file_media_object
                                WHERE media_id = ? AND deleted_at IS NULL
                                ORDER BY id LIMIT 1 FOR SHARE" id])
    (src/fail :blank-image-not-pinned)))

(defn get-blank
  [cfg id]
  (lock-blank-reference cfg id)
  (lock-objects cfg #{id})
  (let [storage (sto/resolve cfg ::db/reuse-conn true)
        object  (or (image-object storage id) (src/fail :unavailable-blank-image))]
    (when-not (and (= "image/png" (:content-type (meta object)))
                   (<= 1 (:size object) (* 4 1024 1024)))
      (src/fail :blank-image-not-a-valid-png))
    (let [expected (:size object)
          bytes (with-open [^InputStream input (or (sto/get-object-data storage object)
                                                   (src/fail :unavailable-blank-image))]
                  (let [bytes (.readNBytes input (int expected))]
                    (when (or (not= expected (alength bytes)) (not= -1 (.read input)))
                      (src/fail :invalid-blank-image-size))
                    bytes))]
      (with-open [image (MemoryCacheImageInputStream. (ByteArrayInputStream. bytes))]
        (let [readers (ImageIO/getImageReaders image)]
          (when-not (.hasNext readers)
            (src/fail :invalid-blank-image))
          (let [reader ^javax.imageio.ImageReader (.next readers)]
            (try
              (.setInput reader image true true)
              (let [width (.getWidth reader 0)
                    height (.getHeight reader 0)]
                (when-not (and (= "png" (.getFormatName reader))
                               (<= 1 width 2048) (<= 1 height 2048)
                               (some? (.read reader 0)))
                  (src/fail :invalid-blank-image))
                {:name "Image" :mtype "image/png" :width width :height height :media-id id :is-local true})
              (finally
                (.dispose reader)))))))))

(defn get-replacements
  [cfg file-id rows {:keys [foreign-media-ids missing-media-ids]} blank]
  (let [storage (sto/resolve cfg ::db/reuse-conn true)
        sources (select-keys rows foreign-media-ids)
        ids     (into #{} (comp (mapcat (juxt :media-id :thumbnail-id)) (remove nil?)) (vals sources))
        _       (when (seq missing-media-ids) (lock-blank-reference cfg (:media-id blank)))
        _       (lock-objects cfg (cond-> ids (seq missing-media-ids) (conj (:media-id blank))))
        readable (into #{} (filter #(some? (image-object storage %))) ids)
        copy     #(assoc % :id (uuid/next) :file-id file-id)]
    (when (and (seq missing-media-ids) (not (image-object storage (:media-id blank))))
      (src/fail :unavailable-blank-image))
    (into (into {} (map (fn [id] [id (copy blank)])) missing-media-ids)
          (map (fn [[id {:keys [media-id thumbnail-id] :as row}]]
                 (when-not (contains? readable media-id)
                   (src/fail :foreign-image-unavailable))
                 [id (-> (dissoc row :thumbnail-id)
                         (cond-> (contains? readable thumbnail-id) (assoc :thumbnail-id thumbnail-id))
                         (copy))]))
          sources)))

(defn replace-ids
  [data rows missing]
  (media/map-references
   data
   (fn [image]
     (let [id (media/parse-id (:id image))]
       (if-let [row (get rows id)]
         (cond-> (assoc image :id (:id row))
           (contains? missing id) (merge (select-keys row [:width :height :mtype])))
         image)))
   (fn [catalog]
     (reduce-kv (fn [result key item]
                  (let [id (media/parse-id key)]
                    (if-let [row (get rows id)]
                      (assoc (dissoc result key) (:id row)
                             (merge (dissoc item :thumbnail-id) row))
                      result)))
                catalog catalog))))

(defn insert-rows
  [cfg rows]
  (doseq [{:keys [id file-id media-id thumbnail-id name width height mtype is-local]} (vals rows)]
    (db/exec! cfg ["INSERT INTO public.file_media_object
                      (id, file_id, media_id, thumbnail_id, name, width, height, mtype, is_local)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
                   id file-id media-id thumbnail-id name width height mtype is-local])))
