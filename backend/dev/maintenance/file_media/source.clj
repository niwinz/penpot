;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns maintenance.file-media.source
  (:require
   [app.common.files.media-refs :as media]
   [app.common.fressian :as fres]
   [app.db :as db]
   [app.features.fdata :as fdata]
   [app.storage :as sto]
   [app.util.blob :as blob]
   [app.util.pointer-map :as pmap])
  (:import
   (java.io ByteArrayInputStream InputStream)
   (java.nio ByteBuffer)
   (net.jpountz.lz4 LZ4FrameInputStream)))

(defn fail
  [code]
  (throw (ex-info (name code) {:maintenance/error code})))

(defn- media-id
  [value]
  (or (media/parse-id value) (fail :invalid-media-id)))

(defn get-image-ids
  [data]
  (let [ids (volatile! #{})]
    (media/map-references
     data
     (fn [image]
       (vswap! ids conj (media-id (:id image)))
       image)
     (fn [catalog]
       (reduce-kv (fn [_ key entry]
                    (let [id (media-id key)]
                      (when (not= id (media-id (:id entry)))
                        (fail :inconsistent-media-catalog))
                      (vswap! ids conj id)))
                  nil
                  catalog)
       catalog))
    @ids))

(defn classify
  [file-id ids rows]
  (reduce (fn [result id]
            (if-let [row (get rows id)]
              (if (= file-id (:file-id row))
                result
                (update result :foreign-media-ids conj id))
              (update result :missing-media-ids conj id)))
          {:foreign-media-ids [] :missing-media-ids []}
          (sort-by str ids)))

(defn get-media-rows
  [cfg ids lock?]
  (let [sql (str "SELECT id, file_id, media_id, thumbnail_id, name, width, height, mtype, is_local
                    FROM public.file_media_object WHERE id = ANY(?) ORDER BY id"
                 (when lock? " FOR SHARE"))]
    (into {}
          (map (juxt :id identity))
          (mapcat (fn [batch]
                    (db/exec! cfg [sql (db/create-array (::db/conn cfg) "uuid" batch)]))
                  (partition-all 1000 (sort-by str ids))))))

(defn payload-type
  [type]
  (if (= type "file") "main" "snapshot"))

(defn get-target
  [{:keys [snapshot-predicate]} cfg {:keys [type file-id id]} lock?]
  (let [suffix (if lock? " FOR UPDATE" "")]
    (if (= type "file")
      (db/exec-one! cfg [(str "SELECT id, created_at, modified_at, deleted_at FROM public.file
                               WHERE id = ?" suffix)
                         file-id])
      (db/exec-one! cfg [(str "SELECT id, created_at, updated_at AS modified_at, deleted_at
                                FROM public.file_change WHERE file_id = ? AND id = ? AND "
                              snapshot-predicate suffix)
                         file-id id]))))

(defn- get-row
  [cfg file-id id budget lock]
  (db/exec-one! cfg [(str "SELECT id, file_id, type, created_at, modified_at, deleted_at,
                                  backend, metadata, storage_object_id,
                                  CASE WHEN octet_length(data) <= ? THEN data END AS data,
                                  octet_length(data) AS data_size
                             FROM public.file_data WHERE file_id = ? AND id = ?"
                          (case lock :write " FOR UPDATE" :share " FOR SHARE" nil))
                     @budget file-id id]))

(defn- get-legacy-row
  [cfg {:keys [type file-id id]} budget]
  (if (= type "file")
    (db/exec-one! cfg ["SELECT CASE WHEN octet_length(data) <= ? THEN data END AS data,
                               octet_length(data) AS data_size FROM public.file WHERE id = ?"
                       @budget file-id])
    (db/exec-one! cfg ["SELECT CASE WHEN octet_length(data) <= ? THEN data END AS data,
                               octet_length(data) AS data_size FROM public.file_change
                        WHERE file_id = ? AND id = ?"
                       @budget file-id id])))

(defn- charge
  [budget size]
  (when-not (and (integer? size) (<= 0 size @budget))
    (fail :payload-over-budget))
  (vswap! budget - size))

(defn- get-storage-payload
  [cfg budget storage-id]
  (let [storage (sto/resolve cfg ::db/reuse-conn true)
        object  (or (sto/get-object storage storage-id)
                    (fail :unreadable-payload-storage))
        size    (:size object)]
    (charge budget size)
    (with-open [^InputStream input (or (sto/get-object-data storage object)
                                       (fail :unreadable-payload-storage))]
      (let [data (.readNBytes input (int size))]
        (when (or (not= size (alength data)) (not= -1 (.read input)))
          (fail :invalid-payload-size))
        data))))

(defn- decode
  [adapter cfg budget file-id {:keys [backend storage-object-id data data-size]}]
  (let [^bytes data (case backend
                      "storage" (get-storage-payload cfg budget storage-object-id)
                      ("db" "legacy-db" nil)
                      (do
                        (when (some? data-size)
                          (charge budget data-size))
                        data)
                      (fail :unknown-payload-backend))]
    (when-not (and data (<= 6 (alength data)))
      (fail :missing-or-short-payload))
    (let [header  (ByteBuffer/wrap data)
          version (.getShort header)]
      ((:with-owner adapter)
       file-id
       (fn []
         (case version
           4 (do (charge budget (.getInt header))
                 (blob/decode data))
           ;; v5 stores -1 in the size header; count decompressed bytes instead.
           5 (with-open [input (LZ4FrameInputStream. (ByteArrayInputStream. data 6 (- (alength data) 6)))]
               (let [raw (.readNBytes input (int (inc @budget)))]
                 (charge budget (alength raw))
                 (fres/decode raw)))
           (fail :unsupported-blob-version)))))))

(defn- get-fragment
  [adapter cfg budget file-id pointer path lock?]
  (let [id  (pmap/get-id pointer)
        row (get-row cfg file-id id budget (when lock? :share))]
    (when-not (= "fragment" (:type row))
      (fail :missing-fragment))
    ((:validate-pointer adapter) pointer path row)
    (let [data (decode adapter cfg budget file-id row)]
      (when-not (and (map? data) (not (pmap/pointer-map? data)))
        (fail :invalid-fragment-payload))
      data)))

(defn- materialize
  [adapter cfg budget file-id data lock?]
  (when-not (and (map? data) (not (pmap/pointer-map? data)))
    (fail :invalid-root-payload))
  (let [pointers (volatile! [])]
    (letfn [(expand [value path]
              (if (pmap/pointer-map? value)
                (let [owner (:file-id (meta value))]
                  (when-not (= file-id owner)
                    (fail :foreign-or-unidentified-fragment))
                  (let [value* (get-fragment adapter cfg budget file-id value path lock?)]
                    (vswap! pointers conj [path value])
                    value*))
                value))
            (section [value path f]
              (if (nil? value)
                value
                (let [value (expand value path)]
                  (when-not (map? value)
                    (fail :invalid-payload-container))
                  (f value path))))
            (entries [value path f]
              (section value path
                       (fn [entries path]
                         (reduce-kv (fn [entries k v]
                                      (let [v* (f v (conj path k))]
                                        (if (identical? v* v) entries (assoc entries k v*))))
                                    entries entries))))
            (container [value path]
              (section value path
                       (fn [value path]
                         (if (contains? value :objects)
                           (let [objects (:objects value)
                                 value*  (section objects (conj path :objects) (fn [v _] v))]
                             (if (identical? objects value*) value (assoc value :objects value*)))
                           value))))]
      (let [materialized (reduce-kv (fn [result key value]
                                      (let [value* (case key
                                                     (:pages-index :components) (entries value [key] container)
                                                     (:colors :media) (section value [key] (fn [v _] v))
                                                     (expand value [key]))]
                                        (if (identical? value value*) result (assoc result key value*))))
                                    data data)]
        {:data materialized :pointers @pointers}))))

(defn reattach
  "Reuse original fragments only at positions that the relinker did not edit.
   Keeping changed positions inline never changes the shared fragment row."
  [{before :data :keys [pointers]} after]
  (let [unchanged (filter (fn [[path _]]
                            (identical? (get-in before path) (get-in after path)))
                          pointers)]
    (reduce (fn [data [path pointer]] (assoc-in data path pointer))
            after
            (sort-by (comp - count first) unchanged))))

(defn get-design
  [adapter cfg {:keys [file-id id type] :as target} parent lock?]
  (let [budget (volatile! (:max-payload-bytes cfg (* 128 1024 1024)))
        row    (get-row cfg file-id id budget (when lock? :write))]
    (when (and row (not= (:type row) (payload-type type)))
      (fail :wrong-payload-type))
    (let [data (decode adapter cfg budget file-id (or row (get-legacy-row cfg target budget)))]
      (assoc (materialize adapter cfg budget file-id data lock?)
             :payload-row (merge (select-keys parent [:created-at :modified-at :deleted-at]) row)
             :metadata (some-> (:metadata row) fdata/decode-metadata)))))
