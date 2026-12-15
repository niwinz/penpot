;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.features.file-snapshot-media
  (:require
   [app.common.data :as d]
   [app.common.exceptions :as ex]
   [app.common.uuid :as uuid]
   [app.db :as db]
   [app.features.fdata :as fdata]
   [app.features.file-change-media-refs :as media-refs]
   [app.features.file-lifecycle :as lifecycle]
   [app.storage :as sto]
   [app.storage.impl :as stimpl]
   [app.util.pointer-map :as pmap]
   [datoteka.io :as io])
  (:import
   java.io.InputStream
   java.nio.file.NoSuchFileException))

(defn- reject-unavailable-media
  []
  (ex/raise :type :validation
            :code :snapshot-media-unavailable
            :hint "a snapshot image is unavailable"))

(defmacro ^:private with-owned-pointers
  [cfg file-id validated & body]
  `(binding [pmap/*load-fn* (fn [owner# id#]
                              (when-not (= ~file-id owner#)
                                (ex/raise :type :internal
                                          :code :foreign-snapshot-fragment
                                          :hint "snapshot pointer does not belong to its file"))
                              (or (get ~validated id#)
                                  (fdata/load-pointer ~cfg owner# id#)))]
     ~@body))

(defn- parse-media-id
  [id]
  (if (string? id) (uuid/parse* id) id))

(defn- get-media-ids
  [data]
  ;; The catalog uses its keys and also passes the entries to consumers
  ;; that read :id. Do not allow the two to name different objects.
  (doseq [[id entry] (:media data)]
    (when-not (= (parse-media-id id) (parse-media-id (:id entry)))
      (reject-unavailable-media)))
  (media-refs/get-snapshot-media-ids data identity))

(def ^:private sql:get-media
  "SELECT id, file_id, media_id, thumbnail_id, is_local, name, width, height, mtype
     FROM file_media_object
    WHERE id = ANY(?::uuid[]) AND deleted_at IS NULL
    ORDER BY id")

(def ^:private sql:get-objects
  "SELECT id, backend, size, created_at
     FROM storage_object
    WHERE id = ANY(?::uuid[]) AND deleted_at IS NULL AND status = 'valid'
    ORDER BY id")

(defn- get-rows
  [cfg sql ids lock]
  (if (empty? ids)
    []
    (let [conn  (db/get-connection cfg)
          query [(cond-> sql lock (str " FOR SHARE NOWAIT"))
                 (db/create-array conn "uuid" ids)]]
      (if lock
        (lifecycle/lock-rows db/exec! conn query)
        (db/exec! conn query)))))

(defn- get-media-plan
  [cfg file-id ids can-read-source? lock]
  (let [rows (get-rows cfg sql:get-media ids lock)]
    (when-not (= ids (into #{} (map :id) rows))
      (reject-unavailable-media))
    (doseq [owner (disj (into #{} (map :file-id) rows) file-id)]
      (when-not (and can-read-source? (can-read-source? cfg owner))
        (reject-unavailable-media)))
    (let [originals (into #{} (map :media-id) rows)
          foreign   (remove #(= file-id (:file-id %)) rows)
          ids       (into originals (keep :thumbnail-id) foreign)
          objects   (into {} (map (juxt :id identity))
                          (get-rows cfg sql:get-objects (disj ids nil) lock))]
      (when-not (every? objects originals)
        (reject-unavailable-media))
      {:rows rows :originals originals :objects objects})))

(defn- object-available?
  [storage row]
  (let [object  (sto/row->storage-object row)
        backend (stimpl/resolve-backend storage (:backend object))]
    (if (= :fs (::sto/type backend))
      ;; Files.exists may return false when it cannot determine existence.
      ;; Open and read a byte so access errors are not reported as absence.
      (try
        (with-open [^InputStream input (io/input-stream (sto/get-object-path storage object))]
          (.read input)
          true)
        (catch NoSuchFileException _ false))
      (stimpl/exists-object? backend object))))

(defn- probe-objects
  [cfg {:keys [objects originals] :as plan}]
  (let [storage (sto/resolve cfg)]
    (assoc plan :objects
           (into {}
                 (filter (fn [[id object]]
                           (or (object-available? storage object)
                               (when (contains? originals id)
                                 (reject-unavailable-media)))))
                 objects))))

(defn prepare
  "Probe each required storage object once, before the RPC locks the file.
  `get-data` reads and decodes the snapshot using the scan's connection.
  The returned plan is not an authorization or a substitute for locked reads."
  [cfg file-id get-data can-read-source?]
  (let [plan (db/run! cfg (fn [cfg]
                            (let [data (get-data cfg)]
                              (with-owned-pointers cfg file-id nil
                                (get-media-plan cfg file-id (get-media-ids data) can-read-source? false)))))]
    (probe-objects cfg plan)))

(defn- revalidate-plan
  [preflight {:keys [rows originals objects] :as plan}]
  (when-not (and (= rows (:rows preflight))
                 (every? #(= (get objects %) (get-in preflight [:objects %])) originals))
    (reject-unavailable-media))
  ;; Thumbnails are optional. Keep one only if the probe found it and its
  ;; metadata still describes the same live object under the write locks.
  (assoc plan :objects (into {} (filter (fn [[id object]]
                                          (= object (get-in preflight [:objects id]))))
                             objects)))

(defn- update-present
  [value k f]
  (if-let [current (get value k)]
    (let [updated (f current)]
      (if (identical? current updated)
        value
        (assoc value k updated)))
    value))

(defn- update-values
  [entries f]
  (reduce (fn [result [k current]]
            (let [updated (f current)]
              (if (identical? current updated)
                result
                (assoc result k updated))))
          entries entries))

(defn- update-items
  [items f]
  (if (vector? items)
    (reduce-kv (fn [result idx _] (update-present result idx f)) items items)
    (if (sequential? items)
      (let [updated (mapv f items)]
        (cond
          (every? true? (map identical? items updated)) items
          (list? items) (with-meta (into (empty items) (rseq updated)) (meta items))
          :else (with-meta (seq updated) (meta items))))
      items)))

(defn- relink-media
  [data copies ids]
  (letfn [(relink-id [id]
            (get ids (parse-media-id id) id))
          (image [value]
            (update-present value :id relink-id))
          (legacy-fills [value]
            (update-present value :fills
                            (fn [items]
                              ;; The historical collector also recognizes the
                              ;; single fills wrapper removed by migration 0013.
                              (if (and (sequential? items)
                                       (= 1 (bounded-count 2 items))
                                       (sequential? (:fills (first items))))
                                (update-items items #(media-refs/remap-shape-media-ids % ids))
                                items))))
          (text-node [node]
            (if (map? node)
              (-> node
                  (legacy-fills)
                  (update-present :children #(update-items % text-node)))
              node))
          (shape [value]
            (-> value
                (media-refs/remap-shape-media-ids ids)
                (legacy-fills)
                (update-present :position-data #(update-items % legacy-fills))
                (update-present :content text-node)))
          (container [value]
            (update-present value :objects #(update-values % shape)))
          (catalog [entries]
            (reduce (fn [result [id _]]
                      (if-let [copy (get copies (parse-media-id id))]
                        (-> result
                            (dissoc id)
                            (assoc (:id copy) (d/without-nils copy)))
                        result))
                    entries entries))]
    (-> data
        (update-present :pages-index #(update-values % container))
        (update-present :components #(update-values % container))
        (update-present :colors #(update-values % (fn [color] (update-present color :image image))))
        (update-present :media catalog))))

(defn- copy-foreign-rows
  [cfg file-id {:keys [rows objects]}]
  (into {}
        (keep (fn [{:keys [id thumbnail-id] :as row}]
                (when-not (= file-id (:file-id row))
                  [id (->> (assoc row :id (uuid/next)
                                  :file-id file-id
                                  :thumbnail-id (when (contains? objects thumbnail-id) thumbnail-id))
                           (db/insert! cfg :file-media-object))])))
        rows))

(defn restore
  "Check exact references in the locked snapshot and copy authorized media
  rows without writing storage bytes. Internal callers without a permission
  callback can restore only media already owned by the destination."
  [cfg file-id data validated can-read-source? preflight]
  (with-owned-pointers cfg file-id validated
    (let [ids      (get-media-ids data)
          plan     (get-media-plan cfg file-id ids can-read-source? true)
          plan     (if preflight
                     (revalidate-plan preflight plan)
                     (probe-objects cfg plan))
          copies   (copy-foreign-rows cfg file-id plan)
          remap    (d/update-vals copies :id)
          restored (if (seq remap) (relink-media data copies remap) data)]
      (when (seq copies)
        (let [expected (into #{} (map #(get remap % %)) ids)]
          (when-not (= expected (get-media-ids restored))
            (reject-unavailable-media))))
      ;; The writer skips object-map normalization on unloaded pages.
      ;; The scan must not cause it to rewrite a clean, untouched fragment.
      (fdata/process-pointers restored
                              (fn [pointer]
                                (if (and (pmap/loaded? pointer) (not (pmap/modified? pointer)))
                                  (pmap/create (pmap/get-id pointer) (meta pointer))
                                  pointer))))))
