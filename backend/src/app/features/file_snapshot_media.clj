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
   [app.features.file-media-availability :as availability]
   [app.util.pointer-map :as pmap]))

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

(defn- get-media-plan
  [cfg file-id ids can-read-source? lock]
  (let [rows (availability/get-media-rows cfg ids lock reject-unavailable-media)]
    (doseq [owner (disj (into #{} (map :file-id) rows) file-id)]
      (when-not (and can-read-source? (can-read-source? cfg owner))
        (reject-unavailable-media)))
    (availability/get-object-plan cfg rows (remove #(= file-id (:file-id %)) rows)
                                  lock reject-unavailable-media)))

(defn prepare
  "Probe each required storage object once, before the RPC locks the file.
  `get-data` reads and decodes the snapshot using the scan's connection.
  The returned plan is not an authorization or a substitute for locked reads."
  [cfg file-id get-data can-read-source?]
  (let [plan (db/run! cfg (fn [cfg]
                            (let [data (get-data cfg)]
                              (with-owned-pointers cfg file-id nil
                                (get-media-plan cfg file-id (get-media-ids data) can-read-source? false)))))]
    (availability/probe-objects cfg plan reject-unavailable-media)))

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
                     (availability/revalidate-plan preflight plan reject-unavailable-media)
                     (availability/probe-objects cfg plan reject-unavailable-media))
          copies   (copy-foreign-rows cfg file-id plan)
          remap    (d/update-vals copies :id)
          restored (if (seq remap) (relink-media data copies remap) data)]
      (when (seq copies)
        (let [expected (into #{} (map #(get remap % %)) ids)]
          (when-not (= expected (get-media-ids restored))
            (reject-unavailable-media))))
      ;; The writer skips object-map normalization on unloaded pages.
      ;; The scan must not cause it to rewrite a clean, untouched fragment.
      {:data (fdata/process-pointers restored
                                     (fn [pointer]
                                       (if (and (pmap/loaded? pointer) (not (pmap/modified? pointer)))
                                         (pmap/create (pmap/get-id pointer) (meta pointer))
                                         pointer)))
       :relinked? (boolean (seq copies))})))
