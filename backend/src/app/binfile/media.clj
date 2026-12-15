;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.binfile.media
  (:require
   [app.binfile.common :as bfc]
   [app.common.exceptions :as ex]
   [app.common.files.media-refs :as media]
   [app.common.time :as ct]
   [app.common.uuid :as uuid]
   [app.db :as db]
   [app.features.deletion-model :as deletion-model]
   [app.storage :as sto]
   [app.storage.tmp :as tmp]
   [datoteka.fs :as fs]
   [datoteka.io :as io])
  (:import
   java.io.ByteArrayInputStream
   java.io.InputStream
   java.nio.file.Files
   java.nio.file.NoSuchFileException))

(def ^:private sql:export-media
  "SELECT m.id, m.file_id, m.media_id, m.thumbnail_id, m.created_at,
          m.name, m.width, m.height, m.mtype, m.is_local,
          p.team_id AS owner_team_id, f.deleted_at AS owner_deleted_at,
          EXISTS (SELECT 1 FROM team_profile_rel AS r
                    JOIN profile AS member ON member.id = r.profile_id
                   WHERE r.team_id = p.team_id AND r.profile_id = ?
                     AND member.deleted_at IS NULL) AS member
     FROM file_media_object AS m
     JOIN file AS f ON f.id = m.file_id
     JOIN project AS p ON p.id = f.project_id
     JOIN team AS t ON t.id = p.team_id
    WHERE m.id = ANY(?)
      AND ((p.deleted_at IS NULL AND t.deleted_at IS NULL) OR m.file_id = ?)")

(defn- can-read-source?
  [{:keys [::db/conn ::bfc/profile-id]}
   {consumer-id :id consumer-team :team-id}
   {owner-id :file-id owner-team :owner-team-id :keys [owner-deleted-at member]}]
  (or (= consumer-id owner-id)
      (when (uuid? profile-id)
        (if owner-deleted-at
          ;; This narrow grant does not read the marked owner's file data.
          (and (= consumer-team owner-team)
               member
               (not (deletion-model/profile-root-hidden-team? conn owner-team)))
          (boolean (bfc/get-file-permissions conn profile-id owner-id))))))

(defn- get-export-rows
  [{:keys [::db/conn ::bfc/profile-id] :as cfg} {:keys [id team-id] :as file} ids]
  (let [ids (disj ids nil)]
    (when (seq ids)
      (into {}
            (keep (fn [{:keys [file-id] :as row}]
                    (let [key    [team-id file-id]
                          cached (get-in @bfc/*state* [:media-owner-grants key])
                          grant  (cond
                                   (= id file-id) true
                                   (some? cached) cached
                                   :else (let [grant (boolean (can-read-source? cfg file row))]
                                           (vswap! bfc/*state* assoc-in [:media-owner-grants key] grant)
                                           grant))]
                      (when grant
                        [(:id row) (dissoc row :owner-team-id :owner-deleted-at :member)]))))
            (db/exec! conn [sql:export-media profile-id (db/create-array conn "uuid" ids) id])))))

(defn- export-id
  [file-id source-id]
  (or (get-in @bfc/*state* [:export-media-ids file-id source-id])
      (let [id (bfc/new-archive-id)]
        (vswap! bfc/*state* (fn [state]
                              (-> state
                                  (assoc-in [:export-media-ids file-id source-id] id)
                                  (update :reserved-wire-ids (fnil conj #{}) id))))
        id)))

(defn prepare-export
  "Resolve authorized rows before touching Storage. `resolve-row` returns a
   wire-ready row, or nil for a confirmed absent original. `substitute-storage`
   returns the wire ID of the shared substitute binary."
  [cfg {:keys [id data] :as file} resolve-row substitute-storage]
  (let [{:keys [images catalog]} (media/get-reference-ids data)
        rows        (get-export-rows cfg file (into images catalog))
        resolved    (into {}
                          (keep (fn [[source-id row]]
                                  (when-let [row (resolve-row row)]
                                    [source-id (assoc row :id (export-id id source-id) :file-id id)])))
                          rows)
        substitutes (into #{} (remove #(contains? resolved %)) images)
        resolved    (if (seq substitutes)
                      (let [storage-id (substitute-storage)]
                        (reduce (fn [result source-id]
                                  (assoc result source-id
                                         (assoc media/substitute-media
                                                :id (export-id id source-id)
                                                :file-id id
                                                :media-id storage-id
                                                :is-local true)))
                                resolved
                                substitutes))
                      resolved)]
    {:file (assoc file :data (media/relink-references data resolved substitutes))
     :rows (vals resolved)}))

(defn- copy-image
  [storage object path]
  (with-open [^InputStream input (sto/get-object-data storage object {:include-deleted? true})
              output (io/output-stream path)]
    (let [size (:size object)
          read (io/copy input output :size (inc size))]
      (when-not (= size read)
        (ex/raise :type :internal
                  :code :storage-object-size-mismatch
                  :hint "unable to read a complete export image"))
      path)))

(defn- stage-image
  [storage object]
  (let [path (tmp/temp-path :prefix "penpot.binfile.media.")
        keep (volatile! false)]
    (Files/createFile path (fs/make-permissions "rw-------"))
    (try
      (let [path (copy-image storage object path)]
        (vreset! keep true)
        {:path path :size (:size object) :metadata (meta object)})
      (catch NoSuchFileException cause
        (when (sto/readable-object? storage object)
          (throw cause)))
      (catch clojure.lang.ExceptionInfo cause
        (case (:code (ex-data cause))
          :object-not-found nil
          :filesystem-object-does-not-exists
          (when (sto/readable-object? storage object)
            (throw cause))
          (throw cause)))
      (finally
        (when-not @keep
          (Files/deleteIfExists path))))))

(defn- resolve-export-image
  [storage source-id]
  (when source-id
    (let [state bfc/*state*]
      (if-let [known (find (:export-media-storage @state) source-id)]
        (val known)
        (let [trial    (volatile! @state)
              id       (try
                         (binding [bfc/*state* trial]
                           (bfc/resolve-storage-reference storage source-id
                                                          (:media bfc/storage-bucket-by-kind)))
                         (catch clojure.lang.ExceptionInfo cause
                           (when-not (= :storage-object-not-found (:code (ex-data cause)))
                             (throw cause))))
              alias    (get-in @trial [:storage-aliases id])
              physical (when id (or (:source-id alias) id))
              staged   (when physical
                         (or (get-in @state [:export-media-sources physical])
                             (when-let [object (sto/get-object storage physical {:include-deleted? true})]
                               (stage-image storage object))))]
          (when staged
            (vreset! state
                     (-> @trial
                         (assoc-in [:export-media-sources physical] staged)
                         (assoc-in [:export-media-objects id]
                                   (cond-> staged
                                     alias (assoc-in [:metadata :bucket] (:bucket alias)))))))
          (vswap! state assoc-in [:export-media-storage source-id] (when staged id))
          (when staged
            id))))))

(defn- get-export-substitute
  []
  (or (:export-media-substitute @bfc/*state*)
      (let [id    (bfc/new-archive-id)
            bytes (media/get-substitute-bytes)
            entry {:bytes bytes
                   :size (alength ^bytes bytes)
                   :metadata {:bucket (:media bfc/storage-bucket-by-kind)
                              :content-type (:mtype media/substitute-media)}}]
        (vswap! bfc/*state*
                (fn [state]
                  (-> state
                      (assoc :export-media-substitute id)
                      (assoc-in [:export-media-objects id] entry)
                      (update :storage-objects conj id))))
        id)))

(defn prepare-storage-export
  ([cfg file]
   (prepare-storage-export cfg file (constantly nil)))
  ([cfg file progress]
   (let [storage (sto/resolve cfg ::db/reuse-conn true)]
     (prepare-export cfg file
                     (fn [{:keys [media-id thumbnail-id] :as row}]
                       (progress)
                       (when-let [media-id (resolve-export-image storage media-id)]
                         (let [thumbnail-id (resolve-export-image storage thumbnail-id)]
                           (cond-> (assoc row :media-id media-id)
                             thumbnail-id (assoc :thumbnail-id thumbnail-id)
                             (nil? thumbnail-id) (dissoc :thumbnail-id)))))
                     get-export-substitute))))

(defn get-export-object
  [storage id]
  (or (get-in @bfc/*state* [:export-media-objects id])
      (let [alias  (get-in @bfc/*state* [:storage-aliases id])
            source (or (:source-id alias) id)
            object (sto/get-object storage source {:include-deleted? true})]
        (when-not object
          (ex/raise :type :internal
                    :code :storage-object-not-found
                    :hint "unable to read an export object"))
        {:object object
         :size (:size object)
         :metadata (cond-> (meta object)
                     alias (assoc :bucket (:bucket alias)))})))

(defn open-export-object
  ^InputStream [storage {:keys [object bytes path]}]
  (cond
    bytes (ByteArrayInputStream. bytes)
    path (io/input-stream path)
    :else (sto/get-object-data storage object {:include-deleted? true})))

(defn cleanup-export
  []
  (doseq [{:keys [path]} (vals (:export-media-sources @bfc/*state*))]
    (Files/deleteIfExists path)))

(defn- merge-candidates
  [left right]
  (let [identity-keys [:media-id :mtype :width :height]]
    (cond
      (nil? left)
      right

      (or (= left ::ambiguous)
          (not= (select-keys left identity-keys) (select-keys right identity-keys)))
      ::ambiguous

      :else
      (cond-> left
        (not= (:thumbnail-id left) (:thumbnail-id right)) (dissoc :thumbnail-id)
        (not= (:name left) (:name right)) (assoc :name (:name media/substitute-media))))))

(defn index-import-rows
  "Index validated package records whose original bytes were materialized.
   A destination Storage ID identifies verified content in the media bucket."
  [cache]
  (let [bucket (:media bfc/storage-bucket-by-kind)]
    (reduce-kv
     (fn [index file-id {:keys [media]}]
       (reduce (fn [index {:keys [id media-id thumbnail-id] :as row}]
                 (if-let [media-id (bfc/lookup-storage-id media-id bucket)]
                   (let [row (-> (select-keys row [:name :width :height :mtype :is-local])
                                 (assoc :media-id media-id
                                        :thumbnail-id (bfc/lookup-storage-id thumbnail-id bucket)))]
                     (-> index
                         (update-in [:local file-id id] merge-candidates row)
                         (update-in [:fallback id] merge-candidates row)))
                   index))
               index
               media))
     {}
     cache)))

(defn- get-import-substitute
  [{:keys [::bfc/timestamp] :as cfg}]
  (or (:import-media-substitute @bfc/*state*)
      (let [object (sto/put-object! (sto/resolve cfg)
                                    {::sto/content (sto/content (media/get-substitute-bytes))
                                     ::sto/deduplicate? true
                                     ::sto/touched-at timestamp
                                     :content-type (:mtype media/substitute-media)
                                     :bucket (:media bfc/storage-bucket-by-kind)})
            id     (:id object)]
        (vswap! bfc/*state* assoc :import-media-substitute id)
        id)))

(defn prepare-import
  "Resolve one v3 consumer against accepted archive records, never against
   existing file media in the destination instance."
  [cfg {:keys [local fallback]} source-file-id {:keys [id data] :as file}]
  (let [{:keys [images catalog]} (media/get-reference-ids data)
        own         (get local source-file-id)
        ids         (into (into images catalog) (keys own))
        resolved    (into {}
                          (keep (fn [source-id]
                                  (let [row (or (get own source-id) (get fallback source-id))]
                                    (when (map? row)
                                      [source-id row]))))
                          ids)
        substitutes (into #{} (remove #(contains? resolved %)) images)
        resolved    (if (seq substitutes)
                      (let [storage-id (get-import-substitute cfg)
                            row        (assoc media/substitute-media :media-id storage-id :is-local true)]
                        (reduce #(assoc %1 %2 row) resolved substitutes))
                      resolved)
        timestamp   (or (::bfc/timestamp cfg) (ct/now))
        rows        (into {}
                          (map (fn [[source-id row]]
                                 [source-id (assoc row :id (uuid/next) :file-id id :created-at timestamp)]))
                          resolved)]
    {:file (assoc file :data (media/relink-references data rows substitutes))
     :rows (vals rows)}))
