;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.binfile.v1
  "A custom, perfromance and efficiency focused binfile format impl"
  (:refer-clojure :exclude [assert])
  (:require
   [app.binfile.common :as bfc]
   [app.binfile.media :as bfmedia]
   [app.binfile.migrations :as bfm]
   [app.common.data :as d]
   [app.common.data.macros :as dm]
   [app.common.exceptions :as ex]
   [app.common.features :as cfeat]
   [app.common.files.media-refs :as mrefs]
   [app.common.fressian :as fres]
   [app.common.logging :as l]
   [app.common.spec :as us]
   [app.common.time :as ct]
   [app.common.types.file :as ctf]
   [app.common.uuid :as uuid]
   [app.config :as cf]
   [app.db :as db]
   [app.features.fdata :as fdata]
   [app.features.file-snapshots :as fsnap]
   [app.features.library-purge :as libraries]
   [app.loggers.audit :as-alias audit]
   [app.loggers.webhooks :as-alias webhooks]
   [app.rpc :as-alias rpc]
   [app.rpc.commands.teams :as teams]
   [app.rpc.doc :as-alias doc]
   [app.rpc.permissions :as perms]
   [app.storage :as sto]
   [app.storage.tmp :as tmp]
   [app.tasks.file-gc]
   [app.util.events :as events]
   [app.worker :as-alias wrk]
   [clojure.java.io :as jio]
   [clojure.set :as set]
   [clojure.spec.alpha :as s]
   [cuerdas.core :as str]
   [datoteka.fs :as fs]
   [datoteka.io :as io]
   [promesa.util :as pu]
   [yetti.adapter :as yt])
  (:import
   com.github.luben.zstd.ZstdInputStream
   com.github.luben.zstd.ZstdIOException
   com.github.luben.zstd.ZstdOutputStream
   java.io.DataInputStream
   java.io.DataOutputStream
   java.io.EOFException
   java.io.InputStream
   java.io.OutputStream))

(set! *warn-on-reflection* true)

;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;
;; LOW LEVEL STREAM IO API
;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;

(def ^:const buffer-size (:xnio/buffer-size yt/defaults))
(def ^:const penpot-magic-number 800099563638710213)

(def ^:dynamic *position* nil)

(defn get-mark
  [id]
  (case id
    :header  1
    :stream  2
    :uuid    3
    :label   4
    :obj     5
    (ex/raise :type :validation
              :code :invalid-mark-id
              :hint (format "invalid mark id %s" id))))

(defmacro assert
  [expr hint]
  `(when-not ~expr
     (ex/raise :type :validation
               :code :unexpected-condition
               :hint ~hint)))

(defmacro assert-mark
  [v type]
  `(let [expected# (get-mark ~type)
         val#      (long ~v)]
     (when (not= val# expected#)
       (ex/raise :type :validation
                 :code :unexpected-mark
                 :hint (format "received mark %s, expected %s" val# expected#)))))

(defmacro assert-label
  [expr label]
  `(let [v# ~expr]
     (when (not= v# ~label)
       (ex/raise :type :assertion
                 :code :unexpected-label
                 :hint (format "received label %s, expected %s" v# ~label)))))

;; --- PRIMITIVE IO

(defn write-byte!
  [^DataOutputStream output data]
  (l/trace :fn "write-byte!" :data data :position @*position* ::l/sync? true)
  (.writeByte output (byte data))
  (swap! *position* inc))

(defn read-byte!
  [^DataInputStream input]
  (let [v (.readByte input)]
    (l/trace :fn "read-byte!" :val v :position @*position* ::l/sync? true)
    (swap! *position* inc)
    v))

(defn write-long!
  [^DataOutputStream output data]
  (l/trace :fn "write-long!" :data data :position @*position* ::l/sync? true)
  (.writeLong output (long data))
  (swap! *position* + 8))

(defn read-long!
  [^DataInputStream input]
  (let [v (.readLong input)]
    (l/trace :fn "read-long!" :val v :position @*position* ::l/sync? true)
    (swap! *position* + 8)
    v))

(defn write-bytes!
  [^DataOutputStream output ^bytes data]
  (let [size (alength data)]
    (l/trace :fn "write-bytes!" :size size :position @*position* ::l/sync? true)
    (.write output data 0 size)
    (swap! *position* + size)))

(defn read-bytes!
  [^InputStream input ^bytes buff]
  (let [size   (alength buff)
        readed (.readNBytes input buff 0 size)]
    (l/trace :fn "read-bytes!" :expected (alength buff) :readed readed :position @*position* ::l/sync? true)
    (swap! *position* + readed)
    readed))

;; --- COMPOSITE IO

(defn write-uuid!
  [^DataOutputStream output id]
  (l/trace :fn "write-uuid!" :position @*position* :WRITTEN? (.size output) ::l/sync? true)

  (doto output
    (write-byte! (get-mark :uuid))
    (write-long! (uuid/get-word-high id))
    (write-long! (uuid/get-word-low id))))

(defn read-uuid!
  [^DataInputStream input]
  (l/trace :fn "read-uuid!" :position @*position* ::l/sync? true)
  (let [m (read-byte! input)]
    (assert-mark m :uuid)
    (let [a (read-long! input)
          b (read-long! input)]
      (uuid/custom a b))))

(defn write-obj!
  [^DataOutputStream output data]
  (l/trace :fn "write-obj!" :position @*position* ::l/sync? true)
  (let [^bytes data (fres/encode data)]
    (doto output
      (write-byte! (get-mark :obj))
      (write-long! (alength data))
      (write-bytes! data))))

(defn read-obj!
  [^DataInputStream input]
  (l/trace :fn "read-obj!" :position @*position* ::l/sync? true)
  (let [m (read-byte! input)]
    (assert-mark m :obj)
    (let [size (read-long! input)]
      (assert (pos? size) "incorrect header size found on reading header")
      (when (> size bfc/default-max-binary-entry-size)
        (ex/raise :type :validation
                  :code :max-file-size-reached
                  :hint (dm/str "unable to import object with size " size " bytes")))
      (let [buff (byte-array size)]
        (when-not (= size (read-bytes! input buff))
          (throw (EOFException.)))
        (fres/decode buff)))))

(defn write-label!
  [^DataOutputStream output label]
  (l/trace :fn "write-label!" :label label :position @*position* ::l/sync? true)
  (doto output
    (write-byte! (get-mark :label))
    (write-obj! label)))

(defn read-label!
  [^DataInputStream input]
  (l/trace :fn "read-label!" :position @*position* ::l/sync? true)
  (let [m (read-byte! input)]
    (assert-mark m :label)
    (read-obj! input)))

(defn write-header!
  [^OutputStream output version]
  (l/trace :fn "write-header!"
           :version version
           :position @*position*
           ::l/sync? true)
  (let [vers   (-> version name (subs 1) parse-long)
        output (io/data-output-stream output)]
    (doto output
      (write-byte! (get-mark :header))
      (write-long! penpot-magic-number)
      (write-long! vers))))

(defn read-header!
  [^InputStream input]
  (l/trace :fn "read-header!" :position @*position* ::l/sync? true)
  (let [input (io/data-input-stream input)
        mark  (read-byte! input)
        mnum  (read-long! input)
        vers  (read-long! input)]

    (when (or (not= mark (get-mark :header))
              (not= mnum penpot-magic-number))
      (ex/raise :type :validation
                :code :invalid-penpot-file
                :hint "invalid penpot file"))

    (keyword (str "v" vers))))

(defn copy-stream!
  [^OutputStream output ^InputStream input ^long size]
  (let [written (io/copy input output :size size)]
    (l/trace :fn "copy-stream!" :position @*position* :size size :written written ::l/sync? true)
    (swap! *position* + written)
    written))

(defn write-stream!
  [^DataOutputStream output stream size]
  (l/trace :fn "write-stream!" :position @*position* ::l/sync? true :size size)
  (doto output
    (write-byte! (get-mark :stream))
    (write-long! size))

  (copy-stream! output stream size))

(defn read-stream!
  [^DataInputStream input]
  (l/trace :fn "read-stream!" :position @*position* ::l/sync? true)
  (let [m (read-byte! input)
        s (read-long! input)]
    (assert-mark m :stream)
    (assert (not (neg? s)) "invalid storage object size")

    (when (> s bfc/default-max-binary-entry-size)
      (ex/raise :type :validation
                :code :max-file-size-reached
                :hint (str/ffmt "unable to import storage object with size % bytes" s)))

    (if (> s bfc/temp-file-threshold)
      (let [path (tmp/tempfile* :prefix "penpot.binfile.")]
        (try
          (with-open [^OutputStream output (io/output-stream path)]
            (when-not (= s (copy-stream! output input s))
              (throw (EOFException.))))
          [s path]
          (catch Throwable cause
            (fs/delete path)
            (throw cause))))
      (let [buffer (byte-array s)]
        (when-not (= s (read-bytes! input buffer))
          (throw (EOFException.)))
        [s buffer]))))

(defmacro assert-read-label!
  [input expected-label]
  `(let [readed# (read-label! ~input)
         expected# ~expected-label]
     (when (not= readed# expected#)
       (ex/raise :type :validation
                 :code :unexpected-label
                 :hint "unexpected penpot file section"))))

;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;
;; API
;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;

;; --- HELPERS

(defn zstd-input-stream
  ^InputStream
  [input]
  (ZstdInputStream. ^InputStream input))

(defn zstd-output-stream
  ^OutputStream
  [output & {:keys [level] :or {level 0}}]
  (ZstdOutputStream. ^OutputStream output (int level)))

(defn- get-files
  [cfg ids]
  (db/run! cfg (fn [{:keys [::db/conn]}]
                 (let [sql (str "SELECT id FROM file "
                                " WHERE id = ANY(?) ")
                       ids (db/create-array conn "uuid" ids)]
                   (->> (db/exec! conn [sql ids])
                        (into [] (map :id))
                        (not-empty))))))

;; --- EXPORT WRITER

(defmulti write-export ::version)
(defmulti write-section ::section)

(defn write-export!
  [{:keys [::bfc/include-libraries ::bfc/embed-assets ::bfc/file-ids ::bfc/profile-id] :as cfg}]
  (when (and include-libraries embed-assets)
    (ex/raise :type :validation
              :code :incompatible-options
              :hint "the `include-libraries` and `embed-assets` are mutually exclusive options"))

  (when (contains? cfg ::bfc/profile-id)
    (doseq [file-id file-ids]
      (when-not (and (uuid? profile-id)
                     (:can-read (perms/get-file-read-permissions cfg profile-id file-id)))
        (ex/raise :type :not-found :code :object-not-found :hint "not found"))))

  (write-export (assoc cfg ::bfc/export-read-only true)))

(defmethod write-export :default
  [{:keys [::output] :as options}]
  (write-header! output :v1)
  (binding [bfc/*state* (volatile! (bfc/initial-state))]
    (bfmedia/with-export-scratch
      (fn []
        (pu/with-open [output (zstd-output-stream output :level 12)
                       output (io/data-output-stream output)]
          (run! (fn [section]
                  (l/dbg :hint "write section" :section section ::l/sync? true)
                  (write-label! output section)
                  (let [options (-> options
                                    (assoc ::output output)
                                    (assoc ::section section))]
                    (binding [bfc/*options* options]
                      (write-section options))))
                [:v1/metadata :v1/files :v1/rels :v1/sobjects]))))))

(defmethod write-section :v1/metadata
  [{:keys [::output ::bfc/file-ids ::bfc/include-libraries] :as cfg}]
  (if (= file-ids (set (get-files cfg file-ids)))
    (let [graph (when include-libraries
                  (bfc/get-export-graph cfg file-ids))
          ;; Keep legacy repeated entries when a root is also a library.
          file-ids (into (vec (sort file-ids))
                         (sort (into #{} (map :library-file-id) (:relations graph))))]
      (write-obj! output {:version cf/version :files file-ids})
      (vswap! bfc/*state* assoc :files file-ids :relations (:relations graph)
              :reserved-wire-ids (set file-ids)))
    (ex/raise :type :not-found
              :code :files-not-found
              :hint "unable to retrieve files for export")))

(defmethod write-section :v1/files
  [{:keys [::output ::bfc/file-ids ::bfc/embed-assets ::bfc/include-libraries] :as cfg}]

  (doseq [file-id (-> bfc/*state* deref :files)]
    (let [detach?    (and (not embed-assets) (not include-libraries))
          storage   (sto/resolve cfg ::db/reuse-conn true)
          thumbnails (->> (bfc/get-file-object-thumbnails cfg file-id)
                          (mapv #(dissoc % :file-id))
                          (bfc/resolve-storage-references storage :thumbnail))

          file       (cond-> (bfc/get-file cfg file-id :realize? true
                                           :include-deleted? (not (contains? file-ids file-id))
                                           :read-only? true
                                           :lock-for-update? true)
                       detach?
                       (-> (ctf/detach-external-references file-id)
                           (dissoc :libraries))

                       embed-assets
                       (update :data #(bfc/embed-assets cfg % file-id))

                       :always
                       (assoc :thumbnails thumbnails))

          {:keys [file rows]} (bfmedia/prepare-storage-export cfg file)]

      (l/dbg :hint "write penpot file"
             :id (str file-id)
             :name (:name file)
             :thumbnails (count thumbnails)
             :features (:features file)
             :media (count rows)
             ::l/sync? true)

      (doseq [item rows]
        (l/dbg :hint "write penpot file media object"
               :id (:id item) ::l/sync? true))

      (doseq [item thumbnails]
        (l/dbg :hint "write penpot file object thumbnail"
               :media-id (str (:media-id item)) ::l/sync? true))

      (doto output
        (write-obj! file)
        (write-obj! (vec rows))))))

(defmethod write-section :v1/rels
  [{:keys [::output ::bfc/include-libraries] :as cfg}]
  (let [rels (when include-libraries
               (-> bfc/*state* deref :relations))]
    (l/dbg :hint "found rels" :total (count rels) ::l/sync? true)
    (write-obj! output rels)))

(defmethod write-section :v1/sobjects
  [{:keys [::output] :as cfg}]
  (let [sids    (vec (sort (:storage-objects @bfc/*state*)))
        storage (sto/resolve cfg ::db/reuse-conn true)]

    (l/dbg :hint "found sobjects"
           :items (count sids)
           ::l/sync? true)

    ;; Write all collected storage objects
    (write-obj! output sids)

    (doseq [id sids]
      (let [{:keys [size metadata] :as object} (bfmedia/get-export-object storage id)]
        (l/dbg :hint "write sobject" :id (str id) ::l/sync? true)

        (doto output
          (write-uuid! id)
          (write-obj! metadata))

        (pu/with-open [stream (bfmedia/open-export-object storage object)]
          (let [written (write-stream! output stream size)]
            (when (not= written size)
              (ex/raise :type :validation
                        :code :mismatch-readed-size
                        :hint (str/ffmt "found unexpected object size; size=% written=%" size written)))))))))

;; --- EXPORT READER

(defmulti ^:private read-import ::version)
(defmulti ^:private read-section ::section)

(s/def ::bfc/profile-id ::us/uuid)
(s/def ::bfc/project-id ::us/uuid)
(s/def ::bfc/input io/input-stream?)
(s/def ::ignore-index-errors? (s/nilable ::us/boolean))

(s/def ::read-import-options
  (s/keys :req [::db/pool ::sto/storage ::bfc/project-id ::bfc/profile-id ::bfc/input]
          :opt [::ignore-index-errors?]))

(defn get-import-disabled-error
  "Return the validation error for a disabled v1 import, or nil."
  [version]
  (when (and (= 1 version) (not (contains? cf/flags :binfile-v1-import)))
    (ex/error :type :validation
              :code :binfile-v1-disabled
              :hint "legacy Penpot file imports are disabled; use a v3 Penpot file"
              ::wrk/non-retryable true)))

(defn check-import-enabled
  "Reject a requested or verified v1 import when the instance has not opted in."
  [version]
  (when-let [cause (get-import-disabled-error version)]
    (throw cause)))

(defn- get-supported-header
  [input]
  (let [version (try
                  (read-header! input)
                  (catch EOFException cause
                    (ex/raise :type :validation
                              :code :invalid-penpot-file
                              :hint "invalid penpot file"
                              :cause cause)))]
    (when-not (= :v1 version)
      (ex/raise :type :validation
                :code :unsupported-version
                :hint "unsupported binfile version"
                ::wrk/non-retryable true))
    version))

(defn get-import-version
  "Detect a file-backed package, validating the header before reporting v1."
  [path]
  (case (bfc/parse-file-format path)
    :binfile-v3 3
    :binfile-v1 (binding [*position* (atom 0)]
                  (with-open [^InputStream input (io/input-stream path)]
                    (get-supported-header input)
                    1))))

(defn read-import!
  "Do the importation of the specified resource in penpot custom binary
  format."
  [{:keys [::bfc/input ::bfc/timestamp] :or {timestamp (ct/now)} :as options}]

  (dm/assert!
   "expected input stream"
   (io/input-stream? input))

  (dm/assert!
   "expected valid instant"
   (ct/inst? timestamp))

  (binding [*position* (atom 0)]
    (let [version (get-supported-header input)]
      (check-import-enabled 1)
      (try
        (read-import (assoc options ::version version ::bfc/timestamp timestamp))
        (catch Exception cause
          (if (or (instance? EOFException cause) (instance? ZstdIOException cause))
            (ex/raise :type :validation
                      :code :invalid-penpot-file
                      :hint "invalid penpot file: truncated or damaged content"
                      :cause cause)
            (throw cause)))))))

(defn- invalid-media
  []
  (ex/raise :type :validation
            :code :inconsistent-penpot-file
            :hint "the penpot file contains an invalid or unresolved image reference"
            ::wrk/non-retryable true))

(defn- get-catalog-ids
  [data]
  (let [catalog (:media data)]
    (when-not (or (nil? catalog) (map? catalog))
      (invalid-media))
    (let [ids (:catalog (mrefs/get-reference-ids (select-keys data [:media])))]
      ;; An invalid key/body pair, or two spellings of the same UUID, does
      ;; not identify an unambiguous catalog entry.
      (when-not (= (count ids) (count catalog))
        (invalid-media))
      ids)))

(defn- validate-media-references
  [data rows]
  (let [catalog (get-catalog-ids data)
        images  (:images (mrefs/get-reference-ids data))]
    (when-not (and (every? #(contains? rows %) catalog)
                   (every? #(contains? rows %) images))
      (invalid-media))))

(defn- get-local-media
  [file-id entries]
  (when-not (or (nil? entries) (sequential? entries))
    (invalid-media))
  (reduce (fn [rows entry]
            (let [id (mrefs/parse-id (:id entry))]
              (when-not (and id (uuid? (:media-id entry))
                             (or (nil? (:thumbnail-id entry))
                                 (uuid? (:thumbnail-id entry))))
                (invalid-media))
              (let [row (-> (select-keys entry [:name :width :height :mtype :is-local :created-at
                                                :media-id :thumbnail-id])
                            (assoc :file-id file-id))]
                (if-let [previous (get rows id)]
                  (do
                    (when-not (= (dissoc previous :id :created-at) (dissoc row :created-at))
                      (invalid-media))
                    rows)
                  (assoc rows id (assoc row :id (uuid/next)))))))
          {}
          entries))

(defn- resolve-storage-media
  [row]
  (let [bucket    (:media bfc/storage-bucket-by-kind)
        original  (bfc/lookup-storage-id (:media-id row) bucket)
        thumbnail (bfc/lookup-storage-id (:thumbnail-id row) bucket)]
    (when-not original
      (invalid-media))
    (assoc row :media-id original :thumbnail-id thumbnail)))

(defn- finalize-file-media
  [cfg file-id expected-media]
  (let [file     (bfc/get-file cfg file-id :migrate? false)
        data     (:data file)
        realized (:data (fdata/realize cfg file))
        rows     (into {} (map (juxt :id identity))
                       (db/query cfg :file-media-object {:file-id file-id}))
        pointers (juxt :file-id :media-id :thumbnail-id)
        _        (when-not (and (= (count expected-media) (count rows))
                                (every? (fn [row]
                                          (= (pointers (resolve-storage-media row))
                                             (pointers (get rows (:id row)))))
                                        expected-media))
                   (invalid-media))
        _        (validate-media-references realized rows)
        catalog  (:media (mrefs/relink-references (select-keys realized [:media]) rows {}))]
    (when-not (= (:media data) catalog)
      ;; Only the root catalog changes here. Keep the original file map
      ;; with its storage pointer and the existing page/component fragments.
      (bfc/update-file! cfg file
                        :data (assoc data :media catalog)
                        ::bfc/previous-fragment-ids (fdata/get-used-pointer-ids data)))))

(defn- read-import-v1
  [{:keys [::db/conn ::bfc/project-id ::bfc/profile-id ::bfc/input] :as cfg}]

  (bfc/configure-import-transaction cfg)

  (pu/with-open [input (zstd-input-stream input)
                 ^DataInputStream input (io/data-input-stream input)]
    (binding [bfc/*state* (volatile! {:media [] :index {}})]
      (let [team      (teams/get-team conn
                                      :profile-id profile-id
                                      :project-id project-id)

            features  (cfeat/get-team-enabled-features cf/flags team)]

        ;; Process all sections
        (run! (fn [section]
                (l/dbg :hint "reading section" :section section ::l/sync? true)
                (assert-read-label! input section)
                (let [options (-> cfg
                                  (assoc ::bfc/features features)
                                  (assoc ::section section)
                                  (assoc ::bfc/input input))]
                  (binding [bfc/*options* options]
                    (events/tap :progress {:op :import :section section})
                    (read-section options))))
              [:v1/metadata :v1/files :v1/rels :v1/sobjects])

        ;; The declared last block can end before Zstd validates the frame.
        (when-not (= -1 (.read input))
          (ex/raise :type :validation
                    :code :invalid-penpot-file
                    :hint "unexpected content after the last penpot file section"))

        (bfm/apply-pending-migrations! cfg)

        ;; Knowing that the ids of the created files are in index,
        ;; just lookup them and return them in the same shape as v3. The
        ;; metadata of an old package may repeat a file id, so the answer
        ;; carries one id per imported file.
        (let [{:keys [files index media]} @bfc/*state*
              file-ids                   (into [] (comp (keep index) (distinct)) files)
              media-by-file              (group-by :file-id media)]
          (doseq [file-id file-ids]
            (finalize-file-media cfg file-id (get media-by-file file-id))
            (fsnap/record-current-base cfg file-id nil))
          {:file-ids file-ids})))))

(defmethod read-import :v1
  [options]
  (db/tx-run! options read-import-v1))

(defmethod read-section :v1/metadata
  [{:keys [::bfc/input]}]
  (let [{:keys [version files]} (read-obj! input)]
    (l/dbg :hint "metadata readed"
           :version (:full version)
           :files (mapv str files)
           ::l/sync? true)
    (vswap! bfc/*state* update :index bfc/update-index files)
    (vswap! bfc/*state* assoc :version version :files files)))

(defn- remap-thumbnails
  [thumbnails file-id]
  (mapv (fn [thumbnail]
          (-> thumbnail
              (assoc :file-id file-id)
              (update :object-id #(str/replace-first % #"^(.*?)/" (str file-id "/")))))
        thumbnails))

(defmethod read-section :v1/files
  [{:keys [::bfc/input ::bfc/project-id ::bfc/name] :as system}]
  (let [imported (volatile! #{})]
    (doseq [[idx expected-file-id] (d/enumerate (-> bfc/*state* deref :files))]
      (let [file    (read-obj! input)
            media   (read-obj! input)
            file-id (:id file)]

        (when (not= file-id expected-file-id)
          (ex/raise :type :validation
                    :code :inconsistent-penpot-file
                    :hint "unexpected file entry in the penpot file"))

        (if (contains? @imported file-id)
          ;; Old exports could repeat a file id in the metadata (the file was
          ;; also one of its own libraries). The entry is read above to keep
          ;; the stream in sync, but the file is imported only once.
          (l/warn :hint "ignoring repeated file entry"
                  :file-id (str file-id)
                  ::l/sync? true)

          (let [file-id'   (bfc/lookup-index file-id)
                file       (bfc/clean-file-features file)
                thumbnails (:thumbnails file)]

            (vswap! imported conj file-id)

            (l/dbg :hint "processing file"
                   :id (str file-id)
                   :features (:features file)
                   :version (-> file :data :version)
                   :media (count media)
                   :thumbnails (count thumbnails)
                   ::l/sync? true)

            (when (seq thumbnails)
              (let [thumbnails (remap-thumbnails thumbnails file-id')]
                (l/dbg :hint "updated index with thumbnails"
                       :total (count thumbnails)
                       ::l/sync? true)
                (vswap! bfc/*state* update :thumbnails bfc/into-vec thumbnails)))

            (let [rows (get-local-media file-id' media)
                  _    (when-not (every? #(contains? rows %) (get-catalog-ids (:data file)))
                         (invalid-media))
                  file (-> file
                           (assoc :id file-id')
                           (cond-> (and (= idx 0) (some? name))
                             (assoc :name name))
                           (assoc :project-id project-id)
                           (dissoc :thumbnails :deleted-at))
                  file (bfc/process-file system file :media-local true)
                  _    (validate-media-references (:data file) rows)
                  file (update file :data
                               (fn [data]
                                 (-> (cond-> data
                                       (contains? data :media)
                                       (update :media update-vals #(dissoc % :deleted-at)))
                                     (mrefs/relink-references rows {}))))]

              (vswap! bfc/*state* update :media into (vals rows))

              ;; All features that are enabled and requires explicit migration
              ;; are added to the state for a posterior migration step.
              (doseq [feature (-> (::bfc/features system)
                                  (set/difference cfeat/no-migration-features)
                                  (set/difference (:features file)))]
                (vswap! bfc/*state* update :pending-to-migrate (fnil conj []) [feature file-id']))

              (l/dbg :hint "create file" :id (str file-id') ::l/sync? true)
              (bfc/save-file! system file ::db/return-keys false)

              file-id')))))))

(defmethod read-section :v1/rels
  [{:keys [::db/conn ::bfc/input ::bfc/timestamp] :as cfg}]
  (let [rels (->> (read-obj! input)
                  (sort-by (fn [{:keys [file-id library-file-id]}]
                             [(str file-id) (str library-file-id)])))
        ids  (into #{} (-> bfc/*state* deref :files))]
    (doseq [{:keys [file-id library-file-id] :as rel} rels]
      (let [rel (-> rel
                    (update :file-id bfc/lookup-index)
                    (update :library-file-id bfc/lookup-index))]

        (if (and (contains? ids file-id)
                 (contains? ids library-file-id)
                 (true? (:is-shared (db/get* conn :file {:id (:library-file-id rel)}))))
          (do
            (libraries/lock-file-graphs conn [(:file-id rel) (:library-file-id rel)])
            (case (bfc/library-link-status cfg (:file-id rel) (:library-file-id rel))
              :self-link
              (l/warn :hint "ignoring self-referencing library link"
                      :file-id (:file-id rel)
                      :lib-id (:library-file-id rel)
                      ::l/sync? true)

              :circular
              (l/warn :hint "ignoring circular library link"
                      :file-id (:file-id rel)
                      :lib-id (:library-file-id rel)
                      ::l/sync? true)

              :ok
              (do
                (l/dbg :hint "create file library link"
                       :file-id (:file-id rel)
                       :lib-id (:library-file-id rel)
                       ::l/sync? true)
                (let [rel-params (dissoc rel :synced-at)]
                  (db/insert! conn :file-library-rel rel-params)
                  (bfc/upsert-file-library-sync! conn {:file-id (:file-id rel-params)
                                                       :library-file-id (:library-file-id rel-params)
                                                       :synced-at (or (:synced-at rel)
                                                                      timestamp)})))))

          (l/warn :hint "ignoring file library link"
                  :file-id (:file-id rel)
                  :lib-id (:library-file-id rel)
                  ::l/sync? true))))))

(defn- store-storage-blob
  [storage timestamp id mdata size resource hash buckets]
  (let [[resource size hash]
        (if (bfc/svg-object? mdata)
          (let [raw (if (bytes? resource)
                      resource
                      (with-open [input (jio/input-stream resource)]
                        (io/read input)))
                {:keys [bytes size hash]} (bfc/sanitize-imported-svg mdata raw)]
            [bytes size hash])
          [resource size hash])]
    (when (seq buckets)
      (let [content (-> (sto/content resource size)
                        (sto/wrap-with-hash hash))]
        (doseq [bucket buckets]
          (let [object (sto/put-object! storage
                                        (assoc mdata
                                               :bucket bucket
                                               ::sto/content content
                                               ::sto/deduplicate? true
                                               ::sto/touched-at timestamp))]
            (vswap! bfc/*state* bfc/assoc-storage-id id bucket (:id object))))))))

(defmethod read-section :v1/sobjects
  [{:keys [::db/conn ::bfc/input ::bfc/timestamp] :as cfg}]
  (let [storage    (sto/resolve cfg)
        ids        (read-obj! input)
        seen       (volatile! {})

        ;; The bucket of every object is decided by the reference that uses
        ;; it: an object shared by references of different buckets is stored
        ;; once per bucket.
        references (-> {}
                       (bfc/collect-storage-references :media (:media @bfc/*state*))
                       (bfc/collect-storage-references :thumbnail (:thumbnails @bfc/*state*)))]

    (doseq [expected-storage-id ids]
      (let [id    (read-uuid! input)
            mdata (d/update-when (read-obj! input) :content-type bfc/normalize-content-type)]

        (when (not= id expected-storage-id)
          (ex/raise :type :validation
                    :code :inconsistent-penpot-file
                    :hint "the penpot file seems corrupt, found unexpected uuid (storage-object-id)"))

        (bfc/check-storage-content-type mdata)

        (l/dbg :hint "readed storage object" :id (str id) ::l/sync? true)

        (let [[size resource] (read-stream! input)]
          (try
            (let [hash      (sto/calculate-hash resource)
                  signature [size (:content-type mdata) hash]]
              (when (and (contains? mdata :hash) (not= hash (:hash mdata)))
                (ex/raise :type :validation
                          :code :inconsistent-penpot-file
                          :hint "storage object content does not match its declared hash"))
              (if-let [previous (get @seen id)]
                (when-not (= previous signature)
                  (ex/raise :type :validation
                            :code :inconsistent-penpot-file
                            :hint "conflicting copies of a storage object"))
                (do
                  (vswap! seen assoc id signature)
                  (store-storage-blob storage timestamp id mdata size resource hash (get references id)))))
            (finally
              (when-not (bytes? resource)
                (fs/delete resource)))))))

    (doseq [item (:media @bfc/*state*)]
      (l/dbg :hint "inserting file media object"
             :id (str (:id item))
             :file-id (str (:file-id item))
             ::l/sync? true)

      (db/insert! conn :file-media-object (resolve-storage-media item)))

    (doseq [item (:thumbnails @bfc/*state*)]
      (let [item (bfc/resolve-storage-row item :thumbnail)]
        (when-not (:media-id item)
          (invalid-media))
        (l/dbg :hint "inserting file object thumbnail"
               :file-id (str (:file-id item))
               :media-id (str (:media-id item))
               :object-id (:object-id item)
               ::l/sync? true)
        (db/insert! conn :file-tagged-object-thumbnail item)))))

;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;
;; HIGH LEVEL API
;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;;

(defn export-files!
  "Do the exportation of a specified file in custom penpot binary
  format. There are some options available for customize the output:

  `::bfc/include-libraries`: additionally to the specified file, all the
  linked libraries also will be included (including transitive
  dependencies).

  `::bfc/embed-assets`: instead of including the libraries, embed in the
  same file library all assets used from external libraries."

  [{:keys [::bfc/file-ids] :as cfg} output]

  (dm/assert!
   "expected a set of uuid's for `::bfc/file-ids` parameter"
   (and (set? file-ids)
        (every? uuid? file-ids)))

  (dm/assert!
   "expected instance of jio/IOFactory for `input`"
   (io/coercible? output))

  (let [id (uuid/next)
        tp (ct/tpoint)
        ab (volatile! false)
        cs (volatile! nil)]
    (try
      (l/info :hint "start exportation" :export-id (str id))
      (pu/with-open [output (io/output-stream output)]
        (binding [*position* (atom 0)]
          (db/tx-run! (db/own-transaction cfg)
                      (fn [cfg]
                        (db/exec-one! cfg ["SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"])
                        (bfc/set-transaction-idle-timeout cfg)
                        (write-export! (assoc cfg ::output output))))))

      (catch java.io.IOException cause
        (vreset! ab true)
        (vreset! cs cause)
        (throw cause))

      (catch Throwable cause
        (vreset! cs cause)
        (vreset! ab true)
        (throw cause))

      (finally
        (l/info :hint "exportation finished" :export-id (str id)
                :elapsed (str (inst-ms (tp)) "ms")
                :aborted @ab
                :cause @cs)))))

(defn import-files!
  [{:keys [::bfc/input] :as cfg}]

  (dm/assert!
   "expected valid profile-id and project-id on `cfg`"
   (and (uuid? (::bfc/profile-id cfg))
        (uuid? (::bfc/project-id cfg))))

  (dm/assert!
   "expected instance of jio/IOFactory for `input`"
   (satisfies? jio/IOFactory input))

  (let [id (uuid/next)
        tp (ct/tpoint)
        cs (volatile! nil)]

    (l/info :hint "import: started" :id (str id))
    (try
      (pu/with-open [input (io/input-stream input)]
        (read-import! (assoc cfg ::bfc/input input)))

      (catch Throwable cause
        (vreset! cs cause)
        (throw cause))

      (finally
        (l/info :hint "import: terminated"
                :id (str id)
                :elapsed (ct/format-duration (tp))
                :error? (some? @cs))))))

