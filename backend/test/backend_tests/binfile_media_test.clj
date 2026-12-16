;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.binfile-media-test
  (:require
   [app.binfile.common :as bfc]
   [app.binfile.media :as bfm]
   [app.binfile.v3 :as v3]
   [app.common.files.changes :as changes]
   [app.common.files.media-refs :as media]
   [app.common.json :as json]
   [app.common.thumbnails :as thumbnails]
   [app.common.time :as ct]
   [app.common.types.file :as ctf]
   [app.common.uuid :as uuid]
   [app.db :as db]
   [app.storage :as sto]
   [app.storage.tmp :as tmp]
   [backend-tests.helpers :as th]
   [clojure.test :as t]
   [datoteka.fs :as fs]
   [datoteka.io :as io])
  (:import
   java.io.ByteArrayInputStream
   java.io.InputStream
   java.io.SequenceInputStream
   java.util.zip.ZipEntry
   java.util.zip.ZipFile
   java.util.zip.ZipOutputStream
   javax.imageio.ImageIO))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset)

(defn- create-file
  [n profile]
  (assoc (th/create-file* n {:profile-id (:id profile)
                             :project-id (:default-project-id profile)})
         :team-id (:default-team-id profile)
         :data {}))

(defn- create-media
  [file]
  (let [storage (sto/resolve th/*system*)
        object  (sto/put-object! storage {::sto/content (sto/content (media/get-substitute-bytes))
                                          :content-type "image/png"
                                          :bucket "file-media-object"})]
    (th/create-file-media-object* {:file-id (:id file)
                                   :media-id (:id object)
                                   :mtype "image/png"})))

(defn- using-image
  [file image]
  (assoc-in file [:data :colors uuid/zero]
            {:id uuid/zero
             :name "Image color"
             :image (select-keys image [:id :width :height :mtype])}))

(defn- export-media
  [profile file resolve-row substitute-storage]
  (db/tx-run! th/*system*
              (fn [cfg]
                (binding [bfc/*state* (volatile! (bfc/initial-state))]
                  (bfm/prepare-export (assoc cfg ::bfc/profile-id (:id profile))
                                      file resolve-row substitute-storage)))))

(t/deftest export-recovers-an-exact-match-from-a-marked-same-team-file
  (let [profile  (th/create-profile* 1)
        owner    (create-file 1 profile)
        consumer (create-file 2 profile)
        image    (create-media owner)]
    (db/update! th/*system* :file {:deleted-at (ct/now)} {:id (:id owner)})
    (let [{:keys [file rows]} (export-media profile (using-image consumer image) identity
                                            #(throw (ex-info "Unexpected substitute" {})))
          row                 (first rows)]
      (t/is (= 1 (count rows)))
      (t/is (= (:media-id image) (:media-id row)))
      (t/is (= (:id consumer) (:file-id row)))
      (t/is (not= (:id image) (:id row)))
      (t/is (= (:id row) (get-in file [:data :colors uuid/zero :image :id])))
      (t/is (some? (:deleted-at (th/db-get :file {:id (:id owner)} {::db/remove-deleted false})))))))

(t/deftest export-substitutes-without-resolving-a-row-from-an-unreadable-team
  (let [profile     (th/create-profile* 1)
        other       (th/create-profile* 2)
        consumer    (create-file 1 profile)
        owner       (create-file 2 other)
        image       (create-media owner)
        placeholder (uuid/next)
        {:keys [file rows]}
        (export-media profile (using-image consumer image)
                      (fn [_] (throw (ex-info "Unreadable row reached Storage" {})))
                      (constantly placeholder))
        row         (first rows)]
    (t/is (= 1 (count rows)))
    (t/is (= placeholder (:media-id row)))
    (t/is (= (:id consumer) (:file-id row)))
    (t/is (not= (:id image) (:id row)))
    (t/is (= {:id (:id row) :width 1 :height 1 :mtype "image/png"}
             (get-in file [:data :colors uuid/zero :image])))))

(t/deftest export-omits-unavailable-catalog-only-entries
  (let [profile  (th/create-profile* 1)
        consumer (create-file 1 profile)
        media-id (uuid/next)
        consumer (assoc-in consumer [:data :media media-id] {:id media-id})
        {:keys [file rows]}
        (export-media profile consumer identity #(throw (ex-info "Unexpected substitute" {})))]
    (t/is (empty? rows))
    (t/is (empty? (get-in file [:data :media])))))

(t/deftest substitute-is-a-transparent-png
  (with-open [input (ByteArrayInputStream. (media/get-substitute-bytes))]
    (let [image (ImageIO/read input)]
      (t/is (= 1 (.getWidth image)))
      (t/is (= 1 (.getHeight image)))
      (t/is (zero? (.getRGB image 0 0))))))

(defn- save-image-color
  [file image]
  (db/tx-run! th/*system*
              (fn [cfg]
                (let [file (bfc/get-file cfg (:id file) :realize? true)]
                  (bfc/update-file! cfg (using-image file image))))))

(defn- save-image-catalog
  [file image]
  (db/tx-run! th/*system*
              (fn [cfg]
                (let [file (bfc/get-file cfg (:id file) :realize? true)]
                  (bfc/update-file! cfg (assoc-in file [:data :media (:id image)] image))))))

(defn- export-file
  [profile files path]
  (v3/export-files! (bfc/export-cfg th/*system*
                                    {:file-ids (into #{} (map :id) files)
                                     :profile-id (:id profile)
                                     :export-type :detach-libraries
                                     :output path})))

(defn- import-files
  [profile path]
  (:file-ids
   (v3/import-files! (assoc th/*system*
                            ::bfc/input path
                            ::bfc/profile-id (:id profile)
                            ::bfc/team-id (:default-team-id profile)
                            ::bfc/project-id (:default-project-id profile)))))

(defn- rewrite-zip
  ([source target entry-name]
   (rewrite-zip source target entry-name
                (fn [_ ^InputStream input output] (.transferTo input output))))
  ([source target entry-name write]
   (with-open [source (ZipFile. (fs/file source))
               target (ZipOutputStream. (io/output-stream target))]
     (doseq [^ZipEntry entry (enumeration-seq (.entries source))]
       (when-let [name (entry-name (.getName entry))]
         (.putNextEntry target (ZipEntry. name))
         (with-open [input (.getInputStream source entry)]
           (write name input target))
         (.closeEntry target))))))

(defn- write-json
  [output value]
  (let [writer (io/writer output :encoding "UTF-8")]
    (json/write writer value)
    (.flush ^java.io.Writer writer)))

(defn- update-zip-json
  [source target path update-json]
  (rewrite-zip source target identity
               (fn [name ^InputStream input output]
                 (if (= path name)
                   (write-json output (update-json (json/read (io/reader input :encoding "UTF-8"))))
                   (.transferTo input output)))))

(defn- get-import-error
  [profile path]
  (try
    (import-files profile path)
    nil
    (catch clojure.lang.ExceptionInfo cause
      (ex-data cause))))

(defn- get-color-image
  [file-id]
  (let [file (bfc/get-file th/*system* file-id :realize? true :read-only? true)]
    (get-in file [:data :colors uuid/zero :image])))

(t/deftest v3-import-recovers-an-image-record-under-another-file
  (let [profile  (th/create-profile* 1)
        consumer (create-file 1 profile)
        donor    (create-file 2 profile)
        image    (create-media consumer)
        original (tmp/tempfile)
        changed  (tmp/tempfile)
        prefix   (str "files/" (:id consumer) "/media/")]
    (try
      (save-image-color consumer image)
      (export-file profile [consumer donor] original)
      (rewrite-zip original changed
                   (fn [name]
                     (if (.startsWith ^String name prefix)
                       (str "files/" (:id donor) "/media/" (subs name (count prefix)))
                       name)))
      (let [files          (import-files profile changed)
            with-image     (some (fn [id] (when-let [image (get-color-image id)] [id image])) files)
            [owner-id img] with-image
            recovered      (th/db-get :file-media-object {:id (:id img)})
            donor-id       (first (remove #{owner-id} files))]
        (t/is (= 2 (count files)))
        (t/is (= owner-id (:file-id recovered)))
        (t/is (= (:width image) (:width img)))
        (t/is (= (:height image) (:height img)))
        (t/is (= 1 (count (th/db-query :file-media-object {:file-id donor-id
                                                           :media-id (:media-id recovered)})))))
      (finally
        (fs/delete original)
        (fs/delete changed)))))

(t/deftest v3-import-substitutes-when-the-archive-omits-image-binaries
  (let [profile  (th/create-profile* 1)
        consumer (create-file 1 profile)
        image    (create-media consumer)
        original (tmp/tempfile)
        changed  (tmp/tempfile)]
    (try
      (save-image-color consumer image)
      (save-image-catalog consumer image)
      (export-file profile [consumer] original)
      (rewrite-zip original changed
                   (fn [name]
                     (when-not (.startsWith ^String name "objects/") name)))
      (let [file-id (first (import-files profile changed))
            file    (bfc/get-file th/*system* file-id :realize? true :read-only? true)
            image   (get-color-image file-id)
            row     (th/db-get :file-media-object {:id (:id image)})
            entry   (get-in file [:data :media (:id image)])]
        (t/is (= file-id (:file-id row)))
        (t/is (= "image/png" (:mtype image)))
        (t/is (= 1 (:width image)))
        (t/is (= 1 (:height image)))
        (t/is (= 1 (:width (ctf/check-file-media entry))))
        (t/is (= (:media-id row) (:media-id entry))))
      (finally
        (fs/delete original)
        (fs/delete changed)))))

(t/deftest v3-import-rejects-corrupted-object-metadata-before-recovering-a-missing-original
  (let [profile    (th/create-profile* 1)
        consumer   (create-file 1 profile)
        image      (create-media consumer)
        dest       (th/create-profile* 2)
        original   (tmp/tempfile)
        changed    (tmp/tempfile)
        get-stream @#'v3/zip-entry-stream]
    (try
      (save-image-color consumer image)
      (export-file profile [consumer] original)
      (rewrite-zip original changed
                   #(when-not (and (.startsWith ^String % "objects/") (.endsWith ^String % ".png")) %))
      (with-redefs-fn {#'v3/zip-entry-stream
                       (fn [zip ^ZipEntry entry]
                         (let [input (get-stream zip entry)]
                           (if (re-matches #"objects/[^/]+\.json" (.getName entry))
                             (SequenceInputStream. input (ByteArrayInputStream. (byte-array [32])))
                             input)))}
        #(t/is (= :inconsistent-penpot-file (:code (get-import-error dest changed)))))
      (t/is (empty? (th/db-query :file {:project-id (:default-project-id dest)})))
      (t/is (= [(:id image)] (mapv :id (th/db-exec! ["SELECT id FROM file_media_object"]))))
      (t/is (empty? (th/db-exec! ["SELECT file_id FROM file_library_rel"])))
      (finally
        (fs/delete original)
        (fs/delete changed)))))

(t/deftest v3-export-reuses-one-object-with-separate-media-rows
  (let [profile     (th/create-profile* 1)
        owner       (create-file 1 profile)
        first-copy  (create-file 2 profile)
        second-copy (create-file 3 profile)
        image       (create-media owner)
        path        (tmp/tempfile)]
    (try
      (run! #(save-image-color % image) [owner first-copy second-copy])
      (export-file profile [owner first-copy second-copy] path)
      (with-open [zip (ZipFile. (fs/file path))]
        (let [names (map #(.getName ^ZipEntry %) (enumeration-seq (.entries zip)))]
          (t/is (= 2 (count (filter #(.startsWith ^String % "objects/") names))))))
      (let [ids   (import-files profile path)
            refs  (mapv (fn [file-id]
                          (let [image (get-color-image file-id)
                                row   (th/db-get :file-media-object {:id (:id image)})]
                            (t/is (= file-id (:file-id row)))
                            row))
                        ids)]
        (t/is (= 3 (count (into #{} (map :id) refs))))
        (t/is (= 1 (count (into #{} (map :media-id) refs))))
        (t/is (every? (fn [id]
                        (empty? (get-in (bfc/get-file th/*system* id :realize? true :read-only? true)
                                        [:data :media])))
                      ids)))
      (finally
        (fs/delete path)))))

(t/deftest v3-round-trip-retains-catalog-only-images
  (let [profile   (th/create-profile* 1)
        consumer  (create-file 1 profile)
        image     (create-media consumer)
        first-zip (tmp/tempfile)
        next-zip  (tmp/tempfile)]
    (try
      (save-image-catalog consumer image)
      (export-file profile [consumer] first-zip)
      (let [id   (first (import-files profile first-zip))
            file (bfc/get-file th/*system* id :realize? true :read-only? true)]
        (export-file profile [file] next-zip))
      (let [id    (first (import-files profile next-zip))
            file  (bfc/get-file th/*system* id :realize? true :read-only? true)
            items (get-in file [:data :media])
            entry (first (vals items))
            row   (th/db-get :file-media-object {:id (:id entry)})]
        (t/is (= 1 (count items)))
        (t/is (= id (:file-id row)))
        (t/is (= (:media-id row) (:media-id entry)))
        (t/is (= #{(:id row)} (set (keys items))))
        (t/is (= (select-keys row [:name :width :height :mtype])
                 (select-keys entry [:name :width :height :mtype])))
        (t/is (= entry (ctf/check-file-media entry)))
        (let [without (changes/process-changes (:data file) [{:type :del-media :id (:id entry)}])
              undone  (changes/process-changes without [{:type :add-media :object entry}])]
          (t/is (empty? (:media without)))
          (t/is (= items (:media undone)))))
      (finally
        (fs/delete first-zip)
        (fs/delete next-zip)))))

(t/deftest v3-rejects-a-catalog-with-a-non-uuid-entry
  (let [profile  (th/create-profile* 1)
        consumer (create-file 1 profile)
        dest     (th/create-profile* 2)
        original (tmp/tempfile)
        changed  (tmp/tempfile)]
    (try
      (export-file profile [consumer] original)
      (update-zip-json original changed (str "files/" (:id consumer) ".json")
                       #(assoc % "mediaCatalog" ["not-a-media-id"]))
      (t/is (= :validation (:type (get-import-error dest changed))))
      (t/is (empty? (th/db-query :file {:project-id (:default-project-id dest)})))
      (t/is (empty? (th/db-exec! ["SELECT id FROM file_media_object"])))
      (finally
        (fs/delete original)
        (fs/delete changed)))))

(t/deftest v3-accepts-a-catalog-with-a-missing-unused-original
  (let [profile  (th/create-profile* 1)
        consumer (create-file 1 profile)
        original (tmp/tempfile)
        changed  (tmp/tempfile)]
    (try
      (export-file profile [consumer] original)
      (update-zip-json original changed (str "files/" (:id consumer) ".json")
                       #(assoc % "mediaCatalog" [(str (uuid/next))]))
      (let [id   (first (import-files profile changed))
            file (bfc/get-file th/*system* id :realize? true :read-only? true)]
        (t/is (empty? (get-in file [:data :media])))
        (t/is (empty? (th/db-query :file-media-object {:file-id id}))))
      (finally
        (fs/delete original)
        (fs/delete changed)))))

(t/deftest storage-reference-colliding-with-file-id-uses-an-archive-alias
  (let [id     (uuid/next)
        bucket "file-media-object"
        object (with-meta {:id id} {:bucket bucket})]
    (with-redefs [sto/get-object (constantly object)]
      (binding [bfc/*state* (volatile! (assoc (bfc/initial-state) :reserved-wire-ids #{id}))]
        (let [alias (bfc/resolve-storage-reference nil id bucket)]
          (t/is (not= id alias))
          (t/is (= #{alias} (:storage-objects @bfc/*state*)))
          (t/is (= {:source-id id :bucket bucket}
                   (get-in @bfc/*state* [:storage-aliases alias]))))))))

(t/deftest v3-import-still-requires-page-and-frame-thumbnail-bytes
  (let [profile  (th/create-profile* 1)
        consumer (create-file 1 profile)
        image    (create-media consumer)
        original (tmp/tempfile)
        changed  (tmp/tempfile)
        tag      "frame"
        object   (thumbnails/fmt-object-id {:file-id (:id consumer)
                                            :page-id (uuid/next)
                                            :frame-id (uuid/next)
                                            :tag tag})]
    (try
      (save-image-color consumer image)
      (db/insert! th/*system* :file-tagged-object-thumbnail
                  {:file-id (:id consumer) :tag tag :object-id object :media-id (:media-id image)})
      (export-file profile [consumer] original)
      (rewrite-zip original changed
                   (fn [name]
                     (when-not (.startsWith ^String name "objects/") name)))
      (let [error (try
                    (import-files profile changed)
                    nil
                    (catch clojure.lang.ExceptionInfo cause
                      (ex-data cause)))]
        (t/is (= :inconsistent-penpot-file (:code error)))
        (t/is (= [(:id consumer)]
                 (mapv :id (th/db-query :file {:project-id (:default-project-id profile)})))))
      (finally
        (fs/delete original)
        (fs/delete changed)))))
