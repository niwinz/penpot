;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.binfile-export-media-lifecycle-test
  (:require
   [app.binfile.common :as bfc]
   [app.binfile.media :as bfmedia]
   [app.binfile.v1 :as v1]
   [app.binfile.v3 :as v3]
   [app.common.files.media-refs :as media]
   [app.common.thumbnails :as thumbnails]
   [app.common.uuid :as uuid]
   [app.db :as db]
   [app.jobs :as jobs]
   [app.storage :as sto]
   [app.storage.tmp :as tmp]
   [app.util.json :as json]
   [backend-tests.helpers :as th]
   [clojure.test :as t]
   [cuerdas.core :as str]
   [datoteka.fs :as fs]
   [datoteka.io :as io]
   [promesa.exec.csp :as sp])
  (:import
   java.io.ByteArrayInputStream
   java.io.ByteArrayOutputStream
   java.io.IOException
   java.nio.file.attribute.PosixFilePermissions
   java.nio.file.DirectoryNotEmptyException
   java.nio.file.Files
   java.nio.file.LinkOption
   java.nio.file.Path
   java.util.Arrays
   java.util.zip.ZipInputStream))

(def ^:private media-bucket "file-media-object")
(def ^:private thumbnail-bucket "file-object-thumbnail")

(defn- with-temp-root
  [f]
  (let [root (Files/createTempDirectory (fs/create-dir tmp/default-tmp-dir)
                                        "test-binfile-export."
                                        (fs/make-permissions "rwx------"))]
    (try
      (with-redefs [tmp/default-tmp-dir (str root)]
        (f))
      (finally
        (fs/delete root)))))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset with-temp-root)

(defn- dir-entries
  [path]
  (with-open [entries (Files/newDirectoryStream (fs/path path))]
    (into #{} (iterator-seq (.iterator entries)))))

(defn- get-scratch-files
  []
  (let [options (make-array LinkOption 0)]
    (into #{}
          (comp (filter #(Files/isDirectory % options))
                (mapcat dir-entries))
          (dir-entries tmp/default-tmp-dir))))

(defn- put-image
  [storage filename bucket]
  (let [path    (fs/path (io/resource (str "backend_tests/test_files/" filename)))
        content (sto/wrap-with-hash (sto/content path) (sto/calculate-hash path))]
    (sto/put-object! storage {::sto/content content
                              :content-type "image/jpeg"
                              :bucket bucket})))

(defn- put-pair
  [filename original-bucket twin-bucket]
  (let [storage (sto/resolve th/*system*)]
    {:original (put-image storage filename original-bucket)
     :twin (put-image storage filename twin-bucket)}))

(defn- create-design
  ([]
   (create-design nil))
  ([thumbnail]
   (let [profile (th/create-profile* 1)
         file    (th/create-file* 1 {:profile-id (:id profile)
                                     :project-id (:default-project-id profile)})
         image   (put-pair "sample.jpg" thumbnail-bucket media-bucket)
         row     (th/create-file-media-object* {:file-id (:id file)
                                                :media-id (get-in image [:original :id])
                                                :mtype "image/jpeg"})]
     (when thumbnail
       (th/db-update! :file-media-object {:thumbnail-id (get-in thumbnail [:original :id])}
                      {:id (:id row)}))
     (db/tx-run! th/*system*
                 (fn [cfg]
                   (let [file  (bfc/get-file cfg (:id file) :realize? true)
                         color {:id uuid/zero
                                :name "Image color"
                                :image (select-keys row [:id :width :height :mtype])}]
                     (bfc/update-file! cfg (assoc-in file [:data :colors uuid/zero] color)))))
     {:profile profile :file file :image image :thumbnail thumbnail})))

(defn- export-v3
  [{:keys [file profile]} output]
  (v3/export-files! (bfc/export-cfg th/*system*
                                    {:profile-id (:id profile)
                                     :file-ids #{(:id file)}
                                     :export-type :detach-libraries
                                     :output output})))

(defn- export-v1
  [{:keys [file profile]} output]
  (v1/export-files! (assoc th/*system*
                           ::bfc/profile-id (:id profile)
                           ::bfc/file-ids #{(:id file)})
                    output))

(defn- export-job
  [job-id {:keys [file]}]
  (th/run-claimed-handler th/*system* job-id
                          {:file-ids #{(:id file)}
                           :export-type :detach-libraries}))

(defn- read-zip
  [^ByteArrayOutputStream output]
  (with-open [zip (ZipInputStream. (ByteArrayInputStream. (.toByteArray output)))]
    (loop [entries {}]
      (if-let [entry (.getNextEntry zip)]
        (recur (assoc entries (.getName entry) (.readAllBytes zip)))
        entries))))

(defn- get-v3-media
  [entries file-id]
  (let [prefix (str "files/" file-id "/media/")]
    (into []
          (keep (fn [[path bytes]]
                  (when (str/starts-with? path prefix)
                    (json/decode bytes))))
          entries)))

(defn- get-v3-object
  [entries id ext]
  (let [prefix (str "objects/" id)]
    {:metadata (some-> (get entries (str prefix ".json")) json/decode)
     :bytes (get entries (str prefix ext))}))

(defn- same-bytes?
  [^bytes expected ^bytes actual]
  (Arrays/equals expected actual))

(defn- read-v1
  [^ByteArrayOutputStream output]
  (binding [v1/*position* (atom 0)]
    (with-open [raw (ByteArrayInputStream. (.toByteArray output))]
      (t/is (= :v1 (v1/read-header! raw)))
      (with-open [input (io/data-input-stream (v1/zstd-input-stream raw))]
        (t/is (= :v1/metadata (v1/read-label! input)))
        (v1/read-obj! input)
        (t/is (= :v1/files (v1/read-label! input)))
        (v1/read-obj! input)
        (let [rows (v1/read-obj! input)]
          (t/is (= :v1/rels (v1/read-label! input)))
          (v1/read-obj! input)
          (t/is (= :v1/sobjects (v1/read-label! input)))
          {:rows rows
           :objects (->> (v1/read-obj! input)
                         (into {}
                               (map (fn [expected-id]
                                      (let [id       (v1/read-uuid! input)
                                            metadata (v1/read-obj! input)
                                            [_ data] (v1/read-stream! input)]
                                        (t/is (= expected-id id))
                                        [id {:metadata metadata :bytes data}])))))})))))

(defn- with-disappearing-objects
  "Allow the initial probes, then make the specified reads report a missing key.
   Record only reads of interest and use real Storage for all other behavior."
  [absent watched f]
  (let [calls    (atom [])
        get-data sto/get-object-data]
    (with-redefs [sto/get-object-data
                  (fn [storage {:keys [id] :as object} opts]
                    (when (contains? watched id)
                      (swap! calls conj id))
                    (if (contains? absent id)
                      (throw (ex-info "storage key disappeared" {:code :object-not-found}))
                      (get-data storage object opts)))]
      (f))
    @calls))

(defn- assert-alias
  [alias {:keys [metadata bytes]} {:keys [original twin]}]
  (t/is (some? alias))
  (t/is (not= (str alias) (str (:id original))))
  (t/is (not= (str alias) (str (:id twin))))
  (t/is (= media-bucket (:bucket metadata)))
  (let [storage (sto/resolve th/*system*)
        object  (sto/get-object storage (:id original))]
    (t/is (= thumbnail-bucket (:bucket (meta object))))
    (t/is (same-bytes? (sto/get-object-bytes storage object) bytes))))

(t/deftest v3-uses-the-originals-when-the-image-and-thumbnail-twins-disappear
  (let [thumbnail (put-pair "sample2.jpg" thumbnail-bucket media-bucket)
        {:keys [file image] :as design} (create-design thumbnail)
        output    (ByteArrayOutputStream.)
        twins     (into #{} (map (comp :id :twin)) [image thumbnail])
        sources   (into #{} (map (comp :id :original)) [image thumbnail])
        calls     (with-disappearing-objects twins (into twins sources)
                    #(export-v3 design output))
        entries   (read-zip output)
        [row :as rows] (get-v3-media entries (:id file))]
    (t/is (= 1 (count rows)))
    (t/is (= [(:id (:twin image)) (:id (:original image))
              (:id (:twin thumbnail)) (:id (:original thumbnail))]
             calls))
    (assert-alias (:mediaId row) (get-v3-object entries (:mediaId row) ".jpg") image)
    (assert-alias (:thumbnailId row) (get-v3-object entries (:thumbnailId row) ".jpg") thumbnail)
    (t/is (not= (:mediaId row) (:thumbnailId row)))
    (t/is (not-any? #(get-in (get-v3-object entries % ".jpg") [:metadata]) twins))
    (t/is (empty? (dir-entries tmp/default-tmp-dir)))))

(t/deftest v1-writes-the-original-and-its-thumbnail-under-media-aliases
  (let [thumbnail (put-pair "sample2.jpg" thumbnail-bucket media-bucket)
        {:keys [image] :as design} (create-design thumbnail)
        output    (ByteArrayOutputStream.)
        twins     (into #{} (map (comp :id :twin)) [image thumbnail])
        _         (with-disappearing-objects twins twins #(export-v1 design output))
        {:keys [rows objects]} (read-v1 output)
        [row]     rows]
    (t/is (= 1 (count rows)))
    (assert-alias (:media-id row) (get objects (:media-id row)) image)
    (assert-alias (:thumbnail-id row) (get objects (:thumbnail-id row)) thumbnail)
    (t/is (= 2 (count objects)))
    (t/is (empty? (dir-entries tmp/default-tmp-dir)))))

(t/deftest v3-substitutes-only-after-both-original-and-twin-are-confirmed-missing
  (let [{:keys [file image] :as design} (create-design)
        source (:id (:original image))
        twin   (:id (:twin image))
        output (ByteArrayOutputStream.)
        calls  (with-disappearing-objects #{source twin} #{source twin} #(export-v3 design output))
        entries (read-zip output)
        [row]   (get-v3-media entries (:id file))]
    (t/is (= [twin source] calls))
    (t/is (= "image/png" (:mtype row)))
    (t/is (same-bytes? (media/get-substitute-bytes)
                       (:bytes (get-v3-object entries (:mediaId row) ".png"))))
    (t/is (empty? (dir-entries tmp/default-tmp-dir)))))

(t/deftest v3-omits-the-image-thumbnail-when-neither-copy-exists
  (let [thumbnail (put-pair "sample2.jpg" thumbnail-bucket media-bucket)
        {:keys [file image] :as design} (create-design thumbnail)
        source    (:id (:original thumbnail))
        twin      (:id (:twin thumbnail))
        output    (ByteArrayOutputStream.)
        calls     (with-disappearing-objects #{source twin} #{source twin} #(export-v3 design output))
        entries   (read-zip output)
        [row]     (get-v3-media entries (:id file))]
    (t/is (= [twin source] calls))
    (t/is (= (str (:id (:twin image))) (:mediaId row)))
    (t/is (not (contains? row :thumbnailId)))
    (t/is (empty? (dir-entries tmp/default-tmp-dir)))))

(t/deftest a-missing-frame-thumbnail-twin-does-not-fall-back
  (let [{:keys [file] :as design} (create-design)
        {:keys [original twin]} (put-pair "sample2.jpg" media-bucket thumbnail-bucket)
        tag    "frame"
        object (thumbnails/fmt-object-id {:file-id (:id file)
                                          :page-id (uuid/next)
                                          :frame-id (uuid/next)
                                          :tag tag})]
    (db/insert! th/*system* :file-tagged-object-thumbnail
                {:file-id (:id file) :tag tag :object-id object :media-id (:id original)})
    (let [calls (with-disappearing-objects #{(:id twin)} #{(:id original) (:id twin)}
                  #(t/is (thrown-with-msg? clojure.lang.ExceptionInfo #"storage key disappeared"
                                           (export-v3 design (ByteArrayOutputStream.)))))]
      (t/is (= [(:id twin)] calls))
      (t/is (empty? (dir-entries tmp/default-tmp-dir))))))

(t/deftest staged-bytes-are-private-and-not-enrolled-in-the-temp-cleaner
  (let [{:keys [image file] :as design} (create-design)
        other     (fs/join tmp/default-tmp-dir "other-attempt")
        _         (fs/create-dir other)
        unrelated (Files/createTempFile other "image." ".tmp" (fs/make-permissions "rw-------"))
        pending   (atom [])
        output    (ByteArrayOutputStream.)
        offer     sp/offer!
        open      bfmedia/open-export-object]
    (with-redefs [sp/offer! (fn [channel value]
                              (if (identical? channel tmp/queue)
                                (do (swap! pending conj (first value)) true)
                                (offer channel value)))
                  bfmedia/open-export-object
                  (fn [storage {:keys [^Path path] :as object}]
                    (t/is (some? path))
                    (when path
                      (let [options (make-array LinkOption 0)]
                        (t/is (= "rw-------"
                                 (PosixFilePermissions/toString (Files/getPosixFilePermissions path options))))
                        (t/is (= "rwx------"
                                 (PosixFilePermissions/toString
                                  (Files/getPosixFilePermissions (.getParent path) options))))))
                    (doseq [path @pending]
                      (Files/deleteIfExists path))
                    (open storage object))]
      (export-v3 design output))
    (let [entries (read-zip output)
          [row]   (get-v3-media entries (:id file))
          bytes   (sto/get-object-bytes (sto/resolve th/*system*) (:original image))]
      (t/is (same-bytes? bytes (:bytes (get-v3-object entries (:mediaId row) ".jpg")))))
    (t/is (empty? @pending))
    (t/is (= #{other} (dir-entries tmp/default-tmp-dir)))
    (t/is (= #{unrelated} (dir-entries other)))))

(defn- assert-no-job-artifact
  [job-id before]
  (t/is (nil? (:resource-id (jobs/get-job th/*system* job-id))))
  (t/is (= before (count (th/db-exec! ["SELECT id FROM storage_object"]))))
  (t/is (empty? (dir-entries tmp/default-tmp-dir))))

(t/deftest the-export-job-propagates-a-twin-open-error-and-cleans-up
  (let [{:keys [profile image] :as design} (create-design)
        job-id   (th/create-job* :export-binfile {:profile-id (:id profile)})
        before   (count (th/db-exec! ["SELECT id FROM storage_object"]))
        get-data sto/get-object-data
        failure  (IOException. "open failed")]
    (with-redefs [sto/get-object-data
                  (fn [storage {:keys [id] :as object} opts]
                    (cond
                      (= id (:id (:twin image)))
                      (do (t/is (= 1 (count (get-scratch-files))))
                          (throw failure))

                      (= id (:id (:original image)))
                      (throw (AssertionError. "An operational error is not absence"))

                      :else
                      (get-data storage object opts)))]
      (let [cause (try (export-job job-id design) nil (catch IOException cause cause))]
        (t/is (identical? failure cause))))
    (assert-no-job-artifact job-id before)))

(t/deftest the-export-job-does-not-retry-a-short-twin-read
  (let [{:keys [profile image] :as design} (create-design)
        job-id   (th/create-job* :export-binfile {:profile-id (:id profile)})
        before   (count (th/db-exec! ["SELECT id FROM storage_object"]))
        get-data sto/get-object-data]
    (with-redefs [sto/get-object-data
                  (fn [storage {:keys [id] :as object} opts]
                    (cond
                      (= id (:id (:twin image)))
                      (ByteArrayInputStream. (byte-array 1))

                      (= id (:id (:original image)))
                      (throw (AssertionError. "A short read is not absence"))

                      :else
                      (get-data storage object opts)))]
      (let [cause (try (export-job job-id design) nil (catch clojure.lang.ExceptionInfo cause cause))]
        (t/is (= :storage-object-size-mismatch (:code (ex-data cause))))))
    (assert-no-job-artifact job-id before)))

(t/deftest cleanup-attempts-every-path-without-masking-the-output-failure
  (let [thumbnail (put-pair "sample2.jpg" thumbnail-bucket media-bucket)
        design    (create-design thumbnail)
        newest    (atom nil)
        older     (atom nil)
        closed    (atom false)
        get-data  sto/get-object-data
        failure   (IOException. "output close failed")
        output    (proxy [ByteArrayOutputStream] []
                    (close []
                      (when (compare-and-set! closed false true)
                        (when-let [path @newest]
                          (Files/delete path)
                          (fs/create-dir path)
                          (Files/createTempFile path "hold." ".tmp" (fs/make-permissions "rw-------")))
                        (throw failure))))]
    (let [cause (with-redefs [sto/get-object-data
                              (fn [storage {:keys [id] :as object} opts]
                                (when (= id (:id (:twin thumbnail)))
                                  (let [files (get-scratch-files)]
                                    (t/is (= 2 (count files)))
                                    ;; The latest file has been registered but has no bytes yet.
                                    (reset! newest (first (filter #(zero? (Files/size %)) files)))
                                    (reset! older (disj files @newest))))
                                (get-data storage object opts))]
                  (try (export-v3 design output) nil (catch IOException cause cause)))]
      (t/is (identical? failure cause))
      (t/is (some #(instance? DirectoryNotEmptyException %) (some-> cause .getSuppressed)))
      (t/is (= #{@newest} (get-scratch-files)))
      (t/is (not-any? fs/exists? @older)))))

(t/deftest cancelling-an-export-job-cleans-staged-bytes-without-publishing
  (let [{:keys [profile] :as design} (create-design)
        job-id (th/create-job* :export-binfile {:profile-id (:id profile)})
        before (count (th/db-exec! ["SELECT id FROM storage_object"]))
        open   bfmedia/open-export-object]
    (with-redefs [bfmedia/open-export-object
                  (fn [storage object]
                    (t/is (= 1 (count (get-scratch-files))))
                    (jobs/cancel th/*system* job-id)
                    (open storage object))]
      (t/is (thrown-with-msg? clojure.lang.ExceptionInfo #"no longer active"
                              (export-job job-id design))))
    (t/is (= "cancelled" (:status (jobs/get-job th/*system* job-id))))
    (assert-no-job-artifact job-id before)))

(t/deftest an-export-that-loses-its-attempt-cleans-staged-bytes-without-publishing
  (let [{:keys [profile] :as design} (create-design)
        job-id (th/create-job* :export-binfile {:profile-id (:id profile)})
        before (count (th/db-exec! ["SELECT id FROM storage_object"]))
        open   bfmedia/open-export-object]
    (with-redefs [bfmedia/open-export-object
                  (fn [storage object]
                    (t/is (= 1 (count (get-scratch-files))))
                    (th/db-update! :job {:attempt-token (uuid/random)} {:id job-id})
                    (open storage object))]
      (t/is (thrown-with-msg? clojure.lang.ExceptionInfo #"no longer active"
                              (export-job job-id design))))
    (assert-no-job-artifact job-id before)))
