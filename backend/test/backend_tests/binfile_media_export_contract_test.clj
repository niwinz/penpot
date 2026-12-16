;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.binfile-media-export-contract-test
  (:require
   [app.binfile.common :as bfc]
   [app.binfile.v1 :as v1]
   [app.binfile.v3 :as v3]
   [app.common.files.media-refs :as media]
   [app.common.json :as json]
   [app.common.time :as ct]
   [app.common.uuid :as uuid]
   [app.config :as cf]
   [app.db :as db]
   [app.features.deletion-model :as deletion-model]
   [app.nitrate :as nitrate]
   [app.rpc :as-alias rpc]
   [app.rpc.permissions :as perms]
   [app.storage :as sto]
   [app.storage.tmp :as tmp]
   [backend-tests.helpers :as th]
   [clojure.java.io :as io]
   [clojure.string :as str]
   [clojure.test :as t]
   [datoteka.fs :as fs])
  (:import
   java.awt.image.BufferedImage
   java.io.ByteArrayOutputStream
   java.io.InputStream
   java.util.zip.ZipEntry
   java.util.zip.ZipFile
   javax.imageio.ImageIO))

(t/use-fixtures :once th/state-init)
(t/use-fixtures :each th/database-reset)

(defn- create-file
  [n profile & {:as params}]
  (th/create-file* n (merge {:profile-id (:id profile)
                             :project-id (:default-project-id profile)}
                            params)))

(defn- png-bytes
  [rgb]
  (let [image  (BufferedImage. 2 2 BufferedImage/TYPE_INT_RGB)
        output (ByteArrayOutputStream.)]
    (.setRGB image 0 0 (int rgb))
    (ImageIO/write image "png" output)
    (.toByteArray output)))

(defn- create-media
  [file rgb]
  (let [bytes  (png-bytes rgb)
        object (sto/put-object! (sto/resolve th/*system*)
                                {::sto/content (sto/content bytes)
                                 :content-type "image/png"
                                 :bucket "file-media-object"})
        row    (th/create-file-media-object* {:file-id (:id file)
                                              :media-id (:id object)
                                              :name "Sample original"
                                              :mtype "image/png"
                                              :width 2
                                              :height 2})]
    {:row row :bytes (vec bytes)}))

(defn- save-colors
  [file colors catalog]
  (db/tx-run! th/*system*
              (fn [cfg]
                (let [file (bfc/get-file cfg (:id file) :realize? true)]
                  (bfc/update-file! cfg
                                    (-> file
                                        (update-in [:data :colors] merge colors)
                                        (update-in [:data :media] merge catalog)))))))

(defn- image-color
  [id row]
  {:id id :name "Image color" :image (select-keys row [:id :width :height :mtype])})

(defn- get-file
  [id]
  (bfc/get-file th/*system* id :realize? true :read-only? true))

(defn- export-v3
  [profile files mode path]
  (v3/export-files! (bfc/export-cfg th/*system* {:file-ids (set (map :id files))
                                                 :profile-id (:id profile)
                                                 :export-type mode
                                                 :output path})))

(defn- import-cfg
  [profile path]
  (assoc th/*system*
         ::bfc/input path
         ::bfc/profile-id (:id profile)
         ::bfc/team-id (:default-team-id profile)
         ::bfc/project-id (:default-project-id profile)))

(defn- get-zip-json
  [^ZipFile zip ^String path decode]
  (when-let [entry (.getEntry zip path)]
    (with-open [reader (io/reader (.getInputStream zip entry) :encoding "UTF-8")]
      (decode (json/read reader :key-fn json/read-kebab-key)))))

(defn- get-zip-png
  [^ZipFile zip id]
  (when-let [entry (.getEntry zip (str "objects/" id ".png"))]
    (with-open [^InputStream input (.getInputStream zip entry)]
      (vec (.readAllBytes input)))))

(defn- get-wire-images
  [zip file-id color-ids]
  (into {}
        (map (fn [color-id]
               (let [image (:image (get-zip-json zip (str "files/" file-id "/colors/" color-id ".json")
                                                 v3/decode-color))
                     row   (get-zip-json zip (str "files/" file-id "/media/" (:id image) ".json")
                                         v3/decode-media)]
                 (t/is (uuid? (:id image)))
                 (t/is (= (:id image) (:id row)))
                 [color-id {:image image :row row :bytes (get-zip-png zip (:media-id row))}])))
        color-ids))

(defn- get-imported-images
  [file color-ids]
  (let [storage (sto/resolve th/*system*)]
    (into {}
          (map (fn [color-id]
                 (let [image  (get-in file [:data :colors color-id :image])
                       row    (th/db-get :file-media-object {:id (:id image)})
                       object (sto/get-object storage (:media-id row))]
                   (t/is (uuid? (:id image)))
                   (t/is (= (:id file) (:file-id row)))
                   (t/is (= "file-media-object" (:bucket (meta object))))
                   [color-id {:image image :row row
                              :bytes (some->> object (sto/get-object-bytes storage) vec)}])))
          color-ids)))

(defn- observe-storage
  [f]
  (let [accesses (atom #{})
        metadata sto/get-object
        probe    sto/readable-object?
        stream   sto/get-object-data
        bytes    sto/get-object-bytes]
    (with-redefs [sto/get-object (fn [storage id & opts]
                                   (swap! accesses conj id)
                                   (apply metadata storage id opts))
                  sto/readable-object? (fn [storage object]
                                         (swap! accesses conj (:id object))
                                         (probe storage object))
                  sto/get-object-data (fn [storage object & opts]
                                        (swap! accesses conj (:id object))
                                        (apply stream storage object opts))
                  sto/get-object-bytes (fn [storage object & opts]
                                         (swap! accesses conj (:id object))
                                         (apply bytes storage object opts))]
      (f))
    @accesses))

(defn- create-recovery-fixture
  [same-team]
  (let [reader   (th/create-profile* 1 {:is-active true})
        author   (if same-team reader (th/create-profile* 2 {:is-active true}))
        project  (th/create-project* 1 {:profile-id (:id author) :team-id (:default-team-id author)})
        owner    (create-file 1 author :project-id (:id project))
        consumer (create-file 2 reader)
        original (create-media owner 0x614826)]
    {:reader reader :author author :owner owner :consumer consumer :original original}))

(defn- assert-recovery
  [{:keys [reader owner consumer original]} recover & {:keys [reference-id]
                                                       :or {reference-id (get-in original [:row :id])}}]
  (let [actual-id  (uuid/next)
        absent-id  (uuid/next)
        absent-ref (uuid/next)
        row        (:row original)
        expected   (if recover (:bytes original) (vec (media/get-substitute-bytes)))
        path       (tmp/tempfile :suffix ".penpot")]
    (try
      (save-colors consumer {actual-id (image-color actual-id (assoc row :id reference-id))
                             absent-id (image-color absent-id (assoc row :id absent-ref))}
                   {})
      (let [accesses (observe-storage #(export-v3 reader [consumer] :detach-libraries path))]
        (t/is (= recover (contains? accesses (:media-id row)))))
      (with-open [zip (ZipFile. (fs/file path))]
        (let [manifest (get-zip-json zip "manifest.json" v3/decode-manifest)
              images   (get-wire-images zip (:id consumer) [actual-id absent-id])]
          (t/is (= [(:id consumer)] (mapv :id (:files manifest))))
          (t/is (nil? (.getEntry zip (str "files/" (:id owner) ".json"))))
          (t/is (= expected (get-in images [actual-id :bytes])))
          (when-not recover
            (let [actual (get images actual-id)
                  absent (get images absent-id)]
              (t/is (= (:bytes absent) (:bytes actual)))
              (t/is (= (dissoc (:image absent) :id) (dissoc (:image actual) :id)))
              (t/is (= (select-keys (:row absent) [:media-id :name :width :height :mtype])
                       (select-keys (:row actual) [:media-id :name :width :height :mtype])))))))
      (let [[file-id] (:file-ids (v3/import-files! (import-cfg reader path)))
            images    (get-imported-images (get-file file-id) [actual-id absent-id])]
        (t/is (= expected (get-in images [actual-id :bytes])))
        (t/is (not= (:id row) (get-in images [actual-id :row :id]))))
      (finally
        (fs/delete path)))))

(defn- assert-root-denied
  [reader owner]
  (let [path (tmp/tempfile :suffix ".penpot")]
    (try
      (let [error (try
                    (export-v3 reader [owner] :include-libraries path)
                    nil
                    (catch clojure.lang.ExceptionInfo cause
                      (ex-data cause)))]
        (t/is (= {:type :not-found :code :object-not-found}
                 (select-keys error [:type :code]))))
      (finally
        (fs/delete path)))))

(t/deftest v3-recovers-live-cross-team-image-with-direct-read-access
  (let [{:keys [reader author owner] :as fixture} (create-recovery-fixture false)]
    (th/create-team-role* {:profile-id (:id reader) :team-id (:default-team-id author) :role :viewer})
    (t/is (:can-read (bfc/get-file-permissions th/*pool* (:id reader) (:id owner))))
    (assert-recovery fixture true)))

(t/deftest v3-does-not-treat-a-share-link-as-direct-media-read
  (let [{:keys [reader author owner] :as fixture} (create-recovery-fixture false)
        link (:result (th/command! {::th/type :create-share-link
                                    ::rpc/profile-id (:id author)
                                    :file-id (:id owner)
                                    :pages (set (get-in owner [:data :pages]))
                                    :who-comment "all" :who-inspect "all"}))]
    (t/is (= :share-link (:type (bfc/get-file-permissions th/*pool* (:id reader) (:id owner) (:id link)))))
    (t/is (nil? (bfc/get-file-permissions th/*pool* (:id reader) (:id owner))))
    (assert-root-denied reader owner)
    (assert-recovery fixture false)))

(t/deftest v3-does-not-treat-nitrate-owner-fallback-as-direct-media-read
  (let [{:keys [reader author owner] :as fixture} (create-recovery-fixture false)]
    (with-redefs [nitrate/organization-owner-of-team?
                  (fn [_ profile-id team-id]
                    (and (= (:id reader) profile-id) (= (:default-team-id author) team-id)))]
      (t/is (:can-read (perms/get-file-read-permissions th/*system* (:id reader) (:id owner))))
      (t/is (nil? (bfc/get-file-permissions th/*pool* (:id reader) (:id owner))))
      (assert-recovery fixture false))))

(t/deftest v3-does-not-resolve-an-image-by-storage-id
  (let [{:keys [original] :as fixture} (create-recovery-fixture true)]
    (assert-recovery fixture false :reference-id (get-in original [:row :media-id]))))

(t/deftest v3-recovers-marked-file-media-for-a-current-member-of-the-same-team
  (let [{:keys [reader owner] :as fixture} (create-recovery-fixture true)]
    (th/mark-file-deleted* {:id (:id owner)})
    (let [mark (:deleted-at (th/db-get :file {:id (:id owner)} {::db/remove-deleted false}))]
      (t/is (some? mark))
      (assert-root-denied reader owner)
      (assert-recovery fixture true)
      (t/is (= mark (:deleted-at (th/db-get :file {:id (:id owner)} {::db/remove-deleted false})))))))

(t/deftest v3-does-not-recover-marked-file-media-under-a-marked-project
  (let [{:keys [reader owner] :as fixture} (create-recovery-fixture true)]
    (th/mark-file-deleted* {:id (:id owner)})
    (th/db-update! :project {:deleted-at (ct/now)} {:id (:project-id owner)})
    (assert-root-denied reader owner)
    (assert-recovery fixture false)))

(t/deftest v3-does-not-recover-media-under-a-marked-team
  (let [{:keys [reader author owner] :as fixture} (create-recovery-fixture false)
        team-id (:default-team-id author)]
    (th/create-team-role* {:profile-id (:id reader) :team-id team-id :role :viewer})
    (t/is (:can-read (bfc/get-file-permissions th/*pool* (:id reader) (:id owner))))
    (th/db-update! :team {:deleted-at (ct/now)} {:id team-id})
    (assert-root-denied reader owner)
    (assert-recovery fixture false)))

(t/deftest v3-does-not-recover-media-from-a-team-hidden-by-sole-owner-deletion
  (let [{:keys [reader author owner] :as fixture} (create-recovery-fixture false)]
    (th/db-update! :profile {:deleted-at (ct/now)} {:id (:id author)})
    (t/is (deletion-model/profile-root-hidden-team? th/*pool* (:default-team-id author)))
    (assert-root-denied reader owner)
    (assert-recovery fixture false)))

(t/deftest v3-does-not-recover-an-image-after-source-membership-is-revoked
  (let [{:keys [reader author owner] :as fixture} (create-recovery-fixture false)
        membership {:profile-id (:id reader) :team-id (:default-team-id author)}]
    (th/create-team-role* (assoc membership :role :viewer))
    (t/is (:can-read (bfc/get-file-permissions th/*pool* (:id reader) (:id owner))))
    (th/db-delete! :team-profile-rel membership)
    (assert-root-denied reader owner)
    (assert-recovery fixture false)))

(t/deftest v3-same-team-exception-does-not-extend-to-a-marked-cross-team-source
  (let [{:keys [reader author owner] :as fixture} (create-recovery-fixture false)]
    (th/create-team-role* {:profile-id (:id reader) :team-id (:default-team-id author) :role :viewer})
    (th/mark-file-deleted* {:id (:id owner)})
    (assert-recovery fixture false)))

(t/deftest v3-including-a-marked-library-does-not-grant-media-access-to-a-nonmember
  (let [author        (th/create-profile* 1)
        reader        (th/create-profile* 2)
        consumer      (create-file 1 author)
        library       (create-file 2 author :is-shared true)
        {:keys [row]} (create-media library 0x614826)
        color-id      (uuid/next)
        edge          [(:id consumer) (:id library)]
        membership    {:profile-id (:id reader) :team-id (:default-team-id author)}
        neutral       (vec (media/get-substitute-bytes))
        path          (tmp/tempfile :suffix ".penpot")]
    ;; The real graph retains a published dependency after it is marked.
    ;; After revocation the reader can select the live root only through Nitrate.
    (th/link-file-to-library* {:file-id (:id consumer) :library-id (:id library)})
    (th/create-team-role* (assoc membership :role :viewer))
    (th/mark-file-deleted* {:id (:id library)})
    (save-colors consumer {color-id (image-color color-id row)} {})
    (t/is (:can-read (bfc/get-file-permissions th/*pool* (:id reader) (:id consumer))))
    (th/db-delete! :team-profile-rel membership)
    (t/is (nil? (bfc/get-file-permissions th/*pool* (:id reader) (:id consumer))))
    (try
      (with-redefs [nitrate/organization-owner-of-team?
                    (fn [_ profile-id team-id]
                      (and (= (:id reader) profile-id) (= (:default-team-id author) team-id)))]
        (assert-root-denied reader library)
        (let [accesses (observe-storage #(export-v3 reader [consumer] :include-libraries path))]
          (t/is (not (contains? accesses (:media-id row))))))
      (with-open [zip (ZipFile. (fs/file path))]
        (let [manifest (get-zip-json zip "manifest.json" v3/decode-manifest)
              images   (get-wire-images zip (:id consumer) [color-id])]
          (t/is (= (set edge) (set (map :id (:files manifest)))))
          (t/is (= [edge] (:relations manifest)))
          (t/is (= neutral (get-in images [color-id :bytes])))))
      (let [ids      (:file-ids (v3/import-files! (import-cfg reader path)))
            by-name  (into {} (map (juxt :name identity)) (map get-file ids))
            imported (get by-name (:name consumer))
            images   (get-imported-images imported [color-id])]
        (t/is (= neutral (get-in images [color-id :bytes])))
        (t/is (nil? (bfc/get-file-permissions th/*pool* (:id reader) (:id library)))))
      (finally
        (fs/delete path)))))

(defn- create-library-fixture
  []
  (let [profile     (th/create-profile* 1)
        library     (create-file 1 profile :name "Paint library" :is-shared true)
        consumers   [(create-file 2 profile) (create-file 3 profile)]
        shared      (create-media library 0x234567)
        existing    (create-media library 0x895421)
        shared-id   (uuid/next)
        existing-id (uuid/next)
        shape-id    (uuid/next)
        row         (:row shared)]
    ;; Only the linked swatch uses `shared`. The consumers already use
    ;; `existing` by exact row ID, even when the library itself is not copied.
    (save-colors library {shared-id (image-color shared-id row)} {(:id row) row})
    (doseq [consumer consumers]
      (let [row     (:row existing)
            page-id (first (get-in consumer [:data :pages]))
            change  (-> (th/add-rect-change page-id shape-id)
                        (assoc-in [:obj :fills] [{:fill-color "#234567"
                                                  :fill-opacity 1
                                                  :fill-color-ref-id shared-id
                                                  :fill-color-ref-file (:id library)}]))]
        (th/link-file-to-library* {:file-id (:id consumer) :library-id (:id library)})
        (th/update-file* {:profile-id (:id profile) :file-id (:id consumer) :changes [change]})
        (save-colors consumer {existing-id (image-color existing-id row)} {(:id row) row})))
    {:profile profile :library library :consumers consumers :shape-id shape-id
     :shared-id shared-id :existing-id existing-id :shared shared :existing existing}))

(defn- assert-images
  [files expected get-images]
  (let [images (mapcat (fn [file]
                         (let [{:keys [colors]} (get expected (:name file))
                               actual (get-images file (keys colors))]
                           (map (fn [[color-id bytes]]
                                  (let [item (get actual color-id)]
                                    (t/is (= bytes (:bytes item)))
                                    [color-id (:row item)]))
                                colors)))
                       files)
        rows   (map second images)]
    (t/is (= (count rows) (count (set (map :id rows)))))
    (doseq [[_ copies] (group-by first images)]
      (t/is (= 1 (count (set (map (comp :media-id second) copies))))))
    (set (map :media-id rows))))

(defn- get-library-expectations
  [{:keys [library consumers shared-id existing-id shared existing]} mode]
  (let [consumer-colors (cond-> {existing-id (:bytes existing)}
                          (= mode :merge-libraries) (assoc shared-id (:bytes shared)))]
    (cond-> (into {} (map (fn [file]
                            [(:name file) {:colors consumer-colors :catalog existing-id}]))
                  consumers)
      (= mode :include-libraries)
      (assoc (:name library) {:colors {shared-id (:bytes shared)} :catalog shared-id}))))

(defn- assert-imported-mode
  [{:keys [library consumers shape-id shared-id]} mode expected files]
  (let [by-name (into {} (map (juxt :name identity)) files)
        lib-id  (case mode
                  :include-libraries (:id (get by-name (:name library)))
                  :link-later (:id library)
                  nil)]
    (t/is (= (set (keys expected)) (set (keys by-name))))
    (assert-images files expected
                   (fn [file color-ids]
                     (let [images  (get-imported-images file color-ids)
                           catalog (get-in images [(get-in expected [(:name file) :catalog]) :row])
                           items   (get-in file [:data :media])]
                       (t/is (= #{(:id catalog)} (set (keys items))))
                       (t/is (= (:media-id catalog) (get-in items [(:id catalog) :media-id])))
                       (t/is (= (set (map (comp :id :row) (vals images)))
                                (set (map :id (th/db-query :file-media-object {:file-id (:id file)})))))
                       images)))
    (doseq [consumer consumers]
      (let [file  (get by-name (:name consumer))
            id    (:id file)
            page  (first (get-in file [:data :pages]))
            fill  (get-in file [:data :pages-index page :objects shape-id :fills 0])
            links (th/db-query :file-library-rel {:file-id id})]
        (t/is (= (if lib-id #{lib-id} #{}) (set (map :library-file-id links))))
        ;; Detach removes library relations but does not rewrite nested swatch
        ;; IDs. Verify the visible fill and image ownership in that mode.
        (when (not= mode :detach-libraries)
          (t/is (= (if (= mode :merge-libraries) id lib-id) (:fill-color-ref-file fill)))
          (t/is (= shared-id (:fill-color-ref-id fill))))
        (t/is (= "#234567" (:fill-color fill)))))))

(defn- assert-v3-mode
  [mode]
  (let [{:keys [profile library consumers shape-id shared-id] :as fixture} (create-library-fixture)
        expected (get-library-expectations fixture mode)
        path     (tmp/tempfile :suffix ".penpot")]
    (try
      (export-v3 profile consumers mode path)
      (with-open [zip (ZipFile. (fs/file path))]
        (let [{:keys [files relations external-libraries]} (get-zip-json zip "manifest.json" v3/decode-manifest)
              lib-id       (:id library)
              consumer-ids (set (map :id consumers))
              object-ids   (assert-images
                            files expected
                            (fn [{:keys [id name]} color-ids]
                              (let [images  (get-wire-images zip id color-ids)
                                    catalog (get-in images [(get-in expected [name :catalog]) :row :id])
                                    file    (get-zip-json zip (str "files/" id ".json") v3/decode-file)]
                                (t/is (= [catalog] (:media-catalog file)))
                                images)))
              png-paths    (into #{}
                                 (comp (map (fn [^ZipEntry entry] (.getName entry)))
                                       (filter #(and (str/starts-with? % "objects/") (str/ends-with? % ".png"))))
                                 (enumeration-seq (.entries zip)))]
          (t/is (= (set (keys expected)) (set (map :name files))))
          (t/is (= (cond-> consumer-ids (= mode :include-libraries) (conj lib-id)) (set (map :id files))))
          (t/is (= (if (= mode :include-libraries) (set (map #(vector % lib-id) consumer-ids)) #{})
                   (set relations)))
          (t/is (= (if (= mode :link-later) {lib-id consumer-ids} {})
                   (into {} (map (fn [{:keys [id used-by]}] [id (set used-by)])) external-libraries)))
          (t/is (= (set (map #(str "objects/" % ".png") object-ids)) png-paths))
          (doseq [consumer consumers]
            (let [id      (:id consumer)
                  page-id (first (get-in consumer [:data :pages]))
                  shape   (get-zip-json zip (str "files/" id "/pages/" page-id "/" shape-id ".json")
                                        v3/decode-shape)
                  fill    (get-in shape [:fills 0])]
              (when (not= mode :detach-libraries)
                (t/is (= (if (= mode :merge-libraries) id lib-id)
                         (:fill-color-ref-file fill)))
                (t/is (= shared-id (:fill-color-ref-id fill))))
              (t/is (= "#234567" (:fill-color fill)))))))
      (let [ids (:file-ids (v3/import-files! (import-cfg profile path)))]
        (assert-imported-mode fixture mode expected (mapv get-file ids)))
      (finally
        (fs/delete path)))))

(t/deftest v3-include-libraries-keeps-per-file-image-rows-and-internal-links
  (assert-v3-mode :include-libraries))

(t/deftest v3-merge-libraries-materializes-library-images-with-local-rows
  (assert-v3-mode :merge-libraries))

(t/deftest v3-detach-libraries-keeps-existing-images-without-library-links
  (assert-v3-mode :detach-libraries))

(t/deftest v3-link-later-keeps-existing-images-and-relinks-the-external-library
  (assert-v3-mode :link-later))

(defn- assert-v1-mode
  [mode]
  (let [{:keys [profile consumers] :as fixture} (create-library-fixture)
        path (tmp/tempfile :suffix ".penpot")
        cfg  (cond-> (assoc th/*system* ::bfc/file-ids (set (map :id consumers))
                            ::bfc/profile-id (:id profile))
               (= mode :include-libraries) (assoc ::bfc/include-libraries true)
               (= mode :merge-libraries) (assoc ::bfc/embed-assets true))]
    (try
      (v1/export-files! cfg path)
      (let [ids (binding [cf/flags (conj cf/flags :binfile-v1-import)]
                  (:file-ids (v1/import-files! (import-cfg profile path))))]
        (assert-imported-mode fixture mode (get-library-expectations fixture mode) (mapv get-file ids)))
      (finally
        (fs/delete path)))))

(t/deftest v1-include-libraries-round-trips-images-with-file-local-rows
  (assert-v1-mode :include-libraries))

(t/deftest v1-merge-libraries-round-trips-materialized-images-with-file-local-rows
  (assert-v1-mode :merge-libraries))

(t/deftest v1-detach-libraries-round-trips-existing-images-with-file-local-rows
  (assert-v1-mode :detach-libraries))
