;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.rpc.commands.files-snapshot
  (:require
   [app.binfile.common :as bfc]
   [app.common.exceptions :as ex]
   [app.common.features :as-alias cfeat]
   [app.common.files.migrations :as fmg]
   [app.common.schema :as sm]
   [app.common.time :as ct]
   [app.common.transit :as transit]
   [app.common.types.objects-map :as omap]
   [app.db :as db]
   [app.db.sql :as-alias sql]
   [app.features.fdata :as fdata]
   [app.features.file-lifecycle :as lifecycle]
   [app.features.file-snapshots :as fsnap]
   [app.features.logical-deletion :as ldel]
   [app.main :as-alias main]
   [app.msgbus :as mbus]
   [app.rpc :as-alias rpc]
   [app.rpc.climit :as-alias climit]
   [app.rpc.commands.files :as files]
   [app.rpc.commands.teams :as teams]
   [app.rpc.doc :as-alias doc]
   [app.rpc.permissions :as perms]
   [app.rpc.quotes :as quotes]
   [app.util.objects-map :as omap.legacy]
   [app.util.pointer-map :as pmap]
   [app.util.services :as sv]))

(def ^:private schema:get-file-snapshots
  [:map {:title "get-file-snapshots"}
   [:file-id ::sm/uuid]])

(sv/defmethod ::get-file-snapshots
  {::doc/added "1.20"
   ::sm/params schema:get-file-snapshots}
  [cfg {:keys [::rpc/profile-id file-id] :as params}]
  (db/run! cfg (fn [{:keys [::db/conn] :as cfg}]
                 (files/check-read-permissions! cfg profile-id file-id)
                 (->> (fsnap/get-visible-snapshots conn file-id)
                      (mapv (fn [snapshot]
                              (update snapshot :label #(or % ""))))))))

;; --- COMMAND QUERY: get-file-snapshot

(def ^:private schema:get-file-snapshot
  [:map {:title "get-file-snapshot"}
   [:file-id ::sm/uuid]
   [:id ::sm/uuid]
   [:features {:optional true} ::cfeat/features]
   [:include-pointers {:optional true} :boolean]
   [:materialize-nested {:optional true} :boolean]])

(def ^:private valid-pointer-metadata? (sm/validator pmap/schema:metadata))

(defn- check-preview-fragment-owner
  [cfg profile-id file-id owner]
  (when (not= file-id owner)
    (files/check-read-permissions! cfg profile-id owner)))

(defn- get-legacy-preview-file
  [cfg profile-id file-id file]
  (update file :data
          (fn [data]
            ;; process-pointers traverses the root as a map, so a pointer
            ;; there would otherwise load before its callback runs.
            (when (pmap/pointer-map? data)
              (check-preview-fragment-owner cfg profile-id file-id (:file-id (meta data))))
            (fdata/process-pointers data
                                    (fn [pointer]
                                      (check-preview-fragment-owner cfg profile-id file-id (:file-id (meta pointer)))
                                      @pointer)))))

(defn- get-preview-fragment-identities
  [{:keys [::db/conn]} file-id data]
  (let [pages   (:pages-index data)
        entries (concat (when (and (map? pages) (not (pmap/pointer-map? pages)))
                          (vals pages))
                        [(:components data)])
        ids     (into #{} (comp (filter pmap/pointer-map?)
                                (map pmap/get-id)
                                (filter uuid?))
                      entries)]
    (into []
          (mapcat (fn [batch]
                    (db/exec! conn ["SELECT id, metadata FROM file_data
                                      WHERE file_id = ? AND id = ANY(?::uuid[])
                                        AND type = 'fragment' AND deleted_at IS NULL"
                                    file-id (db/create-array conn "uuid" batch)])))
          (partition-all 64 ids))))

(defn- get-preview-data
  [cfg profile-id file-id data preserve-pointers]
  (let [rows (when preserve-pointers
               (into {} (map (juxt :id identity))
                     (get-preview-fragment-identities cfg file-id data)))]
    (letfn [(opaque-objects? [value]
              (or (omap/objects-map? value) (omap.legacy/objects-map? value)))
            (safe? [path pointer]
              (let [metadata (meta pointer)
                    expected (cond
                               (and (= 2 (count path)) (= :pages-index (first path))
                                    (uuid? (second path)))
                               {:kind :page :page-id (second path)}

                               (= [:components] path)
                               {:kind :components})
                    row (get rows (pmap/get-id pointer))]
                (and expected row
                     (not (pmap/modified? pointer))
                     (= file-id (:file-id metadata))
                     (valid-pointer-metadata? metadata)
                     (= expected (select-keys metadata [:kind :page-id]))
                     (= expected (select-keys (fdata/decode-fragment-metadata (:metadata row))
                                              [:kind :page-id])))))
            (visit [path value seen]
              (cond
                (or (pmap/pointer-map? value) (transit/pointer? value))
                (let [pointer-map? (pmap/pointer-map? value)
                      id (if pointer-map? (pmap/get-id value) @value)
                      owner (:file-id (meta value))
                      fragment [owner id]]
                  (check-preview-fragment-owner cfg profile-id file-id owner)
                  (if (and preserve-pointers pointer-map? (safe? path value))
                    value
                    (do
                      (when (contains? seen fragment)
                        (ex/raise :type :internal
                                  :code :cyclic-snapshot-fragment
                                  :hint "snapshot contains a cyclic fragment reference"))
                      (let [content (if pointer-map?
                                      @value
                                      (do
                                        (pmap/validate-metadata id (meta value))
                                        (fdata/load-pointer cfg owner id)))]
                        (visit (conj path ::materialized) content (conj seen fragment))))))

                (and preserve-pointers (opaque-objects? value))
                value

                (map? value)
                (reduce (fn [result [k v]]
                          (let [k' (visit (conj path ::key) k seen)
                                v' (visit (conj path k) v seen)]
                            (cond
                              (not (identical? k k')) (assoc (dissoc result k) k' v')
                              (not (identical? v v')) (assoc result k v')
                              :else result)))
                        value value)

                (vector? value)
                (reduce-kv (fn [result i v]
                             (let [v' (visit (conj path i) v seen)]
                               (if (identical? v v') result (assoc result i v'))))
                           value value)

                (set? value)
                (into (empty value) (map #(visit (conj path ::element) % seen)) value)

                (seq? value)
                (doall (map #(visit (conj path ::element) % seen) value))

                :else value))]
      (visit [] data #{}))))

(sv/defmethod ::get-file-snapshot
  "Retrieve a file bundle with data from a specific snapshot for
  read-only preview. Does not modify any database state."
  {::doc/added "2.16"
   ::doc/changes [["2.20" "An unknown snapshot is reported with the :snapshot-not-found error code"]]
   ::sm/params schema:get-file-snapshot
   ::sm/result files/schema:file-with-permissions
   ::db/transaction true}
  [cfg {:keys [::rpc/profile-id file-id id include-pointers materialize-nested]}]
  (let [perms (perms/get-file-read-permissions cfg profile-id file-id)]
    (files/check-read-permissions! perms)
    (let [snapshot (fsnap/get-snapshot cfg file-id id)]
      (when-not snapshot
        (ex/raise :type :not-found
                  :code :snapshot-not-found
                  :hint "unable to find snapshot with the provided id"
                  :snapshot-id id
                  :file-id file-id))
      ;; Load current file metadata only (no data decoding) then overlay
      ;; the snapshot data so the client receives the same shape as a
      ;; normal get-file response but with historical page/object content.
      ;; Old clients receive materialized data. Opted-in clients can resolve
      ;; only verified, same-file fragments through the public fragment RPC.
      ;;
      ;; `fdata/objects-map` is not negotiated here either (see
      ;; `get-file`): the feature is consolidated and the client always
      ;; decodes `ObjectsMap`, so the pages keep it in both branches.
      ;;
      ;; A snapshot taken while a migration was pending stores the old
      ;; format. Apply the pending migrations in memory, the same pure
      ;; step a normal read runs, and never persist them: the stored
      ;; version keeps its data and restoring it re-migrates on the
      ;; next read. Legacy requests retain their materialization shape but
      ;; require read access to the owner of each foreign fragment.
      ;; Opted-in requests also validate foreign pointers before migration
      ;; and resolve nested pointers without changing ObjectsMap types.
      ;;
      ;; `decode-snapshot` hands an ordered set, which is
      ;; what `need-migration?`/`migrate` require; a stored NULL is
      ;; regenerated from the snapshot's version.
      (let [base-file (bfc/get-file cfg file-id :load-data? false)
            snapshot  (assoc snapshot :id file-id)
            file      (binding [pmap/*load-fn*
                                (fn [owner id]
                                  (check-preview-fragment-owner cfg profile-id file-id owner)
                                  (fdata/load-pointer cfg owner id))]
                        (if (fmg/need-migration? snapshot)
                          (let [checked? (or include-pointers materialize-nested)
                                file     (if checked?
                                           (update snapshot :data #(get-preview-data cfg profile-id file-id % false))
                                           (get-legacy-preview-file cfg profile-id file-id snapshot))
                                migrated (fmg/migrate-file
                                          file
                                          (delay (bfc/get-resolved-file-libraries cfg file)))]
                            (if checked?
                              (update migrated :data #(get-preview-data cfg profile-id file-id % false))
                              migrated))
                          (cond
                            materialize-nested
                            (update snapshot :data #(get-preview-data cfg profile-id file-id % false))

                            (and include-pointers (not= :share-link (:type perms)))
                            (update snapshot :data #(get-preview-data cfg profile-id file-id % true))

                            :else
                            (get-legacy-preview-file cfg profile-id file-id snapshot))))]
        (-> base-file
            (assoc :data (:data file))
            (assoc :version (:version file))
            (assoc :features (:features file))
            (assoc :migrations (:migrations file))
            (assoc :revn (:revn file))
            (assoc :vern (rand-int 100000))
            (assoc :permissions perms))))))

(def ^:private schema:create-file-snapshot
  [:map
   [:file-id ::sm/uuid]
   [:label {:optional true} :string]])

(defn- lock-editable-file-path
  [cfg profile-id file-id]
  (let [path (lifecycle/lock-live-file-path cfg file-id)]
    (files/check-edition-permissions! cfg profile-id file-id)
    path))

(sv/defmethod ::create-file-snapshot
  {::doc/added "1.20"
   ::sm/params schema:create-file-snapshot
   ::climit/id [[:create-file-snapshot/by-profile ::rpc/profile-id]
                [:create-file-snapshot/global]]
   ::db/transaction true}
  [cfg {:keys [::rpc/profile-id file-id label]}]
  (files/check-edition-permissions! cfg profile-id file-id)
  ;; Share live fragments instead of storing a materialized copy. The
  ;; exclusive file lock serializes this read with saves and fragment GC,
  ;; and permits migration-on-read to persist the new data.
  (let [file        (bfc/get-file cfg file-id :lock-for-update? true)
        {:keys [team-id project-id]} (lock-editable-file-path cfg profile-id file-id)
        check-quota (fn []
                      (-> cfg
                          (assoc ::quotes/profile-id profile-id)
                          (assoc ::quotes/project-id project-id)
                          (assoc ::quotes/team-id team-id)
                          (assoc ::quotes/file-id (:id file))
                          (quotes/check! {::quotes/id ::quotes/snapshots-per-file}
                                         {::quotes/id ::quotes/snapshots-per-team})))]
    (fsnap/create cfg file
                  {:label label
                   :profile-id profile-id
                   :created-by "user"
                   :check-quota check-quota})))

(def ^:private schema:restore-file-snapshot
  [:map {:title "restore-file-snapshot"}
   [:file-id ::sm/uuid]
   [:id ::sm/uuid]])

(sv/defmethod ::restore-file-snapshot
  "Restore a readable snapshot without creating a prior-state backup.
   Reject a file that changed after this request observed its revision or
   a version that uses images that cannot be restored."
  {::doc/added "1.20"
   ::sm/params schema:restore-file-snapshot
   ::climit/id [[:restore-file-snapshot/by-profile ::rpc/profile-id]
                [:restore-file-snapshot/global]]}
  [{:keys [::db/pool ::mbus/msgbus] :as cfg} {:keys [::rpc/profile-id ::rpc/session-id file-id id]}]
  (files/check-edition-permissions! pool profile-id file-id)
  ;; Do not overwrite an edit that landed after this restore observed the head.
  (let [expected-revn    (:revn (bfc/get-minimal-file pool file-id))
        ;; The same direct read predicate used by clone-file-media-object.
        ;; Do not grant access through a viewer link or library dependency.
        can-read-source? (fn [{:keys [::db/conn]} source-id]
                           (files/has-read-permissions? conn profile-id source-id))
        media-preflight  (fsnap/prepare-restore-media cfg file-id id can-read-source?)]
    (db/tx-run! cfg
                (fn [cfg]
                  ;; Keep the restore's nonblocking file lock before locking
                  ;; the parents and rechecking permissions.
                  (when-not (db/exec-one! cfg ["SELECT id FROM file WHERE id = ? FOR UPDATE SKIP LOCKED" file-id])
                    (ex/raise :type :conflict
                              :code :file-locked
                              :hint "the file is currently locked by another operation, retry later"))
                  (lock-editable-file-path cfg profile-id file-id)
                  (let [{:keys [vern created-at created-by label]}
                        (fsnap/restore cfg file-id id
                                       :expected-revn expected-revn
                                       :with-version-info true
                                       :can-read-source? can-read-source?
                                       :media-preflight media-preflight)]
                    ;; Peers name the restored version by its label when a
                    ;; user named it, else by its date
                    (db/after-commit
                     #(mbus/pub! msgbus
                                 :topic file-id
                                 :message (cond-> {:type :file-restored
                                                   :session-id session-id
                                                   :profile-id profile-id
                                                   :file-id file-id
                                                   :vern vern
                                                   :created-at created-at}
                                            (and (= "user" created-by) (some? label))
                                            (assoc :label label))))
                    nil)))))

(def ^:private schema:update-file-snapshot
  [:map {:title "update-file-snapshot"}
   [:file-id ::sm/uuid]
   [:id ::sm/uuid]
   [:label ::sm/text]])

(sv/defmethod ::update-file-snapshot
  "Pin or rename a snapshot that has not expired and whose payload is readable."
  {::doc/added "1.20"
   ::doc/changes [["2.20" "The :file-id param is now required and an unknown snapshot answers :snapshot-not-found"]]
   ::sm/params schema:update-file-snapshot
   ::db/transaction true}
  [cfg {:keys [::rpc/profile-id file-id id label]}]
  (let [check-permissions #(files/check-edition-permissions! cfg profile-id file-id)]
    (check-permissions)
    (fsnap/update cfg {:file-id file-id :id id :label label}
                  :check-permissions check-permissions)))

(def ^:private schema:remove-file-snapshot
  [:map {:title "remove-file-snapshot"}
   [:file-id ::sm/uuid]
   [:id ::sm/uuid]])

(sv/defmethod ::delete-file-snapshot
  {::doc/added "1.20"
   ::doc/changes [["2.20" "The :file-id param is now required and an unknown snapshot answers :snapshot-not-found"]]
   ::sm/params schema:remove-file-snapshot
   ::db/transaction true}
  [{:keys [::db/conn] :as cfg} {:keys [::rpc/profile-id file-id id]}]
  (let [snapshot (fsnap/get-minimal-snapshot conn file-id id)]
    (files/check-edition-permissions! conn profile-id (:file-id snapshot))

    (when (not= (:created-by snapshot) "user")
      (ex/raise :type :validation
                :code :system-snapshots-cant-be-deleted
                :file-id (:file-id snapshot)
                :snapshot-id id
                :profile-id profile-id))

    (when (and (some? (:locked-by snapshot))
               (not= (:locked-by snapshot) profile-id))
      (ex/raise :type :validation
                :code :snapshot-is-locked
                :file-id (:file-id snapshot)
                :snapshot-id id
                :profile-id profile-id))

    (let [team  (teams/get-team conn
                                :profile-id profile-id
                                :file-id (:file-id snapshot))
          delay (ldel/get-deletion-delay team)]
      (fsnap/delete cfg (assoc snapshot :deleted-at (ct/in-future delay))))))

;;; Lock/unlock version endpoints

(def ^:private schema:lock-file-snapshot
  [:map {:title "lock-file-snapshot"}
   [:file-id ::sm/uuid]
   [:id ::sm/uuid]])

(sv/defmethod ::lock-file-snapshot
  {::doc/added "1.20"
   ::doc/changes [["2.20" "The :file-id param is now required and an unknown snapshot answers :snapshot-not-found"]]
   ::sm/params schema:lock-file-snapshot
   ::db/transaction true}
  [{:keys [::db/conn]} {:keys [::rpc/profile-id file-id id]}]
  (let [snapshot (fsnap/get-minimal-snapshot conn file-id id)]
    (files/check-edition-permissions! conn profile-id (:file-id snapshot))

    (when (not= (:created-by snapshot) "user")
      (ex/raise :type :validation
                :code :system-snapshots-cant-be-locked
                :hint "Only user-created versions can be locked"
                :snapshot-id id
                :profile-id profile-id))

    ;; Only the creator can lock their own version
    (when (not= (:profile-id snapshot) profile-id)
      (ex/raise :type :validation
                :code :only-creator-can-lock
                :hint "Only the version creator can lock it"
                :snapshot-id id
                :profile-id profile-id
                :creator-id (:profile-id snapshot)))

    ;; Check if already locked
    (when (:locked-by snapshot)
      (ex/raise :type :validation
                :code :snapshot-already-locked
                :hint "Version is already locked"
                :snapshot-id id
                :profile-id profile-id
                :locked-by (:locked-by snapshot)))

    (fsnap/lock-by conn (:file-id snapshot) id profile-id)))

(def ^:private schema:unlock-file-snapshot
  [:map {:title "unlock-file-snapshot"}
   [:file-id ::sm/uuid]
   [:id ::sm/uuid]])

(sv/defmethod ::unlock-file-snapshot
  {::doc/added "1.20"
   ::doc/changes [["2.20" "The :file-id param is now required and an unknown snapshot answers :snapshot-not-found"]]
   ::sm/params schema:unlock-file-snapshot
   ::db/transaction  true}
  [{:keys [::db/conn]} {:keys [::rpc/profile-id file-id id]}]
  (let [snapshot (fsnap/get-minimal-snapshot conn file-id id)]
    (files/check-edition-permissions! conn profile-id (:file-id snapshot))

    (when (not= (:created-by snapshot) "user")
      (ex/raise :type :validation
                :code :system-snapshots-cant-be-unlocked
                :hint "Only user-created versions can be unlocked"
                :snapshot-id id
                :profile-id profile-id))

    ;; Only the creator can unlock their own version
    (when (not= (:profile-id snapshot) profile-id)
      (ex/raise :type :validation
                :code :only-creator-can-unlock
                :hint "Only the version creator can unlock it"
                :snapshot-id id
                :profile-id profile-id
                :creator-id (:profile-id snapshot)))

    ;; Check if not locked
    (when (not (:locked-by snapshot))
      (ex/raise :type :validation
                :code :snapshot-not-locked
                :hint "Version is not locked"
                :snapshot-id id
                :profile-id profile-id))

    (fsnap/unlock conn (:file-id snapshot) id)))
