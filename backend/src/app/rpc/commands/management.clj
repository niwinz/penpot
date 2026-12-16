;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns app.rpc.commands.management
  "A collection of RPC methods for manage the files, projects and team organization."
  (:require
   [app.binfile.common :as bfc]
   [app.binfile.v1 :as bf.v1]
   [app.binfile.v3 :as bf.v3]
   [app.common.exceptions :as ex]
   [app.common.features :as cfeat]
   [app.common.schema :as sm]
   [app.common.time :as ct]
   [app.common.uuid :as uuid]
   [app.config :as cf]
   [app.db :as db]
   [app.features.file-duplication-media :as dup-media]
   [app.features.file-lifecycle :as lifecycle]
   [app.features.file-snapshots :as fsnap]
   [app.features.library-purge :as libraries]
   [app.features.project-modified :as project-modified]
   [app.http.sse :as sse]
   [app.loggers.audit :as audit]
   [app.loggers.webhooks :as-alias webhooks]
   [app.rpc :as-alias rpc]
   [app.rpc.commands.files :as files]
   [app.rpc.commands.projects :as proj]
   [app.rpc.commands.teams :as teams]
   [app.rpc.doc :as-alias doc]
   [app.rpc.helpers :as rph]
   [app.rpc.notifications :as ntf]
   [app.rpc.permissions :as perms]
   [app.setup :as-alias setup]
   [app.setup.templates :as tmpl]
   [app.storage.tmp :as tmp]
   [app.util.services :as sv])
  (:import
   java.sql.SQLTransientException))

;; --- COMMAND: Duplicate File

(def ^:private sql:get-live-library-path
  "SELECT f.id, p.team_id
       FROM file AS f
       JOIN project AS p ON p.id = f.project_id
       JOIN team AS t ON t.id = p.team_id
      WHERE f.id = ? AND f.is_shared = true
        AND f.deleted_at IS NULL AND p.deleted_at IS NULL AND t.deleted_at IS NULL")

(defn- get-locked-library-path
  [conn id]
  (let [path (lifecycle/lock-rows db/exec-one! conn
                                  [(str sql:get-live-library-path
                                        " FOR SHARE OF f, p, t NOWAIT") id])]
    (when (and path (not= path (db/exec-one! conn [sql:get-live-library-path id])))
      (throw (SQLTransientException. "Library path changed while locking")))
    path))

(defn- duplicate-file-relations
  [{:keys [::db/conn ::bfc/timestamp] :as cfg}]
  (doseq [params (:pending-relations @bfc/*state*)]
    (let [params  (-> params
                      (bfc/remap-id :file-id)
                      (bfc/remap-id :library-file-id)
                      (assoc :created-at timestamp))
          file-id (:file-id params)
          libr-id (:library-file-id params)
          file    (lifecycle/lock-live-file-path conn file-id)
          library (get-locked-library-path conn libr-id)]
      (when (and library (= (:team-id file) (:team-id library)))
        (libraries/lock-team-graph conn (:team-id file))
        (when (= :ok (bfc/library-link-status cfg file-id libr-id))
          (let [rel (dissoc params :synced-at)]
            (db/insert! conn :file-library-rel rel ::db/return-keys false)
            (bfc/upsert-file-library-sync!
             conn {:file-id file-id :library-file-id libr-id
                   :synced-at (or (:synced-at params) timestamp)})))))))

(defn- get-locked-source-path
  [conn file-id]
  (try
    (lifecycle/lock-live-file-path conn file-id)
    (catch clojure.lang.ExceptionInfo cause
      (when-not (= :not-found (:type (ex-data cause)))
        (throw cause)))))

(defn- can-read-media-owner?
  [conn profile-id owner]
  ;; Use the same direct read grant as clone-file-media-object. The
  ;; connection does not carry the Nitrate organization-owner fallback.
  (and (uuid? profile-id) (files/has-read-permissions? conn profile-id owner)))

(defn- get-duplicate-source
  [cfg file-id path]
  ;; Migrate in memory: the preflight must not write and the write
  ;; transaction must not upgrade its shared source lock.
  (let [file (bfc/get-file cfg file-id :realize? true :read-only? true
                           :throw-if-not-exists? false)]
    (when-not (= path (select-keys file [:project-id :team-id]))
      (throw (SQLTransientException. "Source file path changed before duplication")))
    file))

(defn- get-source-references
  [files]
  (into {}
        (map (fn [file] [(:id file) (dup-media/get-reference-ids (:data file))]))
        files))

(defn- prepare-duplicate
  [cfg profile-id get-selection]
  (let [{:keys [plan] :as preflight}
        (db/run! cfg
                 (fn [{:keys [::db/conn] :as cfg}]
                   (let [{:keys [path files]} (get-selection cfg)
                         references           (get-source-references (map #(get-duplicate-source cfg % path) files))
                         rows                 (dup-media/get-media-rows cfg references false)]
                     (dup-media/check-owners (dup-media/get-foreign-owners references rows)
                                             (partial can-read-media-owner? conn profile-id))
                     {:path path
                      :references references
                      :plan (dup-media/get-object-plan cfg rows false)})))]
    ;; A physical probe can wait for storage. Do not keep a connection or
    ;; any file, project or storage locks across it.
    (assoc preflight :plan (dup-media/probe-objects cfg plan))))

(defn- check-source-selection
  [{:keys [::db/conn]} {:keys [path references]} files]
  (when-not (= (set files) (set (keys references)))
    (throw (SQLTransientException. "Project file selection changed before duplication")))
  (doseq [file-id (sort files)]
    (when-not (= (assoc path :file-id file-id) (get-locked-source-path conn file-id))
      (throw (SQLTransientException. "Source file path changed before duplication")))))

(defn- index-duplicate-media
  [{:keys [rows] :as plan}]
  (assoc plan :media (into {} (map (juxt :id identity)) rows)))

(defn- get-locked-duplicate-plan
  [{:keys [::db/conn] :as cfg} {:keys [references plan]} files]
  (let [current (get-source-references files)]
    (when-not (= references current)
      (throw (SQLTransientException. "Source image references changed before duplication")))
    (let [rows    (dup-media/get-media-rows cfg current true)
          checked (dup-media/revalidate-plan plan (dup-media/get-object-plan cfg rows true))]
      (dup-media/check-owners (dup-media/get-foreign-owners current rows)
                              #(get-locked-source-path conn %))
      (index-duplicate-media checked))))

(defn- duplicate-file
  [{:keys [::db/conn ::bfc/timestamp] :as cfg}
   {:keys [profile-id name reset-shared-flag]} {:keys [id] :as source} refs plan]
  (let [owners      (dup-media/get-foreign-owners {id refs} (vals (select-keys (:media plan) refs)))
        _           (dup-media/check-owners owners (partial can-read-media-owner? conn profile-id))
        flibs       (bfc/get-files-rels cfg #{id})
        file        (cond-> (-> source
                                (update :id bfc/lookup-index)
                                (update :project-id bfc/lookup-index)
                                (assoc :revn 0 :vern 0))
                      (string? name) (assoc :name name)
                      reset-shared-flag (assoc :is-shared false))
        [file rows] (dup-media/prepare-copy file timestamp plan refs)
        file        (bfc/process-file cfg file :media-relinked true)]
    (bfc/insert-file! cfg file ::db/return-keys false)

    ;; SREPL has no authenticated profile and does not create a file role.
    (when (uuid? profile-id)
      (db/insert! conn :file-profile-rel
                  {:file-id (:id file)
                   :profile-id profile-id
                   :is-owner true
                   :is-admin true
                   :can-edit true}
                  {::db/return-keys false}))

    (vswap! bfc/*state* update :pending-relations (fnil into []) flibs)
    (doseq [row rows]
      (db/insert! conn :file-media-object row ::db/return-keys false))

    (fsnap/record-current-base cfg (:id file) nil)

    ;; The new file does not inherit the source's storage pointer.
    (bfc/file->response file)))

(def ^:private
  schema:duplicate-file
  [:map {:title "duplicate-file"}
   [:file-id ::sm/uuid]
   [:name {:optional true} [:string {:max 250}]]])

(sv/defmethod ::duplicate-file
  "Duplicate a single file in the same team."
  {::doc/added "1.16"
   ::webhooks/event? true
   ::sm/params schema:duplicate-file}
  [cfg {:keys [::rpc/profile-id file-id] :as params}]
  (let [preflight (prepare-duplicate
                   cfg profile-id
                   (fn [{:keys [::db/conn]}]
                     (let [path (lifecycle/get-live-file-path conn file-id)]
                       (proj/check-edition-permissions! conn profile-id (:project-id path))
                       {:path (dissoc path :file-id) :files [file-id]})))]
    (db/tx-run! cfg
                (fn [{:keys [::db/conn] :as cfg}]
                  (check-source-selection cfg preflight [file-id])
                  (proj/check-edition-permissions! conn profile-id (get-in preflight [:path :project-id]))
                  (db/exec-one! conn ["SET CONSTRAINTS ALL DEFERRED"])
                  (binding [bfc/*state* (volatile! {:index {file-id (uuid/next)}})]
                    (let [cfg    (assoc cfg ::bfc/timestamp (ct/now))
                          source (get-duplicate-source cfg file-id (:path preflight))
                          plan   (get-locked-duplicate-plan cfg preflight [source])
                          params (assoc params :profile-id profile-id :reset-shared-flag true)
                          file   (duplicate-file cfg params source (get-in preflight [:references file-id]) plan)]
                      (duplicate-file-relations cfg)
                      (dissoc file :data)))))))

;; --- COMMAND: Duplicate Project

(defn- duplicate-project
  [{:keys [::db/conn ::bfc/timestamp] :as cfg} {:keys [profile-id project-id name] :as params}
   files references plan]
  (binding [bfc/*state* (volatile! {:index {project-id (uuid/next)}})]
    (let [project (-> (db/get-by-id conn :project project-id)
                      (assoc :created-at timestamp)
                      (assoc :modified-at timestamp)
                      (assoc :is-pinned false)
                      (update :id bfc/lookup-index)
                      (cond-> (string? name)
                        (assoc :name name)))]

      ;; Allocate every file ID before any library links are relinked.
      (vswap! bfc/*state* update :index bfc/update-index files :id)
      (let [project (teams/create-project conn project)]
        (teams/create-project-role conn profile-id (:id project) :owner)

        ;; The new entities are created by internal calls, so they carry no
        ;; event of their own; emit one per entity for a local projection.
        (audit/submit-create-event cfg params "create-project"
                                   {:id (:id project)
                                    :team-id (:team-id project)
                                    :name (:name project)
                                    :created-at (:created-at project)
                                    :modified-at (:modified-at project)})

        (doseq [source files]
          (let [file (duplicate-file cfg {:profile-id profile-id} source (get references (:id source)) plan)]
            (audit/submit-create-event cfg params "create-file"
                                       {:id (:id file)
                                        :project-id (:project-id file)
                                        :team-id (:team-id project)
                                        :name (:name file)
                                        :created-at (:created-at file)
                                        :modified-at (:modified-at file)
                                        :revn (:revn file)})))

        (duplicate-file-relations cfg)
        project))))

(def ^:private
  schema:duplicate-project
  [:map {:title "duplicate-project"}
   [:project-id ::sm/uuid]
   [:name {:optional true} [:string {:max 250}]]])

(sv/defmethod ::duplicate-project
  "Duplicate an entire project with all the files"
  {::doc/added "1.16"
   ::webhooks/event? true
   ::sm/params schema:duplicate-project}
  [cfg {:keys [::rpc/profile-id project-id] :as params}]
  (let [preflight (prepare-duplicate
                   cfg profile-id
                   (fn [{:keys [::db/conn] :as cfg}]
                     (let [path  (lifecycle/get-live-project-path conn project-id)
                           files (bfc/get-project-files cfg project-id)]
                       (teams/check-edition-permissions! conn profile-id (:team-id path))
                       (when (seq files)
                         (proj/check-edition-permissions! conn profile-id project-id))
                       {:path path :files files})))]
    (db/tx-run! cfg
                (fn [{:keys [::db/conn] :as cfg}]
                  (let [path (lifecycle/lock-live-project-path conn project-id :freeze-files)]
                    (when-not (= path (:path preflight))
                      (throw (SQLTransientException. "Source project path changed before duplication")))
                    (teams/check-edition-permissions! conn profile-id (:team-id path))
                    (let [files (bfc/get-project-files cfg project-id)]
                      (check-source-selection cfg preflight files)
                      (when (seq files)
                        (proj/check-edition-permissions! conn profile-id project-id))
                      (db/exec-one! cfg ["SET CONSTRAINTS ALL DEFERRED"])
                      (let [files (mapv #(get-duplicate-source cfg % path) files)
                            plan  (get-locked-duplicate-plan cfg preflight files)
                            cfg   (assoc cfg ::bfc/timestamp (ct/now))]
                        (duplicate-project cfg (assoc params :profile-id profile-id)
                                           files (:references preflight) plan))))))))

(defn duplicate-team
  [{:keys [::db/conn ::bfc/timestamp] :as cfg} & {:keys [profile-id team-id name] :as params}]
  (lifecycle/lock-live-team conn team-id)

  ;; Check if the source team-id allowed to be read by the user if
  ;; profile-id is present; it can be ommited if this function is
  ;; called from SREPL helpers where no profile is available
  (when (uuid? profile-id)
    (teams/check-read-permissions! cfg profile-id team-id))

  (binding [bfc/*state* (volatile! {:index {team-id (uuid/next)}})]
    (let [projs      (bfc/get-team-projects cfg team-id)
          _          (doseq [project-id (sort projs)]
                       (let [path (lifecycle/lock-live-project-path conn project-id)]
                         (when (not= team-id (:team-id path))
                           (throw (SQLTransientException. "Project moved during team duplication")))))
          file-paths (into {} (mapcat (fn [project-id]
                                        (map #(vector % {:project-id project-id :team-id team-id})
                                             (bfc/get-project-files cfg project-id)))) projs)
          _          (doseq [[file-id path] (sort-by key file-paths)]
                       (when-not (= (assoc path :file-id file-id) (get-locked-source-path conn file-id))
                         (throw (SQLTransientException. "File moved during team duplication")))
                       (when (uuid? profile-id)
                         (proj/check-edition-permissions! conn profile-id (:project-id path))))
          files      (mapv (fn [[id path]] (get-duplicate-source cfg id path)) file-paths)
          references (get-source-references files)
          rows       (dup-media/get-media-rows cfg references true)
          _          (dup-media/check-owners (dup-media/get-foreign-owners references rows)
                                             #(and (can-read-media-owner? conn profile-id %)
                                                   (get-locked-source-path conn %)
                                                   (can-read-media-owner? conn profile-id %)))
          plan       (->> (dup-media/get-object-plan cfg rows true)
                          (dup-media/probe-objects cfg)
                          (index-duplicate-media))
          frels      (bfc/get-files-rels cfg (set (keys file-paths)))

          team       (-> (db/get-by-id conn :team team-id)
                         (assoc :created-at timestamp)
                         (assoc :modified-at timestamp)
                         (update :id bfc/lookup-index)
                         (cond-> (string? name)
                           (assoc :name name)))

          fonts      (db/query conn :team-font-variant {:team-id team-id})]

      (vswap! bfc/*state* update :index
              (fn [index]
                (-> index
                    (bfc/update-index projs)
                    (bfc/update-index files :id)
                    (bfc/update-index fonts :id))))

      ;; FIXME: disallow clone default team
      ;; Create the new team in the database
      (db/insert! conn :team team)

      ;; Duplicate team <-> profile relations
      (doseq [params frels]
        (let [params (-> params
                         (assoc :id (uuid/next))
                         (update :team-id bfc/lookup-index)
                         (assoc :created-at timestamp)
                         (assoc :modified-at timestamp))]
          (teams/add-profile-to-team! cfg params)))

      ;; Duplicate team fonts
      (doseq [font fonts]
        (let [params (-> font
                         (update :id bfc/lookup-index)
                         (update :team-id bfc/lookup-index)
                         (assoc :created-at timestamp)
                         (assoc :modified-at timestamp))]
          (db/insert! conn :team-font-variant params
                      {::db/return-keys false})))

      ;; Duplicate projects; We don't reuse the `duplicate-project`
      ;; here because we handle files duplication by whole team
      ;; instead of by project and we want to preserve some project
      ;; props which are reset on the `duplicate-project` impl
      (doseq [project-id projs]
        (let [project (db/get conn :project {:id project-id})
              project (-> project
                          (assoc :created-at timestamp)
                          (assoc :modified-at timestamp)
                          (update :id bfc/lookup-index)
                          (update :team-id bfc/lookup-index))]
          (teams/create-project conn project)

          ;; The project profile creation is optional, so when no profile is
          ;; present (when this function is called from profile less
          ;; environment: SREPL) we just omit the creation of the relation
          (when (uuid? profile-id)
            (teams/create-project-role conn profile-id (:id project) :owner))))

      (doseq [source files]
        (duplicate-file cfg {:profile-id profile-id} source (get references (:id source)) plan))

      (duplicate-file-relations cfg)
      team)))

;; --- COMMAND: Move file

(defn- notify-team-access-changed
  "Announces a possible read-access change for `team-ids`.

  Moving content can take it out of the reach of a whole team, and the
  only place that knows who was relying on it is the set of open
  connections. One event per team: the watcher resolves the members
  itself, so a large team cannot overflow the bounded publish buffers."
  [cfg team-ids]
  (doseq [team-id (into #{} (remove nil?) team-ids)]
    (ntf/notify-team-permissions-changed cfg team-id)))

(def sql:get-files
  "select f.id, f.features, f.project_id, p.team_id
     from file as f
     join project as p on (p.id = f.project_id)
    where f.id = ANY(?)")

(def sql:move-files
  "update file set project_id = ? where id = ANY(?)")

(def sql:delete-broken-relations
  "with broken as (
     (select * from file_library_rel as flr
       inner join file as f on (flr.file_id = f.id)
       inner join project as p on (f.project_id = p.id)
       inner join file as lf on (flr.library_file_id = lf.id)
       inner join project as lp on (lf.project_id = lp.id)
       where p.id = ANY(?)
         and lp.team_id != p.team_id)
   )
   delete from file_library_rel as rel
    using broken as br
    where rel.file_id = br.file_id
      and rel.library_file_id = br.library_file_id")

(defn move-files
  [{:keys [::db/conn] :as cfg} {:keys [profile-id ids project-id] :as params}]
  (lifecycle/lock-live-file-paths-for-move conn ids)
  (lifecycle/lock-live-project-path conn project-id :write-project)
  (let [fids    (db/create-array conn "uuid" ids)
        files   (->> (db/exec! conn [sql:get-files fids])
                     (map files/decode-row))
        source  (into #{} (map :project-id) files)
        pids    (->> (conj source project-id)
                     (db/create-array conn "uuid"))
        ;; A move carries a single origin team in its props: refuse
        ;; mixed-origin requests up front instead of guessing.
        source-teams (into #{} (keep :team-id) files)]

    (when (> (count source-teams) 1)
      (ex/raise :type :validation
                :code :cant-move-from-multiple-teams
                :hint "Unable to move files from different teams at once"))

    (when (contains? source project-id)
      (ex/raise :type :validation
                :code :cant-move-to-same-project
                :hint "Unable to move a file to the same project"))

    ;; Check if we have permissions on the destination project
    (proj/check-edition-permissions! conn profile-id project-id)

    ;; Check if we have permissions on all source projects
    (doseq [project-id source]
      (proj/check-edition-permissions! conn profile-id project-id))

    ;; Check the team compatibility, then move: the destination team
    ;; is already loaded here, so the event props below need no extra
    ;; query.
    (let [orig-team (teams/get-team conn :profile-id profile-id :project-id (first source))
          dest-team (teams/get-team conn :profile-id profile-id :project-id project-id)]
      (cfeat/check-teams-compatibility! orig-team dest-team)

      ;; Check if all pending to move files are compaib
      (let [features (cfeat/get-team-enabled-features cf/flags dest-team)]
        (doseq [file files]
          (cfeat/check-file-features! features (:features file))))

      ;; move all files to the project
      (libraries/lock-team-graphs conn [(:id orig-team) (:id dest-team)])
      (db/exec-one! conn [sql:move-files project-id fids])

      ;; delete possible broken relations on moved files
      (db/exec-one! conn [sql:delete-broken-relations pids])

      ;; Update the modification date of the all affected projects
      ;; ensuring that the destination project is the most recent one.
      (loop [project-ids (into (list project-id) source)
             modified-at (:modified-at (db/exec-one! conn ["SELECT GREATEST(clock_timestamp(), MAX(modified_at)) AS modified_at
                                                              FROM project WHERE id = ANY(?)" pids]))]
        (when-let [project-id (first project-ids)]
          (project-modified/advance conn project-id modified-at)
          (recur (rest project-ids)
                 (ct/plus modified-at 10))))

      ;; Moving files can take them out of the reach of the team they came
      ;; from. Only the open connections know who was relying on them, so
      ;; the source teams are announced wholesale and the watcher re-checks
      ;; each member against the subscriptions they actually hold.
      (notify-team-access-changed
       cfg
       (keep (partial perms/get-team-id-for-project conn) source))

      ;; Both teams travel explicitly in the event props so a consumer
      ;; never joins production tables.
      (rph/with-meta (rph/wrap)
        {::audit/props {:source-team-id (first source-teams)
                        :dest-team-id (:id dest-team)}}))))

(def ^:private
  schema:move-files
  [:map {:title "move-files"}
   [:ids [::sm/set {:min 1} ::sm/uuid]]
   [:project-id ::sm/uuid]])

(sv/defmethod ::move-files
  "Move a set of files from one project to other."
  {::doc/added "1.16"
   ::doc/changes [["2.20" "Files from more than one source team are rejected with :cant-move-from-multiple-teams"]]
   ::webhooks/event? true
   ::sm/params schema:move-files}
  [cfg {:keys [::rpc/profile-id] :as params}]
  (db/tx-run! cfg move-files (assoc params :profile-id profile-id)))

;; --- COMMAND: Move project

(defn move-project
  "Moves a project from one team to another.

  Performs comprehensive validation including:
  - Permission checks on both source and destination teams
  - Team compatibility verification between source and destination
  - File features compatibility with destination team

  The operation also:
  - Updates the project's team assignment
  - Cleans up any broken library relations after the move

  Throws:
  - :cant-move-to-same-team if trying to move project to its current team
  - Permission exceptions if user lacks required permissions
  - Team compatibility exceptions if teams are incompatible"
  [{:keys [::db/conn] :as cfg} {:keys [profile-id team-id project-id] :as params}]
  ;; Keep the project lock order used by imports, then freeze the destination.
  (let [project (proj/get-project-for-update cfg project-id)
        _       (lifecycle/lock-live-team conn team-id)
        pids    (->> (db/query conn :project {:team-id (:team-id project)} {:columns [:id]})
                     (map :id)
                     (db/create-array conn "uuid"))]

    (when (= team-id (:team-id project))
      (ex/raise :type :validation
                :code :cant-move-to-same-team
                :hint "Unable to move a project to same team"))

    (teams/check-edition-permissions! conn profile-id (:team-id project))
    (teams/check-edition-permissions! conn profile-id team-id)

    ;; Check the teams compatibility
    (let [orig-team (teams/get-team conn :profile-id profile-id :team-id (:team-id project))
          dest-team (teams/get-team conn :profile-id profile-id :team-id team-id)]
      (cfeat/check-teams-compatibility! orig-team dest-team)

      ;; Check if all pending to move files are compaib
      (let [features (cfeat/get-team-enabled-features cf/flags dest-team)]
        (doseq [file (->> (db/query conn :file
                                    {:project-id project-id}
                                    {:columns [:features]})
                          (map files/decode-row))]
          (cfeat/check-file-features! features (:features file)))))

    ;; move project to the destination team
    (libraries/lock-team-graphs conn [(:team-id project) team-id])
    (db/update! conn :project
                {:team-id team-id}
                {:id project-id})

    ;; delete possible broken relations on moved files
    (db/exec-one! conn [sql:delete-broken-relations pids])

    ;; The project, and everything under it, leaves the source team. The
    ;; destination team only gains access, so it is not announced.
    (notify-team-access-changed cfg [(:team-id project)])

    ;; Both teams travel explicitly in the event props so a consumer
    ;; never joins production tables.
    (rph/with-meta (rph/wrap)
      {::audit/props {:source-team-id (:team-id project)
                      :dest-team-id team-id}})))

(def ^:private
  schema:move-project
  [:map {:title "move-project"}
   [:team-id ::sm/uuid]
   [:project-id ::sm/uuid]])

(sv/defmethod ::move-project
  "Move projects between teams"
  {::doc/added "1.16"
   ::webhooks/event? true
   ::sm/params schema:move-project}
  [cfg {:keys [::rpc/profile-id] :as params}]
  (db/tx-run! cfg #(move-project % (assoc params :profile-id profile-id))))

;; --- COMMAND: Clone Template

(defn clone-template
  [cfg {:keys [project-id profile-id team-id] :as params} template]
  (let [template (tmp/tempfile-from template
                                    :prefix "penpot.template."
                                    :suffix ""
                                    :min-age "30m")
        format   (bfc/parse-file-format template)
        [result imported-team-id]
        (db/tx-run! cfg
                    (fn [cfg]
                      (let [project (proj/get-project-for-update cfg project-id)]
                        (teams/check-edition-permissions! cfg profile-id (:team-id project))
                        (bfc/check-import-team team-id (:team-id project))
                        (let [team   (teams/get-team cfg :profile-id profile-id :team-id (:team-id project))
                              cfg    (bfc/import-cfg cfg {:profile-id profile-id
                                                          :project-id project-id
                                                          :team team
                                                          :input template})
                              result (if (= format :binfile-v3)
                                       (bf.v3/import-files! cfg)
                                       (bf.v1/import-files! cfg))]
                          (project-modified/advance cfg project-id (ct/now))
                          [result (:id team)]))))]

    (db/tx-run! cfg
                (fn [cfg]
                  (doseq [file-id (:file-ids result)]
                    (audit/submit-file-created-event
                     cfg
                     (assoc params :profile-id profile-id)
                     file-id
                     {:team-id imported-team-id}))))

    result))

(def ^:private
  schema:clone-template
  [:map {:title "clone-template"}
   [:project-id ::sm/uuid]
   [:template-id ::sm/word-string]])

(sv/defmethod ::clone-template
  "Clone into the specified project the template by its id."
  {::doc/added "1.16"
   ::sse/stream? true
   ::webhooks/event? true
   ::sm/params schema:clone-template}
  [{:keys [::db/pool] :as cfg} {:keys [::rpc/profile-id project-id template-id] :as params}]
  (let [project   (db/get-by-id pool :project project-id {:columns [:id :team-id]})
        _         (teams/check-edition-permissions! pool profile-id (:team-id project))
        template  (tmpl/get-template-stream cfg template-id)
        params    (assoc params :profile-id profile-id :team-id (:team-id project))]

    (when-not template
      (ex/raise :type :not-found
                :code :template-not-found
                :hint "template not found"))

    (sse/response #(clone-template cfg params template))))

;; --- COMMAND: Get list of builtin templates

(sv/defmethod ::get-builtin-templates
  {::doc/added "1.19"}
  [cfg _params]
  (mapv #(select-keys % [:id :name]) (::setup/templates cfg)))
