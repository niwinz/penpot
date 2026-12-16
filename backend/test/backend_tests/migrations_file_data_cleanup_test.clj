;; This Source Code Form is subject to the terms of the Mozilla Public
;; License, v. 2.0. If a copy of the MPL was not distributed with this
;; file, You can obtain one at http://mozilla.org/MPL/2.0/.
;;
;; Copyright (c) KALEIDOS SUBSIDIARY SL

(ns backend-tests.migrations-file-data-cleanup-test
  (:require
   [app.common.uuid :as uuid]
   [app.db :as db]
   [app.migrations :as migrations]
   [app.util.migrations :as mg]
   [backend-tests.helpers :as th]
   [clojure.string :as str]
   [clojure.test :as t])
  (:import
   java.sql.SQLException))

(t/use-fixtures :once th/state-init)

(def ^:private sql:fixture
  "CREATE TABLE team (id integer PRIMARY KEY, deleted_at timestamptz);
   CREATE TABLE project (id integer PRIMARY KEY, deleted_at timestamptz);
   CREATE TABLE file (id integer PRIMARY KEY, deleted_at timestamptz);
   CREATE TABLE file_change (file_id integer NOT NULL REFERENCES file, id integer NOT NULL,
                            kind smallint NOT NULL, label text, deleted_at timestamptz,
                            PRIMARY KEY (file_id, id));
   CREATE TABLE file_data (file_id integer NOT NULL REFERENCES file, id integer NOT NULL,
                          type text NOT NULL, deleted_at timestamptz, data bytea,
                          storage_object_id uuid, PRIMARY KEY (file_id, id));
   INSERT INTO team VALUES (1, '2000-01-01');
   INSERT INTO project VALUES (1, '2000-01-01');
   INSERT INTO file VALUES (1, '2000-01-01'), (2, NULL);
   INSERT INTO file_change VALUES
      (1, 1, 2, NULL, '2000-01-01'),           -- inherited
      (1, 2, 2, NULL, '2000-01-02'),           -- canonical
      (1, 3, 2, 'named revision', '2000-01-02'),
      (1, 4, 1, NULL, '2000-01-02'),           -- snapshot
      (1, 5, 2, NULL, NULL),                   -- undated
      (2, 1, 2, NULL, '2100-01-01'),           -- independent, future
      (2, 2, 2, NULL, '2000-01-01');           -- independent, expired
   INSERT INTO file_change
      SELECT 1, n, 2, NULL, '2000-01-02'::timestamptz FROM generate_series(6, 1010) AS n;
   INSERT INTO file_data VALUES
      (1, 1, 'main', '2000-01-01', '\\x01', NULL),
      (1, 2, 'revision', '2000-01-02', '\\x02', NULL),
      (1, 4, 'snapshot', '2000-01-02', NULL, '10000000-0000-0000-0000-000000000001'),
      (2, 1, 'main', NULL, '\\x03', NULL);
   INSERT INTO file_data
      SELECT 1, n, 'fragment', '2100-01-01'::timestamptz, '\\x04'::bytea, NULL
        FROM generate_series(6, 1010) AS n;")

(defn- get-step
  [prefix]
  (some #(when (str/starts-with? (:name %) prefix) %) migrations/migrations))

(defn- get-operations-sql
  [file]
  ;; Keep the fixture and all the operations in a private schema/transaction.
  (-> (slurp (str "../operations/2.21.0-" file ".sql"))
      (str/replace "public." "")
      (str/replace #"(?m)^(BEGIN|COMMIT);\s*$" "")))

(defn- get-data
  [conn]
  (db/exec! conn ["SELECT file_id, id, type, deleted_at, encode(data, 'hex') AS bytes, storage_object_id
                     FROM file_data ORDER BY file_id, id"]))

(defn- get-changes
  [conn]
  (db/exec! conn ["SELECT * FROM file_change ORDER BY file_id, id"]))

(defn- get-hierarchy
  [conn]
  (concat (db/exec! conn ["SELECT * FROM file ORDER BY id"])
          (db/exec! conn ["SELECT * FROM project ORDER BY id"])
          (db/exec! conn ["SELECT * FROM team ORDER BY id"])))

(defn- with-fixture
  [f]
  (let [schema (str "test_cleanup_" (subs (str (uuid/next)) 0 8))]
    (db/transact! th/*pool*
                  (fn [conn]
                    (db/exec! conn [(str "CREATE SCHEMA " schema)])
                    (db/exec! conn [(str "SET LOCAL search_path TO " schema)])
                    (db/exec! conn [sql:fixture])
                    (mg/setup! conn)
                    (f conn))
                  {:rollback-only true})))

(t/deftest startup-cleanup-only-resets-payload-marks-and-deletes-ephemeral-revisions
  (with-fixture
    (fn [conn]
      (let [reset-data   (:fn (get-step "0180-"))
            delete-revs  (:fn (get-step "0181-"))
            before-data  (get-data conn)
            before-files (get-hierarchy conn)
            before-revs  (get-changes conn)
            retained     (filterv #(and (= 1 (:file-id %)) (<= (:id %) 5)) before-revs)]
        (reset-data conn)
        (t/is (= (mapv #(dissoc % :deleted-at) before-data) (get-data conn)))
        (t/is (= before-revs (get-changes conn)))
        (delete-revs conn)
        (t/is (= retained (get-changes conn)))
        (t/is (= before-files (get-hierarchy conn)))
        (reset-data conn)
        (delete-revs conn)
        (t/is (= retained (get-changes conn)))))))

(t/deftest bounded-operations-cleanup-matches-the-startup-migrations
  (with-fixture
    (fn [conn]
      (let [reset-step  (get-step "0180-")
            delete-step (get-step "0181-")
            sp          (db/savepoint conn)
            _           ((:fn reset-step) conn)
            _           ((:fn delete-step) conn)
            expected    [(get-data conn) (get-changes conn) (get-hierarchy conn)]
            reset-batch (get-operations-sql "reset-file-data-marks-batch")
            delete-batch (get-operations-sql "delete-ephemeral-revisions-batch")
            register    (get-operations-sql "register-file-data-cleanup")]
        (db/rollback! conn sp)
        (t/is (= 1000 (:cleared (db/exec-one! conn [reset-batch]))))
        (t/is (= 1000 (:removed (db/exec-one! conn [delete-batch]))))
        (let [sp (db/savepoint conn)]
          (t/is (thrown? SQLException (db/exec! conn [register])))
          (db/rollback! conn sp)
          (t/is (empty? (db/query conn :migrations {:module "main"}))))
        (t/is (pos? (:cleared (db/exec-one! conn [reset-batch]))))
        (let [sp (db/savepoint conn)]
          (t/is (thrown? SQLException (db/exec! conn [register])))
          (db/rollback! conn sp)
          (t/is (empty? (db/query conn :migrations {:module "main"}))))
        (t/is (pos? (:removed (db/exec-one! conn [delete-batch]))))
        (t/is (= 0 (:cleared (db/exec-one! conn [reset-batch]))))
        (t/is (= 0 (:removed (db/exec-one! conn [delete-batch]))))
        (t/is (= expected [(get-data conn) (get-changes conn) (get-hierarchy conn)]))
        (db/exec! conn [register])
        (t/is (= #{(:name reset-step) (:name delete-step)}
                 (into #{} (map :step) (db/query conn :migrations {:module "main"}))))
        (mg/migrate! conn {:name "main"
                           :steps (mapv #(assoc % :fn (fn [_] (throw (ex-info "Repeated cleanup" {}))))
                                        [reset-step delete-step])})))))

(t/deftest startup-has-no-separate-media-mark
  (t/is (nil? (get-step "0183-")))
  (t/is (empty? (th/db-exec! ["SELECT step FROM migrations WHERE module = 'main' AND step LIKE '0183-%'"])))
  (t/is (empty? (th/db-exec! ["SELECT column_name FROM information_schema.columns
                               WHERE table_schema = 'public' AND table_name = 'file_media_object'
                                 AND column_name IN ('gc_marked', 'gc_marked_at')"]))))

(t/deftest startup-has-no-media-scan-progress
  (t/is (nil? (get-step "0184-")))
  (t/is (empty? (th/db-exec! ["SELECT step FROM migrations
                               WHERE module = 'main' AND step = '0184-add-file-media-gc-progress'"])))
  (t/is (= #{"file_id" "gc" "next_attempt_at"}
           (into #{} (map :column-name)
                 (th/db-exec! ["SELECT column_name FROM information_schema.columns
                                 WHERE table_schema = 'public' AND table_name = 'file_gc_pending'"])))))

(t/deftest upgrading-from-before-media-coverage-preserves-media-and-pending-deadlines
  (with-fixture
    (fn [conn]
      (db/exec! conn ["CREATE TABLE file_data_refs (file_id uuid, file_data_id uuid);
                       CREATE TABLE file_gc_pending (file_id uuid, gc text, next_attempt_at timestamptz);
                       CREATE TABLE file_media_object (id integer PRIMARY KEY, deleted_at timestamptz);
                       INSERT INTO file_gc_pending VALUES ('00000000-0000-0000-0000-000000000001', 'media', '2000-01-02');
                       INSERT INTO file_media_object VALUES (1, '2000-01-01');"])
      (let [media   (db/exec-one! conn ["SELECT * FROM file_media_object WHERE id = 1"])
            pending (db/exec-one! conn ["SELECT * FROM file_gc_pending WHERE gc = 'media'"])]
        (mg/migrate! conn {:name "main"
                           :steps (drop-while #(not (str/starts-with? (:name %) "0182-"))
                                              migrations/migrations)})
        (t/is (= media (db/exec-one! conn ["SELECT * FROM file_media_object WHERE id = 1"])))
        (t/is (= pending (db/exec-one! conn ["SELECT * FROM file_gc_pending WHERE gc = 'media'"])))
        (t/is (= #{:file-id :gc :next-attempt-at} (set (keys pending))))))))
