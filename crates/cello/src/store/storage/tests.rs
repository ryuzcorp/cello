use super::*;

#[cfg(test)]
mod d1_test_db {
    use super::*;

    /// One scratch cell database: its own isolate state, installed for the
    /// test's thread, over a temp file. The `Cells` leaks -- one per test --
    /// because the installed guard borrows it for the whole test.
    pub(crate) struct TestDb {
        _installed: Installed,
        pub(crate) scope: String,
        _dir: tempfile::TempDir,
    }

    impl TestDb {
        pub(crate) fn open(name: &str) -> Self {
            Self::open_inner(name, false)
        }

        /// A scratch cell with the sqlite-vec extension registered, for vec0
        /// tables. Ordinary cells open without it, as production cells do
        /// unless the deployment enables the compat flag.
        pub(crate) fn open_with_vec(name: &str) -> Self {
            Self::open_inner(name, true)
        }

        fn open_inner(name: &str, sqlite_vec: bool) -> Self {
            let cells: &'static Cells = Box::leak(Box::new(Cells::default()));
            let installed = cells.install();
            let dir = tempfile::tempdir().expect("temp dir");
            let scope = format!("d1-test-{name}");
            let path = dir.path().join("cell.sqlite3");
            open_with_compat(&scope, path.to_str().expect("utf-8 path"), sqlite_vec)
                .expect("open cell");
            Self {
                _installed: installed,
                scope,
                _dir: dir,
            }
        }

        pub(crate) fn exec(&self, sql: &str) {
            match d1_run(
                &self.scope,
                &D1Request::Exec {
                    sql: sql.to_string(),
                    rows: false,
                },
            ) {
                Ok(_) => {}
                Err(failure) => panic!("exec failed: {}: {sql}", failure.message),
            }
        }

        /// The cell file, for a second connection writing beside the test's:
        /// the engine's own registry is single-threaded, so concurrency with
        /// the export bracket needs a connection outside it.
        pub(crate) fn path(&self) -> std::path::PathBuf {
            self._dir.path().join("cell.sqlite3")
        }
    }

    impl Drop for TestDb {
        fn drop(&mut self) {
            close(&self.scope);
        }
    }
}

#[cfg(test)]
mod sqlite_cache_tests {
    use super::d1_test_db::TestDb;
    use super::*;

    fn cache_size_of(db: &TestDb) -> i64 {
        // The authorizer guards application SQL, so the read bypasses it
        // exactly as `finish_open`'s write does.
        with_mut(&db.scope, |connection| {
            without_sql_authorizer_mut(connection, |connection| {
                connection
                    .query_row("PRAGMA cache_size", [], |row| row.get::<_, i64>(0))
                    .expect("cache_size reads")
            })
        })
        .expect("cell is open")
    }

    /// `finish_open` applies `CELLO_SQLITE_CACHE_KB` as a negative
    /// `cache_size` (KiB, not pages), and an unset knob keeps the stock
    /// -2000 ceiling, so the default changes nothing at merge. Revert the
    /// pragma and the first assertion reads -2000. One test, not two: the
    /// knob is process-global and parallel tests would race it.
    #[test]
    fn open_applies_the_configured_page_cache() {
        let previous = std::env::var("CELLO_SQLITE_CACHE_KB").ok();
        std::env::set_var("CELLO_SQLITE_CACHE_KB", "512");
        let configured = TestDb::open("page-cache");
        assert_eq!(cache_size_of(&configured), -512);
        std::env::remove_var("CELLO_SQLITE_CACHE_KB");
        let stock = TestDb::open("page-cache-default");
        assert_eq!(cache_size_of(&stock), -2000);
        match previous {
            Some(value) => std::env::set_var("CELLO_SQLITE_CACHE_KB", value),
            None => std::env::remove_var("CELLO_SQLITE_CACHE_KB"),
        }
    }
}

#[cfg(test)]
mod d1_export_tests {
    use super::d1_test_db::TestDb;
    use super::*;

    /// The user-visible schema plus every user table's rows, for round-trip
    /// comparison.
    type ExportSnapshot = (
        Vec<(String, String, String, String)>,
        Vec<(String, Vec<String>)>,
    );

    impl TestDb {
        fn export(
            &self,
            tables: Vec<String>,
            no_schema: bool,
            no_data: bool,
        ) -> (String, Vec<String>) {
            match d1_run(
                &self.scope,
                &D1Request::Export {
                    tables,
                    no_schema,
                    no_data,
                },
            ) {
                Ok(D1Response::Export { sql, tables }) => (sql, tables),
                Ok(_) => panic!("export answered the wrong shape"),
                Err(failure) => panic!("export failed: {}", failure.message),
            }
        }

        /// The user-visible schema plus every user table's rows, rendered
        /// the way the dump renders them, for round-trip comparison.
        /// Engine tables and FTS shadows are excluded on both sides, exactly
        /// as the dump excludes them.
        fn snapshot(&self) -> ExportSnapshot {
            with(&self.scope, |connection| {
                without_sql_authorizer(connection, || {
                    let mut master = connection
                        .prepare(
                            "SELECT type, name, tbl_name, sql FROM sqlite_schema \
                             WHERE sql IS NOT NULL ORDER BY rowid",
                        )
                        .expect("schema");
                    let objects: Vec<(String, String, String, String)> = master
                        .query_map([], |row| {
                            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
                        })
                        .expect("map")
                        .collect::<rusqlite::Result<_>>()
                        .expect("rows");
                    // Sorted by name: the dump emits tables first and the
                    // indexes, triggers, and views after them, so creation
                    // order legitimately differs after a replay.
                    let mut user: Vec<_> = objects
                        .into_iter()
                        .filter(|(_, name, _, _)| !d1_export_reserved(name))
                        .collect();
                    user.sort_by(|left, right| left.1.cmp(&right.1));
                    let parents: Vec<D1ExportParent> = user
                        .iter()
                        .filter(|(kind, _, _, _)| kind == "table")
                        .filter_map(|(_, name, _, sql)| {
                            d1_export_virtual_module(sql).map(|module| (name.clone(), module))
                        })
                        .collect();
                    let mut data = Vec::new();
                    for (kind, name, _, _) in &user {
                        if kind != "table" || d1_export_is_shadow(name, &parents) {
                            continue;
                        }
                        let mut statement = connection
                            .prepare(&format!("SELECT * FROM {}", d1_export_ident(name)))
                            .expect("select");
                        let width = statement.column_count();
                        let mut rows = statement.query([]).expect("query");
                        let mut rendered = Vec::new();
                        while let Some(row) = rows.next().expect("next") {
                            let mut cells = Vec::with_capacity(width);
                            for index in 0..width {
                                cells.push(d1_export_literal(row.get_ref(index).expect("cell")));
                            }
                            rendered.push(cells.join("|"));
                        }
                        data.push((name.clone(), rendered));
                    }
                    // The AUTOINCREMENT counters ride the dump as data, so
                    // they compare as data.
                    if let Ok(mut statement) =
                        connection.prepare("SELECT name, seq FROM sqlite_sequence")
                    {
                        let mut rows = statement.query([]).expect("query");
                        let mut counters = Vec::new();
                        while let Some(row) = rows.next().expect("next") {
                            counters.push(format!(
                                "{}={}",
                                row.get::<_, String>(0).expect("name"),
                                row.get::<_, i64>(1).expect("seq")
                            ));
                        }
                        data.push(("sqlite_sequence".to_string(), counters));
                    }
                    (user, data)
                })
            })
            .expect("db present")
        }
    }

    #[test]
    fn export_round_trip_reproduces_schema_and_rows() {
        let source = TestDb::open("round-trip");
        source.exec(
            "CREATE TABLE users (\
               id INTEGER PRIMARY KEY AUTOINCREMENT, \
               name TEXT NOT NULL UNIQUE, \
               score REAL DEFAULT 1.5, \
               avatar BLOB, \
               note TEXT); \
             CREATE TABLE posts (\
               id INTEGER PRIMARY KEY, \
               user_id INTEGER NOT NULL REFERENCES users(id), \
               title TEXT); \
             CREATE INDEX posts_by_user ON posts(user_id); \
             CREATE VIEW titles AS SELECT title FROM posts; \
             CREATE TRIGGER posts_touch AFTER UPDATE ON posts \
               BEGIN UPDATE posts SET title = title WHERE id = NEW.id; END; \
             CREATE TABLE \"odd \"\"name\"\"\" (\"col one\" TEXT); \
             CREATE TABLE packed (id INTEGER PRIMARY KEY) WITHOUT ROWID;",
        );
        source.exec(
            "INSERT INTO users (name, score, avatar, note) VALUES \
               ('ada', 1.0, X'00ff', 'it''s
              multiline ✓'), \
               ('bob', 1e300, X'', NULL), \
               ('inf', 9e999, NULL, ''); \
             INSERT INTO posts (user_id, title) VALUES (1, 'hello'), (3, 'world'); \
             INSERT INTO \"odd \"\"name\"\"\" VALUES ('quoted'); \
             INSERT INTO packed VALUES (7);",
        );
        // A deleted row leaves the AUTOINCREMENT counter above the highest
        // id, so the round trip pins the exact counter, not one the replayed
        // rows alone would rebuild.
        source.exec(
            "INSERT INTO users (name) VALUES ('zed'); \
             DELETE FROM users WHERE name = 'zed';",
        );
        let (dump, tables) = source.export(vec![], false, false);
        assert_eq!(
            tables,
            ["users", "posts", "odd \"name\"", "packed"].map(str::to_string)
        );
        let before = source.snapshot();

        let target = TestDb::open("round-trip-target");
        target.exec(&dump);
        assert_eq!(target.snapshot(), before);
    }

    #[test]
    fn export_carries_fts_tables_without_their_shadows() {
        let source = TestDb::open("fts");
        source.exec(
            "CREATE VIRTUAL TABLE docs USING fts5(title, body); \
             INSERT INTO docs (title, body) VALUES \
               ('hello', 'a greeting'), ('bye', 'a farewell');",
        );
        let (dump, tables) = source.export(vec![], false, false);
        assert_eq!(tables, vec!["docs".to_string()]);
        assert_eq!(dump.matches("CREATE VIRTUAL TABLE").count(), 1);
        assert!(!dump.contains("docs_data"), "shadow leaked: {dump}");
        assert!(!dump.contains("docs_idx"), "shadow leaked: {dump}");

        let target = TestDb::open("fts-target");
        target.exec(&dump);
        match d1_run(
            &target.scope,
            &D1Request::Exec {
                sql: "SELECT title FROM docs WHERE docs MATCH 'greeting'".to_string(),
                rows: true,
            },
        ) {
            Ok(D1Response::Exec { results, .. }) => {
                assert_eq!(results.len(), 1);
                assert_eq!(results[0].rows.len(), 1);
            }
            Ok(_) => panic!("match answered the wrong shape"),
            Err(failure) => panic!("match failed: {}", failure.message),
        }
    }

    #[test]
    fn export_refuses_an_open_transaction() {
        let db = TestDb::open("open-txn");
        db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'a');");
        with(&db.scope, |connection| {
            without_sql_authorizer(connection, || {
                connection.execute_batch("BEGIN IMMEDIATE").expect("begin");
            })
        });
        let error = match d1_run(
            &db.scope,
            &D1Request::Export {
                tables: vec![],
                no_schema: false,
                no_data: false,
            },
        ) {
            Ok(_) => panic!("export ran inside an open transaction"),
            Err(failure) => failure.message,
        };
        assert!(
            error.contains("open transaction"),
            "unexpected error: {error}"
        );
        with(&db.scope, |connection| {
            without_sql_authorizer(connection, || {
                connection.execute_batch("ROLLBACK").expect("rollback");
            })
        });
        // The refusal opened no bracket of its own: a later export works.
        let (sql, tables) = db.export(vec![], false, false);
        assert!(sql.contains("CREATE TABLE t"), "dump: {sql}");
        assert_eq!(tables, vec!["t".to_string()]);
    }

    /// The row ids one table's INSERTs in a dump carry, in dump order. Each
    /// statement is one line, so the table's statements select by prefix and
    /// the tuples split on their joins; every value must match its id.
    fn dump_ids(dump: &str, table: &str) -> Vec<i64> {
        let head = format!("INSERT INTO \"{table}\" ");
        let mut ids = Vec::new();
        for line in dump.lines() {
            let Some(rest) = line.strip_prefix(&head) else {
                continue;
            };
            let values = rest
                .split_once(" VALUES ")
                .map(|(_, values)| values)
                .expect("VALUES");
            let values = values.strip_suffix(';').expect("terminator");
            for tuple in values.split("),(") {
                let tuple = tuple.strip_prefix('(').unwrap_or(tuple);
                let tuple = tuple.strip_suffix(')').unwrap_or(tuple);
                let (id, value) = tuple.split_once(',').expect("pair");
                let id: i64 = id.parse().expect("id");
                assert_eq!(value, &format!("'v{id}'"), "value matches its id");
                ids.push(id);
            }
        }
        ids
    }

    /// One table's AUTOINCREMENT counter, if the engine holds one.
    fn counter(db: &TestDb, table: &str) -> Option<i64> {
        with(&db.scope, |connection| {
            without_sql_authorizer(connection, || {
                connection
                    .query_row(
                        "SELECT seq FROM sqlite_sequence WHERE name = ?1",
                        [table],
                        |row| row.get(0),
                    )
                    .optional()
                    .expect("counter reads")
            })
        })
        .expect("db present")
    }

    #[test]
    fn export_during_concurrent_writes_is_a_single_snapshot() {
        // A writer commits one row per table per transaction from a second
        // connection while the test exports again and again. Every dump must
        // show both tables at the same commit: the same gap-free id prefix
        // on each side, never one table ahead of the other. The seed rows
        // make each table's scan slow beside the writer's commit rate, so an
        // export that read outside one transaction would straddle commits
        // and fail; the bracketed export cannot, on any timing. No sleeps:
        // the writer runs a fixed count and joins, and every assertion holds
        // for any interleaving.
        const SEED: i64 = 3000;
        const WRITES: i64 = 1000;
        const EXPORTS: usize = 30;
        let db = TestDb::open("export-concurrent");
        db.exec("CREATE TABLE t1 (id INTEGER PRIMARY KEY, v TEXT); CREATE TABLE t2 (id INTEGER PRIMARY KEY, v TEXT);");
        // Chunked: one exec call carries at most the engine's SQL text limit.
        let seed: Vec<String> = (1..=SEED)
            .map(|id| {
                format!(
                    "INSERT INTO t1 VALUES ({id}, 'v{id}'); INSERT INTO t2 VALUES ({id}, 'v{id}');"
                )
            })
            .collect();
        for chunk in seed.chunks(400) {
            db.exec(&chunk.join(" "));
        }
        let writer = std::thread::spawn({
            let path = db.path();
            move || {
                let connection = rusqlite::Connection::open(&path).expect("writer open");
                // NORMAL, like the cell's own connections: durability across
                // a crash is meaningless for a scratch file, and FULL would
                // fsync every one of these thousand commits.
                connection
                    .pragma_update(None, "synchronous", "NORMAL")
                    .expect("synchronous");
                for id in SEED + 1..=SEED + WRITES {
                    connection
                        .execute_batch(&format!(
                            "BEGIN IMMEDIATE; \
                             INSERT INTO t1 VALUES ({id}, 'v{id}'); \
                             INSERT INTO t2 VALUES ({id}, 'v{id}'); \
                             COMMIT;"
                        ))
                        .expect("writer commit");
                }
            }
        });
        for _ in 0..EXPORTS {
            let (dump, _) = db.export(vec![], false, false);
            let t1 = dump_ids(&dump, "t1");
            let t2 = dump_ids(&dump, "t2");
            assert_eq!(t1, t2, "both tables show the same snapshot");
            assert_eq!(
                t1,
                (1..=t1.len() as i64).collect::<Vec<_>>(),
                "a gap-free prefix, never a torn mix"
            );
            assert!(
                t1.len() as i64 >= SEED && t1.len() as i64 <= SEED + WRITES,
                "seeded rows always present, future commits never: {}",
                t1.len()
            );
        }
        writer.join().expect("writer done");
    }

    #[test]
    fn export_flags_select_schema_data_and_tables() {
        let db = TestDb::open("flags");
        db.exec(
            "CREATE TABLE a (id INTEGER PRIMARY KEY, v TEXT); \
             CREATE TABLE b (id INTEGER PRIMARY KEY, v TEXT); \
             CREATE INDEX b_v ON b(v); \
             INSERT INTO a VALUES (1, 'x'); INSERT INTO b VALUES (2, 'y');",
        );
        let (schema_only, tables) = db.export(vec![], false, true);
        assert!(
            schema_only.contains("CREATE TABLE a"),
            "dump: {schema_only}"
        );
        assert!(
            schema_only.contains("CREATE TABLE b"),
            "dump: {schema_only}"
        );
        assert!(
            schema_only.contains("CREATE INDEX b_v"),
            "dump: {schema_only}"
        );
        assert!(!schema_only.contains("INSERT"), "dump: {schema_only}");
        assert_eq!(tables, vec!["a".to_string(), "b".to_string()]);

        let (data_only, _) = db.export(vec![], true, false);
        assert!(!data_only.contains("CREATE"), "dump: {data_only}");
        assert!(data_only.contains("INSERT INTO \"a\""), "dump: {data_only}");
        assert!(data_only.contains("INSERT INTO \"b\""), "dump: {data_only}");

        // Case-insensitive, and a repeated --table names its table once.
        let (subset, tables) = db.export(vec!["B".to_string(), "b".to_string()], false, false);
        assert!(!subset.contains("CREATE TABLE a"), "dump: {subset}");
        assert!(subset.contains("CREATE TABLE b"), "dump: {subset}");
        assert!(subset.contains("CREATE INDEX b_v"), "dump: {subset}");
        assert!(!subset.contains("INSERT INTO \"a\""), "dump: {subset}");
        assert!(subset.contains("INSERT INTO \"b\""), "dump: {subset}");
        assert_eq!(tables, vec!["b".to_string()]);

        match d1_run(
            &db.scope,
            &D1Request::Export {
                tables: vec!["nope".to_string()],
                no_schema: false,
                no_data: false,
            },
        ) {
            Err(failure) => assert!(
                failure.message.contains("unknown table"),
                "error: {}",
                failure.message
            ),
            Ok(_) => panic!("export accepted an unknown table"),
        }
        match d1_run(
            &db.scope,
            &D1Request::Export {
                tables: vec![],
                no_schema: true,
                no_data: true,
            },
        ) {
            Err(failure) => assert!(
                failure.message.contains("nothing to export"),
                "error: {}",
                failure.message
            ),
            Ok(_) => panic!("export accepted --no-schema with --no-data"),
        }
    }

    #[test]
    fn export_table_filter_leaves_unnamed_counters_alone() {
        // A filtered dump replays into a database holding tables the dump
        // never names: the import must leave their AUTOINCREMENT counters
        // alone, or those tables reissue the ids of deleted rows.
        let source = TestDb::open("export-filter-sequence");
        source.exec(
            "CREATE TABLE a (id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT); \
             CREATE TABLE b (id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT); \
             INSERT INTO a (v) VALUES ('one'), ('two'), ('three'); \
             DELETE FROM a WHERE v = 'three'; \
             INSERT INTO b (v) VALUES ('other');",
        );
        // Read the source counter before the target opens: opening a second
        // scratch cell shadows the first on this thread.
        let dumped = counter(&source, "a").expect("source holds a's counter");
        assert_eq!(dumped, 3);
        let (dump, tables) = source.export(vec!["a".to_string()], false, false);
        assert_eq!(tables, vec!["a".to_string()]);
        assert!(
            !dump.contains("DELETE FROM \"sqlite_sequence\";"),
            "blanket reset leaked: {dump}"
        );
        assert!(
            dump.contains("DELETE FROM \"sqlite_sequence\" WHERE \"name\" = 'a';"),
            "scoped reset missing: {dump}"
        );

        let target = TestDb::open("export-filter-sequence-target");
        target.exec(
            "CREATE TABLE b (id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT); \
             INSERT INTO b (id, v) VALUES (1000, 'keep');",
        );
        assert_eq!(counter(&target, "b"), Some(1000));
        target.exec(&dump);
        assert_eq!(
            counter(&target, "b"),
            Some(1000),
            "the replay kept b's counter"
        );
        assert_eq!(
            counter(&target, "a"),
            Some(dumped),
            "the replay restored a's counter"
        );
        let rows: Vec<(i64, String)> = with(&target.scope, |connection| {
            let mut statement = connection
                .prepare("SELECT id, v FROM a ORDER BY id")
                .expect("select");
            statement
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                .expect("map")
                .collect::<rusqlite::Result<_>>()
                .expect("rows")
        })
        .expect("db present");
        assert_eq!(rows, vec![(1, "one".to_string()), (2, "two".to_string())]);
    }

    #[test]
    fn export_no_schema_leaves_unnamed_counters_alone() {
        // A data-only dump replays into an existing database, where every
        // table it names already exists: the counters it does not name
        // must survive the import.
        let source = TestDb::open("export-noschema-sequence");
        source.exec(
            "CREATE TABLE a (id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT); \
             CREATE TABLE b (id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT); \
             INSERT INTO a (v) VALUES ('one'), ('two'), ('three'); \
             DELETE FROM a WHERE v = 'three'; \
             INSERT INTO b (v) VALUES ('other');",
        );
        let dumped = counter(&source, "a").expect("source holds a's counter");
        let (dump, tables) = source.export(vec!["a".to_string()], true, false);
        assert_eq!(tables, vec!["a".to_string()]);
        assert!(!dump.contains("CREATE"), "schema leaked: {dump}");

        let target = TestDb::open("export-noschema-sequence-target");
        target.exec(
            "CREATE TABLE a (id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT); \
             CREATE TABLE b (id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT); \
             INSERT INTO b (id, v) VALUES (1000, 'keep');",
        );
        target.exec(&dump);
        assert_eq!(
            counter(&target, "b"),
            Some(1000),
            "the replay kept b's counter"
        );
        assert_eq!(
            counter(&target, "a"),
            Some(dumped),
            "the replay restored a's counter"
        );
    }

    #[test]
    fn export_empty_database_is_empty() {
        // The cell holds engine tables, which the dump excludes: an empty
        // database exports to nothing at all.
        let db = TestDb::open("empty");
        let (sql, tables) = db.export(vec![], false, false);
        assert!(sql.is_empty(), "dump: {sql}");
        assert!(tables.is_empty());
    }

    #[test]
    fn export_refuses_an_over_budget_schema_without_buffering_it() {
        // 500 tables of ~90 KiB CREATEs: every statement is under the SQL
        // text limit, and together they far exceed the 32 MiB dump budget.
        // The export must refuse with the cap error, and it must refuse
        // without materializing the schema beside the dump: the counting
        // allocator bounds live bytes on this thread during the export. The
        // dump itself grows toward the cap with doubling reallocations, so
        // the bound is twice the cap — a schema buffered whole beside it
        // exceeds that by tens of megabytes.
        const TABLES: usize = 500;
        let db = TestDb::open("export-wide-schema");
        for table in 0..TABLES {
            let columns = (0..100)
                .map(|column| format!("c{column}_{} TEXT", "x".repeat(840)))
                .collect::<Vec<_>>()
                .join(",");
            db.exec(&format!("CREATE TABLE wide_{table} ({columns})"));
        }
        test_alloc::counting(true);
        test_alloc::reset();
        let refused = d1_run(
            &db.scope,
            &D1Request::Export {
                tables: vec![],
                no_schema: false,
                no_data: false,
            },
        );
        test_alloc::counting(false);
        let peak = test_alloc::peak();
        let error = match refused {
            Err(failure) => failure.message,
            Ok(_) => panic!("export carried a schema far past the budget"),
        };
        assert!(
            error.contains("export fewer tables"),
            "unexpected error: {error}"
        );
        assert!(
            peak < 2 * D1_MAX_EXPORT_BYTES,
            "export peaked at {peak} live bytes before refusing"
        );
    }

    #[test]
    fn export_carries_a_maximum_size_row() {
        // One 40 KiB blob: wide, and the widest that still round-trips (its
        // hex literal stays under the SQL text limit on import). The
        // incremental budget check must not mistake a wide row for an
        // over-budget dump: the export succeeds and round-trips byte-exact.
        let db = TestDb::open("export-max-row");
        db.exec("CREATE TABLE wide (blob BLOB)");
        let blob = vec![0xABu8; 40_000];
        with(&db.scope, |connection| {
            connection
                .execute("INSERT INTO wide VALUES (?)", [blob.as_slice()])
                .expect("wide insert runs");
        })
        .expect("db present");
        d1_export_reset_encoded_bytes();
        let (dump, tables) = db.export(vec![], false, false);
        assert_eq!(tables, vec!["wide".to_string()]);
        let encoded = d1_export_encoded_bytes();
        assert!(
            encoded < D1_MAX_EXPORT_BYTES,
            "export encoded {encoded} bytes for one row"
        );
        let target = TestDb::open("export-max-row-target");
        target.exec(&dump);
        let round_tripped: Vec<u8> = with(&target.scope, |connection| {
            connection
                .query_row("SELECT CAST(blob AS BLOB) FROM wide", [], |row| row.get(0))
                .expect("read back")
        })
        .expect("db present");
        assert_eq!(round_tripped, blob);
    }

    #[test]
    fn export_refuses_accumulated_rows_before_buffering_past_the_budget() {
        // 25 rows of ~2 MiB each: every row is storable on its own (under
        // SQLITE_LIMIT_LENGTH's 2.2 MiB row record), but together they far
        // exceed the 32 MiB dump budget. The per-cell accumulation check must
        // refuse with the cap error, and it must refuse before encoding far
        // past the budget: the encoded-literal counter bounds what the dump
        // check itself cannot see. The bound is twice the cap — the dump
        // grows toward the cap with doubling reallocations, and the transient
        // past it stays one cell.
        const ROWS: usize = 25;
        let db = TestDb::open("export-wide-rows");
        db.exec("CREATE TABLE wide (blob BLOB)");
        let blob = vec![0xABu8; 2_000_000];
        with(&db.scope, |connection| {
            for _ in 0..ROWS {
                connection
                    .execute("INSERT INTO wide VALUES (?)", [blob.as_slice()])
                    .expect("wide insert runs");
            }
        })
        .expect("db present");
        d1_export_reset_encoded_bytes();
        let error = match d1_run(
            &db.scope,
            &D1Request::Export {
                tables: vec![],
                no_schema: false,
                no_data: false,
            },
        ) {
            Err(failure) => failure.message,
            Ok(_) => panic!("export carried rows far past the budget"),
        };
        assert!(
            error.contains("export fewer tables"),
            "unexpected error: {error}"
        );
        let encoded = d1_export_encoded_bytes();
        assert!(
            encoded < 2 * D1_MAX_EXPORT_BYTES,
            "export encoded {encoded} bytes before refusing"
        );
    }

    #[test]
    fn export_round_trips_generated_columns() {
        // SQLite refuses an INSERT that names a generated column, so the dump
        // lists only the stored ones; the generated values recompute on
        // import. (A table of only generated columns is refused at CREATE,
        // so every table here keeps a stored one.)
        let source = TestDb::open("generated");
        source.exec(
            "CREATE TABLE calc (\
               a INTEGER, \
               b INTEGER GENERATED ALWAYS AS (a * 2) VIRTUAL, \
               c INTEGER GENERATED ALWAYS AS (a * 3) STORED); \
             INSERT INTO calc (a) VALUES (21), (22);",
        );
        let (dump, _) = source.export(vec![], false, false);
        assert!(
            !dump.contains("\"b\"") && !dump.contains("\"c\""),
            "generated columns leaked into the dump: {dump}"
        );
        let before = source.snapshot();
        let target = TestDb::open("generated-target");
        target.exec(&dump);
        assert_eq!(target.snapshot(), before);
    }

    #[test]
    fn export_round_trips_nul_and_invalid_utf8_text_byte_exact() {
        // TEXT can hold NUL bytes and invalid UTF-8; a quoted literal carries
        // neither (the import funnels through CString, and lossy decoding is
        // not byte-exact), so the dump carries them as CAST(X'..' AS TEXT).
        // The comparison reads raw bytes: rendering through the lossy decoder
        // would hide the corruption this test pins.
        let source = TestDb::open("text-bytes");
        source.exec(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); \
             INSERT INTO t VALUES (1, CAST(X'610042FF' AS TEXT)), (2, 'plain ✓');",
        );
        let (dump, _) = source.export(vec![], false, false);
        // Read the source bytes before the target opens: opening a second
        // scratch cell shadows the first on this thread.
        let expected = with(&source.scope, |connection| {
            let mut statement = connection
                .prepare("SELECT id, CAST(v AS BLOB) FROM t ORDER BY id")
                .expect("select");
            statement
                .query_map([], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, Vec<u8>>(1)?))
                })
                .expect("map")
                .collect::<rusqlite::Result<Vec<(i64, Vec<u8>)>>>()
                .expect("rows")
        })
        .expect("db present");
        let target = TestDb::open("text-bytes-target");
        target.exec(&dump);
        let round_tripped = with(&target.scope, |connection| {
            let mut statement = connection
                .prepare("SELECT id, CAST(v AS BLOB) FROM t ORDER BY id")
                .expect("select");
            statement
                .query_map([], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, Vec<u8>>(1)?))
                })
                .expect("map")
                .collect::<rusqlite::Result<Vec<(i64, Vec<u8>)>>>()
                .expect("rows")
        })
        .expect("db present");
        assert_eq!(round_tripped, expected);
        assert_eq!(
            round_tripped[0].1,
            vec![0x61, 0x00, 0x42, 0xFF],
            "NUL and invalid UTF-8 survive byte-exact"
        );
    }

    #[test]
    fn export_carries_fts5vocab_schema_without_rows() {
        // An fts5vocab table is read-only: the dump carries its CREATE so the
        // index rebuilds against the imported FTS table, but no INSERTs,
        // which the import would refuse wholesale.
        let source = TestDb::open("vocab");
        source.exec(
            "CREATE VIRTUAL TABLE docs USING fts5(title); \
             INSERT INTO docs VALUES ('hello'); \
             CREATE VIRTUAL TABLE vocab USING fts5vocab(docs, 'row');",
        );
        let (dump, tables) = source.export(vec![], false, false);
        assert!(tables.contains(&"vocab".to_string()), "{tables:?}");
        assert!(dump.contains("CREATE VIRTUAL TABLE vocab"), "dump: {dump}");
        assert!(
            !dump.contains("INSERT INTO \"vocab\""),
            "vocab rows leaked: {dump}"
        );
        let target = TestDb::open("vocab-target");
        target.exec(&dump);
        let terms: Vec<String> = with(&target.scope, |connection| {
            let mut statement = connection
                .prepare("SELECT term FROM vocab ORDER BY term")
                .expect("select");
            statement
                .query_map([], |row| row.get(0))
                .expect("map")
                .collect::<rusqlite::Result<Vec<String>>>()
                .expect("rows")
        })
        .expect("db present");
        assert_eq!(terms, vec!["hello".to_string()]);
    }

    #[test]
    fn export_carries_vec0_tables_without_their_shadows() {
        // A vec0 table recreates its shadow tables itself; a dump carrying
        // their CREATEs fails on import with "already exists" and rolls back.
        let source = TestDb::open_with_vec("vec");
        source.exec(
            "CREATE VIRTUAL TABLE items USING vec0(embedding float[3]); \
             INSERT INTO items (rowid, embedding) VALUES (1, '[1.0, 2.0, 3.0]');",
        );
        let shadows: Vec<String> = with(&source.scope, |connection| {
            without_sql_authorizer(connection, || {
                let mut statement = connection
                    .prepare(
                        "SELECT name FROM sqlite_schema WHERE type = 'table' \
                         AND name LIKE 'items\\_%' ESCAPE '\\' ORDER BY name",
                    )
                    .expect("shadows");
                statement
                    .query_map([], |row| row.get(0))
                    .expect("map")
                    .collect::<rusqlite::Result<Vec<String>>>()
                    .expect("rows")
            })
        })
        .expect("db present");
        assert!(!shadows.is_empty(), "vec0 created no shadows");
        let (dump, tables) = source.export(vec![], false, false);
        assert_eq!(tables, vec!["items".to_string()]);
        // Quoted occurrences only: the sqlite_sequence reset names shadow
        // counters as string literals, which is not a leak.
        for shadow in &shadows {
            let quoted = format!("\"{shadow}\"");
            assert!(!dump.contains(&quoted), "shadow {shadow} leaked: {dump}");
        }
        let target = TestDb::open_with_vec("vec-target");
        target.exec(&dump);
        let distance: f64 = with(&target.scope, |connection| {
            connection
                .query_row(
                    "SELECT distance FROM items WHERE embedding MATCH '[1.0, 2.0, 3.0]' LIMIT 1",
                    [],
                    |row| row.get(0),
                )
                .expect("vec query")
        })
        .expect("db present");
        assert_eq!(distance, 0.0);
    }

    #[test]
    fn export_detects_virtual_tables_despite_odd_spellings() {
        // The stored text keeps the author's spacing, quoting, comments, and
        // case, so virtual-table detection parses the statement rather than
        // matching a prefix.
        for sql in [
            "CREATE VIRTUAL TABLE t USING fts5(x)",
            "CREATE  VIRTUAL  TABLE t USING fts5(x)",
            "CREATE\tVIRTUAL\nTABLE t USING fts5(x)",
            "-- a leading comment\nCREATE VIRTUAL TABLE t USING fts5(x)",
            "/* a leading comment */ CREATE VIRTUAL TABLE t USING fts5(x)",
            "create virtual table t using fts5(x)",
            "CREATE VIRTUAL TABLE IF NOT EXISTS t USING fts5(x)",
            "CREATE VIRTUAL TABLE \"t\" USING \"fts5\"(x)",
            "CREATE VIRTUAL TABLE main.t USING fts5(x)",
            "CREATE VIRTUAL TABLE \"if\" USING fts5(x)",
        ] {
            assert!(d1_export_virtual_module(sql).is_some(), "missed: {sql}");
        }
        for sql in [
            "CREATE TABLE t (x)",
            "CREATE  TABLE t (x)",
            "CREATE TABLE virtual_tab (x)",
            "CREATE TABLE t (using_)",
            "CREATE INDEX i ON t(x)",
            "CREATE VIEW v AS SELECT 1",
            "CREATE TRIGGER trg AFTER INSERT ON t BEGIN SELECT 1; END",
        ] {
            assert!(d1_export_virtual_module(sql).is_none(), "false hit: {sql}");
        }
        // The module rides the same parse, lowercased and unquoted: shadow
        // detection and the fts5vocab schema-only rule read it from here.
        for (sql, module) in [
            ("CREATE VIRTUAL TABLE d USING fts5(x)", "fts5"),
            (
                "CREATE VIRTUAL TABLE v USING fts5vocab(docs, 'row')",
                "fts5vocab",
            ),
            ("CREATE VIRTUAL TABLE v USING vec0(x float[2])", "vec0"),
            ("CREATE VIRTUAL TABLE v USING \"FTS5\"(x)", "fts5"),
            ("create virtual table v using Vec0(x float[2])", "vec0"),
        ] {
            assert_eq!(
                d1_export_virtual_module(sql).as_deref(),
                Some(module),
                "{sql}"
            );
        }
        assert_eq!(d1_export_virtual_module("CREATE TABLE t (x)"), None);
    }

    #[test]
    fn export_of_a_large_database_completes() {
        // A database of several megabytes exports whole: a hundred wide rows
        // to ~8 MiB of dump, every row carried and replayable. The export
        // builds the dump inside one cell call — see the stall note in
        // docs/services/d1.md — so this pins completion, not latency.
        let db = TestDb::open("export-large");
        db.exec("CREATE TABLE big (id INTEGER PRIMARY KEY, payload BLOB)");
        let payload = vec![0x5Au8; 40_000];
        with(&db.scope, |connection| {
            let mut insert = connection
                .prepare("INSERT INTO big VALUES (?, ?)")
                .expect("insert prepares");
            for id in 1..=100_i64 {
                insert
                    .execute(rusqlite::params![id, payload.as_slice()])
                    .expect("insert runs");
            }
        })
        .expect("db present");
        let (dump, tables) = db.export(vec![], false, false);
        assert_eq!(tables, vec!["big".to_string()]);
        assert!(dump.len() > 7 * 1024 * 1024, "dump is {} bytes", dump.len());
        let target = TestDb::open("export-large-target");
        target.exec(&dump);
        let count: i64 = with(&target.scope, |connection| {
            connection
                .query_row("SELECT COUNT(*) FROM big", [], |row| row.get(0))
                .expect("count")
        })
        .expect("db present");
        assert_eq!(count, 100);
    }
}

#[cfg(test)]
mod binding_leftovers_tests {
    //! #239: what an `exec()` counts, and what a fresh D1 database reports as
    //! `last_row_id` and `size_after`. The differential gate pins the same
    //! answers against workerd; these pin the two rules directly, so a
    //! regression names the rule it broke.
    use super::d1_test_db::TestDb;
    use super::*;

    fn prepared(db: &TestDb, sql: &str) -> D1Meta {
        match d1_run(
            &db.scope,
            &D1Request::Prepared {
                sql: sql.to_string(),
                params: Vec::new(),
                first: false,
            },
        ) {
            Ok(D1Response::Prepared(result)) => result.meta,
            Ok(_) => panic!("a prepared statement answered the wrong shape"),
            Err(failure) => panic!("{sql} failed: {}", failure.message),
        }
    }

    fn exec_count(db: &TestDb, sql: &str) -> u64 {
        match d1_run(
            &db.scope,
            &D1Request::Exec {
                sql: sql.to_string(),
                rows: false,
            },
        ) {
            Ok(D1Response::Exec { count, .. }) => count,
            Ok(_) => panic!("an exec answered the wrong shape"),
            Err(failure) => panic!("exec failed: {}", failure.message),
        }
    }

    fn exec_failure(db: &TestDb, sql: &str) -> String {
        match d1_run(
            &db.scope,
            &D1Request::Exec {
                sql: sql.to_string(),
                rows: false,
            },
        ) {
            Err(failure) => failure.message,
            Ok(_) => panic!("{sql:?} should have failed"),
        }
    }

    /// workerd's `exec()` counts input lines that carry a statement: a line
    /// holding two statements counts once, and blank, whitespace, `;`-only and
    /// comment-only lines are never sent at all.
    #[test]
    fn exec_counts_lines_that_carry_a_statement() {
        let db = TestDb::open("exec-lines");
        assert_eq!(
            exec_count(&db, "CREATE TABLE one (x); CREATE TABLE two (y)"),
            1
        );
        assert_eq!(exec_count(&db, "SELECT 1;\nSELECT 2"), 2);
        assert_eq!(exec_count(&db, "SELECT 1;\n\nSELECT 2"), 2);
        assert_eq!(exec_count(&db, "SELECT 1;\n   \nSELECT 2"), 2);
        assert_eq!(exec_count(&db, "SELECT 1;\n-- nothing\nSELECT 2"), 2);
        assert_eq!(exec_count(&db, "SELECT 1;\n/* nothing */\nSELECT 2"), 2);
        assert_eq!(exec_count(&db, "SELECT 1;\n;\nSELECT 2"), 2);
        assert_eq!(exec_count(&db, "\n\n  SELECT 1  \n\n"), 1);
        assert_eq!(exec_count(&db, "SELECT 1;\r\nSELECT 2"), 2);
        assert_eq!(
            exec_failure(&db, ";"),
            "Error in line 1: ;: No SQL statements detected."
        );
        assert_eq!(
            exec_failure(&db, "-- nothing\n/* nor this */"),
            "Error in line 1: -- nothing: No SQL statements detected."
        );
    }

    /// The scan itself, character by character: quotes and comments hold text
    /// that is not a statement separator, and an unterminated quote is text
    /// the parser will refuse rather than an empty line.
    #[test]
    fn a_line_ends_at_its_last_statement() {
        assert_eq!(d1_statement_end(""), 0);
        assert_eq!(d1_statement_end("  \t;"), 0);
        assert_eq!(d1_statement_end("-- comment"), 0);
        assert_eq!(d1_statement_end("/* comment */"), 0);
        assert_eq!(d1_statement_end("SELECT 1 ;;"), 8);
        assert_eq!(d1_statement_end("SELECT ';'"), 10);
        assert_eq!(d1_statement_end("SELECT \";\""), 10);
        assert_eq!(d1_statement_end("SELECT `;`"), 10);
        assert_eq!(d1_statement_end("SELECT [;]"), 10);
        assert_eq!(d1_statement_end("SELECT 1 -- trailing"), 8);
        assert_eq!(d1_statement_end("SELECT 1 /* trailing */"), 8);
        // An unterminated quote makes the whole text one statement, which then
        // fails to parse: workerd's answer for `SELECT 'x` too.
        assert_eq!(d1_statement_end("SELECT 'x"), 9);
        assert_eq!(d1_exec_lines("SELECT 'x"), 1);
    }

    /// A fresh database reports the application's own row id: 0 for a DDL, the
    /// first insert's rowid, and the same value again for a read -- never the
    /// row Cello's own alarm wake record inserts when the cell opens.
    #[test]
    fn a_fresh_database_reports_the_applications_row_id() {
        let db = TestDb::open("fresh-row-id");
        let read = prepared(&db, "SELECT 1 AS one");
        assert_eq!(read.last_row_id, 0);
        assert_eq!(read.size_after, 4096);
        let created = prepared(&db, "CREATE TABLE f (id INTEGER PRIMARY KEY, v TEXT)");
        assert_eq!(created.last_row_id, 0);
        assert!(created.changed_db);
        assert_eq!(created.changes, 0);
        assert_eq!(created.size_after, 8192);
        let inserted = prepared(&db, "INSERT INTO f (v) VALUES ('a')");
        assert_eq!(inserted.last_row_id, 1);
        let read_back = prepared(&db, "SELECT * FROM f");
        assert_eq!(read_back.last_row_id, 1);
        assert_eq!(read_back.changes, 0);
        assert!(!read_back.changed_db);
        // An exec() assigns like any other write.
        db.exec("INSERT INTO f (v) VALUES ('b')");
        assert_eq!(prepared(&db, "SELECT * FROM f").last_row_id, 2);
        assert_eq!(
            prepared(&db, "INSERT INTO f (v) VALUES ('c')").last_row_id,
            3
        );
    }

    /// `size_after` is the database workerd would have: the file's live pages
    /// without Cello's control tables (`_cf_KV`, the alarm wake record, the
    /// replica's own), which a D1 database there never carries. The raw file
    /// is 11 pages larger at every size, so the subtraction has to hold as the
    /// database grows, not only when empty.
    #[test]
    fn size_after_leaves_out_cellos_own_objects() {
        let db = TestDb::open("fresh-size");
        let (live, page_size, internal) = with(&db.scope, |connection| {
            without_sql_authorizer(connection, || {
                let live: u64 = connection
                    .query_row(
                        "SELECT page_count - freelist_count FROM pragma_page_count(), \
                         pragma_freelist_count()",
                        [],
                        |row| row.get(0),
                    )
                    .expect("live pages");
                let page_size: u64 = connection
                    .query_row("SELECT page_size FROM pragma_page_size()", [], |row| {
                        row.get(0)
                    })
                    .expect("page size");
                (live, page_size, d1_internal_pages(connection))
            })
        })
        .expect("db open");
        // The four storage control tables and their three implicit indexes
        // (the facets table is WITHOUT ROWID). A replicated cell -- a `cello
        // dev` node, which the gate drives -- adds the alarm wake record and
        // the replica's own two tables, for 11.
        assert_eq!(internal, 7, "the control tables and their indexes");
        assert!(d1_internal_object("_cf_KV"));
        assert!(d1_internal_object("sqlite_autoindex__cf_KV_1"));
        assert!(d1_internal_object("_litestream_seq"));
        assert!(!d1_internal_object("sqlite_schema"));
        assert!(!d1_internal_object("app_table"));

        let read = prepared(&db, "SELECT 1 AS one");
        assert_eq!(read.size_after, (live - internal) * page_size);
        assert_eq!(read.size_after, 4096);

        prepared(&db, "CREATE TABLE g (id INTEGER PRIMARY KEY, v TEXT)");
        assert_eq!(prepared(&db, "SELECT 1 AS one").size_after, 8192);

        db.exec(
            "INSERT INTO g (v) SELECT hex(randomblob(200)) FROM \
             (WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 300) \
              SELECT i FROM n)",
        );
        let grown = prepared(&db, "SELECT COUNT(*) AS n FROM g");
        // The file grew by the pages the rows needed; none of the growth is
        // Cello's.
        assert!(grown.size_after > 12288);
        assert_eq!(grown.size_after % page_size, 0, "a whole number of pages");
    }
}

#[cfg(test)]
mod d1_size_tests {
    //! The operator's quota reading. These pin what `size_after` cannot: the
    //! growth and shrink of the application's pages, and that every way of
    //! failing to measure is an error rather than zero.
    use super::d1_test_db::TestDb;
    use super::*;

    fn measured(db: &TestDb) -> u64 {
        match d1_run(
            &db.scope,
            &D1Request::Size {
                version: D1_SIZE_VERSION,
            },
        ) {
            Ok(D1Response::Size { version, bytes }) => {
                assert_eq!(version, D1_SIZE_VERSION);
                bytes
            }
            Ok(_) => panic!("d1 size answered the wrong shape"),
            Err(failure) => panic!("d1 size failed: {}", failure.message),
        }
    }

    /// The per-statement metadata's answer for the same database, so the
    /// operator reading is proven to reuse the definition rather than
    /// drift from it.
    fn metadata(db: &TestDb) -> u64 {
        match d1_run(
            &db.scope,
            &D1Request::Prepared {
                sql: "SELECT 1 AS one".to_string(),
                params: Vec::new(),
                first: false,
            },
        ) {
            Ok(D1Response::Prepared(result)) => result.meta.size_after,
            Ok(_) => panic!("a prepared statement answered the wrong shape"),
            Err(failure) => panic!("SELECT 1 failed: {}", failure.message),
        }
    }

    /// A measured empty database is its schema page, growth is counted, and
    /// deleting the rows back to the freelist shrinks the reading -- the
    /// same numbers `size_after` reports at each step.
    #[test]
    fn size_follows_growth_and_shrink() {
        let db = TestDb::open("size-growth");
        let empty = measured(&db);
        assert_eq!(empty, 4096, "an empty D1 is one schema page");
        assert_eq!(empty, metadata(&db));

        db.exec("CREATE TABLE g (id INTEGER PRIMARY KEY, v TEXT)");
        db.exec(
            "INSERT INTO g (v) SELECT hex(randomblob(200)) FROM \
             (WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 300) \
              SELECT i FROM n)",
        );
        let grown = measured(&db);
        assert!(grown > empty, "{grown} did not grow past {empty}");
        assert_eq!(grown, metadata(&db));

        db.exec("DELETE FROM g");
        let shrunk = measured(&db);
        assert!(shrunk < grown, "{shrunk} did not shrink below {grown}");
        assert!(shrunk >= empty, "{shrunk} fell below the schema page");
        assert_eq!(shrunk, metadata(&db));
    }

    /// A caller that names a version this engine does not speak gets a typed
    /// refusal, not a number measured under another definition.
    #[test]
    fn size_refuses_an_unknown_version() {
        let db = TestDb::open("size-version");
        let failure = match d1_run(
            &db.scope,
            &D1Request::Size {
                version: D1_SIZE_VERSION + 1,
            },
        ) {
            Err(failure) => failure,
            Ok(_) => panic!("an unknown d1-size version must not answer a size"),
        };
        assert!(
            failure.message.contains("unsupported d1-size version"),
            "{}",
            failure.message
        );
    }

    /// A closed or never-opened scope is an error: the operator reading may
    /// not turn "no database" into an empty one.
    #[test]
    fn size_is_an_error_when_the_database_is_unavailable() {
        let db = TestDb::open("size-closed");
        close(&db.scope);
        match d1_run(
            &db.scope,
            &D1Request::Size {
                version: D1_SIZE_VERSION,
            },
        ) {
            Err(failure) => assert!(failure.message.contains("no db"), "{}", failure.message),
            Ok(_) => panic!("a closed database must not answer a size"),
        }
    }

    /// A zero-byte or uninitialized SQLite header reports no live pages.
    /// That is an unreadable database, not an empty one: the checked read
    /// must refuse rather than answer zero, which a consumer could take as
    /// "proven empty" and use to clear a cap.
    #[test]
    fn size_refuses_a_database_with_no_live_pages() {
        let connection = Connection::open_in_memory().expect("in-memory sqlite");
        assert_eq!(
            connection
                .query_row("SELECT page_count FROM pragma_page_count()", [], |row| {
                    row.get::<_, u64>(0)
                })
                .expect("page count"),
            0,
            "a fresh in-memory database has no pages"
        );
        let failure = d1_database_size_checked(&connection)
            .expect_err("a zero-page database must not measure as zero");
        assert!(
            failure.contains("no live pages"),
            "the refusal must name the cause: {failure}"
        );
    }

    /// The multiplication may only use a page size SQLite can actually
    /// have: a power of two from 512 through 65536. A corrupt header that
    /// reports anything else must be refused, not multiplied.
    #[test]
    fn size_refuses_an_implausible_page_size() {
        for plausible in [512, 1024, 4096, 8192, 65536] {
            assert!(d1_plausible_page_size(plausible), "{plausible}");
        }
        for implausible in [0, 1, 256, 1000, 12_288, 131_072, u64::MAX] {
            assert!(!d1_plausible_page_size(implausible), "{implausible}");
        }
    }
}

#[cfg(test)]
mod d1_batch_tests {
    use super::d1_test_db::TestDb;
    use super::*;

    /// The semantics `cello d1 execute --batch` relies on: the engine runs
    /// every statement inside one transaction and answers one result per
    /// statement. These pin that contract where the CLI reaches it.
    fn prepared(sql: &str, params: Vec<serde_json::Value>) -> D1PreparedRequest {
        D1PreparedRequest {
            sql: sql.to_string(),
            params,
        }
    }

    fn count(db: &TestDb, table: &str) -> i64 {
        match d1_run(
            &db.scope,
            &D1Request::Exec {
                sql: format!("SELECT COUNT(*) AS n FROM {table}"),
                rows: true,
            },
        ) {
            Ok(D1Response::Exec { results, .. }) => results[0].rows[0][0].as_i64().expect("count"),
            Ok(_) => panic!("count answered the wrong shape"),
            Err(failure) => panic!("count failed: {}", failure.message),
        }
    }

    /// Upstream #291: a full disk poisons the actor. A transactional write
    /// past the page cap fails with SQLITE_FULL; the failure is recorded,
    /// and every later operation — even a read — fails until the database
    /// reopens. The reopen (what the swap restart does) clears the mark.
    #[test]
    fn full_disk_poisons_until_reopen() {
        let db = TestDb::open("full-disk");
        db.exec("CREATE TABLE t(v TEXT); INSERT INTO t VALUES (zeroblob(4000));");
        let pages: u32 = with(&db.scope, |connection| {
            without_sql_authorizer(connection, || {
                connection
                    .query_row("PRAGMA page_count", [], |row| row.get(0))
                    .expect("page count")
            })
        })
        .expect("db open");
        with(&db.scope, |connection| {
            without_sql_authorizer(connection, || {
                connection
                    .pragma_update(None, "max_page_count", pages)
                    .expect("cap the database")
            })
        });
        // A transactional write past the cap fails with SQLITE_FULL.
        let big = "x".repeat(100_000);
        let failed = d1_run(
            &db.scope,
            &D1Request::Batch {
                statements: vec![prepared(
                    "INSERT INTO t VALUES (?)",
                    vec![serde_json::Value::String(big)],
                )],
            },
        );
        assert!(failed.is_err(), "the capped write must fail");
        assert!(
            super::sql_broken(&db.scope),
            "the destroyed transaction marks the scope broken"
        );
        // Reads fail too while the mark stands, even though the database
        // itself is intact.
        assert!(
            d1_run(
                &db.scope,
                &D1Request::Exec {
                    sql: "SELECT COUNT(*) AS n FROM t".to_string(),
                    rows: true,
                },
            )
            .is_err(),
            "reads fail while the mark stands"
        );
        // Reopening — what the swap restart does — clears the mark.
        let path = db.path();
        super::open_with_compat(&db.scope, path.to_str().expect("utf-8 path"), false)
            .expect("reopen");
        assert!(
            !super::sql_broken(&db.scope),
            "a reopened scope is healthy again"
        );
        assert_eq!(count(&db, "t"), 1, "the rolled-back write left one row");
        // Raising the cap lets writes through again.
        with(&db.scope, |connection| {
            without_sql_authorizer(connection, || {
                connection
                    .pragma_update(None, "max_page_count", 1_000_000)
                    .expect("lift the cap")
            })
        });
        db.exec("INSERT INTO t VALUES ('y');");
        assert!(
            !super::sql_broken(&db.scope),
            "a healthy write marks nothing"
        );
        assert_eq!(count(&db, "t"), 2);
    }

    #[test]
    fn batch_returns_one_result_per_statement() {
        let db = TestDb::open("batch-results");
        db.exec(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT NOT NULL); \
             INSERT INTO t VALUES (1, 'a'), (2, 'b');",
        );
        match d1_run(
            &db.scope,
            &D1Request::Batch {
                statements: vec![
                    prepared("SELECT * FROM t WHERE id = ?", vec![serde_json::json!(2)]),
                    prepared("SELECT COUNT(*) AS n FROM t", vec![]),
                    prepared(
                        "INSERT INTO t (name) VALUES (?)",
                        vec![serde_json::json!("c")],
                    ),
                ],
            },
        ) {
            Ok(D1Response::Batch(results)) => {
                assert_eq!(results.len(), 3);
                assert_eq!(results[0].columns, ["id", "name"].map(str::to_string));
                assert_eq!(
                    results[0].rows,
                    vec![vec![serde_json::json!(2), serde_json::json!("b")]]
                );
                assert_eq!(results[1].rows, vec![vec![serde_json::json!(2)]]);
                assert_eq!(results[2].meta.changes, 1);
                assert!(results[2].meta.changed_db);
            }
            Ok(_) => panic!("batch answered the wrong shape"),
            Err(failure) => panic!("batch failed: {}", failure.message),
        }
        // The batch committed: the insert persisted.
        assert_eq!(count(&db, "t"), 3);
    }

    #[test]
    fn batch_rolls_back_on_error() {
        let db = TestDb::open("batch-rollback");
        db.exec(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT UNIQUE NOT NULL); \
             INSERT INTO t VALUES (1, 'a');",
        );
        match d1_run(
            &db.scope,
            &D1Request::Batch {
                statements: vec![
                    prepared(
                        "INSERT INTO t VALUES (?, ?)",
                        vec![serde_json::json!(2), serde_json::json!("b")],
                    ),
                    prepared(
                        "INSERT INTO t VALUES (?, ?)",
                        vec![serde_json::json!(3), serde_json::json!("a")],
                    ),
                ],
            },
        ) {
            Err(_) => {}
            Ok(_) => panic!("a batch with a failing statement succeeded"),
        }
        // Nothing persisted: the first insert rolled back with the second.
        assert_eq!(count(&db, "t"), 1);
        // And the failed batch left no open transaction: a later write works.
        db.exec("INSERT INTO t VALUES (2, 'b')");
        assert_eq!(count(&db, "t"), 2);
    }

    #[test]
    fn batch_accepts_no_statements() {
        let db = TestDb::open("batch-empty");
        db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY);");
        match d1_run(&db.scope, &D1Request::Batch { statements: vec![] }) {
            Ok(D1Response::Batch(results)) => assert!(results.is_empty()),
            Ok(_) => panic!("batch answered the wrong shape"),
            Err(failure) => panic!("empty batch failed: {}", failure.message),
        }
    }

    #[test]
    fn batch_refuses_an_open_transaction() {
        let db = TestDb::open("batch-open-txn");
        db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY);");
        with(&db.scope, |connection| {
            without_sql_authorizer(connection, || {
                connection.execute_batch("BEGIN IMMEDIATE").expect("begin");
            })
        });
        let error = match d1_run(
            &db.scope,
            &D1Request::Batch {
                statements: vec![prepared("SELECT * FROM t", vec![])],
            },
        ) {
            Ok(_) => panic!("batch ran inside an open transaction"),
            Err(failure) => failure.message,
        };
        assert!(
            error.contains("open transaction"),
            "unexpected error: {error}"
        );
        with(&db.scope, |connection| {
            without_sql_authorizer(connection, || {
                connection.execute_batch("ROLLBACK").expect("rollback");
            })
        });
    }
}

#[cfg(test)]
mod legacy_import_tests {
    use super::*;

    fn temp_db(name: &str) -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join(name);
        (dir, path)
    }

    /// A 0.5.1-shaped facet image: user tables (one with an explicit
    /// non-sequential rowid, one AUTOINCREMENT), an index, a legacy-named
    /// control table, and the replica control table the replay must skip.
    fn legacy_image_bytes() -> Vec<u8> {
        let (_dir, path) = temp_db("image.sqlite3");
        let connection = Connection::open(&path).expect("open image");
        connection
            .execute_batch(
                "CREATE TABLE items(id INTEGER PRIMARY KEY, v TEXT NOT NULL);
                 INSERT INTO items(id, v) VALUES (5, 'a1'), (9, 'a2');
                 CREATE TABLE log(n TEXT NOT NULL);
                 INSERT INTO log(n) VALUES ('x');
                 CREATE INDEX items_v ON items(v);
                 CREATE TABLE seq_test(id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT);
                 INSERT INTO seq_test(v) VALUES ('s');
                 CREATE TABLE kv(k TEXT PRIMARY KEY, v TEXT);
                 INSERT INTO kv(k, v) VALUES ('k', 'v');
                 CREATE TABLE _litestream_seq(id INTEGER PRIMARY KEY, seq INTEGER);
                 INSERT INTO _litestream_seq(id, seq) VALUES (1, 42);",
            )
            .expect("seed image");
        drop(connection);
        std::fs::read(&path).expect("read image")
    }

    fn table_rows(connection: &Connection, table: &str) -> Vec<(i64, String)> {
        let mut statement = connection
            .prepare(&format!("SELECT * FROM {table} ORDER BY 1"))
            .expect("select");
        statement
            .query_map([], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
            })
            .expect("query")
            .collect::<rusqlite::Result<Vec<_>>>()
            .expect("collect")
    }

    #[test]
    fn status_tracks_marker_then_content() {
        let (_dir, path) = temp_db("facet.sqlite3");
        let connection = Connection::open(&path).expect("open");
        assert_eq!(
            legacy_import_status(&connection).expect("status"),
            LegacyImportStatus::Pristine,
            "a fresh file is pristine"
        );
        // The exact 0.6.0-0.6.2 shape: control tables plus empty application
        // tables push page_count past zero, but there is no user data.
        connection
            .execute_batch(
                "CREATE TABLE _litestream_seq(id INTEGER PRIMARY KEY);
                 CREATE TABLE _litestream_lock(id INTEGER PRIMARY KEY);
                 CREATE TABLE _cf_KV(scope TEXT, k TEXT, v TEXT);
                 CREATE TABLE items(id INTEGER PRIMARY KEY, v TEXT);",
            )
            .expect("broken shape");
        let pages: u64 = connection
            .query_row("PRAGMA page_count", [], |row| row.get(0))
            .expect("pages");
        assert!(pages > 0, "the broken shape is not an empty file");
        assert_eq!(
            legacy_import_status(&connection).expect("status"),
            LegacyImportStatus::Pristine,
            "page_count must not gate the import (upstream #292)"
        );
        connection
            .execute("INSERT INTO items(id, v) VALUES (1, 'w')", [])
            .expect("write");
        assert_eq!(
            legacy_import_status(&connection).expect("status"),
            LegacyImportStatus::Live,
            "a user row always wins over the legacy image"
        );
        connection
            .execute_batch("PRAGMA user_version = 1")
            .expect("stamp");
        assert_eq!(
            legacy_import_status(&connection).expect("status"),
            LegacyImportStatus::Decided
        );
    }

    #[test]
    fn status_ignores_names_and_sequences_but_counts_writes() {
        let (_dir, path) = temp_db("facet.sqlite3");
        let connection = Connection::open(&path).expect("open");
        // An actor name alone is not user data: it re-derives on next open.
        connection
            .execute_batch(
                "CREATE TABLE _cf_METADATA(scope TEXT PRIMARY KEY, actor_name TEXT);
                 INSERT INTO _cf_METADATA(scope, actor_name) VALUES ('s', 'n');",
            )
            .expect("actor name");
        assert_eq!(
            legacy_import_status(&connection).expect("status"),
            LegacyImportStatus::Pristine
        );
        // Control-table application writes are.
        connection
            .execute_batch(
                "CREATE TABLE _cf_KV(scope TEXT, k TEXT, v TEXT);
                 INSERT INTO _cf_KV(scope, k, v) VALUES ('s', 'k', 'v');",
            )
            .expect("kv write");
        assert_eq!(
            legacy_import_status(&connection).expect("status"),
            LegacyImportStatus::Live
        );
        connection.execute("DELETE FROM _cf_KV", []).expect("wipe");
        // A full wipe leaves no trace here, so the file reads pristine; the
        // upgrade corner this leaves is documented on `open_embedded`.
        assert_eq!(
            legacy_import_status(&connection).expect("status"),
            LegacyImportStatus::Pristine
        );
    }

    #[test]
    fn replay_restores_rows_schema_and_index() {
        let (_dir, path) = temp_db("facet.sqlite3");
        let connection = Connection::open(&path).expect("open");
        // The broken shape: the replica's control tables plus an empty
        // application table, with a pre-existing row the import must keep.
        connection
            .execute_batch(
                "CREATE TABLE _litestream_seq(id INTEGER PRIMARY KEY, seq INTEGER);
                 INSERT INTO _litestream_seq(id, seq) VALUES (1, 7);
                 CREATE TABLE items(id INTEGER PRIMARY KEY, v TEXT NOT NULL);",
            )
            .expect("broken shape");
        let image = legacy_image_bytes();
        let tables = replay_legacy_facet_image(&connection, &image).expect("replay");
        assert_eq!(tables, 4, "items, log, seq_test, kv");
        assert_eq!(
            table_rows(&connection, "items"),
            vec![(5, "a1".to_string()), (9, "a2".to_string())],
            "rowids survive the replay"
        );
        assert_eq!(
            connection
                .query_row("SELECT n FROM log", [], |row| row.get::<_, String>(0))
                .expect("log row"),
            "x"
        );
        assert_eq!(
            connection
                .query_row("SELECT COUNT(*) FROM kv", [], |row| row.get::<_, i64>(0))
                .expect("kv count"),
            1
        );
        let index: Option<String> = connection
            .query_row(
                "SELECT sql FROM sqlite_master WHERE type = 'index' AND name = 'items_v'",
                [],
                |row| row.get(0),
            )
            .expect("index");
        assert!(index.is_some(), "the image's index is recreated");
        let seq: i64 = connection
            .query_row(
                "SELECT seq FROM sqlite_sequence WHERE name = 'seq_test'",
                [],
                |row| row.get(0),
            )
            .expect("sequence");
        assert_eq!(seq, 1, "AUTOINCREMENT counters continue the image");
        let own_seq: i64 = connection
            .query_row("SELECT seq FROM _litestream_seq WHERE id = 1", [], |row| {
                row.get(0)
            })
            .expect("own control row");
        assert_eq!(own_seq, 7, "the replica's own control table is untouched");
    }

    #[test]
    fn replay_refuses_a_reshaped_table() {
        let (_dir, path) = temp_db("facet.sqlite3");
        let connection = Connection::open(&path).expect("open");
        connection
            .execute_batch("CREATE TABLE items(id INTEGER PRIMARY KEY, v TEXT, extra TEXT);")
            .expect("reshaped");
        let image = legacy_image_bytes();
        let error = replay_legacy_facet_image(&connection, &image).expect_err("must refuse");
        assert!(
            error.to_string().contains("changed shape"),
            "unexpected error: {error:#}"
        );
        assert_eq!(
            legacy_import_status(&connection).expect("status"),
            LegacyImportStatus::Pristine,
            "a failed replay leaves the file untouched for the next open"
        );
    }

    #[test]
    fn read_legacy_image_roundtrips() {
        let (_dir, path) = temp_db("root.sqlite3");
        let root = Connection::open(&path).expect("open root");
        root.execute_batch(
            "CREATE TABLE _cf_FACETS(scope TEXT NOT NULL, path TEXT NOT NULL, image BLOB NOT NULL,
              PRIMARY KEY(scope, path)) WITHOUT ROWID;",
        )
        .expect("table");
        let image = legacy_image_bytes();
        root.execute(
            "INSERT INTO _cf_FACETS(scope, path, image) VALUES (?1, ?2, ?3)",
            rusqlite::params!["Root:x", "[\"child\"]", image],
        )
        .expect("insert");
        drop(root);
        let found = read_legacy_facet_image(
            path.to_str().expect("utf-8"),
            "Root:x",
            &["child".to_string()],
        )
        .expect("read");
        assert_eq!(found, Some(image), "the image round-trips byte for byte");
        let missing = read_legacy_facet_image(
            path.to_str().expect("utf-8"),
            "Root:x",
            &["other".to_string()],
        )
        .expect("read");
        assert_eq!(missing, None);
        let absent = read_legacy_facet_image(
            "/nonexistent/root.sqlite3",
            "Root:x",
            &["child".to_string()],
        );
        assert!(absent.is_err(), "a missing root is loud, never empty");
    }
    /// Two barrier-synced first-opens of one facet file from two isolates
    /// (#302): the per-isolate `facet_opening` check passes on both, so both
    /// enter the pristine path together. The per-file lock serializes them:
    /// both first attempts succeed, exactly one imports, and a third open
    /// finds the import decided.
    #[test]
    fn concurrent_first_open_serializes() {
        let (_root_dir, root_path) = temp_db("root.sqlite3");
        let (_img_dir, img_path) = temp_db("img.sqlite3");
        {
            let image = Connection::open(&img_path).expect("open image");
            image
                .execute_batch(
                    "CREATE TABLE items(id INTEGER PRIMARY KEY, v TEXT NOT NULL);
                     INSERT INTO items(id, v) VALUES (5, 'a1'), (9, 'a2');
                     CREATE TABLE log(n TEXT NOT NULL);
                     INSERT INTO log(n) VALUES ('a1'), ('a2');",
                )
                .expect("seed image");
        }
        let image_bytes = std::fs::read(&img_path).expect("read image");
        {
            let root = Connection::open(&root_path).expect("open root");
            root.execute_batch(
                "CREATE TABLE _cf_FACETS(scope TEXT NOT NULL, path TEXT NOT NULL,
                  image BLOB NOT NULL, PRIMARY KEY(scope, path)) WITHOUT ROWID;",
            )
            .expect("table");
            root.execute(
                "INSERT INTO _cf_FACETS(scope, path, image) VALUES (?1, ?2, ?3)",
                rusqlite::params!["Root:test", "[\"child\"]", image_bytes],
            )
            .expect("insert");
        }
        let (_facet_dir, facet_path) = temp_db("facet.sqlite3");
        // The replica holds the file the way activation leaves it.
        let _replica = cello_ltx::Db::open(&facet_path).expect("replica open");
        let barrier = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            let handles: Vec<_> = ["Child:a", "Child:b"]
                .into_iter()
                .map(|cell| {
                    scope.spawn(|| {
                        let cells = Cells::default();
                        let _installed = cells.install();
                        let parent = StorageIdentity {
                            root_path: root_path.to_str().expect("utf-8").to_string(),
                            root_scope: "Root:test".to_string(),
                            facet_path: vec![],
                            epoch: 1,
                            activation: 1,
                            root_position: 0,
                            root_observed: None,
                        };
                        barrier.wait();
                        open_embedded(
                            cell,
                            &parent,
                            "child",
                            &facet_path,
                            crate::engine_api::Compat::default(),
                        )
                        .map_err(|error| format!("{error:#}"))
                    })
                })
                .collect();
            for handle in handles {
                handle
                    .join()
                    .expect("join")
                    .expect("both first opens succeed");
            }
        });
        // Exactly one thread imported: the keyless log holds one copy.
        let connection = Connection::open(&facet_path).expect("reopen");
        assert_eq!(
            table_rows(&connection, "items"),
            vec![(5, "a1".to_string()), (9, "a2".to_string())]
        );
        let logs: i64 = connection
            .query_row("SELECT COUNT(*) FROM log", [], |row| row.get(0))
            .expect("log count");
        assert_eq!(logs, 2, "one import, not two");
        // A third open finds the import decided.
        let cells = Cells::default();
        let _installed = cells.install();
        let parent = StorageIdentity {
            root_path: root_path.to_str().expect("utf-8").to_string(),
            root_scope: "Root:test".to_string(),
            facet_path: vec![],
            epoch: 1,
            activation: 1,
            root_position: 0,
            root_observed: None,
        };
        open_embedded(
            "Child:c",
            &parent,
            "child",
            &facet_path,
            crate::engine_api::Compat::default(),
        )
        .expect("decided reopen succeeds");
    }
    /// Sequential opens of distinct facet files must not accumulate map
    /// entries: without eviction the map holds one entry per path for the
    /// process lifetime, growing with every cell x epoch x facet name.
    #[test]
    fn distinct_first_opens_leave_no_locks() {
        let (_root_dir, root_path) = temp_db("root.sqlite3");
        {
            let root = Connection::open(&root_path).expect("open root");
            root.execute_batch(
                "CREATE TABLE _cf_FACETS(scope TEXT NOT NULL, path TEXT NOT NULL,
                  image BLOB NOT NULL, PRIMARY KEY(scope, path)) WITHOUT ROWID;",
            )
            .expect("table");
        }
        let facet_dir = tempfile::tempdir().expect("facet dir");
        let cells = Cells::default();
        let _installed = cells.install();
        let parent = StorageIdentity {
            root_path: root_path.to_str().expect("utf-8").to_string(),
            root_scope: "Root:test".to_string(),
            facet_path: vec![],
            epoch: 1,
            activation: 1,
            root_position: 0,
            root_observed: None,
        };
        const OPENS: usize = 8;
        let mut paths = Vec::with_capacity(OPENS);
        for index in 0..OPENS {
            let facet_path = facet_dir.path().join(format!("facet-{index}.sqlite3"));
            open_embedded(
                &format!("Seq:{index}"),
                &parent,
                "child",
                &facet_path,
                crate::engine_api::Compat::default(),
            )
            .expect("open succeeds");
            paths.push(facet_path);
        }
        // Per-path absence, not global emptiness: sibling tests may hold
        // their own entries on another thread while this asserts.
        let opens = FACET_FILE_OPENS
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for path in &paths {
            assert!(
                !opens.contains_key(path),
                "released lock for {path:?} must leave the map"
            );
        }
    }
    /// Concurrent first-opens of one facet file leave no entry behind: an
    /// opener that finishes while a peer still holds the lock must skip the
    /// removal, and the last opener drops it.
    #[test]
    fn concurrent_first_opens_leave_no_lock() {
        let (_root_dir, root_path) = temp_db("root.sqlite3");
        let (_img_dir, img_path) = temp_db("img.sqlite3");
        {
            let image = Connection::open(&img_path).expect("open image");
            image
                .execute_batch(
                    "CREATE TABLE items(id INTEGER PRIMARY KEY, v TEXT NOT NULL);
                     INSERT INTO items(id, v) VALUES (5, 'a1'), (9, 'a2');
                     CREATE TABLE log(n TEXT NOT NULL);
                     INSERT INTO log(n) VALUES ('a1'), ('a2');",
                )
                .expect("seed image");
        }
        let image_bytes = std::fs::read(&img_path).expect("read image");
        {
            let root = Connection::open(&root_path).expect("open root");
            root.execute_batch(
                "CREATE TABLE _cf_FACETS(scope TEXT NOT NULL, path TEXT NOT NULL,
                  image BLOB NOT NULL, PRIMARY KEY(scope, path)) WITHOUT ROWID;",
            )
            .expect("table");
            root.execute(
                "INSERT INTO _cf_FACETS(scope, path, image) VALUES (?1, ?2, ?3)",
                rusqlite::params!["Root:test", "[\"child\"]", image_bytes],
            )
            .expect("insert");
        }
        let (_facet_dir, facet_path) = temp_db("facet.sqlite3");
        // The replica holds the file the way activation leaves it.
        let _replica = cello_ltx::Db::open(&facet_path).expect("replica open");
        let barrier = std::sync::Barrier::new(3);
        std::thread::scope(|scope| {
            let handles: Vec<_> = ["Child:d", "Child:e", "Child:f"]
                .into_iter()
                .map(|cell| {
                    scope.spawn(|| {
                        let cells = Cells::default();
                        let _installed = cells.install();
                        let parent = StorageIdentity {
                            root_path: root_path.to_str().expect("utf-8").to_string(),
                            root_scope: "Root:test".to_string(),
                            facet_path: vec![],
                            epoch: 1,
                            activation: 1,
                            root_position: 0,
                            root_observed: None,
                        };
                        barrier.wait();
                        open_embedded(
                            cell,
                            &parent,
                            "child",
                            &facet_path,
                            crate::engine_api::Compat::default(),
                        )
                        .map_err(|error| format!("{error:#}"))
                    })
                })
                .collect();
            for handle in handles {
                handle
                    .join()
                    .expect("join")
                    .expect("all first opens succeed");
            }
        });
        let opens = FACET_FILE_OPENS
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        assert!(
            !opens.contains_key(&facet_path),
            "the last opener must drop the file's lock"
        );
    }
}

#[cfg(test)]
mod statement_timeout_tests {
    use super::d1_test_db::TestDb;
    use super::*;
    use std::sync::Mutex;

    /// The knob lives in the process environment, so the tests that flip it
    /// must not overlap: one test's restore would disarm another's run and
    /// both would misread the result.
    static ENV_SERIAL: Mutex<()> = Mutex::new(());

    /// A CTE far too slow for any machine to finish inside the test's
    /// knob: the abort must come from the deadline, not the data.
    const SLOW_CTE: &str = "WITH RECURSIVE c(x) AS \
        (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 100000000) \
        SELECT count(*) FROM c";

    fn with_statement_timeout_ms(ms: &str) -> Option<std::ffi::OsString> {
        let previous = std::env::var_os("CELLO_SQL_STATEMENT_MS");
        std::env::set_var("CELLO_SQL_STATEMENT_MS", ms);
        previous
    }

    fn restore_statement_timeout(previous: Option<std::ffi::OsString>) {
        match previous {
            Some(value) => std::env::set_var("CELLO_SQL_STATEMENT_MS", value),
            None => std::env::remove_var("CELLO_SQL_STATEMENT_MS"),
        }
    }

    /// A statement past `CELLO_SQL_STATEMENT_MS` fails with a catchable
    /// timeout naming the knob, its effects roll back, and the cell keeps
    /// serving afterwards (denoland/celld#274).
    #[test]
    fn long_statement_fails_catchable_and_rolls_back() {
        let _env = ENV_SERIAL.lock().expect("env lock");
        let db = TestDb::open("stmt-timeout");
        db.exec("CREATE TABLE t(x INTEGER PRIMARY KEY)");
        // Unset knob: the slow statement is unbounded, so only prove a fast
        // one passes without the machinery armed.
        sql_exec(&db.scope, "INSERT INTO t VALUES (1)", &[]).expect("fast insert");
        let previous = with_statement_timeout_ms("200");
        // A fast statement still passes with the knob set: no false positive.
        sql_exec(&db.scope, "INSERT INTO t VALUES (2)", &[]).expect("fast insert under the knob");
        let error =
            sql_exec(&db.scope, SLOW_CTE, &[]).expect_err("the CTE must not finish inside 200ms");
        assert!(
            error.contains("CELLO_SQL_STATEMENT_MS"),
            "the timeout must be catchable and name the knob, got: {error}"
        );
        // The timed-out statement's effects rolled back and the cell is
        // still usable: the two fast inserts stand, nothing else does.
        let count = sql_exec(&db.scope, "SELECT count(*) FROM t", &[]).expect("cell usable");
        restore_statement_timeout(previous);
        assert_eq!(
            count.1,
            vec![vec![serde_json::json!(2)]],
            "only the fast inserts stand"
        );
    }

    /// A scan that streams rows across many cursor steps is bounded end to
    /// end by the deadline the cursor inherited at creation.
    #[test]
    fn streaming_cursor_is_bounded_end_to_end() {
        let _env = ENV_SERIAL.lock().expect("env lock");
        let db = TestDb::open("stmt-timeout-cursor");
        let previous = with_statement_timeout_ms("200");
        // No aggregation: the first row arrives immediately and the scan
        // then streams slower than the budget, so the deadline — not the
        // start call — is what stops it.
        let stream = "WITH RECURSIVE c(x) AS \
            (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 100000000) \
            SELECT x FROM c";
        let (cursor, _columns, _row, _written, _reused) =
            sql_cursor_start(&db.scope, stream, &[]).expect("the first row is fast");
        // Exhaust the 200ms budget, then step: the cursor must refuse rather
        // than stream forever. (If the start call itself outran the budget
        // on a loaded machine, it already reported the same timeout.)
        std::thread::sleep(std::time::Duration::from_millis(300));
        let mut timed_out = false;
        for _ in 0..100_000 {
            match sql_cursor_next(cursor) {
                Ok((Some(_), _)) => continue,
                Ok((None, _)) => break,
                Err(error) => {
                    assert!(
                        error.contains("CELLO_SQL_STATEMENT_MS"),
                        "cursor timeout must name the knob, got: {error}"
                    );
                    timed_out = true;
                    break;
                }
            }
        }
        sql_cursor_close(cursor);
        restore_statement_timeout(previous);
        assert!(timed_out, "the streaming scan must hit the cursor deadline");
    }

    /// The cursor carries the call's single deadline, not a second fresh
    /// budget (denoland/celld#274 follow-up). A live injected instant arms the
    /// scan — the prefix returns its first row and the cursor inherits that
    /// instant — while an already-spent instant rejects before stepping, so a
    /// slow prefix cannot run unarmed past its bound.
    #[test]
    fn streaming_cursor_shares_the_calls_single_deadline() {
        let _env = ENV_SERIAL.lock().expect("env lock");
        let db = TestDb::open("stmt-timeout-shared-deadline");
        db.exec("CREATE TABLE t(x INTEGER PRIMARY KEY)");
        db.exec("INSERT INTO t VALUES (1)");
        let previous = with_statement_timeout_ms("60000");
        // A live deadline arms the scan: the fast prefix returns its first
        // row and the cursor carries the call's instant, not a fresh budget.
        let live = Some(std::time::Instant::now() + std::time::Duration::from_secs(60));
        let (cursor, _columns, row, _written, _reused) = sql_cursor_start_values_with_deadline(
            &db.scope,
            "SELECT x FROM t",
            &[],
            live,
            Some(60_000),
        )
        .expect("a live budget still arms the scan");
        assert!(row.is_some(), "the prefix row must survive a live budget");
        let stored =
            sql_cursors(|cursors| cursors.borrow().get(&cursor).map(|cursor| cursor.deadline));
        assert_eq!(
            stored,
            Some(live),
            "the cursor must inherit the call's deadline, not a fresh full budget"
        );
        sql_cursor_close(cursor);
        // A spent budget rejects at the start, naming the armed budget, and
        // clears the stale flag so the next unarmed error reports itself.
        let spent = Some(std::time::Instant::now() - std::time::Duration::from_secs(1));
        let error = sql_cursor_start_values_with_deadline(
            &db.scope,
            "SELECT x FROM t",
            &[],
            spent,
            Some(60_000),
        )
        .expect_err("a spent budget rejects without stepping");
        assert!(
            error.contains("CELLO_SQL_STATEMENT_MS (60000ms)"),
            "the rejection must name the armed budget, got: {error}"
        );
        // The spent start checked a cached statement out; rejecting must not
        // leak it or wedge its slot busy. The slot is discarded, so probing
        // it misses, and the next query prepares fresh.
        match take_cached_sql_statement(&db.scope, "SELECT x FROM t") {
            SqlStatementCacheLookup::Busy => {
                panic!("the spent start left its cached statement checked out");
            }
            SqlStatementCacheLookup::Miss => {}
            SqlStatementCacheLookup::Hit {
                statement, query, ..
            } => {
                let query: &str = &query;
                discard_in_use_sql_statement(&db.scope, Some(query), statement);
                panic!("the spent start left a cached statement behind");
            }
        }
        let live = Some(std::time::Instant::now() + std::time::Duration::from_secs(60));
        let (cursor, _columns, row, _written, _reused) = sql_cursor_start_values_with_deadline(
            &db.scope,
            "SELECT x FROM t",
            &[],
            live,
            Some(60_000),
        )
        .expect("the next query prepares fresh after the discard");
        assert!(row.is_some(), "the fresh query still returns its row");
        sql_cursor_close(cursor);
        restore_statement_timeout(previous);
        let error = sql_exec(&db.scope, "SELECT * FROM no_such_table", &[])
            .expect_err("a missing table must fail");
        assert!(
            !error.contains("CELLO_SQL_STATEMENT_MS"),
            "an unarmed error must not be rewritten as a timeout, got: {error}"
        );
    }

    /// The rejection names the armed budget, not the live knob. A start
    /// whose budget is already spent fails before stepping, and the error
    /// must still report the budget it was bounded by even after the knob
    /// changed or vanished — the call never re-reads it.
    #[test]
    fn cursor_timeout_names_the_armed_budget_not_the_live_knob() {
        let _env = ENV_SERIAL.lock().expect("env lock");
        let db = TestDb::open("stmt-timeout-armed-ms");
        db.exec("CREATE TABLE t(x INTEGER PRIMARY KEY)");
        db.exec("INSERT INTO t VALUES (1)");
        let previous = with_statement_timeout_ms("60000");
        let spent = Some(std::time::Instant::now() - std::time::Duration::from_secs(1));
        // The knob changes before the start: the rejection must still name
        // the 60000ms budget the call was armed with.
        std::env::set_var("CELLO_SQL_STATEMENT_MS", "200");
        let error = sql_cursor_start_values_with_deadline(
            &db.scope,
            "SELECT x FROM t",
            &[],
            spent,
            Some(60_000),
        )
        .expect_err("a spent budget rejects without stepping");
        assert!(
            error.contains("CELLO_SQL_STATEMENT_MS (60000ms)"),
            "the rejection must name the armed 60000ms, got: {error}"
        );
        // The knob goes away entirely: same expectation, no fresh read.
        std::env::remove_var("CELLO_SQL_STATEMENT_MS");
        let error = sql_cursor_start_values_with_deadline(
            &db.scope,
            "SELECT x FROM t",
            &[],
            spent,
            Some(60_000),
        )
        .expect_err("a spent budget rejects without stepping");
        assert!(
            error.contains("CELLO_SQL_STATEMENT_MS (60000ms)"),
            "the rejection must name the armed 60000ms, got: {error}"
        );
        restore_statement_timeout(previous);
    }

    /// A timeout flag left set by an armed run must not rewrite a later
    /// unarmed error: with the knob unset, a failing statement reports its
    /// own error, not `CELLO_SQL_STATEMENT_MS` (denoland/celld#274).
    #[test]
    fn unarmed_error_after_timeout_is_not_retimed() {
        let _env = ENV_SERIAL.lock().expect("env lock");
        let db = TestDb::open("stmt-timeout-stale-flag");
        let previous = with_statement_timeout_ms("200");
        let error =
            sql_exec(&db.scope, SLOW_CTE, &[]).expect_err("the CTE must not finish inside 200ms");
        assert!(
            error.contains("CELLO_SQL_STATEMENT_MS"),
            "the armed run must time out, got: {error}"
        );
        // The knob goes away mid-process (as the suite itself does): the
        // armed flag stays set, and the next failing statement must still
        // report itself.
        restore_statement_timeout(previous);
        let error = sql_exec(&db.scope, "SELECT * FROM no_such_table", &[])
            .expect_err("a missing table must fail");
        assert!(
            !error.contains("CELLO_SQL_STATEMENT_MS"),
            "an unarmed error must not be rewritten as a timeout, got: {error}"
        );
        assert!(
            error.contains("no_such_table"),
            "the real error must survive, got: {error}"
        );
    }

    /// Expire a live cursor's stored deadline without stepping again: the
    /// only deterministic way to age a deadline past its budget.
    fn expire_cursor_for_test(cursor: u64) {
        sql_cursors(|cursors| {
            cursors
                .borrow_mut()
                .get_mut(&cursor)
                .expect("a live cursor")
                .deadline = Some(std::time::Instant::now() - std::time::Duration::from_secs(1));
        });
    }

    /// A write cursor that expires after its first row must not claim a
    /// rollback: its write ran during that first step and expiring only
    /// drops the cursor, so the write stands. A caller that trusted the old
    /// message would retry and duplicate the row.
    #[test]
    fn expired_write_cursor_reports_its_standing_write() {
        let _env = ENV_SERIAL.lock().expect("env lock");
        let db = TestDb::open("stmt-timeout-write-cursor-expiry");
        db.exec("CREATE TABLE t(x INTEGER PRIMARY KEY)");
        let previous = with_statement_timeout_ms("60000");
        let (cursor, _columns, row, _written, _reused) =
            sql_cursor_start(&db.scope, "INSERT INTO t VALUES (1) RETURNING x", &[])
                .expect("the first row is fast");
        assert!(row.is_some(), "the write's first row must arrive");
        expire_cursor_for_test(cursor);
        let error = sql_cursor_next(cursor).expect_err("the expired budget fails fast");
        assert!(
            error.contains("CELLO_SQL_STATEMENT_MS"),
            "the expiry must name the knob, got: {error}"
        );
        assert!(
            !error.contains("its effects rolled back"),
            "an expired write must not claim a rollback, got: {error}"
        );
        let count = sql_exec(&db.scope, "SELECT count(*) FROM t", &[]).expect("cell usable");
        assert_eq!(
            count.1,
            vec![vec![serde_json::json!(1)]],
            "the expired cursor's write stands"
        );
        // A cursor whose budget never expires still completes normally.
        let (cursor, _columns, first, _written, _reused) =
            sql_cursor_start(&db.scope, "INSERT INTO t VALUES (2) RETURNING x", &[])
                .expect("the first row is fast");
        assert!(first.is_some(), "the write's first row must arrive");
        let (row, written) = sql_cursor_next(cursor).expect("a live cursor finishes");
        assert!(row.is_none(), "the cursor is done after its single row");
        assert_eq!(written, 1, "one row written");
        restore_statement_timeout(previous);
    }

    /// A read cursor that expires has nothing to duplicate, so it keeps the
    /// plain rollback message.
    #[test]
    fn expired_read_cursor_keeps_the_rollback_message() {
        let _env = ENV_SERIAL.lock().expect("env lock");
        let db = TestDb::open("stmt-timeout-read-cursor-expiry");
        db.exec("CREATE TABLE t(x INTEGER PRIMARY KEY)");
        db.exec("INSERT INTO t VALUES (1)");
        let previous = with_statement_timeout_ms("60000");
        let (cursor, _columns, row, _written, _reused) =
            sql_cursor_start(&db.scope, "SELECT x FROM t", &[]).expect("the first row is fast");
        assert!(row.is_some(), "the first row must arrive");
        expire_cursor_for_test(cursor);
        let error = sql_cursor_next(cursor).expect_err("the expired budget fails fast");
        assert!(
            error.contains("its effects rolled back"),
            "an expired read keeps the rollback message, got: {error}"
        );
        restore_statement_timeout(previous);
    }

    fn d1_prepared(sql: &str, params: Vec<serde_json::Value>) -> D1PreparedRequest {
        D1PreparedRequest {
            sql: sql.to_string(),
            params,
        }
    }

    fn d1_count(db: &TestDb) -> i64 {
        match d1_run(
            &db.scope,
            &D1Request::Exec {
                sql: "SELECT count(*) FROM t".to_string(),
                rows: true,
            },
        ) {
            Ok(D1Response::Exec { results, .. }) => results[0].rows[0][0].as_i64().expect("count"),
            Ok(_) => panic!("count answered the wrong shape"),
            Err(failure) => panic!("count failed: {}", failure.message),
        }
    }

    /// A batch statement past `CELLO_SQL_STATEMENT_MS` fails catchable, rolls
    /// the whole batch transaction back, and leaves the cell usable.
    #[test]
    fn d1_batch_statement_timeout_rolls_back_and_recovers() {
        let _env = ENV_SERIAL.lock().expect("env lock");
        let db = TestDb::open("stmt-timeout-d1-batch");
        db.exec("CREATE TABLE t(x INTEGER PRIMARY KEY)");
        let previous = with_statement_timeout_ms("200");
        // A fast batch still succeeds under the knob, one result per
        // statement: short statements stay bounded but not false-positive.
        match d1_run(
            &db.scope,
            &D1Request::Batch {
                statements: vec![
                    d1_prepared("INSERT INTO t VALUES (?)", vec![serde_json::json!(1)]),
                    d1_prepared("SELECT x FROM t", vec![]),
                ],
            },
        ) {
            Ok(D1Response::Batch(results)) => {
                assert_eq!(results.len(), 2);
                assert_eq!(results[1].rows, vec![vec![serde_json::json!(1)]],);
            }
            Ok(_) => panic!("fast batch answered the wrong shape"),
            Err(failure) => panic!("fast batch failed: {}", failure.message),
        }
        // The slow middle statement times out; the insert before it and the
        // insert after it must not persist.
        let error = match d1_run(
            &db.scope,
            &D1Request::Batch {
                statements: vec![
                    d1_prepared("INSERT INTO t VALUES (?)", vec![serde_json::json!(2)]),
                    d1_prepared(SLOW_CTE, vec![]),
                    d1_prepared("INSERT INTO t VALUES (?)", vec![serde_json::json!(3)]),
                ],
            },
        ) {
            Ok(_) => panic!("the slow batch succeeded"),
            Err(failure) => failure.message,
        };
        assert!(
            error.contains("CELLO_SQL_STATEMENT_MS"),
            "the batch timeout must name the knob, got: {error}"
        );
        assert!(
            !sql_broken(&db.scope),
            "a timeout inside the batch transaction must not poison the cell"
        );
        assert_eq!(d1_count(&db), 1, "the timed-out batch rolled back whole");
        // The cell still serves a later write.
        db.exec("INSERT INTO t VALUES (4)");
        assert_eq!(d1_count(&db), 2, "the cell remains usable after timeout");
        restore_statement_timeout(previous);
        db.exec("INSERT INTO t VALUES (5)");
        assert_eq!(d1_count(&db), 3, "unbounded writes work again");
    }

    /// An interrupted write inside the batch transaction makes SQLite roll
    /// the transaction back itself (autocommit returns). That expected
    /// rollback must not enter the critical-failure poison path; the error is
    /// still the catchable timeout and the cell keeps serving.
    #[test]
    fn d1_batch_write_timeout_rolls_back_without_poisoning() {
        let _env = ENV_SERIAL.lock().expect("env lock");
        let db = TestDb::open("stmt-timeout-d1-batch-write");
        db.exec("CREATE TABLE t(x INTEGER PRIMARY KEY)");
        let previous = with_statement_timeout_ms("200");
        let slow_write = "WITH RECURSIVE c(x) AS \
            (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 100000000) \
            INSERT INTO t SELECT x FROM c";
        let error = match d1_run(
            &db.scope,
            &D1Request::Batch {
                statements: vec![
                    d1_prepared("INSERT INTO t VALUES (-1)", vec![]),
                    d1_prepared(slow_write, vec![]),
                ],
            },
        ) {
            Ok(_) => panic!("the slow write batch succeeded"),
            Err(failure) => failure.message,
        };
        assert!(
            error.contains("CELLO_SQL_STATEMENT_MS"),
            "the write timeout must name the knob, got: {error}"
        );
        assert!(
            !sql_broken(&db.scope),
            "an interrupted transactional write timeout is not a critical failure"
        );
        assert_eq!(d1_count(&db), 0, "the write batch rolled back");
        db.exec("INSERT INTO t VALUES (7)");
        assert_eq!(d1_count(&db), 1, "the cell still accepts writes");
        restore_statement_timeout(previous);
    }

    /// A spent deadline refuses before preparing or stepping, names the armed
    /// budget rather than the live knob, and leaves the table untouched.
    #[test]
    fn d1_prepared_refuses_a_spent_deadline_without_stepping() {
        let _env = ENV_SERIAL.lock().expect("env lock");
        let db = TestDb::open("stmt-timeout-d1-spent");
        db.exec("CREATE TABLE t(x INTEGER PRIMARY KEY)");
        let previous = with_statement_timeout_ms("60000");
        let spent = Some(std::time::Instant::now() - std::time::Duration::from_secs(1));
        let mut budget = D1_MAX_RESULT_BYTES;
        let failure = with(&db.scope, |connection| unsafe {
            d1_run_prepared_with_deadline(
                &db.scope,
                connection,
                "INSERT INTO t VALUES (?)",
                &[serde_json::json!(1)],
                D1_MAX_ROWS,
                &mut budget,
                D1PreparedDeadline {
                    started: std::time::Instant::now(),
                    deadline: spent,
                    timeout_ms: Some(60_000),
                },
            )
        })
        .expect("cell is open")
        .err()
        .expect("a spent budget must refuse");
        assert!(
            failure.message.contains("CELLO_SQL_STATEMENT_MS (60000ms)"),
            "the refusal must name the armed budget, got: {}",
            failure.message
        );
        assert_eq!(d1_count(&db), 0, "the refused statement did not run");
        restore_statement_timeout(previous);
    }
}

#[cfg(test)]
mod json_to_sql_tests {
    use super::*;

    #[test]
    fn blob_json_decodes() {
        use rusqlite::types::Value;
        let v = serde_json::json!({ BYTES_KEY: [1, 2, 255] });
        assert_eq!(json_to_sql(&v, false), Value::Blob(vec![1, 2, 255]));
    }

    #[test]
    fn boolean_binds_follow_the_compat_switch() {
        use rusqlite::types::Value;
        let truthy = serde_json::Value::Bool(true);
        let falsy = serde_json::Value::Bool(false);
        // Before the gate Cello writes the historical INTEGER type.
        assert_eq!(json_to_sql(&truthy, false), Value::Integer(1));
        assert_eq!(json_to_sql(&falsy, false), Value::Integer(0));
        // On or after it, workerd's TEXT type.
        assert_eq!(json_to_sql(&truthy, true), Value::Text("true".into()));
        assert_eq!(json_to_sql(&falsy, true), Value::Text("false".into()));
        // Nothing else changes with the switch.
        for value in [
            serde_json::json!(3),
            serde_json::json!(1.5),
            serde_json::json!("x"),
            serde_json::Value::Null,
        ] {
            assert_eq!(json_to_sql(&value, false), json_to_sql(&value, true));
        }
    }
}

#[cfg(test)]
mod d1_exec_error_tests {
    use super::d1_test_db::TestDb;
    use super::*;

    fn exec(db: &TestDb, sql: &str) -> Result<D1Response, D1Failure> {
        d1_run(
            &db.scope,
            &D1Request::Exec {
                sql: sql.to_string(),
                rows: false,
            },
        )
    }

    fn exec_message(db: &TestDb, sql: &str) -> String {
        match exec(db, sql) {
            Ok(_) => panic!("expected {sql:?} to fail"),
            Err(failure) => {
                assert_eq!(failure.family, "D1_EXEC_ERROR");
                failure.message
            }
        }
    }

    /// An empty statement set is an error, not a successful no-op, and the
    /// message names the line the way upstream's does. Whitespace,
    /// semicolons and comments are all "no statements".
    #[test]
    fn exec_refuses_an_empty_statement_set() {
        let db = TestDb::open("exec-empty");
        for (sql, line) in [
            ("", ""),
            ("   \n\t", ""),
            (";", ";"),
            (";;", ";;"),
            ("-- nothing", "-- nothing"),
            ("/* hi */", "/* hi */"),
        ] {
            let message = exec_message(&db, sql);
            assert_eq!(
                message,
                format!("Error in line 1: {line}: No SQL statements detected."),
                "input {sql:?}"
            );
        }
    }

    /// An invalid statement is reported as SQLite's syntax error, with the
    /// token offset and the result code, not as an "incomplete statement".
    #[test]
    fn exec_reports_the_sqlite_syntax_error() {
        let db = TestDb::open("exec-syntax");
        assert_eq!(
            exec_message(&db, "NOT SQL AT ALL"),
            "Error in line 1: NOT SQL AT ALL: near \"NOT\": syntax error at offset 0: SQLITE_ERROR"
        );
        assert_eq!(
            exec_message(&db, "SELECT 'x"),
            "Error in line 1: SELECT 'x: unrecognized token: \"'x\" at offset 7: SQLITE_ERROR"
        );
        assert_eq!(
            exec_message(&db, "SELECT (1"),
            "Error in line 1: SELECT (1: incomplete input: SQLITE_ERROR"
        );
    }

    /// Upstream's local `exec` names line 1 and the first line of the
    /// input whatever line actually failed; a Worker matching the message
    /// must see the same thing here.
    #[test]
    fn exec_names_the_first_line_of_the_input() {
        let db = TestDb::open("exec-lines");
        assert_eq!(
            exec_message(&db, "SELECT 1;\nSELEC 2"),
            "Error in line 1: SELECT 1;: near \"SELEC\": syntax error at offset 0: SQLITE_ERROR"
        );
        // The trimmed first line is the reported one.
        assert_eq!(
            exec_message(&db, "\nSELEC 2"),
            "Error in line 1: SELEC 2: near \"SELEC\": syntax error at offset 0: SQLITE_ERROR"
        );
    }

    /// A runtime failure carries the extended constraint code, as
    /// upstream's message does.
    #[test]
    fn exec_reports_the_extended_result_code() {
        let db = TestDb::open("exec-codes");
        db.exec("CREATE TABLE u (id INTEGER PRIMARY KEY, v TEXT UNIQUE)");
        db.exec("INSERT INTO u (id, v) VALUES (1, 'a')");
        assert_eq!(
            exec_message(&db, "INSERT INTO u (id, v) VALUES (2, 'a')"),
            "Error in line 1: INSERT INTO u (id, v) VALUES (2, 'a'): UNIQUE constraint failed: u.v: SQLITE_CONSTRAINT (extended: SQLITE_CONSTRAINT_UNIQUE)"
        );
    }

    /// A `prepare()` failure uses the same detail, under `D1_ERROR`.
    #[test]
    fn prepared_reports_offset_and_code() {
        let db = TestDb::open("prepare-syntax");
        match d1_run(
            &db.scope,
            &D1Request::Prepared {
                sql: "SELEC 1".to_string(),
                params: Vec::new(),
                first: false,
            },
        ) {
            Err(failure) => {
                assert_eq!(failure.family, "D1_ERROR");
                assert_eq!(
                    failure.message,
                    "near \"SELEC\": syntax error at offset 0: SQLITE_ERROR"
                );
            }
            Ok(_) => panic!("expected a syntax error"),
        }
    }

    /// `meta.total_attempts` is part of upstream's `D1Meta`.
    #[test]
    fn meta_reports_total_attempts() {
        let db = TestDb::open("meta-attempts");
        db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY)");
        match d1_run(
            &db.scope,
            &D1Request::Prepared {
                sql: "INSERT INTO t (id) VALUES (1)".to_string(),
                params: Vec::new(),
                first: false,
            },
        ) {
            Ok(D1Response::Prepared(result)) => assert_eq!(result.meta.total_attempts, 1),
            _ => panic!("expected a prepared result"),
        }
    }
}

#[cfg(test)]
mod defensive_mode_tests {
    use super::d1_test_db::TestDb;
    use super::*;

    fn exec_message(db: &TestDb, sql: &str) -> String {
        match d1_run(
            &db.scope,
            &D1Request::Exec {
                sql: sql.to_string(),
                rows: false,
            },
        ) {
            Err(failure) => failure.message,
            Ok(_) => panic!("{sql:?} should have failed"),
        }
    }

    /// Shadow tables are not Worker-writable: a vec0 metadata chunk
    /// carrying an attacker-chosen length drives a native stack over-read
    /// in sqlite-vec, so `finish_open` enables `SQLITE_DBCONFIG_DEFENSIVE`
    /// and SQLite itself must refuse the write.
    #[test]
    fn vec0_shadow_tables_reject_worker_writes() {
        let db = TestDb::open_with_vec("defensive-vec0");
        db.exec(
            "CREATE VIRTUAL TABLE v USING vec0(embedding float[3], label text); \
             INSERT INTO v (rowid, embedding, label) VALUES (1, '[1.0, 2.0, 3.0]', 'a');",
        );
        let message = exec_message(&db, "UPDATE v_metadatachunks00 SET data = X'00'");
        assert!(
            message.contains("may not be modified"),
            "vec0 shadow write was not refused defensively: {message}"
        );
        let message = exec_message(&db, "DELETE FROM v_metadatachunks00");
        assert!(
            message.contains("may not be modified"),
            "vec0 shadow delete was not refused defensively: {message}"
        );
    }

    /// FTS5 shadow tables are writable the same way (defense in depth:
    /// FTS5 is fuzzed against corrupt records, vec0 is not).
    #[test]
    fn fts5_shadow_tables_reject_worker_writes() {
        let db = TestDb::open("defensive-fts5");
        db.exec("CREATE VIRTUAL TABLE t USING fts5(body)");
        db.exec("INSERT INTO t (body) VALUES ('hello world')");
        let message = exec_message(&db, "UPDATE t_data SET block = X'00'");
        assert!(
            message.contains("may not be modified"),
            "FTS5 shadow write was not refused defensively: {message}"
        );
    }

    /// Ordinary Worker writes still work with defensive mode on: the
    /// setting refuses shadow-table and schema-corruption writes only.
    #[test]
    fn ordinary_tables_stay_writable() {
        let db = TestDb::open_with_vec("defensive-ordinary");
        db.exec("CREATE TABLE u (id INTEGER PRIMARY KEY, v TEXT)");
        db.exec("INSERT INTO u (v) VALUES ('a')");
        db.exec("UPDATE u SET v = 'b' WHERE id = 1");
        db.exec("CREATE VIRTUAL TABLE v USING vec0(embedding float[3])");
        db.exec("INSERT INTO v (rowid, embedding) VALUES (1, '[1.0, 2.0, 3.0]')");
    }
}
