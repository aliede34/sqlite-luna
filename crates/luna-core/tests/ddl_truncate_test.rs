use luna_core::LunaEngine;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static TEST_COUNTER: AtomicU64 = AtomicU64::new(1);

struct TempDb {
    db: PathBuf,
}

impl TempDb {
    fn new(prefix: &str) -> Self {
        let id = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
        let mut p = std::env::temp_dir();
        p.push(format!("{}_{}_{}.db", prefix, std::process::id(), id));
        let _ = std::fs::remove_file(&p);
        let _ = std::fs::remove_file(format!("{}.wal", p.display()));
        let _ = std::fs::remove_file(format!("{}.wal.pages", p.display()));
        let _ = std::fs::remove_file(format!("{}.lock", p.display()));
        Self { db: p }
    }
}

impl Drop for TempDb {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.db);
        let _ = std::fs::remove_file(format!("{}.wal", self.db.display()));
        let _ = std::fs::remove_file(format!("{}.wal.pages", self.db.display()));
        let _ = std::fs::remove_file(format!("{}.lock", self.db.display()));
    }
}

#[test]
fn test_create_table_if_not_exists_and_drop_table_if_exists() {
    let tmp = TempDb::new("luna_ddl_idempotent");
    let eng = LunaEngine::open(&tmp.db).expect("open failed");

    // DROP TABLE IF EXISTS on missing table succeeds
    let r = eng.execute("DROP TABLE IF EXISTS ghost_tbl");
    assert!(r.ok, "DROP TABLE IF EXISTS should succeed: {}", r.message);

    // Plain DROP TABLE on missing table still fails
    let r = eng.execute("DROP TABLE ghost_tbl");
    assert!(!r.ok);

    // CREATE TABLE IF NOT EXISTS creates table
    let r =
        eng.execute("CREATE TABLE IF NOT EXISTS items (code TEXT PRIMARY KEY, name TEXT NOT NULL)");
    assert!(r.ok, "CREATE TABLE IF NOT EXISTS failed: {}", r.message);
    assert!(eng.execute("INSERT INTO items VALUES ('a1', 'Alpha')").ok);

    // CREATE TABLE IF NOT EXISTS on existing table succeeds and preserves rows
    let r =
        eng.execute("CREATE TABLE IF NOT EXISTS items (code TEXT PRIMARY KEY, name TEXT NOT NULL)");
    assert!(
        r.ok,
        "second CREATE TABLE IF NOT EXISTS should succeed: {}",
        r.message
    );
    let sel = eng.execute("SELECT code, name FROM items");
    assert!(sel.ok);
    assert_eq!(sel.rows.len(), 1);
    assert_eq!(sel.rows[0], vec!["a1", "Alpha"]);

    // Plain CREATE TABLE on existing table still fails
    let r = eng.execute("CREATE TABLE items (code TEXT)");
    assert!(!r.ok);

    // DROP TABLE IF EXISTS drops existing table
    let r = eng.execute("DROP TABLE IF EXISTS items");
    assert!(
        r.ok,
        "DROP TABLE IF EXISTS on existing failed: {}",
        r.message
    );
    assert!(!eng.execute("SELECT * FROM items").ok);

    // Second DROP TABLE IF EXISTS is idempotent
    let r = eng.execute("DROP TABLE IF EXISTS items");
    assert!(r.ok);
}

#[test]
fn test_drop_table_if_exists_enforces_incoming_fk() {
    let tmp = TempDb::new("luna_drop_if_exists_fk");
    let eng = LunaEngine::open(&tmp.db).expect("open failed");

    assert!(
        eng.execute("CREATE TABLE parents (code TEXT PRIMARY KEY)")
            .ok
    );
    assert!(
        eng.execute(
            "CREATE TABLE children (pcode TEXT, FOREIGN KEY (pcode) REFERENCES parents(code))"
        )
        .ok
    );

    // Even with IF EXISTS, dropping a table referenced by an incoming FK must fail
    let r = eng.execute("DROP TABLE IF EXISTS parents");
    assert!(!r.ok, "DROP TABLE IF EXISTS must enforce incoming FK");

    assert!(eng.execute("DROP TABLE IF EXISTS children").ok);
    assert!(eng.execute("DROP TABLE IF EXISTS parents").ok);
}

#[test]
fn test_truncate_table_clears_rows_and_indexes_preserves_schema_and_wal() {
    let tmp = TempDb::new("luna_truncate_basic");
    {
        let eng = LunaEngine::open(&tmp.db).expect("open failed");
        assert!(
            eng.execute("CREATE TABLE docs (code TEXT PRIMARY KEY, body TEXT NOT NULL, vec TEXT)")
                .ok
        );
        assert!(eng.execute("CREATE INDEX idx_docs_code ON docs (code)").ok);
        assert!(
            eng.execute("CREATE FTS INDEX fts_docs_body ON docs (body)")
                .ok
        );
        assert!(eng.execute("CREATE VECTOR INDEX vec_docs ON docs (vec)").ok);

        assert!(
            eng.execute("INSERT INTO docs VALUES ('d1', 'rust database engine', '[1.0, 0.0]')")
                .ok
        );
        assert!(
            eng.execute("INSERT INTO docs VALUES ('d2', 'sqlite luna core', '[0.0, 1.0]')")
                .ok
        );

        // Truncate nonexistent table fails
        assert!(!eng.execute("TRUNCATE TABLE no_such_table").ok);

        // Truncate docs
        let r = eng.execute("TRUNCATE TABLE docs");
        assert!(r.ok, "TRUNCATE TABLE failed: {}", r.message);

        // Table is empty
        let sel = eng.execute("SELECT * FROM docs");
        assert!(sel.ok);
        assert!(sel.rows.is_empty());

        // Secondary index lookup returns empty
        let sec = eng.execute("SELECT code FROM docs WHERE code = 'd1'");
        assert!(sec.ok);
        assert!(sec.rows.is_empty());

        // FTS and Vector indexes return empty for old rows
        let fts = eng.execute("FULLTEXT_SEARCH(docs, 'rust', 5)");
        assert!(fts.ok, "FULLTEXT_SEARCH failed: {}", fts.message);
        assert!(fts.rows.is_empty());

        let vec_res = eng.execute("VECTOR_SEARCH(docs, '[1.0, 0.0]', 5)");
        assert!(vec_res.ok, "VECTOR_SEARCH failed: {}", vec_res.message);
        assert!(vec_res.rows.is_empty());

        // Schema & constraints are preserved: NOT NULL still enforced, old PK 'd1' can be re-inserted
        assert!(
            !eng.execute("INSERT INTO docs VALUES ('d3', '', '[0.5, 0.5]')")
                .ok
        );
        assert!(
            eng.execute("INSERT INTO docs VALUES ('d1', 'fresh content', '[1.0, 0.0]')")
                .ok
        );
        assert!(
            !eng.execute("INSERT INTO docs VALUES ('d1', 'dup pk', '[0.0, 1.0]')")
                .ok
        );

        // Row IDs reset to 1
        let id_res = eng.execute("SELECT id, code FROM docs");
        assert!(id_res.ok);
        assert_eq!(id_res.rows.len(), 1);
        assert_eq!(id_res.rows[0], vec!["1", "d1"]);

        // Indexes still work for newly inserted rows
        let fts2 = eng.execute("FULLTEXT_SEARCH(docs, 'fresh', 5)");
        assert!(
            fts2.ok,
            "FULLTEXT_SEARCH after re-insert failed: {}",
            fts2.message
        );
        assert_eq!(fts2.rows.len(), 1);
        assert_eq!(fts2.rows[0][0], "1");

        let vec_res2 = eng.execute("VECTOR_SEARCH(docs, '[1.0, 0.0]', 5)");
        assert!(
            vec_res2.ok,
            "VECTOR_SEARCH after re-insert failed: {}",
            vec_res2.message
        );
        assert_eq!(vec_res2.rows.len(), 1);
        assert_eq!(vec_res2.rows[0][0], "1");
    }

    // Reopen from WAL and verify TRUNCATE persisted
    {
        let eng = LunaEngine::open(&tmp.db).expect("reopen failed");
        let sel = eng.execute("SELECT id, code, body FROM docs");
        assert!(sel.ok);
        assert_eq!(sel.rows.len(), 1);
        assert_eq!(sel.rows[0], vec!["1", "d1", "fresh content"]);
    }
}

#[test]
fn test_truncate_table_enforces_incoming_fk_and_batch_wal() {
    let tmp = TempDb::new("luna_truncate_fk_batch");
    {
        let eng = LunaEngine::open(&tmp.db).expect("open failed");
        assert!(
            eng.execute("CREATE TABLE depts (code TEXT PRIMARY KEY, title TEXT)")
                .ok
        );
        assert!(
            eng.execute(
                "CREATE TABLE staff (name TEXT, dept_code TEXT, FOREIGN KEY (dept_code) REFERENCES depts(code))"
            )
            .ok
        );
        assert!(
            eng.execute("INSERT INTO depts VALUES ('eng', 'Engineering')")
                .ok
        );
        assert!(eng.execute("INSERT INTO staff VALUES ('Ali', 'eng')").ok);

        // TRUNCATE parent while child references it must fail
        let r = eng.execute("TRUNCATE TABLE depts");
        assert!(
            !r.ok,
            "TRUNCATE TABLE must fail when referenced by incoming FK"
        );

        // Parent row still intact
        let sel = eng.execute("SELECT code FROM depts");
        assert!(sel.ok);
        assert_eq!(sel.rows.len(), 1);

        // Batch truncate child then parent succeeds and persists to WAL
        let batch = eng.execute_batch("TRUNCATE TABLE staff; TRUNCATE TABLE depts");
        assert!(batch.ok, "batch truncate failed: {}", batch.message);
    }

    // Verify batch TRUNCATE persisted to WAL
    {
        let eng = LunaEngine::open(&tmp.db).expect("reopen failed");
        assert!(eng.execute("SELECT * FROM staff").rows.is_empty());
        assert!(eng.execute("SELECT * FROM depts").rows.is_empty());
    }
}
