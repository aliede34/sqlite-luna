use luna_core::LunaEngine;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_db_path(label: &str) -> PathBuf {
    let n = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "luna_triggers_{}_{}_{}.db",
        label,
        std::process::id(),
        n
    ))
}

fn cleanup_db(path: &PathBuf) {
    let _ = std::fs::remove_file(path);
    let _ = std::fs::remove_file(path.with_extension("db.wal"));
    let _ = std::fs::remove_file(path.with_extension("db.lock"));
    let _ = std::fs::remove_file(path.with_extension("db.wal.pages"));
}

#[test]
fn test_triggers_insert_update_delete_show_and_drop() {
    let db_path = temp_db_path("crud");
    cleanup_db(&db_path);

    let engine = LunaEngine::open(&db_path).expect("open db");
    assert!(engine.execute("CREATE TABLE items (name, qty)").ok);
    assert!(engine.execute("CREATE TABLE audit (event)").ok);

    let r1 = engine.execute(
        "CREATE TRIGGER trg_ins AFTER INSERT ON items BEGIN INSERT INTO audit VALUES ('ins'); END",
    );
    assert!(r1.ok, "create insert trigger failed: {}", r1.message);

    let r2 = engine.execute(
        "CREATE TRIGGER trg_upd AFTER UPDATE ON items BEGIN INSERT INTO audit VALUES ('upd'); END",
    );
    assert!(r2.ok, "create update trigger failed: {}", r2.message);

    let r3 = engine.execute(
        "CREATE TRIGGER trg_del AFTER DELETE ON items BEGIN INSERT INTO audit VALUES ('del'); END",
    );
    assert!(r3.ok, "create delete trigger failed: {}", r3.message);

    // SHOW TRIGGERS
    let show = engine.execute("SHOW TRIGGERS");
    assert!(show.ok);
    assert_eq!(show.columns, vec!["name", "event", "table", "sql"]);
    assert_eq!(show.rows.len(), 3);
    assert_eq!(show.rows[0][0], "trg_del");
    assert_eq!(show.rows[0][1], "DELETE");
    assert_eq!(show.rows[0][2], "items");
    assert_eq!(show.rows[1][0], "trg_ins");
    assert_eq!(show.rows[1][1], "INSERT");
    assert_eq!(show.rows[2][0], "trg_upd");
    assert_eq!(show.rows[2][1], "UPDATE");

    // INSERT fires trg_ins
    assert!(
        engine
            .execute("INSERT INTO items VALUES ('apple', '10')")
            .ok
    );
    // UPDATE fires trg_upd
    assert!(
        engine
            .execute("UPDATE items SET qty = '20' WHERE name = 'apple'")
            .ok
    );
    // UPDATE matching 0 rows does NOT fire trg_upd
    assert!(
        engine
            .execute("UPDATE items SET qty = '30' WHERE name = 'missing'")
            .ok
    );
    // DELETE fires trg_del
    assert!(engine.execute("DELETE FROM items WHERE name = 'apple'").ok);
    // DELETE matching 0 rows does NOT fire trg_del
    assert!(
        engine
            .execute("DELETE FROM items WHERE name = 'missing'")
            .ok
    );

    let audit = engine.execute("SELECT event FROM audit");
    assert!(audit.ok);
    let events: Vec<&str> = audit.rows.iter().map(|r| r[0].as_str()).collect();
    assert_eq!(events, vec!["ins", "upd", "del"]);

    // DROP TRIGGER
    let drop_res = engine.execute("DROP TRIGGER trg_ins");
    assert!(drop_res.ok, "drop trigger failed: {}", drop_res.message);
    assert!(!engine.execute("DROP TRIGGER trg_ins").ok);
    assert!(engine.execute("DROP TRIGGER IF EXISTS trg_ins").ok);

    // Insert no longer fires trg_ins
    assert!(
        engine
            .execute("INSERT INTO items VALUES ('banana', '5')")
            .ok
    );
    let audit2 = engine.execute("SELECT event FROM audit");
    assert_eq!(audit2.rows.len(), 3);

    drop(engine);
    cleanup_db(&db_path);
}

#[test]
fn test_trigger_recursion_depth_guard() {
    let db_path = temp_db_path("recursion");
    cleanup_db(&db_path);

    let engine = LunaEngine::open(&db_path).expect("open db");
    assert!(engine.execute("CREATE TABLE loop_tbl (v)").ok);
    assert!(
        engine
            .execute("CREATE TRIGGER trg_loop AFTER INSERT ON loop_tbl BEGIN INSERT INTO loop_tbl VALUES ('x'); END")
            .ok
    );

    let res = engine.execute("INSERT INTO loop_tbl VALUES ('start')");
    assert!(!res.ok, "recursive trigger should hit depth limit");
    assert!(
        res.message.contains("recursion depth limit"),
        "unexpected error: {}",
        res.message
    );

    drop(engine);
    cleanup_db(&db_path);
}

#[test]
fn test_trigger_wal_and_compact_persistence_and_batch() {
    let db_path = temp_db_path("persist");
    cleanup_db(&db_path);

    {
        let engine = LunaEngine::open(&db_path).expect("open db");
        let batch = engine.execute_batch(
            "CREATE TABLE orders (item); \
             CREATE TABLE log (msg); \
             CREATE TRIGGER trg_order AFTER INSERT ON orders BEGIN INSERT INTO log VALUES ('ordered'); END; \
             INSERT INTO orders VALUES ('book');",
        );
        assert!(batch.ok, "batch failed: {}", batch.message);

        let log = engine.execute("SELECT msg FROM log");
        assert_eq!(log.rows.len(), 1);
    }

    // Reopen from WAL: trigger must still exist and WAL replay must NOT double-fire it
    {
        let engine = LunaEngine::open(&db_path).expect("reopen wal");
        let show = engine.execute("SHOW TRIGGERS");
        assert_eq!(show.rows.len(), 1);
        assert_eq!(show.rows[0][0], "trg_order");

        let log = engine.execute("SELECT msg FROM log");
        assert_eq!(
            log.rows.len(),
            1,
            "WAL replay should not double-fire trigger"
        );

        assert!(engine.execute("INSERT INTO orders VALUES ('pen')").ok);
        let log2 = engine.execute("SELECT msg FROM log");
        assert_eq!(log2.rows.len(), 2);

        // COMPACT
        let compact = engine.execute("COMPACT");
        assert!(compact.ok, "compact failed: {}", compact.message);
    }

    // Reopen after COMPACT: trigger must still exist and fire
    {
        let engine = LunaEngine::open(&db_path).expect("reopen after compact");
        let show = engine.execute("SHOW TRIGGERS");
        assert_eq!(show.rows.len(), 1);
        assert_eq!(show.rows[0][0], "trg_order");

        let log = engine.execute("SELECT msg FROM log");
        assert_eq!(
            log.rows.len(),
            2,
            "COMPACT replay should not double-fire trigger"
        );

        assert!(engine.execute("INSERT INTO orders VALUES ('notebook')").ok);
        let log2 = engine.execute("SELECT msg FROM log");
        assert_eq!(log2.rows.len(), 3);
    }

    cleanup_db(&db_path);
}
