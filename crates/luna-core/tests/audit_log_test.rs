use luna_core::audit::DEFAULT_AUDIT_LOG_CAPACITY;
use luna_core::LunaEngine;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_db_path(name: &str) -> PathBuf {
    let id = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "luna_audit_test_{}_{}_{}",
        name,
        std::process::id(),
        id
    ));
    let _ = std::fs::create_dir_all(&dir);
    dir.join("test.db")
}

#[test]
fn test_show_audit_log_ddl_dml_backup_restore_and_auth() {
    let db_path = temp_db_path("events");
    let engine = LunaEngine::open(&db_path).expect("open engine");

    // DDL + DML in explicit session 42
    assert!(
        engine
            .execute_in_session("CREATE TABLE items (id INT PRIMARY KEY, name TEXT)", 42)
            .ok
    );
    assert!(
        engine
            .execute_in_session("INSERT INTO items (id, name) VALUES (1, 'alpha')", 42)
            .ok
    );
    assert!(
        engine
            .execute_in_session("UPDATE items SET name = 'beta' WHERE id = 1", 42)
            .ok
    );
    assert!(
        engine
            .execute_in_session("DELETE FROM items WHERE id = 1", 42)
            .ok
    );

    // Read-only SELECT should not be audited
    assert!(engine.execute_in_session("SELECT * FROM items", 42).ok);

    // BACKUP in session 77
    assert!(
        engine
            .execute_in_session("BACKUP 'audit_backup.wal'", 77)
            .ok
    );

    // RESTORE attempt (even if unsupported/error, it is still audited with ok=false or ok=true)
    let _ = engine.execute_in_session("RESTORE FROM 'audit_backup.wal'", 77);

    // Auth / token events via engine API
    engine.record_auth_event(99, "bearer_token", true, "Token verified");
    engine.record_auth_event(99, "bearer_token", false, "Invalid token");

    let res = engine.execute("SHOW AUDIT LOG");
    assert!(res.ok, "SHOW AUDIT LOG failed: {}", res.message);
    assert_eq!(
        res.columns,
        vec![
            "timestamp_utc",
            "session_id",
            "action",
            "target",
            "ok",
            "message"
        ]
    );
    assert_eq!(res.rows.len(), 8);

    // Verify timestamp format (ISO-8601 UTC ending in Z)
    for row in &res.rows {
        assert!(
            row[0].ends_with('Z') && row[0].len() == 20,
            "bad ts: {}",
            row[0]
        );
    }

    // Verify actions, sessions, targets, and ok flags
    assert_eq!(res.rows[0][1], "42");
    assert_eq!(res.rows[0][2], "DDL");
    assert_eq!(res.rows[0][3], "items");
    assert_eq!(res.rows[0][4], "true");

    assert_eq!(res.rows[1][2], "DML");
    assert_eq!(res.rows[1][3], "items");
    assert_eq!(res.rows[2][2], "DML");
    assert_eq!(res.rows[3][2], "DML");

    assert_eq!(res.rows[4][1], "77");
    assert_eq!(res.rows[4][2], "BACKUP");
    assert_eq!(res.rows[4][3], "audit_backup.wal");
    assert_eq!(res.rows[4][4], "true");

    assert_eq!(res.rows[5][1], "77");
    assert_eq!(res.rows[5][2], "RESTORE");
    assert_eq!(res.rows[5][3], "audit_backup.wal");

    assert_eq!(res.rows[6][1], "99");
    assert_eq!(res.rows[6][2], "AUTH");
    assert_eq!(res.rows[6][3], "bearer_token");
    assert_eq!(res.rows[6][4], "true");
    assert_eq!(res.rows[6][5], "Token verified");

    assert_eq!(res.rows[7][1], "99");
    assert_eq!(res.rows[7][2], "AUTH");
    assert_eq!(res.rows[7][3], "bearer_token");
    assert_eq!(res.rows[7][4], "false");
    assert_eq!(res.rows[7][5], "Invalid token");

    // SHOW AUDIT LOG LIMIT 2 returns the 2 most recent entries
    let limited = engine.execute("SHOW AUDIT LOG LIMIT 2");
    assert!(limited.ok);
    assert_eq!(limited.rows.len(), 2);
    assert_eq!(limited.rows[0][5], "Token verified");
    assert_eq!(limited.rows[1][5], "Invalid token");

    // Invalid LIMIT syntax returns error
    let bad = engine.execute("SHOW AUDIT LOG LIMIT notanumber");
    assert!(!bad.ok);

    // Clean up temp dir
    if let Some(parent) = db_path.parent() {
        let _ = std::fs::remove_dir_all(parent);
    }
}

#[test]
fn test_audit_log_ring_buffer_bound() {
    let db_path = temp_db_path("ring_buffer");
    let engine = LunaEngine::open(&db_path).expect("open engine");

    let total = DEFAULT_AUDIT_LOG_CAPACITY + 50;
    for i in 0..total {
        engine.record_auth_event(i as u64, "token", true, &format!("event-{}", i));
    }

    let res = engine.execute("SHOW AUDIT LOG");
    assert!(res.ok);
    assert_eq!(res.rows.len(), DEFAULT_AUDIT_LOG_CAPACITY);
    // Oldest 50 were evicted
    assert_eq!(res.rows[0][5], "event-50");
    assert_eq!(
        res.rows[DEFAULT_AUDIT_LOG_CAPACITY - 1][5],
        format!("event-{}", total - 1)
    );

    if let Some(parent) = db_path.parent() {
        let _ = std::fs::remove_dir_all(parent);
    }
}
