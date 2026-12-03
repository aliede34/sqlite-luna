use luna_core::LunaEngine;
use std::fs;

#[test]
fn test_crud_json_batch_compact_backup_and_vector() {
    let db_path = "/tmp/luna_test_suite.db";
    let wal_path = "/tmp/luna_test_suite.db.wal";
    let bak_path = "/tmp/luna_test_suite_bak.db";
    let _ = fs::remove_file(db_path);
    let _ = fs::remove_file(wal_path);
    let _ = fs::remove_file(bak_path);

    let eng = LunaEngine::open(db_path).expect("open failed");

    assert!(eng.execute("CREATE TABLE users (name, role)").ok);
    assert!(eng.execute("INSERT INTO users VALUES ('Ali', 'Admin')").ok);
    assert!(eng.execute("INSERT INTO users VALUES ('Veli', 'User')").ok);

    let sel = eng.execute("SELECT * FROM users");
    assert!(sel.ok);
    assert_eq!(sel.rows.len(), 2);

    assert!(eng.execute("UPDATE users SET role = 'Owner' WHERE id = 1").ok);
    assert!(eng.execute("DELETE FROM users WHERE id = 2").ok);

    // JSON ->>
    assert!(eng.execute("CREATE TABLE docs (data)").ok);
    assert!(eng.execute("INSERT INTO docs VALUES ('{\"type\":\"DB\"}')").ok);
    let jres = eng.execute("SELECT * FROM docs WHERE data->>'type' = 'DB'");
    assert!(jres.ok);
    assert_eq!(jres.rows.len(), 1);

    // Batch
    let bres = eng.execute_batch("INSERT INTO users VALUES ('A', 'B'); INSERT INTO users VALUES ('C', 'D');");
    assert!(bres.ok);

    // Vector search
    assert!(eng.execute("CREATE TABLE vecs (label, emb)").ok);
    assert!(eng.execute("INSERT INTO vecs VALUES ('cat', '[1.0, 0.0, 0.0]')").ok);
    assert!(eng.execute("INSERT INTO vecs VALUES ('dog', '[0.0, 1.0, 0.0]')").ok);
    let vres = eng.execute("VECTOR_SEARCH(vecs, '[0.9, 0.1, 0.0]', 1)");
    assert!(vres.ok);
    assert!(!vres.rows.is_empty());

    // Compact & Backup
    assert!(eng.execute("COMPACT").ok);
    assert!(eng.execute(&format!("BACKUP '{}'", bak_path)).ok);
    assert!(fs::metadata(bak_path).is_ok());

    let _ = fs::remove_file(db_path);
    let _ = fs::remove_file(wal_path);
    let _ = fs::remove_file(bak_path);
}
