use luna_core::rbac::{can_execute_sql, Role};
use luna_core::LunaEngine;
use std::time::{SystemTime, UNIX_EPOCH};

fn temp_db_path(tag: &str) -> std::path::PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("luna_rbac_{}_{}.db", tag, nanos))
}

#[test]
fn test_rbac_sql_commands_and_enforcement() {
    let path = temp_db_path("sql_commands");
    let engine = LunaEngine::open(&path).expect("open engine");

    // Create a table first
    let res = engine.execute("CREATE TABLE items (name TEXT)");
    assert!(res.ok, "create table failed: {}", res.message);

    // CREATE TOKEN for all three roles
    let admin_res = engine.execute("CREATE TOKEN ops ROLE admin");
    assert!(admin_res.ok, "create admin token: {}", admin_res.message);
    assert_eq!(admin_res.columns, vec!["name", "role", "token"]);
    assert_eq!(admin_res.rows.len(), 1);
    assert_eq!(admin_res.rows[0][0], "ops");
    assert_eq!(admin_res.rows[0][1], "admin");
    let admin_token = admin_res.rows[0][2].clone();
    assert!(admin_token.starts_with("luna_"));

    let rw_res = engine.execute("CREATE TOKEN app ROLE readwrite");
    assert!(rw_res.ok, "create rw token: {}", rw_res.message);
    let rw_token = rw_res.rows[0][2].clone();

    let ro_res = engine.execute("CREATE TOKEN analyst ROLE readonly");
    assert!(ro_res.ok, "create ro token: {}", ro_res.message);
    let ro_token = ro_res.rows[0][2].clone();

    // SHOW TOKENS returns masked tokens + roles
    let show = engine.execute("SHOW TOKENS");
    assert!(show.ok, "show tokens: {}", show.message);
    assert_eq!(show.columns, vec!["name", "role", "token"]);
    assert_eq!(show.rows.len(), 3);
    for row in &show.rows {
        assert!(
            row[2].contains("..."),
            "expected masked token, got {}",
            row[2]
        );
        assert_ne!(row[2], admin_token);
        assert_ne!(row[2], rw_token);
        assert_ne!(row[2], ro_token);
    }

    // Role enforcement via execute_with_token
    // 1. ReadWrite can INSERT and SELECT, but cannot DROP TABLE or SHOW TOKENS
    let r = engine.execute_with_token("INSERT INTO items (name) VALUES ('widget')", &rw_token);
    assert!(r.ok, "rw insert should succeed: {}", r.message);
    let r = engine.execute_with_token("SELECT * FROM items", &rw_token);
    assert!(r.ok && r.rows.len() == 1);
    let r = engine.execute_with_token("DROP TABLE items", &rw_token);
    assert!(!r.ok, "rw drop table must be denied");
    let r = engine.execute_with_token("SHOW TOKENS", &rw_token);
    assert!(!r.ok, "rw show tokens must be denied");

    // 2. ReadOnly can SELECT, but cannot INSERT/UPDATE/DELETE/DROP
    let r = engine.execute_with_token("SELECT * FROM items", &ro_token);
    assert!(r.ok && r.rows.len() == 1);
    let r = engine.execute_with_token("INSERT INTO items (name) VALUES ('nope')", &ro_token);
    assert!(!r.ok, "ro insert must be denied");
    let r = engine.execute_with_token("DELETE FROM items WHERE id = 1", &ro_token);
    assert!(!r.ok, "ro delete must be denied");

    // 3. Admin can do everything including DDL and REVOKE TOKEN
    let r = engine.execute_with_token("CREATE TABLE extra (v TEXT)", &admin_token);
    assert!(r.ok, "admin create table should succeed: {}", r.message);
    let r = engine.execute_with_token("REVOKE TOKEN analyst", &admin_token);
    assert!(r.ok, "admin revoke should succeed: {}", r.message);

    // Revoked token is rejected
    let r = engine.execute_with_token("SELECT * FROM items", &ro_token);
    assert!(!r.ok, "revoked token must be rejected");

    // SHOW TOKENS now has 2 tokens
    let show2 = engine.execute("SHOW TOKENS");
    assert!(show2.ok);
    assert_eq!(show2.rows.len(), 2);

    // Direct helper sanity check
    assert!(can_execute_sql(Role::Admin, "DROP TABLE extra"));
    assert!(!can_execute_sql(Role::ReadWrite, "DROP TABLE extra"));
    assert!(!can_execute_sql(
        Role::ReadOnly,
        "UPDATE items SET name='x'"
    ));

    drop(engine);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(format!("{}.wal", path.display()));
    let _ = std::fs::remove_file(format!("{}.wal.pages", path.display()));
}
