use luna_core::LunaEngine;
use std::time::{SystemTime, UNIX_EPOCH};

fn temp_db_path(label: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("luna_returning_{}_{}", label, nanos));
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("test.db").to_string_lossy().to_string()
}

#[test]
fn test_insert_update_delete_returning_star_and_columns() {
    let db_path = temp_db_path("basic");
    let engine = LunaEngine::open(&db_path).unwrap();

    assert!(
        engine
            .execute("CREATE TABLE users (name TEXT, age INT, role TEXT)")
            .ok
    );

    // INSERT ... RETURNING *
    let r1 = engine.execute("INSERT INTO users VALUES ('alice', 30, 'admin') RETURNING *");
    assert!(r1.ok, "{}", r1.message);
    assert_eq!(r1.columns, vec!["id", "name", "age", "role"]);
    assert_eq!(r1.rows, vec![vec!["1", "alice", "30", "admin"]]);

    // INSERT with explicit column list ... RETURNING id, name
    let r2 = engine.execute(
        "INSERT INTO users (name, age, role) VALUES ('bob', 25, 'user') RETURNING id, name",
    );
    assert!(r2.ok, "{}", r2.message);
    assert_eq!(r2.columns, vec!["id", "name"]);
    assert_eq!(r2.rows, vec![vec!["2", "bob"]]);

    // INSERT ... RETURNING with scalar expression and alias
    let r3 = engine.execute(
        "INSERT INTO users VALUES ('carol', 28, 'user') RETURNING id, UPPER(name) AS uname",
    );
    assert!(r3.ok, "{}", r3.message);
    assert_eq!(r3.columns, vec!["id", "uname"]);
    assert_eq!(r3.rows, vec![vec!["3", "CAROL"]]);

    // UPDATE ... WHERE ... RETURNING *
    let u1 = engine.execute("UPDATE users SET role = 'member' WHERE age < 30 RETURNING *");
    assert!(u1.ok, "{}", u1.message);
    assert_eq!(u1.columns, vec!["id", "name", "age", "role"]);
    assert_eq!(
        u1.rows,
        vec![
            vec!["2", "bob", "25", "member"],
            vec!["3", "carol", "28", "member"],
        ]
    );

    // UPDATE ... RETURNING specific columns
    let u2 = engine.execute("UPDATE users SET age = 31 WHERE name = 'alice' RETURNING id, age");
    assert!(u2.ok, "{}", u2.message);
    assert_eq!(u2.columns, vec!["id", "age"]);
    assert_eq!(u2.rows, vec![vec!["1", "31"]]);

    // UPDATE matching 0 rows still returns projected columns and empty rows
    let u3 = engine.execute("UPDATE users SET age = 99 WHERE name = 'nobody' RETURNING id, name");
    assert!(u3.ok, "{}", u3.message);
    assert_eq!(u3.columns, vec!["id", "name"]);
    assert!(u3.rows.is_empty());

    // DELETE ... WHERE ... RETURNING *
    let d1 = engine.execute("DELETE FROM users WHERE name = 'bob' RETURNING *");
    assert!(d1.ok, "{}", d1.message);
    assert_eq!(d1.columns, vec!["id", "name", "age", "role"]);
    assert_eq!(d1.rows, vec![vec!["2", "bob", "25", "member"]]);

    // DELETE ... RETURNING specific columns
    let d2 = engine.execute("DELETE FROM users WHERE age < 30 RETURNING id, name");
    assert!(d2.ok, "{}", d2.message);
    assert_eq!(d2.columns, vec!["id", "name"]);
    assert_eq!(d2.rows, vec![vec!["3", "carol"]]);

    // DELETE matching 0 rows
    let d3 = engine.execute("DELETE FROM users WHERE name = 'nobody' RETURNING *");
    assert!(d3.ok, "{}", d3.message);
    assert_eq!(d3.columns, vec!["id", "name", "age", "role"]);
    assert!(d3.rows.is_empty());

    // Verify only alice remains
    let sel = engine.execute("SELECT id, name, age, role FROM users");
    assert!(sel.ok);
    assert_eq!(sel.rows, vec![vec!["1", "alice", "31", "admin"]]);

    // Reopen and verify WAL replay with RETURNING statements
    drop(engine);
    let reopened = LunaEngine::open(&db_path).unwrap();
    let sel2 = reopened.execute("SELECT id, name, age, role FROM users");
    assert!(sel2.ok);
    assert_eq!(sel2.rows, vec![vec!["1", "alice", "31", "admin"]]);
}

#[test]
fn test_returning_on_conflict_and_error_atomicity() {
    let db_path = temp_db_path("conflict_err");
    let engine = LunaEngine::open(&db_path).unwrap();

    assert!(engine.execute("CREATE TABLE kv (k TEXT UNIQUE, v TEXT)").ok);

    let r1 = engine.execute("INSERT INTO kv VALUES ('a', '1') RETURNING *");
    assert!(r1.ok, "{}", r1.message);
    assert_eq!(r1.rows, vec![vec!["1", "a", "1"]]);

    // ON CONFLICT DO UPDATE ... RETURNING *
    let r2 = engine.execute(
        "INSERT INTO kv VALUES ('a', '2') ON CONFLICT (k) DO UPDATE SET v = '2' RETURNING id, k, v",
    );
    assert!(r2.ok, "{}", r2.message);
    assert_eq!(r2.columns, vec!["id", "k", "v"]);
    assert_eq!(r2.rows, vec![vec!["1", "a", "2"]]);

    // Invalid RETURNING column must not mutate table
    let bad_ins = engine.execute("INSERT INTO kv VALUES ('b', '3') RETURNING nope");
    assert!(!bad_ins.ok);
    let bad_upd = engine.execute("UPDATE kv SET v = '999' WHERE k = 'a' RETURNING nope");
    assert!(!bad_upd.ok);
    let bad_del = engine.execute("DELETE FROM kv WHERE k = 'a' RETURNING nope");
    assert!(!bad_del.ok);
    let empty_ret = engine.execute("INSERT INTO kv VALUES ('c', '4') RETURNING");
    assert!(!empty_ret.ok);

    // Table state is unchanged
    let sel = engine.execute("SELECT k, v FROM kv");
    assert!(sel.ok);
    assert_eq!(sel.rows, vec![vec!["a", "2"]]);
}
