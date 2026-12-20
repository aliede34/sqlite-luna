use luna_core::LunaEngine;

#[test]
fn test_json_extract_set_keys_in_select_and_update() {
    let dir = std::env::temp_dir().join(format!(
        "luna_json_funcs_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("test.db");
    let engine = LunaEngine::open(&db_path).expect("open db");

    let res = engine.execute("CREATE TABLE docs (title TEXT, meta TEXT)");
    assert!(res.ok, "CREATE TABLE failed: {}", res.message);

    let res = engine.execute(
        r#"INSERT INTO docs (title, meta) VALUES ('doc1', '{"name":"Alice","age":30,"nested":{"role":"user"},"tags":["rust","db"]}')"#,
    );
    assert!(res.ok, "INSERT 1 failed: {}", res.message);

    let res = engine.execute(
        r#"INSERT INTO docs (title, meta) VALUES ('doc2', '{"name":"Bob","active":false}')"#,
    );
    assert!(res.ok, "INSERT 2 failed: {}", res.message);

    // JSON_EXTRACT with plain key, $.key, nested path, array index, and missing key
    let res = engine.execute(
        "SELECT JSON_EXTRACT(meta, 'name') AS n, JSON_EXTRACT(meta, '$.age') AS a, JSON_EXTRACT(meta, '$.nested.role') AS r, JSON_EXTRACT(meta, '$.tags[1]') AS t, JSON_EXTRACT(meta, 'missing') AS m FROM docs WHERE title = 'doc1'",
    );
    assert!(res.ok, "SELECT JSON_EXTRACT failed: {}", res.message);
    assert_eq!(res.rows.len(), 1);
    assert_eq!(res.rows[0], vec!["Alice", "30", "user", "db", ""]);

    // JSON_KEYS
    let res = engine.execute("SELECT JSON_KEYS(meta) FROM docs WHERE title = 'doc2'");
    assert!(res.ok, "SELECT JSON_KEYS failed: {}", res.message);
    assert_eq!(res.rows.len(), 1);
    assert_eq!(res.rows[0][0], r#"["name","active"]"#);

    // JSON_SET in SELECT (non-mutating) and nested with JSON_EXTRACT
    let res = engine.execute(
        "SELECT JSON_EXTRACT(JSON_SET(meta, 'city', 'Istanbul'), 'city') FROM docs WHERE title = 'doc2'",
    );
    assert!(res.ok, "SELECT nested JSON_SET failed: {}", res.message);
    assert_eq!(res.rows.len(), 1);
    assert_eq!(res.rows[0][0], "Istanbul");

    // JSON_SET in UPDATE ... SET col = JSON_SET(...)
    let res = engine.execute(
        "UPDATE docs SET meta = JSON_SET(meta, 'age', 31) WHERE title = 'doc1'",
    );
    assert!(res.ok, "UPDATE JSON_SET failed: {}", res.message);

    let res = engine.execute(
        "UPDATE docs SET meta = JSON_SET(meta, 'city', 'Ankara') WHERE title = 'doc1'",
    );
    assert!(res.ok, "UPDATE JSON_SET add key failed: {}", res.message);

    let res = engine.execute(
        "SELECT JSON_EXTRACT(meta, 'age'), JSON_EXTRACT(meta, 'city'), JSON_KEYS(meta) FROM docs WHERE title = 'doc1'",
    );
    assert!(res.ok, "SELECT after UPDATE failed: {}", res.message);
    assert_eq!(res.rows.len(), 1);
    assert_eq!(res.rows[0][0], "31");
    assert_eq!(res.rows[0][1], "Ankara");
    assert_eq!(res.rows[0][2], r#"["name","age","nested","tags","city"]"#);
}
