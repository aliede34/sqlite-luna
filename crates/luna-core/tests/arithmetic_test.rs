use luna_core::LunaEngine;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

fn temp_engine(tag: &str) -> (LunaEngine, PathBuf) {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = std::env::temp_dir().join(format!("luna_arith_{}_{}.db", tag, nanos));
    let eng = LunaEngine::open(&path).expect("open temp db");
    (eng, path)
}

fn cleanup(path: &Path) {
    let _ = std::fs::remove_file(path);
    let _ = std::fs::remove_file(format!("{}.wal", path.display()));
    let _ = std::fs::remove_file(format!("{}.wal.pages", path.display()));
    let _ = std::fs::remove_file(format!("{}.lock", path.display()));
}

#[test]
fn test_select_arithmetic_projections_precedence_and_aliases() {
    let (eng, path) = temp_engine("select");
    assert!(
        eng.execute("CREATE TABLE items (name TEXT, price TEXT, qty TEXT, score TEXT)")
            .ok
    );
    assert!(
        eng.execute("INSERT INTO items VALUES ('apple', '2.5', '4', '80')")
            .ok
    );
    assert!(
        eng.execute("INSERT INTO items VALUES ('banana', '1.25', '8', '50')")
            .ok
    );

    let res = eng.execute(
        "SELECT name, price * qty AS total, score + 10 AS boosted, score - 5, score / 2 FROM items ORDER BY id ASC",
    );
    assert!(res.ok, "SELECT arithmetic failed: {}", res.message);
    assert_eq!(
        res.columns,
        vec!["name", "total", "boosted", "score - 5", "score / 2"]
    );
    assert_eq!(res.rows.len(), 2);
    assert_eq!(res.rows[0], vec!["apple", "10", "90", "75", "40"]);
    assert_eq!(res.rows[1], vec!["banana", "10", "60", "45", "25"]);

    // Precedence, parentheses, left-to-right associativity, unary minus, and scalar function nesting
    let prec = eng.execute(
        "SELECT 10 + 2 * 3 AS p1, (10 + 2) * 3 AS p2, 10 - 3 - 2 AS p3, 20 / 4 / 2 AS p4, -price AS neg, ROUND(price * 1.1, 2) AS taxed FROM items WHERE name = 'apple'",
    );
    assert!(prec.ok, "Precedence SELECT failed: {}", prec.message);
    assert_eq!(prec.rows.len(), 1);
    assert_eq!(prec.rows[0], vec!["16", "36", "5", "2.5", "-2.5", "2.75"]);

    drop(eng);
    cleanup(&path);
}

#[test]
fn test_update_set_arithmetic_expressions() {
    let (eng, path) = temp_engine("update");
    assert!(
        eng.execute("CREATE TABLE stock (name TEXT, qty TEXT, score TEXT)")
            .ok
    );
    assert!(
        eng.execute("INSERT INTO stock VALUES ('widget', '10', '20')")
            .ok
    );
    assert!(
        eng.execute("INSERT INTO stock VALUES ('gadget', '5', '40')")
            .ok
    );

    let u1 = eng.execute("UPDATE stock SET qty = qty - 1 WHERE name = 'widget'");
    assert!(u1.ok, "UPDATE decrement failed: {}", u1.message);

    let u2 = eng.execute("UPDATE stock SET score = score + 5");
    assert!(u2.ok, "UPDATE increment failed: {}", u2.message);

    let u3 = eng.execute("UPDATE stock SET qty = qty * 2 WHERE name = 'gadget'");
    assert!(u3.ok, "UPDATE multiply failed: {}", u3.message);

    let u4 = eng.execute("UPDATE stock SET score = (score + 15) / 2 WHERE name = 'widget'");
    assert!(u4.ok, "UPDATE compound expr failed: {}", u4.message);

    let sel = eng.execute("SELECT name, qty, score FROM stock ORDER BY id ASC");
    assert!(sel.ok);
    assert_eq!(sel.rows[0], vec!["widget", "9", "20"]);
    assert_eq!(sel.rows[1], vec!["gadget", "10", "45"]);

    // Unknown column in UPDATE arithmetic expression returns error cleanly
    let bad = eng.execute("UPDATE stock SET qty = missing_col + 1 WHERE name = 'widget'");
    assert!(!bad.ok);

    drop(eng);
    cleanup(&path);
}

#[test]
fn test_arithmetic_division_by_zero_and_non_finite_safety() {
    let (eng, path) = temp_engine("divzero");
    assert!(
        eng.execute("CREATE TABLE nums (label TEXT, a TEXT, b TEXT)")
            .ok
    );
    assert!(
        eng.execute("INSERT INTO nums VALUES ('zero', '10', '0')")
            .ok
    );

    let res = eng.execute(
        "SELECT a / 0 AS d1, a / b AS d2, 1e308 * 10 AS ovf, label + 1 AS non_num FROM nums",
    );
    assert!(
        res.ok,
        "Div-by-zero SELECT should not fail: {}",
        res.message
    );
    assert_eq!(res.rows.len(), 1);
    assert_eq!(res.rows[0], vec!["", "", "", ""]);

    let upd = eng.execute("UPDATE nums SET a = a / 0 WHERE label = 'zero'");
    assert!(
        upd.ok,
        "Div-by-zero UPDATE should not panic: {}",
        upd.message
    );
    let check = eng.execute("SELECT a FROM nums WHERE label = 'zero'");
    assert!(check.ok);
    assert_eq!(check.rows[0], vec![""]);

    drop(eng);
    cleanup(&path);
}
