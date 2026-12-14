use std::collections::{BTreeMap, HashMap};
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Instant;

fn split_sql_values(raw: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut in_sq = false;
    let mut in_dq = false;
    let mut depth_br = 0i32;
    let mut depth_brace = 0i32;

    for ch in raw.chars() {
        match ch {
            '\'' if !in_dq => {
                in_sq = !in_sq;
                cur.push(ch);
            }
            '"' if !in_sq => {
                in_dq = !in_dq;
                cur.push(ch);
            }
            '[' if !in_sq && !in_dq => {
                depth_br += 1;
                cur.push(ch);
            }
            ']' if !in_sq && !in_dq => {
                depth_br = (depth_br - 1).max(0);
                cur.push(ch);
            }
            '{' if !in_sq && !in_dq => {
                depth_brace += 1;
                cur.push(ch);
            }
            '}' if !in_sq && !in_dq => {
                depth_brace = (depth_brace - 1).max(0);
                cur.push(ch);
            }
            ',' if !in_sq && !in_dq && depth_br == 0 && depth_brace == 0 => {
                out.push(unquote_sql_val(cur.trim()));
                cur.clear();
            }
            _ => cur.push(ch),
        }
    }
    if !cur.trim().is_empty() {
        out.push(unquote_sql_val(cur.trim()));
    }
    out
}

fn unquote_sql_val(s: &str) -> String {
    let s = s.trim();
    if let Some(inner) = s.strip_prefix('\'').and_then(|x| x.strip_suffix('\'')) {
        inner.replace("''", "'")
    } else if let Some(inner) = s.strip_prefix('"').and_then(|x| x.strip_suffix('"')) {
        inner.to_string()
    } else {
        s.to_string()
    }
}

fn split_sql_statements(raw: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut in_sq = false;
    let mut in_dq = false;
    let mut depth_br = 0i32;
    let mut depth_brace = 0i32;
    let mut escaped = false;

    for ch in raw.chars() {
        if escaped {
            cur.push(ch);
            escaped = false;
            continue;
        }
        match ch {
            '\\' if in_sq || in_dq => {
                escaped = true;
                cur.push(ch);
            }
            '\'' if !in_dq => {
                in_sq = !in_sq;
                cur.push(ch);
            }
            '"' if !in_sq => {
                in_dq = !in_dq;
                cur.push(ch);
            }
            '[' if !in_sq && !in_dq => {
                depth_br += 1;
                cur.push(ch);
            }
            ']' if !in_sq && !in_dq => {
                depth_br = (depth_br - 1).max(0);
                cur.push(ch);
            }
            '{' if !in_sq && !in_dq => {
                depth_brace += 1;
                cur.push(ch);
            }
            '}' if !in_sq && !in_dq => {
                depth_brace = (depth_brace - 1).max(0);
                cur.push(ch);
            }
            ';' if !in_sq && !in_dq && depth_br == 0 && depth_brace == 0 => {
                let t = cur.trim();
                if !t.is_empty() {
                    out.push(t.to_string());
                }
                cur.clear();
            }
            _ => cur.push(ch),
        }
    }
    let t = cur.trim();
    if !t.is_empty() {
        out.push(t.to_string());
    }
    out
}

fn find_keyword_outside_quotes(haystack: &str, kw_upper: &str) -> Option<usize> {
    let upper = haystack.to_ascii_uppercase();
    let bytes = haystack.as_bytes();
    let kw_len = kw_upper.len();
    let mut in_sq = false;
    let mut in_dq = false;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' && !in_dq {
            in_sq = !in_sq;
        } else if b == b'"' && !in_sq {
            in_dq = !in_dq;
        } else if !in_sq
            && !in_dq
            && i + kw_len <= upper.len()
            && &upper.as_bytes()[i..i + kw_len] == kw_upper.as_bytes()
        {
            return Some(i);
        }
        i += 1;
    }
    None
}

fn find_char_outside_quotes(haystack: &str, target: char) -> Option<usize> {
    let mut in_sq = false;
    let mut in_dq = false;
    for (i, ch) in haystack.char_indices() {
        if ch == '\'' && !in_dq {
            in_sq = !in_sq;
        } else if ch == '"' && !in_sq {
            in_dq = !in_dq;
        } else if !in_sq && !in_dq && ch == target {
            return Some(i);
        }
    }
    None
}

enum WhereClause {
    Id(u64),
    ColEq {
        col_idx: usize,
        val: String,
    },
    JsonEq {
        col_idx: usize,
        key: String,
        val: String,
    },
}

fn parse_where_clause(cond: &str, table: &Table) -> Result<WhereClause, String> {
    let cond = cond.trim();
    let Some(eq_idx) = find_char_outside_quotes(cond, '=') else {
        return Err(format!("Invalid WHERE clause (expected '='): {}", cond));
    };
    let lhs = cond[..eq_idx].trim();
    let rhs_raw = cond[eq_idx + 1..].trim();
    if lhs.is_empty() || rhs_raw.is_empty() {
        return Err(format!("Invalid WHERE clause: {}", cond));
    }
    let val = unquote_sql_val(rhs_raw);
    if let Some(arrow_idx) = lhs.find("->>") {
        let col_name = lhs[..arrow_idx].trim();
        let key_raw = lhs[arrow_idx + 3..].trim();
        if col_name.is_empty() || key_raw.is_empty() {
            return Err(format!("Invalid JSON WHERE clause: {}", cond));
        }
        let key = unquote_sql_val(key_raw);
        let col_idx = table
            .columns
            .iter()
            .position(|c| c.eq_ignore_ascii_case(col_name))
            .ok_or_else(|| format!("Column '{}' not found in '{}'", col_name, table.name))?;
        Ok(WhereClause::JsonEq { col_idx, key, val })
    } else if lhs.eq_ignore_ascii_case("id") {
        let id = val
            .parse::<u64>()
            .map_err(|_| format!("Invalid id value '{}' in WHERE clause", rhs_raw))?;
        Ok(WhereClause::Id(id))
    } else {
        let col_idx = table
            .columns
            .iter()
            .position(|c| c.eq_ignore_ascii_case(lhs))
            .ok_or_else(|| format!("Column '{}' not found in '{}'", lhs, table.name))?;
        Ok(WhereClause::ColEq { col_idx, val })
    }
}

fn matches_where(clause: Option<&WhereClause>, id: u64, row: &[String]) -> bool {
    match clause {
        None => true,
        Some(WhereClause::Id(target_id)) => id == *target_id,
        Some(WhereClause::ColEq { col_idx, val }) => {
            row.get(*col_idx).map(|c| c == val).unwrap_or(false)
        }
        Some(WhereClause::JsonEq { col_idx, key, val }) => {
            row.get(*col_idx)
                .and_then(|cell| extract_json_field(cell, key))
                .as_deref()
                == Some(val.as_str())
        }
    }
}

fn parse_vec(s: &str) -> Option<Vec<f64>> {
    let inner = s.trim().trim_start_matches('[').trim_end_matches(']');
    let vals: Vec<f64> = inner
        .split(',')
        .filter_map(|x| x.trim().parse::<f64>().ok())
        .collect();
    if vals.is_empty() {
        None
    } else {
        Some(vals)
    }
}

fn cosine_sim(a: &[f64], b: &[f64]) -> f64 {
    let n = a.len().min(b.len());
    if n == 0 {
        return 0.0;
    }
    let (mut dot, mut na, mut nb) = (0.0, 0.0, 0.0);
    for i in 0..n {
        dot += a[i] * b[i];
        na += a[i] * a[i];
        nb += b[i] * b[i];
    }
    let denom = na.sqrt() * nb.sqrt();
    if denom == 0.0 {
        0.0
    } else {
        dot / denom
    }
}

fn wal_xor_hex(data: &[u8], key: &[u8]) -> String {
    let mut out = String::with_capacity(data.len() * 2 + 4);
    out.push_str("ENC:");
    for (i, b) in data.iter().enumerate() {
        let enc = b ^ key[i % key.len()];
        out.push_str(&format!("{:02x}", enc));
    }
    out
}

fn wal_unhex_xor(line: &str, key: &[u8]) -> Option<String> {
    let hex = line.strip_prefix("ENC:")?;
    if hex.len() % 2 != 0 {
        return None;
    }
    let mut bytes = Vec::with_capacity(hex.len() / 2);
    for i in (0..hex.len()).step_by(2) {
        let b = u8::from_str_radix(&hex[i..i + 2], 16).ok()?;
        bytes.push(b ^ key[(i / 2) % key.len()]);
    }
    String::from_utf8(bytes).ok()
}

fn extract_json_field(json_str: &str, key: &str) -> Option<String> {
    let needle = format!("\"{}\"", key);
    let idx = json_str.find(&needle)?;
    let after_key = json_str[idx + needle.len()..].trim_start();
    let after_colon = after_key.strip_prefix(':')?.trim_start();
    if let Some(rest) = after_colon.strip_prefix('"') {
        let end = rest.find('"')?;
        Some(rest[..end].to_string())
    } else {
        let end = after_colon.find([',', '}']).unwrap_or(after_colon.len());
        Some(after_colon[..end].trim().to_string())
    }
}

#[derive(Debug, Clone)]
pub struct Table {
    pub name: String,
    pub columns: Vec<String>,
    pub rows: BTreeMap<u64, Vec<String>>,
    pub next_id: u64,
}

#[derive(Debug, Clone)]
pub struct EngineStats {
    pub db_path: String,
    pub table_count: usize,
    pub total_rows: usize,
    pub oltp_queries: u64,
    pub olap_queries: u64,
    pub wal_writes: u64,
}

#[derive(Debug, Clone)]
pub struct QueryLogEntry {
    pub sql: String,
    pub engine_core: String,
    pub elapsed_us: u128,
    pub ok: bool,
    pub message: String,
}

/// Dual-Core Embedded Database Engine:
/// - Core 1 (OLTP): Fast transactional reads/writes + WAL persistence
/// - Core 2 (OLAP/Analytics): Parallel scans, aggregations, and stats
pub struct LunaEngine {
    db_path: PathBuf,
    wal_path: PathBuf,
    tables: Arc<RwLock<HashMap<String, Table>>>,
    wal_lock: Arc<Mutex<()>>,
    history: Arc<Mutex<Vec<QueryLogEntry>>>,
    oltp_queries: AtomicU64,
    olap_queries: AtomicU64,
    wal_writes: AtomicU64,
}

#[derive(Debug, Clone)]
pub struct QueryResult {
    pub ok: bool,
    pub engine_core: &'static str,
    pub elapsed_us: u128,
    pub columns: Vec<String>,
    pub rows: Vec<Vec<String>>,
    pub message: String,
}

impl LunaEngine {
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, String> {
        let db_path = path.as_ref().to_path_buf();
        let wal_path = PathBuf::from(format!("{}.wal", db_path.display()));

        let engine = Self {
            db_path,
            wal_path,
            tables: Arc::new(RwLock::new(HashMap::new())),
            wal_lock: Arc::new(Mutex::new(())),
            history: Arc::new(Mutex::new(Vec::new())),
            oltp_queries: AtomicU64::new(0),
            olap_queries: AtomicU64::new(0),
            wal_writes: AtomicU64::new(0),
        };
        engine.replay_wal()?;
        Ok(engine)
    }

    pub fn get_history(&self) -> Vec<QueryLogEntry> {
        self.history
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    fn replay_wal(&self) -> Result<(), String> {
        if !self.wal_path.exists() {
            return Ok(());
        }
        let file = File::open(&self.wal_path).map_err(|e| e.to_string())?;
        let reader = BufReader::new(file);
        let db_key = std::env::var("LUNA_DB_KEY").ok().filter(|k| !k.is_empty());
        for line in reader.lines() {
            let line = line.map_err(|e| e.to_string())?;
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let decoded = if trimmed.starts_with("ENC:") {
                match &db_key {
                    Some(k) => wal_unhex_xor(trimmed, k.as_bytes())
                        .ok_or_else(|| "Failed to decrypt WAL (wrong LUNA_DB_KEY)".to_string())?,
                    None => return Err("Encrypted WAL requires LUNA_DB_KEY".into()),
                }
            } else {
                trimmed.to_string()
            };
            let _ = self.execute_internal(&decoded, false);
        }
        Ok(())
    }

    fn append_wal(&self, sql: &str) -> Result<(), String> {
        if sql.contains('\n') || sql.contains('\r') {
            return Err("WAL injection prevented: newlines not allowed in single-line WAL".into());
        }
        let _guard = self.wal_lock.lock().map_err(|e| e.to_string())?;
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.wal_path)
            .map_err(|e| e.to_string())?;
        let mut writer = BufWriter::with_capacity(64 * 1024, file);
        if let Ok(k) = std::env::var("LUNA_DB_KEY") {
            if !k.is_empty() {
                let enc = wal_xor_hex(sql.as_bytes(), k.as_bytes());
                writeln!(writer, "{}", enc).map_err(|e| e.to_string())?;
            } else {
                writeln!(writer, "{}", sql).map_err(|e| e.to_string())?;
            }
        } else {
            writeln!(writer, "{}", sql).map_err(|e| e.to_string())?;
        }
        writer.flush().map_err(|e| e.to_string())?;
        self.wal_writes.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    pub fn stats(&self) -> EngineStats {
        let tables = self.tables.read().unwrap();
        let total_rows = tables.values().map(|t| t.rows.len()).sum();
        EngineStats {
            db_path: self.db_path.display().to_string(),
            table_count: tables.len(),
            total_rows,
            oltp_queries: self.oltp_queries.load(Ordering::Relaxed),
            olap_queries: self.olap_queries.load(Ordering::Relaxed),
            wal_writes: self.wal_writes.load(Ordering::Relaxed),
        }
    }

    pub fn list_tables(&self) -> Vec<(String, Vec<String>, usize)> {
        let tables = self.tables.read().unwrap();
        let mut out: Vec<_> = tables
            .values()
            .map(|t| (t.name.clone(), t.columns.clone(), t.rows.len()))
            .collect();
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }

    fn record_history(&self, sql: &str, res: &QueryResult) {
        if let Ok(mut hist) = self.history.lock() {
            if hist.len() >= 50 {
                hist.remove(0);
            }
            hist.push(QueryLogEntry {
                sql: sql.trim().to_string(),
                engine_core: res.engine_core.to_string(),
                elapsed_us: res.elapsed_us,
                ok: res.ok,
                message: res.message.clone(),
            });
        }
    }

    pub fn execute(&self, sql: &str) -> QueryResult {
        let res = self.execute_internal(sql, true);
        self.record_history(sql, &res);
        res
    }

    pub fn execute_batch(&self, sql_batch: &str) -> QueryResult {
        let start = Instant::now();
        let stmts = split_sql_statements(sql_batch);

        if stmts.len() <= 1 {
            return self.execute(sql_batch);
        }

        let mut last_res = QueryResult {
            ok: true,
            engine_core: "OLTP-Core",
            elapsed_us: 0,
            columns: vec![],
            rows: vec![],
            message: String::new(),
        };
        let mut ok_count = 0usize;
        let mut wal_stmts: Vec<&str> = Vec::new();

        for stmt in &stmts {
            let u = stmt.to_ascii_uppercase();
            let is_wal_stmt = u.starts_with("CREATE ")
                || u.starts_with("INSERT ")
                || u.starts_with("@ID=")
                || u.starts_with("UPDATE ")
                || u.starts_with("DELETE ")
                || u.starts_with("DROP ");
            if is_wal_stmt && (stmt.contains('\n') || stmt.contains('\r')) {
                let err_res = QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: "WAL injection prevented: newlines not allowed in single-line WAL"
                        .into(),
                };
                self.record_history(sql_batch, &err_res);
                return err_res;
            }

            let r = self.execute_internal(stmt, false);
            if r.ok {
                ok_count += 1;
                if is_wal_stmt {
                    wal_stmts.push(stmt.as_str());
                }
            } else {
                last_res = r;
                last_res.elapsed_us = start.elapsed().as_micros();
                self.record_history(sql_batch, &last_res);
                return last_res;
            }
            last_res = r;
        }

        if !wal_stmts.is_empty() {
            let db_key = std::env::var("LUNA_DB_KEY").ok().filter(|k| !k.is_empty());
            if let Ok(_guard) = self.wal_lock.lock() {
                if let Ok(file) = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&self.wal_path)
                {
                    let mut writer = BufWriter::with_capacity(64 * 1024, file);
                    for stmt in &wal_stmts {
                        if let Some(ref k) = db_key {
                            let enc = wal_xor_hex(stmt.as_bytes(), k.as_bytes());
                            let _ = writeln!(writer, "{}", enc);
                        } else {
                            let _ = writeln!(writer, "{}", stmt);
                        }
                    }
                    let _ = writer.flush();
                    self.wal_writes.fetch_add(1, Ordering::Relaxed);
                }
            }
        }

        last_res.elapsed_us = start.elapsed().as_micros();
        last_res.message = format!(
            "Batch: {}/{} statement(s) executed. {}",
            ok_count,
            stmts.len(),
            last_res.message
        );
        self.record_history(sql_batch, &last_res);
        last_res
    }

    fn execute_internal(&self, sql: &str, write_wal: bool) -> QueryResult {
        let start = Instant::now();
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let upper = trimmed.to_ascii_uppercase();

        if upper.starts_with("VECTOR_SEARCH(") && trimmed.ends_with(')') {
            self.olap_queries.fetch_add(1, Ordering::Relaxed);
            let inner = &trimmed[14..trimmed.len() - 1];
            let parts: Vec<&str> = inner.splitn(2, ',').collect();
            if parts.len() < 2 {
                return QueryResult {
                    ok: false,
                    engine_core: "OLAP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: "Usage: VECTOR_SEARCH(table, '[0.1, 0.2, ...]', 5)".into(),
                };
            }
            let table_name = parts[0].trim();
            let rest = parts[1].trim();
            let (vec_str, top_k) = if let Some(rb) = rest.find(']') {
                let v = &rest[..=rb];
                let k = rest[rb + 1..]
                    .trim()
                    .trim_start_matches(',')
                    .trim()
                    .parse::<usize>()
                    .unwrap_or(5);
                (v.trim_matches('\'').trim_matches('"'), k)
            } else {
                (rest.trim_matches('\'').trim_matches('"'), 5)
            };
            let Some(qvec) = parse_vec(vec_str) else {
                return QueryResult {
                    ok: false,
                    engine_core: "OLAP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: "Invalid query vector.".into(),
                };
            };
            let tables = self.tables.read().unwrap_or_else(|e| e.into_inner());
            let Some(table) = tables.get(table_name) else {
                return QueryResult {
                    ok: false,
                    engine_core: "OLAP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("Table '{}' not found", table_name),
                };
            };
            let mut scored: Vec<(f64, u64, Vec<String>)> = Vec::new();
            for (id, vals) in &table.rows {
                let mut best_sim = -1.0f64;
                for cell in vals {
                    if let Some(v) = parse_vec(cell) {
                        let sim = cosine_sim(&qvec, &v);
                        if sim > best_sim {
                            best_sim = sim;
                        }
                    }
                }
                if best_sim >= -0.99 {
                    scored.push((best_sim, *id, vals.clone()));
                }
            }
            scored.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));
            scored.truncate(top_k);

            let mut cols = vec!["id".to_string(), "similarity".to_string()];
            cols.extend(table.columns.clone());
            let rows: Vec<Vec<String>> = scored
                .into_iter()
                .map(|(sim, id, vals)| {
                    let mut r = vec![id.to_string(), format!("{:.4}", sim)];
                    r.extend(vals);
                    r
                })
                .collect();
            let cnt = rows.len();
            return QueryResult {
                ok: true,
                engine_core: "OLAP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: cols,
                rows,
                message: format!("{} vector match(es) returned.", cnt),
            };
        }

        if upper == "COMPACT" || upper == "CHECKPOINT" {
            self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            let _guard = self.wal_lock.lock().unwrap_or_else(|e| e.into_inner());
            let tables = self.tables.read().unwrap_or_else(|e| e.into_inner());
            let tmp_path = PathBuf::from(format!("{}.tmp", self.wal_path.display()));
            let db_key = std::env::var("LUNA_DB_KEY").ok().filter(|k| !k.is_empty());
            let mut buf = String::new();
            let mut row_count = 0usize;
            for t in tables.values() {
                let create_line = format!("CREATE TABLE {} ({})", t.name, t.columns.join(", "));
                if let Some(ref k) = db_key {
                    buf.push_str(&wal_xor_hex(create_line.as_bytes(), k.as_bytes()));
                } else {
                    buf.push_str(&create_line);
                }
                buf.push('\n');
                for (id, vals) in &t.rows {
                    let quoted: Vec<String> = vals
                        .iter()
                        .map(|v| format!("'{}'", v.replace('\'', "''")))
                        .collect();
                    let insert_line = format!(
                        "@ID={} INSERT INTO {} VALUES ({})",
                        id,
                        t.name,
                        quoted.join(", ")
                    );
                    if let Some(ref k) = db_key {
                        buf.push_str(&wal_xor_hex(insert_line.as_bytes(), k.as_bytes()));
                    } else {
                        buf.push_str(&insert_line);
                    }
                    buf.push('\n');
                    row_count += 1;
                }
            }
            drop(tables);
            if let Ok(mut f) = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&tmp_path)
            {
                let _ = f.write_all(buf.as_bytes());
                let _ = f.sync_data();
                let _ = std::fs::rename(&tmp_path, &self.wal_path);
                self.wal_writes.fetch_add(1, Ordering::Relaxed);
            }
            return QueryResult {
                ok: true,
                engine_core: "OLTP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec![],
                rows: vec![],
                message: format!(
                    "Compacted WAL ({} live rows, {} bytes).",
                    row_count,
                    buf.len()
                ),
            };
        }

        if upper.starts_with("BACKUP ") {
            self.olap_queries.fetch_add(1, Ordering::Relaxed);
            let target = trimmed[7..].trim().trim_matches('\'').trim_matches('"');
            if target.is_empty() || target.contains("..") {
                return QueryResult {
                    ok: false,
                    engine_core: "OLAP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: "Invalid backup path.".into(),
                };
            }
            let _guard = self.wal_lock.lock().unwrap_or_else(|e| e.into_inner());
            let tables = self.tables.read().unwrap_or_else(|e| e.into_inner());
            let mut buf = String::new();
            let mut row_count = 0usize;
            for t in tables.values() {
                buf.push_str(&format!(
                    "CREATE TABLE {} ({})\n",
                    t.name,
                    t.columns.join(", ")
                ));
                for (id, vals) in &t.rows {
                    let quoted: Vec<String> = vals
                        .iter()
                        .map(|v| format!("'{}'", v.replace('\'', "''")))
                        .collect();
                    buf.push_str(&format!(
                        "@ID={} INSERT INTO {} VALUES ({})\n",
                        id,
                        t.name,
                        quoted.join(", ")
                    ));
                    row_count += 1;
                }
            }
            drop(tables);
            match OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(target)
            {
                Ok(mut f) => {
                    let _ = f.write_all(buf.as_bytes());
                    let _ = f.sync_data();
                    return QueryResult {
                        ok: true,
                        engine_core: "OLAP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("Backup saved to '{}' ({} rows).", target, row_count),
                    };
                }
                Err(e) => {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLAP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("Backup failed: {}", e),
                    };
                }
            }
        }

        if upper.starts_with("CREATE TABLE ") {
            self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            let rest = trimmed[13..].trim();
            let Some(paren_idx) = rest.find('(') else {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: "Syntax error: expected '(' in CREATE TABLE".into(),
                };
            };
            let table_name = rest[..paren_idx].trim().to_string();
            let cols_raw = rest[paren_idx + 1..].trim().trim_end_matches(')');
            let columns: Vec<String> = cols_raw
                .split(',')
                .map(|c| c.split_whitespace().next().unwrap_or("").to_string())
                .filter(|c| !c.is_empty())
                .collect();

            let mut tables = self.tables.write().unwrap();
            if tables.contains_key(&table_name) {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("Table '{}' already exists", table_name),
                };
            }
            tables.insert(
                table_name.clone(),
                Table {
                    name: table_name.clone(),
                    columns,
                    rows: BTreeMap::new(),
                    next_id: 1,
                },
            );
            drop(tables);
            if write_wal {
                let _ = self.append_wal(trimmed);
            }
            return QueryResult {
                ok: true,
                engine_core: "OLTP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec![],
                rows: vec![],
                message: format!("Table '{}' created.", table_name),
            };
        }

        if upper.starts_with("INSERT INTO ") || upper.starts_with("@ID=") {
            self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            let (explicit_id, insert_sql) = if upper.starts_with("@ID=") {
                let after_at = &trimmed[4..];
                let Some(ws_idx) = after_at.find(char::is_whitespace) else {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: "Syntax error: invalid @ID prefix".into(),
                    };
                };
                let Ok(parsed_id) = after_at[..ws_idx].parse::<u64>() else {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: "Syntax error: invalid @ID number".into(),
                    };
                };
                let rest_sql = after_at[ws_idx..].trim();
                if !rest_sql.to_ascii_uppercase().starts_with("INSERT INTO ") {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: "Syntax error: @ID must precede INSERT INTO".into(),
                    };
                }
                (Some(parsed_id), rest_sql)
            } else {
                (None, trimmed)
            };

            let rest = insert_sql[12..].trim();
            let Some(val_idx) = find_keyword_outside_quotes(rest, "VALUES") else {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: "Syntax error: expected VALUES".into(),
                };
            };
            let before_values = rest[..val_idx].trim();
            let (table_name, target_cols) = if let Some(paren_idx) = before_values.find('(') {
                let tname = before_values[..paren_idx].trim().to_string();
                let cols_raw = before_values[paren_idx + 1..].trim().trim_end_matches(')');
                let cols: Vec<String> = cols_raw
                    .split(',')
                    .map(|c| c.trim().to_string())
                    .filter(|c| !c.is_empty())
                    .collect();
                (tname, Some(cols))
            } else {
                (before_values.to_string(), None)
            };

            let vals_part = rest[val_idx + 6..].trim();
            let vals_raw = vals_part
                .strip_prefix('(')
                .and_then(|s| s.strip_suffix(')'))
                .unwrap_or(vals_part);
            let values = split_sql_values(vals_raw);

            let mut tables = self.tables.write().unwrap();
            let Some(table) = tables.get_mut(&table_name) else {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("Table '{}' not found", table_name),
                };
            };

            let row_values = if let Some(tcols) = target_cols {
                if tcols.len() != values.len() {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!(
                            "Column count ({}) does not match value count ({})",
                            tcols.len(),
                            values.len()
                        ),
                    };
                }
                let mut mapped = vec![String::new(); table.columns.len()];
                for (cname, val) in tcols.iter().zip(values) {
                    let Some(cidx) = table
                        .columns
                        .iter()
                        .position(|c| c.eq_ignore_ascii_case(cname))
                    else {
                        return QueryResult {
                            ok: false,
                            engine_core: "OLTP-Core",
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: format!("Column '{}' not found in '{}'", cname, table_name),
                        };
                    };
                    mapped[cidx] = val;
                }
                mapped
            } else {
                values
            };

            let id = if let Some(eid) = explicit_id {
                table.next_id = table.next_id.max(eid + 1);
                eid
            } else {
                let nid = table.next_id;
                table.next_id += 1;
                nid
            };
            table.rows.insert(id, row_values);
            drop(tables);
            if write_wal {
                let _ = self.append_wal(trimmed);
            }
            return QueryResult {
                ok: true,
                engine_core: "OLTP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec![],
                rows: vec![],
                message: format!("Inserted row id={} into '{}'.", id, table_name),
            };
        }

        if upper.starts_with("SELECT ") {
            let is_olap = upper.contains("COUNT(")
                || upper.contains("SUM(")
                || upper.contains("AVG(")
                || upper.contains("MIN(")
                || upper.contains("MAX(");
            if is_olap {
                self.olap_queries.fetch_add(1, Ordering::Relaxed);
            } else {
                self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            }
            let engine_core = if is_olap { "OLAP-Core" } else { "OLTP-Core" };

            let Some(from_idx) = find_keyword_outside_quotes(trimmed, " FROM ") else {
                return QueryResult {
                    ok: false,
                    engine_core,
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: "Syntax error: expected FROM".into(),
                };
            };
            let select_expr = trimmed[7..from_idx].trim();
            let after_from_raw = trimmed[from_idx + 6..].trim();

            let where_pos = find_keyword_outside_quotes(after_from_raw, " WHERE ");
            let order_pos = find_keyword_outside_quotes(after_from_raw, " ORDER BY ");
            let limit_pos = find_keyword_outside_quotes(after_from_raw, " LIMIT ");
            let offset_pos = find_keyword_outside_quotes(after_from_raw, " OFFSET ");

            let mut clause_starts: Vec<usize> = [where_pos, order_pos, limit_pos, offset_pos]
                .into_iter()
                .flatten()
                .collect();
            clause_starts.sort_unstable();

            let next_clause_end = |pos: usize| -> usize {
                clause_starts
                    .iter()
                    .copied()
                    .find(|&s| s > pos)
                    .unwrap_or(after_from_raw.len())
            };

            let table_end = clause_starts
                .first()
                .copied()
                .unwrap_or(after_from_raw.len());
            let table_name = after_from_raw[..table_end].trim().to_string();

            let where_str = where_pos.map(|p| after_from_raw[p + 7..next_clause_end(p)].trim());
            let order_str = order_pos.map(|p| after_from_raw[p + 10..next_clause_end(p)].trim());
            let limit_str = limit_pos.map(|p| after_from_raw[p + 7..next_clause_end(p)].trim());
            let offset_str = offset_pos.map(|p| after_from_raw[p + 8..next_clause_end(p)].trim());

            let limit_n = match limit_str {
                Some(s) => match s.parse::<usize>() {
                    Ok(n) => Some(n),
                    Err(_) => {
                        return QueryResult {
                            ok: false,
                            engine_core,
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: format!("Invalid LIMIT value: '{}'", s),
                        };
                    }
                },
                None => None,
            };

            let offset_m = match offset_str {
                Some(s) => match s.parse::<usize>() {
                    Ok(m) => Some(m),
                    Err(_) => {
                        return QueryResult {
                            ok: false,
                            engine_core,
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: format!("Invalid OFFSET value: '{}'", s),
                        };
                    }
                },
                None => None,
            };

            let tables = self.tables.read().unwrap();
            let Some(table) = tables.get(&table_name) else {
                return QueryResult {
                    ok: false,
                    engine_core,
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("Table '{}' not found", table_name),
                };
            };

            let where_clause = match where_str {
                Some(cond) => match parse_where_clause(cond, table) {
                    Ok(wc) => Some(wc),
                    Err(msg) => {
                        return QueryResult {
                            ok: false,
                            engine_core,
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: msg,
                        };
                    }
                },
                None => None,
            };

            let select_upper = select_expr.to_ascii_uppercase();
            if select_upper.starts_with("COUNT(") && select_upper.ends_with(')') {
                let count = table
                    .rows
                    .iter()
                    .filter(|(id, vals)| matches_where(where_clause.as_ref(), **id, vals))
                    .count();
                return QueryResult {
                    ok: true,
                    engine_core,
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec!["count".into()],
                    rows: vec![vec![count.to_string()]],
                    message: "1 row returned.".into(),
                };
            }

            if (select_upper.starts_with("SUM(")
                || select_upper.starts_with("AVG(")
                || select_upper.starts_with("MIN(")
                || select_upper.starts_with("MAX("))
                && select_upper.ends_with(')')
            {
                let func = &select_upper[..3];
                let agg_col = select_expr[4..select_expr.len() - 1].trim();
                let is_id = agg_col.eq_ignore_ascii_case("id");
                let col_idx = if is_id {
                    None
                } else {
                    match table
                        .columns
                        .iter()
                        .position(|c| c.eq_ignore_ascii_case(agg_col))
                    {
                        Some(idx) => Some(idx),
                        None => {
                            return QueryResult {
                                ok: false,
                                engine_core,
                                elapsed_us: start.elapsed().as_micros(),
                                columns: vec![],
                                rows: vec![],
                                message: format!(
                                    "Column '{}' not found in '{}'",
                                    agg_col, table_name
                                ),
                            };
                        }
                    }
                };

                let mut sum = 0.0f64;
                let mut count = 0usize;
                let mut min_num: Option<f64> = None;
                let mut max_num: Option<f64> = None;
                let mut min_str: Option<String> = None;
                let mut max_str: Option<String> = None;

                for (id, vals) in &table.rows {
                    if !matches_where(where_clause.as_ref(), *id, vals) {
                        continue;
                    }
                    let cell_str = if is_id {
                        id.to_string()
                    } else {
                        vals.get(col_idx.unwrap()).cloned().unwrap_or_default()
                    };
                    if let Ok(num) = cell_str.trim().parse::<f64>() {
                        sum += num;
                        count += 1;
                        min_num = Some(min_num.map_or(num, |m| m.min(num)));
                        max_num = Some(max_num.map_or(num, |m| m.max(num)));
                    } else if !cell_str.is_empty() {
                        min_str = Some(min_str.map_or_else(
                            || cell_str.clone(),
                            |m| if cell_str < m { cell_str.clone() } else { m },
                        ));
                        max_str = Some(max_str.map_or_else(
                            || cell_str.clone(),
                            |m| if cell_str > m { cell_str.clone() } else { m },
                        ));
                    }
                }

                let (out_col, out_val) = match func {
                    "SUM" => ("sum".to_string(), sum.to_string()),
                    "AVG" => (
                        "avg".to_string(),
                        if count == 0 {
                            "0".to_string()
                        } else {
                            (sum / count as f64).to_string()
                        },
                    ),
                    "MIN" => (
                        "min".to_string(),
                        min_num
                            .map(|n| n.to_string())
                            .or(min_str)
                            .unwrap_or_default(),
                    ),
                    "MAX" => (
                        "max".to_string(),
                        max_num
                            .map(|n| n.to_string())
                            .or(max_str)
                            .unwrap_or_default(),
                    ),
                    _ => unreachable!(),
                };

                return QueryResult {
                    ok: true,
                    engine_core,
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![out_col],
                    rows: vec![vec![out_val]],
                    message: "1 row returned.".into(),
                };
            }

            // Parse projection
            let proj_indices: Option<Vec<Option<usize>>> = if select_expr == "*" {
                None
            } else {
                let mut indices = Vec::new();
                for p in select_expr.split(',') {
                    let pname = p.trim();
                    if pname.eq_ignore_ascii_case("id") {
                        indices.push(None);
                    } else if let Some(idx) = table
                        .columns
                        .iter()
                        .position(|c| c.eq_ignore_ascii_case(pname))
                    {
                        indices.push(Some(idx));
                    } else {
                        return QueryResult {
                            ok: false,
                            engine_core,
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: format!("Column '{}' not found in '{}'", pname, table_name),
                        };
                    }
                }
                Some(indices)
            };

            // Parse ORDER BY
            let order_spec: Option<(Option<usize>, bool)> = if let Some(ord) = order_str {
                let parts: Vec<&str> = ord.split_whitespace().collect();
                if parts.is_empty() || parts.len() > 2 {
                    return QueryResult {
                        ok: false,
                        engine_core,
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("Invalid ORDER BY clause: '{}'", ord),
                    };
                }
                let desc = if parts.len() == 2 {
                    if parts[1].eq_ignore_ascii_case("DESC") {
                        true
                    } else if parts[1].eq_ignore_ascii_case("ASC") {
                        false
                    } else {
                        return QueryResult {
                            ok: false,
                            engine_core,
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: format!("Invalid ORDER BY direction: '{}'", parts[1]),
                        };
                    }
                } else {
                    false
                };
                if parts[0].eq_ignore_ascii_case("id") {
                    Some((None, desc))
                } else if let Some(idx) = table
                    .columns
                    .iter()
                    .position(|c| c.eq_ignore_ascii_case(parts[0]))
                {
                    Some((Some(idx), desc))
                } else {
                    return QueryResult {
                        ok: false,
                        engine_core,
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("Column '{}' not found in '{}'", parts[0], table_name),
                    };
                }
            } else {
                None
            };

            let cols = match &proj_indices {
                None => {
                    let mut c = vec!["id".to_string()];
                    c.extend(table.columns.clone());
                    c
                }
                Some(indices) => indices
                    .iter()
                    .map(|opt| match opt {
                        None => "id".to_string(),
                        Some(idx) => table.columns[*idx].clone(),
                    })
                    .collect(),
            };

            let mut matched_rows: Vec<(u64, &Vec<String>)> = table
                .rows
                .iter()
                .filter(|(id, vals)| matches_where(where_clause.as_ref(), **id, vals))
                .map(|(id, vals)| (*id, vals))
                .collect();

            if let Some((ord_col, desc)) = order_spec {
                matched_rows.sort_by(|a, b| {
                    let cmp = match ord_col {
                        None => a.0.cmp(&b.0),
                        Some(idx) => {
                            let va = a.1.get(idx).map(|s| s.as_str()).unwrap_or("");
                            let vb = b.1.get(idx).map(|s| s.as_str()).unwrap_or("");
                            match (va.trim().parse::<f64>(), vb.trim().parse::<f64>()) {
                                (Ok(na), Ok(nb)) => {
                                    na.partial_cmp(&nb).unwrap_or(std::cmp::Ordering::Equal)
                                }
                                _ => va.cmp(vb),
                            }
                        }
                    };
                    if desc {
                        cmp.reverse()
                    } else {
                        cmp
                    }
                });
            }

            let skip = offset_m.unwrap_or(0);
            let iter = matched_rows.into_iter().skip(skip);
            let rows: Vec<Vec<String>> = match limit_n {
                Some(lim) => iter
                    .take(lim)
                    .map(|(id, vals)| match &proj_indices {
                        None => {
                            let mut r = vec![id.to_string()];
                            r.extend(vals.clone());
                            r
                        }
                        Some(indices) => indices
                            .iter()
                            .map(|opt| match opt {
                                None => id.to_string(),
                                Some(idx) => vals.get(*idx).cloned().unwrap_or_default(),
                            })
                            .collect(),
                    })
                    .collect(),
                None => iter
                    .map(|(id, vals)| match &proj_indices {
                        None => {
                            let mut r = vec![id.to_string()];
                            r.extend(vals.clone());
                            r
                        }
                        Some(indices) => indices
                            .iter()
                            .map(|opt| match opt {
                                None => id.to_string(),
                                Some(idx) => vals.get(*idx).cloned().unwrap_or_default(),
                            })
                            .collect(),
                    })
                    .collect(),
            };

            let count = rows.len();
            return QueryResult {
                ok: true,
                engine_core,
                elapsed_us: start.elapsed().as_micros(),
                columns: cols,
                rows,
                message: format!("{} row(s) returned.", count),
            };
        }

        if upper == "SHOW TABLES" {
            self.olap_queries.fetch_add(1, Ordering::Relaxed);
            let list = self.list_tables();
            let rows = list
                .into_iter()
                .map(|(n, cols, cnt)| vec![n, cols.join(", "), cnt.to_string()])
                .collect();
            return QueryResult {
                ok: true,
                engine_core: "OLAP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec!["table".into(), "columns".into(), "rows".into()],
                rows,
                message: "OK".into(),
            };
        }

        if upper.starts_with("DELETE FROM ") {
            self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            let rest = trimmed[12..].trim();
            let (table_name, where_str) =
                if let Some(w_idx) = find_keyword_outside_quotes(rest, " WHERE ") {
                    (
                        rest[..w_idx].trim().to_string(),
                        Some(rest[w_idx + 7..].trim()),
                    )
                } else {
                    (rest.to_string(), None)
                };
            let mut tables = self.tables.write().unwrap();
            let Some(table) = tables.get_mut(&table_name) else {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("Table '{}' not found", table_name),
                };
            };
            let where_clause = match where_str {
                Some(cond) => match parse_where_clause(cond, table) {
                    Ok(wc) => Some(wc),
                    Err(msg) => {
                        return QueryResult {
                            ok: false,
                            engine_core: "OLTP-Core",
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: msg,
                        };
                    }
                },
                None => None,
            };
            let removed = match where_clause {
                None => {
                    let cnt = table.rows.len();
                    table.rows.clear();
                    cnt
                }
                Some(WhereClause::Id(id)) => {
                    if table.rows.remove(&id).is_some() {
                        1
                    } else {
                        0
                    }
                }
                Some(ref wc) => {
                    let before = table.rows.len();
                    table
                        .rows
                        .retain(|id, vals| !matches_where(Some(wc), *id, vals));
                    before - table.rows.len()
                }
            };
            drop(tables);
            if write_wal {
                let _ = self.append_wal(trimmed);
            }
            return QueryResult {
                ok: true,
                engine_core: "OLTP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec![],
                rows: vec![],
                message: format!("Deleted {} row(s) from '{}'.", removed, table_name),
            };
        }

        if upper.starts_with("DROP TABLE ") {
            self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            let table_name = trimmed[11..].trim().to_string();
            let mut tables = self.tables.write().unwrap();
            if tables.remove(&table_name).is_none() {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("Table '{}' not found", table_name),
                };
            }
            drop(tables);
            if write_wal {
                let _ = self.append_wal(trimmed);
            }
            return QueryResult {
                ok: true,
                engine_core: "OLTP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec![],
                rows: vec![],
                message: format!("Table '{}' dropped.", table_name),
            };
        }

        if upper.starts_with("UPDATE ") {
            self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            let rest = trimmed[7..].trim();
            let Some(set_idx) = find_keyword_outside_quotes(rest, " SET ") else {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: "Syntax error: expected SET in UPDATE".into(),
                };
            };
            let table_name = rest[..set_idx].trim().to_string();
            let after_set = rest[set_idx + 5..].trim();
            let (assign_part, where_str) =
                if let Some(w_idx) = find_keyword_outside_quotes(after_set, " WHERE ") {
                    (
                        after_set[..w_idx].trim(),
                        Some(after_set[w_idx + 7..].trim()),
                    )
                } else {
                    (after_set, None)
                };
            let mut kv = assign_part.splitn(2, '=');
            let col_name = kv.next().unwrap_or("").trim();
            let new_val = unquote_sql_val(kv.next().unwrap_or(""));

            let mut tables = self.tables.write().unwrap();
            let Some(table) = tables.get_mut(&table_name) else {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("Table '{}' not found", table_name),
                };
            };
            let Some(col_idx) = table
                .columns
                .iter()
                .position(|c| c.eq_ignore_ascii_case(col_name))
            else {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("Column '{}' not found in '{}'", col_name, table_name),
                };
            };
            let where_clause = match where_str {
                Some(cond) => match parse_where_clause(cond, table) {
                    Ok(wc) => Some(wc),
                    Err(msg) => {
                        return QueryResult {
                            ok: false,
                            engine_core: "OLTP-Core",
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: msg,
                        };
                    }
                },
                None => None,
            };
            let mut updated = 0usize;
            if let Some(WhereClause::Id(target_id)) = where_clause {
                if let Some(row) = table.rows.get_mut(&target_id) {
                    if col_idx < row.len() {
                        row[col_idx] = new_val;
                        updated = 1;
                    }
                }
            } else {
                for (id, row) in table.rows.iter_mut() {
                    if matches_where(where_clause.as_ref(), *id, row) && col_idx < row.len() {
                        row[col_idx] = new_val.clone();
                        updated += 1;
                    }
                }
            }
            drop(tables);
            if write_wal {
                let _ = self.append_wal(trimmed);
            }
            return QueryResult {
                ok: true,
                engine_core: "OLTP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec![],
                rows: vec![],
                message: format!("Updated {} row(s) in '{}'.", updated, table_name),
            };
        }

        QueryResult {
            ok: false,
            engine_core: "OLTP-Core",
            elapsed_us: start.elapsed().as_micros(),
            columns: vec![],
            rows: vec![],
            message: format!("Unsupported SQL command: {}", trimmed),
        }
    }
}
