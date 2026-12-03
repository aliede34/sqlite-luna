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
                out.push(cur.trim().trim_matches('\'').trim_matches('"').to_string());
                cur.clear();
            }
            _ => cur.push(ch),
        }
    }
    if !cur.trim().is_empty() {
        out.push(cur.trim().trim_matches('\'').trim_matches('"').to_string());
    }
    out
}

fn parse_vec(s: &str) -> Option<Vec<f64>> {
    let inner = s.trim().trim_start_matches('[').trim_end_matches(']');
    let vals: Vec<f64> = inner
        .split(',')
        .filter_map(|x| x.trim().parse::<f64>().ok())
        .collect();
    if vals.is_empty() { None } else { Some(vals) }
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
    if denom == 0.0 { 0.0 } else { dot / denom }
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
        self.history.lock().unwrap_or_else(|e| e.into_inner()).clone()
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
                    Some(k) => wal_unhex_xor(trimmed, k.as_bytes()).ok_or_else(|| "Failed to decrypt WAL (wrong LUNA_DB_KEY)".to_string())?,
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

    pub fn execute(&self, sql: &str) -> QueryResult {
        let res = self.execute_internal(sql, true);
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
        res
    }

    pub fn execute_batch(&self, sql_batch: &str) -> QueryResult {
        let start = Instant::now();
        let stmts: Vec<&str> = sql_batch
            .split(';')
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .collect();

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
        let mut wal_buf = String::new();

        for stmt in &stmts {
            let r = self.execute_internal(stmt, false);
            if r.ok {
                ok_count += 1;
                let u = stmt.to_uppercase();
                if u.starts_with("CREATE ")
                    || u.starts_with("INSERT ")
                    || u.starts_with("UPDATE ")
                    || u.starts_with("DELETE ")
                    || u.starts_with("DROP ")
                {
                    wal_buf.push_str(stmt);
                    wal_buf.push('\n');
                }
            } else {
                last_res = r;
                last_res.elapsed_us = start.elapsed().as_micros();
                return last_res;
            }
            last_res = r;
        }

        if !wal_buf.is_empty() {
            if let Ok(_guard) = self.wal_lock.lock() {
                if let Ok(mut file) = OpenOptions::new().create(true).append(true).open(&self.wal_path) {
                    let _ = file.write_all(wal_buf.as_bytes());
                    let _ = file.flush();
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
                let k = rest[rb + 1..].trim().trim_start_matches(',').trim().parse::<usize>().unwrap_or(5);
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
            let mut buf = String::new();
            let mut row_count = 0usize;
            for t in tables.values() {
                buf.push_str(&format!("CREATE TABLE {} ({})\n", t.name, t.columns.join(", ")));
                for vals in t.rows.values() {
                    let quoted: Vec<String> = vals.iter().map(|v| format!("'{}'", v.replace('\'', "''"))).collect();
                    buf.push_str(&format!("INSERT INTO {} VALUES ({})\n", t.name, quoted.join(", ")));
                    row_count += 1;
                }
            }
            drop(tables);
            if let Ok(mut f) = OpenOptions::new().create(true).write(true).truncate(true).open(&tmp_path) {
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
                message: format!("Compacted WAL ({} live rows, {} bytes).", row_count, buf.len()),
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
                buf.push_str(&format!("CREATE TABLE {} ({})\n", t.name, t.columns.join(", ")));
                for vals in t.rows.values() {
                    let quoted: Vec<String> = vals.iter().map(|v| format!("'{}'", v.replace('\'', "''"))).collect();
                    buf.push_str(&format!("INSERT INTO {} VALUES ({})\n", t.name, quoted.join(", ")));
                    row_count += 1;
                }
            }
            drop(tables);
            match OpenOptions::new().create(true).write(true).truncate(true).open(target) {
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

        if upper.starts_with("INSERT INTO ") {
            self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            let rest = trimmed[12..].trim();
            let Some(val_idx) = rest.to_uppercase().find("VALUES") else {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: "Syntax error: expected VALUES".into(),
                };
            };
            let table_name = rest[..val_idx].trim().to_string();
            let vals_raw = rest[val_idx + 6..].trim().trim_start_matches('(').trim_end_matches(')');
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
            let id = table.next_id;
            table.next_id += 1;
            table.rows.insert(id, values);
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
            let is_olap = upper.contains("COUNT(") || upper.contains("SUM(");
            if is_olap {
                self.olap_queries.fetch_add(1, Ordering::Relaxed);
            } else {
                self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            }
            let engine_core = if is_olap { "OLAP-Core" } else { "OLTP-Core" };

            let Some(from_idx) = upper.find(" FROM ") else {
                return QueryResult {
                    ok: false,
                    engine_core,
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: "Syntax error: expected FROM".into(),
                };
            };
            let after_from_raw = trimmed[from_idx + 6..].trim();
            let (after_from, limit_n) = if let Some(l_idx) = after_from_raw.to_ascii_uppercase().find(" LIMIT ") {
                let lim = after_from_raw[l_idx + 7..].trim().parse::<usize>().ok();
                (after_from_raw[..l_idx].trim(), lim)
            } else {
                (after_from_raw, None)
            };
            let (table_name, where_json) = if let Some(w_idx) = after_from.to_ascii_uppercase().find(" WHERE ") {
                let t = after_from[..w_idx].trim().to_string();
                let cond = after_from[w_idx + 7..].trim();
                let parsed = if let Some(arrow_idx) = cond.find("->>") {
                    let after_arrow = cond[arrow_idx + 3..].trim();
                    if let Some(eq_idx) = after_arrow.find('=') {
                        let key = after_arrow[..eq_idx].trim().trim_matches('\'').trim_matches('"').to_string();
                        let val = after_arrow[eq_idx + 1..].trim().trim_matches('\'').trim_matches('"').to_string();
                        Some((key, val))
                    } else {
                        None
                    }
                } else {
                    None
                };
                (t, parsed)
            } else {
                (after_from.to_string(), None)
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

            if upper.contains("COUNT(") {
                return QueryResult {
                    ok: true,
                    engine_core,
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec!["count".into()],
                    rows: vec![vec![table.rows.len().to_string()]],
                    message: "1 row returned.".into(),
                };
            }

            let mut cols = vec!["id".to_string()];
            cols.extend(table.columns.clone());
            let mut rows = Vec::with_capacity(table.rows.len());
            for (id, vals) in &table.rows {
                if let Some((ref jkey, ref jval)) = where_json {
                    let matched = vals.iter().any(|cell| extract_json_field(cell, jkey).as_deref() == Some(jval.as_str()));
                    if !matched {
                        continue;
                    }
                }
                let mut r = vec![id.to_string()];
                r.extend(vals.clone());
                rows.push(r);
                if let Some(lim) = limit_n {
                    if rows.len() >= lim {
                        break;
                    }
                }
            }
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
            let (table_name, where_id) = if let Some(w_idx) = rest.to_uppercase().find(" WHERE ") {
                let t = rest[..w_idx].trim().to_string();
                let cond = rest[w_idx + 7..].trim();
                let id_val = cond.split('=').nth(1).and_then(|v| v.trim().parse::<u64>().ok());
                (t, id_val)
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
            let removed = if let Some(id) = where_id {
                if table.rows.remove(&id).is_some() { 1 } else { 0 }
            } else {
                let cnt = table.rows.len();
                table.rows.clear();
                cnt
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
            let Some(set_idx) = rest.to_uppercase().find(" SET ") else {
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
            let (assign_part, where_id) = if let Some(w_idx) = after_set.to_uppercase().find(" WHERE ") {
                let a = after_set[..w_idx].trim();
                let cond = after_set[w_idx + 7..].trim();
                let id_val = cond.split('=').nth(1).and_then(|v| v.trim().parse::<u64>().ok());
                (a, id_val)
            } else {
                (after_set, None)
            };
            let mut kv = assign_part.splitn(2, '=');
            let col_name = kv.next().unwrap_or("").trim();
            let new_val = kv.next().unwrap_or("").trim().trim_matches('\'').trim_matches('"').to_string();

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
            let Some(col_idx) = table.columns.iter().position(|c| c.eq_ignore_ascii_case(col_name)) else {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("Column '{}' not found in '{}'", col_name, table_name),
                };
            };
            let mut updated = 0usize;
            for (id, row) in table.rows.iter_mut() {
                if where_id.is_none() || where_id == Some(*id) {
                    if col_idx < row.len() {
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
