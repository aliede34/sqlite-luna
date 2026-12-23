pub mod audit;
pub mod datetime;
pub mod hybrid;
pub mod json_funcs;
pub mod pager;
pub mod rbac;
pub mod stats;
pub mod ttl;

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap, HashSet, VecDeque};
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

fn split_sql_items_top_level(raw: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut in_sq = false;
    let mut in_dq = false;
    let mut depth_paren = 0i32;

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
            '(' if !in_sq && !in_dq => {
                depth_paren += 1;
                cur.push(ch);
            }
            ')' if !in_sq && !in_dq => {
                depth_paren = (depth_paren - 1).max(0);
                cur.push(ch);
            }
            ',' if !in_sq && !in_dq && depth_paren == 0 => {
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
                let upper_t = t.to_ascii_uppercase();
                let in_incomplete_trigger = upper_t.starts_with("CREATE TRIGGER ")
                    && !upper_t.ends_with(" END")
                    && !upper_t.ends_with(";END")
                    && !upper_t.ends_with("\nEND")
                    && !upper_t.ends_with("\tEND");
                if in_incomplete_trigger {
                    cur.push(ch);
                } else {
                    if !t.is_empty() {
                        out.push(t.to_string());
                    }
                    cur.clear();
                }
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

fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn find_word_outside_quotes_and_parens(haystack: &str, kw_upper: &str) -> Option<usize> {
    let upper = haystack.to_ascii_uppercase();
    let bytes = haystack.as_bytes();
    let kw_len = kw_upper.len();
    let mut in_sq = false;
    let mut in_dq = false;
    let mut depth = 0i32;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' && !in_dq {
            in_sq = !in_sq;
        } else if b == b'"' && !in_sq {
            in_dq = !in_dq;
        } else if !in_sq && !in_dq {
            if b == b'(' {
                depth += 1;
            } else if b == b')' {
                depth = (depth - 1).max(0);
            } else if depth == 0
                && i + kw_len <= upper.len()
                && &upper.as_bytes()[i..i + kw_len] == kw_upper.as_bytes()
            {
                let left_ok = i == 0 || !is_ident_byte(bytes[i - 1]);
                let right_ok = i + kw_len == bytes.len() || !is_ident_byte(bytes[i + kw_len]);
                if left_ok && right_ok {
                    return Some(i);
                }
            }
        }
        i += 1;
    }
    None
}

fn strip_outer_parens(s: &str) -> &str {
    let mut cur = s.trim();
    loop {
        if !(cur.starts_with('(') && cur.ends_with(')')) {
            break;
        }
        let bytes = cur.as_bytes();
        let mut in_sq = false;
        let mut in_dq = false;
        let mut depth = 0i32;
        let mut matched_outer = true;
        for (i, &b) in bytes.iter().enumerate() {
            if b == b'\'' && !in_dq {
                in_sq = !in_sq;
            } else if b == b'"' && !in_sq {
                in_dq = !in_dq;
            } else if !in_sq && !in_dq {
                if b == b'(' {
                    depth += 1;
                } else if b == b')' {
                    depth -= 1;
                    if depth == 0 && i < bytes.len() - 1 {
                        matched_outer = false;
                        break;
                    }
                }
            }
        }
        if matched_outer && depth == 0 {
            cur = cur[1..cur.len() - 1].trim();
        } else {
            break;
        }
    }
    cur
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum CompareOp {
    Eq,
    Ne,
    Lt,
    Gt,
    Le,
    Ge,
    Like,
}

#[derive(Debug, Clone)]
enum WhereTarget {
    Id,
    Col(usize),
    Json { col_idx: usize, key: String },
}

#[derive(Debug, Clone)]
enum WhereExpr {
    And(Box<WhereExpr>, Box<WhereExpr>),
    Or(Box<WhereExpr>, Box<WhereExpr>),
    Compare {
        target: WhereTarget,
        op: CompareOp,
        val: String,
        id_val: Option<u64>,
    },
    In {
        target: WhereTarget,
        vals: Vec<String>,
        id_vals: Option<Vec<u64>>,
    },
}

trait ColumnResolver {
    fn resolve_target(&self, lhs: &str) -> Result<WhereTarget, String>;
}

struct SingleTableResolver<'a> {
    table: &'a Table,
}

impl<'a> ColumnResolver for SingleTableResolver<'a> {
    fn resolve_target(&self, lhs: &str) -> Result<WhereTarget, String> {
        let lhs = lhs.trim();
        if let Some(arrow_idx) = lhs.find("->>") {
            let col_name = lhs[..arrow_idx].trim();
            let key_raw = lhs[arrow_idx + 3..].trim();
            if col_name.is_empty() || key_raw.is_empty() {
                return Err(format!("Invalid JSON WHERE clause: {}", lhs));
            }
            let key = unquote_sql_val(key_raw);
            let col_idx = self
                .table
                .columns
                .iter()
                .position(|c| c.eq_ignore_ascii_case(col_name))
                .ok_or_else(|| {
                    format!("Column '{}' not found in '{}'", col_name, self.table.name)
                })?;
            Ok(WhereTarget::Json { col_idx, key })
        } else if lhs.eq_ignore_ascii_case("id") {
            Ok(WhereTarget::Id)
        } else {
            let col_idx = self
                .table
                .columns
                .iter()
                .position(|c| c.eq_ignore_ascii_case(lhs))
                .ok_or_else(|| format!("Column '{}' not found in '{}'", lhs, self.table.name))?;
            Ok(WhereTarget::Col(col_idx))
        }
    }
}

struct JoinResolver<'a> {
    t1_name: &'a str,
    t1_cols: &'a [String],
    t2_name: &'a str,
    t2_cols: &'a [String],
}

impl<'a> JoinResolver<'a> {
    fn resolve_col_index(&self, name: &str) -> Result<usize, String> {
        let name = name.trim();
        let t1_stride = 1 + self.t1_cols.len();
        if let Some((tbl, col)) = name.split_once('.') {
            let tbl = tbl.trim();
            let col = col.trim();
            if tbl.eq_ignore_ascii_case(self.t1_name) {
                if col.eq_ignore_ascii_case("id") {
                    return Ok(0);
                }
                let idx = self
                    .t1_cols
                    .iter()
                    .position(|c| c.eq_ignore_ascii_case(col))
                    .ok_or_else(|| format!("Column '{}' not found in '{}'", col, self.t1_name))?;
                return Ok(1 + idx);
            } else if tbl.eq_ignore_ascii_case(self.t2_name) {
                if col.eq_ignore_ascii_case("id") {
                    return Ok(t1_stride);
                }
                let idx = self
                    .t2_cols
                    .iter()
                    .position(|c| c.eq_ignore_ascii_case(col))
                    .ok_or_else(|| format!("Column '{}' not found in '{}'", col, self.t2_name))?;
                return Ok(t1_stride + 1 + idx);
            } else {
                return Err(format!("Unknown table qualifier '{}' in JOIN", tbl));
            }
        }
        if name.eq_ignore_ascii_case("id") {
            return Ok(0);
        }
        if let Some(idx) = self
            .t1_cols
            .iter()
            .position(|c| c.eq_ignore_ascii_case(name))
        {
            return Ok(1 + idx);
        }
        if let Some(idx) = self
            .t2_cols
            .iter()
            .position(|c| c.eq_ignore_ascii_case(name))
        {
            return Ok(t1_stride + 1 + idx);
        }
        Err(format!("Column '{}' not found in JOIN tables", name))
    }
}

impl<'a> ColumnResolver for JoinResolver<'a> {
    fn resolve_target(&self, lhs: &str) -> Result<WhereTarget, String> {
        let lhs = lhs.trim();
        if let Some(arrow_idx) = lhs.find("->>") {
            let col_name = lhs[..arrow_idx].trim();
            let key_raw = lhs[arrow_idx + 3..].trim();
            if col_name.is_empty() || key_raw.is_empty() {
                return Err(format!("Invalid JSON WHERE clause: {}", lhs));
            }
            let key = unquote_sql_val(key_raw);
            let col_idx = self.resolve_col_index(col_name)?;
            Ok(WhereTarget::Json { col_idx, key })
        } else {
            let col_idx = self.resolve_col_index(lhs)?;
            Ok(WhereTarget::Col(col_idx))
        }
    }
}

fn find_comparison_op(cond: &str) -> Option<(usize, usize, CompareOp)> {
    let bytes = cond.as_bytes();
    let mut in_sq = false;
    let mut in_dq = false;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' && !in_dq {
            in_sq = !in_sq;
        } else if b == b'"' && !in_sq {
            in_dq = !in_dq;
        } else if !in_sq && !in_dq {
            // Skip JSON operators ->> and ->
            if b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'>' {
                if i + 2 < bytes.len() && bytes[i + 2] == b'>' {
                    i += 3;
                } else {
                    i += 2;
                }
                continue;
            }
            if i + 1 < bytes.len() {
                let two = &bytes[i..i + 2];
                if two == b"!=" || two == b"<>" {
                    return Some((i, i + 2, CompareOp::Ne));
                }
                if two == b"<=" {
                    return Some((i, i + 2, CompareOp::Le));
                }
                if two == b">=" {
                    return Some((i, i + 2, CompareOp::Ge));
                }
            }
            if b == b'=' {
                return Some((i, i + 1, CompareOp::Eq));
            }
            if b == b'<' {
                return Some((i, i + 1, CompareOp::Lt));
            }
            if b == b'>' {
                return Some((i, i + 1, CompareOp::Gt));
            }
        }
        i += 1;
    }
    None
}

type SubqueryEval<'a> = &'a dyn Fn(&str) -> Result<Vec<String>, String>;

fn parse_where_expr(cond: &str, resolver: &dyn ColumnResolver) -> Result<WhereExpr, String> {
    parse_where_expr_with_subquery(cond, resolver, None)
}

fn parse_where_expr_with_subquery(
    cond: &str,
    resolver: &dyn ColumnResolver,
    subquery_eval: Option<SubqueryEval<'_>>,
) -> Result<WhereExpr, String> {
    let cond = strip_outer_parens(cond.trim());
    if cond.is_empty() {
        return Err("Empty WHERE clause".into());
    }

    if let Some(or_idx) = find_word_outside_quotes_and_parens(cond, "OR") {
        let lhs = cond[..or_idx].trim();
        let rhs = cond[or_idx + 2..].trim();
        if lhs.is_empty() || rhs.is_empty() {
            return Err(format!("Invalid OR in WHERE clause: {}", cond));
        }
        return Ok(WhereExpr::Or(
            Box::new(parse_where_expr_with_subquery(
                lhs,
                resolver,
                subquery_eval,
            )?),
            Box::new(parse_where_expr_with_subquery(
                rhs,
                resolver,
                subquery_eval,
            )?),
        ));
    }

    if let Some(bt_idx) = find_word_outside_quotes_and_parens(cond, "BETWEEN") {
        let lhs_part = cond[..bt_idx].trim();
        let after_bt = cond[bt_idx + 7..].trim();
        if find_word_outside_quotes_and_parens(lhs_part, "AND").is_none() {
            if let Some(and_idx) = find_word_outside_quotes_and_parens(after_bt, "AND") {
                let low_raw = after_bt[..and_idx].trim();
                let rest = after_bt[and_idx + 3..].trim();
                if let Some(next_and) = find_word_outside_quotes_and_parens(rest, "AND") {
                    let high_raw = rest[..next_and].trim();
                    let trailing = rest[next_and + 3..].trim();
                    let target = resolver.resolve_target(lhs_part)?;
                    let low = unquote_sql_val(low_raw);
                    let high = unquote_sql_val(high_raw);
                    let low_id = if matches!(target, WhereTarget::Id) {
                        low.parse::<u64>().ok()
                    } else {
                        None
                    };
                    let high_id = if matches!(target, WhereTarget::Id) {
                        high.parse::<u64>().ok()
                    } else {
                        None
                    };
                    let bt_expr = WhereExpr::And(
                        Box::new(WhereExpr::Compare {
                            target: target.clone(),
                            op: CompareOp::Ge,
                            val: low,
                            id_val: low_id,
                        }),
                        Box::new(WhereExpr::Compare {
                            target,
                            op: CompareOp::Le,
                            val: high,
                            id_val: high_id,
                        }),
                    );
                    return Ok(WhereExpr::And(
                        Box::new(bt_expr),
                        Box::new(parse_where_expr_with_subquery(
                            trailing,
                            resolver,
                            subquery_eval,
                        )?),
                    ));
                } else if !lhs_part.is_empty() && !low_raw.is_empty() && !rest.is_empty() {
                    let target = resolver.resolve_target(lhs_part)?;
                    let low = unquote_sql_val(low_raw);
                    let high = unquote_sql_val(rest);
                    let low_id = if matches!(target, WhereTarget::Id) {
                        low.parse::<u64>().ok()
                    } else {
                        None
                    };
                    let high_id = if matches!(target, WhereTarget::Id) {
                        high.parse::<u64>().ok()
                    } else {
                        None
                    };
                    return Ok(WhereExpr::And(
                        Box::new(WhereExpr::Compare {
                            target: target.clone(),
                            op: CompareOp::Ge,
                            val: low,
                            id_val: low_id,
                        }),
                        Box::new(WhereExpr::Compare {
                            target,
                            op: CompareOp::Le,
                            val: high,
                            id_val: high_id,
                        }),
                    ));
                }
            }
        }
    }

    if let Some(and_idx) = find_word_outside_quotes_and_parens(cond, "AND") {
        let lhs = cond[..and_idx].trim();
        let rhs = cond[and_idx + 3..].trim();
        if lhs.is_empty() || rhs.is_empty() {
            return Err(format!("Invalid AND in WHERE clause: {}", cond));
        }
        return Ok(WhereExpr::And(
            Box::new(parse_where_expr_with_subquery(
                lhs,
                resolver,
                subquery_eval,
            )?),
            Box::new(parse_where_expr_with_subquery(
                rhs,
                resolver,
                subquery_eval,
            )?),
        ));
    }

    if let Some(is_idx) = find_word_outside_quotes_and_parens(cond, "IS") {
        let lhs = cond[..is_idx].trim();
        let rhs = cond[is_idx + 2..].trim().to_ascii_uppercase();
        if !lhs.is_empty() {
            if rhs == "NULL" {
                let target = resolver.resolve_target(lhs)?;
                return Ok(WhereExpr::Or(
                    Box::new(WhereExpr::Compare {
                        target: target.clone(),
                        op: CompareOp::Eq,
                        val: String::new(),
                        id_val: None,
                    }),
                    Box::new(WhereExpr::Compare {
                        target,
                        op: CompareOp::Eq,
                        val: "NULL".into(),
                        id_val: None,
                    }),
                ));
            } else if rhs == "NOT NULL" {
                let target = resolver.resolve_target(lhs)?;
                return Ok(WhereExpr::And(
                    Box::new(WhereExpr::Compare {
                        target: target.clone(),
                        op: CompareOp::Ne,
                        val: String::new(),
                        id_val: None,
                    }),
                    Box::new(WhereExpr::Compare {
                        target,
                        op: CompareOp::Ne,
                        val: "NULL".into(),
                        id_val: None,
                    }),
                ));
            }
        }
    }

    if let Some(in_idx) = find_word_outside_quotes_and_parens(cond, "IN") {
        let lhs = cond[..in_idx].trim();
        let rhs = cond[in_idx + 2..].trim();
        if lhs.is_empty() || !rhs.starts_with('(') || !rhs.ends_with(')') {
            return Err(format!("Invalid IN clause: {}", cond));
        }
        let target = resolver.resolve_target(lhs)?;
        let inner = rhs[1..rhs.len() - 1].trim();
        if inner.is_empty() {
            return Err(format!("Empty IN list: {}", cond));
        }
        let vals = if inner.to_ascii_uppercase().starts_with("SELECT ") {
            if let Some(eval) = subquery_eval {
                eval(inner)?
            } else {
                return Err("Subquery IN is not supported in this context".into());
            }
        } else {
            split_sql_values(inner)
        };
        let id_vals = if matches!(target, WhereTarget::Id) {
            let mut parsed = Vec::with_capacity(vals.len());
            for v in &vals {
                let id = v
                    .parse::<u64>()
                    .map_err(|_| format!("Invalid id value '{}' in IN clause", v))?;
                parsed.push(id);
            }
            Some(parsed)
        } else {
            None
        };
        return Ok(WhereExpr::In {
            target,
            vals,
            id_vals,
        });
    }

    if let Some(like_idx) = find_word_outside_quotes_and_parens(cond, "LIKE") {
        let lhs = cond[..like_idx].trim();
        let rhs = cond[like_idx + 4..].trim();
        if lhs.is_empty() || rhs.is_empty() {
            return Err(format!("Invalid LIKE clause: {}", cond));
        }
        let target = resolver.resolve_target(lhs)?;
        let val = unquote_sql_val(rhs);
        return Ok(WhereExpr::Compare {
            target,
            op: CompareOp::Like,
            val,
            id_val: None,
        });
    }

    let Some((op_start, op_end, op)) = find_comparison_op(cond) else {
        return Err(format!("Invalid WHERE clause: {}", cond));
    };
    let lhs = cond[..op_start].trim();
    let rhs_raw = cond[op_end..].trim();
    if lhs.is_empty() || rhs_raw.is_empty() {
        return Err(format!("Invalid WHERE clause: {}", cond));
    }
    let val = unquote_sql_val(rhs_raw);
    let target = resolver.resolve_target(lhs)?;
    let id_val = if matches!(target, WhereTarget::Id) {
        Some(
            val.parse::<u64>()
                .map_err(|_| format!("Invalid id value '{}' in WHERE clause", rhs_raw))?,
        )
    } else {
        None
    };
    Ok(WhereExpr::Compare {
        target,
        op,
        val,
        id_val,
    })
}

fn like_match(text: &str, pattern: &str) -> bool {
    let t: Vec<char> = text.chars().collect();
    let p: Vec<char> = pattern.chars().collect();
    let (n, m) = (t.len(), p.len());
    let mut dp = vec![vec![false; m + 1]; n + 1];
    dp[0][0] = true;
    for j in 1..=m {
        if p[j - 1] == '%' {
            dp[0][j] = dp[0][j - 1];
        }
    }
    for i in 1..=n {
        for j in 1..=m {
            if p[j - 1] == '%' {
                dp[i][j] = dp[i][j - 1] || dp[i - 1][j];
            } else if p[j - 1] == '_' || p[j - 1] == t[i - 1] {
                dp[i][j] = dp[i - 1][j - 1];
            }
        }
    }
    dp[n][m]
}

fn compare_values(cell: &str, val: &str, op: &CompareOp) -> bool {
    match op {
        CompareOp::Eq => cell == val,
        CompareOp::Ne => cell != val,
        CompareOp::Like => like_match(cell, val),
        CompareOp::Lt | CompareOp::Gt | CompareOp::Le | CompareOp::Ge => {
            let ord = match (cell.trim().parse::<f64>(), val.trim().parse::<f64>()) {
                (Ok(a), Ok(b)) => a.partial_cmp(&b).unwrap_or(std::cmp::Ordering::Equal),
                _ => cell.cmp(val),
            };
            match op {
                CompareOp::Lt => ord == std::cmp::Ordering::Less,
                CompareOp::Gt => ord == std::cmp::Ordering::Greater,
                CompareOp::Le => ord != std::cmp::Ordering::Greater,
                CompareOp::Ge => ord != std::cmp::Ordering::Less,
                _ => unreachable!(),
            }
        }
    }
}

fn compare_u64(id: u64, target: u64, op: &CompareOp) -> bool {
    match op {
        CompareOp::Eq => id == target,
        CompareOp::Ne => id != target,
        CompareOp::Lt => id < target,
        CompareOp::Gt => id > target,
        CompareOp::Le => id <= target,
        CompareOp::Ge => id >= target,
        CompareOp::Like => like_match(&id.to_string(), &target.to_string()),
    }
}

fn matches_where_expr(expr: Option<&WhereExpr>, id: u64, row: &[String]) -> bool {
    let Some(e) = expr else {
        return true;
    };
    match e {
        WhereExpr::And(l, r) => {
            matches_where_expr(Some(l), id, row) && matches_where_expr(Some(r), id, row)
        }
        WhereExpr::Or(l, r) => {
            matches_where_expr(Some(l), id, row) || matches_where_expr(Some(r), id, row)
        }
        WhereExpr::Compare {
            target,
            op,
            val,
            id_val,
        } => match target {
            WhereTarget::Id => {
                if let Some(tid) = id_val {
                    compare_u64(id, *tid, op)
                } else {
                    compare_values(&id.to_string(), val, op)
                }
            }
            WhereTarget::Col(col_idx) => row
                .get(*col_idx)
                .map(|c| compare_values(c, val, op))
                .unwrap_or(false),
            WhereTarget::Json { col_idx, key } => row
                .get(*col_idx)
                .and_then(|cell| extract_json_field(cell, key))
                .map(|c| compare_values(&c, val, op))
                .unwrap_or(false),
        },
        WhereExpr::In {
            target,
            vals,
            id_vals,
        } => match target {
            WhereTarget::Id => {
                if let Some(ids) = id_vals {
                    ids.contains(&id)
                } else {
                    let s = id.to_string();
                    vals.iter().any(|v| v == &s)
                }
            }
            WhereTarget::Col(col_idx) => row
                .get(*col_idx)
                .map(|c| vals.iter().any(|v| v == c))
                .unwrap_or(false),
            WhereTarget::Json { col_idx, key } => row
                .get(*col_idx)
                .and_then(|cell| extract_json_field(cell, key))
                .map(|c| vals.iter().any(|v| v == &c))
                .unwrap_or(false),
        },
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ArithOp {
    Add,
    Sub,
    Mul,
    Div,
}

#[derive(Debug, Clone)]
enum ScalarExpr {
    Id,
    Col(usize),
    Literal(String),
    Upper(Box<ScalarExpr>),
    Lower(Box<ScalarExpr>),
    Length(Box<ScalarExpr>),
    Abs(Box<ScalarExpr>),
    Round(Box<ScalarExpr>, Option<i32>),
    Substr(Box<ScalarExpr>, usize, Option<usize>),
    Coalesce(Vec<ScalarExpr>),
    Concat(Vec<ScalarExpr>),
    Now,
    UnixEpoch,
    DateAdd(Box<ScalarExpr>, Box<ScalarExpr>),
    DateDiff(Box<ScalarExpr>, Box<ScalarExpr>),
    BinaryArith {
        op: ArithOp,
        left: Box<ScalarExpr>,
        right: Box<ScalarExpr>,
    },
    Case {
        branches: Vec<(WhereExpr, ScalarExpr)>,
        else_expr: Option<Box<ScalarExpr>>,
    },
    JsonExtract(Box<ScalarExpr>, Box<ScalarExpr>),
    JsonSet(Box<ScalarExpr>, Box<ScalarExpr>, Box<ScalarExpr>),
    JsonKeys(Box<ScalarExpr>),
}

fn split_select_alias(raw: &str) -> (&str, Option<String>) {
    let s = raw.trim();
    let upper = s.to_ascii_uppercase();
    if upper.starts_with("CASE ") {
        // Find the last top-level END outside quotes/parens; anything after it starting with AS is the alias.
        let mut last_end = None;
        let mut search_from = 0usize;
        while let Some(pos) = find_word_outside_quotes_and_parens(&s[search_from..], "END") {
            let abs_pos = search_from + pos;
            last_end = Some(abs_pos + 3);
            search_from = abs_pos + 3;
        }
        if let Some(end_after) = last_end {
            let tail = s[end_after..].trim();
            if let Some(rest) = tail.get(0..3) {
                if rest.eq_ignore_ascii_case("AS ") {
                    let alias = unquote_sql_val(tail[3..].trim());
                    if !alias.is_empty() {
                        return (s[..end_after].trim(), Some(alias));
                    }
                }
            }
        }
        return (s, None);
    }
    if let Some(as_idx) = find_word_outside_quotes_and_parens(s, "AS") {
        let expr_part = s[..as_idx].trim();
        let alias = unquote_sql_val(s[as_idx + 2..].trim());
        if !expr_part.is_empty() && !alias.is_empty() {
            return (expr_part, Some(alias));
        }
    }
    (s, None)
}

const MAX_SCALAR_EXPR_DEPTH: usize = 32;

fn find_top_level_arith_op(s: &str) -> Option<(usize, ArithOp)> {
    let bytes = s.as_bytes();
    let len = bytes.len();
    let mut in_single = false;
    let mut in_double = false;
    let mut paren_depth: usize = 0;
    let mut case_depth: usize = 0;
    let mut last_add_sub: Option<(usize, ArithOp)> = None;
    let mut last_mul_div: Option<(usize, ArithOp)> = None;

    let mut i = 0usize;
    while i < len {
        let b = bytes[i];
        if in_single {
            if b == b'\'' {
                in_single = false;
            }
            i += 1;
            continue;
        }
        if in_double {
            if b == b'"' {
                in_double = false;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' => {
                in_single = true;
                i += 1;
                continue;
            }
            b'"' => {
                in_double = true;
                i += 1;
                continue;
            }
            b'(' => {
                paren_depth += 1;
                i += 1;
                continue;
            }
            b')' => {
                paren_depth = paren_depth.saturating_sub(1);
                i += 1;
                continue;
            }
            _ => {}
        }

        if paren_depth == 0 {
            // Track CASE ... END blocks so operators inside CASE aren't split at top level.
            if b.is_ascii_alphabetic() {
                let prev_is_ident =
                    i > 0 && (bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
                if !prev_is_ident {
                    if i + 4 <= len
                        && bytes[i..i + 4].eq_ignore_ascii_case(b"CASE")
                        && (i + 4 == len
                            || !(bytes[i + 4].is_ascii_alphanumeric() || bytes[i + 4] == b'_'))
                    {
                        case_depth += 1;
                        i += 4;
                        continue;
                    }
                    if i + 3 <= len
                        && bytes[i..i + 3].eq_ignore_ascii_case(b"END")
                        && (i + 3 == len
                            || !(bytes[i + 3].is_ascii_alphanumeric() || bytes[i + 3] == b'_'))
                    {
                        case_depth = case_depth.saturating_sub(1);
                        i += 3;
                        continue;
                    }
                }
            }

            if case_depth == 0 {
                match b {
                    b'+' | b'-' => {
                        // Skip scientific notation exponent signs like 1e-5 or 2.5E+3.
                        let is_sci = i >= 2
                            && (bytes[i - 1] == b'e' || bytes[i - 1] == b'E')
                            && (bytes[i - 2].is_ascii_digit() || bytes[i - 2] == b'.');
                        if !is_sci {
                            // Find previous non-whitespace byte to distinguish unary vs binary +/-.
                            let mut prev_idx = i;
                            while prev_idx > 0 && bytes[prev_idx - 1].is_ascii_whitespace() {
                                prev_idx -= 1;
                            }
                            let is_unary = prev_idx == 0
                                || matches!(
                                    bytes[prev_idx - 1],
                                    b'+' | b'-' | b'*' | b'/' | b'(' | b','
                                );
                            if !is_unary {
                                let op = if b == b'+' {
                                    ArithOp::Add
                                } else {
                                    ArithOp::Sub
                                };
                                last_add_sub = Some((i, op));
                            }
                        }
                    }
                    b'*' => {
                        last_mul_div = Some((i, ArithOp::Mul));
                    }
                    b'/' => {
                        last_mul_div = Some((i, ArithOp::Div));
                    }
                    _ => {}
                }
            }
        }
        i += 1;
    }

    last_add_sub.or(last_mul_div)
}

fn format_arith_f64(n: f64) -> String {
    if n == 0.0 {
        return "0".to_string();
    }
    if n.fract() == 0.0 && n.abs() < 1e15 {
        format!("{}", n as i64)
    } else {
        n.to_string()
    }
}

fn parse_scalar_expr(
    raw: &str,
    table: &Table,
    resolver: &SingleTableResolver<'_>,
) -> Result<(ScalarExpr, String), String> {
    parse_scalar_expr_depth(raw, table, resolver, 0)
}

fn parse_scalar_expr_depth(
    raw: &str,
    table: &Table,
    resolver: &SingleTableResolver<'_>,
    depth: usize,
) -> Result<(ScalarExpr, String), String> {
    if depth > MAX_SCALAR_EXPR_DEPTH {
        return Err("Scalar expression nesting depth limit exceeded".into());
    }
    let s = strip_outer_parens(raw.trim());
    if s.is_empty() {
        return Err("Empty SELECT expression".into());
    }
    if let Some((op_idx, op)) = find_top_level_arith_op(s) {
        let left_str = s[..op_idx].trim();
        let right_str = s[op_idx + 1..].trim();
        if left_str.is_empty() || right_str.is_empty() {
            return Err(format!("Syntax error in arithmetic expression: '{}'", s));
        }
        let (left, _) = parse_scalar_expr_depth(left_str, table, resolver, depth + 1)?;
        let (right, _) = parse_scalar_expr_depth(right_str, table, resolver, depth + 1)?;
        return Ok((
            ScalarExpr::BinaryArith {
                op,
                left: Box::new(left),
                right: Box::new(right),
            },
            s.to_string(),
        ));
    }
    if (s.starts_with('\'') && s.ends_with('\'') && s.len() >= 2)
        || (s.starts_with('"') && s.ends_with('"') && s.len() >= 2)
    {
        let lit = unquote_sql_val(s);
        return Ok((ScalarExpr::Literal(lit.clone()), lit));
    }
    if s.eq_ignore_ascii_case("NULL") {
        return Ok((ScalarExpr::Literal(String::new()), "null".into()));
    }
    if s.parse::<f64>().is_ok_and(|f| f.is_finite()) {
        return Ok((ScalarExpr::Literal(s.to_string()), s.to_string()));
    }
    if let Some(rest) = s.strip_prefix('-') {
        let rest = rest.trim();
        if !rest.is_empty() {
            let (inner, _) = parse_scalar_expr_depth(rest, table, resolver, depth + 1)?;
            return Ok((
                ScalarExpr::BinaryArith {
                    op: ArithOp::Sub,
                    left: Box::new(ScalarExpr::Literal("0".to_string())),
                    right: Box::new(inner),
                },
                s.to_string(),
            ));
        }
    }
    if let Some(rest) = s.strip_prefix('+') {
        let rest = rest.trim();
        if !rest.is_empty() {
            let (inner, _) = parse_scalar_expr_depth(rest, table, resolver, depth + 1)?;
            return Ok((inner, s.to_string()));
        }
    }

    let upper = s.to_ascii_uppercase();
    if upper.starts_with("CASE ") && upper.ends_with(" END") {
        let mut body = s[5..s.len() - 4].trim();
        let mut branches = Vec::new();
        let mut else_expr = None;
        while !body.is_empty() {
            let bu = body.to_ascii_uppercase();
            if bu.starts_with("WHEN ") {
                let after_when = body[5..].trim();
                let Some(then_idx) = find_word_outside_quotes_and_parens(after_when, "THEN") else {
                    return Err(format!("Syntax error in CASE: missing THEN in '{}'", s));
                };
                let cond_str = after_when[..then_idx].trim();
                let after_then = after_when[then_idx + 4..].trim();
                let next_when = find_word_outside_quotes_and_parens(after_then, "WHEN");
                let next_else = find_word_outside_quotes_and_parens(after_then, "ELSE");
                let split_at = match (next_when, next_else) {
                    (Some(w), Some(e)) => Some(w.min(e)),
                    (Some(w), None) => Some(w),
                    (None, Some(e)) => Some(e),
                    (None, None) => None,
                };
                let (val_str, rest) = match split_at {
                    Some(idx) => (after_then[..idx].trim(), after_then[idx..].trim()),
                    None => (after_then, ""),
                };
                let cond_expr = parse_where_expr(cond_str, resolver)?;
                let (val_expr, _) = parse_scalar_expr_depth(val_str, table, resolver, depth + 1)?;
                branches.push((cond_expr, val_expr));
                body = rest;
            } else if bu.starts_with("ELSE ") {
                let (el_expr, _) =
                    parse_scalar_expr_depth(body[5..].trim(), table, resolver, depth + 1)?;
                else_expr = Some(Box::new(el_expr));
                break;
            } else {
                return Err(format!("Syntax error in CASE expression: '{}'", body));
            }
        }
        if branches.is_empty() {
            return Err(format!(
                "CASE expression requires at least one WHEN: '{}'",
                s
            ));
        }
        return Ok((
            ScalarExpr::Case {
                branches,
                else_expr,
            },
            "case".into(),
        ));
    }

    if let Some(lp) = s.find('(') {
        if s.ends_with(')') {
            let fname = s[..lp].trim().to_ascii_uppercase();
            let inner = s[lp + 1..s.len() - 1].trim();
            let args = split_sql_items_top_level(inner);
            match fname.as_str() {
                "UPPER" if args.len() == 1 => {
                    let (e, _) = parse_scalar_expr_depth(&args[0], table, resolver, depth + 1)?;
                    return Ok((ScalarExpr::Upper(Box::new(e)), s.to_string()));
                }
                "LOWER" if args.len() == 1 => {
                    let (e, _) = parse_scalar_expr_depth(&args[0], table, resolver, depth + 1)?;
                    return Ok((ScalarExpr::Lower(Box::new(e)), s.to_string()));
                }
                "LENGTH" if args.len() == 1 => {
                    let (e, _) = parse_scalar_expr_depth(&args[0], table, resolver, depth + 1)?;
                    return Ok((ScalarExpr::Length(Box::new(e)), s.to_string()));
                }
                "ABS" if args.len() == 1 => {
                    let (e, _) = parse_scalar_expr_depth(&args[0], table, resolver, depth + 1)?;
                    return Ok((ScalarExpr::Abs(Box::new(e)), s.to_string()));
                }
                "ROUND" if args.len() == 1 || args.len() == 2 => {
                    let (e, _) = parse_scalar_expr_depth(&args[0], table, resolver, depth + 1)?;
                    let digits = if args.len() == 2 {
                        Some(
                            args[1]
                                .trim()
                                .parse::<i32>()
                                .map_err(|_| format!("Invalid ROUND precision: '{}'", args[1]))?,
                        )
                    } else {
                        None
                    };
                    return Ok((ScalarExpr::Round(Box::new(e), digits), s.to_string()));
                }
                "SUBSTR" | "SUBSTRING" if args.len() == 2 || args.len() == 3 => {
                    let (e, _) = parse_scalar_expr_depth(&args[0], table, resolver, depth + 1)?;
                    let start_pos = args[1]
                        .trim()
                        .parse::<usize>()
                        .map_err(|_| format!("Invalid SUBSTR start: '{}'", args[1]))?;
                    let len_opt = if args.len() == 3 {
                        Some(
                            args[2]
                                .trim()
                                .parse::<usize>()
                                .map_err(|_| format!("Invalid SUBSTR length: '{}'", args[2]))?,
                        )
                    } else {
                        None
                    };
                    return Ok((
                        ScalarExpr::Substr(Box::new(e), start_pos, len_opt),
                        s.to_string(),
                    ));
                }
                "COALESCE" if !args.is_empty() => {
                    let mut parsed = Vec::with_capacity(args.len());
                    for a in &args {
                        let (e, _) = parse_scalar_expr_depth(a, table, resolver, depth + 1)?;
                        parsed.push(e);
                    }
                    return Ok((ScalarExpr::Coalesce(parsed), s.to_string()));
                }
                "CONCAT" if !args.is_empty() => {
                    let mut parsed = Vec::with_capacity(args.len());
                    for a in &args {
                        let (e, _) = parse_scalar_expr_depth(a, table, resolver, depth + 1)?;
                        parsed.push(e);
                    }
                    return Ok((ScalarExpr::Concat(parsed), s.to_string()));
                }
                "JSON_EXTRACT" if args.len() == 2 => {
                    let (doc, _) = parse_scalar_expr_depth(&args[0], table, resolver, depth + 1)?;
                    let (key, _) = parse_scalar_expr_depth(&args[1], table, resolver, depth + 1)?;
                    return Ok((
                        ScalarExpr::JsonExtract(Box::new(doc), Box::new(key)),
                        s.to_string(),
                    ));
                }
                "JSON_SET" if args.len() == 3 => {
                    let (doc, _) = parse_scalar_expr_depth(&args[0], table, resolver, depth + 1)?;
                    let (key, _) = parse_scalar_expr_depth(&args[1], table, resolver, depth + 1)?;
                    let (val, _) = parse_scalar_expr_depth(&args[2], table, resolver, depth + 1)?;
                    return Ok((
                        ScalarExpr::JsonSet(Box::new(doc), Box::new(key), Box::new(val)),
                        s.to_string(),
                    ));
                }
                "JSON_KEYS" if args.len() == 1 => {
                    let (doc, _) = parse_scalar_expr_depth(&args[0], table, resolver, depth + 1)?;
                    return Ok((ScalarExpr::JsonKeys(Box::new(doc)), s.to_string()));
                }
                "NOW" if args.is_empty() => {
                    return Ok((ScalarExpr::Now, s.to_string()));
                }
                "UNIX_EPOCH" if args.is_empty() => {
                    return Ok((ScalarExpr::UnixEpoch, s.to_string()));
                }
                "DATE_ADD" if args.len() == 2 => {
                    let (ts, _) = parse_scalar_expr_depth(&args[0], table, resolver, depth + 1)?;
                    let (secs, _) = parse_scalar_expr_depth(&args[1], table, resolver, depth + 1)?;
                    return Ok((
                        ScalarExpr::DateAdd(Box::new(ts), Box::new(secs)),
                        s.to_string(),
                    ));
                }
                "DATE_DIFF" if args.len() == 2 => {
                    let (t1, _) = parse_scalar_expr_depth(&args[0], table, resolver, depth + 1)?;
                    let (t2, _) = parse_scalar_expr_depth(&args[1], table, resolver, depth + 1)?;
                    return Ok((
                        ScalarExpr::DateDiff(Box::new(t1), Box::new(t2)),
                        s.to_string(),
                    ));
                }
                _ => {}
            }
        }
    }

    if s.eq_ignore_ascii_case("id") {
        Ok((ScalarExpr::Id, "id".to_string()))
    } else if let Some(idx) = table.columns.iter().position(|c| c.eq_ignore_ascii_case(s)) {
        Ok((ScalarExpr::Col(idx), table.columns[idx].clone()))
    } else {
        Err(format!("Column '{}' not found in '{}'", s, table.name))
    }
}

fn eval_scalar_expr(expr: &ScalarExpr, id: u64, row: &[String]) -> String {
    match expr {
        ScalarExpr::Id => id.to_string(),
        ScalarExpr::Col(idx) => row.get(*idx).cloned().unwrap_or_default(),
        ScalarExpr::Literal(s) => s.clone(),
        ScalarExpr::Upper(e) => eval_scalar_expr(e, id, row).to_uppercase(),
        ScalarExpr::Lower(e) => eval_scalar_expr(e, id, row).to_lowercase(),
        ScalarExpr::Length(e) => eval_scalar_expr(e, id, row).chars().count().to_string(),
        ScalarExpr::Abs(e) => {
            let v = eval_scalar_expr(e, id, row);
            if let Ok(n) = v.trim().parse::<f64>() {
                if !n.is_finite() {
                    return v;
                }
                let a = n.abs();
                if a.fract() == 0.0 && a.abs() < 1e15 {
                    format!("{}", a as i64)
                } else {
                    a.to_string()
                }
            } else {
                v
            }
        }
        ScalarExpr::Round(e, digits) => {
            let v = eval_scalar_expr(e, id, row);
            if let Ok(n) = v.trim().parse::<f64>() {
                if !n.is_finite() {
                    return v;
                }
                let d = digits.unwrap_or(0).clamp(0, 10);
                let factor = 10f64.powi(d);
                let r = (n * factor).round() / factor;
                if !r.is_finite() {
                    return v;
                }
                if d == 0 {
                    format!("{}", r as i64)
                } else {
                    format!("{:.*}", d as usize, r)
                }
            } else {
                v
            }
        }
        ScalarExpr::Substr(e, start_pos, len_opt) => {
            let v = eval_scalar_expr(e, id, row);
            let skip = start_pos.saturating_sub(1);
            let chars = v.chars().skip(skip);
            match len_opt {
                Some(len) => chars.take(*len).collect(),
                None => chars.collect(),
            }
        }
        ScalarExpr::Coalesce(args) => {
            for a in args {
                let v = eval_scalar_expr(a, id, row);
                if !v.is_empty() && !v.eq_ignore_ascii_case("NULL") {
                    return v;
                }
            }
            String::new()
        }
        ScalarExpr::Concat(args) => {
            let mut out = String::new();
            for a in args {
                out.push_str(&eval_scalar_expr(a, id, row));
            }
            out
        }
        ScalarExpr::BinaryArith { op, left, right } => {
            let lv = eval_scalar_expr(left, id, row);
            let rv = eval_scalar_expr(right, id, row);
            let (Ok(l), Ok(r)) = (lv.trim().parse::<f64>(), rv.trim().parse::<f64>()) else {
                return String::new();
            };
            if !l.is_finite() || !r.is_finite() {
                return String::new();
            }
            let res = match op {
                ArithOp::Add => l + r,
                ArithOp::Sub => l - r,
                ArithOp::Mul => l * r,
                ArithOp::Div => {
                    if r == 0.0 {
                        return String::new();
                    }
                    l / r
                }
            };
            if !res.is_finite() {
                return String::new();
            }
            format_arith_f64(res)
        }
        ScalarExpr::Now => datetime::now_iso8601(),
        ScalarExpr::UnixEpoch => datetime::unix_epoch_secs(),
        ScalarExpr::DateAdd(ts, secs) => {
            let ts_val = eval_scalar_expr(ts, id, row);
            let secs_val = eval_scalar_expr(secs, id, row);
            datetime::date_add(&ts_val, &secs_val)
        }
        ScalarExpr::DateDiff(t1, t2) => {
            let v1 = eval_scalar_expr(t1, id, row);
            let v2 = eval_scalar_expr(t2, id, row);
            datetime::date_diff(&v1, &v2)
        }
        ScalarExpr::Case {
            branches,
            else_expr,
        } => {
            for (cond, val_expr) in branches {
                if matches_where_expr(Some(cond), id, row) {
                    return eval_scalar_expr(val_expr, id, row);
                }
            }
            match else_expr {
                Some(e) => eval_scalar_expr(e, id, row),
                None => String::new(),
            }
        }
        ScalarExpr::JsonExtract(doc, key) => {
            let d = eval_scalar_expr(doc, id, row);
            let k = eval_scalar_expr(key, id, row);
            json_funcs::json_extract(&d, &k)
        }
        ScalarExpr::JsonSet(doc, key, val) => {
            let d = eval_scalar_expr(doc, id, row);
            let k = eval_scalar_expr(key, id, row);
            let v = eval_scalar_expr(val, id, row);
            json_funcs::json_set(&d, &k, &v)
        }
        ScalarExpr::JsonKeys(doc) => {
            let d = eval_scalar_expr(doc, id, row);
            json_funcs::json_keys(&d)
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

#[derive(Debug, Clone)]
struct SecondaryIndex {
    name: String,
    table_name: String,
    col_name: String,
    col_idx: Option<usize>,
    entries: HashMap<String, BTreeSet<u64>>,
}

impl SecondaryIndex {
    fn build(name: String, table: &Table, col_name: String, col_idx: Option<usize>) -> Self {
        let mut entries: HashMap<String, BTreeSet<u64>> = HashMap::new();
        for (&id, row) in &table.rows {
            let val = match col_idx {
                None => id.to_string(),
                Some(idx) => row.get(idx).cloned().unwrap_or_default(),
            };
            entries.entry(val).or_default().insert(id);
        }
        Self {
            name,
            table_name: table.name.clone(),
            col_name,
            col_idx,
            entries,
        }
    }

    fn insert_row(&mut self, id: u64, row: &[String]) {
        let val = match self.col_idx {
            None => id.to_string(),
            Some(idx) => row.get(idx).cloned().unwrap_or_default(),
        };
        self.entries.entry(val).or_default().insert(id);
    }

    fn remove_row(&mut self, id: u64, row: &[String]) {
        let val = match self.col_idx {
            None => id.to_string(),
            Some(idx) => row.get(idx).cloned().unwrap_or_default(),
        };
        if let Some(set) = self.entries.get_mut(&val) {
            set.remove(&id);
            if set.is_empty() {
                self.entries.remove(&val);
            }
        }
    }

    fn clear(&mut self) {
        self.entries.clear();
    }
}

fn strip_prefix_words_ci<'a>(s: &'a str, words: &[&str]) -> Option<&'a str> {
    let mut cur = s.trim_start();
    for word in words {
        if cur.len() < word.len() {
            return None;
        }
        let (head, tail) = cur.split_at(word.len());
        if !head.eq_ignore_ascii_case(word) {
            return None;
        }
        if !tail.starts_with(|c: char| c.is_ascii_whitespace()) {
            return None;
        }
        cur = tail.trim_start();
    }
    Some(cur)
}

#[derive(Debug, Clone)]
struct HnswNode {
    row_id: u64,
    vec: Vec<f64>,
    layers: Vec<Vec<usize>>,
    deleted: bool,
}

#[derive(Debug, Clone)]
struct HnswIndex {
    name: String,
    table_name: String,
    col_name: String,
    col_idx: usize,
    nodes: Vec<HnswNode>,
    id_to_node: HashMap<u64, usize>,
    entry_point: Option<usize>,
    max_level: usize,
    m: usize,
    m_max0: usize,
    ef_construction: usize,
    ef_search: usize,
    rng_state: u64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct OrdDist(f64, usize);

impl Eq for OrdDist {}

impl Ord for OrdDist {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0
            .partial_cmp(&other.0)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| self.1.cmp(&other.1))
    }
}

impl PartialOrd for OrdDist {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl HnswIndex {
    fn clear(&mut self) {
        self.nodes.clear();
        self.id_to_node.clear();
        self.entry_point = None;
        self.max_level = 0;
    }

    fn new(name: String, table_name: String, col_name: String, col_idx: usize) -> Self {
        Self {
            name,
            table_name,
            col_name,
            col_idx,
            nodes: Vec::new(),
            id_to_node: HashMap::new(),
            entry_point: None,
            max_level: 0,
            m: 16,
            m_max0: 32,
            ef_construction: 64,
            ef_search: 64,
            rng_state: 0x9E37_79B9_7F4A_7C15,
        }
    }

    fn build(name: String, table: &Table, col_name: String, col_idx: usize) -> Self {
        let mut idx = Self::new(name, table.name.clone(), col_name, col_idx);
        for (&id, row) in &table.rows {
            if let Some(cell) = row.get(col_idx) {
                if let Some(v) = parse_vec(cell) {
                    idx.insert(id, v);
                }
            }
        }
        idx
    }

    fn next_random_level(&mut self) -> usize {
        self.rng_state = self
            .rng_state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let u = ((self.rng_state >> 11) as f64) / ((1u64 << 53) as f64);
        let u = u.clamp(1e-9, 1.0 - 1e-9);
        let ml = 1.0 / (self.m as f64).ln();
        ((-u.ln()) * ml).floor().min(15.0) as usize
    }

    fn dist(&self, a: &[f64], b: &[f64]) -> f64 {
        1.0 - cosine_sim(a, b)
    }

    fn search_layer(&self, query: &[f64], entry: usize, ef: usize, layer: usize) -> Vec<OrdDist> {
        let mut visited = HashSet::new();
        let mut candidates: BinaryHeap<Reverse<OrdDist>> = BinaryHeap::new();
        let mut results: BinaryHeap<OrdDist> = BinaryHeap::new();

        let d0 = self.dist(query, &self.nodes[entry].vec);
        visited.insert(entry);
        candidates.push(Reverse(OrdDist(d0, entry)));
        results.push(OrdDist(d0, entry));

        while let Some(Reverse(OrdDist(c_dist, c_idx))) = candidates.pop() {
            let worst_dist = results.peek().map(|x| x.0).unwrap_or(f64::INFINITY);
            if c_dist > worst_dist && results.len() >= ef {
                break;
            }
            if layer < self.nodes[c_idx].layers.len() {
                for &nb in &self.nodes[c_idx].layers[layer] {
                    if !visited.insert(nb) {
                        continue;
                    }
                    let d = self.dist(query, &self.nodes[nb].vec);
                    let worst = results.peek().map(|x| x.0).unwrap_or(f64::INFINITY);
                    if d < worst || results.len() < ef {
                        candidates.push(Reverse(OrdDist(d, nb)));
                        results.push(OrdDist(d, nb));
                        if results.len() > ef {
                            results.pop();
                        }
                    }
                }
            }
        }
        let mut out: Vec<OrdDist> = results.into_vec();
        out.sort();
        out
    }

    fn insert(&mut self, row_id: u64, vec: Vec<f64>) {
        if let Some(&old_idx) = self.id_to_node.get(&row_id) {
            self.nodes[old_idx].deleted = true;
        }
        let level = self.next_random_level();
        let new_idx = self.nodes.len();
        self.nodes.push(HnswNode {
            row_id,
            vec,
            layers: vec![Vec::new(); level + 1],
            deleted: false,
        });
        self.id_to_node.insert(row_id, new_idx);

        let Some(mut curr_ep) = self.entry_point else {
            self.entry_point = Some(new_idx);
            self.max_level = level;
            return;
        };

        let mut curr_dist = self.dist(&self.nodes[new_idx].vec, &self.nodes[curr_ep].vec);
        if self.max_level > level {
            for l in (level + 1..=self.max_level).rev() {
                let mut changed = true;
                while changed {
                    changed = false;
                    if l < self.nodes[curr_ep].layers.len() {
                        for &nb in &self.nodes[curr_ep].layers[l] {
                            let d = self.dist(&self.nodes[new_idx].vec, &self.nodes[nb].vec);
                            if d < curr_dist {
                                curr_dist = d;
                                curr_ep = nb;
                                changed = true;
                            }
                        }
                    }
                }
            }
        }

        let top_connect = level.min(self.max_level);
        for l in (0..=top_connect).rev() {
            let candidates =
                self.search_layer(&self.nodes[new_idx].vec, curr_ep, self.ef_construction, l);
            let m_max = if l == 0 { self.m_max0 } else { self.m };
            let selected: Vec<usize> = candidates.iter().take(m_max).map(|x| x.1).collect();
            self.nodes[new_idx].layers[l] = selected.clone();
            for nb in selected {
                if l < self.nodes[nb].layers.len() {
                    self.nodes[nb].layers[l].push(new_idx);
                    if self.nodes[nb].layers[l].len() > m_max {
                        let nb_vec = self.nodes[nb].vec.clone();
                        let mut scored: Vec<OrdDist> = self.nodes[nb].layers[l]
                            .iter()
                            .map(|&other| {
                                OrdDist(self.dist(&nb_vec, &self.nodes[other].vec), other)
                            })
                            .collect();
                        scored.sort();
                        scored.truncate(m_max);
                        self.nodes[nb].layers[l] = scored.into_iter().map(|x| x.1).collect();
                    }
                }
            }
            if let Some(first) = candidates.first() {
                curr_ep = first.1;
            }
        }

        if level > self.max_level {
            self.max_level = level;
            self.entry_point = Some(new_idx);
        }
    }

    fn remove(&mut self, row_id: u64) {
        if let Some(node_idx) = self.id_to_node.remove(&row_id) {
            self.nodes[node_idx].deleted = true;
        }
    }

    fn search(&self, query: &[f64], top_k: usize) -> Vec<(f64, u64)> {
        if top_k == 0 || self.id_to_node.is_empty() {
            return Vec::new();
        }
        let mut curr_ep = match self.entry_point {
            Some(ep) => ep,
            None => return Vec::new(),
        };
        let mut curr_dist = self.dist(query, &self.nodes[curr_ep].vec);
        for l in (1..=self.max_level).rev() {
            let mut changed = true;
            while changed {
                changed = false;
                if l < self.nodes[curr_ep].layers.len() {
                    for &nb in &self.nodes[curr_ep].layers[l] {
                        let d = self.dist(query, &self.nodes[nb].vec);
                        if d < curr_dist {
                            curr_dist = d;
                            curr_ep = nb;
                            changed = true;
                        }
                    }
                }
            }
        }
        let ef = self.ef_search.max(top_k * 2);
        let candidates = self.search_layer(query, curr_ep, ef, 0);
        let mut out: Vec<(f64, u64)> = candidates
            .into_iter()
            .filter(|OrdDist(_, idx)| !self.nodes[*idx].deleted)
            .map(|OrdDist(_, idx)| {
                let sim = cosine_sim(query, &self.nodes[idx].vec);
                (sim, self.nodes[idx].row_id)
            })
            .collect();
        out.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));
        out.truncate(top_k);
        out
    }
}

fn tokenize_fts(text: &str) -> Vec<String> {
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_ascii_lowercase())
        .collect()
}

#[derive(Debug, Clone)]
struct FtsIndex {
    name: String,
    table_name: String,
    col_name: String,
    col_idx: usize,
    postings: HashMap<String, HashMap<u64, usize>>,
    doc_lengths: HashMap<u64, usize>,
    total_len: usize,
}

impl FtsIndex {
    fn clear(&mut self) {
        self.postings.clear();
        self.doc_lengths.clear();
        self.total_len = 0;
    }

    fn build(name: String, table: &Table, col_name: String, col_idx: usize) -> Self {
        let mut idx = Self {
            name,
            table_name: table.name.clone(),
            col_name,
            col_idx,
            postings: HashMap::new(),
            doc_lengths: HashMap::new(),
            total_len: 0,
        };
        for (&id, row) in &table.rows {
            let text = row.get(col_idx).map(|s| s.as_str()).unwrap_or("");
            idx.insert_doc(id, text);
        }
        idx
    }

    fn insert_doc(&mut self, row_id: u64, text: &str) {
        let tokens = tokenize_fts(text);
        let len = tokens.len();
        self.doc_lengths.insert(row_id, len);
        self.total_len += len;
        let mut tf_map: HashMap<String, usize> = HashMap::new();
        for tok in tokens {
            *tf_map.entry(tok).or_insert(0) += 1;
        }
        for (term, tf) in tf_map {
            self.postings.entry(term).or_default().insert(row_id, tf);
        }
    }

    fn remove_doc(&mut self, row_id: u64, old_text: &str) {
        if let Some(len) = self.doc_lengths.remove(&row_id) {
            self.total_len = self.total_len.saturating_sub(len);
        }
        for tok in tokenize_fts(old_text) {
            if let Some(posting) = self.postings.get_mut(&tok) {
                posting.remove(&row_id);
                if posting.is_empty() {
                    self.postings.remove(&tok);
                }
            }
        }
    }

    fn search(&self, query: &str, top_k: usize) -> Vec<(f64, u64)> {
        let n_docs = self.doc_lengths.len() as f64;
        if n_docs == 0.0 || top_k == 0 || self.total_len == 0 {
            return Vec::new();
        }
        let avgdl = (self.total_len as f64) / n_docs;
        let k1 = 1.5f64;
        let b = 0.75f64;

        let mut scores: HashMap<u64, f64> = HashMap::new();
        for q in tokenize_fts(query) {
            let Some(posting) = self.postings.get(&q) else {
                continue;
            };
            let df = posting.len() as f64;
            let idf = ((n_docs - df + 0.5) / (df + 0.5) + 1.0).ln();
            for (&doc_id, &tf) in posting {
                let dl = *self.doc_lengths.get(&doc_id).unwrap_or(&0) as f64;
                let tf_f = tf as f64;
                let denom = tf_f + k1 * (1.0 - b + b * (dl / avgdl));
                let s = idf * (tf_f * (k1 + 1.0)) / denom;
                *scores.entry(doc_id).or_insert(0.0) += s;
            }
        }

        let mut out: Vec<(f64, u64)> = scores
            .into_iter()
            .filter(|(_, s)| *s > 0.0)
            .map(|(id, s)| (s, id))
            .collect();
        out.sort_by(|a, b| {
            b.0.partial_cmp(&a.0)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| a.1.cmp(&b.1))
        });
        out.truncate(top_k);
        out
    }
}

const SHA256_K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

fn sha256(data: &[u8]) -> [u8; 32] {
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];
    let bit_len = (data.len() as u64) * 8;
    let mut padded = data.to_vec();
    padded.push(0x80);
    while (padded.len() % 64) != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in padded.as_chunks::<64>().0 {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(SHA256_K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }
        for (slot, val) in h.iter_mut().zip([a, b, c, d, e, f, g, hh]) {
            *slot = slot.wrapping_add(val);
        }
    }
    let mut out = [0u8; 32];
    for (i, word) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut k_block = [0u8; 64];
    if key.len() > 64 {
        let hashed = sha256(key);
        k_block[..32].copy_from_slice(&hashed);
    } else {
        k_block[..key.len()].copy_from_slice(key);
    }
    let mut ipad = [0x36u8; 64];
    let mut opad = [0x5cu8; 64];
    for i in 0..64 {
        ipad[i] ^= k_block[i];
        opad[i] ^= k_block[i];
    }
    let mut inner = Vec::with_capacity(64 + data.len());
    inner.extend_from_slice(&ipad);
    inner.extend_from_slice(data);
    let inner_hash = sha256(&inner);

    let mut outer = Vec::with_capacity(64 + 32);
    outer.extend_from_slice(&opad);
    outer.extend_from_slice(&inner_hash);
    sha256(&outer)
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

#[inline]
fn chacha_quarter_round(s: &mut [u32; 16], a: usize, b: usize, c: usize, d: usize) {
    s[a] = s[a].wrapping_add(s[b]);
    s[d] = (s[d] ^ s[a]).rotate_left(16);
    s[c] = s[c].wrapping_add(s[d]);
    s[b] = (s[b] ^ s[c]).rotate_left(12);
    s[a] = s[a].wrapping_add(s[b]);
    s[d] = (s[d] ^ s[a]).rotate_left(8);
    s[c] = s[c].wrapping_add(s[d]);
    s[b] = (s[b] ^ s[c]).rotate_left(7);
}

fn chacha20_block(key: &[u8; 32], counter: u32, nonce: &[u8; 12]) -> [u8; 64] {
    let mut state = [0u32; 16];
    state[0] = 0x61707865;
    state[1] = 0x3320646e;
    state[2] = 0x79622d32;
    state[3] = 0x6b206574;
    for i in 0..8 {
        state[4 + i] =
            u32::from_le_bytes([key[i * 4], key[i * 4 + 1], key[i * 4 + 2], key[i * 4 + 3]]);
    }
    state[12] = counter;
    for i in 0..3 {
        state[13 + i] = u32::from_le_bytes([
            nonce[i * 4],
            nonce[i * 4 + 1],
            nonce[i * 4 + 2],
            nonce[i * 4 + 3],
        ]);
    }
    let mut working = state;
    for _ in 0..10 {
        chacha_quarter_round(&mut working, 0, 4, 8, 12);
        chacha_quarter_round(&mut working, 1, 5, 9, 13);
        chacha_quarter_round(&mut working, 2, 6, 10, 14);
        chacha_quarter_round(&mut working, 3, 7, 11, 15);
        chacha_quarter_round(&mut working, 0, 5, 10, 15);
        chacha_quarter_round(&mut working, 1, 6, 11, 12);
        chacha_quarter_round(&mut working, 2, 7, 8, 13);
        chacha_quarter_round(&mut working, 3, 4, 9, 14);
    }
    let mut out = [0u8; 64];
    for i in 0..16 {
        let word = working[i].wrapping_add(state[i]);
        out[i * 4..i * 4 + 4].copy_from_slice(&word.to_le_bytes());
    }
    out
}

fn chacha20_xor(key: &[u8; 32], nonce: &[u8; 12], data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(data.len());
    for (idx, chunk) in data.chunks(64).enumerate() {
        let ks = chacha20_block(key, (idx as u32).wrapping_add(1), nonce);
        for (b, k) in chunk.iter().zip(ks.iter()) {
            out.push(b ^ k);
        }
    }
    out
}

static NONCE_COUNTER: AtomicU64 = AtomicU64::new(1);

fn random_nonce_12() -> [u8; 12] {
    let mut nonce = [0u8; 12];
    #[cfg(unix)]
    if let Ok(mut f) = File::open("/dev/urandom") {
        use std::io::Read;
        if f.read_exact(&mut nonce).is_ok() {
            return nonce;
        }
    }
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    let h1 = RandomState::new().build_hasher().finish().to_le_bytes();
    let cnt = NONCE_COUNTER.fetch_add(1, Ordering::Relaxed).to_le_bytes();
    nonce[..8].copy_from_slice(&h1);
    nonce[8..12].copy_from_slice(&cnt[..4]);
    nonce
}

fn pbkdf2_hmac_sha256_32(password: &[u8], salt: &[u8], iterations: u32) -> [u8; 32] {
    let mut salt_block = Vec::with_capacity(salt.len() + 4);
    salt_block.extend_from_slice(salt);
    salt_block.extend_from_slice(&1u32.to_be_bytes());
    let mut u = hmac_sha256(password, &salt_block);
    let mut out = u;
    for _ in 1..iterations {
        u = hmac_sha256(password, &u);
        for i in 0..32 {
            out[i] ^= u[i];
        }
    }
    out
}

fn derive_wal_keys(passphrase: &[u8]) -> ([u8; 32], [u8; 32]) {
    type KeyCache = (Vec<u8>, [u8; 32], [u8; 32]);
    static DERIVED_CACHE: std::sync::OnceLock<Mutex<Option<KeyCache>>> = std::sync::OnceLock::new();
    let cache = DERIVED_CACHE.get_or_init(|| Mutex::new(None));
    if let Ok(guard) = cache.lock() {
        if let Some((ref cached_pass, enc, mac)) = *guard {
            if cached_pass.as_slice() == passphrase {
                return (enc, mac);
            }
        }
    }
    const PBKDF2_ITERS: u32 = 10_000;
    let enc_key = pbkdf2_hmac_sha256_32(passphrase, b"sqlite-luna:wal-enc-v2", PBKDF2_ITERS);
    let mac_key = pbkdf2_hmac_sha256_32(passphrase, b"sqlite-luna:wal-mac-v2", PBKDF2_ITERS);
    if let Ok(mut guard) = cache.lock() {
        *guard = Some((passphrase.to_vec(), enc_key, mac_key));
    }
    (enc_key, mac_key)
}

fn to_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push_str(&format!("{:02x}", b));
    }
    out
}

fn from_hex(hex: &str) -> Option<Vec<u8>> {
    if !hex.len().is_multiple_of(2) {
        return None;
    }
    let mut bytes = Vec::with_capacity(hex.len() / 2);
    for i in (0..hex.len()).step_by(2) {
        let b = u8::from_str_radix(&hex[i..i + 2], 16).ok()?;
        bytes.push(b);
    }
    Some(bytes)
}

fn crc32(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &b in data {
        crc ^= b as u32;
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

fn wal_encrypt_v2(data: &[u8], key: &[u8]) -> String {
    let (enc_key, mac_key) = derive_wal_keys(key);
    let nonce = random_nonce_12();
    let ct = chacha20_xor(&enc_key, &nonce, data);
    let mut mac_input = Vec::with_capacity(nonce.len() + ct.len());
    mac_input.extend_from_slice(&nonce);
    mac_input.extend_from_slice(&ct);
    let tag = hmac_sha256(&mac_key, &mac_input);
    format!("ENC2:{}:{}:{}", to_hex(&nonce), to_hex(&tag), to_hex(&ct))
}

fn wal_decrypt_v2(line: &str, key: &[u8]) -> Option<String> {
    let rest = line.strip_prefix("ENC2:")?;
    let mut parts = rest.splitn(3, ':');
    let nonce_vec = from_hex(parts.next()?)?;
    let tag_vec = from_hex(parts.next()?)?;
    let ct = from_hex(parts.next()?)?;
    if nonce_vec.len() != 12 || tag_vec.len() != 32 {
        return None;
    }
    let mut nonce = [0u8; 12];
    nonce.copy_from_slice(&nonce_vec);
    let (enc_key, mac_key) = derive_wal_keys(key);
    let mut mac_input = Vec::with_capacity(12 + ct.len());
    mac_input.extend_from_slice(&nonce);
    mac_input.extend_from_slice(&ct);
    let expected_tag = hmac_sha256(&mac_key, &mac_input);
    if !constant_time_eq(&tag_vec, &expected_tag) {
        return None;
    }
    let pt = chacha20_xor(&enc_key, &nonce, &ct);
    String::from_utf8(pt).ok()
}

fn wal_unhex_xor(line: &str, key: &[u8]) -> Option<String> {
    let hex = line.strip_prefix("ENC:")?;
    if !hex.len().is_multiple_of(2) {
        return None;
    }
    let mut bytes = Vec::with_capacity(hex.len() / 2);
    for i in (0..hex.len()).step_by(2) {
        let b = u8::from_str_radix(&hex[i..i + 2], 16).ok()?;
        bytes.push(b ^ key[(i / 2) % key.len()]);
    }
    String::from_utf8(bytes).ok()
}

fn encode_wal_line(sql: &str, db_key: Option<&str>) -> String {
    if let Some(k) = db_key {
        wal_encrypt_v2(sql.as_bytes(), k.as_bytes())
    } else {
        format!("CHK:{:08x}:{}", crc32(sql.as_bytes()), sql)
    }
}

fn decode_wal_line(line: &str, db_key: Option<&str>) -> Result<String, String> {
    if line.starts_with("ENC2:") {
        return match db_key {
            Some(k) => wal_decrypt_v2(line, k.as_bytes()).ok_or_else(|| {
                "Failed to decrypt/authenticate WAL (wrong LUNA_DB_KEY or tampered WAL)".to_string()
            }),
            None => Err("Encrypted WAL requires LUNA_DB_KEY".into()),
        };
    }
    let allow_legacy = std::env::var("LUNA_ALLOW_LEGACY_WAL")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    if line.starts_with("ENC:") {
        if !allow_legacy {
            return Err(
                "Legacy unauthenticated ENC: WAL rejected (set LUNA_ALLOW_LEGACY_WAL=1 to migrate)"
                    .into(),
            );
        }
        return match db_key {
            Some(k) => wal_unhex_xor(line, k.as_bytes())
                .ok_or_else(|| "Failed to decrypt legacy WAL (wrong LUNA_DB_KEY)".to_string()),
            None => Err("Encrypted WAL requires LUNA_DB_KEY".into()),
        };
    }
    if db_key.is_some() && !allow_legacy {
        return Err("Plaintext WAL line rejected while LUNA_DB_KEY encryption is active".into());
    }
    if let Some(rest) = line.strip_prefix("CHK:") {
        let Some((hex_crc, sql)) = rest.split_once(':') else {
            return Err("Corrupted WAL checksum header".into());
        };
        let expected =
            u32::from_str_radix(hex_crc, 16).map_err(|_| "Invalid WAL CRC32 hex".to_string())?;
        let actual = crc32(sql.as_bytes());
        if expected != actual {
            return Err(format!(
                "WAL checksum mismatch (expected {:08x}, got {:08x})",
                expected, actual
            ));
        }
        return Ok(sql.to_string());
    }
    Ok(line.to_string())
}

fn open_secure_file(path: &Path, append: bool, truncate: bool) -> Result<File, String> {
    let mut opts = OpenOptions::new();
    opts.create(true);
    if append {
        opts.append(true);
    } else {
        opts.write(true);
        if truncate {
            opts.truncate(true);
        }
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let file = opts.open(path).map_err(|e| e.to_string())?;
    set_secure_permissions(path);
    Ok(file)
}

fn set_secure_permissions(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
    }
    #[cfg(not(unix))]
    let _ = path;
}

fn is_pid_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    #[cfg(target_os = "linux")]
    {
        Path::new(&format!("/proc/{}", pid)).exists()
    }
    #[cfg(all(unix, not(target_os = "linux")))]
    {
        extern "C" {
            fn kill(pid: i32, sig: i32) -> i32;
        }
        let Ok(signed_pid) = i32::try_from(pid) else {
            return false;
        };
        let rc = unsafe { kill(signed_pid, 0) };
        if rc == 0 {
            return true;
        }
        std::io::Error::last_os_error().kind() == std::io::ErrorKind::PermissionDenied
    }
    #[cfg(windows)]
    {
        const PROCESS_QUERY_LIMITED_INFORMATION: u32 = 0x1000;
        extern "system" {
            fn OpenProcess(
                dw_desired_access: u32,
                b_inherit_handle: i32,
                dw_process_id: u32,
            ) -> *mut std::ffi::c_void;
            fn CloseHandle(h_object: *mut std::ffi::c_void) -> i32;
        }
        let handle = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
        if !handle.is_null() {
            unsafe {
                CloseHandle(handle);
            }
            return true;
        }
        std::io::Error::last_os_error().kind() == std::io::ErrorKind::PermissionDenied
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = pid;
        false
    }
}

fn acquire_db_lock(lock_path: &Path, db_path: &Path) -> Result<(), String> {
    for _ in 0..2 {
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        match opts.open(lock_path) {
            Ok(mut f) => {
                let _ = write!(f, "{}", std::process::id());
                let _ = f.sync_data();
                return Ok(());
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                if let Ok(contents) = std::fs::read_to_string(lock_path) {
                    if let Ok(pid) = contents.trim().parse::<u32>() {
                        if pid != std::process::id() && !is_pid_alive(pid) {
                            let _ = std::fs::remove_file(lock_path);
                            continue;
                        }
                        return Err(format!(
                            "Database '{}' is already locked by PID {}",
                            db_path.display(),
                            pid
                        ));
                    }
                }
                return Err(format!(
                    "Database '{}' is already locked ({})",
                    db_path.display(),
                    lock_path.display()
                ));
            }
            Err(e) => return Err(format!("Failed to acquire lock: {}", e)),
        }
    }
    Err(format!(
        "Failed to acquire lock for '{}'",
        db_path.display()
    ))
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

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ColumnConstraint {
    pub not_null: bool,
    pub unique: bool,
    pub primary_key: bool,
    pub default_value: Option<String>,
    pub check_expr: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForeignKey {
    pub col_name: String,
    pub ref_table: String,
    pub ref_col: String,
}

const ROW_CHUNK_SIZE: u64 = 1024;

#[derive(Debug, Clone, Default)]
pub struct ChunkedRows {
    chunks: BTreeMap<u64, Arc<BTreeMap<u64, Vec<String>>>>,
    len: usize,
}

impl ChunkedRows {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    fn chunk_id(id: u64) -> u64 {
        id / ROW_CHUNK_SIZE
    }

    pub fn contains_key(&self, id: &u64) -> bool {
        self.chunks
            .get(&Self::chunk_id(*id))
            .is_some_and(|c| c.contains_key(id))
    }

    pub fn get(&self, id: &u64) -> Option<&Vec<String>> {
        self.chunks
            .get(&Self::chunk_id(*id))
            .and_then(|c| c.get(id))
    }

    pub fn insert(&mut self, id: u64, row: Vec<String>) -> Option<Vec<String>> {
        let cid = Self::chunk_id(id);
        let chunk_arc = self
            .chunks
            .entry(cid)
            .or_insert_with(|| Arc::new(BTreeMap::new()));
        let chunk = Arc::make_mut(chunk_arc);
        let prev = chunk.insert(id, row);
        if prev.is_none() {
            self.len += 1;
        }
        prev
    }

    pub fn remove(&mut self, id: &u64) -> Option<Vec<String>> {
        let cid = Self::chunk_id(*id);
        let chunk_arc = self.chunks.get_mut(&cid)?;
        let chunk = Arc::make_mut(chunk_arc);
        let removed = chunk.remove(id);
        if removed.is_some() {
            self.len = self.len.saturating_sub(1);
            if chunk.is_empty() {
                self.chunks.remove(&cid);
            }
        }
        removed
    }

    pub fn iter(&self) -> impl Iterator<Item = (&u64, &Vec<String>)> {
        self.chunks.values().flat_map(|c| c.iter())
    }

    pub fn iter_rev(&self) -> impl Iterator<Item = (&u64, &Vec<String>)> {
        self.chunks.values().rev().flat_map(|c| c.iter().rev())
    }

    pub fn range_inclusive(
        &self,
        start_id: u64,
        end_id: u64,
    ) -> Box<dyn Iterator<Item = (&u64, &Vec<String>)> + '_> {
        if start_id > end_id {
            return Box::new(std::iter::empty());
        }
        let sc = Self::chunk_id(start_id);
        let ec = Self::chunk_id(end_id);
        Box::new(
            self.chunks
                .range(sc..=ec)
                .flat_map(move |(_, c)| c.range(start_id..=end_id)),
        )
    }

    pub fn values(&self) -> impl Iterator<Item = &Vec<String>> {
        self.chunks.values().flat_map(|c| c.values())
    }

    pub fn values_mut(&mut self) -> impl Iterator<Item = &mut Vec<String>> {
        self.chunks
            .values_mut()
            .flat_map(|c| Arc::make_mut(c).values_mut())
    }

    pub fn clear(&mut self) {
        self.chunks.clear();
        self.len = 0;
    }
}

impl<'a> IntoIterator for &'a ChunkedRows {
    type Item = (&'a u64, &'a Vec<String>);
    type IntoIter = Box<dyn Iterator<Item = Self::Item> + 'a>;

    fn into_iter(self) -> Self::IntoIter {
        Box::new(self.iter())
    }
}

#[derive(Debug, Clone)]
pub struct Table {
    pub name: String,
    pub columns: Vec<String>,
    pub constraints: Vec<ColumnConstraint>,
    pub foreign_keys: Vec<ForeignKey>,
    pub rows: ChunkedRows,
    pub next_id: u64,
    pub row_expirations: HashMap<u64, u64>,
}

impl Table {
    #[inline]
    pub fn is_row_expired(&self, id: u64, now_secs: u64) -> bool {
        self.row_expirations
            .get(&id)
            .is_some_and(|&exp| ttl::is_expired(exp, now_secs))
    }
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

const MAX_MVCC_VERSIONS: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TriggerEvent {
    Insert,
    Update,
    Delete,
}

impl TriggerEvent {
    pub fn as_str(&self) -> &'static str {
        match self {
            TriggerEvent::Insert => "INSERT",
            TriggerEvent::Update => "UPDATE",
            TriggerEvent::Delete => "DELETE",
        }
    }
}

#[derive(Debug, Clone)]
pub struct TriggerDef {
    pub name: String,
    pub event: TriggerEvent,
    pub table_name: String,
    pub body_sql: String,
}

#[derive(Debug, Clone)]
struct EngineSnapshot {
    tables: HashMap<String, Arc<Table>>,
    views: HashMap<String, String>,
    triggers: HashMap<String, TriggerDef>,
    secondary_indexes: HashMap<String, SecondaryIndex>,
    vector_indexes: HashMap<String, HnswIndex>,
    fts_indexes: HashMap<String, FtsIndex>,
}

const MAX_EXEC_DEPTH: usize = 8;

thread_local! {
    static CURRENT_SESSION_ID: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
    static CURRENT_RBAC_ROLE: std::cell::Cell<Option<rbac::Role>> = const { std::cell::Cell::new(None) };
    static EXEC_DEPTH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static REPLAYING_WAL: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static ACTIVE_CTES: std::cell::RefCell<HashMap<String, String>> = std::cell::RefCell::new(HashMap::new());
}

fn is_valid_sql_identifier(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name.chars().enumerate().all(|(i, c)| {
            if i == 0 {
                c.is_ascii_alphabetic() || c == '_'
            } else {
                c.is_ascii_alphanumeric() || c == '_'
            }
        })
}

fn take_sql_word(input: &str) -> (&str, &str) {
    let split_at = input.find(char::is_whitespace).unwrap_or(input.len());
    (&input[..split_at], input[split_at..].trim_start())
}

fn parse_savepoint_name(input: &str, allow_keyword: bool) -> Result<String, String> {
    let (first, rest) = take_sql_word(input.trim());
    let name = if allow_keyword && first.eq_ignore_ascii_case("SAVEPOINT") {
        let (name, trailing) = take_sql_word(rest);
        if !trailing.is_empty() {
            return Err("Expected one savepoint name.".into());
        }
        name
    } else if rest.is_empty() {
        first
    } else {
        return Err("Expected one savepoint name.".into());
    };

    if !is_valid_sql_identifier(name) {
        return Err(format!("Invalid savepoint name '{}'.", name));
    }
    Ok(name.to_ascii_lowercase())
}

fn transaction_result(start: &Instant, ok: bool, message: impl Into<String>) -> QueryResult {
    QueryResult {
        ok,
        engine_core: "OLTP-Core",
        elapsed_us: start.elapsed().as_micros(),
        columns: vec![],
        rows: vec![],
        message: message.into(),
    }
}

struct ExecDepthGuard;
impl ExecDepthGuard {
    fn enter() -> Result<Self, String> {
        let cur = EXEC_DEPTH.with(|d| d.get());
        if cur >= MAX_EXEC_DEPTH {
            return Err(format!(
                "Query recursion depth limit ({}) exceeded",
                MAX_EXEC_DEPTH
            ));
        }
        EXEC_DEPTH.with(|d| d.set(cur + 1));
        Ok(Self)
    }
}
impl Drop for ExecDepthGuard {
    fn drop(&mut self) {
        EXEC_DEPTH.with(|d| d.set(d.get().saturating_sub(1)));
    }
}

struct CteGuard {
    name: String,
    prev: Option<String>,
}
impl CteGuard {
    fn push(name: String, sql: String) -> Self {
        let prev = ACTIVE_CTES.with(|m| m.borrow_mut().insert(name.clone(), sql));
        Self { name, prev }
    }
}
impl Drop for CteGuard {
    fn drop(&mut self) {
        ACTIVE_CTES.with(|m| {
            let mut map = m.borrow_mut();
            if let Some(old) = self.prev.take() {
                map.insert(self.name.clone(), old);
            } else {
                map.remove(&self.name);
            }
        });
    }
}

fn current_session_key() -> u64 {
    if let Some(id) = CURRENT_SESSION_ID.with(|c| c.get()) {
        return id;
    }
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    std::thread::current().id().hash(&mut h);
    h.finish()
}

struct SessionGuard(Option<u64>);
impl Drop for SessionGuard {
    fn drop(&mut self) {
        CURRENT_SESSION_ID.with(|c| c.set(self.0));
    }
}

struct RbacRoleGuard(Option<rbac::Role>);
impl Drop for RbacRoleGuard {
    fn drop(&mut self) {
        CURRENT_RBAC_ROLE.with(|c| c.set(self.0));
    }
}

#[derive(Debug, Default)]
struct TransactionState {
    active: bool,
    owner_session: Option<u64>,
    snapshot: Option<EngineSnapshot>,
    wal_buffer: Vec<String>,
    has_writes: bool,
    savepoints: Vec<TransactionSavepoint>,
    savepoint_started_transaction: bool,
}

#[derive(Debug, Clone)]
struct TransactionSavepoint {
    name: String,
    snapshot: EngineSnapshot,
    wal_len: usize,
    has_writes: bool,
}

#[derive(Debug, Default)]
struct MvccState {
    version: u64,
    snapshots: VecDeque<(u64, HashMap<String, Arc<Table>>)>,
}

const QUERY_CACHE_CAPACITY: usize = 256;
const QUERY_CACHE_MAX_BYTES: usize = 16 * 1024 * 1024;
const QUERY_CACHE_ENTRY_MAX_BYTES: usize = 2 * 1024 * 1024;

fn estimate_query_result_bytes(res: &QueryResult) -> usize {
    let mut bytes = res.message.len() + 64;
    for c in &res.columns {
        bytes += c.len() + 24;
    }
    for row in &res.rows {
        bytes += 24;
        for cell in row {
            bytes += cell.len() + 24;
        }
    }
    bytes
}

#[derive(Debug, Default)]
struct QueryCache {
    entries: HashMap<(u64, String), (QueryResult, usize)>,
    order: VecDeque<(u64, String)>,
    total_bytes: usize,
    hits: u64,
    misses: u64,
}

#[derive(Debug, Clone)]
pub struct SchemaTableInfo {
    pub name: String,
    pub columns: Vec<String>,
    pub row_count: usize,
    pub foreign_keys: Vec<ForeignKey>,
}

#[derive(Debug, Clone)]
pub struct SchemaIndexInfo {
    pub name: String,
    pub kind: &'static str,
    pub table_name: String,
    pub col_name: String,
}

#[derive(Debug, Clone)]
pub struct SchemaInfo {
    pub tables: Vec<SchemaTableInfo>,
    pub views: Vec<(String, String)>,
    pub indexes: Vec<SchemaIndexInfo>,
}

/// Dual-Core Embedded Database Engine:
/// - Core 1 (OLTP): Fast transactional reads/writes + WAL persistence
/// - Core 2 (OLAP/Analytics): Parallel scans, aggregations, and stats
pub struct LunaEngine {
    db_path: PathBuf,
    wal_path: PathBuf,
    lock_path: PathBuf,
    tables: Arc<RwLock<HashMap<String, Arc<Table>>>>,
    views: Arc<RwLock<HashMap<String, String>>>,
    triggers: Arc<RwLock<HashMap<String, TriggerDef>>>,
    secondary_indexes: Arc<RwLock<HashMap<String, SecondaryIndex>>>,
    vector_indexes: Arc<RwLock<HashMap<String, HnswIndex>>>,
    fts_indexes: Arc<RwLock<HashMap<String, FtsIndex>>>,
    prepared_stmts: Arc<RwLock<HashMap<String, String>>>,
    table_stats: Arc<stats::StatsCatalog>,
    query_cache: Arc<Mutex<QueryCache>>,
    tx_state: Arc<Mutex<TransactionState>>,
    mvcc_state: Arc<RwLock<MvccState>>,
    wal_lock: Arc<Mutex<()>>,
    last_wal_sync: Arc<Mutex<Option<Instant>>>,
    last_wal_sync_error: Arc<Mutex<Option<String>>>,
    group_commit_scheduled: Arc<std::sync::atomic::AtomicBool>,
    history: Arc<Mutex<Vec<QueryLogEntry>>>,
    audit_log: Arc<Mutex<audit::AuditLog>>,
    oltp_queries: AtomicU64,
    olap_queries: AtomicU64,
    wal_writes: AtomicU64,
    rbac_tokens: Arc<RwLock<rbac::TokenStore>>,
}

impl Drop for LunaEngine {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.lock_path);
    }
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

struct SelectParams<'a> {
    select_expr: &'a str,
    where_str: Option<&'a str>,
    group_str: Option<&'a str>,
    having_str: Option<&'a str>,
    order_str: Option<&'a str>,
    limit_n: Option<usize>,
    offset_m: Option<usize>,
}

fn split_returning_clause(sql: &str) -> Result<(&str, Option<&str>), String> {
    if let Some(idx) = find_keyword_outside_quotes(sql, " RETURNING ") {
        let before = sql[..idx].trim();
        let ret = sql[idx + 11..].trim();
        if ret.is_empty() {
            return Err("Syntax error: expected expression after RETURNING".into());
        }
        Ok((before, Some(ret)))
    } else if sql.to_ascii_uppercase().ends_with(" RETURNING") {
        Err("Syntax error: expected expression after RETURNING".into())
    } else {
        Ok((sql, None))
    }
}

enum ReturningPlan {
    All {
        columns: Vec<String>,
    },
    Exprs {
        columns: Vec<String>,
        exprs: Vec<ScalarExpr>,
    },
}

fn parse_returning_plan(returning_expr: &str, table: &Table) -> Result<ReturningPlan, String> {
    let trimmed = returning_expr.trim();
    if trimmed.is_empty() {
        return Err("Syntax error: expected expression after RETURNING".into());
    }
    if trimmed == "*" {
        let mut columns = vec!["id".to_string()];
        columns.extend(table.columns.clone());
        return Ok(ReturningPlan::All { columns });
    }
    let resolver = SingleTableResolver { table };
    let mut columns = Vec::new();
    let mut exprs = Vec::new();
    for item in split_sql_items_top_level(trimmed) {
        let (expr_str, alias_opt) = split_select_alias(&item);
        let (expr, default_name) = parse_scalar_expr(expr_str, table, &resolver)?;
        columns.push(alias_opt.unwrap_or(default_name));
        exprs.push(expr);
    }
    Ok(ReturningPlan::Exprs { columns, exprs })
}

impl ReturningPlan {
    fn evaluate(&self, affected: &[(u64, Vec<String>)]) -> (Vec<String>, Vec<Vec<String>>) {
        match self {
            ReturningPlan::All { columns } => {
                let rows = affected
                    .iter()
                    .map(|(id, row)| {
                        let mut out = Vec::with_capacity(row.len() + 1);
                        out.push(id.to_string());
                        out.extend(row.iter().cloned());
                        out
                    })
                    .collect();
                (columns.clone(), rows)
            }
            ReturningPlan::Exprs { columns, exprs } => {
                let rows = affected
                    .iter()
                    .map(|(id, row)| {
                        exprs
                            .iter()
                            .map(|e| eval_scalar_expr(e, *id, row))
                            .collect()
                    })
                    .collect();
                (columns.clone(), rows)
            }
        }
    }
}

fn estimate_row_bytes(row: &[String]) -> usize {
    std::mem::size_of::<u64>()
        + std::mem::size_of::<Vec<String>>()
        + 48
        + row
            .iter()
            .map(|s| s.len() + std::mem::size_of::<String>())
            .sum::<usize>()
}

fn estimate_tables_memory_bytes(tables: &HashMap<String, Arc<Table>>) -> usize {
    tables
        .values()
        .map(|t| {
            t.name.len()
                + t.columns
                    .iter()
                    .map(|c| c.len() + std::mem::size_of::<String>())
                    .sum::<usize>()
                + t.rows
                    .values()
                    .map(|r| estimate_row_bytes(r))
                    .sum::<usize>()
        })
        .sum()
}

fn read_max_memory_bytes() -> Option<usize> {
    std::env::var("LUNA_MAX_MEMORY_MB")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .map(|mb| mb.saturating_mul(1024 * 1024))
}

fn read_query_timeout_ms() -> Option<u128> {
    std::env::var("LUNA_QUERY_TIMEOUT_MS")
        .ok()
        .and_then(|v| v.trim().parse::<u128>().ok())
}

fn is_timed_out(start: Instant, timeout_ms: Option<u128>) -> bool {
    timeout_ms.is_some_and(|t| start.elapsed().as_millis() > t)
}

fn find_matching_paren(s: &str, open_idx: usize) -> Option<usize> {
    let bytes = s.as_bytes();
    if bytes.get(open_idx) != Some(&b'(') {
        return None;
    }
    let mut depth = 0i32;
    let mut in_sq = false;
    let mut in_dq = false;
    let mut i = open_idx;
    while i < bytes.len() {
        let b = bytes[i];
        match b {
            b'\'' if !in_dq => {
                if in_sq && i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                    i += 2;
                    continue;
                }
                in_sq = !in_sq;
            }
            b'"' if !in_sq => {
                in_dq = !in_dq;
            }
            b'(' if !in_sq && !in_dq => {
                depth += 1;
            }
            b')' if !in_sq && !in_dq => {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

fn parse_column_def(item: &str) -> Result<(String, ColumnConstraint), String> {
    let item_trim = item.trim();
    let Some(first_ws) = item_trim.find(char::is_whitespace) else {
        return Ok((item_trim.to_string(), ColumnConstraint::default()));
    };
    let col_name = item_trim[..first_ws].to_string();
    let mut rest = item_trim[first_ws..].trim().to_string();

    let mut check_expr: Option<String> = None;
    if let Some(chk_pos) = find_word_outside_quotes_and_parens(&rest, "CHECK") {
        let after_chk = &rest[chk_pos + 5..];
        let trimmed_after = after_chk.trim_start();
        let ws_len = after_chk.len() - trimmed_after.len();
        let lp = chk_pos + 5 + ws_len;
        if rest.as_bytes().get(lp) != Some(&b'(') {
            return Err("Syntax error: expected '(' after CHECK".into());
        }
        let Some(rp) = find_matching_paren(&rest, lp) else {
            return Err("Syntax error: unmatched '(' in CHECK constraint".into());
        };
        let expr = rest[lp + 1..rp].trim().to_string();
        if expr.is_empty() {
            return Err("Syntax error: empty CHECK constraint expression".into());
        }
        check_expr = Some(expr);
        rest = format!("{} {}", &rest[..chk_pos], &rest[rp + 1..]);
    }

    let mut default_value: Option<String> = None;
    if let Some(def_pos) = find_word_outside_quotes_and_parens(&rest, "DEFAULT") {
        let after_def = &rest[def_pos + 7..];
        let trimmed_after = after_def.trim_start();
        let ws_len = after_def.len() - trimmed_after.len();
        let val_start = def_pos + 7 + ws_len;
        if val_start >= rest.len() {
            return Err("Syntax error: expected value after DEFAULT".into());
        }
        let bytes = rest.as_bytes();
        let val_end = match bytes[val_start] {
            b'\'' => {
                let mut i = val_start + 1;
                let mut found = None;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                            i += 2;
                            continue;
                        }
                        found = Some(i + 1);
                        break;
                    }
                    i += 1;
                }
                found.ok_or_else(|| "Syntax error: unterminated string in DEFAULT".to_string())?
            }
            b'"' => {
                let mut i = val_start + 1;
                let mut found = None;
                while i < bytes.len() {
                    if bytes[i] == b'"' {
                        found = Some(i + 1);
                        break;
                    }
                    i += 1;
                }
                found.ok_or_else(|| "Syntax error: unterminated string in DEFAULT".to_string())?
            }
            b'(' => {
                let rp = find_matching_paren(&rest, val_start)
                    .ok_or_else(|| "Syntax error: unmatched '(' in DEFAULT".to_string())?;
                rp + 1
            }
            _ => {
                let mut i = val_start;
                while i < bytes.len() && !bytes[i].is_ascii_whitespace() {
                    i += 1;
                }
                i
            }
        };
        let raw_val = rest[val_start..val_end].trim();
        let inner_val = raw_val
            .strip_prefix('(')
            .and_then(|s| s.strip_suffix(')'))
            .unwrap_or(raw_val);
        default_value = Some(unquote_sql_val(inner_val));
        rest = format!("{} {}", &rest[..def_pos], &rest[val_end..]);
    }

    let rest_upper = rest.to_ascii_uppercase();
    let primary_key = rest_upper.contains("PRIMARY KEY");
    let not_null = primary_key || rest_upper.contains("NOT NULL");
    let unique = primary_key || rest_upper.contains("UNIQUE");

    Ok((
        col_name,
        ColumnConstraint {
            not_null,
            unique,
            primary_key,
            default_value,
            check_expr,
        },
    ))
}

fn validate_row_constraints(
    tables: &HashMap<String, Arc<Table>>,
    table_name: &str,
    row_values: &[String],
    ignore_row_id: Option<u64>,
) -> Result<(), String> {
    let Some(table) = tables.get(table_name) else {
        return Err(format!("Table '{}' not found", table_name));
    };
    for (idx, col) in table.columns.iter().enumerate() {
        let cons = table.constraints.get(idx).cloned().unwrap_or_default();
        let val = row_values.get(idx).map(|s| s.as_str()).unwrap_or("");
        if (cons.not_null || cons.primary_key) && val.is_empty() {
            return Err(format!(
                "NOT NULL constraint failed: {}.{}",
                table_name, col
            ));
        }
        if (cons.unique || cons.primary_key) && !val.is_empty() {
            let dup = table.rows.iter().any(|(&rid, r)| {
                Some(rid) != ignore_row_id && r.get(idx).map(|s| s.as_str()) == Some(val)
            });
            if dup {
                return Err(format!("UNIQUE constraint failed: {}.{}", table_name, col));
            }
        }
        if let Some(ref check_sql) = cons.check_expr {
            let resolver = SingleTableResolver { table };
            let expr = parse_where_expr(check_sql, &resolver)
                .map_err(|e| format!("CHECK constraint error on {}.{}: {}", table_name, col, e))?;
            let row_id = ignore_row_id.unwrap_or(table.next_id);
            if !matches_where_expr(Some(&expr), row_id, row_values) {
                return Err(format!(
                    "CHECK constraint failed: {}.{} ({})",
                    table_name, col, check_sql
                ));
            }
        }
    }
    for fk in &table.foreign_keys {
        let Some(col_idx) = table
            .columns
            .iter()
            .position(|c| c.eq_ignore_ascii_case(&fk.col_name))
        else {
            continue;
        };
        let val = row_values.get(col_idx).map(|s| s.as_str()).unwrap_or("");
        if val.is_empty() {
            continue;
        }
        let Some(ref_table) = tables.get(&fk.ref_table) else {
            return Err(format!(
                "FOREIGN KEY constraint failed: referenced table '{}' not found",
                fk.ref_table
            ));
        };
        let exists = if fk.ref_col.eq_ignore_ascii_case("id") {
            val.parse::<u64>()
                .ok()
                .is_some_and(|id| ref_table.rows.contains_key(&id))
        } else if let Some(ref_idx) = ref_table
            .columns
            .iter()
            .position(|c| c.eq_ignore_ascii_case(&fk.ref_col))
        {
            ref_table
                .rows
                .values()
                .any(|r| r.get(ref_idx).map(|s| s.as_str()) == Some(val))
        } else {
            false
        };
        if !exists {
            return Err(format!(
                "FOREIGN KEY constraint failed: {}.{} references {}({})",
                table_name, fk.col_name, fk.ref_table, fk.ref_col
            ));
        }
    }
    Ok(())
}

impl LunaEngine {
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, String> {
        let db_path = path.as_ref().to_path_buf();
        let wal_path = PathBuf::from(format!("{}.wal", db_path.display()));
        let lock_path = PathBuf::from(format!("{}.lock", db_path.display()));
        acquire_db_lock(&lock_path, &db_path)?;

        let engine = Self {
            db_path,
            wal_path,
            lock_path,
            tables: Arc::new(RwLock::new(HashMap::new())),
            views: Arc::new(RwLock::new(HashMap::new())),
            triggers: Arc::new(RwLock::new(HashMap::new())),
            secondary_indexes: Arc::new(RwLock::new(HashMap::new())),
            vector_indexes: Arc::new(RwLock::new(HashMap::new())),
            fts_indexes: Arc::new(RwLock::new(HashMap::new())),
            prepared_stmts: Arc::new(RwLock::new(HashMap::new())),
            table_stats: Arc::new(stats::StatsCatalog::new()),
            query_cache: Arc::new(Mutex::new(QueryCache::default())),
            tx_state: Arc::new(Mutex::new(TransactionState::default())),
            mvcc_state: Arc::new(RwLock::new(MvccState::default())),
            wal_lock: Arc::new(Mutex::new(())),
            last_wal_sync: Arc::new(Mutex::new(None)),
            last_wal_sync_error: Arc::new(Mutex::new(None)),
            group_commit_scheduled: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            history: Arc::new(Mutex::new(Vec::new())),
            audit_log: Arc::new(Mutex::new(audit::AuditLog::default())),
            oltp_queries: AtomicU64::new(0),
            olap_queries: AtomicU64::new(0),
            wal_writes: AtomicU64::new(0),
            rbac_tokens: Arc::new(RwLock::new(rbac::TokenStore::new())),
        };
        struct ReplayGuard;
        impl Drop for ReplayGuard {
            fn drop(&mut self) {
                REPLAYING_WAL.with(|r| r.set(false));
            }
        }
        REPLAYING_WAL.with(|r| r.set(true));
        let _replay_guard = ReplayGuard;
        engine.replay_wal()?;
        drop(_replay_guard);
        Ok(engine)
    }

    fn new_staging(&self) -> Self {
        Self {
            db_path: self.db_path.clone(),
            wal_path: self.wal_path.clone(),
            // Empty lock_path so Drop does not remove the live engine's lock file.
            lock_path: PathBuf::new(),
            tables: Arc::new(RwLock::new(HashMap::new())),
            views: Arc::new(RwLock::new(HashMap::new())),
            secondary_indexes: Arc::new(RwLock::new(HashMap::new())),
            vector_indexes: Arc::new(RwLock::new(HashMap::new())),
            fts_indexes: Arc::new(RwLock::new(HashMap::new())),
            prepared_stmts: Arc::new(RwLock::new(HashMap::new())),
            query_cache: Arc::new(Mutex::new(QueryCache::default())),
            tx_state: Arc::new(Mutex::new(TransactionState::default())),
            mvcc_state: Arc::new(RwLock::new(MvccState::default())),
            wal_lock: Arc::new(Mutex::new(())),
            last_wal_sync: Arc::new(Mutex::new(None)),
            last_wal_sync_error: Arc::new(Mutex::new(None)),
            group_commit_scheduled: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            history: Arc::new(Mutex::new(Vec::new())),
            oltp_queries: AtomicU64::new(0),
            olap_queries: AtomicU64::new(0),
            wal_writes: AtomicU64::new(0),
            triggers: Arc::new(RwLock::new(HashMap::new())),
            table_stats: Arc::new(stats::StatsCatalog::new()),
            audit_log: Arc::new(Mutex::new(audit::AuditLog::default())),
            rbac_tokens: Arc::new(RwLock::new(rbac::TokenStore::new())),
        }
    }

    pub fn get_history(&self) -> Vec<QueryLogEntry> {
        self.history
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    fn record_mvcc_version(&self) {
        let tables_snap = self
            .tables
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let mut mvcc = self.mvcc_state.write().unwrap_or_else(|e| e.into_inner());
        mvcc.version += 1;
        let v = mvcc.version;
        mvcc.snapshots.push_back((v, tables_snap));
        while mvcc.snapshots.len() > MAX_MVCC_VERSIONS {
            mvcc.snapshots.pop_front();
        }
        drop(mvcc);
        if let Ok(mut cache) = self.query_cache.lock() {
            cache.entries.clear();
            cache.order.clear();
            cache.total_bytes = 0;
        }
    }

    fn capture_engine_snapshot(&self) -> EngineSnapshot {
        EngineSnapshot {
            tables: self
                .tables
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone(),
            views: self.views.read().unwrap_or_else(|e| e.into_inner()).clone(),
            triggers: self
                .triggers
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone(),
            secondary_indexes: self
                .secondary_indexes
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone(),
            vector_indexes: self
                .vector_indexes
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone(),
            fts_indexes: self
                .fts_indexes
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone(),
        }
    }

    fn restore_engine_snapshot(&self, snapshot: EngineSnapshot) {
        *self.tables.write().unwrap_or_else(|e| e.into_inner()) = snapshot.tables;
        *self.views.write().unwrap_or_else(|e| e.into_inner()) = snapshot.views;
        *self.triggers.write().unwrap_or_else(|e| e.into_inner()) = snapshot.triggers;
        *self
            .secondary_indexes
            .write()
            .unwrap_or_else(|e| e.into_inner()) = snapshot.secondary_indexes;
        *self
            .vector_indexes
            .write()
            .unwrap_or_else(|e| e.into_inner()) = snapshot.vector_indexes;
        *self.fts_indexes.write().unwrap_or_else(|e| e.into_inner()) = snapshot.fts_indexes;
    }

    fn ensure_can_write(&self, sql: &str, write_wal: bool) -> Result<(), String> {
        if !write_wal {
            return Ok(());
        }
        if sql.contains('\n') || sql.contains('\r') {
            return Err("WAL injection prevented: newlines not allowed in single-line WAL".into());
        }
        let tx = self.tx_state.lock().unwrap_or_else(|e| e.into_inner());
        if tx.active && tx.owner_session != Some(current_session_key()) {
            return Err("Write conflict: another session has an active transaction".into());
        }
        Ok(())
    }

    fn commit_write(&self, sql: &str, write_wal: bool) -> Result<(), String> {
        if !write_wal {
            return Ok(());
        }
        let buffered = {
            let mut tx = self.tx_state.lock().unwrap_or_else(|e| e.into_inner());
            if tx.active {
                if tx.owner_session != Some(current_session_key()) {
                    return Err("Write conflict: another session has an active transaction".into());
                }
                if sql.contains('\n') || sql.contains('\r') {
                    return Err(
                        "WAL injection prevented: newlines not allowed in single-line WAL".into(),
                    );
                }
                tx.wal_buffer.push(sql.to_string());
                tx.has_writes = true;
                true
            } else {
                false
            }
        };
        if !buffered {
            self.append_wal(sql)?;
            self.record_mvcc_version();
        }
        Ok(())
    }

    fn replay_wal(&self) -> Result<(), String> {
        if !self.wal_path.exists() {
            return Ok(());
        }
        let file = File::open(&self.wal_path).map_err(|e| e.to_string())?;
        let reader = BufReader::new(file);
        let db_key = std::env::var("LUNA_DB_KEY").ok().filter(|k| !k.is_empty());
        let mut replayed_any = false;
        for (line_no, line) in reader.lines().enumerate() {
            let line = line.map_err(|e| e.to_string())?;
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let decoded = decode_wal_line(trimmed, db_key.as_deref())
                .map_err(|e| format!("WAL line {}: {}", line_no + 1, e))?;
            let res = self.execute_internal(&decoded, false);
            if !res.ok {
                return Err(format!(
                    "WAL replay error at line {}: {}",
                    line_no + 1,
                    res.message
                ));
            }
            replayed_any = true;
        }
        if replayed_any {
            self.record_mvcc_version();
        }
        Ok(())
    }

    fn maybe_sync_wal(&self, file: &File) -> Result<(), String> {
        if let Some(prev_err) = self
            .last_wal_sync_error
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            return Err(format!(
                "Deferred WAL group-commit sync error: {}",
                prev_err
            ));
        }
        let group_commit_ms = std::env::var("LUNA_GROUP_COMMIT_MS")
            .ok()
            .and_then(|v| v.trim().parse::<u128>().ok())
            .unwrap_or(0);
        if group_commit_ms == 0 {
            file.sync_data()
                .map_err(|e| format!("WAL sync error: {}", e))?;
            return Ok(());
        }
        let mut last = self.last_wal_sync.lock().unwrap_or_else(|e| e.into_inner());
        let elapsed_ms = last.map(|prev| prev.elapsed().as_millis());
        let should_sync = match elapsed_ms {
            None => true,
            Some(ms) => ms >= group_commit_ms,
        };
        if should_sync {
            file.sync_data()
                .map_err(|e| format!("WAL sync error: {}", e))?;
            *last = Some(Instant::now());
        } else if self
            .group_commit_scheduled
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            let remaining = group_commit_ms
                .saturating_sub(elapsed_ms.unwrap_or(0))
                .max(1);
            let wal_path = self.wal_path.clone();
            let wal_lock = self.wal_lock.clone();
            let last_sync = self.last_wal_sync.clone();
            let last_err = self.last_wal_sync_error.clone();
            let scheduled = self.group_commit_scheduled.clone();
            std::thread::spawn(move || {
                std::thread::sleep(std::time::Duration::from_millis(remaining as u64));
                scheduled.store(false, Ordering::SeqCst);
                if let Ok(_guard) = wal_lock.lock() {
                    match OpenOptions::new().write(true).open(&wal_path) {
                        Ok(f) => match f.sync_data() {
                            Ok(()) => {
                                if let Ok(mut l) = last_sync.lock() {
                                    *l = Some(Instant::now());
                                }
                            }
                            Err(e) => {
                                if let Ok(mut err_slot) = last_err.lock() {
                                    *err_slot = Some(e.to_string());
                                }
                            }
                        },
                        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                            if let Ok(mut err_slot) = last_err.lock() {
                                *err_slot = Some(e.to_string());
                            }
                        }
                        Err(_) => {}
                    }
                }
            });
        }
        Ok(())
    }

    fn append_wal(&self, sql: &str) -> Result<(), String> {
        if sql.contains('\n') || sql.contains('\r') {
            return Err("WAL injection prevented: newlines not allowed in single-line WAL".into());
        }
        let _guard = self.wal_lock.lock().map_err(|e| e.to_string())?;
        let file = open_secure_file(&self.wal_path, true, false)?;
        let db_key = std::env::var("LUNA_DB_KEY").ok().filter(|k| !k.is_empty());
        let encoded = encode_wal_line(sql, db_key.as_deref());
        let mut writer = BufWriter::with_capacity(64 * 1024, file);
        writeln!(writer, "{}", encoded).map_err(|e| e.to_string())?;
        writer.flush().map_err(|e| e.to_string())?;
        self.maybe_sync_wal(writer.get_ref())?;
        self.wal_writes.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn append_wal_batch(&self, stmts: &[String]) -> Result<(), String> {
        if stmts.is_empty() {
            return Ok(());
        }
        for stmt in stmts {
            if stmt.contains('\n') || stmt.contains('\r') {
                return Err(
                    "WAL injection prevented: newlines not allowed in single-line WAL".into(),
                );
            }
        }
        let db_key = std::env::var("LUNA_DB_KEY").ok().filter(|k| !k.is_empty());
        let _guard = self.wal_lock.lock().map_err(|e| e.to_string())?;
        let file = open_secure_file(&self.wal_path, true, false)?;
        let mut writer = BufWriter::with_capacity(64 * 1024, file);
        for stmt in stmts {
            let encoded = encode_wal_line(stmt, db_key.as_deref());
            writeln!(writer, "{}", encoded).map_err(|e| e.to_string())?;
        }
        writer.flush().map_err(|e| e.to_string())?;
        self.maybe_sync_wal(writer.get_ref())?;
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

    pub fn schema_details(&self) -> SchemaInfo {
        let tables_guard = self.tables.read().unwrap_or_else(|e| e.into_inner());
        let mut tables: Vec<SchemaTableInfo> = tables_guard
            .values()
            .map(|t| SchemaTableInfo {
                name: t.name.clone(),
                columns: t.columns.clone(),
                row_count: t.rows.len(),
                foreign_keys: t.foreign_keys.clone(),
            })
            .collect();
        tables.sort_by(|a, b| a.name.cmp(&b.name));
        drop(tables_guard);

        let views_guard = self.views.read().unwrap_or_else(|e| e.into_inner());
        let mut views: Vec<(String, String)> = views_guard
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        views.sort_by(|a, b| a.0.cmp(&b.0));
        drop(views_guard);

        let mut indexes = Vec::new();
        for (name, idx) in self
            .secondary_indexes
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
        {
            indexes.push(SchemaIndexInfo {
                name: name.clone(),
                kind: "BTREE",
                table_name: idx.table_name.clone(),
                col_name: idx.col_name.clone(),
            });
        }
        for (name, idx) in self
            .vector_indexes
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
        {
            indexes.push(SchemaIndexInfo {
                name: name.clone(),
                kind: "HNSW",
                table_name: idx.table_name.clone(),
                col_name: idx.col_name.clone(),
            });
        }
        for (name, idx) in self
            .fts_indexes
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
        {
            indexes.push(SchemaIndexInfo {
                name: name.clone(),
                kind: "BM25",
                table_name: idx.table_name.clone(),
                col_name: idx.col_name.clone(),
            });
        }
        indexes.sort_by(|a, b| a.name.cmp(&b.name));

        SchemaInfo {
            tables,
            views,
            indexes,
        }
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
        self.record_sql_audit(sql, res);
    }

    fn record_sql_audit(&self, sql: &str, res: &QueryResult) {
        if let Some((action, target)) = audit::classify_sql_audit(sql) {
            self.record_audit_event(
                current_session_key(),
                &action,
                &target,
                res.ok,
                &res.message,
            );
        }
    }

    pub fn record_audit_event(
        &self,
        session_id: u64,
        action: &str,
        target: &str,
        ok: bool,
        message: &str,
    ) {
        if let Ok(mut log) = self.audit_log.lock() {
            log.record(session_id, action, target, ok, message);
        }
    }

    pub fn record_auth_event(&self, session_id: u64, target: &str, ok: bool, message: &str) {
        self.record_audit_event(session_id, "AUTH", target, ok, message);
    }

    pub fn get_audit_log(&self, limit: Option<usize>) -> Vec<audit::AuditEntry> {
        self.audit_log
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries(limit)
    }

    pub fn execute_in_session(&self, sql: &str, session_id: u64) -> QueryResult {
        let prev = CURRENT_SESSION_ID.with(|c| c.replace(Some(session_id)));
        let _guard = SessionGuard(prev);
        self.execute(sql)
    }

    pub fn execute_batch_in_session(&self, sql_batch: &str, session_id: u64) -> QueryResult {
        let prev = CURRENT_SESSION_ID.with(|c| c.replace(Some(session_id)));
        let _guard = SessionGuard(prev);
        self.execute_batch(sql_batch)
    }

    pub fn authenticate_token(&self, raw_token: &str) -> Option<rbac::Role> {
        self.rbac_tokens
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .role_for_token(raw_token)
    }

    pub fn execute_as_role(&self, sql: &str, role: rbac::Role) -> QueryResult {
        let start = Instant::now();
        if !rbac::can_execute_sql(role, sql) {
            return QueryResult {
                ok: false,
                engine_core: "RBAC-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec![],
                rows: vec![],
                message: format!(
                    "Permission denied: role '{}' is not allowed to execute this statement.",
                    role.as_str()
                ),
            };
        }
        let prev_role = CURRENT_RBAC_ROLE.with(|c| c.replace(Some(role)));
        let _role_guard = RbacRoleGuard(prev_role);
        self.execute(sql)
    }

    pub fn execute_with_token(&self, sql: &str, raw_token: &str) -> QueryResult {
        let start = Instant::now();
        match self.authenticate_token(raw_token) {
            Some(role) => self.execute_as_role(sql, role),
            None => QueryResult {
                ok: false,
                engine_core: "RBAC-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec![],
                rows: vec![],
                message: "Authentication failed: invalid or revoked token.".to_string(),
            },
        }
    }

    pub fn execute(&self, sql: &str) -> QueryResult {
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let upper = trimmed.to_ascii_uppercase();
        let has_ttls = self
            .tables
            .read()
            .map(|t| t.values().any(|tbl| !tbl.row_expirations.is_empty()))
            .unwrap_or(false);
        let is_cacheable = (upper.starts_with("SELECT ") || upper.starts_with("WITH "))
            && !has_ttls
            && !self.tx_state.lock().map(|tx| tx.active).unwrap_or(true);
        if is_cacheable {
            let start = Instant::now();
            let ver = self.mvcc_state.read().map(|m| m.version).unwrap_or(0);
            let key = (ver, trimmed.to_string());
            if let Ok(mut cache) = self.query_cache.lock() {
                if let Some((cached_ref, _)) = cache.entries.get(&key) {
                    let mut cached = cached_ref.clone();
                    cache.hits += 1;
                    cached.elapsed_us = start.elapsed().as_micros();
                    drop(cache);
                    self.record_history(sql, &cached);
                    return cached;
                } else {
                    cache.misses += 1;
                }
            }
            let res = self.execute_internal(sql, true);
            if res.ok && res.rows.len() <= 2000 {
                let entry_bytes = estimate_query_result_bytes(&res);
                let max_cache_bytes = read_max_memory_bytes()
                    .map(|m| (m / 4).min(QUERY_CACHE_MAX_BYTES))
                    .unwrap_or(QUERY_CACHE_MAX_BYTES);
                if entry_bytes <= QUERY_CACHE_ENTRY_MAX_BYTES && entry_bytes <= max_cache_bytes {
                    let ver_after = self.mvcc_state.read().map(|m| m.version).unwrap_or(0);
                    if ver_after == ver {
                        if let Ok(mut cache) = self.query_cache.lock() {
                            if let Some((_, old_bytes)) = cache.entries.remove(&key) {
                                cache.total_bytes = cache.total_bytes.saturating_sub(old_bytes);
                            } else {
                                cache.order.push_back(key.clone());
                            }
                            while cache.order.len() > QUERY_CACHE_CAPACITY
                                || cache.total_bytes.saturating_add(entry_bytes) > max_cache_bytes
                            {
                                if let Some(oldest) = cache.order.pop_front() {
                                    if let Some((_, b)) = cache.entries.remove(&oldest) {
                                        cache.total_bytes = cache.total_bytes.saturating_sub(b);
                                    }
                                } else {
                                    break;
                                }
                            }
                            cache.total_bytes = cache.total_bytes.saturating_add(entry_bytes);
                            cache.entries.insert(key, (res.clone(), entry_bytes));
                        }
                    }
                }
            }
            self.record_history(sql, &res);
            return res;
        }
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
        let mut wal_stmts: Vec<String> = Vec::new();
        let max_mem_bytes = read_max_memory_bytes();

        if let Some(max_bytes) = max_mem_bytes {
            let tables = self.tables.read().unwrap_or_else(|e| e.into_inner());
            if estimate_tables_memory_bytes(&tables) > max_bytes {
                let err_res = QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: "Memory quota exceeded (LUNA_MAX_MEMORY_MB)".into(),
                };
                self.record_history(sql_batch, &err_res);
                return err_res;
            }
        }

        for stmt in &stmts {
            let u = stmt.to_ascii_uppercase();
            let is_wal_stmt = u.starts_with("CREATE ")
                || u.starts_with("INSERT ")
                || u.starts_with("@ID=")
                || u.starts_with("UPDATE ")
                || u.starts_with("DELETE ")
                || u.starts_with("DROP ")
                || u.starts_with("ALTER ")
                || u.starts_with("TRUNCATE ");
            let is_exec_stmt = u.starts_with("EXECUTE ");

            if is_wal_stmt {
                if let Err(msg) = self.ensure_can_write(stmt, true) {
                    if !wal_stmts.is_empty() {
                        let _ = self.append_wal_batch(&wal_stmts);
                        self.record_mvcc_version();
                    }
                    let err_res = QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: msg,
                    };
                    self.record_history(sql_batch, &err_res);
                    return err_res;
                }
            }

            let has_triggers = !self
                .triggers
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .is_empty();
            let is_dml_with_triggers = has_triggers
                && (u.starts_with("INSERT ")
                    || u.starts_with("@ID=")
                    || u.starts_with("UPDATE ")
                    || u.starts_with("DELETE "));
            let flush_and_write_wal = is_exec_stmt || is_dml_with_triggers;

            if flush_and_write_wal && !wal_stmts.is_empty() {
                if let Err(wal_err) = self.append_wal_batch(&wal_stmts) {
                    let err_res = QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("Batch WAL write error: {}", wal_err),
                    };
                    self.record_history(sql_batch, &err_res);
                    return err_res;
                }
                wal_stmts.clear();
                self.record_mvcc_version();
            }

            let r = self.execute_internal(stmt, flush_and_write_wal);
            if r.ok {
                ok_count += 1;
                if is_wal_stmt && !flush_and_write_wal {
                    let in_tx = {
                        let mut tx = self.tx_state.lock().unwrap_or_else(|e| e.into_inner());
                        if tx.active {
                            if tx.owner_session != Some(current_session_key()) {
                                let err_res = QueryResult {
                                    ok: false,
                                    engine_core: "OLTP-Core",
                                    elapsed_us: start.elapsed().as_micros(),
                                    columns: vec![],
                                    rows: vec![],
                                    message:
                                        "Write conflict: another session has an active transaction"
                                            .into(),
                                };
                                self.record_history(sql_batch, &err_res);
                                return err_res;
                            }
                            tx.wal_buffer.push(stmt.clone());
                            tx.has_writes = true;
                            true
                        } else {
                            false
                        }
                    };
                    if !in_tx {
                        wal_stmts.push(stmt.clone());
                    }
                }
            } else {
                last_res = r;
                if !wal_stmts.is_empty() {
                    if let Err(wal_err) = self.append_wal_batch(&wal_stmts) {
                        last_res.message = format!(
                            "{} (WAL prefix persist error: {})",
                            last_res.message, wal_err
                        );
                    } else {
                        self.record_mvcc_version();
                    }
                }
                last_res.elapsed_us = start.elapsed().as_micros();
                self.record_history(sql_batch, &last_res);
                return last_res;
            }
            last_res = r;
        }

        if !wal_stmts.is_empty() {
            if let Err(wal_err) = self.append_wal_batch(&wal_stmts) {
                let err_res = QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("Batch WAL persist error: {}", wal_err),
                };
                self.record_history(sql_batch, &err_res);
                return err_res;
            }
            self.record_mvcc_version();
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

    fn build_wal_dump(&self) -> String {
        let tables = self.tables.read().unwrap_or_else(|e| e.into_inner());
        let views = self.views.read().unwrap_or_else(|e| e.into_inner());
        let triggers = self.triggers.read().unwrap_or_else(|e| e.into_inner());
        let sec = self
            .secondary_indexes
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let vec_idx = self
            .vector_indexes
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let fts_idx = self.fts_indexes.read().unwrap_or_else(|e| e.into_inner());
        let db_key = std::env::var("LUNA_DB_KEY").ok().filter(|k| !k.is_empty());
        let mut buf = String::new();
        let mut ordered_tables: Vec<&Arc<Table>> = Vec::with_capacity(tables.len());
        let mut emitted: HashSet<String> = HashSet::new();
        let mut remaining: Vec<(&String, &Arc<Table>)> = tables.iter().collect();
        remaining.sort_by(|a, b| a.0.cmp(b.0));
        while !remaining.is_empty() {
            let mut progressed = false;
            let mut next_remaining = Vec::new();
            for (name, t) in remaining {
                let deps_met = t.foreign_keys.iter().all(|fk| {
                    fk.ref_table == *name
                        || emitted.contains(&fk.ref_table)
                        || !tables.contains_key(&fk.ref_table)
                });
                if deps_met {
                    emitted.insert(name.clone());
                    ordered_tables.push(t);
                    progressed = true;
                } else {
                    next_remaining.push((name, t));
                }
            }
            if !progressed {
                for (_, t) in next_remaining {
                    ordered_tables.push(t);
                }
                break;
            }
            remaining = next_remaining;
        }

        for t in ordered_tables {
            let mut col_defs: Vec<String> = t
                .columns
                .iter()
                .enumerate()
                .map(|(i, col)| {
                    let cons = t.constraints.get(i).cloned().unwrap_or_default();
                    let mut parts = vec![col.clone()];
                    if cons.primary_key {
                        parts.push("PRIMARY KEY".to_string());
                    } else {
                        if cons.not_null {
                            parts.push("NOT NULL".to_string());
                        }
                        if cons.unique {
                            parts.push("UNIQUE".to_string());
                        }
                    }
                    if let Some(ref def) = cons.default_value {
                        parts.push(format!("DEFAULT '{}'", def.replace('\'', "''")));
                    }
                    if let Some(ref chk) = cons.check_expr {
                        parts.push(format!("CHECK ({})", chk));
                    }
                    parts.join(" ")
                })
                .collect();
            for fk in &t.foreign_keys {
                col_defs.push(format!(
                    "FOREIGN KEY ({}) REFERENCES {}({})",
                    fk.col_name, fk.ref_table, fk.ref_col
                ));
            }
            let create_line = format!("CREATE TABLE {} ({})", t.name, col_defs.join(", "));
            buf.push_str(&encode_wal_line(&create_line, db_key.as_deref()));
            buf.push('\n');
            for (id, vals) in &t.rows {
                let quoted: Vec<String> = vals
                    .iter()
                    .map(|v| format!("'{}'", v.replace('\'', "''")))
                    .collect();
                let base_insert = format!("INSERT INTO {} VALUES ({})", t.name, quoted.join(", "));
                let insert_line = ttl::format_wal_insert(
                    Some(*id),
                    t.row_expirations.get(id).copied(),
                    &base_insert,
                );
                buf.push_str(&encode_wal_line(&insert_line, db_key.as_deref()));
                buf.push('\n');
            }
        }
        for (vname, vsql) in views.iter() {
            let line = format!("CREATE VIEW {} AS {}", vname, vsql);
            buf.push_str(&encode_wal_line(&line, db_key.as_deref()));
            buf.push('\n');
        }
        let mut sorted_triggers: Vec<&TriggerDef> = triggers.values().collect();
        sorted_triggers.sort_by(|a, b| a.name.cmp(&b.name));
        for trig in sorted_triggers {
            let clean_body = trig
                .body_sql
                .trim_end_matches(';')
                .trim()
                .replace(['\r', '\n'], " ");
            let line = format!(
                "CREATE TRIGGER {} AFTER {} ON {} BEGIN {}; END",
                trig.name,
                trig.event.as_str(),
                trig.table_name,
                clean_body
            );
            buf.push_str(&encode_wal_line(&line, db_key.as_deref()));
            buf.push('\n');
        }
        for idx in sec.values() {
            let line = format!(
                "CREATE INDEX {} ON {} ({})",
                idx.name, idx.table_name, idx.col_name
            );
            buf.push_str(&encode_wal_line(&line, db_key.as_deref()));
            buf.push('\n');
        }
        for idx in vec_idx.values() {
            let line = format!(
                "CREATE VECTOR INDEX {} ON {} ({})",
                idx.name, idx.table_name, idx.col_name
            );
            buf.push_str(&encode_wal_line(&line, db_key.as_deref()));
            buf.push('\n');
        }
        for idx in fts_idx.values() {
            let line = format!(
                "CREATE FTS INDEX {} ON {} ({})",
                idx.name, idx.table_name, idx.col_name
            );
            buf.push_str(&encode_wal_line(&line, db_key.as_deref()));
            buf.push('\n');
        }
        buf
    }

    fn eval_subquery_values(
        &self,
        sub_sql: &str,
        tables: &HashMap<String, Arc<Table>>,
    ) -> Result<Vec<String>, String> {
        let trimmed = sub_sql.trim().trim_end_matches(';').trim();
        if !trimmed.to_ascii_uppercase().starts_with("SELECT ") {
            return Err("Subquery must start with SELECT".into());
        }
        let Some(from_idx) = find_keyword_outside_quotes(trimmed, " FROM ") else {
            return Err("Syntax error in subquery: expected FROM".into());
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

        let from_end = clause_starts
            .first()
            .copied()
            .unwrap_or(after_from_raw.len());
        let table_name = after_from_raw[..from_end].trim();
        let where_str = where_pos.map(|p| after_from_raw[p + 7..next_clause_end(p)].trim());
        let order_str = order_pos.map(|p| after_from_raw[p + 10..next_clause_end(p)].trim());
        let limit_n = match limit_pos.map(|p| after_from_raw[p + 7..next_clause_end(p)].trim()) {
            Some(s) => Some(
                s.parse::<usize>()
                    .map_err(|_| format!("Invalid LIMIT in subquery: '{}'", s))?,
            ),
            None => None,
        };
        let offset_m = match offset_pos.map(|p| after_from_raw[p + 8..next_clause_end(p)].trim()) {
            Some(s) => Some(
                s.parse::<usize>()
                    .map_err(|_| format!("Invalid OFFSET in subquery: '{}'", s))?,
            ),
            None => None,
        };

        let Some(table) = tables.get(table_name) else {
            return Err(format!("Table '{}' not found in subquery", table_name));
        };
        let params = SelectParams {
            select_expr,
            where_str,
            group_str: None,
            having_str: None,
            order_str,
            limit_n,
            offset_m,
        };
        let res = self.execute_select_on_table(
            table,
            params,
            false,
            "OLAP-Core",
            Instant::now(),
            Some(tables),
            false,
        );
        if !res.ok {
            return Err(res.message);
        }
        Ok(res
            .rows
            .into_iter()
            .filter_map(|mut r| {
                if r.is_empty() {
                    None
                } else {
                    Some(r.remove(0))
                }
            })
            .collect())
    }

    fn explain_query(&self, inner_sql: &str) -> Result<Vec<String>, String> {
        let trimmed = inner_sql.trim().trim_end_matches(';').trim();
        let upper = trimmed.to_ascii_uppercase();

        if upper.starts_with("VECTOR_SEARCH(") && trimmed.ends_with(')') {
            let inner = &trimmed[14..trimmed.len() - 1];
            let table_name = inner.split(',').next().unwrap_or("").trim();
            let vidx = self
                .vector_indexes
                .read()
                .unwrap_or_else(|e| e.into_inner());
            let has_hnsw = vidx.values().any(|idx| idx.table_name == table_name);
            return Ok(vec![if has_hnsw {
                format!("HNSW Vector Search on {}", table_name)
            } else {
                format!("Brute-Force Vector Search on {}", table_name)
            }]);
        }

        if upper.starts_with("FULLTEXT_SEARCH(") && trimmed.ends_with(')') {
            let inner = &trimmed[16..trimmed.len() - 1];
            let items = split_sql_items_top_level(inner);
            let table_name = items
                .first()
                .map(|s| unquote_sql_val(s))
                .unwrap_or_default();
            return Ok(vec![format!("BM25 FTS Search on {}", table_name)]);
        }

        if let Some(inner) = hybrid::extract_hybrid_search_inner(trimmed) {
            let items = split_sql_items_top_level(inner);
            let table_name = items
                .first()
                .map(|s| unquote_sql_val(s))
                .unwrap_or_default();
            let vidx = self
                .vector_indexes
                .read()
                .unwrap_or_else(|e| e.into_inner());
            let has_hnsw = vidx.values().any(|idx| idx.table_name == table_name);
            let fidx = self.fts_indexes.read().unwrap_or_else(|e| e.into_inner());
            let has_fts = fidx.values().any(|idx| idx.table_name == table_name);
            let vec_plan = if has_hnsw {
                "HNSW Vector Index"
            } else {
                "Brute-Force Vector Scan"
            };
            let fts_plan = if has_fts {
                "BM25 FTS Index"
            } else {
                "BM25 FTS Scan"
            };
            return Ok(vec![format!(
                "Hybrid Search (RRF k=60: {} + {}) on {}",
                fts_plan, vec_plan, table_name
            )]);
        }

        if !upper.starts_with("SELECT ") {
            return Err(format!(
                "EXPLAIN only supports SELECT/VECTOR_SEARCH/FULLTEXT_SEARCH/HYBRID_SEARCH: {}",
                trimmed
            ));
        }
        let Some(from_idx) = find_keyword_outside_quotes(trimmed, " FROM ") else {
            return Err("Syntax error: expected FROM".into());
        };
        let after_from_raw = trimmed[from_idx + 6..].trim();
        let where_pos = find_keyword_outside_quotes(after_from_raw, " WHERE ");
        let group_pos = find_keyword_outside_quotes(after_from_raw, " GROUP BY ");
        let having_pos = find_keyword_outside_quotes(after_from_raw, " HAVING ");
        let order_pos = find_keyword_outside_quotes(after_from_raw, " ORDER BY ");
        let limit_pos = find_keyword_outside_quotes(after_from_raw, " LIMIT ");
        let offset_pos = find_keyword_outside_quotes(after_from_raw, " OFFSET ");

        let mut clause_starts: Vec<usize> = [
            where_pos, group_pos, having_pos, order_pos, limit_pos, offset_pos,
        ]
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
        let from_end = clause_starts
            .first()
            .copied()
            .unwrap_or(after_from_raw.len());
        let from_part = after_from_raw[..from_end].trim();
        let where_str = where_pos.map(|p| after_from_raw[p + 7..next_clause_end(p)].trim());
        let group_str = group_pos.map(|p| after_from_raw[p + 10..next_clause_end(p)].trim());
        let order_str = order_pos.map(|p| after_from_raw[p + 10..next_clause_end(p)].trim());
        let limit_str = limit_pos.map(|p| after_from_raw[p + 7..next_clause_end(p)].trim());

        let mut plan = Vec::new();
        if let Some(lim) = limit_str {
            plan.push(format!("Limit ({})", lim));
        }
        if let Some(ord) = order_str {
            plan.push(format!("Sort ({})", ord));
        }
        if group_str.is_some() {
            plan.push("GroupAggregate".to_string());
        }

        let inner_join_pos = find_keyword_outside_quotes(from_part, " INNER JOIN ");
        let left_join_pos = find_keyword_outside_quotes(from_part, " LEFT JOIN ");
        let plain_join_pos = if inner_join_pos.is_none() && left_join_pos.is_none() {
            find_keyword_outside_quotes(from_part, " JOIN ")
        } else {
            None
        };
        if inner_join_pos.is_some() || left_join_pos.is_some() || plain_join_pos.is_some() {
            let (join_kw_pos, join_kw_len) = if let Some(p) = left_join_pos {
                (p, 11)
            } else if let Some(p) = inner_join_pos {
                (p, 12)
            } else {
                (plain_join_pos.unwrap(), 6)
            };
            let t1_name = from_part[..join_kw_pos].trim();
            let after_join = from_part[join_kw_pos + join_kw_len..].trim();
            let t2_name = if let Some(on_pos) = find_keyword_outside_quotes(after_join, " ON ") {
                after_join[..on_pos].trim()
            } else {
                after_join
            };
            plan.push(format!("Hash Join {} JOIN {}", t1_name, t2_name));
            return Ok(plan);
        }

        let table_name =
            if let Some(as_of_pos) = find_keyword_outside_quotes(from_part, " AS OF VERSION ") {
                from_part[..as_of_pos].trim()
            } else {
                from_part
            };

        let tables = self.tables.read().unwrap_or_else(|e| e.into_inner());
        if let Some(table) = tables.get(table_name) {
            let mut scan = format!("Seq Scan on {}", table.name);
            if let Some(cond) = where_str {
                let resolver = SingleTableResolver { table };
                let sub_eval = |sub: &str| self.eval_subquery_values(sub, &tables);
                if let Ok(we) = parse_where_expr_with_subquery(cond, &resolver, Some(&sub_eval)) {
                    match we {
                        WhereExpr::Compare {
                            target: WhereTarget::Col(col_idx),
                            op: CompareOp::Eq,
                            ..
                        } => {
                            let sec = self
                                .secondary_indexes
                                .read()
                                .unwrap_or_else(|e| e.into_inner());
                            if sec.values().any(|idx| {
                                idx.table_name == table.name && idx.col_idx == Some(col_idx)
                            }) {
                                scan = format!(
                                    "Index Scan on {} ({})",
                                    table.name, table.columns[col_idx]
                                );
                            }
                        }
                        WhereExpr::Compare {
                            target: WhereTarget::Id,
                            op: CompareOp::Eq,
                            ..
                        } => {
                            scan = format!("Index Scan on {} (id)", table.name);
                        }
                        _ => {}
                    }
                }
            }
            plan.push(scan);
            return Ok(plan);
        }

        if ACTIVE_CTES.with(|m| m.borrow().contains_key(table_name)) {
            plan.push(format!("CTE Scan on {}", table_name));
            return Ok(plan);
        }

        let views = self.views.read().unwrap_or_else(|e| e.into_inner());
        if views.contains_key(table_name) {
            plan.push(format!("View Scan on {}", table_name));
            return Ok(plan);
        }

        Err(format!("Table '{}' not found", table_name))
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_select_on_table(
        &self,
        table: &Table,
        params: SelectParams<'_>,
        use_sec_index: bool,
        engine_core: &'static str,
        start: Instant,
        subquery_tables: Option<&HashMap<String, Arc<Table>>>,
        is_view: bool,
    ) -> QueryResult {
        let SelectParams {
            select_expr,
            where_str,
            group_str,
            having_str,
            order_str,
            limit_n,
            offset_m,
        } = params;
        let timeout_ms = read_query_timeout_ms();
        let err_res = |msg: String| QueryResult {
            ok: false,
            engine_core,
            elapsed_us: start.elapsed().as_micros(),
            columns: vec![],
            rows: vec![],
            message: msg,
        };

        let resolver = SingleTableResolver { table };
        let where_expr = match where_str {
            Some(cond) => {
                let parsed = if let Some(tbls) = subquery_tables {
                    let sub_eval = |sub: &str| self.eval_subquery_values(sub, tbls);
                    parse_where_expr_with_subquery(cond, &resolver, Some(&sub_eval))
                } else {
                    parse_where_expr(cond, &resolver)
                };
                match parsed {
                    Ok(wc) => Some(wc),
                    Err(msg) => return err_res(msg),
                }
            }
            None => None,
        };

        // Fast secondary index lookup when WHERE is <col> = <val>
        let indexed_ids: Option<Vec<u64>> = if use_sec_index {
            if let Some(WhereExpr::Compare {
                target: WhereTarget::Col(col_idx),
                op: CompareOp::Eq,
                val,
                ..
            }) = &where_expr
            {
                let sec = self
                    .secondary_indexes
                    .read()
                    .unwrap_or_else(|e| e.into_inner());
                sec.values()
                    .find(|idx| idx.table_name == table.name && idx.col_idx == Some(*col_idx))
                    .map(|idx| {
                        idx.entries
                            .get(val)
                            .map(|s| s.iter().copied().collect())
                            .unwrap_or_default()
                    })
            } else if let Some(WhereExpr::Compare {
                target: WhereTarget::Id,
                op: CompareOp::Eq,
                id_val: Some(id),
                ..
            }) = &where_expr
            {
                if table.rows.contains_key(id) {
                    Some(vec![*id])
                } else {
                    Some(vec![])
                }
            } else {
                None
            }
        } else {
            None
        };

        fn extract_id_bounds(expr: &WhereExpr) -> Option<(u64, u64)> {
            match expr {
                WhereExpr::Compare {
                    target: WhereTarget::Id,
                    op,
                    id_val: Some(v),
                    ..
                } => match op {
                    CompareOp::Eq => Some((*v, *v)),
                    CompareOp::Ge => Some((*v, u64::MAX)),
                    CompareOp::Gt => Some((v.saturating_add(1), u64::MAX)),
                    CompareOp::Le => Some((0, *v)),
                    CompareOp::Lt => {
                        if *v == 0 {
                            Some((1, 0))
                        } else {
                            Some((0, *v - 1))
                        }
                    }
                    _ => None,
                },
                WhereExpr::And(a, b) => match (extract_id_bounds(a), extract_id_bounds(b)) {
                    (Some((a_lo, a_hi)), Some((b_lo, b_hi))) => {
                        Some((a_lo.max(b_lo), a_hi.min(b_hi)))
                    }
                    (Some(r), None) | (None, Some(r)) => Some(r),
                    (None, None) => None,
                },
                _ => None,
            }
        }
        let id_range = where_expr.as_ref().and_then(extract_id_bounds);

        let now_secs = ttl::now_unix_secs();
        let collect_matched_rows_limited = |max_rows: Option<usize>,
                                            reverse_id: bool|
         -> Result<Vec<(u64, &Vec<String>)>, String> {
            let mut out = match max_rows {
                Some(m) => Vec::with_capacity(m.min(1024)),
                None => Vec::new(),
            };
            if let Some(ref ids) = indexed_ids {
                for (i, id) in ids.iter().enumerate() {
                    if (i & 63) == 0 && is_timed_out(start, timeout_ms) {
                        return Err("Query timeout exceeded".into());
                    }
                    if table.is_row_expired(*id, now_secs) {
                        continue;
                    }
                    if let Some(r) = table.rows.get(id) {
                        out.push((*id, r));
                        if max_rows.is_some_and(|m| out.len() >= m) {
                            break;
                        }
                    }
                }
            } else if let Some((lo, hi)) = id_range {
                for (i, (id, vals)) in table.rows.range_inclusive(lo, hi).enumerate() {
                    if (i & 63) == 0 && is_timed_out(start, timeout_ms) {
                        return Err("Query timeout exceeded".into());
                    }
                    if table.is_row_expired(*id, now_secs) {
                        continue;
                    }
                    if matches_where_expr(where_expr.as_ref(), *id, vals) {
                        out.push((*id, vals));
                        if max_rows.is_some_and(|m| out.len() >= m) {
                            break;
                        }
                    }
                }
            } else if reverse_id {
                for (i, (id, vals)) in table.rows.iter_rev().enumerate() {
                    if (i & 63) == 0 && is_timed_out(start, timeout_ms) {
                        return Err("Query timeout exceeded".into());
                    }
                    if table.is_row_expired(*id, now_secs) {
                        continue;
                    }
                    if matches_where_expr(where_expr.as_ref(), *id, vals) {
                        out.push((*id, vals));
                        if max_rows.is_some_and(|m| out.len() >= m) {
                            break;
                        }
                    }
                }
            } else {
                for (i, (id, vals)) in table.rows.iter().enumerate() {
                    if (i & 63) == 0 && is_timed_out(start, timeout_ms) {
                        return Err("Query timeout exceeded".into());
                    }
                    if table.is_row_expired(*id, now_secs) {
                        continue;
                    }
                    if matches_where_expr(where_expr.as_ref(), *id, vals) {
                        out.push((*id, vals));
                        if max_rows.is_some_and(|m| out.len() >= m) {
                            break;
                        }
                    }
                }
            }
            if is_timed_out(start, timeout_ms) {
                return Err("Query timeout exceeded".into());
            }
            Ok(out)
        };
        let collect_matched_rows = || collect_matched_rows_limited(None, false);

        // GROUP BY + HAVING
        if let Some(group_col_raw) = group_str {
            let group_col = group_col_raw.trim();
            let group_col_idx: Option<usize> = if group_col.eq_ignore_ascii_case("id") {
                None
            } else {
                match table
                    .columns
                    .iter()
                    .position(|c| c.eq_ignore_ascii_case(group_col))
                {
                    Some(idx) => Some(idx),
                    None => {
                        return err_res(format!(
                            "Column '{}' not found in '{}'",
                            group_col, table.name
                        ))
                    }
                }
            };

            struct ParsedAgg {
                func: String,
                col_idx: Option<usize>,
                is_count_star: bool,
                out_name: String,
            }

            #[derive(Clone)]
            enum GroupProjItem {
                GroupKey(String),
                Agg {
                    func: String,
                    col_idx: Option<usize>,
                    is_count_star: bool,
                    out_name: String,
                },
            }

            let parse_agg = |item: &str| -> Result<Option<ParsedAgg>, String> {
                let u = item.trim().to_ascii_uppercase();
                for func in ["COUNT", "SUM", "AVG", "MIN", "MAX"] {
                    let prefix = format!("{}(", func);
                    if u.starts_with(&prefix) && u.ends_with(')') {
                        let inner = item.trim()[prefix.len()..item.trim().len() - 1].trim();
                        if func == "COUNT" && inner == "*" {
                            return Ok(Some(ParsedAgg {
                                func: func.to_string(),
                                col_idx: None,
                                is_count_star: true,
                                out_name: "count".to_string(),
                            }));
                        }
                        let cidx = if inner.eq_ignore_ascii_case("id") {
                            None
                        } else {
                            Some(
                                table
                                    .columns
                                    .iter()
                                    .position(|c| c.eq_ignore_ascii_case(inner))
                                    .ok_or_else(|| {
                                        format!("Column '{}' not found in '{}'", inner, table.name)
                                    })?,
                            )
                        };
                        return Ok(Some(ParsedAgg {
                            func: func.to_string(),
                            col_idx: cidx,
                            is_count_star: false,
                            out_name: func.to_ascii_lowercase(),
                        }));
                    }
                }
                Ok(None)
            };

            let items = split_sql_items_top_level(select_expr);
            if items.is_empty() {
                return err_res("Empty SELECT list".into());
            }
            let mut proj_items = Vec::with_capacity(items.len());
            for item in &items {
                match parse_agg(item) {
                    Ok(Some(pa)) => {
                        proj_items.push(GroupProjItem::Agg {
                            func: pa.func,
                            col_idx: pa.col_idx,
                            is_count_star: pa.is_count_star,
                            out_name: pa.out_name,
                        });
                    }
                    Ok(None) => {
                        if item.trim().eq_ignore_ascii_case(group_col) {
                            let cname = match group_col_idx {
                                None => "id".to_string(),
                                Some(idx) => table.columns[idx].clone(),
                            };
                            proj_items.push(GroupProjItem::GroupKey(cname));
                        } else {
                            return err_res(format!(
                                "Column '{}' must appear in GROUP BY or be an aggregate",
                                item.trim()
                            ));
                        }
                    }
                    Err(msg) => return err_res(msg),
                }
            }

            type RowRef<'a> = (u64, &'a Vec<String>);
            type GroupEntry<'a> = (String, Vec<RowRef<'a>>);
            type AggParser<'a> = &'a dyn Fn(&str) -> Result<Option<ParsedAgg>, String>;
            type AggEval<'a> = &'a dyn Fn(&[RowRef<'_>], &str, Option<usize>, bool) -> String;

            let compute_agg_val = |group_rows: &[RowRef<'_>],
                                   func: &str,
                                   col_idx: Option<usize>,
                                   is_count_star: bool|
             -> String {
                if func == "COUNT" && is_count_star {
                    return group_rows.len().to_string();
                }
                if func == "COUNT" {
                    let cnt = group_rows
                        .iter()
                        .filter(|(id, r)| {
                            let s = match col_idx {
                                None => id.to_string(),
                                Some(idx) => r.get(idx).cloned().unwrap_or_default(),
                            };
                            !s.is_empty()
                        })
                        .count();
                    return cnt.to_string();
                }
                let mut sum = 0.0f64;
                let mut count = 0usize;
                let mut min_num: Option<f64> = None;
                let mut max_num: Option<f64> = None;
                let mut min_str: Option<String> = None;
                let mut max_str: Option<String> = None;

                for (id, vals) in group_rows {
                    let cell_str = match col_idx {
                        None => id.to_string(),
                        Some(idx) => vals.get(idx).cloned().unwrap_or_default(),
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
                match func {
                    "SUM" => sum.to_string(),
                    "AVG" => {
                        if count == 0 {
                            "0".to_string()
                        } else {
                            (sum / count as f64).to_string()
                        }
                    }
                    "MIN" => min_num
                        .map(|n| n.to_string())
                        .or(min_str)
                        .unwrap_or_default(),
                    "MAX" => max_num
                        .map(|n| n.to_string())
                        .or(max_str)
                        .unwrap_or_default(),
                    _ => String::new(),
                }
            };

            let eval_having =
                |cond: &str, gkey: &str, grows: &[RowRef<'_>]| -> Result<bool, String> {
                    fn eval_node(
                        cond: &str,
                        gkey: &str,
                        group_col: &str,
                        grows: &[RowRef<'_>],
                        parse_agg: AggParser<'_>,
                        compute_agg_val: AggEval<'_>,
                    ) -> Result<bool, String> {
                        let cond = strip_outer_parens(cond.trim());
                        if let Some(or_idx) = find_word_outside_quotes_and_parens(cond, "OR") {
                            let l = eval_node(
                                &cond[..or_idx],
                                gkey,
                                group_col,
                                grows,
                                parse_agg,
                                compute_agg_val,
                            )?;
                            let r = eval_node(
                                &cond[or_idx + 2..],
                                gkey,
                                group_col,
                                grows,
                                parse_agg,
                                compute_agg_val,
                            )?;
                            return Ok(l || r);
                        }
                        if let Some(and_idx) = find_word_outside_quotes_and_parens(cond, "AND") {
                            let l = eval_node(
                                &cond[..and_idx],
                                gkey,
                                group_col,
                                grows,
                                parse_agg,
                                compute_agg_val,
                            )?;
                            let r = eval_node(
                                &cond[and_idx + 3..],
                                gkey,
                                group_col,
                                grows,
                                parse_agg,
                                compute_agg_val,
                            )?;
                            return Ok(l && r);
                        }
                        let Some((op_s, op_e, op)) = find_comparison_op(cond) else {
                            return Err(format!("Invalid HAVING clause: {}", cond));
                        };
                        let lhs = cond[..op_s].trim();
                        let rhs = unquote_sql_val(cond[op_e..].trim());
                        let lhs_val = if let Some(pa) = parse_agg(lhs)? {
                            compute_agg_val(grows, &pa.func, pa.col_idx, pa.is_count_star)
                        } else if lhs.eq_ignore_ascii_case(group_col) {
                            gkey.to_string()
                        } else {
                            return Err(format!("Invalid expression '{}' in HAVING", lhs));
                        };
                        Ok(compare_values(&lhs_val, &rhs, &op))
                    }
                    eval_node(cond, gkey, group_col, grows, &parse_agg, &compute_agg_val)
                };

            let matched = match collect_matched_rows() {
                Ok(m) => m,
                Err(msg) => return err_res(msg),
            };
            let mut groups: Vec<GroupEntry<'_>> = Vec::new();
            let mut group_map: HashMap<String, usize> = HashMap::new();
            for (i, (id, row)) in matched.into_iter().enumerate() {
                if (i & 63) == 0 && is_timed_out(start, timeout_ms) {
                    return err_res("Query timeout exceeded".into());
                }
                let key = match group_col_idx {
                    None => id.to_string(),
                    Some(idx) => row.get(idx).cloned().unwrap_or_default(),
                };
                if let Some(&gidx) = group_map.get(&key) {
                    groups[gidx].1.push((id, row));
                } else {
                    let gidx = groups.len();
                    group_map.insert(key.clone(), gidx);
                    groups.push((key, vec![(id, row)]));
                }
            }

            let out_cols: Vec<String> = proj_items
                .iter()
                .map(|p| match p {
                    GroupProjItem::GroupKey(c) => c.clone(),
                    GroupProjItem::Agg { out_name, .. } => out_name.clone(),
                })
                .collect();

            let mut out_rows: Vec<Vec<String>> = Vec::new();
            for (i, (gkey, grows)) in groups.iter().enumerate() {
                if (i & 63) == 0 && is_timed_out(start, timeout_ms) {
                    return err_res("Query timeout exceeded".into());
                }
                if let Some(hcond) = having_str {
                    match eval_having(hcond, gkey, grows) {
                        Ok(true) => {}
                        Ok(false) => continue,
                        Err(msg) => return err_res(msg),
                    }
                }
                let mut row = Vec::with_capacity(proj_items.len());
                for p in &proj_items {
                    match p {
                        GroupProjItem::GroupKey(_) => row.push(gkey.clone()),
                        GroupProjItem::Agg {
                            func,
                            col_idx,
                            is_count_star,
                            ..
                        } => row.push(compute_agg_val(grows, func, *col_idx, *is_count_star)),
                    }
                }
                out_rows.push(row);
            }

            if let Some(ord) = order_str {
                let parts: Vec<&str> = ord.split_whitespace().collect();
                if parts.is_empty() || parts.len() > 2 {
                    return err_res(format!("Invalid ORDER BY clause: '{}'", ord));
                }
                let desc = if parts.len() == 2 {
                    if parts[1].eq_ignore_ascii_case("DESC") {
                        true
                    } else if parts[1].eq_ignore_ascii_case("ASC") {
                        false
                    } else {
                        return err_res(format!("Invalid ORDER BY direction: '{}'", parts[1]));
                    }
                } else {
                    false
                };
                let Some(ord_idx) = out_cols
                    .iter()
                    .position(|c| c.eq_ignore_ascii_case(parts[0]))
                else {
                    return err_res(format!(
                        "Column '{}' not found in GROUP BY output",
                        parts[0]
                    ));
                };
                out_rows.sort_by(|a, b| {
                    let va = a[ord_idx].as_str();
                    let vb = b[ord_idx].as_str();
                    let cmp = match (va.trim().parse::<f64>(), vb.trim().parse::<f64>()) {
                        (Ok(na), Ok(nb)) => {
                            na.partial_cmp(&nb).unwrap_or(std::cmp::Ordering::Equal)
                        }
                        _ => va.cmp(vb),
                    };
                    if desc {
                        cmp.reverse()
                    } else {
                        cmp
                    }
                });
            }

            let skip = offset_m.unwrap_or(0);
            let iter = out_rows.into_iter().skip(skip);
            let final_rows: Vec<Vec<String>> = match limit_n {
                Some(lim) => iter.take(lim).collect(),
                None => iter.collect(),
            };
            let cnt = final_rows.len();
            return QueryResult {
                ok: true,
                engine_core,
                elapsed_us: start.elapsed().as_micros(),
                columns: out_cols,
                rows: final_rows,
                message: format!("{} row(s) returned.", cnt),
            };
        }

        let top_select_items = split_sql_items_top_level(select_expr);
        let (single_agg_expr, single_agg_alias) = if top_select_items.len() == 1 {
            split_select_alias(&top_select_items[0])
        } else {
            ("", None)
        };
        let select_upper = single_agg_expr.to_ascii_uppercase();
        if select_upper.starts_with("COUNT(") && select_upper.ends_with(')') {
            let count = if where_expr.is_none() {
                if table.row_expirations.is_empty() {
                    table.rows.len()
                } else {
                    table
                        .rows
                        .iter()
                        .filter(|(&id, _)| !table.is_row_expired(id, now_secs))
                        .count()
                }
            } else {
                match collect_matched_rows() {
                    Ok(m) => m.len(),
                    Err(msg) => return err_res(msg),
                }
            };
            return QueryResult {
                ok: true,
                engine_core,
                elapsed_us: start.elapsed().as_micros(),
                columns: vec![single_agg_alias.unwrap_or_else(|| "count".into())],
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
            let agg_col = single_agg_expr[4..single_agg_expr.len() - 1].trim();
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
                        return err_res(format!(
                            "Column '{}' not found in '{}'",
                            agg_col, table.name
                        ));
                    }
                }
            };

            let mut sum = 0.0f64;
            let mut count = 0usize;
            let mut min_num: Option<f64> = None;
            let mut max_num: Option<f64> = None;
            let mut min_str: Option<String> = None;
            let mut max_str: Option<String> = None;

            let matched = match collect_matched_rows() {
                Ok(m) => m,
                Err(msg) => return err_res(msg),
            };
            for (id, vals) in matched {
                let cell_str = if is_id {
                    id.to_string()
                } else {
                    vals.get(col_idx.unwrap()).cloned().unwrap_or_default()
                };
                if let Ok(num) = cell_str.trim().parse::<f64>() {
                    if num.is_finite() {
                        sum += num;
                        count += 1;
                        min_num = Some(min_num.map_or(num, |m| m.min(num)));
                        max_num = Some(max_num.map_or(num, |m| m.max(num)));
                    }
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

            let (default_col, out_val) = match func {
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
                columns: vec![single_agg_alias.unwrap_or(default_col)],
                rows: vec![vec![out_val]],
                message: "1 row returned.".into(),
            };
        }

        // Parse projection (columns, scalar functions, CASE WHEN, and optional AS aliases)
        let proj_exprs: Option<Vec<(ScalarExpr, String)>> = if select_expr == "*" {
            None
        } else {
            let mut exprs = Vec::new();
            for item in split_sql_items_top_level(select_expr) {
                let (expr_str, alias_opt) = split_select_alias(&item);
                match parse_scalar_expr(expr_str, table, &resolver) {
                    Ok((expr, default_name)) => {
                        exprs.push((expr, alias_opt.unwrap_or(default_name)));
                    }
                    Err(msg) => return err_res(msg),
                }
            }
            Some(exprs)
        };

        // Parse ORDER BY
        let order_spec: Option<(Option<usize>, bool)> = if let Some(ord) = order_str {
            let parts: Vec<&str> = ord.split_whitespace().collect();
            if parts.is_empty() || parts.len() > 2 {
                return err_res(format!("Invalid ORDER BY clause: '{}'", ord));
            }
            let desc = if parts.len() == 2 {
                if parts[1].eq_ignore_ascii_case("DESC") {
                    true
                } else if parts[1].eq_ignore_ascii_case("ASC") {
                    false
                } else {
                    return err_res(format!("Invalid ORDER BY direction: '{}'", parts[1]));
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
                return err_res(format!(
                    "Column '{}' not found in '{}'",
                    parts[0], table.name
                ));
            }
        } else {
            None
        };

        let cols = match &proj_exprs {
            None => {
                if is_view {
                    table.columns.clone()
                } else {
                    let mut c = vec!["id".to_string()];
                    c.extend(table.columns.clone());
                    c
                }
            }
            Some(exprs) => exprs.iter().map(|(_, name)| name.clone()).collect(),
        };

        let skip = offset_m.unwrap_or(0);
        let already_id_asc = order_spec.is_none() || order_spec == Some((None, false));
        let fast_id_desc =
            order_spec == Some((None, true)) && indexed_ids.is_none() && id_range.is_none();
        let max_needed = if already_id_asc || fast_id_desc {
            limit_n.map(|lim| skip.saturating_add(lim))
        } else {
            None
        };
        let mut matched_rows = match collect_matched_rows_limited(max_needed, fast_id_desc) {
            Ok(m) => m,
            Err(msg) => return err_res(msg),
        };

        if let Some((ord_col, desc)) = order_spec {
            if !(already_id_asc || fast_id_desc) {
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
        }

        let iter = matched_rows.into_iter().skip(skip);
        let project_row = |(id, vals): (u64, &Vec<String>)| match &proj_exprs {
            None => {
                if is_view {
                    vals.clone()
                } else {
                    let mut r = vec![id.to_string()];
                    r.extend(vals.clone());
                    r
                }
            }
            Some(exprs) => exprs
                .iter()
                .map(|(expr, _)| eval_scalar_expr(expr, id, vals))
                .collect(),
        };
        let rows: Vec<Vec<String>> = match limit_n {
            Some(lim) => iter.take(lim).map(project_row).collect(),
            None => iter.map(project_row).collect(),
        };

        let count = rows.len();
        QueryResult {
            ok: true,
            engine_core,
            elapsed_us: start.elapsed().as_micros(),
            columns: cols,
            rows,
            message: format!("{} row(s) returned.", count),
        }
    }

    fn fire_triggers(
        &self,
        table_name: &str,
        event: TriggerEvent,
        _write_wal: bool,
    ) -> Result<(), String> {
        if REPLAYING_WAL.with(|r| r.get()) {
            return Ok(());
        }
        let matching: Vec<TriggerDef> = {
            let triggers = self.triggers.read().unwrap_or_else(|e| e.into_inner());
            let mut list: Vec<TriggerDef> = triggers
                .values()
                .filter(|t| t.event == event && t.table_name.eq_ignore_ascii_case(table_name))
                .cloned()
                .collect();
            list.sort_by(|a, b| a.name.cmp(&b.name));
            list
        };
        for trig in matching {
            let res = self.execute_internal(&trig.body_sql, true);
            if !res.ok {
                return Err(format!("Trigger '{}' failed: {}", trig.name, res.message));
            }
        }
        Ok(())
    }

    fn execute_internal(&self, sql: &str, write_wal: bool) -> QueryResult {
        let start = Instant::now();
        let _depth_guard = match ExecDepthGuard::enter() {
            Ok(g) => g,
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
        };
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let upper = trimmed.to_ascii_uppercase();

        if let Some(parsed) = rbac::parse_rbac_command(trimmed) {
            let (ok, columns, rows, message) = match parsed {
                Ok(cmd) => {
                    let mut store = self.rbac_tokens.write().unwrap_or_else(|e| e.into_inner());
                    rbac::execute_rbac_command(&mut store, cmd)
                }
                Err(e) => (false, vec![], vec![], e),
            };
            return QueryResult {
                ok,
                engine_core: "RBAC-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns,
                rows,
                message,
            };
        }

        if upper.starts_with("WITH ") {
            let rest = trimmed[5..].trim();
            if let Some(as_idx) = find_word_outside_quotes_and_parens(rest, "AS") {
                let cte_name = rest[..as_idx].trim().to_string();
                let after_as = rest[as_idx + 2..].trim();
                if after_as.starts_with('(') {
                    let mut depth = 0i32;
                    let mut close_idx = None;
                    let mut in_sq = false;
                    for (idx, ch) in after_as.char_indices() {
                        match ch {
                            '\'' => in_sq = !in_sq,
                            '(' if !in_sq => depth += 1,
                            ')' if !in_sq => {
                                depth -= 1;
                                if depth == 0 {
                                    close_idx = Some(idx);
                                    break;
                                }
                            }
                            _ => {}
                        }
                    }
                    if let Some(cidx) = close_idx {
                        let cte_sql = after_as[1..cidx].trim().to_string();
                        let outer_sql = after_as[cidx + 1..].trim();
                        let outer_upper = outer_sql.to_ascii_uppercase();
                        if !is_valid_sql_identifier(&cte_name) {
                            return QueryResult {
                                ok: false,
                                engine_core: "OLAP-Core",
                                elapsed_us: start.elapsed().as_micros(),
                                columns: vec![],
                                rows: vec![],
                                message: format!("Invalid CTE identifier: '{}'", cte_name),
                            };
                        }
                        if !(outer_upper.starts_with("SELECT ") || outer_upper.starts_with("WITH "))
                        {
                            return QueryResult {
                                ok: false,
                                engine_core: "OLAP-Core",
                                elapsed_us: start.elapsed().as_micros(),
                                columns: vec![],
                                rows: vec![],
                                message: "WITH CTE only supports SELECT/WITH outer queries".into(),
                            };
                        }
                        if !cte_sql.is_empty() && !outer_sql.is_empty() {
                            let _cte_guard = CteGuard::push(cte_name, cte_sql);
                            let mut res = self.execute_internal(outer_sql, false);
                            res.elapsed_us = start.elapsed().as_micros();
                            return res;
                        }
                    }
                }
            }
        }

        if upper.starts_with("SELECT ") {
            if let Some(u_idx) = find_word_outside_quotes_and_parens(trimmed, "UNION") {
                let lhs_sql = trimmed[..u_idx].trim();
                let mut rhs_raw = trimmed[u_idx + 5..].trim();
                let is_all = if rhs_raw.to_ascii_uppercase().starts_with("ALL ") {
                    rhs_raw = rhs_raw[4..].trim();
                    true
                } else {
                    false
                };
                let mut lhs_res = self.execute_internal(lhs_sql, false);
                if !lhs_res.ok {
                    return lhs_res;
                }
                let rhs_res = self.execute_internal(rhs_raw, false);
                if !rhs_res.ok {
                    return rhs_res;
                }
                let mut combined = lhs_res.rows;
                combined.extend(rhs_res.rows);
                if !is_all {
                    let mut seen = HashSet::new();
                    combined.retain(|r| seen.insert(r.clone()));
                }
                let cnt = combined.len();
                lhs_res.rows = combined;
                lhs_res.engine_core = "OLAP-Core";
                lhs_res.elapsed_us = start.elapsed().as_micros();
                lhs_res.message = format!(
                    "{} row(s) returned (UNION{}).",
                    cnt,
                    if is_all { " ALL" } else { "" }
                );
                return lhs_res;
            }
        }

        if upper.starts_with("SELECT DISTINCT ") {
            let body = &trimmed[16..];
            let limit_pos = find_keyword_outside_quotes(body, " LIMIT ");
            let offset_pos = find_keyword_outside_quotes(body, " OFFSET ");
            let cut_pos = match (limit_pos, offset_pos) {
                (Some(l), Some(o)) => Some(l.min(o)),
                (Some(l), None) => Some(l),
                (None, Some(o)) => Some(o),
                (None, None) => None,
            };
            let (base_body, lim_opt, off_opt) = if let Some(cut) = cut_pos {
                let tail = &body[cut..];
                let lp = find_keyword_outside_quotes(tail, " LIMIT ");
                let op = find_keyword_outside_quotes(tail, " OFFSET ");
                let parse_clause = |pos: Option<usize>,
                                    kw_len: usize,
                                    other: Option<usize>|
                 -> Result<Option<usize>, String> {
                    let Some(p) = pos else {
                        return Ok(None);
                    };
                    let end = other.filter(|&o| o > p).unwrap_or(tail.len());
                    let val = tail[p + kw_len..end].trim();
                    val.parse::<usize>()
                        .map(Some)
                        .map_err(|_| format!("Invalid LIMIT/OFFSET value: '{}'", val))
                };
                let lim = match parse_clause(lp, 7, op) {
                    Ok(v) => v,
                    Err(msg) => {
                        return QueryResult {
                            ok: false,
                            engine_core: "OLAP-Core",
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: msg,
                        };
                    }
                };
                let off = match parse_clause(op, 8, lp) {
                    Ok(v) => v,
                    Err(msg) => {
                        return QueryResult {
                            ok: false,
                            engine_core: "OLAP-Core",
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: msg,
                        };
                    }
                };
                (body[..cut].trim(), lim, off)
            } else {
                (body, None, None)
            };
            let rewritten = format!("SELECT {}", base_body);
            let mut res = self.execute_internal(&rewritten, false);
            if res.ok {
                let mut seen = HashSet::new();
                res.rows.retain(|r| seen.insert(r.clone()));
                let skip = off_opt.unwrap_or(0);
                let iter = res.rows.into_iter().skip(skip);
                res.rows = match lim_opt {
                    Some(lim) => iter.take(lim).collect(),
                    None => iter.collect(),
                };
                let cnt = res.rows.len();
                res.elapsed_us = start.elapsed().as_micros();
                res.message = format!("{} distinct row(s) returned.", cnt);
            }
            return res;
        }

        if upper == "SHOW CACHE STATS" {
            self.olap_queries.fetch_add(1, Ordering::Relaxed);
            let (entries, hits, misses) = match self.query_cache.lock() {
                Ok(c) => (c.entries.len(), c.hits, c.misses),
                Err(e) => {
                    let c = e.into_inner();
                    (c.entries.len(), c.hits, c.misses)
                }
            };
            let total = hits + misses;
            let rate = if total == 0 {
                "0.0".to_string()
            } else {
                format!("{:.1}", (hits as f64 * 100.0) / (total as f64))
            };
            return QueryResult {
                ok: true,
                engine_core: "OLAP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec![
                    "entries".into(),
                    "capacity".into(),
                    "hits".into(),
                    "misses".into(),
                    "hit_rate_pct".into(),
                ],
                rows: vec![vec![
                    entries.to_string(),
                    QUERY_CACHE_CAPACITY.to_string(),
                    hits.to_string(),
                    misses.to_string(),
                    rate,
                ]],
                message: format!(
                    "Query cache: {}/{} entries, {} hits, {} misses.",
                    entries, QUERY_CACHE_CAPACITY, hits, misses
                ),
            };
        }

        if upper == "CLEAR CACHE" {
            self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            let cleared = if let Ok(mut c) = self.query_cache.lock() {
                let n = c.entries.len();
                c.entries.clear();
                c.order.clear();
                c.total_bytes = 0;
                c.hits = 0;
                c.misses = 0;
                n
            } else {
                0
            };
            return QueryResult {
                ok: true,
                engine_core: "OLTP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec![],
                rows: vec![],
                message: format!("Cleared {} cached query result(s).", cleared),
            };
        }

        if upper.starts_with("PREPARE ") {
            self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            let rest = trimmed[8..].trim();
            let Some(as_idx) = find_word_outside_quotes_and_parens(rest, "AS") else {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: "Syntax error: expected PREPARE <name> AS <sql>".into(),
                };
            };
            let name = rest[..as_idx].trim();
            let tmpl = rest[as_idx + 2..].trim();
            let valid_name = !name.is_empty()
                && name.len() <= 64
                && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
            if !valid_name || tmpl.is_empty() {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: "Invalid PREPARE statement name or empty body.".into(),
                };
            }
            if let Some(role) = CURRENT_RBAC_ROLE.with(|c| c.get()) {
                if !rbac::can_execute_sql(role, tmpl) {
                    return QueryResult {
                        ok: false,
                        engine_core: "RBAC-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!(
                            "Permission denied: role '{}' is not allowed to prepare this statement.",
                            role.as_str()
                        ),
                    };
                }
            }
            self.prepared_stmts
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .insert(name.to_ascii_lowercase(), tmpl.to_string());
            return QueryResult {
                ok: true,
                engine_core: "OLTP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec![],
                rows: vec![],
                message: format!("Prepared statement '{}' registered.", name),
            };
        }

        if upper.starts_with("DEALLOCATE ") {
            self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            let mut rest = trimmed[11..].trim();
            if rest.to_ascii_uppercase().starts_with("PREPARE ") {
                rest = rest[8..].trim();
            }
            let key = rest.to_ascii_lowercase();
            let removed = self
                .prepared_stmts
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&key)
                .is_some();
            return QueryResult {
                ok: removed,
                engine_core: "OLTP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec![],
                rows: vec![],
                message: if removed {
                    format!("Prepared statement '{}' deallocated.", rest)
                } else {
                    format!("Prepared statement '{}' not found.", rest)
                },
            };
        }

        if upper.starts_with("EXECUTE ") {
            let rest = trimmed[8..].trim();
            let (name, args_raw) = if let Some(lp) = rest.find('(') {
                if !rest.ends_with(')') {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: "Syntax error: unmatched '(' in EXECUTE".into(),
                    };
                }
                (rest[..lp].trim(), Some(&rest[lp + 1..rest.len() - 1]))
            } else {
                (rest, None)
            };
            let tmpl = self
                .prepared_stmts
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .get(&name.to_ascii_lowercase())
                .cloned();
            let Some(template) = tmpl else {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("Prepared statement '{}' not found.", name),
                };
            };
            let formatted_args: Vec<String> = match args_raw {
                Some(raw) if !raw.trim().is_empty() => split_sql_items_top_level(raw)
                    .into_iter()
                    .map(|a| {
                        let t = a.trim();
                        if t.starts_with('\'') && t.ends_with('\'') && t.len() >= 2 {
                            let inner = unquote_sql_val(t);
                            format!("'{}'", inner.replace('\'', "''"))
                        } else if t.eq_ignore_ascii_case("NULL") {
                            "NULL".to_string()
                        } else if t.parse::<i64>().is_ok()
                            || t.parse::<f64>().is_ok_and(|f| f.is_finite())
                        {
                            t.to_string()
                        } else {
                            let inner = unquote_sql_val(t);
                            format!("'{}'", inner.replace('\'', "''"))
                        }
                    })
                    .collect(),
                _ => Vec::new(),
            };
            let mut bound = String::with_capacity(template.len() + 32);
            let mut in_sq = false;
            let mut pos_idx = 0usize;
            let chars: Vec<char> = template.chars().collect();
            let mut ci = 0usize;
            while ci < chars.len() {
                let ch = chars[ci];
                if ch == '\'' {
                    in_sq = !in_sq;
                    bound.push(ch);
                    ci += 1;
                } else if !in_sq && ch == '?' {
                    if pos_idx >= formatted_args.len() {
                        return QueryResult {
                            ok: false,
                            engine_core: "OLTP-Core",
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: format!(
                                "Missing parameter #{} for prepared statement '{}'",
                                pos_idx + 1,
                                name
                            ),
                        };
                    }
                    bound.push_str(&formatted_args[pos_idx]);
                    pos_idx += 1;
                    ci += 1;
                } else if !in_sq && ch == '$' {
                    let mut j = ci + 1;
                    while j < chars.len() && chars[j].is_ascii_digit() {
                        j += 1;
                    }
                    if j > ci + 1 {
                        let num_str: String = chars[ci + 1..j].iter().collect();
                        let pnum = num_str.parse::<usize>().unwrap_or(0);
                        if pnum == 0 || pnum > formatted_args.len() {
                            return QueryResult {
                                ok: false,
                                engine_core: "OLTP-Core",
                                elapsed_us: start.elapsed().as_micros(),
                                columns: vec![],
                                rows: vec![],
                                message: format!(
                                    "Invalid parameter ${} for prepared statement '{}'",
                                    pnum, name
                                ),
                            };
                        }
                        bound.push_str(&formatted_args[pnum - 1]);
                        ci = j;
                    } else {
                        bound.push(ch);
                        ci += 1;
                    }
                } else {
                    bound.push(ch);
                    ci += 1;
                }
            }
            if let Some(role) = CURRENT_RBAC_ROLE.with(|c| c.get()) {
                if !rbac::can_execute_sql(role, &bound) {
                    return QueryResult {
                        ok: false,
                        engine_core: "RBAC-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!(
                            "Permission denied: role '{}' is not allowed to execute this prepared statement.",
                            role.as_str()
                        ),
                    };
                }
            }
            let mut res = self.execute_internal(&bound, write_wal);
            res.elapsed_us = start.elapsed().as_micros();
            return res;
        }

        let (first_word, first_rest) = take_sql_word(trimmed);
        if first_word.eq_ignore_ascii_case("SAVEPOINT") {
            self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            let name = match parse_savepoint_name(first_rest, false) {
                Ok(name) => name,
                Err(message) => return transaction_result(&start, false, message),
            };
            let mut tx = self.tx_state.lock().unwrap_or_else(|e| e.into_inner());
            if tx.active && tx.owner_session != Some(current_session_key()) {
                return transaction_result(
                    &start,
                    false,
                    "Transaction belongs to another session.",
                );
            }
            let snapshot = if tx.active {
                self.capture_engine_snapshot()
            } else {
                let snapshot = self.capture_engine_snapshot();
                tx.active = true;
                tx.owner_session = Some(current_session_key());
                tx.snapshot = Some(snapshot.clone());
                tx.wal_buffer.clear();
                tx.has_writes = false;
                tx.savepoints.clear();
                tx.savepoint_started_transaction = true;
                snapshot
            };
            let wal_len = tx.wal_buffer.len();
            let has_writes = tx.has_writes;
            tx.savepoints.push(TransactionSavepoint {
                name: name.clone(),
                snapshot,
                wal_len,
                has_writes,
            });
            return transaction_result(&start, true, format!("Savepoint '{}' created.", name));
        }

        let (second_word, second_rest) = take_sql_word(first_rest);
        if first_word.eq_ignore_ascii_case("ROLLBACK") && second_word.eq_ignore_ascii_case("TO") {
            self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            let name = match parse_savepoint_name(second_rest, true) {
                Ok(name) => name,
                Err(message) => return transaction_result(&start, false, message),
            };
            let snapshot = {
                let mut tx = self.tx_state.lock().unwrap_or_else(|e| e.into_inner());
                if !tx.active {
                    return transaction_result(&start, false, "No active transaction.");
                }
                if tx.owner_session != Some(current_session_key()) {
                    return transaction_result(
                        &start,
                        false,
                        "Transaction belongs to another session.",
                    );
                }
                let Some(index) = tx
                    .savepoints
                    .iter()
                    .rposition(|savepoint| savepoint.name.eq_ignore_ascii_case(&name))
                else {
                    return transaction_result(
                        &start,
                        false,
                        format!("Savepoint '{}' does not exist.", name),
                    );
                };
                let savepoint = tx.savepoints[index].clone();
                tx.wal_buffer.truncate(savepoint.wal_len);
                tx.has_writes = savepoint.has_writes;
                tx.savepoints.truncate(index + 1);
                savepoint.snapshot
            };
            self.restore_engine_snapshot(snapshot);
            return transaction_result(&start, true, format!("Rolled back to '{}'.", name));
        }

        if first_word.eq_ignore_ascii_case("RELEASE") {
            self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            let name = match parse_savepoint_name(first_rest, true) {
                Ok(name) => name,
                Err(message) => return transaction_result(&start, false, message),
            };
            let should_commit = {
                let mut tx = self.tx_state.lock().unwrap_or_else(|e| e.into_inner());
                if !tx.active {
                    return transaction_result(&start, false, "No active transaction.");
                }
                if tx.owner_session != Some(current_session_key()) {
                    return transaction_result(
                        &start,
                        false,
                        "Transaction belongs to another session.",
                    );
                }
                let Some(index) = tx
                    .savepoints
                    .iter()
                    .rposition(|savepoint| savepoint.name.eq_ignore_ascii_case(&name))
                else {
                    return transaction_result(
                        &start,
                        false,
                        format!("Savepoint '{}' does not exist.", name),
                    );
                };
                tx.savepoints.truncate(index);
                tx.savepoint_started_transaction && tx.savepoints.is_empty()
            };
            if should_commit {
                let mut result = self.execute_internal("COMMIT", write_wal);
                result.message = format!("Savepoint '{}' released. {}", name, result.message);
                return result;
            }
            return transaction_result(&start, true, format!("Savepoint '{}' released.", name));
        }

        if upper == "BEGIN" || upper == "BEGIN TRANSACTION" {
            self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            let mut tx = self.tx_state.lock().unwrap_or_else(|e| e.into_inner());
            if tx.active {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: "Transaction already active.".into(),
                };
            }
            let snap = self.capture_engine_snapshot();
            tx.active = true;
            tx.owner_session = Some(current_session_key());
            tx.snapshot = Some(snap);
            tx.wal_buffer.clear();
            tx.has_writes = false;
            tx.savepoints.clear();
            tx.savepoint_started_transaction = false;
            return QueryResult {
                ok: true,
                engine_core: "OLTP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec![],
                rows: vec![],
                message: "Transaction started.".into(),
            };
        }

        if upper == "COMMIT" {
            self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            let (wal_stmts, has_writes, snap) = {
                let mut tx = self.tx_state.lock().unwrap_or_else(|e| e.into_inner());
                if !tx.active {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: "No active transaction.".into(),
                    };
                }
                if tx.owner_session != Some(current_session_key()) {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: "Transaction belongs to another session.".into(),
                    };
                }
                let stmts = std::mem::take(&mut tx.wal_buffer);
                let hw = tx.has_writes;
                let snap = tx.snapshot.take();
                tx.active = false;
                tx.owner_session = None;
                tx.has_writes = false;
                tx.savepoints.clear();
                tx.savepoint_started_transaction = false;
                (stmts, hw, snap)
            };
            if let Err(e) = self.append_wal_batch(&wal_stmts) {
                if let Some(s) = snap {
                    self.restore_engine_snapshot(s);
                }
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("COMMIT WAL error (rolled back): {}", e),
                };
            }
            if has_writes {
                self.record_mvcc_version();
            }
            return QueryResult {
                ok: true,
                engine_core: "OLTP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec![],
                rows: vec![],
                message: format!("Transaction committed ({} WAL entries).", wal_stmts.len()),
            };
        }

        if upper == "ROLLBACK" {
            self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            let snap = {
                let mut tx = self.tx_state.lock().unwrap_or_else(|e| e.into_inner());
                if !tx.active {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: "No active transaction.".into(),
                    };
                }
                if tx.owner_session != Some(current_session_key()) {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: "Transaction belongs to another session.".into(),
                    };
                }
                tx.wal_buffer.clear();
                tx.active = false;
                tx.owner_session = None;
                tx.has_writes = false;
                tx.savepoints.clear();
                tx.savepoint_started_transaction = false;
                tx.snapshot.take()
            };
            if let Some(s) = snap {
                self.restore_engine_snapshot(s);
            }
            return QueryResult {
                ok: true,
                engine_core: "OLTP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec![],
                rows: vec![],
                message: "Transaction rolled back.".into(),
            };
        }

        if upper.starts_with("EXPLAIN ANALYZE ") {
            let inner_sql = trimmed[16..].trim();
            let plan = match self.explain_query(inner_sql) {
                Ok(p) => p,
                Err(msg) => {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLAP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: msg,
                    };
                }
            };
            let exec_res = self.execute_internal(inner_sql, write_wal);
            if !exec_res.ok {
                return exec_res;
            }
            let actual_rows = exec_res.rows.len().to_string();
            let elapsed = exec_res.elapsed_us.to_string();
            let rows: Vec<Vec<String>> = plan
                .into_iter()
                .map(|p| vec![p, actual_rows.clone(), elapsed.clone()])
                .collect();
            return QueryResult {
                ok: true,
                engine_core: "OLAP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec!["plan".into(), "actual_rows".into(), "elapsed_us".into()],
                rows,
                message: format!(
                    "EXPLAIN ANALYZE ({} rows, {} us)",
                    exec_res.rows.len(),
                    exec_res.elapsed_us
                ),
            };
        }

        if upper.starts_with("EXPLAIN ") {
            let inner_sql = trimmed[8..].trim();
            let plan = match self.explain_query(inner_sql) {
                Ok(p) => p,
                Err(msg) => {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLAP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: msg,
                    };
                }
            };
            return QueryResult {
                ok: true,
                engine_core: "OLAP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec!["plan".into()],
                rows: plan.into_iter().map(|p| vec![p]).collect(),
                message: "EXPLAIN".into(),
            };
        }

        if upper == "SHOW VERSIONS" {
            self.olap_queries.fetch_add(1, Ordering::Relaxed);
            let mvcc = self.mvcc_state.read().unwrap_or_else(|e| e.into_inner());
            let rows: Vec<Vec<String>> = mvcc
                .snapshots
                .iter()
                .map(|(v, tbls)| {
                    let total_rows: usize = tbls.values().map(|t| t.rows.len()).sum();
                    vec![
                        v.to_string(),
                        tbls.len().to_string(),
                        total_rows.to_string(),
                    ]
                })
                .collect();
            let cnt = rows.len();
            return QueryResult {
                ok: true,
                engine_core: "OLAP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec!["version".into(), "tables".into(), "total_rows".into()],
                rows,
                message: format!("{} version(s) available.", cnt),
            };
        }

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
                    .trim_start_matches('\'')
                    .trim_start_matches('"')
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

            let vec_indexes = self
                .vector_indexes
                .read()
                .unwrap_or_else(|e| e.into_inner());
            let hnsw_opt = vec_indexes
                .values()
                .find(|idx| idx.table_name == table_name);

            let timeout_ms = read_query_timeout_ms();
            let scored: Vec<(f64, u64, Vec<String>)> = if let Some(hnsw) = hnsw_opt {
                let res: Vec<(f64, u64, Vec<String>)> = hnsw
                    .search(&qvec, top_k)
                    .into_iter()
                    .filter_map(|(sim, id)| table.rows.get(&id).map(|vals| (sim, id, vals.clone())))
                    .collect();
                if is_timed_out(start, timeout_ms) {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLAP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: "Query timeout exceeded".into(),
                    };
                }
                res
            } else {
                let mut brute: Vec<(f64, u64, Vec<String>)> = Vec::new();
                for (i, (id, vals)) in table.rows.iter().enumerate() {
                    if (i & 63) == 0 && is_timed_out(start, timeout_ms) {
                        return QueryResult {
                            ok: false,
                            engine_core: "OLAP-Core",
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: "Query timeout exceeded".into(),
                        };
                    }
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
                        brute.push((best_sim, *id, vals.clone()));
                    }
                }
                brute.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));
                brute.truncate(top_k);
                brute
            };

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

        if upper.starts_with("FULLTEXT_SEARCH(") && trimmed.ends_with(')') {
            self.olap_queries.fetch_add(1, Ordering::Relaxed);
            let inner = &trimmed[16..trimmed.len() - 1];
            let items = split_sql_items_top_level(inner);
            if items.len() < 2 {
                return QueryResult {
                    ok: false,
                    engine_core: "OLAP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: "Usage: FULLTEXT_SEARCH(table, 'query', 5)".into(),
                };
            }
            let table_name = unquote_sql_val(&items[0]);
            let query_str = unquote_sql_val(&items[1]);
            let top_k = items
                .get(2)
                .and_then(|s| s.trim().parse::<usize>().ok())
                .unwrap_or(5);

            let tables = self.tables.read().unwrap_or_else(|e| e.into_inner());
            let Some(table) = tables.get(&table_name) else {
                return QueryResult {
                    ok: false,
                    engine_core: "OLAP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("Table '{}' not found", table_name),
                };
            };

            let fts_indexes = self.fts_indexes.read().unwrap_or_else(|e| e.into_inner());
            let fts_opt = fts_indexes
                .values()
                .find(|idx| idx.table_name == table_name);

            let timeout_ms = read_query_timeout_ms();
            let scored: Vec<(f64, u64)> = if let Some(fts) = fts_opt {
                let res = fts.search(&query_str, top_k);
                if is_timed_out(start, timeout_ms) {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLAP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: "Query timeout exceeded".into(),
                    };
                }
                res
            } else {
                let mut temp_fts = FtsIndex {
                    name: String::new(),
                    table_name: table.name.clone(),
                    col_name: String::new(),
                    col_idx: 0,
                    postings: HashMap::new(),
                    doc_lengths: HashMap::new(),
                    total_len: 0,
                };
                for (i, (&id, row)) in table.rows.iter().enumerate() {
                    if (i & 63) == 0 && is_timed_out(start, timeout_ms) {
                        return QueryResult {
                            ok: false,
                            engine_core: "OLAP-Core",
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: "Query timeout exceeded".into(),
                        };
                    }
                    temp_fts.insert_doc(id, &row.join(" "));
                }
                temp_fts.search(&query_str, top_k)
            };

            let mut cols = vec!["id".to_string(), "score".to_string()];
            cols.extend(table.columns.clone());
            let rows: Vec<Vec<String>> = scored
                .into_iter()
                .filter_map(|(score, id)| {
                    table.rows.get(&id).map(|vals| {
                        let mut r = vec![id.to_string(), format!("{:.4}", score)];
                        r.extend(vals.clone());
                        r
                    })
                })
                .collect();
            let cnt = rows.len();
            return QueryResult {
                ok: true,
                engine_core: "OLAP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: cols,
                rows,
                message: format!("{} full-text match(es) returned.", cnt),
            };
        }

        if let Some(inner) = hybrid::extract_hybrid_search_inner(trimmed) {
            self.olap_queries.fetch_add(1, Ordering::Relaxed);
            let args = match hybrid::parse_hybrid_search_args(inner) {
                Ok(a) => a,
                Err(msg) => {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLAP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: msg,
                    };
                }
            };

            let tables = self.tables.read().unwrap_or_else(|e| e.into_inner());
            let Some(table) = tables.get(&args.table_name) else {
                return QueryResult {
                    ok: false,
                    engine_core: "OLAP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("Table '{}' not found", args.table_name),
                };
            };

            let timeout_ms = read_query_timeout_ms();
            let fetch_k = if args.top_k == 0 {
                0
            } else {
                args.top_k
                    .saturating_mul(4)
                    .max(50)
                    .min(table.rows.len().max(1))
            };

            let bm25_scored: Vec<(f64, u64)> = if fetch_k == 0 || args.text_query.trim().is_empty()
            {
                Vec::new()
            } else {
                let fts_indexes = self.fts_indexes.read().unwrap_or_else(|e| e.into_inner());
                let fts_opt = fts_indexes
                    .values()
                    .find(|idx| idx.table_name == args.table_name);
                if let Some(fts) = fts_opt {
                    let res = fts.search(&args.text_query, fetch_k);
                    if is_timed_out(start, timeout_ms) {
                        return QueryResult {
                            ok: false,
                            engine_core: "OLAP-Core",
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: "Query timeout exceeded".into(),
                        };
                    }
                    res
                } else {
                    let mut temp_fts = FtsIndex {
                        name: String::new(),
                        table_name: table.name.clone(),
                        col_name: String::new(),
                        col_idx: 0,
                        postings: HashMap::new(),
                        doc_lengths: HashMap::new(),
                        total_len: 0,
                    };
                    for (i, (&id, row)) in table.rows.iter().enumerate() {
                        if (i & 63) == 0 && is_timed_out(start, timeout_ms) {
                            return QueryResult {
                                ok: false,
                                engine_core: "OLAP-Core",
                                elapsed_us: start.elapsed().as_micros(),
                                columns: vec![],
                                rows: vec![],
                                message: "Query timeout exceeded".into(),
                            };
                        }
                        temp_fts.insert_doc(id, &row.join(" "));
                    }
                    temp_fts.search(&args.text_query, fetch_k)
                }
            };

            let vec_scored: Vec<(f64, u64)> = if fetch_k == 0 {
                Vec::new()
            } else {
                let vec_indexes = self
                    .vector_indexes
                    .read()
                    .unwrap_or_else(|e| e.into_inner());
                let hnsw_opt = vec_indexes
                    .values()
                    .find(|idx| idx.table_name == args.table_name);
                if let Some(hnsw) = hnsw_opt {
                    let res = hnsw.search(&args.query_vec, fetch_k);
                    if is_timed_out(start, timeout_ms) {
                        return QueryResult {
                            ok: false,
                            engine_core: "OLAP-Core",
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: "Query timeout exceeded".into(),
                        };
                    }
                    res
                } else {
                    let mut brute: Vec<(f64, u64)> = Vec::new();
                    for (i, (&id, vals)) in table.rows.iter().enumerate() {
                        if (i & 63) == 0 && is_timed_out(start, timeout_ms) {
                            return QueryResult {
                                ok: false,
                                engine_core: "OLAP-Core",
                                elapsed_us: start.elapsed().as_micros(),
                                columns: vec![],
                                rows: vec![],
                                message: "Query timeout exceeded".into(),
                            };
                        }
                        let mut best_sim = -1.0f64;
                        for cell in vals {
                            if let Some(v) = parse_vec(cell) {
                                let sim = cosine_sim(&args.query_vec, &v);
                                if sim > best_sim {
                                    best_sim = sim;
                                }
                            }
                        }
                        if best_sim >= -0.99 {
                            brute.push((best_sim, id));
                        }
                    }
                    brute
                        .sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));
                    brute.truncate(fetch_k);
                    brute
                }
            };

            let fused = hybrid::rrf_fuse(&bm25_scored, &vec_scored, args.top_k, hybrid::RRF_K);

            let mut cols = vec!["id".to_string(), "rrf_score".to_string()];
            cols.extend(table.columns.clone());
            let rows: Vec<Vec<String>> = fused
                .into_iter()
                .filter_map(|cand| {
                    table.rows.get(&cand.id).map(|vals| {
                        let mut r = vec![cand.id.to_string(), format!("{:.6}", cand.rrf_score)];
                        r.extend(vals.clone());
                        r
                    })
                })
                .collect();
            let cnt = rows.len();
            return QueryResult {
                ok: true,
                engine_core: "OLAP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: cols,
                rows,
                message: format!("{} hybrid match(es) returned.", cnt),
            };
        }

        if upper == "COMPACT" || upper == "CHECKPOINT" {
            self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            let _guard = self.wal_lock.lock().unwrap_or_else(|e| e.into_inner());
            let buf = self.build_wal_dump();
            let (row_count, pages_written) = {
                let tables_guard = self.tables.read().unwrap_or_else(|e| e.into_inner());
                let count: usize = tables_guard.values().map(|t| t.rows.len()).sum();

                let pages_path = PathBuf::from(format!("{}.pages", self.wal_path.display()));
                let pages_tmp = PathBuf::from(format!("{}.pages.tmp", self.wal_path.display()));
                let mut written_pages = 0usize;
                if let Ok(p) = pager::Pager::open(&pages_tmp) {
                    let mut pool = pager::BufferPool::new(p, 64);
                    let max_tuple = pager::PAGE_SIZE - pager::PAGE_HEADER_SIZE - 4;
                    let mut current_page = pager::Page::new(0, pager::PAGE_TYPE_DATA);
                    let mut has_current = false;
                    for (tname, table) in tables_guard.iter() {
                        for (rid, row) in table.rows.iter() {
                            let rec = format!("{}|{}|{}", tname, rid, row.join("\x1f"));
                            let bytes = rec.as_bytes();
                            if bytes.len() > max_tuple {
                                continue;
                            }
                            if !has_current {
                                if let Ok(pid) = pool.allocate_page() {
                                    current_page = pager::Page::new(pid, pager::PAGE_TYPE_DATA);
                                    has_current = true;
                                } else {
                                    break;
                                }
                            }
                            if current_page.insert_tuple(bytes).is_err() {
                                let pid = current_page.page_id();
                                if let Ok(page_ref) = pool.fetch_page(pid) {
                                    *page_ref = current_page.clone();
                                }
                                pool.mark_dirty(pid);
                                written_pages += 1;
                                if let Ok(new_pid) = pool.allocate_page() {
                                    current_page = pager::Page::new(new_pid, pager::PAGE_TYPE_DATA);
                                    let _ = current_page.insert_tuple(bytes);
                                } else {
                                    has_current = false;
                                    break;
                                }
                            }
                        }
                    }
                    if has_current {
                        let pid = current_page.page_id();
                        if let Ok(page_ref) = pool.fetch_page(pid) {
                            *page_ref = current_page;
                        }
                        pool.mark_dirty(pid);
                        written_pages += 1;
                    }
                    if let Err(e) = pool.flush_all() {
                        drop(pool);
                        let _ = std::fs::remove_file(&pages_tmp);
                        return QueryResult {
                            ok: false,
                            engine_core: "OLTP-Core",
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: format!("Pager flush error: {}", e),
                        };
                    }
                    drop(pool);
                    if let Err(e) = std::fs::rename(&pages_tmp, &pages_path) {
                        let _ = std::fs::remove_file(&pages_tmp);
                        return QueryResult {
                            ok: false,
                            engine_core: "OLTP-Core",
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: format!("Pager snapshot rename error: {}", e),
                        };
                    }
                    set_secure_permissions(&pages_path);
                }
                (count, written_pages)
            };
            let tmp_path = PathBuf::from(format!("{}.tmp", self.wal_path.display()));
            let io_res: Result<(), String> = (|| {
                let mut f = open_secure_file(&tmp_path, false, true)?;
                f.write_all(buf.as_bytes()).map_err(|e| e.to_string())?;
                f.sync_data().map_err(|e| e.to_string())?;
                drop(f);
                std::fs::rename(&tmp_path, &self.wal_path).map_err(|e| e.to_string())?;
                set_secure_permissions(&self.wal_path);
                self.wal_writes.fetch_add(1, Ordering::Relaxed);
                Ok(())
            })();
            if let Err(e) = io_res {
                let _ = std::fs::remove_file(&tmp_path);
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("Compact WAL I/O error: {}", e),
                };
            }
            return QueryResult {
                ok: true,
                engine_core: "OLTP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec![],
                rows: vec![],
                message: format!(
                    "Compacted WAL ({} live rows, {} bytes, {} x 4KB pages checkpointed).",
                    row_count,
                    buf.len(),
                    pages_written
                ),
            };
        }

        if upper == "VERIFY PAGER" {
            self.olap_queries.fetch_add(1, Ordering::Relaxed);
            let pages_path = PathBuf::from(format!("{}.pages", self.wal_path.display()));
            if !pages_path.exists() {
                return QueryResult {
                    ok: false,
                    engine_core: "OLAP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!(
                        "Pager snapshot '{}' not found. Run CHECKPOINT first.",
                        pages_path.display()
                    ),
                };
            }
            match pager::Pager::open(&pages_path) {
                Ok(mut p) => {
                    let total = p.page_count();
                    let mut verified = 0u32;
                    let mut tuples = 0usize;
                    for pid in 0..total {
                        match p.read_page(pid) {
                            Ok(page) => {
                                verified += 1;
                                for sid in 0..page.slot_count() {
                                    if page.get_tuple(sid).is_some() {
                                        tuples += 1;
                                    }
                                }
                            }
                            Err(e) => {
                                return QueryResult {
                                    ok: false,
                                    engine_core: "OLAP-Core",
                                    elapsed_us: start.elapsed().as_micros(),
                                    columns: vec![],
                                    rows: vec![],
                                    message: format!("Pager corruption at page {}: {}", pid, e),
                                };
                            }
                        }
                    }
                    return QueryResult {
                        ok: true,
                        engine_core: "OLAP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![
                            "verified_pages".into(),
                            "total_tuples".into(),
                            "status".into(),
                        ],
                        rows: vec![vec![verified.to_string(), tuples.to_string(), "OK".into()]],
                        message: format!(
                            "Verified {} x 4KB pages ({} tuples, CRC32 OK).",
                            verified, tuples
                        ),
                    };
                }
                Err(e) => {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLAP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("Failed to open pager snapshot: {}", e),
                    };
                }
            }
        }

        match audit::parse_show_audit_log_limit(trimmed) {
            Ok(Some(limit)) => {
                self.olap_queries.fetch_add(1, Ordering::Relaxed);
                let entries = self.get_audit_log(limit);
                let count = entries.len();
                return QueryResult {
                    ok: true,
                    engine_core: "OLAP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: audit::AUDIT_LOG_COLUMNS
                        .iter()
                        .map(|c| (*c).to_string())
                        .collect(),
                    rows: audit::audit_entries_to_rows(&entries),
                    message: format!("Returned {} audit log entries.", count),
                };
            }
            Err(msg) => {
                self.olap_queries.fetch_add(1, Ordering::Relaxed);
                return QueryResult {
                    ok: false,
                    engine_core: "OLAP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: msg,
                };
            }
            Ok(None) => {}
        }

        if upper.starts_with("ANALYZE TABLE ") {
            self.olap_queries.fetch_add(1, Ordering::Relaxed);
            let tables = self.tables.read().unwrap();
            return stats::execute_analyze_table(&tables, &self.table_stats, &trimmed[14..], start);
        }

        if upper.starts_with("SHOW TABLE STATS ") {
            self.olap_queries.fetch_add(1, Ordering::Relaxed);
            let tables = self.tables.read().unwrap();
            return stats::execute_show_table_stats(
                &tables,
                &self.table_stats,
                &trimmed[17..],
                start,
            );
        }

        if upper == "SHOW PAGER STATS" {
            self.olap_queries.fetch_add(1, Ordering::Relaxed);
            let pages_path = PathBuf::from(format!("{}.pages", self.wal_path.display()));
            let (exists, size_bytes, page_count) = match std::fs::metadata(&pages_path) {
                Ok(m) => {
                    let len = m.len();
                    (true, len, len / pager::PAGE_SIZE as u64)
                }
                Err(_) => (false, 0u64, 0u64),
            };
            return QueryResult {
                ok: true,
                engine_core: "OLAP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec![
                    "pages_file".into(),
                    "exists".into(),
                    "page_size_bytes".into(),
                    "total_pages".into(),
                    "file_size_bytes".into(),
                ],
                rows: vec![vec![
                    pages_path.display().to_string(),
                    exists.to_string(),
                    pager::PAGE_SIZE.to_string(),
                    page_count.to_string(),
                    size_bytes.to_string(),
                ]],
                message: format!(
                    "Pager snapshot: {} x 4KB pages ({} bytes).",
                    page_count, size_bytes
                ),
            };
        }

        if upper.starts_with("BACKUP ") {
            self.olap_queries.fetch_add(1, Ordering::Relaxed);
            let target = trimmed[7..].trim().trim_matches('\'').trim_matches('"');
            if target.is_empty() || target.contains("..") || target.chars().any(|c| c.is_control())
            {
                return QueryResult {
                    ok: false,
                    engine_core: "OLAP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: "Invalid backup path.".into(),
                };
            }
            let db_dir_raw = self
                .db_path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));
            let allowed_dir =
                std::fs::canonicalize(db_dir_raw).unwrap_or_else(|_| db_dir_raw.to_path_buf());
            let target_path = Path::new(target);
            let resolved_target = if target_path.is_absolute() {
                target_path.to_path_buf()
            } else {
                allowed_dir.join(target_path)
            };
            let target_parent_ok = resolved_target
                .parent()
                .and_then(|p| std::fs::canonicalize(p).ok())
                .map(|p| p == allowed_dir)
                .unwrap_or(false);
            let is_symlink = std::fs::symlink_metadata(&resolved_target)
                .map(|m| m.file_type().is_symlink())
                .unwrap_or(false);
            if !target_parent_ok || is_symlink || resolved_target.file_name().is_none() {
                return QueryResult {
                    ok: false,
                    engine_core: "OLAP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: "Invalid backup path: must be a non-symlink file inside the database directory.".into(),
                };
            }
            let _guard = self.wal_lock.lock().unwrap_or_else(|e| e.into_inner());
            let buf = self.build_wal_dump();
            let row_count: usize = self
                .tables
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .values()
                .map(|t| t.rows.len())
                .sum();
            match open_secure_file(&resolved_target, false, true) {
                Ok(mut f) => {
                    if let Err(e) = f.write_all(buf.as_bytes()).and_then(|_| f.sync_data()) {
                        return QueryResult {
                            ok: false,
                            engine_core: "OLAP-Core",
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: format!("Backup I/O failed: {}", e),
                        };
                    }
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

        if upper.starts_with("RESTORE ") {
            self.olap_queries.fetch_add(1, Ordering::Relaxed);
            let target = trimmed[8..].trim().trim_matches('\'').trim_matches('"');
            if target.is_empty() || target.contains("..") || target.chars().any(|c| c.is_control())
            {
                return QueryResult {
                    ok: false,
                    engine_core: "OLAP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: "Invalid restore path.".into(),
                };
            }
            if self
                .tx_state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .active
            {
                return QueryResult {
                    ok: false,
                    engine_core: "OLAP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: "Cannot RESTORE inside an active transaction.".into(),
                };
            }
            let db_dir_raw = self
                .db_path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));
            let allowed_dir =
                std::fs::canonicalize(db_dir_raw).unwrap_or_else(|_| db_dir_raw.to_path_buf());
            let target_path = Path::new(target);
            let resolved_target = if target_path.is_absolute() {
                target_path.to_path_buf()
            } else {
                allowed_dir.join(target_path)
            };
            let target_parent_ok = resolved_target
                .parent()
                .and_then(|p| std::fs::canonicalize(p).ok())
                .map(|p| p == allowed_dir)
                .unwrap_or(false);
            let meta = match std::fs::symlink_metadata(&resolved_target) {
                Ok(m) => m,
                Err(_) if !target_parent_ok || resolved_target.file_name().is_none() => {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLAP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: "Invalid restore path: must be a non-symlink file inside the database directory.".into(),
                    };
                }
                Err(e) => {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLAP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("Restore failed: cannot read '{}': {}", target, e),
                    };
                }
            };
            let is_symlink = meta.file_type().is_symlink();
            if !target_parent_ok
                || is_symlink
                || !meta.is_file()
                || resolved_target.file_name().is_none()
            {
                return QueryResult {
                    ok: false,
                    engine_core: "OLAP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: "Invalid restore path: must be a non-symlink file inside the database directory.".into(),
                };
            }
            let raw_content = match std::fs::read_to_string(&resolved_target) {
                Ok(s) => s,
                Err(e) => {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLAP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("Restore I/O failed: {}", e),
                    };
                }
            };
            let staging = self.new_staging();
            let db_key = std::env::var("LUNA_DB_KEY").ok().filter(|k| !k.is_empty());
            for (line_no, line) in raw_content.lines().enumerate() {
                let t = line.trim();
                if t.is_empty() {
                    continue;
                }
                let decoded = match decode_wal_line(t, db_key.as_deref()) {
                    Ok(d) => d,
                    Err(e) => {
                        return QueryResult {
                            ok: false,
                            engine_core: "OLAP-Core",
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: format!(
                                "Restore validation failed at line {}: {}",
                                line_no + 1,
                                e
                            ),
                        };
                    }
                };
                let res = staging.execute_internal(&decoded, false);
                if !res.ok {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLAP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!(
                            "Restore replay failed at line {}: {}",
                            line_no + 1,
                            res.message
                        ),
                    };
                }
            }
            let _guard = self.wal_lock.lock().unwrap_or_else(|e| e.into_inner());
            let tmp_wal = PathBuf::from(format!("{}.restore.tmp", self.wal_path.display()));
            match open_secure_file(&tmp_wal, false, true) {
                Ok(mut f) => {
                    if let Err(e) = f
                        .write_all(raw_content.as_bytes())
                        .and_then(|_| f.sync_data())
                    {
                        let _ = std::fs::remove_file(&tmp_wal);
                        return QueryResult {
                            ok: false,
                            engine_core: "OLAP-Core",
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: format!("Restore WAL write failed: {}", e),
                        };
                    }
                }
                Err(e) => {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLAP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("Restore WAL temp file failed: {}", e),
                    };
                }
            }
            if let Err(e) = std::fs::rename(&tmp_wal, &self.wal_path) {
                let _ = std::fs::remove_file(&tmp_wal);
                return QueryResult {
                    ok: false,
                    engine_core: "OLAP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("Restore WAL rename failed: {}", e),
                };
            }
            // Remove stale pager snapshot if present so subsequent pager ops reflect restored state.
            let pages_path = PathBuf::from(format!("{}.pages", self.wal_path.display()));
            let _ = std::fs::remove_file(&pages_path);

            // Atomically swap in-memory state from validated staging engine.
            {
                let mut dst = self.tables.write().unwrap_or_else(|e| e.into_inner());
                let mut src = staging.tables.write().unwrap_or_else(|e| e.into_inner());
                *dst = std::mem::take(&mut *src);
            }
            {
                let mut dst = self.views.write().unwrap_or_else(|e| e.into_inner());
                let mut src = staging.views.write().unwrap_or_else(|e| e.into_inner());
                *dst = std::mem::take(&mut *src);
            }
            {
                let mut dst = self
                    .secondary_indexes
                    .write()
                    .unwrap_or_else(|e| e.into_inner());
                let mut src = staging
                    .secondary_indexes
                    .write()
                    .unwrap_or_else(|e| e.into_inner());
                *dst = std::mem::take(&mut *src);
            }
            {
                let mut dst = self
                    .vector_indexes
                    .write()
                    .unwrap_or_else(|e| e.into_inner());
                let mut src = staging
                    .vector_indexes
                    .write()
                    .unwrap_or_else(|e| e.into_inner());
                *dst = std::mem::take(&mut *src);
            }
            {
                let mut dst = self.fts_indexes.write().unwrap_or_else(|e| e.into_inner());
                let mut src = staging
                    .fts_indexes
                    .write()
                    .unwrap_or_else(|e| e.into_inner());
                *dst = std::mem::take(&mut *src);
            }
            {
                let mut dst = self.triggers.write().unwrap_or_else(|e| e.into_inner());
                let mut src = staging.triggers.write().unwrap_or_else(|e| e.into_inner());
                *dst = std::mem::take(&mut *src);
            }
            drop(_guard);
            self.record_mvcc_version();

            let tables_guard = self.tables.read().unwrap_or_else(|e| e.into_inner());
            let table_count = tables_guard.len();
            let row_count: usize = tables_guard.values().map(|t| t.rows.len()).sum();
            return QueryResult {
                ok: true,
                engine_core: "OLAP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec![],
                rows: vec![],
                message: format!(
                    "Restored from '{}' ({} tables, {} rows).",
                    target, table_count, row_count
                ),
            };
        }

        if upper.starts_with("CREATE INDEX ")
            || upper.starts_with("CREATE VECTOR INDEX ")
            || upper.starts_with("CREATE FTS INDEX ")
        {
            self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            let (kind, rest) = if upper.starts_with("CREATE VECTOR INDEX ") {
                ("VECTOR", trimmed[20..].trim())
            } else if upper.starts_with("CREATE FTS INDEX ") {
                ("FTS", trimmed[17..].trim())
            } else {
                ("SECONDARY", trimmed[13..].trim())
            };
            let Some(on_idx) = find_word_outside_quotes_and_parens(rest, "ON") else {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: "Syntax error: expected ON in CREATE INDEX".into(),
                };
            };
            let idx_name = rest[..on_idx].trim().to_string();
            let after_on = rest[on_idx + 2..].trim();
            let Some(paren_idx) = after_on.find('(') else {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: "Syntax error: expected '(' in CREATE INDEX".into(),
                };
            };
            let table_name = after_on[..paren_idx].trim().to_string();
            let col_name = after_on[paren_idx + 1..]
                .trim()
                .trim_end_matches(')')
                .trim()
                .to_string();
            if !is_valid_sql_identifier(&idx_name) || table_name.is_empty() || col_name.is_empty() {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!(
                        "Invalid index identifier or syntax in CREATE INDEX: '{}'",
                        idx_name
                    ),
                };
            }
            if let Err(e) = self.ensure_can_write(trimmed, write_wal) {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: e,
                };
            }

            let tables = self.tables.read().unwrap_or_else(|e| e.into_inner());
            let Some(table) = tables.get(&table_name) else {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("Table '{}' not found", table_name),
                };
            };
            let col_idx_opt = if col_name.eq_ignore_ascii_case("id") {
                None
            } else {
                match table
                    .columns
                    .iter()
                    .position(|c| c.eq_ignore_ascii_case(&col_name))
                {
                    Some(idx) => Some(idx),
                    None => {
                        return QueryResult {
                            ok: false,
                            engine_core: "OLTP-Core",
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: format!("Column '{}' not found in '{}'", col_name, table_name),
                        };
                    }
                }
            };

            match kind {
                "SECONDARY" => {
                    let mut sec = self
                        .secondary_indexes
                        .write()
                        .unwrap_or_else(|e| e.into_inner());
                    if sec.contains_key(&idx_name) {
                        return QueryResult {
                            ok: false,
                            engine_core: "OLTP-Core",
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: format!("Index '{}' already exists", idx_name),
                        };
                    }
                    let idx = SecondaryIndex::build(idx_name.clone(), table, col_name, col_idx_opt);
                    sec.insert(idx_name.clone(), idx);
                }
                "VECTOR" => {
                    let Some(cidx) = col_idx_opt else {
                        return QueryResult {
                            ok: false,
                            engine_core: "OLTP-Core",
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: "Cannot create vector index on 'id'".into(),
                        };
                    };
                    let mut vidx = self
                        .vector_indexes
                        .write()
                        .unwrap_or_else(|e| e.into_inner());
                    if vidx.contains_key(&idx_name) {
                        return QueryResult {
                            ok: false,
                            engine_core: "OLTP-Core",
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: format!("Vector index '{}' already exists", idx_name),
                        };
                    }
                    let idx = HnswIndex::build(idx_name.clone(), table, col_name, cidx);
                    vidx.insert(idx_name.clone(), idx);
                }
                "FTS" => {
                    let Some(cidx) = col_idx_opt else {
                        return QueryResult {
                            ok: false,
                            engine_core: "OLTP-Core",
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: "Cannot create FTS index on 'id'".into(),
                        };
                    };
                    let mut fidx = self.fts_indexes.write().unwrap_or_else(|e| e.into_inner());
                    if fidx.contains_key(&idx_name) {
                        return QueryResult {
                            ok: false,
                            engine_core: "OLTP-Core",
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: format!("FTS index '{}' already exists", idx_name),
                        };
                    }
                    let idx = FtsIndex::build(idx_name.clone(), table, col_name, cidx);
                    fidx.insert(idx_name.clone(), idx);
                }
                _ => unreachable!(),
            }
            drop(tables);
            if let Err(e) = self.commit_write(trimmed, write_wal) {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("WAL commit error: {}", e),
                };
            }
            return QueryResult {
                ok: true,
                engine_core: "OLTP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec![],
                rows: vec![],
                message: format!("Index '{}' created on '{}'.", idx_name, table_name),
            };
        }

        if upper.starts_with("DROP INDEX ") {
            self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            let idx_name = trimmed[11..].trim().to_string();
            let removed = self
                .secondary_indexes
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&idx_name)
                .is_some()
                || self
                    .vector_indexes
                    .write()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&idx_name)
                    .is_some()
                || self
                    .fts_indexes
                    .write()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&idx_name)
                    .is_some();
            if !removed {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("Index '{}' not found", idx_name),
                };
            }
            if let Err(e) = self.commit_write(trimmed, write_wal) {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("WAL commit error: {}", e),
                };
            }
            return QueryResult {
                ok: true,
                engine_core: "OLTP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec![],
                rows: vec![],
                message: format!("Index '{}' dropped.", idx_name),
            };
        }

        if upper.starts_with("CREATE VIEW ") {
            self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            let rest = trimmed[12..].trim();
            let Some(as_idx) = find_word_outside_quotes_and_parens(rest, "AS") else {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: "Syntax error: expected AS in CREATE VIEW".into(),
                };
            };
            let view_name = rest[..as_idx].trim().to_string();
            let view_sql = rest[as_idx + 2..].trim().to_string();
            if !is_valid_sql_identifier(&view_name)
                || !view_sql.to_ascii_uppercase().starts_with("SELECT ")
            {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message:
                        "Syntax error: CREATE VIEW requires valid view identifier and SELECT query"
                            .into(),
                };
            }
            if let Err(e) = self.ensure_can_write(trimmed, write_wal) {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: e,
                };
            }
            {
                let tables = self.tables.read().unwrap_or_else(|e| e.into_inner());
                if tables.contains_key(&view_name) {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("Table '{}' already exists", view_name),
                    };
                }
            }
            {
                let mut views = self.views.write().unwrap_or_else(|e| e.into_inner());
                if views.contains_key(&view_name) {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("View '{}' already exists", view_name),
                    };
                }
                views.insert(view_name.clone(), view_sql);
            }
            if let Err(e) = self.commit_write(trimmed, write_wal) {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("WAL commit error: {}", e),
                };
            }
            return QueryResult {
                ok: true,
                engine_core: "OLTP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec![],
                rows: vec![],
                message: format!("View '{}' created.", view_name),
            };
        }

        if upper.starts_with("DROP VIEW ") {
            self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            if let Err(e) = self.ensure_can_write(trimmed, write_wal) {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: e,
                };
            }
            let view_name = trimmed[10..].trim().to_string();
            let removed = self
                .views
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&view_name)
                .is_some();
            if !removed {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("View '{}' not found", view_name),
                };
            }
            if let Err(e) = self.commit_write(trimmed, write_wal) {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("WAL commit error: {}", e),
                };
            }
            return QueryResult {
                ok: true,
                engine_core: "OLTP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec![],
                rows: vec![],
                message: format!("View '{}' dropped.", view_name),
            };
        }

        if upper.starts_with("CREATE TRIGGER ") {
            self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            let rest = trimmed[15..].trim();
            let Some(begin_idx) = find_word_outside_quotes_and_parens(rest, "BEGIN") else {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: "Syntax error: expected BEGIN ... END in CREATE TRIGGER".into(),
                };
            };
            let header = rest[..begin_idx].trim();
            let after_begin = rest[begin_idx + 5..].trim().trim_end_matches(';').trim();
            let after_begin_upper = after_begin.to_ascii_uppercase();
            let has_end = after_begin_upper == "END"
                || after_begin_upper.ends_with(" END")
                || after_begin_upper.ends_with(";END")
                || after_begin_upper.ends_with("\nEND")
                || after_begin_upper.ends_with("\tEND");
            if !has_end || after_begin.len() < 3 {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: "Syntax error: expected END at end of CREATE TRIGGER".into(),
                };
            }
            let body_sql = after_begin[..after_begin.len() - 3]
                .trim()
                .trim_end_matches(';')
                .trim()
                .to_string();
            let tokens: Vec<&str> = header.split_whitespace().collect();
            if tokens.len() != 5
                || !tokens[1].eq_ignore_ascii_case("AFTER")
                || !tokens[3].eq_ignore_ascii_case("ON")
                || body_sql.is_empty()
            {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: "Syntax error: CREATE TRIGGER <name> AFTER INSERT|UPDATE|DELETE ON <table> BEGIN <sql>; END".into(),
                };
            }
            let trigger_name = tokens[0].to_string();
            let event = match tokens[2].to_ascii_uppercase().as_str() {
                "INSERT" => TriggerEvent::Insert,
                "UPDATE" => TriggerEvent::Update,
                "DELETE" => TriggerEvent::Delete,
                _ => {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!(
                            "Syntax error: unsupported trigger event '{}' (expected INSERT, UPDATE, or DELETE)",
                            tokens[2]
                        ),
                    };
                }
            };
            let table_name = tokens[4].to_string();
            if !is_valid_sql_identifier(&trigger_name) || !is_valid_sql_identifier(&table_name) {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: "Syntax error: invalid trigger or table identifier".into(),
                };
            }
            if let Err(e) = self.ensure_can_write(trimmed, write_wal) {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: e,
                };
            }
            {
                let tables = self.tables.read().unwrap_or_else(|e| e.into_inner());
                if !tables.contains_key(&table_name) {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("Table '{}' not found", table_name),
                    };
                }
            }
            {
                let mut triggers = self.triggers.write().unwrap_or_else(|e| e.into_inner());
                if triggers.contains_key(&trigger_name) {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("Trigger '{}' already exists", trigger_name),
                    };
                }
                triggers.insert(
                    trigger_name.clone(),
                    TriggerDef {
                        name: trigger_name.clone(),
                        event,
                        table_name,
                        body_sql,
                    },
                );
            }
            let wal_sql = trimmed.replace(['\r', '\n'], " ");
            if let Err(e) = self.commit_write(&wal_sql, write_wal) {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("WAL commit error: {}", e),
                };
            }
            return QueryResult {
                ok: true,
                engine_core: "OLTP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec![],
                rows: vec![],
                message: format!("Trigger '{}' created.", trigger_name),
            };
        }

        if upper.starts_with("DROP TRIGGER ") {
            self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            if let Err(e) = self.ensure_can_write(trimmed, write_wal) {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: e,
                };
            }
            let rest = trimmed[13..].trim();
            let (if_exists, trigger_name) = if rest.to_ascii_uppercase().starts_with("IF EXISTS ") {
                (true, rest[10..].trim().to_string())
            } else {
                (false, rest.to_string())
            };
            let removed = self
                .triggers
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&trigger_name)
                .is_some();
            if !removed && !if_exists {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("Trigger '{}' not found", trigger_name),
                };
            }
            if removed {
                if let Err(e) = self.commit_write(trimmed, write_wal) {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("WAL commit error: {}", e),
                    };
                }
            }
            return QueryResult {
                ok: true,
                engine_core: "OLTP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec![],
                rows: vec![],
                message: format!("Trigger '{}' dropped.", trigger_name),
            };
        }

        if upper == "SHOW TRIGGERS" {
            self.olap_queries.fetch_add(1, Ordering::Relaxed);
            let triggers = self.triggers.read().unwrap_or_else(|e| e.into_inner());
            let mut list: Vec<&TriggerDef> = triggers.values().collect();
            list.sort_by(|a, b| a.name.cmp(&b.name));
            let rows = list
                .into_iter()
                .map(|t| {
                    vec![
                        t.name.clone(),
                        t.event.as_str().to_string(),
                        t.table_name.clone(),
                        t.body_sql.clone(),
                    ]
                })
                .collect();
            return QueryResult {
                ok: true,
                engine_core: "OLAP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec!["name".into(), "event".into(), "table".into(), "sql".into()],
                rows,
                message: "OK".into(),
            };
        }

        if upper.starts_with("ALTER TABLE ") {
            self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            if let Err(e) = self.ensure_can_write(trimmed, write_wal) {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: e,
                };
            }
            let rest = trimmed[12..].trim();

            if let Some(drop_idx) = find_word_outside_quotes_and_parens(rest, "DROP") {
                let table_name = rest[..drop_idx].trim().to_string();
                let mut after_drop = rest[drop_idx + 4..].trim();
                if after_drop.to_ascii_uppercase().starts_with("COLUMN ") {
                    after_drop = after_drop[7..].trim();
                }
                let col_name = after_drop
                    .split_whitespace()
                    .next()
                    .unwrap_or("")
                    .to_string();
                if col_name.is_empty() {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: "Syntax error: missing column name in ALTER TABLE DROP COLUMN"
                            .into(),
                    };
                }
                let mut tables = self.tables.write().unwrap_or_else(|e| e.into_inner());
                let Some(table_arc) = tables.get_mut(&table_name) else {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("Table '{}' not found", table_name),
                    };
                };
                let Some(col_idx) = table_arc
                    .columns
                    .iter()
                    .position(|c| c.eq_ignore_ascii_case(&col_name))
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
                let table = Arc::make_mut(table_arc);
                table.columns.remove(col_idx);
                if col_idx < table.constraints.len() {
                    table.constraints.remove(col_idx);
                }
                for row in table.rows.values_mut() {
                    if col_idx < row.len() {
                        row.remove(col_idx);
                    }
                }
                drop(tables);
                if let Err(e) = self.commit_write(trimmed, write_wal) {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("WAL commit error: {}", e),
                    };
                }
                return QueryResult {
                    ok: true,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("Column '{}' dropped from '{}'.", col_name, table_name),
                };
            }

            if let Some(ren_idx) = find_word_outside_quotes_and_parens(rest, "RENAME") {
                let table_name = rest[..ren_idx].trim().to_string();
                let mut after_ren = rest[ren_idx + 6..].trim();
                if after_ren.to_ascii_uppercase().starts_with("COLUMN ") {
                    after_ren = after_ren[7..].trim();
                }
                let Some(to_idx) = find_word_outside_quotes_and_parens(after_ren, "TO") else {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: "Syntax error: expected TO in ALTER TABLE RENAME COLUMN".into(),
                    };
                };
                let old_col = after_ren[..to_idx].trim().to_string();
                let new_col = after_ren[to_idx + 2..]
                    .split_whitespace()
                    .next()
                    .unwrap_or("")
                    .to_string();
                if old_col.is_empty() || !is_valid_sql_identifier(&new_col) {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!(
                            "Invalid column identifier in ALTER TABLE RENAME COLUMN: '{}'",
                            new_col
                        ),
                    };
                }
                let mut tables = self.tables.write().unwrap_or_else(|e| e.into_inner());
                let Some(table_arc) = tables.get_mut(&table_name) else {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("Table '{}' not found", table_name),
                    };
                };
                let Some(col_idx) = table_arc
                    .columns
                    .iter()
                    .position(|c| c.eq_ignore_ascii_case(&old_col))
                else {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("Column '{}' not found in '{}'", old_col, table_name),
                    };
                };
                if table_arc
                    .columns
                    .iter()
                    .any(|c| c.eq_ignore_ascii_case(&new_col))
                {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("Column '{}' already exists in '{}'", new_col, table_name),
                    };
                }
                let table = Arc::make_mut(table_arc);
                table.columns[col_idx] = new_col.clone();
                drop(tables);
                if let Err(e) = self.commit_write(trimmed, write_wal) {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("WAL commit error: {}", e),
                    };
                }
                return QueryResult {
                    ok: true,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!(
                        "Column '{}' renamed to '{}' in '{}'.",
                        old_col, new_col, table_name
                    ),
                };
            }

            let Some(add_idx) = find_word_outside_quotes_and_parens(rest, "ADD") else {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: "Syntax error: expected ADD/DROP/RENAME COLUMN in ALTER TABLE".into(),
                };
            };
            let table_name = rest[..add_idx].trim().to_string();
            let mut after_add = rest[add_idx + 3..].trim();
            if after_add.to_ascii_uppercase().starts_with("COLUMN ") {
                after_add = after_add[7..].trim();
            }
            let col_name = after_add
                .split_whitespace()
                .next()
                .unwrap_or("")
                .to_string();
            if !is_valid_sql_identifier(&col_name) {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("Invalid column identifier in ALTER TABLE: '{}'", col_name),
                };
            }
            let mut tables = self.tables.write().unwrap_or_else(|e| e.into_inner());
            let Some(table_arc) = tables.get_mut(&table_name) else {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("Table '{}' not found", table_name),
                };
            };
            if table_arc
                .columns
                .iter()
                .any(|c| c.eq_ignore_ascii_case(&col_name))
                || col_name.eq_ignore_ascii_case("id")
            {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("Column '{}' already exists in '{}'", col_name, table_name),
                };
            }
            let table = Arc::make_mut(table_arc);
            table.columns.push(col_name.clone());
            table.constraints.push(ColumnConstraint::default());
            for row in table.rows.values_mut() {
                row.push(String::new());
            }
            drop(tables);
            if let Err(e) = self.commit_write(trimmed, write_wal) {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("WAL commit error: {}", e),
                };
            }
            return QueryResult {
                ok: true,
                engine_core: "OLTP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec![],
                rows: vec![],
                message: format!("Added column '{}' to '{}'.", col_name, table_name),
            };
        }

        if upper.starts_with("CREATE TABLE ") {
            self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            if let Err(e) = self.ensure_can_write(trimmed, write_wal) {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: e,
                };
            }
            let rest_raw = trimmed[13..].trim();
            let (if_not_exists, rest) =
                if let Some(after) = strip_prefix_words_ci(rest_raw, &["IF", "NOT", "EXISTS"]) {
                    (true, after)
                } else {
                    (false, rest_raw)
                };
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
            let valid_table_name = !table_name.is_empty()
                && table_name.len() <= 128
                && table_name.chars().enumerate().all(|(i, c)| {
                    if i == 0 {
                        c.is_ascii_alphabetic() || c == '_'
                    } else {
                        c.is_ascii_alphanumeric() || c == '_'
                    }
                });
            if !valid_table_name {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("Invalid table identifier: '{}'", table_name),
                };
            }
            let rest_after_open = rest[paren_idx + 1..].trim();
            let cols_raw = rest_after_open.strip_suffix(')').unwrap_or(rest_after_open);
            let items = split_sql_items_top_level(cols_raw);
            let mut columns: Vec<String> = Vec::new();
            let mut constraints: Vec<ColumnConstraint> = Vec::new();
            let mut foreign_keys: Vec<ForeignKey> = Vec::new();

            for item in items {
                let item_trim = item.trim();
                let item_upper = item_trim.to_ascii_uppercase();
                if item_upper.starts_with("FOREIGN KEY") {
                    let Some(lp) = item_trim.find('(') else {
                        return QueryResult {
                            ok: false,
                            engine_core: "OLTP-Core",
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: "Syntax error in FOREIGN KEY".into(),
                        };
                    };
                    let Some(rp) = item_trim[lp + 1..].find(')').map(|i| lp + 1 + i) else {
                        return QueryResult {
                            ok: false,
                            engine_core: "OLTP-Core",
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: "Syntax error in FOREIGN KEY".into(),
                        };
                    };
                    let fk_col = item_trim[lp + 1..rp].trim().to_string();
                    let after_fk = item_trim[rp + 1..].trim();
                    let Some(ref_pos) = find_word_outside_quotes_and_parens(after_fk, "REFERENCES")
                    else {
                        return QueryResult {
                            ok: false,
                            engine_core: "OLTP-Core",
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: "Syntax error: expected REFERENCES in FOREIGN KEY".into(),
                        };
                    };
                    let ref_spec = after_fk[ref_pos + 10..].trim();
                    let Some(ref_lp) = ref_spec.find('(') else {
                        return QueryResult {
                            ok: false,
                            engine_core: "OLTP-Core",
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: "Syntax error in REFERENCES".into(),
                        };
                    };
                    let ref_table = ref_spec[..ref_lp].trim().to_string();
                    let ref_col = ref_spec[ref_lp + 1..]
                        .trim()
                        .trim_end_matches(')')
                        .trim()
                        .to_string();
                    foreign_keys.push(ForeignKey {
                        col_name: fk_col,
                        ref_table,
                        ref_col,
                    });
                } else {
                    if item_trim.is_empty() {
                        continue;
                    }
                    let (col_name, col_cons) = match parse_column_def(item_trim) {
                        Ok(parsed) => parsed,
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
                    };
                    columns.push(col_name);
                    constraints.push(col_cons);
                }
            }

            let new_table = Table {
                name: table_name.clone(),
                columns,
                constraints,
                foreign_keys,
                rows: ChunkedRows::new(),
                next_id: 1,
                row_expirations: HashMap::new(),
            };
            {
                let resolver = SingleTableResolver { table: &new_table };
                for (idx, cons) in new_table.constraints.iter().enumerate() {
                    if let Some(ref chk) = cons.check_expr {
                        if let Err(msg) = parse_where_expr(chk, &resolver) {
                            let col = new_table.columns.get(idx).map(|s| s.as_str()).unwrap_or("");
                            return QueryResult {
                                ok: false,
                                engine_core: "OLTP-Core",
                                elapsed_us: start.elapsed().as_micros(),
                                columns: vec![],
                                rows: vec![],
                                message: format!(
                                    "Invalid CHECK constraint on {}.{}: {}",
                                    table_name, col, msg
                                ),
                            };
                        }
                    }
                }
            }

            let mut tables = self.tables.write().unwrap();
            if tables.contains_key(&table_name) {
                if if_not_exists {
                    return QueryResult {
                        ok: true,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("Table '{}' already exists (skipped).", table_name),
                    };
                }
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("Table '{}' already exists", table_name),
                };
            }
            tables.insert(table_name.clone(), Arc::new(new_table));
            drop(tables);
            if let Err(e) = self.commit_write(trimmed, write_wal) {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("WAL commit error: {}", e),
                };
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

        if let Some(prune_res) = ttl::parse_prune_expired(trimmed) {
            self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            if let Err(e) = self.ensure_can_write(trimmed, write_wal) {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: e,
                };
            }
            let target_table = match prune_res {
                Ok(t) => t,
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
            };
            let now_secs = ttl::now_unix_secs();
            let mut tables = self.tables.write().unwrap();
            let table_names: Vec<String> = if let Some(ref tname) = target_table {
                if !tables.contains_key(tname) {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("Table '{}' not found", tname),
                    };
                }
                vec![tname.clone()]
            } else {
                tables.keys().cloned().collect()
            };

            type RemovedTableRows = (String, Vec<(u64, Vec<String>)>);
            let mut removed_by_table: Vec<RemovedTableRows> = Vec::new();
            let mut total_pruned = 0usize;
            for tname in table_names {
                let expired_ids: Vec<u64> = tables
                    .get(&tname)
                    .map(|t| {
                        t.row_expirations
                            .iter()
                            .filter(|(_, &exp)| ttl::is_expired(exp, now_secs))
                            .map(|(&id, _)| id)
                            .collect()
                    })
                    .unwrap_or_default();
                if expired_ids.is_empty() {
                    continue;
                }
                let table = Arc::make_mut(tables.get_mut(&tname).unwrap());
                let mut removed_rows = Vec::with_capacity(expired_ids.len());
                for id in expired_ids {
                    table.row_expirations.remove(&id);
                    if let Some(row) = table.rows.remove(&id) {
                        removed_rows.push((id, row));
                    }
                }
                total_pruned += removed_rows.len();
                if !removed_rows.is_empty() {
                    removed_by_table.push((tname, removed_rows));
                }
            }
            drop(tables);

            if !removed_by_table.is_empty() {
                {
                    let mut sec = self
                        .secondary_indexes
                        .write()
                        .unwrap_or_else(|e| e.into_inner());
                    for (tname, rows) in &removed_by_table {
                        for idx in sec.values_mut() {
                            if &idx.table_name == tname {
                                for (id, row) in rows {
                                    idx.remove_row(*id, row);
                                }
                            }
                        }
                    }
                }
                {
                    let mut vidx = self
                        .vector_indexes
                        .write()
                        .unwrap_or_else(|e| e.into_inner());
                    for (tname, rows) in &removed_by_table {
                        for idx in vidx.values_mut() {
                            if &idx.table_name == tname {
                                for (id, _) in rows {
                                    idx.remove(*id);
                                }
                            }
                        }
                    }
                }
                {
                    let mut fidx = self.fts_indexes.write().unwrap_or_else(|e| e.into_inner());
                    for (tname, rows) in &removed_by_table {
                        for idx in fidx.values_mut() {
                            if &idx.table_name == tname {
                                for (id, row) in rows {
                                    let text =
                                        row.get(idx.col_idx).map(|s| s.as_str()).unwrap_or("");
                                    idx.remove_doc(*id, text);
                                }
                            }
                        }
                    }
                }
            }

            if let Err(e) = self.commit_write(trimmed, write_wal) {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("WAL commit error: {}", e),
                };
            }
            return QueryResult {
                ok: true,
                engine_core: "OLTP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec![],
                rows: vec![],
                message: format!("Pruned {} expired row(s).", total_pruned),
            };
        }

        if upper.starts_with("INSERT INTO ")
            || upper.starts_with("@ID=")
            || upper.starts_with("@EXPIRES=")
        {
            self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            if let Err(e) = self.ensure_can_write(trimmed, write_wal) {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: e,
                };
            }
            let (explicit_id, explicit_expires, raw_insert_sql) =
                match ttl::parse_insert_prefixes(trimmed) {
                    Ok(v) => v,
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
                };
            let (insert_sql, ttl_secs) = match ttl::strip_ttl_clause(raw_insert_sql) {
                Ok(v) => v,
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
            };
            let row_expires_at = explicit_expires
                .or_else(|| ttl_secs.map(|s| ttl::now_unix_secs().saturating_add(s)));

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

            let (after_values, returning_expr) =
                match split_returning_clause(rest[val_idx + 6..].trim()) {
                    Ok(v) => v,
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
                };
            let on_conflict_pos = find_keyword_outside_quotes(after_values, " ON CONFLICT");
            let (vals_part, on_conflict_spec) = if let Some(oc_pos) = on_conflict_pos {
                let vp = after_values[..oc_pos].trim();
                let oc_rest = after_values[oc_pos + 12..].trim();
                let Some(lp) = oc_rest.find('(') else {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: "Syntax error: expected '(' after ON CONFLICT".into(),
                    };
                };
                let Some(rp) = oc_rest[lp + 1..].find(')').map(|i| lp + 1 + i) else {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: "Syntax error: expected ')' in ON CONFLICT".into(),
                    };
                };
                let conflict_col = oc_rest[lp + 1..rp].trim().to_string();
                let after_rp = oc_rest[rp + 1..].trim();
                let Some(set_pos) = find_keyword_outside_quotes(after_rp, "SET ") else {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: "Syntax error: expected DO UPDATE SET in ON CONFLICT".into(),
                    };
                };
                let assign = after_rp[set_pos + 4..].trim();
                let mut kv = assign.splitn(2, '=');
                let target_col = kv.next().unwrap_or("").trim().to_string();
                let new_val = unquote_sql_val(kv.next().unwrap_or(""));
                (vp, Some((conflict_col, target_col, new_val)))
            } else {
                (after_values, None)
            };

            let vals_raw = vals_part
                .strip_prefix('(')
                .and_then(|s| s.strip_suffix(')'))
                .unwrap_or(vals_part);
            let values = split_sql_values(vals_raw);

            let mut tables = self.tables.write().unwrap();
            let (row_values, returning_plan) = {
                let Some(table) = tables.get(&table_name) else {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("Table '{}' not found", table_name),
                    };
                };

                let returning_plan = match returning_expr {
                    Some(ret) => match parse_returning_plan(ret, table) {
                        Ok(plan) => Some(plan),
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

                let mut rv = if let Some(tcols) = target_cols {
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
                                message: format!(
                                    "Column '{}' not found in '{}'",
                                    cname, table_name
                                ),
                            };
                        };
                        mapped[cidx] = val;
                    }
                    mapped
                } else {
                    values
                };
                while rv.len() < table.columns.len() {
                    rv.push(String::new());
                }
                for (idx, val) in rv.iter_mut().enumerate() {
                    if val.is_empty() || val.eq_ignore_ascii_case("DEFAULT") {
                        if let Some(def) = table
                            .constraints
                            .get(idx)
                            .and_then(|c| c.default_value.as_ref())
                        {
                            *val = def.clone();
                        }
                    }
                }
                (rv, returning_plan)
            };

            // Handle ON CONFLICT (...) DO UPDATE SET ...
            if let Some((conflict_col, target_col, new_val)) = on_conflict_spec {
                let conflict_info = {
                    let table = tables.get(&table_name).unwrap();
                    let Some(ccol_idx) = table
                        .columns
                        .iter()
                        .position(|c| c.eq_ignore_ascii_case(&conflict_col))
                    else {
                        return QueryResult {
                            ok: false,
                            engine_core: "OLTP-Core",
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: format!(
                                "Column '{}' not found in '{}'",
                                conflict_col, table_name
                            ),
                        };
                    };
                    let Some(tcol_idx) = table
                        .columns
                        .iter()
                        .position(|c| c.eq_ignore_ascii_case(&target_col))
                    else {
                        return QueryResult {
                            ok: false,
                            engine_core: "OLTP-Core",
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: format!(
                                "Column '{}' not found in '{}'",
                                target_col, table_name
                            ),
                        };
                    };
                    let cval = row_values.get(ccol_idx).map(|s| s.as_str()).unwrap_or("");
                    let existing = if !cval.is_empty() {
                        table
                            .rows
                            .iter()
                            .find(|(_, r)| r.get(ccol_idx).map(|s| s.as_str()) == Some(cval))
                            .map(|(&id, r)| (id, r.clone()))
                    } else {
                        None
                    };
                    existing.map(|(id, old_row)| (id, old_row, tcol_idx))
                };

                if let Some((existing_id, old_row, tcol_idx)) = conflict_info {
                    let mut updated_row = old_row.clone();
                    if tcol_idx < updated_row.len() {
                        updated_row[tcol_idx] = new_val;
                    }
                    if let Err(msg) = validate_row_constraints(
                        &tables,
                        &table_name,
                        &updated_row,
                        Some(existing_id),
                    ) {
                        return QueryResult {
                            ok: false,
                            engine_core: "OLTP-Core",
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: msg,
                        };
                    }
                    let table = Arc::make_mut(tables.get_mut(&table_name).unwrap());
                    table.rows.insert(existing_id, updated_row.clone());
                    drop(tables);

                    {
                        let mut sec = self
                            .secondary_indexes
                            .write()
                            .unwrap_or_else(|e| e.into_inner());
                        for idx in sec.values_mut() {
                            if idx.table_name == table_name && idx.col_idx == Some(tcol_idx) {
                                idx.remove_row(existing_id, &old_row);
                                idx.insert_row(existing_id, &updated_row);
                            }
                        }
                    }
                    {
                        let mut vidx = self
                            .vector_indexes
                            .write()
                            .unwrap_or_else(|e| e.into_inner());
                        for idx in vidx.values_mut() {
                            if idx.table_name == table_name && idx.col_idx == tcol_idx {
                                idx.remove(existing_id);
                                if let Some(cell) = updated_row.get(tcol_idx) {
                                    if let Some(v) = parse_vec(cell) {
                                        idx.insert(existing_id, v);
                                    }
                                }
                            }
                        }
                    }
                    {
                        let mut fidx = self.fts_indexes.write().unwrap_or_else(|e| e.into_inner());
                        for idx in fidx.values_mut() {
                            if idx.table_name == table_name && idx.col_idx == tcol_idx {
                                let old_text =
                                    old_row.get(tcol_idx).map(|s| s.as_str()).unwrap_or("");
                                let new_text =
                                    updated_row.get(tcol_idx).map(|s| s.as_str()).unwrap_or("");
                                idx.remove_doc(existing_id, old_text);
                                idx.insert_doc(existing_id, new_text);
                            }
                        }
                    }

                    if let Err(e) = self.commit_write(trimmed, write_wal) {
                        return QueryResult {
                            ok: false,
                            engine_core: "OLTP-Core",
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: format!("WAL commit error: {}", e),
                        };
                    }
                    let (columns, rows) = match &returning_plan {
                        Some(plan) => plan.evaluate(&[(existing_id, updated_row)]),
                        None => (vec![], vec![]),
                    };
                    return QueryResult {
                        ok: true,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns,
                        rows,
                        message: format!(
                            "Upserted (updated) row id={} in '{}'.",
                            existing_id, table_name
                        ),
                    };
                }
            }

            if let Err(msg) = validate_row_constraints(&tables, &table_name, &row_values, None) {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: msg,
                };
            }

            if let Some(max_bytes) = read_max_memory_bytes() {
                if estimate_tables_memory_bytes(&tables) + estimate_row_bytes(&row_values)
                    > max_bytes
                {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: "Memory quota exceeded (LUNA_MAX_MEMORY_MB)".into(),
                    };
                }
            }

            let table = Arc::make_mut(tables.get_mut(&table_name).unwrap());
            let id = if let Some(eid) = explicit_id {
                table.next_id = table.next_id.max(eid + 1);
                eid
            } else {
                let nid = table.next_id;
                table.next_id += 1;
                nid
            };
            table.rows.insert(id, row_values.clone());
            if let Some(exp) = row_expires_at {
                table.row_expirations.insert(id, exp);
            }
            drop(tables);

            // Update indexes
            {
                let mut sec = self
                    .secondary_indexes
                    .write()
                    .unwrap_or_else(|e| e.into_inner());
                for idx in sec.values_mut() {
                    if idx.table_name == table_name {
                        idx.insert_row(id, &row_values);
                    }
                }
            }
            {
                let mut vidx = self
                    .vector_indexes
                    .write()
                    .unwrap_or_else(|e| e.into_inner());
                for idx in vidx.values_mut() {
                    if idx.table_name == table_name {
                        if let Some(cell) = row_values.get(idx.col_idx) {
                            if let Some(v) = parse_vec(cell) {
                                idx.insert(id, v);
                            }
                        }
                    }
                }
            }
            {
                let mut fidx = self.fts_indexes.write().unwrap_or_else(|e| e.into_inner());
                for idx in fidx.values_mut() {
                    if idx.table_name == table_name {
                        let text = row_values
                            .get(idx.col_idx)
                            .map(|s| s.as_str())
                            .unwrap_or("");
                        idx.insert_doc(id, text);
                    }
                }
            }

            let wal_sql = ttl::format_wal_insert(explicit_id, row_expires_at, insert_sql);
            if let Err(e) = self.commit_write(&wal_sql, write_wal) {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("WAL commit error: {}", e),
                };
            }
            if let Err(e) = self.fire_triggers(&table_name, TriggerEvent::Insert, write_wal) {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: e,
                };
            }
            let (columns, rows) = match &returning_plan {
                Some(plan) => plan.evaluate(&[(id, row_values)]),
                None => (vec![], vec![]),
            };
            return QueryResult {
                ok: true,
                engine_core: "OLTP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns,
                rows,
                message: format!("Inserted row id={} into '{}'.", id, table_name),
            };
        }

        if upper.starts_with("SELECT ") {
            let is_olap = upper.contains("COUNT(")
                || upper.contains("SUM(")
                || upper.contains("AVG(")
                || upper.contains("MIN(")
                || upper.contains("MAX(")
                || find_word_outside_quotes_and_parens(trimmed, "GROUP").is_some();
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
            if from_idx < 7 {
                return QueryResult {
                    ok: false,
                    engine_core,
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: "Syntax error: missing SELECT expression before FROM".into(),
                };
            }
            let select_expr = trimmed[7..from_idx].trim();
            let after_from_raw = trimmed[from_idx + 6..].trim();

            let where_pos = find_keyword_outside_quotes(after_from_raw, " WHERE ");
            let group_pos = find_keyword_outside_quotes(after_from_raw, " GROUP BY ");
            let having_pos = find_keyword_outside_quotes(after_from_raw, " HAVING ");
            let order_pos = find_keyword_outside_quotes(after_from_raw, " ORDER BY ");
            let limit_pos = find_keyword_outside_quotes(after_from_raw, " LIMIT ");
            let offset_pos = find_keyword_outside_quotes(after_from_raw, " OFFSET ");

            let mut clause_starts: Vec<usize> = [
                where_pos, group_pos, having_pos, order_pos, limit_pos, offset_pos,
            ]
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

            let from_end = clause_starts
                .first()
                .copied()
                .unwrap_or(after_from_raw.len());
            let from_part = after_from_raw[..from_end].trim();

            let where_str = where_pos.map(|p| after_from_raw[p + 7..next_clause_end(p)].trim());
            let group_str = group_pos.map(|p| after_from_raw[p + 10..next_clause_end(p)].trim());
            let having_str = having_pos.map(|p| after_from_raw[p + 8..next_clause_end(p)].trim());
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

            // Check for JOIN
            let inner_join_pos = find_keyword_outside_quotes(from_part, " INNER JOIN ");
            let left_join_pos = find_keyword_outside_quotes(from_part, " LEFT JOIN ");
            let plain_join_pos = if inner_join_pos.is_none() && left_join_pos.is_none() {
                find_keyword_outside_quotes(from_part, " JOIN ")
            } else {
                None
            };

            if inner_join_pos.is_some() || left_join_pos.is_some() || plain_join_pos.is_some() {
                let (is_left, join_kw_pos, join_kw_len) = if let Some(p) = left_join_pos {
                    (true, p, 11)
                } else if let Some(p) = inner_join_pos {
                    (false, p, 12)
                } else {
                    (false, plain_join_pos.unwrap(), 6)
                };

                let t1_name = from_part[..join_kw_pos].trim().to_string();
                let after_join = from_part[join_kw_pos + join_kw_len..].trim();
                let Some(on_pos) = find_keyword_outside_quotes(after_join, " ON ") else {
                    return QueryResult {
                        ok: false,
                        engine_core,
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: "Syntax error: expected ON in JOIN".into(),
                    };
                };
                let t2_name = after_join[..on_pos].trim().to_string();
                let on_cond = after_join[on_pos + 4..].trim();
                let Some((eq_s, eq_e, CompareOp::Eq)) = find_comparison_op(on_cond) else {
                    return QueryResult {
                        ok: false,
                        engine_core,
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("Invalid JOIN ON condition: '{}'", on_cond),
                    };
                };
                let on_lhs = on_cond[..eq_s].trim();
                let on_rhs = on_cond[eq_e..].trim();

                let tables = self.tables.read().unwrap_or_else(|e| e.into_inner());
                let Some(t1) = tables.get(&t1_name) else {
                    return QueryResult {
                        ok: false,
                        engine_core,
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("Table '{}' not found", t1_name),
                    };
                };
                let Some(t2) = tables.get(&t2_name) else {
                    return QueryResult {
                        ok: false,
                        engine_core,
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("Table '{}' not found", t2_name),
                    };
                };

                let resolve_join_key = |expr: &str, tbl: &Table| -> Option<Option<usize>> {
                    let (tpart, cpart) = if let Some((t, c)) = expr.split_once('.') {
                        if !t.trim().eq_ignore_ascii_case(&tbl.name) {
                            return None;
                        }
                        (true, c.trim())
                    } else {
                        (false, expr.trim())
                    };
                    let _ = tpart;
                    if cpart.eq_ignore_ascii_case("id") {
                        Some(None)
                    } else {
                        tbl.columns
                            .iter()
                            .position(|c| c.eq_ignore_ascii_case(cpart))
                            .map(Some)
                    }
                };

                let (k1_opt, k2_opt) = if let (Some(k1), Some(k2)) =
                    (resolve_join_key(on_lhs, t1), resolve_join_key(on_rhs, t2))
                {
                    (k1, k2)
                } else if let (Some(k2), Some(k1)) =
                    (resolve_join_key(on_lhs, t2), resolve_join_key(on_rhs, t1))
                {
                    (k1, k2)
                } else {
                    return QueryResult {
                        ok: false,
                        engine_core,
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("Invalid JOIN ON columns: '{}'", on_cond),
                    };
                };

                let join_resolver = JoinResolver {
                    t1_name: &t1.name,
                    t1_cols: &t1.columns,
                    t2_name: &t2.name,
                    t2_cols: &t2.columns,
                };
                let where_expr = match where_str {
                    Some(cond) => match parse_where_expr(cond, &join_resolver) {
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

                // Hash join on t2
                let timeout_ms = read_query_timeout_ms();
                let mut t2_map: HashMap<String, Vec<(u64, &Vec<String>)>> = HashMap::new();
                for (i, (&id2, row2)) in t2.rows.iter().enumerate() {
                    if (i & 63) == 0 && is_timed_out(start, timeout_ms) {
                        return QueryResult {
                            ok: false,
                            engine_core,
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: "Query timeout exceeded".into(),
                        };
                    }
                    let key2 = match k2_opt {
                        None => id2.to_string(),
                        Some(idx) => row2.get(idx).cloned().unwrap_or_default(),
                    };
                    t2_map.entry(key2).or_default().push((id2, row2));
                }

                let mut combined_rows: Vec<Vec<String>> = Vec::new();
                let t2_width = 1 + t2.columns.len();
                for (i, (&id1, row1)) in t1.rows.iter().enumerate() {
                    if (i & 63) == 0 && is_timed_out(start, timeout_ms) {
                        return QueryResult {
                            ok: false,
                            engine_core,
                            elapsed_us: start.elapsed().as_micros(),
                            columns: vec![],
                            rows: vec![],
                            message: "Query timeout exceeded".into(),
                        };
                    }
                    let key1 = match k1_opt {
                        None => id1.to_string(),
                        Some(idx) => row1.get(idx).cloned().unwrap_or_default(),
                    };
                    if let Some(matches) = t2_map.get(&key1) {
                        for (id2, row2) in matches {
                            let mut row = Vec::with_capacity(1 + t1.columns.len() + t2_width);
                            row.push(id1.to_string());
                            row.extend(row1.iter().cloned());
                            row.push(id2.to_string());
                            row.extend(row2.iter().cloned());
                            if matches_where_expr(where_expr.as_ref(), id1, &row) {
                                combined_rows.push(row);
                            }
                        }
                    } else if is_left {
                        let mut row = Vec::with_capacity(1 + t1.columns.len() + t2_width);
                        row.push(id1.to_string());
                        row.extend(row1.iter().cloned());
                        row.extend(std::iter::repeat_n(String::new(), t2_width));
                        if matches_where_expr(where_expr.as_ref(), id1, &row) {
                            combined_rows.push(row);
                        }
                    }
                }

                if let Some(ord) = order_str {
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
                    let ord_idx = match join_resolver.resolve_col_index(parts[0]) {
                        Ok(i) => i,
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
                    };
                    combined_rows.sort_by(|a, b| {
                        let va = a.get(ord_idx).map(|s| s.as_str()).unwrap_or("");
                        let vb = b.get(ord_idx).map(|s| s.as_str()).unwrap_or("");
                        let cmp = match (va.trim().parse::<f64>(), vb.trim().parse::<f64>()) {
                            (Ok(na), Ok(nb)) => {
                                na.partial_cmp(&nb).unwrap_or(std::cmp::Ordering::Equal)
                            }
                            _ => va.cmp(vb),
                        };
                        if desc {
                            cmp.reverse()
                        } else {
                            cmp
                        }
                    });
                }

                let (out_cols, proj_idxs): (Vec<String>, Option<Vec<usize>>) = if select_expr == "*"
                {
                    let mut cols = vec![format!("{}.id", t1.name)];
                    for c in &t1.columns {
                        cols.push(format!("{}.{}", t1.name, c));
                    }
                    cols.push(format!("{}.id", t2.name));
                    for c in &t2.columns {
                        cols.push(format!("{}.{}", t2.name, c));
                    }
                    (cols, None)
                } else {
                    let mut cols = Vec::new();
                    let mut idxs = Vec::new();
                    for p in select_expr.split(',') {
                        let pname = p.trim();
                        match join_resolver.resolve_col_index(pname) {
                            Ok(i) => {
                                cols.push(pname.to_string());
                                idxs.push(i);
                            }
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
                        }
                    }
                    (cols, Some(idxs))
                };

                let skip = offset_m.unwrap_or(0);
                let iter = combined_rows.into_iter().skip(skip);
                let project_join = |row: Vec<String>| match &proj_idxs {
                    None => row,
                    Some(idxs) => idxs
                        .iter()
                        .map(|&i| row.get(i).cloned().unwrap_or_default())
                        .collect(),
                };
                let rows: Vec<Vec<String>> = match limit_n {
                    Some(lim) => iter.take(lim).map(project_join).collect(),
                    None => iter.map(project_join).collect(),
                };
                let cnt = rows.len();
                return QueryResult {
                    ok: true,
                    engine_core,
                    elapsed_us: start.elapsed().as_micros(),
                    columns: out_cols,
                    rows,
                    message: format!("{} row(s) returned.", cnt),
                };
            }

            // Check for AS OF VERSION <n>
            let (table_name, as_of_version) = if let Some(as_of_pos) =
                find_keyword_outside_quotes(from_part, " AS OF VERSION ")
            {
                let tname = from_part[..as_of_pos].trim().to_string();
                let ver_str = from_part[as_of_pos + 15..].trim();
                let Ok(ver) = ver_str.parse::<u64>() else {
                    return QueryResult {
                        ok: false,
                        engine_core,
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("Invalid AS OF VERSION number: '{}'", ver_str),
                    };
                };
                (tname, Some(ver))
            } else {
                (from_part.to_string(), None)
            };

            if let Some(ver) = as_of_version {
                let mvcc = self.mvcc_state.read().unwrap_or_else(|e| e.into_inner());
                let Some((_, snap_tables)) = mvcc.snapshots.iter().find(|(v, _)| *v == ver) else {
                    return QueryResult {
                        ok: false,
                        engine_core,
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("Version {} not found", ver),
                    };
                };
                let Some(table) = snap_tables.get(&table_name) else {
                    return QueryResult {
                        ok: false,
                        engine_core,
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("Table '{}' not found at version {}", table_name, ver),
                    };
                };
                let params = SelectParams {
                    select_expr,
                    where_str,
                    group_str,
                    having_str,
                    order_str,
                    limit_n,
                    offset_m,
                };
                return self.execute_select_on_table(
                    table,
                    params,
                    false,
                    engine_core,
                    start,
                    Some(snap_tables),
                    false,
                );
            }

            let tables = self.tables.read().unwrap();
            if let Some(table) = tables.get(&table_name) {
                let params = SelectParams {
                    select_expr,
                    where_str,
                    group_str,
                    having_str,
                    order_str,
                    limit_n,
                    offset_m,
                };
                return self.execute_select_on_table(
                    table,
                    params,
                    true,
                    engine_core,
                    start,
                    Some(&tables),
                    false,
                );
            }

            let view_sql_opt = ACTIVE_CTES
                .with(|m| m.borrow().get(&table_name).cloned())
                .or_else(|| {
                    self.views
                        .read()
                        .unwrap_or_else(|e| e.into_inner())
                        .get(&table_name)
                        .cloned()
                });
            if let Some(view_sql) = view_sql_opt {
                drop(tables);
                let vres = self.execute_internal(&view_sql, false);
                if !vres.ok {
                    return vres;
                }
                let mut vrows = ChunkedRows::new();
                for (i, r) in vres.rows.into_iter().enumerate() {
                    vrows.insert((i + 1) as u64, r);
                }
                let vcols_len = vres.columns.len();
                let view_table = Table {
                    name: table_name,
                    columns: vres.columns,
                    constraints: vec![ColumnConstraint::default(); vcols_len],
                    foreign_keys: Vec::new(),
                    rows: vrows,
                    next_id: 1,
                    row_expirations: HashMap::new(),
                };
                let tables_guard = self.tables.read().unwrap_or_else(|e| e.into_inner());
                let params = SelectParams {
                    select_expr,
                    where_str,
                    group_str,
                    having_str,
                    order_str,
                    limit_n,
                    offset_m,
                };
                return self.execute_select_on_table(
                    &view_table,
                    params,
                    false,
                    engine_core,
                    start,
                    Some(&tables_guard),
                    true,
                );
            }

            return QueryResult {
                ok: false,
                engine_core,
                elapsed_us: start.elapsed().as_micros(),
                columns: vec![],
                rows: vec![],
                message: format!("Table '{}' not found", table_name),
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
            if let Err(e) = self.ensure_can_write(trimmed, write_wal) {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: e,
                };
            }
            let (rest, returning_expr) = match split_returning_clause(trimmed[12..].trim()) {
                Ok(v) => v,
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
            };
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
            let (to_remove, returning_plan): (Vec<(u64, Vec<String>)>, Option<ReturningPlan>) = {
                let Some(table) = tables.get(&table_name) else {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("Table '{}' not found", table_name),
                    };
                };
                let returning_plan = match returning_expr {
                    Some(ret) => match parse_returning_plan(ret, table) {
                        Ok(plan) => Some(plan),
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
                let resolver = SingleTableResolver { table };
                let sub_eval = |sub: &str| self.eval_subquery_values(sub, &tables);
                let where_expr = match where_str {
                    Some(cond) => {
                        match parse_where_expr_with_subquery(cond, &resolver, Some(&sub_eval)) {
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
                        }
                    }
                    None => None,
                };

                let rows = table
                    .rows
                    .iter()
                    .filter(|(id, vals)| matches_where_expr(where_expr.as_ref(), **id, vals))
                    .map(|(id, vals)| (*id, vals.clone()))
                    .collect();
                (rows, returning_plan)
            };
            // Check incoming FOREIGN KEY references before deleting parent rows
            if !to_remove.is_empty() {
                let parent_cols = tables
                    .get(&table_name)
                    .map(|t| t.columns.clone())
                    .unwrap_or_default();
                for (child_name, child_tbl) in tables.iter() {
                    if child_name == &table_name {
                        continue;
                    }
                    for fk in &child_tbl.foreign_keys {
                        if !fk.ref_table.eq_ignore_ascii_case(&table_name) {
                            continue;
                        }
                        let ref_col_idx = if fk.ref_col.eq_ignore_ascii_case("id") {
                            None
                        } else {
                            parent_cols
                                .iter()
                                .position(|c| c.eq_ignore_ascii_case(&fk.ref_col))
                        };
                        let Some(child_col_idx) = child_tbl
                            .columns
                            .iter()
                            .position(|c| c.eq_ignore_ascii_case(&fk.col_name))
                        else {
                            continue;
                        };
                        let deleting_vals: HashSet<String> = to_remove
                            .iter()
                            .map(|(id, vals)| match ref_col_idx {
                                None => id.to_string(),
                                Some(idx) => vals.get(idx).cloned().unwrap_or_default(),
                            })
                            .filter(|v| !v.is_empty())
                            .collect();
                        let referenced = child_tbl.rows.values().any(|crow| {
                            crow.get(child_col_idx)
                                .map(|v| !v.is_empty() && deleting_vals.contains(v))
                                .unwrap_or(false)
                        });
                        if referenced {
                            return QueryResult {
                                ok: false,
                                engine_core: "OLTP-Core",
                                elapsed_us: start.elapsed().as_micros(),
                                columns: vec![],
                                rows: vec![],
                                message: format!(
                                    "FOREIGN KEY constraint failed: rows in '{}' are referenced by '{}.{}'",
                                    table_name, child_name, fk.col_name
                                ),
                            };
                        }
                    }
                }
            }
            let removed = to_remove.len();
            if !to_remove.is_empty() {
                let table = Arc::make_mut(tables.get_mut(&table_name).unwrap());
                for (id, _) in &to_remove {
                    table.rows.remove(id);
                    table.row_expirations.remove(id);
                }
            }
            drop(tables);

            if !to_remove.is_empty() {
                {
                    let mut sec = self
                        .secondary_indexes
                        .write()
                        .unwrap_or_else(|e| e.into_inner());
                    for idx in sec.values_mut() {
                        if idx.table_name == table_name {
                            for (id, row) in &to_remove {
                                idx.remove_row(*id, row);
                            }
                        }
                    }
                }
                {
                    let mut vidx = self
                        .vector_indexes
                        .write()
                        .unwrap_or_else(|e| e.into_inner());
                    for idx in vidx.values_mut() {
                        if idx.table_name == table_name {
                            for (id, _) in &to_remove {
                                idx.remove(*id);
                            }
                        }
                    }
                }
                {
                    let mut fidx = self.fts_indexes.write().unwrap_or_else(|e| e.into_inner());
                    for idx in fidx.values_mut() {
                        if idx.table_name == table_name {
                            for (id, row) in &to_remove {
                                let text = row.get(idx.col_idx).map(|s| s.as_str()).unwrap_or("");
                                idx.remove_doc(*id, text);
                            }
                        }
                    }
                }
            }

            if let Err(e) = self.commit_write(trimmed, write_wal) {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("WAL commit error: {}", e),
                };
            }
            if removed > 0 {
                if let Err(e) = self.fire_triggers(&table_name, TriggerEvent::Delete, write_wal) {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: e,
                    };
                }
            }
            let (columns, rows) = match &returning_plan {
                Some(plan) => plan.evaluate(&to_remove),
                None => (vec![], vec![]),
            };
            return QueryResult {
                ok: true,
                engine_core: "OLTP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns,
                rows,
                message: format!("Deleted {} row(s) from '{}'.", removed, table_name),
            };
        }

        if upper.starts_with("DROP TABLE ") {
            self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            if let Err(e) = self.ensure_can_write(trimmed, write_wal) {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: e,
                };
            }
            let rest_raw = trimmed[11..].trim();
            let (if_exists, table_name_str) =
                if let Some(after) = strip_prefix_words_ci(rest_raw, &["IF", "EXISTS"]) {
                    (true, after)
                } else {
                    (false, rest_raw)
                };
            let table_name = table_name_str.trim().to_string();
            let mut tables = self.tables.write().unwrap();
            if !tables.contains_key(&table_name) {
                if if_exists {
                    return QueryResult {
                        ok: true,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("Table '{}' does not exist (skipped).", table_name),
                    };
                }
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("Table '{}' not found", table_name),
                };
            }
            for (other_name, other_tbl) in tables.iter() {
                if other_name != &table_name
                    && other_tbl
                        .foreign_keys
                        .iter()
                        .any(|fk| fk.ref_table.eq_ignore_ascii_case(&table_name))
                {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!(
                            "FOREIGN KEY constraint failed: table '{}' is referenced by '{}'",
                            table_name, other_name
                        ),
                    };
                }
            }
            tables.remove(&table_name);
            drop(tables);
            self.secondary_indexes
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .retain(|_, idx| idx.table_name != table_name);
            self.vector_indexes
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .retain(|_, idx| idx.table_name != table_name);
            self.fts_indexes
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .retain(|_, idx| idx.table_name != table_name);

            if let Err(e) = self.commit_write(trimmed, write_wal) {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("WAL commit error: {}", e),
                };
            }
            self.triggers
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .retain(|_, t| !t.table_name.eq_ignore_ascii_case(&table_name));
            return QueryResult {
                ok: true,
                engine_core: "OLTP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec![],
                rows: vec![],
                message: format!("Table '{}' dropped.", table_name),
            };
        }

        if upper.starts_with("TRUNCATE TABLE ") {
            self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            if let Err(e) = self.ensure_can_write(trimmed, write_wal) {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: e,
                };
            }
            let table_name = trimmed[15..].trim().to_string();
            if table_name.is_empty() {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: "Syntax error: expected table name in TRUNCATE TABLE".into(),
                };
            }
            let mut tables = self.tables.write().unwrap();
            let Some(parent_tbl) = tables.get(&table_name) else {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("Table '{}' not found", table_name),
                };
            };
            let removed = parent_tbl.rows.len();
            if removed > 0 {
                let parent_cols = parent_tbl.columns.clone();
                let parent_rows: Vec<(u64, Vec<String>)> = parent_tbl
                    .rows
                    .iter()
                    .map(|(id, vals)| (*id, vals.clone()))
                    .collect();
                for (child_name, child_tbl) in tables.iter() {
                    if child_name == &table_name {
                        continue;
                    }
                    for fk in &child_tbl.foreign_keys {
                        if !fk.ref_table.eq_ignore_ascii_case(&table_name) {
                            continue;
                        }
                        let ref_col_idx = if fk.ref_col.eq_ignore_ascii_case("id") {
                            None
                        } else {
                            parent_cols
                                .iter()
                                .position(|c| c.eq_ignore_ascii_case(&fk.ref_col))
                        };
                        let Some(child_col_idx) = child_tbl
                            .columns
                            .iter()
                            .position(|c| c.eq_ignore_ascii_case(&fk.col_name))
                        else {
                            continue;
                        };
                        let deleting_vals: HashSet<String> = parent_rows
                            .iter()
                            .map(|(id, vals)| match ref_col_idx {
                                None => id.to_string(),
                                Some(idx) => vals.get(idx).cloned().unwrap_or_default(),
                            })
                            .filter(|v| !v.is_empty())
                            .collect();
                        let referenced = child_tbl.rows.values().any(|crow| {
                            crow.get(child_col_idx)
                                .map(|v| !v.is_empty() && deleting_vals.contains(v))
                                .unwrap_or(false)
                        });
                        if referenced {
                            return QueryResult {
                                ok: false,
                                engine_core: "OLTP-Core",
                                elapsed_us: start.elapsed().as_micros(),
                                columns: vec![],
                                rows: vec![],
                                message: format!(
                                    "FOREIGN KEY constraint failed: rows in '{}' are referenced by '{}.{}'",
                                    table_name, child_name, fk.col_name
                                ),
                            };
                        }
                    }
                }
            }
            let table = Arc::make_mut(tables.get_mut(&table_name).unwrap());
            table.rows = ChunkedRows::new();
            table.next_id = 1;
            drop(tables);

            {
                let mut sec = self
                    .secondary_indexes
                    .write()
                    .unwrap_or_else(|e| e.into_inner());
                for idx in sec.values_mut() {
                    if idx.table_name == table_name {
                        idx.clear();
                    }
                }
            }
            {
                let mut vidx = self
                    .vector_indexes
                    .write()
                    .unwrap_or_else(|e| e.into_inner());
                for idx in vidx.values_mut() {
                    if idx.table_name == table_name {
                        idx.clear();
                    }
                }
            }
            {
                let mut fidx = self.fts_indexes.write().unwrap_or_else(|e| e.into_inner());
                for idx in fidx.values_mut() {
                    if idx.table_name == table_name {
                        idx.clear();
                    }
                }
            }

            if let Err(e) = self.commit_write(trimmed, write_wal) {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("WAL commit error: {}", e),
                };
            }
            return QueryResult {
                ok: true,
                engine_core: "OLTP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns: vec![],
                rows: vec![],
                message: format!("Truncated '{}' ({} row(s) removed).", table_name, removed),
            };
        }

        if upper.starts_with("UPDATE ") {
            self.oltp_queries.fetch_add(1, Ordering::Relaxed);
            if let Err(e) = self.ensure_can_write(trimmed, write_wal) {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: e,
                };
            }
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
            let (after_set, returning_expr) =
                match split_returning_clause(rest[set_idx + 5..].trim()) {
                    Ok(v) => v,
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
                };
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
            let raw_rhs = kv.next().unwrap_or("").trim();
            let new_val = unquote_sql_val(raw_rhs);

            let mut tables = self.tables.write().unwrap();
            let (col_idx, updated_rows, returning_plan) = {
                let Some(table) = tables.get(&table_name) else {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: format!("Table '{}' not found", table_name),
                    };
                };
                let returning_plan = match returning_expr {
                    Some(ret) => match parse_returning_plan(ret, table) {
                        Ok(plan) => Some(plan),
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
                let resolver = SingleTableResolver { table };
                let is_quoted_lit = (raw_rhs.starts_with('\'')
                    && raw_rhs.ends_with('\'')
                    && raw_rhs.len() >= 2)
                    || (raw_rhs.starts_with('"') && raw_rhs.ends_with('"') && raw_rhs.len() >= 2);
                let rhs_expr = if !is_quoted_lit
                    && (find_top_level_arith_op(raw_rhs).is_some()
                        || (raw_rhs.contains('(') && raw_rhs.ends_with(')'))
                        || (raw_rhs.starts_with('-') && raw_rhs.parse::<f64>().is_err()))
                {
                    match parse_scalar_expr(raw_rhs, table, &resolver) {
                        Ok((e, _)) => Some(e),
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
                    }
                } else {
                    None
                };
                let sub_eval = |sub: &str| self.eval_subquery_values(sub, &tables);
                let where_expr = match where_str {
                    Some(cond) => {
                        match parse_where_expr_with_subquery(cond, &resolver, Some(&sub_eval)) {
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
                        }
                    }
                    None => None,
                };

                let mut candidates: Vec<(u64, Vec<String>, Vec<String>)> = Vec::new();
                for (&id, row) in &table.rows {
                    if matches_where_expr(where_expr.as_ref(), id, row) && col_idx < row.len() {
                        let old_row = row.clone();
                        let mut new_row = row.clone();
                        new_row[col_idx] = match &rhs_expr {
                            Some(expr) => eval_scalar_expr(expr, id, row),
                            None => new_val.clone(),
                        };
                        if let Err(msg) =
                            validate_row_constraints(&tables, &table_name, &new_row, Some(id))
                        {
                            return QueryResult {
                                ok: false,
                                engine_core: "OLTP-Core",
                                elapsed_us: start.elapsed().as_micros(),
                                columns: vec![],
                                rows: vec![],
                                message: msg,
                            };
                        }
                        candidates.push((id, old_row, new_row));
                    }
                }
                (col_idx, candidates, returning_plan)
            };
            let updated = updated_rows.len();
            if !updated_rows.is_empty() {
                let table = Arc::make_mut(tables.get_mut(&table_name).unwrap());
                for (id, _, new_row) in &updated_rows {
                    table.rows.insert(*id, new_row.clone());
                }
            }
            drop(tables);

            if !updated_rows.is_empty() {
                {
                    let mut sec = self
                        .secondary_indexes
                        .write()
                        .unwrap_or_else(|e| e.into_inner());
                    for idx in sec.values_mut() {
                        if idx.table_name == table_name && idx.col_idx == Some(col_idx) {
                            for (id, old_row, new_row) in &updated_rows {
                                idx.remove_row(*id, old_row);
                                idx.insert_row(*id, new_row);
                            }
                        }
                    }
                }
                {
                    let mut vidx = self
                        .vector_indexes
                        .write()
                        .unwrap_or_else(|e| e.into_inner());
                    for idx in vidx.values_mut() {
                        if idx.table_name == table_name && idx.col_idx == col_idx {
                            for (id, _, new_row) in &updated_rows {
                                idx.remove(*id);
                                if let Some(cell) = new_row.get(col_idx) {
                                    if let Some(v) = parse_vec(cell) {
                                        idx.insert(*id, v);
                                    }
                                }
                            }
                        }
                    }
                }
                {
                    let mut fidx = self.fts_indexes.write().unwrap_or_else(|e| e.into_inner());
                    for idx in fidx.values_mut() {
                        if idx.table_name == table_name && idx.col_idx == col_idx {
                            for (id, old_row, new_row) in &updated_rows {
                                let old_text =
                                    old_row.get(col_idx).map(|s| s.as_str()).unwrap_or("");
                                let new_text =
                                    new_row.get(col_idx).map(|s| s.as_str()).unwrap_or("");
                                idx.remove_doc(*id, old_text);
                                idx.insert_doc(*id, new_text);
                            }
                        }
                    }
                }
            }

            if let Err(e) = self.commit_write(trimmed, write_wal) {
                return QueryResult {
                    ok: false,
                    engine_core: "OLTP-Core",
                    elapsed_us: start.elapsed().as_micros(),
                    columns: vec![],
                    rows: vec![],
                    message: format!("WAL commit error: {}", e),
                };
            }
            if updated > 0 {
                if let Err(e) = self.fire_triggers(&table_name, TriggerEvent::Update, write_wal) {
                    return QueryResult {
                        ok: false,
                        engine_core: "OLTP-Core",
                        elapsed_us: start.elapsed().as_micros(),
                        columns: vec![],
                        rows: vec![],
                        message: e,
                    };
                }
            }
            let (columns, rows) = match &returning_plan {
                Some(plan) => {
                    let affected: Vec<(u64, Vec<String>)> = updated_rows
                        .into_iter()
                        .map(|(id, _, new_row)| (id, new_row))
                        .collect();
                    plan.evaluate(&affected)
                }
                None => (vec![], vec![]),
            };
            return QueryResult {
                ok: true,
                engine_core: "OLTP-Core",
                elapsed_us: start.elapsed().as_micros(),
                columns,
                rows,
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
