use std::cmp::Ordering;
use std::collections::HashMap;

/// Default Reciprocal Rank Fusion (RRF) smoothing constant `k`.
pub const RRF_K: f64 = 60.0;

/// Parsed arguments for `HYBRID_SEARCH(table, 'text_query', '[vec]', top_k)`.
#[derive(Debug, Clone, PartialEq)]
pub struct HybridSearchArgs {
    pub table_name: String,
    pub text_query: String,
    pub query_vec: Vec<f64>,
    pub top_k: usize,
}

/// Fused candidate produced by Reciprocal Rank Fusion (RRF).
#[derive(Debug, Clone, PartialEq)]
pub struct HybridCandidate {
    pub id: u64,
    pub rrf_score: f64,
    pub bm25_rank: Option<usize>,
    pub vector_rank: Option<usize>,
    pub bm25_score: Option<f64>,
    pub vector_sim: Option<f64>,
}

/// Extracts the inner argument slice from either `HYBRID_SEARCH(...)` or
/// `SELECT HYBRID_SEARCH(...)` (case-insensitive, arbitrary whitespace after `SELECT`).
pub fn extract_hybrid_search_inner(trimmed: &str) -> Option<&str> {
    let trimmed = trimmed.trim().trim_end_matches(';').trim();
    if !trimmed.ends_with(')') {
        return None;
    }

    let upper = trimmed.to_ascii_uppercase();
    if upper.starts_with("HYBRID_SEARCH(") {
        return Some(&trimmed["HYBRID_SEARCH(".len()..trimmed.len() - 1]);
    }

    if upper.starts_with("SELECT") {
        let rest = &trimmed["SELECT".len()..];
        if rest.chars().next().is_some_and(|c| c.is_whitespace()) {
            let after_select = rest.trim_start();
            let after_upper = after_select.to_ascii_uppercase();
            if after_upper.starts_with("HYBRID_SEARCH(") {
                return Some(&after_select["HYBRID_SEARCH(".len()..after_select.len() - 1]);
            }
        }
    }

    None
}

/// Splits a comma-separated argument list at top level, respecting quotes and brackets.
fn split_top_level_args(raw: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut in_sq = false;
    let mut in_dq = false;
    let mut depth_paren = 0i32;
    let mut depth_br = 0i32;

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
                depth_paren -= 1;
                cur.push(ch);
            }
            '[' if !in_sq && !in_dq => {
                depth_br += 1;
                cur.push(ch);
            }
            ']' if !in_sq && !in_dq => {
                depth_br -= 1;
                cur.push(ch);
            }
            ',' if !in_sq && !in_dq && depth_paren == 0 && depth_br == 0 => {
                out.push(cur.trim().to_string());
                cur.clear();
            }
            _ => cur.push(ch),
        }
    }
    if !cur.trim().is_empty() {
        out.push(cur.trim().to_string());
    }
    out
}

fn unquote(raw: &str) -> String {
    let s = raw.trim();
    if s.len() >= 2
        && ((s.starts_with('\'') && s.ends_with('\'')) || (s.starts_with('"') && s.ends_with('"')))
    {
        s[1..s.len() - 1].to_string()
    } else {
        s.to_string()
    }
}

fn parse_vector_literal(s: &str) -> Option<Vec<f64>> {
    let inner = s
        .trim()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .trim();
    if inner.is_empty() {
        return None;
    }
    let mut out = Vec::new();
    for part in inner.split(',') {
        let val = part.trim().parse::<f64>().ok()?;
        if !val.is_finite() {
            return None;
        }
        out.push(val);
    }
    if out.is_empty() {
        None
    } else {
        Some(out)
    }
}

/// Parses `table, 'text_query', '[vec]'[, top_k]`.
pub fn parse_hybrid_search_args(inner: &str) -> Result<HybridSearchArgs, String> {
    let items = split_top_level_args(inner);
    if items.len() < 3 || items.len() > 4 {
        return Err("Usage: HYBRID_SEARCH(table, 'text_query', '[0.1, 0.2, ...]', 5)".to_string());
    }

    let table_name = unquote(&items[0]);
    if table_name.is_empty() {
        return Err("Table name cannot be empty.".to_string());
    }

    let text_query = unquote(&items[1]);
    let vec_str = unquote(&items[2]);
    let query_vec =
        parse_vector_literal(&vec_str).ok_or_else(|| "Invalid query vector.".to_string())?;

    let top_k = match items.get(3) {
        Some(raw_k) => raw_k
            .trim()
            .parse::<usize>()
            .map_err(|_| format!("Invalid top_k '{}'.", raw_k.trim()))?,
        None => 5,
    };

    Ok(HybridSearchArgs {
        table_name,
        text_query,
        query_vec,
        top_k,
    })
}

/// Combines ranked BM25 full-text results and vector similarity results using
/// Reciprocal Rank Fusion (RRF): `score(d) = sum(1 / (k + rank_i(d)))`,
/// where `rank_i(d)` is 1-based.
///
/// Both input slices are expected to be sorted descending by their respective scores.
pub fn rrf_fuse(
    bm25_results: &[(f64, u64)],
    vector_results: &[(f64, u64)],
    top_k: usize,
    k: f64,
) -> Vec<HybridCandidate> {
    if top_k == 0 {
        return Vec::new();
    }

    let mut map: HashMap<u64, HybridCandidate> = HashMap::new();

    for (idx, &(score, id)) in bm25_results.iter().enumerate() {
        let rank = idx + 1;
        let contrib = 1.0 / (k + rank as f64);
        let entry = map.entry(id).or_insert(HybridCandidate {
            id,
            rrf_score: 0.0,
            bm25_rank: None,
            vector_rank: None,
            bm25_score: None,
            vector_sim: None,
        });
        if entry.bm25_rank.is_none() {
            entry.rrf_score += contrib;
            entry.bm25_rank = Some(rank);
            entry.bm25_score = Some(score);
        }
    }

    for (idx, &(sim, id)) in vector_results.iter().enumerate() {
        let rank = idx + 1;
        let contrib = 1.0 / (k + rank as f64);
        let entry = map.entry(id).or_insert(HybridCandidate {
            id,
            rrf_score: 0.0,
            bm25_rank: None,
            vector_rank: None,
            bm25_score: None,
            vector_sim: None,
        });
        if entry.vector_rank.is_none() {
            entry.rrf_score += contrib;
            entry.vector_rank = Some(rank);
            entry.vector_sim = Some(sim);
        }
    }

    let mut fused: Vec<HybridCandidate> = map.into_values().collect();
    fused.sort_by(|a, b| {
        b.rrf_score
            .partial_cmp(&a.rrf_score)
            .unwrap_or(Ordering::Equal)
            .then_with(|| a.id.cmp(&b.id))
    });
    fused.truncate(top_k);
    fused
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_extract_hybrid_search_inner() {
        assert_eq!(
            extract_hybrid_search_inner("HYBRID_SEARCH(docs, 'rust', '[1, 0]', 3)"),
            Some("docs, 'rust', '[1, 0]', 3")
        );
        assert_eq!(
            extract_hybrid_search_inner("SELECT   hybrid_search(docs, 'rust', '[1, 0]', 3);"),
            Some("docs, 'rust', '[1, 0]', 3")
        );
        assert_eq!(extract_hybrid_search_inner("SELECT * FROM docs"), None);
    }

    #[test]
    fn test_parse_hybrid_search_args() {
        let args = parse_hybrid_search_args("docs, 'rust database', '[0.1, 0.9]', 4").unwrap();
        assert_eq!(args.table_name, "docs");
        assert_eq!(args.text_query, "rust database");
        assert_eq!(args.query_vec, vec![0.1, 0.9]);
        assert_eq!(args.top_k, 4);

        let default_k = parse_hybrid_search_args("docs, 'rust', '[1.0, 0.0]'").unwrap();
        assert_eq!(default_k.top_k, 5);

        assert!(parse_hybrid_search_args("docs, 'rust'").is_err());
        assert!(parse_hybrid_search_args("docs, 'rust', 'not_a_vec', 3").is_err());
    }

    #[test]
    fn test_rrf_fuse_combines_and_ranks() {
        // Doc 2 appears in both lists (rank 2 in BM25, rank 1 in vector) -> highest RRF
        // Doc 1 appears only in BM25 (rank 1)
        // Doc 3 appears only in vector (rank 2)
        let bm25 = vec![(5.0, 1), (3.0, 2)];
        let vec_res = vec![(0.99, 2), (0.80, 3)];
        let fused = rrf_fuse(&bm25, &vec_res, 3, RRF_K);

        assert_eq!(fused.len(), 3);
        assert_eq!(fused[0].id, 2);
        let expected_doc2 = 1.0 / 62.0 + 1.0 / 61.0;
        assert!((fused[0].rrf_score - expected_doc2).abs() < 1e-12);
        assert_eq!(fused[1].id, 1);
        assert_eq!(fused[2].id, 3);
    }
}
