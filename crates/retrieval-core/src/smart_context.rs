//! Query-aware parsing, sub-token lexical scoring, precision pruning, and
//! query-centered snippet windowing for `code_context` (gated by `profile.smart_context`).

use std::collections::{HashMap, HashSet};

const STOPLIST: &[&str] = &[
    "a",
    "an",
    "and",
    "are",
    "as",
    "at",
    "be",
    "both",
    "between",
    "but",
    "by",
    "can",
    "could",
    "did",
    "do",
    "does",
    "during",
    "each",
    "either",
    "every",
    "for",
    "from",
    "had",
    "has",
    "have",
    "how",
    "if",
    "in",
    "into",
    "is",
    "it",
    "its",
    "may",
    "might",
    "must",
    "neither",
    "no",
    "not",
    "of",
    "on",
    "or",
    "other",
    "our",
    "out",
    "over",
    "same",
    "shall",
    "should",
    "so",
    "some",
    "such",
    "than",
    "that",
    "the",
    "their",
    "them",
    "then",
    "there",
    "these",
    "they",
    "this",
    "those",
    "through",
    "to",
    "two",
    "under",
    "until",
    "up",
    "use",
    "used",
    "using",
    "versus",
    "vs",
    "was",
    "we",
    "were",
    "what",
    "when",
    "where",
    "whether",
    "which",
    "while",
    "who",
    "whom",
    "why",
    "will",
    "with",
    "within",
    "without",
    "would",
    // Code-question meta-words
    "all",
    "answer",
    "around",
    "authoritative",
    "behavior",
    "bounded",
    "budget",
    "call",
    "called",
    "caller",
    "callers",
    "callee",
    "callees",
    "calls",
    "candidate",
    "candidates",
    "certain",
    "chain",
    "change",
    "changes",
    "check",
    "checks",
    "class",
    "classes",
    "code",
    "codebase",
    "complete",
    "concrete",
    "constant",
    "constructor",
    "constructors",
    "contain",
    "contains",
    "context",
    "count",
    "cover",
    "covered",
    "coverage",
    "covers",
    "create",
    "created",
    "define",
    "defined",
    "defines",
    "definition",
    "definitions",
    "depend",
    "dependencies",
    "dependency",
    "dependent",
    "different",
    "direct",
    "directly",
    "directory",
    "disambiguate",
    "duplicate",
    "eligible",
    "end",
    "entries",
    "entry",
    "establish",
    "established",
    "establishes",
    "exact",
    "explain",
    "file",
    "files",
    "find",
    "folder",
    "function",
    "functions",
    "helper",
    "helpers",
    "identify",
    "implement",
    "implementation",
    "implementations",
    "implemented",
    "implementing",
    "implements",
    "import",
    "imported",
    "imports",
    "include",
    "includes",
    "including",
    "instance",
    "instantiate",
    "instantiated",
    "instantiates",
    "interface",
    "interfaces",
    "invoke",
    "invokes",
    "item",
    "kind",
    "line",
    "lines",
    "list",
    "locate",
    "lookup",
    "many",
    "match",
    "matches",
    "matching",
    "method",
    "methods",
    "module",
    "modules",
    "name",
    "named",
    "names",
    "normal",
    "only",
    "optional",
    "overload",
    "overloads",
    "path",
    "paths",
    "point",
    "project",
    "properties",
    "property",
    "pytest",
    "qualified",
    "question",
    "rather",
    "reconcile",
    "refer",
    "refers",
    "relate",
    "related",
    "relationship",
    "relationships",
    "relevant",
    "remain",
    "remains",
    "repository",
    "required",
    "resolve",
    "resolved",
    "resolves",
    "result",
    "results",
    "return",
    "returned",
    "returns",
    "runtime",
    "script",
    "select",
    "selected",
    "selects",
    "shape",
    "shapes",
    "show",
    "signature",
    "start",
    "starts",
    "state",
    "static",
    "statically",
    "symbol",
    "symbols",
    "target",
    "targets",
    "term",
    "terms",
    "test",
    "tested",
    "testing",
    "tests",
    "total",
    "trace",
    "truncated",
    "type",
    "types",
    "unqualified",
    "verify",
    "verifies",
    "visible",
    "wrap",
    "wrapped",
    "wrapper",
    "wrappers",
    "wraps",
];

#[derive(Debug, Clone, Default)]
pub(crate) struct SmartQuery {
    pub files: Vec<String>,
    pub dirs: Vec<String>,
    pub identifiers: Vec<String>,
    pub content_terms: Vec<String>,
}

pub(crate) fn is_stopword(word: &str) -> bool {
    let low = word.to_ascii_lowercase();
    STOPLIST.contains(&low.as_str())
}

/// Splits CamelCase, snake_case, and punctuated text into lowercase sub-tokens (len >= 2).
pub(crate) fn split_sub_tokens(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let bytes = text.as_bytes();
    for (i, &b) in bytes.iter().enumerate() {
        let ch = b as char;
        if !ch.is_ascii_alphanumeric() {
            if cur.len() >= 2 {
                out.push(cur.to_ascii_lowercase());
            }
            cur.clear();
            continue;
        }
        let prev = i.checked_sub(1).map(|j| bytes[j] as char);
        let next = bytes.get(i + 1).map(|&c| c as char);
        let boundary = if let Some(p) = prev {
            (ch.is_ascii_uppercase() && (p.is_ascii_lowercase() || p.is_ascii_digit()))
                || (ch.is_ascii_uppercase()
                    && p.is_ascii_uppercase()
                    && next.is_some_and(|n| n.is_ascii_lowercase()))
        } else {
            false
        };
        if boundary && cur.len() >= 2 {
            out.push(cur.to_ascii_lowercase());
            cur.clear();
        }
        cur.push(ch);
    }
    if cur.len() >= 2 {
        out.push(cur.to_ascii_lowercase());
    }
    out
}

fn has_source_extension(token: &str) -> bool {
    let low = token.to_ascii_lowercase();
    [
        ".cs", ".py", ".rs", ".ts", ".tsx", ".js", ".jsx", ".go", ".rb", ".java",
    ]
    .iter()
    .any(|ext| low.ends_with(ext))
}

pub(crate) fn parse_smart_query(question: &str) -> SmartQuery {
    let mut files = Vec::new();
    let mut dirs = Vec::new();
    let mut identifiers = Vec::new();
    let mut seen_ident = HashSet::new();

    // 1. Extract quoted identifiers ('Foo', `Bar`)
    for quote in ['\'', '`', '"'] {
        let mut rest = question;
        while let Some(start) = rest.find(quote) {
            let after = &rest[start + 1..];
            if let Some(end) = after.find(quote) {
                let inner = after[..end].trim_matches(['.', ':']);
                if !inner.is_empty()
                    && inner.len() <= 80
                    && !inner.contains(' ')
                    && !has_source_extension(inner)
                    && seen_ident.insert(inner.to_ascii_lowercase())
                {
                    identifiers.push(inner.to_owned());
                }
                rest = &after[end + 1..];
            } else {
                break;
            }
        }
    }

    // 2. Scan whitespace/punctuation-delimited tokens for files, directories, and identifiers
    let raw_words: Vec<&str> = question.split_whitespace().collect();
    for (idx, raw) in raw_words.iter().enumerate() {
        let trimmed = raw.trim_matches(|c: char| {
            !(c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | ':' | '/' | '\\' | '-'))
        });
        if trimmed.is_empty() {
            continue;
        }
        if has_source_extension(trimmed) {
            let normalized = trimmed
                .replace('\\', "/")
                .trim_start_matches("./")
                .to_owned();
            if !files.contains(&normalized) {
                files.push(normalized);
            }
            continue;
        }
        // Directory hint: `<Dir> directory|folder|namespace`
        if let Some(next) = raw_words.get(idx + 1) {
            let next_clean = next
                .trim_matches(|c: char| !c.is_ascii_alphanumeric())
                .to_ascii_lowercase();
            if matches!(next_clean.as_str(), "directory" | "folder" | "namespace")
                && trimmed.len() >= 3
                && trimmed
                    .chars()
                    .next()
                    .is_some_and(|c| c.is_ascii_uppercase())
                && !dirs
                    .iter()
                    .any(|d: &String| d.eq_ignore_ascii_case(trimmed))
            {
                dirs.push(trimmed.to_owned());
            }
        }
        // Sub-tokens split by non-(alnum|_|:|.)
        for tok in
            trimmed.split(|c: char| !(c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | ':')))
        {
            let tok = tok.trim_matches(['.', ':']);
            if tok.len() < 3 || has_source_extension(tok) {
                continue;
            }
            let is_qual = tok.contains('.') || tok.contains("::");
            let is_snake = tok.contains('_');
            let is_all_caps = tok.len() >= 3
                && tok
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b == b'_' || b.is_ascii_digit())
                && tok.bytes().any(|b| b.is_ascii_alphabetic());
            let has_internal_cap = tok.bytes().skip(1).any(|b| b.is_ascii_uppercase())
                && tok.bytes().any(|b| b.is_ascii_lowercase());
            let is_cap_non_first = idx > 0
                && tok.chars().next().is_some_and(|c| c.is_ascii_uppercase())
                && !is_stopword(tok)
                && tok.len() >= 4;
            if is_qual || is_snake || is_all_caps || has_internal_cap || is_cap_non_first {
                let canonical = tok.replace("::", ".");
                if (is_qual || is_snake || !is_stopword(&canonical))
                    && seen_ident.insert(canonical.to_ascii_lowercase())
                {
                    identifiers.push(canonical);
                }
            }
        }
    }

    // 3. Content sub-tokens
    let mut seen_term = HashSet::new();
    let mut content_terms = Vec::new();
    for tok in split_sub_tokens(question) {
        if !is_stopword(&tok) && seen_term.insert(tok.clone()) {
            content_terms.push(tok);
        }
    }

    SmartQuery {
        files,
        dirs,
        identifiers,
        content_terms,
    }
}

/// Scores how well a candidate symbol matches the parsed query using general lexical,
/// identifier, file/directory, and production-over-test signals.
#[allow(clippy::too_many_arguments)]
pub(crate) fn score_candidate(
    name: &str,
    qualified_name: &str,
    kind_low: &str,
    path: &str,
    signature: Option<&str>,
    is_test: bool,
    query: &SmartQuery,
    prefer_production: bool,
    body_hit_count: usize,
) -> f64 {
    let mut score = 0.0_f64;
    let qn_low = qualified_name.to_ascii_lowercase();
    let nm_low = name.to_ascii_lowercase();
    let path_low = path.to_ascii_lowercase();

    for ident in &query.identifiers {
        let ilow = ident.to_ascii_lowercase();
        let dot_ilow = format!(".{ilow}");
        if qn_low == ilow || qn_low.ends_with(&dot_ilow) {
            score += 120.0;
        } else if nm_low == ilow {
            score += 80.0;
        } else if ident.len() >= 4 && name.starts_with(ident.as_str()) {
            let type_bonus = if matches!(
                kind_low,
                "class" | "interface" | "struct" | "enum" | "trait" | "constant"
            ) {
                40.0
            } else {
                0.0
            };
            score += 55.0 + type_bonus;
        } else if nm_low.starts_with(&ilow) && ilow.len() >= 4 {
            score += 40.0;
        } else if ilow.len() >= 5 && nm_low.contains(&ilow) {
            score += 20.0;
        }
    }

    for fp in &query.files {
        let fp_low = fp.to_ascii_lowercase();
        if path_low.ends_with(&fp_low) {
            score += 30.0;
        }
    }
    for dir in &query.dirs {
        let needle = format!("/{}/", dir.to_ascii_lowercase());
        if format!("/{path_low}").contains(&needle) {
            score += 15.0;
        }
    }

    if !query.content_terms.is_empty() {
        let name_toks: HashSet<String> = split_sub_tokens(name).into_iter().collect();
        let mut all_toks: HashSet<String> = split_sub_tokens(qualified_name).into_iter().collect();
        all_toks.extend(split_sub_tokens(path));
        let sig_low = signature.map(|s| s.to_ascii_lowercase());
        let mut name_hits = 0usize;
        let mut sub_hits = 0usize;
        let mut sig_hits = 0usize;
        for term in &query.content_terms {
            if name_toks.contains(term) {
                name_hits += 1;
            }
            if all_toks.contains(term) {
                sub_hits += 1;
            }
            if sig_low.as_ref().is_some_and(|s| s.contains(term.as_str())) {
                sig_hits += 1;
            }
        }
        score += (name_hits as f64) * 8.0 + (sub_hits as f64) * 4.0 + (sig_hits as f64) * 3.0;
    }

    if body_hit_count > 0 {
        score += 15.0 + (body_hit_count as f64) * 10.0;
    }

    if matches!(
        kind_low,
        "class" | "interface" | "struct" | "enum" | "trait" | "constant"
    ) {
        score += 25.0;
    }

    if prefer_production && is_test {
        score *= 0.55;
    }

    score
}

/// Picks the best start line inside `[start_line, end_line]` for a large symbol when its
/// declared span exceeds `max_lines`, centering around the highest keyword-density line.
pub(crate) fn best_snippet_window(
    lines: &[&str],
    start_line: u32,
    end_line: u32,
    max_lines: u32,
    content_terms: &[String],
) -> (u32, u32) {
    let total = end_line.saturating_sub(start_line).saturating_add(1);
    if total <= max_lines || content_terms.is_empty() || lines.is_empty() {
        return (
            start_line,
            end_line.min(start_line.saturating_add(max_lines.saturating_sub(1))),
        );
    }
    let last_line = end_line.min(u32::try_from(lines.len()).unwrap_or(u32::MAX));
    let terms: Vec<&str> = content_terms
        .iter()
        .take(64)
        .map(String::as_str)
        .filter(|t| t.len() >= 3)
        .collect();
    if terms.is_empty() || start_line > last_line {
        return (
            start_line,
            last_line.min(start_line.saturating_add(max_lines.saturating_sub(1))),
        );
    }
    let window_span =
        max_lines.min(last_line.saturating_sub(start_line).saturating_add(1)) as usize;
    let slice_start = (start_line - 1) as usize;
    let slice_end = last_line as usize;
    let mut masks = Vec::with_capacity(slice_end.saturating_sub(slice_start));
    for line in &lines[slice_start..slice_end] {
        let text = line.to_ascii_lowercase();
        let mut mask = 0u64;
        for (ti, term) in terms.iter().enumerate() {
            if text.contains(term) {
                mask |= 1u64 << ti;
            }
        }
        masks.push(mask);
    }
    if masks.len() < window_span || window_span == 0 {
        return (
            start_line,
            last_line.min(start_line.saturating_add(max_lines.saturating_sub(1))),
        );
    }
    let mut term_counts = [0u32; 64];
    let mut distinct = 0usize;
    let mut total_hits = 0usize;
    let add_mask = |mut m: u64, counts: &mut [u32; 64], dist: &mut usize, hits: &mut usize| {
        while m != 0 {
            let tz = m.trailing_zeros() as usize;
            if counts[tz] == 0 {
                *dist += 1;
            }
            counts[tz] += 1;
            *hits += 1;
            m &= m - 1;
        }
    };
    let remove_mask = |mut m: u64, counts: &mut [u32; 64], dist: &mut usize, hits: &mut usize| {
        while m != 0 {
            let tz = m.trailing_zeros() as usize;
            counts[tz] -= 1;
            if counts[tz] == 0 {
                *dist -= 1;
            }
            *hits -= 1;
            m &= m - 1;
        }
    };
    for &m in &masks[..window_span] {
        add_mask(m, &mut term_counts, &mut distinct, &mut total_hits);
    }
    let mut best_offset = 0usize;
    let mut best_distinct = distinct;
    let mut best_total = total_hits;
    for offset in 1..=(masks.len() - window_span) {
        remove_mask(
            masks[offset - 1],
            &mut term_counts,
            &mut distinct,
            &mut total_hits,
        );
        add_mask(
            masks[offset + window_span - 1],
            &mut term_counts,
            &mut distinct,
            &mut total_hits,
        );
        if distinct > best_distinct || (distinct == best_distinct && total_hits > best_total) {
            best_distinct = distinct;
            best_total = total_hits;
            best_offset = offset;
        }
    }
    let best_start = start_line.saturating_add(u32::try_from(best_offset).unwrap_or(0));
    if best_distinct == 0 || best_start == start_line {
        return (
            start_line,
            last_line.min(start_line.saturating_add(max_lines.saturating_sub(1))),
        );
    }
    let win_end = best_start
        .saturating_add(max_lines.saturating_sub(1))
        .min(last_line);
    (best_start, win_end)
}

#[cfg(test)]
pub(crate) fn sort_by_score_map(ids: &mut [String], scores: &HashMap<String, f64>) {
    ids.sort_by(|a, b| {
        let sa = scores.get(a).copied().unwrap_or(0.0);
        let sb = scores.get(b).copied().unwrap_or(0.0);
        sb.partial_cmp(&sa)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| a.cmp(b))
    });
}

/// Sorts candidate IDs by descending score with a deterministic tiebreak key
/// `(file_path, start_line, qualified_name)` followed by node ID.
pub(crate) fn sort_by_score_with_tiebreak<'a, F>(
    ids: &mut [String],
    scores: &HashMap<String, f64>,
    key_fn: F,
) where
    F: Fn(&str) -> (&'a str, u32, &'a str),
{
    ids.sort_by(|a, b| {
        let sa = scores.get(a).copied().unwrap_or(0.0);
        let sb = scores.get(b).copied().unwrap_or(0.0);
        sb.partial_cmp(&sa)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| key_fn(a).cmp(&key_fn(b)))
            .then_with(|| a.cmp(b))
    });
}

/// Returns true when `path` belongs to generated/scaffolding code that should
/// be demoted in ranking and excluded from graph glue unless explicitly requested.
pub(crate) fn is_generated_path(path: &str) -> bool {
    let low = path.replace('\\', "/").to_ascii_lowercase();
    let padded = format!("/{low}");
    low.ends_with(".g.cs")
        || low.ends_with(".g.i.cs")
        || low.ends_with(".designer.cs")
        || low.contains(".generated.")
        || low.ends_with(".pb.go")
        || low.ends_with(".pb.rs")
        || low.ends_with("_pb2.py")
        || low.ends_with(".pulsar.go")
        || padded.contains("/obj/")
        || padded.contains("/generated/")
}

/// True when the caller explicitly named the file or its base stem in the query.
pub(crate) fn query_mentions_path(query: &SmartQuery, path: &str) -> bool {
    let path_low = path.replace('\\', "/").to_ascii_lowercase();
    let file_name = path_low.rsplit('/').next().unwrap_or(&path_low);
    query.files.iter().any(|f| {
        let f_low = f.replace('\\', "/").to_ascii_lowercase();
        path_low.ends_with(&f_low) || f_low.ends_with(file_name)
    })
}

/// True when the question asks to trace a flow/path/chain across symbols.
pub(crate) fn has_flow_intent(question: &str, query: &SmartQuery) -> bool {
    if query.identifiers.len() >= 2 {
        return true;
    }
    let low = question.to_ascii_lowercase();
    low.split(|c: char| !c.is_ascii_alphanumeric()).any(|word| {
        matches!(
            word,
            "flow"
                | "trace"
                | "reach"
                | "reaches"
                | "from"
                | "path"
                | "pipeline"
                | "dispatch"
                | "handler"
                | "chain"
        )
    })
}

pub(crate) const CLUSTER_MERGE_MAX_GAP: u32 = 25;
pub(crate) const CLUSTER_MERGE_MAX_BYTES: usize = 8_192;
pub(crate) const CLUSTER_MERGE_SECONDARY_MAX_BYTES: usize = 4_096;

/// Given two 1-based line ranges in the same file, returns the merged range if they
/// overlap or are separated by at most `max_gap` lines.
pub(crate) fn mergeable_line_span(
    a_start: u32,
    a_end: u32,
    b_start: u32,
    b_end: u32,
    max_gap: u32,
) -> Option<(u32, u32)> {
    let (lo_s, lo_e, hi_s, hi_e) = if a_start <= b_start {
        (a_start, a_end, b_start, b_end)
    } else {
        (b_start, b_end, a_start, a_end)
    };
    if hi_s <= lo_e.saturating_add(max_gap).saturating_add(1) {
        Some((lo_s, lo_e.max(hi_e)))
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_smart_query_extracts_identifiers_files_dirs_and_filters_stopwords() {
        let q = parse_smart_query(
            "Find every method named Dispose in the Services directory of App.xaml.cs and check SUPPORTED_PROVIDERS with SupportBundleService.CreateBundle",
        );
        assert!(q.files.iter().any(|f| f == "App.xaml.cs"));
        assert!(q.dirs.iter().any(|d| d == "Services"));
        assert!(q.identifiers.iter().any(|i| i == "Dispose"));
        assert!(q.identifiers.iter().any(|i| i == "SUPPORTED_PROVIDERS"));
        assert!(q
            .identifiers
            .iter()
            .any(|i| i == "SupportBundleService.CreateBundle"));
        assert!(!q
            .content_terms
            .iter()
            .any(|t| t == "method" || t == "directory"));
        assert!(q.content_terms.iter().any(|t| t == "dispose"));
    }

    #[test]
    fn score_candidate_prefers_exact_qualified_and_production_over_tests() {
        let q =
            parse_smart_query("What are the direct callers of SupportBundleService.CreateBundle?");
        let prod_exact = score_candidate(
            "CreateBundle",
            "RaceStrategyDesktop.Services.SupportBundleService.CreateBundle",
            "method",
            "RaceStrategyDesktop/Services/SupportBundleService.cs",
            None,
            false,
            &q,
            true,
            0,
        );
        let test_other = score_candidate(
            "CreateBundle_Test",
            "RaceStrategyDesktop.Tests.SupportBundleTests.CreateBundle_Test",
            "method",
            "RaceStrategyDesktop.Tests/SupportBundleTests.cs",
            None,
            true,
            &q,
            true,
            0,
        );
        assert!(prod_exact > test_other * 2.0);
    }

    #[test]
    fn best_snippet_window_centers_on_dense_query_cluster() {
        let mut lines = vec!["// header"; 100];
        lines[75] = "var companion = new BackendCompanionClient();";
        lines[76] = "companion.InitializeStartup();";
        let terms = vec!["companion".to_owned(), "startup".to_owned()];
        let (ws, we) = best_snippet_window(&lines, 1, 100, 30, &terms);
        assert!(
            ws <= 76 && we >= 77,
            "expected window around 76..77, got {ws}..{we}"
        );
    }

    #[test]
    fn best_snippet_window_matches_brute_force_and_handles_large_slice() {
        let mut lines = vec!["// filler line without target tokens"; 220];
        lines[30] = "alpha beta";
        lines[31] = "gamma";
        lines[140] = "alpha beta gamma";
        lines[142] = "alpha beta delta";
        let terms = vec![
            "alpha".to_owned(),
            "beta".to_owned(),
            "gamma".to_owned(),
            "delta".to_owned(),
            "x".to_owned(), // ignored (< 3 chars)
        ];
        let (ws, we) = best_snippet_window(&lines, 1, 220, 20, &terms);
        assert!(ws <= 141 && we >= 143, "got {ws}..{we}");

        // Tied cluster earlier wins (strict `>` comparison)
        let mut tied = vec!["// filler"; 100];
        tied[20] = "alpha beta";
        tied[70] = "alpha beta";
        let (tws, twe) = best_snippet_window(&tied, 1, 100, 10, &terms);
        assert!(
            tws <= 21 && twe >= 21,
            "expected earlier tie, got {tws}..{twe}"
        );

        // Large 5,000-line slice executes quickly
        let mut big = vec!["// ordinary code line in large generated view model"; 5_000];
        big[4_200] = "alpha beta gamma delta";
        let (bws, bwe) = best_snippet_window(&big, 1, 5_000, 80, &terms);
        assert!(bws <= 4_201 && bwe >= 4_201, "got {bws}..{bwe}");
    }

    #[test]
    fn sort_by_score_helpers_break_ties_deterministically() {
        let mut scores = HashMap::new();
        scores.insert("id-b".to_owned(), 10.0);
        scores.insert("id-a".to_owned(), 10.0);
        scores.insert("id-c".to_owned(), 10.0);
        scores.insert("id-top".to_owned(), 25.0);

        let mut p1 = vec![
            "id-c".to_owned(),
            "id-a".to_owned(),
            "id-top".to_owned(),
            "id-b".to_owned(),
        ];
        let mut p2 = vec![
            "id-b".to_owned(),
            "id-top".to_owned(),
            "id-c".to_owned(),
            "id-a".to_owned(),
        ];
        sort_by_score_map(&mut p1, &scores);
        sort_by_score_map(&mut p2, &scores);
        assert_eq!(p1, p2);
        assert_eq!(p1, vec!["id-top", "id-a", "id-b", "id-c"]);

        let meta = |id: &str| match id {
            "id-c" => ("a.cs", 10, "A.First"),
            "id-b" => ("a.cs", 20, "A.Second"),
            "id-a" => ("b.cs", 5, "B.Third"),
            _ => ("z.cs", 1, "Z.Top"),
        };
        let mut t1 = p1.clone();
        let mut t2 = p2.clone();
        t2.reverse();
        sort_by_score_with_tiebreak(&mut t1, &scores, meta);
        sort_by_score_with_tiebreak(&mut t2, &scores, meta);
        assert_eq!(t1, t2);
        assert_eq!(t1, vec!["id-top", "id-c", "id-b", "id-a"]);
    }

    #[test]
    fn is_generated_path_and_query_mention_match_expected_files() {
        assert!(is_generated_path("RaceStrategy/Models/Foo.g.cs"));
        assert!(is_generated_path("Views/Main.Designer.cs"));
        assert!(is_generated_path("src/obj/Debug/net8.0/Assembly.cs"));
        assert!(is_generated_path("proto/events_pb2.py"));
        assert!(is_generated_path("api/service.pb.go"));
        assert!(!is_generated_path(
            "RaceStrategy/Services/SupportBundleService.cs"
        ));

        let q = parse_smart_query("Check Main.Designer.cs initialization");
        assert!(query_mentions_path(&q, "Views/Main.Designer.cs"));
        assert!(!query_mentions_path(&q, "Views/Other.Designer.cs"));
    }

    #[test]
    fn has_flow_intent_and_mergeable_span_work() {
        let q2 = parse_smart_query("How does MutateElement reach RenderScene?");
        assert!(has_flow_intent(
            "How does MutateElement reach RenderScene?",
            &q2
        ));
        let q1 = parse_smart_query("What is MainWindowViewModel?");
        assert!(!has_flow_intent("What is MainWindowViewModel?", &q1));

        assert_eq!(mergeable_line_span(10, 20, 40, 55, 25), Some((10, 55)));
        assert_eq!(mergeable_line_span(10, 20, 15, 30, 25), Some((10, 30)));
        assert_eq!(mergeable_line_span(10, 20, 80, 95, 25), None);
    }
}
