//! Query-time dynamic-dispatch boundary detection (Tier 2, ADR 0024).
//!
//! Purely read-only diagnostics over source snippets already selected for
//! `code_context`: never mutates or fabricates graph edges. Comments and string
//! interiors are blanked in place (preserving exact byte offsets and newlines)
//! so commented-out or string-embedded text cannot trigger false positives,
//! while line numbers and static keys slice cleanly from the original source.

use std::collections::HashSet;

const MAX_BOUNDARIES_PER_SCAN: usize = 3;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DynamicBoundary {
    pub path: String,
    pub line: u32,
    pub form: &'static str,
    pub key: Option<String>,
    pub snippet: String,
}

impl DynamicBoundary {
    pub(crate) fn format_warning(&self) -> String {
        match &self.key {
            Some(key) => format!(
                "dynamic_boundary: {}:{} [{}] key={key}",
                self.path, self.line, self.form
            ),
            None => format!(
                "dynamic_boundary: {}:{} [{}] {}",
                self.path, self.line, self.form, self.snippet
            ),
        }
    }
}

/// Replaces comment text and string literal interiors with spaces while keeping
/// exact byte offsets, quotes, and `\n` characters intact.
pub(crate) fn blank_comments_and_strings(source: &str, path: &str) -> String {
    let low = path.to_ascii_lowercase();
    let is_python = low.ends_with(".py");
    let bytes = source.as_bytes();
    let mut out = bytes.to_vec();
    let n = bytes.len();
    let mut i = 0;
    while i < n {
        let b = bytes[i];
        // Line comments
        if is_python && b == b'#' {
            while i < n && bytes[i] != b'\n' {
                out[i] = b' ';
                i += 1;
            }
            continue;
        }
        if !is_python && b == b'/' && i + 1 < n && bytes[i + 1] == b'/' {
            while i < n && bytes[i] != b'\n' {
                out[i] = b' ';
                i += 1;
            }
            continue;
        }
        // Block comments
        if !is_python && b == b'/' && i + 1 < n && bytes[i + 1] == b'*' {
            out[i] = b' ';
            out[i + 1] = b' ';
            i += 2;
            while i < n {
                if bytes[i] == b'*' && i + 1 < n && bytes[i + 1] == b'/' {
                    out[i] = b' ';
                    out[i + 1] = b' ';
                    i += 2;
                    break;
                }
                if bytes[i] != b'\n' {
                    out[i] = b' ';
                }
                i += 1;
            }
            continue;
        }
        // Python triple-quoted strings
        if is_python
            && (b == b'"' || b == b'\'')
            && i + 2 < n
            && bytes[i + 1] == b
            && bytes[i + 2] == b
        {
            let q = b;
            i += 3;
            while i < n {
                if bytes[i] == b'\\' && i + 1 < n {
                    if bytes[i] != b'\n' {
                        out[i] = b' ';
                    }
                    if bytes[i + 1] != b'\n' {
                        out[i + 1] = b' ';
                    }
                    i += 2;
                    continue;
                }
                if bytes[i] == q && i + 2 < n && bytes[i + 1] == q && bytes[i + 2] == q {
                    i += 3;
                    break;
                }
                if bytes[i] != b'\n' {
                    out[i] = b' ';
                }
                i += 1;
            }
            continue;
        }
        // Single / double / backtick string literals (keep opening & closing quotes)
        if b == b'"' || b == b'\'' || (!is_python && b == b'`') {
            let q = b;
            i += 1;
            while i < n {
                if bytes[i] == b'\\' && i + 1 < n {
                    out[i] = b' ';
                    if bytes[i + 1] != b'\n' {
                        out[i + 1] = b' ';
                    }
                    i += 2;
                    continue;
                }
                if bytes[i] == q {
                    i += 1;
                    break;
                }
                if bytes[i] != b'\n' {
                    out[i] = b' ';
                }
                i += 1;
            }
            continue;
        }
        i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|_| source.to_owned())
}

fn line_number_at(source: &str, byte_offset: usize) -> u32 {
    let mut lines = 0u32;
    for &b in source.as_bytes().iter().take(byte_offset) {
        if b == b'\n' {
            lines = lines.saturating_add(1);
        }
    }
    lines
}

fn line_slice(source: &str, byte_offset: usize) -> String {
    let bytes = source.as_bytes();
    let start = bytes[..byte_offset]
        .iter()
        .rposition(|&b| b == b'\n')
        .map_or(0, |idx| idx + 1);
    let end = bytes[byte_offset..]
        .iter()
        .position(|&b| b == b'\n')
        .map_or(bytes.len(), |idx| byte_offset + idx);
    let trimmed = source[start..end].trim();
    if trimmed.len() <= 100 {
        trimmed.to_owned()
    } else {
        let mut cut = 100;
        while cut > 0 && !trimmed.is_char_boundary(cut) {
            cut -= 1;
        }
        format!("{}...", &trimmed[..cut])
    }
}

fn extract_single_quoted_literal(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    let start = bytes
        .iter()
        .position(|&b| b == b'"' || b == b'\'' || b == b'`')?;
    let q = bytes[start];
    let rest = &text[start + 1..];
    let end = rest.find(q as char)?;
    let inner = rest[..end].trim();
    let trailing = &rest[end + 1..];
    if trailing.contains('"') || trailing.contains('\'') || trailing.contains('`') {
        return None;
    }
    let valid = (2..=64).contains(&inner.len())
        && inner
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b':' | b'-' | b'/'));
    valid.then(|| inner.to_owned())
}

fn extract_new_type_key(after_call: &str) -> Option<String> {
    let trimmed = after_call.trim_start();
    let rest = trimmed.strip_prefix("new")?.trim_start();
    let ident_len = rest
        .bytes()
        .take_while(|b| b.is_ascii_alphanumeric() || *b == b'_')
        .count();
    let ident = &rest[..ident_len];
    if ident.len() >= 2 && ident.as_bytes()[0].is_ascii_uppercase() {
        Some(ident.to_owned())
    } else {
        None
    }
}

fn is_ident_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$'
}

fn is_boundary_before(bytes: &[u8], pos: usize) -> bool {
    pos == 0 || !is_ident_char(bytes[pos - 1])
}

/// Scans a source snippet (starting at 1-based `start_line` in `path`) for dynamic
/// dispatch boundaries. Returns at most `MAX_BOUNDARIES_PER_SCAN` deduped findings.
pub(crate) fn scan_dynamic_dispatch(
    source: &str,
    path: &str,
    start_line: u32,
) -> Vec<DynamicBoundary> {
    let masked = blank_comments_and_strings(source, path);
    let mbytes = masked.as_bytes();
    let mut findings = Vec::new();
    let mut seen: HashSet<(&'static str, Option<String>)> = HashSet::new();

    let mut push = |form: &'static str, offset: usize, key: Option<String>| -> bool {
        if !seen.insert((form, key.clone())) {
            return false;
        }
        findings.push(DynamicBoundary {
            path: path.to_owned(),
            line: start_line.saturating_add(line_number_at(source, offset)),
            form,
            key,
            snippet: line_slice(source, offset),
        });
        false
    };

    // 1. Reflection / dynamic import invocations
    const REFLECTION_PATTERNS: &[&str] = &[
        "GetMethod(",
        "InvokeMember(",
        "Activator.CreateInstance(",
        "MethodInfo.Invoke(",
        "getattr(",
        "importlib.import_module(",
    ];
    for pat in REFLECTION_PATTERNS {
        let mut search_from = 0;
        while let Some(rel) = masked[search_from..].find(pat) {
            let offset = search_from + rel;
            search_from = offset + pat.len();
            if !is_boundary_before(mbytes, offset) {
                continue;
            }
            let after_end = source[search_from..]
                .find([')', '\n'])
                .map_or(source.len(), |d| search_from + d);
            let key = extract_single_quoted_literal(&source[search_from..after_end]);
            if push("reflection_invoke", offset, key) {
                return findings;
            }
        }
    }

    // 2. Typed command / mediator / event bus dispatch
    const BUS_PATTERNS: &[&str] = &[".Send(", ".Publish(", ".Dispatch("];
    for pat in BUS_PATTERNS {
        let mut search_from = 0;
        while let Some(rel) = masked[search_from..].find(pat) {
            let offset = search_from + rel;
            search_from = offset + pat.len();
            let after_end = source[search_from..]
                .find('\n')
                .map_or(source.len(), |d| search_from + d);
            let key = extract_new_type_key(&source[search_from..after_end]);
            if key.is_some() && push("typed_bus_dispatch", offset + 1, key) {
                return findings;
            }
        }
    }

    // 3. Delegate dynamic invocation / explicit Invoke
    for pat in [".DynamicInvoke(", ".Invoke("] {
        let mut search_from = 0;
        while let Some(rel) = masked[search_from..].find(pat) {
            let offset = search_from + rel;
            search_from = offset + pat.len();
            if push("delegate_or_event_dispatch", offset + 1, None) {
                return findings;
            }
        }
    }

    // 4. Computed call: `ident[expr](`
    let mut i = 1;
    while i < mbytes.len() {
        if mbytes[i] == b'[' {
            // Require identifier/)/] immediately before '[' (skip horizontal spaces)
            let mut prev = i;
            while prev > 0 && matches!(mbytes[prev - 1], b' ' | b'\t') {
                prev -= 1;
            }
            if prev > 0
                && (is_ident_char(mbytes[prev - 1]) || matches!(mbytes[prev - 1], b')' | b']'))
            {
                if let Some(close_rel) = masked[i + 1..].find(']') {
                    let close = i + 1 + close_rel;
                    let inner_masked = &masked[i + 1..close];
                    if !inner_masked.contains('\n') && !inner_masked.is_empty() {
                        let mut after = close + 1;
                        while after < mbytes.len() && matches!(mbytes[after], b' ' | b'\t') {
                            after += 1;
                        }
                        if after < mbytes.len() && mbytes[after] == b'(' {
                            let key = extract_single_quoted_literal(&source[i + 1..close]);
                            if push("computed_call", prev - 1, key) {
                                return findings;
                            }
                            i = after + 1;
                            continue;
                        }
                    }
                }
            }
        }
        i += 1;
    }

    findings.sort_by_key(|f| (f.line, f.form));
    findings.truncate(MAX_BOUNDARIES_PER_SCAN);
    findings
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ignores_comments_and_strings_and_reports_exact_line_numbers() {
        let cs = r#"
// handlers["ignored"](x);
/* .Send(new FakeCommand()); */
var msg = "getattr(obj, 'nope') and Activator.CreateInstance(typeof(X))";
var result = mediator.Send(new SaveOrderCommand(id));
var handler = handlers["billing"](payload);
"#;
        let findings = scan_dynamic_dispatch(cs, "OrderService.cs", 10);
        assert_eq!(findings.len(), 2, "{findings:?}");
        assert_eq!(findings[0].form, "typed_bus_dispatch");
        assert_eq!(findings[0].key.as_deref(), Some("SaveOrderCommand"));
        assert_eq!(findings[0].line, 14);
        assert_eq!(findings[1].form, "computed_call");
        assert_eq!(findings[1].key.as_deref(), Some("billing"));
        assert_eq!(findings[1].line, 15);
    }

    #[test]
    fn detects_python_getattr_and_importlib_and_caps_at_three() {
        let py = r#"
def dispatch(mod_name, name):
    # getattr(x, "skip")
    mod = importlib.import_module("providers.alpha")
    fn = getattr(mod, "handle_event")
    table["run"](fn)
    cb.DynamicInvoke()
"#;
        let findings = scan_dynamic_dispatch(py, "dispatch.py", 1);
        assert_eq!(findings.len(), 3, "{findings:?}");
        assert_eq!(findings[0].form, "reflection_invoke");
        assert_eq!(findings[0].key.as_deref(), Some("providers.alpha"));
        assert_eq!(findings[0].line, 4);
        assert_eq!(findings[1].form, "reflection_invoke");
        assert_eq!(findings[1].key.as_deref(), Some("handle_event"));
        assert_eq!(findings[1].line, 5);
    }

    #[test]
    fn detects_typescript_computed_call_without_static_key() {
        let ts = "export function route(map: any, k: string) {\n  return map[k](arg);\n}\n";
        let findings = scan_dynamic_dispatch(ts, "router.ts", 20);
        assert_eq!(findings.len(), 1, "{findings:?}");
        assert_eq!(findings[0].form, "computed_call");
        assert_eq!(findings[0].key, None);
        assert_eq!(findings[0].line, 21);
    }
}
