//! Retrieval profiles: per-run feature selection (spec 004, FR-021/FR-022).
//!
//! The built-in `baseline` profile selects today's behavior and must stay
//! byte-identical to the promoted build. Profile types carry no CLI, MCP,
//! SQLite, or filesystem-adapter types.

use serde::{Deserialize, Serialize};
use std::path::Path;
use thiserror::Error;

pub const BASELINE_ID: &str = "baseline";
pub const DEFAULT_ID: &str = "default";
const DEFAULT_RRF_K: u32 = 60;
const DEFAULT_QUOTA: u32 = 4;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ProfileError {
    #[error("profile io error: {0}")]
    Io(String),
    #[error("profile parse error: {0}")]
    Parse(String),
    #[error("invalid profile: {0}")]
    Invalid(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Ranking {
    Legacy,
    Rrf,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SemanticSource {
    Off,
    Potion,
    Endpoint,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SemanticConfig {
    pub source: SemanticSource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<String>,
    #[serde(default = "default_quota")]
    pub quota: u32,
    /// Similarity candidates guaranteed a place on the delivered page (the last `reserve` slots
    /// of the result limit) instead of trailing the window. 0 keeps them appended.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub reserve: u32,
}

fn is_zero(value: &u32) -> bool {
    *value == 0
}

fn default_quota() -> u32 {
    DEFAULT_QUOTA
}

fn default_rrf_k() -> u32 {
    DEFAULT_RRF_K
}

fn default_on() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetrievalProfile {
    pub schema_version: u32,
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub ranking: Ranking,
    #[serde(default = "default_rrf_k")]
    pub rrf_k: u32,
    pub semantic: SemanticConfig,
    pub identifier_cue_tier: bool,
    pub containment_dedup: bool,
    pub dispatch_impact: bool,
    /// `code_relationships` callers: non-test callers before test callers, so a result limit
    /// cuts test callers first (they stay reachable through `code_tests`).
    #[serde(default)]
    pub production_callers_first: bool,
    /// Single-word `code_find`: read name-substring matches best-first (exact-case prefix,
    /// prefix, substring) instead of table order, so prefix definitions enter the window; a
    /// PascalCase query also puts exact-case word-boundary prefix definitions first.
    #[serde(default)]
    pub ranked_name_substrings: bool,
    /// C# compiler queries: compile with the SDK implicit usings a project enables, accept a
    /// single overload candidate as a weaker (`likely`) call, attribute calls in lambdas and local
    /// functions to the enclosing member, and drop name-matched syntax call edges at sites the
    /// compiler bound to a different method.
    #[serde(default)]
    pub compiler_call_fidelity: bool,
    /// FR-016: members of a type definition's class sort below the definition itself. Promoted
    /// before the profile mechanism, so on in `baseline` too; set false to ablate.
    #[serde(default = "default_on")]
    pub same_class_demotion: bool,
    /// Name-family siblings for a snake_case exact lookup, into free window slots only. Promoted
    /// before the profile mechanism, so on in `baseline` too; set false to ablate.
    #[serde(default = "default_on")]
    pub name_family: bool,
    /// Namespace round-robin for equal-score `text_contains` runs on broad queries. Promoted
    /// before the profile mechanism, so on in `baseline` too; set false to ablate.
    #[serde(default = "default_on")]
    pub namespace_ties: bool,
    /// Query-aware identifier/file parsing, unified graph candidate pool, sub-token lexical
    /// scoring, precision tail pruning, and adaptive query-centered snippets.
    #[serde(default)]
    pub smart_context: bool,
    /// Tier 2 `code_context` upgrades: generated-file demotion, multi-endpoint flow path tracing,
    /// intra-file 1-hop graph glue, contiguous cluster merging, and query-time dynamic-dispatch
    /// boundary detection.
    #[serde(default)]
    pub smart_context_v2: bool,
}

impl RetrievalProfile {
    /// The built-in baseline: every feature off, legacy ranking.
    pub fn baseline() -> Self {
        Self {
            schema_version: 1,
            id: BASELINE_ID.to_string(),
            description: None,
            ranking: Ranking::Legacy,
            rrf_k: DEFAULT_RRF_K,
            semantic: SemanticConfig {
                source: SemanticSource::Off,
                model_dir: None,
                endpoint_url: None,
                model_id: None,
                revision: None,
                quota: DEFAULT_QUOTA,
                reserve: 0,
            },
            identifier_cue_tier: false,
            containment_dedup: false,
            dispatch_impact: false,
            production_callers_first: false,
            ranked_name_substrings: false,
            compiler_call_fidelity: false,
            same_class_demotion: true,
            name_family: true,
            namespace_ties: true,
            smart_context: false,
            smart_context_v2: false,
        }
    }

    /// The profile the product runs when no `--profile` is given: the baseline plus the
    /// adopted features (ADR 0016: possible-dispatch impact). `baseline()` stays the fixed
    /// reference measured against the promoted build.
    pub fn shipped_default() -> Self {
        Self {
            id: DEFAULT_ID.to_string(),
            dispatch_impact: true,
            production_callers_first: true,
            ranked_name_substrings: true,
            compiler_call_fidelity: true,
            smart_context: true,
            smart_context_v2: true,
            ..Self::baseline()
        }
    }

    /// Non-baseline term handling (identifier cues, intent-word stoplist) is on
    /// for fusion and for the identifier-cue profile.
    pub fn refines_terms(&self) -> bool {
        self.identifier_cue_tier || self.ranking == Ranking::Rrf
    }

    pub fn is_baseline(&self) -> bool {
        *self == Self::baseline()
    }

    pub fn load(path: &Path) -> Result<Self, ProfileError> {
        let text = std::fs::read_to_string(path).map_err(|e| ProfileError::Io(e.to_string()))?;
        Self::from_json(&text)
    }

    pub fn from_json(text: &str) -> Result<Self, ProfileError> {
        let profile: Self =
            serde_json::from_str(text).map_err(|e| ProfileError::Parse(e.to_string()))?;
        profile.validate()?;
        Ok(profile)
    }

    pub fn validate(&self) -> Result<(), ProfileError> {
        let invalid = |m: &str| Err(ProfileError::Invalid(m.to_string()));
        if self.schema_version != 1 {
            return invalid("schema_version must be 1");
        }
        if !valid_id(&self.id) {
            return invalid("id must match ^[a-z0-9][a-z0-9._-]{0,63}$");
        }
        if self.id == BASELINE_ID && !self.is_baseline() {
            return invalid("id `baseline` is reserved for the built-in baseline profile");
        }
        if self.id == DEFAULT_ID && *self != Self::shipped_default() {
            return invalid("id `default` is reserved for the built-in default profile");
        }
        if self.rrf_k < 1 {
            return invalid("rrf_k must be an integer >= 1");
        }
        if self.semantic.quota > 10 {
            return invalid("semantic.quota must be an integer 0-10");
        }
        if self.semantic.reserve > self.semantic.quota {
            return invalid("semantic.reserve must not exceed semantic.quota");
        }
        match self.semantic.source {
            SemanticSource::Off => {}
            SemanticSource::Potion => {
                if self.semantic.model_dir.as_deref().unwrap_or("").is_empty() {
                    return invalid("semantic.source potion requires model_dir");
                }
            }
            SemanticSource::Endpoint => {
                let url = self.semantic.endpoint_url.as_deref().unwrap_or("");
                if self.semantic.model_id.is_none() || self.semantic.revision.is_none() {
                    return invalid("semantic.source endpoint requires model_id and revision");
                }
                if !loopback_url(url) {
                    return invalid(
                        "semantic.endpoint_url must be a loopback http URL with a port",
                    );
                }
            }
        }
        Ok(())
    }
}

fn valid_id(id: &str) -> bool {
    let b = id.as_bytes();
    if b.is_empty() || b.len() > 64 {
        return false;
    }
    let head_ok = b[0].is_ascii_lowercase() || b[0].is_ascii_digit();
    head_ok
        && b[1..].iter().all(|c| {
            c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, b'.' | b'_' | b'-')
        })
}

pub(crate) fn loopback_url(url: &str) -> bool {
    let Some(rest) = url.strip_prefix("http://") else {
        return false;
    };
    for host in ["127.0.0.1", "localhost", "[::1]"] {
        if let Some(after) = rest.strip_prefix(host) {
            let Some(after) = after.strip_prefix(':') else {
                return false;
            };
            let digits: String = after.chars().take_while(|c| c.is_ascii_digit()).collect();
            let rest_after = &after[digits.len()..];
            return (1..=5).contains(&digits.len()) && rest_after.starts_with('/');
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    fn base() -> Value {
        serde_json::to_value(RetrievalProfile::baseline()).unwrap()
    }

    fn with(mut v: Value, f: impl FnOnce(&mut Value)) -> String {
        v["id"] = json!("trial");
        f(&mut v);
        v.to_string()
    }

    fn err(text: &str) -> String {
        RetrievalProfile::from_json(text).unwrap_err().to_string()
    }

    #[test]
    fn baseline_is_legacy_and_all_off() {
        let p = RetrievalProfile::baseline();
        assert_eq!(p.ranking, Ranking::Legacy);
        assert_eq!(p.semantic.source, SemanticSource::Off);
        assert!(!p.identifier_cue_tier && !p.containment_dedup && !p.dispatch_impact);
        assert!(!p.production_callers_first && !p.ranked_name_substrings);
        assert!(!p.compiler_call_fidelity);
        assert!(p.validate().is_ok());
        assert!(p.is_baseline());
    }

    #[test]
    fn shipped_default_is_baseline_plus_adopted_features_only() {
        let d = RetrievalProfile::shipped_default();
        assert!(d.dispatch_impact && d.validate().is_ok());
        let mut as_baseline = d.clone();
        as_baseline.id = BASELINE_ID.to_string();
        as_baseline.dispatch_impact = false;
        as_baseline.production_callers_first = false;
        as_baseline.ranked_name_substrings = false;
        as_baseline.compiler_call_fidelity = false;
        as_baseline.smart_context = false;
        as_baseline.smart_context_v2 = false;
        assert!(as_baseline.is_baseline());
        assert!(err(&with(serde_json::to_value(&d).unwrap(), |v| {
            v["id"] = json!("default");
            v["containment_dedup"] = json!(true);
        }))
        .contains("reserved"));
    }

    #[test]
    fn promoted_ranking_features_are_on_in_baseline_and_default() {
        for profile in [
            RetrievalProfile::baseline(),
            RetrievalProfile::shipped_default(),
        ] {
            assert!(profile.same_class_demotion && profile.name_family && profile.namespace_ties);
        }
    }

    #[test]
    fn profile_json_without_promoted_flags_keeps_them_on() {
        let mut value = base();
        for key in ["same_class_demotion", "name_family", "namespace_ties"] {
            value.as_object_mut().expect("profile object").remove(key);
        }
        let profile = RetrievalProfile::from_json(&value.to_string()).expect("profile parses");
        assert!(profile.same_class_demotion && profile.name_family && profile.namespace_ties);
    }

    #[test]
    fn rejects_unknown_fields() {
        assert!(err(&with(base(), |v| v["surprise"] = json!(1))).contains("surprise"));
        // Archived candidates (tag archive/004-candidates) are no longer profile fields.
        assert!(err(&with(base(), |v| v["part_anchors"] = json!(2))).contains("part_anchors"));
    }

    #[test]
    fn id_pattern_and_baseline_reserved() {
        assert!(err(&with(base(), |v| v["id"] = json!("Bad Id"))).contains("id must match"));
        assert!(err(&with(base(), |v| v["id"] = json!("-lead"))).contains("id must match"));
        let reserved = {
            let mut v = base();
            v["ranking"] = json!("rrf");
            v.to_string() // id stays "baseline"
        };
        assert!(err(&reserved).contains("reserved"));
        assert!(RetrievalProfile::from_json(&base().to_string()).is_ok());
    }

    #[test]
    fn ranking_and_rrf_k() {
        assert!(
            RetrievalProfile::from_json(&with(base(), |v| v["ranking"] = json!("rrf"))).is_ok()
        );
        assert!(err(&with(base(), |v| v["ranking"] = json!("other"))).contains("parse"));
        assert!(err(&with(base(), |v| v["rrf_k"] = json!(0))).contains("rrf_k"));
        let p = RetrievalProfile::from_json(&with(base(), |_| {})).unwrap();
        assert_eq!(p.rrf_k, 60);
    }

    #[test]
    fn semantic_requirements() {
        assert!(
            err(&with(base(), |v| v["semantic"] = json!({"source": "potion"})))
                .contains("model_dir")
        );
        assert!(RetrievalProfile::from_json(&with(base(), |v| {
            v["semantic"] = json!({"source": "potion", "model_dir": "/m", "quota": 10})
        }))
        .is_ok());
        assert!(err(&with(base(), |v| {
            v["semantic"] = json!({"source": "potion", "model_dir": "/m", "quota": 11})
        }))
        .contains("quota"));
        let endpoint = |url: &str| {
            with(
                base(),
                |v| v["semantic"] = json!({"source": "endpoint", "endpoint_url": url, "model_id": "m", "revision": "r"}),
            )
        };
        assert!(RetrievalProfile::from_json(&endpoint("http://127.0.0.1:8123/")).is_ok());
        assert!(RetrievalProfile::from_json(&endpoint("http://localhost:1/v1")).is_ok());
        assert!(RetrievalProfile::from_json(&endpoint("http://[::1]:99/")).is_ok());
        for bad in [
            "http://example.com:80/",
            "https://127.0.0.1:1/",
            "http://127.0.0.1/",
            "http://127.0.0.1:123456/",
        ] {
            assert!(err(&endpoint(bad)).contains("loopback"), "{bad}");
        }
        assert!(err(&with(base(), |v| {
            v["semantic"] = json!({"source": "endpoint", "endpoint_url": "http://127.0.0.1:1/"})
        }))
        .contains("model_id"));
    }

    #[test]
    fn load_reads_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("p.json");
        std::fs::write(
            &path,
            with(base(), |v| v["containment_dedup"] = json!(true)),
        )
        .unwrap();
        let p = RetrievalProfile::load(&path).unwrap();
        assert!(p.containment_dedup && !p.is_baseline());
        assert!(matches!(
            RetrievalProfile::load(&dir.path().join("missing.json")),
            Err(ProfileError::Io(_))
        ));
    }
}
