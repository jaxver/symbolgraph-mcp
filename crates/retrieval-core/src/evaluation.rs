//! Offline ranking evaluation seam (spec 004, FR-002).
//!
//! Runs the same find/context pipelines the adapters use and reports the ordered
//! candidate window before result-limit truncation, plus what the real response
//! delivered. Not agent-facing.

use super::{
    context_persisted_captured, find_persisted_captured, CapturedCandidate, ContextRequest,
    ContextResponse, FindRequest, FindResponse, FindResult, ImpactRequest, RetrievalError,
    RetrievalProfile,
};
use serde::Serialize;
use std::collections::HashMap;
use std::path::Path;
use std::time::Instant;

pub const DEFAULT_WINDOW: usize = 50;

#[derive(Debug, Clone)]
pub enum EvalRequest {
    Find(FindRequest),
    Context(ContextRequest),
    Impact(ImpactRequest),
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct LineSpan {
    pub start_line: u32,
    pub end_line: u32,
}

#[derive(Debug, Clone, Serialize)]
pub struct CandidateSource {
    pub source: String,
    pub rank: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct RankedCandidate {
    pub rank: usize,
    pub symbol_id: String,
    pub qualified_name: String,
    pub kind: String,
    pub path: String,
    pub span: LineSpan,
    pub delivered_span: Option<LineSpan>,
    pub tier: &'static str,
    pub sources: Vec<CandidateSource>,
    pub label: &'static str,
    pub focused_query: Option<String>,
}

/// One delivered `code_impact` result (spec 004 US7 scoring input).
#[derive(Debug, Clone, Serialize)]
pub struct ImpactRecord {
    pub affected: String,
    pub path: String,
    pub impact_kind: &'static str,
    pub classification: &'static str,
    pub depth: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct DeliveredRelationship {
    /// `graph_stage` (relationship attached to graph evidence) or `impact_hop`. Windows from the
    /// archived connections candidate also carry `connection`.
    pub origin: &'static str,
    pub relationship_kind: String,
    pub source_id: Option<String>,
    pub target_id: String,
    pub path: String,
    pub line: u32,
}

#[derive(Debug, Clone, Serialize)]
pub struct CandidateWindow {
    pub generation: String,
    pub window: Vec<RankedCandidate>,
    /// Delivered evidence that is not in the window (graph stages), ranked by
    /// response position.
    pub delivered_extra: Vec<RankedCandidate>,
    /// Relationships delivered in the response (call-site evidence), reported apart from
    /// symbol evidence (FR-026).
    pub delivered_relationships: Vec<DeliveredRelationship>,
    /// Serialized size of the archived `connections` array; always 0 now, kept so stored windows
    /// and the scorer keep one format.
    pub relationship_bytes: usize,
    /// Delivered `code_impact` results (empty for other operations).
    pub impact_results: Vec<ImpactRecord>,
    pub response_bytes: usize,
    pub elapsed_ms: u64,
}

/// Serialized response size without the `timing` block, so repeated runs report
/// identical bytes (timing digits vary run to run).
fn response_bytes<T: Serialize>(response: &T) -> usize {
    let mut value = serde_json::to_value(response).unwrap_or_default();
    if let Some(object) = value.as_object_mut() {
        object.remove("timing");
    }
    serde_json::to_vec(&value).map_or(0, |bytes| bytes.len())
}

fn ranked(
    rank: usize,
    result: &FindResult,
    delivered: Option<LineSpan>,
    focused_query: Option<String>,
    tier: &'static str,
    sources: Vec<(String, usize)>,
) -> RankedCandidate {
    RankedCandidate {
        rank,
        symbol_id: result.symbol_id.clone(),
        qualified_name: result.qualified_name.clone(),
        kind: result.kind.clone(),
        path: result.path.clone(),
        span: LineSpan {
            start_line: result.span.start_line,
            end_line: result.span.end_line,
        },
        delivered_span: delivered,
        tier,
        sources: sources
            .into_iter()
            .map(|(source, rank)| CandidateSource { source, rank })
            .collect(),
        label: result.match_reason,
        focused_query,
    }
}

fn build_window(
    pool: &[CapturedCandidate],
    delivered: &[(&FindResult, LineSpan)],
    window: usize,
) -> (Vec<RankedCandidate>, Vec<RankedCandidate>) {
    let mut delivered_by_id: HashMap<&str, &LineSpan> = HashMap::new();
    for (result, span) in delivered {
        delivered_by_id
            .entry(result.symbol_id.as_str())
            .or_insert(span);
    }
    let candidates: Vec<RankedCandidate> = pool
        .iter()
        .take(window)
        .enumerate()
        .map(|(index, captured)| {
            let span = delivered_by_id
                .get(captured.result.symbol_id.as_str())
                .map(|s| (*s).clone());
            ranked(
                index + 1,
                &captured.result,
                span,
                captured.focused_query.clone(),
                captured.tier,
                captured.sources.clone(),
            )
        })
        .collect();
    let in_pool: std::collections::HashSet<&str> =
        pool.iter().map(|c| c.result.symbol_id.as_str()).collect();
    let extra = delivered
        .iter()
        .enumerate()
        .filter(|(_, (result, _))| !in_pool.contains(result.symbol_id.as_str()))
        .map(|(position, (result, span))| {
            ranked(
                position + 1,
                result,
                Some(span.clone()),
                None,
                "legacy",
                Vec::new(),
            )
        })
        .collect();
    (candidates, extra)
}

pub async fn candidate_window(
    request: &EvalRequest,
    state_dir: &Path,
    profile: &RetrievalProfile,
    window: usize,
) -> Result<CandidateWindow, RetrievalError> {
    let started = Instant::now();
    let mut pool = Vec::new();
    match request {
        EvalRequest::Find(find) => {
            let response: FindResponse =
                find_persisted_captured(find, state_dir, profile, Some(&mut pool)).await?;
            let delivered: Vec<(&FindResult, LineSpan)> = response
                .results
                .iter()
                .map(|r| {
                    (
                        r,
                        LineSpan {
                            start_line: r.span.start_line,
                            end_line: r.span.end_line,
                        },
                    )
                })
                .collect();
            let (window, extra) = build_window(&pool, &delivered, window);
            Ok(CandidateWindow {
                generation: response.index.generation.clone(),
                window,
                delivered_extra: extra,
                delivered_relationships: Vec::new(),
                relationship_bytes: 0,
                impact_results: Vec::new(),
                response_bytes: response_bytes(&response),
                elapsed_ms: started.elapsed().as_millis() as u64,
            })
        }
        EvalRequest::Context(context) => {
            let response: ContextResponse =
                context_persisted_captured(context, state_dir, profile, Some(&mut pool)).await?;
            let delivered: Vec<(&FindResult, LineSpan)> = response
                .evidence
                .iter()
                .map(|e| {
                    (
                        &e.symbol,
                        LineSpan {
                            start_line: e.snippet.start_line,
                            end_line: e.snippet.end_line,
                        },
                    )
                })
                .collect();
            let (window, extra) = build_window(&pool, &delivered, window);
            let relationships: Vec<DeliveredRelationship> = response
                .evidence
                .iter()
                .filter_map(|e| {
                    let r = e.relationship.as_ref()?;
                    Some(DeliveredRelationship {
                        origin: "graph_stage",
                        relationship_kind: r.relationship_kind.to_owned(),
                        source_id: Some(e.symbol.symbol_id.clone()),
                        target_id: r.target.symbol_id.clone(),
                        path: r.provenance.path.clone(),
                        line: r.provenance.span.start_line,
                    })
                })
                .collect();
            Ok(CandidateWindow {
                generation: response.index.generation.clone(),
                window,
                delivered_extra: extra,
                delivered_relationships: relationships,
                relationship_bytes: 0,
                impact_results: Vec::new(),
                response_bytes: response_bytes(&response),
                elapsed_ms: started.elapsed().as_millis() as u64,
            })
        }
        EvalRequest::Impact(impact) => {
            let response = crate::impact_persisted_with_profile(impact, state_dir, profile).await?;
            let relationships = response
                .results
                .iter()
                .flat_map(|result| {
                    result.hops.iter().map(|hop| DeliveredRelationship {
                        origin: "impact_hop",
                        relationship_kind: hop.relationship_kind.to_owned(),
                        source_id: Some(hop.source.symbol_id.clone()),
                        target_id: hop.target.symbol_id.clone(),
                        path: hop.provenance.path.clone(),
                        line: hop.provenance.span.start_line,
                    })
                })
                .collect();
            let impact_results = response
                .results
                .iter()
                .map(|result| ImpactRecord {
                    affected: result.affected.qualified_name.clone(),
                    path: result.affected.path.clone(),
                    impact_kind: result.impact_kind,
                    classification: result.classification,
                    depth: result.depth,
                })
                .collect();
            Ok(CandidateWindow {
                generation: response.index.generation.clone(),
                window: Vec::new(),
                delivered_extra: Vec::new(),
                delivered_relationships: relationships,
                relationship_bytes: 0,
                impact_results,
                response_bytes: response_bytes(&response),
                elapsed_ms: started.elapsed().as_millis() as u64,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::publish_csharp_repository;

    async fn fixture() -> (tempfile::TempDir, std::path::PathBuf, std::path::PathBuf) {
        let temp = tempfile::tempdir().expect("temp");
        let files: Vec<(String, String)> = (0..4)
            .map(|i| {
                (
                    format!("Svc{i}.cs"),
                    format!("namespace N\n{{\n    public class Svc{i}\n    {{\n        public void Prune() {{ }}\n    }}\n}}\n"),
                )
            })
            .collect();
        let refs: Vec<(&str, &str)> = files
            .iter()
            .map(|(a, b)| (a.as_str(), b.as_str()))
            .collect();
        let (repo, state) = publish_csharp_repository(&temp, &refs).await;
        (temp, repo, state)
    }

    #[tokio::test]
    async fn find_window_exceeds_limit_and_marks_delivered_spans() {
        let (_t, repo, state) = fixture().await;
        let request = EvalRequest::Find(FindRequest {
            repository: repo,
            query: "Prune".to_owned(),
            limit: 2,
            max_bytes: 16_384,
        });
        let profile = RetrievalProfile::baseline();
        let a = candidate_window(&request, &state, &profile, 50)
            .await
            .unwrap();
        let b = candidate_window(&request, &state, &profile, 50)
            .await
            .unwrap();
        assert!(a.window.len() > 2 && a.window.len() <= 50);
        assert_eq!(
            a.window
                .iter()
                .filter(|c| c.delivered_span.is_some())
                .count(),
            2
        );
        assert!(a.window.iter().enumerate().all(|(i, c)| c.rank == i + 1));
        let ids = |w: &CandidateWindow| {
            w.window
                .iter()
                .map(|c| c.symbol_id.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(ids(&a), ids(&b));
        let small = candidate_window(&request, &state, &profile, 3)
            .await
            .unwrap();
        assert_eq!(small.window.len(), 3);
        assert!(a.response_bytes > 0);
    }

    #[tokio::test]
    async fn context_window_reports_pool_and_delivered_evidence() {
        let (_t, repo, state) = fixture().await;
        let request = EvalRequest::Context(ContextRequest {
            repository: repo,
            question: "Where is Prune defined in Svc1?".to_owned(),
            limit: 3,
            max_bytes: 16_384,
            detail: crate::ContextDetail::Compact,
        });
        let w = candidate_window(&request, &state, &RetrievalProfile::baseline(), 50)
            .await
            .unwrap();
        assert!(!w.window.is_empty() && w.window.len() <= 50);
        assert!(
            w.window.iter().any(|c| c.delivered_span.is_some()) || !w.delivered_extra.is_empty()
        );
    }
}
