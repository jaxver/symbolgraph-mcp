//! Spec 004 US7: possible-dispatch impact for C# targets (FR-028–FR-031).
//!
//! The baseline impact answer lists callers of the selected method. With the `dispatch_impact`
//! profile, callers that reach it only through an interface member it implements, an explicit
//! interface implementation, or a base member it overrides are added as
//! `possible_dispatch_caller`. The mapped members come from the Roslyn worker (compiler facts,
//! never name matching) and a possible-dispatch result is never `certain`: runtime selection is
//! not verified.

use std::collections::HashSet;
use std::path::Path;
use std::time::Instant;

use super::{
    callers_worker_name, canonical_name_index_for, compiler_callers_batch, digest_text, elapsed_ms,
    impact_from_relationships, impact_relationship_request, is_python_path, is_rust_path,
    is_test_path, node_span, push_warning, relationship_symbol, relationships_extracted_pinned,
    relationships_extracted_with_sink, CanonicalNameIndex, ExtractedRepository, ImpactRequest,
    ImpactResponse, ImpactResult, Node, RelationshipProvenance, RelationshipQueryKind,
    RelationshipResult, RelationshipSymbol, RelationshipsRequest, RetrievalError, SemanticCall,
    SemanticWorkerResponse, SourceSpan, MAX_IMPACT_RESPONSE_BYTES, MAX_IMPACT_RESULTS,
    MAX_INTERNAL_RELATION_BYTES, MAX_INTERNAL_RELATION_RESULTS,
};

const DISPATCH_SCHEMA_VERSION: u32 = 2;
const DISPATCH_EXTRACTOR: &str = "csharp-semantic.v1";
/// Depth-2 chains are expanded through at most this many possible-dispatch callers (each
/// expansion is a compiler-backed caller query).
const MAX_DISPATCH_CHAINS: usize = 8;

const SCOPE_WITH_DISPATCH: &str = "current_snapshot_direct_and_dispatch_callers";
const DISPATCH_EXPLANATION: &str = "calls an interface or base member that the selected symbol implements or overrides; runtime selection not verified";
const CHAIN_EXPLANATION: &str = "caller invokes a possible-dispatch caller of the selected symbol";

fn group_rank(kind: &str) -> u8 {
    match kind {
        "direct_caller" => 0,
        "candidate_test" => 1,
        "possible_dispatch_caller" => 2,
        _ => 3,
    }
}

fn call_site_line(result: &ImpactResult) -> u32 {
    result
        .hops
        .first()
        .map_or(0, |hop| hop.provenance.span.start_line)
}

/// Orders results: direct callers, candidate tests, possible-dispatch callers, transitive
/// callers; each by path, then call-site line, then name.
fn order_results(results: &mut [ImpactResult]) {
    results.sort_by(|left, right| {
        (
            group_rank(left.impact_kind),
            &left.affected.path,
            call_site_line(left),
            &left.affected.qualified_name,
        )
            .cmp(&(
                group_rank(right.impact_kind),
                &right.affected.path,
                call_site_line(right),
                &right.affected.qualified_name,
            ))
    });
}

fn strip_generic_arguments(name: &str) -> String {
    let mut depth = 0usize;
    let mut out = String::with_capacity(name.len());
    for character in name.chars() {
        match character {
            '<' => depth += 1,
            '>' => depth = depth.saturating_sub(1),
            _ if depth == 0 => out.push(character),
            _ => {}
        }
    }
    out
}

struct SymbolLookup<'a> {
    extracted: &'a ExtractedRepository,
    names: super::CanonicalNameIndex<'a>,
}

impl SymbolLookup<'_> {
    /// Indexed nodes whose canonical name matches `qualified_name`; generic arguments are ignored.
    fn named(&self, qualified_name: &str) -> Vec<&Node> {
        let wanted = strip_generic_arguments(qualified_name);
        self.extracted
            .nodes
            .iter()
            .filter(|node| strip_generic_arguments(&self.names.name(node)) == wanted)
            .collect()
    }

    fn symbol(&self, node: &Node) -> RelationshipSymbol {
        relationship_symbol(
            node,
            &self.names.name(node),
            &self.extracted.repository_identity,
        )
    }

    /// The first indexed node with this qualified name.
    fn find(&self, qualified_name: &str) -> Option<RelationshipSymbol> {
        self.named(qualified_name)
            .first()
            .map(|node| self.symbol(node))
    }

    /// The indexed declaration a caller fact names. Same-name overloads share a qualified name, so
    /// the file and declaration line pick one, as the direct-caller path does.
    fn find_declaration(&self, call: &SemanticCall) -> Option<RelationshipSymbol> {
        self.named(&call.caller_qualified_name)
            .into_iter()
            .find(|node| {
                node.file_path == call.caller_relative_path
                    && node_span(node).start_line == call.caller_span.start_line
            })
            .map(|node| self.symbol(node))
    }

    /// A caller the compiler named but the bounded index did not contain. Its location is the
    /// worker's caller span, the only location a caller fact carries. Dispatch members never use
    /// this: a member with no indexed declaration is dropped by `dispatch_results`.
    fn synthetic(&self, qualified_name: &str, path: &str, span: SourceSpan) -> RelationshipSymbol {
        RelationshipSymbol {
            symbol_id: digest_text(&format!(
                "dispatch-member\n{}\n{path}\n{qualified_name}",
                self.extracted.repository_identity
            )),
            qualified_name: qualified_name.to_owned(),
            path: path.to_owned(),
            span,
        }
    }
}

fn hop(
    source: &RelationshipSymbol,
    target: &RelationshipSymbol,
    kind: &'static str,
    direction: &'static str,
    path: &str,
    span: SourceSpan,
) -> RelationshipResult {
    RelationshipResult {
        source: source.clone(),
        target: target.clone(),
        relationship_kind: kind,
        direction,
        depth: 1,
        resolution_kind: "compiler_resolved",
        confidence: "certain",
        provenance: RelationshipProvenance {
            path: path.to_owned(),
            span,
            extractor: DISPATCH_EXTRACTOR,
        },
        intermediate: None,
    }
}

/// Maps worker facts that carry `dispatch_via` to possible-dispatch results. Callers already
/// present as direct callers are never repeated (FR-030).
fn dispatch_results(
    calls: &[SemanticCall],
    target: &RelationshipSymbol,
    existing: &[ImpactResult],
    lookup: &SymbolLookup<'_>,
    warnings: &mut Vec<String>,
) -> Vec<ImpactResult> {
    // A caller is one declaration: same-name overloads in one file are distinct callers.
    let mut seen: HashSet<(&str, &str, u32)> = existing
        .iter()
        .filter(|result| result.depth == 1)
        .map(|result| {
            (
                result.affected.qualified_name.as_str(),
                result.affected.path.as_str(),
                result.affected.span.start_line,
            )
        })
        .collect();
    let mut out = Vec::new();
    for call in calls {
        let Some(via) = call.dispatch_via.as_deref() else {
            continue;
        };
        let declaration = (
            call.caller_qualified_name.as_str(),
            call.caller_relative_path.as_str(),
            call.caller_span.start_line,
        );
        if seen.contains(&declaration) {
            continue;
        }
        let affected = lookup.find_declaration(call).unwrap_or_else(|| {
            lookup.synthetic(
                &call.caller_qualified_name,
                &call.caller_relative_path,
                call.caller_span.clone(),
            )
        });
        let Some(member) = lookup.find(via) else {
            // The member has no declaration in the bounded index, so a hop cannot name a located
            // symbol (the v2 contract requires one). The target's span is not the member's span,
            // so the caller is reported as missing rather than located at the target.
            push_warning(
                warnings,
                "dispatch_member_missing_from_syntax_index".to_owned(),
            );
            continue;
        };
        seen.insert(declaration);
        let candidate_test = is_test_path(&affected.path);
        out.push(ImpactResult {
            affected: affected.clone(),
            cause: target.clone(),
            impact_kind: "possible_dispatch_caller",
            classification: "likely",
            test_classification: candidate_test.then_some("likely"),
            depth: 1,
            explanation: DISPATCH_EXPLANATION,
            hops: vec![
                hop(
                    &affected,
                    &member,
                    "calls",
                    "incoming",
                    &call.call_site_relative_path,
                    call.call_site_span.clone(),
                ),
                hop(
                    target,
                    &member,
                    "implements",
                    "outgoing",
                    &target.path,
                    target.span.clone(),
                ),
            ],
        });
    }
    out
}

/// Applies the caller's limit and byte budget after merging, with explicit truncation.
fn finalize(
    mut response: ImpactResponse,
    request: &ImpactRequest,
    total: usize,
) -> Result<ImpactResponse, RetrievalError> {
    let mut reason = response.truncation_reason.take();
    if response.results.len() > request.limit {
        response.results.truncate(request.limit);
        reason = Some("result_limit".to_owned());
    }
    while serde_json::to_vec(&response)?.len() > request.max_bytes {
        if response.results.pop().is_none() {
            return Err(RetrievalError::ResponseBudgetTooSmall);
        }
        reason = Some("response_bytes".to_owned());
    }
    response.result_count = response.results.len();
    response.omitted_count = total.saturating_sub(response.result_count);
    response.truncated = response.omitted_count > 0 || reason.is_some();
    response.truncation_reason = if response.truncated { reason } else { None };
    Ok(response)
}

fn mark_unverified(response: &mut ImpactResponse) {
    let marker = "runtime_dispatch_unverified".to_owned();
    if !response.unsupported_semantics.contains(&marker) {
        response.unsupported_semantics.push(marker);
    }
}

pub(crate) async fn impact_with_dispatch(
    request: &ImpactRequest,
    extracted: &ExtractedRepository,
    total_started: Instant,
    state_dir: &Path,
    fidelity: bool,
) -> Result<ImpactResponse, RetrievalError> {
    // Collect everything under the internal ceilings, then apply the caller's budget once.
    let internal = ImpactRequest {
        limit: MAX_IMPACT_RESULTS,
        max_bytes: MAX_IMPACT_RESPONSE_BYTES,
        ..request.clone()
    };
    // One compiler query serves both the direct callers and the dispatch facts.
    let sink = std::sync::Mutex::new(Vec::new());
    let mut worker_available = true;
    let relationships = match relationships_extracted_with_sink(
        &impact_relationship_request(&internal),
        extracted,
        total_started,
        None,
        Some(&sink),
        false,
        fidelity,
        None,
    )
    .await
    {
        Err(RetrievalError::SemanticWorkerUnavailable) => {
            worker_available = false;
            relationships_extracted_pinned(
                &impact_relationship_request(&internal),
                extracted,
                total_started,
                None,
                fidelity,
                None,
            )
            .await?
        }
        other => other?,
    };
    let dispatch_calls = sink.into_inner().expect("dispatch sink");
    let mut response =
        impact_from_relationships(&internal, relationships, total_started, state_dir)?;
    response.schema_version = DISPATCH_SCHEMA_VERSION;
    if result_set_incomplete(&response.unsupported_semantics) {
        mark_upstream_truncated(&mut response);
    }

    let lookup = SymbolLookup {
        extracted,
        names: canonical_name_index_for(extracted),
    };
    let Some(target) = lookup.find(&request.symbol) else {
        return finalize(response.clone(), request, response.results.len());
    };
    let is_csharp = !is_python_path(&target.path) && !is_rust_path(&target.path);
    if !is_csharp {
        let total = response.results.len() + response.omitted_count;
        return finalize(response, request, total);
    }

    if worker_available && !relationships_target_missing(&response) {
        response.analysis_scope = SCOPE_WITH_DISPATCH;
        let added = dispatch_results(
            &dispatch_calls,
            &target,
            &response.results,
            &lookup,
            &mut response.warnings,
        );
        if request.depth >= 2 {
            let chains =
                dispatch_chains(request, extracted, &added, &response.results, fidelity).await?;
            response.results.extend(added);
            response.results.extend(chains.results);
            for warning in chains.warnings {
                push_warning(&mut response.warnings, warning);
            }
            if chains.incomplete {
                mark_upstream_truncated(&mut response);
            }
        } else {
            response.results.extend(added);
        }
    } else {
        mark_unverified(&mut response);
    }
    order_results(&mut response.results);
    response.timing.total_ms = elapsed_ms(total_started);
    let total = response.results.len() + response.omitted_count;
    finalize(response, request, total)
}

/// The target was not compiled by the worker (reported as a warning by the caller query).
fn relationships_target_missing(response: &ImpactResponse) -> bool {
    response
        .warnings
        .iter()
        .any(|warning| warning.contains("WORKER_TARGET_NOT_FOUND"))
}

/// Depth-2 expansion through the possible-dispatch callers, and what kept it from being complete.
#[derive(Default)]
struct ChainExpansion {
    results: Vec<ImpactResult>,
    warnings: Vec<String>,
    incomplete: bool,
}

/// Why a link's callers may be incomplete, if they may be: the syntax index has no such caller,
/// the compiler did not compile its target, or the worker bounded its result set.
fn link_gap(warnings: &[String], unsupported: &[String], truncated: bool) -> Option<&'static str> {
    if warnings.iter().any(|item| item == "symbol_not_found") {
        Some("dispatch_chain_caller_unindexed")
    } else if warnings
        .iter()
        .any(|item| item == "WORKER_TARGET_NOT_FOUND")
    {
        Some("dispatch_chain_target_not_compiled")
    } else if truncated || result_set_incomplete(unsupported) {
        Some("dispatch_chain_link_truncated")
    } else {
        None
    }
}

/// The worker bounded its result set, so the callers it returned may be incomplete.
fn result_set_incomplete(unsupported_semantics: &[String]) -> bool {
    unsupported_semantics
        .iter()
        .any(|item| item == "compiler_result_set_incomplete")
}

/// Records an incomplete depth-2 expansion once per reason.
fn note_chain_gap(expansion: &mut ChainExpansion, warning: &str) {
    expansion.incomplete = true;
    if !expansion.warnings.iter().any(|item| item == warning) {
        push_warning(&mut expansion.warnings, warning.to_owned());
    }
}

/// The response is incomplete because an upstream query bounded its results.
fn mark_upstream_truncated(response: &mut ImpactResponse) {
    response.truncated = true;
    response
        .truncation_reason
        .get_or_insert_with(|| "upstream_relationships".to_owned());
}

/// Callers of possible-dispatch callers: depth-2 chains stay `likely` because the first link
/// is not verified at runtime. Timeout and cancellation end the request; any other link failure,
/// or a link that cannot be expanded completely, is reported and marks the expansion incomplete.
async fn dispatch_chains(
    request: &ImpactRequest,
    extracted: &ExtractedRepository,
    dispatch: &[ImpactResult],
    existing: &[ImpactResult],
    fidelity: bool,
) -> Result<ChainExpansion, RetrievalError> {
    let mut seen: HashSet<String> = existing
        .iter()
        .chain(dispatch)
        .map(|result| result.affected.qualified_name.clone())
        .collect();
    let mut expansion = ChainExpansion::default();
    let skipped = dispatch.len().saturating_sub(MAX_DISPATCH_CHAINS);
    if skipped > 0 {
        note_chain_gap(
            &mut expansion,
            &format!("dispatch_chain_links_skipped:{skipped}"),
        );
    }
    let links: Vec<(&ImpactResult, RelationshipsRequest)> = dispatch
        .iter()
        .take(MAX_DISPATCH_CHAINS)
        .map(|link| {
            (
                link,
                RelationshipsRequest {
                    symbol_id: Some(link.affected.symbol_id.clone()),
                    repository: request.repository.clone(),
                    symbol: link.affected.qualified_name.clone(),
                    kind: RelationshipQueryKind::Callers,
                    depth: 1,
                    limit: MAX_INTERNAL_RELATION_RESULTS,
                    max_bytes: MAX_INTERNAL_RELATION_BYTES,
                },
            )
        })
        .collect();
    // Links that reach the compiler share one worker process, so the repository compiles once for
    // all of them. Answers stay keyed by link position: two overloads can share a worker name.
    let canonical_names = CanonicalNameIndex::new(&extracted.nodes, &extracted.edges);
    let worker_names: Vec<Option<String>> = links
        .iter()
        .map(|(_, call)| callers_worker_name(call, extracted, &canonical_names, fidelity))
        .collect();
    let mut answers: Vec<Option<SemanticWorkerResponse>> = links.iter().map(|_| None).collect();
    let batch: Vec<usize> = (0..links.len())
        .filter(|&index| worker_names[index].is_some())
        .collect();
    if !batch.is_empty() {
        let names: Vec<String> = batch
            .iter()
            .filter_map(|&index| worker_names[index].clone())
            .collect();
        match compiler_callers_batch(
            &request.repository,
            &names,
            MAX_INTERNAL_RELATION_RESULTS,
            fidelity,
        ) {
            Ok(responses) => {
                for (index, response) in batch.into_iter().zip(responses) {
                    answers[index] = Some(response);
                }
            }
            // The request's own deadline or cancellation ends the whole response, not one link.
            Err(error @ (RetrievalError::RequestTimeout | RetrievalError::RequestCancelled)) => {
                return Err(error);
            }
            // One failed batch is one failed worker run; every link that needed it is reported.
            Err(_) => note_chain_gap(&mut expansion, "dispatch_chain_link_failed"),
        }
    }
    for (index, (link, call)) in links.iter().enumerate() {
        let answer = match worker_names[index] {
            None => None,
            Some(_) => match answers[index].take() {
                Some(answer) => Some(answer),
                // The batch failed for this link; its gap is already recorded.
                None => continue,
            },
        };
        let callers =
            relationships_extracted_pinned(call, extracted, Instant::now(), None, fidelity, answer)
                .await;
        let callers = match callers {
            Ok(callers) => callers,
            // The request's own deadline or cancellation ends the whole response, not one link.
            Err(error @ (RetrievalError::RequestTimeout | RetrievalError::RequestCancelled)) => {
                return Err(error);
            }
            Err(_) => {
                note_chain_gap(&mut expansion, "dispatch_chain_link_failed");
                continue;
            }
        };
        if let Some(gap) = link_gap(
            &callers.warnings,
            &callers.unsupported_semantics,
            callers.truncated,
        ) {
            note_chain_gap(&mut expansion, gap);
        }
        for caller in callers.results {
            if !seen.insert(caller.source.qualified_name.clone()) {
                continue;
            }
            let mut hops = vec![RelationshipResult {
                depth: 1,
                intermediate: None,
                ..caller.clone()
            }];
            hops.extend(link.hops.iter().cloned());
            expansion.results.push(ImpactResult {
                affected: caller.source.clone(),
                cause: link.affected.clone(),
                impact_kind: "transitive_caller",
                classification: "likely",
                test_classification: is_test_path(&caller.source.path).then_some("likely"),
                depth: 2,
                explanation: CHAIN_EXPLANATION,
                hops,
            });
        }
    }
    Ok(expansion)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn symbol(name: &str, path: &str) -> RelationshipSymbol {
        RelationshipSymbol {
            symbol_id: format!("id:{name}"),
            qualified_name: name.to_owned(),
            path: path.to_owned(),
            span: SourceSpan {
                start_line: 1,
                start_column: 1,
                end_line: 1,
                end_column: 2,
            },
        }
    }

    fn result(kind: &'static str, name: &str, path: &str, line: u32) -> ImpactResult {
        let mut span = symbol(name, path).span;
        span.start_line = line;
        ImpactResult {
            affected: symbol(name, path),
            cause: symbol("T", "t.cs"),
            impact_kind: kind,
            classification: "certain",
            test_classification: None,
            depth: 1,
            explanation: "",
            hops: vec![hop(
                &symbol(name, path),
                &symbol("T", "t.cs"),
                "calls",
                "incoming",
                path,
                span,
            )],
        }
    }

    #[test]
    fn ordering_is_direct_test_dispatch_transitive_then_path_then_line() {
        let mut results = vec![
            result("transitive_caller", "A", "a.cs", 1),
            result("possible_dispatch_caller", "B", "b.cs", 9),
            result("possible_dispatch_caller", "C", "a.cs", 20),
            result("candidate_test", "D", "z.cs", 1),
            result("direct_caller", "E", "z.cs", 1),
            result("possible_dispatch_caller", "F", "a.cs", 3),
        ];
        order_results(&mut results);
        let names: Vec<_> = results
            .iter()
            .map(|r| r.affected.qualified_name.as_str())
            .collect();
        assert_eq!(names, ["E", "D", "F", "C", "B", "A"]);
    }

    #[test]
    fn generic_arguments_are_stripped_for_member_lookup() {
        assert_eq!(
            strip_generic_arguments("Sample.IHandler<T>.Handle"),
            "Sample.IHandler.Handle"
        );
        assert_eq!(strip_generic_arguments("A.B<C<D>>.M"), "A.B.M");
        assert_eq!(strip_generic_arguments("A.B.M"), "A.B.M");
    }

    fn fact(caller: &str, via: Option<&str>) -> SemanticCall {
        SemanticCall {
            caller_qualified_name: caller.to_owned(),
            target_qualified_name: "Sample.Report.Build".to_owned(),
            caller_relative_path: "c.cs".to_owned(),
            caller_span: symbol(caller, "c.cs").span,
            call_site_relative_path: "c.cs".to_owned(),
            call_site_span: symbol(caller, "c.cs").span,
            resolution_kind: "compiler_resolved".to_owned(),
            confidence: "high".to_owned(),
            dispatch_via: via.map(str::to_owned),
        }
    }

    #[tokio::test]
    async fn dispatch_facts_become_likely_results_with_compiler_hops_and_skip_direct_callers() {
        let (_temp, extracted) = indexed(&[("Overloads.cs", OVERLOADS_SOURCE)]).await;
        let lookup = SymbolLookup {
            extracted: &extracted,
            names: canonical_name_index_for(&extracted),
        };
        let target = symbol("Sample.Report.Build", "r.cs");
        let direct = vec![result("direct_caller", "Sample.DirectUser.Run", "c.cs", 1)];
        let calls = vec![
            fact("Sample.Controller.Execute", Some("Sample.IReport.Build")),
            fact("Sample.DirectUser.Run", Some("Sample.IReport.Build")),
            fact("Sample.Plain.Call", None),
        ];
        let results = dispatch_results(&calls, &target, &direct, &lookup, &mut Vec::new());
        assert_eq!(
            results.len(),
            1,
            "direct caller repeated or plain fact included"
        );
        let only = &results[0];
        assert_eq!(only.affected.qualified_name, "Sample.Controller.Execute");
        assert_eq!(only.impact_kind, "possible_dispatch_caller");
        assert_eq!(only.classification, "likely");
        assert_ne!(only.classification, "certain");
        assert_eq!(only.depth, 1);
        assert_eq!(only.hops.len(), 2);
        assert_eq!(only.hops[0].relationship_kind, "calls");
        assert_eq!(only.hops[0].direction, "incoming");
        assert_eq!(only.hops[0].target.qualified_name, "Sample.IReport.Build");
        assert_eq!(only.hops[1].relationship_kind, "implements");
        assert_eq!(only.hops[1].source.qualified_name, "Sample.Report.Build");
        assert!(only
            .hops
            .iter()
            .all(|h| h.resolution_kind == "compiler_resolved"));
    }

    fn dispatch_fact(caller: &str, path: &str, line: u32) -> SemanticCall {
        let mut call = fact(caller, Some("Sample.IReport.Build"));
        call.caller_relative_path = path.to_owned();
        call.caller_span.start_line = line;
        call
    }

    #[tokio::test]
    async fn same_name_overloads_in_one_file_are_distinct_dispatch_callers() {
        let (_temp, extracted) = indexed(&[("Overloads.cs", OVERLOADS_SOURCE)]).await;
        let lookup = SymbolLookup {
            extracted: &extracted,
            names: canonical_name_index_for(&extracted),
        };
        let target = symbol("Sample.Report.Build", "r.cs");
        let mut direct = result("direct_caller", "Sample.Svc.Run", "s.cs", 10);
        direct.affected.span.start_line = 10;
        let calls = vec![
            dispatch_fact("Sample.Svc.Run", "s.cs", 10),
            dispatch_fact("Sample.Svc.Run", "s.cs", 20),
        ];
        let results = dispatch_results(
            &calls,
            &target,
            std::slice::from_ref(&direct),
            &lookup,
            &mut Vec::new(),
        );
        assert_eq!(
            results.len(),
            1,
            "the other overload is a distinct caller; the direct one is not repeated"
        );
        assert_eq!(results[0].affected.span.start_line, 20);
    }

    const OVERLOADS_SOURCE: &str = r#"namespace Sample;

public interface IReport
{
    int Build(int value);
}

public sealed class Report : IReport
{
    public int Build(int value) => value + 1;
}

public sealed class Svc
{
    public int Run(string text) => text.Length;

    public int Run(int count) => count;
}
"#;

    fn line_of(source: &str, needle: &str) -> u32 {
        let index = source
            .lines()
            .position(|line| line.contains(needle))
            .expect("needle is in the fixture");
        u32::try_from(index + 1).unwrap()
    }

    /// Publishes `files` as a C# index and loads it, so lookups see the real declarations.
    async fn indexed(files: &[(&str, &str)]) -> (tempfile::TempDir, ExtractedRepository) {
        let temp = tempfile::tempdir().unwrap();
        let (repository, state) = crate::tests::publish_csharp_repository(&temp, files).await;
        let extracted = crate::load_published_repository_with_profile(
            &repository,
            &state,
            &crate::RetrievalProfile::baseline(),
        )
        .await
        .expect("published index loads");
        (temp, extracted)
    }

    #[tokio::test]
    async fn same_name_overloads_resolve_to_their_own_declarations() {
        let (_temp, extracted) = indexed(&[("Overloads.cs", OVERLOADS_SOURCE)]).await;
        let lookup = SymbolLookup {
            extracted: &extracted,
            names: canonical_name_index_for(&extracted),
        };
        let target = symbol("Sample.Report.Build", "Overloads.cs");
        let first = line_of(OVERLOADS_SOURCE, "Run(string text)");
        let second = line_of(OVERLOADS_SOURCE, "Run(int count)");
        let calls = vec![
            dispatch_fact("Sample.Svc.Run", "Overloads.cs", first),
            dispatch_fact("Sample.Svc.Run", "Overloads.cs", second),
        ];
        let results = dispatch_results(&calls, &target, &[], &lookup, &mut Vec::new());
        let mut lines: Vec<u32> = results.iter().map(|r| r.affected.span.start_line).collect();
        lines.sort_unstable();
        assert_eq!(lines, [first, second], "each overload is its own caller");
    }

    #[tokio::test]
    async fn unindexed_dispatch_member_is_dropped_not_located_at_the_target() {
        let (_temp, extracted) = indexed(&[("Overloads.cs", OVERLOADS_SOURCE)]).await;
        let lookup = SymbolLookup {
            extracted: &extracted,
            names: canonical_name_index_for(&extracted),
        };
        let target = symbol("Sample.Report.Build", "Overloads.cs");
        let mut call = dispatch_fact("Sample.Svc.Run", "Overloads.cs", 15);
        call.dispatch_via = Some("Sample.IGone.Build".to_owned());
        let mut warnings = Vec::new();
        let results = dispatch_results(&[call], &target, &[], &lookup, &mut warnings);
        assert!(
            results.is_empty(),
            "a member with no indexed location is not a hop"
        );
        assert_eq!(warnings, ["dispatch_member_missing_from_syntax_index"]);
    }

    #[tokio::test]
    async fn unindexed_member_on_one_call_site_does_not_hide_another_for_the_same_caller() {
        let (_temp, extracted) = indexed(&[("Overloads.cs", OVERLOADS_SOURCE)]).await;
        let lookup = SymbolLookup {
            extracted: &extracted,
            names: canonical_name_index_for(&extracted),
        };
        let target = symbol("Sample.Report.Build", "Overloads.cs");
        let mut unindexed = dispatch_fact("Sample.Svc.Run", "Overloads.cs", 15);
        unindexed.dispatch_via = Some("Sample.IGone.Build".to_owned());
        let indexed_call = dispatch_fact("Sample.Svc.Run", "Overloads.cs", 15);
        let results = dispatch_results(
            &[unindexed, indexed_call],
            &target,
            &[],
            &lookup,
            &mut Vec::new(),
        );
        assert_eq!(results.len(), 1);
        assert_eq!(
            results[0].hops[0].target.qualified_name,
            "Sample.IReport.Build"
        );
    }

    fn link(affected: RelationshipSymbol) -> ImpactResult {
        ImpactResult {
            affected,
            cause: symbol("Sample.Report.Build", "Overloads.cs"),
            impact_kind: "possible_dispatch_caller",
            classification: "likely",
            test_classification: None,
            depth: 1,
            explanation: DISPATCH_EXPLANATION,
            hops: Vec::new(),
        }
    }

    fn chain_request(repository: &Path) -> ImpactRequest {
        ImpactRequest {
            repository: repository.to_path_buf(),
            symbol: "Sample.Report.Build".to_owned(),
            depth: 2,
            limit: MAX_IMPACT_RESULTS,
            max_bytes: MAX_IMPACT_RESPONSE_BYTES,
        }
    }

    #[tokio::test]
    async fn dispatch_chain_timeout_is_an_error_not_a_dropped_link() {
        let (temp, extracted) = indexed(&[("Overloads.cs", OVERLOADS_SOURCE)]).await;
        let lookup = SymbolLookup {
            extracted: &extracted,
            names: canonical_name_index_for(&extracted),
        };
        let affected = lookup.find("Sample.Svc.Run").expect("Svc.Run is indexed");
        let expired = crate::RequestControl::new(Instant::now());
        let outcome = expired
            .scope(dispatch_chains(
                &chain_request(temp.path()),
                &extracted,
                &[link(affected)],
                &[],
                false,
            ))
            .await;
        assert!(matches!(outcome, Err(RetrievalError::RequestTimeout)));
    }

    #[tokio::test]
    async fn dispatch_chain_cancellation_is_an_error_not_a_dropped_link() {
        let (temp, extracted) = indexed(&[("Overloads.cs", OVERLOADS_SOURCE)]).await;
        let lookup = SymbolLookup {
            extracted: &extracted,
            names: canonical_name_index_for(&extracted),
        };
        let affected = lookup.find("Sample.Svc.Run").expect("Svc.Run is indexed");
        let control =
            crate::RequestControl::new(Instant::now() + std::time::Duration::from_secs(60));
        control.cancel();
        let outcome = control
            .scope(dispatch_chains(
                &chain_request(temp.path()),
                &extracted,
                &[link(affected)],
                &[],
                false,
            ))
            .await;
        assert!(matches!(outcome, Err(RetrievalError::RequestCancelled)));
    }

    #[tokio::test]
    async fn unindexed_chain_caller_is_reported_and_marks_the_expansion_incomplete() {
        let (temp, extracted) = indexed(&[("Overloads.cs", OVERLOADS_SOURCE)]).await;
        let ghost = link(symbol("Sample.Ghost.Run", "Ghost.cs"));
        let expansion = dispatch_chains(
            &chain_request(temp.path()),
            &extracted,
            &[ghost],
            &[],
            false,
        )
        .await
        .expect("an unindexed caller is not a request error");
        assert!(expansion.results.is_empty());
        assert!(
            expansion.incomplete,
            "a caller the index cannot expand leaves the chain incomplete"
        );
        assert_eq!(expansion.warnings, ["dispatch_chain_caller_unindexed"]);
    }

    #[tokio::test]
    async fn chains_beyond_the_link_cap_are_counted_and_mark_the_expansion_incomplete() {
        let (temp, extracted) = indexed(&[("Overloads.cs", OVERLOADS_SOURCE)]).await;
        let links: Vec<ImpactResult> = (0..=MAX_DISPATCH_CHAINS)
            .map(|index| link(symbol(&format!("Sample.Ghost{index}.Run"), "Ghost.cs")))
            .collect();
        let expansion =
            dispatch_chains(&chain_request(temp.path()), &extracted, &links, &[], false)
                .await
                .expect("unindexed callers are not a request error");
        assert!(expansion.incomplete);
        assert!(
            expansion
                .warnings
                .iter()
                .any(|item| item == "dispatch_chain_links_skipped:1"),
            "{:?}",
            expansion.warnings
        );
    }

    #[test]
    fn link_gap_names_why_a_link_may_be_incomplete() {
        let items = |values: &[&str]| {
            values
                .iter()
                .map(|value| value.to_string())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            link_gap(&items(&["symbol_not_found"]), &[], false),
            Some("dispatch_chain_caller_unindexed")
        );
        assert_eq!(
            link_gap(&items(&["WORKER_TARGET_NOT_FOUND"]), &[], false),
            Some("dispatch_chain_target_not_compiled")
        );
        assert_eq!(
            link_gap(&[], &items(&["compiler_result_set_incomplete"]), false),
            Some("dispatch_chain_link_truncated")
        );
        assert_eq!(
            link_gap(&[], &[], true),
            Some("dispatch_chain_link_truncated")
        );
        assert_eq!(
            link_gap(&items(&["roslyn_diagnostics:1"]), &[], false),
            None
        );
    }

    #[test]
    fn worker_target_not_compiled_is_read_from_the_diagnostic_id() {
        let not_compiled = serde_json::json!([{
            "id": "WORKER_TARGET_NOT_FOUND",
            "severity": "warning",
            "message": "m",
            "relative_path": null,
            "span": null
        }]);
        let other =
            serde_json::json!([{ "id": "SOME_OTHER_CODE", "severity": "warning", "message": "m" }]);
        assert!(crate::worker_target_not_compiled(
            not_compiled.as_array().expect("array")
        ));
        assert!(!crate::worker_target_not_compiled(
            other.as_array().expect("array")
        ));
    }

    #[test]
    fn upstream_truncation_reason_survives_finalize() {
        let mut response = ImpactResponse {
            schema_version: 2,
            query_id: String::new(),
            index: crate::IndexIdentity {
                repository_identity: String::new(),
                generation: String::new(),
            },
            analysis_scope: SCOPE_WITH_DISPATCH,
            baseline: None,
            results: Vec::new(),
            result_count: 0,
            omitted_count: 0,
            truncated: false,
            truncation_reason: None,
            timing: crate::TimingBreakdown {
                discovery_ms: 0,
                extraction_ms: 0,
                ranking_ms: 0,
                serialization_ms: 0,
                total_ms: 0,
            },
            warnings: Vec::new(),
            unsupported_semantics: Vec::new(),
        };
        mark_upstream_truncated(&mut response);
        let request = ImpactRequest {
            repository: std::path::PathBuf::new(),
            symbol: String::new(),
            depth: 2,
            limit: MAX_IMPACT_RESULTS,
            max_bytes: MAX_IMPACT_RESPONSE_BYTES,
        };
        let finalized = finalize(response, &request, 0).expect("finalize");
        assert!(finalized.truncated);
        assert_eq!(
            finalized.truncation_reason.as_deref(),
            Some("upstream_relationships")
        );
    }

    const DISPATCH_CHAIN_SOURCE: &str = r#"namespace Sample;

public interface IReport
{
    int Build(int value);
}

public sealed class Report : IReport
{
    public int Build(int value) => value + 1;
}

public sealed class First
{
    public int Run(IReport report) => report.Build(1);
}

public sealed class Second
{
    public int Run(IReport report) => report.Build(2);
}

public sealed class Entry
{
    public int Start(First first, IReport report) => first.Run(report);
}
"#;

    #[tokio::test]
    async fn dispatch_chains_spawn_one_worker_for_all_links() {
        let temp = tempfile::tempdir().unwrap();
        let (repository, state) = crate::tests::publish_csharp_repository(
            &temp,
            &[("Dispatch.cs", DISPATCH_CHAIN_SOURCE)],
        )
        .await;
        let before = crate::worker_spawns_for(&repository);
        let response = crate::impact_persisted_with_profile(
            &ImpactRequest {
                repository: repository.clone(),
                symbol: "Sample.Report.Build".to_owned(),
                depth: 2,
                limit: 50,
                max_bytes: 262_144,
            },
            &state,
            &dispatch_profile(),
        )
        .await
        .expect("depth-2 impact");
        let spawned = crate::worker_spawns_for(&repository) - before;
        let dispatch_links = response
            .results
            .iter()
            .filter(|result| result.impact_kind == "possible_dispatch_caller")
            .count();
        assert_eq!(
            dispatch_links, 2,
            "First.Run and Second.Run are dispatch callers"
        );
        assert!(response
            .results
            .iter()
            .any(
                |result| result.affected.qualified_name == "Sample.Entry.Start"
                    && result.depth == 2
            ));
        assert_eq!(
            spawned, 2,
            "one depth-1 worker call and one batched chain call, not one per link"
        );
    }

    #[tokio::test]
    async fn batched_callers_match_one_worker_call_per_name() {
        let temp = tempfile::tempdir().unwrap();
        let (repository, _state) = crate::tests::publish_csharp_repository(
            &temp,
            &[("Dispatch.cs", DISPATCH_CHAIN_SOURCE)],
        )
        .await;
        // The missing name goes first, so a diagnostic that leaked into later targets would show.
        let names = [
            "Sample.Missing.Name".to_owned(),
            "Sample.IReport.Build".to_owned(),
            "Sample.First.Run".to_owned(),
        ];
        let batch =
            crate::compiler_callers_batch(&repository, &names, 10, true).expect("batched callers");
        assert_eq!(batch.len(), names.len());
        let keys = |response: &crate::SemanticWorkerResponse| -> Vec<String> {
            response
                .callers
                .iter()
                .map(|call| {
                    format!(
                        "{}@{}",
                        call.caller_qualified_name, call.call_site_span.start_line
                    )
                })
                .collect()
        };
        assert!(
            !keys(&batch[1]).is_empty(),
            "IReport.Build has direct callers"
        );
        for (name, batched) in names.iter().zip(&batch) {
            let single =
                crate::compiler_callers(&repository, name, 10, true).expect("single callers");
            assert_eq!(keys(batched), keys(&single), "callers of {name}");
            assert_eq!(batched.truncated, single.truncated, "truncated for {name}");
            assert_eq!(
                batched.partial_compilation, single.partial_compilation,
                "partial compilation for {name}"
            );
            assert_eq!(
                batched.diagnostics, single.diagnostics,
                "diagnostics for {name}"
            );
        }
    }

    fn fixture_files() -> Vec<(String, String)> {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("testdata/csharp-dispatch/repo");
        let mut files: Vec<_> = std::fs::read_dir(root)
            .expect("dispatch fixture")
            .map(|entry| {
                let path = entry.expect("entry").path();
                (
                    path.file_name().unwrap().to_string_lossy().into_owned(),
                    std::fs::read_to_string(&path).expect("fixture file"),
                )
            })
            .collect();
        files.sort();
        files
    }

    async fn impact_over_fixture(
        symbol: &str,
        depth: usize,
        profile: &crate::RetrievalProfile,
    ) -> ImpactResponse {
        let temp = tempfile::tempdir().unwrap();
        let owned = fixture_files();
        let files: Vec<(&str, &str)> = owned
            .iter()
            .map(|(n, c)| (n.as_str(), c.as_str()))
            .collect();
        let (repository, state) = crate::tests::publish_csharp_repository(&temp, &files).await;
        crate::impact_persisted_with_profile(
            &ImpactRequest {
                repository,
                symbol: symbol.to_owned(),
                depth,
                limit: 50,
                max_bytes: 262_144,
            },
            &state,
            profile,
        )
        .await
        .expect("impact over dispatch fixture")
    }

    fn dispatch_profile() -> crate::RetrievalProfile {
        // The adopted product default must give the dispatch behavior (ADR 0016).
        crate::RetrievalProfile::shipped_default()
    }

    fn kinds(response: &ImpactResponse) -> Vec<(String, &'static str)> {
        response
            .results
            .iter()
            .map(|r| (r.affected.qualified_name.clone(), r.impact_kind))
            .collect()
    }

    #[tokio::test]
    async fn baseline_profile_never_reports_dispatch_and_keeps_v1_shape() {
        let response = impact_over_fixture(
            "Sample.Report.Build",
            1,
            &crate::RetrievalProfile::baseline(),
        )
        .await;
        assert_eq!(response.schema_version, 1);
        assert_eq!(response.analysis_scope, "current_snapshot_direct_callers");
        assert!(kinds(&response)
            .iter()
            .all(|(_, kind)| *kind != "possible_dispatch_caller"));
    }

    #[tokio::test]
    async fn dispatch_profile_adds_compiler_mapped_callers_after_direct_ones() {
        let response = impact_over_fixture("Sample.Report.Build", 1, &dispatch_profile()).await;
        assert_eq!(response.schema_version, 2);
        assert_eq!(
            response.analysis_scope,
            "current_snapshot_direct_and_dispatch_callers"
        );
        let got = kinds(&response);
        assert_eq!(
            got,
            [
                ("Sample.DirectUser.Run".to_owned(), "direct_caller"),
                ("Sample.Mixed.Both".to_owned(), "direct_caller"),
                (
                    "Sample.Controller.Execute".to_owned(),
                    "possible_dispatch_caller"
                ),
            ]
        );
        let dispatch = &response.results[2];
        assert_eq!(dispatch.classification, "likely");
        assert_eq!(dispatch.hops.len(), 2);
        assert!(response
            .results
            .iter()
            .filter(|r| r.impact_kind == "possible_dispatch_caller")
            .all(|r| r.classification != "certain"));
    }

    #[tokio::test]
    async fn dispatch_depth_two_chain_through_a_dispatch_caller_stays_likely() {
        let response = impact_over_fixture("Sample.Report.Build", 2, &dispatch_profile()).await;
        let chain = response
            .results
            .iter()
            .find(|r| r.affected.qualified_name == "Sample.Host.Serve")
            .expect("Host.Serve reaches the target through Controller.Execute");
        assert_eq!(chain.impact_kind, "transitive_caller");
        assert_eq!(chain.classification, "likely");
        assert_eq!(chain.depth, 2);
        assert_eq!(chain.cause.qualified_name, "Sample.Controller.Execute");
    }

    #[tokio::test]
    async fn dispatch_results_respect_the_caller_limit_with_explicit_truncation() {
        let temp = tempfile::tempdir().unwrap();
        let owned = fixture_files();
        let files: Vec<(&str, &str)> = owned
            .iter()
            .map(|(n, c)| (n.as_str(), c.as_str()))
            .collect();
        let (repository, state) = crate::tests::publish_csharp_repository(&temp, &files).await;
        let response = crate::impact_persisted_with_profile(
            &ImpactRequest {
                repository,
                symbol: "Sample.Report.Build".to_owned(),
                depth: 1,
                limit: 2,
                max_bytes: 262_144,
            },
            &state,
            &dispatch_profile(),
        )
        .await
        .unwrap();
        assert_eq!(response.result_count, 2);
        assert!(response.truncated);
        assert_eq!(response.omitted_count, 1);
        assert_eq!(response.truncation_reason.as_deref(), Some("result_limit"));
    }

    #[tokio::test]
    async fn non_csharp_targets_keep_the_v1_scope_under_the_dispatch_profile() {
        let temp = tempfile::tempdir().unwrap();
        let (repository, state) = crate::tests::publish_csharp_repository(
            &temp,
            &[(
                "m.py",
                "def target():\n    return 1\n\ndef caller():\n    return target()\n",
            )],
        )
        .await;
        let response = crate::impact_persisted_with_profile(
            &ImpactRequest {
                repository,
                symbol: "m.target".to_owned(),
                depth: 1,
                limit: 10,
                max_bytes: 65_536,
            },
            &state,
            &dispatch_profile(),
        )
        .await
        .unwrap();
        assert_eq!(response.analysis_scope, "current_snapshot_direct_callers");
        assert_eq!(response.schema_version, 2);
        assert!(!response
            .unsupported_semantics
            .iter()
            .any(|s| s == "runtime_dispatch_unverified"));
        assert!(response
            .results
            .iter()
            .all(|r| r.impact_kind != "possible_dispatch_caller"));
    }

    #[test]
    fn unavailable_worker_marks_dispatch_unverified_once() {
        let mut response = ImpactResponse {
            schema_version: 2,
            query_id: String::new(),
            index: crate::IndexIdentity {
                repository_identity: String::new(),
                generation: String::new(),
            },
            analysis_scope: "current_snapshot_direct_callers",
            baseline: None,
            results: Vec::new(),
            result_count: 0,
            omitted_count: 0,
            truncated: false,
            truncation_reason: None,
            timing: crate::TimingBreakdown {
                discovery_ms: 0,
                extraction_ms: 0,
                ranking_ms: 0,
                serialization_ms: 0,
                total_ms: 0,
            },
            warnings: Vec::new(),
            unsupported_semantics: Vec::new(),
        };
        mark_unverified(&mut response);
        mark_unverified(&mut response);
        assert_eq!(
            response.unsupported_semantics,
            ["runtime_dispatch_unverified"]
        );
    }
}
