//! Owned retrieval product domain types and query seam.

mod dynamic_boundaries;
pub mod evaluation;
pub mod fusion;
pub mod graph_evidence;
pub mod profile;
pub mod semantic;
pub mod smart_context;

pub use profile::RetrievalProfile;

use crate::profile::Ranking;
use crate::semantic::{
    cached_vector_index, generation_fragment, read_vector_rows, runtime_for, similar_node_ids,
    write_generation_vectors, EmbeddingBlock, EmbeddingIdentity, SemanticRuntime, VectorReuse,
};
use fs2::FileExt;
use ignore::{WalkBuilder, WalkState};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::future::Future;
use std::io::Read;
use std::path::{Component, Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tokensave::context::ContextBuilder;
use tokensave::db::Database;
use tokensave::extraction::{CSharpExtractor, PythonExtractor, RustExtractor};
use tokensave::resolution::ReferenceResolver;
use tokensave::types::{
    BuildContextOptions, Edge, EdgeKind, ExecutableBodyDocument, ExtractionResult, FileKind,
    FileRecord, Node, NodeKind, ResolvedRef, UnresolvedRef,
};

const SCHEMA_VERSION: u32 = 1;
const CONTEXT_RESPONSE_SCHEMA_VERSION: u32 = 2;
const GENERATION_SCHEMA_VERSION: u32 = 3;
// core-0.1.9-product.1: migrated vendored engine to tokensave-core 0.1.9 (c06311a).
const CSHARP_EXTRACTOR_VERSION: &str = "tokensave-csharp-tree-sitter@core-0.1.9-product.1";
const PYTHON_EXTRACTOR_VERSION: &str = "tokensave-python-tree-sitter@core-0.1.9-product.1";
const RUST_EXTRACTOR_VERSION: &str = "tokensave-rust-tree-sitter@core-0.1.9-product.1";
const SUPPORTED_EXTRACTOR_VERSIONS: [&str; 3] = [
    CSHARP_EXTRACTOR_VERSION,
    PYTHON_EXTRACTOR_VERSION,
    RUST_EXTRACTOR_VERSION,
];
const MAX_SOURCE_FILES: usize = 100_000;
const MAX_SOURCE_FILE_BYTES: u64 = 4 * 1024 * 1024;
const MAX_TOTAL_SOURCE_BYTES: u64 = 256 * 1024 * 1024;
const MAX_MANIFEST_BYTES: u64 = 32 * 1024 * 1024;
const MAX_FILE_PART_BYTES: u64 = 64 * 1024 * 1024;
const MAX_TOTAL_FILE_PART_BYTES: u64 = 1024 * 1024 * 1024;
const MAX_INDEX_DATABASE_BYTES: u64 = 1024 * 1024 * 1024;
const STAGING_GENERATION_PREFIX: &str = "staging-";
const STAGING_GENERATION_SUFFIX_LEN: usize = 6;
const PART_SWEEP_MIN_AGE: Duration = Duration::from_secs(3600);
const MAX_GRAPH_FACTS: usize = 5_000_000;
const MAX_WARNINGS: usize = 64;
const MAX_INTERNAL_RELATION_RESULTS: usize = 10_000;
const MAX_INTERNAL_RELATION_BYTES: usize = 16 * 1024 * 1024;
const CONTEXT_CANDIDATE_OVERFETCH_FACTOR: usize = 4;
const FIND_CANDIDATE_OVERFETCH_FACTOR: usize = 4;
const MAX_SEMANTIC_WORKER_OUTPUT_BYTES: usize = 16 * 1024 * 1024;
/// Output budget of each target in a batched callers request. A chain-link batch holds at most
/// eight targets, so the whole envelope stays well inside `MAX_SEMANTIC_WORKER_OUTPUT_BYTES`.
const MAX_BATCH_TARGET_OUTPUT_BYTES: usize = 1024 * 1024;
const CSHARP_SEMANTIC_PROTOCOL_VERSION: &str = "csharp-semantic.v1";
pub const MAX_CONTEXT_QUESTION_CHARS: usize = 8_192;
pub const MAX_CONTEXT_RESULTS: usize = 128;
pub const MAX_CONTEXT_RESPONSE_BYTES: usize = 1024 * 1024;
pub const MAX_IMPACT_SYMBOL_CHARS: usize = 4_096;
pub const MAX_IMPACT_RESULTS: usize = 128;
pub const MAX_IMPACT_RESPONSE_BYTES: usize = 1024 * 1024;

/// Execution control shared by nested operations, independently of query DTOs.
#[derive(Clone)]
pub struct RequestControl {
    deadline: Instant,
    cancelled: Arc<AtomicBool>,
}

tokio::task_local! {
    static REQUEST_CONTROL: RequestControl;
}

impl RequestControl {
    pub fn new(deadline: Instant) -> Self {
        Self {
            deadline,
            cancelled: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
    }

    pub fn current() -> Option<Self> {
        REQUEST_CONTROL.try_with(Clone::clone).ok()
    }

    pub fn check(&self) -> Result<(), RetrievalError> {
        if self.cancelled.load(Ordering::Acquire) {
            Err(RetrievalError::RequestCancelled)
        } else if Instant::now() >= self.deadline {
            Err(RetrievalError::RequestTimeout)
        } else {
            Ok(())
        }
    }

    pub fn check_current() -> Result<(), RetrievalError> {
        // ponytail: native calls finish before the next checkpoint; chunk them if that latency matters.
        REQUEST_CONTROL
            .try_with(|control| {
                if control.cancelled.load(Ordering::Acquire) {
                    Err(RetrievalError::RequestCancelled)
                } else if Instant::now() >= control.deadline {
                    Err(RetrievalError::RequestTimeout)
                } else {
                    Ok(())
                }
            })
            .unwrap_or(Ok(()))
    }

    pub async fn scope<F: Future>(&self, future: F) -> F::Output {
        REQUEST_CONTROL.scope(self.clone(), future).await
    }

    pub fn scope_blocking<F: FnOnce() -> R, R>(&self, work: F) -> R {
        // Async work inside this scope must stay on the calling thread (current-thread runtime).
        REQUEST_CONTROL.sync_scope(self.clone(), work)
    }
}

/// Opt-in phase profiler for index publication (`SYMBOLGRAPH_INDEX_PROFILE=1`).
struct IndexProfiler {
    enabled: bool,
    started: Instant,
    last: Instant,
}

impl IndexProfiler {
    fn new() -> Self {
        static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        let enabled = *ENABLED.get_or_init(|| {
            std::env::var_os("SYMBOLGRAPH_INDEX_PROFILE").is_some_and(|v| !v.is_empty())
        });
        let now = Instant::now();
        Self {
            enabled,
            started: now,
            last: now,
        }
    }

    fn mark(&mut self, phase: &str) {
        if !self.enabled {
            return;
        }
        let now = Instant::now();
        eprintln!(
            "[index-profile] phase={phase} ms={:.1} total_ms={:.1}",
            now.duration_since(self.last).as_secs_f64() * 1000.0,
            now.duration_since(self.started).as_secs_f64() * 1000.0
        );
        self.last = now;
    }

    fn kv(&self, key: &str, value: impl std::fmt::Display) {
        if self.enabled {
            eprintln!("[index-profile] {key}={value}");
        }
    }
}

/// Per-query execution options (ADR 0024). Default is strict fail-closed.
#[derive(Debug, Clone, Copy, Default)]
pub struct QueryOptions {
    /// When true, serve the latest compatible published generation with
    /// `index_stale_served` and `dirty_files` warnings instead of returning
    /// `RetrievalError::StaleIndex`.
    pub allow_stale: bool,
}

const MAX_DIRTY_FILES_REPORTED: usize = 20;
const FLOW_TRACE_MAX_DEPTH: usize = 4;
const FLOW_TRACE_MAX_VISITED: usize = 200;
const FLOW_TRACE_MAX_PATHS: usize = 3;
const INTRA_FILE_GLUE_CAP: usize = 16;
const MAX_DYNAMIC_BOUNDARY_WARNINGS: usize = 3;

// Request-scoped generation memo (ADR 0017) and stale-serving flag (ADR 0024).
tokio::task_local! {
    static GENERATION_MEMO: std::cell::RefCell<GenerationMemo>;
    static ALLOW_STALE: bool;
}

fn allow_stale_active() -> bool {
    ALLOW_STALE.try_with(|flag| *flag).unwrap_or(false)
}

async fn with_query_options<T, F>(options: QueryOptions, run: F) -> Result<T, RetrievalError>
where
    F: Future<Output = Result<T, RetrievalError>>,
{
    if ALLOW_STALE.try_with(|_| ()).is_ok() {
        return Box::pin(run).await;
    }
    ALLOW_STALE.scope(options.allow_stale, Box::pin(run)).await
}

/// Runs one composed persisted request inside a request-scoped generation memo (ADR 0017).
///
/// The outermost call pins fingerprints and database digests for every nested stage, then runs the
/// one end-of-request re-check against fresh fingerprints. Nested calls join the outer memo and
/// leave the re-check to it.
async fn with_request_generation_memo<T, F>(run: F) -> Result<T, RetrievalError>
where
    F: Future<Output = Result<T, RetrievalError>>,
{
    if GENERATION_MEMO.try_with(|_| ()).is_ok() {
        return run.await;
    }
    GENERATION_MEMO
        .scope(std::cell::RefCell::new(GenerationMemo::default()), async {
            let response = run.await?;
            if !allow_stale_active() {
                let pinned = GENERATION_MEMO.with(|memo| memo.borrow().fingerprints.clone());
                for pin in pinned {
                    let current = fingerprint_repository_uncached(
                        &pin.repository,
                        Some(&pin.fingerprint.repository_identity),
                        pin.embedding.as_ref(),
                    )?;
                    if current.repository_identity != pin.fingerprint.repository_identity
                        || current.generation != pin.fingerprint.generation
                    {
                        return Err(RetrievalError::StaleIndex);
                    }
                }
            }
            Ok(response)
        })
        .await
}

#[derive(Default)]
struct GenerationMemo {
    fingerprints: Vec<PinnedFingerprint>,
    database_digests: Vec<(PathBuf, String)>,
}

#[derive(Clone)]
struct PinnedFingerprint {
    repository: PathBuf,
    identity_override: Option<String>,
    embedding: Option<EmbeddingIdentity>,
    fingerprint: RepositoryFingerprint,
}

#[derive(Debug, Error)]
pub enum RetrievalError {
    #[error(transparent)]
    Semantic(#[from] crate::semantic::SemanticError),
    #[error("repository does not exist or is not a directory")]
    InvalidRepository,
    #[error("query is empty or exceeds supported bounds")]
    InvalidQuery,
    #[error("symbol identity is ambiguous")]
    AmbiguousSymbol,
    #[error("failed to canonicalize repository: {0}")]
    Canonicalize(#[source] std::io::Error),
    #[error("failed to read source file: {0}")]
    ReadSource(#[source] std::io::Error),
    #[error("response budget is too small to include required metadata")]
    ResponseBudgetTooSmall,
    #[error("failed to serialize response: {0}")]
    Serialize(#[from] serde_json::Error),
    #[error("inherited engine failed: {0}")]
    Engine(#[from] tokensave::errors::TokenSaveError),
    #[error("failed to create temporary engine state: {0}")]
    TemporaryState(#[source] std::io::Error),
    #[error("relationship depth {0} is not supported; direct depth 1 or bounded two-hop depth 2 is available")]
    UnsupportedRelationshipDepth(usize),
    #[error("C# semantic worker is unavailable")]
    SemanticWorkerUnavailable,
    #[error("C# semantic worker returned an invalid response")]
    SemanticWorkerProtocol,
    #[error("C# semantic worker exceeded its deadline")]
    SemanticWorkerTimeout,
    #[error("request exceeded its deadline")]
    RequestTimeout,
    #[error("request was cancelled")]
    RequestCancelled,
    #[error("no published index matches this repository")]
    MissingIndex,
    #[error("the published index does not match the current repository state")]
    StaleIndex,
    #[error("another writer is publishing this repository index")]
    WriterLockConflict,
    #[error("external index state is invalid")]
    InvalidStateDirectory,
    #[error("failed to access external index state during {operation}")]
    StateIo {
        operation: &'static str,
        #[source]
        source: std::io::Error,
    },
    #[error("published index metadata is corrupt")]
    CorruptManifest,
    #[error("index exceeds the {limit} limit ({observed} > {max}); raise the limit in retrieval-core and reindex")]
    IndexLimitExceeded {
        limit: &'static str,
        observed: u64,
        max: u64,
    },
    #[error("published index generation requires an explicit full reindex")]
    IndexMigrationRequired,
}

impl RetrievalError {
    /// Concrete reindex command for index-state errors (missing, stale, or
    /// migration-required index). `None` for every other error class. The
    /// command names the running binary so the CLI and the MCP server both
    /// surface a verbatim, actionable remedy.
    pub fn reindex_remediation(&self, repository: &Path, state_dir: &Path) -> Option<String> {
        match self {
            RetrievalError::MissingIndex
            | RetrievalError::StaleIndex
            | RetrievalError::IndexMigrationRequired => {
                let binary = std::env::current_exe()
                    .ok()
                    .and_then(|path| {
                        path.file_name()
                            .map(|name| name.to_string_lossy().into_owned())
                    })
                    .unwrap_or_else(|| "symbolgraph".to_owned());
                Some(format!(
                    "reindex with: `{binary} index {} --state-dir {}`",
                    repository.display(),
                    state_dir.display()
                ))
            }
            _ => None,
        }
    }
}

#[cfg(test)]
mod index_limit_tests {
    use super::*;

    #[test]
    fn exceeding_a_cap_reports_the_cap_not_corruption() {
        let error = ensure_within_limit("total_file_part_bytes", 11, 10)
            .expect_err("observed above the cap must be rejected");
        assert!(
            matches!(
                error,
                RetrievalError::IndexLimitExceeded {
                    limit: "total_file_part_bytes",
                    observed: 11,
                    max: 10,
                }
            ),
            "{error:?}"
        );
        let message = error.to_string();
        assert!(message.contains("total_file_part_bytes"), "{message}");
        assert!(message.contains("11 > 10"), "{message}");
        assert!(!message.contains("corrupt"), "{message}");
    }

    #[test]
    fn a_value_at_the_cap_is_accepted() {
        ensure_within_limit("index_database_bytes", 10, 10).expect("equal to cap is allowed");
    }

    /// Regression: a 2,440-file reference repository produced 268,883,208
    /// part bytes and a 456,007,680-byte database. The 256 MiB part cap
    /// rejected that publish as "published index metadata is corrupt".
    #[test]
    fn caps_admit_the_observed_large_index() {
        ensure_within_limit(
            "total_file_part_bytes",
            268_883_208,
            MAX_TOTAL_FILE_PART_BYTES,
        )
        .expect("observed part bytes fit under the cap");
        ensure_within_limit(
            "index_database_bytes",
            456_007_680,
            MAX_INDEX_DATABASE_BYTES,
        )
        .expect("observed database size fits under the cap");
    }
}

#[cfg(test)]
mod generation_pruning_tests {
    use super::*;

    fn publish_revisions(repository: &Path, state_dir: &Path, count: usize) -> Vec<String> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        (0..count)
            .map(|revision| {
                fs::write(
                    repository.join("Widget.cs"),
                    format!("public sealed class Widget{revision} {{}}"),
                )
                .expect("source content");
                runtime
                    .block_on(publish_index(&IndexRequest {
                        repository: repository.to_path_buf(),
                        state_dir: state_dir.to_path_buf(),
                    }))
                    .expect("published generation")
                    .index
                    .generation
            })
            .collect()
    }

    fn generation_names(state_dir: &Path, repository: &Path) -> HashSet<String> {
        let generations = repository_state_root(state_dir, repository)
            .expect("repository state path")
            .join("generations");
        fs::read_dir(generations)
            .expect("generation root")
            .map(|entry| {
                entry
                    .expect("entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .collect()
    }

    fn retention(max_outside_grace: usize, reader_grace_ms: u64) -> GenerationRetention {
        GenerationRetention {
            max_outside_grace,
            reader_grace_ms,
            pin_ttl_ms: 14 * 24 * 3600 * 1000,
        }
    }

    #[test]
    fn recent_generations_survive_for_readers_then_only_the_newest_remains() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        let published = publish_revisions(&repository, &state_dir, 4);
        assert_eq!(published.iter().collect::<HashSet<_>>().len(), 4);
        // Default grace keeps every superseded generation a reader may still hold.
        assert_eq!(generation_names(&state_dir, &repository).len(), 4);

        let state = repository_state_root(&state_dir, &repository).expect("state root");
        // The only pin is the checkout's newest generation; with no grace the rest go.
        let removed =
            prune_old_generations(&state, &published[3], &retention(1, 0), unix_time_ms());
        assert_eq!(removed, 3);
        let expected: HashSet<String> = [published[3].clone()].into();
        assert_eq!(generation_names(&state_dir, &repository), expected);

        let status = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime")
            .block_on(repo_status(&StatusRequest {
                repository,
                state_dir,
            }))
            .expect("status after pruning");
        assert!(status.ready && !status.stale);
    }

    #[test]
    fn unchanged_update_caps_old_generations_even_with_live_pins() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        let published = publish_revisions(&repository, &state_dir, 7);
        let state = repository_state_root(&state_dir, &repository).expect("state root");
        for (revision, generation) in published.iter().take(5).enumerate() {
            let directory = state.join("generations").join(generation);
            let mut manifest = read_generation_manifest(&directory).expect("manifest");
            manifest.published_at_unix_ms = revision as u64 + 1;
            fs::write(
                directory.join("manifest.json"),
                serde_json::to_vec(&manifest).expect("serialize manifest"),
            )
            .expect("age generation beyond reader grace");
            if revision < 4 {
                let worktree = temp.path().join(format!("worktree-{revision}"));
                fs::create_dir(&worktree).expect("live checkout");
                record_worktree_pin(&state, &worktree, generation);
            }
        }

        let update = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime")
            .block_on(update_index(&UpdateRequest {
                repository: repository.clone(),
                state_dir: state_dir.clone(),
            }))
            .expect("unchanged update");
        assert!(!update.published);
        let expected = [1, 2, 3, 5, 6]
            .into_iter()
            .map(|revision| published[revision].clone())
            .collect();
        assert_eq!(
            generation_names(&state_dir, &repository),
            expected,
            "keep three older pinned generations and both recent generations"
        );
    }

    #[test]
    fn a_live_worktree_pin_is_preferred_and_removed_when_the_worktree_goes() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let other = temp.path().join("other-worktree");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        fs::create_dir(&other).expect("other worktree");
        let published = publish_revisions(&repository, &state_dir, 3);
        let state = repository_state_root(&state_dir, &repository).expect("state root");
        record_worktree_pin(&state, &other, &published[0]);

        let removed =
            prune_old_generations(&state, &published[2], &retention(2, 0), unix_time_ms());
        assert_eq!(removed, 1, "only the unpinned middle generation is removed");
        let expected: HashSet<String> = [published[0].clone(), published[2].clone()].into();
        assert_eq!(generation_names(&state_dir, &repository), expected);

        let pin = worktree_pin_path(&state, &other.canonicalize().expect("canonical worktree"));
        fs::remove_dir(&other).expect("worktree removed");
        prune_old_generations(&state, &published[2], &retention(2, 0), unix_time_ms());
        assert!(!pin.exists());
    }

    #[test]
    fn an_expired_pin_does_not_protect_its_generation() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        let published = publish_revisions(&repository, &state_dir, 3);
        let state = repository_state_root(&state_dir, &repository).expect("state root");
        record_worktree_pin(&state, &repository, &published[0]);
        let far_future = unix_time_ms() + 15 * 24 * 3600 * 1000;
        prune_old_generations(&state, &published[2], &retention(2, 0), far_future);
        assert_eq!(
            generation_names(&state_dir, &repository),
            [published[1].clone(), published[2].clone()].into()
        );
    }

    #[cfg(unix)]
    #[test]
    fn identical_parts_are_stored_once_and_swept_after_their_generations_go() {
        use std::os::unix::fs::MetadataExt;
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        fs::write(
            repository.join("Stable.cs"),
            "public sealed class Stable {}",
        )
        .expect("stable");
        let published = publish_revisions(&repository, &state_dir, 3);
        let state = repository_state_root(&state_dir, &repository).expect("state root");
        let store = part_store_root(&state_dir);

        let stable_part = |generation: &str| {
            let manifest = read_generation_manifest(&state.join("generations").join(generation))
                .expect("manifest");
            let descriptor = manifest
                .file_parts
                .iter()
                .find(|descriptor| descriptor.path == "Stable.cs")
                .expect("stable descriptor")
                .clone();
            file_part_path(
                &state.join("generations").join(generation).join("parts"),
                &descriptor.path,
            )
        };
        let first = fs::metadata(stable_part(&published[0])).expect("first part");
        let last = fs::metadata(stable_part(&published[2])).expect("last part");
        assert_eq!(
            first.ino(),
            last.ino(),
            "unchanged part is one inode across generations"
        );
        assert_eq!(first.nlink(), 4, "store entry plus one link per generation");

        // Nothing is swept while generations still link the parts, however old.
        assert_eq!(sweep_part_store(&store, Duration::ZERO), 0);
        prune_old_generations(&state, &published[2], &retention(1, 0), unix_time_ms());
        assert_eq!(
            fs::metadata(stable_part(&published[2]))
                .expect("part")
                .nlink(),
            2
        );
        // Widget parts of pruned generations are now only linked from the store.
        assert!(sweep_part_store(&store, Duration::ZERO) >= 2);
        assert_eq!(
            sweep_part_store(&store, Duration::from_secs(3600)),
            0,
            "recent files are kept"
        );
        let status = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime")
            .block_on(repo_status(&StatusRequest {
                repository,
                state_dir,
            }))
            .expect("status after sweep");
        assert!(status.ready);
    }
}

#[cfg(test)]
mod published_database_shape_tests {
    use super::*;

    #[tokio::test]
    async fn published_database_omits_write_only_indexes_and_still_answers_queries() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        fs::write(
            repository.join("Widget.cs"),
            "public sealed class Widget { public void Run() { Missing.Call(); } }",
        )
        .expect("source");
        let published = publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("published generation");
        assert!(
            published.unresolved_reference_count > 0,
            "fixture needs unresolved refs"
        );

        let generation_dir = repository_state_root(&state_dir, &repository)
            .expect("state root")
            .join("generations")
            .join(&published.index.generation);
        let database = Database::open_read_only(&generation_dir.join("index.db"))
            .await
            .expect("open published database");
        let mut rows = database
            .conn()
            .query(
                "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'unresolved_refs'",
                (),
            )
            .await
            .expect("index listing");
        let mut leftover = Vec::new();
        while let Some(row) = rows.next().await.expect("row") {
            leftover.push(row.get::<String>(0).expect("name"));
        }
        assert!(
            leftover.is_empty(),
            "write-only indexes remain: {leftover:?}"
        );
        drop(rows);
        drop(database);

        let status = repo_status(&StatusRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("status");
        assert!(status.ready && !status.stale);
        let found = find_persisted(
            &FindRequest {
                repository,
                query: "Widget".to_owned(),
                limit: 5,
                max_bytes: 64 * 1024,
            },
            &state_dir,
        )
        .await
        .expect("find on shrunken database");
        assert!(found.results.iter().any(|result| result.name == "Widget"));
    }
}

#[cfg(test)]
mod reindex_remediation_tests {
    use super::*;

    #[test]
    fn index_state_errors_name_the_reindex_command() {
        let repository = std::path::Path::new("/repos/demo");
        let state_dir = std::path::Path::new("/state/demo");
        for error in [
            RetrievalError::MissingIndex,
            RetrievalError::StaleIndex,
            RetrievalError::IndexMigrationRequired,
        ] {
            let remedy = error
                .reindex_remediation(repository, state_dir)
                .expect("index-state errors must carry a reindex command");
            assert!(remedy.contains("index /repos/demo"), "{remedy}");
            assert!(remedy.contains("--state-dir /state/demo"), "{remedy}");
        }
    }

    #[test]
    fn other_error_classes_carry_no_reindex_command() {
        let repository = std::path::Path::new("/repos/demo");
        let state_dir = std::path::Path::new("/state/demo");
        assert_eq!(
            RetrievalError::AmbiguousSymbol.reindex_remediation(repository, state_dir),
            None
        );
        assert_eq!(
            RetrievalError::WriterLockConflict.reindex_remediation(repository, state_dir),
            None
        );
    }
}

#[derive(Debug, Clone)]
pub struct FindRequest {
    pub repository: PathBuf,
    pub query: String,
    pub limit: usize,
    pub max_bytes: usize,
}

#[derive(Debug, Clone)]
pub struct RelationshipsRequest {
    pub repository: PathBuf,
    pub symbol: String,
    /// Exact-candidate selector from a prior code_find result. When present
    /// it pins the queried symbol to one node, bypassing canonical-name
    /// ambiguity (upstream #646 pattern: search, choose id, retrieve).
    pub symbol_id: Option<String>,
    pub kind: RelationshipQueryKind,
    pub depth: usize,
    pub limit: usize,
    pub max_bytes: usize,
}

#[derive(Debug, Clone)]
pub struct TestsRequest {
    pub repository: PathBuf,
    pub symbol: String,
    pub limit: usize,
    pub max_bytes: usize,
}

#[derive(Debug, Clone)]
pub struct ContextRequest {
    pub repository: PathBuf,
    pub question: String,
    pub limit: usize,
    pub max_bytes: usize,
    pub detail: ContextDetail,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ContextDetail {
    Compact,
    Expanded,
}

impl ContextDetail {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Compact => "compact",
            Self::Expanded => "expanded",
        }
    }
}

#[derive(Debug, Clone)]
pub struct ImpactRequest {
    pub repository: PathBuf,
    pub symbol: String,
    pub depth: usize,
    pub limit: usize,
    pub max_bytes: usize,
}

#[derive(Debug, Clone)]
pub struct IndexRequest {
    pub repository: PathBuf,
    pub state_dir: PathBuf,
}

#[derive(Debug, Clone)]
pub struct StatusRequest {
    pub repository: PathBuf,
    pub state_dir: PathBuf,
}

#[derive(Debug, Clone)]
pub struct UpdateRequest {
    pub repository: PathBuf,
    pub state_dir: PathBuf,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelationshipQueryKind {
    Callers,
    Callees,
    Implementations,
    References,
}

impl RelationshipQueryKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Callers => "callers",
            Self::Callees => "callees",
            Self::Implementations => "implementations",
            Self::References => "references",
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct FindResponse {
    pub schema_version: u32,
    pub query_id: String,
    pub index: IndexIdentity,
    pub results: Vec<FindResult>,
    pub result_count: usize,
    pub omitted_count: usize,
    pub truncated: bool,
    pub truncation_reason: Option<String>,
    pub timing: TimingBreakdown,
    pub warnings: Vec<String>,
    pub unsupported_semantics: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct RelationshipsResponse {
    pub schema_version: u32,
    pub query_id: String,
    pub index: IndexIdentity,
    pub results: Vec<RelationshipResult>,
    pub result_count: usize,
    pub omitted_count: usize,
    pub truncated: bool,
    pub truncation_reason: Option<String>,
    pub timing: TimingBreakdown,
    pub warnings: Vec<String>,
    pub unsupported_semantics: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TestsResponse {
    pub schema_version: u32,
    pub query_id: String,
    pub index: IndexIdentity,
    pub results: Vec<TestEvidence>,
    pub result_count: usize,
    pub omitted_count: usize,
    pub truncated: bool,
    pub truncation_reason: Option<String>,
    pub timing: TimingBreakdown,
    pub warnings: Vec<String>,
    pub unsupported_semantics: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ContextResponse {
    pub schema_version: u32,
    pub query_id: String,
    pub index: IndexIdentity,
    pub plan: Vec<ContextPlanStep>,
    pub evidence: Vec<ContextEvidence>,
    pub result_count: usize,
    pub omitted_count: usize,
    pub truncated: bool,
    pub truncation_reason: Option<String>,
    pub timing: TimingBreakdown,
    pub warnings: Vec<String>,
    pub unsupported_semantics: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ImpactResponse {
    pub schema_version: u32,
    pub query_id: String,
    pub index: IndexIdentity,
    pub analysis_scope: &'static str,
    pub baseline: Option<IndexIdentity>,
    pub results: Vec<ImpactResult>,
    pub result_count: usize,
    pub omitted_count: usize,
    pub truncated: bool,
    pub truncation_reason: Option<String>,
    pub timing: TimingBreakdown,
    pub warnings: Vec<String>,
    pub unsupported_semantics: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ImpactResult {
    pub affected: RelationshipSymbol,
    pub cause: RelationshipSymbol,
    pub impact_kind: &'static str,
    pub classification: &'static str,
    pub test_classification: Option<&'static str>,
    pub depth: usize,
    pub explanation: &'static str,
    pub hops: Vec<RelationshipResult>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ContextPlanStep {
    pub stage: &'static str,
    pub operation: &'static str,
    pub reason: &'static str,
    pub candidate_count: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct ContextEvidence {
    pub symbol: FindResult,
    pub reason: &'static str,
    pub snippet: SourceSnippet,
    pub provenance: RelationshipProvenance,
    pub relationship: Option<ContextRelationshipEvidence>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ContextRelationshipEvidence {
    pub relationship_kind: &'static str,
    pub target: RelationshipSymbol,
    pub resolution_kind: &'static str,
    pub confidence: &'static str,
    pub provenance: RelationshipProvenance,
}

#[derive(Debug, Clone, Serialize)]
pub struct SourceSnippet {
    pub start_line: u32,
    pub end_line: u32,
    pub text: String,
    pub truncated: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct IndexResponse {
    pub schema_version: u32,
    pub index: IndexIdentity,
    pub published: bool,
    pub indexed_file_count: usize,
    pub node_count: usize,
    pub edge_count: usize,
    pub unresolved_reference_count: usize,
    pub extractor_versions: Vec<String>,
    pub warnings: Vec<String>,
    pub timing: TimingBreakdown,
}

#[derive(Debug, Clone, Serialize)]
pub struct RepoStatusResponse {
    pub schema_version: u32,
    pub repository_identity: String,
    pub index: Option<IndexIdentity>,
    pub ready: bool,
    pub stale: bool,
    pub indexed_file_count: usize,
    pub extractor_versions: Vec<String>,
    pub unsupported_files: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct UpdateResponse {
    pub schema_version: u32,
    pub index: IndexIdentity,
    pub previous_generation: String,
    pub published: bool,
    pub indexed_file_count: usize,
    pub added_file_count: usize,
    pub changed_file_count: usize,
    pub deleted_file_count: usize,
    pub reused_file_count: usize,
    pub extracted_file_count: usize,
    pub node_count: usize,
    pub edge_count: usize,
    pub unresolved_reference_count: usize,
    pub extractor_versions: Vec<String>,
    pub warnings: Vec<String>,
    pub timing: TimingBreakdown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexIdentity {
    pub repository_identity: String,
    pub generation: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct FindResult {
    pub symbol_id: String,
    pub name: String,
    pub qualified_name: String,
    pub signature: Option<String>,
    pub kind: String,
    pub path: String,
    pub span: SourceSpan,
    pub language: &'static str,
    pub match_reason: &'static str,
    pub score_components: ScoreComponents,
}

#[derive(Debug, Clone, Serialize)]
pub struct RelationshipResult {
    pub source: RelationshipSymbol,
    pub target: RelationshipSymbol,
    pub relationship_kind: &'static str,
    pub direction: &'static str,
    pub depth: usize,
    pub resolution_kind: &'static str,
    pub confidence: &'static str,
    pub provenance: RelationshipProvenance,
    /// Internal depth-2 link metadata: the intermediate caller node and the
    /// depth-1 call-site span. Not part of the wire schema; used to
    /// explain impact hops.
    #[serde(skip)]
    pub intermediate: Option<(RelationshipSymbol, RelationshipProvenance)>,
}

#[derive(Debug, Clone, Serialize)]
pub struct RelationshipSymbol {
    pub symbol_id: String,
    pub qualified_name: String,
    pub path: String,
    pub span: SourceSpan,
}

#[derive(Debug, Clone, Serialize)]
pub struct RelationshipProvenance {
    pub path: String,
    pub span: SourceSpan,
    pub extractor: &'static str,
}

#[derive(Debug, Clone, Serialize)]
pub struct TestEvidence {
    pub test: RelationshipSymbol,
    pub target: RelationshipSymbol,
    pub evidence_kind: &'static str,
    pub resolution_kind: &'static str,
    pub confidence: &'static str,
    pub classification: &'static str,
    pub provenance: RelationshipProvenance,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceSpan {
    pub start_line: u32,
    pub start_column: u32,
    pub end_line: u32,
    pub end_column: u32,
}

#[derive(Debug, Clone, Serialize)]
pub struct ScoreComponents {
    pub exact_name: u16,
    pub qualified_name_suffix: u16,
    pub text_contains: u16,
}

#[derive(Debug, Clone, Serialize)]
pub struct TimingBreakdown {
    pub discovery_ms: u64,
    pub extraction_ms: u64,
    pub ranking_ms: u64,
    pub serialization_ms: u64,
    pub total_ms: u64,
}

/// A ranked pool entry captured for offline evaluation.
pub(crate) struct CapturedCandidate {
    pub(crate) result: FindResult,
    pub(crate) focused_query: Option<String>,
    pub(crate) sources: Vec<(String, usize)>,
    pub(crate) tier: &'static str,
}

#[derive(Debug)]
struct Candidate {
    node: Node,
    qualified_name: String,
    path: String,
    score: ScoreComponents,
    total_score: u16,
    match_reason: &'static str,
    /// Position in the shared ranker's final output. `Some(_)` marks a
    /// candidate that came from the persisted (database) pipeline, whose
    /// ordering is authoritative; `None` marks in-memory candidates that are
    /// ordered by the legacy total-score path.
    rank: Option<usize>,
}

#[derive(Debug)]
struct CachedRefResolution {
    resolved: Vec<tokensave::types::ResolvedRef>,
    unresolved_count: usize,
    ambiguous_count: usize,
}

#[derive(Debug, Clone)]
struct ParsedGenerationGraph {
    nodes: Arc<Vec<Node>>,
    edges: Arc<Vec<Edge>>,
    unresolved_refs: Arc<Vec<UnresolvedRef>>,
    omitted_hopeless_unresolved_count: usize,
    resolved_refs: Arc<std::sync::OnceLock<CachedRefResolution>>,
}

#[derive(Debug)]
struct ExtractedRepository {
    repository_identity: String,
    nodes: Arc<Vec<Node>>,
    edges: Arc<Vec<Edge>>,
    unresolved_refs: Arc<Vec<UnresolvedRef>>,
    omitted_hopeless_unresolved_count: usize,
    resolved_refs: Arc<std::sync::OnceLock<CachedRefResolution>>,

    reused_files: HashSet<String>,
    generation: String,
    discovery_ms: u64,
    extraction_ms: u64,
    warnings: Vec<String>,
    indexed_file_count: usize,
    file_parts: Vec<FilePart>,
    /// Optional per-part slices into `self.unresolved_refs`. When `Some`,
    /// `file_parts[i].unresolved_refs` is empty and its refs live in
    /// `self.unresolved_refs[ranges[i].clone()]` to avoid cloning every ref.
    unresolved_ref_ranges: Option<Vec<std::ops::Range<usize>>>,
    body_documents: Option<Vec<ExecutableBodyDocument>>,
}

#[derive(Debug, Clone)]
struct RepositoryFingerprint {
    repository_identity: String,
    generation: String,
    discovery_ms: u64,
    warnings: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct GenerationManifest {
    schema_version: u32,
    repository_identity: String,
    generation: String,
    indexed_file_count: usize,
    node_count: usize,
    edge_count: usize,
    unresolved_reference_count: usize,
    #[serde(default)]
    persisted_unresolved_reference_count: usize,
    #[serde(default)]
    omitted_hopeless_unresolved_count: usize,
    database_sha256: String,
    published_at_unix_ms: u64,
    extractor_versions: Vec<String>,
    warnings: Vec<String>,
    file_parts: Vec<FilePartDescriptor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    embedding: Option<EmbeddingBlock>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct FilePartDescriptor {
    path: String,
    content_sha256: Option<String>,
    size: Option<u64>,
    status: String,
    part_sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct FilePart {
    path: String,
    content_sha256: Option<String>,
    size: Option<u64>,
    status: String,
    warnings: Vec<String>,
    nodes: Vec<Node>,
    edges: Vec<Edge>,
    unresolved_refs: Vec<UnresolvedRef>,
}

#[derive(Debug, Default)]
struct FileDelta {
    added: usize,
    changed: usize,
    deleted: usize,
    reused: usize,
    extracted: usize,
}

#[derive(Debug)]
struct Discovery {
    files: Vec<PathBuf>,
    warnings: Vec<String>,
}

#[derive(Debug, Serialize)]
struct SemanticWorkerRequest<'a> {
    protocol_version: &'static str,
    repository_path: &'a Path,
    operation: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    qualified_interface_name: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    qualified_target_name: Option<&'a str>,
    max_results: usize,
    max_output_bytes: usize,
    timeout_ms: u64,
    /// Spec 004 US7: also return callers reaching the target through a mapped interface or
    /// base member. Omitted from the wire when false so baseline exchanges are unchanged.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    include_dispatch: bool,
    /// `compiler_call_fidelity`: the worker options below, omitted from the wire when off.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    implicit_usings: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    report_rejected_calls: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    candidate_calls: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    enclosing_member_callers: bool,
    /// Batched callers: one worker process answers each name, in request order. Omitted from the
    /// wire for single-target requests, so their exchanges are unchanged.
    #[serde(skip_serializing_if = "Option::is_none")]
    qualified_target_names: Option<&'a [String]>,
}

#[derive(Debug, Clone, Deserialize)]
struct SemanticWorkerResponse {
    protocol_version: String,
    ok: bool,
    operation: String,
    #[serde(default)]
    qualified_interface_name: Option<String>,
    #[serde(default)]
    qualified_target_name: Option<String>,
    #[serde(default)]
    implementations: Vec<SemanticImplementation>,
    #[serde(default)]
    callers: Vec<SemanticCall>,
    #[serde(default)]
    references: Vec<SemanticReference>,
    #[serde(default)]
    diagnostics: Vec<serde_json::Value>,
    #[serde(default)]
    partial_compilation: bool,
    #[serde(default)]
    truncated: bool,
    /// Same-named call sites the compiler bound to a different method.
    #[serde(default)]
    rejected_call_sites: Vec<SemanticCallSite>,
    /// Batched callers only: one bounded response per requested name, in request order.
    #[serde(default)]
    targets: Vec<SemanticWorkerResponse>,
}

#[derive(Debug, Clone, Deserialize)]
struct SemanticCallSite {
    relative_path: String,
    span: SourceSpan,
}

#[derive(Debug, Clone, Deserialize)]
struct SemanticImplementation {
    qualified_name: String,
    relative_path: String,
    span: SourceSpan,
    resolution_kind: String,
    confidence: String,
}

#[derive(Debug, Clone, Deserialize)]
struct SemanticCall {
    caller_qualified_name: String,
    target_qualified_name: String,
    caller_relative_path: String,
    caller_span: SourceSpan,
    call_site_relative_path: String,
    call_site_span: SourceSpan,
    resolution_kind: String,
    confidence: String,
    #[serde(default)]
    dispatch_via: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
struct SemanticReference {
    source_qualified_name: String,
    target_qualified_name: String,
    source_relative_path: String,
    source_span: SourceSpan,
    reference_relative_path: String,
    reference_span: SourceSpan,
    reference_kind: String,
    resolution_kind: String,
    confidence: String,
}

/// Publishes a generation for `profile`. Semantic sources add vector rows and a manifest `embedding` block.
pub async fn publish_index_with_profile(
    request: &IndexRequest,
    profile: &RetrievalProfile,
) -> Result<IndexResponse, RetrievalError> {
    publish_index_for(request, Some(profile)).await
}

pub async fn publish_index(request: &IndexRequest) -> Result<IndexResponse, RetrievalError> {
    publish_index_for(request, None).await
}

async fn publish_index_for(
    request: &IndexRequest,
    profile: Option<&RetrievalProfile>,
) -> Result<IndexResponse, RetrievalError> {
    RequestControl::check_current()?;
    if !request.repository.is_dir() {
        return Err(RetrievalError::InvalidRepository);
    }
    let state_dir = external_state_dir(&request.repository, &request.state_dir)?;
    let total_started = Instant::now();
    let repository_state = repository_state_root(&state_dir, &request.repository)?;
    let generations = repository_state.join("generations");
    fs::create_dir_all(&repository_state).map_err(|source| RetrievalError::StateIo {
        operation: "create_repository_state",
        source,
    })?;
    let _trim = MallocTrimGuard;
    let _writer_lock = WriterLock::acquire(&repository_state, &state_dir)?;
    let mut profiler = IndexProfiler::new();
    let latest_manifest = match latest_generation_manifest(&generations) {
        Ok(manifest) => manifest,
        Err(RetrievalError::IndexMigrationRequired) => None,
        Err(error) => return Err(error),
    };
    let embedding = match profile {
        Some(profile) => EmbeddingIdentity::for_config(&profile.semantic)?,
        None => None,
    };
    if let Some(manifest) = latest_manifest.as_ref() {
        let current = fingerprint_repository_with_embedding(
            &request.repository,
            Some(&manifest.repository_identity),
            embedding.as_ref(),
        )?;
        if current.repository_identity == manifest.repository_identity
            && current.generation == manifest.generation
        {
            ensure_current_extractor(manifest)?;
            let generation_dir = generations.join(&manifest.generation);
            validate_generation_database(&generation_dir, manifest).await?;
            validate_generation_part_metadata(&generation_dir, manifest)?;
            let current = fingerprint_repository_with_embedding(
                &request.repository,
                Some(&manifest.repository_identity),
                embedding.as_ref(),
            )?;
            if current.repository_identity == manifest.repository_identity
                && current.generation == manifest.generation
            {
                maintain_published_generations(
                    &repository_state,
                    &state_dir,
                    &request.repository,
                    &manifest.generation,
                );
                return Ok(reused_index_response(manifest, false, total_started));
            }
        }
    }
    let canonical_repository = request
        .repository
        .canonicalize()
        .map_err(RetrievalError::Canonicalize)?;
    let mut linked_fingerprint: Option<RepositoryFingerprint> = None;
    let _shared_writer = if find_git_root(&canonical_repository)
        .as_ref()
        .is_some_and(|root| is_linked_worktree(root))
    {
        let current = fingerprint_repository_with_embedding(
            &request.repository,
            latest_manifest
                .as_ref()
                .map(|manifest| manifest.repository_identity.as_str()),
            embedding.as_ref(),
        )?;
        let writer = acquire_shared_generation_writer(&state_dir, &current.repository_identity)?;
        if let Some(manifest) = reuse_sibling_generation(
            &request.repository,
            &state_dir,
            &repository_state,
            &current,
            embedding.as_ref(),
        )
        .await?
        {
            return Ok(reused_index_response(&manifest, true, total_started));
        }
        linked_fingerprint = Some(current);
        Some(writer)
    } else {
        None
    };
    // The latest generation (or newest compatible sibling checkout generation)
    // seeds this publish: its parts let unchanged files skip extraction, and its
    // vectors carry over only when the embedding identity matches.
    let (seed, identity_override) = match latest_manifest.as_ref() {
        Some(manifest) => {
            let with_vectors = embedding.is_some()
                && manifest.embedding.as_ref().map(|block| &block.identity) == embedding.as_ref();
            let seed = read_publish_seed(
                &generations.join(&manifest.generation),
                manifest,
                with_vectors,
            )
            .await?;
            (seed, Some(manifest.repository_identity.clone()))
        }
        None => {
            let current_identity = match linked_fingerprint.as_ref() {
                Some(fp) => fp.repository_identity.clone(),
                None => {
                    let canonical = request
                        .repository
                        .canonicalize()
                        .map_err(RetrievalError::Canonicalize)?;
                    if find_git_root(&canonical)
                        .as_ref()
                        .and_then(|root| read_git_origin(&root.join(".git")))
                        .is_some()
                    {
                        repository_identity(&canonical, &[])
                    } else {
                        let mut discovery = discover_source_files(&canonical);
                        discovery.files.sort();
                        repository_identity(&canonical, &discovery.files)
                    }
                }
            };
            match latest_sibling_generation(
                &state_dir,
                &repository_state,
                &current_identity,
                embedding.as_ref(),
            ) {
                Some((sibling_dir, sibling_manifest)) => {
                    let with_vectors = embedding.is_some()
                        && sibling_manifest
                            .embedding
                            .as_ref()
                            .map(|block| &block.identity)
                            == embedding.as_ref();
                    let seed =
                        read_publish_seed(&sibling_dir, &sibling_manifest, with_vectors).await?;
                    (seed, Some(sibling_manifest.repository_identity))
                }
                None => (None, None),
            }
        }
    };
    let runtime = match profile {
        Some(profile) => runtime_for(&profile.semantic)?,
        None => None,
    };
    let extracted = extract_repository_with_reuse(
        &request.repository,
        seed.as_ref().map(|seed| &seed.parts),
        identity_override.as_deref(),
        embedding.as_ref(),
    )?
    .0;
    profiler.mark("extract");
    let reuse = VectorReuse {
        previous: seed.map(|seed| seed.vectors).unwrap_or_default(),
        reused_paths: extracted.reused_files.clone(),
    };
    publish_extracted_repository_profiled(
        &request.repository,
        &state_dir,
        extracted,
        total_started,
        runtime.as_ref(),
        &reuse,
        None,
        &mut profiler,
    )
    .await
}

fn reused_index_response(
    manifest: &GenerationManifest,
    published: bool,
    started: Instant,
) -> IndexResponse {
    IndexResponse {
        schema_version: SCHEMA_VERSION,
        index: IndexIdentity {
            repository_identity: manifest.repository_identity.clone(),
            generation: manifest.generation.clone(),
        },
        published,
        indexed_file_count: manifest.indexed_file_count,
        node_count: manifest.node_count,
        edge_count: manifest.edge_count,
        unresolved_reference_count: manifest.unresolved_reference_count,
        extractor_versions: manifest.extractor_versions.clone(),
        warnings: manifest.warnings.clone(),
        timing: TimingBreakdown {
            discovery_ms: 0,
            extraction_ms: 0,
            ranking_ms: 0,
            serialization_ms: 0,
            total_ms: elapsed_ms(started),
        },
    }
}

fn acquire_shared_generation_writer(
    state_dir: &Path,
    identity: &str,
) -> Result<WriterLock, RetrievalError> {
    let root = state_dir
        .join("objects")
        .join("generation-writers")
        .join(digest_text(identity));
    fs::create_dir_all(&root).map_err(|source| RetrievalError::StateIo {
        operation: "create_shared_generation_writer",
        source,
    })?;
    WriterLock::acquire(&root, state_dir)
}

/// Returns the newest valid generation published under any sibling checkout
/// sharing `repository_identity` (excluding `repository_state`). Used for
/// non-strict query fallback while the current checkout indexes and for
/// incremental publish seeding across linked worktrees.
fn latest_sibling_generation(
    state_dir: &Path,
    repository_state: &Path,
    repository_identity: &str,
    embedding: Option<&EmbeddingIdentity>,
) -> Option<(PathBuf, GenerationManifest)> {
    let entries = fs::read_dir(state_dir.join("repositories")).ok()?;
    let mut best: Option<(u64, String, PathBuf, GenerationManifest)> = None;
    for entry in entries.flatten() {
        let sibling_repo = entry.path();
        if sibling_repo == repository_state || !entry.file_type().is_ok_and(|kind| kind.is_dir()) {
            continue;
        }
        let sibling_gens = sibling_repo.join("generations");
        let Ok(Some(manifest)) = latest_generation_manifest(&sibling_gens) else {
            continue;
        };
        if manifest.repository_identity != repository_identity
            || ensure_current_extractor(&manifest).is_err()
        {
            continue;
        }
        if embedding.is_some()
            && manifest.embedding.as_ref().map(|block| &block.identity) != embedding
        {
            continue;
        }
        let sibling_dir = sibling_gens.join(&manifest.generation);
        let db_path = sibling_dir.join("index.db");
        if !db_path.is_file() || ensure_no_database_wal_frames(&db_path).is_err() {
            continue;
        }
        let key = (
            manifest.published_at_unix_ms,
            manifest.generation.clone(),
            sibling_dir.clone(),
        );
        let replace = match best.as_ref() {
            None => true,
            Some((best_ts, best_gen, best_dir, _)) => {
                (&key.0, &key.1, &key.2) > (best_ts, best_gen, best_dir)
            }
        };
        if replace {
            best = Some((key.0, key.1, key.2, manifest));
        }
    }
    best.map(|(_, _, dir, manifest)| (dir, manifest))
}

async fn reuse_sibling_generation(
    repository: &Path,
    state_dir: &Path,
    repository_state: &Path,
    fingerprint: &RepositoryFingerprint,
    embedding: Option<&EmbeddingIdentity>,
) -> Result<Option<GenerationManifest>, RetrievalError> {
    let generations = repository_state.join("generations");
    let target = generations.join(&fingerprint.generation);
    if target.exists() {
        return Ok(None);
    }
    let io = |operation| move |source| RetrievalError::StateIo { operation, source };
    let entries =
        fs::read_dir(state_dir.join("repositories")).map_err(io("read_repository_states"))?;
    // shortcut: exact generation only, including the Git HEAD marker; sharing across branch ref names requires a separate content key.
    for entry in entries.flatten() {
        RequestControl::check_current()?;
        if entry.path() == repository_state || !entry.file_type().is_ok_and(|kind| kind.is_dir()) {
            continue;
        }
        let sibling = entry
            .path()
            .join("generations")
            .join(&fingerprint.generation);
        let Ok(mut manifest) = read_generation_manifest(&sibling) else {
            continue;
        };
        if manifest.repository_identity != fingerprint.repository_identity
            || manifest.generation != fingerprint.generation
            || manifest.embedding.as_ref().map(|block| &block.identity) != embedding
            || ensure_current_extractor(&manifest).is_err()
        {
            continue;
        }
        let db_path = sibling.join("index.db");
        if !fs::symlink_metadata(&db_path)
            .is_ok_and(|metadata| metadata.is_file() && metadata.len() <= MAX_INDEX_DATABASE_BYTES)
            || ensure_no_database_wal_frames(&db_path).is_err()
        {
            continue;
        }
        fs::create_dir_all(&generations).map_err(io("create_generation_root"))?;
        let staging = tempfile::Builder::new()
            .prefix(STAGING_GENERATION_PREFIX)
            .rand_bytes(STAGING_GENERATION_SUFFIX_LEN)
            .tempdir_in(repository_state)
            .map_err(io("create_staging_generation"))?;
        let copied = (|| -> Result<(), RetrievalError> {
            fs::copy(&db_path, staging.path().join("index.db"))
                .map_err(io("copy_cached_database"))?;
            let parts = staging.path().join("parts");
            let sibling_parts = sibling.join("parts");
            fs::create_dir(&parts).map_err(io("create_file_parts"))?;
            for part in &manifest.file_parts {
                RequestControl::check_current()?;
                let source = file_part_path(&sibling_parts, &part.path);
                let meta =
                    fs::symlink_metadata(&source).map_err(io("read_cached_part_metadata"))?;
                if !meta.is_file() || meta.len() > MAX_FILE_PART_BYTES {
                    return Err(RetrievalError::CorruptManifest);
                }
                let dest = file_part_path(&parts, &part.path);
                if fs::hard_link(&source, &dest).is_err() {
                    fs::copy(&source, &dest).map_err(io("copy_cached_part"))?;
                }
            }
            Ok(())
        })();
        match copied {
            Ok(()) => {}
            Err(RetrievalError::CorruptManifest) => continue,
            Err(RetrievalError::StateIo { source, .. })
                if source.kind() == std::io::ErrorKind::NotFound =>
            {
                continue;
            }
            Err(error) => return Err(error),
        }
        manifest.published_at_unix_ms = next_publication_time(&generations)?;
        fs::write(
            staging.path().join("manifest.json"),
            serde_json::to_vec_pretty(&manifest)?,
        )
        .map_err(io("write_generation_manifest"))?;
        match validate_generation(staging.path(), &manifest).await {
            Ok(()) => {}
            Err(error @ (RetrievalError::RequestTimeout | RetrievalError::RequestCancelled)) => {
                return Err(error);
            }
            Err(_) => continue,
        }
        let current = fingerprint_repository_with_embedding(
            repository,
            Some(&manifest.repository_identity),
            embedding,
        )?;
        if current.generation != fingerprint.generation {
            return Err(RetrievalError::StaleIndex);
        }
        RequestControl::check_current()?;
        fs::rename(staging.path(), target).map_err(io("publish_cached_generation"))?;
        maintain_published_generations(
            repository_state,
            state_dir,
            repository,
            &manifest.generation,
        );
        return Ok(Some(manifest));
    }
    Ok(None)
}

/// File parts, and vectors when the embedding identity matches, that seed the next publish.
struct PublishSeed {
    parts: HashMap<String, FilePart>,
    vectors: HashMap<String, Vec<u8>>,
}

/// Validates the latest generation as a publish seed. Any read failure yields `None`, so the publish
/// rebuilds from source as it did before seeding. Request timeouts and cancellation still propagate.
async fn read_publish_seed(
    generation_dir: &Path,
    manifest: &GenerationManifest,
    with_vectors: bool,
) -> Result<Option<PublishSeed>, RetrievalError> {
    let seed: Result<PublishSeed, RetrievalError> = async {
        ensure_current_extractor(manifest)?;
        let actual = read_generation_manifest(generation_dir)?;
        if !manifest_matches_expected(&actual, manifest) {
            return Err(RetrievalError::CorruptManifest);
        }
        let dir_for_parts = generation_dir.to_path_buf();
        let actual_for_parts = actual.clone();
        let parts_control = RequestControl::current();
        let parts_task = tokio::task::spawn_blocking(move || {
            read_generation_parts_with_control(
                &dir_for_parts,
                &actual_for_parts,
                parts_control.as_ref(),
            )
        });
        let vectors = if with_vectors {
            let (database, _, _) = validate_generation_database(generation_dir, &actual).await?;
            read_vector_rows(database.conn())
                .await?
                .into_iter()
                .collect()
        } else {
            HashMap::new()
        };
        let parts = parts_task
            .await
            .map_err(|_| RetrievalError::CorruptManifest)??;
        let parts = parts
            .into_iter()
            .map(|part| (part.path.clone(), part))
            .collect();
        Ok(PublishSeed { parts, vectors })
    }
    .await;
    match seed {
        Ok(seed) => Ok(Some(seed)),
        Err(error @ (RetrievalError::RequestTimeout | RetrievalError::RequestCancelled)) => {
            Err(error)
        }
        Err(_) => Ok(None),
    }
}

#[derive(Clone, Copy)]
struct IncrementalDeltaBase<'a> {
    previous_generation_dir: &'a Path,
    previous_manifest: &'a GenerationManifest,
    previous_parts: &'a HashMap<String, FilePart>,
}

struct PreviousPartsReuse {
    previous_parts_root: PathBuf,
    descriptors: HashMap<String, FilePartDescriptor>,
}

struct DeltaPlan {
    removed_paths: Vec<String>,
    modified_paths: Vec<String>,
    modified_path_set: HashSet<String>,
    is_pure_body_edit: bool,
    modified_node_ids: HashSet<String>,
}

const INCREMENTAL_DELTA_MAX_FILES: usize = 200;

fn clone_database_file(src: &Path, dst: &Path) -> Result<(), RetrievalError> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::io::AsRawFd;
        const FICLONE: libc::c_ulong = 0x4004_9409;
        let src_file = File::open(src).map_err(|source| RetrievalError::StateIo {
            operation: "open_previous_database_for_clone",
            source,
        })?;
        let dst_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(dst)
            .map_err(|source| RetrievalError::StateIo {
                operation: "create_staging_database_clone",
                source,
            })?;
        // SAFETY: Both descriptors are valid open files owned by this function.
        // `FICLONE` accepts the source fd as its argument and returns non-zero
        // without side effects on filesystems that do not support reflinks.
        let rc = unsafe { libc::ioctl(dst_file.as_raw_fd(), FICLONE as _, src_file.as_raw_fd()) };
        if rc == 0 {
            return Ok(());
        }
        drop(dst_file);
        let _ = fs::remove_file(dst);
    }
    fs::copy(src, dst).map_err(|source| RetrievalError::StateIo {
        operation: "copy_previous_database_for_staging",
        source,
    })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Ok(meta) = fs::metadata(dst) {
            let mut perms = meta.permissions();
            if perms.mode() & 0o200 == 0 {
                perms.set_mode(perms.mode() | 0o600);
                let _ = fs::set_permissions(dst, perms);
            }
        }
    }
    Ok(())
}

fn remove_sqlite_files(database_path: &Path) {
    let _ = fs::remove_file(database_path);
    for suffix in ["-wal", "-shm", "-journal"] {
        let mut path = database_path.as_os_str().to_os_string();
        path.push(suffix);
        let _ = fs::remove_file(PathBuf::from(path));
    }
}

fn build_delta_plan(
    previous_parts: &HashMap<String, FilePart>,
    current_parts: &[FilePart],
    staged_nodes: &[Node],
    new_parent_by_target: &HashMap<String, String>,
) -> DeltaPlan {
    let mut current_by_path: HashMap<&str, &FilePart> = HashMap::with_capacity(current_parts.len());
    let mut modified_paths: Vec<String> = Vec::new();
    let mut modified_path_set: HashSet<String> = HashSet::new();
    for part in current_parts {
        current_by_path.insert(part.path.as_str(), part);
        let changed = match previous_parts.get(part.path.as_str()) {
            Some(prev) => !same_file_part_input(prev, part),
            None => true,
        };
        if changed {
            modified_paths.push(part.path.clone());
            modified_path_set.insert(part.path.clone());
        }
    }
    let mut removed_paths: Vec<String> = Vec::new();
    for (path, prev) in previous_parts {
        let removed = match current_by_path.get(path.as_str()) {
            Some(curr) => !same_file_part_input(prev, curr),
            None => true,
        };
        if removed {
            removed_paths.push(path.clone());
        }
    }
    modified_paths.sort();
    removed_paths.sort();

    let is_pure_body_edit = !modified_paths.is_empty()
        && removed_paths == modified_paths
        && modified_paths.iter().all(|path| {
            let (Some(old_part), Some(new_part)) = (
                previous_parts.get(path.as_str()),
                current_by_path.get(path.as_str()).copied(),
            ) else {
                return false;
            };
            if old_part.status != "indexed" || new_part.status != "indexed" {
                return false;
            }
            if old_part.nodes.len() != new_part.nodes.len() {
                return false;
            }
            let old_node_ids: HashSet<&str> =
                old_part.nodes.iter().map(|n| n.id.as_str()).collect();
            let mut old_parents: HashMap<&str, &str> = HashMap::new();
            for edge in &old_part.edges {
                if edge.kind == EdgeKind::Contains {
                    // Cross-file Contains edges conservatively fall back to full edge replace.
                    if !old_node_ids.contains(edge.target.as_str()) {
                        return false;
                    }
                    if old_parents
                        .insert(edge.target.as_str(), edge.source.as_str())
                        .is_some()
                    {
                        return false;
                    }
                }
            }
            type ResolverNodeKey<'k> = (
                &'k str,
                &'k str,
                &'k str,
                &'k str,
                Option<&'k str>,
                &'k str,
                Option<&'k str>,
                u32,
            );
            let mut old_keys: Vec<ResolverNodeKey<'_>> = old_part
                .nodes
                .iter()
                .map(|n| {
                    (
                        n.id.as_str(),
                        n.name.as_str(),
                        n.qualified_name.as_str(),
                        n.kind.as_str(),
                        old_parents.get(n.id.as_str()).copied(),
                        n.visibility.as_str(),
                        n.signature.as_deref(),
                        n.start_line,
                    )
                })
                .collect();
            let mut new_keys: Vec<ResolverNodeKey<'_>> = new_part
                .nodes
                .iter()
                .map(|n| {
                    (
                        n.id.as_str(),
                        n.name.as_str(),
                        n.qualified_name.as_str(),
                        n.kind.as_str(),
                        new_parent_by_target.get(n.id.as_str()).map(String::as_str),
                        n.visibility.as_str(),
                        n.signature.as_deref(),
                        n.start_line,
                    )
                })
                .collect();
            old_keys.sort_unstable();
            new_keys.sort_unstable();
            old_keys == new_keys
        });

    let mut modified_node_ids: HashSet<String> = HashSet::new();
    if is_pure_body_edit {
        for path in &modified_paths {
            if let Some(part) = current_by_path.get(path.as_str()) {
                for node in &part.nodes {
                    modified_node_ids.insert(node.id.clone());
                }
            }
        }
        let _ = staged_nodes;
    }

    DeltaPlan {
        removed_paths,
        modified_paths,
        modified_path_set,
        is_pure_body_edit,
        modified_node_ids,
    }
}

async fn delete_by_paths_in(
    conn: &libsql::Connection,
    table: &str,
    column: &str,
    paths: &[String],
    operation: &'static str,
) -> Result<(), RetrievalError> {
    if paths.is_empty() {
        return Ok(());
    }
    let map_err = |e: libsql::Error| {
        RetrievalError::Engine(tokensave::errors::TokenSaveError::Database {
            message: format!("failed to delete from {table}: {e}"),
            operation: operation.to_string(),
        })
    };
    for chunk in paths.chunks(200) {
        let placeholders = (1..=chunk.len())
            .map(|i| format!("?{i}"))
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!("DELETE FROM {table} WHERE {column} IN ({placeholders})");
        let params: Vec<libsql::Value> = chunk
            .iter()
            .map(|p| libsql::Value::Text(p.clone()))
            .collect();
        conn.execute(&sql, params).await.map_err(map_err)?;
    }
    Ok(())
}

async fn delete_edges_by_sources(
    conn: &libsql::Connection,
    sources: &HashSet<String>,
) -> Result<(), RetrievalError> {
    if sources.is_empty() {
        return Ok(());
    }
    let map_err = |e: libsql::Error| {
        RetrievalError::Engine(tokensave::errors::TokenSaveError::Database {
            message: format!("failed to delete edges by source: {e}"),
            operation: "delta_delete_edges".to_string(),
        })
    };
    conn.execute("BEGIN IMMEDIATE", ()).await.map_err(map_err)?;
    let stmt = conn
        .prepare("DELETE FROM edges WHERE source = ?1")
        .await
        .map_err(map_err)?;
    let mut err: Option<libsql::Error> = None;
    for source in sources {
        if let Err(e) = stmt.execute([source.as_str()]).await {
            err = Some(e);
            break;
        }
        stmt.reset();
    }
    if let Some(e) = err {
        let _ = conn.execute("ROLLBACK", ()).await;
        return Err(map_err(e));
    }
    conn.execute("COMMIT", ()).await.map_err(map_err)?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn publish_extracted_repository_profiled(
    repository: &Path,
    state_dir: &Path,
    mut extracted: ExtractedRepository,
    total_started: Instant,
    runtime: Option<&SemanticRuntime>,
    reuse: &VectorReuse,
    delta_base: Option<IncrementalDeltaBase<'_>>,
    profiler: &mut IndexProfiler,
) -> Result<IndexResponse, RetrievalError> {
    let index = IndexIdentity {
        repository_identity: extracted.repository_identity.clone(),
        generation: extracted.generation.clone(),
    };
    let embedding = runtime.map(|runtime| &runtime.identity);
    let repository_state = repository_state_root(state_dir, repository)?;
    let generations = repository_state.join("generations");
    fs::create_dir_all(&generations).map_err(|source| RetrievalError::StateIo {
        operation: "create_generation_root",
        source,
    })?;
    let generation_dir = generations.join(&index.generation);
    // Pre-compute extractor_versions for the early `generation_dir.is_dir()` branch.
    let mut manifest = GenerationManifest {
        schema_version: GENERATION_SCHEMA_VERSION,
        repository_identity: index.repository_identity.clone(),
        generation: index.generation.clone(),
        indexed_file_count: extracted.indexed_file_count,
        node_count: extracted.nodes.len(),
        edge_count: extracted.edges.len(),
        unresolved_reference_count: extracted.unresolved_refs.len(),
        persisted_unresolved_reference_count: 0,
        omitted_hopeless_unresolved_count: 0,
        database_sha256: String::new(),
        published_at_unix_ms: next_publication_time(&generations)?,
        extractor_versions: extractor_versions_in_use(&extracted.file_parts),
        warnings: extracted.warnings.clone(),
        file_parts: Vec::new(),
        embedding: None,
    };
    let (published, extractor_versions) = if generation_dir.is_dir() {
        let existing = read_generation_manifest(&generation_dir)?;
        if existing.repository_identity != index.repository_identity
            || existing.generation != index.generation
        {
            return Err(RetrievalError::CorruptManifest);
        }
        ensure_current_extractor(&existing)?;
        validate_generation(&generation_dir, &existing).await?;
        let versions = extractor_versions_in_use(&extracted.file_parts);
        manifest = existing;
        (false, versions)
    } else {
        let staging = Arc::new(
            tempfile::Builder::new()
                .prefix(STAGING_GENERATION_PREFIX)
                .rand_bytes(STAGING_GENERATION_SUFFIX_LEN)
                .tempdir_in(&repository_state)
                .map_err(|source| RetrievalError::StateIo {
                    operation: "create_staging_generation",
                    source,
                })?,
        );
        let database_path = staging.path().join("index.db");
        let use_delta_db = delta_base.is_some() && runtime.is_none();
        let initial_database = if use_delta_db {
            None
        } else {
            Some(Database::initialize_for_staging(&database_path).await?)
        };
        profiler.mark("db_init");

        // Parity with tokensave's index_all/sync: resolve cross-file
        // references into persisted edges once every node is present, then
        // materialize the `files` and `executable_body_fts` tables.
        let node_ids: HashSet<&str> = extracted
            .nodes
            .iter()
            .map(|node| node.id.as_str())
            .collect();
        let resolver = ReferenceResolver::from_nodes(&extracted.nodes);
        let reused_ref_sites: HashSet<(&str, EdgeKind, Option<u32>)> =
            if extracted.reused_files.is_empty() {
                HashSet::new()
            } else {
                extracted
                    .unresolved_refs
                    .iter()
                    .filter(|reference| extracted.reused_files.contains(&reference.file_path))
                    .map(|reference| {
                        (
                            reference.from_node_id.as_str(),
                            reference.reference_kind,
                            Some(reference.line),
                        )
                    })
                    .collect()
            };
        // ponytail: Edge omits reference column/name, so same-kind refs on one line share a site key.
        let is_stale_reused_site_edge = |edge: &Edge| {
            !reused_ref_sites.is_empty()
                && !matches!(edge.kind, EdgeKind::Contains | EdgeKind::Annotates)
                && reused_ref_sites.contains(&(edge.source.as_str(), edge.kind, edge.line))
        };
        // Drop carried edges whose endpoint no longer exists: ids hash the line number, so a
        // moved node gets a new id, and insert_edges would skip the dangling edge while the
        // manifest still counts it.
        let is_dangling_edge = |edge: &Edge| {
            !node_ids.contains(edge.source.as_str()) || !node_ids.contains(edge.target.as_str())
        };
        // Apply the same filters to the per-file parts: they are what is
        // written to disk, and validate_parts_match_database requires parts
        // and database to carry the identical edge set.
        for part in &mut extracted.file_parts {
            part.edges
                .retain(|edge| !is_stale_reused_site_edge(edge) && !is_dangling_edge(edge));
        }
        let mut all_edges = Arc::try_unwrap(extracted.edges).unwrap_or_else(|arc| (*arc).clone());
        all_edges.retain(|edge| !is_stale_reused_site_edge(edge) && !is_dangling_edge(edge));
        let (candidate_resolved, resolvable_indices, omitted_hopeless_unresolved_count) =
            resolver.resolve_and_partition_unresolved(&extracted.unresolved_refs);
        let persisted_unresolved: Vec<UnresolvedRef> = resolvable_indices
            .into_iter()
            .map(|idx| extracted.unresolved_refs[idx].clone())
            .collect();
        manifest.persisted_unresolved_reference_count = persisted_unresolved.len();
        manifest.omitted_hopeless_unresolved_count = omitted_hopeless_unresolved_count;
        profiler.mark("resolve");
        // Drop resolver edges with missing endpoints and dedupe by
        // (source, target, kind, line) — `idx_edges_unique` does the same via
        // INSERT OR IGNORE, so parts and DB must carry the identical set.
        // `resolve_all_edges_only` already deduplicates by (source, target, kind, line),
        // so we only need to check membership against existing extractor/reused edges.
        let mut seen_edges: HashSet<(&str, &str, EdgeKind, Option<u32>)> =
            HashSet::with_capacity(all_edges.len());
        for edge in &all_edges {
            seen_edges.insert((
                edge.source.as_str(),
                edge.target.as_str(),
                edge.kind,
                edge.line,
            ));
        }
        let mut resolved_edges = Vec::with_capacity(candidate_resolved.len());
        for edge in candidate_resolved {
            if !node_ids.contains(edge.source.as_str()) || !node_ids.contains(edge.target.as_str())
            {
                continue;
            }
            if !seen_edges.contains(&(
                edge.source.as_str(),
                edge.target.as_str(),
                edge.kind,
                edge.line,
            )) {
                resolved_edges.push(edge);
            }
        }
        drop(seen_edges);
        let total_edge_count = all_edges.len().saturating_add(resolved_edges.len());

        // Hoist `Contains` edges into `nodes.parent_id` in memory before bulk insert
        // so we never issue per-edge `UPDATE nodes SET parent_id = ?1 WHERE id = ?2`.
        // Reject duplicate `Contains` targets or orphaned pre-existing `parent_id`
        // values so `non_contains_edges.len() + expected_parent_count == manifest.edge_count`
        // always matches `read_generation_database_inner`.
        let mut parent_by_target: HashMap<String, String> = HashMap::new();
        let mut non_contains_edges: Vec<Edge> = Vec::with_capacity(total_edge_count);
        for edge in all_edges.into_iter().chain(resolved_edges.iter().cloned()) {
            if edge.kind == EdgeKind::Contains {
                if parent_by_target.insert(edge.target, edge.source).is_some() {
                    return Err(RetrievalError::CorruptManifest);
                }
            } else {
                non_contains_edges.push(edge);
            }
        }
        let staged_nodes = Arc::make_mut(&mut extracted.nodes);
        for node in staged_nodes.iter_mut() {
            node.parent_id = parent_by_target.get(&node.id).cloned();
        }
        let expected_parent_count = staged_nodes
            .iter()
            .filter(|node| node.parent_id.is_some())
            .count();
        if expected_parent_count != parent_by_target.len()
            || non_contains_edges
                .len()
                .saturating_add(expected_parent_count)
                != total_edge_count
        {
            return Err(RetrievalError::CorruptManifest);
        }
        staged_nodes.sort_unstable_by(|a, b| a.id.cmp(&b.id));
        non_contains_edges.sort_unstable_by(|a, b| {
            (&a.source, &a.target, a.kind.as_str(), a.line).cmp(&(
                &b.source,
                &b.target,
                b.kind.as_str(),
                b.line,
            ))
        });

        let delta_plan = delta_base.filter(|_| use_delta_db).map(|base| {
            build_delta_plan(
                base.previous_parts,
                &extracted.file_parts,
                staged_nodes,
                &parent_by_target,
            )
        });

        // Fold every resolved edge back into its source file's part so the
        // parts ↔ database integrity validation stays sound.
        {
            let part_index_by_node_id: HashMap<&str, usize> = {
                let mut part_index_by_path: HashMap<&str, usize> =
                    HashMap::with_capacity(extracted.file_parts.len());
                for (idx, part) in extracted.file_parts.iter().enumerate() {
                    part_index_by_path.insert(part.path.as_str(), idx);
                }
                let mut by_node = HashMap::with_capacity(staged_nodes.len());
                for node in staged_nodes.iter() {
                    if let Some(&idx) = part_index_by_path.get(node.file_path.as_str()) {
                        by_node.insert(node.id.as_str(), idx);
                    }
                }
                by_node
            };
            for edge in resolved_edges {
                if let Some(&idx) = part_index_by_node_id.get(edge.source.as_str()) {
                    extracted.file_parts[idx].edges.push(edge);
                }
            }
        }
        manifest.edge_count = total_edge_count;
        let extractor_versions = extractor_versions_in_use(&extracted.file_parts);
        let mut file_records = file_parts_to_records(&extracted.file_parts);
        file_records.sort_unstable_by(|a, b| a.path.cmp(&b.path));
        let body_documents = extracted
            .body_documents
            .take()
            .unwrap_or_else(|| build_executable_body_documents(repository, &extracted.file_parts));
        verify_in_memory_parts_manifest_counts(
            &extracted.file_parts,
            extracted.unresolved_ref_ranges.as_deref(),
            &manifest,
        )?;

        let previous_parts_reuse = delta_base.map(|base| {
            let prev_desc_by_path: HashMap<&str, &FilePartDescriptor> = base
                .previous_manifest
                .file_parts
                .iter()
                .map(|desc| (desc.path.as_str(), desc))
                .collect();
            let mut descriptors = HashMap::new();
            for part in &extracted.file_parts {
                if !extracted.reused_files.contains(&part.path) {
                    continue;
                }
                if let (Some(prev_part), Some(prev_desc)) = (
                    base.previous_parts.get(part.path.as_str()),
                    prev_desc_by_path.get(part.path.as_str()),
                ) {
                    if prev_part.edges == part.edges {
                        descriptors.insert(part.path.clone(), (*prev_desc).clone());
                    }
                }
            }
            PreviousPartsReuse {
                previous_parts_root: base.previous_generation_dir.join("parts"),
                descriptors,
            }
        });

        // Overlap parallel part serialization/hashing/hardlinking with SQLite writes & finalize.
        // Share `Arc<TempDir>` with the blocking task so cancelling the outer future never
        // deletes `staging` while `write_and_describe_file_parts` is still writing into it.
        let parts_for_write = std::mem::take(&mut extracted.file_parts);
        let detached_unresolved = extracted
            .unresolved_ref_ranges
            .take()
            .map(|ranges| (Arc::clone(&extracted.unresolved_refs), ranges));
        let staging_for_parts = Arc::clone(&staging);
        let store_root = part_store_root(state_dir);
        let parts_control = RequestControl::current();
        let parts_task = tokio::task::spawn_blocking(move || {
            write_and_describe_file_parts_with_control(
                staging_for_parts.path(),
                &store_root,
                &parts_for_write,
                detached_unresolved
                    .as_ref()
                    .map(|(refs, ranges)| (refs.as_slice(), ranges.as_slice())),
                previous_parts_reuse.as_ref(),
                parts_control.as_ref(),
            )
        });

        let db_tail_result: Result<u64, RetrievalError> = async {
            let mut applied_delta = false;
            if let (Some(base), Some(plan)) = (delta_base, delta_plan.as_ref()) {
                if !plan.removed_paths.is_empty() || !plan.modified_paths.is_empty() {
                    let prev_db_path = base.previous_generation_dir.join("index.db");
                    let delta_res: Result<(), RetrievalError> = async {
                        clone_database_file(&prev_db_path, &database_path)?;
                        let database = Database::open_for_staging_delta(&database_path).await?;
                        let conn = database.conn();

                        if !plan.removed_paths.is_empty() {
                            delete_by_paths_in(
                                conn,
                                "nodes",
                                "file_path",
                                &plan.removed_paths,
                                "delta_delete_nodes",
                            )
                            .await?;
                            delete_by_paths_in(
                                conn,
                                "files",
                                "path",
                                &plan.removed_paths,
                                "delta_delete_files",
                            )
                            .await?;
                            delete_by_paths_in(
                                conn,
                                "executable_body_fts",
                                "file_path",
                                &plan.removed_paths,
                                "delta_delete_bodies",
                            )
                            .await?;
                        }
                        if !plan.modified_paths.is_empty() {
                            let modified_nodes: Vec<Node> = staged_nodes
                                .iter()
                                .filter(|n| plan.modified_path_set.contains(n.file_path.as_str()))
                                .cloned()
                                .collect();
                            database.insert_nodes_bulk(&modified_nodes).await?;
                            let modified_files: Vec<FileRecord> = file_records
                                .iter()
                                .filter(|f| plan.modified_path_set.contains(f.path.as_str()))
                                .cloned()
                                .collect();
                            database.upsert_files_bulk(&modified_files).await?;
                            let modified_bodies: Vec<ExecutableBodyDocument> = body_documents
                                .iter()
                                .filter(|d| plan.modified_path_set.contains(d.file_path.as_str()))
                                .cloned()
                                .collect();
                            database
                                .insert_executable_body_documents_bulk(&modified_bodies)
                                .await?;
                        }
                        profiler.mark("db_delta_nodes_files_bodies");

                        if plan.is_pure_body_edit {
                            delete_by_paths_in(
                                conn,
                                "unresolved_refs",
                                "file_path",
                                &plan.modified_paths,
                                "delta_delete_unresolved",
                            )
                            .await?;
                            let modified_unresolved: Vec<UnresolvedRef> = persisted_unresolved
                                .iter()
                                .filter(|u| plan.modified_path_set.contains(u.file_path.as_str()))
                                .cloned()
                                .collect();
                            database
                                .insert_unresolved_refs_bulk(&modified_unresolved)
                                .await?;
                            delete_edges_by_sources(conn, &plan.modified_node_ids).await?;
                            let modified_edges: Vec<Edge> = non_contains_edges
                                .iter()
                                .filter(|e| plan.modified_node_ids.contains(e.source.as_str()))
                                .cloned()
                                .collect();
                            database
                                .insert_edges_bulk_unchecked(&modified_edges)
                                .await?;
                        } else {
                            conn.execute_batch("DELETE FROM unresolved_refs;")
                                .await
                                .map_err(|e| {
                                    RetrievalError::Engine(
                                        tokensave::errors::TokenSaveError::Database {
                                            message: format!(
                                                "failed to clear unresolved_refs: {e}"
                                            ),
                                            operation: "delta_clear_unresolved".to_string(),
                                        },
                                    )
                                })?;
                            database
                                .insert_unresolved_refs_bulk(&persisted_unresolved)
                                .await?;
                            conn.execute_batch("DELETE FROM edges;")
                                .await
                                .map_err(|e| {
                                    RetrievalError::Engine(
                                        tokensave::errors::TokenSaveError::Database {
                                            message: format!("failed to clear edges: {e}"),
                                            operation: "delta_clear_edges".to_string(),
                                        },
                                    )
                                })?;
                            database
                                .insert_edges_bulk_unchecked(&non_contains_edges)
                                .await?;
                        }
                        profiler.mark("db_delta_edges_unresolved");

                        database
                            .set_metadata("product.repository_identity", &index.repository_identity)
                            .await?;
                        database
                            .set_metadata("product.generation", &index.generation)
                            .await?;
                        database
                            .set_metadata(
                                "product.omitted_hopeless_unresolved_count",
                                &omitted_hopeless_unresolved_count.to_string(),
                            )
                            .await?;
                        let dispatch_rows =
                            compute_trait_dispatch_callers(staged_nodes, &non_contains_edges);
                        database.finish_staging_delta(&dispatch_rows).await?;
                        profiler.mark("db_delta_finalize");
                        if cfg!(debug_assertions) && !database.quick_check().await? {
                            return Err(RetrievalError::CorruptManifest);
                        }
                        let db_counts = query_staging_counts(database.conn()).await?;
                        if db_counts
                            != (
                                manifest.node_count,
                                expected_parent_count,
                                non_contains_edges.len(),
                                manifest.persisted_unresolved_reference_count,
                            )
                            || db_counts.1.saturating_add(db_counts.2) != manifest.edge_count
                        {
                            return Err(RetrievalError::CorruptManifest);
                        }
                        drop(database);
                        ensure_no_database_wal_frames(&database_path)?;
                        Ok(())
                    }
                    .await;
                    match delta_res {
                        Ok(()) => {
                            applied_delta = true;
                            #[cfg(test)]
                            LAST_UPDATE_DELTA_MODE.with(|mode| {
                                mode.set(if plan.is_pure_body_edit {
                                    TestDeltaMode::IncrementalPureBody
                                } else {
                                    TestDeltaMode::IncrementalSymbol
                                });
                            });
                        }
                        Err(
                            error @ (RetrievalError::RequestCancelled
                            | RetrievalError::RequestTimeout),
                        ) => return Err(error),
                        Err(_) => {
                            remove_sqlite_files(&database_path);
                        }
                    }
                }
            }

            if !applied_delta {
                #[cfg(test)]
                LAST_UPDATE_DELTA_MODE.with(|mode| mode.set(TestDeltaMode::FullRebuild));
                let database = match initial_database {
                    Some(db) => db,
                    None => Database::initialize_for_staging(&database_path).await?,
                };
                database.insert_nodes_bulk(staged_nodes).await?;
                profiler.mark("db_insert_nodes");
                if let Some(runtime) = runtime {
                    manifest.embedding = Some(
                        write_generation_vectors(
                            database.conn(),
                            runtime,
                            repository,
                            staged_nodes,
                            reuse,
                        )
                        .await?,
                    );
                    profiler.mark("db_insert_vectors");
                }
                database
                    .insert_edges_bulk_unchecked(&non_contains_edges)
                    .await?;
                profiler.mark("db_insert_edges");
                database
                    .insert_unresolved_refs_bulk(&persisted_unresolved)
                    .await?;
                profiler.mark("db_insert_unresolved");
                database.upsert_files_bulk(&file_records).await?;
                profiler.mark("db_insert_files");
                database
                    .insert_executable_body_documents_bulk(&body_documents)
                    .await?;
                drop(body_documents);
                profiler.mark("db_insert_bodies");
                database
                    .set_metadata("product.repository_identity", &index.repository_identity)
                    .await?;
                database
                    .set_metadata("product.generation", &index.generation)
                    .await?;
                database
                    .set_metadata(
                        "product.omitted_hopeless_unresolved_count",
                        &omitted_hopeless_unresolved_count.to_string(),
                    )
                    .await?;
                let dispatch_rows =
                    compute_trait_dispatch_callers(staged_nodes, &non_contains_edges);
                database
                    .finish_staging_bulk_load_with_dispatch(&dispatch_rows)
                    .await?;
                profiler.mark("db_finalize");
                if cfg!(debug_assertions) && !database.quick_check().await? {
                    return Err(RetrievalError::CorruptManifest);
                }
                // Lightweight O(1) parity checks catch silent drops/duplicate IDs without
                // reading 1.2M rows back from SQLite and JSON-serializing them twice.
                let db_counts = query_staging_counts(database.conn()).await?;
                if db_counts
                    != (
                        manifest.node_count,
                        expected_parent_count,
                        non_contains_edges.len(),
                        manifest.persisted_unresolved_reference_count,
                    )
                    || db_counts.1.saturating_add(db_counts.2) != manifest.edge_count
                {
                    return Err(RetrievalError::CorruptManifest);
                }
                profiler.mark("db_quick_check");
                drop(database);
                ensure_no_database_wal_frames(&database_path)?;
            } else {
                drop(body_documents);
                profiler.mark("db_quick_check");
            }
            let db_len = fs::metadata(&database_path)
                .map_err(|source| RetrievalError::StateIo {
                    operation: "read_generation_database_metadata",
                    source,
                })?
                .len();
            ensure_within_limit("index_database_bytes", db_len, MAX_INDEX_DATABASE_BYTES)?;
            profiler.kv("index_db_bytes", db_len);
            Ok(db_len)
        }
        .await;

        // Always wait for parts_task before returning so staging TempDir never races cleanup.
        let parts_result = parts_task
            .await
            .map_err(|_| RetrievalError::CorruptManifest)?;
        let _db_len = db_tail_result?;
        let (descriptors, hardlinked_parts) = parts_result?;
        #[cfg(test)]
        LAST_HARDLINKED_PARTS_COUNT.with(|count| count.set(hardlinked_parts));
        let _ = hardlinked_parts;
        manifest.file_parts = descriptors;
        manifest.database_sha256 = sha256_file(&database_path)?;
        profiler.mark("parts_wait_and_db_hash");

        ensure_within_limit(
            "indexed_file_count",
            manifest.indexed_file_count as u64,
            MAX_SOURCE_FILES as u64,
        )?;
        ensure_within_limit(
            "source_file_count",
            manifest.file_parts.len() as u64,
            MAX_SOURCE_FILES as u64,
        )?;
        ensure_within_limit(
            "graph_node_count",
            manifest.node_count as u64,
            MAX_GRAPH_FACTS as u64,
        )?;
        ensure_within_limit(
            "graph_edge_count",
            manifest.edge_count as u64,
            MAX_GRAPH_FACTS as u64,
        )?;
        ensure_within_limit(
            "unresolved_reference_count",
            manifest.unresolved_reference_count as u64,
            MAX_GRAPH_FACTS as u64,
        )?;
        ensure_within_limit(
            "persisted_unresolved_reference_count",
            manifest.persisted_unresolved_reference_count as u64,
            MAX_GRAPH_FACTS as u64,
        )?;
        ensure_within_limit(
            "omitted_hopeless_unresolved_count",
            manifest.omitted_hopeless_unresolved_count as u64,
            MAX_GRAPH_FACTS as u64,
        )?;
        let manifest_bytes = serde_json::to_vec_pretty(&manifest)?;
        ensure_within_limit(
            "write_generation_manifest",
            manifest_bytes.len() as u64,
            MAX_MANIFEST_BYTES,
        )?;
        fs::write(staging.path().join("manifest.json"), manifest_bytes).map_err(|source| {
            RetrievalError::StateIo {
                operation: "write_generation_manifest",
                source,
            }
        })?;
        profiler.mark("manifest_write");

        let current = fingerprint_repository_with_embedding(
            repository,
            Some(&index.repository_identity),
            embedding,
        )?;
        profiler.mark("post_fingerprint");
        if current.repository_identity != index.repository_identity
            || current.generation != index.generation
        {
            return Err(RetrievalError::StaleIndex);
        }

        // Check before keep(): a kept staging directory is no longer removed on early return.
        RequestControl::check_current()?;
        let staging = Arc::try_unwrap(staging).map_err(|_| RetrievalError::CorruptManifest)?;
        let staging_path = staging.keep();
        let outcome_published = match fs::rename(&staging_path, &generation_dir) {
            Ok(()) => true,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                fs::remove_dir_all(&staging_path).map_err(|source| RetrievalError::StateIo {
                    operation: "discard_duplicate_staging_generation",
                    source,
                })?;
                let existing = read_generation_manifest(&generation_dir)?;
                if existing.repository_identity != index.repository_identity
                    || existing.generation != index.generation
                {
                    return Err(RetrievalError::CorruptManifest);
                }
                ensure_current_extractor(&existing)?;
                validate_generation(&generation_dir, &existing).await?;
                manifest = existing;
                false
            }
            Err(source) => {
                // keep() disarmed TempDir cleanup, so discard the staging copy here.
                let _ = fs::remove_dir_all(&staging_path);
                return Err(RetrievalError::StateIo {
                    operation: "publish_generation",
                    source,
                });
            }
        };
        (outcome_published, extractor_versions)
    };

    if !published {
        let current = fingerprint_repository_with_embedding(
            repository,
            Some(&index.repository_identity),
            embedding,
        )?;
        if current.repository_identity != index.repository_identity
            || current.generation != index.generation
        {
            return Err(RetrievalError::StaleIndex);
        }
    }

    maintain_published_generations(&repository_state, state_dir, repository, &index.generation);
    profiler.mark("finish");

    Ok(IndexResponse {
        schema_version: SCHEMA_VERSION,
        index,
        published,
        indexed_file_count: manifest.indexed_file_count,
        node_count: manifest.node_count,
        edge_count: manifest.edge_count,
        unresolved_reference_count: manifest.unresolved_reference_count,
        extractor_versions,
        warnings: manifest.warnings,
        timing: TimingBreakdown {
            discovery_ms: extracted.discovery_ms,
            extraction_ms: extracted.extraction_ms,
            ranking_ms: 0,
            serialization_ms: 0,
            total_ms: elapsed_ms(total_started),
        },
    })
}

pub async fn update_index(request: &UpdateRequest) -> Result<UpdateResponse, RetrievalError> {
    RequestControl::check_current()?;
    if !request.repository.is_dir() {
        return Err(RetrievalError::InvalidRepository);
    }
    let total_started = Instant::now();
    let state_dir = external_state_dir(&request.repository, &request.state_dir)?;
    let repository_state = repository_state_root(&state_dir, &request.repository)?;
    fs::create_dir_all(&repository_state).map_err(|source| RetrievalError::StateIo {
        operation: "create_repository_state",
        source,
    })?;
    let _trim = MallocTrimGuard;
    let _writer_lock = WriterLock::acquire(&repository_state, &state_dir)?;
    let mut profiler = IndexProfiler::new();
    let generations = repository_state.join("generations");
    let previous_manifest =
        latest_generation_manifest(&generations)?.ok_or(RetrievalError::MissingIndex)?;
    if previous_manifest.extractor_versions.is_empty()
        || previous_manifest
            .extractor_versions
            .iter()
            .any(|version| !SUPPORTED_EXTRACTOR_VERSIONS.contains(&version.as_str()))
    {
        return Err(RetrievalError::IndexMigrationRequired);
    }
    // A semantic generation cannot be rebuilt without its embedder; refuse rather than drop its vectors.
    if previous_manifest.embedding.is_some() {
        return Err(RetrievalError::IndexMigrationRequired);
    }
    let current = fingerprint_repository_with_identity(
        &request.repository,
        Some(&previous_manifest.repository_identity),
    )?;
    let already_current = current.repository_identity == previous_manifest.repository_identity
        && current.generation == previous_manifest.generation;
    let previous_generation_dir = generations.join(&previous_manifest.generation);
    if already_current {
        validate_generation_part_digests(&previous_generation_dir, &previous_manifest)?;
        validate_generation_db_integrity_fast(&previous_generation_dir, &previous_manifest)?;
        let current = fingerprint_repository_with_identity(
            &request.repository,
            Some(&previous_manifest.repository_identity),
        )?;
        if current.repository_identity == previous_manifest.repository_identity
            && current.generation == previous_manifest.generation
        {
            maintain_published_generations(
                &repository_state,
                &state_dir,
                &request.repository,
                &current.generation,
            );
            return Ok(UpdateResponse {
                schema_version: SCHEMA_VERSION,
                index: IndexIdentity {
                    repository_identity: previous_manifest.repository_identity.clone(),
                    generation: previous_manifest.generation.clone(),
                },
                previous_generation: previous_manifest.generation.clone(),
                published: false,
                indexed_file_count: previous_manifest.indexed_file_count,
                added_file_count: 0,
                changed_file_count: 0,
                deleted_file_count: 0,
                reused_file_count: previous_manifest.file_parts.len(),
                extracted_file_count: 0,
                node_count: previous_manifest.node_count,
                edge_count: previous_manifest.edge_count,
                unresolved_reference_count: previous_manifest.unresolved_reference_count,
                extractor_versions: previous_manifest.extractor_versions.clone(),
                warnings: previous_manifest.warnings.clone(),
                timing: TimingBreakdown {
                    discovery_ms: 0,
                    extraction_ms: 0,
                    ranking_ms: 0,
                    serialization_ms: 0,
                    total_ms: elapsed_ms(total_started),
                },
            });
        }
    }
    validate_generation_db_integrity_fast(&previous_generation_dir, &previous_manifest)?;
    let previous_parts = read_generation_parts(&previous_generation_dir, &previous_manifest)?;
    let previous_parts: HashMap<_, _> = previous_parts
        .into_iter()
        .map(|part| (part.path.clone(), part))
        .collect();
    let previous_generation = previous_manifest.generation.clone();
    let (extracted, delta) = extract_repository_with_reuse(
        &request.repository,
        Some(&previous_parts),
        Some(&previous_manifest.repository_identity),
        None,
    )?;
    if extracted.repository_identity != current.repository_identity {
        return Err(RetrievalError::StaleIndex);
    }
    let delta_count = delta
        .added
        .saturating_add(delta.changed)
        .saturating_add(delta.deleted);
    let delta_base = (previous_manifest.schema_version == GENERATION_SCHEMA_VERSION
        && previous_manifest.embedding.is_none()
        && delta_count > 0
        && delta_count <= INCREMENTAL_DELTA_MAX_FILES
        && delta_count.saturating_mul(10) <= extracted.indexed_file_count.max(10))
    .then_some(IncrementalDeltaBase {
        previous_generation_dir: &previous_generation_dir,
        previous_manifest: &previous_manifest,
        previous_parts: &previous_parts,
    });
    let published = publish_extracted_repository_profiled(
        &request.repository,
        &state_dir,
        extracted,
        total_started,
        None,
        &VectorReuse::default(),
        delta_base,
        &mut profiler,
    )
    .await?;

    Ok(UpdateResponse {
        schema_version: SCHEMA_VERSION,
        index: published.index,
        previous_generation,
        published: published.published,
        indexed_file_count: published.indexed_file_count,
        added_file_count: delta.added,
        changed_file_count: delta.changed,
        deleted_file_count: delta.deleted,
        reused_file_count: delta.reused,
        extracted_file_count: delta.extracted,
        node_count: published.node_count,
        edge_count: published.edge_count,
        unresolved_reference_count: published.unresolved_reference_count,
        extractor_versions: published.extractor_versions,
        warnings: published.warnings,
        timing: published.timing,
    })
}

pub async fn repo_status(request: &StatusRequest) -> Result<RepoStatusResponse, RetrievalError> {
    RequestControl::check_current()?;
    if !request.repository.is_dir() {
        return Err(RetrievalError::InvalidRepository);
    }
    let state_dir = external_state_dir(&request.repository, &request.state_dir)?;
    let generations = repository_state_root(&state_dir, &request.repository)?.join("generations");
    let last_published = latest_generation_manifest(&generations)?;
    if let Some(manifest) = last_published.as_ref() {
        ensure_current_extractor(manifest)?;
    }
    let embedding = last_published
        .as_ref()
        .and_then(|manifest| manifest.embedding.as_ref())
        .map(|block| block.identity.clone());
    let fingerprint = fingerprint_repository_with_embedding(
        &request.repository,
        last_published
            .as_ref()
            .map(|manifest| manifest.repository_identity.as_str()),
        embedding.as_ref(),
    )?;
    let exact_dir = generations.join(&fingerprint.generation);
    let exact = if exact_dir.is_dir() {
        let manifest = read_generation_manifest(&exact_dir)?;
        if manifest.repository_identity != fingerprint.repository_identity
            || manifest.generation != fingerprint.generation
        {
            return Err(RetrievalError::CorruptManifest);
        }
        Some(manifest)
    } else {
        None
    };
    let latest = match exact.clone() {
        Some(manifest) => Some(manifest),
        None => last_published,
    };
    if let Some(manifest) = latest.as_ref() {
        let generation_dir = generations.join(&manifest.generation);
        let parts = read_generation_parts(&generation_dir, manifest)?;
        let graph = read_generation_database(&generation_dir, manifest).await?;
        validate_parts_match_database(&parts, &graph.nodes, &graph.edges, &graph.unresolved_refs)?;
    }
    let current = fingerprint_repository_with_embedding(
        &request.repository,
        Some(&fingerprint.repository_identity),
        embedding.as_ref(),
    )?;
    let changed_during_status = current.repository_identity != fingerprint.repository_identity
        || current.generation != fingerprint.generation;
    let ready = exact.is_some() && !changed_during_status;
    let stale = !ready && latest.is_some();
    let index = latest.as_ref().map(|manifest| IndexIdentity {
        repository_identity: manifest.repository_identity.clone(),
        generation: manifest.generation.clone(),
    });
    let indexed_file_count = latest
        .as_ref()
        .map_or(0, |manifest| manifest.indexed_file_count);
    let extractor_versions = latest
        .as_ref()
        .map_or_else(Vec::new, |manifest| manifest.extractor_versions.clone());
    let unsupported_files = latest.as_ref().map_or_else(
        || fingerprint.warnings.clone(),
        |manifest| manifest.warnings.clone(),
    );
    Ok(RepoStatusResponse {
        schema_version: SCHEMA_VERSION,
        repository_identity: current.repository_identity,
        index,
        ready,
        stale,
        indexed_file_count,
        extractor_versions,
        unsupported_files,
    })
}

/// Embedding identity a read fingerprints against. A semantic profile must match the latest
/// generation's `embedding` block; a baseline read follows whatever the latest generation carries.
fn read_embedding(
    profile: &RetrievalProfile,
    latest: Option<&GenerationManifest>,
) -> Result<Option<EmbeddingIdentity>, RetrievalError> {
    let Some(identity) = EmbeddingIdentity::for_config(&profile.semantic)? else {
        return Ok(latest
            .and_then(|manifest| manifest.embedding.as_ref())
            .map(|block| block.identity.clone()));
    };
    let published = latest.and_then(|manifest| manifest.embedding.as_ref());
    if latest.is_some() && published.map(|block| &block.identity) != Some(&identity) {
        return Err(RetrievalError::IndexMigrationRequired);
    }
    Ok(Some(identity))
}

/// Nearest semantic-only definitions for `query`, at most `profile.semantic.quota` of them.
async fn semantic_candidate_nodes(
    database: &Database,
    generation: &str,
    query: &str,
    profile: &RetrievalProfile,
    ranked: &[Node],
) -> Result<Vec<Node>, RetrievalError> {
    let quota = profile.semantic.quota as usize;
    if quota == 0 {
        return Ok(Vec::new());
    }
    let Some(runtime) = runtime_for(&profile.semantic)? else {
        return Ok(Vec::new());
    };
    let index = cached_vector_index(generation, database.conn(), runtime.identity.dims).await?;
    let known: HashSet<&str> = ranked.iter().map(|node| node.id.as_str()).collect();
    let mut nodes = Vec::with_capacity(quota);
    for id in similar_node_ids(&runtime, &index, query)? {
        if nodes.len() >= quota {
            break;
        }
        if known.contains(id.as_str()) {
            continue;
        }
        if let Some(node) = database.get_node_by_id(&id).await? {
            nodes.push(node);
        }
    }
    Ok(nodes)
}

#[cfg(test)]
async fn load_published_repository(
    repository: &Path,
    state_dir: &Path,
) -> Result<ExtractedRepository, RetrievalError> {
    load_published_repository_with_profile(repository, state_dir, &RetrievalProfile::baseline())
        .await
}

async fn load_published_repository_with_profile(
    repository: &Path,
    state_dir: &Path,
    profile: &RetrievalProfile,
) -> Result<ExtractedRepository, RetrievalError> {
    RequestControl::check_current()?;
    let state_dir = external_state_dir(repository, state_dir)?;
    let repository_state = repository_state_root(&state_dir, repository)?;
    let generations = repository_state.join("generations");
    let latest = latest_generation_manifest(&generations)?;
    if let Some(manifest) = latest.as_ref() {
        ensure_current_extractor(manifest)?;
    }
    let embedding = read_embedding(profile, latest.as_ref())?;
    let fingerprint = fingerprint_repository_with_embedding(
        repository,
        latest
            .as_ref()
            .map(|manifest| manifest.repository_identity.as_str()),
        embedding.as_ref(),
    )?;
    let exact_dir = generations.join(&fingerprint.generation);
    let (generation_dir, manifest, stale_served) = if exact_dir.is_dir() {
        let manifest = read_generation_manifest(&exact_dir)?;
        if manifest.repository_identity != fingerprint.repository_identity
            || manifest.generation != fingerprint.generation
        {
            return Err(RetrievalError::StaleIndex);
        }
        (exact_dir, manifest, false)
    } else if let Some(fallback) = latest.clone() {
        if allow_stale_active() {
            ensure_current_extractor(&fallback)?;
            let dir = generations.join(&fallback.generation);
            (dir, fallback, true)
        } else {
            return Err(RetrievalError::StaleIndex);
        }
    } else if allow_stale_active() {
        let Some((sibling_dir, sibling_manifest)) = latest_sibling_generation(
            &state_dir,
            &repository_state,
            &fingerprint.repository_identity,
            embedding.as_ref(),
        ) else {
            return Err(RetrievalError::MissingIndex);
        };
        (sibling_dir, sibling_manifest, true)
    } else {
        return Err(RetrievalError::MissingIndex);
    };
    let graph = read_generation_database(&generation_dir, &manifest).await?;
    if !stale_served && !allow_stale_active() {
        let current = fingerprint_repository_with_embedding(
            repository,
            Some(&fingerprint.repository_identity),
            embedding.as_ref(),
        )?;
        if current.repository_identity != fingerprint.repository_identity
            || current.generation != fingerprint.generation
        {
            return Err(RetrievalError::StaleIndex);
        }
    }
    let mut warnings = manifest.warnings.clone();
    if stale_served {
        push_stale_served_warnings(&mut warnings, repository, &manifest);
    }
    Ok(ExtractedRepository {
        repository_identity: manifest.repository_identity,
        nodes: graph.nodes,
        edges: graph.edges,
        unresolved_refs: graph.unresolved_refs,
        omitted_hopeless_unresolved_count: graph.omitted_hopeless_unresolved_count,
        resolved_refs: graph.resolved_refs,
        reused_files: HashSet::new(),
        generation: manifest.generation,
        discovery_ms: fingerprint.discovery_ms,
        extraction_ms: 0,
        warnings,
        indexed_file_count: manifest.indexed_file_count,
        file_parts: Vec::new(),
        unresolved_ref_ranges: None,
        body_documents: None,
    })
}

pub fn find(request: &FindRequest) -> Result<FindResponse, RetrievalError> {
    if !request.repository.is_dir() {
        return Err(RetrievalError::InvalidRepository);
    }
    if request.query.trim().is_empty() {
        return Err(RetrievalError::InvalidQuery);
    }

    let total_started = Instant::now();
    let extracted = extract_repository(&request.repository)?;
    find_extracted(request, extracted, total_started)
}

pub async fn find_persisted(
    request: &FindRequest,
    state_dir: &Path,
) -> Result<FindResponse, RetrievalError> {
    find_persisted_with_profile(request, state_dir, &RetrievalProfile::baseline()).await
}

/// Profile-selected variant of [`find_persisted`]; the baseline profile is today's behavior.
pub async fn find_persisted_with_profile(
    request: &FindRequest,
    state_dir: &Path,
    profile: &RetrievalProfile,
) -> Result<FindResponse, RetrievalError> {
    find_persisted_with_options(request, state_dir, profile, QueryOptions::default()).await
}

/// Profile- and option-selected variant of [`find_persisted`] (ADR 0024).
pub async fn find_persisted_with_options(
    request: &FindRequest,
    state_dir: &Path,
    profile: &RetrievalProfile,
    options: QueryOptions,
) -> Result<FindResponse, RetrievalError> {
    with_query_options(
        options,
        find_persisted_captured(request, state_dir, profile, None),
    )
    .await
}

/// Find pipeline with an optional evaluation capture of the ranked candidate pool.
async fn find_persisted_captured(
    request: &FindRequest,
    state_dir: &Path,
    profile: &RetrievalProfile,
    capture: Option<&mut Vec<CapturedCandidate>>,
) -> Result<FindResponse, RetrievalError> {
    let task_query =
        (request.query.split_whitespace().count() >= 3).then_some(request.query.as_str());
    let (response, _) = find_persisted_with_candidate_limit(
        request,
        state_dir,
        request
            .limit
            .saturating_mul(FIND_CANDIDATE_OVERFETCH_FACTOR)
            .max(1),
        task_query,
        None,
        profile,
        capture,
    )
    .await?;
    Ok(response)
}

async fn find_persisted_with_candidate_limit(
    request: &FindRequest,
    state_dir: &Path,
    candidate_limit: usize,
    task_query: Option<&str>,
    wrapper_question: Option<&str>,
    profile: &RetrievalProfile,
    capture: Option<&mut Vec<CapturedCandidate>>,
) -> Result<(FindResponse, InferredModuleWrapperFocus), RetrievalError> {
    if !request.repository.is_dir() {
        return Err(RetrievalError::InvalidRepository);
    }
    if request.query.trim().is_empty() {
        return Err(RetrievalError::InvalidQuery);
    }
    let total_started = Instant::now();
    let state_dir = external_state_dir(&request.repository, state_dir)?;
    let repository_state = repository_state_root(&state_dir, &request.repository)?;
    let generations = repository_state.join("generations");
    let latest = latest_generation_manifest(&generations)?;
    if let Some(manifest) = latest.as_ref() {
        ensure_current_extractor(manifest)?;
    }
    let embedding = read_embedding(profile, latest.as_ref())?;
    let fingerprint = fingerprint_repository_with_embedding(
        &request.repository,
        latest
            .as_ref()
            .map(|manifest| manifest.repository_identity.as_str()),
        embedding.as_ref(),
    )?;
    let exact_dir = generations.join(&fingerprint.generation);
    let (generation_dir, manifest, stale_served) = if exact_dir.is_dir() {
        let manifest = read_generation_manifest(&exact_dir)?;
        if manifest.repository_identity != fingerprint.repository_identity
            || manifest.generation != fingerprint.generation
        {
            return Err(RetrievalError::StaleIndex);
        }
        (exact_dir, manifest, false)
    } else if let Some(fallback) = latest.clone() {
        if allow_stale_active() {
            ensure_current_extractor(&fallback)?;
            let dir = generations.join(&fallback.generation);
            (dir, fallback, true)
        } else {
            return Err(RetrievalError::StaleIndex);
        }
    } else if allow_stale_active() {
        let Some((sibling_dir, sibling_manifest)) = latest_sibling_generation(
            &state_dir,
            &repository_state,
            &fingerprint.repository_identity,
            embedding.as_ref(),
        ) else {
            return Err(RetrievalError::MissingIndex);
        };
        (sibling_dir, sibling_manifest, true)
    } else {
        return Err(RetrievalError::MissingIndex);
    };
    ensure_current_extractor(&manifest)?;
    let (database, _, _) = validate_generation_database(&generation_dir, &manifest).await?;
    let database_node_count = usize::try_from(database.get_stats().await?.node_count)
        .map_err(|_| RetrievalError::CorruptManifest)?;
    ensure_within_limit(
        "graph_node_count",
        database_node_count as u64,
        MAX_GRAPH_FACTS as u64,
    )?;
    if database_node_count != manifest.node_count {
        return Err(RetrievalError::CorruptManifest);
    }
    let scope = task_query.and_then(context_opening_scope);
    let mut nodes_by_id = HashMap::new();
    let mut namespace_by_file = HashMap::new();
    let mut focused_origin: HashMap<String, String> = HashMap::new();
    let mut source_tags: HashMap<String, Vec<(String, usize)>> = HashMap::new();
    let mut exact_tier_ids: HashSet<String> = HashSet::new();
    let mut smart_scores: HashMap<String, f64> = HashMap::new();
    let mut smart_graph_ids: HashSet<String> = HashSet::new();
    let mut smart_flow_paths: Vec<String> = Vec::new();
    let ranked_nodes = if let Some(task_query) = task_query {
        if profile.smart_context {
            let smart_q = smart_context::parse_smart_query(task_query);
            let smart_intents = context_graph_intents_for(task_query, true);
            let mentions_test_file = smart_q.files.iter().any(|f| is_test_path(f));
            let prefer_prod = !smart_intents.tests && !mentions_test_file;

            let mut focused_queries: Vec<String> =
                smart_q.identifiers.iter().take(6).cloned().collect();
            for chunk in smart_q.content_terms.chunks(2) {
                if focused_queries.len() >= 10 {
                    break;
                }
                let q = chunk.join(" ");
                if !focused_queries.iter().any(|x| x.eq_ignore_ascii_case(&q)) {
                    focused_queries.push(q);
                }
            }
            if focused_queries.is_empty() {
                focused_queries.push(task_query.trim().to_owned());
            }

            let mut pool_nodes: HashMap<String, Node> = HashMap::new();
            let mut body_hits: HashMap<String, usize> = HashMap::new();

            for query in &focused_queries {
                let nodes = if let Some(scope) = scope.as_deref() {
                    ranked_nodes_in_scope(
                        &database,
                        query,
                        6,
                        scope,
                        database_node_count,
                        None,
                        (&mut nodes_by_id, &mut namespace_by_file),
                    )
                    .await?
                } else {
                    let search_lim = if query.contains(' ') { 12 } else { 30 };
                    tokensave::tokensave::ranked_node_search_with(
                        &database,
                        query,
                        search_lim,
                        profile.ranked_name_substrings,
                    )
                    .await?
                    .into_iter()
                    .map(|result| result.node)
                    .collect()
                };
                for node in nodes {
                    focused_origin
                        .entry(node.id.clone())
                        .or_insert_with(|| query.clone());
                    pool_nodes.entry(node.id.clone()).or_insert(node);
                }
            }

            // Task entry points (bounded) with clean content query if available
            let clean_task = if smart_q.content_terms.is_empty() {
                task_query.to_owned()
            } else {
                smart_q
                    .content_terms
                    .iter()
                    .take(10)
                    .cloned()
                    .collect::<Vec<_>>()
                    .join(" ")
            };
            if let Ok(ctx_res) = ContextBuilder::new(&database, &request.repository)
                .build_context(
                    &clean_task,
                    &BuildContextOptions {
                        max_nodes: candidate_limit,
                        max_code_blocks: 0,
                        include_code: false,
                        search_limit: candidate_limit,
                        traversal_depth: 1,
                        max_per_file: Some(3),
                        ..BuildContextOptions::default()
                    },
                )
                .await
            {
                for node in ctx_res.entry_points {
                    pool_nodes.entry(node.id.clone()).or_insert(node);
                }
            }

            // BM25 executable body search for multi-concept & body-only queries
            let mut body_terms = smart_q.content_terms.clone();
            for id in &smart_q.identifiers {
                if !body_terms.iter().any(|t| t.eq_ignore_ascii_case(id)) {
                    body_terms.push(id.clone());
                }
            }
            if let Ok(bhits) = database
                .search_executable_bodies_bm25(&body_terms, 45)
                .await
            {
                for (node, cnt) in bhits {
                    body_hits.insert(node.id.clone(), cnt);
                    pool_nodes.entry(node.id.clone()).or_insert(node);
                }
            }

            // Mentioned source files channel
            if !smart_q.files.is_empty() {
                if let Ok(code_files) = database.get_code_files().await {
                    let mut matched_files = Vec::new();
                    for fp in &smart_q.files {
                        let fp_low = fp.to_ascii_lowercase();
                        for cf in &code_files {
                            if cf.path.to_ascii_lowercase().ends_with(&fp_low)
                                && !matched_files.contains(&cf.path)
                            {
                                matched_files.push(cf.path.clone());
                                if matched_files.len() >= 3 {
                                    break;
                                }
                            }
                        }
                    }
                    for fpath in matched_files {
                        if let Ok(fnodes) = database.get_nodes_by_file(&fpath).await {
                            for node in fnodes {
                                pool_nodes.entry(node.id.clone()).or_insert(node);
                            }
                        }
                    }
                }
            }

            // Initial score over collected definitions
            for node in pool_nodes.values() {
                let kind_low = format!("{:?}", node.kind).to_lowercase();
                if is_context_non_definition_kind(&kind_low) {
                    continue;
                }
                let qname = canonical_name_from_database(
                    &database,
                    node,
                    &mut nodes_by_id,
                    &mut namespace_by_file,
                )
                .await?;
                let bcnt = body_hits.get(&node.id).copied().unwrap_or(0);
                let mut sc = smart_context::score_candidate(
                    &node.name,
                    &qname,
                    &kind_low,
                    &node.file_path,
                    node.signature.as_deref(),
                    is_test_path(&node.file_path),
                    &smart_q,
                    prefer_prod,
                    bcnt,
                );
                if profile.smart_context_v2
                    && smart_context::is_generated_path(&node.file_path)
                    && !smart_context::query_mentions_path(&smart_q, &node.file_path)
                {
                    sc *= 0.20;
                }
                smart_scores.insert(node.id.clone(), sc);
            }

            // Top-file constant/literal scan (catches module-level constants & string literals)
            let mut initial_ids: Vec<String> = smart_scores.keys().cloned().collect();
            smart_context::sort_by_score_with_tiebreak(&mut initial_ids, &smart_scores, |id| {
                pool_nodes
                    .get(id)
                    .map(|n| {
                        (
                            n.file_path.as_str(),
                            n.start_line,
                            n.qualified_name.as_str(),
                        )
                    })
                    .unwrap_or(("", u32::MAX, ""))
            });
            let mut scanned_files = Vec::new();
            for id in &initial_ids {
                if let Some(n) = pool_nodes.get(id) {
                    if !scanned_files.contains(&n.file_path) {
                        scanned_files.push(n.file_path.clone());
                        if scanned_files.len() >= 10 {
                            break;
                        }
                    }
                }
            }
            let rare_terms: Vec<String> = smart_q
                .content_terms
                .iter()
                .filter(|t| t.len() >= 3)
                .cloned()
                .collect();
            let mut file_term_sets: HashMap<String, HashSet<usize>> = HashMap::new();
            for n in pool_nodes.values() {
                if let Some(sc) = smart_scores.get(&n.id) {
                    if *sc > 0.0 {
                        let qlow = n.qualified_name.to_ascii_lowercase();
                        let plow = n.file_path.to_ascii_lowercase();
                        let entry = file_term_sets.entry(n.file_path.clone()).or_default();
                        for (ti, t) in rare_terms.iter().enumerate() {
                            if qlow.contains(t.as_str()) || plow.contains(t.as_str()) {
                                entry.insert(ti);
                            }
                        }
                    }
                }
            }
            if !rare_terms.is_empty() {
                for fpath in scanned_files {
                    let full = request.repository.join(&fpath);
                    let Ok(text) = fs::read_to_string(&full) else {
                        continue;
                    };
                    let Ok(fnodes) = database.get_nodes_by_file(&fpath).await else {
                        continue;
                    };
                    let mut line_hits: Vec<(u32, usize)> = Vec::new();
                    let fset = file_term_sets.entry(fpath.clone()).or_default();
                    for (idx, line) in text.lines().enumerate() {
                        let low = line.to_ascii_lowercase();
                        let mut cnt = 0usize;
                        for (ti, t) in rare_terms.iter().enumerate() {
                            if low.contains(t.as_str()) {
                                cnt += 1;
                                fset.insert(ti);
                            }
                        }
                        if cnt >= 1 {
                            line_hits.push((u32::try_from(idx + 1).unwrap_or(u32::MAX), cnt));
                        }
                    }
                    if line_hits.is_empty() {
                        continue;
                    }
                    for fnode in fnodes {
                        let kind_low = format!("{:?}", fnode.kind).to_lowercase();
                        if is_context_non_definition_kind(&kind_low) {
                            continue;
                        }
                        let best_in_span = line_hits
                            .iter()
                            .filter(|(ln, _)| *ln >= fnode.start_line && *ln <= fnode.end_line)
                            .map(|(_, c)| *c)
                            .max()
                            .unwrap_or(0);
                        if best_in_span > 0 {
                            let id = fnode.id.clone();
                            pool_nodes.entry(id.clone()).or_insert(fnode);
                            let entry = smart_scores.entry(id).or_insert(0.0);
                            let mult = if matches!(kind_low.as_str(), "constant" | "variable") {
                                30.0
                            } else {
                                20.0
                            };
                            *entry += (best_in_span as f64) * mult;
                        }
                    }
                }
            }
            // File-level multi-term co-occurrence bonus
            for (id, sc) in smart_scores.iter_mut() {
                if *sc > 0.0 {
                    if let Some(n) = pool_nodes.get(id) {
                        let fcnt = file_term_sets.get(&n.file_path).map_or(0, |s| s.len());
                        if fcnt >= 2 {
                            *sc += ((fcnt - 1) as f64) * 8.0;
                        }
                    }
                }
            }

            let mut ordered_ids: Vec<String> = smart_scores.keys().cloned().collect();
            smart_context::sort_by_score_with_tiebreak(&mut ordered_ids, &smart_scores, |id| {
                pool_nodes
                    .get(id)
                    .map(|n| {
                        (
                            n.file_path.as_str(),
                            n.start_line,
                            n.qualified_name.as_str(),
                        )
                    })
                    .unwrap_or(("", u32::MAX, ""))
            });

            // Tier 2 (ADR 0024): multi-endpoint flow path tracing & intra-file graph glue
            if profile.smart_context_v2 && !ordered_ids.is_empty() {
                if smart_q.identifiers.len() >= 2 {
                    let mut anchors = Vec::new();
                    let mut used_ids = HashSet::new();
                    for ident in &smart_q.identifiers {
                        if anchors.len() >= 4 {
                            break;
                        }
                        let ilow = ident.to_ascii_lowercase();
                        let dot_ilow = format!(".{ilow}");
                        let best = ordered_ids.iter().find(|id| {
                            if used_ids.contains(*id) {
                                return false;
                            }
                            let Some(node) = pool_nodes.get(*id) else {
                                return false;
                            };
                            if smart_context::is_generated_path(&node.file_path)
                                && !smart_context::query_mentions_path(&smart_q, &node.file_path)
                            {
                                return false;
                            }
                            let nlow = node.name.to_ascii_lowercase();
                            let qlow = node.qualified_name.to_ascii_lowercase();
                            nlow == ilow || qlow == ilow || qlow.ends_with(&dot_ilow)
                        });
                        if let Some(id) = best {
                            used_ids.insert(id.clone());
                            anchors.push(id.clone());
                        }
                    }
                    if anchors.len() >= 2 {
                        let (paths, bridge_nodes) = trace_flow_paths(
                            &database,
                            &anchors,
                            &mut nodes_by_id,
                            &mut namespace_by_file,
                        )
                        .await;
                        smart_flow_paths = paths;
                        if !bridge_nodes.is_empty() {
                            let mut bridge_ids = Vec::new();
                            for node in bridge_nodes {
                                let id = node.id.clone();
                                pool_nodes.entry(id.clone()).or_insert(node);
                                smart_graph_ids.insert(id.clone());
                                bridge_ids.push(id);
                            }
                            let mut merged =
                                Vec::with_capacity(ordered_ids.len() + bridge_ids.len());
                            let mut seen_m = HashSet::new();
                            for id in anchors.iter().cloned().chain(bridge_ids).chain(ordered_ids) {
                                if seen_m.insert(id.clone()) {
                                    merged.push(id);
                                }
                            }
                            ordered_ids = merged;
                        }
                    }
                }

                // Intra-file 1-hop graph glue: bridge root hits to callers/callees
                // inside the top 6 ranked non-generated files without adding new files.
                let mut glue_files = HashSet::new();
                for id in &ordered_ids {
                    if let Some(node) = pool_nodes.get(id) {
                        if !smart_context::is_generated_path(&node.file_path)
                            || smart_context::query_mentions_path(&smart_q, &node.file_path)
                        {
                            glue_files.insert(node.file_path.clone());
                            if glue_files.len() >= 6 {
                                break;
                            }
                        }
                    }
                }
                let mut glue_ids = Vec::new();
                let mut seen_glue: HashSet<String> = ordered_ids.iter().cloned().collect();
                let mut root_candidates: Vec<String> = Vec::new();
                for root_id in ordered_ids.iter().take(4) {
                    if glue_ids.len() >= INTRA_FILE_GLUE_CAP {
                        break;
                    }
                    let incoming = database
                        .get_incoming_edges(root_id, &[EdgeKind::Calls])
                        .await
                        .unwrap_or_default();
                    let outgoing = database
                        .get_outgoing_edges(root_id, &[EdgeKind::Calls])
                        .await
                        .unwrap_or_default();
                    let mut neighbor_ids: Vec<String> = incoming
                        .into_iter()
                        .map(|e| e.source)
                        .chain(outgoing.into_iter().map(|e| e.target))
                        .collect();
                    neighbor_ids.sort();
                    neighbor_ids.dedup();
                    let mut fetched = Vec::new();
                    for neighbor_id in neighbor_ids {
                        if seen_glue.contains(&neighbor_id) {
                            continue;
                        }
                        if let Ok(Some(nb)) = database.get_node_by_id(&neighbor_id).await {
                            let kind_low = format!("{:?}", nb.kind).to_lowercase();
                            if !is_context_non_definition_kind(&kind_low)
                                && glue_files.contains(&nb.file_path)
                                && (!smart_context::is_generated_path(&nb.file_path)
                                    || smart_context::query_mentions_path(&smart_q, &nb.file_path))
                            {
                                fetched.push(nb);
                            }
                        }
                    }
                    fetched.sort_by(|a, b| {
                        (
                            a.file_path.as_str(),
                            a.start_line,
                            a.qualified_name.as_str(),
                            a.id.as_str(),
                        )
                            .cmp(&(
                                b.file_path.as_str(),
                                b.start_line,
                                b.qualified_name.as_str(),
                                b.id.as_str(),
                            ))
                    });
                    for nb in fetched {
                        if glue_ids.len() >= INTRA_FILE_GLUE_CAP {
                            break;
                        }
                        if seen_glue.insert(nb.id.clone()) {
                            smart_graph_ids.insert(nb.id.clone());
                            root_candidates.push(nb.id.clone());
                            glue_ids.push(nb.id.clone());
                            pool_nodes.insert(nb.id.clone(), nb);
                        }
                    }
                }
                let _ = root_candidates;

                // Same-file prefix-sibling glue for short module-level wrappers (e.g., discover_*)
                let mut sibling_added = 0usize;
                let mut sibling_ids = Vec::new();
                for root_id in ordered_ids.iter().take(4) {
                    if sibling_added >= 6 {
                        break;
                    }
                    let Some(root_node) = pool_nodes.get(root_id).cloned() else {
                        continue;
                    };
                    let root_kind = format!("{:?}", root_node.kind).to_lowercase();
                    if root_kind != "function"
                        || root_node.end_line.saturating_sub(root_node.start_line) > 15
                    {
                        continue;
                    }
                    let Some((prefix, _)) = root_node.name.split_once('_') else {
                        continue;
                    };
                    if prefix.len() < 4 {
                        continue;
                    }
                    let prefix_with_us = format!("{prefix}_");
                    let Ok(mut fnodes) = database.get_nodes_by_file(&root_node.file_path).await
                    else {
                        continue;
                    };
                    fnodes.sort_by(|a, b| {
                        (a.start_line, a.qualified_name.as_str(), a.id.as_str()).cmp(&(
                            b.start_line,
                            b.qualified_name.as_str(),
                            b.id.as_str(),
                        ))
                    });
                    for fnode in fnodes {
                        if sibling_added >= 6 {
                            break;
                        }
                        if seen_glue.contains(&fnode.id) {
                            continue;
                        }
                        let fk = format!("{:?}", fnode.kind).to_lowercase();
                        if !matches!(fk.as_str(), "function" | "variable" | "constant") {
                            continue;
                        }
                        let close_before =
                            fnode.start_line <= root_node.end_line.saturating_add(30);
                        let close_after = fnode.end_line.saturating_add(30) >= root_node.start_line;
                        if close_before && close_after && fnode.name.starts_with(&prefix_with_us) {
                            seen_glue.insert(fnode.id.clone());
                            smart_graph_ids.insert(fnode.id.clone());
                            sibling_ids.push(fnode.id.clone());
                            pool_nodes.insert(fnode.id.clone(), fnode);
                            sibling_added += 1;
                        }
                    }
                }
                glue_ids.extend(sibling_ids);
                if !glue_ids.is_empty() {
                    let insert_at = ordered_ids.len().min(4);
                    ordered_ids.splice(insert_at..insert_at, glue_ids);
                }

                // Composition-root cross-file caller promotion for multi-anchor flow queries
                if smart_context::has_flow_intent(task_query, &smart_q) && ordered_ids.len() >= 2 {
                    let flow_anchors: Vec<String> = ordered_ids
                        .iter()
                        .filter(|id| {
                            pool_nodes.get(*id).is_some_and(|n| {
                                !is_test_path(&n.file_path)
                                    && !smart_context::is_generated_path(&n.file_path)
                            })
                        })
                        .take(4)
                        .cloned()
                        .collect();
                    let distinct_files: HashSet<&str> = flow_anchors
                        .iter()
                        .filter_map(|id| pool_nodes.get(id).map(|n| n.file_path.as_str()))
                        .collect();
                    if distinct_files.len() >= 2 {
                        let mut caller_hits: HashMap<String, HashSet<usize>> = HashMap::new();
                        for (aidx, aid) in flow_anchors.iter().enumerate() {
                            if let Ok(edges) =
                                database.get_incoming_edges(aid, &[EdgeKind::Calls]).await
                            {
                                for edge in edges {
                                    if ordered_ids.iter().take(2).any(|id| id == &edge.source) {
                                        continue;
                                    }
                                    caller_hits.entry(edge.source).or_default().insert(aidx);
                                }
                            }
                        }
                        let mut comp_roots: Vec<(usize, Node)> = Vec::new();
                        for (cid, hit_set) in caller_hits {
                            if hit_set.len() < 2 {
                                continue;
                            }
                            if let Ok(Some(node)) = database.get_node_by_id(&cid).await {
                                let kind_low = format!("{:?}", node.kind).to_lowercase();
                                if !is_context_non_definition_kind(&kind_low)
                                    && !is_test_path(&node.file_path)
                                    && !smart_context::is_generated_path(&node.file_path)
                                {
                                    comp_roots.push((hit_set.len(), node));
                                }
                            }
                        }
                        comp_roots.sort_by(|(ca, na), (cb, nb)| {
                            cb.cmp(ca).then_with(|| {
                                (
                                    na.file_path.as_str(),
                                    na.start_line,
                                    na.qualified_name.as_str(),
                                    na.id.as_str(),
                                )
                                    .cmp(&(
                                        nb.file_path.as_str(),
                                        nb.start_line,
                                        nb.qualified_name.as_str(),
                                        nb.id.as_str(),
                                    ))
                            })
                        });
                        let mut promoted = Vec::new();
                        for (_, node) in comp_roots.into_iter().take(2) {
                            let id = node.id.clone();
                            smart_graph_ids.insert(id.clone());
                            pool_nodes.insert(id.clone(), node);
                            promoted.push(id);
                        }
                        if !promoted.is_empty() {
                            let mut merged = Vec::with_capacity(ordered_ids.len() + promoted.len());
                            let mut seen_p = HashSet::new();
                            let insert_at = ordered_ids.len().min(2);
                            for id in ordered_ids[..insert_at]
                                .iter()
                                .cloned()
                                .chain(promoted)
                                .chain(ordered_ids[insert_at..].iter().cloned())
                            {
                                if seen_p.insert(id.clone()) {
                                    merged.push(id);
                                }
                            }
                            ordered_ids = merged;
                        }
                    }
                }
            }

            // Unified SQLite graph expansion for callers/callees/implementations/tests/constructors/imports
            if smart_intents.any() && !ordered_ids.is_empty() {
                let anchors: Vec<String> = ordered_ids
                    .iter()
                    .take(2)
                    .filter(|id| smart_scores.get(*id).copied().unwrap_or(0.0) >= 50.0)
                    .cloned()
                    .collect::<Vec<_>>();
                let anchors = if anchors.is_empty() {
                    vec![ordered_ids[0].clone()]
                } else {
                    anchors
                };
                let mut seen_g: HashSet<String> = anchors.iter().cloned().collect();
                let mut graph_ids: Vec<String> = Vec::new();
                for aid in &anchors {
                    if smart_intents.callers {
                        if let Ok(edges) = database
                            .get_incoming_edges(aid, &[EdgeKind::Calls, EdgeKind::Uses])
                            .await
                        {
                            let mut prod_edges = Vec::new();
                            for edge in edges {
                                if seen_g.contains(&edge.source) {
                                    continue;
                                }
                                if let Ok(Some(src)) = database.get_node_by_id(&edge.source).await {
                                    let kind_low = format!("{:?}", src.kind).to_lowercase();
                                    if !is_context_non_definition_kind(&kind_low)
                                        && !is_test_path(&src.file_path)
                                    {
                                        seen_g.insert(src.id.clone());
                                        graph_ids.push(src.id.clone());
                                        pool_nodes.insert(src.id.clone(), src);
                                        prod_edges.push(());
                                        if prod_edges.len() >= request.limit {
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                    }
                    if smart_intents.implementations {
                        if let Ok(edges) = database
                            .get_incoming_edges(aid, &[EdgeKind::Implements, EdgeKind::Extends])
                            .await
                        {
                            for edge in edges {
                                if seen_g.contains(&edge.source) {
                                    continue;
                                }
                                if let Ok(Some(src)) = database.get_node_by_id(&edge.source).await {
                                    seen_g.insert(src.id.clone());
                                    graph_ids.push(src.id.clone());
                                    pool_nodes.insert(src.id.clone(), src);
                                }
                            }
                        }
                    }
                    if smart_intents.callees {
                        if let Ok(edges) =
                            database.get_outgoing_edges(aid, &[EdgeKind::Calls]).await
                        {
                            for edge in edges {
                                if seen_g.contains(&edge.target) {
                                    continue;
                                }
                                if let Ok(Some(tgt)) = database.get_node_by_id(&edge.target).await {
                                    let kind_low = format!("{:?}", tgt.kind).to_lowercase();
                                    if !is_context_non_definition_kind(&kind_low) {
                                        seen_g.insert(tgt.id.clone());
                                        graph_ids.push(tgt.id.clone());
                                        pool_nodes.insert(tgt.id.clone(), tgt);
                                    }
                                }
                            }
                        }
                    }
                    if smart_intents.tests {
                        if let Ok(edges) = database
                            .get_incoming_edges(aid, &[EdgeKind::Calls, EdgeKind::Uses])
                            .await
                        {
                            for edge in edges {
                                if seen_g.contains(&edge.source) {
                                    continue;
                                }
                                if let Ok(Some(src)) = database.get_node_by_id(&edge.source).await {
                                    if is_test_path(&src.file_path) {
                                        seen_g.insert(src.id.clone());
                                        graph_ids.push(src.id.clone());
                                        pool_nodes.insert(src.id.clone(), src);
                                    }
                                }
                            }
                        }
                    }
                    if smart_intents.imports {
                        if let Ok(edges) = database
                            .get_incoming_edges(aid, &[EdgeKind::Uses, EdgeKind::Calls])
                            .await
                        {
                            for edge in edges {
                                if seen_g.contains(&edge.source) {
                                    continue;
                                }
                                if let Ok(Some(src)) = database.get_node_by_id(&edge.source).await {
                                    let kind_low = format!("{:?}", src.kind).to_lowercase();
                                    if !is_context_non_definition_kind(&kind_low)
                                        && !is_test_path(&src.file_path)
                                    {
                                        seen_g.insert(src.id.clone());
                                        graph_ids.push(src.id.clone());
                                        pool_nodes.insert(src.id.clone(), src);
                                    }
                                }
                            }
                        }
                    }
                    if smart_intents.constructors {
                        if let Some(anc) = pool_nodes.get(aid).cloned() {
                            if let Ok(fnodes) = database.get_nodes_by_file(&anc.file_path).await {
                                for n in fnodes {
                                    if !seen_g.contains(&n.id)
                                        && (n.name == anc.name || n.name == "__init__")
                                    {
                                        seen_g.insert(n.id.clone());
                                        graph_ids.push(n.id.clone());
                                        pool_nodes.insert(n.id.clone(), n);
                                    }
                                }
                            }
                        }
                        if let Ok(edges) = database
                            .get_incoming_edges(aid, &[EdgeKind::Calls, EdgeKind::Uses])
                            .await
                        {
                            for edge in edges {
                                if seen_g.contains(&edge.source) {
                                    continue;
                                }
                                if let Ok(Some(src)) = database.get_node_by_id(&edge.source).await {
                                    let kind_low = format!("{:?}", src.kind).to_lowercase();
                                    if !is_context_non_definition_kind(&kind_low)
                                        && !is_test_path(&src.file_path)
                                    {
                                        seen_g.insert(src.id.clone());
                                        graph_ids.push(src.id.clone());
                                        pool_nodes.insert(src.id.clone(), src);
                                    }
                                }
                            }
                        }
                    }
                }
                for gid in &graph_ids {
                    smart_graph_ids.insert(gid.clone());
                }
                if !graph_ids.is_empty() {
                    let mut merged = Vec::with_capacity(ordered_ids.len() + graph_ids.len());
                    let mut seen_m = HashSet::new();
                    for id in anchors.into_iter().chain(graph_ids).chain(ordered_ids) {
                        if seen_m.insert(id.clone()) {
                            merged.push(id);
                        }
                    }
                    ordered_ids = merged;
                }
            }

            ordered_ids
                .into_iter()
                .take(candidate_limit)
                .filter_map(|id| pool_nodes.remove(&id))
                .collect()
        } else {
            let options = BuildContextOptions {
                max_nodes: candidate_limit,
                max_code_blocks: 0,
                include_code: false,
                search_limit: candidate_limit,
                traversal_depth: 1,
                max_per_file: Some(2),
                ..BuildContextOptions::default()
            };
            let task_nodes = if let Some(scope) = scope.as_deref() {
                ranked_nodes_in_scope(
                    &database,
                    task_query,
                    candidate_limit,
                    scope,
                    database_node_count,
                    Some(&ContextBuilder::new(&database, &request.repository)),
                    (&mut nodes_by_id, &mut namespace_by_file),
                )
                .await?
            } else {
                ContextBuilder::new(&database, &request.repository)
                    .build_context(task_query, &options)
                    .await?
                    .entry_points
            };
            let focused_queries =
                context_candidate_queries_for(task_query, profile.refines_terms());
            let cue_words = if profile.refines_terms() {
                identifier_cue_words(task_query)
            } else {
                Vec::new()
            };
            let mut focused_nodes = Vec::with_capacity(focused_queries.len());
            for query in focused_queries {
                // A query that is itself a named identifier is the main source of its siblings
                // (e.g. every test of one function), so refined profiles read it deeper.
                let depth = if cue_words.iter().any(|cue| cue.eq_ignore_ascii_case(&query)) {
                    FOCUSED_CUE_DEPTH
                } else {
                    4
                };
                let nodes = if let Some(scope) = scope.as_deref() {
                    ranked_nodes_in_scope(
                        &database,
                        &query,
                        depth,
                        scope,
                        database_node_count,
                        None,
                        (&mut nodes_by_id, &mut namespace_by_file),
                    )
                    .await?
                } else {
                    tokensave::tokensave::ranked_node_search(&database, &query, depth)
                        .await?
                        .into_iter()
                        .map(|result| result.node)
                        .collect()
                };
                for node in &nodes {
                    focused_origin
                        .entry(node.id.clone())
                        .or_insert_with(|| query.clone());
                }
                focused_nodes.push(nodes);
            }
            let cues = if profile.refines_terms() {
                identifier_cue_words(task_query)
            } else {
                Vec::new()
            };
            let mut fts_nodes: Vec<Node> = Vec::new();
            if profile.ranking == Ranking::Rrf {
                fts_nodes = database
                    .search_nodes_bounded(task_query, candidate_limit)
                    .await?
                    .into_iter()
                    .map(|result| result.node)
                    .collect();
            }
            let mut tag = |source: &str, nodes: &[Node]| {
                for (index, node) in nodes.iter().enumerate() {
                    source_tags
                        .entry(node.id.clone())
                        .or_default()
                        .push((source.to_owned(), index + 1));
                }
            };
            for nodes in &focused_nodes {
                tag("focused", nodes);
            }
            tag("task_entry", &task_nodes);
            tag("fts", &fts_nodes);
            let mut nodes = if profile.ranking == Ranking::Rrf {
                rrf_task_nodes(
                    &focused_nodes,
                    &task_nodes,
                    &fts_nodes,
                    &cues,
                    profile.rrf_k,
                    request.limit,
                    candidate_limit,
                )
            } else {
                let focused_cap = (candidate_limit / 2).max(1);
                let mut nodes = Vec::with_capacity(candidate_limit);
                let mut seen = HashSet::new();
                for rank in 0..FOCUSED_CUE_DEPTH {
                    for query_nodes in &focused_nodes {
                        let Some(node) = query_nodes.get(rank) else {
                            continue;
                        };
                        if nodes.len() >= focused_cap {
                            break;
                        }
                        if seen.insert(node.id.clone()) {
                            nodes.push(node.clone());
                        }
                    }
                }
                for node in task_nodes {
                    if nodes.len() >= candidate_limit {
                        break;
                    }
                    if seen.insert(node.id.clone()) {
                        nodes.push(node);
                    }
                }
                nodes
            };
            exact_tier_ids = nodes
                .iter()
                .filter(|node| cues.iter().any(|cue| node.name.eq_ignore_ascii_case(cue)))
                .map(|node| node.id.clone())
                .collect();
            if profile.identifier_cue_tier && profile.ranking == Ranking::Legacy {
                // FR-014: identifier-shaped words get exact-tier treatment; stable promotion.
                let (mut exact, rest): (Vec<Node>, Vec<Node>) = nodes
                    .into_iter()
                    .partition(|node| cues.iter().any(|cue| node.name.eq_ignore_ascii_case(cue)));
                exact.extend(rest);
                nodes = exact;
            }
            nodes
        }
    } else {
        tokensave::tokensave::ranked_node_search_with(
            &database,
            &request.query,
            candidate_limit,
            profile.ranked_name_substrings,
        )
        .await?
        .into_iter()
        .map(|result| result.node)
        .collect()
    };
    let mut candidates = Vec::new();
    let similar_nodes = semantic_candidate_nodes(
        &database,
        &manifest.generation,
        &request.query,
        profile,
        &ranked_nodes,
    )
    .await?;
    let similarity_start = ranked_nodes.len();
    for (position, node) in ranked_nodes.into_iter().chain(similar_nodes).enumerate() {
        let qualified_name = canonical_name_from_database(
            &database,
            &node,
            &mut nodes_by_id,
            &mut namespace_by_file,
        )
        .await?;
        let node_id = node.id.clone();
        let mut candidate = candidate_from_ranked(node, qualified_name, &request.query);
        if position >= similarity_start {
            candidate.match_reason = "similarity";
        } else if profile.smart_context && task_query.is_some() {
            if smart_graph_ids.contains(&node_id) {
                candidate.match_reason = "graph_neighbor";
                candidate.total_score = 1_500;
                candidate.score.text_contains = 1_500;
            } else if let Some(&sc) = smart_scores.get(&node_id) {
                let scaled = (sc * 10.0).clamp(0.0, 60_000.0) as u16;
                candidate.total_score = scaled;
                candidate.score.text_contains = scaled;
            }
        }
        candidates.push(candidate);
    }
    // A fully-qualified query names one canonical symbol. Move the
    // qualified-matching candidates to the front so a qualified lookup cannot
    // be buried behind same-named bare-name matches elsewhere. Unqualified
    // queries keep the shared ranker's order untouched.
    if request.query.contains('.') || request.query.contains("::") {
        let mut matched: Vec<Candidate> = Vec::new();
        let mut rest: Vec<Candidate> = Vec::new();
        for candidate in candidates.drain(..) {
            if candidate.score.qualified_name_suffix > 0 {
                matched.push(candidate);
            } else {
                rest.push(candidate);
            }
        }
        candidates = matched;
        candidates.append(&mut rest);
    }
    // FR-016: C# class-name ranking demotion — when querying a bare type
    // name, keep the type-definition and its exact-name constructors at the
    // top while pushing same-class, non-same-name members to the bottom.
    // This prevents properties / methods of the class from outranking the
    // class definition itself in the shared ranker's output.
    if candidates.len() > 1 && profile.same_class_demotion {
        candidates = demote_same_class_members(candidates);
    }
    let mut warnings = manifest.warnings.clone();
    if stale_served {
        push_stale_served_warnings(&mut warnings, &request.repository, &manifest);
    }
    for path in smart_flow_paths {
        push_warning(&mut warnings, format!("flow_path: {path}"));
    }

    // Name-family sibling co-surfacing: an exact snake_case lookup (e.g.
    // `discover_async`) often has same-module family members (`discover`,
    // `discover_provider_async`, module-level wrappers) that the shared
    // ranker's window misses entirely, forcing extra probing rounds during
    // disambiguation tasks. When a bare snake_case query exact-matches,
    // re-search the family stem and co-surface same-module siblings whose
    // terminal names share the stem, immediately after the exact match.
    // Scoped to plain queries: task-query fanout already interleaves
    // distinct-term results, and qualified lookups name one symbol.
    if task_query.is_none()
        && profile.name_family
        && candidates.first().map(|candidate| candidate.match_reason) == Some("exact_name")
        && request.query.contains('_')
        && !request.query.contains('.')
        && !request.query.contains("::")
    {
        let stem = request.query.split('_').next().unwrap_or("").to_lowercase();
        // Capacity cap: never insert more siblings than the requested result limit has room for,
        // so co-surfacing cannot push ranked candidates out of the response window (no new
        // truncation). candidates is the over-fetched pool, so the cap is 0 whenever the pool fills
        // the window; the family search is then skipped, since its results would be dropped.
        let sibling_cap = request.limit.saturating_sub(candidates.len()).min(4);
        if stem.len() >= 4 && sibling_cap > 0 {
            let family_file = candidates[0].node.file_path.clone();
            let seen_ids: HashSet<String> = candidates
                .iter()
                .map(|candidate| candidate.node.id.clone())
                .collect();
            let sibling_nodes =
                match tokensave::tokensave::ranked_node_search(&database, &stem, candidate_limit)
                    .await
                {
                    Ok(nodes) => nodes,
                    Err(_) => {
                        push_warning(&mut warnings, "name_family_search_failed".to_owned());
                        Vec::new()
                    }
                };
            let mut siblings = Vec::new();
            for result in sibling_nodes {
                if siblings.len() >= sibling_cap {
                    break;
                }
                let node = result.node;
                if node.file_path != family_file
                    || seen_ids.contains(&node.id)
                    || !node.name.to_lowercase().starts_with(&stem)
                {
                    continue;
                }
                let qualified_name = canonical_name_from_database(
                    &database,
                    &node,
                    &mut nodes_by_id,
                    &mut namespace_by_file,
                )
                .await?;
                let path = node.file_path.clone();
                siblings.push(Candidate {
                    node,
                    qualified_name,
                    path,
                    score: ScoreComponents {
                        exact_name: 0,
                        qualified_name_suffix: 0,
                        text_contains: 0,
                    },
                    total_score: 0,
                    match_reason: "name_family",
                    rank: None,
                });
            }
            let insert_at = candidates
                .iter()
                .take_while(|candidate| candidate.match_reason == "exact_name")
                .count()
                .max(1);
            for (offset, sibling) in siblings.into_iter().enumerate() {
                candidates.insert(insert_at + offset, sibling);
            }
        }
    }
    // Coverage tie-break: within a run of equal total scores the shared
    // ranker's order is discovery-order arbitrary, which buried whole
    // namespaces below one dominant cluster on broad discovery queries.
    // Round-robin equal-score candidates by namespace so the returned head
    // covers distinct namespaces before repeating one. Scoped to
    // text_contains runs: exact-name and relevance runs are already
    // precise signals whose order must not be perturbed. Plain broad
    // queries only: the task-query fanout order is a deliberate
    // distinct-terms interleave and must not be reordered here.
    if task_query.is_none() && profile.namespace_ties {
        candidates = diversify_namespace_ties(candidates);
    }
    // A lookup whose head is an exact name match is precise; similarity filler must not displace
    // its page tail.
    if profile.semantic.reserve > 0
        && candidates.first().map(|candidate| candidate.match_reason) != Some("exact_name")
    {
        reserve_similarity_slots(
            &mut candidates,
            request.limit,
            profile.semantic.reserve as usize,
        );
    }
    // The shared ranker's final ordering is authoritative; record it so the
    // response assembly preserves it instead of re-sorting on literal scores.
    for (position, candidate) in candidates.iter_mut().enumerate() {
        candidate.rank = Some(position);
    }
    let wrapper_focus = if let Some(question) = wrapper_question {
        context_inferred_module_wrapper_targets(question, &database).await?
    } else {
        InferredModuleWrapperFocus::NoMatch
    };
    if let Some(capture) = capture {
        // Evaluation hook: the ordered candidate pool before result-limit truncation.
        let mut ordered: Vec<&Candidate> = candidates.iter().collect();
        ordered.sort_by_key(|candidate| candidate.rank.unwrap_or(usize::MAX));
        for candidate in ordered {
            capture.push(CapturedCandidate {
                result: to_find_result_ref(candidate, &manifest.repository_identity),
                focused_query: focused_origin.get(&candidate.node.id).cloned(),
                sources: source_tags
                    .get(&candidate.node.id)
                    .cloned()
                    .unwrap_or_default(),
                tier: if exact_tier_ids.contains(&candidate.node.id) {
                    "exact"
                } else if profile.ranking == Ranking::Rrf {
                    "fused"
                } else {
                    "legacy"
                },
            });
        }
    }
    if profile.smart_context && task_query.is_none() {
        let q_trimmed = request.query.trim();
        let q_low = normalize_query(&request.query);
        let is_interface_query = q_trimmed.starts_with('I')
            && q_trimmed
                .chars()
                .nth(1)
                .is_some_and(|c| c.is_ascii_uppercase());
        let has_literal_match = candidates.iter().any(|c| {
            matches!(
                c.match_reason,
                "exact_name" | "qualified_name_suffix" | "name_family"
            ) || c.score.text_contains > 0
        });
        if has_literal_match {
            let mut pruned = Vec::with_capacity(candidates.len());
            let mut prod_kept = 0usize;
            for c in candidates {
                let is_test = is_test_path(&c.path);
                let literal = matches!(
                    c.match_reason,
                    "exact_name" | "qualified_name_suffix" | "name_family"
                ) || c.score.text_contains > 0
                    || c.node.name.to_ascii_lowercase().contains(&q_low);
                if is_interface_query {
                    if literal || pruned.len() < 10 {
                        pruned.push(c);
                    }
                    continue;
                }
                if !literal && !pruned.is_empty() {
                    continue;
                }
                if is_test && !q_low.contains("test") && prod_kept >= 2 && pruned.len() >= 5 {
                    continue;
                }
                if !is_test {
                    prod_kept += 1;
                }
                if pruned.len() < request.limit.min(8)
                    || c.match_reason == "exact_name"
                    || c.match_reason == "qualified_name_suffix"
                    || matches!(
                        format!("{:?}", c.node.kind).to_lowercase().as_str(),
                        "class" | "interface" | "struct" | "enum" | "trait"
                    )
                    || pruned.is_empty()
                {
                    pruned.push(c);
                }
            }
            candidates = pruned;
        }
    }
    let response = finish_find_response(
        request,
        manifest.repository_identity,
        manifest.generation,
        fingerprint.discovery_ms,
        0,
        warnings,
        candidates,
        total_started,
    )?;
    Ok((response, wrapper_focus))
}

/// Moves up to `reserve` similarity candidates (nearest first) into the last `reserve` slots of the
/// delivered page, so they are not lost behind the symbolic window. Symbolic order is otherwise
/// unchanged; a page already holding them, or too small to spare slots, is left alone.
fn reserve_similarity_slots(candidates: &mut Vec<Candidate>, limit: usize, reserve: usize) {
    let reserve = reserve.min(limit.saturating_sub(1));
    if reserve == 0 {
        return;
    }
    let mut similar: Vec<Candidate> = Vec::new();
    let mut rest: Vec<Candidate> = Vec::new();
    for candidate in candidates.drain(..) {
        if candidate.match_reason == "similarity" && similar.len() < reserve {
            similar.push(candidate);
        } else {
            rest.push(candidate);
        }
    }
    let at = limit.saturating_sub(similar.len()).min(rest.len());
    rest.splice(at..at, similar);
    *candidates = rest;
}

async fn ranked_nodes_in_scope(
    database: &Database,
    query: &str,
    limit: usize,
    scope: &str,
    node_count: usize,
    task_builder: Option<&ContextBuilder<'_>>,
    cache: (
        &mut HashMap<String, Node>,
        &mut HashMap<String, Option<String>>,
    ),
) -> Result<Vec<Node>, RetrievalError> {
    if node_count == 0 {
        return Ok(Vec::new());
    }
    let (nodes_by_id, namespace_by_file) = cache;
    let prefix = format!("{scope}.");
    let nested_prefix = format!(".{prefix}");
    let mut search_limit = limit.min(node_count);
    loop {
        let ranked = if let Some(builder) = task_builder {
            builder
                .build_context(
                    query,
                    &BuildContextOptions {
                        max_nodes: search_limit,
                        max_code_blocks: 0,
                        include_code: false,
                        search_limit,
                        traversal_depth: 1,
                        max_per_file: None,
                        ..BuildContextOptions::default()
                    },
                )
                .await?
                .entry_points
        } else {
            tokensave::tokensave::ranked_node_search(database, query, search_limit)
                .await?
                .into_iter()
                .map(|result| result.node)
                .collect()
        };
        let exhausted = ranked.len() < search_limit || search_limit == node_count;
        let mut scoped = Vec::new();
        for node in ranked {
            let name =
                canonical_name_from_database(database, &node, nodes_by_id, namespace_by_file)
                    .await?;
            if qualified_name_matches(&name, scope)
                || name.starts_with(&prefix)
                || name.contains(&nested_prefix)
            {
                scoped.push(node);
                if scoped.len() == limit {
                    return Ok(scoped);
                }
            }
        }
        if exhausted {
            return Ok(scoped);
        }
        // ponytail: expand the existing ranker's window; DB-side scope filtering if latency grows.
        search_limit = search_limit.saturating_mul(2).min(node_count);
    }
}

pub fn context(request: &ContextRequest) -> Result<ContextResponse, RetrievalError> {
    validate_context_request(request)?;
    let total_started = Instant::now();
    let find_response = find(&context_find_request(request))?;
    context_from_find(
        request,
        find_response,
        total_started,
        &RetrievalProfile::baseline(),
        None,
    )
}

pub async fn context_persisted(
    request: &ContextRequest,
    state_dir: &Path,
) -> Result<ContextResponse, RetrievalError> {
    context_persisted_with_profile(request, state_dir, &RetrievalProfile::baseline()).await
}

/// Profile-selected variant of [`context_persisted`]; the baseline profile is today's behavior.
pub async fn context_persisted_with_profile(
    request: &ContextRequest,
    state_dir: &Path,
    profile: &RetrievalProfile,
) -> Result<ContextResponse, RetrievalError> {
    context_persisted_with_options(request, state_dir, profile, QueryOptions::default()).await
}

/// Profile- and option-selected variant of [`context_persisted`] (ADR 0024).
pub async fn context_persisted_with_options(
    request: &ContextRequest,
    state_dir: &Path,
    profile: &RetrievalProfile,
    options: QueryOptions,
) -> Result<ContextResponse, RetrievalError> {
    with_query_options(
        options,
        context_persisted_captured(request, state_dir, profile, None),
    )
    .await
}

/// Context pipeline with an optional evaluation capture of the ranked candidate pool.
async fn context_persisted_captured(
    request: &ContextRequest,
    state_dir: &Path,
    profile: &RetrievalProfile,
    capture: Option<&mut Vec<CapturedCandidate>>,
) -> Result<ContextResponse, RetrievalError> {
    let mut response =
        with_request_generation_memo(context_pipeline(request, state_dir, profile, capture))
            .await?;
    if profile.smart_context && profile.smart_context_v2 {
        finalize_smart_context_v2(request, &mut response)?;
    }
    Ok(response)
}

async fn context_pipeline(
    request: &ContextRequest,
    state_dir: &Path,
    profile: &RetrievalProfile,
    capture: Option<&mut Vec<CapturedCandidate>>,
) -> Result<ContextResponse, RetrievalError> {
    validate_context_request(request)?;
    let total_started = Instant::now();
    let intents = context_graph_intents_for(&request.question, profile.smart_context);
    let scope = context_opening_scope(&request.question);
    let wrapper_pair_request = scope.is_none()
        && intents.callers
        && !intents.tests
        && !intents.impact
        && context_has_sync_async_wrapper_intent(&request.question);
    let mut find_request = context_find_request(request);
    if profile.smart_context || wrapper_pair_request {
        // Keep the internal candidate pool whole; the public response still uses the caller's budget.
        find_request.max_bytes = MAX_CONTEXT_RESPONSE_BYTES;
    }
    let task_query =
        (request.question.split_whitespace().count() >= 3).then_some(request.question.as_str());
    let mut local_pool: Vec<CapturedCandidate> = Vec::new();
    let (find_response, inferred_wrapper_focus) = find_persisted_with_candidate_limit(
        &find_request,
        state_dir,
        find_request.limit,
        task_query,
        wrapper_pair_request.then_some(request.question.as_str()),
        profile,
        capture.is_some().then_some(&mut local_pool),
    )
    .await?;
    if let Some(out) = capture {
        out.append(&mut local_pool);
    }
    let response = context_from_find(
        request,
        find_response,
        total_started,
        profile,
        Some(state_dir),
    )?;
    if !intents.any() {
        return Ok(response);
    }
    let wrapper_targets = scope
        .as_deref()
        .filter(|_| intents.callers && !intents.tests && !intents.impact)
        .and_then(|scope| context_module_wrapper_targets(&request.question, scope));
    if let (Some(scope), Some(targets)) = (scope.as_deref(), wrapper_targets) {
        return compose_module_scoped_wrapper_context(
            request,
            state_dir,
            response,
            scope,
            &targets,
            total_started,
            profile,
        )
        .await;
    }
    if wrapper_pair_request {
        let mut response = response;
        match inferred_wrapper_focus {
            InferredModuleWrapperFocus::Resolved { scope, targets } => {
                return compose_module_scoped_wrapper_context(
                    request,
                    state_dir,
                    response,
                    &scope,
                    &targets,
                    total_started,
                    profile,
                )
                .await;
            }
            InferredModuleWrapperFocus::Incomplete => {
                push_warning(
                    &mut response.warnings,
                    "wrapper_candidate_lookup_incomplete".to_owned(),
                );
                if !response
                    .unsupported_semantics
                    .iter()
                    .any(|item| item == "wrapper_candidate_lookup_incomplete")
                {
                    response
                        .unsupported_semantics
                        .push("wrapper_candidate_lookup_incomplete".to_owned());
                }
                response.truncated = true;
                response.truncation_reason = Some("exact_name_lookup_limit".to_owned());
            }
            InferredModuleWrapperFocus::Ambiguous => push_warning(
                &mut response.warnings,
                "ambiguous_symbol_identity".to_owned(),
            ),
            InferredModuleWrapperFocus::Missing => {
                push_warning(&mut response.warnings, "symbol_not_found".to_owned());
                if !response
                    .unsupported_semantics
                    .iter()
                    .any(|item| item == "qualified_symbol_lookup_missed")
                {
                    response
                        .unsupported_semantics
                        .push("qualified_symbol_lookup_missed".to_owned());
                }
            }
            InferredModuleWrapperFocus::NoMatch => {}
        }
        return Ok(response);
    }
    if response
        .evidence
        .iter()
        .any(|item| item.reason == "qualified_scope_for_question")
    {
        // A module scope is not a callable anchor; only explicit method anchors enter graph traversal.
        return Ok(response);
    }
    if profile.smart_context {
        let already_has_graph = response
            .evidence
            .iter()
            .any(|item| item.symbol.match_reason == "graph_neighbor");
        let has_named_anchor = context_named_identifier(&request.question).is_some();
        if (already_has_graph && !intents.impact && !intents.tests) || !has_named_anchor {
            return Ok(response);
        }
    }
    compose_persisted_graph_context(
        request,
        state_dir,
        response,
        intents,
        total_started,
        profile,
    )
    .await
}

fn validate_context_request(request: &ContextRequest) -> Result<(), RetrievalError> {
    if !request.repository.is_dir() {
        return Err(RetrievalError::InvalidRepository);
    }
    if request.question.trim().is_empty()
        || request.question.chars().count() > MAX_CONTEXT_QUESTION_CHARS
    {
        return Err(RetrievalError::InvalidQuery);
    }
    if request.limit == 0
        || request.limit > MAX_CONTEXT_RESULTS
        || request.max_bytes == 0
        || request.max_bytes > MAX_CONTEXT_RESPONSE_BYTES
    {
        return Err(RetrievalError::ResponseBudgetTooSmall);
    }
    Ok(())
}

fn context_find_request(request: &ContextRequest) -> FindRequest {
    FindRequest {
        repository: request.repository.clone(),
        query: context_search_query(&request.question),
        // Context drops container/reference rows after ranking, so retain a
        // small candidate headroom to fill the caller's requested evidence
        // limit. The shared ranker performs its own bounded relevance
        // over-fetch on top of this.
        limit: request
            .limit
            .saturating_mul(CONTEXT_CANDIDATE_OVERFETCH_FACTOR)
            .max(1),
        max_bytes: request.max_bytes,
    }
}

fn context_search_query(question: &str) -> String {
    if context_is_direct_identifier_lookup(question) {
        context_named_identifier(question)
            .map(|identifier| canonical_qualified_identifier(&identifier))
            .unwrap_or_else(|| question.trim().to_owned())
    } else {
        question.trim().to_owned()
    }
}

#[cfg(test)]
fn context_candidate_queries(question: &str) -> Vec<String> {
    context_candidate_queries_for(question, false)
}

/// Relationship-intent words name a graph operation, not a part of the question; under
/// refined profiles they never form a focused query (FR-036).
const RELATIONSHIP_INTENT_WORDS: &[&str] = &[
    "caller", "callers", "callee", "callees", "use", "uses", "import", "imports", "test", "tests",
    "impact",
];

fn context_candidate_queries_for(question: &str, refine_intent_words: bool) -> Vec<String> {
    const FRAMING_WORDS: &[&str] = &[
        "all",
        "and",
        "authoritative",
        "budget",
        "call",
        "calls",
        "complete",
        "exact",
        "explain",
        "find",
        "from",
        "how",
        "identify",
        "its",
        "into",
        "return",
        "result",
        "results",
        "the",
        "their",
        "two",
        "under",
        "what",
        "where",
        "which",
        "with",
    ];
    let terms = question
        .split(|character: char| !(character.is_ascii_alphanumeric() || character == '_'))
        .filter_map(|word| {
            let normalized = word.to_ascii_lowercase();
            (normalized.len() >= 2
                && !FRAMING_WORDS.contains(&normalized.as_str())
                && !(refine_intent_words
                    && RELATIONSHIP_INTENT_WORDS.contains(&normalized.as_str())))
            .then_some(normalized)
        })
        .collect::<Vec<_>>();
    let mut queries = question
        .split(|character: char| {
            !(character.is_ascii_alphanumeric()
                || character == '_'
                || character == '.'
                || character == ':')
        })
        .filter_map(|token| {
            let token = token.trim_matches(['.', ':']);
            (token.contains('_')
                || ((token.contains('.') || token.contains("::")) && !is_source_file_token(token)))
            .then(|| canonical_qualified_identifier(token).to_ascii_lowercase())
        })
        .collect::<Vec<_>>();
    // A test-oriented question naming a single `.py` file also yields the
    // canonical dotted module and the module-qualified named identifier so
    // focused discovery can address the file's exact tests.
    let python_files = question
        .split_whitespace()
        .filter_map(|word| {
            let path = word.trim_matches(|character: char| {
                !(character.is_ascii_alphanumeric()
                    || matches!(character, '/' | '\\' | '.' | '_' | '-'))
            });
            is_python_path(path).then_some(path)
        })
        .collect::<Vec<_>>();
    if let [path] = python_files.as_slice() {
        if is_test_path(path) {
            if let Some(module) = python_module_name(path) {
                queries.push(module.to_ascii_lowercase());
                if let Some(identifier) = context_named_identifier(question) {
                    queries.push(format!("{module}.{identifier}").to_ascii_lowercase());
                }
            }
        }
    }
    if terms.len() <= 3 {
        if !terms.is_empty() {
            queries.push(terms.join(" "));
        }
    } else {
        queries.extend(terms.windows(3).map(|window| window.join(" ")));
    }
    queries.retain(|query| !query.is_empty());
    let mut seen = HashSet::new();
    queries.retain(|query| seen.insert(query.clone()));
    queries
}

/// Results read from a focused sub-query that is itself a named identifier (refined profiles).
const FOCUSED_CUE_DEPTH: usize = 6;

/// Identifier-shaped words in natural-language text: camelCase, snake_case, `$`, or
/// digit-bearing words (FR-014).
fn identifier_cue_words(question: &str) -> Vec<String> {
    let mut seen = HashSet::new();
    question
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '$'))
        .filter(|token| token.len() >= 3)
        .filter(|token| {
            let has_hump = token
                .as_bytes()
                .windows(2)
                .any(|pair| pair[0].is_ascii_lowercase() && pair[1].is_ascii_uppercase());
            let has_digit_and_letter = token.bytes().any(|b| b.is_ascii_digit())
                && token.bytes().any(|b| b.is_ascii_alphabetic());
            has_hump || token.contains('_') || token.contains('$') || has_digit_and_letter
        })
        .map(str::to_owned)
        .filter(|token| seen.insert(token.to_ascii_lowercase()))
        .collect()
}

/// RRF fusion of the task-query sources (focused sub-queries, task entry points, FTS),
/// with identifier-cue matches in the exact tier and a per-part floor.
fn rrf_task_nodes(
    focused_nodes: &[Vec<Node>],
    task_nodes: &[Node],
    fts_nodes: &[Node],
    cues: &[String],
    rrf_k: u32,
    page: usize,
    candidate_limit: usize,
) -> Vec<Node> {
    let mut by_id: HashMap<String, Node> = HashMap::new();
    let mut lists: Vec<(&str, Vec<String>)> = Vec::new();
    for nodes in focused_nodes {
        lists.push(("focused", nodes.iter().map(|n| n.id.clone()).collect()));
    }
    lists.push((
        "task_entry",
        task_nodes.iter().map(|n| n.id.clone()).collect(),
    ));
    lists.push(("fts", fts_nodes.iter().map(|n| n.id.clone()).collect()));
    for node in focused_nodes
        .iter()
        .flatten()
        .chain(task_nodes)
        .chain(fts_nodes)
    {
        by_id.entry(node.id.clone()).or_insert_with(|| node.clone());
    }
    let fused = crate::fusion::rrf_fuse(&lists, rrf_k);
    let exact: HashSet<String> = by_id
        .values()
        .filter(|node| {
            !is_context_non_definition_kind(&format!("{:?}", node.kind).to_lowercase())
                && cues.iter().any(|cue| node.name.eq_ignore_ascii_case(cue))
        })
        .map(|node| node.id.clone())
        .collect();
    let order = crate::fusion::apply_exact_tier(fused.into_iter().map(|f| f.id).collect(), &exact);
    let part_tops: Vec<String> = focused_nodes
        .iter()
        .filter_map(|nodes| nodes.first().map(|n| n.id.clone()))
        .collect();
    let order = crate::fusion::apply_part_floor(order, &part_tops, &exact, page);
    order
        .into_iter()
        .take(candidate_limit)
        .filter_map(|id| by_id.remove(&id))
        .collect()
}

fn context_derived_identifier_cues(question: &str) -> Vec<String> {
    // ponytail: -ery→-er is heuristic (battery→batter); use a lexicon only if corpus errors warrant it.
    let mut seen = HashSet::new();
    question
        .split(|character: char| !(character.is_ascii_alphanumeric() || character == '_'))
        .filter_map(|word| {
            let normalized = word.to_ascii_lowercase();
            normalized
                .strip_suffix("ery")
                .filter(|stem| stem.len() >= 4)
                .map(|stem| format!("{stem}er"))
        })
        .filter(|cue| seen.insert(cue.clone()))
        .take(4)
        .collect()
}

fn context_identifier_name_matches_cue(name: &str, cue: &str) -> bool {
    name.split(['.', '_'])
        .any(|part| part.eq_ignore_ascii_case(cue))
}

/// Normalizes a qualified identifier into the product's dotted canonical form.
///
/// Control-style `::` boundaries become `.` and the Python module segment's
/// file extension is dropped (`shared_storage_backends.py::SharedStorageBackend`
/// becomes `shared_storage_backends.SharedStorageBackend`), matching the
/// indexed module-based qualified names. Identifiers without any `::`
/// boundary are returned unchanged.
fn canonical_qualified_identifier(identifier: &str) -> String {
    identifier
        .split(':')
        .filter(|segment| !segment.is_empty())
        .enumerate()
        .map(|(position, segment)| {
            if position == 0 {
                segment.trim_end_matches(".py").to_owned()
            } else {
                segment.to_owned()
            }
        })
        .collect::<Vec<_>>()
        .join(".")
}

fn context_opening_scope(question: &str) -> Option<String> {
    let mut words = question.split_whitespace();
    // ponytail: opening `In <scope>` grammar only; extend on a new reproducer.
    if !words
        .next()
        .is_some_and(|word| word.eq_ignore_ascii_case("in"))
    {
        return None;
    }
    words
        .next()
        .map(|word| word.trim_matches(['`', ',', ':']))
        .filter(|word| !is_source_file_token(word))
        .map(canonical_qualified_identifier)
        .filter(|identifier| identifier.contains('.'))
}

fn context_module_wrapper_targets(question: &str, scope: &str) -> Option<Vec<String>> {
    let tokens = question
        .split(|character: char| {
            !(character.is_ascii_alphanumeric() || matches!(character, '_' | '.' | ':'))
        })
        .filter(|token| !token.is_empty())
        .collect::<Vec<_>>();
    let scope_index = tokens
        .iter()
        .position(|token| canonical_qualified_identifier(token) == scope)?;
    let (method_index, class, method) =
        tokens
            .iter()
            .enumerate()
            .skip(scope_index + 1)
            .find_map(|(index, token)| {
                let qualified = canonical_qualified_identifier(token);
                let relative = qualified
                    .strip_prefix(&format!("{scope}."))
                    .unwrap_or(&qualified);
                let (class, method) = relative.split_once('.')?;
                (!class.is_empty() && !method.is_empty() && !method.contains('.'))
                    .then(|| (index, class.to_owned(), method.to_owned()))
            })?;
    let sibling = tokens
        .iter()
        .enumerate()
        .skip(method_index + 1)
        .find(|(_, token)| token.eq_ignore_ascii_case("and"))
        .and_then(|(index, _)| tokens.get(index + 1))?;
    if sibling.contains('.')
        || sibling.contains(':')
        || !sibling.chars().enumerate().all(|(index, character)| {
            character == '_'
                || character.is_ascii_alphanumeric() && (index > 0 || !character.is_ascii_digit())
        })
    {
        return None;
    }
    Some(vec![
        format!("{scope}.{class}.{method}"),
        format!("{scope}.{class}.{sibling}"),
    ])
}

fn context_has_sync_async_wrapper_intent(question: &str) -> bool {
    let mut synchronous = false;
    let mut asynchronous = false;
    let mut wrappers = false;
    for word in question.split(|character: char| !character.is_ascii_alphanumeric()) {
        synchronous |=
            word.eq_ignore_ascii_case("sync") || word.eq_ignore_ascii_case("synchronous");
        asynchronous |=
            word.eq_ignore_ascii_case("async") || word.eq_ignore_ascii_case("asynchronous");
        wrappers |= word.eq_ignore_ascii_case("wrapper") || word.eq_ignore_ascii_case("wrappers");
    }
    synchronous && asynchronous && wrappers
}

#[derive(Debug)]
enum InferredModuleWrapperFocus {
    Resolved { scope: String, targets: Vec<String> },
    Incomplete,
    Ambiguous,
    Missing,
    NoMatch,
}

fn is_context_wrapper_method_kind(kind: &NodeKind) -> bool {
    matches!(
        kind,
        NodeKind::Method
            | NodeKind::SingletonMethod
            | NodeKind::StructMethod
            | NodeKind::AbstractMethod
    )
}

async fn context_inferred_module_wrapper_targets(
    question: &str,
    database: &Database,
) -> Result<InferredModuleWrapperFocus, RetrievalError> {
    // `get_nodes_by_name` caps exact bare-name results at 200.
    const EXACT_NAME_LOOKUP_LIMIT: usize = 200;
    // ponytail: four exact cue names; report incomplete beyond this cap, widen only if verified queries need it.
    const MAX_METHOD_CUES: usize = 4;
    const REQUEST_WORDS: &[&str] = &[
        "a",
        "and",
        "as",
        "async",
        "asynchronous",
        "call",
        "calls",
        "disambiguate",
        "each",
        "exact",
        "find",
        "for",
        "from",
        "identify",
        "in",
        "include",
        "including",
        "level",
        "module",
        "name",
        "names",
        "of",
        "or",
        "path",
        "paths",
        "return",
        "returns",
        "show",
        "symbol",
        "symbols",
        "sync",
        "synchronous",
        "the",
        "their",
        "to",
        "what",
        "which",
        "with",
        "wrapper",
        "wrappers",
    ];
    let mut terms = Vec::new();
    for word in question.split(|character: char| !character.is_ascii_alphanumeric()) {
        let word = word.to_ascii_lowercase();
        if word.len() >= 3 && !REQUEST_WORDS.contains(&word.as_str()) && !terms.contains(&word) {
            terms.push(word);
        }
    }
    let module_terms = terms
        .iter()
        .filter(|term| context_derived_identifier_cues(term).is_empty())
        .cloned()
        .collect::<Vec<_>>();
    let mut method_terms = terms;
    let derived_cues = context_derived_identifier_cues(question);
    method_terms.extend(derived_cues.iter().cloned());
    if module_terms.is_empty() || method_terms.is_empty() {
        return Ok(InferredModuleWrapperFocus::NoMatch);
    }

    let mut method_cues = derived_cues;
    method_cues.extend(method_terms.iter().cloned());
    let mut seen_cues = HashSet::new();
    method_cues.retain(|cue| seen_cues.insert(cue.clone()));
    if method_cues.len() > MAX_METHOD_CUES {
        return Ok(InferredModuleWrapperFocus::Incomplete);
    }
    if method_cues.is_empty() {
        return Ok(InferredModuleWrapperFocus::NoMatch);
    }

    let mut pairs: Vec<(String, String, Vec<String>)> = Vec::new();
    let mut nodes_by_id = HashMap::new();
    let mut namespace_by_file = HashMap::new();
    let mut seen_async_ids = HashSet::new();
    let mut candidate_count = 0usize;
    let mut missing_sibling = false;
    let mut ambiguous = false;
    for cue in method_cues {
        let asynchronous_name = format!("{cue}_async");
        let asynchronous_nodes = database.get_nodes_by_name(&asynchronous_name).await?;
        if asynchronous_nodes.len() >= EXACT_NAME_LOOKUP_LIMIT {
            return Ok(InferredModuleWrapperFocus::Incomplete);
        }
        candidate_count = candidate_count.saturating_add(asynchronous_nodes.len());
        if candidate_count > EXACT_NAME_LOOKUP_LIMIT {
            return Ok(InferredModuleWrapperFocus::Incomplete);
        }
        for asynchronous in asynchronous_nodes {
            if asynchronous.name != asynchronous_name
                || !is_context_wrapper_method_kind(&asynchronous.kind)
                || !seen_async_ids.insert(asynchronous.id.clone())
            {
                continue;
            }
            let qualified_name = canonical_name_from_database(
                database,
                &asynchronous,
                &mut nodes_by_id,
                &mut namespace_by_file,
            )
            .await?;
            let Some((container, method)) = qualified_name.rsplit_once('.') else {
                continue;
            };
            let Some((scope, class)) = container.rsplit_once('.') else {
                continue;
            };
            let Some(synchronous_method) = method.strip_suffix("_async") else {
                continue;
            };
            if synchronous_method.is_empty()
                || !module_terms
                    .iter()
                    .any(|term| context_identifier_name_matches_cue(scope, term))
                || !method_terms
                    .iter()
                    .any(|term| context_identifier_name_matches_cue(synchronous_method, term))
            {
                continue;
            }

            let exact_async = database
                .get_nodes_by_qualified_name(&asynchronous.qualified_name)
                .await?
                .into_iter()
                .filter(|node| {
                    node.qualified_name == asynchronous.qualified_name
                        && is_context_wrapper_method_kind(&node.kind)
                })
                .collect::<Vec<_>>();
            if exact_async.is_empty() {
                return Ok(InferredModuleWrapperFocus::Incomplete);
            }
            if exact_async.len() != 1 || exact_async[0].id != asynchronous.id {
                ambiguous = true;
                continue;
            }

            let synchronous_name = format!("{scope}.{class}.{synchronous_method}");
            let separator = if asynchronous.qualified_name.contains("::") {
                "::"
            } else {
                "."
            };
            let Some((raw_container, _)) = asynchronous.qualified_name.rsplit_once(separator)
            else {
                continue;
            };
            let raw_synchronous_name = format!("{raw_container}{separator}{synchronous_method}");
            let synchronous_nodes = database
                .get_nodes_by_qualified_name(&raw_synchronous_name)
                .await?
                .into_iter()
                .filter(|node| {
                    node.qualified_name == raw_synchronous_name
                        && node.name == synchronous_method
                        && is_context_wrapper_method_kind(&node.kind)
                })
                .collect::<Vec<_>>();
            if synchronous_nodes.is_empty() {
                missing_sibling = true;
                continue;
            }
            if synchronous_nodes.len() != 1
                || synchronous_nodes[0].file_path != asynchronous.file_path
            {
                ambiguous = true;
                continue;
            }

            let targets = vec![synchronous_name, qualified_name.clone()];
            if !pairs.iter().any(|(path, pair_scope, pair_targets)| {
                path == &asynchronous.file_path && pair_scope == scope && pair_targets == &targets
            }) {
                pairs.push((asynchronous.file_path, scope.to_owned(), targets));
            }
        }
    }

    if ambiguous || pairs.len() > 1 || missing_sibling && !pairs.is_empty() {
        return Ok(InferredModuleWrapperFocus::Ambiguous);
    }
    if let Some((_, scope, targets)) = pairs.pop() {
        return Ok(InferredModuleWrapperFocus::Resolved { scope, targets });
    }
    Ok(if missing_sibling {
        InferredModuleWrapperFocus::Missing
    } else {
        InferredModuleWrapperFocus::NoMatch
    })
}

fn context_is_direct_identifier_lookup(question: &str) -> bool {
    let compound = question
        .split(|character: char| {
            !(character.is_ascii_alphanumeric()
                || character == '_'
                || character == '.'
                || character == ':')
        })
        .map(|token| token.trim_matches(['.', ':']))
        .filter(|token| {
            token.contains('_')
                || ((token.contains('.') || token.contains("::")) && !is_source_file_token(token))
        })
        .take(2)
        .count()
        > 1
        || question.split_whitespace().any(|word| {
            matches!(
                word.trim_matches(|character: char| !character.is_ascii_alphanumeric())
                    .to_ascii_lowercase()
                    .as_str(),
                "both" | "compare" | "versus" | "vs"
            )
        });
    !compound && context_named_identifier(question).is_some()
}

/// Reports whether an indexed qualified name resolves to the requested
/// canonical identifier: exact match, or the indexed name ending in the
/// identifier (the product prefixes repository-root segments, e.g.
/// `RaceStrategyDesktop.backend.app...` vs a question rooted at `app...`).
fn qualified_name_matches(qualified_name: &str, target: &str) -> bool {
    let target_suffix = format!(".{target}");
    qualified_name == target || qualified_name.ends_with(&target_suffix)
}

/// True for node kinds that are containers or pure references rather than
/// definitions. The shared ranker already tiers these below definitions; the
/// context layer uses this to strip them from evidence whenever a
/// definition-tier candidate is present, keeping bounded results focused on
/// the symbols the question is actually about.
fn is_context_non_definition_kind(kind: &str) -> bool {
    matches!(
        kind,
        "module"
            | "package"
            | "namespace"
            | "scalapackage"
            | "gopackage"
            | "kotlinpackage"
            | "pascalunit"
            | "library"
            | "file"
            | "doc"
            | "genericparam"
            | "pascalprogram"
            | "use"
            | "include"
            | "annotationusage"
            | "decorator"
    )
}

fn is_source_file_token(token: &str) -> bool {
    let lower = token.to_ascii_lowercase();
    [
        ".cs", ".py", ".js", ".ts", ".tsx", ".java", ".go", ".rs", ".rb",
    ]
    .iter()
    .any(|extension| lower.ends_with(extension))
}

fn context_named_identifier(question: &str) -> Option<String> {
    let tokens: Vec<&str> = question
        .split(|character: char| {
            !(character.is_ascii_alphanumeric()
                || character == '_'
                || character == '.'
                || character == ':')
        })
        .filter(|token| !token.is_empty())
        .collect();
    if let Some(qualified) = tokens
        .iter()
        .filter(|token| {
            let token = token.trim_matches(&['.', ':'][..]);
            (token.contains('.') || token.contains("::")) && !is_source_file_token(token)
        })
        .max_by_key(|token| token.len())
    {
        return Some(qualified.trim_matches(&['.', ':'][..]).to_owned());
    }
    if let Some(identifier) = tokens
        .iter()
        .enumerate()
        .filter(|(index, token)| {
            let token = token.trim_matches(&['.', ':'][..]);
            let starts_uppercase = token
                .chars()
                .next()
                .is_some_and(|character| character.is_ascii_uppercase());
            let question_word = matches!(
                token,
                "Where"
                    | "What"
                    | "Which"
                    | "Show"
                    | "Explain"
                    | "Disambiguate"
                    | "Find"
                    | "How"
                    | "Does"
                    | "Is"
                    | "The"
                    | "And"
                    | "Impact"
            );
            let source_path_prefix = tokens
                .get(index + 1)
                .is_some_and(|next| is_source_file_token(next));
            !source_path_prefix
                && !is_source_file_token(token)
                && (token.contains('_')
                    || (starts_uppercase && !question_word)
                    || token
                        .chars()
                        .skip(1)
                        .any(|character| character.is_ascii_uppercase()))
        })
        .max_by_key(|(_, token)| token.len())
        .map(|(_, token)| token)
    {
        return Some(identifier.trim_matches(&['.', ':'][..]).to_owned());
    }
    None
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
struct ContextGraphIntents {
    callers: bool,
    callees: bool,
    tests: bool,
    implementations: bool,
    constructors: bool,
    imports: bool,
    impact: bool,
}

impl ContextGraphIntents {
    fn any(&self) -> bool {
        self.callers
            || self.callees
            || self.tests
            || self.implementations
            || self.constructors
            || self.imports
            || self.impact
    }
}

fn context_graph_intents(question: &str) -> ContextGraphIntents {
    context_graph_intents_for(question, false)
}

fn context_graph_intents_for(question: &str, smart: bool) -> ContextGraphIntents {
    let normalized = normalize_query(question);
    let tokens: Vec<&str> = normalized
        .split(|character: char| !character.is_ascii_alphanumeric())
        .filter(|token| !token.is_empty())
        .collect();
    let has = |terms: &[&str]| tokens.iter().any(|token| terms.contains(token));
    ContextGraphIntents {
        callers: has(&[
            "caller",
            "callers",
            "calls",
            "call",
            "usage",
            "exercises",
            "exercised",
            "wrapper",
            "wrappers",
        ]) || (smart && has(&["invoke", "invokes"])),
        callees: smart
            && has(&[
                "callee",
                "callees",
                "chain",
                "wraps",
                "wrap",
                "wrapped",
                "delegate",
                "delegates",
            ]),
        tests: has(&["test", "tests", "tested", "testing"])
            || (smart
                && has(&[
                    "pytest", "cover", "covers", "covering", "coverage", "verify", "verifies",
                ])),
        implementations: smart
            && (has(&[
                "implement",
                "implements",
                "implementing",
                "implementation",
                "implementations",
            ]) || (has(&["interface"]) && has(&["which", "what", "classes"]))),
        constructors: smart
            && has(&[
                "constructor",
                "constructors",
                "overload",
                "overloads",
                "instantiated",
                "instantiates",
                "instantiate",
            ]),
        imports: smart && has(&["import", "imports", "imported"]),
        impact: has(&[
            "impact",
            "affected",
            "affect",
            "depend",
            "dependency",
            "dependencies",
            "changes",
            "change",
        ]),
    }
}

struct StagedGraphItems {
    operation: &'static str,
    reason: &'static str,
    candidate_count: usize,
    items: std::collections::VecDeque<(FindResult, &'static str, ContextRelationshipEvidence)>,
}

/// Collects the graph stages (tests, callers, impact) for one anchor symbol. Warnings,
/// unsupported semantics, and upstream truncation flow into `response`; the returned flag is
/// false when any requested stage could not be composed.
async fn collect_graph_stages(
    request: &ContextRequest,
    state_dir: &Path,
    response: &mut ContextResponse,
    intents: ContextGraphIntents,
    symbol: &str,
    profile: &RetrievalProfile,
) -> (Vec<StagedGraphItems>, bool) {
    let symbol = symbol.to_owned();
    let mut composed_all = true;
    let mut staged: Vec<StagedGraphItems> = Vec::new();
    let tests = if intents.tests {
        // Scoped callers-only tests evidence: the standalone code_tests tool
        // enriches empty results with type-reference fallbacks, but composed
        // context responses must stay byte-comparable to the callers-only
        // baseline so extra fallback evidence cannot displace other facets
        // through the response byte budget.
        match related_tests_persisted_inner(
            &TestsRequest {
                repository: request.repository.clone(),
                symbol: symbol.clone(),
                limit: MAX_INTERNAL_RELATION_RESULTS,
                max_bytes: MAX_INTERNAL_RELATION_BYTES,
            },
            state_dir,
            false,
            profile,
        )
        .await
        {
            Ok(tests) => Some(tests),
            Err(_) => {
                composed_all = false;
                None
            }
        }
    } else {
        None
    };
    if let Some(tests) = tests {
        for warning in tests.warnings {
            push_warning(&mut response.warnings, warning);
        }
        for semantic in tests.unsupported_semantics {
            if !response.unsupported_semantics.contains(&semantic) {
                response.unsupported_semantics.push(semantic);
            }
        }
        if tests.truncated {
            response.truncated = true;
            response
                .truncation_reason
                .get_or_insert_with(|| "context_budget".to_owned());
        }
        let candidate_count = tests.result_count.saturating_add(tests.omitted_count);
        let mut items = std::collections::VecDeque::new();
        for test in tests.results.into_iter().take(request.limit.max(1)) {
            let kind: &'static str = if test.evidence_kind == "transitive_call" {
                "transitive_test_call"
            } else {
                "direct_test_call"
            };
            let find_symbol = context_find_result_from_relationship_symbol(test.test.clone(), kind);
            items.push_back((
                find_symbol,
                kind,
                ContextRelationshipEvidence {
                    relationship_kind: kind,
                    target: test.target.clone(),
                    resolution_kind: test.resolution_kind,
                    confidence: test.confidence,
                    provenance: test.provenance.clone(),
                },
            ));
        }
        staged.push(StagedGraphItems {
            operation: "code_tests",
            reason: "locate direct tests that call the selected symbol",
            candidate_count,
            items,
        });
    }
    let callers = if intents.callers {
        match relationships_persisted_with_profile(
            &RelationshipsRequest {
                symbol_id: None,
                repository: request.repository.clone(),
                symbol: symbol.clone(),
                kind: RelationshipQueryKind::Callers,
                depth: 1,
                limit: MAX_INTERNAL_RELATION_RESULTS,
                max_bytes: MAX_INTERNAL_RELATION_BYTES,
            },
            state_dir,
            profile,
        )
        .await
        {
            Ok(relations) => Some(relations),
            Err(_) => {
                composed_all = false;
                None
            }
        }
    } else {
        None
    };
    if let Some(relations) = callers {
        for warning in relations.warnings {
            push_warning(&mut response.warnings, warning);
        }
        for semantic in relations.unsupported_semantics {
            if !response.unsupported_semantics.contains(&semantic) {
                response.unsupported_semantics.push(semantic);
            }
        }
        let candidate_count = relations
            .result_count
            .saturating_add(relations.omitted_count);
        let mut items = std::collections::VecDeque::new();
        for result in relations.results.into_iter().take(request.limit.max(1)) {
            let find_symbol =
                context_find_result_from_relationship_symbol(result.source.clone(), "direct_call");
            items.push_back((
                find_symbol,
                "direct_call",
                ContextRelationshipEvidence {
                    relationship_kind: "direct_call",
                    target: result.target.clone(),
                    resolution_kind: result.resolution_kind,
                    confidence: result.confidence,
                    provenance: result.provenance.clone(),
                },
            ));
        }
        staged.push(StagedGraphItems {
            operation: "code_relationships",
            reason: "locate direct callers of the selected symbol",
            candidate_count,
            items,
        });
    }
    let impact = if intents.impact {
        match impact_persisted(
            &ImpactRequest {
                repository: request.repository.clone(),
                symbol: symbol.clone(),
                depth: 1,
                limit: MAX_IMPACT_RESULTS,
                max_bytes: MAX_IMPACT_RESPONSE_BYTES,
            },
            state_dir,
        )
        .await
        {
            Ok(impact) => Some(impact),
            Err(_) => {
                composed_all = false;
                None
            }
        }
    } else {
        None
    };
    if let Some(impact) = impact {
        for warning in impact.warnings {
            push_warning(&mut response.warnings, warning);
        }
        for semantic in impact.unsupported_semantics {
            if !response.unsupported_semantics.contains(&semantic) {
                response.unsupported_semantics.push(semantic);
            }
        }
        let candidate_count = impact.result_count.saturating_add(impact.omitted_count);
        let mut items = std::collections::VecDeque::new();
        for result in impact.results.into_iter().take(request.limit.max(1)) {
            let find_symbol = context_find_result_from_relationship_symbol(
                result.affected.clone(),
                "impact_affected",
            );
            items.push_back((
                find_symbol,
                "impact_affected",
                ContextRelationshipEvidence {
                    relationship_kind: "impact_affected",
                    target: result.cause.clone(),
                    resolution_kind: "derived_from_relationships",
                    confidence: result.classification,
                    provenance: result
                        .hops
                        .first()
                        .map(|hop| hop.provenance.clone())
                        .unwrap_or_else(|| RelationshipProvenance {
                            path: result.affected.path.clone(),
                            span: result.affected.span.clone(),
                            extractor: CSHARP_EXTRACTOR_VERSION,
                        }),
                },
            ));
        }
        staged.push(StagedGraphItems {
            operation: "code_impact",
            reason: "explain which symbols depend on the selected symbol",
            candidate_count,
            items,
        });
        // Tier 2 polish (ADR 0024): when code_impact returns 0 callable dependents
        // (common for class/interface targets like EngineeringCacheService), fall back
        // to incoming References on the symbol and any matching I<Name> interface
        // already surfaced in response.evidence.
        if profile.smart_context && profile.smart_context_v2 && candidate_count == 0 {
            let mut qualified_classes: Vec<String> = Vec::new();
            for ev in &response.evidence {
                if ev.symbol.name == symbol {
                    let candidate = if ev.symbol.kind == "constructor" {
                        ev.symbol
                            .qualified_name
                            .rsplit_once('.')
                            .map(|(owner, _)| owner.to_owned())
                    } else {
                        Some(ev.symbol.qualified_name.clone())
                    };
                    if let Some(qname) = candidate {
                        if qname.contains('.') && !qualified_classes.contains(&qname) {
                            qualified_classes.push(qname);
                        }
                    }
                }
            }
            let mut iface_targets: Vec<String> = Vec::new();
            let mut class_targets: Vec<String> = Vec::new();
            if !qualified_classes.is_empty() {
                for qname in &qualified_classes {
                    if let Some((ns, simple)) = qname.rsplit_once('.') {
                        if !simple.starts_with('I') || simple.len() < 2 {
                            let iface_name = format!("I{simple}");
                            let qualified_iface = format!("{ns}.{iface_name}");
                            if !iface_targets.contains(&qualified_iface) {
                                iface_targets.push(qualified_iface);
                            }
                            for ev in &response.evidence {
                                if ev.symbol.name == iface_name
                                    && !iface_targets.contains(&ev.symbol.qualified_name)
                                {
                                    iface_targets.push(ev.symbol.qualified_name.clone());
                                }
                            }
                        }
                    }
                    if !class_targets.contains(qname) {
                        class_targets.push(qname.clone());
                    }
                }
            } else {
                let simple = symbol.rsplit_once('.').map_or(symbol.as_str(), |(_, s)| s);
                if (!simple.starts_with('I') || simple.len() < 2) && !simple.is_empty() {
                    let iface_name = match symbol.rsplit_once('.') {
                        Some((ns, _)) => format!("{ns}.I{simple}"),
                        None => format!("I{simple}"),
                    };
                    iface_targets.push(iface_name);
                }
                class_targets.push(symbol.clone());
            }
            let mut ref_targets: Vec<String> = iface_targets
                .into_iter()
                .chain(class_targets)
                .take(2)
                .collect();
            let mut seen_t = HashSet::new();
            ref_targets.retain(|t| seen_t.insert(t.clone()));

            let mut collected_rels: Vec<(bool, String, RelationshipResult)> = Vec::new();
            let mut seen_refs = HashSet::new();
            let mut ref_total = 0usize;
            for target in ref_targets {
                if let Ok(rels) = relationships_persisted_with_profile(
                    &RelationshipsRequest {
                        symbol_id: None,
                        repository: request.repository.clone(),
                        symbol: target,
                        kind: RelationshipQueryKind::References,
                        depth: 1,
                        limit: MAX_INTERNAL_RELATION_RESULTS,
                        max_bytes: MAX_INTERNAL_RELATION_BYTES,
                    },
                    state_dir,
                    profile,
                )
                .await
                {
                    ref_total = ref_total
                        .saturating_add(rels.result_count.saturating_add(rels.omitted_count));
                    for rel in rels.results {
                        if !seen_refs.insert(rel.source.qualified_name.clone()) {
                            continue;
                        }
                        let (owner, leaf) = rel
                            .source
                            .qualified_name
                            .rsplit_once('.')
                            .unwrap_or(("", rel.source.qualified_name.as_str()));
                        let owner_simple = owner.rsplit('.').next().unwrap_or(owner);
                        let is_ctor = !owner_simple.is_empty() && leaf == owner_simple;
                        collected_rels.push((is_ctor, owner.to_owned(), rel));
                    }
                    if !collected_rels.is_empty() {
                        break;
                    }
                }
            }
            // Prefer constructors first and deduplicate by owning type so one large
            // service with dozens of methods cannot crowd out other dependents.
            collected_rels.sort_by(|(ac, ao, ar), (bc, bo, br)| {
                bc.cmp(ac)
                    .then_with(|| ao.cmp(bo))
                    .then_with(|| ar.source.qualified_name.cmp(&br.source.qualified_name))
            });
            let mut seen_owners = HashSet::new();
            let mut ref_items = std::collections::VecDeque::new();
            for (_, owner, rel) in collected_rels {
                if !owner.is_empty() && !seen_owners.insert(owner) {
                    continue;
                }
                if ref_items.len() >= request.limit.max(1) {
                    break;
                }
                let find_symbol = context_find_result_from_relationship_symbol(
                    rel.source.clone(),
                    "type_dependent_for_question",
                );
                ref_items.push_back((
                    find_symbol,
                    "type_dependent_for_question",
                    ContextRelationshipEvidence {
                        relationship_kind: "impact_affected",
                        target: rel.target.clone(),
                        resolution_kind: rel.resolution_kind,
                        confidence: rel.confidence,
                        provenance: rel.provenance.clone(),
                    },
                ));
            }
            if !ref_items.is_empty() {
                staged.push(StagedGraphItems {
                    operation: "code_relationships",
                    reason:
                        "locate type/interface dependents when code_impact has no callable callers",
                    candidate_count: ref_total.max(ref_items.len()),
                    items: ref_items,
                });
            }
        }
    }
    (staged, composed_all)
}

async fn compose_persisted_graph_context(
    request: &ContextRequest,
    state_dir: &Path,
    mut response: ContextResponse,
    intents: ContextGraphIntents,
    total_started: Instant,
    profile: &RetrievalProfile,
) -> Result<ContextResponse, RetrievalError> {
    let serialization_started = Instant::now();
    let base_candidate_count = response.result_count + response.omitted_count;
    let (snippet_budget, snippet_line_limit) = context_snippet_limits(request, request.limit);
    let symbol = if intents.tests {
        context_named_identifier(&request.question).or_else(|| {
            response
                .evidence
                .iter()
                .find(|evidence| !is_test_path(&evidence.symbol.path))
                .map(|evidence| evidence.symbol.qualified_name.clone())
        })
    } else {
        context_named_identifier(&request.question).or_else(|| {
            response
                .evidence
                .first()
                .map(|evidence| evidence.symbol.qualified_name.clone())
        })
    }
    .ok_or(RetrievalError::CorruptManifest)?;
    let mut emitted = std::collections::HashSet::from([symbol.clone()]);
    for evidence in &response.evidence {
        emitted.insert(evidence.symbol.qualified_name.clone());
    }
    let mut total_candidate_count = base_candidate_count;

    let mut stage = |response: &mut ContextResponse,
                     operation: &'static str,
                     reason: &'static str,
                     candidate_count: usize,
                     record_plan: bool,
                     items: std::collections::VecDeque<(
        FindResult,
        &'static str,
        ContextRelationshipEvidence,
    )>|
     -> bool {
        if record_plan {
            response.plan.push(ContextPlanStep {
                stage: "graph_evidence",
                operation,
                reason,
                candidate_count,
            });
            total_candidate_count = total_candidate_count.saturating_add(candidate_count);
        }
        for (find_symbol, match_reason, relationship) in items.into_iter() {
            if let Some(existing) = response
                .evidence
                .iter_mut()
                .find(|evidence| evidence.symbol.qualified_name == find_symbol.qualified_name)
            {
                if existing.relationship.is_none() {
                    existing.provenance = relationship.provenance.clone();
                    existing.reason = match_reason;
                    existing.relationship = Some(relationship);
                }
                continue;
            }
            if emitted.contains(&find_symbol.qualified_name) {
                continue;
            }
            if response.evidence.len() >= request.limit {
                response.result_count = response.evidence.len();
                response.omitted_count =
                    total_candidate_count.saturating_sub(response.result_count);
                response.truncated = true;
                response
                    .truncation_reason
                    .get_or_insert_with(|| "result_limit".to_owned());
                break;
            }
            let snippet = match source_snippet(
                request.repository.as_path(),
                &find_symbol,
                snippet_budget,
                snippet_line_limit,
                expanded_snippet_lead_in(request.detail),
            ) {
                Ok(snippet) => snippet,
                Err(_) => continue,
            };
            let pushed_name = find_symbol.qualified_name.clone();
            response.evidence.push(ContextEvidence {
                provenance: relationship.provenance.clone(),
                symbol: find_symbol,
                reason: match_reason,
                snippet,
                relationship: Some(relationship),
            });
            emitted.insert(pushed_name.clone());
            response.result_count = response.evidence.len();
            response.omitted_count = total_candidate_count.saturating_sub(response.result_count);
            if serde_json::to_vec(&response)
                .expect("response serializes")
                .len()
                > request.max_bytes
            {
                response.evidence.pop();
                emitted.remove(&pushed_name);
                response.result_count = response.evidence.len();
                response.omitted_count =
                    total_candidate_count.saturating_sub(response.result_count);
                response.truncated = true;
                response
                    .truncation_reason
                    .get_or_insert_with(|| "response_bytes".to_owned());
                break;
            }
        }
        !response.evidence.is_empty() && response.evidence.len() > base_candidate_count
    };

    let (staged, composed_all) =
        collect_graph_stages(request, state_dir, &mut response, intents, &symbol, profile).await;
    for stage_items in staged {
        stage(
            &mut response,
            stage_items.operation,
            stage_items.reason,
            stage_items.candidate_count,
            true,
            stage_items.items,
        );
    }
    if composed_all {
        response
            .unsupported_semantics
            .retain(|semantic| semantic != "graph_context_planning_pending");
    }
    if response.result_count < total_candidate_count {
        response.truncated = true;
        response
            .truncation_reason
            .get_or_insert_with(|| "result_limit".to_owned());
    }
    response.timing.serialization_ms = response
        .timing
        .serialization_ms
        .saturating_add(elapsed_ms(serialization_started));
    ensure_index_current(&request.repository, Some(state_dir), &response.index)?;
    response.timing.total_ms = elapsed_ms(total_started);
    compact_context_response_to_budget(&mut response, request.max_bytes)?;
    Ok(response)
}

struct WrapperCounters<'a> {
    candidate_names: &'a mut HashSet<String>,
    candidate_count: &'a mut usize,
    graph_candidate_count: &'a mut usize,
}

/// Adds one module-level wrapper to the context evidence.
fn push_wrapper_evidence(
    request: &ContextRequest,
    response: &mut ContextResponse,
    counters: &mut WrapperCounters<'_>,
    result: RelationshipResult,
    (symbol_path, target, scope): (&str, &str, &str),
    (snippet_budget, snippet_line_limit): (usize, u32),
) -> Result<(), RetrievalError> {
    if result.target.qualified_name != *target
        || result.direction != "incoming"
        || result.relationship_kind != "calls"
        || result.source.path != symbol_path
        || !context_is_module_level_symbol(&result.source.qualified_name, scope)
    {
        return Ok(());
    }
    let reason = match result.depth {
        1 => "direct_call",
        2 => "transitive_call",
        _ => return Ok(()),
    };
    *counters.graph_candidate_count += 1;
    if !counters
        .candidate_names
        .insert(result.source.qualified_name.clone())
    {
        return Ok(());
    }
    *counters.candidate_count += 1;
    if response.evidence.len() >= request.limit {
        return Ok(());
    }
    let find_symbol = context_find_result_from_relationship_symbol(result.source.clone(), reason);
    let snippet = source_snippet(
        &request.repository,
        &find_symbol,
        snippet_budget,
        snippet_line_limit,
        expanded_snippet_lead_in(request.detail),
    )?;
    response.evidence.push(ContextEvidence {
        provenance: result.provenance.clone(),
        symbol: find_symbol,
        reason,
        snippet,
        relationship: Some(ContextRelationshipEvidence {
            relationship_kind: reason,
            target: result.target,
            resolution_kind: result.resolution_kind,
            confidence: result.confidence,
            provenance: result.provenance,
        }),
    });
    Ok(())
}

async fn compose_module_scoped_wrapper_context(
    request: &ContextRequest,
    state_dir: &Path,
    mut response: ContextResponse,
    scope: &str,
    targets: &[String],
    total_started: Instant,
    profile: &RetrievalProfile,
) -> Result<ContextResponse, RetrievalError> {
    let serialization_started = Instant::now();
    let (snippet_budget, snippet_line_limit) = context_snippet_limits(request, request.limit);
    let snippet_budget = if request.detail == ContextDetail::Compact && request.max_bytes <= 12_288
    {
        snippet_budget.min(512)
    } else {
        snippet_budget
    };
    let mut candidate_names = HashSet::new();
    let mut candidate_count = 0usize;
    let mut graph_candidate_count = 0usize;
    let mut all_targets_resolved = true;
    let mut qualified_miss = false;
    response.evidence.clear();

    for target in targets {
        let relations = relationships_persisted_with_profile(
            &RelationshipsRequest {
                symbol_id: None,
                repository: request.repository.clone(),
                symbol: target.clone(),
                kind: RelationshipQueryKind::Callers,
                depth: 2,
                limit: MAX_INTERNAL_RELATION_RESULTS,
                max_bytes: MAX_INTERNAL_RELATION_BYTES,
            },
            state_dir,
            profile,
        )
        .await?;
        for warning in &relations.warnings {
            push_warning(&mut response.warnings, warning.clone());
        }
        for semantic in &relations.unsupported_semantics {
            if !response.unsupported_semantics.contains(semantic) {
                response.unsupported_semantics.push(semantic.clone());
            }
        }
        all_targets_resolved &= relations.unsupported_semantics.is_empty();
        let missing = relations
            .warnings
            .iter()
            .any(|warning| warning == "symbol_not_found");
        let ambiguous = relations
            .warnings
            .iter()
            .any(|warning| warning == "ambiguous_symbol_identity");
        if missing || ambiguous {
            all_targets_resolved = false;
            qualified_miss |= missing;
            continue;
        }

        let found = find_persisted(
            &FindRequest {
                repository: request.repository.clone(),
                query: target.clone(),
                limit: MAX_CONTEXT_RESULTS,
                max_bytes: MAX_INTERNAL_RELATION_BYTES,
            },
            state_dir,
        )
        .await?;
        let Some(symbol) = found
            .results
            .into_iter()
            .find(|symbol| symbol.qualified_name == *target)
        else {
            all_targets_resolved = false;
            qualified_miss = true;
            push_warning(&mut response.warnings, "symbol_not_found".to_owned());
            continue;
        };
        let symbol_path = symbol.path.clone();
        if candidate_names.insert(symbol.qualified_name.clone()) {
            candidate_count += 1;
            if response.evidence.len() < request.limit {
                let snippet = source_snippet(
                    &request.repository,
                    &symbol,
                    snippet_budget,
                    snippet_line_limit,
                    expanded_snippet_lead_in(request.detail),
                )?;
                response.evidence.push(ContextEvidence {
                    provenance: RelationshipProvenance {
                        path: symbol.path.clone(),
                        span: symbol.span.clone(),
                        extractor: extractor_version_for_path(&symbol.path),
                    },
                    symbol,
                    reason: "symbol_match_for_question",
                    snippet,
                    relationship: None,
                });
            }
        }

        for result in relations.results {
            push_wrapper_evidence(
                request,
                &mut response,
                &mut WrapperCounters {
                    candidate_names: &mut candidate_names,
                    candidate_count: &mut candidate_count,
                    graph_candidate_count: &mut graph_candidate_count,
                },
                result,
                (&symbol_path, target, scope),
                (snippet_budget, snippet_line_limit),
            )?;
        }
    }
    response.plan.push(ContextPlanStep {
        stage: "graph_evidence",
        operation: "code_relationships",
        reason: "locate module-level wrappers for exact qualified methods",
        candidate_count: graph_candidate_count,
    });
    response.result_count = response.evidence.len();
    response.omitted_count = candidate_count.saturating_sub(response.result_count);
    response.truncated = response.omitted_count > 0;
    response.truncation_reason = response.truncated.then(|| "result_limit".to_owned());
    if all_targets_resolved {
        response
            .unsupported_semantics
            .retain(|semantic| semantic != "graph_context_planning_pending");
    }
    if qualified_miss
        && !response
            .unsupported_semantics
            .iter()
            .any(|semantic| semantic == "qualified_symbol_lookup_missed")
    {
        response
            .unsupported_semantics
            .push("qualified_symbol_lookup_missed".to_owned());
    }
    if response.evidence.is_empty() {
        push_warning(
            &mut response.warnings,
            "context_evidence_not_found".to_owned(),
        );
    }
    response.timing.serialization_ms = response
        .timing
        .serialization_ms
        .saturating_add(elapsed_ms(serialization_started));
    ensure_index_current(&request.repository, Some(state_dir), &response.index)?;
    response.timing.total_ms = elapsed_ms(total_started);
    compact_context_response_to_budget(&mut response, request.max_bytes)?;
    Ok(response)
}

fn context_is_module_level_symbol(qualified_name: &str, scope: &str) -> bool {
    !is_source_file_token(qualified_name)
        && qualified_name
            .strip_prefix(&format!("{scope}."))
            .is_some_and(|name| !name.contains('.'))
}

fn context_find_result_from_relationship_symbol(
    symbol: RelationshipSymbol,
    match_reason: &'static str,
) -> FindResult {
    let name = symbol
        .qualified_name
        .rsplit(['.', ':'])
        .find(|segment| !segment.is_empty())
        .unwrap_or(&symbol.qualified_name)
        .to_owned();
    let language = language_label_for_path(&symbol.path);
    FindResult {
        symbol_id: symbol.symbol_id,
        name,
        qualified_name: symbol.qualified_name,
        signature: None,
        kind: "method".to_owned(),
        path: symbol.path,
        span: symbol.span,
        language,
        match_reason,
        score_components: ScoreComponents {
            exact_name: 0,
            qualified_name_suffix: 0,
            text_contains: 0,
        },
    }
}

fn context_from_find(
    request: &ContextRequest,
    find_response: FindResponse,
    total_started: Instant,
    profile: &RetrievalProfile,
    state_dir: Option<&Path>,
) -> Result<ContextResponse, RetrievalError> {
    let ranking_started = Instant::now();
    let unfiltered_candidate_count = find_response
        .result_count
        .saturating_add(find_response.omitted_count);
    let mut symbols = find_response.results;
    let opening_scope = context_opening_scope(&request.question);
    let qualified_target = context_is_direct_identifier_lookup(&request.question)
        .then(|| context_named_identifier(&request.question))
        .flatten()
        .map(|identifier| canonical_qualified_identifier(&identifier))
        .filter(|identifier| identifier.contains('.'))
        .or_else(|| opening_scope.clone());
    let mut qualified_lookup_missed = false;
    let mut qualified_scope = false;
    if let Some(target) = qualified_target.as_deref() {
        let prefix = format!("{target}.");
        let nested_prefix = format!(".{prefix}");
        let in_scope = |symbol: &FindResult| {
            !is_context_non_definition_kind(&symbol.kind)
                && (symbol.qualified_name.starts_with(&prefix)
                    || symbol.qualified_name.contains(&nested_prefix))
        };
        let explicit_scope = opening_scope.as_deref() == Some(target);
        let exact_definition = symbols.iter().any(|symbol| {
            qualified_name_matches(&symbol.qualified_name, target)
                && !is_context_non_definition_kind(&symbol.kind)
        });
        if explicit_scope && !exact_definition && symbols.iter().any(in_scope) {
            symbols.retain(in_scope);
            qualified_scope = true;
        } else if symbols
            .iter()
            .any(|symbol| qualified_name_matches(&symbol.qualified_name, target))
        {
            if profile.smart_context {
                symbols.retain(|symbol| {
                    symbol.match_reason == "graph_neighbor"
                        || qualified_name_matches(&symbol.qualified_name, target)
                });
            } else {
                symbols.retain(|symbol| qualified_name_matches(&symbol.qualified_name, target));
            }
        } else {
            // An explicitly qualified lookup that resolves to nothing must stay
            // observable; it must not silently become an unlabeled bare-name
            // success.
            symbols.clear();
            qualified_lookup_missed = true;
        }
    }
    if qualified_target.is_none() {
        // Context evidence prefers definitions. When the shared ranker returns
        // any definition-tier symbol, container and reference nodes (files,
        // namespaces, modules, imports) are low-value references that the
        // shared kind-tier ranking already subordinates; they are dropped here
        // so a bare-name question returns the actual definitions rather than
        // the surrounding file/namespace noise.
        if symbols
            .iter()
            .any(|symbol| !is_context_non_definition_kind(&symbol.kind))
        {
            symbols.retain(|symbol| !is_context_non_definition_kind(&symbol.kind));
        }
    }
    let smart_terms: Vec<String> = if profile.smart_context {
        smart_context::parse_smart_query(&request.question).content_terms
    } else {
        Vec::new()
    };
    if profile.smart_context && !symbols.is_empty() {
        let sym_score = |sym: &FindResult| -> u32 { u32::from(sym.score_components.text_contains) };
        let top_score = sym_score(&symbols[0]);
        let has_graph = symbols.iter().any(|s| s.match_reason == "graph_neighbor");
        let mut pruned = Vec::with_capacity(symbols.len());
        for sym in symbols {
            let sc = sym_score(&sym);
            if sym.match_reason == "graph_neighbor" || pruned.is_empty() {
                pruned.push(sym);
                continue;
            }
            if top_score >= 1_100 && sc < (top_score * 45 / 100).max(450) {
                continue;
            }
            if pruned.len() >= 2 && sc < top_score * 50 / 100 {
                continue;
            }
            if !has_graph && pruned.len() >= request.limit.min(8) {
                break;
            }
            pruned.push(sym);
        }
        symbols = pruned;
    }
    if profile.smart_context && profile.smart_context_v2 && !symbols.is_empty() {
        let smart_q_ctx = smart_context::parse_smart_query(&request.question);
        let ctx_intents = context_graph_intents_for(&request.question, true);
        let mentions_test_file = smart_q_ctx.files.iter().any(|f| is_test_path(f));
        let prefer_prod = !ctx_intents.tests && !mentions_test_file;
        let prod_count = symbols.iter().filter(|s| !is_test_path(&s.path)).count();
        if prefer_prod && prod_count >= 2 {
            let mut tests_kept = 0usize;
            symbols.retain(|s| {
                if !is_test_path(&s.path) {
                    return true;
                }
                if tests_kept < 1 {
                    tests_kept += 1;
                    true
                } else {
                    false
                }
            });
        }
    }
    let candidate_count = if symbols.len() < find_response.result_count {
        symbols.len()
    } else {
        unfiltered_candidate_count
    };
    let selected_count = symbols.len().min(request.limit).max(1);
    let (snippet_budget, snippet_line_limit) =
        context_snippet_limits_for(request, selected_count, profile.smart_context);
    let mut candidates = Vec::new();
    let mut file_cache: HashMap<PathBuf, String> = HashMap::new();
    let candidate_pool = if profile.containment_dedup || profile.smart_context {
        usize::MAX
    } else {
        request.limit
    };
    for (idx, symbol) in symbols.into_iter().take(candidate_pool).enumerate() {
        if candidates.len() >= request.limit {
            break;
        }
        let (eff_budget, eff_lines) =
            if profile.smart_context && idx == 0 && request.max_bytes >= 12_288 {
                (snippet_budget.max(4_096), snippet_line_limit.max(105))
            } else {
                (snippet_budget, snippet_line_limit)
            };
        let snippet = source_snippet_with_terms_cached(
            &request.repository,
            &symbol,
            eff_budget,
            eff_lines,
            expanded_snippet_lead_in(request.detail),
            &smart_terms,
            Some(&mut file_cache),
        )?;
        // FR-013: a candidate whose returned span lies fully inside a higher-ranked
        // candidate's returned span in the same file takes no result position.
        if (profile.containment_dedup || profile.smart_context)
            && candidates.iter().any(|kept: &ContextEvidence| {
                kept.symbol.path == symbol.path
                    && kept.snippet.start_line <= snippet.start_line
                    && snippet.end_line <= kept.snippet.end_line
            })
        {
            continue;
        }
        candidates.push(ContextEvidence {
            provenance: RelationshipProvenance {
                path: symbol.path.clone(),
                span: symbol.span.clone(),
                extractor: extractor_version_for_path(&symbol.path),
            },
            symbol,
            reason: if qualified_scope {
                "qualified_scope_for_question"
            } else {
                "symbol_match_for_question"
            },
            snippet,
            relationship: None,
        });
    }
    let ranking_ms = elapsed_ms(ranking_started);
    let exact_match_present = {
        let query = normalize_query(&context_search_query(&request.question));
        candidates.iter().any(|candidate| {
            candidate.symbol.score_components.exact_name > 0
                || candidate.symbol.name.eq_ignore_ascii_case(&query)
        })
    };
    let query_id = digest_text(&format!(
        "{}:{}:context-v{}:{}:{}:{}:{}",
        find_response.index.repository_identity,
        find_response.index.generation,
        CONTEXT_RESPONSE_SCHEMA_VERSION,
        normalize_query(&request.question),
        request.limit,
        request.max_bytes,
        request.detail.as_str()
    ));
    let serialization_started = Instant::now();
    let mut warnings = find_response.warnings;
    if candidates.is_empty() {
        push_warning(&mut warnings, "context_evidence_not_found".to_owned());
    }
    let mut unsupported_semantics = find_response.unsupported_semantics;
    if !exact_match_present && !candidates.is_empty() {
        unsupported_semantics.push("natural_language_context_planning_limited".to_owned());
    }
    if qualified_lookup_missed {
        unsupported_semantics.push("qualified_symbol_lookup_missed".to_owned());
    }
    if context_graph_intents(&request.question).any() {
        unsupported_semantics.push("graph_context_planning_pending".to_owned());
    }
    let (candidates, merged_count) = if profile.smart_context && profile.smart_context_v2 {
        merge_adjacent_evidence_items_cached(&request.repository, candidates, Some(&mut file_cache))
    } else {
        (candidates, 0)
    };
    let candidate_count = candidate_count.saturating_sub(merged_count);
    let mut response = ContextResponse {
        schema_version: CONTEXT_RESPONSE_SCHEMA_VERSION,
        query_id,
        index: find_response.index,
        plan: vec![ContextPlanStep {
            stage: "candidate_selection",
            operation: "code_find",
            reason: "locate symbols relevant to the development question",
            candidate_count,
        }],
        evidence: Vec::new(),
        result_count: 0,
        omitted_count: candidate_count,
        truncated: find_response.truncated || candidate_count > request.limit,
        truncation_reason: if find_response.truncated {
            Some("context_budget".to_owned())
        } else {
            (candidate_count > request.limit).then(|| "result_limit".to_owned())
        },
        timing: TimingBreakdown {
            discovery_ms: find_response.timing.discovery_ms,
            extraction_ms: find_response.timing.extraction_ms,
            ranking_ms,
            serialization_ms: 0,
            total_ms: 0,
        },
        warnings,
        unsupported_semantics,
    };
    for evidence in candidates {
        response.evidence.push(evidence);
        response.result_count = response.evidence.len();
        response.omitted_count = candidate_count.saturating_sub(response.result_count);
        if serde_json::to_vec(&response)?.len() > request.max_bytes {
            response.evidence.pop();
            response.result_count = response.evidence.len();
            response.omitted_count = candidate_count.saturating_sub(response.result_count);
            response.truncated = true;
            response.truncation_reason = Some("response_bytes".to_owned());
            break;
        }
    }
    ensure_index_current(&request.repository, state_dir, &response.index)?;
    response.timing.serialization_ms = elapsed_ms(serialization_started);
    response.timing.total_ms = elapsed_ms(total_started);
    compact_context_response_to_budget(&mut response, request.max_bytes)?;
    Ok(response)
}

/// Bounded BFS across static graph edges to connect pairs of named query anchors.
/// Tries `Calls` first and falls back to `Uses`/`Implements` if no `Calls` path connects.
async fn trace_flow_paths(
    database: &Database,
    anchors: &[String],
    nodes_by_id: &mut HashMap<String, Node>,
    namespace_by_file: &mut HashMap<String, Option<String>>,
) -> (Vec<String>, Vec<Node>) {
    let mut paths = Vec::new();
    let mut bridge_nodes = Vec::new();
    let mut seen_bridge = HashSet::new();
    let anchor_set: HashSet<&str> = anchors.iter().map(String::as_str).collect();

    for i in 0..anchors.len() {
        for j in (i + 1)..anchors.len() {
            if paths.len() >= FLOW_TRACE_MAX_PATHS {
                return (paths, bridge_nodes);
            }
            let start = &anchors[i];
            let goal = &anchors[j];
            let found = bfs_shortest_path(database, start, goal, &[EdgeKind::Calls])
                .await
                .or(bfs_shortest_path(database, goal, start, &[EdgeKind::Calls]).await)
                .or(bfs_shortest_path(
                    database,
                    start,
                    goal,
                    &[EdgeKind::Calls, EdgeKind::Uses, EdgeKind::Implements],
                )
                .await);
            let Some(node_ids) = found else {
                continue;
            };
            let mut names = Vec::with_capacity(node_ids.len());
            for nid in &node_ids {
                let Ok(Some(node)) = database.get_node_by_id(nid).await else {
                    continue;
                };
                if let Ok(qname) =
                    canonical_name_from_database(database, &node, nodes_by_id, namespace_by_file)
                        .await
                {
                    names.push(qname);
                } else {
                    names.push(node.name.clone());
                }
                if !anchor_set.contains(nid.as_str()) && seen_bridge.insert(nid.clone()) {
                    bridge_nodes.push(node);
                }
            }
            if names.len() >= 2 {
                paths.push(names.join(" -> "));
            }
        }
    }
    (paths, bridge_nodes)
}

async fn bfs_shortest_path(
    database: &Database,
    start: &str,
    goal: &str,
    kinds: &[EdgeKind],
) -> Option<Vec<String>> {
    use std::collections::VecDeque;
    if start == goal {
        return None;
    }
    let mut queue: VecDeque<(String, usize)> = VecDeque::new();
    let mut parent: HashMap<String, Option<String>> = HashMap::new();
    queue.push_back((start.to_owned(), 0));
    parent.insert(start.to_owned(), None);
    while let Some((current, depth)) = queue.pop_front() {
        if depth >= FLOW_TRACE_MAX_DEPTH {
            continue;
        }
        let Ok(edges) = database.get_outgoing_edges(&current, kinds).await else {
            continue;
        };
        for edge in edges {
            if parent.contains_key(&edge.target) {
                continue;
            }
            parent.insert(edge.target.clone(), Some(current.clone()));
            if edge.target == goal {
                let mut path = vec![goal.to_owned()];
                let mut cursor = Some(current);
                while let Some(node_id) = cursor {
                    path.push(node_id.clone());
                    cursor = parent.get(&node_id).and_then(Clone::clone);
                }
                path.reverse();
                return Some(path);
            }
            if parent.len() >= FLOW_TRACE_MAX_VISITED {
                return None;
            }
            queue.push_back((edge.target, depth + 1));
        }
    }
    None
}

#[cfg(test)]
fn merge_adjacent_evidence_items(
    repository: &Path,
    items: Vec<ContextEvidence>,
) -> (Vec<ContextEvidence>, usize) {
    merge_adjacent_evidence_items_cached(repository, items, None)
}

/// Merges overlapping or nearby (`<= 25` lines apart) evidence snippets in the same file
/// into one contiguous Read-equivalent snippet, capped at `<= 8192` bytes for the top-1
/// cluster and `<= 4096` bytes for secondary clusters to preserve tail diversity.
fn merge_adjacent_evidence_items_cached(
    repository: &Path,
    items: Vec<ContextEvidence>,
    mut file_cache: Option<&mut HashMap<PathBuf, String>>,
) -> (Vec<ContextEvidence>, usize) {
    let Ok(canonical_root) = repository.canonicalize() else {
        return (items, 0);
    };
    let mut out: Vec<ContextEvidence> = Vec::with_capacity(items.len());
    let mut merged_count = 0usize;
    for item in items {
        let mut merged_into = None;
        for (idx, existing) in out.iter().enumerate() {
            if existing.symbol.path != item.symbol.path {
                continue;
            }
            if existing.relationship.is_some() && item.relationship.is_some() {
                continue;
            }
            if let Some((ms, me)) = smart_context::mergeable_line_span(
                existing.snippet.start_line,
                existing.snippet.end_line,
                item.snippet.start_line,
                item.snippet.end_line,
                smart_context::CLUSTER_MERGE_MAX_GAP,
            ) {
                merged_into = Some((idx, ms, me));
                break;
            }
        }
        let Some((idx, merged_start, merged_end)) = merged_into else {
            out.push(item);
            continue;
        };
        let source_path = canonical_root.join(&item.symbol.path);
        let Ok(canonical_source) = source_path.canonicalize() else {
            out.push(item);
            continue;
        };
        if !canonical_source.starts_with(&canonical_root) {
            out.push(item);
            continue;
        }
        let owned_fallback;
        let source: &str = if let Some(cache) = file_cache.as_deref_mut() {
            if !cache.contains_key(&canonical_source) {
                let Ok(text) = fs::read_to_string(&canonical_source) else {
                    out.push(item);
                    continue;
                };
                cache.insert(canonical_source.clone(), text);
            }
            cache
                .get(&canonical_source)
                .map(String::as_str)
                .unwrap_or("")
        } else {
            let Ok(text) = fs::read_to_string(&canonical_source) else {
                out.push(item);
                continue;
            };
            owned_fallback = text;
            owned_fallback.as_str()
        };
        let lines: Vec<&str> = source.lines().collect();
        let start = merged_start.max(1);
        let end = merged_end
            .max(start)
            .min(u32::try_from(lines.len()).unwrap_or(u32::MAX));
        if end < start {
            out.push(item);
            continue;
        }
        let merged_text = lines[(start - 1) as usize..end as usize].join("\n");
        let byte_cap = if idx == 0 {
            smart_context::CLUSTER_MERGE_MAX_BYTES
        } else {
            smart_context::CLUSTER_MERGE_SECONDARY_MAX_BYTES
        };
        if merged_text.len() > byte_cap {
            out.push(item);
            continue;
        }
        let target = &mut out[idx];
        target.snippet = SourceSnippet {
            start_line: start,
            end_line: end,
            text: merged_text,
            truncated: target.snippet.truncated || item.snippet.truncated,
        };
        if target.relationship.is_none() && item.relationship.is_some() {
            target.relationship = item.relationship;
            target.reason = item.reason;
        }
        merged_count = merged_count.saturating_add(1);
    }
    (out, merged_count)
}

/// Surfaces flow-trace plan metadata and query-time dynamic-dispatch boundaries
/// (strictly read-only diagnostics over in-memory evidence snippets).
fn finalize_smart_context_v2(
    request: &ContextRequest,
    response: &mut ContextResponse,
) -> Result<(), RetrievalError> {
    let smart_q = smart_context::parse_smart_query(&request.question);
    let flow_count = response
        .warnings
        .iter()
        .filter(|w| w.starts_with("flow_path: "))
        .count();
    if flow_count > 0 && !response.plan.iter().any(|step| step.stage == "flow_trace") {
        response.plan.push(ContextPlanStep {
            stage: "flow_trace",
            operation: "shortest_path",
            reason: "connect named query endpoints across static graph edges",
            candidate_count: flow_count,
        });
    }
    let intents = context_graph_intents_for(&request.question, true);
    let rel_count = response
        .evidence
        .iter()
        .filter(|e| e.relationship.is_some())
        .count();
    let should_scan = (smart_q.identifiers.len() >= 2 && flow_count == 0)
        || ((smart_context::has_flow_intent(&request.question, &smart_q) || intents.any())
            && rel_count <= 1);
    if should_scan {
        let mut added = 0usize;
        for ev in response.evidence.iter().take(4) {
            if added >= MAX_DYNAMIC_BOUNDARY_WARNINGS {
                break;
            }
            if ev.snippet.text.is_empty() {
                continue;
            }
            for boundary in dynamic_boundaries::scan_dynamic_dispatch(
                &ev.snippet.text,
                &ev.symbol.path,
                ev.snippet.start_line,
            ) {
                if added >= MAX_DYNAMIC_BOUNDARY_WARNINGS {
                    break;
                }
                let warn = boundary.format_warning();
                if !response.warnings.iter().any(|w| w == &warn) {
                    response.warnings.push(warn);
                    added += 1;
                }
            }
        }
        if added > 0
            && !response
                .unsupported_semantics
                .iter()
                .any(|s| s == "dynamic_dispatch_boundary_detected")
        {
            response
                .unsupported_semantics
                .push("dynamic_dispatch_boundary_detected".to_owned());
        }
    }
    compact_context_response_to_budget(response, request.max_bytes)
}

fn compact_context_response_to_budget(
    response: &mut ContextResponse,
    max_bytes: usize,
) -> Result<(), RetrievalError> {
    while serde_json::to_vec(&response)?.len() > max_bytes {
        if let Some(evidence) = response
            .evidence
            .iter_mut()
            .rev()
            .find(|evidence| !evidence.snippet.text.is_empty())
        {
            evidence.snippet.text.clear();
            evidence.snippet.end_line = evidence.snippet.start_line;
            evidence.snippet.truncated = true;
            response.truncated = true;
            response.truncation_reason = Some("response_bytes".to_owned());
        } else if response.evidence.pop().is_some() {
            response.result_count = response.evidence.len();
            response.omitted_count = response.omitted_count.saturating_add(1);
            response.truncated = true;
            response.truncation_reason = Some("response_bytes".to_owned());
        } else {
            return Err(RetrievalError::ResponseBudgetTooSmall);
        }
    }
    Ok(())
}

fn source_snippet(
    repository: &Path,
    symbol: &FindResult,
    max_text_bytes: usize,
    max_lines: u32,
    lead_in_lines: u32,
) -> Result<SourceSnippet, RetrievalError> {
    source_snippet_with_terms_cached(
        repository,
        symbol,
        max_text_bytes,
        max_lines,
        lead_in_lines,
        &[],
        None,
    )
}

#[cfg(test)]
fn source_snippet_with_terms(
    repository: &Path,
    symbol: &FindResult,
    max_text_bytes: usize,
    max_lines: u32,
    lead_in_lines: u32,
    smart_terms: &[String],
) -> Result<SourceSnippet, RetrievalError> {
    source_snippet_with_terms_cached(
        repository,
        symbol,
        max_text_bytes,
        max_lines,
        lead_in_lines,
        smart_terms,
        None,
    )
}

fn source_snippet_with_terms_cached(
    repository: &Path,
    symbol: &FindResult,
    max_text_bytes: usize,
    max_lines: u32,
    lead_in_lines: u32,
    smart_terms: &[String],
    file_cache: Option<&mut HashMap<PathBuf, String>>,
) -> Result<SourceSnippet, RetrievalError> {
    let relative = Path::new(&symbol.path);
    if relative.is_absolute()
        || relative.components().any(|component| {
            matches!(
                component,
                Component::ParentDir | Component::RootDir | Component::Prefix(_)
            )
        })
    {
        return Err(RetrievalError::CorruptManifest);
    }
    let canonical_root = repository
        .canonicalize()
        .map_err(RetrievalError::Canonicalize)?;
    let source_path = canonical_root.join(relative);
    let canonical_source = source_path
        .canonicalize()
        .map_err(RetrievalError::ReadSource)?;
    if !canonical_source.starts_with(&canonical_root) {
        return Err(RetrievalError::CorruptManifest);
    }
    let owned_fallback;
    let source: &str = if let Some(cache) = file_cache {
        if !cache.contains_key(&canonical_source) {
            let metadata = fs::metadata(&canonical_source).map_err(RetrievalError::ReadSource)?;
            if !metadata.is_file() || metadata.len() > MAX_SOURCE_FILE_BYTES {
                return Err(RetrievalError::CorruptManifest);
            }
            let text = fs::read_to_string(&canonical_source).map_err(RetrievalError::ReadSource)?;
            cache.insert(canonical_source.clone(), text);
        }
        cache
            .get(&canonical_source)
            .map(String::as_str)
            .unwrap_or("")
    } else {
        let metadata = fs::metadata(&canonical_source).map_err(RetrievalError::ReadSource)?;
        if !metadata.is_file() || metadata.len() > MAX_SOURCE_FILE_BYTES {
            return Err(RetrievalError::CorruptManifest);
        }
        owned_fallback =
            fs::read_to_string(&canonical_source).map_err(RetrievalError::ReadSource)?;
        owned_fallback.as_str()
    };
    let lines: Vec<&str> = source.lines().collect();
    let start_line = symbol.span.start_line.max(1);
    let declared_end = symbol.span.end_line.max(start_line);
    let declared_lines = declared_end.saturating_sub(start_line).saturating_add(1);
    // Expanded Python context may pull nearby module declarations into a
    // snippet, but lead-in must never displace the selected symbol's body.
    let lead_in = if is_python_path(&symbol.path) {
        lead_in_lines
            .min(max_lines.saturating_sub(declared_lines))
            .min(start_line.saturating_sub(1))
    } else {
        0
    };
    // Preserve constructor signatures/parameter lists at start_line instead of
    // shifting the snippet window deeper into the body.
    let (snippet_start, bounded_end) = if !smart_terms.is_empty()
        && lead_in == 0
        && symbol.kind != "constructor"
    {
        smart_context::best_snippet_window(&lines, start_line, declared_end, max_lines, smart_terms)
    } else {
        let s = start_line - lead_in;
        let e = declared_end.min(s.saturating_add(max_lines.saturating_sub(1)));
        (s, e)
    };
    let available_end = bounded_end.min(u32::try_from(lines.len()).unwrap_or(u32::MAX));
    let mut text = if available_end >= snippet_start {
        lines[(snippet_start - 1) as usize..available_end as usize].join("\n")
    } else {
        String::new()
    };
    let byte_truncated = truncate_utf8(&mut text, max_text_bytes);
    if byte_truncated {
        if let Some(last_line_end) = text.rfind('\n') {
            text.truncate(last_line_end);
        }
    }
    let included_lines = u32::try_from(text.lines().count().saturating_sub(1)).unwrap_or(u32::MAX);
    Ok(SourceSnippet {
        start_line: snippet_start,
        end_line: snippet_start.saturating_add(included_lines),
        text,
        truncated: byte_truncated || available_end < declared_end,
    })
}

fn context_snippet_limits(request: &ContextRequest, evidence_count: usize) -> (usize, u32) {
    context_snippet_limits_for(request, evidence_count, false)
}

fn context_snippet_limits_for(
    request: &ContextRequest,
    evidence_count: usize,
    smart: bool,
) -> (usize, u32) {
    // Keep enough depth for one useful primary snippet; response packing drops
    // lower-ranked evidence when every candidate cannot fit.
    let available = request.max_bytes.saturating_sub(2_048);
    let per_result = available / evidence_count.max(1);
    match request.detail {
        ContextDetail::Compact if smart => {
            let max_bytes = if evidence_count == 1 {
                per_result.min(available).clamp(256, 8_192)
            } else if evidence_count <= 2 {
                per_result.min(available).clamp(256, 4_096)
            } else {
                per_result.max(2_048).min(available).clamp(256, 2_048)
            };
            let max_lines = if evidence_count == 1 {
                180
            } else if evidence_count <= 2 {
                130
            } else if evidence_count <= 4 {
                85
            } else {
                55
            };
            (max_bytes, max_lines)
        }
        ContextDetail::Compact => (per_result.max(2_048).min(available).clamp(256, 2_048), 40),
        ContextDetail::Expanded => (per_result.max(4_096).min(available).clamp(256, 12_288), 180),
    }
}

/// Deterministic snippet lead-in for expanded context: pulls nearby Python
/// module declarations into view without displacing the selected symbol body.
fn expanded_snippet_lead_in(detail: ContextDetail) -> u32 {
    match detail {
        ContextDetail::Compact => 0,
        ContextDetail::Expanded => 32,
    }
}

fn truncate_utf8(value: &mut String, max_bytes: usize) -> bool {
    if value.len() <= max_bytes {
        return false;
    }
    let mut boundary = max_bytes.min(value.len());
    while boundary > 0 && !value.is_char_boundary(boundary) {
        boundary -= 1;
    }
    value.truncate(boundary);
    true
}

pub async fn impact_persisted(
    request: &ImpactRequest,
    state_dir: &Path,
) -> Result<ImpactResponse, RetrievalError> {
    impact_persisted_with_profile(request, state_dir, &RetrievalProfile::baseline()).await
}

/// Profile- and option-selected variant of [`impact_persisted`] (ADR 0024).
pub async fn impact_persisted_with_options(
    request: &ImpactRequest,
    state_dir: &Path,
    profile: &RetrievalProfile,
    options: QueryOptions,
) -> Result<ImpactResponse, RetrievalError> {
    with_query_options(
        options,
        impact_persisted_with_profile(request, state_dir, profile),
    )
    .await
}

/// Profile-selected variant of [`impact_persisted`]; the baseline profile is today's behavior.
pub async fn impact_persisted_with_profile(
    request: &ImpactRequest,
    state_dir: &Path,
    profile: &RetrievalProfile,
) -> Result<ImpactResponse, RetrievalError> {
    validate_impact_request(request)?;
    let total_started = Instant::now();
    let extracted =
        load_published_repository_with_profile(&request.repository, state_dir, profile).await?;
    require_unique_impact_target(relationship_target_resolution(&extracted, &request.symbol))?;
    if profile.dispatch_impact {
        return graph_evidence::impact_with_dispatch(
            request,
            &extracted,
            total_started,
            state_dir,
            profile.compiler_call_fidelity,
        )
        .await;
    }
    let relationships = relationships_extracted(
        &impact_relationship_request(request),
        extracted,
        total_started,
    )
    .await?;
    impact_from_relationships(request, relationships, total_started, state_dir)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RelationshipTargetResolution {
    Missing,
    Unique,
    Ambiguous,
}

fn relationship_target_resolution(
    extracted: &ExtractedRepository,
    symbol: &str,
) -> RelationshipTargetResolution {
    let canonical_names = CanonicalNameIndex::new(&extracted.nodes, &extracted.edges);
    match extracted
        .nodes
        .iter()
        .filter(|node| canonical_names.name(node) == symbol)
        .take(2)
        .count()
    {
        0 => RelationshipTargetResolution::Missing,
        1 => RelationshipTargetResolution::Unique,
        _ => RelationshipTargetResolution::Ambiguous,
    }
}

fn require_unique_impact_target(
    resolution: RelationshipTargetResolution,
) -> Result<(), RetrievalError> {
    match resolution {
        RelationshipTargetResolution::Ambiguous => Err(RetrievalError::AmbiguousSymbol),
        RelationshipTargetResolution::Missing | RelationshipTargetResolution::Unique => Ok(()),
    }
}

fn validate_impact_request(request: &ImpactRequest) -> Result<(), RetrievalError> {
    if !request.repository.is_dir() {
        return Err(RetrievalError::InvalidRepository);
    }
    if request.symbol.trim().is_empty() || request.symbol.chars().count() > MAX_IMPACT_SYMBOL_CHARS
    {
        return Err(RetrievalError::InvalidQuery);
    }
    if request.depth != 1 && request.depth != 2 {
        return Err(RetrievalError::UnsupportedRelationshipDepth(request.depth));
    }
    if request.limit == 0
        || request.limit > MAX_IMPACT_RESULTS
        || request.max_bytes == 0
        || request.max_bytes > MAX_IMPACT_RESPONSE_BYTES
    {
        return Err(RetrievalError::ResponseBudgetTooSmall);
    }
    Ok(())
}

fn canonical_name_index_for(extracted: &ExtractedRepository) -> CanonicalNameIndex<'_> {
    CanonicalNameIndex::new(&extracted.nodes, &extracted.edges)
}

fn impact_relationship_request(request: &ImpactRequest) -> RelationshipsRequest {
    RelationshipsRequest {
        symbol_id: None,
        repository: request.repository.clone(),
        symbol: request.symbol.clone(),
        kind: RelationshipQueryKind::Callers,
        depth: request.depth,
        limit: MAX_INTERNAL_RELATION_RESULTS,
        max_bytes: MAX_INTERNAL_RELATION_BYTES,
    }
}

fn impact_from_relationships(
    request: &ImpactRequest,
    relationships: RelationshipsResponse,
    total_started: Instant,
    state_dir: &Path,
) -> Result<ImpactResponse, RetrievalError> {
    let candidate_count = relationships
        .result_count
        .saturating_add(relationships.omitted_count);
    let upstream_truncated = relationships.truncated;
    let upstream_truncation_reason = relationships.truncation_reason.clone();
    let serialization_started = Instant::now();
    let mut response = ImpactResponse {
        schema_version: SCHEMA_VERSION,
        query_id: digest_text(&format!(
            "{}:{}:impact:{}:{}:{}:{}",
            relationships.index.repository_identity,
            relationships.index.generation,
            request.symbol.trim(),
            request.depth,
            request.limit,
            request.max_bytes
        )),
        index: relationships.index,
        analysis_scope: "current_snapshot_direct_callers",
        baseline: None,
        results: Vec::new(),
        result_count: 0,
        omitted_count: candidate_count,
        truncated: upstream_truncated || candidate_count > request.limit,
        truncation_reason: impact_truncation_reason(
            upstream_truncated,
            upstream_truncation_reason.as_deref(),
            candidate_count,
            request.limit,
        ),
        timing: relationships.timing,
        warnings: relationships.warnings,
        unsupported_semantics: relationships.unsupported_semantics,
    };
    // Depth-2 results explain the full chain from the affected symbol to
    // the selected symbol. The walk attaches the intermediate node and its
    // call site, so both hops are carried in the response (contract:
    // impact explains each dependency hop).
    for relationship in relationships.results.into_iter().take(request.limit) {
        let candidate_test = is_test_path(&relationship.source.path);
        let impact_depth = relationship.depth;
        let impact_kind = if impact_depth >= 2 {
            "transitive_caller"
        } else if candidate_test {
            "candidate_test"
        } else {
            "direct_caller"
        };
        let test_classification = if candidate_test { Some("likely") } else { None };
        let classification = if matches!(relationship.confidence, "certain" | "high") {
            "certain"
        } else {
            "likely"
        };
        let mut hops = Vec::new();
        let mut cause = relationship.target.clone();
        if impact_depth >= 2 {
            if let Some((intermediate_symbol, intermediate_provenance)) =
                relationship.intermediate.clone()
            {
                hops.push(RelationshipResult {
                    source: relationship.source.clone(),
                    target: intermediate_symbol,
                    relationship_kind: "calls",
                    direction: "incoming",
                    depth: 1,
                    resolution_kind: relationship.resolution_kind,
                    confidence: relationship.confidence,
                    provenance: intermediate_provenance,
                    intermediate: None,
                });
                cause = relationship.source.clone();
            }
        }
        let depth_two_result = RelationshipResult {
            source: relationship.source.clone(),
            target: relationship.target.clone(),
            relationship_kind: relationship.relationship_kind,
            direction: relationship.direction,
            depth: impact_depth,
            resolution_kind: relationship.resolution_kind,
            confidence: relationship.confidence,
            provenance: relationship.provenance.clone(),
            intermediate: None,
        };
        hops.push(depth_two_result);
        response.results.push(ImpactResult {
            affected: relationship.source.clone(),
            cause,
            impact_kind,
            classification,
            test_classification,
            depth: impact_depth,
            explanation: if impact_depth >= 2 {
                if candidate_test {
                    "test invokes a direct caller of the selected symbol"
                } else {
                    "caller invokes a direct caller of the selected symbol"
                }
            } else if candidate_test {
                "test directly calls the selected symbol"
            } else {
                "caller directly invokes the selected symbol"
            },
            hops,
        });
        response.result_count = response.results.len();
        response.omitted_count = candidate_count.saturating_sub(response.result_count);
        if serde_json::to_vec(&response)?.len() > request.max_bytes {
            response.results.pop();
            response.result_count = response.results.len();
            response.omitted_count = candidate_count.saturating_sub(response.result_count);
            response.truncated = true;
            response.truncation_reason = Some("response_bytes".to_owned());
            break;
        }
    }
    response.timing.serialization_ms = response
        .timing
        .serialization_ms
        .saturating_add(elapsed_ms(serialization_started));
    ensure_index_current(&request.repository, Some(state_dir), &response.index)?;
    response.timing.total_ms = elapsed_ms(total_started);
    if serde_json::to_vec(&response)?.len() > request.max_bytes {
        return Err(RetrievalError::ResponseBudgetTooSmall);
    }
    Ok(response)
}

fn impact_truncation_reason(
    upstream_truncated: bool,
    upstream_reason: Option<&str>,
    candidate_count: usize,
    limit: usize,
) -> Option<String> {
    if upstream_truncated {
        Some(
            upstream_reason
                .unwrap_or("upstream_relationships")
                .to_owned(),
        )
    } else {
        (candidate_count > limit).then(|| "result_limit".to_owned())
    }
}

fn find_extracted(
    request: &FindRequest,
    extracted: ExtractedRepository,
    total_started: Instant,
) -> Result<FindResponse, RetrievalError> {
    let canonical_names = CanonicalNameIndex::new(&extracted.nodes, &extracted.edges);
    let mut candidates = Vec::new();
    for node in extracted.nodes.iter() {
        let qualified_name = canonical_names.name(node);
        if let Some(candidate) = candidate_for_node(
            node.clone(),
            node.file_path.clone(),
            qualified_name,
            &request.query,
        ) {
            candidates.push(candidate);
        }
    }

    finish_find_response(
        request,
        extracted.repository_identity,
        extracted.generation,
        extracted.discovery_ms,
        extracted.extraction_ms,
        extracted.warnings,
        candidates,
        total_started,
    )
}

#[allow(clippy::too_many_arguments)]
fn finish_find_response(
    request: &FindRequest,
    repository_identity: String,
    generation: String,
    discovery_ms: u64,
    extraction_ms: u64,
    warnings: Vec<String>,
    mut candidates: Vec<Candidate>,
    total_started: Instant,
) -> Result<FindResponse, RetrievalError> {
    let ranking_started = Instant::now();
    // Candidates ranked by the shared pipeline carry an explicit `rank`; the
    // shared ranker's final ordering is authoritative and is preserved as-is
    // (it already folds in kind tier, relevance, and phrase promotion). The
    // in-memory path carries no `rank`, so it keeps the deterministic
    // total-score ordering.
    candidates.sort_by(|left, right| match (left.rank, right.rank) {
        (Some(left_rank), Some(right_rank)) => left_rank.cmp(&right_rank),
        _ => right
            .total_score
            .cmp(&left.total_score)
            .then_with(|| left.qualified_name.cmp(&right.qualified_name))
            .then_with(|| left.path.cmp(&right.path))
            .then_with(|| left.node.start_line.cmp(&right.node.start_line)),
    });
    let candidate_count = candidates.len();
    candidates.truncate(request.limit);
    let ranking_ms = elapsed_ms(ranking_started);

    let normalized_query = normalize_query(&request.query);
    let query_id = digest_text(&format!(
        "{repository_identity}:{generation}:{}:{}:{}",
        normalized_query, request.limit, request.max_bytes
    ));

    let serialization_started = Instant::now();
    let unsupported_semantics = if warnings.is_empty() {
        Vec::new()
    } else {
        vec!["partial_repository_index".to_owned()]
    };
    let mut response = FindResponse {
        schema_version: SCHEMA_VERSION,
        query_id,
        index: IndexIdentity {
            repository_identity,
            generation,
        },
        results: Vec::new(),
        result_count: 0,
        omitted_count: candidate_count,
        truncated: candidate_count > request.limit,
        truncation_reason: (candidate_count > request.limit).then(|| "result_limit".to_owned()),
        timing: TimingBreakdown {
            discovery_ms,
            extraction_ms,
            ranking_ms,
            serialization_ms: 0,
            total_ms: 0,
        },
        warnings,
        unsupported_semantics,
    };

    let public_repository_identity = response.index.repository_identity.clone();
    for candidate in candidates {
        response
            .results
            .push(to_find_result(candidate, &public_repository_identity));
        response.result_count = response.results.len();
        response.omitted_count = candidate_count.saturating_sub(response.result_count);
        if serde_json::to_vec(&response)?.len() > request.max_bytes {
            response.results.pop();
            response.result_count = response.results.len();
            response.omitted_count = candidate_count.saturating_sub(response.result_count);
            response.truncated = true;
            response.truncation_reason = Some("response_bytes".to_owned());
            break;
        }
    }

    response.timing.serialization_ms = elapsed_ms(serialization_started);
    response.timing.total_ms = elapsed_ms(total_started);
    if serde_json::to_vec(&response)?.len() > request.max_bytes {
        return Err(RetrievalError::ResponseBudgetTooSmall);
    }
    Ok(response)
}

pub async fn relationships(
    request: &RelationshipsRequest,
) -> Result<RelationshipsResponse, RetrievalError> {
    if !request.repository.is_dir() {
        return Err(RetrievalError::InvalidRepository);
    }
    if request.depth != 1 && request.depth != 2 {
        return Err(RetrievalError::UnsupportedRelationshipDepth(request.depth));
    }

    let total_started = Instant::now();
    let extracted = extract_repository(&request.repository)?;
    relationships_extracted(request, extracted, total_started).await
}

pub async fn relationships_persisted(
    request: &RelationshipsRequest,
    state_dir: &Path,
) -> Result<RelationshipsResponse, RetrievalError> {
    relationships_persisted_with_profile(request, state_dir, &RetrievalProfile::baseline()).await
}

/// Profile- and option-selected variant of [`relationships_persisted`] (ADR 0024).
pub async fn relationships_persisted_with_options(
    request: &RelationshipsRequest,
    state_dir: &Path,
    profile: &RetrievalProfile,
    options: QueryOptions,
) -> Result<RelationshipsResponse, RetrievalError> {
    with_query_options(
        options,
        relationships_persisted_with_profile(request, state_dir, profile),
    )
    .await
}

/// Profile-selected variant of [`relationships_persisted`]; the baseline profile is today's behavior.
pub async fn relationships_persisted_with_profile(
    request: &RelationshipsRequest,
    state_dir: &Path,
    profile: &RetrievalProfile,
) -> Result<RelationshipsResponse, RetrievalError> {
    if !request.repository.is_dir() {
        return Err(RetrievalError::InvalidRepository);
    }
    if request.depth != 1 && request.depth != 2 {
        return Err(RetrievalError::UnsupportedRelationshipDepth(request.depth));
    }

    let total_started = Instant::now();
    let extracted =
        load_published_repository_with_profile(&request.repository, state_dir, profile).await?;
    relationships_extracted_with_sink(
        request,
        &extracted,
        total_started,
        None,
        None,
        profile.production_callers_first,
        profile.compiler_call_fidelity,
        None,
    )
    .await
}

async fn relationships_extracted(
    request: &RelationshipsRequest,
    extracted: ExtractedRepository,
    total_started: Instant,
) -> Result<RelationshipsResponse, RetrievalError> {
    relationships_extracted_pinned(request, &extracted, total_started, None, false, None).await
}

/// Same as the owned-repository wrapper above, but `pin` restricts the
/// queried symbol to one candidate node. Used to answer ambiguous bare
/// names per candidate instead of returning an authoritative-looking
/// empty set.
async fn relationships_extracted_pinned(
    request: &RelationshipsRequest,
    extracted: &ExtractedRepository,
    total_started: Instant,
    pin: Option<&str>,
    fidelity: bool,
    prefetched: Option<SemanticWorkerResponse>,
) -> Result<RelationshipsResponse, RetrievalError> {
    relationships_extracted_with_sink(
        request,
        extracted,
        total_started,
        pin,
        None,
        false,
        fidelity,
        prefetched,
    )
    .await
}

/// The definitions a relationships request names, in deterministic order. A `symbol_id` selects
/// the node whose product id equals it; otherwise a bare name selects by canonical name. `pin`
/// keeps the one node with that raw id. Queries and chain-link planning both resolve here, so a
/// planned worker name is the name the query itself would send.
fn relationship_targets<'a>(
    request: &RelationshipsRequest,
    extracted: &'a ExtractedRepository,
    canonical_names: &CanonicalNameIndex<'_>,
    pin: Option<&str>,
) -> Vec<(&'a Node, String)> {
    let mut targets: Vec<(&Node, String)> = if let Some(symbol_id) = &request.symbol_id {
        // An explicit candidate id pins the target: recompute each node's
        // product symbol id and match exactly (#646 search-choose-retrieve).
        extracted
            .nodes
            .iter()
            .map(|node| {
                let qn = canonical_names.name(node);
                (
                    node,
                    qn.clone(),
                    product_symbol_id_with_name(node, &qn, &extracted.repository_identity),
                )
            })
            .filter(|(_, _, id)| id == symbol_id)
            .map(|(node, qn, _)| (node, qn))
            .collect()
    } else {
        extracted
            .nodes
            .iter()
            .map(|node| (node, canonical_names.name(node)))
            .filter(|(_, qualified_name)| qualified_name == &request.symbol)
            .collect()
    };
    targets.sort_by(|left, right| {
        left.0
            .file_path
            .cmp(&right.0.file_path)
            .then_with(|| left.0.start_line.cmp(&right.0.start_line))
            .then_with(|| left.0.signature.cmp(&right.0.signature))
    });
    if let Some(pinned_id) = pin {
        targets.retain(|(node, _)| node.id == pinned_id);
    }

    targets
}

/// The compiler name a depth-1 callers request sends to the worker, or `None` when the request
/// never reaches the worker: it is not a callers query, or it does not resolve to exactly one
/// C# target.
fn callers_worker_name(
    request: &RelationshipsRequest,
    extracted: &ExtractedRepository,
    canonical_names: &CanonicalNameIndex<'_>,
    fidelity: bool,
) -> Option<String> {
    if !matches!(request.kind, RelationshipQueryKind::Callers) {
        return None;
    }
    let targets = relationship_targets(request, extracted, canonical_names, None);
    let [(target, qualified_name)] = targets.as_slice() else {
        return None;
    };
    if is_python_path(&target.file_path) || is_rust_path(&target.file_path) {
        return None;
    }
    Some(if fidelity && request.symbol_id.is_some() {
        qualified_name.clone()
    } else {
        request.symbol.clone()
    })
}

/// `dispatch_sink` (spec 004 US7, impact only): the one compiler callers query also asks the
/// worker for possible-dispatch callers; those facts are moved into the sink so this response
/// keeps exactly its direct callers.
#[allow(clippy::too_many_arguments)]
async fn relationships_extracted_with_sink(
    request: &RelationshipsRequest,
    extracted: &ExtractedRepository,
    total_started: Instant,
    pin: Option<&str>,
    dispatch_sink: Option<&std::sync::Mutex<Vec<SemanticCall>>>,
    production_first: bool,
    fidelity: bool,
    prefetched: Option<SemanticWorkerResponse>,
) -> Result<RelationshipsResponse, RetrievalError> {
    let canonical_names = CanonicalNameIndex::new(&extracted.nodes, &extracted.edges);
    let ranking_started = Instant::now();

    let targets = relationship_targets(request, extracted, &canonical_names, pin);

    let repository_identity = extracted.repository_identity.clone();
    let query_id = digest_text(&format!(
        "{repository_identity}:{}:{}:{}:{}:{}:{}",
        extracted.generation,
        request.symbol,
        request.kind.as_str(),
        request.depth,
        request.limit,
        request.max_bytes
    ));

    let mut warnings = extracted.warnings.clone();
    let mut unsupported_semantics = if warnings.is_empty() {
        Vec::new()
    } else {
        vec!["partial_repository_index".to_owned()]
    };
    let mut results = Vec::new();
    if targets.is_empty() {
        push_warning(&mut warnings, "symbol_not_found".to_owned());
    } else if targets.len() > 1 {
        push_warning(&mut warnings, "ambiguous_symbol_identity".to_owned());
        // A bare name can match several definitions (first-party type plus
        // vendored same-named types). Returning nothing here makes an empty
        // result look authoritative; instead answer for every candidate so
        // the caller can filter by defining path.
        let candidates: Vec<(String, String, String)> = targets
            .iter()
            .map(|(node, qn)| (node.id.clone(), qn.clone(), node.file_path.clone()))
            .collect();
        for (candidate_id, candidate_qn, candidate_path) in &candidates {
            let sub = Box::pin(relationships_extracted_with_sink(
                request,
                extracted,
                total_started,
                Some(candidate_id),
                dispatch_sink,
                production_first,
                fidelity,
                None,
            ))
            .await?;
            // Per-candidate totals (before limit/byte truncation) so the
            // caller can count per definition instead of summing across
            // same-named candidates.
            push_warning(
                &mut warnings,
                format!(
                    "ambiguous_candidate:{}@{}:{}",
                    candidate_qn,
                    candidate_path,
                    sub.result_count + sub.omitted_count
                ),
            );
            for warning in sub.warnings {
                if !warnings.contains(&warning) {
                    push_warning(&mut warnings, warning);
                }
            }
            for semantics in sub.unsupported_semantics {
                if !unsupported_semantics.contains(&semantics) {
                    unsupported_semantics.push(semantics);
                }
            }
            results.extend(sub.results);
        }
    } else if let Some((target, target_qualified_name)) = targets.first() {
        let target_is_python = is_python_path(&target.file_path);
        let target_is_csharp =
            !is_python_path(&target.file_path) && !is_rust_path(&target.file_path);
        // A `symbol_id` (or a per-candidate `pin`) fixes the target, while the request may carry
        // no name (MCP sends an empty `symbol`) or an ambiguous one; ask the compiler for the
        // pinned target's qualified name.
        let compiler_symbol = if fidelity && (request.symbol_id.is_some() || pin.is_some()) {
            target_qualified_name.as_str()
        } else {
            request.symbol.as_str()
        };
        let semantic = if target_is_csharp {
            match request.kind {
                RelationshipQueryKind::Implementations => Some(cached_semantic_worker(
                    extracted,
                    "implementations",
                    compiler_symbol,
                    request.limit,
                    fidelity,
                    false,
                    || {
                        compiler_implementations(
                            &request.repository,
                            compiler_symbol,
                            request.limit,
                            fidelity,
                        )
                    },
                )?),
                RelationshipQueryKind::Callers => Some(match dispatch_sink {
                    Some(sink) => {
                        let mut response = cached_semantic_worker(
                            extracted,
                            "callers",
                            compiler_symbol,
                            request.limit,
                            fidelity,
                            true,
                            || {
                                compiler_callers_with_dispatch(
                                    &request.repository,
                                    compiler_symbol,
                                    request.limit,
                                    fidelity,
                                )
                            },
                        )?;
                        let (dispatch, direct): (Vec<_>, Vec<_>) = response
                            .callers
                            .drain(..)
                            .partition(|call| call.dispatch_via.is_some());
                        response.callers = direct;
                        sink.lock().expect("dispatch sink").extend(dispatch);
                        response
                    }
                    None => match prefetched {
                        Some(response) => response,
                        None => cached_semantic_worker(
                            extracted,
                            "callers",
                            compiler_symbol,
                            request.limit,
                            fidelity,
                            false,
                            || {
                                compiler_callers(
                                    &request.repository,
                                    compiler_symbol,
                                    request.limit,
                                    fidelity,
                                )
                            },
                        )?,
                    },
                }),
                RelationshipQueryKind::Callees => None,
                RelationshipQueryKind::References => Some(cached_semantic_worker(
                    extracted,
                    "references",
                    compiler_symbol,
                    request.limit,
                    fidelity,
                    false,
                    || {
                        compiler_references(
                            &request.repository,
                            compiler_symbol,
                            request.limit,
                            fidelity,
                        )
                    },
                )?),
            }
        } else {
            None
        };
        if let Some(semantic) = &semantic {
            if !semantic.diagnostics.is_empty() {
                push_warning(
                    &mut warnings,
                    format!("roslyn_diagnostics:{}", semantic.diagnostics.len()),
                );
            }
            if worker_target_not_compiled(&semantic.diagnostics) {
                push_warning(&mut warnings, "WORKER_TARGET_NOT_FOUND".to_owned());
            }
            if semantic.partial_compilation {
                unsupported_semantics.push("compiler_partial_compilation".to_owned());
            }
            if semantic.truncated {
                push_warning(&mut warnings, "compiler_results_truncated".to_owned());
                unsupported_semantics.push("compiler_result_set_incomplete".to_owned());
            }
        }
        let compiler_implementations_by_name: HashMap<_, _> = semantic
            .as_ref()
            .map(|response| {
                response
                    .implementations
                    .iter()
                    .map(|implementation| (implementation.qualified_name.as_str(), implementation))
                    .collect()
            })
            .unwrap_or_default();
        let nodes_by_id: HashMap<&str, &Node> = extracted
            .nodes
            .iter()
            .map(|node| (node.id.as_str(), node))
            .collect();
        let mut field_receiver_calls = Vec::new();
        if request.kind == RelationshipQueryKind::Callers && target_is_csharp {
            for reference in extracted.unresolved_refs.iter() {
                if let Some(source) = csharp_field_receiver_call_source(
                    reference,
                    target,
                    &extracted.nodes,
                    &nodes_by_id,
                    &canonical_names,
                ) {
                    field_receiver_calls.push((reference, source));
                }
            }
        }
        let owned_resolution;
        let (resolved_slice, unresolved_count, ambiguous_count): (
            &[tokensave::types::ResolvedRef],
            usize,
            usize,
        ) = if field_receiver_calls.is_empty() {
            let cached = extracted.resolved_refs.get_or_init(|| {
                let resolver = ReferenceResolver::from_nodes(&extracted.nodes);
                let resolution = resolver.resolve_all(&extracted.unresolved_refs);
                // The extractor emits alternate spellings of one call (`A.B` and `A::B`); a call
                // site whose other spelling resolved is not an unresolved reference.
                let resolved_sites: HashSet<(&str, u32, u32)> = resolution
                    .resolved
                    .iter()
                    .map(|resolved| {
                        (
                            resolved.original.from_node_id.as_str(),
                            resolved.original.line,
                            resolved.original.column,
                        )
                    })
                    .collect();
                let unresolved_count = resolution
                    .unresolved
                    .iter()
                    .filter(|index| {
                        let reference = &extracted.unresolved_refs[**index as usize];
                        !resolved_sites.contains(&(
                            reference.from_node_id.as_str(),
                            reference.line,
                            reference.column,
                        ))
                    })
                    .count()
                    .saturating_add(extracted.omitted_hopeless_unresolved_count);
                let ambiguous_count = resolution.ambiguous.len();
                CachedRefResolution {
                    resolved: resolution.resolved,
                    unresolved_count,
                    ambiguous_count,
                }
            });
            (
                cached.resolved.as_slice(),
                cached.unresolved_count,
                cached.ambiguous_count,
            )
        } else {
            let field_sites: HashSet<(&str, u32, u32, &str)> = field_receiver_calls
                .iter()
                .map(|(r, _)| {
                    (
                        r.file_path.as_str(),
                        r.line,
                        r.column,
                        r.from_node_id.as_str(),
                    )
                })
                .collect();
            let inherited_refs: Vec<UnresolvedRef> = extracted
                .unresolved_refs
                .iter()
                .filter(|r| {
                    !field_sites.contains(&(
                        r.file_path.as_str(),
                        r.line,
                        r.column,
                        r.from_node_id.as_str(),
                    ))
                })
                .cloned()
                .collect();
            let resolver = ReferenceResolver::from_nodes(&extracted.nodes);
            let resolution = resolver.resolve_all(&inherited_refs);
            let resolved_sites: HashSet<(&str, u32, u32)> = resolution
                .resolved
                .iter()
                .map(|resolved| {
                    (
                        resolved.original.from_node_id.as_str(),
                        resolved.original.line,
                        resolved.original.column,
                    )
                })
                .collect();
            let unresolved_count = resolution
                .unresolved
                .iter()
                .filter(|index| {
                    let reference = &inherited_refs[**index as usize];
                    !resolved_sites.contains(&(
                        reference.from_node_id.as_str(),
                        reference.line,
                        reference.column,
                    ))
                })
                .count()
                .saturating_add(extracted.omitted_hopeless_unresolved_count);
            let ambiguous_count = resolution.ambiguous.len();
            owned_resolution = resolution.resolved;
            (
                owned_resolution.as_slice(),
                unresolved_count,
                ambiguous_count,
            )
        };
        if unresolved_count > 0 {
            push_warning(
                &mut warnings,
                format!("unresolved_references:{unresolved_count}"),
            );
        }
        if ambiguous_count > 0 {
            push_warning(
                &mut warnings,
                format!("ambiguous_references:{ambiguous_count}"),
            );
        }
        if unresolved_count > 0 || ambiguous_count > 0 {
            unsupported_semantics.push("relationship_resolution_incomplete".to_owned());
        }

        // Call sites the compiler bound to a different same-named method; a name-matched
        // syntax edge there is wrong. A line where the compiler also found a target call keeps
        // its edges.
        let rejected_lines: HashSet<(&str, u32)> = semantic
            .as_ref()
            .map(|response| {
                let called: HashSet<(&str, u32)> = response
                    .callers
                    .iter()
                    .map(|call| {
                        (
                            call.call_site_relative_path.as_str(),
                            call.call_site_span.start_line,
                        )
                    })
                    .collect();
                response
                    .rejected_call_sites
                    .iter()
                    .map(|site| (site.relative_path.as_str(), site.span.start_line))
                    .filter(|site| !called.contains(site))
                    .collect()
            })
            .unwrap_or_default();
        let rejected =
            |path: &str, line: u32| rejected_lines.contains(&(path, line.saturating_add(1)));
        let mut rejected_count = 0usize;
        if !rejected_lines.is_empty() {
            rejected_count += resolved_slice
                .iter()
                .filter(|resolved| {
                    resolved.original.reference_kind == EdgeKind::Calls
                        && resolved.target_node_id == target.id
                        && rejected(&resolved.original.file_path, resolved.original.line)
                })
                .count();
            let before_fields = field_receiver_calls.len();
            field_receiver_calls
                .retain(|(reference, _)| !rejected(&reference.file_path, reference.line));
            rejected_count += before_fields - field_receiver_calls.len();
        }
        if rejected_count > 0 {
            push_warning(
                &mut warnings,
                format!("compiler_rejected_syntax_calls:{rejected_count}"),
            );
        }

        for (reference, source) in field_receiver_calls {
            let source_qualified_name = canonical_names.name(source);
            results.push(RelationshipResult {
                source: relationship_symbol(source, &source_qualified_name, &repository_identity),
                target: relationship_symbol(target, target_qualified_name, &repository_identity),
                relationship_kind: "calls",
                direction: "incoming",
                depth: 1,
                resolution_kind: "syntax_resolved",
                confidence: "certain",
                provenance: RelationshipProvenance {
                    path: reference.file_path.clone(),
                    span: SourceSpan {
                        start_line: reference.line.saturating_add(1),
                        start_column: reference.column.saturating_add(1),
                        end_line: reference.line.saturating_add(1),
                        end_column: reference.column.saturating_add(1),
                    },
                    extractor: "owned-csharp-field-receiver@1",
                },
                intermediate: None,
            });
        }

        for resolved in resolved_slice {
            if !rejected_lines.is_empty()
                && resolved.original.reference_kind == EdgeKind::Calls
                && resolved.target_node_id == target.id
                && rejected(&resolved.original.file_path, resolved.original.line)
            {
                continue;
            }
            let relationship_kind = match request.kind {
                RelationshipQueryKind::Callers | RelationshipQueryKind::Callees
                    if resolved.original.reference_kind == EdgeKind::Calls =>
                {
                    "calls"
                }
                RelationshipQueryKind::Implementations
                    if matches!(
                        resolved.original.reference_kind,
                        EdgeKind::Implements | EdgeKind::Extends
                    ) =>
                {
                    "implements"
                }
                RelationshipQueryKind::References
                    if target_is_python
                        && target.kind == NodeKind::Class
                        && resolved.original.reference_kind == EdgeKind::Calls =>
                {
                    "constructs"
                }
                _ => continue,
            };
            let (source, relationship_target, direction) = match request.kind {
                RelationshipQueryKind::Callers
                | RelationshipQueryKind::Implementations
                | RelationshipQueryKind::References => {
                    if resolved.target_node_id != target.id {
                        continue;
                    }
                    let Some(source) = nodes_by_id
                        .get(resolved.original.from_node_id.as_str())
                        .copied()
                    else {
                        continue;
                    };
                    (source, *target, "incoming")
                }
                RelationshipQueryKind::Callees => {
                    if resolved.original.from_node_id != target.id {
                        continue;
                    }
                    let Some(relationship_target) =
                        nodes_by_id.get(resolved.target_node_id.as_str()).copied()
                    else {
                        continue;
                    };
                    (*target, relationship_target, "outgoing")
                }
            };
            // A reference that resolves back to the same node is repeated
            // evidence of the queried symbol itself (e.g. a Python method
            // dispatching a same-named member through a Protocol-typed
            // receiver). Deduplicate it out of the relationship set (FR-009);
            // the dynamic dispatch it hints at is runtime-only behavior,
            // which the response reports as unknown rather than as a caller.
            if source.id == relationship_target.id {
                continue;
            }
            let source_qualified_name = canonical_names.name(source);
            let relationship_target_qualified_name = canonical_names.name(relationship_target);
            // The Roslyn map is the source of truth only when a compiler
            // backs the target language; syntax-tier languages resolve
            // implementations from the graph alone.
            let compiler_implementation = if request.kind == RelationshipQueryKind::Implementations
            {
                if !target_is_csharp {
                    None
                } else {
                    let Some(implementation) =
                        compiler_implementations_by_name.get(source_qualified_name.as_str())
                    else {
                        continue;
                    };
                    Some(implementation)
                }
            } else {
                None
            };
            results.push(RelationshipResult {
                source: relationship_symbol(source, &source_qualified_name, &repository_identity),
                target: relationship_symbol(
                    relationship_target,
                    &relationship_target_qualified_name,
                    &repository_identity,
                ),
                relationship_kind,
                direction,
                depth: 1,
                resolution_kind: if compiler_implementation.is_some() {
                    "compiler_resolved"
                } else {
                    "syntax_resolved"
                },
                // FR-008: "certain" requires compiler-backed dispatch. Python
                // has no compiler, so its syntax-level caller/callee edges are
                // capped at "likely" even when name resolution is high
                // confidence; runtime dispatch (overrides, Protocol-typed
                // receivers) remains unknown.
                confidence: if !target_is_csharp {
                    "likely"
                } else if request.kind == RelationshipQueryKind::Implementations
                    || resolved.confidence >= 0.9
                {
                    "certain"
                } else {
                    "likely"
                },
                provenance: compiler_implementation.map_or_else(
                    || {
                        let extractor = extractor_version_for_path(&resolved.original.file_path);
                        RelationshipProvenance {
                            path: resolved.original.file_path.clone(),
                            span: SourceSpan {
                                start_line: resolved.original.line.saturating_add(1),
                                start_column: resolved.original.column.saturating_add(1),
                                end_line: resolved.original.line.saturating_add(1),
                                end_column: resolved.original.column.saturating_add(1),
                            },
                            extractor,
                        }
                    },
                    |implementation| RelationshipProvenance {
                        path: implementation.relative_path.clone(),
                        span: implementation.span.clone(),
                        extractor: "roslyn-csharp-compilation@5.9",
                    },
                ),
                intermediate: None,
            });
        }
        for implementation in compiler_implementations_by_name.values() {
            if results
                .iter()
                .any(|result| result.source.qualified_name == implementation.qualified_name)
            {
                continue;
            }
            let Some(source) = extracted
                .nodes
                .iter()
                .find(|node| canonical_names.name(node) == implementation.qualified_name)
            else {
                push_warning(
                    &mut warnings,
                    "compiler_symbol_missing_from_syntax_index".to_owned(),
                );
                continue;
            };
            results.push(RelationshipResult {
                source: relationship_symbol(
                    source,
                    &implementation.qualified_name,
                    &repository_identity,
                ),
                target: relationship_symbol(target, target_qualified_name, &repository_identity),
                relationship_kind: "implements",
                direction: "incoming",
                depth: 1,
                resolution_kind: "compiler_resolved",
                confidence: "certain",
                provenance: RelationshipProvenance {
                    path: implementation.relative_path.clone(),
                    span: implementation.span.clone(),
                    extractor: "roslyn-csharp-compilation@5.9",
                },
                intermediate: None,
            });
        }
        if let Some(semantic) = &semantic {
            for call in &semantic.callers {
                let source = extracted.nodes.iter().find(|node| {
                    canonical_names.name(node) == call.caller_qualified_name
                        && node.file_path == call.caller_relative_path
                        && node_span(node).start_line == call.caller_span.start_line
                });
                let Some(source) = source else {
                    push_warning(
                        &mut warnings,
                        "compiler_caller_missing_from_syntax_index".to_owned(),
                    );
                    continue;
                };
                results.push(RelationshipResult {
                    source: relationship_symbol(
                        source,
                        &call.caller_qualified_name,
                        &repository_identity,
                    ),
                    target: relationship_symbol(
                        target,
                        target_qualified_name,
                        &repository_identity,
                    ),
                    relationship_kind: "calls",
                    direction: "incoming",
                    depth: 1,
                    resolution_kind: "compiler_resolved",
                    // A single overload candidate (`candidate_calls`) arrives as "medium".
                    confidence: if call.confidence == "high" {
                        "certain"
                    } else {
                        "likely"
                    },
                    provenance: RelationshipProvenance {
                        path: call.call_site_relative_path.clone(),
                        span: call.call_site_span.clone(),
                        extractor: "roslyn-csharp-compilation@5.9",
                    },
                    intermediate: None,
                });
            }
            for reference in &semantic.references {
                let source = extracted.nodes.iter().find(|node| {
                    let span = node_span(node);
                    canonical_names.name(node) == reference.source_qualified_name
                        || (node.file_path == reference.source_relative_path
                            && span.start_line == reference.source_span.start_line
                            && span.start_column == reference.source_span.start_column)
                });
                let Some(source) = source else {
                    push_warning(
                        &mut warnings,
                        "compiler_reference_source_missing_from_syntax_index".to_owned(),
                    );
                    continue;
                };
                let source_qualified_name = canonical_names.name(source);
                if source_qualified_name != reference.source_qualified_name
                    && source.kind != NodeKind::Constructor
                {
                    push_warning(
                        &mut warnings,
                        "compiler_reference_source_identity_mismatch".to_owned(),
                    );
                    continue;
                }
                let relationship_kind = match reference.reference_kind.as_str() {
                    "constructs" => "constructs",
                    "references" => "references",
                    _ => continue,
                };
                results.push(RelationshipResult {
                    source: relationship_symbol(
                        source,
                        &source_qualified_name,
                        &repository_identity,
                    ),
                    target: relationship_symbol(
                        target,
                        target_qualified_name,
                        &repository_identity,
                    ),
                    relationship_kind,
                    direction: "incoming",
                    depth: 1,
                    resolution_kind: "compiler_resolved",
                    confidence: "certain",
                    provenance: RelationshipProvenance {
                        path: reference.reference_relative_path.clone(),
                        span: reference.reference_span.clone(),
                        extractor: "roslyn-csharp-compilation@5.9",
                    },
                    intermediate: None,
                });
            }
        }

        if request.depth >= 2
            && matches!(
                request.kind,
                RelationshipQueryKind::Callers | RelationshipQueryKind::Callees
            )
        {
            let anchor_id = target.id.clone();
            let extractor_version = extractor_version_for_path(&target.file_path);
            match request.kind {
                RelationshipQueryKind::Callers => {
                    let depth_1_source_ids: HashSet<String> = resolved_slice
                        .iter()
                        .filter(|rr| {
                            rr.original.reference_kind == EdgeKind::Calls
                                && rr.target_node_id == anchor_id
                                && (rejected_lines.is_empty()
                                    || !rejected(&rr.original.file_path, rr.original.line))
                        })
                        .map(|rr| rr.original.from_node_id.clone())
                        .collect();

                    let in_edges: HashMap<String, Vec<&ResolvedRef>> = resolved_slice
                        .iter()
                        .filter(|rr| rr.original.reference_kind == EdgeKind::Calls)
                        .fold(HashMap::new(), |mut map, rr| {
                            map.entry(rr.target_node_id.clone()).or_default().push(rr);
                            map
                        });

                    for depth_1_source_id in &depth_1_source_ids {
                        if let Some(in_refs) = in_edges.get(depth_1_source_id) {
                            for in_ref in in_refs {
                                if in_ref.target_node_id == anchor_id {
                                    continue;
                                }
                                let source_node_id = &in_ref.original.from_node_id;
                                let source_node =
                                    match nodes_by_id.get(source_node_id.as_str()).copied() {
                                        Some(n) => n,
                                        None => continue,
                                    };
                                let source_qn = canonical_names.name(source_node);
                                if source_node.id == anchor_id {
                                    push_warning(
                                        &mut warnings,
                                        "relationship_cycle_truncated".to_owned(),
                                    );
                                    continue;
                                }
                                results.push(RelationshipResult {
                                    source: relationship_symbol(
                                        source_node,
                                        &source_qn,
                                        &repository_identity,
                                    ),
                                    target: relationship_symbol(
                                        target,
                                        target_qualified_name,
                                        &repository_identity,
                                    ),
                                    relationship_kind: "calls",
                                    direction: "incoming",
                                    depth: 2,
                                    resolution_kind: if target_is_csharp {
                                        "compiler_resolved"
                                    } else {
                                        "syntax_resolved"
                                    },
                                    confidence: if target_is_csharp && in_ref.confidence >= 0.9 {
                                        "certain"
                                    } else {
                                        "likely"
                                    },
                                    provenance: RelationshipProvenance {
                                        path: in_ref.original.file_path.clone(),
                                        span: SourceSpan {
                                            start_line: in_ref.original.line.saturating_add(1),
                                            start_column: in_ref.original.column.saturating_add(1),
                                            end_line: in_ref.original.line.saturating_add(1),
                                            end_column: in_ref.original.column.saturating_add(1),
                                        },
                                        extractor: extractor_version,
                                    },
                                    intermediate: nodes_by_id.get(depth_1_source_id.as_str()).map(
                                        |intermediate_node| {
                                            let intermediate_qn =
                                                canonical_names.name(intermediate_node);
                                            (
                                                relationship_symbol(
                                                    intermediate_node,
                                                    &intermediate_qn,
                                                    &repository_identity,
                                                ),
                                                RelationshipProvenance {
                                                    path: in_ref.original.file_path.clone(),
                                                    span: SourceSpan {
                                                        start_line: in_ref
                                                            .original
                                                            .line
                                                            .saturating_add(1),
                                                        start_column: in_ref
                                                            .original
                                                            .column
                                                            .saturating_add(1),
                                                        end_line: in_ref
                                                            .original
                                                            .line
                                                            .saturating_add(1),
                                                        end_column: in_ref
                                                            .original
                                                            .column
                                                            .saturating_add(1),
                                                    },
                                                    extractor: extractor_version,
                                                },
                                            )
                                        },
                                    ),
                                });
                            }
                        }
                    }
                }
                RelationshipQueryKind::Callees => {
                    let depth_1_target_ids: HashSet<String> = resolved_slice
                        .iter()
                        .filter(|rr| {
                            rr.original.reference_kind == EdgeKind::Calls
                                && rr.original.from_node_id == anchor_id
                        })
                        .map(|rr| rr.target_node_id.clone())
                        .collect();

                    let out_edges: HashMap<String, Vec<&ResolvedRef>> = resolved_slice
                        .iter()
                        .filter(|rr| rr.original.reference_kind == EdgeKind::Calls)
                        .fold(HashMap::new(), |mut map, rr| {
                            map.entry(rr.original.from_node_id.clone())
                                .or_default()
                                .push(rr);
                            map
                        });

                    for depth_1_target_id in &depth_1_target_ids {
                        if let Some(out_refs) = out_edges.get(depth_1_target_id) {
                            for out_ref in out_refs {
                                if out_ref.original.from_node_id == anchor_id {
                                    continue;
                                }
                                let target_node_id = &out_ref.target_node_id;
                                let target_node =
                                    match nodes_by_id.get(target_node_id.as_str()).copied() {
                                        Some(n) => n,
                                        None => continue,
                                    };
                                let target_qn = canonical_names.name(target_node);
                                if target_node.id == anchor_id {
                                    push_warning(
                                        &mut warnings,
                                        "relationship_cycle_truncated".to_owned(),
                                    );
                                    continue;
                                }
                                results.push(RelationshipResult {
                                    source: relationship_symbol(
                                        target,
                                        target_qualified_name,
                                        &repository_identity,
                                    ),
                                    target: relationship_symbol(
                                        target_node,
                                        &target_qn,
                                        &repository_identity,
                                    ),
                                    relationship_kind: "calls",
                                    direction: "outgoing",
                                    depth: 2,
                                    resolution_kind: if target_is_csharp {
                                        "compiler_resolved"
                                    } else {
                                        "syntax_resolved"
                                    },
                                    confidence: if target_is_csharp && out_ref.confidence >= 0.9 {
                                        "certain"
                                    } else {
                                        "likely"
                                    },
                                    provenance: RelationshipProvenance {
                                        path: out_ref.original.file_path.clone(),
                                        span: SourceSpan {
                                            start_line: out_ref.original.line.saturating_add(1),
                                            start_column: out_ref.original.column.saturating_add(1),
                                            end_line: out_ref.original.line.saturating_add(1),
                                            end_column: out_ref.original.column.saturating_add(1),
                                        },
                                        extractor: extractor_version,
                                    },
                                    intermediate: nodes_by_id.get(depth_1_target_id.as_str()).map(
                                        |intermediate_node| {
                                            let intermediate_qn =
                                                canonical_names.name(intermediate_node);
                                            (
                                                relationship_symbol(
                                                    intermediate_node,
                                                    &intermediate_qn,
                                                    &repository_identity,
                                                ),
                                                RelationshipProvenance {
                                                    path: out_ref.original.file_path.clone(),
                                                    span: SourceSpan {
                                                        start_line: out_ref
                                                            .original
                                                            .line
                                                            .saturating_add(1),
                                                        start_column: out_ref
                                                            .original
                                                            .column
                                                            .saturating_add(1),
                                                        end_line: out_ref
                                                            .original
                                                            .line
                                                            .saturating_add(1),
                                                        end_column: out_ref
                                                            .original
                                                            .column
                                                            .saturating_add(1),
                                                    },
                                                    extractor: extractor_version,
                                                },
                                            )
                                        },
                                    ),
                                });
                            }
                        }
                    }
                }
                _ => {}
            }
        }
    }

    let test_rank =
        |result: &RelationshipResult| production_first && is_test_path(&result.source.path);
    results.sort_by(|left, right| {
        left.depth
            .cmp(&right.depth)
            .then_with(|| test_rank(left).cmp(&test_rank(right)))
            .then_with(|| left.source.qualified_name.cmp(&right.source.qualified_name))
            .then_with(|| left.source.path.cmp(&right.source.path))
            .then_with(|| {
                left.provenance
                    .span
                    .start_line
                    .cmp(&right.provenance.span.start_line)
            })
            .then_with(|| left.resolution_kind.cmp(right.resolution_kind))
    });
    results.dedup_by(|left, right| {
        left.source.symbol_id == right.source.symbol_id
            && left.target.symbol_id == right.target.symbol_id
            && left.relationship_kind == right.relationship_kind
            && left.provenance.path == right.provenance.path
            && left.provenance.span.start_line == right.provenance.span.start_line
            && left.provenance.span.start_column == right.provenance.span.start_column
    });
    let candidate_count = results.len();
    results.truncate(request.limit);
    let ranking_ms = elapsed_ms(ranking_started);

    let serialization_started = Instant::now();
    let mut response = RelationshipsResponse {
        schema_version: SCHEMA_VERSION,
        query_id,
        index: IndexIdentity {
            repository_identity,
            generation: extracted.generation.clone(),
        },
        results: Vec::new(),
        result_count: 0,
        omitted_count: candidate_count,
        truncated: candidate_count > request.limit,
        truncation_reason: (candidate_count > request.limit).then(|| "result_limit".to_owned()),
        timing: TimingBreakdown {
            discovery_ms: extracted.discovery_ms,
            extraction_ms: extracted.extraction_ms,
            ranking_ms,
            serialization_ms: 0,
            total_ms: 0,
        },
        warnings,
        unsupported_semantics,
    };

    for result in results {
        response.results.push(result);
        response.result_count = response.results.len();
        response.omitted_count = candidate_count.saturating_sub(response.result_count);
        if serde_json::to_vec(&response)?.len() > request.max_bytes {
            response.results.pop();
            response.result_count = response.results.len();
            response.omitted_count = candidate_count.saturating_sub(response.result_count);
            response.truncated = true;
            response.truncation_reason = Some("response_bytes".to_owned());
            break;
        }
    }

    response.timing.serialization_ms = elapsed_ms(serialization_started);
    response.timing.total_ms = elapsed_ms(total_started);
    if serde_json::to_vec(&response)?.len() > request.max_bytes {
        return Err(RetrievalError::ResponseBudgetTooSmall);
    }
    Ok(response)
}

pub async fn related_tests(request: &TestsRequest) -> Result<TestsResponse, RetrievalError> {
    let total_started = Instant::now();
    let relationship_response = relationships(&RelationshipsRequest {
        symbol_id: None,
        repository: request.repository.clone(),
        symbol: request.symbol.clone(),
        kind: RelationshipQueryKind::Callers,
        // Bounded two-hop scan: tests that call a direct caller of the target
        // are test evidence too; depth-1 callers stay "direct_call".
        depth: 2,
        limit: MAX_INTERNAL_RELATION_RESULTS,
        max_bytes: MAX_INTERNAL_RELATION_BYTES,
    })
    .await?;
    let type_reference_fallback =
        match tests_type_reference_fallback_request(request, &relationship_response) {
            Some(fallback_request) => Some(relationships(&fallback_request).await?),
            None => None,
        };
    related_tests_from_relationships(
        request,
        relationship_response,
        type_reference_fallback,
        total_started,
    )
}

pub async fn related_tests_persisted(
    request: &TestsRequest,
    state_dir: &Path,
) -> Result<TestsResponse, RetrievalError> {
    related_tests_persisted_with_profile(request, state_dir, &RetrievalProfile::baseline()).await
}

/// Profile- and option-selected variant of [`related_tests_persisted`] (ADR 0024).
pub async fn related_tests_persisted_with_options(
    request: &TestsRequest,
    state_dir: &Path,
    profile: &RetrievalProfile,
    options: QueryOptions,
) -> Result<TestsResponse, RetrievalError> {
    with_query_options(
        options,
        related_tests_persisted_with_profile(request, state_dir, profile),
    )
    .await
}

/// Profile-selected variant of [`related_tests_persisted`]; the baseline profile is today's behavior.
pub async fn related_tests_persisted_with_profile(
    request: &TestsRequest,
    state_dir: &Path,
    profile: &RetrievalProfile,
) -> Result<TestsResponse, RetrievalError> {
    // Standalone code_tests tool path: type-reference fallback enabled.
    related_tests_persisted_inner(request, state_dir, true, profile).await
}

async fn related_tests_persisted_inner(
    request: &TestsRequest,
    state_dir: &Path,
    enable_type_reference_fallback: bool,
    profile: &RetrievalProfile,
) -> Result<TestsResponse, RetrievalError> {
    let total_started = Instant::now();
    let relationship_response = relationships_persisted_with_profile(
        &RelationshipsRequest {
            symbol_id: None,
            repository: request.repository.clone(),
            symbol: request.symbol.clone(),
            kind: RelationshipQueryKind::Callers,
            depth: 2,
            limit: MAX_INTERNAL_RELATION_RESULTS,
            max_bytes: MAX_INTERNAL_RELATION_BYTES,
        },
        state_dir,
        profile,
    )
    .await?;
    let type_reference_fallback = if enable_type_reference_fallback {
        match tests_type_reference_fallback_request(request, &relationship_response) {
            Some(fallback_request) => Some(
                relationships_persisted_with_profile(&fallback_request, state_dir, profile).await?,
            ),
            None => None,
        }
    } else {
        None
    };
    related_tests_from_relationships(
        request,
        relationship_response,
        type_reference_fallback,
        total_started,
    )
}

/// When no caller-based test evidence exists for a symbol, tests that
/// exercise the containing type (construction/type-use edges) are still
/// honest test evidence, classified runtime_unknown because the test may
/// exercise sibling members instead of the requested symbol. Scoped to the
/// standalone tests tool: composed context responses exclude this fallback
/// so extra evidence cannot displace other facets via the byte budget.
fn tests_type_reference_fallback_request(
    request: &TestsRequest,
    relationship_response: &RelationshipsResponse,
) -> Option<RelationshipsRequest> {
    if relationship_response
        .results
        .iter()
        .any(|result| is_test_path(&result.source.path))
    {
        return None;
    }
    let containing_type = containing_type_symbol(&request.symbol)?;
    if containing_type == request.symbol.trim() {
        return None;
    }
    Some(RelationshipsRequest {
        symbol_id: None,
        repository: request.repository.clone(),
        symbol: containing_type,
        kind: RelationshipQueryKind::References,
        depth: 1,
        limit: MAX_INTERNAL_RELATION_RESULTS,
        max_bytes: MAX_INTERNAL_RELATION_BYTES,
    })
}

/// The containing type of a dotted qualified symbol ("A.B.Type.Member"
/// becomes "A.B.Type"). Returns None for unqualified symbols.
fn containing_type_symbol(symbol: &str) -> Option<String> {
    let trimmed = symbol.trim();
    let without_args = trimmed.split('(').next().unwrap_or(trimmed).trim_end();
    let idx = without_args.rfind('.')?;
    let containing = without_args[..idx].trim_end();
    if containing.is_empty() {
        None
    } else {
        Some(containing.to_owned())
    }
}

fn related_tests_from_relationships(
    request: &TestsRequest,
    relationship_response: RelationshipsResponse,
    type_reference_fallback: Option<RelationshipsResponse>,
    total_started: Instant,
) -> Result<TestsResponse, RetrievalError> {
    let ranking_started = Instant::now();
    let upstream_truncated = relationship_response.truncated;
    let upstream_truncation_reason = relationship_response.truncation_reason.clone();
    let candidate_results: Vec<_> = relationship_response
        .results
        .into_iter()
        .filter(|result| is_test_path(&result.source.path))
        .map(|result| {
            let target_is_python = is_python_path(&result.target.path);
            let classification = if result.depth >= 2 || target_is_python {
                "runtime_unknown"
            } else {
                "exact"
            };
            TestEvidence {
                test: result.source,
                target: result.target,
                evidence_kind: if result.depth >= 2 {
                    "transitive_call"
                } else {
                    "direct_call"
                },
                resolution_kind: result.resolution_kind,
                confidence: result.confidence,
                classification,
                provenance: result.provenance,
            }
        })
        .collect();
    let mut used_type_fallback = false;
    let containing_type_simple_name = containing_type_symbol(&request.symbol)
        .and_then(|containing| containing.rsplit('.').next().map(|name| name.to_owned()));
    let candidate_results = if candidate_results.is_empty() {
        let mut mapped: Vec<TestEvidence> = Vec::new();
        // One evidence entry per distinct test file: a single test method can
        // construct the target type many times, and per-method duplicates
        // crowd diverse test files out of the byte budget.
        let mut seen_tests: std::collections::HashSet<String> = std::collections::HashSet::new();
        if let Some(fallback) = type_reference_fallback {
            for result in fallback.results {
                if !is_test_path(&result.source.path) {
                    continue;
                }
                let key = result.source.path.clone();
                if !seen_tests.insert(key) {
                    continue;
                }
                mapped.push(TestEvidence {
                    test: result.source,
                    target: result.target,
                    evidence_kind: "type_use",
                    resolution_kind: result.resolution_kind,
                    confidence: result.confidence,
                    classification: "runtime_unknown",
                    provenance: result.provenance,
                });
            }
        }
        used_type_fallback = !mapped.is_empty();
        // Test files named after the containing type are the likeliest
        // coverage for the requested member; surface them first so byte
        // truncation cannot drop exactly the relevant test class.
        if let Some(simple_name) = &containing_type_simple_name {
            mapped.sort_by_key(|evidence| {
                !(evidence.test.path.contains(simple_name.as_str())
                    || evidence.test.qualified_name.contains(simple_name.as_str()))
            });
        }
        mapped
    } else {
        candidate_results
    };
    let candidate_count = candidate_results.len();
    let mut limited_results = candidate_results;
    limited_results.truncate(request.limit);
    let ranking_ms = elapsed_ms(ranking_started);
    let query_id = digest_text(&format!(
        "{}:{}:tests:{}:{}:{}",
        relationship_response.index.repository_identity,
        relationship_response.index.generation,
        request.symbol.trim(),
        request.limit,
        request.max_bytes
    ));
    let serialization_started = Instant::now();
    let mut response = TestsResponse {
        schema_version: SCHEMA_VERSION,
        query_id,
        index: relationship_response.index,
        results: Vec::new(),
        result_count: 0,
        omitted_count: candidate_count,
        truncated: upstream_truncated || candidate_count > request.limit,
        truncation_reason: if upstream_truncated {
            Some("context_budget".to_owned())
        } else {
            (candidate_count > request.limit).then(|| "result_limit".to_owned())
        },
        timing: TimingBreakdown {
            discovery_ms: relationship_response.timing.discovery_ms,
            extraction_ms: relationship_response.timing.extraction_ms,
            ranking_ms,
            serialization_ms: 0,
            total_ms: 0,
        },
        warnings: relationship_response.warnings,
        unsupported_semantics: relationship_response.unsupported_semantics,
    };
    if used_type_fallback {
        push_warning(
            &mut response.warnings,
            "tests_type_reference_fallback:type_use".to_owned(),
        );
    }
    if upstream_truncated {
        push_warning(
            &mut response.warnings,
            format!(
                "test_candidate_scan_truncated:{}",
                upstream_truncation_reason.as_deref().unwrap_or("unknown")
            ),
        );
        response
            .unsupported_semantics
            .push("test_candidate_scan_incomplete".to_owned());
    }
    for result in limited_results {
        response.results.push(result);
        response.result_count = response.results.len();
        response.omitted_count = candidate_count.saturating_sub(response.result_count);
        if serde_json::to_vec(&response)?.len() > request.max_bytes {
            response.results.pop();
            response.result_count = response.results.len();
            response.omitted_count = candidate_count.saturating_sub(response.result_count);
            response.truncated = true;
            response.truncation_reason = Some("response_bytes".to_owned());
            break;
        }
    }
    response.timing.serialization_ms = elapsed_ms(serialization_started);
    response.timing.total_ms = elapsed_ms(total_started);
    if serde_json::to_vec(&response)?.len() > request.max_bytes {
        return Err(RetrievalError::ResponseBudgetTooSmall);
    }
    Ok(response)
}

fn extract_repository(repository: &Path) -> Result<ExtractedRepository, RetrievalError> {
    extract_repository_with_reuse(repository, None, None, None).map(|(extracted, _)| extracted)
}

fn extract_repository_with_reuse(
    repository: &Path,
    previous_parts: Option<&HashMap<String, FilePart>>,
    repository_identity_override: Option<&str>,
    embedding: Option<&EmbeddingIdentity>,
) -> Result<(ExtractedRepository, FileDelta), RetrievalError> {
    use rayon::prelude::*;

    #[cfg(test)]
    REPOSITORY_EXTRACTION_CALLS.with(|calls| calls.set(calls.get() + 1));

    let canonical_root = repository
        .canonicalize()
        .map_err(RetrievalError::Canonicalize)?;
    let discovery_started = Instant::now();
    let mut discovery = discover_source_files(&canonical_root);
    discovery.files.sort();
    let git_marker = git_state_marker(&canonical_root);
    let embedding_fragment = generation_fragment(embedding);
    let repository_identity = repository_identity_override
        .map(str::to_owned)
        .unwrap_or_else(|| repository_identity(&canonical_root, &discovery.files));
    let discovery_ms = elapsed_ms(discovery_started);
    let extraction_started = Instant::now();
    let mut generation_hasher = Sha256::new();
    generation_hasher.update(format!(
        "schema={SCHEMA_VERSION}\ngeneration_schema={GENERATION_SCHEMA_VERSION}\nrepository={repository_identity}\nextractor={CSHARP_EXTRACTOR_VERSION};{PYTHON_EXTRACTOR_VERSION};{RUST_EXTRACTOR_VERSION}\ngit={git_marker}\n"
    ));
    generation_hasher.update(embedding_fragment.as_bytes());

    enum PlannedFile<'a> {
        MetaError {
            relative: String,
        },
        TooLarge {
            relative: String,
            size: u64,
        },
        TotalBudgetLimit {
            relative: String,
            size: u64,
            emit_limit_warning: bool,
        },
        Index {
            path: &'a Path,
            relative: String,
            size: u64,
            cache_key: Option<FileHashCacheKey>,
        },
    }

    let now = SystemTime::now();
    let metadata_results: Vec<Result<fs::Metadata, std::io::Error>> =
        discovery.files.par_iter().map(fs::metadata).collect();

    let mut stat_entries = Vec::with_capacity(discovery.files.len());
    let mut all_racy_clean = !discovery.files.is_empty();
    let mut plans = Vec::with_capacity(discovery.files.len());
    let mut total_source_bytes = 0_u64;
    let mut source_budget_exhausted = false;
    for (path, meta_res) in discovery.files.iter().zip(metadata_results) {
        let relative = relative_path(&canonical_root, path);
        let metadata = match meta_res {
            Ok(metadata) => metadata,
            Err(_) => {
                all_racy_clean = false;
                plans.push(PlannedFile::MetaError { relative });
                continue;
            }
        };
        let racy_mtime = racy_clean_mtime(&metadata, now);
        if all_racy_clean {
            if let Some((secs, nanos)) = racy_mtime {
                stat_entries.push((
                    relative.clone(),
                    metadata.len(),
                    secs,
                    nanos,
                    file_inode(&metadata),
                ));
            } else {
                all_racy_clean = false;
            }
        }
        let size = metadata.len();
        if size > MAX_SOURCE_FILE_BYTES {
            plans.push(PlannedFile::TooLarge { relative, size });
            continue;
        }
        if source_budget_exhausted
            || total_source_bytes.saturating_add(size) > MAX_TOTAL_SOURCE_BYTES
        {
            let emit_limit_warning = !source_budget_exhausted;
            source_budget_exhausted = true;
            plans.push(PlannedFile::TotalBudgetLimit {
                relative,
                size,
                emit_limit_warning,
            });
            continue;
        }
        let cache_key = racy_mtime.map(|(mtime_secs, mtime_nanos)| FileHashCacheKey {
            canonical_path: path.to_path_buf(),
            len: size,
            mtime_secs,
            mtime_nanos,
            inode: file_inode(&metadata),
        });
        total_source_bytes = total_source_bytes.saturating_add(size);
        plans.push(PlannedFile::Index {
            path: path.as_path(),
            relative,
            size,
            cache_key,
        });
    }

    enum ChunkOutcome {
        MetaError {
            relative: String,
        },
        TooLarge {
            relative: String,
            size: u64,
        },
        TotalBudgetLimit {
            relative: String,
            size: u64,
            emit_limit_warning: bool,
        },
        ReadError {
            relative: String,
            size: u64,
        },
        Reused {
            relative: String,
            part: FilePart,
            bodies: Vec<ExecutableBodyDocument>,
            cache_key: Option<FileHashCacheKey>,
            content_digest: [u8; 32],
        },
        Extracted {
            relative: String,
            part: FilePart,
            part_warning: Option<String>,
            bodies: Vec<ExecutableBodyDocument>,
            cache_key: Option<FileHashCacheKey>,
            content_digest: [u8; 32],
        },
    }

    let mut file_parts = Vec::with_capacity(plans.len());
    let mut unresolved_ref_ranges = Vec::with_capacity(plans.len());
    let mut reused_files = HashSet::new();
    let mut current_paths = HashSet::with_capacity(plans.len());
    let mut file_hash_entries = Vec::new();
    let mut delta = FileDelta::default();
    let mut warnings = discovery.warnings;
    let mut indexed_file_count = 0_usize;
    let mut had_read_error = false;

    // LPT scheduling: dispatch largest files first across a single rayon pool
    // with zero chunk barriers, then fold outcomes in exact sorted plan order
    // so `generation_hasher` and warnings remain 100% deterministic.
    let control = RequestControl::current();
    let mut dispatch_order: Vec<usize> = (0..plans.len()).collect();
    dispatch_order.sort_unstable_by(|&a, &b| {
        let size = |idx: usize| match &plans[idx] {
            PlannedFile::Index { size, .. } => *size,
            _ => 0,
        };
        size(b).cmp(&size(a)).then_with(|| a.cmp(&b))
    });
    let unordered_outcomes: Vec<Result<(usize, ChunkOutcome), RetrievalError>> = dispatch_order
        .into_par_iter()
        .map(|idx| {
            if let Some(ref ctrl) = control {
                ctrl.check()?;
            }
            let plan = &plans[idx];
            let outcome = match plan {
                PlannedFile::MetaError { relative } => ChunkOutcome::MetaError {
                    relative: relative.clone(),
                },
                PlannedFile::TooLarge { relative, size } => ChunkOutcome::TooLarge {
                    relative: relative.clone(),
                    size: *size,
                },
                PlannedFile::TotalBudgetLimit {
                    relative,
                    size,
                    emit_limit_warning,
                } => ChunkOutcome::TotalBudgetLimit {
                    relative: relative.clone(),
                    size: *size,
                    emit_limit_warning: *emit_limit_warning,
                },
                PlannedFile::Index {
                    path,
                    relative,
                    size,
                    cache_key,
                } => {
                    let source = match fs::read_to_string(path) {
                        Ok(source) => source,
                        Err(_) => {
                            return Ok((
                                idx,
                                ChunkOutcome::ReadError {
                                    relative: relative.clone(),
                                    size: *size,
                                },
                            ));
                        }
                    };
                    let content_digest: [u8; 32] = Sha256::digest(source.as_bytes()).into();
                    let content_sha256 = hex::encode(content_digest);
                    if let Some(previous) = previous_parts
                        .and_then(|parts| parts.get(relative.as_str()))
                        .filter(|previous| {
                            previous.status == "indexed"
                                && previous.size == Some(*size)
                                && previous.content_sha256.as_deref()
                                    == Some(content_sha256.as_str())
                        })
                    {
                        let bodies = build_executable_body_documents_for_file(
                            relative,
                            &source,
                            &previous.nodes,
                        );
                        return Ok((
                            idx,
                            ChunkOutcome::Reused {
                                relative: relative.clone(),
                                part: previous.clone(),
                                bodies,
                                cache_key: cache_key.clone(),
                                content_digest,
                            },
                        ));
                    }
                    let extracted = if is_python_path(relative) {
                        PythonExtractor::extract_python(relative, &source)
                    } else if is_rust_path(relative) {
                        normalize_rust_separators(RustExtractor::extract(relative, &source))
                    } else {
                        CSharpExtractor::extract_csharp(relative, &source)
                    };
                    let part_warning = (!extracted.errors.is_empty())
                        .then(|| format!("partial_extraction:{relative}"));
                    let bodies = build_executable_body_documents_for_file(
                        relative,
                        &source,
                        &extracted.nodes,
                    );
                    let part = FilePart {
                        path: relative.clone(),
                        content_sha256: Some(content_sha256),
                        size: Some(*size),
                        status: "indexed".to_owned(),
                        warnings: part_warning.clone().into_iter().collect(),
                        nodes: extracted.nodes,
                        edges: extracted.edges,
                        unresolved_refs: extracted.unresolved_refs,
                    };
                    ChunkOutcome::Extracted {
                        relative: relative.clone(),
                        part,
                        part_warning,
                        bodies,
                        cache_key: cache_key.clone(),
                        content_digest,
                    }
                }
            };
            Ok((idx, outcome))
        })
        .collect();
    let mut outcomes_with_idx = Vec::with_capacity(unordered_outcomes.len());
    for item in unordered_outcomes {
        match item {
            Ok(pair) => outcomes_with_idx.push(pair),
            Err(error @ (RetrievalError::RequestCancelled | RetrievalError::RequestTimeout)) => {
                return Err(error);
            }
            Err(error) => return Err(error),
        }
    }
    outcomes_with_idx.sort_unstable_by_key(|(idx, _)| *idx);

    let mut total_nodes = 0_usize;
    let mut total_edges = 0_usize;
    let mut total_unresolved = 0_usize;
    let mut total_bodies = 0_usize;
    for (_, outcome) in &outcomes_with_idx {
        match outcome {
            ChunkOutcome::Reused { part, bodies, .. }
            | ChunkOutcome::Extracted { part, bodies, .. } => {
                total_nodes = total_nodes.saturating_add(part.nodes.len());
                total_edges = total_edges.saturating_add(part.edges.len());
                total_unresolved = total_unresolved.saturating_add(part.unresolved_refs.len());
                total_bodies = total_bodies.saturating_add(bodies.len());
            }
            _ => {}
        }
    }
    let mut nodes = Vec::with_capacity(total_nodes);
    let mut edges = Vec::with_capacity(total_edges);
    let mut unresolved_refs = Vec::with_capacity(total_unresolved);
    let mut body_documents = Vec::with_capacity(total_bodies);

    for (_, outcome) in outcomes_with_idx {
        if let Some(ref ctrl) = control {
            ctrl.check()?;
        }
        match outcome {
            ChunkOutcome::MetaError { relative } => {
                current_paths.insert(relative.clone());
                let warning = format!("source_metadata_error:{relative}");
                push_warning(&mut warnings, warning.clone());
                hash_generation_skip(&mut generation_hasher, &relative, "metadata_error", None);
                let part = skipped_file_part(relative, None, "metadata_error", warning);
                let mut part = select_file_part(part, previous_parts, &mut delta, false);
                let uref_start = unresolved_refs.len();
                unresolved_refs.append(&mut part.unresolved_refs);
                unresolved_ref_ranges.push(uref_start..unresolved_refs.len());
                file_parts.push(part);
            }
            ChunkOutcome::TooLarge { relative, size } => {
                current_paths.insert(relative.clone());
                let warning = format!("source_file_too_large:{relative}");
                push_warning(&mut warnings, warning.clone());
                hash_generation_skip(
                    &mut generation_hasher,
                    &relative,
                    "file_too_large",
                    Some(size),
                );
                let part = skipped_file_part(relative, Some(size), "file_too_large", warning);
                let mut part = select_file_part(part, previous_parts, &mut delta, false);
                let uref_start = unresolved_refs.len();
                unresolved_refs.append(&mut part.unresolved_refs);
                unresolved_ref_ranges.push(uref_start..unresolved_refs.len());
                file_parts.push(part);
            }
            ChunkOutcome::TotalBudgetLimit {
                relative,
                size,
                emit_limit_warning,
            } => {
                current_paths.insert(relative.clone());
                if emit_limit_warning {
                    push_warning(&mut warnings, "total_source_byte_limit_reached".to_owned());
                }
                hash_generation_skip(
                    &mut generation_hasher,
                    &relative,
                    "total_byte_limit",
                    Some(size),
                );
                let part = skipped_file_part(
                    relative,
                    Some(size),
                    "total_byte_limit",
                    "total_source_byte_limit_reached".to_owned(),
                );
                let mut part = select_file_part(part, previous_parts, &mut delta, false);
                let uref_start = unresolved_refs.len();
                unresolved_refs.append(&mut part.unresolved_refs);
                unresolved_ref_ranges.push(uref_start..unresolved_refs.len());
                file_parts.push(part);
            }
            ChunkOutcome::ReadError { relative, size } => {
                had_read_error = true;
                current_paths.insert(relative.clone());
                let warning = format!("source_read_error:{relative}");
                push_warning(&mut warnings, warning.clone());
                hash_generation_skip(&mut generation_hasher, &relative, "read_error", Some(size));
                let part = skipped_file_part(relative, Some(size), "read_error", warning);
                let mut part = select_file_part(part, previous_parts, &mut delta, false);
                let uref_start = unresolved_refs.len();
                unresolved_refs.append(&mut part.unresolved_refs);
                unresolved_ref_ranges.push(uref_start..unresolved_refs.len());
                file_parts.push(part);
            }
            ChunkOutcome::Reused {
                relative,
                mut part,
                bodies,
                cache_key,
                content_digest,
            } => {
                if let Some(key) = cache_key {
                    file_hash_entries.push((key, content_digest));
                }
                current_paths.insert(relative.clone());
                generation_hasher.update(relative.as_bytes());
                generation_hasher.update([0]);
                generation_hasher.update(content_digest);
                generation_hasher.update([0xff]);
                indexed_file_count = indexed_file_count.saturating_add(1);
                delta.reused = delta.reused.saturating_add(1);
                reused_files.insert(relative);
                for warning in &part.warnings {
                    push_warning(&mut warnings, warning.clone());
                }
                nodes.extend(part.nodes.iter().cloned());
                edges.extend(part.edges.iter().cloned());
                let uref_start = unresolved_refs.len();
                unresolved_refs.append(&mut part.unresolved_refs);
                unresolved_ref_ranges.push(uref_start..unresolved_refs.len());
                body_documents.extend(bodies);
                file_parts.push(part);
            }
            ChunkOutcome::Extracted {
                relative,
                part,
                part_warning,
                bodies,
                cache_key,
                content_digest,
            } => {
                if let Some(key) = cache_key {
                    file_hash_entries.push((key, content_digest));
                }
                current_paths.insert(relative.clone());
                generation_hasher.update(relative.as_bytes());
                generation_hasher.update([0]);
                generation_hasher.update(content_digest);
                generation_hasher.update([0xff]);
                indexed_file_count = indexed_file_count.saturating_add(1);
                if let Some(warning) = part_warning {
                    push_warning(&mut warnings, warning);
                }
                let mut part = select_file_part(part, previous_parts, &mut delta, true);
                nodes.extend(part.nodes.iter().cloned());
                edges.extend(part.edges.iter().cloned());
                let uref_start = unresolved_refs.len();
                unresolved_refs.append(&mut part.unresolved_refs);
                unresolved_ref_ranges.push(uref_start..unresolved_refs.len());
                body_documents.extend(bodies);
                file_parts.push(part);
            }
        }
    }
    store_file_hash_entries(file_hash_entries);
    let extraction_ms = elapsed_ms(extraction_started);
    let generation = hex::encode(generation_hasher.finalize());
    // Seed the stat cache only when no file failed to read (cannot rely on the
    // MAX_WARNINGS-truncated `warnings` vec).
    if all_racy_clean && !had_read_error {
        let stat_key = FingerprintStatKey {
            canonical_root: canonical_root.clone(),
            identity_override: Some(repository_identity.clone()),
            embedding_fragment,
            git_marker,
            stats: stat_entries,
        };
        let fp = RepositoryFingerprint {
            repository_identity: repository_identity.clone(),
            generation: generation.clone(),
            discovery_ms,
            warnings: warnings.clone(),
        };
        let cache = FINGERPRINT_STAT_CACHE.get_or_init(|| std::sync::Mutex::new(Vec::new()));
        if let Ok(mut guard) = cache.lock() {
            if let Some((_, slot)) = guard.iter_mut().find(|(k, _)| k == &stat_key) {
                *slot = fp;
            } else {
                if guard.len() >= WARM_STAT_CACHE_CAP {
                    guard.remove(0);
                }
                guard.push((stat_key, fp));
            }
        }
    }
    if let Some(previous_parts) = previous_parts {
        delta.deleted = previous_parts
            .keys()
            .filter(|path| !current_paths.contains(*path))
            .count();
    }
    Ok((
        ExtractedRepository {
            repository_identity,
            nodes: Arc::new(nodes),
            edges: Arc::new(edges),
            unresolved_refs: Arc::new(unresolved_refs),
            omitted_hopeless_unresolved_count: 0,
            resolved_refs: Arc::new(std::sync::OnceLock::new()),
            reused_files,
            generation,
            discovery_ms,
            extraction_ms,
            warnings,
            indexed_file_count,
            file_parts,
            unresolved_ref_ranges: Some(unresolved_ref_ranges),
            body_documents: Some(body_documents),
        },
        delta,
    ))
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum TestDeltaMode {
    #[default]
    None,
    FullRebuild,
    IncrementalPureBody,
    IncrementalSymbol,
}

#[cfg(test)]
std::thread_local! {
    static QUERY_FINGERPRINT_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static QUERY_DATABASE_DIGEST_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static REPOSITORY_EXTRACTION_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static LAST_UPDATE_DELTA_MODE: std::cell::Cell<TestDeltaMode> = const { std::cell::Cell::new(TestDeltaMode::None) };
    static LAST_HARDLINKED_PARTS_COUNT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn fingerprint_repository(repository: &Path) -> Result<RepositoryFingerprint, RetrievalError> {
    fingerprint_repository_with_identity(repository, None)
}

/// Staleness check at the end of a query: the repository must still fingerprint to the index
/// the response was built from, including the generation's embedding identity (US3).
/// Returns the indexed file count from the latest published generation manifest
/// without opening SQLite. Used by MCP adapters for adaptive default budgets.
pub fn indexed_file_count_hint(repository: &Path, state_dir: &Path) -> Option<usize> {
    let state_dir = external_state_dir(repository, state_dir).ok()?;
    let generations = repository_state_root(&state_dir, repository)
        .ok()?
        .join("generations");
    latest_generation_manifest(&generations)
        .ok()
        .flatten()
        .map(|manifest| manifest.indexed_file_count)
}

/// Compares current discovered repository files against `manifest.file_parts`
/// and returns sorted relative paths of added, changed, or deleted files,
/// bounded to `MAX_DIRTY_FILES_REPORTED`.
fn compute_dirty_files(repository: &Path, manifest: &GenerationManifest) -> Vec<String> {
    let Ok(canonical_root) = repository.canonicalize() else {
        return Vec::new();
    };
    let mut discovery = discover_source_files(&canonical_root);
    discovery.files.sort();
    let mut expected: HashMap<&str, (&FilePartDescriptor, bool)> = manifest
        .file_parts
        .iter()
        .map(|desc| (desc.path.as_str(), (desc, false)))
        .collect();
    let mut dirty = Vec::new();
    for path in discovery.files {
        let rel = relative_path(&canonical_root, &path);
        let Some((desc, seen)) = expected.get_mut(rel.as_str()) else {
            dirty.push(rel);
            continue;
        };
        *seen = true;
        let Ok(meta) = fs::metadata(&path) else {
            dirty.push(rel);
            continue;
        };
        if let Some(expected_size) = desc.size {
            if meta.len() != expected_size {
                dirty.push(rel);
                continue;
            }
        }
        if let Some(expected_sha) = desc.content_sha256.as_deref() {
            if meta.len() <= MAX_SOURCE_FILE_BYTES {
                if let Ok(bytes) = fs::read(&path) {
                    let actual_sha = hex::encode(Sha256::digest(&bytes));
                    if actual_sha != expected_sha {
                        dirty.push(rel);
                    }
                }
            }
        }
    }
    for (path, (_, seen)) in expected {
        if !seen {
            dirty.push(path.to_owned());
        }
    }
    dirty.sort();
    dirty.dedup();
    if dirty.len() > MAX_DIRTY_FILES_REPORTED {
        let extra = dirty.len() - MAX_DIRTY_FILES_REPORTED;
        dirty.truncate(MAX_DIRTY_FILES_REPORTED);
        dirty.push(format!("... (+{extra} more)"));
    }
    dirty
}

fn push_stale_served_warnings(
    warnings: &mut Vec<String>,
    repository: &Path,
    manifest: &GenerationManifest,
) {
    push_warning(
        warnings,
        "index_stale_served: serving last published generation while background refresh runs"
            .to_owned(),
    );
    let dirty = compute_dirty_files(repository, manifest);
    if !dirty.is_empty() {
        push_warning(warnings, format!("dirty_files: {}", dirty.join(", ")));
    }
}

fn ensure_index_current(
    repository: &Path,
    state_dir: Option<&Path>,
    index: &IndexIdentity,
) -> Result<(), RetrievalError> {
    if allow_stale_active() {
        return Ok(());
    }
    let embedding = match state_dir {
        Some(state_dir) => {
            let state_dir = external_state_dir(repository, state_dir)?;
            let generations = repository_state_root(&state_dir, repository)?.join("generations");
            latest_generation_manifest(&generations)?
                .and_then(|manifest| manifest.embedding)
                .map(|block| block.identity)
        }
        None => None,
    };
    let current = fingerprint_repository_with_embedding(
        repository,
        Some(&index.repository_identity),
        embedding.as_ref(),
    )?;
    if current.repository_identity != index.repository_identity
        || current.generation != index.generation
    {
        return Err(RetrievalError::StaleIndex);
    }
    Ok(())
}

fn fingerprint_repository_with_identity(
    repository: &Path,
    repository_identity_override: Option<&str>,
) -> Result<RepositoryFingerprint, RetrievalError> {
    fingerprint_repository_with_embedding(repository, repository_identity_override, None)
}

/// Start-of-stage fingerprint. Inside a request-scoped memo (ADR 0017) a repeated call with the same
/// inputs returns the pinned observation instead of walking the repository again.
fn fingerprint_repository_with_embedding(
    repository: &Path,
    repository_identity_override: Option<&str>,
    embedding: Option<&EmbeddingIdentity>,
) -> Result<RepositoryFingerprint, RetrievalError> {
    let pinned = GENERATION_MEMO
        .try_with(|memo| {
            memo.borrow()
                .fingerprints
                .iter()
                .find(|pin| {
                    pin.repository.as_path() == repository
                        && pin.identity_override.as_deref() == repository_identity_override
                        && pin.embedding.as_ref() == embedding
                })
                .map(|pin| pin.fingerprint.clone())
        })
        .ok()
        .flatten();
    if let Some(fingerprint) = pinned {
        return Ok(fingerprint);
    }
    let fingerprint =
        fingerprint_repository_uncached(repository, repository_identity_override, embedding)?;
    let _ = GENERATION_MEMO.try_with(|memo| {
        memo.borrow_mut().fingerprints.push(PinnedFingerprint {
            repository: repository.to_path_buf(),
            identity_override: repository_identity_override.map(str::to_owned),
            embedding: embedding.cloned(),
            fingerprint: fingerprint.clone(),
        })
    });
    Ok(fingerprint)
}

const RACY_CLEAN_WINDOW: std::time::Duration = std::time::Duration::from_secs(2);
const WARM_STAT_CACHE_CAP: usize = 8;

#[derive(Clone, PartialEq, Eq)]
struct FingerprintStatKey {
    canonical_root: PathBuf,
    identity_override: Option<String>,
    embedding_fragment: String,
    git_marker: String,
    stats: Vec<(String, u64, u64, u32, u64)>,
}

const FILE_HASH_STAT_CACHE_CAP: usize = 65_536;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct FileHashCacheKey {
    canonical_path: PathBuf,
    len: u64,
    mtime_secs: u64,
    mtime_nanos: u32,
    inode: u64,
}

static FILE_HASH_STAT_CACHE: std::sync::OnceLock<
    std::sync::Mutex<HashMap<FileHashCacheKey, [u8; 32]>>,
> = std::sync::OnceLock::new();

fn file_hash_cache_key(
    canonical_path: PathBuf,
    meta: &fs::Metadata,
    now: SystemTime,
) -> Option<FileHashCacheKey> {
    let (mtime_secs, mtime_nanos) = racy_clean_mtime(meta, now)?;
    Some(FileHashCacheKey {
        canonical_path,
        len: meta.len(),
        mtime_secs,
        mtime_nanos,
        inode: file_inode(meta),
    })
}

fn lookup_file_hash_entry(key: &FileHashCacheKey) -> Option<[u8; 32]> {
    let cache = FILE_HASH_STAT_CACHE.get_or_init(|| std::sync::Mutex::new(HashMap::new()));
    cache.lock().ok().and_then(|guard| guard.get(key).copied())
}

fn store_file_hash_entries(entries: Vec<(FileHashCacheKey, [u8; 32])>) {
    if entries.is_empty() {
        return;
    }
    let cache = FILE_HASH_STAT_CACHE.get_or_init(|| std::sync::Mutex::new(HashMap::new()));
    if let Ok(mut guard) = cache.lock() {
        for (key, digest) in entries {
            if guard.len() >= FILE_HASH_STAT_CACHE_CAP && !guard.contains_key(&key) {
                guard.clear();
            }
            guard.insert(key, digest);
        }
    }
}

static FINGERPRINT_STAT_CACHE: std::sync::OnceLock<
    std::sync::Mutex<Vec<(FingerprintStatKey, RepositoryFingerprint)>>,
> = std::sync::OnceLock::new();

#[derive(Clone, PartialEq, Eq)]
struct ValidatedDbCacheKey {
    database_path: PathBuf,
    database_size: u64,
    mtime_secs: u64,
    mtime_nanos: u32,
    inode: u64,
    database_sha256: String,
    repository_identity: String,
    generation: String,
}

const PARSED_GRAPH_CACHE_CAP: usize = 2;

type ValidatedDbCache = std::sync::Mutex<Vec<(ValidatedDbCacheKey, Arc<Database>)>>;
type ParsedGraphCache = std::sync::Mutex<Vec<(ValidatedDbCacheKey, ParsedGenerationGraph)>>;

static VALIDATED_DB_CACHE: std::sync::OnceLock<ValidatedDbCache> = std::sync::OnceLock::new();

static PARSED_GRAPH_CACHE: std::sync::OnceLock<ParsedGraphCache> = std::sync::OnceLock::new();

const SEMANTIC_WORKER_CACHE_CAP: usize = 64;

#[derive(Clone, PartialEq, Eq)]
struct SemanticWorkerCacheKey {
    repository_identity: String,
    generation: String,
    operation: &'static str,
    symbol: String,
    limit: usize,
    fidelity: bool,
    with_dispatch: bool,
}

type SemanticWorkerCache = std::sync::Mutex<Vec<(SemanticWorkerCacheKey, SemanticWorkerResponse)>>;
static SEMANTIC_WORKER_CACHE: std::sync::OnceLock<SemanticWorkerCache> = std::sync::OnceLock::new();

fn cached_semantic_worker(
    extracted: &ExtractedRepository,
    operation: &'static str,
    symbol: &str,
    limit: usize,
    fidelity: bool,
    with_dispatch: bool,
    run: impl FnOnce() -> Result<SemanticWorkerResponse, RetrievalError>,
) -> Result<SemanticWorkerResponse, RetrievalError> {
    if extracted.generation.is_empty() {
        return run();
    }
    let key = SemanticWorkerCacheKey {
        repository_identity: extracted.repository_identity.clone(),
        generation: extracted.generation.clone(),
        operation,
        symbol: symbol.to_owned(),
        limit,
        fidelity,
        with_dispatch,
    };
    let cache = SEMANTIC_WORKER_CACHE.get_or_init(|| std::sync::Mutex::new(Vec::new()));
    if let Ok(guard) = cache.lock() {
        if let Some((_, resp)) = guard.iter().find(|(k, _)| k == &key) {
            return Ok(resp.clone());
        }
    }
    let resp = run()?;
    if let Ok(mut guard) = cache.lock() {
        if !guard.iter().any(|(k, _)| k == &key) {
            if guard.len() >= SEMANTIC_WORKER_CACHE_CAP {
                guard.remove(0);
            }
            guard.push((key, resp.clone()));
        }
    }
    Ok(resp)
}

fn racy_clean_mtime(meta: &fs::Metadata, now: std::time::SystemTime) -> Option<(u64, u32)> {
    let modified = meta.modified().ok()?;
    let age = now.duration_since(modified).ok()?;
    if age < RACY_CLEAN_WINDOW {
        return None;
    }
    let since_epoch = modified.duration_since(std::time::UNIX_EPOCH).ok()?;
    Some((since_epoch.as_secs(), since_epoch.subsec_nanos()))
}

fn file_inode(meta: &fs::Metadata) -> u64 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        meta.ino()
    }
    #[cfg(not(unix))]
    {
        let _ = meta;
        0
    }
}

fn fingerprint_repository_uncached(
    repository: &Path,
    repository_identity_override: Option<&str>,
    embedding: Option<&EmbeddingIdentity>,
) -> Result<RepositoryFingerprint, RetrievalError> {
    RequestControl::check_current()?;
    #[cfg(test)]
    QUERY_FINGERPRINT_CALLS.with(|calls| calls.set(calls.get() + 1));

    let canonical_root = repository
        .canonicalize()
        .map_err(RetrievalError::Canonicalize)?;
    let started = Instant::now();
    let mut discovery = discover_source_files(&canonical_root);
    discovery.files.sort();
    let git_marker = git_state_marker(&canonical_root);
    let embedding_fragment = generation_fragment(embedding);
    let now = std::time::SystemTime::now();
    let mut stat_entries = Vec::with_capacity(discovery.files.len());
    let mut all_racy_clean = !discovery.files.is_empty();
    if all_racy_clean {
        for path in &discovery.files {
            let Ok(meta) = fs::metadata(path) else {
                all_racy_clean = false;
                break;
            };
            let Some((secs, nanos)) = racy_clean_mtime(&meta, now) else {
                all_racy_clean = false;
                break;
            };
            stat_entries.push((
                relative_path(&canonical_root, path),
                meta.len(),
                secs,
                nanos,
                file_inode(&meta),
            ));
        }
    }
    // Only cache when the caller supplies an explicit identity override; otherwise
    // `repository_identity` depends on mutable git config (`remote.origin.url`).
    let stat_key =
        (all_racy_clean && repository_identity_override.is_some()).then(|| FingerprintStatKey {
            canonical_root: canonical_root.clone(),
            identity_override: repository_identity_override.map(str::to_owned),
            embedding_fragment: embedding_fragment.clone(),
            git_marker: git_marker.clone(),
            stats: stat_entries,
        });
    if let Some(key) = stat_key.as_ref() {
        let cache = FINGERPRINT_STAT_CACHE.get_or_init(|| std::sync::Mutex::new(Vec::new()));
        if let Ok(guard) = cache.lock() {
            if let Some((_, cached)) = guard.iter().find(|(k, _)| k == key) {
                let mut hit = cached.clone();
                hit.discovery_ms = elapsed_ms(started);
                return Ok(hit);
            }
        }
    }
    let repository_identity = repository_identity_override
        .map(str::to_owned)
        .unwrap_or_else(|| repository_identity(&canonical_root, &discovery.files));
    let mut generation_hasher = Sha256::new();
    generation_hasher.update(format!(
        "schema={SCHEMA_VERSION}\ngeneration_schema={GENERATION_SCHEMA_VERSION}\nrepository={repository_identity}\nextractor={CSHARP_EXTRACTOR_VERSION};{PYTHON_EXTRACTOR_VERSION};{RUST_EXTRACTOR_VERSION}\ngit={git_marker}\n"
    ));
    generation_hasher.update(embedding_fragment.as_bytes());
    let mut warnings = discovery.warnings;
    let mut total_source_bytes = 0_u64;
    let mut source_budget_exhausted = false;
    let mut had_read_error = false;
    let mut new_file_hash_entries = Vec::new();
    for path in discovery.files {
        RequestControl::check_current()?;
        let relative = relative_path(&canonical_root, &path);
        let metadata = match fs::metadata(&path) {
            Ok(metadata) => metadata,
            Err(_) => {
                push_warning(&mut warnings, format!("source_metadata_error:{relative}"));
                hash_generation_skip(&mut generation_hasher, &relative, "metadata_error", None);
                continue;
            }
        };
        if metadata.len() > MAX_SOURCE_FILE_BYTES {
            push_warning(&mut warnings, format!("source_file_too_large:{relative}"));
            hash_generation_skip(
                &mut generation_hasher,
                &relative,
                "file_too_large",
                Some(metadata.len()),
            );
            continue;
        }
        if source_budget_exhausted
            || total_source_bytes.saturating_add(metadata.len()) > MAX_TOTAL_SOURCE_BYTES
        {
            if !source_budget_exhausted {
                push_warning(&mut warnings, "total_source_byte_limit_reached".to_owned());
                source_budget_exhausted = true;
            }
            hash_generation_skip(
                &mut generation_hasher,
                &relative,
                "total_byte_limit",
                Some(metadata.len()),
            );
            continue;
        }
        total_source_bytes = total_source_bytes.saturating_add(metadata.len());
        let cache_key = file_hash_cache_key(path.clone(), &metadata, now);
        let content_digest: [u8; 32] = match cache_key.as_ref().and_then(lookup_file_hash_entry) {
            Some(digest) => digest,
            None => {
                let source = match fs::read_to_string(&path) {
                    Ok(source) => source,
                    Err(_) => {
                        had_read_error = true;
                        push_warning(&mut warnings, format!("source_read_error:{relative}"));
                        hash_generation_skip(
                            &mut generation_hasher,
                            &relative,
                            "read_error",
                            Some(metadata.len()),
                        );
                        continue;
                    }
                };
                let digest: [u8; 32] = Sha256::digest(source.as_bytes()).into();
                if let Some(key) = cache_key {
                    new_file_hash_entries.push((key, digest));
                }
                digest
            }
        };
        generation_hasher.update(relative.as_bytes());
        generation_hasher.update([0]);
        generation_hasher.update(content_digest);
        generation_hasher.update([0xff]);
    }
    store_file_hash_entries(new_file_hash_entries);
    let result = RepositoryFingerprint {
        repository_identity,
        generation: hex::encode(generation_hasher.finalize()),
        discovery_ms: elapsed_ms(started),
        warnings,
    };
    if let Some(key) = stat_key.filter(|_| !had_read_error) {
        let cache = FINGERPRINT_STAT_CACHE.get_or_init(|| std::sync::Mutex::new(Vec::new()));
        if let Ok(mut guard) = cache.lock() {
            if let Some((_, slot)) = guard.iter_mut().find(|(k, _)| k == &key) {
                *slot = result.clone();
            } else {
                if guard.len() >= WARM_STAT_CACHE_CAP {
                    guard.remove(0);
                }
                guard.push((key, result.clone()));
            }
        }
    }
    Ok(result)
}

fn hash_generation_skip(hasher: &mut Sha256, relative_path: &str, reason: &str, size: Option<u64>) {
    hasher.update(relative_path.as_bytes());
    hasher.update([0]);
    hasher.update(b"excluded:");
    hasher.update(reason.as_bytes());
    hasher.update([0]);
    hasher.update(size.unwrap_or(u64::MAX).to_le_bytes());
    hasher.update([0xfe]);
}

fn skipped_file_part(path: String, size: Option<u64>, status: &str, warning: String) -> FilePart {
    FilePart {
        path,
        content_sha256: None,
        size,
        status: status.to_owned(),
        warnings: vec![warning],
        nodes: Vec::new(),
        edges: Vec::new(),
        unresolved_refs: Vec::new(),
    }
}

fn same_file_part_input(left: &FilePart, right: &FilePart) -> bool {
    left.path == right.path
        && left.content_sha256 == right.content_sha256
        && left.size == right.size
        && left.status == right.status
}

fn select_file_part(
    candidate: FilePart,
    previous_parts: Option<&HashMap<String, FilePart>>,
    delta: &mut FileDelta,
    extracted: bool,
) -> FilePart {
    match previous_parts.and_then(|parts| parts.get(&candidate.path)) {
        Some(previous) if same_file_part_input(previous, &candidate) => {
            delta.reused = delta.reused.saturating_add(1);
            previous.clone()
        }
        Some(_) => {
            delta.changed = delta.changed.saturating_add(1);
            if extracted {
                delta.extracted = delta.extracted.saturating_add(1);
            }
            candidate
        }
        None => {
            delta.added = delta.added.saturating_add(1);
            if extracted {
                delta.extracted = delta.extracted.saturating_add(1);
            }
            candidate
        }
    }
}

/// Mirrors the `trait_dispatch_callers` SQL join in
/// `vendor/tokensave/src/db/connection.rs` / `queries/edges.rs` in memory over
/// the finalized nodes (with hoisted `parent_id`) and non-`Contains` edges.
/// Returns deduplicated, deterministically sorted tuples of
/// `(concrete_method_id, trait_method_id, caller_id, line_or_neg1)`.
fn compute_trait_dispatch_callers<'a>(
    nodes: &'a [Node],
    edges: &'a [Edge],
) -> Vec<(&'a str, &'a str, &'a str, i64)> {
    let mut implements: Vec<(&'a str, &'a str)> = Vec::new();
    let mut calls_by_target: HashMap<&'a str, Vec<(&'a str, i64)>> = HashMap::new();
    for edge in edges {
        match edge.kind {
            EdgeKind::Implements => {
                implements.push((edge.source.as_str(), edge.target.as_str()));
            }
            EdgeKind::Calls => {
                calls_by_target
                    .entry(edge.target.as_str())
                    .or_default()
                    .push((edge.source.as_str(), edge.line.map(i64::from).unwrap_or(-1)));
            }
            _ => {}
        }
    }
    if implements.is_empty() || calls_by_target.is_empty() {
        return Vec::new();
    }

    let mut methods_by_parent_name: HashMap<(&'a str, &'a str), Vec<&'a str>> = HashMap::new();
    let mut called_methods_by_parent: HashMap<&'a str, Vec<(&'a str, &'a str)>> = HashMap::new();
    for node in nodes {
        if !matches!(node.kind, NodeKind::Method | NodeKind::Function) {
            continue;
        }
        let Some(parent_id) = node.parent_id.as_deref() else {
            continue;
        };
        let name = node.name.as_str();
        let id = node.id.as_str();
        methods_by_parent_name
            .entry((parent_id, name))
            .or_default()
            .push(id);
        if calls_by_target.contains_key(id) {
            called_methods_by_parent
                .entry(parent_id)
                .or_default()
                .push((name, id));
        }
    }

    let mut rows = Vec::new();
    for (concrete_type_id, trait_id) in implements {
        let Some(trait_methods) = called_methods_by_parent.get(trait_id) else {
            continue;
        };
        for &(method_name, trait_method_id) in trait_methods {
            let Some(concrete_methods) =
                methods_by_parent_name.get(&(concrete_type_id, method_name))
            else {
                continue;
            };
            let Some(calls) = calls_by_target.get(trait_method_id) else {
                continue;
            };
            for &concrete_method_id in concrete_methods {
                for &(caller_id, line) in calls {
                    rows.push((concrete_method_id, trait_method_id, caller_id, line));
                }
            }
        }
    }
    rows.sort_unstable();
    rows.dedup();
    rows
}

fn validate_parts_match_database(
    parts: &[FilePart],
    database_nodes: &[Node],
    database_edges: &[Edge],
    database_unresolved_refs: &[UnresolvedRef],
) -> Result<(), RetrievalError> {
    RequestControl::check_current()?;
    let total_nodes: usize = parts.iter().map(|p| p.nodes.len()).sum();
    let total_edges: usize = parts.iter().map(|p| p.edges.len()).sum();
    if total_nodes != database_nodes.len() || total_edges != database_edges.len() {
        return Err(RetrievalError::CorruptManifest);
    }
    type NodeKey<'a> = (
        (
            &'a str,
            &'a str,
            &'a str,
            &'a str,
            &'a str,
            u32,
            u32,
            u32,
            u32,
            u32,
        ),
        (
            Option<&'a str>,
            Option<&'a str>,
            &'a str,
            bool,
            u32,
            u32,
            u32,
            u32,
            u32,
            u32,
            u32,
            u32,
        ),
        (u32, u32, u32, u32),
    );
    fn node_key(n: &Node) -> NodeKey<'_> {
        let attrs = if n.attrs_start_line == 0 {
            n.start_line
        } else {
            n.attrs_start_line
        };
        (
            (
                n.id.as_str(),
                n.kind.as_str(),
                n.name.as_str(),
                n.qualified_name.as_str(),
                n.file_path.as_str(),
                n.start_line,
                attrs,
                n.end_line,
                n.start_column,
                n.end_column,
            ),
            (
                n.signature.as_deref(),
                n.docstring.as_deref(),
                n.visibility.as_str(),
                n.is_async,
                n.branches,
                n.loops,
                n.returns,
                n.max_nesting,
                n.unsafe_blocks,
                n.unchecked_calls,
                n.assertions,
                n.cognitive_complexity,
            ),
            (
                n.distinct_operators,
                n.distinct_operands,
                n.total_operators,
                n.total_operands,
            ),
        )
    }
    let resolver = ReferenceResolver::from_nodes(database_nodes);
    let mut part_nodes: Vec<&Node> = Vec::with_capacity(total_nodes);
    let mut part_edges: Vec<&Edge> = Vec::with_capacity(total_edges);
    let mut part_unresolved: Vec<&UnresolvedRef> = Vec::new();
    for part in parts {
        part_nodes.extend(part.nodes.iter());
        part_edges.extend(part.edges.iter());
        part_unresolved.extend(
            part.unresolved_refs
                .iter()
                .filter(|uref| resolver.is_resolvable_candidate(uref)),
        );
    }
    if part_unresolved.len() != database_unresolved_refs.len() {
        return Err(RetrievalError::CorruptManifest);
    }
    use rayon::prelude::*;
    let mut db_nodes: Vec<&Node> = database_nodes.iter().collect();
    rayon::join(
        || part_nodes.par_sort_unstable_by(|a, b| node_key(a).cmp(&node_key(b))),
        || db_nodes.par_sort_unstable_by(|a, b| node_key(a).cmp(&node_key(b))),
    );
    if part_nodes
        .iter()
        .zip(db_nodes.iter())
        .any(|(a, b)| node_key(a) != node_key(b))
    {
        return Err(RetrievalError::CorruptManifest);
    }
    RequestControl::check_current()?;
    fn edge_key(e: &Edge) -> (&str, &str, &str, Option<u32>, Option<i64>) {
        let line = if e.kind == EdgeKind::Contains {
            None
        } else {
            e.line
        };
        (
            e.source.as_str(),
            e.target.as_str(),
            e.kind.as_str(),
            line,
            e.resolved_by.map(|r| r.code()),
        )
    }
    let mut db_edges: Vec<&Edge> = database_edges.iter().collect();
    rayon::join(
        || part_edges.par_sort_unstable_by(|a, b| edge_key(a).cmp(&edge_key(b))),
        || db_edges.par_sort_unstable_by(|a, b| edge_key(a).cmp(&edge_key(b))),
    );
    if part_edges
        .iter()
        .zip(db_edges.iter())
        .any(|(a, b)| edge_key(a) != edge_key(b))
    {
        return Err(RetrievalError::CorruptManifest);
    }
    RequestControl::check_current()?;
    fn uref_key(r: &UnresolvedRef) -> (&str, &str, &str, u32, u32, &str) {
        (
            r.from_node_id.as_str(),
            r.reference_name.as_str(),
            r.reference_kind.as_str(),
            r.line,
            r.column,
            r.file_path.as_str(),
        )
    }
    let mut db_unresolved: Vec<&UnresolvedRef> = database_unresolved_refs.iter().collect();
    rayon::join(
        || part_unresolved.par_sort_unstable_by(|a, b| uref_key(a).cmp(&uref_key(b))),
        || db_unresolved.par_sort_unstable_by(|a, b| uref_key(a).cmp(&uref_key(b))),
    );
    if part_unresolved
        .iter()
        .zip(db_unresolved.iter())
        .any(|(a, b)| uref_key(a) != uref_key(b))
    {
        return Err(RetrievalError::CorruptManifest);
    }
    Ok(())
}

#[cfg(test)]
fn canonical_edge_rows(items: &[Edge]) -> Result<Vec<Vec<u8>>, RetrievalError> {
    let mut normalized = items.to_vec();
    for edge in &mut normalized {
        if edge.kind == EdgeKind::Contains {
            edge.line = None;
        }
    }
    let mut rows = normalized
        .iter()
        .map(serde_json::to_vec)
        .collect::<Result<Vec<_>, _>>()?;
    rows.sort_unstable();
    Ok(rows)
}

fn external_state_dir(repository: &Path, state_dir: &Path) -> Result<PathBuf, RetrievalError> {
    let repository = repository
        .canonicalize()
        .map_err(RetrievalError::Canonicalize)?;
    let state_dir = resolve_path_without_creating(state_dir)?;
    if state_dir.starts_with(repository) {
        return Err(RetrievalError::InvalidStateDirectory);
    }
    Ok(state_dir)
}

fn resolve_path_without_creating(path: &Path) -> Result<PathBuf, RetrievalError> {
    let absolute = std::path::absolute(path).map_err(|source| RetrievalError::StateIo {
        operation: "resolve_state_directory",
        source,
    })?;
    let normalized = normalize_absolute_path(&absolute);
    let mut existing = normalized.as_path();
    let mut missing = Vec::new();
    while !existing.exists() {
        let name = existing
            .file_name()
            .ok_or(RetrievalError::InvalidStateDirectory)?;
        missing.push(name.to_owned());
        existing = existing
            .parent()
            .ok_or(RetrievalError::InvalidStateDirectory)?;
    }
    let mut resolved = existing
        .canonicalize()
        .map_err(|source| RetrievalError::StateIo {
            operation: "resolve_state_directory",
            source,
        })?;
    for component in missing.into_iter().rev() {
        resolved.push(component);
    }
    Ok(resolved)
}

fn normalize_absolute_path(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                if matches!(
                    normalized.components().next_back(),
                    Some(Component::Normal(_))
                ) {
                    normalized.pop();
                }
            }
            Component::Prefix(_) | Component::RootDir | Component::Normal(_) => {
                normalized.push(component.as_os_str());
            }
        }
    }
    normalized
}

fn repository_state_root(state_dir: &Path, repository: &Path) -> Result<PathBuf, RetrievalError> {
    let canonical = repository
        .canonicalize()
        .map_err(RetrievalError::Canonicalize)?;
    let git_root = find_git_root(&canonical);
    let has_origin = git_root
        .as_ref()
        .and_then(|root| read_git_origin(&root.join(".git")))
        .is_some();
    let linked_worktree = git_root
        .as_ref()
        .is_some_and(|root| is_linked_worktree(root));
    let storage_key = if has_origin && !linked_worktree {
        repository_identity(&canonical, &[])
    } else {
        // Unversioned checkouts and linked worktrees are keyed by path. Worktrees of one
        // origin differ in content and HEAD, so a shared key would make each worktree's
        // refresh publish a generation that marks its siblings stale (ADR-0022).
        let canonical_path = canonical.to_string_lossy().replace('\\', "/");
        #[cfg(windows)]
        let canonical_path = canonical_path.to_lowercase();
        let scheme = if has_origin {
            "linked-worktree-v1"
        } else {
            "unversioned-checkout-v1"
        };
        digest_text(&format!("{scheme}:{canonical_path}"))
    };
    Ok(state_dir.join("repositories").join(storage_key))
}

/// Shared, content-addressed store for file parts, keyed by `part_sha256`. Generations hardlink
/// into it so a part that is identical across generations and worktrees is stored once.
fn part_store_root(state_dir: &Path) -> PathBuf {
    state_dir.join("objects").join("parts")
}

const MAX_FILE_PART_UNCOMPRESSED_BYTES: u64 = MAX_FILE_PART_BYTES.saturating_mul(16);

struct BoundedWriter<W: std::io::Write> {
    inner: W,
    written: u64,
    max_bytes: u64,
    overflow_observed: Option<u64>,
}

impl<W: std::io::Write> std::io::Write for BoundedWriter<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let next = self.written.saturating_add(buf.len() as u64);
        if next > self.max_bytes {
            self.overflow_observed = Some(next);
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "file part uncompressed byte limit exceeded",
            ));
        }
        let n = self.inner.write(buf)?;
        self.written = self.written.saturating_add(n as u64);
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

fn encode_file_part<T: Serialize>(part: &T) -> Result<Vec<u8>, RetrievalError> {
    encode_file_part_with_limit(part, MAX_FILE_PART_UNCOMPRESSED_BYTES)
}

fn encode_file_part_with_limit<T: Serialize>(
    part: &T,
    max_uncompressed_bytes: u64,
) -> Result<Vec<u8>, RetrievalError> {
    let encoder = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::fast());
    let mut writer = BoundedWriter {
        inner: encoder,
        written: 0,
        max_bytes: max_uncompressed_bytes,
        overflow_observed: None,
    };
    if let Err(error) = bincode::serialize_into(&mut writer, part) {
        if let Some(observed) = writer.overflow_observed {
            ensure_within_limit(
                "file_part_uncompressed_bytes",
                observed,
                max_uncompressed_bytes,
            )?;
        }
        return Err(RetrievalError::StateIo {
            operation: "encode_file_part",
            source: std::io::Error::other(error),
        });
    }
    writer
        .inner
        .finish()
        .map_err(|source| RetrievalError::StateIo {
            operation: "compress_file_part",
            source,
        })
}

fn decode_file_part(bytes: &[u8]) -> Result<FilePart, RetrievalError> {
    decode_file_part_with_limit(
        bytes,
        usize::try_from(MAX_FILE_PART_UNCOMPRESSED_BYTES).unwrap_or(usize::MAX),
    )
}

fn decode_file_part_with_limit(bytes: &[u8], max_len: usize) -> Result<FilePart, RetrievalError> {
    let mut decompress = flate2::Decompress::new(true);
    let mut raw = Vec::new();
    let mut offset = 0_usize;
    loop {
        if raw.len() == raw.capacity() {
            let remaining = max_len.saturating_sub(raw.len());
            if remaining == 0 {
                return Err(RetrievalError::CorruptManifest);
            }
            let extra = bytes
                .len()
                .saturating_sub(offset)
                .clamp(4096, 1024 * 1024)
                .min(remaining);
            raw.reserve(extra);
        }
        let before_in = decompress.total_in() as usize;
        let status = decompress
            .decompress_vec(&bytes[offset..], &mut raw, flate2::FlushDecompress::None)
            .map_err(|_| RetrievalError::CorruptManifest)?;
        let consumed = (decompress.total_in() as usize).saturating_sub(before_in);
        offset = offset.saturating_add(consumed);
        match status {
            flate2::Status::StreamEnd => {
                if offset != bytes.len() {
                    return Err(RetrievalError::CorruptManifest);
                }
                break;
            }
            flate2::Status::Ok | flate2::Status::BufError => {
                if raw.len() >= max_len || (consumed == 0 && raw.len() < raw.capacity()) {
                    return Err(RetrievalError::CorruptManifest);
                }
            }
        }
    }
    bincode::deserialize(&raw).map_err(|_| RetrievalError::CorruptManifest)
}

fn part_store_path(store_root: &Path, part_sha256: &str) -> PathBuf {
    store_root
        .join(&part_sha256[..2])
        .join(format!("{part_sha256}.bin.z"))
}

/// Ensures `bytes` exist in the store using a precomputed SHA-256 digest and returns their path.
fn ensure_part_in_store_with_digest(
    store_root: &Path,
    digest: &str,
    bytes: &[u8],
) -> Result<PathBuf, RetrievalError> {
    let io = |operation| move |source| RetrievalError::StateIo { operation, source };
    let target = part_store_path(store_root, digest);
    if fs::metadata(&target).is_ok_and(|metadata| metadata.len() == bytes.len() as u64) {
        return Ok(target);
    }
    let shard = target.parent().expect("store shard directory");
    if !shard.is_dir() {
        fs::create_dir_all(shard).map_err(io("create_part_store"))?;
    }
    let mut temp = tempfile::NamedTempFile::new_in(shard).map_err(io("create_part_store_temp"))?;
    std::io::Write::write_all(&mut temp, bytes).map_err(io("write_part_store"))?;
    temp.persist(&target).map_err(|error| {
        if fs::metadata(&target).is_ok_and(|meta| meta.len() == bytes.len() as u64) {
            return RetrievalError::CorruptManifest;
        }
        io("publish_part_store")(error.error)
    })?;
    Ok(target)
}

#[derive(Serialize)]
struct FilePartWriteView<'a> {
    path: &'a str,
    content_sha256: &'a Option<String>,
    size: Option<u64>,
    status: &'a str,
    warnings: &'a [String],
    nodes: &'a [Node],
    edges: &'a [Edge],
    unresolved_refs: &'a [UnresolvedRef],
}

/// Fuses `describe_file_parts` + `write_file_parts` into a single parallel pass:
/// serializes and hashes each `FilePart` once, enforces byte caps, hardlinks from
/// the content-addressed store, and returns descriptors sorted by `path`.
#[cfg(test)]
fn write_and_describe_file_parts(
    generation_root: &Path,
    store_root: &Path,
    parts: &[FilePart],
) -> Result<Vec<FilePartDescriptor>, RetrievalError> {
    write_and_describe_file_parts_with_control(generation_root, store_root, parts, None, None, None)
        .map(|(descriptors, _)| descriptors)
}

fn write_and_describe_file_parts_with_control(
    generation_root: &Path,
    store_root: &Path,
    parts: &[FilePart],
    detached_unresolved: Option<(&[UnresolvedRef], &[std::ops::Range<usize>])>,
    previous_parts_reuse: Option<&PreviousPartsReuse>,
    control: Option<&RequestControl>,
) -> Result<(Vec<FilePartDescriptor>, usize), RetrievalError> {
    use rayon::prelude::*;

    if let Some((_, ranges)) = detached_unresolved {
        if ranges.len() != parts.len() {
            return Err(RetrievalError::CorruptManifest);
        }
    }
    let parts_root = generation_root.join("parts");
    fs::create_dir(&parts_root).map_err(|source| RetrievalError::StateIo {
        operation: "create_file_parts",
        source,
    })?;
    let results: Vec<Result<(FilePartDescriptor, u64, bool), RetrievalError>> = parts
        .par_iter()
        .enumerate()
        .map(|(idx, part)| {
            if let Some(ctrl) = control {
                ctrl.check()?;
            }
            let destination = file_part_path(&parts_root, &part.path);
            if let Some(reuse) = previous_parts_reuse {
                if let Some(descriptor) = reuse.descriptors.get(part.path.as_str()) {
                    let prev_path = file_part_path(&reuse.previous_parts_root, &part.path);
                    if fs::hard_link(&prev_path, &destination).is_ok() {
                        if let Ok(meta) = fs::metadata(&destination) {
                            let byte_len = meta.len();
                            if byte_len <= MAX_FILE_PART_BYTES {
                                return Ok((descriptor.clone(), byte_len, true));
                            }
                        }
                        let _ = fs::remove_file(&destination);
                    }
                }
            }
            let bytes = match detached_unresolved {
                Some((all_refs, ranges)) => {
                    let unresolved_refs = all_refs
                        .get(ranges[idx].clone())
                        .ok_or(RetrievalError::CorruptManifest)?;
                    encode_file_part(&FilePartWriteView {
                        path: &part.path,
                        content_sha256: &part.content_sha256,
                        size: part.size,
                        status: &part.status,
                        warnings: &part.warnings,
                        nodes: &part.nodes,
                        edges: &part.edges,
                        unresolved_refs,
                    })?
                }
                None => encode_file_part(part)?,
            };
            let byte_len = bytes.len() as u64;
            ensure_within_limit("write_file_part", byte_len, MAX_FILE_PART_BYTES)?;
            let part_sha256 = hex::encode(Sha256::digest(&bytes));
            let linked = match ensure_part_in_store_with_digest(store_root, &part_sha256, &bytes) {
                Ok(stored) => fs::hard_link(stored, &destination).is_ok(),
                Err(_) => {
                    let existing = part_store_path(store_root, &part_sha256);
                    fs::metadata(&existing).is_ok_and(|meta| meta.len() == byte_len)
                        && fs::hard_link(existing, &destination).is_ok()
                }
            };
            if !linked {
                fs::write(&destination, &bytes).map_err(|source| RetrievalError::StateIo {
                    operation: "write_file_part",
                    source,
                })?;
            }
            drop(bytes);
            Ok((
                FilePartDescriptor {
                    path: part.path.clone(),
                    content_sha256: part.content_sha256.clone(),
                    size: part.size,
                    status: part.status.clone(),
                    part_sha256,
                },
                byte_len,
                false,
            ))
        })
        .collect();
    let mut descriptors = Vec::with_capacity(results.len());
    let mut total_bytes = 0_u64;
    let mut hardlinked = 0_usize;
    for item in results {
        let (descriptor, byte_len, was_hardlinked) = item?;
        if was_hardlinked {
            hardlinked = hardlinked.saturating_add(1);
        }
        total_bytes = total_bytes.saturating_add(byte_len);
        ensure_within_limit(
            "total_file_part_bytes",
            total_bytes,
            MAX_TOTAL_FILE_PART_BYTES,
        )?;
        descriptors.push(descriptor);
    }
    descriptors.sort_by(|left, right| left.path.cmp(&right.path));
    Ok((descriptors, hardlinked))
}

async fn query_staging_counts(
    conn: &libsql::Connection,
) -> Result<(usize, usize, usize, usize), RetrievalError> {
    async fn count(conn: &libsql::Connection, sql: &str) -> Result<usize, RetrievalError> {
        let mut rows = conn.query(sql, ()).await.map_err(|error| {
            RetrievalError::Engine(tokensave::errors::TokenSaveError::Database {
                message: format!("failed to count staging rows: {error}"),
                operation: "query_staging_counts".to_string(),
            })
        })?;
        let value = rows
            .next()
            .await
            .map_err(|error| {
                RetrievalError::Engine(tokensave::errors::TokenSaveError::Database {
                    message: format!("failed to read staging count row: {error}"),
                    operation: "query_staging_counts".to_string(),
                })
            })?
            .and_then(|row| row.get::<i64>(0).ok())
            .ok_or(RetrievalError::CorruptManifest)?;
        usize::try_from(value).map_err(|_| RetrievalError::CorruptManifest)
    }
    let nodes = count(conn, "SELECT COUNT(*) FROM nodes").await?;
    let parents = count(
        conn,
        "SELECT COUNT(*) FROM nodes WHERE parent_id IS NOT NULL",
    )
    .await?;
    let edges = count(conn, "SELECT COUNT(*) FROM edges").await?;
    let unresolved = count(conn, "SELECT COUNT(*) FROM unresolved_refs").await?;
    Ok((nodes, parents, edges, unresolved))
}

fn verify_in_memory_parts_manifest_counts(
    parts: &[FilePart],
    unresolved_ref_ranges: Option<&[std::ops::Range<usize>]>,
    manifest: &GenerationManifest,
) -> Result<(), RetrievalError> {
    if let Some(ranges) = unresolved_ref_ranges {
        if ranges.len() != parts.len() {
            return Err(RetrievalError::CorruptManifest);
        }
    }
    let mut paths = HashSet::with_capacity(parts.len());
    let mut indexed_file_count = 0_usize;
    let mut node_count = 0_usize;
    let mut edge_count = 0_usize;
    let mut unresolved_reference_count = 0_usize;
    for (idx, part) in parts.iter().enumerate() {
        if !paths.insert(part.path.as_str()) {
            return Err(RetrievalError::CorruptManifest);
        }
        if part.status == "indexed" {
            indexed_file_count = indexed_file_count
                .checked_add(1)
                .ok_or(RetrievalError::CorruptManifest)?;
        }
        node_count = node_count
            .checked_add(part.nodes.len())
            .ok_or(RetrievalError::CorruptManifest)?;
        edge_count = edge_count
            .checked_add(part.edges.len())
            .ok_or(RetrievalError::CorruptManifest)?;
        let part_unresolved_len = match unresolved_ref_ranges {
            Some(ranges) => ranges[idx].len(),
            None => part.unresolved_refs.len(),
        };
        unresolved_reference_count = unresolved_reference_count
            .checked_add(part_unresolved_len)
            .ok_or(RetrievalError::CorruptManifest)?;
    }
    if indexed_file_count != manifest.indexed_file_count
        || node_count != manifest.node_count
        || edge_count != manifest.edge_count
        || unresolved_reference_count != manifest.unresolved_reference_count
    {
        return Err(RetrievalError::CorruptManifest);
    }
    Ok(())
}

/// Removes store entries no generation links to any more. A freshly stored part may not be linked
/// yet (another identity's writer holds a different lock), so recent files are left alone.
fn sweep_part_store(store_root: &Path, min_age: Duration) -> usize {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let mut removed = 0;
        let Ok(shards) = fs::read_dir(store_root) else {
            return 0;
        };
        for shard in shards.flatten() {
            let Ok(files) = fs::read_dir(shard.path()) else {
                continue;
            };
            for file in files.flatten() {
                let Ok(metadata) = file.metadata() else {
                    continue;
                };
                let old_enough = metadata
                    .modified()
                    .ok()
                    .and_then(|modified| modified.elapsed().ok())
                    .is_some_and(|age| age >= min_age);
                if metadata.is_file()
                    && metadata.nlink() == 1
                    && old_enough
                    && fs::remove_file(file.path()).is_ok()
                {
                    removed += 1;
                }
            }
        }
        removed
    }
    #[cfg(not(unix))]
    {
        let _ = (store_root, min_age);
        0
    }
}

fn read_generation_parts(
    generation_root: &Path,
    manifest: &GenerationManifest,
) -> Result<Vec<FilePart>, RetrievalError> {
    read_generation_parts_with_control(
        generation_root,
        manifest,
        RequestControl::current().as_ref(),
    )
}

fn read_generation_parts_with_control(
    generation_root: &Path,
    manifest: &GenerationManifest,
    control: Option<&RequestControl>,
) -> Result<Vec<FilePart>, RetrievalError> {
    use rayon::prelude::*;

    ensure_within_limit(
        "source_file_count",
        manifest.file_parts.len() as u64,
        MAX_SOURCE_FILES as u64,
    )?;
    let mut paths = HashSet::with_capacity(manifest.file_parts.len());
    for descriptor in &manifest.file_parts {
        if !paths.insert(descriptor.path.as_str()) {
            return Err(RetrievalError::CorruptManifest);
        }
    }
    let parts_root = generation_root.join("parts");
    let loaded: Vec<Result<(FilePart, u64), RetrievalError>> = manifest
        .file_parts
        .par_iter()
        .map(|descriptor| {
            if let Some(ctrl) = control {
                ctrl.check()?;
            }
            let bytes = read_bounded_state_file(
                &file_part_path(&parts_root, &descriptor.path),
                MAX_FILE_PART_BYTES,
                "read_file_part",
            )?;
            let byte_len = bytes.len() as u64;
            if hex::encode(Sha256::digest(&bytes)) != descriptor.part_sha256 {
                return Err(RetrievalError::CorruptManifest);
            }
            let part = decode_file_part(&bytes)?;
            if part.path != descriptor.path
                || part.content_sha256 != descriptor.content_sha256
                || part.size != descriptor.size
                || part.status != descriptor.status
            {
                return Err(RetrievalError::CorruptManifest);
            }
            Ok((part, byte_len))
        })
        .collect();
    let mut parts = Vec::with_capacity(manifest.file_parts.len());
    let mut indexed_file_count = 0_usize;
    let mut node_count = 0_usize;
    let mut edge_count = 0_usize;
    let mut unresolved_reference_count = 0_usize;
    let mut total_part_bytes = 0_u64;
    for item in loaded {
        let (part, byte_len) = item?;
        total_part_bytes = total_part_bytes.saturating_add(byte_len);
        ensure_within_limit(
            "total_file_part_bytes",
            total_part_bytes,
            MAX_TOTAL_FILE_PART_BYTES,
        )?;
        if part.status == "indexed" {
            indexed_file_count = indexed_file_count
                .checked_add(1)
                .ok_or(RetrievalError::CorruptManifest)?;
        }
        node_count = node_count
            .checked_add(part.nodes.len())
            .ok_or(RetrievalError::CorruptManifest)?;
        edge_count = edge_count
            .checked_add(part.edges.len())
            .ok_or(RetrievalError::CorruptManifest)?;
        unresolved_reference_count = unresolved_reference_count
            .checked_add(part.unresolved_refs.len())
            .ok_or(RetrievalError::CorruptManifest)?;
        parts.push(part);
    }
    if indexed_file_count != manifest.indexed_file_count
        || node_count != manifest.node_count
        || edge_count != manifest.edge_count
        || unresolved_reference_count != manifest.unresolved_reference_count
    {
        return Err(RetrievalError::CorruptManifest);
    }
    parts.sort_by(|left, right| left.path.cmp(&right.path));
    Ok(parts)
}

fn ensure_current_extractor(manifest: &GenerationManifest) -> Result<(), RetrievalError> {
    if !manifest.extractor_versions.is_empty()
        && manifest
            .extractor_versions
            .iter()
            .all(|version| SUPPORTED_EXTRACTOR_VERSIONS.contains(&version.as_str()))
    {
        Ok(())
    } else {
        Err(RetrievalError::IndexMigrationRequired)
    }
}

fn file_part_path(parts_root: &Path, relative_path: &str) -> PathBuf {
    parts_root.join(format!("{}.bin.z", digest_text(relative_path)))
}

struct WriterLock {
    file: File,
}

struct MallocTrimGuard;

impl Drop for MallocTrimGuard {
    fn drop(&mut self) {
        // glibc retains freed whole-repository extraction arenas after indexing.
        #[cfg(all(target_os = "linux", target_env = "gnu"))]
        unsafe {
            libc::malloc_trim(0);
        }
    }
}

impl WriterLock {
    fn acquire(repository_state: &Path, state_dir: &Path) -> Result<Self, RetrievalError> {
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(repository_state.join("writer.lock"))
            .map_err(|source| RetrievalError::StateIo {
                operation: "open_writer_lock",
                source,
            })?;
        match file.try_lock_exclusive() {
            Ok(()) => {
                let lock = Self { file };
                // With the lock held, no other writer can own a staging directory here.
                if discard_abandoned_staging(repository_state).map_err(|source| {
                    RetrievalError::StateIo {
                        operation: "discard_abandoned_staging",
                        source,
                    }
                })? {
                    sweep_part_store(&part_store_root(state_dir), PART_SWEEP_MIN_AGE);
                }
                Ok(lock)
            }
            Err(error) if is_writer_lock_conflict(&error) => {
                Err(RetrievalError::WriterLockConflict)
            }
            Err(source) => Err(RetrievalError::StateIo {
                operation: "acquire_writer_lock",
                source,
            }),
        }
    }
}

fn discard_abandoned_staging(repository_state: &Path) -> std::io::Result<bool> {
    let mut removed = false;
    for entry in fs::read_dir(repository_state)? {
        let entry = entry?;
        let managed = entry
            .file_name()
            .to_str()
            .and_then(|name| name.strip_prefix(STAGING_GENERATION_PREFIX))
            .is_some_and(|suffix| {
                suffix.len() == STAGING_GENERATION_SUFFIX_LEN
                    && suffix.bytes().all(|byte| byte.is_ascii_alphanumeric())
            });
        if managed && entry.file_type()?.is_dir() {
            fs::remove_dir_all(entry.path())?;
            removed = true;
        }
    }
    Ok(removed)
}

impl Drop for WriterLock {
    fn drop(&mut self) {
        let _ = FileExt::unlock(&self.file);
    }
}

fn is_writer_lock_conflict(error: &std::io::Error) -> bool {
    if error.kind() == std::io::ErrorKind::WouldBlock {
        return true;
    }
    #[cfg(windows)]
    {
        // ERROR_SHARING_VIOLATION and ERROR_LOCK_VIOLATION are returned by
        // LockFileEx without a stable ErrorKind mapping on Windows.
        matches!(error.raw_os_error(), Some(32 | 33))
    }
    #[cfg(not(windows))]
    {
        false
    }
}

fn read_generation_manifest(generation_dir: &Path) -> Result<GenerationManifest, RetrievalError> {
    let bytes = read_bounded_state_file(
        &generation_dir.join("manifest.json"),
        MAX_MANIFEST_BYTES,
        "read_generation_manifest",
    )?;
    let value: serde_json::Value =
        serde_json::from_slice(&bytes).map_err(|_| RetrievalError::CorruptManifest)?;
    let schema_version = value
        .get("schema_version")
        .and_then(serde_json::Value::as_u64);
    match schema_version {
        Some(version) if version == u64::from(GENERATION_SCHEMA_VERSION) => {}
        Some(_) => return Err(RetrievalError::IndexMigrationRequired),
        None => return Err(RetrievalError::CorruptManifest),
    }
    let manifest: GenerationManifest =
        serde_json::from_value(value).map_err(|_| RetrievalError::CorruptManifest)?;
    ensure_within_limit(
        "indexed_file_count",
        manifest.indexed_file_count as u64,
        MAX_SOURCE_FILES as u64,
    )?;
    ensure_within_limit(
        "source_file_count",
        manifest.file_parts.len() as u64,
        MAX_SOURCE_FILES as u64,
    )?;
    ensure_within_limit(
        "graph_node_count",
        manifest.node_count as u64,
        MAX_GRAPH_FACTS as u64,
    )?;
    ensure_within_limit(
        "graph_edge_count",
        manifest.edge_count as u64,
        MAX_GRAPH_FACTS as u64,
    )?;
    ensure_within_limit(
        "unresolved_reference_count",
        manifest.unresolved_reference_count as u64,
        MAX_GRAPH_FACTS as u64,
    )?;
    ensure_within_limit(
        "persisted_unresolved_reference_count",
        manifest.persisted_unresolved_reference_count as u64,
        MAX_GRAPH_FACTS as u64,
    )?;
    ensure_within_limit(
        "omitted_hopeless_unresolved_count",
        manifest.omitted_hopeless_unresolved_count as u64,
        MAX_GRAPH_FACTS as u64,
    )?;
    if manifest.persisted_unresolved_reference_count > manifest.unresolved_reference_count
        || manifest.omitted_hopeless_unresolved_count > manifest.unresolved_reference_count
    {
        return Err(RetrievalError::CorruptManifest);
    }
    Ok(manifest)
}

async fn validate_generation(
    generation_dir: &Path,
    expected: &GenerationManifest,
) -> Result<(), RetrievalError> {
    let _ = validate_generation_returning(generation_dir, expected, false).await?;
    Ok(())
}

fn manifest_matches_expected(actual: &GenerationManifest, expected: &GenerationManifest) -> bool {
    actual.repository_identity == expected.repository_identity
        && actual.generation == expected.generation
        && actual.indexed_file_count == expected.indexed_file_count
        && actual.node_count == expected.node_count
        && actual.edge_count == expected.edge_count
        && actual.unresolved_reference_count == expected.unresolved_reference_count
        && actual.persisted_unresolved_reference_count
            == expected.persisted_unresolved_reference_count
        && actual.omitted_hopeless_unresolved_count == expected.omitted_hopeless_unresolved_count
        && actual.extractor_versions == expected.extractor_versions
        && actual.file_parts == expected.file_parts
}

fn validate_generation_part_metadata(
    generation_dir: &Path,
    manifest: &GenerationManifest,
) -> Result<(), RetrievalError> {
    let parts_root = generation_dir.join("parts");
    for descriptor in &manifest.file_parts {
        RequestControl::check_current()?;
        let part_path = file_part_path(&parts_root, &descriptor.path);
        let meta = fs::symlink_metadata(&part_path).map_err(|source| RetrievalError::StateIo {
            operation: "read_file_part_metadata",
            source,
        })?;
        if !meta.is_file() {
            return Err(RetrievalError::CorruptManifest);
        }
        ensure_within_limit("read_file_part", meta.len(), MAX_FILE_PART_BYTES)?;
    }
    Ok(())
}

/// Verifies every part file's existence, bounds, unique paths, and SHA-256 digest
/// in parallel without decompressing or decoding bincode payloads.
fn validate_generation_part_digests(
    generation_dir: &Path,
    manifest: &GenerationManifest,
) -> Result<(), RetrievalError> {
    use rayon::prelude::*;

    ensure_within_limit(
        "source_file_count",
        manifest.file_parts.len() as u64,
        MAX_SOURCE_FILES as u64,
    )?;
    let mut paths = HashSet::with_capacity(manifest.file_parts.len());
    for descriptor in &manifest.file_parts {
        if !paths.insert(descriptor.path.as_str()) {
            return Err(RetrievalError::CorruptManifest);
        }
    }
    let parts_root = generation_dir.join("parts");
    let control = RequestControl::current();
    let results: Vec<Result<u64, RetrievalError>> = manifest
        .file_parts
        .par_iter()
        .map(|descriptor| {
            if let Some(ctrl) = control.as_ref() {
                ctrl.check()?;
            }
            let part_path = file_part_path(&parts_root, &descriptor.path);
            let meta =
                fs::symlink_metadata(&part_path).map_err(|source| RetrievalError::StateIo {
                    operation: "read_file_part_metadata",
                    source,
                })?;
            if !meta.is_file() {
                return Err(RetrievalError::CorruptManifest);
            }
            let bytes = read_bounded_state_file(&part_path, MAX_FILE_PART_BYTES, "read_file_part")?;
            if hex::encode(Sha256::digest(&bytes)) != descriptor.part_sha256 {
                return Err(RetrievalError::CorruptManifest);
            }
            Ok(bytes.len() as u64)
        })
        .collect();
    let mut total_bytes = 0_u64;
    for item in results {
        total_bytes = total_bytes.saturating_add(item?);
        ensure_within_limit(
            "total_file_part_bytes",
            total_bytes,
            MAX_TOTAL_FILE_PART_BYTES,
        )?;
    }
    Ok(())
}

/// Checks generation database presence, absence of WAL frames, size bounds,
/// and SHA-256 digest (reusing `VALIDATED_DB_CACHE` when unchanged) without
/// opening SQLite or reading rows.
fn validate_generation_db_integrity_fast(
    generation_dir: &Path,
    manifest: &GenerationManifest,
) -> Result<(), RetrievalError> {
    let database_path = generation_dir.join("index.db");
    if !fs::symlink_metadata(&database_path).is_ok_and(|meta| meta.is_file()) {
        return Err(RetrievalError::CorruptManifest);
    }
    ensure_no_database_wal_frames(&database_path)?;
    let database_meta = fs::metadata(&database_path).map_err(|source| RetrievalError::StateIo {
        operation: "read_generation_database_metadata",
        source,
    })?;
    let database_size = database_meta.len();
    ensure_within_limit(
        "index_database_bytes",
        database_size,
        MAX_INDEX_DATABASE_BYTES,
    )?;
    if let Some((mtime_secs, mtime_nanos)) =
        racy_clean_mtime(&database_meta, std::time::SystemTime::now())
    {
        let key = ValidatedDbCacheKey {
            database_path: database_path.clone(),
            database_size,
            mtime_secs,
            mtime_nanos,
            inode: file_inode(&database_meta),
            database_sha256: manifest.database_sha256.clone(),
            repository_identity: manifest.repository_identity.clone(),
            generation: manifest.generation.clone(),
        };
        if let Some(cache) = VALIDATED_DB_CACHE.get() {
            if let Ok(guard) = cache.lock() {
                if guard.iter().any(|(k, _)| k == &key) {
                    return Ok(());
                }
            }
        }
    }
    if generation_database_digest(&database_path)? != manifest.database_sha256 {
        return Err(RetrievalError::CorruptManifest);
    }
    Ok(())
}

async fn validate_generation_returning(
    generation_dir: &Path,
    expected: &GenerationManifest,
    return_database: bool,
) -> Result<(Vec<FilePart>, Option<Arc<Database>>), RetrievalError> {
    let actual = read_generation_manifest(generation_dir)?;
    if !manifest_matches_expected(&actual, expected) {
        return Err(RetrievalError::CorruptManifest);
    }
    let dir_for_parts = generation_dir.to_path_buf();
    let actual_for_parts = actual.clone();
    let parts_control = RequestControl::current();
    let parts_task = tokio::task::spawn_blocking(move || {
        read_generation_parts_with_control(
            &dir_for_parts,
            &actual_for_parts,
            parts_control.as_ref(),
        )
    });
    let db_result = read_generation_database_inner(generation_dir, &actual, return_database).await;
    let parts_result = parts_task
        .await
        .map_err(|_| RetrievalError::CorruptManifest)?;
    // Propagate request cancellation/timeout from db_result before any parts error.
    let (graph, database) = match db_result {
        Err(error @ (RetrievalError::RequestCancelled | RetrievalError::RequestTimeout)) => {
            return Err(error);
        }
        other => other?,
    };
    let parts = parts_result?;
    validate_parts_match_database(&parts, &graph.nodes, &graph.edges, &graph.unresolved_refs)?;
    Ok((parts, database))
}

fn read_bounded_state_file(
    path: &Path,
    max_bytes: u64,
    operation: &'static str,
) -> Result<Vec<u8>, RetrievalError> {
    let metadata =
        fs::metadata(path).map_err(|source| RetrievalError::StateIo { operation, source })?;
    ensure_within_limit(operation, metadata.len(), max_bytes)?;
    let bytes = fs::read(path).map_err(|source| RetrievalError::StateIo { operation, source })?;
    ensure_within_limit(operation, bytes.len() as u64, max_bytes)?;
    Ok(bytes)
}

async fn read_generation_database(
    generation_dir: &Path,
    manifest: &GenerationManifest,
) -> Result<ParsedGenerationGraph, RetrievalError> {
    let (graph, _) = read_generation_database_inner(generation_dir, manifest, false).await?;
    Ok(graph)
}

async fn read_generation_database_inner(
    generation_dir: &Path,
    manifest: &GenerationManifest,
    return_database: bool,
) -> Result<(ParsedGenerationGraph, Option<Arc<Database>>), RetrievalError> {
    RequestControl::check_current()?;
    let (database, database_path, validated_key) =
        validate_generation_database(generation_dir, manifest).await?;
    if let Some(key) = validated_key.as_ref() {
        let cache = PARSED_GRAPH_CACHE.get_or_init(|| std::sync::Mutex::new(Vec::new()));
        if let Ok(guard) = cache.lock() {
            if let Some((_, graph)) = guard.iter().find(|(k, _)| k == key) {
                return Ok((
                    graph.clone(),
                    return_database.then(|| Arc::clone(&database)),
                ));
            }
        }
    }
    RequestControl::check_current()?;
    let nodes = database.get_all_nodes().await?;
    RequestControl::check_current()?;
    let mut edges = database.get_all_edges().await?;
    RequestControl::check_current()?;
    let unresolved_refs = database.get_unresolved_refs().await?;
    RequestControl::check_current()?;
    let omitted_hopeless_unresolved_count = match database
        .get_metadata("product.omitted_hopeless_unresolved_count")
        .await?
    {
        Some(value) => value
            .parse::<usize>()
            .map_err(|_| RetrievalError::CorruptManifest)?,
        None => return Err(RetrievalError::CorruptManifest),
    };
    RequestControl::check_current()?;
    edges.extend(nodes.iter().filter_map(|node| {
        node.parent_id.as_ref().map(|parent| Edge {
            source: parent.clone(),
            target: node.id.clone(),
            kind: EdgeKind::Contains,
            line: None,
            resolved_by: None,
        })
    }));
    let metadata_unchanged = validated_key.as_ref().is_some_and(|key| {
        fs::metadata(&database_path).ok().is_some_and(|meta| {
            meta.len() == key.database_size
                && file_inode(&meta) == key.inode
                && racy_clean_mtime(&meta, SystemTime::now())
                    == Some((key.mtime_secs, key.mtime_nanos))
        })
    });
    if nodes.len() != manifest.node_count
        || edges.len() != manifest.edge_count
        || unresolved_refs.len() != manifest.persisted_unresolved_reference_count
        || omitted_hopeless_unresolved_count != manifest.omitted_hopeless_unresolved_count
        || (!metadata_unchanged
            && generation_database_digest(&database_path)? != manifest.database_sha256)
    {
        return Err(RetrievalError::CorruptManifest);
    }
    let graph = ParsedGenerationGraph {
        nodes: Arc::new(nodes),
        edges: Arc::new(edges),
        unresolved_refs: Arc::new(unresolved_refs),
        omitted_hopeless_unresolved_count,
        resolved_refs: Arc::new(std::sync::OnceLock::new()),
    };
    if metadata_unchanged {
        if let Some(key) = validated_key {
            let cache = PARSED_GRAPH_CACHE.get_or_init(|| std::sync::Mutex::new(Vec::new()));
            if let Ok(mut guard) = cache.lock() {
                if !guard.iter().any(|(k, _)| k == &key) {
                    if guard.len() >= PARSED_GRAPH_CACHE_CAP {
                        guard.remove(0);
                    }
                    guard.push((key, graph.clone()));
                }
            }
        }
    }
    Ok((graph, return_database.then_some(database)))
}
async fn validate_generation_database(
    generation_dir: &Path,
    manifest: &GenerationManifest,
) -> Result<(Arc<Database>, PathBuf, Option<ValidatedDbCacheKey>), RetrievalError> {
    let database_path = generation_dir.join("index.db");
    if !database_path.is_file() {
        return Err(RetrievalError::CorruptManifest);
    }
    ensure_no_database_wal_frames(&database_path)?;
    let database_meta = fs::metadata(&database_path).map_err(|source| RetrievalError::StateIo {
        operation: "read_generation_database_metadata",
        source,
    })?;
    let database_size = database_meta.len();
    ensure_within_limit(
        "index_database_bytes",
        database_size,
        MAX_INDEX_DATABASE_BYTES,
    )?;
    let db_cache_key = racy_clean_mtime(&database_meta, std::time::SystemTime::now()).map(
        |(mtime_secs, mtime_nanos)| ValidatedDbCacheKey {
            database_path: database_path.clone(),
            database_size,
            mtime_secs,
            mtime_nanos,
            inode: file_inode(&database_meta),
            database_sha256: manifest.database_sha256.clone(),
            repository_identity: manifest.repository_identity.clone(),
            generation: manifest.generation.clone(),
        },
    );
    if let Some(key) = db_cache_key.as_ref() {
        let cache = VALIDATED_DB_CACHE.get_or_init(|| std::sync::Mutex::new(Vec::new()));
        if let Ok(guard) = cache.lock() {
            if let Some((_, database)) = guard.iter().find(|(k, _)| k == key) {
                return Ok((Arc::clone(database), database_path, Some(key.clone())));
            }
        }
    }
    if generation_database_digest(&database_path)? != manifest.database_sha256 {
        return Err(RetrievalError::CorruptManifest);
    }
    let database = Arc::new(Database::open_read_only(&database_path).await?);
    if !database.quick_check().await?
        || database
            .get_metadata("product.repository_identity")
            .await?
            .as_deref()
            != Some(manifest.repository_identity.as_str())
        || database
            .get_metadata("product.generation")
            .await?
            .as_deref()
            != Some(manifest.generation.as_str())
    {
        return Err(RetrievalError::CorruptManifest);
    }
    if let Some(key) = db_cache_key.as_ref() {
        let cache = VALIDATED_DB_CACHE.get_or_init(|| std::sync::Mutex::new(Vec::new()));
        if let Ok(mut guard) = cache.lock() {
            if !guard.iter().any(|(k, _)| k == key) {
                if guard.len() >= WARM_STAT_CACHE_CAP {
                    guard.remove(0);
                }
                guard.push((key.clone(), Arc::clone(&database)));
            }
        }
    }
    Ok((database, database_path, db_cache_key))
}

/// Size and count caps bound memory and disk use. Exceeding one is a capacity
/// problem, not corruption, so it gets its own error naming the cap.
fn ensure_within_limit(limit: &'static str, observed: u64, max: u64) -> Result<(), RetrievalError> {
    if observed > max {
        Err(RetrievalError::IndexLimitExceeded {
            limit,
            observed,
            max,
        })
    } else {
        Ok(())
    }
}

fn ensure_no_database_wal_frames(database_path: &Path) -> Result<(), RetrievalError> {
    let mut wal_path = database_path.as_os_str().to_os_string();
    wal_path.push("-wal");
    match fs::metadata(PathBuf::from(wal_path)) {
        Ok(metadata) if metadata.is_file() && metadata.len() == 0 => Ok(()),
        Ok(_) => Err(RetrievalError::CorruptManifest),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(source) => Err(RetrievalError::StateIo {
            operation: "read_generation_database_wal_metadata",
            source,
        }),
    }
}

fn latest_generation_manifest(
    generations: &Path,
) -> Result<Option<GenerationManifest>, RetrievalError> {
    if !generations.is_dir() {
        return Ok(None);
    }
    let entries = fs::read_dir(generations).map_err(|source| RetrievalError::StateIo {
        operation: "read_generation_root",
        source,
    })?;
    let mut manifests = Vec::new();
    let mut migration_required = false;
    for entry in entries {
        let entry = entry.map_err(|source| RetrievalError::StateIo {
            operation: "read_generation_entry",
            source,
        })?;
        if !entry
            .file_type()
            .map_err(|source| RetrievalError::StateIo {
                operation: "read_generation_entry_type",
                source,
            })?
            .is_dir()
        {
            continue;
        }
        let directory = entry.path();
        match read_generation_manifest(&directory) {
            Ok(manifest) => manifests.push(manifest),
            Err(RetrievalError::IndexMigrationRequired) => migration_required = true,
            Err(error) => return Err(error),
        }
    }
    manifests.sort_by(|left, right| {
        (left.published_at_unix_ms, left.generation.as_str())
            .cmp(&(right.published_at_unix_ms, right.generation.as_str()))
    });
    match manifests.pop() {
        Some(manifest) => Ok(Some(manifest)),
        None if migration_required => Err(RetrievalError::IndexMigrationRequired),
        None => Ok(None),
    }
}

/// How many generations survive a publish, and for how long a superseded one stays readable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct GenerationRetention {
    /// Cap outside reader grace (`SYMBOLGRAPH_RETAINED_GENERATIONS`, default 3).
    max_outside_grace: usize,
    /// A superseded generation younger than this is kept so in-flight readers finish
    /// (`SYMBOLGRAPH_READER_GRACE_SECS`, default 900).
    reader_grace_ms: u64,
    /// A worktree pin older than this stops protecting its generation
    /// (`SYMBOLGRAPH_PIN_TTL_SECS`, default 14 days).
    pin_ttl_ms: u64,
}

impl GenerationRetention {
    fn from_env() -> Self {
        let read = |name: &str, default: u64| {
            std::env::var(name)
                .ok()
                .and_then(|value| value.trim().parse::<u64>().ok())
                .unwrap_or(default)
        };
        Self {
            max_outside_grace: usize::try_from(read("SYMBOLGRAPH_RETAINED_GENERATIONS", 3))
                .unwrap_or(usize::MAX)
                .max(1),
            reader_grace_ms: read("SYMBOLGRAPH_READER_GRACE_SECS", 900).saturating_mul(1000),
            pin_ttl_ms: read("SYMBOLGRAPH_PIN_TTL_SECS", 14 * 24 * 3600).saturating_mul(1000),
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct WorktreePin {
    generation: String,
    /// Canonical checkout path, used only to drop pins whose worktree no longer exists.
    worktree: String,
    pinned_at_unix_ms: u64,
}

fn worktree_pin_path(repository_state: &Path, worktree: &Path) -> PathBuf {
    repository_state.join("pins").join(format!(
        "{}.json",
        digest_text(&worktree.to_string_lossy().replace('\\', "/"))
    ))
}

/// Records that `repository`'s checkout currently uses `generation`, so pruning keeps it while the
/// worktree exists. Best effort: a missing pin only means the generation may be rebuilt on demand.
fn record_worktree_pin(repository_state: &Path, repository: &Path, generation: &str) {
    let Ok(worktree) = repository.canonicalize() else {
        return;
    };
    let pin = WorktreePin {
        generation: generation.to_owned(),
        worktree: worktree.to_string_lossy().into_owned(),
        pinned_at_unix_ms: unix_time_ms(),
    };
    let path = worktree_pin_path(repository_state, &worktree);
    let Some(directory) = path.parent() else {
        return;
    };
    let Ok(bytes) = serde_json::to_vec(&pin) else {
        return;
    };
    if fs::create_dir_all(directory).is_err() {
        return;
    }
    if let Ok(mut temp) = tempfile::NamedTempFile::new_in(directory) {
        if std::io::Write::write_all(&mut temp, &bytes).is_ok() {
            let _ = temp.persist(path);
        }
    }
}

/// Generations protected by a live pin; expired or orphaned pins are deleted.
fn live_pinned_generations(
    repository_state: &Path,
    now_ms: u64,
    retention: &GenerationRetention,
) -> HashSet<String> {
    let mut pinned = HashSet::new();
    let Ok(entries) = fs::read_dir(repository_state.join("pins")) else {
        return pinned;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let pin = fs::read(&path)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<WorktreePin>(&bytes).ok());
        match pin {
            Some(pin)
                if now_ms.saturating_sub(pin.pinned_at_unix_ms) <= retention.pin_ttl_ms
                    && Path::new(&pin.worktree).is_dir() =>
            {
                pinned.insert(pin.generation);
            }
            _ => {
                let _ = fs::remove_file(path);
            }
        }
    }
    pinned
}

/// Caps generations outside reader grace, preferring the generation used by this writer,
/// then live worktree pins, then newer generations. Returns the number removed.
/// Failed removals are retried on the next prune.
fn prune_old_generations(
    repository_state: &Path,
    keep_generation: &str,
    retention: &GenerationRetention,
    now_ms: u64,
) -> usize {
    let generations = repository_state.join("generations");
    let Ok(entries) = fs::read_dir(&generations) else {
        return 0;
    };
    let pinned = live_pinned_generations(repository_state, now_ms, retention);
    let mut found: Vec<_> = entries
        .flatten()
        .filter_map(|entry| {
            let directory = entry.path();
            let manifest = read_generation_manifest(&directory).ok()?;
            if now_ms.saturating_sub(manifest.published_at_unix_ms) < retention.reader_grace_ms {
                return None;
            }
            Some((
                manifest.generation == keep_generation,
                pinned.contains(&manifest.generation),
                manifest.published_at_unix_ms,
                manifest.generation,
                directory,
            ))
        })
        .collect();
    found.sort_unstable();
    let excess = found.len().saturating_sub(retention.max_outside_grace);
    found
        .into_iter()
        .take(excess)
        .filter(|(_, _, _, _, directory)| fs::remove_dir_all(directory).is_ok())
        .count()
}

/// Called with the writer lock held, including when the current generation was reused.
fn maintain_published_generations(
    repository_state: &Path,
    state_dir: &Path,
    repository: &Path,
    keep_generation: &str,
) {
    record_worktree_pin(repository_state, repository, keep_generation);
    let removed = prune_old_generations(
        repository_state,
        keep_generation,
        &GenerationRetention::from_env(),
        unix_time_ms(),
    );
    if removed > 0 {
        sweep_part_store(&part_store_root(state_dir), PART_SWEEP_MIN_AGE);
    }
}

fn next_publication_time(generations: &Path) -> Result<u64, RetrievalError> {
    let now = unix_time_ms();
    let latest = match latest_generation_manifest(generations) {
        Ok(latest) => latest,
        Err(RetrievalError::IndexMigrationRequired) => None,
        Err(error) => return Err(error),
    };
    Ok(latest
        .map(|manifest| now.max(manifest.published_at_unix_ms.saturating_add(1)))
        .unwrap_or(now))
}

fn relationship_symbol(
    node: &Node,
    qualified_name: &str,
    repository_identity: &str,
) -> RelationshipSymbol {
    RelationshipSymbol {
        symbol_id: product_symbol_id_with_name(node, qualified_name, repository_identity),
        qualified_name: qualified_name.to_owned(),
        path: node.file_path.clone(),
        span: node_span(node),
    }
}

async fn canonical_name_from_database(
    database: &Database,
    node: &Node,
    nodes_by_id: &mut HashMap<String, Node>,
    namespace_by_file: &mut HashMap<String, Option<String>>,
) -> Result<String, RetrievalError> {
    if node.kind == NodeKind::File {
        return Ok(node.file_path.clone());
    }
    if node.kind == NodeKind::Namespace {
        return Ok(node.name.clone());
    }

    nodes_by_id
        .entry(node.id.clone())
        .or_insert_with(|| node.clone());
    let mut namespace = None;
    let mut containers = Vec::new();
    let mut parent_id = node.parent_id.clone();
    let mut visited = HashSet::new();
    while let Some(id) = parent_id.clone() {
        if !visited.insert(id.clone()) {
            return Err(RetrievalError::CorruptManifest);
        }
        if !nodes_by_id.contains_key(&id) {
            let Some(parent) = database.get_node_by_id(&id).await? else {
                break;
            };
            nodes_by_id.insert(id.clone(), parent);
        }
        let parent = nodes_by_id
            .get(&id)
            .ok_or(RetrievalError::CorruptManifest)?;
        match parent.kind {
            NodeKind::Namespace => namespace = Some(parent.name.clone()),
            NodeKind::Class
            | NodeKind::Interface
            | NodeKind::Impl
            | NodeKind::Struct
            | NodeKind::Record => {
                containers.push(parent.name.clone());
            }
            NodeKind::File => {
                break;
            }
            _ => {}
        }
        parent_id = parent.parent_id.clone();
    }

    if namespace.is_none() {
        if !namespace_by_file.contains_key(&node.file_path) {
            let mut namespaces: Vec<String> = database
                .get_nodes_by_file(&node.file_path)
                .await?
                .into_iter()
                .filter(|candidate| candidate.kind == NodeKind::Namespace)
                .map(|candidate| candidate.name)
                .collect();
            namespaces.sort_unstable();
            namespaces.dedup();
            let unique = (namespaces.len() == 1).then(|| namespaces.remove(0));
            namespace_by_file.insert(node.file_path.clone(), unique);
        }
        namespace = namespace_by_file
            .get(&node.file_path)
            .and_then(Clone::clone);
    }

    containers.reverse();
    let mut parts = Vec::new();
    if let Some(namespace) = namespace.filter(|value| !value.is_empty()) {
        parts.push(namespace);
    }
    // Match the in-memory `CanonicalNameIndex::name` so `find_persisted` and
    // `find` agree on Python qualified names (module-qualified), and so a
    // name read from `find` can drive `relationships`/`context` directly.
    let python_module = if parts.is_empty() && is_python_path(&node.file_path) {
        python_module_name(&node.file_path)
    } else {
        None
    };
    if let Some(module) = python_module {
        parts.push(module);
    }
    parts.extend(containers);
    parts.push(node.name.clone());
    Ok(parts.join("."))
}

struct CanonicalNameIndex<'a> {
    nodes_by_id: HashMap<&'a str, &'a Node>,
    parent_by_child: HashMap<&'a str, &'a str>,
    unique_namespace_by_file: HashMap<&'a str, &'a str>,
}

impl<'a> CanonicalNameIndex<'a> {
    fn new(nodes: &'a [Node], edges: &'a [Edge]) -> Self {
        let nodes_by_id = nodes.iter().map(|item| (item.id.as_str(), item)).collect();
        let parent_by_child = edges
            .iter()
            .filter(|edge| edge.kind == EdgeKind::Contains)
            .map(|edge| (edge.target.as_str(), edge.source.as_str()))
            .collect();
        let mut namespaces_by_file: HashMap<&str, Vec<&str>> = HashMap::new();
        for namespace in nodes
            .iter()
            .filter(|candidate| candidate.kind == NodeKind::Namespace)
        {
            namespaces_by_file
                .entry(namespace.file_path.as_str())
                .or_default()
                .push(namespace.name.as_str());
        }
        let unique_namespace_by_file = namespaces_by_file
            .into_iter()
            .filter_map(|(file, mut namespaces)| {
                namespaces.sort_unstable();
                namespaces.dedup();
                (namespaces.len() == 1).then(|| (file, namespaces[0]))
            })
            .collect();
        Self {
            nodes_by_id,
            parent_by_child,
            unique_namespace_by_file,
        }
    }

    fn name(&self, node: &Node) -> String {
        if node.kind == NodeKind::File {
            return node.file_path.clone();
        }
        if node.kind == NodeKind::Namespace {
            return node.name.clone();
        }

        let mut namespace = None;
        let mut containers = Vec::new();
        let mut current_id = node.id.as_str();
        while let Some(parent_id) = self.parent_by_child.get(current_id).copied() {
            let Some(parent) = self.nodes_by_id.get(parent_id).copied() else {
                break;
            };
            match parent.kind {
                NodeKind::Namespace => namespace = Some(parent.name.as_str()),
                NodeKind::Class
                | NodeKind::Interface
                | NodeKind::Impl
                | NodeKind::Struct
                | NodeKind::Record => {
                    containers.push(parent.name.as_str());
                }
                NodeKind::File => break,
                _ => {}
            }
            current_id = parent.id.as_str();
        }

        if namespace.is_none() {
            namespace = self
                .unique_namespace_by_file
                .get(node.file_path.as_str())
                .copied();
        }

        containers.reverse();
        let mut parts = Vec::new();
        let python_module = if namespace.is_none() && is_python_path(&node.file_path) {
            python_module_name(&node.file_path)
        } else {
            None
        };
        if let Some(namespace) = namespace.filter(|value| !value.is_empty()) {
            parts.push(namespace);
        }
        if let Some(module) = &python_module {
            parts.push(module.as_str());
        }
        parts.extend(containers);
        parts.push(node.name.as_str());
        parts.join(".")
    }

    fn containing_type(&self, node: &Node) -> Option<&'a Node> {
        let mut current_id = node.id.as_str();
        while let Some(parent_id) = self.parent_by_child.get(current_id).copied() {
            let parent = self.nodes_by_id.get(parent_id).copied()?;
            if matches!(
                parent.kind,
                NodeKind::Class | NodeKind::Interface | NodeKind::Struct | NodeKind::Record
            ) {
                return Some(parent);
            }
            current_id = parent.id.as_str();
        }
        None
    }
}

fn csharp_field_receiver_call_source<'a>(
    reference: &UnresolvedRef,
    target: &Node,
    nodes: &'a [Node],
    nodes_by_id: &HashMap<&str, &'a Node>,
    canonical_names: &CanonicalNameIndex<'a>,
) -> Option<&'a Node> {
    if reference.reference_kind != EdgeKind::Calls {
        return None;
    }
    let (receiver, method_name) = reference.reference_name.rsplit_once('.')?;
    if receiver.is_empty()
        || receiver.contains('.')
        || method_name != target.name
        || !receiver
            .chars()
            .all(|character| character == '_' || character.is_alphanumeric())
    {
        return None;
    }
    let source = nodes_by_id.get(reference.from_node_id.as_str()).copied()?;
    let source_owner = canonical_names.containing_type(source)?;
    let target_owner = canonical_names.containing_type(target)?;
    nodes
        .iter()
        .any(|candidate| {
            candidate.kind == NodeKind::Field
                && candidate.name == receiver
                && candidate.file_path == source.file_path
                && canonical_names
                    .containing_type(candidate)
                    .is_some_and(|owner| owner.id == source_owner.id)
                && csharp_field_signature_has_type(candidate, receiver, &target_owner.name)
        })
        .then_some(source)
}

fn csharp_field_signature_has_type(field: &Node, field_name: &str, type_name: &str) -> bool {
    let Some(signature) = field.signature.as_deref() else {
        return false;
    };
    let tokens: Vec<_> = signature
        .split(|character: char| {
            !(character.is_alphanumeric() || character == '_' || character == '.')
        })
        .filter(|token| !token.is_empty())
        .collect();
    let Some(field_position) = tokens.iter().position(|token| *token == field_name) else {
        return false;
    };
    tokens[..field_position]
        .iter()
        .any(|token| token.rsplit('.').next() == Some(type_name))
}

fn repository_identity(root: &Path, files: &[PathBuf]) -> String {
    if let Some(git_root) = find_git_root(root) {
        if let Some(origin) = read_git_origin(&git_root.join(".git")) {
            let subpath = relative_path(&git_root, root);
            return digest_text(&format!(
                "schema={SCHEMA_VERSION}\norigin={}\nsubpath={subpath}",
                normalize_git_origin(&origin)
            ));
        }
    }

    let mut relative_files: Vec<_> = files.iter().map(|path| relative_path(root, path)).collect();
    relative_files.sort_unstable();
    digest_text(&format!(
        "schema={SCHEMA_VERSION}\nunversioned_tree={}",
        relative_files.join("\n")
    ))
}

fn compiler_implementations(
    repository: &Path,
    qualified_interface_name: &str,
    max_results: usize,
    fidelity: bool,
) -> Result<SemanticWorkerResponse, RetrievalError> {
    run_semantic_worker(&SemanticWorkerRequest {
        protocol_version: CSHARP_SEMANTIC_PROTOCOL_VERSION,
        repository_path: repository,
        operation: "implementations",
        qualified_interface_name: Some(qualified_interface_name),
        qualified_target_name: None,
        max_results,
        max_output_bytes: MAX_SEMANTIC_WORKER_OUTPUT_BYTES,
        timeout_ms: 30_000,
        include_dispatch: false,
        implicit_usings: fidelity,
        report_rejected_calls: false,
        candidate_calls: false,
        enclosing_member_callers: false,
        qualified_target_names: None,
    })
}

fn compiler_callers(
    repository: &Path,
    qualified_method_name: &str,
    max_results: usize,
    fidelity: bool,
) -> Result<SemanticWorkerResponse, RetrievalError> {
    run_semantic_worker(&SemanticWorkerRequest {
        protocol_version: CSHARP_SEMANTIC_PROTOCOL_VERSION,
        repository_path: repository,
        operation: "callers",
        qualified_interface_name: None,
        qualified_target_name: Some(qualified_method_name),
        max_results,
        max_output_bytes: MAX_SEMANTIC_WORKER_OUTPUT_BYTES,
        timeout_ms: 30_000,
        include_dispatch: false,
        implicit_usings: fidelity,
        report_rejected_calls: fidelity,
        candidate_calls: fidelity,
        enclosing_member_callers: fidelity,
        qualified_target_names: None,
    })
}

/// One worker process answers every name in `qualified_method_names`; each per-name response is
/// what `compiler_callers` returns for that name alone. Dispatch callers are left out, as chain
/// links never asked for them.
fn compiler_callers_batch(
    repository: &Path,
    qualified_method_names: &[String],
    max_results: usize,
    fidelity: bool,
) -> Result<Vec<SemanticWorkerResponse>, RetrievalError> {
    let envelope = run_semantic_worker(&SemanticWorkerRequest {
        protocol_version: CSHARP_SEMANTIC_PROTOCOL_VERSION,
        repository_path: repository,
        operation: "callers",
        qualified_interface_name: None,
        qualified_target_name: None,
        max_results,
        max_output_bytes: MAX_BATCH_TARGET_OUTPUT_BYTES,
        timeout_ms: 30_000,
        include_dispatch: false,
        implicit_usings: fidelity,
        report_rejected_calls: fidelity,
        candidate_calls: fidelity,
        enclosing_member_callers: fidelity,
        qualified_target_names: Some(qualified_method_names),
    })?;
    Ok(envelope.targets)
}

fn compiler_callers_with_dispatch(
    repository: &Path,
    qualified_method_name: &str,
    max_results: usize,
    fidelity: bool,
) -> Result<SemanticWorkerResponse, RetrievalError> {
    run_semantic_worker(&SemanticWorkerRequest {
        protocol_version: CSHARP_SEMANTIC_PROTOCOL_VERSION,
        repository_path: repository,
        operation: "callers",
        qualified_interface_name: None,
        qualified_target_name: Some(qualified_method_name),
        max_results,
        max_output_bytes: MAX_SEMANTIC_WORKER_OUTPUT_BYTES,
        timeout_ms: 30_000,
        include_dispatch: true,
        implicit_usings: fidelity,
        report_rejected_calls: fidelity,
        candidate_calls: fidelity,
        enclosing_member_callers: fidelity,
        qualified_target_names: None,
    })
}

fn compiler_references(
    repository: &Path,
    qualified_type_name: &str,
    max_results: usize,
    fidelity: bool,
) -> Result<SemanticWorkerResponse, RetrievalError> {
    run_semantic_worker(&SemanticWorkerRequest {
        protocol_version: CSHARP_SEMANTIC_PROTOCOL_VERSION,
        repository_path: repository,
        operation: "references",
        qualified_interface_name: None,
        qualified_target_name: Some(qualified_type_name),
        max_results,
        max_output_bytes: MAX_SEMANTIC_WORKER_OUTPUT_BYTES,
        timeout_ms: 30_000,
        include_dispatch: false,
        implicit_usings: fidelity,
        report_rejected_calls: false,
        candidate_calls: false,
        enclosing_member_callers: false,
        qualified_target_names: None,
    })
}

type SemanticWorkerOutput = std::io::Result<(Vec<u8>, bool)>;

struct OwnedSemanticChild {
    child: std::process::Child,
    reader: Option<thread::JoinHandle<SemanticWorkerOutput>>,
}

impl Drop for OwnedSemanticChild {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
    }
}

/// Worker processes spawned, by repository path; tests count spawns per query.
#[cfg(test)]
pub(crate) static SEMANTIC_WORKER_SPAWNS: std::sync::Mutex<Vec<std::path::PathBuf>> =
    std::sync::Mutex::new(Vec::new());

#[cfg(test)]
pub(crate) fn worker_spawns_for(repository: &Path) -> usize {
    SEMANTIC_WORKER_SPAWNS
        .lock()
        .expect("spawn log")
        .iter()
        .filter(|path| path.as_path() == repository)
        .count()
}

#[cfg(test)]
fn record_worker_spawn(repository: &Path) {
    SEMANTIC_WORKER_SPAWNS
        .lock()
        .expect("spawn log")
        .push(repository.to_path_buf());
}

#[cfg(not(test))]
fn record_worker_spawn(_repository: &Path) {}

fn run_semantic_worker(
    request: &SemanticWorkerRequest<'_>,
) -> Result<SemanticWorkerResponse, RetrievalError> {
    RequestControl::check_current()?;
    let worker = semantic_worker_path().ok_or(RetrievalError::SemanticWorkerUnavailable)?;
    if !worker.is_file() {
        return Err(RetrievalError::SemanticWorkerUnavailable);
    }
    let mut serialized = serde_json::to_value(request)?;
    if let Some(control) = RequestControl::current() {
        let remaining_ms = control
            .deadline
            .saturating_duration_since(Instant::now())
            .as_millis();
        serialized["timeout_ms"] = serde_json::json!(remaining_ms.clamp(1, 30_000) as u64);
    }
    let mut request_bytes = serde_json::to_vec(&serialized)?;
    request_bytes.push(b'\n');
    RequestControl::check_current()?;
    record_worker_spawn(request.repository_path);
    let child = Command::new("dotnet")
        .arg(&worker)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|_| RetrievalError::SemanticWorkerUnavailable)?;
    let mut owned = OwnedSemanticChild {
        child,
        reader: None,
    };
    if let Some(mut stdin) = owned.child.stdin.take() {
        std::io::Write::write_all(&mut stdin, &request_bytes)
            .map_err(|_| RetrievalError::SemanticWorkerProtocol)?;
    } else {
        return Err(RetrievalError::SemanticWorkerProtocol);
    }
    let mut stdout = owned
        .child
        .stdout
        .take()
        .ok_or(RetrievalError::SemanticWorkerProtocol)?;
    owned.reader = Some(thread::spawn(move || {
        let mut bytes = Vec::new();
        let mut chunk = [0_u8; 8_192];
        let mut exceeded = false;
        loop {
            let count = std::io::Read::read(&mut stdout, &mut chunk)?;
            if count == 0 {
                break;
            }
            if bytes.len().saturating_add(count) <= MAX_SEMANTIC_WORKER_OUTPUT_BYTES {
                bytes.extend_from_slice(&chunk[..count]);
            } else {
                exceeded = true;
            }
        }
        Ok::<_, std::io::Error>((bytes, exceeded))
    }));
    let deadline = Instant::now() + Duration::from_secs(35);
    let status = loop {
        RequestControl::check_current()?;
        if let Some(status) = owned
            .child
            .try_wait()
            .map_err(|_| RetrievalError::SemanticWorkerProtocol)?
        {
            break status;
        }
        if Instant::now() >= deadline {
            return Err(RetrievalError::SemanticWorkerTimeout);
        }
        thread::sleep(Duration::from_millis(10));
    };
    let (output, exceeded) = owned
        .reader
        .take()
        .expect("worker reader was started")
        .join()
        .map_err(|_| RetrievalError::SemanticWorkerProtocol)?
        .map_err(|_| RetrievalError::SemanticWorkerProtocol)?;
    if !status.success() || exceeded {
        return Err(RetrievalError::SemanticWorkerProtocol);
    }
    let response: SemanticWorkerResponse =
        serde_json::from_slice(&output).map_err(|_| RetrievalError::SemanticWorkerProtocol)?;
    if let Some(names) = request.qualified_target_names {
        // A batch envelope carries no callers of its own; each target must be exactly its name's
        // single-target response, so every target is held to the single-target rules.
        let targets_ok = response.targets.len() == names.len()
            && names.iter().zip(&response.targets).all(|(name, target)| {
                let single = SemanticWorkerRequest {
                    qualified_target_name: Some(name.as_str()),
                    qualified_target_names: None,
                    ..*request
                };
                semantic_worker_response_is_valid(&single, target)
            });
        if !response.ok
            || response.protocol_version != CSHARP_SEMANTIC_PROTOCOL_VERSION
            || !targets_ok
        {
            return Err(RetrievalError::SemanticWorkerProtocol);
        }
    } else if !semantic_worker_response_is_valid(request, &response) {
        return Err(RetrievalError::SemanticWorkerProtocol);
    }
    RequestControl::check_current()?;
    Ok(response)
}

fn semantic_worker_response_is_valid(
    request: &SemanticWorkerRequest<'_>,
    response: &SemanticWorkerResponse,
) -> bool {
    response.ok
        && response.protocol_version == CSHARP_SEMANTIC_PROTOCOL_VERSION
        && semantic_response_matches_request(request, response)
        && response
            .implementations
            .iter()
            .all(|implementation| is_safe_relative_path(&implementation.relative_path))
        && response.callers.iter().all(|call| {
            is_safe_relative_path(&call.caller_relative_path)
                && is_safe_relative_path(&call.call_site_relative_path)
        })
        && response.references.iter().all(|reference| {
            is_safe_relative_path(&reference.source_relative_path)
                && is_safe_relative_path(&reference.reference_relative_path)
        })
}

fn semantic_response_matches_request(
    request: &SemanticWorkerRequest<'_>,
    response: &SemanticWorkerResponse,
) -> bool {
    if response.operation != request.operation {
        return false;
    }
    match request.operation {
        "implementations" => {
            response.qualified_interface_name.as_deref() == request.qualified_interface_name
                && response.qualified_target_name.is_none()
                && response.callers.is_empty()
                && response.references.is_empty()
                && response.implementations.iter().all(|implementation| {
                    implementation.resolution_kind == "compiler_resolved"
                        && implementation.confidence == "high"
                })
        }
        "callers" => {
            response.qualified_target_name.as_deref() == request.qualified_target_name
                && response.qualified_interface_name.is_none()
                && response.callers.iter().all(|call| {
                    Some(call.target_qualified_name.as_str()) == request.qualified_target_name
                        && call.resolution_kind == "compiler_resolved"
                        && (call.confidence == "high"
                            || (request.candidate_calls && call.confidence == "medium"))
                })
                && response.implementations.is_empty()
                && response.references.is_empty()
        }
        "references" => {
            response.qualified_target_name.as_deref() == request.qualified_target_name
                && response.qualified_interface_name.is_none()
                && response.implementations.is_empty()
                && response.callers.is_empty()
                && response.references.iter().all(|reference| {
                    Some(reference.target_qualified_name.as_str()) == request.qualified_target_name
                        && matches!(
                            reference.reference_kind.as_str(),
                            "constructs" | "references"
                        )
                        && reference.resolution_kind == "compiler_resolved"
                        && reference.confidence == "high"
                })
        }
        _ => false,
    }
}

fn is_safe_relative_path(value: &str) -> bool {
    let path = Path::new(value);
    let bytes = value.as_bytes();
    let has_windows_drive = bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':';
    !value.starts_with('/')
        && !value.starts_with('\\')
        && !has_windows_drive
        && !path.is_absolute()
        && path.components().all(|component| {
            matches!(
                component,
                std::path::Component::Normal(_) | std::path::Component::CurDir
            )
        })
}

fn semantic_worker_path() -> Option<PathBuf> {
    if let Some(path) = std::env::var_os("SYMBOLGRAPH_CSHARP_WORKER").map(PathBuf::from) {
        return path.is_file().then_some(path);
    }
    let mut candidates = Vec::new();
    if let Ok(executable) = std::env::current_exe() {
        if let Some(directory) = executable.parent() {
            candidates.push(directory.join("CSharpSemantic.Worker.dll"));
        }
    }
    let worker_root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../workers/csharp-semantic/CSharpSemantic.Worker/bin");
    candidates.push(worker_root.join("Debug/net10.0/CSharpSemantic.Worker.dll"));
    candidates.push(worker_root.join("Release/net10.0/CSharpSemantic.Worker.dll"));
    // Tests rebuild first: a Debug copy left over from an older worker source answers with a
    // stale protocol. The build is incremental, so an up-to-date copy costs one no-op build.
    #[cfg(test)]
    build_worker_for_tests();
    candidates.into_iter().find(|path| path.is_file())
}

/// Tests that need the compiler worker build it once per test process, so a fresh checkout or a
/// changed worker source runs the suite without a manual `dotnet build`. A missing SDK leaves an
/// existing build in use, or the worker unavailable, as before.
#[cfg(test)]
fn build_worker_for_tests() {
    static BUILT: std::sync::Once = std::sync::Once::new();
    BUILT.call_once(|| {
        let project = Path::new(env!("CARGO_MANIFEST_DIR")).join(
            "../../workers/csharp-semantic/CSharpSemantic.Worker/CSharpSemantic.Worker.csproj",
        );
        let status = std::process::Command::new("dotnet")
            .args(["build", "-c", "Debug", "-m:1", "-nologo", "-v", "q"])
            .arg(&project)
            .env("MSBUILDDISABLENODEREUSE", "1")
            .stdout(std::process::Stdio::null())
            .status();
        if !matches!(status, Ok(s) if s.success()) {
            eprintln!("could not build the C# worker; semantic tests will report it unavailable");
        }
    });
}

fn find_git_root(start: &Path) -> Option<PathBuf> {
    start
        .ancestors()
        .find(|candidate| candidate.join(".git").exists())
        .map(Path::to_path_buf)
}

fn resolve_git_dir(marker: &Path) -> Option<PathBuf> {
    if marker.is_dir() {
        return Some(marker.to_path_buf());
    }
    let marker_text = fs::read_to_string(marker).ok()?;
    let git_dir = marker_text.trim().strip_prefix("gitdir:")?.trim();
    let path = PathBuf::from(git_dir);
    Some(if path.is_absolute() {
        path
    } else {
        marker.parent()?.join(path)
    })
}

/// True when `git_root/.git` is a gitfile for a linked worktree (its admin dir has a
/// `commondir`), as opposed to a primary checkout or a submodule.
fn is_linked_worktree(git_root: &Path) -> bool {
    let marker = git_root.join(".git");
    marker.is_file()
        && resolve_git_dir(&marker).is_some_and(|git_dir| git_dir.join("commondir").is_file())
}

fn common_git_dir(marker: &Path) -> Option<PathBuf> {
    let git_dir = resolve_git_dir(marker)?;
    let common_dir_file = git_dir.join("commondir");
    if let Ok(common_dir) = fs::read_to_string(common_dir_file) {
        let path = PathBuf::from(common_dir.trim());
        return Some(if path.is_absolute() {
            path
        } else {
            git_dir.join(path)
        });
    }
    Some(git_dir)
}

fn read_git_origin(marker: &Path) -> Option<String> {
    let config = fs::read_to_string(common_git_dir(marker)?.join("config")).ok()?;
    let mut in_origin = false;
    for line in config.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with('[') {
            in_origin = trimmed.eq_ignore_ascii_case("[remote \"origin\"]");
            continue;
        }
        if in_origin {
            if let Some((key, value)) = trimmed.split_once('=') {
                if key.trim().eq_ignore_ascii_case("url") {
                    return Some(value.trim().to_owned());
                }
            }
        }
    }
    None
}

fn normalize_git_origin(origin: &str) -> String {
    let mut normalized = origin.trim().replace('\\', "/");
    for prefix in ["https://", "http://", "ssh://"] {
        if let Some(value) = normalized.strip_prefix(prefix) {
            normalized = value.to_owned();
            break;
        }
    }
    if let Some(value) = normalized.strip_prefix("git@") {
        normalized = value.replacen(':', "/", 1);
    }
    normalized = normalized.trim_end_matches('/').to_owned();
    if let Some(value) = normalized.strip_suffix(".git") {
        normalized = value.to_owned();
    }
    normalized.to_lowercase()
}

fn git_state_marker(root: &Path) -> String {
    let Some(git_root) = find_git_root(root) else {
        return "unversioned".to_owned();
    };
    // Only the indexed root's own git state counts. Walking ancestors would
    // fold an enclosing checkout's HEAD into the generation: an unversioned
    // snapshot (fixture, extracted subtree) inside a busy repo then
    // invalidates its index on every unrelated commit, even though every
    // source file's content is already hashed into the generation.
    if git_root != root {
        return "unversioned".to_owned();
    }
    let marker = git_root.join(".git");
    let Some(git_dir) = resolve_git_dir(&marker) else {
        return "unreadable".to_owned();
    };
    let head = fs::read_to_string(git_dir.join("HEAD"))
        .unwrap_or_else(|_| "unknown".to_owned())
        .trim()
        .to_owned();
    let commit = head
        .strip_prefix("ref:")
        .map(str::trim)
        .and_then(|reference| {
            fs::read_to_string(git_dir.join(reference))
                .or_else(|_| {
                    let common = common_git_dir(&marker).ok_or(std::io::ErrorKind::NotFound)?;
                    fs::read_to_string(common.join(reference))
                })
                .ok()
        })
        .map(|value| value.trim().to_owned())
        .unwrap_or_else(|| head.clone());
    format!("head={head};commit={commit}")
}

fn discover_source_files(root: &Path) -> Discovery {
    struct BatchCollector {
        files: Vec<PathBuf>,
        errors: usize,
        shared: Arc<std::sync::Mutex<(Vec<PathBuf>, usize)>>,
    }

    impl Drop for BatchCollector {
        fn drop(&mut self) {
            if self.files.is_empty() && self.errors == 0 {
                return;
            }
            let mut guard = self.shared.lock().unwrap_or_else(|e| e.into_inner());
            guard.0.append(&mut self.files);
            guard.1 = guard.1.saturating_add(self.errors);
        }
    }

    let shared = Arc::new(std::sync::Mutex::new((Vec::new(), 0_usize)));
    let shared_for_walk = Arc::clone(&shared);
    // Build-machine directories are pruned exactly by name so dependency
    // trees never enter traversal even outside a git checkout; everything
    // else honors hidden, .gitignore, and .git/info/exclude rules.
    WalkBuilder::new(root)
        .follow_links(false)
        .require_git(false)
        .filter_entry(|entry| {
            entry.depth() == 0
                || !matches!(entry.file_name().to_str(), Some("target" | "node_modules"))
        })
        .build_parallel()
        .run(|| {
            let mut batch = BatchCollector {
                files: Vec::new(),
                errors: 0,
                shared: Arc::clone(&shared_for_walk),
            };
            Box::new(move |result| {
                let entry = match result {
                    Ok(entry) => entry,
                    Err(_) => {
                        batch.errors = batch.errors.saturating_add(1);
                        return WalkState::Continue;
                    }
                };
                if entry
                    .file_type()
                    .is_some_and(|file_type| file_type.is_file())
                    && matches!(
                        entry
                            .path()
                            .extension()
                            .and_then(|extension| extension.to_str()),
                        Some("cs" | "py" | "rs")
                    )
                {
                    batch.files.push(entry.into_path());
                }
                WalkState::Continue
            })
        });
    let (mut files, discovery_errors) = Arc::try_unwrap(shared)
        .map(|mutex| mutex.into_inner().unwrap_or_else(|e| e.into_inner()))
        .unwrap_or_else(|arc| {
            let mut guard = arc.lock().unwrap_or_else(|e| e.into_inner());
            (std::mem::take(&mut guard.0), guard.1)
        });
    files.sort();
    let mut warnings = Vec::new();
    if files.len() > MAX_SOURCE_FILES {
        files.truncate(MAX_SOURCE_FILES);
        push_warning(&mut warnings, "source_file_limit_reached".to_owned());
    }
    if discovery_errors > 0 {
        push_warning(
            &mut warnings,
            format!("source_discovery_errors:{discovery_errors}"),
        );
    }
    Discovery { files, warnings }
}

/// The worker reports a target it did not compile as a diagnostic with this id.
fn worker_target_not_compiled(diagnostics: &[serde_json::Value]) -> bool {
    diagnostics.iter().any(|diagnostic| {
        diagnostic.get("id").and_then(serde_json::Value::as_str) == Some("WORKER_TARGET_NOT_FOUND")
    })
}

fn push_warning(warnings: &mut Vec<String>, warning: String) {
    if warnings.len() < MAX_WARNINGS.saturating_sub(1) {
        warnings.push(warning);
    } else if warnings.len() == MAX_WARNINGS.saturating_sub(1) {
        warnings.push("additional_warnings_omitted".to_owned());
    }
}

fn is_test_path(path: &str) -> bool {
    let normalized = path.replace('\\', "/");
    if normalized
        .split('/')
        .any(|part| part.eq_ignore_ascii_case("tests") || part.eq_ignore_ascii_case("test"))
    {
        return true;
    }
    if normalized.to_lowercase().ends_with("tests.cs") {
        return true;
    }
    let file = normalized.rsplit('/').next().unwrap_or("");
    if let Some(stem) = file.to_lowercase().strip_suffix(".py") {
        stem.starts_with("test_") || stem.ends_with("_test")
    } else {
        false
    }
}

fn is_python_path(path: &str) -> bool {
    path.to_ascii_lowercase().ends_with(".py")
}

fn is_rust_path(path: &str) -> bool {
    path.to_ascii_lowercase().ends_with(".rs")
}

/// Rewrites Rust `::` separators to the product's dotted convention at the
/// extraction seam so lookup/resolution shares the C#/Python shape. Node IDs
/// hash path/kind/name/line, so they are unchanged.
fn normalize_rust_separators(mut result: ExtractionResult) -> ExtractionResult {
    for node in &mut result.nodes {
        if node.qualified_name.contains("::") {
            node.qualified_name = node.qualified_name.replace("::", ".");
        }
    }
    for reference in &mut result.unresolved_refs {
        if reference.reference_name.contains("::") {
            reference.reference_name = reference.reference_name.replace("::", ".");
        }
    }
    result
}

fn language_label_for_path(path: &str) -> &'static str {
    if is_python_path(path) {
        "python"
    } else if is_rust_path(path) {
        "rust"
    } else {
        "csharp"
    }
}

fn extractor_version_for_path(path: &str) -> &'static str {
    if is_python_path(path) {
        PYTHON_EXTRACTOR_VERSION
    } else if is_rust_path(path) {
        RUST_EXTRACTOR_VERSION
    } else {
        CSHARP_EXTRACTOR_VERSION
    }
}

fn extractor_versions_in_use(file_parts: &[FilePart]) -> Vec<String> {
    let mut versions = BTreeSet::new();
    for part in file_parts {
        if part.status == "indexed" {
            versions.insert(extractor_version_for_path(&part.path));
        }
    }
    versions.into_iter().map(str::to_owned).collect()
}

fn python_module_name(file_path: &str) -> Option<String> {
    let dotted = file_path.replace(['\\', '/'], ".");
    let lower = dotted.to_ascii_lowercase();
    let module = lower.strip_suffix(".py")?;
    if module.is_empty() {
        return None;
    }
    Some(dotted[..dotted.len() - 3].to_owned())
}

fn candidate_for_node(
    node: Node,
    path: String,
    qualified_name: String,
    query: &str,
) -> Option<Candidate> {
    let query_lower = normalize_query(query);
    let name_lower = node.name.to_lowercase();
    let qualified_lower = qualified_name.to_lowercase();
    let exact_name = u16::from(name_lower == query_lower) * 1_000;
    let qualified_name_suffix =
        u16::from(qualified_lower.ends_with(&format!(".{query_lower}"))) * 800;
    let text_contains =
        u16::from(name_lower.contains(&query_lower) || qualified_lower.contains(&query_lower))
            * 200;
    let total_score = exact_name + qualified_name_suffix + text_contains;
    if total_score == 0 {
        return None;
    }
    let match_reason = if exact_name > 0 {
        "exact_name"
    } else if qualified_name_suffix > 0 {
        "qualified_name_suffix"
    } else {
        "text_contains"
    };
    Some(Candidate {
        node,
        qualified_name,
        path,
        score: ScoreComponents {
            exact_name,
            qualified_name_suffix,
            text_contains,
        },
        total_score,
        match_reason,
        rank: None,
    })
}

/// FR-016: Demote same-class members below type definition + constructors.
///
/// When the query is a bare type name (single identifier, no dots or colons)
/// and the ranked window contains a type-definition node whose `name` equals
/// the query, this function:
///   1. Keeps type-definition matches and their exact-name constructors at
///      the front (in their current relative order).
///   2. Pushes same-class, non-same-name member nodes to the bottom
///      (stable-sorted by qualified_name, path, start_line).
///   3. Leaves all other candidates in their original positions.
///
/// This prevents properties, methods, or fields from the class body from
/// outranking the class definition when searching for a bare type name.
/// Coverage tie-break for broad discovery queries: equal-score candidates
/// are emitted round-robin by namespace so the limited result head covers
/// distinct namespaces before repeating one. Only text_contains runs are
/// diversified; exact-name and indexed-relevance runs keep the ranker
/// order because their signals are already precise.
fn diversify_namespace_ties(candidates: Vec<Candidate>) -> Vec<Candidate> {
    let mut result = Vec::with_capacity(candidates.len());
    let mut run: Vec<Candidate> = Vec::new();
    for candidate in candidates {
        if let Some(previous) = run.first() {
            if previous.total_score != candidate.total_score {
                diversify_run_by_namespace(&mut run, &mut result);
                run.clear();
            }
        }
        run.push(candidate);
    }
    diversify_run_by_namespace(&mut run, &mut result);
    result
}

fn diversify_run_by_namespace(run: &mut Vec<Candidate>, result: &mut Vec<Candidate>) {
    if run.len() <= 1
        || run
            .iter()
            .any(|candidate| candidate.match_reason != "text_contains")
    {
        result.append(run);
        return;
    }
    let namespace_of = |candidate: &Candidate| -> String {
        match candidate.qualified_name.rsplit_once('.') {
            Some((namespace, _)) => namespace.to_owned(),
            None => String::new(),
        }
    };
    let mut buckets: Vec<(String, Vec<Candidate>)> = Vec::new();
    for candidate in run.drain(..) {
        let namespace = namespace_of(&candidate);
        match buckets.iter_mut().find(|(name, _)| *name == namespace) {
            Some((_, bucket)) => bucket.push(candidate),
            None => buckets.push((namespace, vec![candidate])),
        }
    }
    loop {
        let mut emitted = false;
        for (_, bucket) in buckets.iter_mut() {
            if !bucket.is_empty() {
                result.push(bucket.remove(0));
                emitted = true;
            }
        }
        if !emitted {
            break;
        }
    }
}

fn demote_same_class_members(candidates: Vec<Candidate>) -> Vec<Candidate> {
    let query = candidates
        .first()
        .map(|c| &c.node.name)
        .cloned()
        .unwrap_or_default();
    let is_bare_type_name = !query.contains(|c: char| c == '.' || c == ':' || c.is_whitespace());
    if !is_bare_type_name {
        return candidates;
    }

    let type_definition_kinds: HashSet<NodeKind> = [
        NodeKind::Class,
        NodeKind::Struct,
        NodeKind::Interface,
        NodeKind::Enum,
        NodeKind::Record,
        NodeKind::CaseClass,
        NodeKind::DataClass,
        NodeKind::SealedClass,
    ]
    .into_iter()
    .collect();

    let type_def_candidates: Vec<&Candidate> = candidates
        .iter()
        .filter(|c| {
            c.node.kind == NodeKind::Class
                || c.node.kind == NodeKind::Struct
                || c.node.kind == NodeKind::Interface
                || c.node.kind == NodeKind::Enum
                || c.node.kind == NodeKind::Record
                || c.node.kind == NodeKind::CaseClass
                || c.node.kind == NodeKind::DataClass
                || c.node.kind == NodeKind::SealedClass
        })
        .filter(|c| c.node.name == query)
        .collect();

    if type_def_candidates.is_empty() {
        return candidates;
    }

    let type_def_qualified_prefixes: Vec<String> = type_def_candidates
        .iter()
        .map(|c| format!("{}.", c.qualified_name))
        .collect();

    let mut keep_top = Vec::new();
    let mut keep_other = Vec::new();
    let mut demote = Vec::new();

    for candidate in candidates {
        let name_is_query = candidate.node.name == query;
        let is_type_def =
            type_definition_kinds.contains(&candidate.node.kind) && candidate.node.name == query;
        let is_constructor_same_name =
            candidate.node.kind == NodeKind::Constructor && name_is_query;
        let is_same_class_member = type_def_qualified_prefixes
            .iter()
            .any(|prefix| candidate.qualified_name.starts_with(prefix));

        if is_type_def || is_constructor_same_name {
            keep_top.push(candidate);
        } else if is_same_class_member && !name_is_query {
            demote.push(candidate);
        } else {
            keep_other.push(candidate);
        }
    }

    // Build final ordered result: keep_top first, then keep_other, then demote.
    let mut result = Vec::with_capacity(keep_top.len() + keep_other.len() + demote.len());
    result.append(&mut keep_top);
    result.append(&mut keep_other);
    result.append(&mut demote);
    result
}

/// Builds a candidate for a node already ranked by the shared indexed
/// pipeline ([`tokensave::ranked_node_search`]).
///
/// Literal evidence (exact name, qualified suffix, substring) is still
/// reported through `score_components` for provenance, but it no longer
/// rejects the node: relevance-ranked hits without literal text evidence
fn candidate_from_ranked(node: Node, qualified_name: String, query: &str) -> Candidate {
    let query_lower = normalize_query(query);
    let name_lower = node.name.to_lowercase();
    let qualified_lower = qualified_name.to_lowercase();
    let exact_name = u16::from(name_lower == query_lower) * 1_000;
    // Suffix evidence uses the canonical dotted form of the query so that
    // control-style (`::`) and dotted lookups both match the canonical
    // qualified names the product reports.
    let target_lower = canonical_qualified_identifier(query).to_lowercase();
    let qualified_name_suffix = u16::from(
        qualified_lower == target_lower || qualified_lower.ends_with(&format!(".{target_lower}")),
    ) * 800;
    let text_contains =
        u16::from(name_lower.contains(&query_lower) || qualified_lower.contains(&query_lower))
            * 200;
    let total_score = exact_name + qualified_name_suffix + text_contains;
    let match_reason = if exact_name > 0 {
        "exact_name"
    } else if qualified_name_suffix > 0 {
        "qualified_name_suffix"
    } else if text_contains > 0 {
        "text_contains"
    } else {
        "indexed_relevance"
    };
    let path = node.file_path.clone();
    Candidate {
        node,
        qualified_name,
        path,
        score: ScoreComponents {
            exact_name,
            qualified_name_suffix,
            text_contains,
        },
        total_score,
        match_reason,
        rank: None,
    }
}

fn to_find_result_ref(candidate: &Candidate, repository_identity: &str) -> FindResult {
    let symbol_id = product_symbol_id_with_name(
        &candidate.node,
        &candidate.qualified_name,
        repository_identity,
    );
    FindResult {
        symbol_id,
        name: candidate.node.name.clone(),
        qualified_name: candidate.qualified_name.clone(),
        signature: candidate.node.signature.clone(),
        kind: format!("{:?}", candidate.node.kind).to_lowercase(),
        path: candidate.path.clone(),
        span: node_span(&candidate.node),
        language: language_label_for_path(&candidate.node.file_path),
        match_reason: candidate.match_reason,
        score_components: candidate.score.clone(),
    }
}

fn to_find_result(candidate: Candidate, repository_identity: &str) -> FindResult {
    let symbol_id = product_symbol_id_with_name(
        &candidate.node,
        &candidate.qualified_name,
        repository_identity,
    );
    let span = node_span(&candidate.node);
    FindResult {
        symbol_id,
        name: candidate.node.name,
        qualified_name: candidate.qualified_name,
        signature: candidate.node.signature,
        kind: format!("{:?}", candidate.node.kind).to_lowercase(),
        path: candidate.path,
        span,
        language: language_label_for_path(&candidate.node.file_path),
        match_reason: candidate.match_reason,
        score_components: candidate.score,
    }
}

fn product_symbol_id_with_name(
    node: &Node,
    qualified_name: &str,
    repository_identity: &str,
) -> String {
    digest_text(&format!(
        "schema={SCHEMA_VERSION}\nrepository={repository_identity}\nlanguage=csharp\npath={}\nqualified_name={}\nkind={:?}\nsignature={}",
        node.file_path,
        qualified_name,
        node.kind,
        node.signature.as_deref().unwrap_or_default()
    ))
}

fn node_span(node: &Node) -> SourceSpan {
    SourceSpan {
        start_line: node.start_line.saturating_add(1),
        start_column: node.start_column.saturating_add(1),
        end_line: node.end_line.saturating_add(1),
        end_column: node.end_column.saturating_add(1),
    }
}

fn relative_path(root: &Path, path: &Path) -> String {
    path.strip_prefix(root)
        .unwrap_or(path)
        .to_string_lossy()
        .replace('\\', "/")
}

fn digest_text(value: &str) -> String {
    hex::encode(Sha256::digest(value.as_bytes()))
}

fn sha256_file(path: &Path) -> Result<String, RetrievalError> {
    #[cfg(test)]
    QUERY_DATABASE_DIGEST_CALLS.with(|calls| calls.set(calls.get() + 1));

    let mut file = File::open(path).map_err(|source| RetrievalError::StateIo {
        operation: "open_generation_database_for_digest",
        source,
    })?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0_u8; 1024 * 1024];
    loop {
        let count = file
            .read(&mut buffer)
            .map_err(|source| RetrievalError::StateIo {
                operation: "read_generation_database_for_digest",
                source,
            })?;
        if count == 0 {
            break;
        }
        hasher.update(&buffer[..count]);
    }
    Ok(hex::encode(hasher.finalize()))
}

/// SHA-256 of a generation database. Inside a request-scoped memo (ADR 0017) each database file is
/// hashed once per request; outside a scope every call hashes the file.
fn generation_database_digest(database_path: &Path) -> Result<String, RetrievalError> {
    let pinned = GENERATION_MEMO
        .try_with(|memo| {
            memo.borrow()
                .database_digests
                .iter()
                .find(|(path, _)| path.as_path() == database_path)
                .map(|(_, digest)| digest.clone())
        })
        .ok()
        .flatten();
    if let Some(digest) = pinned {
        return Ok(digest);
    }
    let digest = sha256_file(database_path)?;
    let _ = GENERATION_MEMO.try_with(|memo| {
        memo.borrow_mut()
            .database_digests
            .push((database_path.to_path_buf(), digest.clone()))
    });
    Ok(digest)
}

fn normalize_query(value: &str) -> String {
    value.trim().to_lowercase()
}

fn elapsed_ms(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

fn unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| u64::try_from(duration.as_millis()).ok())
        .unwrap_or(0)
}

/// Materializes the `files` table (path/content_hash/size/mtime/node_count/kind)
/// that tokensave's index/sync populates but the publish path previously omitted.
fn file_parts_to_records(parts: &[FilePart]) -> Vec<FileRecord> {
    let indexed_at = i64::try_from(unix_time_ms()).unwrap_or(0);
    parts
        .iter()
        .filter(|part| part.status == "indexed")
        .map(|part| FileRecord {
            path: part.path.clone(),
            content_hash: part.content_sha256.clone().unwrap_or_default(),
            size: part.size.unwrap_or(0),
            modified_at: 0,
            indexed_at,
            node_count: u32::try_from(part.nodes.len()).unwrap_or(u32::MAX),
            kind: FileKind::Code,
        })
        .collect()
}

/// Builds executable-body FTS documents (function/method bodies) from each
/// indexed file's source, mirroring tokensave's `build_executable_body_documents`.
/// Powers the body-search supplement of `ContextBuilder`/`ranked_node_search`.
fn build_executable_body_documents_for_file(
    relative_path: &str,
    source: &str,
    nodes: &[Node],
) -> Vec<ExecutableBodyDocument> {
    if nodes.is_empty() {
        return Vec::new();
    }
    let lines: Vec<&str> = source.lines().collect();
    let mut documents = Vec::new();
    for node in nodes {
        if !matches!(
            node.kind,
            NodeKind::Function
                | NodeKind::Method
                | NodeKind::SingletonMethod
                | NodeKind::StructMethod
                | NodeKind::Constructor
                | NodeKind::AbstractMethod
                | NodeKind::Procedure
                | NodeKind::ArrowFunction
        ) {
            continue;
        }
        let start = usize::try_from(node.start_line).unwrap_or(0);
        let end = usize::try_from(node.end_line)
            .map(|line| line.saturating_add(1).min(lines.len()))
            .unwrap_or(lines.len());
        if start < end {
            documents.push(ExecutableBodyDocument {
                node_id: node.id.clone(),
                file_path: relative_path.to_owned(),
                body: lines[start..end].join("\n"),
            });
        }
    }
    documents
}

fn build_executable_body_documents(
    repository: &Path,
    parts: &[FilePart],
) -> Vec<ExecutableBodyDocument> {
    let mut documents = Vec::new();
    for part in parts {
        if part.status != "indexed" || part.nodes.is_empty() {
            continue;
        }
        let Ok(source) = fs::read_to_string(repository.join(&part.path)) else {
            continue;
        };
        documents.extend(build_executable_body_documents_for_file(
            &part.path,
            &source,
            &part.nodes,
        ));
    }
    documents
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::io::Write;
    use tokensave::types::Visibility;

    pub(crate) fn test_node(id: &str, name: &str, qualified_name: &str) -> Node {
        Node {
            id: id.to_owned(),
            kind: NodeKind::Class,
            name: name.to_owned(),
            qualified_name: qualified_name.to_owned(),
            file_path: "src/x.cs".to_owned(),
            start_line: 1,
            attrs_start_line: 1,
            end_line: 2,
            start_column: 1,
            end_column: 1,
            signature: None,
            docstring: None,
            visibility: Visibility::Pub,
            is_async: false,
            branches: 0,
            loops: 0,
            returns: 0,
            max_nesting: 0,
            unsafe_blocks: 0,
            unchecked_calls: 0,
            assertions: 0,
            cognitive_complexity: 0,
            distinct_operators: 0,
            distinct_operands: 0,
            total_operators: 0,
            total_operands: 0,
            updated_at: 0,
            parent_id: None,
        }
    }

    #[test]
    fn diversify_namespace_ties_interleaves_equal_score_namespaces() {
        let make = |id: &str, qualified_name: &str| {
            let name = qualified_name.rsplit('.').next().unwrap().to_owned();
            let node = test_node(id, &name, qualified_name);
            candidate_for_node(
                node,
                "src/x.cs".to_owned(),
                qualified_name.to_owned(),
                "Support",
            )
            .expect("tie candidate")
        };
        let candidates = vec![
            make("1", "App.contracts.SupportSubmission"),
            make("2", "App.contracts.SupportReceipt"),
            make("3", "App.models.SupportBundle"),
            make("4", "Services.SupportBundleService"),
            make("5", "Services.SupportBundleRedactor"),
            make("6", "App.contracts.SupportDispositionEvent"),
        ];
        let names: Vec<String> = diversify_namespace_ties(candidates)
            .into_iter()
            .map(|candidate| candidate.qualified_name)
            .collect();
        assert_eq!(
            names[..3].to_vec(),
            vec![
                "App.contracts.SupportSubmission".to_owned(),
                "App.models.SupportBundle".to_owned(),
                "Services.SupportBundleService".to_owned(),
            ]
        );
        assert_eq!(
            names[4],
            "Services.SupportBundleRedactor".to_owned(),
            "second Services symbol surfaces within the round-robin"
        );
    }

    #[test]
    fn diversify_namespace_ties_preserves_exact_and_relevance_runs() {
        let make_exact = |id: &str, qualified_name: &str| {
            let name = qualified_name.rsplit('.').next().unwrap().to_owned();
            let node = test_node(id, &name, qualified_name);
            candidate_for_node(
                node,
                "src/x.cs".to_owned(),
                qualified_name.to_owned(),
                &name,
            )
            .expect("exact candidate")
        };
        let make_relevance = |id: &str, qualified_name: &str| Candidate {
            node: test_node(
                id,
                qualified_name.rsplit('.').next().unwrap(),
                qualified_name,
            ),
            qualified_name: qualified_name.to_owned(),
            path: "src/x.cs".to_owned(),
            score: ScoreComponents {
                exact_name: 0,
                qualified_name_suffix: 0,
                text_contains: 0,
            },
            total_score: 100,
            match_reason: "indexed_relevance",
            rank: None,
        };
        let candidates = vec![
            make_exact("1", "Services.SupportBundleService.Dispose"),
            make_exact("2", "Services.ProcessLogger.Dispose"),
            make_relevance("3", "App.alpha"),
            make_relevance("4", "App.beta"),
        ];
        let names: Vec<String> = diversify_namespace_ties(candidates)
            .into_iter()
            .map(|candidate| candidate.qualified_name)
            .collect();
        assert_eq!(
            names,
            vec![
                "Services.SupportBundleService.Dispose".to_owned(),
                "Services.ProcessLogger.Dispose".to_owned(),
                "App.alpha".to_owned(),
                "App.beta".to_owned(),
            ],
            "exact-name and relevance runs keep the ranker order"
        );
    }

    #[test]
    fn impact_ambiguity_is_structured_even_when_warnings_are_saturated() {
        let mut warnings = Vec::new();
        for index in 0..MAX_WARNINGS {
            push_warning(&mut warnings, format!("fixture_warning_{index}"));
        }
        assert_eq!(warnings.len(), MAX_WARNINGS);
        assert!(!warnings
            .iter()
            .any(|warning| warning == "ambiguous_symbol_identity"));

        let result = require_unique_impact_target(RelationshipTargetResolution::Ambiguous);
        assert!(matches!(result, Err(RetrievalError::AmbiguousSymbol)));
    }

    #[test]
    fn impact_preserves_relationship_truncation_reason() {
        assert_eq!(
            impact_truncation_reason(true, Some("response_bytes"), 12, 128),
            Some("response_bytes".to_owned())
        );
        assert_eq!(
            impact_truncation_reason(false, None, 12, 10),
            Some("result_limit".to_owned())
        );
        assert_eq!(
            impact_truncation_reason(true, None, 12, 128),
            Some("upstream_relationships".to_owned())
        );
    }

    #[tokio::test]
    async fn published_generation_reopens_and_detects_stale_source() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        fs::write(
            repository.join("Widget.cs"),
            "namespace Synthetic; public sealed class Widget {}",
        )
        .expect("source content");

        let index = publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("published generation");
        assert!(index.published);

        let status_request = StatusRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        };
        let status = repo_status(&status_request).await.expect("ready status");
        assert!(status.ready);
        assert!(!status.stale);
        assert_eq!(status.index.as_ref(), Some(&index.index));

        let response = find_persisted(
            &FindRequest {
                repository: repository.clone(),
                query: "Widget".to_owned(),
                limit: 10,
                max_bytes: 8_192,
            },
            &state_dir,
        )
        .await
        .expect("persisted query");
        assert_eq!(response.index, index.index);
        assert_eq!(response.timing.extraction_ms, 0);
        assert!(response
            .results
            .iter()
            .any(|result| result.name == "Widget"));

        fs::write(
            repository.join("Widget.cs"),
            "namespace Synthetic; public sealed class Widget { public int Value { get; } }",
        )
        .expect("changed source content");
        let stale = repo_status(&status_request).await.expect("stale status");
        assert!(!stale.ready);
        assert!(stale.stale);
        let error = find_persisted(
            &FindRequest {
                repository: repository.clone(),
                query: "Widget".to_owned(),
                limit: 10,
                max_bytes: 8_192,
            },
            &state_dir,
        )
        .await
        .expect_err("stale generation must not be queried");
        assert!(matches!(error, RetrievalError::StaleIndex));
    }
    #[tokio::test]
    async fn persisted_query_validates_freshness_once() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        fs::write(
            repository.join("Widget.cs"),
            "namespace Synthetic; public sealed class Widget {}",
        )
        .expect("source content");
        publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("published generation");

        QUERY_FINGERPRINT_CALLS.with(|calls| calls.set(0));
        QUERY_DATABASE_DIGEST_CALLS.with(|calls| calls.set(0));
        find_persisted(
            &FindRequest {
                repository,
                query: "Widget".to_owned(),
                limit: 10,
                max_bytes: 8_192,
            },
            &state_dir,
        )
        .await
        .expect("persisted query");

        QUERY_FINGERPRINT_CALLS.with(|calls| assert_eq!(calls.get(), 1));
        QUERY_DATABASE_DIGEST_CALLS.with(|calls| assert_eq!(calls.get(), 1));
    }

    #[tokio::test]
    async fn composed_context_fingerprints_and_validates_generation_once() {
        let temp = tempfile::tempdir().expect("temp directory");
        let (repository, state_dir) = publish_csharp_repository(
            &temp,
            &[
                ("Widget.cs", "namespace Synthetic\n{\n    public sealed class Widget { public void Execute() { } }\n}\n"),
                ("Caller.cs", "namespace Synthetic\n{\n    public sealed class Caller { public void Invoke() { Widget.Execute(); } }\n}\n"),
                ("tests/WidgetTests.cs", "using Synthetic;\nnamespace Synthetic.Tests\n{\n    public sealed class WidgetTests { public void Execute_calls_widget() { Widget.Execute(); } }\n}\n"),
            ],
        )
        .await;
        let request = ContextRequest {
            repository,
            question: "What calls Synthetic.Widget.Execute, which tests exercise it, and what impact does it have?".to_owned(),
            limit: 10,
            max_bytes: 16_384,
            detail: ContextDetail::Compact,
        };
        for profile in [
            RetrievalProfile::baseline(),
            RetrievalProfile::shipped_default(),
        ] {
            QUERY_FINGERPRINT_CALLS.with(|calls| calls.set(0));
            QUERY_DATABASE_DIGEST_CALLS.with(|calls| calls.set(0));
            let response = context_persisted_with_profile(&request, &state_dir, &profile)
                .await
                .expect("composed persisted context");
            let operations: Vec<&str> = response.plan.iter().map(|step| step.operation).collect();
            assert!(operations.contains(&"code_relationships"));
            assert!(operations.contains(&"code_tests"));
            assert!(operations.contains(&"code_impact"));
            QUERY_FINGERPRINT_CALLS.with(|calls| {
                assert!(
                    calls.get() <= 2,
                    "fingerprints per composed request (pin + end re-check)"
                );
            });
            QUERY_DATABASE_DIGEST_CALLS.with(|calls| {
                assert!(
                    calls.get() <= 1,
                    "at most one database digest per composed request, got {}",
                    calls.get()
                );
            });
        }
    }

    // T005/T006 — persisted relevance and qualified-lookup regressions.

    pub(crate) async fn publish_csharp_repository(
        temp: &tempfile::TempDir,
        files: &[(&str, &str)],
    ) -> (std::path::PathBuf, std::path::PathBuf) {
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        for (name, content) in files {
            let target = repository.join(name);
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent).expect("fixture parent directory");
            }
            fs::write(target, content).expect("source content");
        }
        publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("published generation");
        (repository, state_dir)
    }

    #[tokio::test]
    async fn default_profile_finds_identifier_prefix_definitions_behind_many_substring_matches() {
        // `find Support` on the reference corpus returned only lowercase
        // `supports_*` members. The name-substring supplement read an unordered LIMIT of the many
        // `*support*` names, so `Support*` classes never entered the window.
        let temp = tempfile::tempdir().expect("temp directory");
        // Mid-name (`upload_support_*`) and sub-word (`supports_*`) matches.
        let python: String = (0..200)
            .map(|i| format!("def upload_support_bundle_{i}():\n    return {i}\n\n"))
            .chain((0..100).map(|i| format!("def supports_feature_{i}():\n    return {i}\n\n")))
            .collect();
        let (repository, state_dir) = publish_csharp_repository(
            &temp,
            &[
                ("backend/capabilities.py", python.as_str()),
                (
                    "zz_frontend/SupportBundleService.cs",
                    "namespace Synthetic.Services\n{\n    public sealed class SupportBundleService\n    {\n        public void CreateBundle() { }\n    }\n}\n",
                ),
            ],
        )
        .await;
        let request = FindRequest {
            repository: repository.clone(),
            query: "Support".to_owned(),
            limit: 5,
            max_bytes: 8_192,
        };
        let names = |response: &FindResponse| {
            response
                .results
                .iter()
                .map(|result| result.qualified_name.clone())
                .collect::<Vec<_>>()
        };
        let baseline =
            find_persisted_with_profile(&request, &state_dir, &RetrievalProfile::baseline())
                .await
                .expect("baseline find");
        assert!(!names(&baseline)
            .iter()
            .any(|name| name.ends_with("SupportBundleService")));
        let default =
            find_persisted_with_profile(&request, &state_dir, &RetrievalProfile::shipped_default())
                .await
                .expect("default find");
        // FTS stemming makes the phrase `Support` match `supports_*`; a PascalCase query must
        // still put its exact-case prefix definition first.
        assert_eq!(
            names(&default).first().map(String::as_str),
            Some("Synthetic.Services.SupportBundleService")
        );
    }

    #[tokio::test]
    async fn persisted_find_survives_multi_word_type_word_queries() {
        let temp = tempfile::tempdir().expect("temp directory");
        let (repository, state_dir) = publish_csharp_repository(
            &temp,
            &[(
                "EngineeringCacheService.cs",
                "namespace Synthetic.Services\n{\n    public sealed class EngineeringCacheService\n    {\n        public void Prune() { }\n    }\n}\n",
            )],
        )
        .await;

        let response = find_persisted(
            &FindRequest {
                repository: repository.clone(),
                query: "class EngineeringCacheService".to_owned(),
                limit: 10,
                max_bytes: 8_192,
            },
            &state_dir,
        )
        .await
        .expect("persisted query");
        assert!(
            response
                .results
                .iter()
                .any(|result| result.name == "EngineeringCacheService" && result.kind == "class"),
            "type-worded multi-word query must surface the class; got {:?}",
            response
                .results
                .iter()
                .map(|result| (result.name.as_str(), result.match_reason))
                .collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn persisted_find_ranks_high_frequency_definition_inside_bounded_limit() {
        let temp = tempfile::tempdir().expect("temp directory");
        let models = (0..20)
            .map(|index| format!("public sealed class SupportBundleModel{}\n", index))
            .collect::<Vec<_>>()
            .join("");
        let (repository, state_dir) = publish_csharp_repository(
            &temp,
            &[
                (
                    "Models/SupportBundleModels.cs",
                    &format!(
                        "namespace Synthetic.Models\n{{\n{models}}}\n"
                    )
                ),
                (
                    "Services/SupportBundleService.cs",
                    "namespace Synthetic.Services\n{\n    /// Support bundle service entry point.\n    /// Creates and uploads support bundles.\n    public sealed class SupportBundleService\n    {\n        public void CreateBundle() { }\n        public void Dispose() { }\n    }\n}\n",
                ),
            ],
        )
        .await;

        let response = find_persisted(
            &FindRequest {
                repository,
                query: "Support".to_owned(),
                limit: 20,
                max_bytes: 65_536,
            },
            &state_dir,
        )
        .await
        .expect("persisted query");
        assert!(
            response
                .results
                .iter()
                .any(|result| { result.name == "SupportBundleService" && result.kind == "class" }),
            "high-frequency definition must survive the bounded limit; got {:?}",
            response
                .results
                .iter()
                .map(|result| result.name.as_str())
                .collect::<Vec<_>>()
        );
        assert_eq!(
            response.results.first().expect("top result").name,
            "SupportBundleService",
            "indexed relevance must order the service first, not alphabetically last"
        );
    }

    #[tokio::test]
    async fn persisted_find_retains_interface_oriented_implementations() {
        let temp = tempfile::tempdir().expect("temp directory");
        let (repository, state_dir) = publish_csharp_repository(
            &temp,
            &[(
                "Orchestrators.cs",
                "namespace Synthetic.Services\n{\n    public interface IUpdateOrchestrator { Task StageAsync(); }\n    public sealed class UpdateOrchestrator : IUpdateOrchestrator { public Task StageAsync() => Task.CompletedTask; }\n    public sealed class UpdateLifecycleCoordinator : IUpdateOrchestrator { public Task StageAsync() => Task.CompletedTask; }\n}\n",
            )],
        )
        .await;

        let response = find_persisted(
            &FindRequest {
                repository,
                query: "IUpdateOrchestrator".to_owned(),
                limit: 20,
                max_bytes: 65_536,
            },
            &state_dir,
        )
        .await
        .expect("persisted query");
        let qualified_names: Vec<&str> = response
            .results
            .iter()
            .map(|result| result.qualified_name.as_str())
            .collect();
        assert!(
            qualified_names.contains(&"Synthetic.Services.IUpdateOrchestrator"),
            "interface must be present; got {qualified_names:?}"
        );
        assert!(
            qualified_names.contains(&"Synthetic.Services.UpdateOrchestrator"),
            "implementation referencing the interface only in its signature must be retained; got {qualified_names:?}"
        );
        assert!(
            qualified_names.contains(&"Synthetic.Services.UpdateLifecycleCoordinator"),
            "second implementation must be retained; got {qualified_names:?}"
        );
    }

    #[tokio::test]
    async fn persisted_find_preserves_indexed_relevance_scores() {
        let temp = tempfile::tempdir().expect("temp directory");
        let (repository, state_dir) = publish_csharp_repository(
            &temp,
            &[(
                "BundleCoordinator.cs",
                "namespace Synthetic.Services\n{\n    /// Coordinates the support bundle service.\n    public sealed class BundleCoordinator\n    {\n        public void Coordinate() { }\n    }\n}\n",
            )],
        )
        .await;

        // No symbol name or qualified name contains the literal query text;
        // the only FTS evidence is the docstring. The persisted path must
        // keep the indexed-relevance hit instead of discarding it.
        let response = find_persisted(
            &FindRequest {
                repository,
                query: "support bundle service".to_owned(),
                limit: 10,
                max_bytes: 8_192,
            },
            &state_dir,
        )
        .await
        .expect("persisted query");
        let result = response
            .results
            .iter()
            .find(|result| result.name == "BundleCoordinator")
            .expect("docstring-only hit must survive persisted ranking");
        assert_eq!(
            result.match_reason, "indexed_relevance",
            "non-literal hits must keep their provenance label"
        );
    }

    #[tokio::test]
    async fn persisted_find_result_limit_bounds_candidates_honestly() {
        let temp = tempfile::tempdir().expect("temp directory");
        let models = (0..20)
            .map(|index| format!("public sealed class SupportBundleModel{}\n", index))
            .collect::<Vec<_>>()
            .join("");
        let (repository, state_dir) = publish_csharp_repository(
            &temp,
            &[(
                "Models/SupportBundleModels.cs",
                &format!("namespace Synthetic.Models\n{{\n{models}}}\n"),
            )],
        )
        .await;

        let response = find_persisted(
            &FindRequest {
                repository,
                query: "Support".to_owned(),
                limit: 5,
                max_bytes: 65_536,
            },
            &state_dir,
        )
        .await
        .expect("persisted query");
        assert_eq!(response.result_count, 5);
        assert!(response.truncated);
        assert_eq!(response.truncation_reason.as_deref(), Some("result_limit"));
        assert!(
            response.omitted_count > 0,
            "omitted candidates must be disclosed"
        );
    }

    #[tokio::test]
    async fn persisted_find_byte_budget_truncates_honestly() {
        let temp = tempfile::tempdir().expect("temp directory");
        let models = (0..20)
            .map(|index| format!("public sealed class SupportBundleModel{}\n", index))
            .collect::<Vec<_>>()
            .join("");
        let (repository, state_dir) = publish_csharp_repository(
            &temp,
            &[(
                "Models/SupportBundleModels.cs",
                &format!("namespace Synthetic.Models\n{{\n{models}}}\n"),
            )],
        )
        .await;

        let response = find_persisted(
            &FindRequest {
                repository,
                query: "Support".to_owned(),
                limit: 20,
                max_bytes: 2_048,
            },
            &state_dir,
        )
        .await
        .expect("persisted query");
        assert!(response.truncated);
        assert_eq!(
            response.truncation_reason.as_deref(),
            Some("response_bytes")
        );
        assert!(response.result_count < 20);
    }

    // T006 — qualified-identifier canonicalization and persisted context.

    #[test]
    fn canonical_qualified_identifier_normalizes_control_and_module_boundaries() {
        assert_eq!(
            canonical_qualified_identifier("PostgresStorageBackend::commit_transaction"),
            "PostgresStorageBackend.commit_transaction"
        );
        assert_eq!(
            canonical_qualified_identifier("shared_storage_backends.py::SharedStorageBackend"),
            "shared_storage_backends.SharedStorageBackend"
        );
        assert_eq!(
            canonical_qualified_identifier("RaceStrategyDesktop.Services.SupportBundleService"),
            "RaceStrategyDesktop.Services.SupportBundleService"
        );
        assert_eq!(
            canonical_qualified_identifier("commit_transaction"),
            "commit_transaction"
        );
        assert_eq!(
            canonical_qualified_identifier("pkg.sub::helper"),
            "pkg.sub.helper"
        );
        assert_eq!(canonical_qualified_identifier("a:::b"), "a.b");
    }

    #[test]
    fn context_search_query_prefers_full_canonical_identifier() {
        assert_eq!(
            context_search_query("Where is Synthetic.Widget defined and exercised?"),
            "Synthetic.Widget"
        );
        assert_eq!(
            context_search_query("Explain UpdateOrchestratorFactory"),
            "UpdateOrchestratorFactory"
        );
        assert_eq!(
            context_search_query(
                "Show the source evidence for shared_storage_backends.py::SharedStorageBackend"
            ),
            "shared_storage_backends.SharedStorageBackend"
        );
        assert_eq!(
            context_search_query(
                "In RaceStrategyDesktop/App.xaml.cs, trace OnStartup for update recovery"
            ),
            "OnStartup"
        );
    }

    #[test]
    fn context_search_query_keeps_disambiguation_tasks_compound() {
        let question =
            "Disambiguate the synchronous and asynchronous provider discovery symbols and their module-level wrappers.";

        assert_eq!(context_search_query(question), question);
        assert!(!context_is_direct_identifier_lookup(question));
    }

    #[test]
    fn context_find_request_keeps_the_callers_candidate_budget() {
        let request = ContextRequest {
            repository: PathBuf::from("fixture"),
            question: "What does Support refer to?".to_owned(),
            limit: 12,
            max_bytes: 18_000,
            detail: ContextDetail::Compact,
        };

        let find = context_find_request(&request);
        assert_eq!(find.limit, 48);
        assert_eq!(find.max_bytes, 18_000);
    }

    #[tokio::test]
    async fn context_persisted_resolves_qualified_python_method_uniquely() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        fs::write(
            repository.join("shared_storage_backends.py"),
            "class LocalSharedStorageBackend:\n    def commit_transaction(self, transaction):\n        return {}\n\n\nclass PostgresStorageBackend:\n    def commit_transaction(self, transaction):\n        return {}\n\n    def get_history(self, lap_id):\n        return []\n",
        )
        .expect("python source");
        publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("published generation");

        let response = context_persisted(
            &ContextRequest {
                repository,
                question: "Show the source evidence for shared_storage_backends.PostgresStorageBackend.commit_transaction".to_owned(),
                limit: 10,
                max_bytes: 32_768,
                detail: ContextDetail::Compact,
            },
            &state_dir,
        )
        .await
        .expect("persisted context");
        assert_eq!(
            response.result_count,
            1,
            "qualified method must resolve uniquely; got {:?}",
            response
                .evidence
                .iter()
                .map(|e| e.symbol.qualified_name.as_str())
                .collect::<Vec<_>>()
        );
        let evidence = &response.evidence[0];
        assert_eq!(
            evidence.symbol.qualified_name,
            "shared_storage_backends.PostgresStorageBackend.commit_transaction"
        );
        assert_eq!(evidence.symbol.path, "shared_storage_backends.py");
    }

    #[tokio::test]
    async fn context_persisted_labels_qualified_miss_without_bare_name_success() {
        let temp = tempfile::tempdir().expect("temp directory");
        let (repository, state_dir) = publish_csharp_repository(
            &temp,
            &[(
                "Widget.cs",
                "namespace Synthetic\n{\n    public sealed class Widget { }\n}\n",
            )],
        )
        .await;

        for question in [
            "Show the source evidence for Synthetic.WidgetThree",
            "In Synthetic.WidgetThree, show module-level wrappers.",
            "In Missing.Synthetic, show module-level wrappers.",
            "In Synthetic.WidgetThree, show run_once and run_async and their module-level wrappers.",
            "In Missing.Synthetic, show run_once and run_async and their module-level wrappers.",
        ] {
            let response = context_persisted(
                &ContextRequest {
                    repository: repository.clone(),
                    question: question.to_owned(),
                    limit: 10,
                    max_bytes: 8_192,
                    detail: ContextDetail::Compact,
                },
                &state_dir,
            )
            .await
            .expect("persisted context");
            assert_eq!(response.result_count, 0, "{question}");
            assert!(
                response
                    .unsupported_semantics
                    .iter()
                    .any(|semantic| semantic == "qualified_symbol_lookup_missed"),
                "a qualified miss must stay observable; got {:?}",
                response.unsupported_semantics
            );
        }
    }

    #[tokio::test]
    async fn context_persisted_keeps_bare_name_duplicates_bounded_and_ambiguous() {
        let temp = tempfile::tempdir().expect("temp directory");
        let (repository, state_dir) = publish_csharp_repository(
            &temp,
            &[(
                "Widgets.cs",
                "namespace Alpha { public sealed class Widget { } }\nnamespace Beta { public sealed class Widget { } }\n",
            )],
        )
        .await;

        let response = context_persisted(
            &ContextRequest {
                repository,
                question: "Where is Widget defined?".to_owned(),
                limit: 10,
                max_bytes: 8_192,
                detail: ContextDetail::Compact,
            },
            &state_dir,
        )
        .await
        .expect("persisted context");
        assert_eq!(response.result_count, 2);
        let qualified_names: Vec<&str> = response
            .evidence
            .iter()
            .map(|evidence| evidence.symbol.qualified_name.as_str())
            .collect();
        assert!(qualified_names.contains(&"Alpha.Widget"));
        assert!(qualified_names.contains(&"Beta.Widget"));
        assert!(
            !response
                .unsupported_semantics
                .iter()
                .any(|semantic| semantic == "qualified_symbol_lookup_missed"),
            "a bare-name question must not be reported as a qualified miss"
        );
    }

    #[tokio::test]
    async fn context_persisted_resolves_full_csharp_qualified_name_uniquely() {
        let temp = tempfile::tempdir().expect("temp directory");
        let (repository, state_dir) = publish_csharp_repository(
            &temp,
            &[(
                "Widget.cs",
                "namespace Synthetic\n{\n    public sealed class Widget { public void Execute() { } }\n}\n",
            )],
        )
        .await;

        let response = context_persisted(
            &ContextRequest {
                repository,
                question: "Show the source evidence for Synthetic.Widget.Execute".to_owned(),
                limit: 10,
                max_bytes: 8_192,
                detail: ContextDetail::Compact,
            },
            &state_dir,
        )
        .await
        .expect("persisted context");
        assert_eq!(response.result_count, 1);
        assert_eq!(
            response.evidence[0].symbol.qualified_name,
            "Synthetic.Widget.Execute"
        );
        assert_eq!(response.evidence[0].symbol.kind, "method");
    }

    #[tokio::test]
    async fn context_persisted_composes_callers_tests_and_impact_in_one_call() {
        let temp = tempfile::tempdir().expect("temp directory");
        let (repository, state_dir) = publish_csharp_repository(
            &temp,
            &[
                (
                    "Widget.cs",
                    "namespace Synthetic\n{\n    public sealed class Widget { public void Execute() { } }\n}\n",
                ),
                (
                    "Caller.cs",
                    "namespace Synthetic\n{\n    public sealed class Caller { public void Invoke() { Widget.Execute(); } }\n}\n",
                ),
                (
                    "tests/WidgetTests.cs",
                    "using Synthetic;\nnamespace Synthetic.Tests\n{\n    public sealed class WidgetTests { public void Execute_calls_widget() { Widget.Execute(); } }\n}\n",
                ),
            ],
        )
        .await;

        let response = context_persisted(
            &ContextRequest {
                repository: repository.clone(),
                question: "What calls Synthetic.Widget.Execute, which tests exercise it, and what impact does it have?".to_owned(),
                limit: 10,
                max_bytes: 16_384,
                detail: ContextDetail::Compact,
            },
            &state_dir,
        )
        .await
        .expect("composed persisted context");

        let repeated = context_persisted(
            &ContextRequest {
                repository,
                question: "What calls Synthetic.Widget.Execute, which tests exercise it, and what impact does it have?".to_owned(),
                limit: 10,
                max_bytes: 16_384,
                detail: ContextDetail::Compact,
            },
            &state_dir,
        )
        .await
        .expect("repeat composed persisted context");

        assert!(response
            .unsupported_semantics
            .iter()
            .all(|value| value != "graph_context_planning_pending"));
        let operations: Vec<&str> = response.plan.iter().map(|step| step.operation).collect();
        assert!(operations.contains(&"code_relationships"));
        assert!(operations.contains(&"code_tests"));
        assert!(operations.contains(&"code_impact"));
        let packed_identity = |response: &ContextResponse| {
            response
                .evidence
                .iter()
                .map(|item| {
                    (
                        item.symbol.qualified_name.clone(),
                        item.reason.to_owned(),
                        item.relationship
                            .as_ref()
                            .map(|relationship| relationship.relationship_kind.to_owned()),
                    )
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(
            operations,
            repeated
                .plan
                .iter()
                .map(|step| step.operation)
                .collect::<Vec<_>>()
        );
        assert_eq!(packed_identity(&response), packed_identity(&repeated));

        let evidence = |kind: &str| {
            response
                .evidence
                .iter()
                .filter(|item| {
                    item.relationship
                        .as_ref()
                        .is_some_and(|relationship| relationship.relationship_kind == kind)
                })
                .map(|item| item.symbol.qualified_name.as_str())
                .collect::<Vec<_>>()
        };
        assert!(evidence("direct_call").contains(&"Synthetic.Caller.Invoke"));
        assert!(evidence("direct_test_call")
            .contains(&"Synthetic.Tests.WidgetTests.Execute_calls_widget"));
        assert_eq!(
            response
                .evidence
                .iter()
                .filter(|item| item.symbol.qualified_name == "Synthetic.Caller.Invoke")
                .count(),
            1,
            "the same caller returned by impact is packed once"
        );
        for item in &response.evidence {
            assert!(!Path::new(&item.symbol.path).is_absolute());
            assert!(!item.symbol.path.contains("://"));
        }
        assert!(serde_json::to_vec(&response).expect("response json").len() <= 16_384);
    }

    #[tokio::test]
    async fn context_persisted_graph_composition_respects_caller_limit() {
        let temp = tempfile::tempdir().expect("temp directory");
        let callers = (0..12)
            .map(|index| {
                format!(
                    "public sealed class Caller{index} {{ public void Invoke{index}() {{ Widget.Execute(); }} }}"
                )
            })
            .collect::<Vec<_>>()
            .join(" ");
        let caller_source = format!("namespace Synthetic {{ {callers} }}");
        let files = [
            (
                "Widget.cs",
                "namespace Synthetic { public sealed class Widget { public static void Execute() {} } }",
            ),
            ("Callers.cs", caller_source.as_str()),
        ];
        let (repository, state_dir) = publish_csharp_repository(&temp, &files).await;
        let request = ContextRequest {
            repository,
            question: "Synthetic.Widget.Execute callers".to_owned(),
            limit: 8,
            max_bytes: 65_536,
            detail: ContextDetail::Compact,
        };
        let response = context_persisted(&request, &state_dir)
            .await
            .expect("bounded graph context");
        assert!(
            response.evidence.len() <= request.limit,
            "count={}, names={:?}",
            response.evidence.len(),
            response
                .evidence
                .iter()
                .map(|item| item.symbol.qualified_name.as_str())
                .collect::<Vec<_>>()
        );
        assert_eq!(response.result_count, response.evidence.len());
        assert!(response.truncated);
        assert_eq!(response.truncation_reason.as_deref(), Some("result_limit"));
        assert_eq!(response.omitted_count, 5);
        assert!(serde_json::to_vec(&response).expect("response json").len() <= request.max_bytes);
    }
    #[tokio::test]
    async fn persisted_task_queries_preserve_distinct_terms_across_candidate_fanout() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        fs::write(
            repository.join("provider_sources.py"),
            "LIVE_PROVIDER_IDS = (\n    \"provider_alpha\",\n    \"provider_beta\",\n    \"provider_gamma\",\n    \"provider_delta\",\n    \"provider_epsilon\",\n    \"provider_zeta\",\n)\nSUPPORTED_LIVE_PROVIDERS = LIVE_PROVIDER_IDS\n",
        )
        .expect("provider inventory");
        for index in 0..200 {
            fs::write(
                repository.join(format!("decoy_{index}.py")),
                format!(
                    "def test_live_provider_candidate_{index}():\n    return \"public alias result under call budget\"\n"
                ),
            )
            .expect("decoy source");
        }
        publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("published generation");

        let find_response = find_persisted(
            &FindRequest {
                repository: repository.clone(),
                query: "Under a two-call budget, return the complete authoritative live provider ID tuple and its public alias.".to_owned(),
                limit: 8,
                max_bytes: 16_384,
            },
            &state_dir,
        )
        .await
        .expect("persisted find");
        let find_names = find_response
            .results
            .iter()
            .map(|item| item.name.as_str())
            .collect::<Vec<_>>();
        assert!(find_names.contains(&"LIVE_PROVIDER_IDS"), "{find_names:?}");
        assert!(
            find_names.contains(&"SUPPORTED_LIVE_PROVIDERS"),
            "{find_names:?}"
        );

        let response = context_persisted(
            &ContextRequest {
                repository: repository.clone(),
                question: "Under a two-call budget, return the complete authoritative live provider ID tuple and its public alias.".to_owned(),
                limit: 8,
                max_bytes: 16_384,
                detail: ContextDetail::Compact,
            },
            &state_dir,
        )
        .await
        .expect("persisted context");
        let names = response
            .evidence
            .iter()
            .map(|item| item.symbol.name.as_str())
            .collect::<Vec<_>>();

        assert!(names.contains(&"LIVE_PROVIDER_IDS"), "{names:?}");
        assert!(names.contains(&"SUPPORTED_LIVE_PROVIDERS"), "{names:?}");
    }
    #[tokio::test]
    async fn persisted_python_lambda_aliases_are_searchable_callees() {
        let temp = tempfile::tempdir().expect("temp directory");
        let (repository, state_dir) = publish_csharp_repository(
            &temp,
            &[(
                "provider_profiles.py",
                "def discover_provider(provider_id):\n    return provider_id\n\ndiscover_alpha = lambda: discover_provider(\"provider_alpha\")\ndiscover_beta = lambda: discover_provider(\"provider_beta\")\ndiscover_gamma = lambda: discover_provider(\"provider_gamma\")\n",
            )],
        )
        .await;

        for alias in ["discover_alpha", "discover_beta", "discover_gamma"] {
            let found = find_persisted(
                &FindRequest {
                    repository: repository.clone(),
                    query: alias.to_owned(),
                    limit: 4,
                    max_bytes: 8_192,
                },
                &state_dir,
            )
            .await
            .expect("find alias");
            assert!(
                found.results.iter().any(|result| result.name == alias),
                "{alias} missing from find results"
            );

            let relations = relationships_persisted(
                &RelationshipsRequest {
                    symbol_id: None,
                    repository: repository.clone(),
                    symbol: format!("provider_profiles.{alias}"),
                    kind: RelationshipQueryKind::Callees,
                    depth: 1,
                    limit: 4,
                    max_bytes: 8_192,
                },
                &state_dir,
            )
            .await
            .expect("alias callees");
            assert!(
                relations
                    .results
                    .iter()
                    .any(|result| result.target.qualified_name.ends_with(".discover_provider")),
                "{alias} must call discover_provider"
            );
        }
    }

    #[tokio::test]
    async fn context_disambiguates_provider_discovery_symbols() {
        let temp = tempfile::tempdir().expect("temp directory");
        let source = r#"class Catalog:
    def discover(self, provider_id):
        return provider_id

    async def discover_async(self, provider_id):
        return provider_id

def load_catalog(provider_id):
    result = Catalog().discover(provider_id)
    return result

async def load_catalog_async(provider_id):
    result = await Catalog().discover_async(provider_id)
    return result

catalog_one = lambda: load_catalog("one")
catalog_two = lambda: load_catalog("two")
catalog_three = lambda: load_catalog_async("three")
"#;
        let mut sources = vec![("services/provider_catalog.py".to_owned(), source.to_owned())];
        sources.extend((0..40).map(|index| {
            (
                format!("legacy_catalog_{index}.py"),
                "class Catalog:\n    def discover(self, provider_id):\n        return provider_id\n\n    async def discover_async(self, provider_id):\n        return provider_id\n".to_owned(),
            )
        }));
        let files = sources
            .iter()
            .map(|(path, source)| (path.as_str(), source.as_str()))
            .collect::<Vec<_>>();
        let (repository, state_dir) = publish_csharp_repository(&temp, &files).await;
        let request = ContextRequest {
            repository,
            question: "Disambiguate the synchronous and asynchronous provider discovery symbols and their module-level wrappers. Identify exact names, module paths and what each wrapper calls/returns.".to_owned(),
            limit: 8,
            max_bytes: 12_288,
            detail: ContextDetail::Compact,
        };
        let mut find_request = context_find_request(&request);
        find_request.max_bytes = MAX_CONTEXT_RESPONSE_BYTES;
        let (pool, _) = find_persisted_with_candidate_limit(
            &find_request,
            &state_dir,
            find_request.limit,
            Some(&request.question),
            None,
            &RetrievalProfile::baseline(),
            None,
        )
        .await
        .expect("bounded general context pool");
        assert_eq!(pool.results.len(), find_request.limit);
        let response = context_persisted(&request, &state_dir)
            .await
            .expect("persisted context");
        let names = response
            .evidence
            .iter()
            .map(|item| item.symbol.qualified_name.as_str())
            .collect::<std::collections::BTreeSet<_>>();
        let expected = [
            "services.provider_catalog.Catalog.discover",
            "services.provider_catalog.Catalog.discover_async",
            "services.provider_catalog.load_catalog",
            "services.provider_catalog.load_catalog_async",
            "services.provider_catalog.catalog_one",
            "services.provider_catalog.catalog_two",
            "services.provider_catalog.catalog_three",
        ];
        assert_eq!(names, std::collections::BTreeSet::from(expected));
        assert_eq!(response.evidence.len(), 7);
        for name in expected {
            let evidence = response
                .evidence
                .iter()
                .find(|item| item.symbol.qualified_name == name)
                .expect("expected evidence");
            assert_eq!(evidence.symbol.path, "services/provider_catalog.py");
        }
        for (name, call, returned, relation, target) in [
            (
                expected[2],
                "Catalog().discover(provider_id)",
                "return result",
                "direct_call",
                expected[0],
            ),
            (
                expected[3],
                "Catalog().discover_async(provider_id)",
                "return result",
                "direct_call",
                expected[1],
            ),
            (
                expected[4],
                "load_catalog(\"one\")",
                "load_catalog(\"one\")",
                "transitive_call",
                expected[0],
            ),
            (
                expected[5],
                "load_catalog(\"two\")",
                "load_catalog(\"two\")",
                "transitive_call",
                expected[0],
            ),
            (
                expected[6],
                "load_catalog_async(\"three\")",
                "load_catalog_async(\"three\")",
                "transitive_call",
                expected[1],
            ),
        ] {
            let wrapper = response
                .evidence
                .iter()
                .find(|item| item.symbol.qualified_name == name)
                .expect("wrapper evidence");
            assert!(
                wrapper.snippet.text.contains(call),
                "{name}: {}",
                wrapper.snippet.text
            );
            assert!(
                wrapper.snippet.text.contains(returned),
                "{name}: {}",
                wrapper.snippet.text
            );
            let relationship = wrapper.relationship.as_ref().expect("wrapper relationship");
            assert_eq!(relationship.relationship_kind, relation);
            assert_eq!(relationship.target.qualified_name, target);
        }
        assert!(response.evidence.len() <= request.limit);
        assert!(response.result_count <= request.limit);
        assert!(
            serde_json::to_vec(&response)
                .expect("response serializes")
                .len()
                <= request.max_bytes
        );
    }

    #[tokio::test]
    async fn context_persisted_acquires_provider_symbols_from_natural_noun_with_distractors() {
        let temp = tempfile::tempdir().expect("temp directory");
        let mut sources = vec![(
            "services/provider_catalog.py".to_owned(),
            r#"class Catalog:
    def scan(self, provider_id):
        return {"provider_id": provider_id}

    async def scan_async(self, provider_id):
        return {"provider_id": provider_id}

def load_catalog(provider_id):
    catalog = Catalog().scan(provider_id)
    return catalog

def load_catalog_task(provider_id):
    return Catalog().scan_async(provider_id)

catalog_one = lambda: load_catalog("provider_alpha")
catalog_two = lambda: load_catalog("provider_beta")
catalog_three = lambda: load_catalog_task("provider_gamma")
"#
            .to_owned(),
        )];
        sources.extend((0..8).map(|index| {
            (
                format!("provider_registry_{index}.py"),
                format!("def provider_scan_registry_{index}():\n    return {index}\n"),
            )
        }));
        sources.extend((0..5).map(|index| {
            (
                format!("legacy_catalog_{index}.py"),
                "class Catalog:\n    def scan(self, provider_id):\n        return provider_id\n\n    async def scan_async(self, provider_id):\n        return provider_id\n".to_owned(),
            )
        }));
        let files = sources
            .iter()
            .map(|(path, source)| (path.as_str(), source.as_str()))
            .collect::<Vec<_>>();
        let (repository, state_dir) = publish_csharp_repository(&temp, &files).await;
        let request = ContextRequest {
            repository,
            question: "Disambiguate the synchronous and asynchronous provider scan symbols and their module-level wrappers. Identify exact names, module paths and what each wrapper calls/returns.".to_owned(),
            limit: 8,
            max_bytes: 12_288,
            detail: ContextDetail::Compact,
        };
        let response = context_persisted(&request, &state_dir)
            .await
            .expect("provider context");
        let names = response
            .evidence
            .iter()
            .map(|item| item.symbol.qualified_name.as_str())
            .collect::<std::collections::BTreeSet<_>>();
        let expected = [
            "services.provider_catalog.Catalog.scan",
            "services.provider_catalog.Catalog.scan_async",
            "services.provider_catalog.load_catalog",
            "services.provider_catalog.load_catalog_task",
            "services.provider_catalog.catalog_one",
            "services.provider_catalog.catalog_two",
            "services.provider_catalog.catalog_three",
        ];
        assert_eq!(
            names,
            std::collections::BTreeSet::from(expected),
            "warnings={:?}, plan={:?}, truncated={}",
            response.warnings,
            response.plan,
            response.truncated
        );
        assert_eq!(response.evidence.len(), 7);
        for name in expected {
            let evidence = response
                .evidence
                .iter()
                .find(|item| item.symbol.qualified_name == name)
                .expect("expected symbol evidence");
            assert_eq!(evidence.symbol.path, "services/provider_catalog.py");
        }
        for (name, call, returned, relation, target) in [
            (
                expected[2],
                "Catalog().scan(provider_id)",
                "return catalog",
                "direct_call",
                expected[0],
            ),
            (
                expected[3],
                "Catalog().scan_async(provider_id)",
                "return Catalog().scan_async(provider_id)",
                "direct_call",
                expected[1],
            ),
            (
                expected[4],
                "load_catalog(\"provider_alpha\")",
                "load_catalog(\"provider_alpha\")",
                "transitive_call",
                expected[0],
            ),
            (
                expected[5],
                "load_catalog(\"provider_beta\")",
                "load_catalog(\"provider_beta\")",
                "transitive_call",
                expected[0],
            ),
            (
                expected[6],
                "load_catalog_task(\"provider_gamma\")",
                "load_catalog_task(\"provider_gamma\")",
                "transitive_call",
                expected[1],
            ),
        ] {
            let wrapper = response
                .evidence
                .iter()
                .find(|item| item.symbol.qualified_name == name)
                .expect("wrapper evidence");
            assert!(
                wrapper.snippet.text.contains(call),
                "{name}: {}",
                wrapper.snippet.text
            );
            assert!(
                wrapper.snippet.text.contains(returned),
                "{name} return: {}",
                wrapper.snippet.text
            );
            let relationship = wrapper.relationship.as_ref().expect("wrapper relationship");
            assert_eq!(relationship.relationship_kind, relation);
            assert_eq!(relationship.target.qualified_name, target);
        }
        assert!(response.evidence.len() <= request.limit);
        assert!(response.result_count <= request.limit);
        assert!(serde_json::to_vec(&response).expect("response json").len() <= request.max_bytes);
    }

    #[tokio::test]
    async fn context_persisted_does_not_guess_between_broad_wrapper_scopes() {
        let temp = tempfile::tempdir().expect("temp directory");
        let source = "class Catalog:\n    def scan(self):\n        return []\n\n    async def scan_async(self):\n        return []\n\ndef load_catalog():\n    return Catalog().scan()\n";
        let files = [
            ("left/provider_catalog.py", source),
            ("right/provider_catalog.py", source),
        ];
        let (repository, state_dir) = publish_csharp_repository(&temp, &files).await;
        let response = context_persisted(
            &ContextRequest {
                repository,
                question: "Disambiguate synchronous and asynchronous provider scan symbols and their module-level wrappers.".to_owned(),
                limit: 8,
                max_bytes: 12_288,
                detail: ContextDetail::Compact,
            },
            &state_dir,
        )
        .await
        .expect("ambiguous broad context");

        assert!(response
            .warnings
            .contains(&"ambiguous_symbol_identity".to_owned()));
        assert!(response
            .plan
            .iter()
            .all(|step| step.reason != "locate module-level wrappers for exact qualified methods"));
        assert!(response
            .evidence
            .iter()
            .all(|item| item.relationship.is_none()));
    }

    #[tokio::test]
    async fn context_persisted_reports_saturated_exact_wrapper_lookup() {
        let temp = tempfile::tempdir().expect("temp directory");
        let source = (0..200)
            .map(|index| {
                format!(
                    "class Recovery{index}:\n    async def recover_async(self):\n        return None\n"
                )
            })
            .collect::<String>();
        let (repository, state_dir) =
            publish_csharp_repository(&temp, &[("account_recovery.py", &source)]).await;
        let request = ContextRequest {
            repository,
            question: "Find synchronous and asynchronous account recovery symbols and their module-level wrappers.".to_owned(),
            limit: 8,
            max_bytes: 12_288,
            detail: ContextDetail::Compact,
        };
        let response = context_persisted(&request, &state_dir)
            .await
            .expect("incomplete exact wrapper lookup");

        assert!(response
            .warnings
            .contains(&"wrapper_candidate_lookup_incomplete".to_owned()));
        assert!(!response
            .warnings
            .contains(&"ambiguous_symbol_identity".to_owned()));
        assert!(response.truncated);
        assert_eq!(
            response.truncation_reason.as_deref(),
            Some("exact_name_lookup_limit")
        );
        assert!(response.evidence.len() <= request.limit);
        assert!(serde_json::to_vec(&response).expect("response json").len() <= request.max_bytes);
    }

    #[tokio::test]
    async fn context_persisted_identifies_module_level_scanner_wrappers_from_real_question() {
        let temp = tempfile::tempdir().expect("temp directory");
        let unrelated = (0..10)
            .map(|index| {
                format!(
                    r#"
def unrelated_{index}():
    return {index}
            "#
                )
            })
            .collect::<String>();
        let source = format!(
            r#"class Scanner:
    def __init__(self):
        self.ready = True

    def scan(self, source: str) -> str:
        return source

    async def scan_async(self, source: str) -> str:
        return source

def scan_entrypoint(source: str) -> str:
    return Scanner().scan(source)

async def scan_entrypoint_async(source: str) -> str:
    task = Scanner.scan_async(Scanner(), source)
    return await task

scan_one = lambda source: scan_entrypoint(source)
scan_two = lambda source: scan_entrypoint(source)
scan_three = lambda source: scan_entrypoint_async(source)

scan_async = None
{unrelated}"#
        );
        let (repository, state_dir) =
            publish_csharp_repository(&temp, &[("pkg/scanning.py", &source)]).await;
        let response = context_persisted(
            &ContextRequest {
                repository: repository.clone(),
                question: "In pkg.scanning, identify module-level wrapper functions for Scanner.scan and scan_async, including exact names, signatures and delegation.".to_owned(),
                limit: 8,
                max_bytes: 65_536,
                detail: ContextDetail::Compact,
            },
            &state_dir,
        )
        .await
        .expect("module-scoped wrapper context");

        let names = response
            .evidence
            .iter()
            .map(|item| item.symbol.qualified_name.as_str())
            .collect::<std::collections::BTreeSet<_>>();
        let expected = std::collections::BTreeSet::from([
            "pkg.scanning.Scanner.scan",
            "pkg.scanning.Scanner.scan_async",
            "pkg.scanning.scan_entrypoint",
            "pkg.scanning.scan_entrypoint_async",
            "pkg.scanning.scan_one",
            "pkg.scanning.scan_two",
            "pkg.scanning.scan_three",
        ]);
        assert_eq!(names, expected);
        assert!(response.evidence.len() <= 8);
        assert!(serde_json::to_vec(&response).expect("response json").len() <= 65_536);

        // A repeat module-scoped request loops over every target, yet must pin the generation once.
        let request = ContextRequest {
            repository,
            question: "In pkg.scanning, identify module-level wrapper functions for Scanner.scan and scan_async, including exact names, signatures and delegation.".to_owned(),
            limit: 8,
            max_bytes: 65_536,
            detail: ContextDetail::Compact,
        };
        QUERY_FINGERPRINT_CALLS.with(|calls| calls.set(0));
        QUERY_DATABASE_DIGEST_CALLS.with(|calls| calls.set(0));
        context_persisted(&request, &state_dir)
            .await
            .expect("repeat module-scoped wrapper context");
        QUERY_FINGERPRINT_CALLS.with(|calls| {
            assert!(
                calls.get() <= 2,
                "fingerprints per module-scoped request (pin + end re-check)"
            );
        });
        QUERY_DATABASE_DIGEST_CALLS.with(|calls| {
            assert_eq!(calls.get(), 1, "database digests per module-scoped request");
        });
        for (name, signature, delegation, relation, target) in [
            (
                "pkg.scanning.Scanner.scan",
                "def scan(self, source: str) -> str:",
                "return source",
                None,
                "pkg.scanning.Scanner.scan",
            ),
            (
                "pkg.scanning.Scanner.scan_async",
                "async def scan_async(self, source: str) -> str:",
                "return source",
                None,
                "pkg.scanning.Scanner.scan_async",
            ),
            (
                "pkg.scanning.scan_entrypoint",
                "def scan_entrypoint(source: str) -> str:",
                "Scanner().scan(source)",
                Some("direct_call"),
                "pkg.scanning.Scanner.scan",
            ),
            (
                "pkg.scanning.scan_entrypoint_async",
                "async def scan_entrypoint_async(source: str) -> str:",
                "Scanner.scan_async(Scanner(), source)",
                Some("direct_call"),
                "pkg.scanning.Scanner.scan_async",
            ),
            (
                "pkg.scanning.scan_one",
                "scan_entrypoint(source)",
                "lambda source",
                Some("transitive_call"),
                "pkg.scanning.Scanner.scan",
            ),
            (
                "pkg.scanning.scan_two",
                "scan_entrypoint(source)",
                "lambda source",
                Some("transitive_call"),
                "pkg.scanning.Scanner.scan",
            ),
            (
                "pkg.scanning.scan_three",
                "scan_entrypoint_async(source)",
                "lambda source",
                Some("transitive_call"),
                "pkg.scanning.Scanner.scan_async",
            ),
        ] {
            let evidence = response
                .evidence
                .iter()
                .find(|item| item.symbol.qualified_name == name)
                .expect("expected symbol evidence");
            assert!(
                evidence.snippet.text.contains(signature),
                "{name}: {}",
                evidence.snippet.text
            );
            assert!(
                evidence.snippet.text.contains(delegation),
                "{name}: {}",
                evidence.snippet.text
            );
            if let Some(kind) = relation {
                let relationship = evidence
                    .relationship
                    .as_ref()
                    .expect("relationship evidence");
                assert_eq!(relationship.relationship_kind, kind, "{name}");
                assert_eq!(relationship.target.qualified_name, target, "{name}");
                assert_eq!(relationship.resolution_kind, "syntax_resolved", "{name}");
                assert_eq!(relationship.confidence, "likely", "{name}");
                assert_eq!(relationship.provenance.path, "pkg/scanning.py", "{name}");
                assert!(relationship.provenance.span.start_line > 0, "{name}");
            }
        }
    }

    #[tokio::test]
    async fn context_persisted_keeps_short_module_wrappers_within_byte_budget() {
        let temp = tempfile::tempdir().expect("temp directory");
        let implementation_body = |kind: &str| {
            (0..64)
                .map(|index| {
                    format!("        profile.append((provider + '{kind}_{index:03}', {index}))\n")
                })
                .collect::<String>()
        };
        let source = format!(
            r#"class ProviderProfile:
    def discover(self, provider):
        profile = []
{sync_body}        return profile

    async def discover_async(self, provider):
        profile = []
{async_body}        return profile

def discover_provider(provider):
    return ProviderProfile().discover(provider)

async def discover_provider_async(provider):
    task = ProviderProfile.discover_async(ProviderProfile(), provider)
    return await task

discover_provider_from_cache = lambda provider: discover_provider(provider)
discover_provider_by_name = lambda provider: discover_provider(provider)
discover_provider_async_from_cache = lambda provider: discover_provider_async(provider)
            "#,
            sync_body = implementation_body("discover"),
            async_body = implementation_body("discover_async"),
        );
        let (repository, state_dir) = publish_csharp_repository(
            &temp,
            &[("python_prod/reliability/provider_profiles.py", &source)],
        )
        .await;
        let question = "In python_prod.reliability.provider_profiles, identify module-level wrapper functions for ProviderProfile.discover and discover_async, including exact names, signatures and delegation.";
        let response = context_persisted(
            &ContextRequest {
                repository: repository.clone(),
                question: question.to_owned(),
                limit: 8,
                max_bytes: 12_288,
                detail: ContextDetail::Compact,
            },
            &state_dir,
        )
        .await
        .expect("module-scoped wrapper context");
        let names = response
            .evidence
            .iter()
            .map(|item| item.symbol.qualified_name.as_str())
            .collect::<std::collections::BTreeSet<_>>();
        let methods = [
            "python_prod.reliability.provider_profiles.ProviderProfile.discover",
            "python_prod.reliability.provider_profiles.ProviderProfile.discover_async",
        ];
        let wrappers = [
            "python_prod.reliability.provider_profiles.discover_provider",
            "python_prod.reliability.provider_profiles.discover_provider_async",
            "python_prod.reliability.provider_profiles.discover_provider_from_cache",
            "python_prod.reliability.provider_profiles.discover_provider_by_name",
            "python_prod.reliability.provider_profiles.discover_provider_async_from_cache",
        ];
        assert_eq!(response.result_count, 7);
        assert!(response.evidence.len() <= 8);
        assert!(serde_json::to_vec(&response).expect("response json").len() <= 12_288);
        assert_eq!(names.len(), 7);
        for name in methods.into_iter().chain(wrappers) {
            assert!(names.contains(name), "missing {name}");
        }
        for name in wrappers {
            let evidence = response
                .evidence
                .iter()
                .find(|item| item.symbol.qualified_name == name)
                .expect("wrapper evidence");
            assert!(
                !evidence.snippet.text.is_empty(),
                "short wrapper was cleared: {name}"
            );
        }
        for name in methods {
            let evidence = response
                .evidence
                .iter()
                .find(|item| item.symbol.qualified_name == name)
                .expect("implementation evidence");
            assert!(evidence.snippet.text.len() <= 512);
            assert!(!evidence.snippet.text.is_empty());
            assert!(evidence.snippet.truncated);
            assert_eq!(
                evidence.snippet.end_line,
                evidence.snippet.start_line + evidence.snippet.text.lines().count() as u32 - 1
            );
            assert!(evidence.snippet.end_line < evidence.symbol.span.end_line);
        }
        for (name, snippet, kind, target) in [
            (
                wrappers[0],
                "def discover_provider(provider):\n    return ProviderProfile().discover(provider)",
                "direct_call",
                methods[0],
            ),
            (
                wrappers[1],
                "async def discover_provider_async(provider):\n    task = ProviderProfile.discover_async(ProviderProfile(), provider)\n    return await task",
                "direct_call",
                methods[1],
            ),
            (
                wrappers[2],
                "discover_provider_from_cache = lambda provider: discover_provider(provider)",
                "transitive_call",
                methods[0],
            ),
            (
                wrappers[3],
                "discover_provider_by_name = lambda provider: discover_provider(provider)",
                "transitive_call",
                methods[0],
            ),
            (
                wrappers[4],
                "discover_provider_async_from_cache = lambda provider: discover_provider_async(provider)",
                "transitive_call",
                methods[1],
            ),
        ] {
            let evidence = response
                .evidence
                .iter()
                .find(|item| item.symbol.qualified_name == name)
                .expect("wrapper evidence");
            assert_eq!(evidence.snippet.text, snippet, "{name}");
            assert!(!evidence.snippet.truncated, "{name}");
            let relationship = evidence.relationship.as_ref().expect("relationship evidence");
            assert_eq!(relationship.relationship_kind, kind, "{name}");
            assert_eq!(relationship.target.qualified_name, target, "{name}");
            assert_eq!(relationship.resolution_kind, "syntax_resolved", "{name}");
            assert_eq!(relationship.confidence, "likely", "{name}");
            assert_eq!(relationship.provenance.path, "python_prod/reliability/provider_profiles.py");
            assert!(relationship.provenance.span.start_line > 0, "{name}");
            assert_eq!(evidence.provenance.path, relationship.provenance.path, "{name}");
        }
        for detail in [ContextDetail::Compact, ContextDetail::Expanded] {
            let unpressured = context_persisted(
                &ContextRequest {
                    repository: repository.clone(),
                    question: question.to_owned(),
                    limit: 8,
                    max_bytes: 65_536,
                    detail,
                },
                &state_dir,
            )
            .await
            .expect("unpressured module-scoped wrapper context");
            for name in methods {
                let evidence = unpressured
                    .evidence
                    .iter()
                    .find(|item| item.symbol.qualified_name == name)
                    .expect("implementation evidence");
                assert!(evidence.snippet.text.len() > 512, "{detail:?}: {name}");
            }
        }
    }

    #[tokio::test]
    async fn context_persisted_module_wrapper_targets_keep_missing_and_ambiguous_ids_safe() {
        let temp = tempfile::tempdir().expect("temp directory");
        let source = "class Scanner:\n    def scan(self):\n        return None\n    async def scan_async(self):\n        return None\n\nclass Scanner:\n    def scan(self):\n        return None\n    async def scan_async(self):\n        return None\n\nscan_async = None\n";
        let (repository, state_dir) =
            publish_csharp_repository(&temp, &[("pkg/scanning.py", source)]).await;
        for (question, warning) in [
            (
                "In pkg.scanning, identify module-level wrapper functions for MissingScanner.scan and scan_async, including exact names, signatures and delegation.",
                "symbol_not_found",
            ),
            (
                "In pkg.scanning, identify module-level wrapper functions for Scanner.scan and scan_async, including exact names, signatures and delegation.",
                "ambiguous_symbol_identity",
            ),
        ] {
            let response = context_persisted(
                &ContextRequest {
                    repository: repository.clone(),
                    question: question.to_owned(),
                    limit: 8,
                    max_bytes: 65_536,
                    detail: ContextDetail::Compact,
                },
                &state_dir,
            )
            .await
            .expect("qualified wrapper control");
            assert!(response.evidence.is_empty(), "{question}: {:?}", response.evidence.iter().map(|item| item.symbol.qualified_name.as_str()).collect::<Vec<_>>());
            assert!(response.warnings.iter().any(|item| item == warning), "{question}: {:?}", response.warnings);
            if warning == "symbol_not_found" {
                assert!(response
                    .unsupported_semantics
                    .iter()
                    .any(|item| item == "qualified_symbol_lookup_missed"));
            }
        }
    }

    #[tokio::test]
    async fn context_persisted_resolves_module_scoped_compound_definitions() {
        let temp = tempfile::tempdir().expect("temp directory");
        let (repository, state_dir) = publish_csharp_repository(
            &temp,
            &[
                ("pkg/scanning.py", "class Scanner:\n    def scan(self):\n        return []\n\n    async def scan_async(self):\n        return []\n\ndef scan_items():\n    return Scanner().scan()\n\nasync def scan_items_async():\n    return await Scanner().scan_async()\n\nscan_one = lambda: scan_items()\nscan_two = lambda: scan_items()\nscan_three = lambda: scan_items()\n"),
                ("other/scanning.py", "def scan_items():\n    return []\n"),
            ],
        )
        .await;
        for question in [
            "In pkg.scanning, show the synchronous and asynchronous scanning implementations and all module-level wrappers.",
            "In pkg.scanning, show scan_items and scan_items_async, their synchronous and asynchronous implementations, and all module-level wrappers.",
        ] {
            let response = context_persisted(
                &ContextRequest {
                    repository: repository.clone(),
                    question: question.to_owned(),
                    limit: 8,
                    max_bytes: 12_288,
                    detail: ContextDetail::Compact,
                },
                &state_dir,
            )
            .await
            .expect("module-scoped context");
            let names = response
                .evidence
                .iter()
                .map(|item| item.symbol.qualified_name.as_str())
                .collect::<Vec<_>>();
            for expected in [
                "pkg.scanning.Scanner.scan",
                "pkg.scanning.Scanner.scan_async",
                "pkg.scanning.scan_items",
                "pkg.scanning.scan_items_async",
                "pkg.scanning.scan_one",
                "pkg.scanning.scan_two",
                "pkg.scanning.scan_three",
            ] {
                assert!(names.contains(&expected), "{question}: {expected} missing: {names:?}");
            }
            assert!(response
                .evidence
                .iter()
                .all(|item| item.symbol.path == "pkg/scanning.py"), "{question}: {names:?}");
            assert!(!response
                .warnings
                .iter()
                .any(|warning| warning == "symbol_not_found"));
            assert!(
                serde_json::to_vec(&response)
                    .expect("response serializes")
                    .len()
                    <= 12_288
            );
        }
    }

    #[tokio::test]
    async fn context_scope_precedes_internal_candidate_quotas() {
        let temp = tempfile::tempdir().expect("temp directory");
        let source = "class Scanner:\n    def scan(self):\n        return []\n\n    async def scan_async(self):\n        return []\n\ndef scan_items():\n    return Scanner().scan()\n\nasync def scan_items_async():\n    return await Scanner().scan_async()\n\nscan_one = lambda: scan_items()\nscan_two = lambda: scan_items()\nscan_three = lambda: scan_items()\n";
        let mut paths = vec!["pkg/scanning.py".to_owned()];
        paths.extend((0..24).map(|index| format!("other_{index}/scanning.py")));
        let files = paths
            .iter()
            .map(|path| (path.as_str(), source))
            .collect::<Vec<_>>();
        let (repository, state_dir) = publish_csharp_repository(&temp, &files).await;
        for max_bytes in [12_288, 65_536] {
            let response = context_persisted(
                &ContextRequest {
                    repository: repository.clone(),
                    question: "In pkg.scanning, show scan_items and scan_items_async, their synchronous and asynchronous implementations, and all module-level wrappers, including scan_three.".to_owned(),
                    limit: 8,
                    max_bytes,
                    detail: ContextDetail::Compact,
                },
                &state_dir,
            ).await.expect("scoped context");
            let names = response
                .evidence
                .iter()
                .map(|item| item.symbol.qualified_name.as_str())
                .collect::<Vec<_>>();
            for expected in [
                "pkg.scanning.Scanner.scan",
                "pkg.scanning.Scanner.scan_async",
                "pkg.scanning.scan_items",
                "pkg.scanning.scan_items_async",
                "pkg.scanning.scan_one",
                "pkg.scanning.scan_two",
                "pkg.scanning.scan_three",
            ] {
                assert!(
                    names.contains(&expected),
                    "{max_bytes}: {expected} missing: {names:?}"
                );
            }
            assert!(response
                .evidence
                .iter()
                .all(|item| item.symbol.path == "pkg/scanning.py"));
            assert!(response.evidence.len() <= 8);
            assert!(
                serde_json::to_vec(&response)
                    .expect("response serializes")
                    .len()
                    <= max_bytes
            );
        }
    }

    #[test]
    fn context_candidate_queries_remove_execution_framing_and_preserve_task_phrases() {
        assert_eq!(
            context_candidate_queries(
                "Under a two-call budget, return the complete authoritative live provider ID tuple and its public alias."
            ),
            vec![
                "live provider id",
                "provider id tuple",
                "id tuple public",
                "tuple public alias",
            ]
        );
    }

    #[test]
    fn context_candidate_queries_reserve_identifier_and_namespace_facets() {
        let question = "Compare replay.capture.SUPPORTED_PROVIDERS with replay.validator.SUPPORTED_PROVIDERS, canonical_provider_id, and get_provider_registration.";
        let queries = context_candidate_queries(question);

        assert!(queries.contains(&"replay.capture.supported_providers".to_owned()));
        assert!(queries.contains(&"replay.validator.supported_providers".to_owned()));
        assert!(queries.contains(&"canonical_provider_id".to_owned()));
        assert!(queries.contains(&"get_provider_registration".to_owned()));
        assert!(!context_is_direct_identifier_lookup(question));
        assert!(context_is_direct_identifier_lookup(
            "show replay.capture.SUPPORTED_PROVIDERS"
        ));
    }

    #[test]
    fn context_candidate_queries_preserve_python_test_file_module_scope() {
        let question = "Show python_prod/tests/test_replay_player.py and enumerate its test_replay_canonical_provider_id_roundtrip test.";
        let queries = context_candidate_queries(question);

        assert!(
            queries
                .iter()
                .any(|query| query == "python_prod.tests.test_replay_player"),
            "python test-file scope must survive as the canonical module: {queries:?}"
        );
        assert!(
            queries
                .iter()
                .any(|query| query == "python_prod.tests.test_replay_player.test_replay_canonical_provider_id_roundtrip"),
            "test function must be enumerated under the canonical module scope: {queries:?}"
        );
    }

    #[tokio::test]
    async fn context_persisted_recovers_symbols_from_natural_noun_with_distractors() {
        let temp = tempfile::tempdir().expect("temp directory");
        let mut sources = vec![(
            "account_recovery.py".to_owned(),
            r#"class AccountRecovery:
    def recover(self, account_id):
        return {"account_id": account_id}

    async def recover_async(self, account_id):
        return {"account_id": account_id}

def fetch(account_id):
    result = AccountRecovery().recover(account_id)
    return result

async def fetch_later(account_id):
    result = await AccountRecovery().recover_async(account_id)
    return result

item_one = lambda account_id: fetch(account_id)
item_two = lambda account_id: fetch(account_id)
item_three = lambda account_id: fetch_later(account_id)
"#
            .to_owned(),
        )];
        sources.extend((0..40).map(|index| {
            (
                format!("account_registry_{index}.py"),
                format!("def recover_account_registry_{index}():\n    return {index}\n"),
            )
        }));
        sources.extend((0..5).map(|index| {
            (
                format!("legacy_catalog_{index}.py"),
                "class AccountRecovery:\n    def recover(self, account_id):\n        return account_id\n\n    async def recover_async(self, account_id):\n        return account_id\n".to_owned(),
            )
        }));
        let files = sources
            .iter()
            .map(|(path, source)| (path.as_str(), source.as_str()))
            .collect::<Vec<_>>();
        let (repository, state_dir) = publish_csharp_repository(&temp, &files).await;
        let request = ContextRequest {
            repository,
            question: "Find synchronous and asynchronous account recovery symbols and their module-level wrappers.".to_owned(),
            limit: 8,
            max_bytes: 12_288,
            detail: ContextDetail::Compact,
        };
        let mut find_request = context_find_request(&request);
        find_request.max_bytes = MAX_CONTEXT_RESPONSE_BYTES;
        let (pool, _) = find_persisted_with_candidate_limit(
            &find_request,
            &state_dir,
            find_request.limit,
            Some(&request.question),
            None,
            &RetrievalProfile::baseline(),
            None,
        )
        .await
        .expect("bounded general context pool");
        assert_eq!(pool.results.len(), find_request.limit);
        let response = context_persisted(&request, &state_dir)
            .await
            .expect("account recovery context");
        let names = response
            .evidence
            .iter()
            .map(|item| item.symbol.qualified_name.as_str())
            .collect::<std::collections::BTreeSet<_>>();
        let expected = [
            "account_recovery.AccountRecovery.recover",
            "account_recovery.AccountRecovery.recover_async",
            "account_recovery.fetch",
            "account_recovery.fetch_later",
            "account_recovery.item_one",
            "account_recovery.item_two",
            "account_recovery.item_three",
        ];
        assert_eq!(names, std::collections::BTreeSet::from(expected));
        assert_eq!(response.evidence.len(), 7);
        for name in expected {
            let evidence = response
                .evidence
                .iter()
                .find(|item| item.symbol.qualified_name == name)
                .expect("expected symbol evidence");
            assert_eq!(evidence.symbol.path, "account_recovery.py");
        }
        for (name, call, returned, relation, target) in [
            (
                expected[2],
                "AccountRecovery().recover(account_id)",
                "return result",
                "direct_call",
                expected[0],
            ),
            (
                expected[3],
                "AccountRecovery().recover_async(account_id)",
                "return result",
                "direct_call",
                expected[1],
            ),
            (
                expected[4],
                "fetch(account_id)",
                "fetch(account_id)",
                "transitive_call",
                expected[0],
            ),
            (
                expected[5],
                "fetch(account_id)",
                "fetch(account_id)",
                "transitive_call",
                expected[0],
            ),
            (
                expected[6],
                "fetch_later(account_id)",
                "fetch_later(account_id)",
                "transitive_call",
                expected[1],
            ),
        ] {
            let wrapper = response
                .evidence
                .iter()
                .find(|item| item.symbol.qualified_name == name)
                .expect("wrapper evidence");
            assert!(
                wrapper.snippet.text.contains(call),
                "{name}: {}",
                wrapper.snippet.text
            );
            assert!(
                wrapper.snippet.text.contains(returned),
                "{name} return: {}",
                wrapper.snippet.text
            );
            let relationship = wrapper.relationship.as_ref().expect("wrapper relationship");
            assert_eq!(relationship.relationship_kind, relation, "{name}");
            assert_eq!(relationship.target.qualified_name, target, "{name}");
        }
        assert!(response.evidence.len() <= request.limit);
        assert!(response.result_count <= request.limit);
        assert!(serde_json::to_vec(&response).expect("response json").len() <= request.max_bytes);
    }
    #[tokio::test]
    async fn publishing_the_same_generation_is_idempotent() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        fs::write(
            repository.join("Widget.cs"),
            "namespace Synthetic; public sealed class Widget {}",
        )
        .expect("source content");
        let request = IndexRequest {
            repository,
            state_dir,
        };

        let first = publish_index(&request).await.expect("first publication");
        REPOSITORY_EXTRACTION_CALLS.with(|calls| calls.set(0));
        let second = publish_index(&request)
            .await
            .expect("idempotent publication");

        assert!(first.published);
        assert!(!second.published);
        REPOSITORY_EXTRACTION_CALLS.with(|calls| assert_eq!(calls.get(), 0));
        assert_eq!(first.index, second.index);
        assert_eq!(first.node_count, second.node_count);
        assert_eq!(first.edge_count, second.edge_count);
    }

    #[tokio::test]
    async fn next_writer_recovers_staging_only_after_the_previous_writer_exits() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        fs::write(
            repository.join("Widget.cs"),
            "public sealed class Widget {}",
        )
        .expect("source content");
        let repository_state =
            repository_state_root(&state_dir, &repository).expect("repository state path");
        fs::create_dir_all(&repository_state).expect("repository state");
        let lock = WriterLock::acquire(&repository_state, &state_dir).expect("first writer lock");
        let staging = repository_state.join("staging-a1B2c3");
        fs::create_dir(&staging).expect("active staging directory");
        let wal = staging.join("index.db-wal");
        fs::write(&wal, b"unfinished database").expect("staging contents");
        let unrelated = repository_state.join("staging-not-managed");
        fs::create_dir(&unrelated).expect("unrelated directory");

        let request = IndexRequest {
            repository,
            state_dir,
        };
        REPOSITORY_EXTRACTION_CALLS.with(|calls| calls.set(0));
        let error = publish_index(&request)
            .await
            .expect_err("second writer must be rejected");
        assert!(
            matches!(error, RetrievalError::WriterLockConflict),
            "unexpected publication error: {error:?}"
        );
        REPOSITORY_EXTRACTION_CALLS.with(|calls| assert_eq!(calls.get(), 0));
        assert!(wal.is_file(), "active writer's staging must survive");

        drop(lock);
        let response = publish_index(&request).await.expect("recovery publish");
        assert!(response.published);
        assert!(!staging.exists(), "abandoned staging must be reclaimed");
        assert!(unrelated.is_dir(), "unrelated directory must survive");
    }

    #[tokio::test]
    async fn corrupt_exact_manifest_is_not_reported_as_a_missing_index() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        fs::write(
            repository.join("Widget.cs"),
            "public sealed class Widget {}",
        )
        .expect("source content");
        let index = publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("published generation");
        let generation_dir = repository_state_root(&state_dir, &repository)
            .expect("repository state path")
            .join("generations")
            .join(&index.index.generation);
        fs::write(generation_dir.join("manifest.json"), b"not json").expect("corrupt manifest");

        let error = repo_status(&StatusRequest {
            repository,
            state_dir,
        })
        .await
        .expect_err("corrupt exact manifest must surface");
        assert!(matches!(error, RetrievalError::CorruptManifest));
    }

    #[tokio::test]
    async fn status_rejects_foreign_identity_in_exact_generation_directory() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        fs::write(
            repository.join("Widget.cs"),
            "public sealed class Widget {}",
        )
        .expect("source content");
        let index = publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("published generation");
        let manifest_path = repository_state_root(&state_dir, &repository)
            .expect("repository state path")
            .join("generations")
            .join(&index.index.generation)
            .join("manifest.json");
        let mut manifest: GenerationManifest =
            serde_json::from_slice(&fs::read(&manifest_path).expect("manifest bytes"))
                .expect("manifest");
        manifest.repository_identity = "0".repeat(64);
        fs::write(
            &manifest_path,
            serde_json::to_vec_pretty(&manifest).expect("foreign manifest bytes"),
        )
        .expect("foreign manifest");

        let error = repo_status(&StatusRequest {
            repository,
            state_dir,
        })
        .await
        .expect_err("foreign exact manifest must not be ready");
        assert!(matches!(error, RetrievalError::CorruptManifest));
    }

    #[tokio::test]
    async fn published_database_bytes_are_bound_to_the_manifest() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        fs::write(
            repository.join("Widget.cs"),
            "public sealed class Widget {}",
        )
        .expect("source content");
        let index = publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("published generation");
        let database_path = repository_state_root(&state_dir, &repository)
            .expect("repository state path")
            .join("generations")
            .join(&index.index.generation)
            .join("index.db");
        fs::write(database_path, b"corrupt database bytes").expect("corrupt database");

        let status_error = repo_status(&StatusRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect_err("status must not report a corrupt database as ready");
        assert!(matches!(status_error, RetrievalError::CorruptManifest));

        let error = find_persisted(
            &FindRequest {
                repository,
                query: "Widget".to_owned(),
                limit: 10,
                max_bytes: 8_192,
            },
            &state_dir,
        )
        .await
        .expect_err("database digest mismatch must surface");
        assert!(matches!(error, RetrievalError::CorruptManifest));
    }

    #[tokio::test]
    async fn smart_context_v2_surfaces_type_dependents_when_impact_is_empty() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("repo");
        let state = dir.path().join("state");
        std::fs::create_dir_all(&repo).unwrap();
        std::fs::write(
            repo.join("WidgetService.cs"),
            "namespace Demo;
public interface IWidgetService { void Run(); }
public sealed class WidgetService : IWidgetService { public void Run() {} }
",
        )
        .unwrap();
        std::fs::write(
            repo.join("ConsumerService.cs"),
            "namespace Demo;
public sealed class ConsumerService { private readonly IWidgetService _svc; public ConsumerService(IWidgetService svc) { _svc = svc; } }
",
        )
        .unwrap();
        publish_index(&IndexRequest {
            repository: repo.clone(),
            state_dir: state.clone(),
        })
        .await
        .unwrap();
        let resp = context_persisted_with_profile(
            &ContextRequest {
                repository: repo,
                question: "Which services depend on WidgetService?".to_owned(),
                limit: 10,
                max_bytes: 32_768,
                detail: ContextDetail::Compact,
            },
            &state,
            &RetrievalProfile::shipped_default(),
        )
        .await
        .unwrap();
        assert!(
            resp.evidence
                .iter()
                .any(|e| e.symbol.path.ends_with("ConsumerService.cs")),
            "expected ConsumerService evidence, got: {:?}",
            resp.evidence
                .iter()
                .map(|e| (&e.symbol.qualified_name, e.reason))
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn racy_clean_mtime_rejects_fresh_files_and_accepts_old_files() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("sample.cs");
        std::fs::write(&file, "class Sample {}").unwrap();
        let meta = fs::metadata(&file).unwrap();
        let now = meta.modified().unwrap();
        assert!(racy_clean_mtime(&meta, now).is_none());
        assert!(racy_clean_mtime(&meta, now + std::time::Duration::from_secs(1)).is_none());
        assert!(racy_clean_mtime(&meta, now + std::time::Duration::from_secs(3)).is_some());
    }

    #[tokio::test]
    async fn warm_query_does_not_revalidate_incremental_file_parts() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        fs::write(
            repository.join("Widget.cs"),
            "namespace Synthetic; public sealed class Widget {}",
        )
        .expect("source content");
        let index = publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("published generation");
        let generation_dir = repository_state_root(&state_dir, &repository)
            .expect("repository state path")
            .join("generations")
            .join(&index.index.generation);
        let manifest = read_generation_manifest(&generation_dir).expect("manifest");
        let descriptor = manifest.file_parts.first().expect("file part descriptor");
        fs::write(
            file_part_path(&generation_dir.join("parts"), &descriptor.path),
            b"corrupt update-only sidecar",
        )
        .expect("corrupt file part");

        let status_error = repo_status(&StatusRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect_err("full integrity status must validate update sidecars");
        assert!(matches!(status_error, RetrievalError::CorruptManifest));

        let response = find_persisted(
            &FindRequest {
                repository,
                query: "Widget".to_owned(),
                limit: 10,
                max_bytes: 8_192,
            },
            &state_dir,
        )
        .await
        .expect("query should rely on the manifest-bound database, not update sidecars");
        assert!(response
            .results
            .iter()
            .any(|result| result.name == "Widget"));
    }

    #[tokio::test]
    async fn warm_query_rejects_unbound_database_wal_frames() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        fs::write(
            repository.join("Widget.cs"),
            "namespace Synthetic; public sealed class Widget {}",
        )
        .expect("source content");
        let index = publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("published generation");
        let generation_dir = repository_state_root(&state_dir, &repository)
            .expect("repository state path")
            .join("generations")
            .join(&index.index.generation);
        fs::write(generation_dir.join("index.db-wal"), b"unbound wal frames")
            .expect("unexpected WAL content");

        let error = find_persisted(
            &FindRequest {
                repository,
                query: "Widget".to_owned(),
                limit: 10,
                max_bytes: 8_192,
            },
            &state_dir,
        )
        .await
        .expect_err("unbound WAL content must not affect immutable reads");
        assert!(matches!(error, RetrievalError::CorruptManifest));
    }

    #[tokio::test]
    async fn persisted_database_search_matches_fresh_find_results() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        fs::write(
            repository.join("Update.cs"),
            "namespace Synthetic { public sealed class UpdateOrchestrator {} public sealed class UpdateOrchestratorFactory {} }",
        )
        .expect("source content");
        let request = FindRequest {
            repository: repository.clone(),
            query: "UpdateOrchestrator".to_owned(),
            limit: 10,
            max_bytes: 16_384,
        };
        let fresh = find(&request).expect("fresh query");
        publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("published generation");
        let persisted = find_persisted(&request, &state_dir)
            .await
            .expect("persisted query");

        assert_eq!(
            serde_json::to_value(&fresh.results).expect("fresh facts"),
            serde_json::to_value(&persisted.results).expect("persisted facts")
        );
        assert_eq!(fresh.result_count, persisted.result_count);
        assert_eq!(fresh.omitted_count, persisted.omitted_count);
    }

    #[tokio::test]
    async fn warm_query_rejects_manifest_node_count_drift() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        fs::write(
            repository.join("Widgets.cs"),
            "namespace Synthetic { public sealed class Widget {} public sealed class WidgetFactory {} }",
        )
        .expect("source content");
        let request = FindRequest {
            repository: repository.clone(),
            query: "Widget".to_owned(),
            limit: 1,
            max_bytes: 16_384,
        };
        let index = publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("published generation");
        let generation_dir = repository_state_root(&state_dir, &repository)
            .expect("repository state path")
            .join("generations")
            .join(&index.index.generation);
        let manifest_path = generation_dir.join("manifest.json");
        let mut manifest = read_generation_manifest(&generation_dir).expect("manifest");
        manifest.node_count = 1;
        fs::write(
            manifest_path,
            serde_json::to_vec_pretty(&manifest).expect("manifest bytes"),
        )
        .expect("lowered manifest node count");

        let error = find_persisted(&request, &state_dir)
            .await
            .expect_err("manifest count must remain bound to the database");
        assert!(matches!(error, RetrievalError::CorruptManifest));
    }

    #[tokio::test]
    async fn empty_find_query_is_rejected_before_engine_search() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        fs::write(
            repository.join("Widget.cs"),
            "public sealed class Widget {}",
        )
        .expect("source content");
        let request = FindRequest {
            repository: repository.clone(),
            query: "  ".to_owned(),
            limit: 10,
            max_bytes: 8_192,
        };

        assert!(matches!(find(&request), Err(RetrievalError::InvalidQuery)));
        publish_index(&IndexRequest {
            repository,
            state_dir: state_dir.clone(),
        })
        .await
        .expect("published generation");
        assert!(matches!(
            find_persisted(&request, &state_dir).await,
            Err(RetrievalError::InvalidQuery)
        ));
    }

    #[test]
    fn excluded_oversized_file_state_changes_the_generation() {
        let temp = tempfile::tempdir().expect("temp directory");
        let source_path = temp.path().join("Oversized.cs");
        let source = File::create(&source_path).expect("source file");
        source
            .set_len(MAX_SOURCE_FILE_BYTES + 1)
            .expect("first oversized length");
        let first = fingerprint_repository(temp.path()).expect("first fingerprint");
        source
            .set_len(MAX_SOURCE_FILE_BYTES + 2)
            .expect("second oversized length");
        let second = fingerprint_repository(temp.path()).expect("second fingerprint");

        assert_ne!(first.generation, second.generation);
    }

    #[tokio::test]
    async fn stale_status_selects_the_last_published_generation() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        let source_path = repository.join("Widget.cs");
        fs::write(&source_path, "public sealed class Widget { public int A; }")
            .expect("first source");
        let first = publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("first generation");
        fs::write(&source_path, "public sealed class Widget { public int B; }")
            .expect("second source");
        let second = publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("second generation");
        assert_ne!(first.index.generation, second.index.generation);

        fs::write(&source_path, "public sealed class Widget { public int C; }")
            .expect("unpublished source");
        let status = repo_status(&StatusRequest {
            repository,
            state_dir,
        })
        .await
        .expect("stale status");
        assert!(status.stale);
        assert_eq!(status.index, Some(second.index));
    }

    #[tokio::test]
    async fn incremental_update_reuses_unchanged_parts_and_rebuilds_a_generation() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        fs::write(
            repository.join("Widget.cs"),
            "public sealed class Widget { public int A; }",
        )
        .expect("widget source");
        fs::write(
            repository.join("Stable.cs"),
            "public sealed class Stable {}",
        )
        .expect("stable source");
        fs::write(
            repository.join("Legacy.cs"),
            "public sealed class Legacy {}",
        )
        .expect("legacy source");
        let initial = publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("initial generation");

        fs::write(
            repository.join("Widget.cs"),
            "public sealed class Widget { public int B; }",
        )
        .expect("changed widget");
        fs::write(
            repository.join("NewThing.cs"),
            "public sealed class NewThing {}",
        )
        .expect("new source");
        fs::remove_file(repository.join("Legacy.cs")).expect("deleted legacy");
        let updated = update_index(&UpdateRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("incremental update");
        assert!(updated.published);
        assert_ne!(updated.index.generation, initial.index.generation);
        assert_eq!(updated.added_file_count, 1);
        assert_eq!(updated.changed_file_count, 1);
        assert_eq!(updated.deleted_file_count, 1);
        assert_eq!(updated.reused_file_count, 1);
        assert_eq!(updated.extracted_file_count, 2);

        REPOSITORY_EXTRACTION_CALLS.with(|calls| calls.set(0));
        let repeat = update_index(&UpdateRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("idempotent update");
        assert!(!repeat.published);
        assert_eq!(repeat.index.generation, updated.index.generation);
        assert_eq!(repeat.reused_file_count, 3);
        assert_eq!(repeat.extracted_file_count, 0);
        REPOSITORY_EXTRACTION_CALLS.with(|calls| assert_eq!(calls.get(), 0));

        let new_results = find_persisted(
            &FindRequest {
                repository: repository.clone(),
                query: "NewThing".to_owned(),
                limit: 10,
                max_bytes: 8_192,
            },
            &state_dir,
        )
        .await
        .expect("new symbol query");
        assert!(new_results
            .results
            .iter()
            .any(|result| result.name == "NewThing"));
        let legacy_results = find_persisted(
            &FindRequest {
                repository: repository.clone(),
                query: "Legacy".to_owned(),
                limit: 10,
                max_bytes: 8_192,
            },
            &state_dir,
        )
        .await
        .expect("deleted symbol query");
        assert!(legacy_results.results.is_empty());

        let persisted = load_published_repository(&repository, &state_dir)
            .await
            .expect("persisted incremental graph");
        let fresh = extract_repository(&repository).expect("fresh full graph");
        let fresh_parts = crate::semantic_index_tests::parts_with_detached_unresolved_refs(&fresh);
        validate_parts_match_database(
            &fresh_parts,
            &persisted.nodes,
            &persisted.edges,
            &persisted.unresolved_refs,
        )
        .expect("incremental graph must equal fresh full extraction");
    }

    #[tokio::test]
    async fn incremental_update_drops_stale_edges_from_reused_reference_sites() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        let fresh_state_dir = temp.path().join("fresh-state");
        fs::create_dir(&repository).expect("repository directory");
        fs::write(
            repository.join("Caller.cs"),
            "public sealed class Caller { public void Test() { Ping(); } }",
        )
        .expect("caller source");
        fs::write(
            repository.join("First.cs"),
            "public sealed class First { public void Ping() {} }",
        )
        .expect("first target source");

        publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("initial generation");
        let initial = load_published_repository(&repository, &state_dir)
            .await
            .expect("initial graph");
        let caller = initial
            .nodes
            .iter()
            .find(|node| node.file_path == "Caller.cs" && node.name == "Test")
            .expect("caller method");
        assert_eq!(
            initial
                .edges
                .iter()
                .filter(|edge| edge.source == caller.id && edge.kind == EdgeKind::Calls)
                .count(),
            1,
            "the initial reference should resolve to First.Ping"
        );

        fs::write(
            repository.join("Second.cs"),
            "public sealed class Second { public void Ping() {} }",
        )
        .expect("conflicting target source");
        let updated = update_index(&UpdateRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("incremental update");
        assert_eq!(updated.reused_file_count, 2);

        let incremental = load_published_repository(&repository, &state_dir)
            .await
            .expect("incremental graph");
        let caller = incremental
            .nodes
            .iter()
            .find(|node| node.file_path == "Caller.cs" && node.name == "Test")
            .expect("reused caller method");
        assert!(incremental
            .edges
            .iter()
            .all(|edge| edge.source != caller.id || edge.kind != EdgeKind::Calls));

        publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: fresh_state_dir.clone(),
        })
        .await
        .expect("fresh full generation");
        let fresh = load_published_repository(&repository, &fresh_state_dir)
            .await
            .expect("fresh full graph");
        assert_eq!(
            canonical_edge_rows(&incremental.edges).expect("incremental edge rows"),
            canonical_edge_rows(&fresh.edges).expect("fresh edge rows")
        );
    }

    #[tokio::test]
    async fn incremental_update_drops_carried_edges_to_moved_interfaces() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        let fresh_state_dir = temp.path().join("fresh-state");
        fs::create_dir(&repository).expect("repository directory");
        fs::write(repository.join("Shape.cs"), "public interface IShape {}\n")
            .expect("interface source");
        fs::write(
            repository.join("Circle.cs"),
            "public sealed class Circle : IShape {}\n",
        )
        .expect("implementation source");
        publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("initial generation");
        let initial = load_published_repository(&repository, &state_dir)
            .await
            .expect("initial graph");
        let circle = initial
            .nodes
            .iter()
            .find(|node| node.file_path == "Circle.cs" && node.name == "Circle")
            .expect("implementation class");
        let interface = initial
            .nodes
            .iter()
            .find(|node| node.name == "IShape")
            .expect("interface");
        assert!(
            initial.edges.iter().any(|edge| edge.source == circle.id
                && edge.target == interface.id
                && edge.kind == EdgeKind::Implements),
            "the base list should resolve to an implements edge"
        );

        // A line above the interface changes its node id (ids hash the line number), so the
        // implementation's carried edge targets a node that no longer exists.
        fs::write(
            repository.join("Shape.cs"),
            "\npublic interface IShape {}\n",
        )
        .expect("shifted interface source");
        let updated = update_index(&UpdateRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("incremental update after moving the interface");
        assert_eq!(updated.reused_file_count, 1);

        let incremental = load_published_repository(&repository, &state_dir)
            .await
            .expect("incremental graph");
        publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: fresh_state_dir.clone(),
        })
        .await
        .expect("fresh full generation");
        let fresh = load_published_repository(&repository, &fresh_state_dir)
            .await
            .expect("fresh full graph");
        assert_eq!(
            canonical_edge_rows(&incremental.edges).expect("incremental edge rows"),
            canonical_edge_rows(&fresh.edges).expect("fresh edge rows")
        );
    }

    #[tokio::test]
    async fn failed_generation_rename_discards_its_staging_directory() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        fs::write(
            repository.join("Caller.cs"),
            "public sealed class Caller {}\n",
        )
        .expect("caller source");
        let state_root = repository_state_root(
            &external_state_dir(&repository, &state_dir).expect("external state directory"),
            &repository,
        )
        .expect("repository state root");
        let generations = state_root.join("generations");
        fs::create_dir_all(&generations).expect("generations directory");
        // A file where the generation directory must go makes the final rename fail.
        let generation = fingerprint_repository_with_embedding(&repository, None, None)
            .expect("fingerprint")
            .generation;
        fs::write(generations.join(&generation), "not a generation").expect("blocking file");

        let error = publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect_err("publishing onto a file must fail");
        assert!(matches!(
            error,
            RetrievalError::StateIo {
                operation: "publish_generation",
                ..
            }
        ));
        let leftovers: Vec<String> = fs::read_dir(&state_root)
            .expect("state root listing")
            .map(|entry| {
                entry
                    .expect("state entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .filter(|name| name.starts_with("staging-"))
            .collect();
        assert!(
            leftovers.is_empty(),
            "leaked staging directories: {leftovers:?}"
        );
    }

    #[tokio::test]
    async fn name_family_siblings_only_fill_free_window_slots() {
        let temp = tempfile::tempdir().expect("temp directory");
        let order = "def order_processor_run():\n    return 1\n\ndef order_processor_list():\n    return 2\n\n";
        let legacy = "def order_processor_run_legacy():\n    return 3\n\ndef order_processor_run_batch():\n    return 4\n";
        let (repository, state_dir) = publish_csharp_repository(
            &temp,
            &[("backend/order.py", order), ("backend/legacy.py", legacy)],
        )
        .await;
        let find = |limit: usize| FindRequest {
            repository: repository.clone(),
            query: "order_processor_run".to_owned(),
            limit,
            max_bytes: 8_192,
        };
        let reasons = |response: &FindResponse| -> Vec<&'static str> {
            response
                .results
                .iter()
                .map(|result| result.match_reason)
                .collect()
        };
        // Three ranked matches fill a window of two or three, so the same-module sibling is withheld.
        for (limit, expected) in [
            (2, vec!["exact_name", "text_contains"]),
            (3, vec!["exact_name", "text_contains", "text_contains"]),
        ] {
            let response = find_persisted_with_profile(
                &find(limit),
                &state_dir,
                &RetrievalProfile::baseline(),
            )
            .await
            .expect("full-window find");
            assert_eq!(reasons(&response), expected, "limit {limit}");
        }
        // With room, the sibling follows the exact match and the ranked matches keep their order.
        let response =
            find_persisted_with_profile(&find(10), &state_dir, &RetrievalProfile::baseline())
                .await
                .expect("roomy find");
        assert_eq!(
            reasons(&response),
            vec![
                "exact_name",
                "name_family",
                "text_contains",
                "text_contains"
            ]
        );
    }

    #[tokio::test]
    async fn name_family_flag_off_withholds_siblings_on_roomy_window() {
        let temp = tempfile::tempdir().expect("temp directory");
        let order = "def order_processor_run():\n    return 1\n\ndef order_processor_list():\n    return 2\n\n";
        let legacy = "def order_processor_run_legacy():\n    return 3\n\ndef order_processor_run_batch():\n    return 4\n";
        let (repository, state_dir) = publish_csharp_repository(
            &temp,
            &[("backend/order.py", order), ("backend/legacy.py", legacy)],
        )
        .await;
        let request = FindRequest {
            repository,
            query: "order_processor_run".to_owned(),
            limit: 10,
            max_bytes: 8_192,
        };
        let mut off = RetrievalProfile::baseline();
        off.name_family = false;
        let response = find_persisted_with_profile(&request, &state_dir, &off)
            .await
            .expect("find with name_family off");
        assert!(
            response
                .results
                .iter()
                .all(|result| result.match_reason != "name_family"),
            "name_family off must add no siblings"
        );
    }

    #[tokio::test]
    async fn pascal_case_lookup_adds_no_name_family_rows() {
        let temp = tempfile::tempdir().expect("temp directory");
        let order = "class OrderProcessor:\n    def run(self):\n        return 1\n\nclass OrderProcessorList:\n    def run(self):\n        return 2\n";
        let (repository, state_dir) =
            publish_csharp_repository(&temp, &[("backend/order.py", order)]).await;
        let request = FindRequest {
            repository,
            query: "OrderProcessor".to_owned(),
            limit: 10,
            max_bytes: 8_192,
        };
        let response =
            find_persisted_with_profile(&request, &state_dir, &RetrievalProfile::baseline())
                .await
                .expect("find PascalCase query");
        assert!(
            response
                .results
                .iter()
                .all(|result| result.match_reason != "name_family"),
            "a PascalCase lookup must add no name-family rows"
        );
    }

    #[tokio::test]
    async fn update_rejects_a_tampered_file_part() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        fs::write(
            repository.join("Widget.cs"),
            "public sealed class Widget {}",
        )
        .expect("source content");
        let index = publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("published generation");
        let generation_dir = repository_state_root(&state_dir, &repository)
            .expect("repository state path")
            .join("generations")
            .join(&index.index.generation);
        let manifest = read_generation_manifest(&generation_dir).expect("manifest");
        let descriptor = manifest.file_parts.first().expect("file part descriptor");
        fs::write(
            file_part_path(&generation_dir.join("parts"), &descriptor.path),
            b"tampered file part",
        )
        .expect("tampered part");

        let error = update_index(&UpdateRequest {
            repository,
            state_dir,
        })
        .await
        .expect_err("tampered part must stop update");
        assert!(matches!(error, RetrievalError::CorruptManifest));
    }

    #[tokio::test]
    async fn coherent_sidecar_drift_is_rejected_when_database_facts_differ() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        fs::write(
            repository.join("Widget.cs"),
            "public sealed class Widget {}",
        )
        .expect("source content");
        let index = publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("published generation");
        let generation_dir = repository_state_root(&state_dir, &repository)
            .expect("repository state path")
            .join("generations")
            .join(&index.index.generation);
        let manifest_path = generation_dir.join("manifest.json");
        let mut manifest = read_generation_manifest(&generation_dir).expect("manifest");
        let descriptor = manifest
            .file_parts
            .first_mut()
            .expect("file part descriptor");
        let part_path = file_part_path(&generation_dir.join("parts"), &descriptor.path);
        let mut part =
            decode_file_part(&fs::read(&part_path).expect("file part bytes")).expect("file part");
        let node = part.nodes.first_mut().expect("extracted node");
        node.name = "TamperedWidget".to_owned();
        let part_bytes = encode_file_part(&part).expect("tampered part bytes");
        descriptor.part_sha256 = hex::encode(Sha256::digest(&part_bytes));
        fs::write(&part_path, part_bytes).expect("coherently tampered part");
        fs::write(
            &manifest_path,
            serde_json::to_vec_pretty(&manifest).expect("tampered manifest bytes"),
        )
        .expect("tampered manifest");

        let error = repo_status(&StatusRequest {
            repository,
            state_dir,
        })
        .await
        .expect_err("sidecar facts must remain bound to the database");
        assert!(matches!(error, RetrievalError::CorruptManifest));
    }

    #[tokio::test]
    async fn legacy_generation_requires_reindex_and_can_coexist_with_current_generation() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        fs::write(
            repository.join("Widget.cs"),
            "public sealed class Widget {}",
        )
        .expect("source content");
        let initial = publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("published generation");
        let generations = repository_state_root(&state_dir, &repository)
            .expect("repository state path")
            .join("generations");
        let current_dir = generations.join(&initial.index.generation);
        let legacy_dir = generations.join("f".repeat(64));
        fs::rename(&current_dir, &legacy_dir).expect("legacy generation directory");
        let manifest_path = legacy_dir.join("manifest.json");
        let mut manifest: serde_json::Value =
            serde_json::from_slice(&fs::read(&manifest_path).expect("manifest bytes"))
                .expect("manifest json");
        manifest["schema_version"] = serde_json::Value::from(1);
        manifest
            .as_object_mut()
            .expect("manifest object")
            .remove("file_parts");
        fs::write(
            &manifest_path,
            serde_json::to_vec_pretty(&manifest).expect("legacy manifest bytes"),
        )
        .expect("legacy manifest");

        let status_error = repo_status(&StatusRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect_err("legacy status requires migration");
        assert!(matches!(
            status_error,
            RetrievalError::IndexMigrationRequired
        ));
        let update_error = update_index(&UpdateRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect_err("legacy update requires full reindex");
        assert!(matches!(
            update_error,
            RetrievalError::IndexMigrationRequired
        ));

        let reindexed = publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("explicit full reindex");
        assert!(reindexed.published);
        assert!(legacy_dir.is_dir());
        assert!(generations.join(&reindexed.index.generation).is_dir());
        let status = repo_status(&StatusRequest {
            repository,
            state_dir,
        })
        .await
        .expect("current status ignores legacy generation");
        assert!(status.ready);
        assert!(!status.stale);
        assert_eq!(status.index, Some(reindexed.index));
    }

    #[tokio::test]
    async fn update_rejects_reuse_from_a_different_extractor_version() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        fs::write(
            repository.join("Widget.cs"),
            "public sealed class Widget {}",
        )
        .expect("source content");
        let index = publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("published generation");
        let generation_dir = repository_state_root(&state_dir, &repository)
            .expect("repository state path")
            .join("generations")
            .join(&index.index.generation);
        let manifest_path = generation_dir.join("manifest.json");
        let mut manifest = read_generation_manifest(&generation_dir).expect("manifest");
        manifest.extractor_versions = vec!["tokensave-csharp-tree-sitter@older".to_owned()];
        fs::write(
            manifest_path,
            serde_json::to_vec_pretty(&manifest).expect("old extractor manifest bytes"),
        )
        .expect("old extractor manifest");

        let error = update_index(&UpdateRequest {
            repository,
            state_dir,
        })
        .await
        .expect_err("old extractor parts must not be reused");
        assert!(matches!(error, RetrievalError::IndexMigrationRequired));
    }

    #[tokio::test]
    async fn duplicate_file_part_descriptors_are_rejected() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        fs::write(
            repository.join("Widget.cs"),
            "public sealed class Widget {}",
        )
        .expect("source content");
        let index = publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("published generation");
        let generation_dir = repository_state_root(&state_dir, &repository)
            .expect("repository state path")
            .join("generations")
            .join(&index.index.generation);
        let manifest_path = generation_dir.join("manifest.json");
        let mut manifest = read_generation_manifest(&generation_dir).expect("manifest");
        manifest
            .file_parts
            .push(manifest.file_parts.first().expect("file part").clone());
        fs::write(
            manifest_path,
            serde_json::to_vec_pretty(&manifest).expect("duplicate manifest bytes"),
        )
        .expect("duplicate manifest");

        let error = repo_status(&StatusRequest {
            repository,
            state_dir,
        })
        .await
        .expect_err("duplicate file part paths must be rejected");
        assert!(matches!(error, RetrievalError::CorruptManifest));
    }

    #[test]
    fn private_state_keys_do_not_collide_for_same_named_repositories() {
        let temp = tempfile::tempdir().expect("temp directory");
        let left = temp.path().join("left").join("repository");
        let right = temp.path().join("right").join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir_all(&left).expect("left repository");
        fs::create_dir_all(&right).expect("right repository");

        assert_ne!(
            repository_state_root(&state_dir, &left).expect("left state key"),
            repository_state_root(&state_dir, &right).expect("right state key")
        );
    }

    #[cfg(not(windows))]
    #[test]
    fn private_state_keys_preserve_case_on_case_sensitive_platforms() {
        let temp = tempfile::tempdir().expect("temp directory");
        let upper = temp.path().join("Repo");
        let lower = temp.path().join("repo");
        let state_dir = temp.path().join("state");
        fs::create_dir(&upper).expect("upper repository");
        fs::create_dir(&lower).expect("lower repository");

        assert_ne!(
            repository_state_root(&state_dir, &upper).expect("upper state key"),
            repository_state_root(&state_dir, &lower).expect("lower state key")
        );
    }

    #[test]
    fn bounded_state_reads_reject_oversized_files() {
        let temp = tempfile::tempdir().expect("temp directory");
        let path = temp.path().join("state.json");
        fs::write(&path, b"12345").expect("state bytes");

        let error = read_bounded_state_file(&path, 4, "read_test_state")
            .expect_err("oversized state must be rejected");
        assert!(
            matches!(
                error,
                RetrievalError::IndexLimitExceeded {
                    limit: "read_test_state",
                    observed: 5,
                    max: 4,
                }
            ),
            "{error:?}"
        );
    }

    #[tokio::test]
    async fn state_directory_inside_repository_is_rejected_without_creating_it() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        fs::create_dir(&repository).expect("repository directory");
        let state_dir = repository.join("nested").join("state");

        let error = repo_status(&StatusRequest {
            repository,
            state_dir: state_dir.clone(),
        })
        .await
        .expect_err("state inside the repository must be rejected");
        assert!(matches!(error, RetrievalError::InvalidStateDirectory));
        assert!(!state_dir.exists());
    }

    #[tokio::test]
    async fn state_directory_cannot_enter_repository_through_missing_parent_and_dotdot() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        fs::create_dir(&repository).expect("repository directory");
        let state_dir = temp
            .path()
            .join("missing-parent")
            .join("..")
            .join("repository")
            .join("state");

        let error = repo_status(&StatusRequest {
            repository: repository.clone(),
            state_dir,
        })
        .await
        .expect_err("dotdot state path inside repository must be rejected");
        assert!(matches!(error, RetrievalError::InvalidStateDirectory));
        assert!(!repository.join("state").exists());
        assert!(!temp.path().join("missing-parent").exists());
    }

    #[tokio::test]
    async fn status_without_a_published_generation_is_ready_false_not_an_io_error() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        fs::write(
            repository.join("Widget.cs"),
            "public sealed class Widget {}",
        )
        .expect("source content");

        let status = repo_status(&StatusRequest {
            repository,
            state_dir,
        })
        .await
        .expect("unindexed status");
        assert!(!status.ready);
        assert!(!status.stale);
        assert!(status.index.is_none());
    }

    #[test]
    fn context_rejects_inputs_beyond_the_versioned_contract() {
        let temp = tempfile::tempdir().expect("temp directory");
        fs::write(
            temp.path().join("Widget.cs"),
            "public sealed class Widget {}",
        )
        .expect("source content");
        let request = |question: String, limit: usize, max_bytes: usize| ContextRequest {
            repository: temp.path().to_path_buf(),
            question,
            limit,
            max_bytes,
            detail: ContextDetail::Compact,
        };

        assert!(matches!(
            context(&request(
                "Widget".to_owned(),
                MAX_CONTEXT_RESULTS + 1,
                4_096
            )),
            Err(RetrievalError::ResponseBudgetTooSmall)
        ));
        assert!(matches!(
            context(&request(
                "Widget".to_owned(),
                8,
                MAX_CONTEXT_RESPONSE_BYTES + 1
            )),
            Err(RetrievalError::ResponseBudgetTooSmall)
        ));
        assert!(matches!(
            context(&request(
                "W".repeat(MAX_CONTEXT_QUESTION_CHARS + 1),
                8,
                4_096
            )),
            Err(RetrievalError::InvalidQuery)
        ));
    }

    #[test]
    fn context_selects_qualified_symbol_and_bounded_relative_snippet() {
        let temp = tempfile::tempdir().expect("temp directory");
        fs::write(
            temp.path().join("Widget.cs"),
            "namespace Synthetic;\npublic sealed class Widget { public void Execute() {} }",
        )
        .expect("source content");

        let response = context(&ContextRequest {
            repository: temp.path().to_path_buf(),
            question: "Where is Synthetic.Widget defined?".to_owned(),
            limit: 8,
            max_bytes: 4_096,
            detail: ContextDetail::Compact,
        })
        .expect("bounded context");

        let evidence = response
            .evidence
            .iter()
            .find(|item| item.symbol.qualified_name == "Synthetic.Widget")
            .expect("widget context evidence");
        assert_eq!(evidence.provenance.path, "Widget.cs");
        assert!(evidence.snippet.text.contains("Widget"));
        assert!(!Path::new(&evidence.provenance.path).is_absolute());
        assert!(serde_json::to_vec(&response).expect("response json").len() <= 4_096);

        let graph_question = context(&ContextRequest {
            repository: temp.path().to_path_buf(),
            question: "What code exercises Synthetic.Widget?".to_owned(),
            limit: 8,
            max_bytes: 4_096,
            detail: ContextDetail::Compact,
        })
        .expect("partial graph context");
        assert!(graph_question
            .unsupported_semantics
            .iter()
            .any(|value| value == "graph_context_planning_pending"));
    }

    #[test]
    fn exact_csharp_symbol_is_returned_with_relative_provenance() {
        let temp = tempfile::tempdir().expect("temp directory");
        let mut source = fs::File::create(temp.path().join("Widget.cs")).expect("source file");
        writeln!(
            source,
            "namespace Synthetic; public sealed class Widget {{}}"
        )
        .expect("source content");

        let response = find(&FindRequest {
            repository: temp.path().to_path_buf(),
            query: "Widget".to_owned(),
            limit: 10,
            max_bytes: 4_096,
        })
        .expect("find response");

        let widget = response
            .results
            .iter()
            .find(|result| result.name == "Widget")
            .expect("Widget result");
        assert_eq!(widget.path, "Widget.cs");
        assert_eq!(widget.qualified_name, "Synthetic.Widget");
        assert_eq!(widget.match_reason, "exact_name");
        assert!(!Path::new(&widget.path).is_absolute());
    }

    #[test]
    fn exact_find_distinguishes_symbols_in_multiple_block_namespaces() {
        let temp = tempfile::tempdir().expect("temp directory");
        let mut source = fs::File::create(temp.path().join("Widgets.cs")).expect("source file");
        writeln!(
            source,
            "namespace Alpha {{ public sealed class Widget {{}} }}\nnamespace Beta {{ public sealed class Widget {{}} }}"
        )
        .expect("source content");

        let response = find(&FindRequest {
            repository: temp.path().to_path_buf(),
            query: "Widget".to_owned(),
            limit: 10,
            max_bytes: 8_192,
        })
        .expect("find response");

        let mut names: Vec<_> = response
            .results
            .iter()
            .filter(|result| result.name == "Widget")
            .map(|result| result.qualified_name.as_str())
            .collect();
        names.sort_unstable();
        assert_eq!(names, ["Alpha.Widget", "Beta.Widget"]);

        let mut symbol_ids: Vec<_> = response
            .results
            .iter()
            .filter(|result| result.name == "Widget")
            .map(|result| result.symbol_id.as_str())
            .collect();
        symbol_ids.sort_unstable();
        symbol_ids.dedup();
        assert_eq!(symbol_ids.len(), 2);
    }

    #[tokio::test]
    async fn relationships_rejects_depth_not_yet_supported() {
        let temp = tempfile::tempdir().expect("temp directory");
        let error = relationships(&RelationshipsRequest {
            symbol_id: None,
            repository: temp.path().to_path_buf(),
            symbol: "Synthetic.Target.Execute".to_owned(),
            kind: RelationshipQueryKind::Callers,
            depth: 3,
            limit: 10,
            max_bytes: 8_192,
        })
        .await
        .expect_err("depth 3 must not be silently reported as depth 2");

        assert!(matches!(
            error,
            RetrievalError::UnsupportedRelationshipDepth(3)
        ));
    }

    #[tokio::test]
    async fn relationship_query_id_includes_response_budget() {
        let temp = tempfile::tempdir().expect("temp directory");
        let request = |max_bytes| RelationshipsRequest {
            symbol_id: None,
            repository: temp.path().to_path_buf(),
            symbol: "Synthetic.Target.Execute".to_owned(),
            kind: RelationshipQueryKind::Callers,
            depth: 1,
            limit: 10,
            max_bytes,
        };

        let smaller = relationships(&request(8_192))
            .await
            .expect("smaller-budget response");
        let larger = relationships(&request(16_384))
            .await
            .expect("larger-budget response");

        assert_ne!(smaller.query_id, larger.query_id);
    }

    #[test]
    fn find_reports_and_skips_source_files_over_the_size_bound() {
        let temp = tempfile::tempdir().expect("temp directory");
        let source = fs::File::create(temp.path().join("Oversized.cs")).expect("source file");
        source
            .set_len(MAX_SOURCE_FILE_BYTES + 1)
            .expect("oversized sparse source");

        let response = find(&FindRequest {
            repository: temp.path().to_path_buf(),
            query: "Anything".to_owned(),
            limit: 10,
            max_bytes: 8_192,
        })
        .expect("bounded response");

        assert!(response.results.is_empty());
        assert!(response
            .warnings
            .iter()
            .any(|warning| warning == "source_file_too_large:Oversized.cs"));
        assert!(response
            .unsupported_semantics
            .iter()
            .any(|item| item == "partial_repository_index"));
    }

    #[test]
    fn discovery_honors_ignore_rules_and_prunes_machine_directories() {
        let temp = tempfile::tempdir().expect("temp directory");
        let root = temp.path();
        for directory in ["src", ".tmp", "target", "node_modules", "obj"] {
            fs::create_dir_all(root.join(directory)).expect("fixture directory");
        }
        fs::write(root.join(".gitignore"), "ignored.py\nobj/\n").expect("gitignore");
        fs::write(root.join("src").join("lib.rs"), "pub fn kept() {}\n").expect("kept source");
        for ignored in [
            ".tmp/skipped.rs",
            "target/skipped.py",
            "node_modules/skipped.cs",
            "obj/skipped.cs",
            "ignored.py",
        ] {
            fs::write(root.join(ignored), "// ignored\n").expect("ignored source");
        }

        let discovery = discover_source_files(root);

        let discovered: Vec<String> = discovery
            .files
            .iter()
            .map(|path| {
                path.strip_prefix(root)
                    .expect("discovered path within root")
                    .to_string_lossy()
                    .replace('\\', "/")
            })
            .collect();
        assert_eq!(discovered, vec!["src/lib.rs".to_owned()]);
        assert!(discovery.warnings.is_empty(), "{:?}", discovery.warnings);
    }

    #[test]
    fn find_query_id_and_results_use_normalized_query_text() {
        let temp = tempfile::tempdir().expect("temp directory");
        fs::write(
            temp.path().join("Widget.cs"),
            "namespace Synthetic; public sealed class Widget {}",
        )
        .expect("source content");
        let request = |query: &str| FindRequest {
            repository: temp.path().to_path_buf(),
            query: query.to_owned(),
            limit: 10,
            max_bytes: 8_192,
        };

        let canonical = find(&request("Widget")).expect("canonical query");
        let equivalent = find(&request("  WIDGET  ")).expect("normalized query");

        assert_eq!(canonical.query_id, equivalent.query_id);
        assert_eq!(canonical.result_count, equivalent.result_count);
        assert!(equivalent
            .results
            .iter()
            .any(|result| result.name == "Widget"));
    }

    #[test]
    fn repository_and_symbol_ids_survive_checkout_and_line_changes() {
        let temp = tempfile::tempdir().expect("temp directory");
        let first = temp.path().join("first");
        let second = temp.path().join("second");
        for root in [&first, &second] {
            fs::create_dir_all(root.join(".git")).expect("git metadata directory");
            fs::write(
                root.join(".git/config"),
                "[remote \"origin\"]\n    url = https://github.com/example/retrieval-fixture.git\n",
            )
            .expect("git config");
            fs::write(root.join(".git/HEAD"), "ref: refs/heads/main\n").expect("git HEAD");
        }
        fs::write(
            first.join("Widget.cs"),
            "namespace Synthetic; public sealed class Widget {}",
        )
        .expect("first source");
        fs::write(
            second.join("Widget.cs"),
            "\n\nnamespace Synthetic; public sealed class Widget {}",
        )
        .expect("second source");

        let query = |repository| FindRequest {
            repository,
            query: "Widget".to_owned(),
            limit: 10,
            max_bytes: 8_192,
        };
        let first_response = find(&query(first)).expect("first checkout response");
        let second_response = find(&query(second)).expect("second checkout response");
        let first_widget = first_response
            .results
            .iter()
            .find(|result| result.name == "Widget")
            .expect("first Widget");
        let second_widget = second_response
            .results
            .iter()
            .find(|result| result.name == "Widget")
            .expect("second Widget");

        assert_eq!(
            first_response.index.repository_identity,
            second_response.index.repository_identity
        );
        assert_eq!(first_widget.symbol_id, second_widget.symbol_id);
        assert_ne!(
            first_response.index.generation,
            second_response.index.generation
        );
    }

    #[tokio::test]
    async fn relationships_surfaces_incomplete_reference_resolution() {
        let temp = tempfile::tempdir().expect("temp directory");
        fs::write(
            temp.path().join("Target.cs"),
            "namespace Synthetic; public static class Target { public static void Execute() {} }",
        )
        .expect("target source");
        fs::write(
            temp.path().join("Caller.cs"),
            "namespace Synthetic; public static class Caller { public static void Invoke() { Target.Missing(); } }",
        )
        .expect("caller source");

        let response = relationships(&RelationshipsRequest {
            symbol_id: None,
            repository: temp.path().to_path_buf(),
            symbol: "Synthetic.Target.Execute".to_owned(),
            kind: RelationshipQueryKind::Callers,
            depth: 1,
            limit: 10,
            max_bytes: 8_192,
        })
        .await
        .expect("relationship response");

        assert!(response
            .warnings
            .iter()
            .any(|warning| warning.starts_with("unresolved_references:")));
        assert!(response
            .unsupported_semantics
            .iter()
            .any(|item| item == "relationship_resolution_incomplete"));
    }

    #[tokio::test]
    async fn relationships_references_return_compiler_resolved_construction_and_type_use() {
        let temp = tempfile::tempdir().expect("temp directory");
        fs::create_dir_all(temp.path().join("ViewModels")).expect("view-model directory");
        fs::create_dir_all(temp.path().join("Views")).expect("views directory");
        fs::write(
            temp.path().join("ViewModels/TrackBrowserViewModel.cs"),
            "namespace Synthetic.ViewModels; public sealed class TrackBrowserViewModel { }",
        )
        .expect("view-model source");
        fs::write(
            temp.path().join("Views/TrackBrowser.cs"),
            "using Synthetic.ViewModels; namespace Synthetic.Views; public sealed class TrackBrowser { public TrackBrowser(TrackBrowserViewModel viewModel) { } }",
        )
        .expect("view source");
        fs::write(
            temp.path().join("Views/BrowserShellPrewarmer.cs"),
            "using Synthetic.ViewModels; namespace Synthetic.Views; public sealed class BrowserShellPrewarmer { public TrackBrowser Prepare() { var viewModel = new TrackBrowserViewModel(); return new TrackBrowser(viewModel); } }",
        )
        .expect("prewarmer source");

        let response = relationships(&RelationshipsRequest {
            symbol_id: None,
            repository: temp.path().to_path_buf(),
            symbol: "Synthetic.ViewModels.TrackBrowserViewModel".to_owned(),
            kind: RelationshipQueryKind::References,
            depth: 1,
            limit: 10,
            max_bytes: 16_384,
        })
        .await
        .expect("compiler-resolved references");

        assert!(
            response.results.iter().any(|result| {
                result.relationship_kind == "constructs"
                    && result.source.qualified_name
                        == "Synthetic.Views.BrowserShellPrewarmer.Prepare"
                    && result.target.qualified_name == "Synthetic.ViewModels.TrackBrowserViewModel"
                    && result.provenance.path == "Views/BrowserShellPrewarmer.cs"
                    && result.resolution_kind == "compiler_resolved"
                    && result.confidence == "certain"
            }),
            "missing compiler construction: {response:#?}"
        );
        assert!(
            response.results.iter().any(|result| {
                result.relationship_kind == "references"
                    && result.source.qualified_name == "Synthetic.Views.TrackBrowser.TrackBrowser"
                    && result.provenance.path == "Views/TrackBrowser.cs"
                    && result.resolution_kind == "compiler_resolved"
            }),
            "missing compiler type reference: {response:#?}"
        );
    }

    #[tokio::test]
    async fn callers_use_csharp_field_receiver_type_when_method_names_collide() {
        let temp = tempfile::tempdir().expect("temp directory");
        fs::write(
            temp.path().join("BundleService.cs"),
            "namespace Synthetic.Services; public sealed class BundleService { public void CreateBundle() {} }",
        )
        .expect("service source");
        fs::write(
            temp.path().join("Workflow.cs"),
            "using Synthetic.Services; namespace Synthetic.ViewModels; public sealed class Workflow { private readonly BundleService _bundleService = new(); public void CreateBundle() { _bundleService.CreateBundle(); } }",
        )
        .expect("caller source");

        let response = relationships(&RelationshipsRequest {
            symbol_id: None,
            repository: temp.path().to_path_buf(),
            symbol: "Synthetic.Services.BundleService.CreateBundle".to_owned(),
            kind: RelationshipQueryKind::Callers,
            depth: 1,
            limit: 10,
            max_bytes: 16_384,
        })
        .await
        .expect("relationship response");

        assert!(response.results.iter().any(|result| {
            result.source.qualified_name == "Synthetic.ViewModels.Workflow.CreateBundle"
                && result.target.qualified_name == "Synthetic.Services.BundleService.CreateBundle"
                && result.provenance.path == "Workflow.cs"
        }));
    }

    #[test]
    fn semantic_worker_response_must_echo_the_requested_operation_and_target() {
        let request = SemanticWorkerRequest {
            protocol_version: CSHARP_SEMANTIC_PROTOCOL_VERSION,
            repository_path: Path::new("fixture"),
            operation: "callers",
            qualified_interface_name: None,
            qualified_target_name: Some("Synthetic.Target.Execute"),
            max_results: 10,
            max_output_bytes: MAX_SEMANTIC_WORKER_OUTPUT_BYTES,
            timeout_ms: 1_000,
            include_dispatch: false,
            implicit_usings: false,
            report_rejected_calls: false,
            candidate_calls: false,
            enclosing_member_callers: false,
            qualified_target_names: None,
        };
        let mut response = SemanticWorkerResponse {
            protocol_version: CSHARP_SEMANTIC_PROTOCOL_VERSION.to_owned(),
            ok: true,
            operation: "callers".to_owned(),
            qualified_interface_name: None,
            qualified_target_name: Some("Synthetic.Target.Execute".to_owned()),
            implementations: Vec::new(),
            callers: Vec::new(),
            references: Vec::new(),
            diagnostics: Vec::new(),
            partial_compilation: false,
            truncated: false,
            rejected_call_sites: Vec::new(),
            targets: Vec::new(),
        };

        assert!(semantic_response_matches_request(&request, &response));
        response.operation = "implementations".to_owned();
        assert!(!semantic_response_matches_request(&request, &response));
        response.operation = "callers".to_owned();
        response.qualified_target_name = Some("Synthetic.Other.Execute".to_owned());
        assert!(!semantic_response_matches_request(&request, &response));

        // A candidate-bound ("medium") call is valid only when candidate calls were requested.
        response.qualified_target_name = Some("Synthetic.Target.Execute".to_owned());
        response.callers.push(SemanticCall {
            caller_qualified_name: "Synthetic.Caller.Run".to_owned(),
            target_qualified_name: "Synthetic.Target.Execute".to_owned(),
            caller_relative_path: "Caller.cs".to_owned(),
            caller_span: SourceSpan {
                start_line: 1,
                start_column: 1,
                end_line: 1,
                end_column: 2,
            },
            call_site_relative_path: "Caller.cs".to_owned(),
            call_site_span: SourceSpan {
                start_line: 1,
                start_column: 1,
                end_line: 1,
                end_column: 2,
            },
            resolution_kind: "compiler_resolved".to_owned(),
            confidence: "medium".to_owned(),
            dispatch_via: None,
        });
        assert!(!semantic_response_matches_request(&request, &response));
        let candidates = SemanticWorkerRequest {
            candidate_calls: true,
            ..request
        };
        assert!(semantic_response_matches_request(&candidates, &response));
    }

    #[test]
    fn semantic_worker_response_requires_compiler_implementation_classification() {
        let request = SemanticWorkerRequest {
            protocol_version: CSHARP_SEMANTIC_PROTOCOL_VERSION,
            repository_path: Path::new("fixture"),
            operation: "implementations",
            qualified_interface_name: Some("Synthetic.IWorker"),
            qualified_target_name: None,
            max_results: 10,
            max_output_bytes: MAX_SEMANTIC_WORKER_OUTPUT_BYTES,
            timeout_ms: 1_000,
            include_dispatch: false,
            implicit_usings: false,
            report_rejected_calls: false,
            candidate_calls: false,
            enclosing_member_callers: false,
            qualified_target_names: None,
        };
        let mut response = SemanticWorkerResponse {
            protocol_version: CSHARP_SEMANTIC_PROTOCOL_VERSION.to_owned(),
            ok: true,
            operation: "implementations".to_owned(),
            qualified_interface_name: Some("Synthetic.IWorker".to_owned()),
            qualified_target_name: None,
            implementations: vec![SemanticImplementation {
                qualified_name: "Synthetic.Worker".to_owned(),
                relative_path: "Worker.cs".to_owned(),
                span: SourceSpan {
                    start_line: 1,
                    start_column: 1,
                    end_line: 1,
                    end_column: 2,
                },
                resolution_kind: "syntax_resolved".to_owned(),
                confidence: "likely".to_owned(),
            }],
            callers: Vec::new(),
            references: Vec::new(),
            diagnostics: Vec::new(),
            partial_compilation: false,
            truncated: false,
            rejected_call_sites: Vec::new(),
            targets: Vec::new(),
        };

        assert!(!semantic_response_matches_request(&request, &response));
        response.implementations[0].resolution_kind = "compiler_resolved".to_owned();
        response.implementations[0].confidence = "high".to_owned();
        assert!(semantic_response_matches_request(&request, &response));
    }

    #[test]
    fn find_distinguishes_byte_truncation_from_too_small_metadata_budget() {
        let temp = tempfile::tempdir().expect("temp directory");
        let classes = (0..50)
            .map(|index| format!("public sealed class Widget{index} {{}}"))
            .collect::<Vec<_>>()
            .join("\n");
        fs::write(
            temp.path().join("Widgets.cs"),
            format!("namespace Synthetic;\n{classes}"),
        )
        .expect("source content");

        let truncated = find(&FindRequest {
            repository: temp.path().to_path_buf(),
            query: "Widget".to_owned(),
            limit: 100,
            max_bytes: 4_096,
        })
        .expect("bounded response");
        assert!(truncated.truncated);
        assert_eq!(
            truncated.truncation_reason.as_deref(),
            Some("response_bytes")
        );
        assert!(truncated.omitted_count > 0);

        let error = find(&FindRequest {
            repository: temp.path().to_path_buf(),
            query: "Widget".to_owned(),
            limit: 100,
            max_bytes: 1,
        })
        .expect_err("required metadata cannot fit in one byte");
        assert!(matches!(error, RetrievalError::ResponseBudgetTooSmall));
    }

    #[test]
    fn workspace_keeps_the_inherited_engine_on_vendored_libsql() {
        let workspace_root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .and_then(Path::parent)
            .expect("workspace root");
        let manifest =
            fs::read_to_string(workspace_root.join("Cargo.toml")).expect("workspace Cargo.toml");
        assert!(manifest.contains("libsql = { path = \"vendor/tokensave/vendor/libsql\" }"));
        assert!(workspace_root
            .join("vendor/tokensave/vendor/libsql/Cargo.toml")
            .is_file());

        let lock = fs::read_to_string(workspace_root.join("Cargo.lock")).expect("workspace lock");
        let libsql_package = lock
            .split("[[package]]")
            .find(|package| {
                package.contains("name = \"libsql\"") && package.contains("version = \"0.10.0\"")
            })
            .expect("locked libsql 0.10.0 package");
        assert!(!libsql_package.contains("source = "));
    }

    #[test]
    fn semantic_worker_provenance_rejects_absolute_and_traversal_paths() {
        assert!(is_safe_relative_path("src/Worker.cs"));
        assert!(!is_safe_relative_path("../Worker.cs"));
        assert!(!is_safe_relative_path("/tmp/Worker.cs"));
        assert!(!is_safe_relative_path("C:\\repo\\Worker.cs"));
        assert!(!is_safe_relative_path("\\\\server\\share\\Worker.cs"));
    }

    #[test]
    fn python_symbols_are_indexed_with_module_qualified_names() {
        let temp = tempfile::tempdir().expect("temp directory");
        fs::write(
            temp.path().join("util.py"),
            "class Widget:\n    def execute(self):\n        return 1\n\n\ndef run(widget):\n    return widget.execute()\n",
        )
        .expect("python source");
        fs::create_dir(temp.path().join("pkg")).expect("package directory");
        fs::write(
            temp.path().join("pkg/sub.py"),
            "def helper():\n    return 2\n",
        )
        .expect("nested python source");

        let response = find(&FindRequest {
            repository: temp.path().to_path_buf(),
            query: "execute".to_owned(),
            limit: 10,
            max_bytes: 8_192,
        })
        .expect("find response");
        let method = response
            .results
            .iter()
            .find(|result| result.name == "execute")
            .expect("execute result");
        assert_eq!(method.qualified_name, "util.Widget.execute");
        assert_eq!(method.language, "python");
        assert_eq!(method.path, "util.py");

        let nested = find(&FindRequest {
            repository: temp.path().to_path_buf(),
            query: "helper".to_owned(),
            limit: 10,
            max_bytes: 8_192,
        })
        .expect("nested find response");
        let helper = nested
            .results
            .iter()
            .find(|result| result.name == "helper")
            .expect("helper result");
        assert_eq!(helper.qualified_name, "pkg.sub.helper");
        assert_eq!(helper.path, "pkg/sub.py");
    }

    #[tokio::test]
    async fn python_callers_resolve_at_syntax_level_without_compiler_semantics() {
        let temp = tempfile::tempdir().expect("temp directory");
        fs::write(
            temp.path().join("util.py"),
            "class Widget:\n    def execute(self):\n        return 1\n\n\ndef run(widget):\n    return widget.execute()\n",
        )
        .expect("python source");

        let response = relationships(&RelationshipsRequest {
            symbol_id: None,
            repository: temp.path().to_path_buf(),
            symbol: "util.Widget.execute".to_owned(),
            kind: RelationshipQueryKind::Callers,
            depth: 1,
            limit: 10,
            max_bytes: 8_192,
        })
        .await
        .expect("python relationship response");

        assert_eq!(response.result_count, 1);
        let result = &response.results[0];
        assert_eq!(result.source.qualified_name, "util.run");
        assert_eq!(result.source.path, "util.py");
        // FR-008: Python dispatch has no compiler backing, so a syntax-level
        // caller edge must not be asserted as certain.
        assert_ne!(
            result.confidence, "certain",
            "syntax-resolved Python caller edge must not claim certainty"
        );
        assert_eq!(result.confidence, "likely");
        assert!(response
            .warnings
            .iter()
            .all(|warning| !warning.starts_with("roslyn_diagnostics")));
        assert!(response
            .unsupported_semantics
            .iter()
            .all(|item| !item.starts_with("compiler_")));
    }

    #[tokio::test]
    async fn python_references_report_imported_class_construction() {
        let temp = tempfile::tempdir().expect("temp directory");
        fs::create_dir_all(temp.path().join("pkg")).expect("package directory");
        fs::write(temp.path().join("pkg/__init__.py"), "").expect("package marker");
        fs::write(
            temp.path().join("pkg/service.py"),
            "class Service:\n    pass\n",
        )
        .expect("service source");
        fs::write(
            temp.path().join("routes.py"),
            "from pkg.service import Service\n\nsingleton = Service()\n",
        )
        .expect("routes source");

        let response = relationships(&RelationshipsRequest {
            symbol_id: None,
            repository: temp.path().to_path_buf(),
            symbol: "pkg.service.Service".to_owned(),
            kind: RelationshipQueryKind::References,
            depth: 1,
            limit: 10,
            max_bytes: 8_192,
        })
        .await
        .expect("python construction references");

        assert!(
            response.results.iter().any(|result| {
                result.relationship_kind == "constructs"
                    && result.target.qualified_name == "pkg.service.Service"
                    && result.provenance.path == "routes.py"
                    && result.resolution_kind == "syntax_resolved"
                    && result.confidence == "likely"
            }),
            "missing Python construction reference: {response:#?}"
        );
    }

    #[tokio::test]
    async fn python_related_tests_use_python_test_file_conventions() {
        let temp = tempfile::tempdir().expect("temp directory");
        fs::write(
            temp.path().join("core.py"),
            "def transform(value):\n    return value\n",
        )
        .expect("core source");
        fs::write(
            temp.path().join("runner.py"),
            "import core\n\n\ndef main():\n    return core.transform(1)\n",
        )
        .expect("runner source");
        fs::create_dir(temp.path().join("tests")).expect("tests directory");
        fs::write(
            temp.path().join("tests/test_core.py"),
            "import core\n\n\ndef test_transform():\n    return core.transform(1)\n",
        )
        .expect("test source");

        let response = related_tests(&TestsRequest {
            repository: temp.path().to_path_buf(),
            symbol: "core.transform".to_owned(),
            limit: 10,
            max_bytes: 8_192,
        })
        .await
        .expect("python tests response");

        assert_eq!(response.result_count, 1);
        let evidence = &response.results[0];
        assert_eq!(evidence.test.path, "tests/test_core.py");
        assert_eq!(evidence.evidence_kind, "direct_call");
    }

    #[tokio::test]
    async fn python_related_tests_classification_is_runtime_unknown() {
        let temp = tempfile::tempdir().expect("temp directory");
        fs::write(
            temp.path().join("payment.py"),
            "def is_payment_accepted(amount):\n    return amount > 0\n",
        )
        .expect("source");
        fs::create_dir(temp.path().join("tests")).expect("tests directory");
        fs::write(
            temp.path().join("tests/test_payment.py"),
            "import payment\n\ndef test_accepts_positive():\n    return payment.is_payment_accepted(10)\n",
        )
        .expect("test");

        let response = related_tests(&TestsRequest {
            repository: temp.path().to_path_buf(),
            symbol: "payment.is_payment_accepted".to_owned(),
            limit: 10,
            max_bytes: 8_192,
        })
        .await
        .expect("python tests response");

        assert_eq!(response.result_count, 1);
        let evidence = &response.results[0];
        assert_eq!(evidence.classification, "runtime_unknown");
        assert_eq!(evidence.evidence_kind, "direct_call");
    }

    #[tokio::test]
    async fn csharp_related_tests_fall_back_to_type_references_for_uncalled_methods() {
        let temp = tempfile::tempdir().expect("temp directory");
        fs::create_dir(temp.path().join("tests")).expect("tests directory");
        fs::write(
            temp.path().join("service.cs"),
            "namespace App; public sealed class GadgetService { public void Refresh() { } public void CommandOnlyMember() { } }",
        )
        .expect("source");
        fs::write(
            temp.path().join("tests/GadgetServiceTests.cs"),
            "using App; namespace App.Tests; public sealed class GadgetServiceTests { public void ConstructsService() { var service = new GadgetService(); service.Refresh(); } }",
        )
        .expect("test");

        let response = related_tests(&TestsRequest {
            repository: temp.path().to_path_buf(),
            symbol: "App.GadgetService.CommandOnlyMember".to_owned(),
            limit: 10,
            max_bytes: 8_192,
        })
        .await
        .expect("csharp tests fallback response");

        assert!(
            response.result_count >= 1,
            "type-reference fallback should surface constructing tests"
        );
        let evidence = &response.results[0];
        assert_eq!(evidence.evidence_kind, "type_use");
        assert_eq!(evidence.classification, "runtime_unknown");
        assert!(
            response
                .warnings
                .iter()
                .any(|warning| warning.starts_with("tests_type_reference_fallback")),
            "fallback use should be warned"
        );
    }

    #[tokio::test]
    async fn persisted_tests_composition_excludes_type_reference_fallback() {
        let temp = tempfile::tempdir().expect("temp directory");
        let (repository, state_dir) = publish_csharp_repository(
            &temp,
            &[
                (
                    "GadgetService.cs",
                    "namespace Synthetic\n{\n    public sealed class GadgetService\n    {\n        public void Refresh() { }\n        public void CommandOnlyMember() { }\n    }\n}\n",
                ),
                (
                    "tests/GadgetServiceTests.cs",
                    "using Synthetic;\nnamespace Synthetic.Tests\n{\n    public sealed class GadgetServiceTests\n    {\n        public void ConstructsService()\n        {\n            var service = new GadgetService();\n            service.Refresh();\n        }\n    }\n}\n",
                ),
            ],
        )
        .await;
        let request = TestsRequest {
            repository: repository.clone(),
            symbol: "Synthetic.GadgetService.CommandOnlyMember".to_owned(),
            limit: 10,
            max_bytes: 8_192,
        };

        let standalone = related_tests_persisted(&request, &state_dir)
            .await
            .expect("standalone tests response");
        assert!(
            standalone
                .results
                .iter()
                .any(|evidence| evidence.evidence_kind == "type_use"),
            "standalone tests should use the type-reference fallback"
        );

        let composed = related_tests_persisted_inner(
            &request,
            &state_dir,
            false,
            &RetrievalProfile::baseline(),
        )
        .await
        .expect("composed tests response");
        assert!(
            composed
                .results
                .iter()
                .all(|evidence| evidence.evidence_kind != "type_use"),
            "composed context tests evidence must exclude the fallback"
        );
        assert!(
            !composed
                .warnings
                .iter()
                .any(|warning| warning.starts_with("tests_type_reference_fallback")),
            "composed tests evidence must not warn about the fallback"
        );
    }

    #[tokio::test]
    async fn csharp_related_tests_classification_is_exact() {
        let temp = tempfile::tempdir().expect("temp directory");
        fs::create_dir(temp.path().join("tests")).expect("tests directory");
        fs::write(
            temp.path().join("service.cs"),
            "namespace App; public sealed class PaymentService { public bool IsAccepted(decimal amount) => amount > 0; }",
        )
        .expect("source");
        fs::write(
            temp.path().join("tests/PaymentServiceTests.cs"),
            "using App; using Xunit; namespace App.Tests; public sealed class PaymentServiceTests { [Fact] public void AcceptsPositive() => new PaymentService().IsAccepted(10m); }",
        )
        .expect("test");

        let response = related_tests(&TestsRequest {
            repository: temp.path().to_path_buf(),
            symbol: "App.PaymentService.IsAccepted".to_owned(),
            limit: 10,
            max_bytes: 8_192,
        })
        .await
        .expect("csharp tests response");

        assert_eq!(response.result_count, 1);
        let evidence = &response.results[0];
        assert_eq!(evidence.classification, "exact");
        assert_eq!(evidence.evidence_kind, "direct_call");
    }

    #[tokio::test]
    async fn related_tests_report_transitive_call_for_two_hop_test_callers() {
        let temp = tempfile::tempdir().expect("temp directory");
        std::fs::create_dir(temp.path().join("tests")).expect("tests directory");
        std::fs::write(
            temp.path().join("target.cs"),
            "namespace Synthetic; public sealed class TargetService { public bool Process(int value) => value > 0; }",
        )
        .expect("target source");
        std::fs::write(
            temp.path().join("helper.cs"),
            "namespace Synthetic; public static class TestHelper { public static bool RunProcess(int value) => new TargetService().Process(value); }",
        )
        .expect("helper source");
        std::fs::write(
            temp.path().join("tests/target_tests.cs"),
            "namespace Synthetic; public sealed class TargetServiceTests { public bool Process_handles_positive_values() => TestHelper.RunProcess(42); }",
        )
        .expect("test source");

        let response = related_tests(&TestsRequest {
            repository: temp.path().to_path_buf(),
            symbol: "Synthetic.TargetService.Process".to_owned(),
            limit: 10,
            max_bytes: 16_384,
        })
        .await
        .expect("tests response");
        let matching: Vec<_> = response
            .results
            .iter()
            .filter(|evidence| {
                evidence
                    .test
                    .qualified_name
                    .contains("Process_handles_positive_values")
            })
            .collect();
        assert!(
            !matching.is_empty(),
            "two-hop test caller must be reported; got {:?} (warnings: {:?})",
            response
                .results
                .iter()
                .map(|evidence| evidence.test.qualified_name.as_str())
                .collect::<Vec<_>>(),
            response.warnings
        );
        assert_eq!(matching[0].evidence_kind, "transitive_call");
    }

    #[test]
    fn qualified_lookup_ranks_the_qualified_symbol_first() {
        let temp = tempfile::tempdir().expect("temp directory");
        fs::write(
            temp.path().join("service.cs"),
            "namespace App.Services; public sealed class WidgetService { public bool Run(int value) => value > 0; }",
        )
        .expect("service source");
        fs::write(
            temp.path().join("other.cs"),
            "namespace App.Other; public sealed class WidgetController { public bool Run(int value) => value > 0; }",
        )
        .expect("other source");

        let response = find(&FindRequest {
            repository: temp.path().to_path_buf(),
            query: "App.Services.WidgetService.Run".to_owned(),
            limit: 20,
            max_bytes: 16_384,
        })
        .expect("find response");

        let top = response.results.first().expect("at least one result");
        assert_eq!(
            top.qualified_name,
            "App.Services.WidgetService.Run",
            "a fully-qualified lookup must resolve to the named symbol first, got: {:?}",
            response
                .results
                .iter()
                .map(|result| result.qualified_name.as_str())
                .collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn extractor_versions_track_indexed_languages() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        fs::write(
            repository.join("Widget.cs"),
            "namespace Synthetic; public sealed class Widget {}",
        )
        .expect("source content");

        let request = IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        };
        let first = publish_index(&request).await.expect("published generation");
        assert_eq!(
            first.extractor_versions,
            vec![CSHARP_EXTRACTOR_VERSION.to_owned()]
        );

        fs::write(repository.join("util.py"), "def run():\n    return 1\n").expect("python source");
        let second = publish_index(&request).await.expect("second generation");
        assert_eq!(
            second.extractor_versions,
            vec![
                CSHARP_EXTRACTOR_VERSION.to_owned(),
                PYTHON_EXTRACTOR_VERSION.to_owned()
            ]
        );
    }

    #[test]
    fn current_extractor_versions_accept_csharp_and_python_generations() {
        let manifest = |versions: Vec<&str>| GenerationManifest {
            schema_version: GENERATION_SCHEMA_VERSION,
            repository_identity: "identity".to_owned(),
            generation: "generation".to_owned(),
            indexed_file_count: 0,
            node_count: 0,
            edge_count: 0,
            unresolved_reference_count: 0,
            persisted_unresolved_reference_count: 0,
            omitted_hopeless_unresolved_count: 0,
            database_sha256: String::new(),
            published_at_unix_ms: 0,
            extractor_versions: versions.into_iter().map(str::to_owned).collect(),
            warnings: Vec::new(),
            file_parts: Vec::new(),
            embedding: None,
        };
        assert!(ensure_current_extractor(&manifest(vec![CSHARP_EXTRACTOR_VERSION])).is_ok());
        assert!(ensure_current_extractor(&manifest(vec![PYTHON_EXTRACTOR_VERSION])).is_ok());
        assert!(ensure_current_extractor(&manifest(vec![
            CSHARP_EXTRACTOR_VERSION,
            PYTHON_EXTRACTOR_VERSION
        ]))
        .is_ok());
        assert!(
            ensure_current_extractor(&manifest(vec!["tokensave-csharp-tree-sitter@older"]))
                .is_err()
        );
        assert!(ensure_current_extractor(&manifest(vec![])).is_err());
    }

    #[test]
    fn python_test_paths_are_recognized() {
        assert!(is_test_path("tests/test_core.py"));
        assert!(is_test_path("test_core.py"));
        assert!(is_test_path("tools/foo_test.py"));
        assert!(!is_test_path("src/core.py"));
        assert!(is_test_path("src/WidgetTests.cs"));
    }

    #[test]
    fn rust_symbols_are_indexed_with_dotted_qualified_names() {
        let temp = tempfile::tempdir().expect("temp directory");
        fs::write(
            temp.path().join("greeting.rs"),
            "pub struct Widget;\n\npub trait Greet {\n    fn greet(&self) -> &'static str;\n}\n\nimpl Greet for Widget {\n    fn greet(&self) -> &'static str {\n        \"hello\"\n    }\n}\n\npub fn transform(value: u32) -> u32 {\n    value + 1\n}\n",
        )
        .expect("rust source");

        let response = find(&FindRequest {
            repository: temp.path().to_path_buf(),
            query: "Widget".to_owned(),
            limit: 10,
            max_bytes: 8_192,
        })
        .expect("find response");
        let widget = response
            .results
            .iter()
            .find(|result| result.kind == "struct")
            .expect("struct result");
        assert_eq!(widget.qualified_name, "Widget");
        assert_eq!(widget.language, "rust");
        assert_eq!(widget.path, "greeting.rs");

        let methods = find(&FindRequest {
            repository: temp.path().to_path_buf(),
            query: "greet".to_owned(),
            limit: 10,
            max_bytes: 8_192,
        })
        .expect("method find response");
        let method = methods
            .results
            .iter()
            .find(|result| result.qualified_name == "Widget.greet")
            .expect("impl method result");
        assert_eq!(method.language, "rust");
        assert_eq!(method.kind, "method");
    }

    #[tokio::test]
    async fn rust_free_and_typed_method_calls_resolve_at_syntax_level() {
        let temp = tempfile::tempdir().expect("temp directory");
        fs::write(
            temp.path().join("engine.rs"),
            "pub struct Engine {\n    pub lit: u32,\n}\n\nimpl Engine {\n    pub fn ignite(&self) -> u32 {\n        self.lit\n    }\n}\n\npub fn launch() -> u32 {\n    let engine = Engine { lit: 1 };\n    engine.ignite()\n}\n\npub fn supervise() -> u32 {\n    launch()\n}\n",
        )
        .expect("rust source");

        let typed = relationships(&RelationshipsRequest {
            symbol_id: None,
            repository: temp.path().to_path_buf(),
            symbol: "Engine.ignite".to_owned(),
            kind: RelationshipQueryKind::Callers,
            depth: 1,
            limit: 10,
            max_bytes: 8_192,
        })
        .await
        .expect("typed caller response");
        // FR-008 lane shared with Python: no compiler backs Rust dispatch,
        // so syntax-level edges stay "likely" even when names resolve.
        let typed_edge = typed
            .results
            .iter()
            .find(|result| result.source.qualified_name == "launch")
            .expect("typed method caller edge");
        assert_eq!(typed_edge.resolution_kind, "syntax_resolved");
        assert_eq!(typed_edge.confidence, "likely");

        let free = relationships(&RelationshipsRequest {
            symbol_id: None,
            repository: temp.path().to_path_buf(),
            symbol: "launch".to_owned(),
            kind: RelationshipQueryKind::Callers,
            depth: 1,
            limit: 10,
            max_bytes: 8_192,
        })
        .await
        .expect("free caller response");
        assert_eq!(free.result_count, 1);
        assert_eq!(free.results[0].source.qualified_name, "supervise");

        let callees = relationships(&RelationshipsRequest {
            symbol_id: None,
            repository: temp.path().to_path_buf(),
            symbol: "launch".to_owned(),
            kind: RelationshipQueryKind::Callees,
            depth: 1,
            limit: 10,
            max_bytes: 8_192,
        })
        .await
        .expect("callee response");
        assert!(callees
            .results
            .iter()
            .any(|result| result.target.qualified_name == "Engine.ignite"));
    }

    #[tokio::test]
    async fn rust_trait_implementations_resolve_from_impl_blocks() {
        let temp = tempfile::tempdir().expect("temp directory");
        fs::write(
            temp.path().join("notify.rs"),
            "pub trait Notify {\n    fn notify(&self);\n}\n\npub struct Mailer;\n\nimpl Notify for Mailer {\n    fn notify(&self) {}\n}\n",
        )
        .expect("rust source");
        let response = relationships(&RelationshipsRequest {
            symbol_id: None,
            repository: temp.path().to_path_buf(),
            symbol: "Notify".to_owned(),
            kind: RelationshipQueryKind::Implementations,
            depth: 1,
            limit: 10,
            max_bytes: 8_192,
        })
        .await
        .expect("implementations response");
        let result = &response.results[0];
        assert_eq!(result.source.qualified_name, "Mailer");
        assert_eq!(result.target.qualified_name, "Notify");
        assert_eq!(result.relationship_kind, "implements");
        assert_eq!(result.resolution_kind, "syntax_resolved");
        assert_eq!(result.confidence, "likely");
    }

    #[tokio::test]
    async fn rust_tests_directory_callers_surface_in_code_tests() {
        let temp = tempfile::tempdir().expect("temp directory");
        fs::create_dir(temp.path().join("src")).expect("src directory");
        fs::write(
            temp.path().join("src/counter.rs"),
            "pub fn bump(value: u32) -> u32 {\n    value + 1\n}\n",
        )
        .expect("rust source");
        fs::create_dir(temp.path().join("tests")).expect("tests directory");
        fs::write(
            temp.path().join("tests/integration.rs"),
            "fn bump_exercises_counter() -> u32 {\n    bump(2)\n}\n",
        )
        .expect("rust test source");

        let response = related_tests(&TestsRequest {
            repository: temp.path().to_path_buf(),
            symbol: "bump".to_owned(),
            limit: 10,
            max_bytes: 8_192,
        })
        .await
        .expect("tests response");
        assert_eq!(response.result_count, 1);
        let evidence = &response.results[0];
        assert_eq!(evidence.test.path, "tests/integration.rs");
        assert_eq!(evidence.evidence_kind, "direct_call");
        assert_eq!(evidence.classification, "exact");
        // Ceiling: inline #[cfg(test)] mod tests fns in src/*.rs never reach
        // this evidence because is_test_path is purely path-based; only files
        // under a tests/ directory classify as tests.
    }

    #[tokio::test]
    async fn extractor_versions_include_rust_for_indexed_repositories() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        let request = IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        };

        fs::write(repository.join("lib.rs"), "pub fn anchor() {}\n").expect("rust source");
        let published = publish_index(&request).await.expect("published generation");
        assert_eq!(
            published.extractor_versions,
            vec![RUST_EXTRACTOR_VERSION.to_owned()]
        );

        fs::write(
            repository.join("Widget.cs"),
            "namespace Synthetic; public sealed class Widget {}",
        )
        .expect("csharp source");
        fs::write(repository.join("util.py"), "def run():\n    return 1\n").expect("python source");
        let mixed = publish_index(&request).await.expect("mixed generation");
        assert_eq!(
            mixed.extractor_versions,
            vec![
                CSHARP_EXTRACTOR_VERSION.to_owned(),
                PYTHON_EXTRACTOR_VERSION.to_owned(),
                RUST_EXTRACTOR_VERSION.to_owned()
            ]
        );
    }

    #[tokio::test]
    async fn leading_doc_comment_roundtrips_attrs_start_line_through_database() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        // A doc comment starting on the first line makes the first item's
        // `attrs_start_line` 0 while its `start_line` is nonzero; the database
        // read path falls back to `start_line` for pre-v7 rows, which the
        // canonical parts comparison must mirror.
        fs::write(
            repository.join("lib.rs"),
            "/// Entry point.\nfn main() {}\n",
        )
        .expect("rust source");
        let published = publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("leading-doc-comment generation must publish without CorruptManifest");
        assert!(published.published);

        let persisted = load_published_repository(&repository, &state_dir)
            .await
            .expect("persisted generation must reload");
        let fresh = extract_repository(&repository).expect("fresh full graph");
        let fresh_parts = crate::semantic_index_tests::parts_with_detached_unresolved_refs(&fresh);
        validate_parts_match_database(
            &fresh_parts,
            &persisted.nodes,
            &persisted.edges,
            &persisted.unresolved_refs,
        )
        .expect("published parts must match the database attrs_start_line roundtrip");
    }

    #[test]
    fn rust_extractor_version_is_accepted_by_manifest_gate() {
        assert!(SUPPORTED_EXTRACTOR_VERSIONS.contains(&RUST_EXTRACTOR_VERSION));
        let manifest = GenerationManifest {
            schema_version: GENERATION_SCHEMA_VERSION,
            repository_identity: "identity".to_owned(),
            generation: "generation".to_owned(),
            indexed_file_count: 0,
            node_count: 0,
            edge_count: 0,
            unresolved_reference_count: 0,
            persisted_unresolved_reference_count: 0,
            omitted_hopeless_unresolved_count: 0,
            database_sha256: String::new(),
            published_at_unix_ms: 0,
            extractor_versions: vec![RUST_EXTRACTOR_VERSION.to_owned()],
            warnings: Vec::new(),
            file_parts: Vec::new(),
            embedding: None,
        };
        assert!(ensure_current_extractor(&manifest).is_ok());
    }

    #[test]
    fn mixed_language_repo_keeps_csharp_and_python_results_with_rust_added() {
        let temp = tempfile::tempdir().expect("temp directory");
        fs::write(
            temp.path().join("Widget.cs"),
            "namespace Synthetic; public sealed class Widget {}",
        )
        .expect("csharp source");
        fs::write(temp.path().join("util.py"), "def run():\n    return 1\n")
            .expect("python source");
        fs::write(temp.path().join("anchor.rs"), "pub fn anchor() {}\n").expect("rust source");

        let csharp = find(&FindRequest {
            repository: temp.path().to_path_buf(),
            query: "Widget".to_owned(),
            limit: 5,
            max_bytes: 8_192,
        })
        .expect("csharp find");
        let csharp = csharp.results.first().expect("csharp result");
        assert_eq!(csharp.qualified_name, "Synthetic.Widget");
        assert_eq!(csharp.language, "csharp");

        let python = find(&FindRequest {
            repository: temp.path().to_path_buf(),
            query: "run".to_owned(),
            limit: 5,
            max_bytes: 8_192,
        })
        .expect("python find");
        let python = python
            .results
            .iter()
            .find(|result| result.language == "python")
            .expect("python result");
        assert_eq!(python.qualified_name, "util.run");

        let rust = find(&FindRequest {
            repository: temp.path().to_path_buf(),
            query: "anchor".to_owned(),
            limit: 5,
            max_bytes: 8_192,
        })
        .expect("rust find");
        let rust = rust.results.first().expect("rust result");
        assert_eq!(rust.qualified_name, "anchor");
        assert_eq!(rust.language, "rust");
    }
    // ── State freshness tests (T041 documentation) ──────────────────────────

    #[tokio::test]
    async fn state_directory_rejected_when_inside_repository() {
        let temp = tempfile::tempdir().expect("temp dir");
        let repo = temp.path().join("repo");
        std::fs::create_dir(&repo).unwrap();
        let state = repo.join("state");

        let err = repo_status(&StatusRequest {
            repository: repo,
            state_dir: state,
        })
        .await
        .expect_err("state inside repository must be rejected");
        assert!(matches!(err, RetrievalError::InvalidStateDirectory));
    }

    #[test]
    fn separate_repositories_get_distinct_state_keys() {
        let temp = tempfile::tempdir().expect("temp dir");
        let state = temp.path().join("state");
        std::fs::create_dir(&state).unwrap();

        let repo_a = temp.path().join("a");
        let repo_b = temp.path().join("b");
        std::fs::create_dir_all(&repo_a).unwrap();
        std::fs::create_dir_all(&repo_b).unwrap();

        let key_a = repository_state_root(&state, &repo_a).unwrap();
        let key_b = repository_state_root(&state, &repo_b).unwrap();
        assert_ne!(
            key_a, key_b,
            "different repos must get distinct state paths"
        );
    }

    #[test]
    fn state_keys_differ_for_nested_and_sibling_repos() {
        let temp = tempfile::tempdir().expect("temp dir");
        let state = temp.path().join("state");
        std::fs::create_dir(&state).unwrap();

        let parent = temp.path().join("parent");
        let child = parent.join("child");
        std::fs::create_dir_all(&child).unwrap();

        let key_parent = repository_state_root(&state, &parent).unwrap();
        let key_child = repository_state_root(&state, &child).unwrap();
        assert_ne!(key_parent, key_child);
    }

    /// Builds `<root>/<name>` as a git checkout sharing `origin`. With `main_git_dir`
    /// set the checkout is a linked worktree (a `.git` gitfile pointing at a
    /// `worktrees/<name>` admin dir whose `commondir` leads back to the main git dir).
    fn git_checkout_fixture(root: &Path, name: &str, main_git_dir: Option<&Path>) -> PathBuf {
        let checkout = root.join(name);
        fs::create_dir_all(&checkout).expect("checkout dir");
        match main_git_dir {
            None => {
                let git_dir = checkout.join(".git");
                fs::create_dir_all(&git_dir).expect("git dir");
                fs::write(
                    git_dir.join("config"),
                    "[remote \"origin\"]\n\turl = https://example.com/org/repo.git\n",
                )
                .expect("git config");
            }
            Some(main_git_dir) => {
                let admin = main_git_dir.join("worktrees").join(name);
                fs::create_dir_all(&admin).expect("worktree admin dir");
                fs::write(admin.join("commondir"), "../..\n").expect("commondir");
                fs::write(admin.join("HEAD"), "ref: refs/heads/main\n").expect("HEAD");
                fs::write(
                    checkout.join(".git"),
                    format!("gitdir: {}\n", admin.display()),
                )
                .expect("gitfile");
            }
        }
        checkout
    }

    #[test]
    fn linked_worktrees_get_distinct_private_state_keys_but_one_public_identity() {
        let temp = tempfile::tempdir().expect("temp dir");
        let state = temp.path().join("state");
        fs::create_dir(&state).unwrap();
        let main = git_checkout_fixture(temp.path(), "main", None);
        let main_git = main.join(".git");
        let first = git_checkout_fixture(temp.path(), "wt-first", Some(&main_git));
        let second = git_checkout_fixture(temp.path(), "wt-second", Some(&main_git));

        let main_key = repository_state_root(&state, &main).unwrap();
        let first_key = repository_state_root(&state, &first).unwrap();
        let second_key = repository_state_root(&state, &second).unwrap();
        assert_ne!(
            first_key, second_key,
            "sibling worktrees must not share state"
        );
        assert_ne!(
            main_key, first_key,
            "a worktree must not share the main checkout state"
        );
        assert_eq!(
            first_key,
            repository_state_root(&state, &first).unwrap(),
            "the key is deterministic for one worktree"
        );

        let canonical = |path: &Path| path.canonicalize().unwrap();
        assert_eq!(
            repository_identity(&canonical(&first), &[]),
            repository_identity(&canonical(&second), &[]),
            "the public identity stays path-independent"
        );
    }

    #[test]
    fn plain_clones_of_one_origin_keep_sharing_a_state_key() {
        let temp = tempfile::tempdir().expect("temp dir");
        let state = temp.path().join("state");
        fs::create_dir(&state).unwrap();
        let left = git_checkout_fixture(temp.path(), "left", None);
        let right = git_checkout_fixture(temp.path(), "right", None);
        assert_eq!(
            repository_state_root(&state, &left).unwrap(),
            repository_state_root(&state, &right).unwrap(),
            "ADR-0005: moving a plain checkout must not orphan its state"
        );
    }

    #[tokio::test]
    async fn identical_linked_worktree_reuses_published_index_without_extraction() {
        let temp = tempfile::tempdir().expect("temp dir");
        let state_dir = temp.path().join("state");
        let main = git_checkout_fixture(temp.path(), "main", None);
        let git_dir = main.join(".git");
        let first = git_checkout_fixture(temp.path(), "first", Some(&git_dir));
        let second = git_checkout_fixture(temp.path(), "second", Some(&git_dir));
        for repository in [&first, &second] {
            fs::write(
                repository.join("Widget.cs"),
                "public sealed class SharedWidget {}",
            )
            .unwrap();
        }
        let request = |repository: &Path| IndexRequest {
            repository: repository.to_path_buf(),
            state_dir: state_dir.clone(),
        };
        let initial = publish_index(&request(&first)).await.unwrap();

        REPOSITORY_EXTRACTION_CALLS.with(|calls| calls.set(0));
        let reused = publish_index(&request(&second)).await.unwrap();
        REPOSITORY_EXTRACTION_CALLS.with(|calls| assert_eq!(calls.get(), 0));
        assert_eq!(reused.index, initial.index);
        assert!(
            reused.published,
            "the second worktree must have its own publication"
        );
        assert!(
            repo_status(&StatusRequest {
                repository: second.clone(),
                state_dir: state_dir.clone(),
            })
            .await
            .unwrap()
            .ready
        );

        fs::write(second.join("Local.cs"), "public sealed class LocalOnly {}").unwrap();
        let dirty = publish_index(&request(&second)).await.unwrap();
        assert_ne!(
            dirty.index, initial.index,
            "indexed untracked files must invalidate reuse"
        );
        REPOSITORY_EXTRACTION_CALLS.with(|calls| assert_eq!(calls.get(), 1));
        assert!(
            repo_status(&StatusRequest {
                repository: first,
                state_dir,
            })
            .await
            .unwrap()
            .ready
        );
    }

    // ── FR-016: C# class-name ranking demotion ─────────────────────────────

    #[tokio::test]
    async fn persisted_find_demotes_same_class_members_below_class_and_constructors() {
        // A C# class with two constructors and a property; searching the
        // bare class name must return the class definition and its
        // constructors ahead of the property.
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repo");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("create repo");

        fs::write(
            repository.join("MainWindowViewModel.cs"),
            "namespace Synthetic.ViewModels\n{\n\
             public sealed class MainWindowViewModel\n\
             {\n\
                 public MainWindowViewModel() { }\n\
                 public MainWindowViewModel(int id) { }\n\
                 public string Drivers { get; set; }\n\
             }\n\
             }",
        )
        .expect("source content");

        let index = publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("published generation");

        let response = find_persisted(
            &FindRequest {
                repository: repository.clone(),
                query: "MainWindowViewModel".to_owned(),
                limit: 10,
                max_bytes: 8_192,
            },
            &state_dir,
        )
        .await
        .expect("persisted query");
        assert_eq!(response.index, index.index);

        // Collect names and kinds from the top results.
        let top: Vec<(&str, &str)> = response
            .results
            .iter()
            .map(|r| (r.name.as_str(), r.kind.as_str()))
            .collect();

        let class_pos = top
            .iter()
            .position(|(n, k)| *n == "MainWindowViewModel" && *k == "class");
        let prop_pos = top
            .iter()
            .position(|(n, k)| *n == "Drivers" && *k == "csharpproperty");
        let ctor_pos = top
            .iter()
            .position(|(n, k)| *n == "MainWindowViewModel" && *k == "constructor");

        assert!(class_pos.is_some(), "class definition must be present");
        assert!(ctor_pos.is_some(), "constructor must be present");
        assert!(
            prop_pos.is_some(),
            "property must be present; results: {top:?}"
        );
        let class_pos = class_pos.unwrap();
        let prop_pos = prop_pos.unwrap();
        let ctor_pos = ctor_pos.unwrap();

        // Class and constructors must rank above the property.
        assert!(
            class_pos < prop_pos,
            "class must rank ahead of property; got class_pos={class_pos} prop_pos={prop_pos}, results: {top:?}",
        );
        assert!(
            ctor_pos < prop_pos,
            "constructor must rank ahead of property; got ctor_pos={ctor_pos} prop_pos={prop_pos}, results: {top:?}",
        );
    }

    #[tokio::test]
    async fn namespace_ties_flag_off_keeps_table_order_for_text_runs() {
        let temp = tempfile::tempdir().expect("temp directory");
        let (repository, state_dir) = publish_csharp_repository(
            &temp,
            &[
                (
                    "A/SupportSubmission.cs",
                    "namespace App.contracts\n{\n    public class SupportSubmission { }\n    public class SupportReceipt { }\n}\n",
                ),
                (
                    "B/SupportBundle.cs",
                    "namespace App.models\n{\n    public class SupportBundle { }\n}\n",
                ),
                (
                    "C/SupportBundleService.cs",
                    "namespace Services\n{\n    public class SupportBundleService { }\n    public class SupportBundleRedactor { }\n}\n",
                ),
            ],
        )
        .await;
        let request = FindRequest {
            repository,
            query: "Support".to_owned(),
            limit: 10,
            max_bytes: 8_192,
        };
        let mut off = RetrievalProfile::baseline();
        off.namespace_ties = false;
        let response = find_persisted_with_profile(&request, &state_dir, &off)
            .await
            .expect("persisted query with namespace ties off");
        let names: Vec<&str> = response
            .results
            .iter()
            .map(|result| result.qualified_name.as_str())
            .collect();
        // Measured: with ties off the Services symbol precedes the file row; the round-robin
        // moves the file row ahead of it.
        let redactor = names
            .iter()
            .position(|name| *name == "Services.SupportBundleRedactor");
        let file_row = names
            .iter()
            .position(|name| *name == "A/SupportSubmission.cs");
        assert!(
            redactor.is_some() && file_row.is_some(),
            "tie rows must be returned: {names:?}"
        );
        assert!(
            redactor < file_row,
            "namespace ties off must keep table order: {names:?}"
        );
    }

    #[tokio::test]
    async fn same_class_demotion_flag_off_keeps_the_legacy_member_order() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repo");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("create repo");
        fs::write(
            repository.join("MainWindowViewModel.cs"),
            "namespace Synthetic.ViewModels\n{\n\
             public sealed class MainWindowViewModel\n\
             {\n\
                 public MainWindowViewModel() { }\n\
                 public string Drivers { get; set; }\n\
             }\n\
             }",
        )
        .expect("source content");
        publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("published generation");
        let request = FindRequest {
            repository,
            query: "MainWindowViewModel".to_owned(),
            limit: 10,
            max_bytes: 8_192,
        };
        let mut off = RetrievalProfile::baseline();
        off.same_class_demotion = false;
        let response = find_persisted_with_profile(&request, &state_dir, &off)
            .await
            .expect("persisted query with demotion off");
        let names: Vec<&str> = response
            .results
            .iter()
            .map(|result| result.name.as_str())
            .collect();
        // Measured: with demotion off the property stays ahead of the file and namespace rows;
        // with demotion on it sorts last. The gate is what moves it.
        let prop_pos = names.iter().position(|name| *name == "Drivers");
        let file_pos = names
            .iter()
            .position(|name| *name == "MainWindowViewModel.cs");
        assert!(
            prop_pos.is_some() && file_pos.is_some(),
            "property and file rows must be returned: {names:?}"
        );
        assert!(
            prop_pos < file_pos,
            "demotion off must keep the property ahead of the file row: {names:?}"
        );
    }

    #[tokio::test]
    async fn relationships_depth_two_callers_returns_two_hop() {
        let temp = tempfile::tempdir().expect("temp directory");
        fs::write(
            temp.path().join("Target.cs"),
            "namespace Synthetic; public static class Target { public static void Execute() {} }",
        )
        .expect("target source");
        fs::write(
            temp.path().join("Caller.cs"),
            "namespace Synthetic; public static class Caller { public static void Invoke() { Target.Execute(); } }",
        )
        .expect("caller source");
        fs::write(
            temp.path().join("GrandCaller.cs"),
            "namespace Synthetic; public static class GrandCaller { public static void InvokeCaller() { Caller.Invoke(); } }",
        )
        .expect("grand-caller source");

        let response = relationships(&RelationshipsRequest {
            symbol_id: None,
            repository: temp.path().to_path_buf(),
            symbol: "Synthetic.Target.Execute".to_owned(),
            kind: RelationshipQueryKind::Callers,
            depth: 2,
            limit: 10,
            max_bytes: 16_384,
        })
        .await
        .expect("depth-2 relationship response");

        assert_eq!(response.results.len(), 2);

        let results: Vec<(&str, usize)> = response
            .results
            .iter()
            .map(|r| (r.source.qualified_name.as_str(), r.depth))
            .collect();

        // Depth-1 Caller should come first (sorted by depth then qualified_name)
        assert_eq!(results[0].1, 1);
        assert!(results[0].0.contains("Caller"));

        // Depth-2 GrandCaller
        assert_eq!(results[1].1, 2);
        assert!(results[1].0.contains("GrandCaller"));
        // FR-004/FR-008: C# depth-2 edges reuse the compiler-backed
        // resolution channel, so they carry the same certain-grade
        // confidence as depth-1 when name resolution is high confidence.
        assert!(response.results.iter().any(|r| {
            r.depth == 2
                && r.source.qualified_name.contains("GrandCaller")
                && r.target.qualified_name == "Synthetic.Target.Execute"
                && r.resolution_kind == "compiler_resolved"
                && r.confidence == "certain"
        }));
    }

    #[tokio::test]
    async fn relationships_depth_two_callers_truncates_cycles() {
        let temp = tempfile::tempdir().expect("temp directory");
        // A calls B, B calls A — cycle at depth 2
        fs::write(
            temp.path().join("A.cs"),
            "namespace Synthetic; public static class A { public static void RunB() { B.Run(); } }",
        )
        .expect("A source");
        fs::write(
            temp.path().join("B.cs"),
            "namespace Synthetic; public static class B { public static void Run() { A.RunB(); } }",
        )
        .expect("B source");

        let response = relationships(&RelationshipsRequest {
            symbol_id: None,
            repository: temp.path().to_path_buf(),
            symbol: "Synthetic.A.RunB".to_owned(),
            kind: RelationshipQueryKind::Callers,
            depth: 2,
            limit: 10,
            max_bytes: 8_192,
        })
        .await
        .expect("depth-2 relationship response");

        // Depth-1: nothing (A.RunB has no callers, only B.Run calls A.RunB)
        // Actually B.Run calls A.RunB, so there should be 1 depth-1 result
        // Depth-2: B.RunB would try to reference A, but A is the anchor
        // Wait: querying callers of A.RunB -> B.Run is depth-1 caller
        // Then depth-2 callers of B.Run -> A.RunB (cycle!) should be truncated
        let has_cycle_warning = response
            .warnings
            .iter()
            .any(|w| w == "relationship_cycle_truncated");
        assert!(
            has_cycle_warning,
            "cycle should be truncated, warnings: {:?}",
            response.warnings
        );
        // Depth-2 result for A.RunB (calling itself) should NOT appear
        assert!(
            !response
                .results
                .iter()
                .any(|r| { r.depth == 2 && r.source.qualified_name == "Synthetic.A.RunB" }),
            "cycle result should not appear"
        );
    }

    #[tokio::test]
    async fn relationships_fanout_truncation_is_deterministic() {
        let temp = tempfile::tempdir().expect("temp directory");
        fs::write(
            temp.path().join("Target.cs"),
            "namespace Synthetic; public static class Target { public static void Execute() {} }",
        )
        .expect("target source");
        for caller in ["GammaCaller", "AlphaCaller", "BetaCaller"] {
            fs::write(
                temp.path().join(format!("{caller}.cs")),
                format!(
                    "namespace Synthetic; public static class {caller} {{ public static void Invoke() {{ Target.Execute(); }} }}"
                ),
            )
            .expect("caller source");
        }

        let request = RelationshipsRequest {
            symbol_id: None,
            repository: temp.path().to_path_buf(),
            symbol: "Synthetic.Target.Execute".to_owned(),
            kind: RelationshipQueryKind::Callers,
            depth: 1,
            limit: 2,
            max_bytes: 16_384,
        };
        let first = relationships(&request)
            .await
            .expect("first fanout response");
        let second = relationships(&request)
            .await
            .expect("second fanout response");
        let names = |response: &RelationshipsResponse| {
            response
                .results
                .iter()
                .map(|result| result.source.qualified_name.clone())
                .collect::<Vec<_>>()
        };

        assert_eq!(names(&first), names(&second));
        assert_eq!(
            names(&first),
            vec![
                "Synthetic.AlphaCaller.Invoke".to_owned(),
                "Synthetic.BetaCaller.Invoke".to_owned(),
            ]
        );
        assert!(first.truncated);
        assert_eq!(first.truncation_reason.as_deref(), Some("result_limit"));
        assert_eq!(first.omitted_count, 1);
    }

    #[tokio::test]
    async fn default_profile_lists_production_callers_before_test_callers_under_a_limit() {
        // wep-csharp-rel-004: callers were ordered by name, so `*.Tests.*` callers filled the
        // agent's limit before the production callers. Tests stay reachable through code_tests.
        let temp = tempfile::tempdir().expect("temp directory");
        let (repository, state_dir) = publish_csharp_repository(
            &temp,
            &[
                (
                    "Target.cs",
                    "namespace Synthetic; public static class Target { public static void Execute() {} }",
                ),
                (
                    "tests/AlphaTests.cs",
                    "namespace Synthetic.Tests; public static class AlphaTests { public static void Run() { Synthetic.Target.Execute(); } }",
                ),
                (
                    "Zeta.cs",
                    "namespace Synthetic; public static class Zeta { public static void Run() { Target.Execute(); } }",
                ),
            ],
        )
        .await;
        let request = |limit: usize| RelationshipsRequest {
            symbol_id: None,
            repository: repository.clone(),
            symbol: "Synthetic.Target.Execute".to_owned(),
            kind: RelationshipQueryKind::Callers,
            depth: 1,
            limit,
            max_bytes: 16_384,
        };
        let names = |response: &RelationshipsResponse| {
            response
                .results
                .iter()
                .map(|result| result.source.qualified_name.clone())
                .collect::<Vec<_>>()
        };
        let run = |limit, profile: RetrievalProfile| {
            let request = request(limit);
            let state_dir = state_dir.clone();
            async move {
                relationships_persisted_with_profile(&request, &state_dir, &profile)
                    .await
                    .expect("callers response")
            }
        };

        let baseline = run(1, RetrievalProfile::baseline()).await;
        assert_eq!(names(&baseline), ["Synthetic.Tests.AlphaTests.Run"]);

        let default = run(1, RetrievalProfile::shipped_default()).await;
        assert_eq!(names(&default), ["Synthetic.Zeta.Run"]);
        assert!(default.truncated);
        assert_eq!(default.omitted_count, 1);

        let all = run(10, RetrievalProfile::shipped_default()).await;
        assert_eq!(
            names(&all),
            ["Synthetic.Zeta.Run", "Synthetic.Tests.AlphaTests.Run"]
        );
    }

    /// Reference-corpus impact-audit shapes: a project with `<ImplicitUsings>`, files that rely on
    /// it, a same-named `Stream.ReadAsync` call, and an argument the loose compilation cannot bind
    /// (a source-generated property in the reference corpus).
    const IMPLICIT_USINGS_FILES: &[(&str, &str)] = &[
        (
            "App/App.csproj",
            "<Project Sdk=\"Microsoft.NET.Sdk\"><PropertyGroup><ImplicitUsings>enable</ImplicitUsings></PropertyGroup></Project>",
        ),
        (
            "App/IStore.cs",
            "using System.Threading; using System.Threading.Tasks; namespace Sample; public interface IStore { Task SaveAsync(string value, CancellationToken cancellationToken); Task<string> ReadAsync(CancellationToken cancellationToken); }",
        ),
        (
            "App/Store.cs",
            "using System.Threading; using System.Threading.Tasks; namespace Sample; public sealed class Store : IStore { public Task SaveAsync(string value, CancellationToken cancellationToken) => Task.CompletedTask; public Task<string> ReadAsync(CancellationToken cancellationToken) => Task.FromResult(\"value\"); }",
        ),
        (
            "App/Coordinator.cs",
            "namespace Sample; public sealed class Coordinator { private readonly IStore _store; public Coordinator(IStore store) { _store = store; } public Task RunAsync(CancellationToken cancellationToken) { return _store.SaveAsync(\"value\", cancellationToken); } }",
        ),
        (
            "App/ViewModel.cs",
            "namespace Sample; public sealed class ViewModel { private readonly IStore _store; public ViewModel(IStore store) { _store = store; } public Task SaveAsync() { return _store.SaveAsync(ProjectPath, CancellationToken.None); } }",
        ),
        (
            "App/Stager.cs",
            "namespace Sample; public sealed class Stager { public async Task<int> CopyAsync(Stream input, CancellationToken cancellationToken) { var buffer = new byte[16]; return await input.ReadAsync(buffer.AsMemory(0, buffer.Length), cancellationToken); } }",
        ),
    ];

    #[tokio::test]
    async fn same_named_members_on_one_line_index_as_distinct_symbols() {
        // An interface and its implementation on one line produced one node id for both
        // `Save` members, and publishing failed with CorruptManifest.
        let temp = tempfile::tempdir().expect("temp directory");
        let (repository, state_dir) = publish_csharp_repository(
            &temp,
            &[
                (
                    "Store.cs",
                    "namespace Sample; public interface IStore { void Save(); } public class Store : IStore { public void Save() {} }",
                ),
                (
                    "store.rs",
                    "struct A; struct B; impl A { fn new() {} } impl B { fn new() {} }\n",
                ),
            ],
        )
        .await;
        let found = find_persisted(
            &FindRequest {
                repository,
                query: "Save".to_owned(),
                limit: 10,
                max_bytes: 16_384,
            },
            &state_dir,
        )
        .await
        .expect("find over the published index");
        let names: HashSet<_> = found
            .results
            .iter()
            .map(|result| result.qualified_name.as_str())
            .collect();
        assert!(names.contains("Sample.IStore.Save"), "{names:?}");
        assert!(names.contains("Sample.Store.Save"), "{names:?}");

        let rust = find_persisted(
            &FindRequest {
                repository: temp.path().join("repository"),
                query: "new".to_owned(),
                limit: 10,
                max_bytes: 16_384,
            },
            &state_dir,
        )
        .await
        .expect("find over the published index");
        let rust_news = rust
            .results
            .iter()
            .filter(|result| result.path == "store.rs" && result.name == "new")
            .count();
        assert_eq!(rust_news, 2, "{:?}", rust.results);
    }

    #[tokio::test]
    async fn default_profile_drops_name_matched_callers_the_compiler_bound_elsewhere() {
        // rr-imp-fileupdaterecoverystore-readasync: `input.SetLength(...)` on a Stream was listed
        // as a caller of Sample.Store.SetLength by name.
        let temp = tempfile::tempdir().expect("temp directory");
        let (repository, state_dir) = publish_csharp_repository(
            &temp,
            &[
                (
                    "App/App.csproj",
                    "<Project Sdk=\"Microsoft.NET.Sdk\"><PropertyGroup><ImplicitUsings>enable</ImplicitUsings></PropertyGroup></Project>",
                ),
                (
                    "App/Store.cs",
                    "namespace Sample; public sealed class Store { public void SetLength(long value) { } }",
                ),
                (
                    "App/Stager.cs",
                    "namespace Sample; public sealed class Stager { public void Copy(Stream input) { input.SetLength(0); } }",
                ),
            ],
        )
        .await;
        let request = RelationshipsRequest {
            symbol_id: None,
            repository,
            symbol: "Sample.Store.SetLength".to_owned(),
            kind: RelationshipQueryKind::Callers,
            depth: 1,
            limit: 20,
            max_bytes: 16_384,
        };
        let callers = |profile: RetrievalProfile| {
            let (request, state_dir) = (request.clone(), state_dir.clone());
            async move {
                relationships_persisted_with_profile(&request, &state_dir, &profile)
                    .await
                    .expect("callers response")
            }
        };
        let has_stager = |response: &RelationshipsResponse| {
            response
                .results
                .iter()
                .any(|result| result.source.qualified_name == "Sample.Stager.Copy")
        };

        let baseline = callers(RetrievalProfile::baseline()).await;
        assert!(
            has_stager(&baseline),
            "baseline keeps the name match: {baseline:#?}"
        );
        let default = callers(RetrievalProfile::shipped_default()).await;
        assert!(
            !has_stager(&default),
            "Stream.SetLength is not a caller: {default:#?}"
        );
        assert!(default
            .warnings
            .contains(&"compiler_rejected_syntax_calls:1".to_owned()));
    }

    #[tokio::test]
    async fn default_profile_compiler_callers_work_for_a_pinned_symbol_id() {
        // code_relationships with only symbol_id sent an empty target name to the worker, and
        // every C# callers query failed with "semantic worker returned an invalid response".
        let temp = tempfile::tempdir().expect("temp directory");
        let (repository, state_dir) = publish_csharp_repository(
            &temp,
            &[
                (
                    "Target.cs",
                    "namespace Synthetic; public static class Target { public static void Execute() {} }",
                ),
                (
                    "Caller.cs",
                    "namespace Synthetic; public static class Caller { public static void Run() { Target.Execute(); } }",
                ),
            ],
        )
        .await;
        let found = find_persisted(
            &FindRequest {
                repository: repository.clone(),
                query: "Execute".to_owned(),
                limit: 5,
                max_bytes: 16_384,
            },
            &state_dir,
        )
        .await
        .expect("find response");
        let symbol_id = found
            .results
            .iter()
            .find(|result| result.qualified_name == "Synthetic.Target.Execute")
            .map(|result| result.symbol_id.clone())
            .expect("Target.Execute candidate");
        let request = RelationshipsRequest {
            symbol_id: Some(symbol_id),
            repository,
            symbol: String::new(),
            kind: RelationshipQueryKind::Callers,
            depth: 1,
            limit: 10,
            max_bytes: 16_384,
        };

        let baseline = relationships_persisted_with_profile(
            &request,
            &state_dir,
            &RetrievalProfile::baseline(),
        )
        .await;
        assert!(
            baseline.is_err(),
            "baseline keeps the old failure: {baseline:?}"
        );

        let default = relationships_persisted_with_profile(
            &request,
            &state_dir,
            &RetrievalProfile::shipped_default(),
        )
        .await
        .expect("pinned callers response");
        assert!(
            default.results.iter().any(|result| {
                result.source.qualified_name == "Synthetic.Caller.Run"
                    && result.resolution_kind == "compiler_resolved"
            }),
            "{default:#?}"
        );
    }

    #[tokio::test]
    async fn default_profile_names_the_enclosing_member_of_a_lambda_caller() {
        let temp = tempfile::tempdir().expect("temp directory");
        let (repository, state_dir) = publish_csharp_repository(
            &temp,
            &[
                (
                    "Store.cs",
                    "namespace Sample; public sealed class Store { public void Save() {} }",
                ),
                (
                    "Scheduler.cs",
                    "namespace Sample; public sealed class Scheduler { private readonly Store _store = new Store(); public System.Action Later() { return () => _store.Save(); } }",
                ),
            ],
        )
        .await;
        let request = RelationshipsRequest {
            symbol_id: None,
            repository,
            symbol: "Sample.Store.Save".to_owned(),
            kind: RelationshipQueryKind::Callers,
            depth: 1,
            limit: 20,
            max_bytes: 16_384,
        };
        let callers = |profile: RetrievalProfile| {
            let (request, state_dir) = (request.clone(), state_dir.clone());
            async move {
                relationships_persisted_with_profile(&request, &state_dir, &profile)
                    .await
                    .expect("callers response")
            }
        };
        let missing = "compiler_caller_missing_from_syntax_index".to_owned();

        let baseline = callers(RetrievalProfile::baseline()).await;
        assert!(baseline.warnings.contains(&missing), "{baseline:#?}");

        let default = callers(RetrievalProfile::shipped_default()).await;
        assert!(!default.warnings.contains(&missing), "{default:#?}");
        assert!(
            default.results.iter().any(|result| {
                result.source.qualified_name == "Sample.Scheduler.Later"
                    && result.resolution_kind == "compiler_resolved"
            }),
            "{default:#?}"
        );
    }

    #[tokio::test]
    async fn default_profile_impact_recovers_dispatch_callers_behind_implicit_usings() {
        let temp = tempfile::tempdir().expect("temp directory");
        let (repository, state_dir) = publish_csharp_repository(&temp, IMPLICIT_USINGS_FILES).await;
        let impact = |profile: RetrievalProfile| {
            let (repository, state_dir) = (repository.clone(), state_dir.clone());
            async move {
                impact_persisted_with_profile(
                    &ImpactRequest {
                        repository,
                        symbol: "Sample.Store.SaveAsync".to_owned(),
                        depth: 1,
                        limit: 20,
                        max_bytes: 65_536,
                    },
                    &state_dir,
                    &profile,
                )
                .await
                .expect("impact response")
            }
        };
        let dispatch = |response: &ImpactResponse| {
            response
                .results
                .iter()
                .filter(|result| result.impact_kind == "possible_dispatch_caller")
                .map(|result| result.affected.qualified_name.clone())
                .collect::<Vec<_>>()
        };

        let mut without_fidelity = RetrievalProfile::shipped_default();
        without_fidelity.compiler_call_fidelity = false;
        assert_eq!(
            dispatch(&impact(without_fidelity).await),
            Vec::<String>::new()
        );

        let default = impact(RetrievalProfile::shipped_default()).await;
        assert_eq!(
            dispatch(&default),
            ["Sample.Coordinator.RunAsync", "Sample.ViewModel.SaveAsync"]
        );
        assert!(default
            .results
            .iter()
            .all(|result| result.classification != "certain"));
    }

    #[tokio::test]
    async fn relationships_depth_two_callees_returns_two_hop() {
        let temp = tempfile::tempdir().expect("temp directory");
        fs::write(
            temp.path().join("Target.cs"),
            "namespace Synthetic; public static class Target { public static void Execute() {} }",
        )
        .expect("target source");
        fs::write(
            temp.path().join("Caller.cs"),
            "namespace Synthetic; public static class Caller { public static void Invoke() { Target.Execute(); } }",
        )
        .expect("caller source");
        fs::write(
            temp.path().join("GrandCaller.cs"),
            "namespace Synthetic; public static class GrandCaller { public static void InvokeCaller() { Caller.Invoke(); } }",
        )
        .expect("grand-caller source");

        let response = relationships(&RelationshipsRequest {
            symbol_id: None,
            repository: temp.path().to_path_buf(),
            symbol: "Synthetic.GrandCaller.InvokeCaller".to_owned(),
            kind: RelationshipQueryKind::Callees,
            depth: 2,
            limit: 10,
            max_bytes: 16_384,
        })
        .await
        .expect("depth-2 callee response");

        assert_eq!(response.results.len(), 2);

        // Depth-1: Caller.Invoke (direct callee)
        let d1 = response.results.iter().find(|r| r.depth == 1);
        assert!(d1.is_some(), "should have depth-1 callee");
        assert!(d1.unwrap().target.qualified_name.contains("Caller"));

        // Depth-2: Target.Execute (transitive callee)
        let d2 = response.results.iter().find(|r| r.depth == 2);
        assert!(d2.is_some(), "should have depth-2 callee");
        assert!(d2.unwrap().target.qualified_name.contains("Target"));
    }

    #[tokio::test]
    async fn relationships_depth_one_unchanged_with_existing_fixture() {
        let temp = tempfile::tempdir().expect("temp directory");
        fs::write(
            temp.path().join("Target.cs"),
            "namespace Synthetic; public static class Target { public static void Execute() {} }",
        )
        .expect("target source");
        fs::write(
            temp.path().join("Caller.cs"),
            "namespace Synthetic; public static class Caller { public static void Invoke() { Target.Execute(); } }",
        )
        .expect("caller source");

        let response_depth1 = relationships(&RelationshipsRequest {
            symbol_id: None,
            repository: temp.path().to_path_buf(),
            symbol: "Synthetic.Target.Execute".to_owned(),
            kind: RelationshipQueryKind::Callers,
            depth: 1,
            limit: 10,
            max_bytes: 16_384,
        })
        .await
        .expect("depth-1 relationship response");

        let response_depth2 = relationships(&RelationshipsRequest {
            symbol_id: None,
            repository: temp.path().to_path_buf(),
            symbol: "Synthetic.Target.Execute".to_owned(),
            kind: RelationshipQueryKind::Callers,
            depth: 2,
            limit: 10,
            max_bytes: 16_384,
        })
        .await
        .expect("depth-2 relationship response");

        // Depth-1 results in depth-2 response should have depth=1 and be identical to depth-1 response
        let d1_in_d2 = response_depth2
            .results
            .iter()
            .filter(|r| r.depth == 1)
            .count();
        assert_eq!(d1_in_d2, response_depth1.results.len());
        assert_eq!(response_depth1.results.len(), 1);
        assert_eq!(response_depth1.results[0].depth, 1);
        assert_eq!(
            response_depth1.results[0].source.qualified_name,
            "Synthetic.Caller.Invoke"
        );
    }

    #[tokio::test]
    async fn context_persisted_deduplicates_evidence_across_base_and_graph_phases() {
        let temp = tempfile::tempdir().expect("temp directory");
        let (repository, state_dir) = publish_csharp_repository(
            &temp,
            &[
                (
                    "Widget.cs",
                    "namespace Synthetic\n{\n    public sealed class Widget { public void Execute() { } }\n}\n",
                ),
                (
                    "Caller.cs",
                    "namespace Synthetic\n{\n    public sealed class Caller { public void Invoke() { Widget.Execute(); } }\n}\n",
                    ),
                (
                    "Consumer.cs",
                    "namespace Synthetic\n{\n    public sealed class Consumer { public void Consume() { Caller.Invoke(); } }\n}\n",
                ),
                (
                    "tests/WidgetTests.cs",
                    "using Synthetic;\nnamespace Synthetic.Tests\n{\n    public sealed class WidgetTests { public void Execute_calls_widget() { Widget.Execute(); } }\n}\n",
                ),
            ],
        )
        .await;

        // Query that triggers callers + tests + impact via "caller, exercise, impact"
        let response = context_persisted(
            &ContextRequest {
                repository: repository.clone(),
                question: "Who calls Synthetic.Widget.Execute, what tests exercise it, and what impact does it have?".to_owned(),
                limit: 10,
                max_bytes: 32_768,
                detail: ContextDetail::Compact,
            },
            &state_dir,
        )
        .await
        .expect("composed persisted context");

        // Verify no duplicate qualified names in evidence
        let qualified_names: Vec<&str> = response
            .evidence
            .iter()
            .map(|e| e.symbol.qualified_name.as_str())
            .collect();
        let unique_names: std::collections::HashSet<&str> =
            qualified_names.iter().copied().collect();
        assert_eq!(
            qualified_names.len(),
            unique_names.len(),
            "evidence must not contain duplicate qualified_names; dups: {qualified_names:?}"
        );

        // The key invariant: the same symbol must not appear in TWO separate evidence entries.
        for item in &response.evidence {
            let qn = &item.symbol.qualified_name;
            let evidence_count_with_qn = response
                .evidence
                .iter()
                .filter(|e| e.symbol.qualified_name.as_str() == qn)
                .count();
            assert_eq!(
                evidence_count_with_qn, 1,
                "qualified_name {qn:?} appears {evidence_count_with_qn} times in evidence"
            );
        }
    }

    #[tokio::test]
    async fn context_persisted_no_graph_sections_when_no_intent_detected() {
        let temp = tempfile::tempdir().expect("temp directory");
        let (repository, state_dir) = publish_csharp_repository(
            &temp,
            &[
                (
                    "Widget.cs",
                    "namespace Synthetic\n{\n    public sealed class Widget { public void Execute() { } }\n}\n",
                ),
            ],
        )
        .await;

        // Query with NO caller/test/impact keywords
        let response = context_persisted(
            &ContextRequest {
                repository: repository.clone(),
                question: "Where is Synthetic.Widget.Execute defined?".to_owned(),
                limit: 10,
                max_bytes: 32_768,
                detail: ContextDetail::Compact,
            },
            &state_dir,
        )
        .await
        .expect("context persisted for plain definition query");

        // The graph intents should be all false, so no graph_evidence plan steps
        let graph_operations: Vec<&str> = response
            .plan
            .iter()
            .filter(|step| step.stage == "graph_evidence")
            .map(|step| step.operation)
            .collect();
        assert!(
            graph_operations.is_empty(),
            "no graph phases should run for a plain definition query; found: {graph_operations:?}"
        );
    }

    #[tokio::test]
    async fn context_persisted_treats_wrappers_as_caller_intent() {
        let temp = tempfile::tempdir().expect("temp directory");
        let (repository, state_dir) = publish_csharp_repository(
            &temp,
            &[
                (
                    "Target.cs",
                    "namespace Synthetic { public static class Target { public static void Execute() { } } }",
                ),
                (
                    "Wrappers.cs",
                    "namespace Synthetic { public static class Wrappers { public static void First() { Target.Execute(); } public static void Second() { Target.Execute(); } public static void Third() { Target.Execute(); } } }",
                ),
            ],
        )
        .await;

        let response = context_persisted(
            &ContextRequest {
                repository,
                question: "Which wrappers alias Synthetic.Target.Execute?".to_owned(),
                limit: 10,
                max_bytes: 32_768,
                detail: ContextDetail::Compact,
            },
            &state_dir,
        )
        .await
        .expect("wrapper context");
        let names: std::collections::HashSet<&str> = response
            .evidence
            .iter()
            .map(|item| item.symbol.qualified_name.as_str())
            .collect();

        assert!(names.contains("Synthetic.Wrappers.First"));
        assert!(names.contains("Synthetic.Wrappers.Second"));
        assert!(names.contains("Synthetic.Wrappers.Third"));
    }

    #[test]
    fn compact_context_is_smaller_and_expanded_context_preserves_full_evidence() {
        let temp = tempfile::tempdir().expect("temp directory");
        let body = (0..90)
            .map(|line| format!("        var value{line} = {line};"))
            .collect::<Vec<_>>()
            .join("\n");
        fs::write(
            temp.path().join("LongService.cs"),
            format!(
                "namespace Synthetic;\npublic sealed class LongService\n{{\n    public void Execute()\n    {{\n{body}\n    }}\n}}\n"
            ),
        )
        .expect("long source");

        let query = |detail| ContextRequest {
            repository: temp.path().to_path_buf(),
            question: "Show Synthetic.LongService.Execute".to_owned(),
            limit: 10,
            max_bytes: 16_384,
            detail,
        };

        let compact = context(&query(ContextDetail::Compact)).expect("compact context");
        let expanded = context(&query(ContextDetail::Expanded)).expect("expanded context");
        let compact_bytes = serde_json::to_vec(&compact).expect("compact JSON").len();
        let expanded_bytes = serde_json::to_vec(&expanded).expect("expanded JSON").len();

        assert!(compact_bytes < expanded_bytes);
        assert!(compact.evidence[0].snippet.truncated);
        assert!(!compact.evidence[0].snippet.text.contains("value89"));
        assert!(expanded.evidence[0].snippet.text.contains("value89"));
    }

    #[test]
    fn expanded_context_preserves_ordered_guard_exception_and_fallback_flow() {
        let temp = tempfile::tempdir().expect("temp directory");
        fs::write(
            temp.path().join("resolver.py"),
            "def resolve(candidate):\n    if candidate is None:\n        return None\n    try:\n        value = candidate()\n        if value:\n            return value\n    except Exception:\n        pass\n    return (None, None, None, None, None)\n",
        )
        .expect("source");

        let response = context(&ContextRequest {
            repository: temp.path().to_path_buf(),
            question: "Show resolver.resolve".to_owned(),
            limit: 4,
            max_bytes: 8_192,
            detail: ContextDetail::Expanded,
        })
        .expect("expanded context");
        let snippet = &response.evidence[0].snippet;

        assert!(!snippet.truncated);
        assert!(
            snippet.text.find("if candidate is None").unwrap() < snippet.text.find("try:").unwrap()
        );
        assert!(
            snippet.text.find("try:").unwrap() < snippet.text.find("except Exception").unwrap()
        );
        assert!(
            snippet.text.find("except Exception").unwrap()
                < snippet
                    .text
                    .find("return (None, None, None, None, None)")
                    .unwrap()
        );
    }

    #[test]
    fn expanded_context_keeps_nearby_module_aliases_and_exclusions() {
        let temp = tempfile::tempdir().expect("temp directory");
        fs::write(
            temp.path().join("provider_registry.py"),
            "_PROVIDER_ALIASES = {\"alpha\": \"provider_alpha\", \"beta\": \"provider_beta\"}\n_EXCLUDED_LIVE_SOURCES = (\"decoy\",)\n# provider registry metadata\n# alias source\n# exclusion source\n# canonicalization contract\n# live-source boundary\n# replay boundary\n# registry boundary\n# lookup boundary\n# nearby declaration context 01\n# nearby declaration context 02\n# nearby declaration context 03\n# nearby declaration context 04\n# nearby declaration context 05\n# nearby declaration context 06\n# nearby declaration context 07\n# nearby declaration context 08\n# nearby declaration context 09\n# nearby declaration context 10\n# nearby declaration context 11\n# nearby declaration context 12\n\n\ndef canonical_provider_id(provider_id):\n    if provider_id == \"decoy\":\n        return None\n    return provider_id\n",
        )
        .expect("source");

        let response = context(&ContextRequest {
            repository: temp.path().to_path_buf(),
            question: "Show provider_registry.canonical_provider_id".to_owned(),
            limit: 4,
            max_bytes: 16_384,
            detail: ContextDetail::Expanded,
        })
        .expect("expanded context");
        let snippet = &response.evidence[0].snippet;

        assert!(
            snippet.text.contains("_PROVIDER_ALIASES"),
            "expanded snippet must surface the nearby alias constants:\n{}",
            snippet.text
        );
        assert!(
            snippet.text.contains("_EXCLUDED_LIVE_SOURCES"),
            "expanded snippet must surface the nearby exclusion constants:\n{}",
            snippet.text
        );
    }

    #[test]
    fn context_snippets_keep_enough_depth_when_many_results_are_allowed() {
        let request = ContextRequest {
            repository: PathBuf::from("."),
            question: "Show App.OnStartup".to_owned(),
            limit: 8,
            max_bytes: 12_288,
            detail: ContextDetail::Expanded,
        };

        assert_eq!((4_096, 180), context_snippet_limits(&request, 8));
    }

    #[tokio::test]
    async fn context_persisted_impact_does_not_reduplicate_base_evidence() {
        let temp = tempfile::tempdir().expect("temp directory");
        let (repository, state_dir) = publish_csharp_repository(
            &temp,
            &[
                (
                    "Widget.cs",
                    "namespace Synthetic\n{\n    public sealed class Widget { public void Execute() { } }\n}\n",
                ),
                (
                    "Caller.cs",
                    "namespace Synthetic\n{\n    public sealed class Caller { public void Invoke() { Widget.Execute(); } }\n}\n",
                ),
                (
                    "tests/CallerTests.cs",
                    "using Synthetic;\nnamespace Synthetic.Tests\n{\n    public sealed class CallerTests { public void Invoke_calls_widget() { Caller.Invoke(); } }\n}\n",
                ),
            ],
        )
        .await;

        // The impact phase finds Caller.Invoke as affected. The callers phase also returns
        // Caller.Invoke. After dedup, Caller.Invoke must appear exactly once.
        let response = context_persisted(
            &ContextRequest {
                repository: repository.clone(),
                question: "What impact does Synthetic.Widget.Execute have and who calls it?"
                    .to_owned(),
                limit: 10,
                max_bytes: 32_768,
                detail: ContextDetail::Compact,
            },
            &state_dir,
        )
        .await
        .expect("composed context with impact");

        let caller_count = response
            .evidence
            .iter()
            .filter(|e| e.symbol.qualified_name == "Synthetic.Caller.Invoke")
            .count();
        assert_eq!(
            caller_count, 1,
            "Caller.Invoke must appear exactly once across all evidence sections (not duplicated between callers and impact)"
        );
    }

    #[tokio::test]
    async fn duplicate_snippet_rejected_when_same_symbol_in_base_and_graph_phase() {
        // Scenario: a symbol found by the initial code_find also appears as
        // a caller target in the graph phase. The graph-phase code path must
        // skip adding duplicate evidence (and thus duplicate snippet) for it.
        let temp = tempfile::tempdir().expect("temp directory");
        let (repository, state_dir) = publish_csharp_repository(
            &temp,
            &[
                (
                    "Service.cs",
                    "namespace Synthetic\n{\n    public sealed class Service { public void Run() { } }\n}\n",
                ),
                (
                    "Manager.cs",
                    "namespace Synthetic\n{\n    public sealed class Manager { public void Start() { Service.Run(); } }\n}\n",
                ),
                (
                    "tests/ServiceTests.cs",
                    "using Synthetic;\nnamespace Synthetic.Tests\n{\n    public sealed class ServiceTests { public void Run_works() { Service.Run(); } }\n}\n",
                ),
            ],
        )
        .await;

        // Query that triggers callers intent for Service.Run
        let response = context_persisted(
            &ContextRequest {
                repository: repository.clone(),
                question: "Who calls Synthetic.Service.Run and which tests exercise it?".to_owned(),
                limit: 10,
                max_bytes: 32_768,
                detail: ContextDetail::Compact,
            },
            &state_dir,
        )
        .await
        .expect("context with callers and tests");

        // Verify Service.Run appears only once (from base evidence), not duplicated by callers phase
        let service_run_count = response
            .evidence
            .iter()
            .filter(|e| e.symbol.qualified_name == "Synthetic.Service.Run")
            .count();
        assert_eq!(
            service_run_count, 1,
            "Synthetic.Service.Run must appear exactly once; duplicate snippet evidence was rejected"
        );

        // Also verify no duplicate manager evidence from callers + impact overlap
        let manager_count = response
            .evidence
            .iter()
            .filter(|e| e.symbol.qualified_name == "Synthetic.Manager.Start")
            .count();
        assert_eq!(
            manager_count, 1,
            "Synthetic.Manager.Start must appear exactly once (dedup across callers and impact)"
        );

        // Verify no duplicate snippet texts in the JSON
        // Each evidence entry has exactly one snippet; no entry should appear twice
        for evidence in &response.evidence {
            let qn = &evidence.symbol.qualified_name;
            let match_count = response
                .evidence
                .iter()
                .filter(|e| e.symbol.qualified_name == *qn)
                .count();
            assert_eq!(
                match_count, 1,
                "qualified_name {qn} appears {match_count} times in evidence"
            );
        }
    }

    #[tokio::test]
    async fn impact_alternate_call_spellings_are_not_unresolved_references() {
        let temp = tempfile::tempdir().expect("temp directory");
        let (repository, state_dir) = publish_csharp_repository(
            &temp,
            &[
                (
                    "Target.cs",
                    "namespace Synthetic;\npublic static class Target { public static void Execute() { } }\n",
                ),
                (
                    "tests/TargetTests.cs",
                    "namespace Synthetic.Tests;\npublic static class TargetTests\n{\n    public static void Execute_calls_target() => Synthetic.Target.Execute();\n}\n",
                ),
            ],
        )
        .await;
        let response = impact_persisted(
            &ImpactRequest {
                repository,
                symbol: "Synthetic.Target.Execute".to_owned(),
                depth: 1,
                limit: 10,
                max_bytes: 8_192,
            },
            &state_dir,
        )
        .await
        .expect("impact response");
        assert!(
            response.unsupported_semantics.is_empty(),
            "{:?} {:?}",
            response.unsupported_semantics,
            response.warnings
        );
    }

    #[tokio::test]
    async fn impact_depth_two_returns_transitive_caller_classification() {
        let temp = tempfile::tempdir().expect("temp directory");
        let (repository, state_dir) = publish_csharp_repository(
            &temp,
            &[
                (
                    "Target.cs",
                    "namespace Synthetic\n{\n    public sealed class Target { public void Execute() { } }\n}\n",
                ),
                (
                    "Caller.cs",
                    "namespace Synthetic\n{\n    public sealed class Caller { public void Invoke() { Target.Execute(); } }\n}\n",
                ),
                (
                    "tests/TargetTests.cs",
                    "using Synthetic;\nnamespace Synthetic.Tests\n{\n    public sealed class TargetTests { public void Execute_calls_target() { Target.Execute(); } }\n}\n",
                ),
            ],
        )
        .await;

        // Depth-1: direct caller and test
        let response1 = impact_persisted(
            &ImpactRequest {
                repository: repository.clone(),
                symbol: "Synthetic.Target.Execute".to_owned(),
                depth: 1,
                limit: 10,
                max_bytes: 8_192,
            },
            &state_dir,
        )
        .await
        .expect("impact depth-1 response");

        let callers: Vec<_> = response1
            .results
            .iter()
            .filter(|r| r.impact_kind == "direct_caller")
            .collect();
        assert_eq!(callers.len(), 1, "should have one direct caller");
        assert_eq!(callers[0].classification, "certain");

        let tests: Vec<_> = response1
            .results
            .iter()
            .filter(|r| r.impact_kind == "candidate_test")
            .collect();
        assert_eq!(tests.len(), 1, "should have one candidate test");
        assert_eq!(tests[0].classification, "certain");
        assert_eq!(tests[0].test_classification, Some("likely"));

        // Add GrandCaller for depth-2
        fs::write(
            repository.join("GrandCaller.cs"),
            "namespace Synthetic\n{\n    public sealed class GrandCaller { public void Run() { Caller.Invoke(); } }\n}\n",
        )
        .expect("grand-caller source");

        // Re-publish after adding GrandCaller
        update_index(&UpdateRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("incremental update");

        // Depth-2: should now show transitive_caller
        let response2 = impact_persisted(
            &ImpactRequest {
                repository: repository.clone(),
                symbol: "Synthetic.Target.Execute".to_owned(),
                depth: 2,
                limit: 10,
                max_bytes: 8_192,
            },
            &state_dir,
        )
        .await
        .expect("impact depth-2 response");

        let transitive: Vec<_> = response2
            .results
            .iter()
            .filter(|r| r.impact_kind == "transitive_caller")
            .collect();
        assert!(
            !transitive.is_empty(),
            "should have transitive caller; results: {:?}",
            response2
                .results
                .iter()
                .map(|r| r.impact_kind)
                .collect::<Vec<_>>()
        );
        assert_eq!(transitive[0].classification, "certain");
        // Depth-2 hops: first is the intermediate caller, second is the full chain
        assert_eq!(transitive[0].hops.len(), 2);
        assert_eq!(transitive[0].hops[0].depth, 1);
    }
}

#[cfg(test)]
mod us4_tests {
    //! Spec 004 US4: characterization of containment (FR-013), identifier cues (FR-014),
    //! part preservation (FR-036), and RRF behavior, per retrieval profile.
    use super::*;
    use crate::profile::Ranking;
    use crate::tests::publish_csharp_repository;

    const SHOP: &[(&str, &str)] = &[
        (
            "OrderProcessor.cs",
            "namespace Shop\n{\n    public class OrderProcessor\n    {\n        public void ProcessOrder() { }\n        public void CancelOrder() { }\n    }\n}\n",
        ),
        (
            "Billing.cs",
            "namespace Shop\n{\n    public class BillingService\n    {\n        public void ChargeCard() { }\n    }\n}\n",
        ),
    ];

    fn profile(f: impl FnOnce(&mut RetrievalProfile)) -> RetrievalProfile {
        let mut p = RetrievalProfile::baseline();
        p.id = "trial".to_owned();
        f(&mut p);
        p
    }

    async fn names(question: &str, limit: usize, profile: &RetrievalProfile) -> Vec<String> {
        let temp = tempfile::tempdir().unwrap();
        let (repo, state) = publish_csharp_repository(&temp, SHOP).await;
        context_persisted_with_profile(
            &ContextRequest {
                repository: repo,
                question: question.to_owned(),
                limit,
                max_bytes: 16_384,
                detail: ContextDetail::Compact,
            },
            &state,
            profile,
        )
        .await
        .unwrap()
        .evidence
        .into_iter()
        .map(|e| e.symbol.qualified_name)
        .collect()
    }

    #[tokio::test]
    async fn contained_candidates_take_no_position_under_containment_dedup() {
        let q = "OrderProcessor ProcessOrder";
        let baseline = names(q, 6, &RetrievalProfile::baseline()).await;
        assert!(baseline.contains(&"Shop.OrderProcessor".to_owned()));
        assert!(baseline.contains(&"Shop.OrderProcessor.ProcessOrder".to_owned()));
        let deduped = names(q, 6, &profile(|p| p.containment_dedup = true)).await;
        assert_eq!(deduped, vec!["Shop.OrderProcessor".to_owned()]);
    }

    #[tokio::test]
    async fn identifier_cues_take_the_exact_tier() {
        let q = "How does OrderProcessor cancel and what charges BillingService";
        let baseline = names(q, 6, &RetrievalProfile::baseline()).await;
        let class_position = baseline
            .iter()
            .position(|n| n == "Shop.OrderProcessor")
            .unwrap();
        let method_position = baseline
            .iter()
            .position(|n| n == "Shop.OrderProcessor.CancelOrder")
            .unwrap();
        assert!(
            method_position < class_position,
            "baseline ranks the method first: {baseline:?}"
        );
        for p in [
            profile(|p| p.identifier_cue_tier = true),
            profile(|p| p.ranking = Ranking::Rrf),
        ] {
            let tiered = names(q, 6, &p).await;
            let top2: HashSet<&str> = tiered.iter().take(2).map(String::as_str).collect();
            assert_eq!(
                top2,
                HashSet::from(["Shop.OrderProcessor", "Shop.BillingService"]),
                "{tiered:?}"
            );
        }
    }

    #[tokio::test]
    async fn two_part_question_keeps_one_candidate_per_part() {
        let q = "Where is ChargeCard in BillingService and CancelOrder in OrderProcessor";
        for p in [
            RetrievalProfile::baseline(),
            profile(|p| p.ranking = Ranking::Rrf),
        ] {
            let result = names(q, 2, &p).await;
            assert!(
                result.iter().any(|n| n.contains("BillingService")),
                "{:?} {result:?}",
                p.ranking
            );
            assert!(
                result.iter().any(|n| n.contains("OrderProcessor")),
                "{:?} {result:?}",
                p.ranking
            );
        }
    }

    /// SC-014: wherever the baseline page delivers a candidate for every requested part, the
    /// candidate profiles must too. The offline corpus has no such case (vacuous), so this
    /// synthetic sweep supplies them; a guard keeps the sweep from going vacuous itself.
    #[tokio::test]
    async fn part_coverage_is_never_lost_by_candidate_profiles() {
        let temp = tempfile::tempdir().unwrap();
        let (repo, state) = publish_csharp_repository(&temp, SHOP).await;
        let parts: [(&str, &str); 4] = [
            ("ChargeCard", "BillingService"),
            ("CancelOrder", "OrderProcessor"),
            ("ProcessOrder", "OrderProcessor"),
            ("BillingService", "BillingService"),
        ];
        let questions: Vec<(String, Vec<&str>)> = vec![
            (
                format!("Where is {} and {}", parts[0].0, parts[1].0),
                vec![parts[0].1, parts[1].1],
            ),
            (
                format!("How does {} relate to {}", parts[1].1, parts[3].1),
                vec![parts[1].1, parts[3].1],
            ),
            (
                format!(
                    "Show {} then {} then {}",
                    parts[0].0, parts[2].0, parts[3].0
                ),
                vec![parts[0].1, parts[2].1, parts[3].1],
            ),
            (
                format!("What charges {} and cancels {}", parts[3].1, parts[1].1),
                vec![parts[3].1, parts[1].1],
            ),
        ];
        let candidates = [
            ("rrf", profile(|p| p.ranking = Ranking::Rrf)),
            (
                "cues-dedup",
                profile(|p| {
                    p.identifier_cue_tier = true;
                    p.containment_dedup = true;
                }),
            ),
        ];
        let mut baseline_covered = 0;
        for (question, wanted) in &questions {
            for limit in 2..=6 {
                let run = |profile: RetrievalProfile| {
                    let (repo, state, question) = (repo.clone(), state.clone(), question.clone());
                    async move {
                        context_persisted_with_profile(
                            &ContextRequest {
                                repository: repo,
                                question,
                                limit,
                                max_bytes: 16_384,
                                detail: ContextDetail::Compact,
                            },
                            &state,
                            &profile,
                        )
                        .await
                        .unwrap()
                        .evidence
                        .into_iter()
                        .map(|e| e.symbol.qualified_name)
                        .collect::<Vec<_>>()
                    }
                };
                let covers = |names: &[String]| {
                    wanted
                        .iter()
                        .all(|part| names.iter().any(|name| name.contains(part)))
                };
                let base = run(RetrievalProfile::baseline()).await;
                if !covers(&base) {
                    continue;
                }
                baseline_covered += 1;
                for (label, candidate) in &candidates {
                    let page = run(candidate.clone()).await;
                    assert!(
                        covers(&page),
                        "{label} lost coverage for {question:?} at limit {limit}: {page:?} (baseline {base:?})"
                    );
                }
            }
        }
        assert!(
            baseline_covered >= 8,
            "sweep went vacuous: only {baseline_covered} baseline-covered cases"
        );
    }

    /// A named identifier's own sub-query is read deeper under refined profiles, so a fifth
    /// sibling (e.g. the fifth test of one function) is not lost behind the per-query cap of 4.
    #[tokio::test]
    async fn named_identifier_query_is_read_deeper_under_refined_profiles() {
        let temp = tempfile::tempdir().unwrap();
        let methods: String = (1..=6)
            .map(|n| format!("        public void Test_ProcessOrder_Case{n}() {{ }}\n"))
            .collect();
        let source = format!(
            "namespace Shop.Tests\n{{\n    public class OrderTests\n    {{\n{methods}    }}\n}}\n"
        );
        let (repo, state) =
            publish_csharp_repository(&temp, &[("OrderTests.cs", source.as_str())]).await;
        let count = |profile: RetrievalProfile| {
            let (repo, state) = (repo.clone(), state.clone());
            async move {
                context_persisted_with_profile(
                    &ContextRequest {
                        repository: repo,
                        question: "Which tests cover ProcessOrder".to_owned(),
                        limit: 10,
                        max_bytes: 16_384,
                        detail: ContextDetail::Compact,
                    },
                    &state,
                    &profile,
                )
                .await
                .unwrap()
                .evidence
                .into_iter()
                .filter(|e| e.symbol.qualified_name.contains("Test_ProcessOrder_Case"))
                .count()
            }
        };
        let baseline = count(RetrievalProfile::baseline()).await;
        let refined = count(profile(|p| p.identifier_cue_tier = true)).await;
        assert!(refined >= 5, "refined profile found {refined}");
        assert!(refined >= baseline, "{refined} < {baseline}");
    }

    #[test]
    fn relationship_intent_words_never_form_a_focused_query() {
        let q = "callers uses imports tests impact";
        assert!(
            !context_candidate_queries_for(q, false).is_empty(),
            "pins today's behavior"
        );
        assert!(context_candidate_queries_for(q, true).is_empty());
    }

    #[test]
    fn identifier_cue_words_recognise_code_shaped_tokens() {
        let cues = identifier_cue_words(
            "How does OrderProcessor use snake_case, $ref and sha256 inside Main?",
        );
        assert_eq!(cues, ["OrderProcessor", "snake_case", "$ref", "sha256"]);
    }
}

#[cfg(test)]
mod semantic_index_tests {
    use super::*;
    use crate::profile::{RetrievalProfile, SemanticConfig, SemanticSource};
    use crate::semantic::{
        set_test_runtime, Embedder, EmbeddingIdentity, SemanticError, SemanticRuntime, POTION_DIMS,
        POTION_MODEL_ID,
    };
    use std::sync::Arc;

    /// Symbols whose text mentions `settle_account` embed on axis 0, everything else on axis 1.
    /// Queries embed on axis 0, so `settle_account` is the nearest semantic symbol.
    struct AxisEmbedder;

    fn axis_vector(near: bool) -> Vec<f32> {
        let mut vector = vec![0.0; POTION_DIMS];
        vector[usize::from(!near)] = 1.0;
        vector
    }

    impl Embedder for AxisEmbedder {
        fn embed_documents(&self, texts: &[String]) -> Result<Vec<Vec<f32>>, SemanticError> {
            Ok(texts
                .iter()
                .map(|text| axis_vector(text.contains("settle_account")))
                .collect())
        }

        fn embed_query(&self, _text: &str) -> Result<Vec<f32>, SemanticError> {
            Ok(axis_vector(true))
        }
    }

    const SOURCE: &str = "pub fn charge_customer(order: u32) -> u32 {
    order + 1
}

pub fn settle_account(ledger: u32) -> u32 {
    ledger * 2
}

pub fn unrelated_helper() -> u32 {
    3
}
";

    fn fake_runtime() -> SemanticRuntime {
        SemanticRuntime {
            identity: EmbeddingIdentity::potion(),
            embedder: Arc::new(AxisEmbedder),
        }
    }

    fn semantic_profile(quota: u32) -> RetrievalProfile {
        let mut profile = RetrievalProfile::baseline();
        profile.semantic = SemanticConfig {
            source: SemanticSource::Potion,
            model_dir: Some("unused-by-fake-runtime".to_owned()),
            endpoint_url: None,
            model_id: None,
            revision: None,
            quota,
            reserve: 0,
        };
        profile
    }

    fn endpoint_profile() -> RetrievalProfile {
        let mut profile = RetrievalProfile::baseline();
        profile.semantic = SemanticConfig {
            source: SemanticSource::Endpoint,
            model_dir: None,
            endpoint_url: Some("http://127.0.0.1:9/".to_owned()),
            model_id: Some("nomic-ai/CodeRankEmbed".to_owned()),
            revision: Some("3c4b60807d71f79b43f3c4363786d9493691f8b1".to_owned()),
            quota: 4,
            reserve: 0,
        };
        profile
    }

    fn fixture() -> (tempfile::TempDir, IndexRequest) {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        std::fs::create_dir_all(repository.join("src")).expect("source directory");
        std::fs::write(repository.join("src/lib.rs"), SOURCE).expect("source file");
        let request = IndexRequest {
            repository,
            state_dir: temp.path().join("state"),
        };
        (temp, request)
    }

    fn find_request(index: &IndexRequest) -> FindRequest {
        FindRequest {
            repository: index.repository.clone(),
            query: "reconcile".to_owned(),
            limit: 10,
            max_bytes: 8_192,
        }
    }

    fn manifest_text(index: &IndexRequest, generation: &str) -> String {
        let root = repository_state_root(&index.state_dir, &index.repository).expect("state root");
        std::fs::read_to_string(
            root.join("generations")
                .join(generation)
                .join("manifest.json"),
        )
        .expect("manifest")
    }

    #[tokio::test]
    async fn baseline_manifest_has_no_embedding_block_and_keeps_generation_id() {
        let (_temp, index_request) = fixture();
        let published = publish_index(&index_request)
            .await
            .expect("baseline publish");
        let generation = published.index.generation;
        assert!(!manifest_text(&index_request, &generation).contains("\"embedding\""));
        assert_eq!(
            generation,
            fingerprint_repository(&index_request.repository)
                .expect("fingerprint")
                .generation
        );
    }

    #[tokio::test]
    async fn embedding_block_changes_generation_id_only_when_present() {
        let (_temp, index_request) = fixture();
        let baseline = publish_index(&index_request)
            .await
            .expect("baseline publish")
            .index
            .generation;
        let published = {
            let _runtime = set_test_runtime(fake_runtime());
            publish_index_with_profile(&index_request, &semantic_profile(4))
                .await
                .expect("semantic publish")
        };
        assert_ne!(published.index.generation, baseline);
        let manifest: serde_json::Value =
            serde_json::from_str(&manifest_text(&index_request, &published.index.generation))
                .expect("manifest json");
        assert_eq!(manifest["embedding"]["model_id"], POTION_MODEL_ID);
        assert!(manifest["embedding"]["vector_count"].as_u64().unwrap_or(0) > 0);
    }

    #[tokio::test]
    async fn profile_embedding_mismatch_is_index_migration_required() {
        let (_temp, index_request) = fixture();
        publish_index(&index_request)
            .await
            .expect("baseline publish");
        let request = find_request(&index_request);
        let error =
            find_persisted_with_profile(&request, &index_request.state_dir, &semantic_profile(4))
                .await
                .expect_err("semantic profile over baseline index");
        assert!(
            matches!(error, RetrievalError::IndexMigrationRequired),
            "{error:?}"
        );

        {
            let _runtime = set_test_runtime(fake_runtime());
            publish_index_with_profile(&index_request, &semantic_profile(4))
                .await
                .expect("semantic publish");
        }
        let error =
            find_persisted_with_profile(&request, &index_request.state_dir, &endpoint_profile())
                .await
                .expect_err("coderank profile over potion index");
        assert!(
            matches!(error, RetrievalError::IndexMigrationRequired),
            "{error:?}"
        );
        find_persisted(&request, &index_request.state_dir)
            .await
            .expect("baseline profile ignores the embedding block");
    }

    /// Records every document text it embeds, at the vector width of the identity it serves.
    struct RecordingEmbedder {
        texts: Arc<std::sync::Mutex<Vec<String>>>,
        dims: usize,
    }

    impl Embedder for RecordingEmbedder {
        fn embed_documents(&self, texts: &[String]) -> Result<Vec<Vec<f32>>, SemanticError> {
            self.texts
                .lock()
                .expect("recorded texts")
                .extend(texts.iter().cloned());
            Ok(texts
                .iter()
                .map(|text| {
                    let mut vector = vec![0.0; self.dims];
                    vector[usize::from(!text.contains("settle_account"))] = 1.0;
                    vector
                })
                .collect())
        }

        fn embed_query(&self, _text: &str) -> Result<Vec<f32>, SemanticError> {
            Ok(axis_vector(true))
        }
    }

    #[tokio::test]
    async fn republish_embeds_only_nodes_of_changed_files() {
        let (_temp, index_request) = fixture();
        let other = index_request.repository.join("src/other.rs");
        std::fs::write(&other, "pub fn other_helper() -> u32 {\n    7\n}\n").expect("other source");
        let texts = Arc::new(std::sync::Mutex::new(Vec::new()));
        let runtime = || SemanticRuntime {
            identity: EmbeddingIdentity::potion(),
            embedder: Arc::new(RecordingEmbedder {
                texts: Arc::clone(&texts),
                dims: POTION_DIMS,
            }),
        };
        {
            let _runtime = set_test_runtime(runtime());
            publish_index_with_profile(&index_request, &semantic_profile(4))
                .await
                .expect("first semantic publish");
        }
        let first_texts = std::mem::take(&mut *texts.lock().expect("recorded texts"));
        assert!(first_texts
            .iter()
            .any(|text| text.starts_with("path: src/lib.rs\n")));
        assert!(first_texts
            .iter()
            .any(|text| text.starts_with("path: src/other.rs\n")));

        std::fs::write(
            &other,
            "pub fn other_helper() -> u32 {\n    7\n}\n\npub fn other_extra() -> u32 {\n    8\n}\n",
        )
        .expect("edited other source");
        let second = {
            let _runtime = set_test_runtime(runtime());
            publish_index_with_profile(&index_request, &semantic_profile(4))
                .await
                .expect("semantic republish")
        };
        assert!(second.published);
        let second_texts = std::mem::take(&mut *texts.lock().expect("recorded texts"));
        assert!(!second_texts.is_empty());
        assert!(
            second_texts.len() < first_texts.len(),
            "republish re-embedded {} of {} texts",
            second_texts.len(),
            first_texts.len()
        );
        assert!(
            second_texts
                .iter()
                .all(|text| text.starts_with("path: src/other.rs\n")),
            "republish re-embedded unchanged nodes: {second_texts:?}"
        );
    }

    #[tokio::test]
    async fn embedding_identity_change_re_embeds_unchanged_files() {
        let (_temp, index_request) = fixture();
        let texts = Arc::new(std::sync::Mutex::new(Vec::new()));
        let runtime = |identity: EmbeddingIdentity| SemanticRuntime {
            embedder: Arc::new(RecordingEmbedder {
                texts: Arc::clone(&texts),
                dims: identity.dims,
            }),
            identity,
        };
        {
            let _runtime = set_test_runtime(runtime(EmbeddingIdentity::potion()));
            publish_index_with_profile(&index_request, &semantic_profile(4))
                .await
                .expect("potion publish");
        }
        let potion_texts = std::mem::take(&mut *texts.lock().expect("recorded texts"));
        {
            let _runtime = set_test_runtime(runtime(EmbeddingIdentity::coderank()));
            publish_index_with_profile(&index_request, &endpoint_profile())
                .await
                .expect("coderank publish over potion vectors");
        }
        let coderank_texts = std::mem::take(&mut *texts.lock().expect("recorded texts"));
        assert!(!potion_texts.is_empty());
        assert_eq!(
            coderank_texts.len(),
            potion_texts.len(),
            "a different embedding identity must not carry vectors: {coderank_texts:?}"
        );
    }

    #[tokio::test]
    async fn unreadable_previous_parts_fall_back_to_full_rebuild() {
        let (_temp, index_request) = fixture();
        let texts = Arc::new(std::sync::Mutex::new(Vec::new()));
        let runtime = || SemanticRuntime {
            identity: EmbeddingIdentity::potion(),
            embedder: Arc::new(RecordingEmbedder {
                texts: Arc::clone(&texts),
                dims: POTION_DIMS,
            }),
        };
        {
            let _runtime = set_test_runtime(runtime());
            publish_index_with_profile(&index_request, &semantic_profile(4))
                .await
                .expect("first semantic publish");
        }
        texts.lock().expect("recorded texts").clear();
        let state_dir = external_state_dir(&index_request.repository, &index_request.state_dir)
            .expect("state dir");
        let generations = repository_state_root(&state_dir, &index_request.repository)
            .expect("repository state")
            .join("generations");
        let generation = std::fs::read_dir(&generations)
            .expect("generations")
            .next()
            .expect("one generation")
            .expect("generation entry")
            .path();
        std::fs::remove_dir_all(generation.join("parts")).expect("remove previous parts");
        std::fs::write(
            index_request.repository.join("src/added.rs"),
            "pub fn added() -> u32 {\n    9\n}\n",
        )
        .expect("added source");

        {
            let _runtime = set_test_runtime(runtime());
            publish_index_with_profile(&index_request, &semantic_profile(4))
                .await
                .expect("publish after unreadable previous parts");
        }
        let republished = std::mem::take(&mut *texts.lock().expect("recorded texts"));
        assert!(republished
            .iter()
            .any(|text| text.starts_with("path: src/lib.rs\n")));
    }

    #[tokio::test]
    async fn semantic_only_candidates_are_labelled_similarity_and_bounded_by_quota() {
        let (_temp, index_request) = fixture();
        {
            let _runtime = set_test_runtime(fake_runtime());
            publish_index_with_profile(&index_request, &semantic_profile(1))
                .await
                .expect("semantic publish");
        }
        let request = find_request(&index_request);
        let one = {
            let _runtime = set_test_runtime(fake_runtime());
            find_persisted_with_profile(&request, &index_request.state_dir, &semantic_profile(1))
                .await
                .expect("semantic find, quota 1")
        };
        let labelled: Vec<&str> = one
            .results
            .iter()
            .filter(|result| result.match_reason == "similarity")
            .map(|result| result.name.as_str())
            .collect();
        assert_eq!(
            labelled,
            ["settle_account"],
            "quota 1 admits only the nearest semantic-only symbol; got {:?}",
            one.results
                .iter()
                .map(|result| (result.name.as_str(), result.match_reason))
                .collect::<Vec<_>>()
        );
        let none = {
            let _runtime = set_test_runtime(fake_runtime());
            find_persisted_with_profile(&request, &index_request.state_dir, &semantic_profile(0))
                .await
                .expect("semantic find, quota 0")
        };
        assert!(none
            .results
            .iter()
            .all(|result| result.match_reason != "similarity"));
    }

    #[tokio::test]
    async fn reserve_places_similarity_candidates_inside_a_tight_page() {
        let (_temp, index_request) = fixture();
        std::fs::write(
            index_request.repository.join("src/lib.rs"),
            format!(
                "{SOURCE}\npub fn reconcile_ledger() -> u32 {{ 1 }}\npub fn reconcile_orders() -> u32 {{ 2 }}\npub fn reconcile_totals() -> u32 {{ 3 }}\n"
            ),
        )
        .expect("extended source");
        {
            let _runtime = set_test_runtime(fake_runtime());
            publish_index_with_profile(&index_request, &semantic_profile(1))
                .await
                .expect("semantic publish");
        }
        let run = |limit: usize, reserve: u32| {
            let mut profile = semantic_profile(1);
            profile.semantic.reserve = reserve;
            let mut request = find_request(&index_request);
            request.limit = limit;
            let state = index_request.state_dir.clone();
            async move {
                let _runtime = set_test_runtime(fake_runtime());
                find_persisted_with_profile(&request, &state, &profile)
                    .await
                    .expect("semantic find")
                    .results
                    .into_iter()
                    .map(|result| (result.name, result.match_reason))
                    .collect::<Vec<_>>()
            }
        };
        let wide = run(10, 0).await;
        let symbolic = wide
            .iter()
            .filter(|(_, reason)| *reason != "similarity")
            .count();
        assert!(
            wide.iter().any(|(_, reason)| *reason == "similarity"),
            "{wide:?}"
        );
        assert!(symbolic >= 2, "{wide:?}");
        // A page exactly as large as the symbolic hits drops the similarity candidate...
        let tight = run(symbolic, 0).await;
        assert!(
            tight.iter().all(|(_, reason)| *reason != "similarity"),
            "{tight:?}"
        );
        // ...unless one slot is reserved: it takes the last slot, symbolic order is kept.
        let reserved = run(symbolic, 1).await;
        assert_eq!(reserved.len(), symbolic);
        assert_eq!(
            reserved.last().map(|(_, reason)| *reason),
            Some("similarity")
        );
        let kept: Vec<&String> = reserved
            .iter()
            .filter(|(_, reason)| *reason != "similarity")
            .map(|(name, _)| name)
            .collect();
        let expected: Vec<&String> = tight
            .iter()
            .map(|(name, _)| name)
            .take(symbolic - 1)
            .collect();
        assert_eq!(kept, expected);
    }

    #[tokio::test]
    async fn similarity_candidates_never_appear_in_relationships_tests_or_impact() {
        let (_temp, index_request) = fixture();
        {
            let _runtime = set_test_runtime(fake_runtime());
            publish_index_with_profile(&index_request, &semantic_profile(4))
                .await
                .expect("semantic publish");
        }
        let profile = semantic_profile(4);
        let repository = index_request.repository.clone();
        let state_dir = index_request.state_dir.clone();
        let mut responses = Vec::new();
        for kind in [
            RelationshipQueryKind::Callers,
            RelationshipQueryKind::Callees,
            RelationshipQueryKind::Implementations,
            RelationshipQueryKind::References,
        ] {
            let response = relationships_persisted_with_profile(
                &RelationshipsRequest {
                    repository: repository.clone(),
                    symbol: "charge_customer".to_owned(),
                    symbol_id: None,
                    kind,
                    depth: 1,
                    limit: 10,
                    max_bytes: 8_192,
                },
                &state_dir,
                &profile,
            )
            .await
            .expect("relationships over semantic index");
            responses.push(serde_json::to_string(&response).expect("relationships json"));
        }
        let tests = related_tests_persisted_with_profile(
            &TestsRequest {
                repository: repository.clone(),
                symbol: "charge_customer".to_owned(),
                limit: 10,
                max_bytes: 8_192,
            },
            &state_dir,
            &profile,
        )
        .await
        .expect("related tests over semantic index");
        responses.push(serde_json::to_string(&tests).expect("tests json"));
        let impact = impact_persisted_with_profile(
            &ImpactRequest {
                repository,
                symbol: "charge_customer".to_owned(),
                depth: 2,
                limit: 10,
                max_bytes: 8_192,
            },
            &state_dir,
            &profile,
        )
        .await
        .expect("impact over semantic index");
        responses.push(serde_json::to_string(&impact).expect("impact json"));
        for json in responses {
            assert!(!json.contains("similarity"), "{json}");
            assert!(!json.contains("settle_account"), "{json}");
        }
    }

    #[test]
    fn merge_adjacent_evidence_caps_secondary_clusters_at_4kib() {
        let dir = tempfile::tempdir().expect("tempdir");
        // Build a file whose lines are ~100 bytes each so 55 lines ≈ 5.5 KiB.
        let mut lines = Vec::new();
        for i in 1..=160 {
            lines.push(format!("// line {i:03} {:a<90}", "x"));
        }
        let source = lines.join("\n");
        let file = dir.path().join("Sample.cs");
        fs::write(&file, &source).expect("write source");

        let mk_item = |name: &str, start: u32, end: u32| ContextEvidence {
            symbol: FindResult {
                symbol_id: format!("id-{name}"),
                name: name.to_owned(),
                qualified_name: format!("Demo.{name}"),
                signature: None,
                kind: "method".to_owned(),
                path: "Sample.cs".to_owned(),
                span: SourceSpan {
                    start_line: start,
                    start_column: 1,
                    end_line: end,
                    end_column: 1,
                },
                language: "csharp",
                match_reason: "exact_name",
                score_components: ScoreComponents {
                    exact_name: 1,
                    qualified_name_suffix: 0,
                    text_contains: 100,
                },
            },
            reason: "symbol_match_for_question",
            snippet: SourceSnippet {
                start_line: start,
                end_line: end,
                text: String::new(),
                truncated: false,
            },
            relationship: None,
            provenance: RelationshipProvenance {
                path: "Sample.cs".to_owned(),
                span: SourceSpan {
                    start_line: start,
                    start_column: 1,
                    end_line: end,
                    end_column: 1,
                },
                extractor: CSHARP_EXTRACTOR_VERSION,
            },
        };

        // Top-1 cluster (idx == 0): 1..=25 + 30..=55 spans 55 lines (~5.5 KiB <= 8 KiB) -> merges
        // Secondary cluster (idx == 1): 100..=125 + 130..=155 spans 56 lines (~5.6 KiB > 4 KiB) -> kept separate
        let items = vec![
            mk_item("TopA", 1, 25),
            mk_item("TopB", 30, 55),
            mk_item("SecA", 100, 125),
            mk_item("SecB", 130, 155),
        ];
        let (merged, merged_count) = merge_adjacent_evidence_items(dir.path(), items);
        assert_eq!(merged_count, 1, "only top-1 cluster should merge");
        assert_eq!(merged.len(), 3);
        assert_eq!(merged[0].snippet.start_line, 1);
        assert_eq!(merged[0].snippet.end_line, 55);
        assert_eq!(merged[1].symbol.name, "SecA");
        assert_eq!(merged[2].symbol.name, "SecB");
    }

    #[test]
    fn source_snippet_preserves_constructor_start_line() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut lines = vec![
            "public class DemoService",
            "{",
            "    public DemoService(IDepA a, IDepB b)",
            "    {",
        ];
        lines.extend(std::iter::repeat_n("        // unrelated setup line", 80));
        lines.push("        needleTokenAlpha();");
        lines.push("        needleTokenBeta();");
        lines.push("    }");
        lines.push("}");
        fs::write(dir.path().join("DemoService.cs"), lines.join("\n")).expect("write");

        let find_result = FindResult {
            symbol_id: "ctor-id".to_owned(),
            name: "DemoService".to_owned(),
            qualified_name: "Demo.DemoService.DemoService".to_owned(),
            signature: Some("public DemoService(IDepA a, IDepB b)".to_owned()),
            kind: "constructor".to_owned(),
            path: "DemoService.cs".to_owned(),
            span: SourceSpan {
                start_line: 3,
                start_column: 5,
                end_line: 87,
                end_column: 6,
            },
            language: "csharp",
            match_reason: "exact_name",
            score_components: ScoreComponents {
                exact_name: 1,
                qualified_name_suffix: 0,
                text_contains: 100,
            },
        };
        let terms = vec!["needletokenalpha".to_owned(), "needletokenbeta".to_owned()];
        let snippet = source_snippet_with_terms(dir.path(), &find_result, 4_096, 20, 0, &terms)
            .expect("snippet");
        assert_eq!(snippet.start_line, 3);
        assert!(
            snippet
                .text
                .contains("public DemoService(IDepA a, IDepB b)"),
            "expected constructor signature in snippet:\n{}",
            snippet.text
        );
    }

    #[tokio::test]
    async fn smart_context_v2_constructor_target_normalizes_interface_dependents() {
        let repo_dir = tempfile::tempdir().expect("repo");
        let state_dir = tempfile::tempdir().expect("state");
        fs::create_dir_all(repo_dir.path().join("Services")).expect("mkdir");
        fs::write(
            repo_dir.path().join("Services/CacheService.cs"),
            r#"namespace Demo.Services;

public interface ICacheService
{
    void Clear();
}

public sealed class CacheService : ICacheService
{
    public CacheService() { }
    public void Clear() { }
}
"#,
        )
        .expect("write cache");
        fs::write(
            repo_dir.path().join("Services/ApiService.cs"),
            r#"namespace Demo.Services;

public sealed class ApiService
{
    private readonly ICacheService _cache;
    public ApiService(ICacheService cache) { _cache = cache; }
    public void Reset() { _cache.Clear(); }
}
"#,
        )
        .expect("write api");

        publish_index(&IndexRequest {
            repository: repo_dir.path().to_path_buf(),
            state_dir: state_dir.path().to_path_buf(),
        })
        .await
        .expect("index");

        let response = context_persisted_with_profile(
            &ContextRequest {
                repository: repo_dir.path().to_path_buf(),
                question: "Where is CacheService defined and which services depend on it?"
                    .to_owned(),
                detail: ContextDetail::Compact,
                limit: 10,
                max_bytes: 16_384,
            },
            state_dir.path(),
            &RetrievalProfile::shipped_default(),
        )
        .await
        .expect("context");

        let has_api_dep = response
            .evidence
            .iter()
            .any(|ev| ev.symbol.path.ends_with("ApiService.cs") && ev.relationship.is_some());
        assert!(
            has_api_dep,
            "expected ApiService dependent via ICacheService fallback: {:?}",
            response
                .evidence
                .iter()
                .map(|e| (
                    &e.symbol.qualified_name,
                    e.relationship.as_ref().map(|r| r.relationship_kind)
                ))
                .collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn smart_context_v2_glues_prefix_sibling_wrappers_and_composition_root() {
        let repo_dir = tempfile::tempdir().expect("repo");
        let state_dir = tempfile::tempdir().expect("state");
        fs::write(
            repo_dir.path().join("wrappers.py"),
            r#"def discover_widget(name):
    return name

discover_alpha = lambda name: discover_widget("alpha")
discover_beta = lambda name: discover_widget("beta")
"#,
        )
        .expect("write wrappers");
        fs::write(
            repo_dir.path().join("alpha.py"),
            r#"def build_alpha_panel():
    return "alpha"
"#,
        )
        .expect("write alpha");
        fs::write(
            repo_dir.path().join("beta.py"),
            r#"def build_beta_panel():
    return "beta"
"#,
        )
        .expect("write beta");
        fs::write(
            repo_dir.path().join("startup.py"),
            r#"from alpha import build_alpha_panel
from beta import build_beta_panel

def compose_startup_shell():
    return build_alpha_panel(), build_beta_panel()
"#,
        )
        .expect("write startup");

        publish_index(&IndexRequest {
            repository: repo_dir.path().to_path_buf(),
            state_dir: state_dir.path().to_path_buf(),
        })
        .await
        .expect("index");

        let wrapper_resp = context_persisted_with_profile(
            &ContextRequest {
                repository: repo_dir.path().to_path_buf(),
                question: "Show discover_widget and its sibling wrapper definitions".to_owned(),
                detail: ContextDetail::Compact,
                limit: 10,
                max_bytes: 16_384,
            },
            state_dir.path(),
            &RetrievalProfile::shipped_default(),
        )
        .await
        .expect("wrapper context");
        let wrapper_text = wrapper_resp
            .evidence
            .iter()
            .map(|e| e.snippet.text.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            wrapper_text.contains("discover_alpha") && wrapper_text.contains("discover_beta"),
            "expected sibling wrappers in snippet:\n{wrapper_text}"
        );

        let flow_resp = context_persisted_with_profile(
            &ContextRequest {
                repository: repo_dir.path().to_path_buf(),
                question: "Trace the flow connecting build_alpha_panel and build_beta_panel"
                    .to_owned(),
                detail: ContextDetail::Compact,
                limit: 8,
                max_bytes: 16_384,
            },
            state_dir.path(),
            &RetrievalProfile::shipped_default(),
        )
        .await
        .expect("flow context");
        assert!(
            flow_resp
                .evidence
                .iter()
                .any(|e| e.symbol.name == "compose_startup_shell"),
            "expected composition root promoted: {:?}",
            flow_resp
                .evidence
                .iter()
                .map(|e| &e.symbol.qualified_name)
                .collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn unindexed_sibling_worktree_falls_back_on_allow_stale_and_seeds_publish() {
        let temp = tempfile::tempdir().expect("temp");
        let main_repo = temp.path().join("main");
        let sibling_repo = temp.path().join("sibling");
        let state_dir = temp.path().join("state");
        fs::create_dir_all(&main_repo).expect("mkdir main");
        fs::write(
            main_repo.join("widget.py"),
            "def render_widget(name):\n    return name\n",
        )
        .expect("write widget");
        fs::write(
            main_repo.join("helper.py"),
            "from widget import render_widget\n\ndef show_widget():\n    return render_widget('ok')\n",
        )
        .expect("write helper");

        let run_git = |cwd: &Path, args: &[&str]| {
            let status = std::process::Command::new("git")
                .args(args)
                .current_dir(cwd)
                .env("GIT_AUTHOR_NAME", "Test")
                .env("GIT_AUTHOR_EMAIL", "test@example.com")
                .env("GIT_COMMITTER_NAME", "Test")
                .env("GIT_COMMITTER_EMAIL", "test@example.com")
                .status()
                .expect("git");
            assert!(status.success(), "git {args:?} failed");
        };
        run_git(&main_repo, &["init", "-b", "main"]);
        run_git(
            &main_repo,
            &[
                "remote",
                "add",
                "origin",
                "https://example.com/org/demo.git",
            ],
        );
        run_git(&main_repo, &["add", "."]);
        run_git(&main_repo, &["commit", "-m", "init"]);
        run_git(
            &main_repo,
            &[
                "worktree",
                "add",
                "-b",
                "feature/sibling",
                sibling_repo.to_str().expect("utf8 path"),
            ],
        );

        // Index only main checkout.
        publish_index(&IndexRequest {
            repository: main_repo.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("publish main");

        // Diverge sibling worktree so exact generation differs.
        fs::write(
            sibling_repo.join("extra.py"),
            "def extra_symbol():\n    return 1\n",
        )
        .expect("write extra");

        let profile = RetrievalProfile::shipped_default();
        let find_req = FindRequest {
            repository: sibling_repo.clone(),
            query: "render_widget".to_owned(),
            limit: 5,
            max_bytes: 8_192,
        };
        // Strict mode still fails closed with MissingIndex.
        let strict_err = find_persisted_with_options(
            &find_req,
            &state_dir,
            &profile,
            QueryOptions { allow_stale: false },
        )
        .await
        .expect_err("strict mode must fail with MissingIndex");
        assert!(matches!(strict_err, RetrievalError::MissingIndex));

        // Non-strict mode serves immediately from sibling generation with stale warning.
        let fallback_find = find_persisted_with_options(
            &find_req,
            &state_dir,
            &profile,
            QueryOptions { allow_stale: true },
        )
        .await
        .expect("sibling fallback find");
        assert!(
            fallback_find
                .results
                .iter()
                .any(|r| r.name == "render_widget"),
            "expected render_widget from sibling index"
        );
        assert!(
            fallback_find
                .warnings
                .iter()
                .any(|w| w.starts_with("index_stale_served:")),
            "expected stale warning: {:?}",
            fallback_find.warnings
        );

        let rel_resp = relationships_persisted_with_options(
            &RelationshipsRequest {
                symbol_id: None,
                repository: sibling_repo.clone(),
                symbol: "widget.render_widget".to_owned(),
                kind: RelationshipQueryKind::Callers,
                depth: 1,
                limit: 10,
                max_bytes: 8_192,
            },
            &state_dir,
            &profile,
            QueryOptions { allow_stale: true },
        )
        .await
        .expect("sibling fallback relationships");
        assert!(
            rel_resp
                .warnings
                .iter()
                .any(|w| w.starts_with("index_stale_served:")),
            "expected stale warning on relationships: {:?}",
            rel_resp.warnings
        );

        // Publishing the sibling worktree seeds unchanged files from main.
        let sib_index = publish_index(&IndexRequest {
            repository: sibling_repo.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("publish sibling");
        assert!(sib_index.published);
        assert_eq!(sib_index.indexed_file_count, 3);
    }

    #[test]
    fn validate_parts_match_database_rejects_every_field_drift() {
        let node = crate::tests::test_node("n1", "Foo", "App.Foo");
        let edge = Edge {
            source: "n1".to_owned(),
            target: "n1".to_owned(),
            kind: EdgeKind::Calls,
            line: Some(10),
            resolved_by: Some(tokensave::types::ResolvedBy::ExactMatch),
        };
        let uref = UnresolvedRef {
            from_node_id: "n1".to_owned(),
            reference_name: "Foo".to_owned(),
            reference_kind: EdgeKind::Calls,
            line: 10,
            column: 4,
            file_path: "src/x.cs".to_owned(),
        };
        let part = FilePart {
            path: "src/x.cs".to_owned(),
            content_sha256: None,
            size: None,
            status: "indexed".to_owned(),
            warnings: Vec::new(),
            nodes: vec![node.clone()],
            edges: vec![edge.clone()],
            unresolved_refs: vec![uref.clone()],
        };
        validate_parts_match_database(
            std::slice::from_ref(&part),
            std::slice::from_ref(&node),
            std::slice::from_ref(&edge),
            std::slice::from_ref(&uref),
        )
        .expect("matching baseline");

        // attrs_start_line drift (non-zero vs start_line)
        let mut drifted = node.clone();
        drifted.attrs_start_line = 99;
        assert!(matches!(
            validate_parts_match_database(
                std::slice::from_ref(&part),
                &[drifted],
                std::slice::from_ref(&edge),
                std::slice::from_ref(&uref),
            ),
            Err(RetrievalError::CorruptManifest)
        ));

        // signature drift
        let mut drifted = node.clone();
        drifted.signature = Some("void Foo()".to_owned());
        assert!(matches!(
            validate_parts_match_database(
                std::slice::from_ref(&part),
                &[drifted],
                std::slice::from_ref(&edge),
                std::slice::from_ref(&uref),
            ),
            Err(RetrievalError::CorruptManifest)
        ));

        // docstring drift
        let mut drifted = node.clone();
        drifted.docstring = Some("doc".to_owned());
        assert!(matches!(
            validate_parts_match_database(
                std::slice::from_ref(&part),
                &[drifted],
                std::slice::from_ref(&edge),
                std::slice::from_ref(&uref),
            ),
            Err(RetrievalError::CorruptManifest)
        ));

        // non-Contains edge.line drift
        let mut drifted_edge = edge.clone();
        drifted_edge.line = Some(11);
        assert!(matches!(
            validate_parts_match_database(
                std::slice::from_ref(&part),
                std::slice::from_ref(&node),
                &[drifted_edge],
                std::slice::from_ref(&uref),
            ),
            Err(RetrievalError::CorruptManifest)
        ));

        // edge.resolved_by drift
        let mut drifted_edge = edge.clone();
        drifted_edge.resolved_by = None;
        assert!(matches!(
            validate_parts_match_database(
                std::slice::from_ref(&part),
                std::slice::from_ref(&node),
                &[drifted_edge],
                std::slice::from_ref(&uref),
            ),
            Err(RetrievalError::CorruptManifest)
        ));

        // UnresolvedRef drift
        let mut drifted_uref = uref.clone();
        drifted_uref.column = 5;
        assert!(matches!(
            validate_parts_match_database(
                std::slice::from_ref(&part),
                std::slice::from_ref(&node),
                std::slice::from_ref(&edge),
                &[drifted_uref],
            ),
            Err(RetrievalError::CorruptManifest)
        ));
    }

    #[test]
    fn extract_repository_lpt_is_deterministic_across_sizes_and_warnings() {
        let dir = tempfile::tempdir().expect("temp repo");
        for i in 0..24 {
            let padding = "x".repeat(i * 256);
            if i == 3 || i == 17 {
                fs::write(dir.path().join(format!("mod_{i:02}.py")), b"\xff\xfe")
                    .expect("write invalid utf8");
            } else {
                let content = format!("def ok_{i}():\n    # {padding}\n    return {i}\n");
                fs::write(dir.path().join(format!("mod_{i:02}.py")), content).expect("write");
            }
        }
        let first = extract_repository(dir.path()).expect("first extract");
        let second = extract_repository(dir.path()).expect("second extract");
        assert_eq!(first.generation, second.generation);
        assert_eq!(first.warnings, second.warnings);
        assert_eq!(first.nodes.len(), second.nodes.len());
        assert_eq!(first.edges.len(), second.edges.len());
        assert_eq!(first.unresolved_refs.len(), second.unresolved_refs.len());
        assert_eq!(
            first.warnings,
            vec![
                "source_read_error:mod_03.py".to_owned(),
                "source_read_error:mod_17.py".to_owned(),
            ],
            "warnings must preserve exact sorted filename order"
        );
    }

    #[test]
    fn write_and_describe_file_parts_handles_concurrent_shards_and_hardlinks() {
        let dir = tempfile::tempdir().expect("temp state");
        let generation_root = dir.path().join("gen");
        let store_root = dir.path().join("store");
        fs::create_dir(&generation_root).expect("create gen");
        let parts: Vec<FilePart> = (0..32)
            .rev()
            .map(|i| FilePart {
                path: format!("src/file_{i:02}.py"),
                content_sha256: Some(digest_text(&format!("content-{i}"))),
                size: Some(i as u64 + 1),
                status: "indexed".to_owned(),
                warnings: Vec::new(),
                nodes: Vec::new(),
                edges: Vec::new(),
                unresolved_refs: Vec::new(),
            })
            .collect();
        let descriptors =
            write_and_describe_file_parts(&generation_root, &store_root, &parts).expect("write");
        assert_eq!(descriptors.len(), 32);
        let paths: Vec<&str> = descriptors.iter().map(|d| d.path.as_str()).collect();
        let mut sorted = paths.clone();
        sorted.sort_unstable();
        assert_eq!(paths, sorted, "descriptors must be sorted by path");
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            for desc in &descriptors {
                let gen_path = file_part_path(&generation_root.join("parts"), &desc.path);
                let store_path = part_store_path(&store_root, &desc.part_sha256);
                let gen_meta = fs::metadata(&gen_path).expect("gen part meta");
                let store_meta = fs::metadata(&store_path).expect("store part meta");
                assert_eq!(gen_meta.ino(), store_meta.ino());
                assert_eq!(gen_meta.nlink(), 2);
            }
        }
    }

    #[test]
    fn file_hash_stat_cache_hits_and_misses_on_size_or_mtime_change() {
        let dir = tempfile::tempdir().expect("temp dir");
        let file = dir.path().join("Widget.cs");
        let initial_bytes = b"public class Widget {}";
        fs::write(&file, initial_bytes).expect("write file");
        let canonical = file.canonicalize().expect("canonical");
        let meta = fs::metadata(&canonical).expect("meta");
        let mtime = meta.modified().expect("mtime");

        // Fresh (racy-dirty) file must not produce a cache key.
        assert!(file_hash_cache_key(canonical.clone(), &meta, mtime).is_none());

        // Make the file racy-clean so fingerprint_repository_uncached populates the cache.
        let old_time = SystemTime::now() - Duration::from_secs(10);
        File::options()
            .write(true)
            .open(&canonical)
            .expect("open")
            .set_modified(old_time)
            .expect("set_modified");
        let clean_meta = fs::metadata(&canonical).expect("clean meta");
        let key = file_hash_cache_key(canonical.clone(), &clean_meta, SystemTime::now())
            .expect("clean key");
        let _ = fingerprint_repository_uncached(dir.path(), None, None).expect("populate cache");
        assert_eq!(
            lookup_file_hash_entry(&key),
            Some(<[u8; 32]>::from(Sha256::digest(initial_bytes)))
        );

        let sentinel = [0xAA_u8; 32];
        store_file_hash_entries(vec![(key.clone(), sentinel)]);
        assert_eq!(lookup_file_hash_entry(&key), Some(sentinel));

        // Changing file size misses the cache and recomputes the real digest.
        let updated = b"public class Widget { int x; }";
        fs::write(&canonical, updated).expect("rewrite file");
        File::options()
            .write(true)
            .open(&canonical)
            .expect("open updated")
            .set_modified(old_time)
            .expect("set_modified updated");
        let new_meta = fs::metadata(&canonical).expect("new meta");
        let new_key = file_hash_cache_key(canonical.clone(), &new_meta, SystemTime::now())
            .expect("size miss key");
        assert_ne!(new_key, key);
        assert_eq!(lookup_file_hash_entry(&new_key), None);
        let _ = fingerprint_repository_uncached(dir.path(), None, None).expect("recompute cache");
        assert_eq!(
            lookup_file_hash_entry(&new_key),
            Some(<[u8; 32]>::from(Sha256::digest(updated)))
        );

        // Changing mtime with identical size misses the cache.
        let same_len_mtime = old_time + Duration::from_secs(3);
        File::options()
            .write(true)
            .open(&canonical)
            .expect("open")
            .set_modified(same_len_mtime)
            .expect("set_modified");
        let mtime_meta = fs::metadata(&canonical).expect("mtime meta");
        let mtime_key = file_hash_cache_key(canonical.clone(), &mtime_meta, SystemTime::now())
            .expect("mtime key");
        assert_ne!(mtime_key, new_key);
        assert_eq!(lookup_file_hash_entry(&mtime_key), None);
    }

    #[test]
    fn extract_repository_with_reuse_populates_file_hash_stat_cache_for_racy_clean_files() {
        let dir = tempfile::tempdir().expect("temp dir");
        let file = dir.path().join("Sample.cs");
        let content = "public sealed class Sample {}";
        fs::write(&file, content).expect("write file");
        let old_time = SystemTime::now() - Duration::from_secs(10);
        File::options()
            .write(true)
            .open(&file)
            .expect("open")
            .set_modified(old_time)
            .expect("set_modified");
        let canonical = file.canonicalize().expect("canonical");
        let meta = fs::metadata(&canonical).expect("meta");
        let key =
            file_hash_cache_key(canonical.clone(), &meta, SystemTime::now()).expect("clean key");

        let _ = extract_repository(dir.path()).expect("extract");
        let guard = FILE_HASH_STAT_CACHE
            .get()
            .expect("cache initialized")
            .lock()
            .expect("cache lock");
        assert_eq!(
            guard.get(&key).copied(),
            Some(<[u8; 32]>::from(Sha256::digest(content.as_bytes())))
        );
    }

    #[test]
    fn file_part_bincode_zlib_roundtrip_matches_write_view() {
        let node = crate::tests::test_node("n1", "Widget", "App.Widget");
        let edge = Edge {
            source: "n1".to_owned(),
            target: "n2".to_owned(),
            kind: EdgeKind::Calls,
            line: Some(12),
            resolved_by: Some(tokensave::types::ResolvedBy::ExactMatch),
        };
        let uref = UnresolvedRef {
            from_node_id: "n1".to_owned(),
            reference_name: "Widget".to_owned(),
            reference_kind: EdgeKind::Calls,
            line: 12,
            column: 4,
            file_path: "src/Widget.cs".to_owned(),
        };
        let warnings = vec!["partial_extraction:src/Widget.cs".to_owned()];
        let content_sha256 = Some("0123456789abcdef".to_owned());
        let size = Some(42_u64);
        let expected = FilePart {
            path: "src/Widget.cs".to_owned(),
            content_sha256: content_sha256.clone(),
            size,
            status: "indexed".to_owned(),
            warnings: warnings.clone(),
            nodes: vec![node.clone()],
            edges: vec![edge.clone()],
            unresolved_refs: vec![uref.clone()],
        };
        let view_bytes = encode_file_part(&FilePartWriteView {
            path: &expected.path,
            content_sha256: &expected.content_sha256,
            size: expected.size,
            status: &expected.status,
            warnings: &expected.warnings,
            nodes: &expected.nodes,
            edges: &expected.edges,
            unresolved_refs: &expected.unresolved_refs,
        })
        .expect("encode FilePartWriteView");
        let part_bytes = encode_file_part(&expected).expect("encode FilePart");
        assert_eq!(
            view_bytes, part_bytes,
            "write view must match FilePart encoding byte-for-byte"
        );

        let decoded = decode_file_part(&view_bytes).expect("decode FilePart");
        assert_eq!(decoded.path, expected.path);
        assert_eq!(decoded.content_sha256, expected.content_sha256);
        assert_eq!(decoded.size, expected.size);
        assert_eq!(decoded.status, expected.status);
        assert_eq!(decoded.warnings, expected.warnings);
        assert_eq!(decoded.nodes, expected.nodes);
        assert_eq!(decoded.edges, expected.edges);
        assert_eq!(decoded.unresolved_refs, expected.unresolved_refs);

        assert!(matches!(
            decode_file_part(&view_bytes[..view_bytes.len() - 1]),
            Err(RetrievalError::CorruptManifest)
        ));
        let mut with_trailing = view_bytes.clone();
        with_trailing.push(0);
        assert!(matches!(
            decode_file_part(&with_trailing),
            Err(RetrievalError::CorruptManifest)
        ));
        let compressible = FilePart {
            path: "src/Big.cs".to_owned(),
            content_sha256: None,
            size: Some(4096),
            status: "indexed".to_owned(),
            warnings: vec!["A".repeat(4096)],
            nodes: Vec::new(),
            edges: Vec::new(),
            unresolved_refs: Vec::new(),
        };
        let compressible_bytes = encode_file_part(&compressible).expect("encode compressible");
        assert!(compressible_bytes.len() < 1024);
        assert!(matches!(
            decode_file_part_with_limit(&compressible_bytes, 1024),
            Err(RetrievalError::CorruptManifest)
        ));
        assert!(matches!(
            encode_file_part_with_limit(&compressible, 1024),
            Err(RetrievalError::IndexLimitExceeded {
                limit: "file_part_uncompressed_bytes",
                ..
            })
        ));
    }

    #[test]
    fn fingerprint_reuses_file_hash_stat_cache_when_other_file_touched_or_added() {
        let dir = tempfile::tempdir().expect("temp dir");
        let repo = dir.path();
        let file_a = repo.join("A.cs");
        let file_b = repo.join("B.cs");
        fs::write(&file_a, "public sealed class A {}").expect("write A");
        fs::write(&file_b, "public sealed class B {}").expect("write B");
        let old_time = SystemTime::now() - Duration::from_secs(10);
        for f in [&file_a, &file_b] {
            File::options()
                .write(true)
                .open(f)
                .expect("open")
                .set_modified(old_time)
                .expect("set_modified");
        }

        // First fingerprint populates FILE_HASH_STAT_CACHE for A.cs and B.cs.
        let initial = fingerprint_repository_uncached(repo, None, None).expect("initial fp");
        let canon_a = file_a.canonicalize().expect("canon A");
        let meta_a = fs::metadata(&canon_a).expect("meta A");
        let key_a = file_hash_cache_key(canon_a.clone(), &meta_a, SystemTime::now())
            .expect("A must be racy-clean");

        // Replace A's cached digest with a sentinel so we can prove A is not re-read from disk.
        let sentinel = [0x5A_u8; 32];
        store_file_hash_entries(vec![(key_a, sentinel)]);

        // Touch B.cs (racy-dirty) and add C.cs (racy-dirty). This busts FINGERPRINT_STAT_CACHE,
        // forcing fingerprint_repository_uncached through the per-file loop.
        fs::write(
            &file_b,
            "public sealed class B { public int X { get; set; } }",
        )
        .expect("touch B");
        let file_c = repo.join("C.cs");
        fs::write(&file_c, "public sealed class C {}").expect("add C");

        let updated = fingerprint_repository_uncached(repo, None, None).expect("updated fp");
        assert_ne!(updated.generation, initial.generation);

        let canon_root = repo.canonicalize().expect("canon root");
        let git_marker = git_state_marker(&canon_root);
        let embedding_fragment = generation_fragment(None);
        let mut expected_hasher = Sha256::new();
        expected_hasher.update(format!(
            "schema={SCHEMA_VERSION}\ngeneration_schema={GENERATION_SCHEMA_VERSION}\nrepository={}\nextractor={CSHARP_EXTRACTOR_VERSION};{PYTHON_EXTRACTOR_VERSION};{RUST_EXTRACTOR_VERSION}\ngit={git_marker}\n",
            updated.repository_identity
        ));
        expected_hasher.update(embedding_fragment.as_bytes());
        for (rel, digest) in [
            ("A.cs", sentinel),
            (
                "B.cs",
                <[u8; 32]>::from(Sha256::digest(
                    b"public sealed class B { public int X { get; set; } }",
                )),
            ),
            (
                "C.cs",
                <[u8; 32]>::from(Sha256::digest(b"public sealed class C {}")),
            ),
        ] {
            expected_hasher.update(rel.as_bytes());
            expected_hasher.update([0]);
            expected_hasher.update(digest);
            expected_hasher.update([0xff]);
        }
        assert_eq!(updated.generation, hex::encode(expected_hasher.finalize()));
    }

    #[tokio::test]
    async fn hopeless_unresolved_refs_omitted_from_db_and_code_relationships_matches_in_memory() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repository");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repository directory");
        fs::write(
            repository.join("App.cs"),
            r#"
namespace Demo;
public sealed class Target {
    public void Ping() {}
}
public sealed class Caller {
    private readonly Target _target = new Target();
    public void Run() {
        _target.Ping();
        MissingExternalNamespace.CompletelyUnknownSymbolXYZ();
    }
}
"#,
        )
        .expect("write App.cs");

        let index = publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("publish index");

        let generation_dir = repository_state_root(&state_dir, &repository)
            .expect("repository state root")
            .join("generations")
            .join(&index.index.generation);
        let manifest = read_generation_manifest(&generation_dir).expect("manifest");
        assert!(
            manifest.omitted_hopeless_unresolved_count > 0,
            "expected at least one hopeless unresolved ref to be omitted, got manifest={manifest:?}"
        );
        assert!(
            manifest.persisted_unresolved_reference_count < manifest.unresolved_reference_count,
            "expected persisted unresolved refs ({}) < raw unresolved refs ({})",
            manifest.persisted_unresolved_reference_count,
            manifest.unresolved_reference_count
        );

        let database = Database::open_read_only(&generation_dir.join("index.db"))
            .await
            .expect("open index.db");
        let (_, _, _, db_unresolved_count) = query_staging_counts(database.conn())
            .await
            .expect("count rows");
        assert_eq!(
            db_unresolved_count,
            manifest.persisted_unresolved_reference_count
        );
        drop(database);

        let in_memory = extract_repository(&repository).expect("fresh in-memory extract");
        let persisted = load_published_repository(&repository, &state_dir)
            .await
            .expect("load published repository");
        assert_eq!(
            persisted.omitted_hopeless_unresolved_count,
            manifest.omitted_hopeless_unresolved_count
        );
        let canonical_names = CanonicalNameIndex::new(&in_memory.nodes, &in_memory.edges);
        let ping_qn = in_memory
            .nodes
            .iter()
            .find(|n| n.name == "Ping")
            .map(|n| canonical_names.name(n))
            .expect("Ping node");
        let run_qn = in_memory
            .nodes
            .iter()
            .find(|n| n.name == "Run")
            .map(|n| canonical_names.name(n))
            .expect("Run node");

        let request = RelationshipsRequest {
            repository: repository.clone(),
            symbol: ping_qn,
            symbol_id: None,
            kind: RelationshipQueryKind::Callers,
            depth: 1,
            limit: 20,
            max_bytes: 65_536,
        };

        let started = Instant::now();
        // Branch 1: `field_receiver_calls` is non-empty (C# callers of `_target.Ping()`).
        let mem_callers =
            relationships_extracted_pinned(&request, &in_memory, started, None, false, None)
                .await
                .expect("in-memory callers");
        let db_callers =
            relationships_extracted_pinned(&request, &persisted, started, None, false, None)
                .await
                .expect("persisted callers");
        assert!(
            !db_callers.warnings.iter().any(|w| w == "symbol_not_found"),
            "Ping target must be found, warnings={:?}",
            db_callers.warnings
        );
        assert_eq!(db_callers.result_count, mem_callers.result_count);
        assert!(
            db_callers.result_count >= 1,
            "expected at least one caller for _target.Ping(), got 0"
        );
        assert_eq!(
            db_callers
                .results
                .iter()
                .map(|r| (
                    &r.source.symbol_id,
                    &r.target.symbol_id,
                    r.relationship_kind
                ))
                .collect::<Vec<_>>(),
            mem_callers
                .results
                .iter()
                .map(|r| (
                    &r.source.symbol_id,
                    &r.target.symbol_id,
                    r.relationship_kind
                ))
                .collect::<Vec<_>>(),
        );
        assert_eq!(db_callers.warnings, mem_callers.warnings);
        assert!(
            db_callers.warnings.iter().any(|w| {
                w.strip_prefix("unresolved_references:")
                    .and_then(|n| n.parse::<usize>().ok())
                    .is_some_and(|n| n > 0)
            }),
            "expected unresolved_references:N (N > 0) in db_callers.warnings={:?}",
            db_callers.warnings
        );
        assert_eq!(
            db_callers.unsupported_semantics,
            mem_callers.unsupported_semantics
        );

        // Branch 2: `field_receiver_calls` is empty (callees of `Run`).
        let callees_request = RelationshipsRequest {
            symbol: run_qn,
            kind: RelationshipQueryKind::Callees,
            ..request
        };
        let mem_callees = relationships_extracted_pinned(
            &callees_request,
            &in_memory,
            started,
            None,
            false,
            None,
        )
        .await
        .expect("in-memory callees");
        let db_callees = relationships_extracted_pinned(
            &callees_request,
            &persisted,
            started,
            None,
            false,
            None,
        )
        .await
        .expect("persisted callees");
        assert!(
            !db_callees.warnings.iter().any(|w| w == "symbol_not_found"),
            "Run target must be found, warnings={:?}",
            db_callees.warnings
        );
        assert_eq!(db_callees.result_count, mem_callees.result_count);
        assert_eq!(db_callees.warnings, mem_callees.warnings);
        assert_eq!(
            db_callees.unsupported_semantics,
            mem_callees.unsupported_semantics
        );
        let mem_unresolved = in_memory
            .resolved_refs
            .get()
            .expect("in-memory resolved refs cached")
            .unresolved_count;
        let db_unresolved = persisted
            .resolved_refs
            .get()
            .expect("persisted resolved refs cached")
            .unresolved_count;
        assert_eq!(db_unresolved, mem_unresolved);
        assert!(
            db_callees
                .warnings
                .iter()
                .any(|w| w == &format!("unresolved_references:{mem_unresolved}")),
            "expected unresolved_references:{mem_unresolved} in {:?}",
            db_callees.warnings
        );
    }

    pub(crate) fn parts_with_detached_unresolved_refs(
        extracted: &ExtractedRepository,
    ) -> Vec<FilePart> {
        let Some(ranges) = extracted.unresolved_ref_ranges.as_deref() else {
            return extracted.file_parts.clone();
        };
        assert_eq!(ranges.len(), extracted.file_parts.len());
        extracted
            .file_parts
            .iter()
            .zip(ranges)
            .map(|(part, range)| {
                let mut cloned = part.clone();
                cloned.unresolved_refs = extracted.unresolved_refs[range.clone()].to_vec();
                cloned
            })
            .collect()
    }

    #[test]
    fn compute_trait_dispatch_callers_matches_sql_semantics() {
        use crate::tests::test_node;
        let mut trait_node = test_node("trait", "IRunner", "App.IRunner");
        trait_node.kind = NodeKind::Interface;
        let mut impl_a = test_node("impl_a", "RunnerA", "App.RunnerA");
        impl_a.kind = NodeKind::Class;
        let mut impl_b = test_node("impl_b", "RunnerB", "App.RunnerB");
        impl_b.kind = NodeKind::Class;

        let mut trait_method = test_node("trait_m", "Run", "App.IRunner.Run");
        trait_method.kind = NodeKind::Method;
        trait_method.parent_id = Some("trait".to_owned());

        let mut trait_fn = test_node("trait_f", "Helper", "App.IRunner.Helper");
        trait_fn.kind = NodeKind::Function;
        trait_fn.parent_id = Some("trait".to_owned());

        let mut concrete_a_method = test_node("conc_a_m", "Run", "App.RunnerA.Run");
        concrete_a_method.kind = NodeKind::Method;
        concrete_a_method.parent_id = Some("impl_a".to_owned());

        let mut concrete_a_fn = test_node("conc_a_f", "Helper", "App.RunnerA.Helper");
        concrete_a_fn.kind = NodeKind::Function;
        concrete_a_fn.parent_id = Some("impl_a".to_owned());

        let mut concrete_b_method = test_node("conc_b_m", "Run", "App.RunnerB.Run");
        concrete_b_method.kind = NodeKind::Method;
        concrete_b_method.parent_id = Some("impl_b".to_owned());

        // Non-matching kind (Field with same name) and non-matching name must be ignored.
        let mut concrete_a_field = test_node("conc_a_field", "Run", "App.RunnerA.RunField");
        concrete_a_field.kind = NodeKind::Field;
        concrete_a_field.parent_id = Some("impl_a".to_owned());

        let mut concrete_b_other = test_node("conc_b_other", "Other", "App.RunnerB.Other");
        concrete_b_other.kind = NodeKind::Method;
        concrete_b_other.parent_id = Some("impl_b".to_owned());

        let mut caller = test_node("caller", "Main", "App.Main");
        caller.kind = NodeKind::Method;

        let nodes = vec![
            trait_node,
            impl_a,
            impl_b,
            trait_method,
            trait_fn,
            concrete_a_method,
            concrete_a_fn,
            concrete_b_method,
            concrete_a_field,
            concrete_b_other,
            caller,
        ];
        let edges = vec![
            Edge {
                source: "impl_b".to_owned(),
                target: "trait".to_owned(),
                kind: EdgeKind::Implements,
                line: Some(1),
                resolved_by: None,
            },
            Edge {
                source: "impl_a".to_owned(),
                target: "trait".to_owned(),
                kind: EdgeKind::Implements,
                line: Some(1),
                resolved_by: None,
            },
            // Duplicate implements edge to test INSERT OR IGNORE dedup semantics.
            Edge {
                source: "impl_a".to_owned(),
                target: "trait".to_owned(),
                kind: EdgeKind::Implements,
                line: Some(2),
                resolved_by: None,
            },
            Edge {
                source: "caller".to_owned(),
                target: "trait_m".to_owned(),
                kind: EdgeKind::Calls,
                line: Some(42),
                resolved_by: None,
            },
            Edge {
                source: "caller".to_owned(),
                target: "trait_m".to_owned(),
                kind: EdgeKind::Calls,
                line: None,
                resolved_by: None,
            },
            Edge {
                source: "caller".to_owned(),
                target: "trait_f".to_owned(),
                kind: EdgeKind::Calls,
                line: Some(10),
                resolved_by: None,
            },
            // Non-calls edge must be ignored.
            Edge {
                source: "caller".to_owned(),
                target: "trait_m".to_owned(),
                kind: EdgeKind::Uses,
                line: Some(99),
                resolved_by: None,
            },
        ];

        let actual = compute_trait_dispatch_callers(&nodes, &edges);
        let expected = vec![
            ("conc_a_f", "trait_f", "caller", 10),
            ("conc_a_m", "trait_m", "caller", -1),
            ("conc_a_m", "trait_m", "caller", 42),
            ("conc_b_m", "trait_m", "caller", -1),
            ("conc_b_m", "trait_m", "caller", 42),
        ];
        assert_eq!(actual, expected);
    }

    async fn collect_rows_sorted(
        db: &Database,
        sql: &str,
        params: Vec<libsql::Value>,
    ) -> Vec<Vec<String>> {
        let mut rows = db.conn().query(sql, params).await.expect("query rows");
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.expect("next row") {
            let mut cols = Vec::new();
            let mut idx = 0;
            while idx < row.column_count() {
                let value = row.get_value(idx).expect("column value");
                cols.push(match value {
                    libsql::Value::Null => "<NULL>".to_owned(),
                    libsql::Value::Integer(v) => format!("I:{v}"),
                    libsql::Value::Real(v) => format!("R:{v}"),
                    libsql::Value::Text(v) => format!("T:{v}"),
                    libsql::Value::Blob(v) => format!("B:{}", hex::encode(v)),
                });
                idx += 1;
            }
            out.push(cols);
        }
        out.sort();
        out
    }

    fn strip_timing(value: &mut serde_json::Value) {
        if let Some(obj) = value.as_object_mut() {
            obj.remove("timing");
            for v in obj.values_mut() {
                strip_timing(v);
            }
        } else if let Some(arr) = value.as_array_mut() {
            for v in arr {
                strip_timing(v);
            }
        }
    }

    async fn assert_generations_equivalent(
        label: &str,
        repository: &Path,
        delta_state: &Path,
        fresh_state: &Path,
        generation: &str,
    ) {
        let delta_gen_dir = repository_state_root(delta_state, repository)
            .expect("delta state root")
            .join("generations")
            .join(generation);
        let fresh_gen_dir = repository_state_root(fresh_state, repository)
            .expect("fresh state root")
            .join("generations")
            .join(generation);

        let delta_manifest = read_generation_manifest(&delta_gen_dir).expect("delta manifest");
        let fresh_manifest = read_generation_manifest(&fresh_gen_dir).expect("fresh manifest");
        assert_eq!(
            delta_manifest.node_count, fresh_manifest.node_count,
            "{label}: node_count"
        );
        assert_eq!(
            delta_manifest.edge_count, fresh_manifest.edge_count,
            "{label}: edge_count"
        );
        assert_eq!(
            delta_manifest.unresolved_reference_count, fresh_manifest.unresolved_reference_count,
            "{label}: unresolved_reference_count"
        );
        assert_eq!(
            delta_manifest.persisted_unresolved_reference_count,
            fresh_manifest.persisted_unresolved_reference_count,
            "{label}: persisted_unresolved_reference_count"
        );
        assert_eq!(
            delta_manifest.omitted_hopeless_unresolved_count,
            fresh_manifest.omitted_hopeless_unresolved_count,
            "{label}: omitted_hopeless_unresolved_count"
        );

        let delta_db = Database::open_read_only(&delta_gen_dir.join("index.db"))
            .await
            .expect("open delta db");
        let fresh_db = Database::open_read_only(&fresh_gen_dir.join("index.db"))
            .await
            .expect("open fresh db");
        assert!(
            delta_db.quick_check().await.expect("delta quick_check"),
            "{label}: delta quick_check"
        );

        // Compare nodes (excluding updated_at timestamp).
        let nodes_sql = "SELECT id, kind, name, qualified_name, file_path, start_line, end_line, \
                         start_column, end_column, docstring, signature, visibility, is_async, \
                         branches, loops, returns, max_nesting, unsafe_blocks, unchecked_calls, \
                         assertions, attrs_start_line, parent_id, cognitive_complexity, \
                         distinct_operators, distinct_operands, total_operators, total_operands, \
                         search_terms FROM nodes";
        assert_eq!(
            collect_rows_sorted(&delta_db, nodes_sql, vec![]).await,
            collect_rows_sorted(&fresh_db, nodes_sql, vec![]).await,
            "{label}: nodes parity"
        );

        let files_sql = "SELECT path, content_hash, size, node_count, kind FROM files";
        assert_eq!(
            collect_rows_sorted(&delta_db, files_sql, vec![]).await,
            collect_rows_sorted(&fresh_db, files_sql, vec![]).await,
            "{label}: files parity"
        );

        let edges_sql = "SELECT source, target, kind, line, resolved_by FROM edges";
        assert_eq!(
            collect_rows_sorted(&delta_db, edges_sql, vec![]).await,
            collect_rows_sorted(&fresh_db, edges_sql, vec![]).await,
            "{label}: edges parity"
        );

        let uref_sql = "SELECT from_node_id, reference_name, reference_leaf, reference_kind, \
                        line, col, file_path FROM unresolved_refs";
        assert_eq!(
            collect_rows_sorted(&delta_db, uref_sql, vec![]).await,
            collect_rows_sorted(&fresh_db, uref_sql, vec![]).await,
            "{label}: unresolved_refs parity"
        );

        let dispatch_sql =
            "SELECT concrete_method_id, trait_method_id, caller_id, line FROM trait_dispatch_callers";
        assert_eq!(
            collect_rows_sorted(&delta_db, dispatch_sql, vec![]).await,
            collect_rows_sorted(&fresh_db, dispatch_sql, vec![]).await,
            "{label}: trait_dispatch_callers parity"
        );

        for term in [
            "Greet",
            "Compute",
            "RenamedWork",
            "ExtraAddedMethod",
            "LegacyHelper",
            "AlphaGreeter",
            "BetaGreeter",
        ] {
            let fts_sql = "SELECT n.id, n.name, n.file_path FROM nodes_fts \
                           JOIN nodes n ON n.rowid = nodes_fts.rowid \
                           WHERE nodes_fts MATCH ?1";
            assert_eq!(
                collect_rows_sorted(
                    &delta_db,
                    fts_sql,
                    vec![libsql::Value::Text(term.to_owned())]
                )
                .await,
                collect_rows_sorted(
                    &fresh_db,
                    fts_sql,
                    vec![libsql::Value::Text(term.to_owned())]
                )
                .await,
                "{label}: nodes_fts parity for {term}"
            );
        }

        for body_term in [
            "body_marker_v1",
            "body_marker_v2",
            "greeting_token",
            "legacy_token",
        ] {
            let body_sql = "SELECT node_id, file_path, body FROM executable_body_fts \
                            WHERE executable_body_fts MATCH ?1";
            assert_eq!(
                collect_rows_sorted(
                    &delta_db,
                    body_sql,
                    vec![libsql::Value::Text(body_term.to_owned())]
                )
                .await,
                collect_rows_sorted(
                    &fresh_db,
                    body_sql,
                    vec![libsql::Value::Text(body_term.to_owned())]
                )
                .await,
                "{label}: executable_body_fts parity for {body_term}"
            );
        }

        drop(delta_db);
        drop(fresh_db);

        // Compare high-level retrieval responses (ignoring timing).
        let find_req = FindRequest {
            repository: repository.to_path_buf(),
            query: "Greet".to_owned(),
            limit: 16,
            max_bytes: 65_536,
        };
        let mut delta_find = serde_json::to_value(
            find_persisted(&find_req, delta_state)
                .await
                .expect("delta find"),
        )
        .expect("serialize delta find");
        let mut fresh_find = serde_json::to_value(
            find_persisted(&find_req, fresh_state)
                .await
                .expect("fresh find"),
        )
        .expect("serialize fresh find");
        strip_timing(&mut delta_find);
        strip_timing(&mut fresh_find);
        assert_eq!(delta_find, fresh_find, "{label}: find_persisted parity");

        let rel_req = RelationshipsRequest {
            repository: repository.to_path_buf(),
            symbol: "IGreeter.Greet".to_owned(),
            symbol_id: None,
            kind: RelationshipQueryKind::Callers,
            depth: 2,
            limit: 16,
            max_bytes: 65_536,
        };
        let delta_rel = relationships_persisted(&rel_req, delta_state).await;
        let fresh_rel = relationships_persisted(&rel_req, fresh_state).await;
        assert_eq!(
            delta_rel.is_ok(),
            fresh_rel.is_ok(),
            "{label}: relationships_persisted status parity"
        );
        if let (Ok(d), Ok(f)) = (delta_rel, fresh_rel) {
            let mut dv = serde_json::to_value(d).expect("serialize delta rel");
            let mut fv = serde_json::to_value(f).expect("serialize fresh rel");
            strip_timing(&mut dv);
            strip_timing(&mut fv);
            assert_eq!(dv, fv, "{label}: relationships_persisted parity");
        }

        let ctx_req = ContextRequest {
            repository: repository.to_path_buf(),
            question: "how does Caller invoke Greet".to_owned(),
            limit: 12,
            max_bytes: 65_536,
            detail: ContextDetail::Compact,
        };
        let mut delta_ctx = serde_json::to_value(
            context_persisted(&ctx_req, delta_state)
                .await
                .expect("delta context"),
        )
        .expect("serialize delta context");
        let mut fresh_ctx = serde_json::to_value(
            context_persisted(&ctx_req, fresh_state)
                .await
                .expect("fresh context"),
        )
        .expect("serialize fresh context");
        strip_timing(&mut delta_ctx);
        strip_timing(&mut fresh_ctx);
        assert_eq!(delta_ctx, fresh_ctx, "{label}: context_persisted parity");
    }

    #[tokio::test]
    async fn incremental_delta_update_matches_fresh_publish_across_all_scenarios() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repo");
        let delta_state = temp.path().join("delta-state");
        fs::create_dir(&repository).expect("repo dir");
        fs::create_dir(repository.join(".git")).expect("git dir");
        fs::write(repository.join(".git/HEAD"), "ref: refs/heads/main\n").expect("git HEAD");
        fs::write(
            repository.join(".git/config"),
            "[remote \"origin\"]\n\turl = https://example.com/demo/repo.git\n",
        )
        .expect("git config");

        // 22 files total so both 1-file (10 <= 22) and 2-file (20 <= 22) edits
        // qualify for the incremental delta path.
        fs::write(
            repository.join("IGreeter.cs"),
            "namespace Demo;\npublic interface IGreeter { string Greet(string name); }\n",
        )
        .expect("write IGreeter");
        fs::write(
            repository.join("AlphaGreeter.cs"),
            "namespace Demo;\npublic sealed class AlphaGreeter : IGreeter {\n    public string Greet(string name) { var greeting_token = \"hi\"; return greeting_token + name; }\n}\n",
        )
        .expect("write AlphaGreeter");
        fs::write(
            repository.join("BetaGreeter.cs"),
            "namespace Demo;\npublic sealed class BetaGreeter {\n    public string Greet(string name) { var greeting_token = \"yo\"; return greeting_token + name; }\n}\n",
        )
        .expect("write BetaGreeter");
        fs::write(
            repository.join("Caller.cs"),
            "namespace Demo;\npublic sealed class Caller {\n    private readonly IGreeter _greeter;\n    public Caller(IGreeter greeter) { _greeter = greeter; }\n    public string Run(string who) { var body_marker_v1 = 1; return _greeter.Greet(who) + body_marker_v1; }\n}\n",
        )
        .expect("write Caller");
        fs::write(
            repository.join("Worker.cs"),
            "namespace Demo;\npublic sealed class Worker {\n    public int Compute(int x) { return x + 1; }\n}\n",
        )
        .expect("write Worker");
        fs::write(
            repository.join("Legacy.cs"),
            "namespace Demo;\npublic sealed class LegacyHelper {\n    public string LegacyToken() { return \"legacy_token\"; }\n}\n",
        )
        .expect("write Legacy");
        for i in 0..16 {
            fs::write(
                repository.join(format!("Filler{i:02}.cs")),
                format!(
                    "namespace Demo;\npublic sealed class Filler{i:02} {{ public int Value{i:02}() => {i}; }}\n"
                ),
            )
            .expect("write filler");
        }

        let initial_publish = publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: delta_state.clone(),
        })
        .await
        .expect("initial publish");

        // No-op update fast path.
        let noop = update_index(&UpdateRequest {
            repository: repository.clone(),
            state_dir: delta_state.clone(),
        })
        .await
        .expect("noop update");
        assert!(!noop.published);
        assert_eq!(noop.reused_file_count, 22);

        // Scenario 1: Body-only edit (pure body delta + hardlinked unchanged parts).
        fs::write(
            repository.join("Caller.cs"),
            "namespace Demo;\npublic sealed class Caller {\n    private readonly IGreeter _greeter;\n    public Caller(IGreeter greeter) { _greeter = greeter; }\n    public string Run(string who) { var body_marker_v2 = 2; return _greeter.Greet(who) + body_marker_v2; }\n}\n",
        )
        .expect("body edit");
        LAST_UPDATE_DELTA_MODE.with(|m| m.set(TestDeltaMode::None));
        LAST_HARDLINKED_PARTS_COUNT.with(|c| c.set(0));
        let delta_1 = update_index(&UpdateRequest {
            repository: repository.clone(),
            state_dir: delta_state.clone(),
        })
        .await
        .expect("scenario 1 delta update");
        assert_eq!(
            LAST_UPDATE_DELTA_MODE.with(|m| m.get()),
            TestDeltaMode::IncrementalPureBody,
            "scenario 1 must take pure-body incremental delta path"
        );
        assert!(
            LAST_HARDLINKED_PARTS_COUNT.with(|c| c.get()) >= 20,
            "scenario 1 must hardlink unchanged .bin.z parts"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let state_root =
                repository_state_root(&delta_state, &repository).expect("delta state root");
            let initial_gen_dir = state_root
                .join("generations")
                .join(&initial_publish.index.generation);
            let delta_1_gen_dir = state_root
                .join("generations")
                .join(&delta_1.index.generation);
            let initial_manifest =
                read_generation_manifest(&initial_gen_dir).expect("initial manifest");
            let delta_1_manifest =
                read_generation_manifest(&delta_1_gen_dir).expect("delta_1 manifest");
            let mut shared_inodes = 0_usize;
            for desc in &delta_1_manifest.file_parts {
                if desc.path == "Caller.cs" {
                    continue;
                }
                let prev_desc = initial_manifest
                    .file_parts
                    .iter()
                    .find(|d| d.path == desc.path)
                    .expect("previous descriptor");
                assert_eq!(desc.part_sha256, prev_desc.part_sha256);
                let prev_meta =
                    fs::metadata(file_part_path(&initial_gen_dir.join("parts"), &desc.path))
                        .expect("initial part meta");
                let cur_meta =
                    fs::metadata(file_part_path(&delta_1_gen_dir.join("parts"), &desc.path))
                        .expect("delta_1 part meta");
                assert_eq!(
                    cur_meta.ino(),
                    prev_meta.ino(),
                    "unchanged part {} must share inode across pure body edit",
                    desc.path
                );
                shared_inodes += 1;
            }
            assert!(shared_inodes >= 20);
        }
        let fresh_1_state = temp.path().join("fresh-1");
        let fresh_1 = publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: fresh_1_state.clone(),
        })
        .await
        .expect("scenario 1 fresh publish");
        assert_eq!(delta_1.index.generation, fresh_1.index.generation);
        assert_generations_equivalent(
            "body_only_edit",
            &repository,
            &delta_state,
            &fresh_1_state,
            &delta_1.index.generation,
        )
        .await;

        // Scenario 2: Symbol addition & rename.
        fs::write(
            repository.join("Worker.cs"),
            "namespace Demo;\npublic sealed class Worker {\n    public int RenamedWork(int x) { return x + 2; }\n    public int ExtraAddedMethod(int y) { return RenamedWork(y) * 3; }\n}\n",
        )
        .expect("symbol rename/add");
        LAST_UPDATE_DELTA_MODE.with(|m| m.set(TestDeltaMode::None));
        let delta_2 = update_index(&UpdateRequest {
            repository: repository.clone(),
            state_dir: delta_state.clone(),
        })
        .await
        .expect("scenario 2 delta update");
        assert_eq!(
            LAST_UPDATE_DELTA_MODE.with(|m| m.get()),
            TestDeltaMode::IncrementalSymbol,
            "scenario 2 must take symbol incremental delta path"
        );
        let fresh_2_state = temp.path().join("fresh-2");
        let fresh_2 = publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: fresh_2_state.clone(),
        })
        .await
        .expect("scenario 2 fresh publish");
        assert_eq!(delta_2.index.generation, fresh_2.index.generation);
        assert_generations_equivalent(
            "symbol_rename_add",
            &repository,
            &delta_state,
            &fresh_2_state,
            &delta_2.index.generation,
        )
        .await;

        // Scenario 3: Interface implementation move across files (changes trait_dispatch_callers).
        fs::write(
            repository.join("AlphaGreeter.cs"),
            "namespace Demo;\npublic sealed class AlphaGreeter {\n    public string Greet(string name) { var greeting_token = \"hi\"; return greeting_token + name; }\n}\n",
        )
        .expect("remove impl from AlphaGreeter");
        fs::write(
            repository.join("BetaGreeter.cs"),
            "namespace Demo;\npublic sealed class BetaGreeter : IGreeter {\n    public string Greet(string name) { var greeting_token = \"yo\"; return greeting_token + name; }\n}\n",
        )
        .expect("add impl to BetaGreeter");
        LAST_UPDATE_DELTA_MODE.with(|m| m.set(TestDeltaMode::None));
        let delta_3 = update_index(&UpdateRequest {
            repository: repository.clone(),
            state_dir: delta_state.clone(),
        })
        .await
        .expect("scenario 3 delta update");
        assert_eq!(
            LAST_UPDATE_DELTA_MODE.with(|m| m.get()),
            TestDeltaMode::IncrementalSymbol,
            "scenario 3 must take symbol incremental delta path"
        );
        let fresh_3_state = temp.path().join("fresh-3");
        let fresh_3 = publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: fresh_3_state.clone(),
        })
        .await
        .expect("scenario 3 fresh publish");
        assert_eq!(delta_3.index.generation, fresh_3.index.generation);
        assert_generations_equivalent(
            "interface_impl_move",
            &repository,
            &delta_state,
            &fresh_3_state,
            &delta_3.index.generation,
        )
        .await;

        // Scenario 4: File deletion.
        fs::remove_file(repository.join("Legacy.cs")).expect("delete Legacy.cs");
        LAST_UPDATE_DELTA_MODE.with(|m| m.set(TestDeltaMode::None));
        let delta_4 = update_index(&UpdateRequest {
            repository: repository.clone(),
            state_dir: delta_state.clone(),
        })
        .await
        .expect("scenario 4 delta update");
        assert_eq!(
            LAST_UPDATE_DELTA_MODE.with(|m| m.get()),
            TestDeltaMode::IncrementalSymbol,
            "scenario 4 must take symbol incremental delta path"
        );
        let fresh_4_state = temp.path().join("fresh-4");
        let fresh_4 = publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: fresh_4_state.clone(),
        })
        .await
        .expect("scenario 4 fresh publish");
        assert_eq!(delta_4.index.generation, fresh_4.index.generation);
        assert_generations_equivalent(
            "file_deletion",
            &repository,
            &delta_state,
            &fresh_4_state,
            &delta_4.index.generation,
        )
        .await;
    }

    #[tokio::test]
    async fn update_index_falls_back_to_full_rebuild_and_cleans_sidecars_on_corrupt_previous_db() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repo");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repo dir");
        for i in 0..12 {
            fs::write(
                repository.join(format!("File{i:02}.cs")),
                format!(
                    "namespace Demo;
public sealed class File{i:02} {{ public int Value() => {i}; }}
"
                ),
            )
            .expect("write file");
        }

        let initial = publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("initial publish");

        let state_root = repository_state_root(&state_dir, &repository).expect("state root");
        let prev_gen_dir = state_root
            .join("generations")
            .join(&initial.index.generation);
        let prev_db_path = prev_gen_dir.join("index.db");
        let corrupt_bytes = b"corrupt-sqlite-header-to-force-delta-fallback";
        fs::remove_file(&prev_db_path).expect("remove valid db");
        fs::write(&prev_db_path, corrupt_bytes).expect("write corrupt db");
        let mut prev_manifest = read_generation_manifest(&prev_gen_dir).expect("prev manifest");
        prev_manifest.database_sha256 = hex::encode(Sha256::digest(corrupt_bytes));
        fs::write(
            prev_gen_dir.join("manifest.json"),
            serde_json::to_vec_pretty(&prev_manifest).expect("serialize manifest"),
        )
        .expect("write manifest");

        // Edit 1 of 12 files so update_index is delta-eligible (1 * 10 <= 12).
        fs::write(
            repository.join("File00.cs"),
            "namespace Demo;
public sealed class File00 { public int Value() => 999; }
",
        )
        .expect("edit File00.cs");

        LAST_UPDATE_DELTA_MODE.with(|m| m.set(TestDeltaMode::None));
        let updated = update_index(&UpdateRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("update_index must fall back to full rebuild");
        assert!(updated.published);
        assert_eq!(
            LAST_UPDATE_DELTA_MODE.with(|m| m.get()),
            TestDeltaMode::FullRebuild
        );

        let new_gen_dir = state_root
            .join("generations")
            .join(&updated.index.generation);
        for sidecar in ["index.db-wal", "index.db-shm", "index.db-journal"] {
            assert!(
                !new_gen_dir.join(sidecar).exists(),
                "unexpected leftover sidecar {sidecar} in published generation"
            );
        }
        for entry in fs::read_dir(&state_root).expect("read state root") {
            let name = entry
                .expect("entry")
                .file_name()
                .to_string_lossy()
                .into_owned();
            assert!(
                !name.starts_with(STAGING_GENERATION_PREFIX),
                "unexpected leftover staging dir {name}"
            );
        }

        let status = repo_status(&StatusRequest {
            repository,
            state_dir,
        })
        .await
        .expect("repo_status");
        assert!(status.ready);
        assert!(!status.stale);
        assert_eq!(status.index, Some(updated.index));
    }

    #[tokio::test]
    async fn update_index_noop_rejects_corrupt_db_nonempty_wal_and_symlink_db() {
        let temp = tempfile::tempdir().expect("temp directory");
        let repository = temp.path().join("repo");
        let state_dir = temp.path().join("state");
        fs::create_dir(&repository).expect("repo dir");
        fs::write(
            repository.join("Widget.cs"),
            "namespace Demo;
public sealed class Widget { public int Run() => 1; }
",
        )
        .expect("write Widget.cs");

        let initial = publish_index(&IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("initial publish");
        let gen_dir = repository_state_root(&state_dir, &repository)
            .expect("state root")
            .join("generations")
            .join(&initial.index.generation);
        let db_path = gen_dir.join("index.db");
        let orig_bytes = fs::read(&db_path).expect("read original db");

        // (a) Corrupted index.db bytes.
        fs::remove_file(&db_path).expect("remove db");
        fs::write(&db_path, b"corrupted").expect("write corrupt db");
        assert!(matches!(
            update_index(&UpdateRequest {
                repository: repository.clone(),
                state_dir: state_dir.clone(),
            })
            .await,
            Err(RetrievalError::CorruptManifest)
        ));

        // Restore valid db and test (b) non-empty index.db-wal.
        fs::remove_file(&db_path).expect("remove corrupt db");
        fs::write(&db_path, &orig_bytes).expect("restore db");
        let wal_path = gen_dir.join("index.db-wal");
        fs::write(&wal_path, b"wal-frame").expect("write nonempty wal");
        assert!(matches!(
            update_index(&UpdateRequest {
                repository: repository.clone(),
                state_dir: state_dir.clone(),
            })
            .await,
            Err(RetrievalError::CorruptManifest)
        ));
        fs::remove_file(&wal_path).expect("remove wal");

        // (c) Symlink replacing index.db (pointing at an exact valid copy).
        #[cfg(unix)]
        {
            let target_copy = temp.path().join("valid-copy.db");
            fs::write(&target_copy, &orig_bytes).expect("write valid copy");
            fs::remove_file(&db_path).expect("remove real db");
            std::os::unix::fs::symlink(&target_copy, &db_path).expect("create symlink");
            assert!(matches!(
                update_index(&UpdateRequest {
                    repository,
                    state_dir,
                })
                .await,
                Err(RetrievalError::CorruptManifest)
            ));
        }
    }
}
