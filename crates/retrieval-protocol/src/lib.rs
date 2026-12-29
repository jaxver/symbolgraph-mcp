//! MCP stdio adapter for the owned retrieval domain.

use retrieval_core::{
    context, context_persisted_with_options, find, find_persisted_with_options,
    impact_persisted_with_options, indexed_file_count_hint, publish_index_with_profile,
    related_tests, related_tests_persisted_with_options, relationships,
    relationships_persisted_with_options, repo_status, update_index, ContextDetail, ContextRequest,
    FindRequest, ImpactRequest, IndexRequest, QueryOptions, RelationshipQueryKind,
    RelationshipsRequest, RequestControl, RetrievalError, RetrievalProfile, StatusRequest,
    TestsRequest, UpdateRequest, MAX_CONTEXT_QUESTION_CHARS, MAX_CONTEXT_RESPONSE_BYTES,
    MAX_CONTEXT_RESULTS, MAX_IMPACT_RESPONSE_BYTES, MAX_IMPACT_RESULTS, MAX_IMPACT_SYMBOL_CHARS,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::fmt::Write as _;
use std::io::{self, BufRead, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use thiserror::Error;

const MAX_CONCURRENT_TOOLS: usize = 8;
const MAX_PENDING_TOOL_CALLS: usize = 64;
const _: () = assert!(MAX_PENDING_TOOL_CALLS > MAX_CONCURRENT_TOOLS);
const AUTO_REFRESH_INTERVAL: Duration = Duration::from_secs(30);
/// Warning for a refresh whose future was dropped before it reported back, such as when the
/// request deadline passes during the refresh.
const STALE_INDEX_WARNING: &str =
    "index_stale: the index is out of date; a background refresh was started, retry shortly";
const MISSING_INDEX_WARNING: &str =
    "index_missing: no index exists for this repository; a background build was started, retry shortly";
const REFRESH_INCOMPLETE: &str =
    "index_refresh_failed: the refresh did not finish before its request ended";

/// Detached (deadline-free) index refresh bookkeeping. Inline refreshes run
/// under the caller's deadline and can be dropped mid-flight, and a repository
/// without any index cannot be built within one request; the detached pass
/// finishes the job so a later call succeeds without agent action.
struct BackgroundRefresh {
    last_spawn: Mutex<HashMap<PathBuf, Instant>>,
    /// The profile queries run under; a detached build must publish with the
    /// same profile so the manifest's embedding identity matches query-time
    /// fingerprints.
    profile: RetrievalProfile,
}

impl Default for BackgroundRefresh {
    fn default() -> Self {
        Self {
            last_spawn: Mutex::new(HashMap::new()),
            profile: RetrievalProfile::baseline(),
        }
    }
}

impl BackgroundRefresh {
    /// Spawns one detached refresh/build for `repository` unless one was
    /// spawned for it recently. Returns true when a task was started.
    fn spawn_if_due(&self, repository: PathBuf, state_dir: PathBuf) -> bool {
        let repository = std::fs::canonicalize(&repository).unwrap_or(repository);
        let mut last_spawn = self.last_spawn.lock().expect("background refresh lock");
        if let Some(spawned_at) = last_spawn.get(&repository) {
            if spawned_at.elapsed() < AUTO_REFRESH_INTERVAL {
                return false;
            }
        }
        last_spawn.insert(repository.clone(), Instant::now());
        drop(last_spawn);
        let profile = self.profile.clone();
        tokio::task::spawn_blocking(move || {
            refresh_or_build_blocking(repository, state_dir, &profile)
        });
        true
    }
}

/// Deadline-free counterpart of the inline refresh: never aborts, so a
/// refresh or full build that outlives the request still completes for the
/// next call. A missing index is built from scratch.
fn refresh_or_build_blocking(
    repository: PathBuf,
    state_dir: PathBuf,
    profile: &RetrievalProfile,
) -> Result<(), RetrievalError> {
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(_) => return Err(RetrievalError::CorruptManifest),
    };
    runtime.block_on(async {
        match repo_status(&StatusRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        {
            // A never-indexed repository reports Ok with no index; the
            // missing_index *error* only surfaces from query paths.
            Ok(status) if status.index.is_none() => publish_index_with_profile(
                &IndexRequest {
                    repository,
                    state_dir,
                },
                profile,
            )
            .await
            .map(|_| ()),
            Ok(status) if status.stale => update_index(&UpdateRequest {
                repository,
                state_dir,
            })
            .await
            .map(|_| ()),
            Ok(_) => Ok(()),
            Err(RetrievalError::MissingIndex) => publish_index_with_profile(
                &IndexRequest {
                    repository,
                    state_dir,
                },
                profile,
            )
            .await
            .map(|_| ()),
            Err(error) => Err(error),
        }
    })
}

struct CancelOnDrop(RequestControl);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

fn spawn_request_blocking<F, T>(work: F) -> tokio::task::JoinHandle<Result<T, RetrievalError>>
where
    F: FnOnce() -> Result<T, RetrievalError> + Send + 'static,
    T: Send + 'static,
{
    let control = RequestControl::current();
    tokio::task::spawn_blocking(move || {
        let checked_work = || {
            RequestControl::check_current()?;
            work()
        };
        match control {
            Some(control) => control.scope_blocking(checked_work),
            None => checked_work(),
        }
    })
}
type SharedWriter = Arc<Mutex<io::Stdout>>;
type PendingTasks = HashMap<String, tokio::task::JoinHandle<()>>;

const SCHEMA_VERSION: u32 = 1;
const PROTOCOL_VERSION: &str = "2026-07-28";
const SUPPORTED_PROTOCOL_VERSIONS: [&str; 5] = [
    PROTOCOL_VERSION,
    "2025-11-25",
    "2025-06-18",
    "2025-03-26",
    "2024-11-05",
];

const DEFAULT_TIMEOUT_MS: u64 = 30_000;
const DEFAULT_FIND_LIMIT: usize = 15;
const DEFAULT_FIND_MAX_BYTES: usize = 16_384;
const DEFAULT_REL_LIMIT: usize = 20;
const DEFAULT_REL_MAX_BYTES: usize = 16_384;
const DEFAULT_DEPTH: usize = 1;
const ROOTS_LIST_REQUEST_ID: &str = "sg-roots-1";

const SERVER_INSTRUCTIONS: &str = "# symbolgraph-mcp — local code graph & compiler-resolved C# semantics

Reach for `code_context` FIRST for code questions, bug investigation, or flow tracing: one call returns verbatim line-numbered source snippets, call paths, and dynamic-dispatch boundaries — replacing repeated grep/read loops.

- **Exact symbol lookup / disambiguation** → `code_find(query)`
- **Callers / callees / implementations / references** → `code_relationships(symbol, kind)` (`direction` inferred automatically)
- **Blast radius (incl. C# interface/override dispatch)** → `code_impact(symbol)`
- **Test coverage** → `code_tests(symbol)`

Do NOT call `repo_status` before normal queries — every query tool already reports stale/dirty-file banners automatically. Use `repo_status()` only when debugging index state.

Budget parameters (`limit`, `max_bytes`, `timeout_ms`) are optional; adaptive server defaults apply automatically.

If a response shows a `WARNING: index is stale` banner listing `dirty_files`, read only those listed files directly and trust the rest (a background refresh is already running). If a repository is building its initial index in the background, use Read/Grep for this turn and retry `symbolgraph-mcp` shortly — do not abandon the toolset.";

/// Server-level options for `serve_stdio_with_options` (ADR 0024).
#[derive(Debug, Clone, Copy, Default)]
pub struct ServeOptions {
    /// When true, fail closed with `isError: true` on stale/missing indexes
    /// (preserves strict evaluator control gates). Default false serves stale
    /// indexes with a warning banner and returns non-error guidance while the
    /// initial index builds in the background.
    pub strict_index: bool,
}

fn adaptive_context_defaults(repository: &Path, state_dir: Option<&Path>) -> (usize, usize) {
    let count = state_dir
        .and_then(|dir| indexed_file_count_hint(repository, dir))
        .unwrap_or(500);
    if count < 200 {
        (6, 16_384)
    } else if count < 2_000 {
        (10, 24_576)
    } else {
        (12, 32_768)
    }
}

fn decode_file_uri(uri: &str) -> Option<PathBuf> {
    let rest = uri.strip_prefix("file://")?;
    let mut bytes = Vec::with_capacity(rest.len());
    let raw = rest.as_bytes();
    let mut i = 0;
    while i < raw.len() {
        if raw[i] == b'%' && i + 2 < raw.len() {
            if let Ok(hex) = std::str::from_utf8(&raw[i + 1..i + 3]) {
                if let Ok(val) = u8::from_str_radix(hex, 16) {
                    bytes.push(val);
                    i += 3;
                    continue;
                }
            }
        }
        bytes.push(raw[i]);
        i += 1;
    }
    let decoded = String::from_utf8(bytes).ok()?;
    let path = PathBuf::from(decoded);
    path.is_dir().then_some(path)
}

fn extract_first_root_path(message: &Value) -> Option<PathBuf> {
    let roots = message.pointer("/result/roots")?.as_array()?;
    roots
        .iter()
        .filter_map(|entry| entry.get("uri").and_then(Value::as_str))
        .find_map(decode_file_uri)
}

/// OpenCode serializes integer constants as JSON strings; accept only exact
/// `"1"` here and let `validate_request` reject every other value.
fn deserialize_schema_version<'de, D>(deserializer: D) -> Result<u32, D::Error>
where
    D: serde::Deserializer<'de>,
{
    match Value::deserialize(deserializer)? {
        Value::Number(number) => number
            .as_u64()
            .filter(|raw| *raw <= u64::from(u32::MAX))
            .map(|raw| raw as u32)
            .ok_or_else(|| serde::de::Error::custom("schema_version must be the integer 1")),
        Value::String(text) if text == "1" => Ok(1),
        _ => Err(serde::de::Error::custom(
            "schema_version must be the integer 1",
        )),
    }
}

fn default_schema_version() -> u32 {
    SCHEMA_VERSION
}

#[derive(Debug, Error)]
pub enum ProtocolError {
    #[error("stdio transport failed: {0}")]
    Io(#[from] io::Error),
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct FindArguments {
    #[serde(
        default = "default_schema_version",
        deserialize_with = "deserialize_schema_version"
    )]
    schema_version: u32,
    #[serde(default, alias = "repo")]
    repository: Option<PathBuf>,
    query: String,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    max_bytes: Option<usize>,
    #[serde(default)]
    timeout_ms: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ContextArguments {
    #[serde(
        default = "default_schema_version",
        deserialize_with = "deserialize_schema_version"
    )]
    schema_version: u32,
    #[serde(default, alias = "repo")]
    repository: Option<PathBuf>,
    question: String,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    max_bytes: Option<usize>,
    #[serde(default = "default_context_detail")]
    detail: String,
    #[serde(default)]
    timeout_ms: Option<u64>,
}

fn default_context_detail() -> String {
    "compact".to_owned()
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ImpactArguments {
    #[serde(
        default = "default_schema_version",
        deserialize_with = "deserialize_schema_version"
    )]
    schema_version: u32,
    #[serde(default, alias = "repo")]
    repository: Option<PathBuf>,
    symbol: String,
    #[serde(default)]
    depth: Option<usize>,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    max_bytes: Option<usize>,
    #[serde(default)]
    timeout_ms: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RelationshipArguments {
    #[serde(
        default = "default_schema_version",
        deserialize_with = "deserialize_schema_version"
    )]
    schema_version: u32,
    #[serde(default, alias = "repo")]
    repository: Option<PathBuf>,
    symbol: Option<String>,
    #[serde(default)]
    symbol_id: Option<String>,
    kind: String,
    #[serde(default)]
    direction: Option<String>,
    #[serde(default)]
    depth: Option<usize>,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    max_bytes: Option<usize>,
    #[serde(default)]
    timeout_ms: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TestsArguments {
    #[serde(
        default = "default_schema_version",
        deserialize_with = "deserialize_schema_version"
    )]
    schema_version: u32,
    #[serde(default, alias = "repo")]
    repository: Option<PathBuf>,
    symbol: String,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    max_bytes: Option<usize>,
    #[serde(default)]
    timeout_ms: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct StatusArguments {
    #[serde(
        default = "default_schema_version",
        deserialize_with = "deserialize_schema_version"
    )]
    schema_version: u32,
    #[serde(default, alias = "repo")]
    repository: Option<PathBuf>,
    #[serde(default)]
    timeout_ms: Option<u64>,
}

#[derive(Default)]
struct RefreshGate {
    last_check: tokio::sync::Mutex<Option<(PathBuf, Instant, Option<String>)>>,
    background: BackgroundRefresh,
    #[cfg(test)]
    disabled: bool,
}

impl RefreshGate {
    fn with_profile(profile: RetrievalProfile) -> Self {
        Self {
            last_check: tokio::sync::Mutex::new(None),
            background: BackgroundRefresh {
                last_spawn: Mutex::new(HashMap::new()),
                profile,
            },
            #[cfg(test)]
            disabled: false,
        }
    }

    #[cfg(test)]
    fn disabled() -> Self {
        Self {
            disabled: true,
            ..Self::default()
        }
    }

    async fn refresh_if_due(
        &self,
        repository: &Path,
        state_dir: &Path,
        permit: Arc<tokio::sync::OwnedSemaphorePermit>,
    ) -> Option<String> {
        #[cfg(test)]
        if self.disabled {
            return None;
        }
        let repository =
            std::fs::canonicalize(repository).unwrap_or_else(|_| repository.to_path_buf());
        // Held across the refresh, so a concurrent call waits for its outcome instead of
        // starting another.
        let mut last_check = self.last_check.lock().await;
        if let Some((path, checked_at, warning)) = last_check.as_ref() {
            if path == &repository && checked_at.elapsed() < AUTO_REFRESH_INTERVAL {
                return warning.clone();
            }
        }
        // Recorded before the refresh, so a failing refresh is not retried on every call. Until
        // the refresh reports back the record holds REFRESH_INCOMPLETE: if the request deadline
        // drops this future first, later answers in the interval still carry that warning.
        let checked_at = Instant::now();
        let checked_repository = repository.clone();
        *last_check = Some((
            checked_repository.clone(),
            checked_at,
            Some(REFRESH_INCOMPLETE.to_owned()),
        ));
        let state_dir = state_dir.to_path_buf();
        let detached_state_dir = state_dir.clone();
        let result = spawn_request_blocking(move || {
            let _permit = permit;
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|_| RetrievalError::CorruptManifest)?;
            runtime.block_on(async {
                let status = repo_status(&StatusRequest {
                    repository: repository.clone(),
                    state_dir: state_dir.clone(),
                })
                .await;
                RequestControl::check_current()?;
                // A stale or missing index is never rebuilt inside the caller's deadline: a
                // large repository takes longer than any request budget. The query that follows
                // fails fast with stale_index/missing_index and a detached pass does the work.
                match status {
                    Ok(status) if status.stale => Ok(Some(STALE_INDEX_WARNING)),
                    Ok(status) if status.index.is_none() => Ok(Some(MISSING_INDEX_WARNING)),
                    Ok(_) => Ok(None),
                    Err(error) => Err(error),
                }
            })
        })
        .await;
        let warning = match result {
            Ok(Ok(None)) => None,
            Ok(Ok(Some(warning))) => {
                self.background
                    .spawn_if_due(checked_repository.clone(), detached_state_dir.clone());
                // Not cached: once the background pass publishes, the next call must see the
                // fresh index instead of repeating this warning for the rest of the interval.
                *last_check = None;
                return Some(warning.to_owned());
            }
            Ok(Err(error)) => {
                // The inline refresh failed or was dropped at the deadline;
                // finish the job detached so the next call succeeds.
                self.background
                    .spawn_if_due(checked_repository.clone(), detached_state_dir.clone());
                Some(format!("index_refresh_failed: {error}"))
            }
            Err(_) => {
                self.background
                    .spawn_if_due(checked_repository.clone(), detached_state_dir.clone());
                Some("index_refresh_failed: the refresh task did not finish".to_owned())
            }
        };
        *last_check = Some((checked_repository, checked_at, warning.clone()));
        warning
    }
}

/// The deadline a tool call runs under, from its timeout_ms. A missing or out-of-range
/// timeout yields no deadline, and serve_stdio rejects the call before it runs.
fn request_deadline(params: Option<&Value>) -> Option<tokio::time::Instant> {
    match params.and_then(|params| params.pointer("/arguments/timeout_ms")) {
        None | Some(Value::Null) => {
            Some(tokio::time::Instant::now() + Duration::from_millis(DEFAULT_TIMEOUT_MS))
        }
        Some(value) => value
            .as_u64()
            .filter(|timeout_ms| (1..=120_000).contains(timeout_ms))
            .map(|timeout_ms| tokio::time::Instant::now() + Duration::from_millis(timeout_ms)),
    }
}

pub async fn serve_stdio(
    default_repository: Option<PathBuf>,
    default_state_dir: Option<PathBuf>,
    profile: RetrievalProfile,
) -> Result<(), ProtocolError> {
    serve_stdio_with_options(
        default_repository,
        default_state_dir,
        profile,
        ServeOptions::default(),
    )
    .await
}

pub async fn serve_stdio_with_options(
    default_repository: Option<PathBuf>,
    default_state_dir: Option<PathBuf>,
    profile: RetrievalProfile,
    options: ServeOptions,
) -> Result<(), ProtocolError> {
    let stdin = io::stdin();
    let writer: SharedWriter = Arc::new(Mutex::new(io::stdout()));
    let semaphore = Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_TOOLS));
    let refresh_gate = Arc::new(RefreshGate::with_profile(profile.clone()));
    let dynamic_repo: Arc<tokio::sync::RwLock<Option<PathBuf>>> =
        Arc::new(tokio::sync::RwLock::new(default_repository.clone()));
    let mut client_supports_roots = false;
    let mut roots_requested = false;
    // Session-start warm-up: one detached status check on the bound repository;
    // a stale index refreshes and a missing one builds in the background, so
    // the first agent call does not dead-end on index-state errors.
    if let (Some(repository), Some(state_dir)) =
        (default_repository.clone(), default_state_dir.clone())
    {
        refresh_gate.background.spawn_if_due(repository, state_dir);
    }
    let profile = Arc::new(profile);
    let mut pending: PendingTasks = HashMap::new();
    let mut shutting_down = false;

    for line in stdin.lock().lines() {
        reap_finished(&mut pending).await;
        let line = match line {
            Ok(line) => line,
            Err(error) => {
                abort_pending(&mut pending).await;
                return Err(error.into());
            }
        };
        if line.trim().is_empty() {
            continue;
        }
        let request: Value = match serde_json::from_str(&line) {
            Ok(request) => request,
            Err(_) => {
                write_shared_message(&writer, rpc_error(Value::Null, -32700, "parse error"))?;
                continue;
            }
        };
        let id = request.get("id").cloned();
        let method = request.get("method").and_then(Value::as_str);
        // Handle client response to our roots/list auto-binding probe (ADR 0024).
        if method.is_none() && id.as_ref().and_then(Value::as_str) == Some(ROOTS_LIST_REQUEST_ID) {
            if let Some(root) = extract_first_root_path(&request) {
                let mut slot = dynamic_repo.write().await;
                if slot.is_none() {
                    *slot = Some(root.clone());
                    if let Some(state_dir) = default_state_dir.clone() {
                        refresh_gate.background.spawn_if_due(root, state_dir);
                    }
                }
            }
            continue;
        }
        let response = match method {
            Some("initialize") => {
                client_supports_roots = request.pointer("/params/capabilities/roots").is_some();
                id.map(|id| initialize_response(id, &request))
            }
            Some("server/discover") => id.map(|id| {
                rpc_result(
                    id,
                    json!({
                        "resultType": "complete",
                        "supportedVersions": SUPPORTED_PROTOCOL_VERSIONS,
                        "capabilities": { "tools": { "listChanged": false } },
                        "instructions": SERVER_INSTRUCTIONS,
                        "ttlMs": 3_600_000,
                        "cacheScope": "private",
                        "_meta": {
                            "io.modelcontextprotocol/serverInfo": {
                                "name": "symbolgraph-mcp",
                                "version": env!("CARGO_PKG_VERSION")
                            }
                        }
                    }),
                )
            }),
            Some("notifications/initialized") => {
                if client_supports_roots && !roots_requested && dynamic_repo.read().await.is_none()
                {
                    roots_requested = true;
                    let _ = write_shared_message(
                        &writer,
                        json!({
                            "jsonrpc": "2.0",
                            "id": ROOTS_LIST_REQUEST_ID,
                            "method": "roots/list"
                        }),
                    );
                }
                None
            }
            Some("tools/list") => id.map(|id| {
                rpc_result(
                    id,
                    json!({
                        "resultType": "complete",
                        "tools": tool_definitions(&profile),
                        "ttlMs": 3_600_000,
                        "cacheScope": "private"
                    }),
                )
            }),
            Some("tools/call") => {
                if let Some(id) = id {
                    let request_key = request_id_key(&id);
                    if let Some(previous) = pending.remove(&request_key) {
                        previous.abort();
                    }
                    if pending_queue_full(pending.len()) {
                        Some(rpc_result(
                            id,
                            tool_error(
                                "capacity_exceeded",
                                "the pending tool-call queue is full",
                                true,
                            ),
                        ))
                    } else {
                        let params = request.get("params").cloned();
                        let writer = Arc::clone(&writer);
                        let semaphore = Arc::clone(&semaphore);
                        let default_repository = dynamic_repo.read().await.clone();
                        let default_state_dir = default_state_dir.clone();
                        let refresh_gate = Arc::clone(&refresh_gate);
                        let profile = Arc::clone(&profile);
                        let deadline = request_deadline(params.as_ref());
                        let task = tokio::spawn(async move {
                            let result = if let Some(deadline) = deadline {
                                let control = RequestControl::new(deadline.into_std());
                                let _cancel = CancelOnDrop(control.clone());
                                control
                                    .scope(async {
                                        match tokio::time::timeout_at(deadline, async {
                                            let permit = match semaphore.acquire_owned().await {
                                                Ok(permit) => Arc::new(permit),
                                                Err(_) => {
                                                    return tool_error(
                                                        "invalid_request",
                                                        "server is shutting down",
                                                        true,
                                                    )
                                                }
                                            };
                                            if tokio::time::Instant::now() >= deadline {
                                                return tool_error(
                                                    "timeout",
                                                    "tool request exceeded its deadline",
                                                    true,
                                                );
                                            }
                                            call_tool_with_options(
                                                params.as_ref(),
                                                default_repository.as_ref(),
                                                default_state_dir.as_ref(),
                                                &profile,
                                                &refresh_gate,
                                                permit,
                                                options,
                                            )
                                            .await
                                        })
                                        .await
                                        {
                                            Ok(result) => result,
                                            Err(_) => tool_error(
                                                "timeout",
                                                "tool request exceeded its deadline",
                                                true,
                                            ),
                                        }
                                    })
                                    .await
                            } else {
                                tool_error("invalid_request", "invalid timeout_ms", false)
                            };
                            let _ = write_shared_message(&writer, rpc_result(id, result));
                        });
                        pending.insert(request_key, task);
                        None
                    }
                } else {
                    None
                }
            }
            Some("notifications/cancelled") => {
                cancel_pending(&request, &mut pending);
                None
            }
            Some("shutdown") => {
                shutting_down = true;
                id.map(|id| rpc_result(id, Value::Null))
            }
            Some("exit") => {
                abort_pending(&mut pending).await;
                break;
            }
            Some(_) => id.map(|id| rpc_error(id, -32601, "method not found")),
            None => id.map(|id| rpc_error(id, -32600, "invalid request")),
        };
        if let Some(response) = response {
            write_shared_message(&writer, response)?;
        }
        if shutting_down && method == Some("exit") {
            break;
        }
    }
    abort_pending(&mut pending).await;
    Ok(())
}

async fn reap_finished(pending: &mut PendingTasks) {
    let finished = pending
        .iter()
        .filter_map(|(key, task)| task.is_finished().then_some(key.clone()))
        .collect::<Vec<_>>();
    for key in finished {
        if let Some(task) = pending.remove(&key) {
            let _ = task.await;
        }
    }
}

fn cancel_pending(request: &Value, pending: &mut PendingTasks) {
    let Some(request_id) = request.pointer("/params/requestId") else {
        return;
    };
    if let Some(task) = pending.remove(&request_id_key(request_id)) {
        task.abort();
    }
}

async fn abort_pending(pending: &mut PendingTasks) {
    let tasks = pending.drain().map(|(_, task)| task).collect::<Vec<_>>();
    for task in tasks {
        task.abort();
        let _ = task.await;
    }
}

fn request_id_key(id: &Value) -> String {
    id.to_string()
}

fn pending_queue_full(pending_count: usize) -> bool {
    pending_count >= MAX_PENDING_TOOL_CALLS
}

#[cfg(test)]
async fn call_tool(
    params: Option<&Value>,
    default_repository: Option<&PathBuf>,
    default_state_dir: Option<&PathBuf>,
    profile: &RetrievalProfile,
    refresh_gate: &RefreshGate,
    permit: Arc<tokio::sync::OwnedSemaphorePermit>,
) -> Value {
    call_tool_with_options(
        params,
        default_repository,
        default_state_dir,
        profile,
        refresh_gate,
        permit,
        ServeOptions { strict_index: true },
    )
    .await
}

async fn call_tool_with_options(
    params: Option<&Value>,
    default_repository: Option<&PathBuf>,
    default_state_dir: Option<&PathBuf>,
    profile: &RetrievalProfile,
    refresh_gate: &RefreshGate,
    permit: Arc<tokio::sync::OwnedSemaphorePermit>,
    options: ServeOptions,
) -> Value {
    let Some(params) = params else {
        return tool_error("invalid_request", "missing tool parameters", false);
    };
    let Some(name) = params.get("name").and_then(Value::as_str) else {
        return tool_error("invalid_request", "missing tool name", false);
    };
    let mut arguments = params
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| json!({}));
    let repository = match bind_repository(
        &mut arguments,
        default_repository,
        default_state_dir,
        &permit,
    )
    .await
    {
        Ok(repository) => repository,
        Err(error) => return error,
    };
    let refresh_warning = match (repository.as_ref(), default_state_dir) {
        (Some(repository), Some(state_dir)) => {
            refresh_gate
                .refresh_if_due(repository, state_dir, Arc::clone(&permit))
                .await
        }
        _ => None,
    };
    let query_options = QueryOptions {
        allow_stale: !options.strict_index,
    };
    let response = match name {
        "repo_status" => {
            call_status(arguments, default_repository, default_state_dir, permit).await
        }
        "code_find" => {
            call_find(
                arguments,
                default_repository,
                default_state_dir,
                profile,
                permit,
                query_options,
            )
            .await
        }
        "code_context" => {
            call_context(
                arguments,
                default_repository,
                default_state_dir,
                profile,
                permit,
                query_options,
            )
            .await
        }
        "code_impact" => {
            call_impact(
                arguments,
                default_repository,
                default_state_dir,
                profile,
                permit,
                query_options,
            )
            .await
        }
        "code_relationships" => {
            call_relationships(
                arguments,
                default_repository,
                default_state_dir,
                profile,
                permit,
                query_options,
            )
            .await
        }
        "code_tests" => {
            call_tests(
                arguments,
                default_repository,
                default_state_dir,
                profile,
                permit,
                query_options,
            )
            .await
        }
        _ => tool_error(
            "unsupported_semantics",
            &format!("tool {name} is declared but not implemented in this product slice"),
            false,
        ),
    };
    with_refresh_warning(name, response, refresh_warning)
}

async fn call_context(
    arguments: Value,
    default_repository: Option<&PathBuf>,
    default_state_dir: Option<&PathBuf>,
    profile: &RetrievalProfile,
    permit: Arc<tokio::sync::OwnedSemaphorePermit>,
    query_options: QueryOptions,
) -> Value {
    let mut arguments: ContextArguments = match serde_json::from_value(arguments) {
        Ok(arguments) => arguments,
        Err(_) => return tool_error("invalid_request", "invalid code_context arguments", false),
    };
    if arguments.repository.is_none() {
        arguments.repository = default_repository.cloned();
    }
    let Some(repository) = arguments.repository else {
        return tool_error("unknown_repository", "no repository was selected", false);
    };
    let (default_limit, default_max_bytes) =
        adaptive_context_defaults(&repository, default_state_dir.map(PathBuf::as_path));
    let limit = arguments.limit.unwrap_or(default_limit);
    let max_bytes = arguments.max_bytes.unwrap_or(default_max_bytes);
    let timeout_ms = arguments.timeout_ms.unwrap_or(DEFAULT_TIMEOUT_MS);
    if let Some(error) = validate_request(arguments.schema_version, limit, max_bytes, timeout_ms) {
        return error;
    }
    if arguments.question.chars().count() > MAX_CONTEXT_QUESTION_CHARS
        || limit > MAX_CONTEXT_RESULTS
        || max_bytes > MAX_CONTEXT_RESPONSE_BYTES
    {
        return tool_error(
            "invalid_request",
            "code_context request exceeds supported bounds",
            false,
        );
    }
    let detail = match arguments.detail.as_str() {
        "compact" => ContextDetail::Compact,
        "expanded" => ContextDetail::Expanded,
        _ => return tool_error("invalid_request", "unsupported code_context detail", false),
    };
    let remediation_repo = repository.clone();
    let request = ContextRequest {
        repository,
        question: arguments.question,
        limit,
        max_bytes,
        detail,
    };
    let state_dir = default_state_dir.cloned();
    let profile = profile.clone();
    let task = spawn_request_blocking(move || {
        let _permit = permit;
        match state_dir {
            Some(state_dir) => {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|_| RetrievalError::CorruptManifest)?;
                runtime.block_on(context_persisted_with_options(
                    &request,
                    &state_dir,
                    &profile,
                    query_options,
                ))
            }
            None => context(&request),
        }
    });
    match tokio::time::timeout(Duration::from_millis(timeout_ms), task).await {
        Ok(Ok(Ok(response))) => tool_success(
            "code_context",
            serde_json::to_value(&response)
                .expect("the fixed code_context response contract must serialize"),
        ),
        Ok(Ok(Err(error))) => retrieval_tool_error_with_options(
            &error,
            &remediation_repo,
            default_state_dir,
            query_options,
        ),
        Ok(Err(_)) => tool_error("invalid_request", "context task failed", true),
        Err(_) => tool_error("timeout", "context exceeded its deadline", true),
    }
}

async fn call_status(
    arguments: Value,
    default_repository: Option<&PathBuf>,
    default_state_dir: Option<&PathBuf>,
    permit: Arc<tokio::sync::OwnedSemaphorePermit>,
) -> Value {
    let mut arguments: StatusArguments = match serde_json::from_value(arguments) {
        Ok(arguments) => arguments,
        Err(_) => return tool_error("invalid_request", "invalid repo_status arguments", false),
    };
    if arguments.repository.is_none() {
        arguments.repository = default_repository.cloned();
    }
    let Some(repository) = arguments.repository else {
        return tool_error("unknown_repository", "no repository was selected", false);
    };
    let Some(state_dir) = default_state_dir.cloned() else {
        return tool_error(
            "invalid_request",
            "repo_status requires a configured external state directory",
            false,
        );
    };
    let timeout_ms = arguments.timeout_ms.unwrap_or(DEFAULT_TIMEOUT_MS);
    if arguments.schema_version != SCHEMA_VERSION || !(1..=120_000).contains(&timeout_ms) {
        return tool_error(
            "invalid_request",
            "invalid repo_status request contract",
            false,
        );
    }
    let remediation_repo = repository.clone();
    let task = spawn_request_blocking(move || {
        let _permit = permit;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|_| RetrievalError::CorruptManifest)?;
        runtime.block_on(repo_status(&StatusRequest {
            repository,
            state_dir,
        }))
    });
    match tokio::time::timeout(Duration::from_millis(timeout_ms), task).await {
        Ok(Ok(Ok(response))) => tool_success(
            "repo_status",
            serde_json::to_value(&response)
                .expect("the fixed repo_status response contract must serialize"),
        ),
        Ok(Ok(Err(error))) => retrieval_tool_error_with_options(
            &error,
            &remediation_repo,
            default_state_dir,
            QueryOptions::default(),
        ),
        Ok(Err(_)) => tool_error("invalid_request", "status task failed", true),
        Err(_) => tool_error("timeout", "status exceeded its deadline", true),
    }
}

async fn call_find(
    arguments: Value,
    default_repository: Option<&PathBuf>,
    default_state_dir: Option<&PathBuf>,
    profile: &RetrievalProfile,
    permit: Arc<tokio::sync::OwnedSemaphorePermit>,
    query_options: QueryOptions,
) -> Value {
    let mut arguments: FindArguments = match serde_json::from_value(arguments) {
        Ok(arguments) => arguments,
        Err(_) => return tool_error("invalid_request", "invalid code_find arguments", false),
    };
    if arguments.repository.is_none() {
        arguments.repository = default_repository.cloned();
    }
    let Some(repository) = arguments.repository else {
        return tool_error("unknown_repository", "no repository was selected", false);
    };
    let limit = arguments.limit.unwrap_or(DEFAULT_FIND_LIMIT);
    let max_bytes = arguments.max_bytes.unwrap_or(DEFAULT_FIND_MAX_BYTES);
    let timeout_ms = arguments.timeout_ms.unwrap_or(DEFAULT_TIMEOUT_MS);
    if let Some(error) = validate_request(arguments.schema_version, limit, max_bytes, timeout_ms) {
        return error;
    }
    let remediation_repo = repository.clone();
    let request = FindRequest {
        repository,
        query: arguments.query,
        limit,
        max_bytes,
    };
    let state_dir = default_state_dir.cloned();
    let profile = profile.clone();
    match tokio::time::timeout(
        Duration::from_millis(timeout_ms),
        spawn_request_blocking(move || {
            let _permit = permit;
            match state_dir {
                Some(state_dir) => {
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .map_err(|_| RetrievalError::CorruptManifest)?;
                    runtime.block_on(find_persisted_with_options(
                        &request,
                        &state_dir,
                        &profile,
                        query_options,
                    ))
                }
                None => find(&request),
            }
        }),
    )
    .await
    {
        Ok(Ok(Ok(response))) => {
            let structured = serde_json::to_value(&response)
                .expect("the fixed code_find response contract must serialize");
            tool_success("code_find", structured)
        }
        Ok(Ok(Err(error))) => retrieval_tool_error_with_options(
            &error,
            &remediation_repo,
            default_state_dir,
            query_options,
        ),
        Ok(Err(_)) => tool_error("invalid_request", "query task failed", true),
        Err(_) => tool_error("timeout", "query exceeded its deadline", true),
    }
}

async fn call_impact(
    arguments: Value,
    default_repository: Option<&PathBuf>,
    default_state_dir: Option<&PathBuf>,
    profile: &RetrievalProfile,
    permit: Arc<tokio::sync::OwnedSemaphorePermit>,
    query_options: QueryOptions,
) -> Value {
    let mut arguments: ImpactArguments = match serde_json::from_value(arguments) {
        Ok(arguments) => arguments,
        Err(_) => return tool_error("invalid_request", "invalid code_impact arguments", false),
    };
    if arguments.repository.is_none() {
        arguments.repository = default_repository.cloned();
    }
    let Some(repository) = arguments.repository else {
        return tool_error("unknown_repository", "no repository was selected", false);
    };
    let Some(state_dir) = default_state_dir.cloned() else {
        return tool_error(
            "missing_index",
            "code_impact requires persisted state",
            false,
        );
    };
    let depth = arguments.depth.unwrap_or(DEFAULT_DEPTH);
    let limit = arguments.limit.unwrap_or(DEFAULT_REL_LIMIT);
    let max_bytes = arguments.max_bytes.unwrap_or(DEFAULT_REL_MAX_BYTES);
    let timeout_ms = arguments.timeout_ms.unwrap_or(DEFAULT_TIMEOUT_MS);
    if let Some(error) = validate_request(arguments.schema_version, limit, max_bytes, timeout_ms) {
        return error;
    }
    if arguments.symbol.chars().count() > MAX_IMPACT_SYMBOL_CHARS
        || (depth != 1 && depth != 2)
        || limit > MAX_IMPACT_RESULTS
        || max_bytes > MAX_IMPACT_RESPONSE_BYTES
    {
        return tool_error(
            "unsupported_semantics",
            "code_impact currently supports one symbol at depth 1-2 within bounded output",
            false,
        );
    }
    let remediation_repo = repository.clone();
    let request = ImpactRequest {
        repository,
        symbol: arguments.symbol,
        depth,
        limit,
        max_bytes,
    };
    let profile = profile.clone();
    let task = spawn_request_blocking(move || {
        let _permit = permit;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|_| RetrievalError::SemanticWorkerProtocol)?;
        runtime.block_on(impact_persisted_with_options(
            &request,
            &state_dir,
            &profile,
            query_options,
        ))
    });
    match tokio::time::timeout(Duration::from_millis(timeout_ms), task).await {
        Ok(Ok(Ok(response))) => tool_success(
            "code_impact",
            serde_json::to_value(&response)
                .expect("the fixed code_impact response contract must serialize"),
        ),
        Ok(Ok(Err(error))) => retrieval_tool_error_with_options(
            &error,
            &remediation_repo,
            default_state_dir,
            query_options,
        ),
        Ok(Err(_)) => tool_error("invalid_request", "query task failed", true),
        Err(_) => tool_error("timeout", "query exceeded its deadline", true),
    }
}

async fn call_relationships(
    arguments: Value,
    default_repository: Option<&PathBuf>,
    default_state_dir: Option<&PathBuf>,
    profile: &RetrievalProfile,
    permit: Arc<tokio::sync::OwnedSemaphorePermit>,
    query_options: QueryOptions,
) -> Value {
    let mut arguments: RelationshipArguments = match serde_json::from_value(arguments) {
        Ok(arguments) => arguments,
        Err(_) => {
            return tool_error(
                "invalid_request",
                "invalid code_relationships arguments",
                false,
            )
        }
    };
    if arguments.repository.is_none() {
        arguments.repository = default_repository.cloned();
    }
    let Some(repository) = arguments.repository else {
        return tool_error("unknown_repository", "no repository was selected", false);
    };
    let limit = arguments.limit.unwrap_or(DEFAULT_REL_LIMIT);
    let max_bytes = arguments.max_bytes.unwrap_or(DEFAULT_REL_MAX_BYTES);
    let timeout_ms = arguments.timeout_ms.unwrap_or(DEFAULT_TIMEOUT_MS);
    let depth = arguments.depth.unwrap_or(DEFAULT_DEPTH);
    if let Some(error) = validate_request(arguments.schema_version, limit, max_bytes, timeout_ms) {
        return error;
    }
    let kind = match arguments.kind.as_str() {
        "callers" => RelationshipQueryKind::Callers,
        "callees" => RelationshipQueryKind::Callees,
        "implementations" => RelationshipQueryKind::Implementations,
        "references" => RelationshipQueryKind::References,
        _ => {
            return tool_error(
                "unsupported_semantics",
                "unsupported relationship kind",
                false,
            )
        }
    };
    let required_direction = if kind == RelationshipQueryKind::Callees {
        "outgoing"
    } else {
        "incoming"
    };
    let direction = arguments.direction.as_deref().unwrap_or(required_direction);
    if direction != required_direction || (depth != 1 && depth != 2) {
        return tool_error(
            "unsupported_semantics",
            "only depth-one and bounded depth-two callers/implementations/references (incoming) and callees (outgoing) are supported",
            false,
        );
    }
    if arguments.symbol.as_deref().is_some_and(str::is_empty)
        || (arguments.symbol.is_none() && arguments.symbol_id.is_none())
    {
        return tool_error(
            "invalid_request",
            "code_relationships requires symbol or symbol_id",
            false,
        );
    }
    let remediation_repo = repository.clone();
    let request = RelationshipsRequest {
        symbol_id: arguments.symbol_id,
        repository,
        symbol: arguments.symbol.unwrap_or_default(),
        kind,
        depth,
        limit,
        max_bytes,
    };
    let state_dir = default_state_dir.cloned();
    let profile = profile.clone();
    let task = spawn_request_blocking(move || {
        let _permit = permit;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|_| RetrievalError::SemanticWorkerProtocol)?;
        match state_dir {
            Some(state_dir) => runtime.block_on(relationships_persisted_with_options(
                &request,
                &state_dir,
                &profile,
                query_options,
            )),
            None => runtime.block_on(relationships(&request)),
        }
    });
    match tokio::time::timeout(Duration::from_millis(timeout_ms), task).await {
        Ok(Ok(Ok(response))) => tool_success(
            "code_relationships",
            serde_json::to_value(&response)
                .expect("the fixed code_relationships response contract must serialize"),
        ),
        Ok(Ok(Err(error))) => retrieval_tool_error_with_options(
            &error,
            &remediation_repo,
            default_state_dir,
            query_options,
        ),
        Ok(Err(_)) => tool_error("invalid_request", "query task failed", true),
        Err(_) => tool_error("timeout", "query exceeded its deadline", true),
    }
}

async fn call_tests(
    arguments: Value,
    default_repository: Option<&PathBuf>,
    default_state_dir: Option<&PathBuf>,
    profile: &RetrievalProfile,
    permit: Arc<tokio::sync::OwnedSemaphorePermit>,
    query_options: QueryOptions,
) -> Value {
    let mut arguments: TestsArguments = match serde_json::from_value(arguments) {
        Ok(arguments) => arguments,
        Err(_) => return tool_error("invalid_request", "invalid code_tests arguments", false),
    };
    if arguments.repository.is_none() {
        arguments.repository = default_repository.cloned();
    }
    let Some(repository) = arguments.repository else {
        return tool_error("unknown_repository", "no repository was selected", false);
    };
    let limit = arguments.limit.unwrap_or(DEFAULT_REL_LIMIT);
    let max_bytes = arguments.max_bytes.unwrap_or(DEFAULT_REL_MAX_BYTES);
    let timeout_ms = arguments.timeout_ms.unwrap_or(DEFAULT_TIMEOUT_MS);
    if let Some(error) = validate_request(arguments.schema_version, limit, max_bytes, timeout_ms) {
        return error;
    }
    let remediation_repo = repository.clone();
    let request = TestsRequest {
        repository,
        symbol: arguments.symbol,
        limit,
        max_bytes,
    };
    let state_dir = default_state_dir.cloned();
    let profile = profile.clone();
    let task = spawn_request_blocking(move || {
        let _permit = permit;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|_| RetrievalError::SemanticWorkerProtocol)?;
        match state_dir {
            Some(state_dir) => runtime.block_on(related_tests_persisted_with_options(
                &request,
                &state_dir,
                &profile,
                query_options,
            )),
            None => runtime.block_on(related_tests(&request)),
        }
    });
    match tokio::time::timeout(Duration::from_millis(timeout_ms), task).await {
        Ok(Ok(Ok(response))) => tool_success(
            "code_tests",
            serde_json::to_value(&response)
                .expect("the fixed code_tests response contract must serialize"),
        ),
        Ok(Ok(Err(error))) => retrieval_tool_error_with_options(
            &error,
            &remediation_repo,
            default_state_dir,
            query_options,
        ),
        Ok(Err(_)) => tool_error("invalid_request", "query task failed", true),
        Err(_) => tool_error("timeout", "query exceeded its deadline", true),
    }
}

fn validate_request(
    schema_version: u32,
    limit: usize,
    max_bytes: usize,
    timeout_ms: u64,
) -> Option<Value> {
    if schema_version != SCHEMA_VERSION {
        return Some(tool_error(
            "invalid_request",
            "unsupported request schema version",
            false,
        ));
    }
    if limit == 0 || max_bytes == 0 || !(1..=120_000).contains(&timeout_ms) {
        return Some(tool_error(
            "invalid_request",
            "request budgets are outside supported bounds",
            false,
        ));
    }
    None
}

/// Resolves the repository one tool call acts on, once, before the index refresh and the
/// handler run, so both act on the same repository. A plausible path is used as given and
/// fails loudly later if it is wrong. An identity hash echoed from repo_status is honored
/// only when it equals the bound repository's identity; it is then removed from the
/// arguments so the handler falls back to the bound repository. Any other hash is
/// unknown_repository.
async fn bind_repository(
    arguments: &mut Value,
    default_repository: Option<&PathBuf>,
    default_state_dir: Option<&PathBuf>,
    permit: &Arc<tokio::sync::OwnedSemaphorePermit>,
) -> Result<Option<PathBuf>, Value> {
    let supplied = arguments
        .get("repository")
        .or_else(|| arguments.get("repo"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let Some(supplied) = supplied else {
        return Ok(default_repository.cloned());
    };
    if Path::new(&supplied).is_dir() || !is_identity_hash(&supplied) {
        return Ok(Some(PathBuf::from(supplied)));
    }
    let (Some(repository), Some(state_dir)) = (default_repository, default_state_dir) else {
        return Err(tool_error(
            "unknown_repository",
            "repository identity cannot be verified: no bound repository or state directory",
            false,
        ));
    };
    let identity =
        bound_repository_identity(repository.clone(), state_dir.clone(), Arc::clone(permit))
            .await?;
    if !identity.eq_ignore_ascii_case(&supplied) {
        return Err(tool_error(
            "unknown_repository",
            "repository identity does not match the bound repository",
            false,
        ));
    }
    if let Some(object) = arguments.as_object_mut() {
        object.remove("repository");
        object.remove("repo");
    }
    Ok(Some(repository.clone()))
}

fn is_identity_hash(text: &str) -> bool {
    text.len() == 64 && text.bytes().all(|byte| byte.is_ascii_hexdigit())
}

/// The bound repository's identity as repo_status reports it. A failure carries the
/// structured error repo_status itself would return.
async fn bound_repository_identity(
    repository: PathBuf,
    state_dir: PathBuf,
    permit: Arc<tokio::sync::OwnedSemaphorePermit>,
) -> Result<String, Value> {
    let task = spawn_request_blocking(move || {
        let _permit = permit;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|_| RetrievalError::CorruptManifest)?;
        runtime
            .block_on(repo_status(&StatusRequest {
                repository,
                state_dir,
            }))
            .map(|status| status.repository_identity)
    });
    match task.await {
        Ok(Ok(identity)) => Ok(identity),
        Ok(Err(error)) => {
            let (code, retryable) = retrieval_error_code(&error);
            Err(tool_error(code, &error.to_string(), retryable))
        }
        Err(_) => Err(tool_error("invalid_request", "identity task failed", true)),
    }
}

fn tool_definitions(profile: &RetrievalProfile) -> Vec<Value> {
    let status_schema: Value = serde_json::from_str(include_str!(
        "../../../contracts/product/repo-status-request.v1.schema.json"
    ))
    .expect("embedded repo_status schema");
    let find_schema: Value = serde_json::from_str(include_str!(
        "../../../contracts/product/code-find-request.v1.schema.json"
    ))
    .expect("embedded code_find schema");
    let context_schema: Value = serde_json::from_str(include_str!(
        "../../../contracts/product/code-context-request.v1.schema.json"
    ))
    .expect("embedded code_context schema");
    let relationships_schema: Value = serde_json::from_str(include_str!(
        "../../../contracts/product/code-relationships-request.v1.schema.json"
    ))
    .expect("embedded code_relationships schema");
    let impact_schema: Value = serde_json::from_str(include_str!(
        "../../../contracts/product/code-impact-request.v1.schema.json"
    ))
    .expect("embedded code_impact schema");
    let tests_schema: Value = serde_json::from_str(include_str!(
        "../../../contracts/product/code-tests-request.v1.schema.json"
    ))
    .expect("embedded code_tests schema");
    let mut tools: Vec<Value> = [
        (
            "repo_status",
            "Optional index health check (canonical repository identity, commit/branch/worktree, generation, staleness). Skip for normal queries — every query tool already surfaces stale/dirty-file banners automatically; call only when debugging index state.",
            false,
            status_schema,
        ),
        (
            "code_find",
            "Find defined symbols by name or concept keyword. Returns every bounded qualified match (exact declared name, repository-relative path, span, resolution kind) with a stable symbol_id per candidate. A keyword may match several distinct modules; all candidates are listed for you to disambiguate, and ambiguity is never collapsed to a single winner. When an answer depends on a returned symbol, cite its declared name verbatim rather than paraphrasing it. code_find ranks where names are defined, not textual matches: for the call sites or use sites of a known symbol, use code_relationships (callers) instead of re-searching keywords, When several candidates share a name, pass the chosen candidate symbol_id to code_relationships to pin the exact definition.",
            true,
            find_schema,
        ),
        (
            "code_context",
            "Primary one-shot code exploration tool: returns verbatim line-numbered source snippets (safe to edit from), call paths, and dynamic-dispatch boundaries in one call — reach for this FIRST before grep/read or chaining code_find + read. Build bounded question-shaped evidence for a task description. Compact snippets by default; request detail=expanded only when a response reports truncation or a named facet stays unresolved. Results carry exact declared identifiers, repository-relative paths and spans, and per-item resolution kinds to cite verbatim — including helper functions, dynamic imports, and exception guards that the behavior you describe hinges on: name them exactly as declared instead of describing them in prose. String literals that establish a facet (assertion messages, error text, constant values) are quoted verbatim from the evidence span, never paraphrased.",
            true,
            context_schema,
        ),
        (
            "code_relationships",
            "Traverse explicit semantic relationships for one qualified symbol: callers, callees, implementations, or references. callees uses direction=outgoing; the other kinds use direction=incoming; depth is 1 or 2. Call edges additionally render a citation sentence: '<target> is called from <caller> at line N' (incoming) or '<source> calls <target> at line N' (outgoing); cite that sentence verbatim and never reverse its roles. For construction or type-usage evidence, references targets the qualified class type, never its constructor. Asked which or how many impl blocks implement a Rust type, or which types implement a trait or interface → implementations (direction=incoming). If the symbol name is ambiguous, pass the symbol_id chosen from code_find results to pin the exact definition; without it, the response groups results per candidate definition by path.",
            false,
            relationships_schema,
        ),
        (
            "code_impact",
            "Explain bounded direct impact: which symbols depend on the selected symbol within the requested depth, with dependency classification and provenance.",
            false,
            impact_schema,
        ),
        (
            "code_tests",
            "Find tests that exercise a symbol: repository-relative test location, the symbol under test, and the behavior each test covers. This is the tool for test-coverage questions — when asked which test covers, exercises, or asserts a symbol's behavior, query this tool instead of searching for the test by name. When reporting what a test asserts, quote assertion strings verbatim from the evidence.",
            false,
            tests_schema,
        ),
    ]
    .into_iter()
    .map(|(name, description, always_load, input_schema)| {
        let description = if name == "code_impact" && profile.dispatch_impact {
            format!("{description} For C# targets the response also lists possible_dispatch_caller results (schema_version 2): callers that reach the target only through an interface member it implements or a base member it overrides. They are compiler-mapped but never certain (classification is `likely`); runtime selection is not verified, and unsupported_semantics may contain runtime_dispatch_unverified.")
        } else {
            description.to_owned()
        };
        json!({
            "name": name,
            "description": description,
            "inputSchema": input_schema,
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false,
                "title": name
            },
            "_meta": if always_load { json!({ "anthropic/alwaysLoad": true }) } else { json!({}) },
        })
    })
    .collect();
    if profile.smart_context_v2 {
        // Keep baseline() aligned with contracts/product/mcp-tools.v1.json while
        // presenting the primary one-shot tool first and repo_status last to agents.
        let priority = |name: &str| match name {
            "code_context" => 0,
            "code_find" => 1,
            "code_relationships" => 2,
            "code_impact" => 3,
            "code_tests" => 4,
            "repo_status" => 5,
            _ => 6,
        };
        tools.sort_by_key(|tool| priority(tool["name"].as_str().unwrap_or("")));
    }
    tools
}

fn tool_success(tool: &str, structured: Value) -> Value {
    let text = agent_text(tool, &structured);
    json!({
        "content": [{ "type": "text", "text": text }],
        "structuredContent": structured,
        "isError": false
    })
}

/// Adds a failed index refresh to a successful query answer's warnings, so the answer says
/// the index may be older than the repository. repo_status has no warnings field and reports
/// index state itself, so it is returned unchanged.
fn with_refresh_warning(tool: &str, response: Value, warning: Option<String>) -> Value {
    let Some(warning) = warning else {
        return response;
    };
    if response["isError"] != json!(false) {
        return response;
    }
    let mut structured = response["structuredContent"].clone();
    let Some(warnings) = structured.get_mut("warnings").and_then(Value::as_array_mut) else {
        return response;
    };
    warnings.push(json!(warning));
    tool_success(tool, structured)
}

fn agent_text(tool: &str, response: &Value) -> String {
    let mut text = String::new();
    if tool != "repo_status" {
        if let Some(warnings) = response["warnings"].as_array() {
            let stale = warnings
                .iter()
                .filter_map(Value::as_str)
                .any(|w| w.starts_with("index_stale_served:"));
            if stale {
                let dirty = warnings
                    .iter()
                    .filter_map(Value::as_str)
                    .find_map(|w| w.strip_prefix("dirty_files: "));
                match dirty {
                    Some(files) => {
                        let _ = writeln!(
                            text,
                            "WARNING: index is stale (background refresh running). Locally changed files — read directly: {files}"
                        );
                    }
                    None => {
                        let _ = writeln!(
                            text,
                            "WARNING: index is stale (background refresh running). Results reflect the last published generation."
                        );
                    }
                }
            }
        }
    }
    match tool {
        // Status is tiny and precedes substantive retrieval. Keep its original
        // wire text so token optimization cannot perturb the query trajectory.
        "repo_status" => text.push_str(&response.to_string()),
        "code_find" => text.push_str(&compact_find(response).to_string()),
        "code_context" => render_context(&mut text, response),
        "code_relationships" => render_relationships(&mut text, response),
        "code_impact" => render_impact(&mut text, response),
        "code_tests" => render_tests(&mut text, response),
        _ => text.push_str(&response.to_string()),
    }
    if !matches!(tool, "repo_status" | "code_find") {
        render_response_tail(&mut text, response);
    }
    text.trim_end().to_owned()
}

fn compact_find(response: &Value) -> Value {
    let results = response["results"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|result| {
            json!({
                "symbol_id": result["symbol_id"],
                "qualified_name": result["qualified_name"],
                "signature": result["signature"],
                "kind": result["kind"],
                "path": result["path"],
                "lines": format!(
                    "{}-{}",
                    result["span"]["start_line"],
                    result["span"]["end_line"]
                ),
                "match_reason": result["match_reason"],
            })
        })
        .collect::<Vec<_>>();
    json!({
        "results": results,
        "result_count": response["result_count"],
        "omitted_count": response["omitted_count"],
        "truncated": response["truncated"],
        "truncation_reason": response["truncation_reason"],
        "warnings": response["warnings"],
        "unsupported_semantics": response["unsupported_semantics"],
    })
}

fn render_context(text: &mut String, response: &Value) {
    if let Some(plan) = response["plan"].as_array() {
        let plan = plan
            .iter()
            .map(|step| {
                format!(
                    "{}={}",
                    step["operation"].as_str().unwrap_or("?"),
                    step["candidate_count"]
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        if !plan.is_empty() {
            let _ = writeln!(text, "plan: {plan}");
        }
    }
    let evidence = response["evidence"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    if let Some(warnings) = response["warnings"].as_array() {
        let flows: Vec<&str> = warnings
            .iter()
            .filter_map(Value::as_str)
            .filter_map(|w| w.strip_prefix("flow_path: "))
            .collect();
        if !flows.is_empty() {
            let _ = writeln!(text, "flow:");
            for flow in flows {
                let _ = writeln!(text, "- {flow}");
            }
        }
        let boundaries: Vec<&str> = warnings
            .iter()
            .filter_map(Value::as_str)
            .filter_map(|w| w.strip_prefix("dynamic_boundary: "))
            .collect();
        if !boundaries.is_empty() {
            let _ = writeln!(text, "dynamic_boundaries:");
            for boundary in boundaries {
                let _ = writeln!(text, "- {boundary}");
            }
        }
    }
    if evidence.is_empty() {
        let _ = writeln!(text, "evidence: none");
        return;
    }
    let _ = writeln!(text, "evidence:");
    for item in evidence {
        let _ = writeln!(
            text,
            "- {} | reason={}",
            symbol_text(&item["symbol"]),
            item["reason"].as_str().unwrap_or("?"),
        );
        if item["relationship"].is_object() {
            let relationship = &item["relationship"];
            let provenance = &relationship["provenance"];
            let _ = writeln!(
                text,
                "  relationship: {} {}/{} -> {} | {}:{}",
                relationship["relationship_kind"].as_str().unwrap_or("?"),
                relationship["resolution_kind"].as_str().unwrap_or("?"),
                relationship["confidence"].as_str().unwrap_or("?"),
                symbol_text(&relationship["target"]),
                provenance["path"].as_str().unwrap_or("?"),
                span_text(&provenance["span"]),
            );
        }
        let snippet = &item["snippet"];
        let _ = writeln!(
            text,
            "  source lines {}-{}{}:",
            snippet["start_line"],
            snippet["end_line"],
            if snippet["truncated"].as_bool() == Some(true) {
                " (truncated)"
            } else {
                ""
            },
        );
        if let Some(source) = snippet["text"].as_str() {
            let _ = writeln!(
                text,
                "{}",
                number_source_lines(snippet["start_line"].as_u64(), source)
            );
        }
    }
}

/// Prefixes each snippet line with its file line number (`  12| code`) so agents cite the
/// real line instead of counting from the `source lines A-B` header. Unnumbered when the
/// snippet carries no start line.
fn number_source_lines(start_line: Option<u64>, source: &str) -> String {
    let Some(start) = start_line else {
        return source.to_owned();
    };
    let count = source.lines().count() as u64;
    let width = (start + count.saturating_sub(1)).to_string().len();
    source
        .lines()
        .zip(start..)
        .map(|(line, number)| format!("{number:>width$}| {line}"))
        .collect::<Vec<_>>()
        .join("\n")
}

fn render_relationships(text: &mut String, response: &Value) {
    let results = response["results"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    // Ambiguous bare names answer per candidate definition; surface the
    // per-definition totals up front so agents count per definition
    // instead of summing across same-named types (vendored duplicates).
    let ambiguous_totals: Vec<&str> = response["warnings"]
        .as_array()
        .map(|ws| {
            ws.iter()
                .filter_map(Value::as_str)
                .filter(|w| w.starts_with("ambiguous_candidate:"))
                .collect()
        })
        .unwrap_or_default();
    if !ambiguous_totals.is_empty() {
        let _ = writeln!(
            text,
            "per-definition totals: {}",
            ambiguous_totals.join("; ")
        );
    }
    if results.is_empty() {
        let _ = writeln!(text, "relationships: none");
        return;
    }
    let _ = writeln!(text, "relationships:");
    for result in results {
        let provenance = &result["provenance"];
        let kind = result["relationship_kind"].as_str().unwrap_or("?");
        let direction = result["direction"].as_str().unwrap_or("?");
        let source = result["source"]["qualified_name"].as_str().unwrap_or("?");
        let target = result["target"]["qualified_name"].as_str().unwrap_or("?");
        let target_path = result["target"]["path"].as_str().unwrap_or("?");
        let line = &result["provenance"]["span"]["start_line"];
        // Additive role-explicit citation sentence for call edges: the
        // observed failure mode is agents reversing bare "A -> B" arrows
        // when restating caller/callee relations. The arrow is retained so
        // every prior citation affordance stays in the payload.
        let resolution = result["resolution_kind"].as_str().unwrap_or("?");
        let confidence = result["confidence"].as_str().unwrap_or("?");
        let sentence = if kind == "calls" && direction == "incoming" {
            format!("{target} is called from {source} at line {line} ({resolution}/{confidence})")
        } else if kind == "calls" {
            format!("{source} calls {target} at line {line} ({resolution}/{confidence})")
        } else {
            String::new()
        };
        let _ = writeln!(
            text,
            "- {} {} depth={} {}/{} | {} -> {} [defines: {}] | {} | {}:{}",
            kind,
            direction,
            result["depth"],
            result["resolution_kind"].as_str().unwrap_or("?"),
            result["confidence"].as_str().unwrap_or("?"),
            source,
            target,
            target_path,
            sentence,
            provenance["path"].as_str().unwrap_or("?"),
            span_text(&provenance["span"]),
        );
    }
}

fn render_impact(text: &mut String, response: &Value) {
    let results = response["results"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    if results.is_empty() {
        let _ = writeln!(
            text,
            "impact: none (code_impact tracks callable callers/dispatch; for class or interface dependents and constructors, use code_relationships with kind='references' or kind='implementations')"
        );
        return;
    }
    let _ = writeln!(text, "impact:");
    for result in results {
        let _ = writeln!(
            text,
            "- {} depth={} {}{} | {} <- {} | {}",
            result["impact_kind"].as_str().unwrap_or("?"),
            result["depth"],
            result["classification"].as_str().unwrap_or("?"),
            result["test_classification"]
                .as_str()
                .map(|value| format!("/{value}"))
                .unwrap_or_default(),
            symbol_text(&result["affected"]),
            symbol_text(&result["cause"]),
            result["explanation"].as_str().unwrap_or("?"),
        );
        for hop in result["hops"].as_array().map(Vec::as_slice).unwrap_or(&[]) {
            let provenance = &hop["provenance"];
            let _ = writeln!(
                text,
                "  hop: {} {}/{} | {} -> {} | {}:{}",
                hop["relationship_kind"].as_str().unwrap_or("?"),
                hop["resolution_kind"].as_str().unwrap_or("?"),
                hop["confidence"].as_str().unwrap_or("?"),
                hop["source"]["qualified_name"].as_str().unwrap_or("?"),
                hop["target"]["qualified_name"].as_str().unwrap_or("?"),
                provenance["path"].as_str().unwrap_or("?"),
                span_text(&provenance["span"]),
            );
        }
    }
}

fn render_tests(text: &mut String, response: &Value) {
    let results = response["results"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    if results.is_empty() {
        let _ = writeln!(text, "tests: none");
        return;
    }
    let _ = writeln!(text, "tests:");
    for result in results {
        let provenance = &result["provenance"];
        let _ = writeln!(
            text,
            "- {} {}/{} {} | {} -> {} | {}:{}",
            result["evidence_kind"].as_str().unwrap_or("?"),
            result["resolution_kind"].as_str().unwrap_or("?"),
            result["confidence"].as_str().unwrap_or("?"),
            result["classification"].as_str().unwrap_or("?"),
            symbol_text(&result["test"]),
            symbol_text(&result["target"]),
            provenance["path"].as_str().unwrap_or("?"),
            span_text(&provenance["span"]),
        );
    }
}

fn render_response_tail(text: &mut String, response: &Value) {
    if response["truncated"].as_bool() == Some(true) {
        // Explicit truncation accounting (#645): state how many of the
        // total matched results are shown so the agent can resize limit
        // instead of counting a truncated window.
        let _ = writeln!(
            text,
            "TRUNCATED showing={} of {} omitted={} reason={}",
            response["result_count"],
            response["result_count"].as_u64().unwrap_or(0)
                + response["omitted_count"].as_u64().unwrap_or(0),
            response["omitted_count"],
            response["truncation_reason"].as_str().unwrap_or("unknown"),
        );
    }
    render_string_list(text, "warnings", &response["warnings"]);
    render_string_list(text, "unsupported", &response["unsupported_semantics"]);
}

fn render_string_list(text: &mut String, label: &str, values: &Value) {
    let Some(values) = values.as_array() else {
        return;
    };
    let values = values
        .iter()
        .filter_map(Value::as_str)
        .collect::<Vec<_>>()
        .join(", ");
    if !values.is_empty() {
        let _ = writeln!(text, "{label}: {values}");
    }
}

fn symbol_text(symbol: &Value) -> String {
    let qualified_name = symbol["qualified_name"].as_str().unwrap_or("?");
    let kind = symbol["kind"].as_str();
    let signature = symbol["signature"].as_str();
    let path = symbol["path"].as_str().unwrap_or("?");
    let mut text = qualified_name.to_owned();
    if let Some(kind) = kind {
        let _ = write!(text, " [{kind}]");
    }
    if let Some(signature) = signature {
        let _ = write!(text, " | {signature}");
    }
    if let Some(match_reason) = symbol["match_reason"].as_str() {
        let _ = write!(text, " | match={match_reason}");
    }
    let _ = write!(text, " | {path}:{}", span_text(&symbol["span"]));
    text
}

fn span_text(span: &Value) -> String {
    format!(
        "{}:{}-{}:{}",
        span["start_line"], span["start_column"], span["end_line"], span["end_column"]
    )
}

fn tool_error(code: &str, message: &str, retryable: bool) -> Value {
    let structured = json!({
        "schema_version": SCHEMA_VERSION,
        "error": { "code": code, "message": message, "retryable": retryable }
    });
    json!({
        "content": [{ "type": "text", "text": structured.to_string() }],
        "structuredContent": structured,
        "isError": true
    })
}

/// Renders a retrieval failure for a tool result. Index-state failures carry a
/// concrete reindex command so callers can recover without guessing.
fn retrieval_tool_error_with_options(
    error: &RetrievalError,
    repository: &std::path::Path,
    state_dir: Option<&PathBuf>,
    query_options: QueryOptions,
) -> Value {
    if query_options.allow_stale && matches!(error, RetrievalError::MissingIndex) {
        let message = "Index build started in background for this repository. Use Read/Grep for this turn and retry symbolgraph-mcp shortly.";
        let structured = json!({
            "schema_version": SCHEMA_VERSION,
            "status": "indexing_in_background",
            "code": "missing_index",
            "retryable": true,
            "message": message
        });
        return json!({
            "content": [{ "type": "text", "text": message }],
            "structuredContent": structured,
            "isError": false
        });
    }
    let (code, retryable) = retrieval_error_code(error);
    let remediation = state_dir.and_then(|dir| error.reindex_remediation(repository, dir));
    let mut message = match remediation {
        Some(remedy) => format!("{}; {}", error, remedy),
        None => error.to_string(),
    };
    if matches!(
        error,
        RetrievalError::MissingIndex | RetrievalError::StaleIndex
    ) {
        message.push_str(
            "; the server refreshes/builds the index automatically in the background — retry shortly",
        );
    }
    tool_error(code, &message, retryable)
}

fn retrieval_error_code(error: &RetrievalError) -> (&'static str, bool) {
    match error {
        RetrievalError::InvalidRepository => ("unknown_repository", false),
        RetrievalError::AmbiguousSymbol => ("ambiguous_symbol", false),
        RetrievalError::InvalidQuery | RetrievalError::InvalidStateDirectory => {
            ("invalid_request", false)
        }
        RetrievalError::ResponseBudgetTooSmall => ("response_budget_too_small", false),
        RetrievalError::UnsupportedRelationshipDepth(_) => ("unsupported_semantics", false),
        RetrievalError::SemanticWorkerUnavailable
        | RetrievalError::SemanticWorkerProtocol
        | RetrievalError::Semantic(_) => ("unsupported_semantics", false),
        RetrievalError::SemanticWorkerTimeout | RetrievalError::RequestTimeout => ("timeout", true),
        RetrievalError::RequestCancelled => ("cancelled", true),
        RetrievalError::MissingIndex => ("missing_index", true),
        RetrievalError::StaleIndex => ("stale_index", true),
        RetrievalError::WriterLockConflict => ("writer_lock_conflict", true),
        RetrievalError::CorruptManifest | RetrievalError::Engine(_) => ("corrupt_index", true),
        RetrievalError::IndexMigrationRequired => ("index_migration_required", false),
        RetrievalError::IndexLimitExceeded { .. } => ("index_limit_exceeded", false),
        _ => ("invalid_request", false),
    }
}

fn rpc_result(id: Value, result: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "result": result })
}

fn initialize_response(id: Value, request: &Value) -> Value {
    let requested = request
        .pointer("/params/protocolVersion")
        .and_then(Value::as_str);
    let Some(requested) = requested else {
        return rpc_error(id, -32602, "missing protocol version");
    };
    if !SUPPORTED_PROTOCOL_VERSIONS.contains(&requested) {
        return json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {
                "code": -32022,
                "message": "unsupported protocol version",
                "data": {
                    "supported": SUPPORTED_PROTOCOL_VERSIONS,
                    "requested": requested
                }
            }
        });
    }
    rpc_result(
        id,
        json!({
            "protocolVersion": requested,
            "capabilities": { "tools": { "listChanged": false } },
            "instructions": SERVER_INSTRUCTIONS,
            "serverInfo": { "name": "symbolgraph-mcp", "version": env!("CARGO_PKG_VERSION") }
        }),
    )
}

fn rpc_error(id: Value, code: i32, message: &str) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } })
}

fn write_message(writer: &mut impl Write, message: Value) -> io::Result<()> {
    serde_json::to_writer(&mut *writer, &message)?;
    writer.write_all(b"\n")?;
    writer.flush()
}

fn write_shared_message(writer: &SharedWriter, message: Value) -> io::Result<()> {
    let mut writer = writer
        .lock()
        .map_err(|_| io::Error::other("stdout lock poisoned"))?;
    write_message(&mut *writer, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dispatch_impact_is_described_only_under_the_profile() {
        let impact = |profile: &RetrievalProfile| {
            tool_definitions(profile)
                .into_iter()
                .find(|tool| tool["name"] == "code_impact")
                .expect("code_impact")["description"]
                .as_str()
                .unwrap()
                .to_owned()
        };
        let mut profile = RetrievalProfile::baseline();
        profile.id = "dispatch".to_owned();
        profile.dispatch_impact = true;
        assert!(impact(&profile).contains("possible_dispatch_caller"));
        assert!(!impact(&RetrievalProfile::baseline()).contains("possible_dispatch_caller"));
        assert!(impact(&RetrievalProfile::shipped_default()).contains("possible_dispatch_caller"));
    }

    #[test]
    fn mcp_tool_schemas_never_expose_the_cli_explain_view() {
        // FR-015: explain is a CLI-only view.
        for profile in [RetrievalProfile::baseline()] {
            for tool in tool_definitions(&profile) {
                let schema = tool["inputSchema"].to_string();
                assert!(!schema.contains("explain"), "{}", tool["name"]);
            }
        }
    }

    #[test]
    fn baseline_tool_list_matches_product_manifest() {
        // The baseline list must agree with the checked-in manifest
        // (names, order, referenced request schemas).
        let manifest: Value =
            serde_json::from_str(include_str!("../../../contracts/product/mcp-tools.v1.json"))
                .expect("manifest");
        let listed = tool_definitions(&RetrievalProfile::baseline());
        let expected = manifest["tools"].as_array().expect("tools");
        assert_eq!(listed.len(), expected.len());
        let contracts =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../contracts/product");
        for (tool, entry) in listed.iter().zip(expected) {
            assert_eq!(tool["name"], entry["name"]);
            let schema_file = entry["input_schema"]["$ref"].as_str().expect("ref");
            let schema: Value = serde_json::from_str(
                &std::fs::read_to_string(contracts.join(schema_file)).expect("schema file"),
            )
            .expect("schema json");
            assert_eq!(tool["inputSchema"], schema, "{}", tool["name"]);
        }
    }

    fn temp_root(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "retrieval-protocol-{name}-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ))
    }

    async fn test_permit() -> Arc<tokio::sync::OwnedSemaphorePermit> {
        let semaphore = Arc::new(tokio::sync::Semaphore::new(1));
        Arc::new(semaphore.acquire_owned().await.expect("semaphore permit"))
    }

    #[tokio::test]
    async fn detached_refresh_builds_a_missing_index() {
        let root = temp_root("detached-build-missing");
        let repository = root.join("repository");
        let state_dir = root.join("state");
        std::fs::create_dir_all(&repository).expect("repository directory");
        std::fs::write(
            repository.join("widget.cs"),
            "namespace Synthetic; public sealed class Widget { public void Execute() { } }",
        )
        .expect("source");
        tokio::task::spawn_blocking({
            let repository = repository.clone();
            let state_dir = state_dir.clone();
            move || refresh_or_build_blocking(repository, state_dir, &RetrievalProfile::baseline())
        })
        .await
        .expect("detached pass task")
        .expect("detached pass succeeded");
        let status = repo_status(&StatusRequest {
            repository,
            state_dir,
        })
        .await
        .expect("status after detached build");
        assert!(status.ready, "the detached pass must leave a ready index");
    }

    #[tokio::test]
    async fn detached_refresh_updates_a_stale_index() {
        let (_root, repository, state_dir, _identity) = published_fixture("detached-stale").await;
        std::fs::write(
            repository.join("gadget.cs"),
            "namespace Synthetic; public sealed class Gadget { public void Run() { } }",
        )
        .expect("new source");
        tokio::task::spawn_blocking({
            let repository = repository.clone();
            let state_dir = state_dir.clone();
            move || refresh_or_build_blocking(repository, state_dir, &RetrievalProfile::baseline())
        })
        .await
        .expect("detached pass task")
        .expect("detached pass succeeded");
        let status = repo_status(&StatusRequest {
            repository,
            state_dir,
        })
        .await
        .expect("status after detached refresh");
        assert!(!status.stale, "the detached pass must clear staleness");
    }

    #[test]
    fn index_state_errors_are_retryable() {
        let (code, retryable) = retrieval_error_code(&RetrievalError::MissingIndex);
        assert_eq!(code, "missing_index");
        assert!(
            retryable,
            "missing_index must be retryable once builds are automatic"
        );
        let (code, retryable) = retrieval_error_code(&RetrievalError::StaleIndex);
        assert_eq!(code, "stale_index");
        assert!(
            retryable,
            "stale_index must be retryable once refreshes are automatic"
        );
    }

    #[test]
    fn index_limit_errors_are_not_reported_as_corruption() {
        let (code, retryable) = retrieval_error_code(&RetrievalError::IndexLimitExceeded {
            limit: "total_file_part_bytes",
            observed: 2,
            max: 1,
        });
        assert_eq!(code, "index_limit_exceeded");
        assert!(!retryable, "a capacity limit does not clear on retry");
    }

    /// Publishes a one-file repository; returns (root, repository, state dir, identity).
    async fn published_fixture(name: &str) -> (PathBuf, PathBuf, PathBuf, String) {
        let root = temp_root(name);
        let repository = root.join("repository");
        let state_dir = root.join("state");
        std::fs::create_dir_all(&repository).expect("repository directory");
        std::fs::write(
            repository.join("widget.cs"),
            "namespace Synthetic; public sealed class Widget { public void Execute() { } }",
        )
        .expect("source");
        let published = retrieval_core::publish_index(&retrieval_core::IndexRequest {
            repository: repository.clone(),
            state_dir: state_dir.clone(),
        })
        .await
        .expect("published generation");
        (
            root,
            repository,
            state_dir,
            published.index.repository_identity,
        )
    }

    async fn call_tool_for_test(
        name: &str,
        arguments: Value,
        repository: &PathBuf,
        state_dir: Option<&PathBuf>,
    ) -> Value {
        let params = json!({ "name": name, "arguments": arguments });
        call_tool(
            Some(&params),
            Some(repository),
            state_dir,
            &RetrievalProfile::baseline(),
            &RefreshGate::default(),
            test_permit().await,
        )
        .await
    }

    fn find_arguments(repository: Value, query: &str) -> Value {
        json!({
            "schema_version": 1,
            "repository": repository,
            "query": query,
            "limit": 5,
            "max_bytes": 8192,
            "timeout_ms": 5000
        })
    }

    #[tokio::test]
    async fn code_find_accepts_repository_identity_hash_as_bound_repository() {
        let (root, repository, state_dir, identity) = published_fixture("identity").await;
        let response = call_tool_for_test(
            "code_find",
            find_arguments(json!(identity), "Widget"),
            &repository,
            Some(&state_dir),
        )
        .await;
        assert_eq!(response["isError"], false, "{response}");
        assert!(
            response["structuredContent"]["results"]
                .as_array()
                .expect("results")
                .iter()
                .any(|result| { result["qualified_name"] == "Synthetic.Widget" }),
            "identity-hash repository argument must resolve to the bound repository"
        );
        let response = call_tool_for_test(
            "code_find",
            find_arguments(json!("definitely/not/a/repository"), "Widget"),
            &repository,
            Some(&state_dir),
        )
        .await;
        assert_eq!(response["isError"], true);
        let text = response["content"][0]["text"].as_str().unwrap();
        assert!(
            text.contains("unknown_repository"),
            "plausible non-existent paths must still fail loudly"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn identity_hash_that_does_not_match_the_bound_repository_is_rejected() {
        let (root, repository, state_dir, _identity) = published_fixture("mismatch").await;
        let wrong = "0".repeat(64);
        let response = call_tool_for_test(
            "code_find",
            find_arguments(json!(wrong), "Widget"),
            &repository,
            Some(&state_dir),
        )
        .await;
        assert_eq!(response["isError"], true, "{response}");
        assert_eq!(
            response["structuredContent"]["error"]["code"],
            "unknown_repository"
        );
        for repo in [json!(wrong), json!("definitely/not/a/repository")] {
            let status = call_tool_for_test(
                "repo_status",
                json!({ "schema_version": 1, "repo": repo, "timeout_ms": 5000 }),
                &repository,
                Some(&state_dir),
            )
            .await;
            assert_eq!(status["isError"], true, "{status}");
            assert_eq!(
                status["structuredContent"]["error"]["code"],
                "unknown_repository"
            );
        }
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn stale_index_converges_through_the_background_refresh() {
        let (root, repository, state_dir, identity) = published_fixture("hash-refresh").await;
        std::fs::write(
            repository.join("gadget.cs"),
            "namespace Synthetic; public sealed class Gadget { }",
        )
        .expect("edited source");
        let deadline = Instant::now() + Duration::from_secs(60);
        let mut saw_fresh_answer = false;
        while Instant::now() < deadline {
            let response = call_tool_for_test(
                "code_find",
                find_arguments(json!(identity), "Gadget"),
                &repository,
                Some(&state_dir),
            )
            .await;
            if response["isError"] == true {
                assert_eq!(
                    response["structuredContent"]["error"]["code"], "stale_index",
                    "a stale index must fail fast with stale_index: {response}"
                );
            } else if response["structuredContent"]["results"]
                .as_array()
                .is_some_and(|results| {
                    results
                        .iter()
                        .any(|result| result["qualified_name"] == "Synthetic.Gadget")
                })
            {
                saw_fresh_answer = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        assert!(
            saw_fresh_answer,
            "the background refresh must make the edited source queryable"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn stale_index_is_reported_without_refreshing_inline() {
        let (root, repository, state_dir, _identity) = published_fixture("stale-fast").await;
        std::fs::write(
            repository.join("gadget.cs"),
            "namespace Synthetic; public sealed class Gadget { }",
        )
        .expect("edited source");
        let gate = RefreshGate::default();
        let warning = gate
            .refresh_if_due(&repository, &state_dir, test_permit().await)
            .await;
        assert!(
            warning
                .as_deref()
                .is_some_and(|text| text.starts_with("index_stale: ")),
            "an inline refresh would have succeeded silently: {warning:?}"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn identity_hash_match_ignores_hex_case() {
        let (root, repository, state_dir, identity) = published_fixture("hash-case").await;
        let response = call_tool_for_test(
            "code_find",
            find_arguments(json!(identity.to_uppercase()), "Widget"),
            &repository,
            Some(&state_dir),
        )
        .await;
        assert_eq!(response["isError"], false, "{response}");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn identity_hash_cannot_be_verified_without_a_state_directory() {
        let (root, repository, _state_dir, identity) = published_fixture("no-state").await;
        let response = call_tool_for_test(
            "code_find",
            find_arguments(json!(identity), "Widget"),
            &repository,
            None,
        )
        .await;
        assert_eq!(response["isError"], true, "{response}");
        assert_eq!(
            response["structuredContent"]["error"]["code"],
            "unknown_repository"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    fn files_under(dir: &Path) -> Vec<PathBuf> {
        let mut files = Vec::new();
        let mut pending = vec![dir.to_path_buf()];
        while let Some(current) = pending.pop() {
            for entry in std::fs::read_dir(&current).expect("state directory") {
                let path = entry.expect("state entry").path();
                if path.is_dir() {
                    pending.push(path);
                } else {
                    files.push(path);
                }
            }
        }
        files.sort();
        files
    }

    fn state_snapshot(dir: &Path) -> Vec<(PathBuf, Vec<u8>)> {
        files_under(dir)
            .into_iter()
            .map(|path| {
                let bytes = std::fs::read(&path).expect("state file");
                (path, bytes)
            })
            .collect()
    }

    #[tokio::test]
    async fn stale_extractor_index_is_reported_not_rebuilt_by_a_query() {
        let (root, repository, state_dir, _identity) = published_fixture("migration").await;
        for path in manifest_paths(&state_dir) {
            let mut manifest: Value =
                serde_json::from_slice(&std::fs::read(&path).expect("manifest")).expect("json");
            manifest["extractor_versions"] = json!(["tokensave-csharp-tree-sitter@older"]);
            std::fs::write(&path, serde_json::to_vec_pretty(&manifest).expect("bytes"))
                .expect("tampered manifest");
        }
        std::fs::write(
            repository.join("gadget.cs"),
            "namespace Synthetic; public sealed class Gadget { }",
        )
        .expect("edited source");
        let before = state_snapshot(&state_dir);
        let response = call_tool_for_test(
            "code_find",
            json!({
                "schema_version": 1,
                "query": "Widget",
                "limit": 5,
                "max_bytes": 8192,
                "timeout_ms": 5000
            }),
            &repository,
            Some(&state_dir),
        )
        .await;
        assert_eq!(response["isError"], true, "{response}");
        assert_eq!(
            response["structuredContent"]["error"]["code"],
            "index_migration_required"
        );
        assert_eq!(
            state_snapshot(&state_dir),
            before,
            "a query must not rebuild the index inside its deadline"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    fn manifest_paths(dir: &Path) -> Vec<PathBuf> {
        files_under(dir)
            .into_iter()
            .filter(|path| path.file_name().is_some_and(|name| name == "manifest.json"))
            .collect()
    }

    #[tokio::test]
    async fn failed_refresh_is_reported_on_every_answer_inside_the_interval() {
        let (root, repository, state_dir, _identity) = published_fixture("refresh-warning").await;
        let manifests = manifest_paths(&state_dir);
        let intact: Vec<Vec<u8>> = manifests
            .iter()
            .map(|path| std::fs::read(path).expect("manifest"))
            .collect();
        for path in &manifests {
            std::fs::write(path, b"not json").expect("corrupt manifest");
        }
        let gate = RefreshGate::default();
        let first = gate
            .refresh_if_due(&repository, &state_dir, test_permit().await)
            .await;
        assert!(
            first
                .as_deref()
                .is_some_and(|text| text.starts_with("index_refresh_failed: ")),
            "{first:?}"
        );
        // Repair the index. A retry inside the interval would now succeed and clear the warning.
        for (path, bytes) in manifests.iter().zip(&intact) {
            std::fs::write(path, bytes).expect("restore manifest");
        }
        let repeated = gate
            .refresh_if_due(&repository, &state_dir, test_permit().await)
            .await;
        assert_eq!(
            repeated, first,
            "the failure is reported again without retrying the refresh"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn refresh_abandoned_by_the_request_deadline_is_reported_inside_the_interval() {
        let (root, repository, state_dir, _identity) = published_fixture("refresh-abandoned").await;
        let gate = RefreshGate::default();
        // Poll the refresh once, then drop it, as serve_stdio does when the request deadline
        // passes first. The refresh never reports back.
        let mut refresh =
            Box::pin(gate.refresh_if_due(&repository, &state_dir, test_permit().await));
        std::future::poll_fn(|cx| {
            let _ = std::future::Future::poll(refresh.as_mut(), cx);
            std::task::Poll::Ready(())
        })
        .await;
        drop(refresh);
        let later = gate
            .refresh_if_due(&repository, &state_dir, test_permit().await)
            .await;
        assert_eq!(later.as_deref(), Some(REFRESH_INCOMPLETE), "{later:?}");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn refresh_warning_is_added_to_query_answers_only() {
        let warning = Some("index_refresh_failed: stale".to_owned());
        let answer = tool_success("code_find", json!({ "results": [], "warnings": [] }));
        let warned = with_refresh_warning("code_find", answer, warning.clone());
        assert_eq!(
            warned["structuredContent"]["warnings"],
            json!(["index_refresh_failed: stale"])
        );
        assert!(
            warned["content"][0]["text"]
                .as_str()
                .is_some_and(|text| text.contains("index_refresh_failed: stale")),
            "{warned}"
        );

        let status = tool_success("repo_status", json!({ "schema_version": 1 }));
        assert_eq!(
            with_refresh_warning("repo_status", status.clone(), warning.clone()),
            status,
            "repo_status has no warnings field"
        );
        let error = tool_error("stale_index", "stale", false);
        assert_eq!(
            with_refresh_warning("code_find", error.clone(), warning),
            error,
            "errors carry no warnings"
        );
    }

    #[tokio::test]
    async fn request_deadline_comes_only_from_a_timeout_between_1_and_120000_ms() {
        let request = |timeout: Value| json!({ "arguments": { "timeout_ms": timeout } });
        assert!(request_deadline(Some(&request(json!(1)))).is_some());
        assert!(request_deadline(Some(&request(json!(120_000)))).is_some());
        assert!(request_deadline(Some(&request(json!(0)))).is_none());
        assert!(request_deadline(Some(&request(json!(120_001)))).is_none());
        assert!(request_deadline(Some(&request(json!("1000")))).is_none());
        assert!(request_deadline(Some(&json!({ "arguments": {} }))).is_some());
        assert!(request_deadline(None).is_some());
    }

    #[tokio::test]
    async fn tool_handlers_reject_timeouts_outside_the_supported_range() {
        let (root, repository, state_dir, _identity) = published_fixture("timeout-range").await;
        for timeout in [json!(0), json!(120_001)] {
            let find = call_tool_for_test(
                "code_find",
                json!({
                    "schema_version": 1,
                    "query": "Widget",
                    "limit": 5,
                    "max_bytes": 8192,
                    "timeout_ms": timeout
                }),
                &repository,
                Some(&state_dir),
            )
            .await;
            assert_eq!(
                find["structuredContent"]["error"]["code"], "invalid_request",
                "{find}"
            );
            let status = call_tool_for_test(
                "repo_status",
                json!({ "schema_version": 1, "timeout_ms": timeout }),
                &repository,
                Some(&state_dir),
            )
            .await;
            assert_eq!(
                status["structuredContent"]["error"]["code"], "invalid_request",
                "{status}"
            );
        }
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn pending_tool_queue_has_a_fixed_upper_bound() {
        assert!(!pending_queue_full(MAX_PENDING_TOOL_CALLS - 1));
        assert!(pending_queue_full(MAX_PENDING_TOOL_CALLS));
    }

    #[test]
    fn schema_version_accepts_numeric_and_string_one_identically() {
        let cases: Vec<(&str, Value)> = vec![
            (
                "code_find",
                json!({"query": "x", "limit": 1, "max_bytes": 1, "timeout_ms": 1000}),
            ),
            (
                "code_context",
                json!({"question": "x", "limit": 1, "max_bytes": 1, "timeout_ms": 1000}),
            ),
            (
                "code_impact",
                json!({"symbol": "x", "depth": 1, "limit": 1, "max_bytes": 1, "timeout_ms": 1000}),
            ),
            (
                "code_relationships",
                json!({"symbol": "x", "kind": "callers", "direction": "incoming", "depth": 1, "limit": 1, "max_bytes": 1, "timeout_ms": 1000}),
            ),
            (
                "code_tests",
                json!({"symbol": "x", "limit": 1, "max_bytes": 1, "timeout_ms": 1000}),
            ),
            ("repo_status", json!({"timeout_ms": 1000})),
        ];
        for (tool, mut arguments) in cases {
            let decode = |arguments: Value| -> u32 {
                match tool {
                    "code_find" => {
                        serde_json::from_value::<FindArguments>(arguments)
                            .unwrap()
                            .schema_version
                    }
                    "code_context" => {
                        serde_json::from_value::<ContextArguments>(arguments)
                            .unwrap()
                            .schema_version
                    }
                    "code_impact" => {
                        serde_json::from_value::<ImpactArguments>(arguments)
                            .unwrap()
                            .schema_version
                    }
                    "code_relationships" => {
                        serde_json::from_value::<RelationshipArguments>(arguments)
                            .unwrap()
                            .schema_version
                    }
                    "code_tests" => {
                        serde_json::from_value::<TestsArguments>(arguments)
                            .unwrap()
                            .schema_version
                    }
                    _ => {
                        serde_json::from_value::<StatusArguments>(arguments)
                            .unwrap()
                            .schema_version
                    }
                }
            };
            arguments["schema_version"] = json!(1);
            let numeric = decode(arguments.clone());
            arguments["schema_version"] = json!("1");
            assert_eq!(numeric, decode(arguments), "{tool}");
            assert_eq!(numeric, 1, "{tool}");
        }
    }

    #[test]
    fn schema_version_defaults_to_one_when_omitted() {
        let cases: Vec<(&str, Value)> = vec![
            (
                "code_find",
                json!({"query": "x", "limit": 1, "max_bytes": 1, "timeout_ms": 1000}),
            ),
            (
                "code_context",
                json!({"question": "x", "limit": 1, "max_bytes": 1, "timeout_ms": 1000}),
            ),
            (
                "code_impact",
                json!({"symbol": "x", "depth": 1, "limit": 1, "max_bytes": 1, "timeout_ms": 1000}),
            ),
            (
                "code_relationships",
                json!({"symbol": "x", "kind": "callers", "direction": "incoming", "depth": 1, "limit": 1, "max_bytes": 1, "timeout_ms": 1000}),
            ),
            (
                "code_tests",
                json!({"symbol": "x", "limit": 1, "max_bytes": 1, "timeout_ms": 1000}),
            ),
            ("repo_status", json!({"timeout_ms": 1000})),
        ];
        for (tool, arguments) in cases {
            let sv = match tool {
                "code_find" => {
                    serde_json::from_value::<FindArguments>(arguments)
                        .unwrap()
                        .schema_version
                }
                "code_context" => {
                    serde_json::from_value::<ContextArguments>(arguments)
                        .unwrap()
                        .schema_version
                }
                "code_impact" => {
                    serde_json::from_value::<ImpactArguments>(arguments)
                        .unwrap()
                        .schema_version
                }
                "code_relationships" => {
                    serde_json::from_value::<RelationshipArguments>(arguments)
                        .unwrap()
                        .schema_version
                }
                "code_tests" => {
                    serde_json::from_value::<TestsArguments>(arguments)
                        .unwrap()
                        .schema_version
                }
                _ => {
                    serde_json::from_value::<StatusArguments>(arguments)
                        .unwrap()
                        .schema_version
                }
            };
            assert_eq!(sv, 1, "{tool} must default schema_version to 1");
        }
    }

    #[test]
    fn schema_version_rejects_malformed_and_coerced_values() {
        for bad in [
            json!("one"),
            json!("01"),
            json!("+1"),
            json!(1.5),
            json!(true),
            json!(false),
            json!(null),
            json!([1]),
            json!({"v": 1}),
        ] {
            let arguments = json!({
                "schema_version": bad,
                "query": "x",
                "limit": 1,
                "max_bytes": 1,
                "timeout_ms": 1000,
            });
            assert!(
                serde_json::from_value::<FindArguments>(arguments).is_err(),
                "{bad}"
            );
        }
    }

    #[test]
    fn agent_text_keeps_evidence_without_repeating_the_wire_contract() {
        let structured = json!({
            "schema_version": 2,
            "query_id": "query-hash",
            "index": {
                "repository_identity": "repository-hash",
                "generation": "generation-hash"
            },
            "plan": [{
                "stage": "candidate_selection",
                "operation": "code_find",
                "reason": "locate symbols",
                "candidate_count": 1
            }],
            "evidence": [{
                "symbol": {
                    "symbol_id": "symbol-hash",
                    "name": "Execute",
                    "qualified_name": "Synthetic.Widget.Execute",
                    "signature": "public void Execute()",
                    "kind": "method",
                    "path": "src/Widget.cs",
                    "span": {
                        "start_line": 10,
                        "start_column": 5,
                        "end_line": 12,
                        "end_column": 6
                    },
                    "language": "csharp",
                    "match_reason": "exact_name",
                    "score_components": {
                        "exact_name": 1000,
                        "qualified_name_suffix": 0,
                        "text_contains": 0
                    }
                },
                "reason": "symbol_match_for_question",
                "snippet": {
                    "start_line": 10,
                    "end_line": 12,
                    "text": "public void Execute() {}",
                    "truncated": false
                },
                "provenance": {
                    "path": "src/Widget.cs",
                    "span": {
                        "start_line": 10,
                        "start_column": 5,
                        "end_line": 12,
                        "end_column": 6
                    },
                    "extractor": "fixture"
                },
                "relationship": {
                    "relationship_kind": "calls",
                    "target": {
                        "symbol_id": "target-hash",
                        "qualified_name": "Synthetic.Target.Run",
                        "path": "src/Target.cs",
                        "span": {
                            "start_line": 20,
                            "start_column": 5,
                            "end_line": 22,
                            "end_column": 6
                        }
                    },
                    "resolution_kind": "compiler_resolved",
                    "confidence": "certain",
                    "provenance": {
                        "path": "src/Widget.cs",
                        "span": {
                            "start_line": 11,
                            "start_column": 9,
                            "end_line": 11,
                            "end_column": 20
                        },
                        "extractor": "fixture"
                    }
                }
            }],
            "result_count": 1,
            "omitted_count": 2,
            "truncated": true,
            "truncation_reason": "response_bytes",
            "timing": {
                "discovery_ms": 1,
                "extraction_ms": 0,
                "ranking_ms": 1,
                "serialization_ms": 0,
                "total_ms": 2
            },
            "warnings": ["fixture_warning"],
            "unsupported_semantics": []
        });

        let result = tool_success("code_context", structured.clone());
        let text = result["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("Synthetic.Widget.Execute [method]"));
        assert!(text.contains("plan: code_find=1"));
        assert!(text.contains("match=exact_name"));
        assert!(text.contains("reason=symbol_match_for_question"));
        assert!(text.contains("public void Execute() {}"));
        assert!(text.contains("src/Widget.cs:10:5-12:6"));
        assert!(text.contains("TRUNCATED showing=1 of 3 omitted=2 reason=response_bytes"));
        assert!(text.contains("warnings: fixture_warning"));
        assert!(!text.contains("symbol-hash"));
        assert!(text.contains("compiler_resolved/certain"));
        assert!(text.contains("src/Widget.cs:11:9-11:20"));
        assert!(!text.contains("score_components"));
        assert_eq!(result["structuredContent"], structured);
    }

    #[test]
    fn context_snippets_carry_file_line_numbers() {
        let response = json!({
            "plan": [],
            "evidence": [{
                "symbol": {"qualified_name": "A.B", "kind": "method", "path": "a.cs"},
                "reason": "symbol_match_for_question",
                "snippet": {
                    "start_line": 8,
                    "end_line": 11,
                    "text": "void B()\n{\n\n}",
                    "truncated": false
                }
            }]
        });
        let text = agent_text("code_context", &response);
        assert!(text.contains("  source lines 8-11:\n"), "{text}");
        assert!(
            text.contains("\n 8| void B()\n 9| {\n10| \n11| }"),
            "{text}"
        );
    }

    #[test]
    fn relationship_calls_render_role_explicit_citation_sentences() {
        let response = json!({
            "results": [
                {
                    "relationship_kind": "calls",
                    "direction": "incoming",
                    "depth": 1,
                    "resolution_kind": "syntax_resolved",
                    "confidence": "certain",
                    "source": {"qualified_name": "App.OnStartup"},
                    "target": {"qualified_name": "SupportBundleService.CreateBundle"},
                    "provenance": {
                        "path": "src/App.xaml.cs",
                        "span": {"start_line": 164, "start_column": 38, "end_line": 164, "end_column": 38}
                    }
                },
                {
                    "relationship_kind": "calls",
                    "direction": "outgoing",
                    "depth": 1,
                    "resolution_kind": "syntax_resolved",
                    "confidence": "certain",
                    "source": {"qualified_name": "CreateSupportBundle"},
                    "target": {"qualified_name": "SupportBundleService.CreateBundle"},
                    "provenance": {
                        "path": "src/MainWindowViewModel.cs",
                        "span": {"start_line": 1263, "start_column": 1, "end_line": 1263, "end_column": 1}
                    }
                },
                {
                    "relationship_kind": "implementations",
                    "direction": "incoming",
                    "depth": 1,
                    "resolution_kind": "syntax_resolved",
                    "confidence": "certain",
                    "source": {"qualified_name": "Impl"},
                    "target": {"qualified_name": "Trait"},
                    "provenance": {
                        "path": "src/lib.rs",
                        "span": {"start_line": 7, "start_column": 1, "end_line": 7, "end_column": 1}
                    }
                }
            ]
        });
        let mut text = String::new();
        render_relationships(&mut text, &response);
        assert!(text.contains("App.OnStartup -> SupportBundleService.CreateBundle"));
        assert!(text.contains(
            "SupportBundleService.CreateBundle is called from App.OnStartup at line 164"
        ));
        assert!(text
            .contains("CreateSupportBundle calls SupportBundleService.CreateBundle at line 1263"));
        assert!(text.contains("Impl -> Trait"));
        assert!(!text.contains("is called from Impl"));
    }

    #[test]
    fn call_citation_sentences_name_resolution_kind_and_confidence() {
        let call = |direction: &str, resolution: &str, confidence: &str| {
            json!({
                "relationship_kind": "calls",
                "direction": direction,
                "depth": 1,
                "resolution_kind": resolution,
                "confidence": confidence,
                "source": {"qualified_name": "Caller.Run"},
                "target": {"qualified_name": "Callee.Execute"},
                "provenance": {
                    "path": "src/caller.cs",
                    "span": {"start_line": 12, "start_column": 1, "end_line": 12, "end_column": 1}
                }
            })
        };
        let response = json!({
            "results": [
                call("outgoing", "compiler_resolved", "likely"),
                call("incoming", "syntax_resolved", "unknown")
            ]
        });
        let mut text = String::new();
        render_relationships(&mut text, &response);
        assert!(
            text.contains("Caller.Run calls Callee.Execute at line 12 (compiler_resolved/likely)"),
            "{text}"
        );
        assert!(
            text.contains(
                "Callee.Execute is called from Caller.Run at line 12 (syntax_resolved/unknown)"
            ),
            "{text}"
        );
    }

    #[test]
    fn wrong_schema_versions_pass_deserialize_but_fail_validation() {
        for version in [0u32, 2] {
            let arguments = json!({
                "schema_version": version,
                "query": "x",
                "limit": 1,
                "max_bytes": 1,
                "timeout_ms": 1000,
            });
            let decoded: FindArguments = serde_json::from_value(arguments).unwrap();
            assert_eq!(decoded.schema_version, version);
            assert!(validate_request(version, 1, 1, 1000).is_some());
        }
        assert!(validate_request(SCHEMA_VERSION, 1, 1, 1000).is_none());
    }

    #[test]
    fn semantic_failures_map_to_unsupported_semantics_and_name_the_file() {
        use retrieval_core::semantic::SemanticError;
        let error = RetrievalError::Semantic(SemanticError::WeightsMismatch {
            file: "model.safetensors".to_owned(),
        });
        assert_eq!(
            retrieval_error_code(&error),
            ("unsupported_semantics", false)
        );
        assert!(error.to_string().contains("model.safetensors"), "{error}");
    }

    #[test]
    fn initialize_supports_2024_11_05_and_includes_instructions() {
        let req = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": "2024-11-05" }
        });
        let resp = initialize_response(json!(1), &req);
        assert_eq!(resp["result"]["protocolVersion"], "2024-11-05");
        let instructions = resp["result"]["instructions"].as_str().unwrap_or("");
        assert!(instructions.contains("code_context"), "{instructions}");
        assert!(instructions.contains("dirty_files"), "{instructions}");
    }

    #[test]
    fn tool_definitions_use_underscore_meta_and_full_read_only_annotations() {
        for tool in tool_definitions(&RetrievalProfile::shipped_default()) {
            assert!(
                tool.get("meta").is_none(),
                "must emit _meta not meta: {tool}"
            );
            assert!(tool.get("_meta").is_some(), "missing _meta: {tool}");
            let ann = &tool["annotations"];
            assert_eq!(ann["readOnlyHint"], true);
            assert_eq!(ann["destructiveHint"], false);
            assert_eq!(ann["idempotentHint"], true);
            assert_eq!(ann["openWorldHint"], false);
            if matches!(tool["name"].as_str(), Some("code_find" | "code_context")) {
                assert_eq!(tool["_meta"]["anthropic/alwaysLoad"], true);
            } else {
                assert!(tool["_meta"].get("anthropic/alwaysLoad").is_none());
            }
        }
    }

    #[test]
    fn repo_status_is_demoted_and_empty_impact_hints_references() {
        let defs = tool_definitions(&RetrievalProfile::shipped_default());
        let status = defs
            .iter()
            .find(|t| t["name"] == "repo_status")
            .expect("repo_status");
        assert!(status["description"]
            .as_str()
            .unwrap_or("")
            .contains("Skip for normal queries"));
        assert!(status["_meta"].get("anthropic/alwaysLoad").is_none());
        assert!(SERVER_INSTRUCTIONS.contains("Do NOT call `repo_status` before normal queries"));

        let mut text = String::new();
        render_impact(&mut text, &json!({ "results": [] }));
        assert!(text.contains("kind='references'"), "{text}");
    }

    #[test]
    fn request_deadline_defaults_when_omitted_and_rejects_invalid_explicit() {
        assert!(request_deadline(Some(&json!({ "arguments": { "query": "Widget" } }))).is_some());
        assert!(request_deadline(Some(&json!({ "arguments": { "timeout_ms": 0 } }))).is_none());
        assert!(request_deadline(Some(&json!({ "arguments": { "timeout_ms": "bad" } }))).is_none());
    }

    #[test]
    fn extract_first_root_path_decodes_existing_file_uri() {
        let root = temp_root("roots-uri");
        std::fs::create_dir_all(&root).expect("dir");
        let uri = format!("file://{}", root.to_string_lossy().replace(' ', "%20"));
        let msg = json!({ "jsonrpc": "2.0", "id": ROOTS_LIST_REQUEST_ID, "result": { "roots": [{ "uri": uri }] } });
        assert_eq!(extract_first_root_path(&msg), Some(root.clone()));
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn minimal_single_arg_calls_work_and_default_mode_serves_stale_with_banner() {
        let (root, repository, state_dir, _identity) = published_fixture("tier1-minimal").await;
        let find_min = call_tool_with_options(
            Some(&json!({ "name": "code_find", "arguments": { "query": "Widget" } })),
            Some(&repository),
            Some(&state_dir),
            &RetrievalProfile::shipped_default(),
            &RefreshGate::default(),
            test_permit().await,
            ServeOptions::default(),
        )
        .await;
        assert_eq!(find_min["isError"], false, "{find_min}");

        let ctx_min = call_tool_with_options(
            Some(
                &json!({ "name": "code_context", "arguments": { "question": "Where is Widget defined?" } }),
            ),
            Some(&repository),
            Some(&state_dir),
            &RetrievalProfile::shipped_default(),
            &RefreshGate::default(),
            test_permit().await,
            ServeOptions::default(),
        )
        .await;
        assert_eq!(ctx_min["isError"], false, "{ctx_min}");

        let rel_min = call_tool_with_options(
            Some(
                &json!({ "name": "code_relationships", "arguments": { "symbol": "Synthetic.Widget", "kind": "callers" } }),
            ),
            Some(&repository),
            Some(&state_dir),
            &RetrievalProfile::shipped_default(),
            &RefreshGate::default(),
            test_permit().await,
            ServeOptions::default(),
        )
        .await;
        assert_eq!(rel_min["isError"], false, "{rel_min}");

        let status_min = call_tool_with_options(
            Some(&json!({ "name": "repo_status", "arguments": {} })),
            Some(&repository),
            Some(&state_dir),
            &RetrievalProfile::shipped_default(),
            &RefreshGate::default(),
            test_permit().await,
            ServeOptions::default(),
        )
        .await;
        assert_eq!(status_min["isError"], false, "{status_min}");

        // Dirty the checkout: default mode must serve stale with isError=false and dirty_files banner.
        std::fs::write(
            repository.join("extra.cs"),
            "namespace Synthetic; public sealed class Extra { }",
        )
        .expect("extra source");
        let stale_served = call_tool_with_options(
            Some(&json!({ "name": "code_find", "arguments": { "query": "Widget" } })),
            Some(&repository),
            Some(&state_dir),
            &RetrievalProfile::shipped_default(),
            &RefreshGate::disabled(),
            test_permit().await,
            ServeOptions::default(),
        )
        .await;
        assert_eq!(stale_served["isError"], false, "{stale_served}");
        let text = stale_served["content"][0]["text"].as_str().unwrap_or("");
        assert!(text.starts_with("WARNING: index is stale"), "{text}");
        assert!(text.contains("extra.cs"), "{text}");

        // Strict mode must fail closed with isError=true and stale_index.
        let strict_stale = call_tool_with_options(
            Some(&json!({ "name": "code_find", "arguments": { "query": "Widget" } })),
            Some(&repository),
            Some(&state_dir),
            &RetrievalProfile::shipped_default(),
            &RefreshGate::disabled(),
            test_permit().await,
            ServeOptions { strict_index: true },
        )
        .await;
        assert_eq!(strict_stale["isError"], true, "{strict_stale}");
        assert_eq!(
            strict_stale["structuredContent"]["error"]["code"],
            "stale_index"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn default_mode_returns_non_error_guidance_on_missing_index() {
        let root = temp_root("tier1-missing");
        let repository = root.join("repository");
        let state_dir = root.join("state");
        std::fs::create_dir_all(&repository).expect("repo dir");
        std::fs::write(
            repository.join("widget.cs"),
            "namespace Synthetic; public sealed class Widget { }",
        )
        .expect("source");
        let resp = call_tool_with_options(
            Some(&json!({ "name": "code_find", "arguments": { "query": "Widget" } })),
            Some(&repository),
            Some(&state_dir),
            &RetrievalProfile::shipped_default(),
            &RefreshGate::default(),
            test_permit().await,
            ServeOptions::default(),
        )
        .await;
        assert_eq!(resp["isError"], false, "{resp}");
        assert_eq!(
            resp["structuredContent"]["status"],
            "indexing_in_background"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn shipped_default_tool_list_prioritizes_code_context_and_demotes_repo_status() {
        let defs = tool_definitions(&RetrievalProfile::shipped_default());
        let names: Vec<&str> = defs
            .iter()
            .map(|tool| tool["name"].as_str().expect("name"))
            .collect();
        assert_eq!(
            names,
            vec![
                "code_context",
                "code_find",
                "code_relationships",
                "code_impact",
                "code_tests",
                "repo_status",
            ]
        );
    }
}
