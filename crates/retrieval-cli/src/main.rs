use clap::{Args, Parser, Subcommand};
use retrieval_core::{
    context, context_persisted_with_profile, find, find_persisted_with_profile,
    impact_persisted_with_profile, publish_index_with_profile, related_tests,
    related_tests_persisted_with_profile, relationships, relationships_persisted_with_profile,
    repo_status, update_index, ContextDetail, ContextRequest, FindRequest, ImpactRequest,
    IndexRequest, RelationshipQueryKind, RelationshipsRequest, RetrievalError, RetrievalProfile,
    StatusRequest, TestsRequest, UpdateRequest,
};
use serde::Serialize;
use std::path::{Path, PathBuf};
use thiserror::Error;

const SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Parser)]
#[command(name = "symbolgraph", version, about = "Local-first code retrieval")]
struct Cli {
    /// Retrieval profile JSON (default: the built-in `default` profile).
    #[arg(long, global = true)]
    profile: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    Query(QueryArgs),
    Index(IndexArgs),
    Update(UpdateArgs),
    Status(StatusArgs),
    Serve(ServeArgs),
    #[command(hide = true)]
    Eval(EvalArgs),
}

#[derive(Debug, Args)]
struct IndexArgs {
    /// Repository to index.
    repo: PathBuf,
    #[arg(long)]
    state_dir: PathBuf,
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
struct UpdateArgs {
    /// Repository whose published index should be incrementally refreshed.
    repo: PathBuf,
    #[arg(long)]
    state_dir: PathBuf,
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
struct StatusArgs {
    /// Repository whose published index should be inspected.
    repo: PathBuf,
    #[arg(long)]
    state_dir: PathBuf,
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
struct EvalArgs {
    #[command(subcommand)]
    command: EvalCommand,
}

#[derive(Debug, Subcommand)]
enum EvalCommand {
    /// Ranked candidate windows for offline ranking checks (not agent-facing).
    Candidates(CandidatesArgs),
}

#[derive(Debug, Args)]
struct CandidatesArgs {
    #[arg(long)]
    repo: PathBuf,
    #[arg(long)]
    state_dir: PathBuf,
    #[arg(long)]
    requests: PathBuf,
    #[arg(long)]
    out: PathBuf,
    #[arg(long, default_value_t = retrieval_core::evaluation::DEFAULT_WINDOW)]
    window: usize,
}

#[derive(Debug, Args)]
struct ServeArgs {
    #[arg(long)]
    stdio: bool,
    #[arg(long)]
    repo: Option<PathBuf>,
    #[arg(long)]
    state_dir: Option<PathBuf>,
    /// Fail closed with isError=true on stale or missing indexes (evaluator/control mode).
    #[arg(long)]
    strict_index: bool,
}

#[derive(Debug, Args)]
struct QueryArgs {
    #[command(subcommand)]
    command: QueryCommand,
}

#[derive(Debug, Subcommand)]
enum QueryCommand {
    Find(FindArgs),
    Context(ContextArgs),
    Impact(ImpactArgs),
    Relationships(RelationshipsArgs),
    Tests(TestsArgs),
}

#[derive(Debug, Args)]
struct FindArgs {
    #[arg(long)]
    repo: PathBuf,
    #[arg(long)]
    query: String,
    #[arg(long, default_value_t = 20)]
    limit: usize,
    #[arg(long, default_value_t = 16_384)]
    max_bytes: usize,
    #[arg(long)]
    state_dir: Option<PathBuf>,
    #[arg(long)]
    json: bool,
    /// Print each candidate's tier, sources, and per-source ranks to stderr (CLI only).
    #[arg(long)]
    explain: bool,
}

#[derive(Debug, Args)]
struct ContextArgs {
    #[arg(long)]
    repo: PathBuf,
    #[arg(long)]
    question: String,
    #[arg(long, default_value_t = 10)]
    limit: usize,
    #[arg(long, default_value_t = 32_768)]
    max_bytes: usize,
    #[arg(long, default_value = "compact")]
    detail: String,
    #[arg(long)]
    state_dir: Option<PathBuf>,
    #[arg(long)]
    json: bool,
    /// Print each candidate's tier, sources, and per-source ranks to stderr (CLI only).
    #[arg(long)]
    explain: bool,
}

#[derive(Debug, Args)]
struct RelationshipsArgs {
    #[arg(long)]
    repo: PathBuf,
    #[arg(long)]
    symbol: String,
    #[arg(long, default_value = "callers")]
    kind: String,
    #[arg(long, default_value_t = 1)]
    depth: usize,
    #[arg(long, default_value_t = 20)]
    limit: usize,
    #[arg(long, default_value_t = 16_384)]
    max_bytes: usize,
    #[arg(long)]
    state_dir: Option<PathBuf>,
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
struct ImpactArgs {
    #[arg(long)]
    repo: PathBuf,
    #[arg(long)]
    symbol: String,
    #[arg(long, default_value_t = 1)]
    depth: usize,
    #[arg(long, default_value_t = 20)]
    limit: usize,
    #[arg(long, default_value_t = 16_384)]
    max_bytes: usize,
    #[arg(long)]
    state_dir: PathBuf,
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
struct TestsArgs {
    #[arg(long)]
    repo: PathBuf,
    #[arg(long)]
    symbol: String,
    #[arg(long, default_value_t = 20)]
    limit: usize,
    #[arg(long, default_value_t = 16_384)]
    max_bytes: usize,
    #[arg(long)]
    state_dir: Option<PathBuf>,
    #[arg(long)]
    json: bool,
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    let json = cli.json_requested();
    let remediation = cli.index_remediation_context();
    if let Err(error) = run(cli).await {
        if json {
            let mut response = error.response();
            if let Some((repo, state_dir)) = &remediation {
                if let Some(remedy) = error.reindex_remediation(repo, state_dir) {
                    response.error.message = format!("{}; {}", response.error.message, remedy);
                }
            }
            println!(
                "{}",
                serde_json::to_string(&response)
                    .expect("the fixed query error envelope must serialize")
            );
        } else {
            eprintln!("{error}");
        }
        std::process::exit(1);
    }
}

impl Cli {
    fn json_requested(&self) -> bool {
        match &self.command {
            Command::Query(QueryArgs {
                command: QueryCommand::Find(args),
            }) => args.json,
            Command::Query(QueryArgs {
                command: QueryCommand::Context(args),
            }) => args.json,
            Command::Query(QueryArgs {
                command: QueryCommand::Impact(args),
            }) => args.json,
            Command::Query(QueryArgs {
                command: QueryCommand::Relationships(args),
            }) => args.json,
            Command::Query(QueryArgs {
                command: QueryCommand::Tests(args),
            }) => args.json,
            Command::Index(args) => args.json,
            Command::Update(args) => args.json,
            Command::Status(args) => args.json,
            Command::Serve(_) | Command::Eval(_) => false,
        }
    }

    /// (repository, state_dir) for query subcommands that accept both, used to
    /// render a concrete reindex command on index-state errors.
    fn index_remediation_context(&self) -> Option<(PathBuf, PathBuf)> {
        let (repo, state_dir) = match &self.command {
            Command::Query(QueryArgs {
                command: QueryCommand::Find(args),
            }) => (&args.repo, args.state_dir.as_ref()?),
            Command::Query(QueryArgs {
                command: QueryCommand::Context(args),
            }) => (&args.repo, args.state_dir.as_ref()?),
            Command::Query(QueryArgs {
                command: QueryCommand::Impact(args),
            }) => (&args.repo, &args.state_dir),
            Command::Query(QueryArgs {
                command: QueryCommand::Relationships(args),
            }) => (&args.repo, args.state_dir.as_ref()?),
            Command::Query(QueryArgs {
                command: QueryCommand::Tests(args),
            }) => (&args.repo, args.state_dir.as_ref()?),
            _ => return None,
        };
        Some((repo.clone(), state_dir.clone()))
    }
}

#[derive(Debug, Error)]
enum CliError {
    #[error(transparent)]
    Retrieval(#[from] RetrievalError),
    #[error("unsupported relationship kind: {0}")]
    UnsupportedRelationshipKind(String),
    #[error("unsupported context detail: {0}")]
    UnsupportedContextDetail(String),
    #[error("failed to serialize response: {0}")]
    Serialization(#[from] serde_json::Error),
    #[error(transparent)]
    Protocol(#[from] retrieval_protocol::ProtocolError),
    #[error(transparent)]
    Profile(#[from] retrieval_core::profile::ProfileError),
    #[error("evaluation io error: {0}")]
    EvalIo(String),
    #[error("serve currently requires --stdio")]
    UnsupportedTransport,
    #[error("explain requires --state-dir")]
    ExplainRequiresStateDir,
}

#[derive(Debug, Serialize)]
struct QueryErrorResponse {
    schema_version: u32,
    error: QueryError,
}

#[derive(Debug, Serialize)]
struct QueryError {
    code: &'static str,
    message: String,
    retryable: bool,
}

impl CliError {
    fn response(&self) -> QueryErrorResponse {
        let (code, retryable) = match self {
            Self::Retrieval(RetrievalError::InvalidRepository) => ("unknown_repository", false),
            Self::Retrieval(RetrievalError::AmbiguousSymbol) => ("ambiguous_symbol", false),
            Self::Retrieval(RetrievalError::ResponseBudgetTooSmall) => {
                ("response_budget_too_small", false)
            }
            Self::Retrieval(RetrievalError::UnsupportedRelationshipDepth(_))
            | Self::Retrieval(RetrievalError::SemanticWorkerUnavailable)
            | Self::Retrieval(RetrievalError::SemanticWorkerProtocol)
            | Self::UnsupportedRelationshipKind(_) => ("unsupported_semantics", false),
            Self::Retrieval(
                RetrievalError::SemanticWorkerTimeout | RetrievalError::RequestTimeout,
            ) => ("timeout", true),
            Self::Retrieval(RetrievalError::RequestCancelled) => ("cancelled", true),
            Self::Retrieval(RetrievalError::MissingIndex) => ("missing_index", true),
            Self::Retrieval(RetrievalError::StaleIndex) => ("stale_index", true),
            Self::Retrieval(RetrievalError::IndexMigrationRequired) => {
                ("index_migration_required", false)
            }
            Self::Retrieval(RetrievalError::WriterLockConflict) => ("writer_lock_conflict", true),
            Self::Retrieval(RetrievalError::IndexLimitExceeded { .. }) => {
                ("index_limit_exceeded", false)
            }
            Self::Retrieval(RetrievalError::CorruptManifest)
            | Self::Retrieval(RetrievalError::Engine(_)) => ("corrupt_index", true),
            Self::Retrieval(RetrievalError::InvalidStateDirectory)
            | Self::Retrieval(RetrievalError::InvalidQuery) => ("invalid_request", false),
            Self::Retrieval(_)
            | Self::Serialization(_)
            | Self::Protocol(_)
            | Self::Profile(_)
            | Self::EvalIo(_)
            | Self::UnsupportedContextDetail(_)
            | Self::ExplainRequiresStateDir
            | Self::UnsupportedTransport => ("invalid_request", false),
        };
        QueryErrorResponse {
            schema_version: SCHEMA_VERSION,
            error: QueryError {
                code,
                message: match code {
                    "unknown_repository" => "repository does not exist or is unavailable",
                    "ambiguous_symbol" => "symbol identity is ambiguous",
                    "response_budget_too_small" => {
                        "response budget is too small for required metadata"
                    }
                    "unsupported_semantics" => "the requested semantics are not supported",
                    "timeout" => "the retrieval operation exceeded its deadline",
                    "missing_index" => "no published index matches this repository",
                    "stale_index" => {
                        "the published index does not match the current repository state"
                    }
                    "index_migration_required" => {
                        "the published index requires an explicit full reindex"
                    }
                    "writer_lock_conflict" => "another writer is publishing this repository index",
                    "corrupt_index" => "the published index is corrupt or unreadable",
                    _ => "the retrieval request is invalid",
                }
                .to_owned(),
                retryable,
            },
        }
    }

    fn reindex_remediation(&self, repository: &Path, state_dir: &Path) -> Option<String> {
        match self {
            Self::Retrieval(error) => error.reindex_remediation(repository, state_dir),
            _ => None,
        }
    }
}

async fn run(cli: Cli) -> Result<(), CliError> {
    let profile = match &cli.profile {
        Some(path) => RetrievalProfile::load(path)?,
        None => RetrievalProfile::shipped_default(),
    };
    match cli.command {
        Command::Query(QueryArgs {
            command: QueryCommand::Find(args),
        }) => {
            let request = FindRequest {
                repository: args.repo,
                query: args.query,
                limit: args.limit,
                max_bytes: args.max_bytes,
            };
            if args.explain {
                explain_window(
                    retrieval_core::evaluation::EvalRequest::Find(request.clone()),
                    args.state_dir.as_deref(),
                    &profile,
                )
                .await?;
            }
            let response = match args.state_dir {
                Some(state_dir) => {
                    find_persisted_with_profile(&request, &state_dir, &profile).await?
                }
                None => find(&request)?,
            };
            if args.json {
                println!("{}", serde_json::to_string(&response)?);
            } else {
                for result in response.results {
                    println!(
                        "{}:{} {}",
                        result.path, result.span.start_line, result.qualified_name
                    );
                }
            }
        }
        Command::Query(QueryArgs {
            command: QueryCommand::Context(args),
        }) => {
            let detail = match args.detail.as_str() {
                "compact" => ContextDetail::Compact,
                "expanded" => ContextDetail::Expanded,
                _ => return Err(CliError::UnsupportedContextDetail(args.detail)),
            };
            let request = ContextRequest {
                repository: args.repo,
                question: args.question,
                limit: args.limit,
                max_bytes: args.max_bytes,
                detail,
            };
            if args.explain {
                explain_window(
                    retrieval_core::evaluation::EvalRequest::Context(request.clone()),
                    args.state_dir.as_deref(),
                    &profile,
                )
                .await?;
            }
            let response = match args.state_dir {
                Some(state_dir) => {
                    context_persisted_with_profile(&request, &state_dir, &profile).await?
                }
                None => context(&request)?,
            };
            if args.json {
                println!("{}", serde_json::to_string(&response)?);
            } else {
                for evidence in response.evidence {
                    println!(
                        "{}:{} {}",
                        evidence.provenance.path,
                        evidence.snippet.start_line,
                        evidence.symbol.qualified_name
                    );
                }
            }
        }
        Command::Query(QueryArgs {
            command: QueryCommand::Impact(args),
        }) => {
            let request = ImpactRequest {
                repository: args.repo,
                symbol: args.symbol,
                depth: args.depth,
                limit: args.limit,
                max_bytes: args.max_bytes,
            };
            let response =
                impact_persisted_with_profile(&request, &args.state_dir, &profile).await?;
            if args.json {
                println!("{}", serde_json::to_string(&response)?);
            } else {
                for result in response.results {
                    println!(
                        "{} <- {} ({})",
                        result.affected.qualified_name,
                        result.cause.qualified_name,
                        result.impact_kind
                    );
                }
            }
        }
        Command::Index(args) => {
            let response = publish_index_with_profile(
                &IndexRequest {
                    repository: args.repo,
                    state_dir: args.state_dir,
                },
                &profile,
            )
            .await?;
            if args.json {
                println!("{}", serde_json::to_string(&response)?);
            } else {
                println!(
                    "{} index generation {} ({} files, {} nodes, {} edges)",
                    if response.published {
                        "published"
                    } else {
                        "already published"
                    },
                    response.index.generation,
                    response.indexed_file_count,
                    response.node_count,
                    response.edge_count
                );
            }
        }
        Command::Update(args) => {
            let response = update_index(&UpdateRequest {
                repository: args.repo,
                state_dir: args.state_dir,
            })
            .await?;
            if args.json {
                println!("{}", serde_json::to_string(&response)?);
            } else {
                println!(
                    "{} generation {} (+{} ~{} -{}, reused {}, extracted {})",
                    if response.published {
                        "published"
                    } else {
                        "already published"
                    },
                    response.index.generation,
                    response.added_file_count,
                    response.changed_file_count,
                    response.deleted_file_count,
                    response.reused_file_count,
                    response.extracted_file_count
                );
            }
        }
        Command::Status(args) => {
            let response = repo_status(&StatusRequest {
                repository: args.repo,
                state_dir: args.state_dir,
            })
            .await?;
            if args.json {
                println!("{}", serde_json::to_string(&response)?);
            } else {
                let generation = response
                    .index
                    .as_ref()
                    .map(|index| index.generation.as_str())
                    .unwrap_or("none");
                println!(
                    "ready={} stale={} generation={} ({} files)",
                    response.ready, response.stale, generation, response.indexed_file_count
                );
            }
        }
        Command::Query(QueryArgs {
            command: QueryCommand::Relationships(args),
        }) => {
            let kind = match args.kind.as_str() {
                "callers" => RelationshipQueryKind::Callers,
                "callees" => RelationshipQueryKind::Callees,
                "implementations" => RelationshipQueryKind::Implementations,
                "references" => RelationshipQueryKind::References,
                _ => return Err(CliError::UnsupportedRelationshipKind(args.kind)),
            };
            let request = RelationshipsRequest {
                symbol_id: None,
                repository: args.repo,
                symbol: args.symbol,
                kind,
                depth: args.depth,
                limit: args.limit,
                max_bytes: args.max_bytes,
            };
            let response = match args.state_dir {
                Some(state_dir) => {
                    relationships_persisted_with_profile(&request, &state_dir, &profile).await?
                }
                None => relationships(&request).await?,
            };
            if args.json {
                println!("{}", serde_json::to_string(&response)?);
            } else {
                for result in response.results {
                    println!(
                        "{} -> {}",
                        result.source.qualified_name, result.target.qualified_name
                    );
                }
            }
        }
        Command::Query(QueryArgs {
            command: QueryCommand::Tests(args),
        }) => {
            let request = TestsRequest {
                repository: args.repo,
                symbol: args.symbol,
                limit: args.limit,
                max_bytes: args.max_bytes,
            };
            let response = match args.state_dir {
                Some(state_dir) => {
                    related_tests_persisted_with_profile(&request, &state_dir, &profile).await?
                }
                None => related_tests(&request).await?,
            };
            if args.json {
                println!("{}", serde_json::to_string(&response)?);
            } else {
                for result in response.results {
                    println!(
                        "{} -> {}",
                        result.test.qualified_name, result.target.qualified_name
                    );
                }
            }
        }
        Command::Eval(EvalArgs {
            command: EvalCommand::Candidates(args),
        }) => run_candidates(args, &profile).await?,
        Command::Serve(args) => {
            if !args.stdio {
                return Err(CliError::UnsupportedTransport);
            }
            retrieval_protocol::serve_stdio_with_options(
                args.repo,
                args.state_dir,
                profile,
                retrieval_protocol::ServeOptions {
                    strict_index: args.strict_index,
                },
            )
            .await?;
        }
    }
    Ok(())
}

fn eval_error(code: &str, message: &str) -> serde_json::Value {
    serde_json::json!({ "code": code, "message": message })
}

fn text_field(value: &serde_json::Value, key: &str) -> Option<String> {
    value.get(key).and_then(|v| v.as_str()).map(str::to_owned)
}

fn eval_request(
    repo: &std::path::Path,
    operation: &str,
    arguments: &serde_json::Value,
) -> Result<retrieval_core::evaluation::EvalRequest, serde_json::Value> {
    use retrieval_core::evaluation::EvalRequest;
    let number = |key: &str, default: usize| {
        arguments
            .get(key)
            .and_then(|v| v.as_u64())
            .map_or(default, |v| v as usize)
    };
    match operation {
        "find" => Ok(EvalRequest::Find(FindRequest {
            repository: repo.to_path_buf(),
            query: text_field(arguments, "query")
                .ok_or_else(|| eval_error("invalid_request", "find requires query"))?,
            limit: number("limit", 10),
            max_bytes: number("max_bytes", 16_384),
        })),
        "context" => Ok(EvalRequest::Context(ContextRequest {
            repository: repo.to_path_buf(),
            question: text_field(arguments, "question")
                .ok_or_else(|| eval_error("invalid_request", "context requires question"))?,
            limit: number("limit", 10),
            max_bytes: number("max_bytes", 16_384),
            detail: match arguments.get("detail").and_then(|v| v.as_str()) {
                Some("expanded") => ContextDetail::Expanded,
                _ => ContextDetail::Compact,
            },
        })),
        "impact" => Ok(EvalRequest::Impact(retrieval_core::ImpactRequest {
            repository: repo.to_path_buf(),
            symbol: text_field(arguments, "symbol")
                .ok_or_else(|| eval_error("invalid_request", "impact requires symbol"))?,
            depth: number("depth", 1),
            limit: number("limit", 128),
            max_bytes: number("max_bytes", 1_048_576),
        })),
        other => Err(eval_error(
            "unsupported_operation",
            &format!("operation {other} is not a candidate-ranking operation"),
        )),
    }
}

async fn run_candidates(args: CandidatesArgs, profile: &RetrievalProfile) -> Result<(), CliError> {
    use std::io::Write;
    let io = |e: std::io::Error| CliError::EvalIo(e.to_string());
    let input = std::fs::read_to_string(&args.requests).map_err(io)?;
    let mut out = std::io::BufWriter::new(std::fs::File::create(&args.out).map_err(io)?);
    for line in input.lines().filter(|l| !l.trim().is_empty()) {
        let row: serde_json::Value =
            serde_json::from_str(line).map_err(|e| CliError::EvalIo(e.to_string()))?;
        let operation = text_field(&row, "operation").unwrap_or_default();
        let arguments = row.get("arguments").cloned().unwrap_or_default();
        let mut record = serde_json::json!({
            "request_id": row.get("request_id"),
            "case_id": row.get("case_id"),
            "query_set": row.get("query_set"),
            "partition": row.get("partition"),
            "operation": operation,
            "arguments": arguments,
            "profile_id": profile.id,
            "generation": null,
            "window": [],
            "delivered_extra": [],
            "delivered_relationships": [],
            "relationship_bytes": 0,
            "impact_results": [],
            "response_bytes": 0,
            "elapsed_ms": 0,
            "error": null,
        });
        let outcome = match eval_request(&args.repo, &operation, &arguments) {
            Ok(request) => retrieval_core::evaluation::candidate_window(
                &request,
                &args.state_dir,
                profile,
                args.window,
            )
            .await
            .map_err(|e| CliError::Retrieval(e).response().error)
            .map_err(|e| eval_error(e.code, &e.message)),
            Err(error) => Err(error),
        };
        match outcome {
            Ok(window) => {
                let value = serde_json::to_value(&window)?;
                for key in [
                    "generation",
                    "window",
                    "delivered_extra",
                    "delivered_relationships",
                    "relationship_bytes",
                    "impact_results",
                    "response_bytes",
                    "elapsed_ms",
                ] {
                    record[key] = value[key].clone();
                }
            }
            Err(error) => record["error"] = error,
        }
        writeln!(out, "{}", serde_json::to_string(&record)?).map_err(io)?;
    }
    out.flush().map_err(io)?;
    Ok(())
}

/// CLI-only explain view: candidate tier, sources, and per-source ranks on stderr.
async fn explain_window(
    request: retrieval_core::evaluation::EvalRequest,
    state_dir: Option<&std::path::Path>,
    profile: &RetrievalProfile,
) -> Result<(), CliError> {
    let Some(state_dir) = state_dir else {
        return Err(CliError::ExplainRequiresStateDir);
    };
    let window = retrieval_core::evaluation::candidate_window(&request, state_dir, profile, 20)
        .await
        .map_err(CliError::Retrieval)?;
    for candidate in window.window {
        let sources = candidate
            .sources
            .iter()
            .map(|s| format!("{}#{}", s.source, s.rank))
            .collect::<Vec<_>>()
            .join(",");
        eprintln!(
            "{:>2} {:<6} {} [{}]",
            candidate.rank, candidate.tier, candidate.qualified_name, sources
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::Cli;
    use clap::CommandFactory;

    #[test]
    fn profile_help_names_the_shipped_default() {
        // Without --profile the CLI runs `RetrievalProfile::shipped_default()`, not the baseline.
        let help = Cli::command().render_long_help().to_string();
        assert!(
            help.contains("default: the built-in `default` profile"),
            "{help}"
        );
    }
}
