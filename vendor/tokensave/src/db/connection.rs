// Rust guideline compliant 2025-10-17
use std::collections::HashMap;
use std::path::Path;
use std::sync::RwLock;

use libsql::{Builder, Connection, Database as LibsqlDatabase};

use crate::debug_log::{event, Level};
use crate::errors::{Result, TokenSaveError};
use crate::types::{Edge, Node};

use super::migrations;
use crate::profile::DbOp;

pub(super) type CachedTraitDispatchCaller = (Node, Edge, String, bool);

/// Computes adaptive `(cache_size_kb, mmap_size)` based on the DB file size.
///
/// - **`cache_size`**: 25% of DB size, clamped to \[2 MB, 64 MB\] (in KiB).
/// - **`mmap_size`**: 2× DB size, clamped to \[0, 256 MB\].
///
/// This avoids the fixed 320 MB memory baseline for small/medium projects.
pub(crate) fn adaptive_cache_sizes(db_file_size: u64) -> (u64, u64) {
    const KB: u64 = 1024;
    const MB: u64 = 1024 * 1024;

    // cache_size: 25% of DB, clamped [2 MB .. 64 MB], expressed in KiB
    let cache_bytes = (db_file_size / 4).clamp(2 * MB, 64 * MB);
    let cache_kb = cache_bytes / KB;

    // mmap_size: 2× DB, clamped [0 .. 256 MB]
    let mmap = db_file_size.saturating_mul(2).min(256 * MB);

    (cache_kb, mmap)
}

/// Max attempts to establish a fresh libsql connection before giving up.
///
/// libsql's local driver intermittently fails while opening a connection under
/// heavy concurrency (observed as `SQLITE_MISUSE` / "bad parameter or other API
/// misuse" on the macOS CI runner, which opens a separate temp database per test
/// in parallel; Linux does not reproduce it). The setup steps are idempotent (a
/// fresh build/connect, `PRAGMA`s, and `CREATE ... IF NOT EXISTS`), so retrying
/// the whole sequence on a transient error is safe.
const DB_CONNECT_MAX_ATTEMPTS: u32 = 5;

/// True when a database error looks like a transient connection-setup failure
/// worth retrying, as opposed to a genuine schema or corruption error (which
/// would recur on every attempt and must surface to the caller).
fn is_transient_connect_error(err: &TokenSaveError) -> bool {
    if super::compatibility::is_refusal(err) {
        return false;
    }
    let message = match err {
        TokenSaveError::Database { message, .. } => message.to_ascii_lowercase(),
        TokenSaveError::Libsql(error) => error.to_string().to_ascii_lowercase(),
        _ => return false,
    };
    message.contains("misuse")
        || message.contains("database is locked")
        || message.contains("database is busy")
}

/// How long a writable connection waits on another connection's lock, in
/// milliseconds: two minutes, or `TOKENSAVE_BUSY_TIMEOUT_MS` when set.
///
/// The override exists so a test can hold a lock and see an open give up in
/// about a second, rather than after five attempts of two minutes each.
fn busy_timeout_ms() -> u64 {
    std::env::var("TOKENSAVE_BUSY_TIMEOUT_MS")
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(120_000)
}

fn busy_timeout() -> std::time::Duration {
    std::time::Duration::from_millis(busy_timeout_ms().min(i32::MAX as u64))
}

/// Short exponential backoff (20, 40, 80, 160 ms) between connect attempts,
/// small enough to stay invisible on a normal run that never retries.
fn connect_retry_backoff(attempt: u32) -> std::time::Duration {
    std::time::Duration::from_millis(20u64.saturating_mul(1u64 << (attempt - 1)))
}

/// `SQLite` database backing the code graph, powered by libsql.
pub struct Database {
    conn: Connection,
    /// Kept alive so the underlying database is not dropped.
    _db: LibsqlDatabase,
    read_only: bool,
    pub(super) trait_dispatch_callers: RwLock<HashMap<String, Vec<CachedTraitDispatchCaller>>>,
    /// Serializes write transactions so concurrent edit reindex and background
    /// sync cannot open overlapping transactions on the shared connection (#563).
    pub(super) write_lock: tokio::sync::Mutex<()>,
}

async fn connect_with_retry<T, F>(operation: &'static str, connect: impl Fn() -> F) -> Result<T>
where
    F: std::future::Future<Output = Result<T>>,
{
    event(
        Level::Debug,
        "database",
        operation,
        || serde_json::json!({ "status": "start" }),
    );
    let mut attempt = 1;
    loop {
        let result = connect().await;
        if attempt < DB_CONNECT_MAX_ATTEMPTS
            && result.as_ref().is_err_and(is_transient_connect_error)
        {
            event(
                Level::Warn,
                "database",
                operation,
                || serde_json::json!({ "status": "retry", "attempt": attempt }),
            );
            tokio::time::sleep(connect_retry_backoff(attempt)).await;
            attempt += 1;
            continue;
        }
        let (level, status) = if result.is_ok() {
            (Level::Debug, "connected")
        } else {
            (Level::Error, "failed")
        };
        event(
            level,
            "database",
            operation,
            || serde_json::json!({ "status": status, "attempt": attempt }),
        );
        return result;
    }
}

impl Database {
    /// Creates a new database at `db_path`, creating parent directories if needed.
    ///
    /// Opens a libsql connection, applies performance pragmas, and runs all
    /// schema migrations up to the latest version.
    /// Returns `(Self, migrated)` where `migrated` is `true` if schema
    /// migrations were applied during initialization.
    pub async fn initialize(db_path: &Path) -> Result<(Self, bool)> {
        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| TokenSaveError::Database {
                message: format!("failed to create database directory: {e}"),
                operation: "initialize".to_string(),
            })?;
        }

        connect_with_retry("initialize", || Self::try_initialize(db_path)).await
    }

    async fn try_initialize(db_path: &Path) -> Result<(Self, bool)> {
        let busy = busy_timeout();
        super::compatibility::preflight_with_busy_timeout(
            db_path,
            migrations::latest_version(),
            busy,
        )
        .await?;
        // Reinitialization is an open/migrate, never a schema-version reset.
        if db_path.exists() && std::fs::metadata(db_path)?.len() > 0 {
            return Self::try_open(db_path).await;
        }
        let db =
            Builder::new_local(db_path)
                .build()
                .await
                .map_err(|e| TokenSaveError::Database {
                    message: format!("failed to open database: {e}"),
                    operation: "initialize".to_string(),
                })?;

        let conn = db.connect().map_err(|e| TokenSaveError::Database {
            message: format!("failed to connect to database: {e}"),
            operation: "initialize".to_string(),
        })?;
        conn.busy_timeout(busy)
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to set busy timeout: {e}"),
                operation: "initialize".to_string(),
            })?;

        super::compatibility::check(&conn, migrations::latest_version()).await?;
        Self::apply_pragmas(&conn, 0).await?;
        let schema = migrations::create_schema(&conn).await;
        event(
            if schema.is_ok() {
                Level::Debug
            } else {
                Level::Error
            },
            "database",
            "create_schema",
            || serde_json::json!({ "success": schema.is_ok() }),
        );
        schema?;

        let database = Self {
            conn,
            _db: db,
            read_only: false,
            trait_dispatch_callers: RwLock::new(HashMap::new()),
            write_lock: tokio::sync::Mutex::new(()),
        };
        database.refresh_trait_dispatch_callers().await?;
        Ok((database, false))
    }

    /// Creates a brand-new exclusive staging database optimized for single-shot
    /// bulk loading. Crash safety comes from the caller's staging directory and
    /// atomic rename, so journaling and fsync are disabled until
    /// [`Self::finish_staging_bulk_load`] finalizes the file.
    pub async fn initialize_for_staging(db_path: &Path) -> Result<Self> {
        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| TokenSaveError::Database {
                message: format!("failed to create database directory: {e}"),
                operation: "initialize_for_staging".to_string(),
            })?;
        }
        let db =
            Builder::new_local(db_path)
                .build()
                .await
                .map_err(|e| TokenSaveError::Database {
                    message: format!("failed to open staging database: {e}"),
                    operation: "initialize_for_staging".to_string(),
                })?;
        let conn = db.connect().map_err(|e| TokenSaveError::Database {
            message: format!("failed to connect to staging database: {e}"),
            operation: "initialize_for_staging".to_string(),
        })?;
        conn.execute_batch(
            "PRAGMA page_size = 8192;
             PRAGMA journal_mode = OFF;
             PRAGMA synchronous = OFF;
             PRAGMA locking_mode = EXCLUSIVE;
             PRAGMA foreign_keys = OFF;
             PRAGMA cache_size = -524288;
             PRAGMA temp_store = MEMORY;
             PRAGMA mmap_size = 536870912;
             PRAGMA threads = 8;",
        )
        .await
        .map_err(|e| TokenSaveError::Database {
            message: format!("failed to apply staging pragmas: {e}"),
            operation: "initialize_for_staging".to_string(),
        })?;
        migrations::create_schema(&conn).await?;
        conn.execute_batch(
            "DROP INDEX IF EXISTS idx_nodes_kind;
             DROP INDEX IF EXISTS idx_nodes_name;
             DROP INDEX IF EXISTS idx_nodes_qualified_name;
             DROP INDEX IF EXISTS idx_nodes_file_path;
             DROP INDEX IF EXISTS idx_nodes_file_path_start_line;
             DROP INDEX IF EXISTS idx_nodes_lower_name;
             DROP INDEX IF EXISTS idx_nodes_parent_id;
             DROP INDEX IF EXISTS idx_edges_source;
             DROP INDEX IF EXISTS idx_edges_target;
             DROP INDEX IF EXISTS idx_edges_kind;
             DROP INDEX IF EXISTS idx_edges_source_kind;
             DROP INDEX IF EXISTS idx_edges_target_kind;
             DROP INDEX IF EXISTS idx_edges_unique;
             DROP INDEX IF EXISTS idx_unresolved_refs_from_node_id;
             DROP INDEX IF EXISTS idx_unresolved_refs_reference_name;
             DROP INDEX IF EXISTS idx_unresolved_refs_reference_leaf;
             DROP INDEX IF EXISTS idx_unresolved_refs_file_path;
             DROP INDEX IF EXISTS idx_trait_dispatch_callers_concrete;
             DROP TRIGGER IF EXISTS nodes_fts_insert;
             DROP TRIGGER IF EXISTS nodes_fts_delete;
             DROP TRIGGER IF EXISTS nodes_fts_update;
             DROP TRIGGER IF EXISTS trait_dispatch_call_insert;
             DROP TRIGGER IF EXISTS trait_dispatch_implements_insert;
             DROP TRIGGER IF EXISTS trait_dispatch_call_delete;
             DROP TRIGGER IF EXISTS trait_dispatch_implements_delete;",
        )
        .await
        .map_err(|e| TokenSaveError::Database {
            message: format!("failed to drop staging indexes/triggers: {e}"),
            operation: "initialize_for_staging".to_string(),
        })?;
        Ok(Self {
            conn,
            _db: db,
            read_only: false,
            trait_dispatch_callers: RwLock::new(HashMap::new()),
            write_lock: tokio::sync::Mutex::new(()),
        })
    }

    /// Rebuilds read indexes, FTS5 content, and materialized trait dispatch
    /// callers after staging bulk inserts, intentionally omitting write-only
    /// `unresolved_refs` indexes and redundant `idx_nodes_file_path` (covered
    /// by `idx_nodes_file_path_start_line`) so no `VACUUM` or WAL checkpoint
    /// is needed.
    pub async fn finish_staging_bulk_load(&self) -> Result<()> {
        self.finish_staging_bulk_load_inner(None).await
    }

    /// Variant of [`Self::finish_staging_bulk_load`] that loads Rust-precomputed
    /// `(concrete_method_id, trait_method_id, caller_id, line)` rows directly
    /// into `trait_dispatch_callers` instead of executing the 4-way SQLite JOIN.
    pub async fn finish_staging_bulk_load_with_dispatch(
        &self,
        rows: &[(&str, &str, &str, i64)],
    ) -> Result<()> {
        self.finish_staging_bulk_load_inner(Some(rows)).await
    }

    async fn finish_staging_bulk_load_inner(
        &self,
        dispatch_rows: Option<&[(&str, &str, &str, i64)]>,
    ) -> Result<()> {
        self.conn
            .execute_batch(
                "CREATE INDEX IF NOT EXISTS idx_nodes_kind ON nodes(kind);
                 CREATE INDEX IF NOT EXISTS idx_nodes_name ON nodes(name);
                 CREATE INDEX IF NOT EXISTS idx_nodes_qualified_name ON nodes(qualified_name);
                 CREATE INDEX IF NOT EXISTS idx_nodes_file_path_start_line ON nodes(file_path, start_line);
                 CREATE INDEX IF NOT EXISTS idx_nodes_lower_name ON nodes(lower(name));
                 CREATE INDEX IF NOT EXISTS idx_nodes_parent_id ON nodes(parent_id);
                 CREATE INDEX IF NOT EXISTS idx_edges_source_kind ON edges(source, kind);
                 CREATE INDEX IF NOT EXISTS idx_edges_target_kind ON edges(target, kind);
                 CREATE INDEX IF NOT EXISTS idx_edges_kind ON edges(kind);
                 CREATE UNIQUE INDEX IF NOT EXISTS idx_edges_unique ON edges(source, target, kind, COALESCE(line, -1));
                 INSERT INTO nodes_fts(nodes_fts) VALUES('rebuild');
                 CREATE TRIGGER IF NOT EXISTS nodes_fts_insert AFTER INSERT ON nodes BEGIN
                     INSERT INTO nodes_fts(rowid, name, qualified_name, docstring, signature, search_terms)
                     VALUES (NEW.rowid, NEW.name, NEW.qualified_name, NEW.docstring, NEW.signature, NEW.search_terms);
                 END;
                 CREATE TRIGGER IF NOT EXISTS nodes_fts_delete AFTER DELETE ON nodes BEGIN
                     INSERT INTO nodes_fts(nodes_fts, rowid, name, qualified_name, docstring, signature, search_terms)
                     VALUES ('delete', OLD.rowid, OLD.name, OLD.qualified_name, OLD.docstring, OLD.signature, OLD.search_terms);
                 END;
                 CREATE TRIGGER IF NOT EXISTS nodes_fts_update AFTER UPDATE ON nodes BEGIN
                     INSERT INTO nodes_fts(nodes_fts, rowid, name, qualified_name, docstring, signature, search_terms)
                     VALUES ('delete', OLD.rowid, OLD.name, OLD.qualified_name, OLD.docstring, OLD.signature, OLD.search_terms);
                     INSERT INTO nodes_fts(rowid, name, qualified_name, docstring, signature, search_terms)
                     VALUES (NEW.rowid, NEW.name, NEW.qualified_name, NEW.docstring, NEW.signature, NEW.search_terms);
                 END;",
            )
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to finalize staging bulk load: {e}"),
                operation: "finish_staging_bulk_load".to_string(),
            })?;
        match dispatch_rows {
            Some(rows) => {
                insert_trait_dispatch_callers_bulk(self, rows).await?;
            }
            None => {
                self.conn
                    .execute_batch(
                        "INSERT OR IGNORE INTO trait_dispatch_callers
                             (concrete_method_id, trait_method_id, caller_id, line)
                         SELECT concrete.id, trait_method.id, call.source, COALESCE(call.line, -1)
                           FROM edges dispatch
                           JOIN nodes trait_method
                             ON trait_method.parent_id = dispatch.target
                            AND trait_method.kind IN ('method', 'function')
                           JOIN nodes concrete
                             ON concrete.parent_id = dispatch.source
                            AND concrete.name = trait_method.name
                            AND concrete.kind IN ('method', 'function')
                           JOIN edges call
                             ON call.target = trait_method.id
                            AND call.kind = 'calls'
                          WHERE dispatch.kind = 'implements';",
                    )
                    .await
                    .map_err(|e| TokenSaveError::Database {
                        message: format!("failed to populate trait dispatch callers: {e}"),
                        operation: "finish_staging_bulk_load".to_string(),
                    })?;
            }
        }
        self.conn
            .execute_batch(
                "CREATE INDEX IF NOT EXISTS idx_trait_dispatch_callers_concrete
                     ON trait_dispatch_callers(concrete_method_id);",
            )
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to create trait dispatch index: {e}"),
                operation: "finish_staging_bulk_load".to_string(),
            })?;
        self.conn
            .execute_batch(crate::db::migrations::TRAIT_DISPATCH_TRIGGERS_SQL)
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to restore trait dispatch triggers: {e}"),
                operation: "finish_staging_bulk_load".to_string(),
            })?;
        self.conn
            .execute_batch(
                "PRAGMA foreign_keys = ON;
                 PRAGMA locking_mode = NORMAL;
                 PRAGMA journal_mode = DELETE;
                 PRAGMA synchronous = NORMAL;",
            )
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to finalize staging pragmas: {e}"),
                operation: "finish_staging_bulk_load".to_string(),
            })?;
        Ok(())
    }

    /// Opens a cloned/reflinked staging database for exclusive incremental delta
    /// updates. Keeps `nodes_fts` triggers active so node deletes/inserts update
    /// FTS incrementally, while dropping `trait_dispatch_*` triggers so edge
    /// updates avoid redundant 4-way JOIN work until [`Self::finish_staging_delta`].
    pub async fn open_for_staging_delta(db_path: &Path) -> Result<Self> {
        let db =
            Builder::new_local(db_path)
                .build()
                .await
                .map_err(|e| TokenSaveError::Database {
                    message: format!("failed to open staging delta database: {e}"),
                    operation: "open_for_staging_delta".to_string(),
                })?;
        let conn = db.connect().map_err(|e| TokenSaveError::Database {
            message: format!("failed to connect to staging delta database: {e}"),
            operation: "open_for_staging_delta".to_string(),
        })?;
        let mut rows =
            conn.query("PRAGMA user_version", ())
                .await
                .map_err(|e| TokenSaveError::Database {
                    message: format!("failed to read staging delta schema version: {e}"),
                    operation: "open_for_staging_delta".to_string(),
                })?;
        let version = rows
            .next()
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to read staging delta schema version row: {e}"),
                operation: "open_for_staging_delta".to_string(),
            })?
            .and_then(|row| row.get::<i64>(0).ok())
            .ok_or_else(|| TokenSaveError::Database {
                message: "staging delta database did not report a schema version".to_string(),
                operation: "open_for_staging_delta".to_string(),
            })?;
        drop(rows);
        if version != i64::from(migrations::latest_version()) {
            return Err(TokenSaveError::Database {
                message: format!(
                    "staging delta schema version {version} does not match required {}",
                    migrations::latest_version()
                ),
                operation: "open_for_staging_delta".to_string(),
            });
        }
        conn.execute_batch(
            "PRAGMA journal_mode = OFF;
             PRAGMA synchronous = OFF;
             PRAGMA locking_mode = EXCLUSIVE;
             PRAGMA foreign_keys = OFF;
             PRAGMA cache_size = -524288;
             PRAGMA temp_store = MEMORY;
             PRAGMA mmap_size = 536870912;
             PRAGMA threads = 8;
             DROP TRIGGER IF EXISTS trait_dispatch_call_insert;
             DROP TRIGGER IF EXISTS trait_dispatch_implements_insert;
             DROP TRIGGER IF EXISTS trait_dispatch_call_delete;
             DROP TRIGGER IF EXISTS trait_dispatch_implements_delete;",
        )
        .await
        .map_err(|e| TokenSaveError::Database {
            message: format!("failed to apply staging delta pragmas: {e}"),
            operation: "open_for_staging_delta".to_string(),
        })?;
        Ok(Self {
            conn,
            _db: db,
            read_only: false,
            trait_dispatch_callers: RwLock::new(HashMap::new()),
            write_lock: tokio::sync::Mutex::new(()),
        })
    }

    /// Replaces `trait_dispatch_callers` with Rust-precomputed rows, restores
    /// `trait_dispatch_*` triggers, and restores normal durability pragmas.
    pub async fn finish_staging_delta(
        &self,
        dispatch_rows: &[(&str, &str, &str, i64)],
    ) -> Result<()> {
        self.conn
            .execute_batch("DELETE FROM trait_dispatch_callers;")
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to clear trait dispatch callers: {e}"),
                operation: "finish_staging_delta".to_string(),
            })?;
        insert_trait_dispatch_callers_bulk(self, dispatch_rows).await?;
        self.conn
            .execute_batch(crate::db::migrations::TRAIT_DISPATCH_TRIGGERS_SQL)
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to restore trait dispatch triggers: {e}"),
                operation: "finish_staging_delta".to_string(),
            })?;
        self.conn
            .execute_batch(
                "PRAGMA foreign_keys = ON;
                 PRAGMA locking_mode = NORMAL;
                 PRAGMA journal_mode = DELETE;
                 PRAGMA synchronous = NORMAL;",
            )
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to finalize staging delta pragmas: {e}"),
                operation: "finish_staging_delta".to_string(),
            })?;
        Ok(())
    }

    /// Opens an existing database at `db_path`, applies performance pragmas,
    /// and runs any pending schema migrations.
    /// Returns `(Self, migrated)` where `migrated` is `true` if schema
    /// migrations were applied during open.
    pub async fn open(db_path: &Path) -> Result<(Self, bool)> {
        connect_with_retry("open", || Self::try_open(db_path)).await
    }

    async fn try_open(db_path: &Path) -> Result<(Self, bool)> {
        let busy = busy_timeout();
        super::compatibility::preflight_with_busy_timeout(
            db_path,
            migrations::latest_version(),
            busy,
        )
        .await?;
        let db =
            Builder::new_local(db_path)
                .build()
                .await
                .map_err(|e| TokenSaveError::Database {
                    message: format!("failed to open database: {e}"),
                    operation: "open".to_string(),
                })?;

        let conn = db.connect().map_err(|e| TokenSaveError::Database {
            message: format!("failed to connect to database: {e}"),
            operation: "open".to_string(),
        })?;
        conn.busy_timeout(busy)
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to set busy timeout: {e}"),
                operation: "open".to_string(),
            })?;

        super::compatibility::check(&conn, migrations::latest_version()).await?;
        let file_size = std::fs::metadata(db_path).map_or(0, |m| m.len());
        Self::apply_pragmas(&conn, file_size).await?;
        let migrated = migrations::migrate(&conn).await;
        event(
            if migrated.is_ok() {
                Level::Debug
            } else {
                Level::Error
            },
            "database",
            "migrate",
            || serde_json::json!({ "success": migrated.is_ok(), "applied": migrated.as_ref().ok() }),
        );
        let migrated = migrated?;
        purge_legacy_read_cache(&conn).await;

        let database = Self {
            conn,
            _db: db,
            read_only: false,
            trait_dispatch_callers: RwLock::new(HashMap::new()),
            write_lock: tokio::sync::Mutex::new(()),
        };
        database.refresh_trait_dispatch_callers().await?;
        Ok((database, migrated))
    }

    /// Opens a current, checkpointed database without changing it.
    pub async fn open_read_only(db_path: &Path) -> Result<Self> {
        connect_with_retry("open_read_only", || Self::try_open_read_only(db_path)).await
    }

    async fn try_open_read_only(db_path: &Path) -> Result<Self> {
        let busy_ms = busy_timeout_ms();
        let busy = busy_timeout();
        super::compatibility::preflight_with_busy_timeout(
            db_path,
            migrations::latest_version(),
            busy,
        )
        .await?;
        let db = libsql::Builder::new_local(db_path)
            .flags(libsql::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .build()
            .await
            .map_err(|error| TokenSaveError::Database {
                message: format!("failed to open database read-only: {error}"),
                operation: "open_read_only".to_string(),
            })?;
        let conn = db.connect().map_err(|error| TokenSaveError::Database {
            message: format!("failed to connect to database read-only: {error}"),
            operation: "open_read_only".to_string(),
        })?;
        conn.busy_timeout(busy)
            .map_err(|error| TokenSaveError::Database {
                message: format!("failed to set read-only busy timeout: {error}"),
                operation: "open_read_only".to_string(),
            })?;

        let file_size = std::fs::metadata(db_path).map_or(0, |m| m.len());
        let (cache_kb, mmap) = adaptive_cache_sizes(file_size);
        conn.execute_batch(&format!(
            "PRAGMA query_only = 1; PRAGMA busy_timeout = {busy_ms}; PRAGMA cache_size = -{cache_kb}; PRAGMA mmap_size = {mmap};"
        ))
        .await
        .map_err(|error| TokenSaveError::Database {
            message: format!("failed to apply read-only pragmas: {error}"),
            operation: "open_read_only".to_string(),
        })?;

        let mut rows = conn
            .query("PRAGMA user_version", ())
            .await
            .map_err(|error| TokenSaveError::Database {
                message: format!("failed to read database schema version: {error}"),
                operation: "open_read_only".to_string(),
            })?;
        let row = rows
            .next()
            .await
            .map_err(|error| TokenSaveError::Database {
                message: format!("failed to read database schema version: {error}"),
                operation: "open_read_only".to_string(),
            })?
            .ok_or_else(|| TokenSaveError::Database {
                message: "database did not report a schema version".to_string(),
                operation: "open_read_only".to_string(),
            })?;
        let version: i64 = row.get(0).map_err(|error| TokenSaveError::Database {
            message: format!("failed to decode database schema version: {error}"),
            operation: "open_read_only".to_string(),
        })?;
        let latest = migrations::latest_version();
        if version != i64::from(latest) {
            let remedy = if version < i64::from(latest) {
                "run `tokensave sync` in the selected project to migrate it"
            } else {
                "upgrade Tokensave to a version compatible with the selected project"
            };
            return Err(TokenSaveError::Config {
                message: format!(
                    "database schema version {version} does not match required version {latest}; {remedy}"
                ),
            });
        }

        let database = Self {
            conn,
            _db: db,
            read_only: true,
            trait_dispatch_callers: RwLock::new(HashMap::new()),
            write_lock: tokio::sync::Mutex::new(()),
        };
        database.refresh_trait_dispatch_callers().await?;
        Ok(database)
    }

    /// Returns a reference to the underlying libsql connection.
    pub fn conn(&self) -> &Connection {
        &self.conn
    }

    /// Returns whether this handle was explicitly opened in read-only mode.
    pub fn is_read_only(&self) -> bool {
        self.read_only
    }

    /// Consumes the `Database`, closing the underlying connection.
    pub fn close(self) {
        drop(self.conn);
    }

    /// Checkpoints the WAL back into the main database file.
    ///
    /// This ensures all committed transactions are merged into the main DB
    /// before the process exits, preventing a stale WAL file on next startup.
    pub async fn checkpoint(&self) -> Result<()> {
        self.conn
            .execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to checkpoint WAL: {e}"),
                operation: "checkpoint".to_string(),
            })?;
        Ok(())
    }

    /// Runs VACUUM and ANALYZE to reclaim space and update query planner statistics.
    pub async fn optimize(&self) -> Result<()> {
        self.conn
            .execute_batch("VACUUM; ANALYZE;")
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to optimize database: {e}"),
                operation: "optimize".to_string(),
            })?;
        Ok(())
    }

    /// Returns the on-disk size of the database file in bytes.
    pub async fn size(&self) -> Result<u64> {
        let mut rows = self
            .conn
            .query(
                "SELECT page_count * page_size FROM pragma_page_count(), pragma_page_size()",
                (),
            )
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to get database size: {e}"),
                operation: "size".to_string(),
            })?;

        let row = rows
            .next()
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to read database size row: {e}"),
                operation: "size".to_string(),
            })?
            .ok_or_else(|| TokenSaveError::Database {
                message: "no result from page size query".to_string(),
                operation: "size".to_string(),
            })?;

        let size = row.get::<i64>(0).map_err(|e| TokenSaveError::Database {
            message: format!("failed to read size value: {e}"),
            operation: "size".to_string(),
        })?;

        Ok(size as u64)
    }

    /// Runs `PRAGMA quick_check` and returns `true` if the database is intact.
    ///
    /// This is faster than `integrity_check` — it verifies B-tree structure
    /// without cross-checking index contents against table data.
    pub async fn quick_check(&self) -> Result<bool> {
        let mut rows = self
            .conn
            .query("PRAGMA quick_check", ())
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to run quick_check: {e}"),
                operation: "quick_check".to_string(),
            })?;

        if let Some(row) = rows.next().await.map_err(|e| TokenSaveError::Database {
            message: format!("failed to read quick_check result: {e}"),
            operation: "quick_check".to_string(),
        })? {
            let result: String = row.get::<String>(0).unwrap_or_default();
            Ok(result == "ok")
        } else {
            Ok(false)
        }
    }

    /// Returns `true` when a bulk load dropped its indexes but never finalized.
    ///
    /// The signature is an `edges` table that exists yet has no
    /// `idx_edges_unique` index: `begin_bulk_load` drops that index up front,
    /// and only `end_bulk_load` recreates it, so its absence means the load
    /// was interrupted in between. `PRAGMA quick_check` cannot see this — the
    /// rows are structurally valid, just un-indexed and possibly duplicated —
    /// so recovery-on-open relies on this check instead (#318). Returns
    /// `false` when the `edges` table is absent (nothing to finalize).
    pub async fn needs_bulk_load_finalization(&self) -> Result<bool> {
        let mut names = self
            .conn
            .query(
                "SELECT name FROM sqlite_master WHERE type IN ('table', 'index')",
                (),
            )
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to inspect schema for bulk-load state: {e}"),
                operation: "needs_bulk_load_finalization".to_string(),
            })?;
        let mut has_edges = false;
        let mut has_unique_index = false;
        while let Some(row) = names.next().await.map_err(|e| TokenSaveError::Database {
            message: format!("failed to read schema row: {e}"),
            operation: "needs_bulk_load_finalization".to_string(),
        })? {
            match row.get::<String>(0).unwrap_or_default().as_str() {
                "edges" => has_edges = true,
                "idx_edges_unique" => has_unique_index = true,
                _ => {}
            }
        }
        Ok(has_edges && !has_unique_index)
    }

    /// Rebuilds the FTS5 index from the content table.
    ///
    /// This fixes FTS-only corruption (e.g. from an interrupted bulk load)
    /// without requiring a full re-index of the codebase.
    pub async fn rebuild_fts(&self) -> Result<()> {
        self.conn
            .execute("INSERT INTO nodes_fts(nodes_fts) VALUES('rebuild')", ())
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to rebuild FTS index: {e}"),
                operation: "rebuild_fts".to_string(),
            })?;
        Ok(())
    }

    /// Applies performance-oriented `SQLite` pragmas.
    ///
    /// `cache_size` and `mmap_size` are scaled to the on-disk DB size so
    /// small projects don't pay the 320 MB baseline of a large project.
    async fn apply_pragmas(conn: &Connection, db_file_size: u64) -> Result<()> {
        let (cache_kb, mmap) = adaptive_cache_sizes(db_file_size);
        let busy_ms = busy_timeout_ms();
        conn.execute_batch(&format!(
            "PRAGMA page_size = 8192;
             PRAGMA journal_mode = WAL;
             PRAGMA foreign_keys = ON;
             PRAGMA busy_timeout = {busy_ms};
             PRAGMA synchronous = NORMAL;
             PRAGMA cache_size = -{cache_kb};
             PRAGMA temp_store = MEMORY;
             PRAGMA mmap_size = {mmap};",
        ))
        .await
        .map_err(|e| TokenSaveError::Database {
            message: format!("failed to apply pragmas: {e}"),
            operation: "apply_pragmas".to_string(),
        })?;
        Ok(())
    }

    /// Drops secondary indexes, disables fsync/FK, and clears FTS for fast
    /// bulk loading. Callers should insert data sorted by PK so the primary
    /// B-tree gets sequential appends. Call `end_bulk_load` afterwards to
    /// rebuild indexes in one optimized pass.
    pub async fn begin_bulk_load(&self) -> Result<()> {
        self.conn
            .execute_batch(
                "PRAGMA foreign_keys = OFF;
             DROP INDEX IF EXISTS idx_nodes_kind;
             DROP INDEX IF EXISTS idx_nodes_name;
             DROP INDEX IF EXISTS idx_nodes_qualified_name;
             DROP INDEX IF EXISTS idx_nodes_file_path;
             DROP INDEX IF EXISTS idx_nodes_file_path_start_line;
             DROP INDEX IF EXISTS idx_edges_source;
             DROP INDEX IF EXISTS idx_edges_target;
             DROP INDEX IF EXISTS idx_edges_kind;
             DROP INDEX IF EXISTS idx_edges_source_kind;
             DROP INDEX IF EXISTS idx_edges_target_kind;
             DROP INDEX IF EXISTS idx_edges_unique;
             DROP INDEX IF EXISTS idx_unresolved_refs_from_node_id;
             DROP INDEX IF EXISTS idx_unresolved_refs_reference_name;
             DROP INDEX IF EXISTS idx_unresolved_refs_file_path;
             DROP TRIGGER IF EXISTS nodes_fts_insert;
             DROP TRIGGER IF EXISTS nodes_fts_delete;
             DROP TRIGGER IF EXISTS nodes_fts_update;
             DROP TRIGGER IF EXISTS trait_dispatch_call_insert;
             DROP TRIGGER IF EXISTS trait_dispatch_implements_insert;
             DROP TRIGGER IF EXISTS trait_dispatch_call_delete;
             DROP TRIGGER IF EXISTS trait_dispatch_implements_delete;
             DELETE FROM nodes_fts;",
            )
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to begin bulk load: {e}"),
                operation: "begin_bulk_load".to_string(),
            })?;
        Ok(())
    }

    /// Recreates secondary indexes (benefiting from sorted row order),
    /// restores FTS triggers and content, and re-enables normal durability.
    ///
    /// `begin_bulk_load` drops `idx_edges_unique`, so the `INSERT OR IGNORE`
    /// edge writers cannot dedupe while a load is in flight. This method first
    /// collapses any duplicate edge tuples — keeping the lowest `rowid` per
    /// `(source, target, kind, COALESCE(line, -1))` — so the subsequent
    /// `CREATE UNIQUE INDEX idx_edges_unique` cannot fail on residual
    /// duplicates and leave the graph permanently un-indexed (#318).
    pub async fn end_bulk_load(&self) -> Result<()> {
        crate::profile::measure_write(DbOp::EndBulkLoad, 0, self.end_bulk_load_unprofiled()).await
    }

    /// Unprofiled body of [`Self::end_bulk_load`].
    async fn end_bulk_load_unprofiled(&self) -> Result<()> {
        self.conn.execute_batch(
            "DELETE FROM edges
             WHERE rowid NOT IN (
                 SELECT MIN(rowid) FROM edges
                 GROUP BY source, target, kind, COALESCE(line, -1)
             );
             CREATE INDEX IF NOT EXISTS idx_nodes_kind ON nodes(kind);
             CREATE INDEX IF NOT EXISTS idx_nodes_name ON nodes(name);
             CREATE INDEX IF NOT EXISTS idx_nodes_qualified_name ON nodes(qualified_name);
             CREATE INDEX IF NOT EXISTS idx_nodes_file_path ON nodes(file_path);
             CREATE INDEX IF NOT EXISTS idx_nodes_file_path_start_line ON nodes(file_path, start_line);
             CREATE INDEX IF NOT EXISTS idx_edges_source_kind ON edges(source, kind);
             CREATE INDEX IF NOT EXISTS idx_edges_target_kind ON edges(target, kind);
             CREATE INDEX IF NOT EXISTS idx_edges_kind ON edges(kind);
             CREATE UNIQUE INDEX IF NOT EXISTS idx_edges_unique ON edges(source, target, kind, COALESCE(line, -1));
             CREATE INDEX IF NOT EXISTS idx_unresolved_refs_from_node_id ON unresolved_refs(from_node_id);
             CREATE INDEX IF NOT EXISTS idx_unresolved_refs_reference_name ON unresolved_refs(reference_name);
             CREATE INDEX IF NOT EXISTS idx_unresolved_refs_file_path ON unresolved_refs(file_path);
             CREATE TRIGGER IF NOT EXISTS nodes_fts_insert AFTER INSERT ON nodes BEGIN
                 INSERT INTO nodes_fts(rowid, name, qualified_name, docstring, signature, search_terms)
                 VALUES (NEW.rowid, NEW.name, NEW.qualified_name, NEW.docstring, NEW.signature, NEW.search_terms);
             END;
             CREATE TRIGGER IF NOT EXISTS nodes_fts_delete AFTER DELETE ON nodes BEGIN
                 INSERT INTO nodes_fts(nodes_fts, rowid, name, qualified_name, docstring, signature, search_terms)
                 VALUES ('delete', OLD.rowid, OLD.name, OLD.qualified_name, OLD.docstring, OLD.signature, OLD.search_terms);
             END;
             CREATE TRIGGER IF NOT EXISTS nodes_fts_update AFTER UPDATE ON nodes BEGIN
                 INSERT INTO nodes_fts(nodes_fts, rowid, name, qualified_name, docstring, signature, search_terms)
                 VALUES ('delete', OLD.rowid, OLD.name, OLD.qualified_name, OLD.docstring, OLD.signature, OLD.search_terms);
                 INSERT INTO nodes_fts(rowid, name, qualified_name, docstring, signature, search_terms)
                 VALUES (NEW.rowid, NEW.name, NEW.qualified_name, NEW.docstring, NEW.signature, NEW.search_terms);
             END;
             INSERT INTO nodes_fts(rowid, name, qualified_name, docstring, signature, search_terms)
                 SELECT rowid, name, qualified_name, docstring, signature, search_terms FROM nodes;
             PRAGMA foreign_keys = ON;",
        ).await.map_err(|e| TokenSaveError::Database {
            message: format!("failed to end bulk load: {e}"),
            operation: "end_bulk_load".to_string(),
        })?;
        self.conn
            .execute_batch(crate::db::migrations::TRAIT_DISPATCH_TRIGGERS_SQL)
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to restore trait dispatch triggers: {e}"),
                operation: "end_bulk_load".to_string(),
            })?;
        Ok(())
    }
}

/// Inserts precomputed `trait_dispatch_callers` rows in chunked multi-row
/// statements within a single transaction.
async fn insert_trait_dispatch_callers_bulk(
    db: &Database,
    rows: &[(&str, &str, &str, i64)],
) -> Result<()> {
    if rows.is_empty() {
        return Ok(());
    }
    let _write_guard = db.lock_writes().await;
    let conn = &db.conn;
    // SAFETY: `_write_guard` provides exclusive access to `db.conn` across
    // this synchronous FFI call, and no SQLite transaction is active here.
    if let Some(raw_db) = unsafe { conn.raw_sqlite3_handle() } {
        return unsafe {
            super::staging_ffi::insert_trait_dispatch_callers_ffi(raw_db.cast(), rows)
        };
    }
    const PREFIX: &str = "INSERT OR IGNORE INTO trait_dispatch_callers (concrete_method_id, trait_method_id, caller_id, line) VALUES ";
    conn.execute("BEGIN", ())
        .await
        .map_err(|e| TokenSaveError::Database {
            message: format!("failed to begin trait dispatch bulk insert: {e}"),
            operation: "finish_staging_bulk_load".to_string(),
        })?;
    let mut sql = String::new();
    let mut in_stmt = false;
    for &(concrete_id, trait_id, caller_id, line) in rows {
        if !in_stmt {
            sql.clear();
            sql.push_str(PREFIX);
            in_stmt = true;
        } else {
            sql.push(',');
        }
        sql.push('(');
        super::queries::push_quoted_lossless(&mut sql, concrete_id);
        sql.push(',');
        super::queries::push_quoted_lossless(&mut sql, trait_id);
        sql.push(',');
        super::queries::push_quoted_lossless(&mut sql, caller_id);
        sql.push(',');
        super::queries::push_int(&mut sql, line);
        sql.push(')');
        if sql.len() >= super::queries::BULK_SQL_FLUSH_BYTES {
            sql.push(';');
            if let Err(e) = conn.execute_batch(&sql).await {
                let _ = conn.execute("ROLLBACK", ()).await;
                return Err(TokenSaveError::Database {
                    message: format!("failed to insert trait dispatch callers batch: {e}"),
                    operation: "finish_staging_bulk_load".to_string(),
                });
            }
            in_stmt = false;
        }
    }
    if in_stmt {
        sql.push(';');
        if let Err(e) = conn.execute_batch(&sql).await {
            let _ = conn.execute("ROLLBACK", ()).await;
            return Err(TokenSaveError::Database {
                message: format!("failed to insert trait dispatch callers batch: {e}"),
                operation: "finish_staging_bulk_load".to_string(),
            });
        }
    }
    if let Err(e) = conn.execute("COMMIT", ()).await {
        let _ = conn.execute("ROLLBACK", ()).await;
        return Err(TokenSaveError::Database {
            message: format!("failed to commit trait dispatch bulk insert: {e}"),
            operation: "finish_staging_bulk_load".to_string(),
        });
    }
    Ok(())
}

/// Deletes the rows that releases before #650 wrote to `read_cache` (#866).
///
/// Those rows are rendered `tokensave_read` responses, so they hold source
/// text, and nothing has read or written the table since #650. A writable
/// open clears them once. The table itself stays, because an older build
/// opening the same database still expects it, and no schema version is
/// bumped, because a newer `user_version` makes older builds refuse the
/// database. The delete runs with `secure_delete` on, so the freed pages are
/// overwritten instead of keeping the text until they are reused. With the
/// table already empty, this costs one indexed `EXISTS` query.
///
/// Best effort: a failure (another process holding the write lock past the
/// busy timeout, a read-only file) is reported and the open goes on; the next
/// writable open tries again.
async fn purge_legacy_read_cache(conn: &Connection) {
    async fn scalar(conn: &Connection, sql: &str) -> libsql::Result<i64> {
        let mut rows = conn.query(sql, ()).await?;
        match rows.next().await? {
            Some(row) => row.get::<i64>(0),
            None => Ok(0),
        }
    }
    // A database too old to have the table, or one without rows, has
    // nothing to clear.
    if !matches!(
        scalar(conn, "SELECT EXISTS (SELECT 1 FROM read_cache)").await,
        Ok(1)
    ) {
        return;
    }
    let previous = scalar(conn, "PRAGMA secure_delete").await.unwrap_or(0);
    let purge = conn
        .execute_batch("PRAGMA secure_delete = ON; DELETE FROM read_cache;")
        .await;
    // 0 (off), 1 (on) or 2 (fast); an integer, so formatting it is safe.
    let _ = conn
        .execute_batch(&format!("PRAGMA secure_delete = {previous};"))
        .await;
    if let Err(error) = purge {
        eprintln!("[tokensave] could not clear the legacy read_cache table: {error}");
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    /// Rows a pre-#650 release left in `read_cache` are deleted by the next
    /// writable open, and a read-only open leaves the database unchanged.
    #[tokio::test]
    async fn writable_open_clears_legacy_read_cache_rows() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("tokensave.db");
        let secure_before = {
            let (db, _) = Database::initialize(&path).await.unwrap();
            db.conn()
                .execute(
                    "INSERT INTO read_cache (project_id, session_id, file_path, mtime_ns, \
                     mode, args_hash, digest, body, token_count, created_at) \
                     VALUES ('p', 's', 'src/secret.rs', 0, 'full', 'h', 'd', \
                     X'544f4b454e', 1, 0)",
                    (),
                )
                .await
                .unwrap();
            db.checkpoint().await.unwrap();
            let mut rows = db.conn().query("PRAGMA secure_delete", ()).await.unwrap();
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
        };
        let count = |db: &Database| {
            let conn = db.conn().clone();
            async move {
                let mut rows = conn
                    .query("SELECT COUNT(*) FROM read_cache", ())
                    .await
                    .unwrap();
                rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
            }
        };
        let read_only = Database::open_read_only(&path).await.unwrap();
        assert_eq!(
            count(&read_only).await,
            1,
            "a read-only open writes nothing"
        );
        drop(read_only);
        let (db, _) = Database::open(&path).await.unwrap();
        assert_eq!(count(&db).await, 0);
        let mut rows = db.conn().query("PRAGMA secure_delete", ()).await.unwrap();
        let secure = rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap();
        assert_eq!(
            secure, secure_before,
            "secure_delete is restored after the purge"
        );
    }

    const KB: u64 = 1024;
    const MB: u64 = 1024 * 1024;

    #[test]
    fn adaptive_new_db_gets_minimum() {
        let (cache_kb, mmap) = adaptive_cache_sizes(0);
        assert_eq!(cache_kb, 2 * MB / KB); // 2 MB in KiB = 2048
        assert_eq!(mmap, 0);
    }

    #[test]
    fn adaptive_small_db() {
        // 5 MB DB → cache = 2 MB (floor), mmap = 10 MB
        let (cache_kb, mmap) = adaptive_cache_sizes(5 * MB);
        assert_eq!(cache_kb, 2 * MB / KB);
        assert_eq!(mmap, 10 * MB);
    }

    #[test]
    fn adaptive_medium_db() {
        // 100 MB DB → cache = 25 MB, mmap = 200 MB
        let (cache_kb, mmap) = adaptive_cache_sizes(100 * MB);
        assert_eq!(cache_kb, 25 * MB / KB);
        assert_eq!(mmap, 200 * MB);
    }

    #[test]
    fn adaptive_large_db() {
        // 500 MB DB → cache = 64 MB (cap), mmap = 256 MB (cap)
        let (cache_kb, mmap) = adaptive_cache_sizes(500 * MB);
        assert_eq!(cache_kb, 64 * MB / KB);
        assert_eq!(mmap, 256 * MB);
    }

    #[test]
    fn adaptive_very_large_db() {
        // 2 GB DB → both capped at max
        let (cache_kb, mmap) = adaptive_cache_sizes(2 * 1024 * MB);
        assert_eq!(cache_kb, 64 * MB / KB);
        assert_eq!(mmap, 256 * MB);
    }

    #[test]
    fn transient_connect_error_matches_misuse_and_locks() {
        let misuse = TokenSaveError::Database {
            message: "failed to create schema: SQLite failure: `bad parameter or other API misuse`"
                .to_string(),
            operation: "create_schema".to_string(),
        };
        assert!(is_transient_connect_error(&misuse));

        let locked = TokenSaveError::Database {
            message: "failed to open database: database is locked".to_string(),
            operation: "initialize".to_string(),
        };
        assert!(is_transient_connect_error(&locked));

        let busy_recovery = TokenSaveError::Libsql(libsql::Error::SqliteFailure(
            261,
            "database is locked".to_string(),
        ));
        assert!(is_transient_connect_error(&busy_recovery));
    }

    #[test]
    fn transient_connect_error_ignores_real_and_non_db_errors() {
        let corrupt = TokenSaveError::Database {
            message: "failed to open database: file is not a database".to_string(),
            operation: "open".to_string(),
        };
        assert!(!is_transient_connect_error(&corrupt));

        let refusal = TokenSaveError::Database {
            message: "database is locked".to_string(),
            operation: super::super::compatibility::OPERATION.to_string(),
        };
        assert!(!is_transient_connect_error(&refusal));

        let libsql_corrupt = TokenSaveError::Libsql(libsql::Error::SqliteFailure(
            26,
            "file is not a database".to_string(),
        ));
        assert!(!is_transient_connect_error(&libsql_corrupt));

        let config = TokenSaveError::Config {
            message: "bad config".to_string(),
        };
        assert!(!is_transient_connect_error(&config));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn open_waits_out_exclusive_lock_and_concurrent_wal_transition() {
        use std::time::Duration;

        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("source.db");
        let snapshot = tmp.path().join("snapshot.db");
        let (db, _) = Database::initialize(&source).await.unwrap();
        db.conn()
            .execute("VACUUM INTO ?1", [snapshot.to_str().unwrap()])
            .await
            .unwrap();
        drop(db);

        // Hold an EXCLUSIVE lock longer than connect_with_retry's 300 ms
        // total backoff, so open() succeeds only if preflight and
        // compatibility::check honor busy_timeout before apply_pragmas runs.
        let holder_db = Builder::new_local(&snapshot).build().await.unwrap();
        let holder = holder_db.connect().unwrap();
        holder.execute_batch("BEGIN EXCLUSIVE;").await.unwrap();

        let snapshot_for_open = snapshot.clone();
        let opener = tokio::spawn(async move { Database::open(&snapshot_for_open).await });
        tokio::time::sleep(Duration::from_millis(450)).await;
        holder.execute_batch("COMMIT;").await.unwrap();
        drop(holder);
        drop(holder_db);

        let (opened, _) = opener.await.unwrap().unwrap();
        drop(opened);

        // Many openers racing on a fresh VACUUM INTO snapshot (rollback mode
        // transitioning to WAL) all succeed without SQLITE_BUSY_RECOVERY.
        let snapshot2 = tmp.path().join("snapshot2.db");
        let (db, _) = Database::open(&source).await.unwrap();
        db.conn()
            .execute("VACUUM INTO ?1", [snapshot2.to_str().unwrap()])
            .await
            .unwrap();
        drop(db);

        let tasks: Vec<_> = (0..16)
            .map(|_| {
                let p = snapshot2.clone();
                tokio::spawn(async move { Database::open(&p).await })
            })
            .collect();
        for task in tasks {
            let (db, _) = task.await.unwrap().unwrap();
            assert!(db.quick_check().await.unwrap());
        }
    }

    #[test]
    fn backoff_grows_exponentially_and_stays_small() {
        use std::time::Duration;
        assert_eq!(connect_retry_backoff(1), Duration::from_millis(20));
        assert_eq!(connect_retry_backoff(2), Duration::from_millis(40));
        assert_eq!(connect_retry_backoff(3), Duration::from_millis(80));
        assert_eq!(connect_retry_backoff(4), Duration::from_millis(160));
    }

    #[tokio::test]
    async fn staging_bulk_load_matches_initialize_schema_and_runtime_state() {
        use std::collections::BTreeSet;

        use crate::types::{Edge, EdgeKind, Node, NodeKind, Visibility};

        let make_node = |id: &str, kind: NodeKind, name: &str, parent_id: Option<&str>| Node {
            id: id.to_string(),
            kind,
            name: name.to_string(),
            qualified_name: name.to_string(),
            file_path: "src/lib.rs".to_string(),
            start_line: 1,
            attrs_start_line: 1,
            end_line: 5,
            start_column: 0,
            end_column: 1,
            signature: Some(format!("fn {name}()")),
            docstring: Some(format!("Doc for {name}")),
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
            updated_at: 1,
            parent_id: parent_id.map(str::to_string),
        };

        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("staged.db");
        let db = Database::initialize_for_staging(&db_path).await.unwrap();

        let nodes = vec![
            make_node("t1", NodeKind::Trait, "Runner", None),
            make_node("tm1", NodeKind::Method, "execute", Some("t1")),
            make_node("c1", NodeKind::Struct, "FastRunner", None),
            make_node("cm1", NodeKind::Method, "execute", Some("c1")),
            make_node("caller1", NodeKind::Function, "preFinalizeFn", None),
        ];
        db.insert_nodes_bulk(&nodes).await.unwrap();
        db.insert_edges_bulk_unchecked(&[
            Edge {
                source: "c1".to_string(),
                target: "t1".to_string(),
                kind: EdgeKind::Implements,
                line: Some(10),
                resolved_by: None,
            },
            Edge {
                source: "caller1".to_string(),
                target: "tm1".to_string(),
                kind: EdgeKind::Calls,
                line: Some(42),
                resolved_by: None,
            },
        ])
        .await
        .unwrap();

        db.finish_staging_bulk_load().await.unwrap();

        let scalar_i64 = |sql: &'static str| {
            let conn = db.conn().clone();
            async move {
                let mut rows = conn.query(sql, ()).await.unwrap();
                rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
            }
        };
        let scalar_string = |sql: &'static str| {
            let conn = db.conn().clone();
            async move {
                let mut rows = conn.query(sql, ()).await.unwrap();
                rows.next()
                    .await
                    .unwrap()
                    .unwrap()
                    .get::<String>(0)
                    .unwrap()
            }
        };

        assert_eq!(scalar_i64("PRAGMA user_version").await, 19);
        assert_eq!(scalar_i64("PRAGMA application_id").await, 0x5453_5354);
        assert_eq!(scalar_i64("PRAGMA foreign_keys").await, 1);
        assert_eq!(
            scalar_string("PRAGMA journal_mode")
                .await
                .to_ascii_lowercase(),
            "delete"
        );
        // PRAGMA synchronous = NORMAL is 1.
        assert_eq!(scalar_i64("PRAGMA synchronous").await, 1);

        let wal_path = format!("{}-wal", db_path.display());
        let shm_path = format!("{}-shm", db_path.display());
        assert!(
            !Path::new(&wal_path).exists(),
            "unexpected WAL sidecar: {wal_path}"
        );
        assert!(
            !Path::new(&shm_path).exists(),
            "unexpected SHM sidecar: {shm_path}"
        );

        let indexes_for = |table: &'static str| {
            let conn = db.conn().clone();
            async move {
                let mut rows = conn
                    .query(
                        "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = ?1",
                        [table],
                    )
                    .await
                    .unwrap();
                let mut out = BTreeSet::new();
                while let Some(row) = rows.next().await.unwrap() {
                    out.insert(row.get::<String>(0).unwrap());
                }
                out
            }
        };

        assert!(
            indexes_for("unresolved_refs").await.is_empty(),
            "staging DB must omit write-only unresolved_refs indexes"
        );

        let expected_nodes: BTreeSet<String> = [
            "idx_nodes_kind",
            "idx_nodes_name",
            "idx_nodes_qualified_name",
            "idx_nodes_file_path_start_line",
            "idx_nodes_lower_name",
            "idx_nodes_parent_id",
        ]
        .into_iter()
        .map(str::to_string)
        .collect();
        let node_indexes = indexes_for("nodes").await;
        assert!(
            !node_indexes.contains("idx_nodes_file_path"),
            "staging DB must omit redundant idx_nodes_file_path"
        );
        for idx in &expected_nodes {
            assert!(node_indexes.contains(idx), "missing nodes index: {idx}");
        }

        // executable_body_fts keeps detail=full so quoted snake_case identifier queries
        // (tokenized on `_` into implicit phrases) and bm25() continue to work.
        db.conn()
            .execute(
                "INSERT INTO executable_body_fts (node_id, file_path, body) VALUES (?1, ?2, ?3)",
                [
                    "n1",
                    "src/lib.rs",
                    "def discover_widget(): return preconditioner",
                ],
            )
            .await
            .unwrap();
        db.conn()
            .execute(
                "INSERT INTO executable_body_fts (node_id, file_path, body) VALUES (?1, ?2, ?3)",
                ["n2", "src/other.rs", "matrix vector multiply"],
            )
            .await
            .unwrap();
        let fts_count = |expr: &'static str| {
            let conn = db.conn().clone();
            async move {
                let mut rows = conn
                    .query(
                        "SELECT COUNT(*) FROM executable_body_fts WHERE executable_body_fts MATCH ?1",
                        [expr],
                    )
                    .await
                    .unwrap();
                rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
            }
        };
        assert_eq!(fts_count("\"discover_widget\"").await, 1);
        assert_eq!(fts_count("(\"preco\"* AND \"widget\"*)").await, 1);
        assert_eq!(fts_count("(\"preco\"* OR \"multi\"*)").await, 2);
        let mut bm25_rows = db
            .conn()
            .query(
                "SELECT node_id, bm25(executable_body_fts) FROM executable_body_fts WHERE executable_body_fts MATCH ?1 ORDER BY 2",
                ["\"discover_widget\""],
            )
            .await
            .unwrap();
        let hit = bm25_rows
            .next()
            .await
            .unwrap()
            .expect("expected quoted snake_case bm25 hit");
        assert_eq!(hit.get::<String>(0).unwrap(), "n1");
        assert!(bm25_rows.next().await.unwrap().is_none());

        let expected_edges: BTreeSet<String> = [
            "idx_edges_source_kind",
            "idx_edges_target_kind",
            "idx_edges_kind",
            "idx_edges_unique",
        ]
        .into_iter()
        .map(str::to_string)
        .collect();
        let edge_indexes = indexes_for("edges").await;
        for idx in &expected_edges {
            assert!(edge_indexes.contains(idx), "missing edges index: {idx}");
        }

        assert!(
            indexes_for("trait_dispatch_callers")
                .await
                .contains("idx_trait_dispatch_callers_concrete"),
            "missing idx_trait_dispatch_callers_concrete"
        );

        // nodes_fts is populated for pre-finalize rows.
        let mut fts_rows = db
            .conn()
            .query(
                "SELECT COUNT(*) FROM nodes_fts WHERE nodes_fts MATCH 'preFinalizeFn'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(
            fts_rows
                .next()
                .await
                .unwrap()
                .unwrap()
                .get::<i64>(0)
                .unwrap(),
            1
        );

        // nodes_fts insert trigger fires after finalization.
        db.insert_nodes_bulk(&[make_node(
            "caller2",
            NodeKind::Function,
            "postFinalizeFn",
            None,
        )])
        .await
        .unwrap();
        let mut fts_rows_after = db
            .conn()
            .query(
                "SELECT COUNT(*) FROM nodes_fts WHERE nodes_fts MATCH 'postFinalizeFn'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(
            fts_rows_after
                .next()
                .await
                .unwrap()
                .unwrap()
                .get::<i64>(0)
                .unwrap(),
            1
        );

        // trait_dispatch_callers is populated for implements + calls.
        let mut td_rows = db
            .conn()
            .query(
                "SELECT concrete_method_id, trait_method_id, caller_id, line \
                 FROM trait_dispatch_callers",
                (),
            )
            .await
            .unwrap();
        let row = td_rows.next().await.unwrap().expect("expected td row");
        assert_eq!(row.get::<String>(0).unwrap(), "cm1");
        assert_eq!(row.get::<String>(1).unwrap(), "tm1");
        assert_eq!(row.get::<String>(2).unwrap(), "caller1");
        assert_eq!(row.get::<i64>(3).unwrap(), 42);
        assert!(td_rows.next().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn staging_bulk_load_with_dispatch_inserts_precomputed_rows() {
        use crate::types::{Edge, EdgeKind, Node, NodeKind, Visibility};

        let make_node = |id: &str, kind: NodeKind, name: &str, parent_id: Option<&str>| Node {
            id: id.to_string(),
            kind,
            name: name.to_string(),
            qualified_name: name.to_string(),
            file_path: "src/lib.rs".to_string(),
            start_line: 1,
            attrs_start_line: 1,
            end_line: 5,
            start_column: 0,
            end_column: 1,
            signature: Some(format!("fn {name}()")),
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
            updated_at: 1,
            parent_id: parent_id.map(str::to_string),
        };

        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("staged_dispatch.db");
        let db = Database::initialize_for_staging(&db_path).await.unwrap();

        // Populate a valid implements+calls graph that the 4-way JOIN would match;
        // finish_staging_bulk_load_with_dispatch must skip the JOIN and insert only
        // the caller-supplied rows.
        db.insert_nodes_bulk(&[
            make_node("t_join", NodeKind::Trait, "JoinTrait", None),
            make_node("tm_join", NodeKind::Method, "run", Some("t_join")),
            make_node("c_join", NodeKind::Struct, "JoinImpl", None),
            make_node("cm_join", NodeKind::Method, "run", Some("c_join")),
            make_node("caller_join", NodeKind::Function, "joinCaller", None),
        ])
        .await
        .unwrap();
        db.insert_edges_bulk_unchecked(&[
            Edge {
                source: "c_join".to_string(),
                target: "t_join".to_string(),
                kind: EdgeKind::Implements,
                line: Some(10),
                resolved_by: None,
            },
            Edge {
                source: "caller_join".to_string(),
                target: "tm_join".to_string(),
                kind: EdgeKind::Calls,
                line: Some(99),
                resolved_by: None,
            },
        ])
        .await
        .unwrap();

        let precomputed = [
            ("cm1", "tm1", "caller1", 42_i64),
            ("cm2", "tm2", "caller's_id", -1_i64),
            ("cm1", "tm1", "caller1", 42_i64), // duplicate ignored
        ];
        db.finish_staging_bulk_load_with_dispatch(&precomputed)
            .await
            .unwrap();

        let mut td_rows = db
            .conn()
            .query(
                "SELECT concrete_method_id, trait_method_id, caller_id, line \
                 FROM trait_dispatch_callers \
                 ORDER BY concrete_method_id, caller_id",
                (),
            )
            .await
            .unwrap();
        let row1 = td_rows.next().await.unwrap().expect("expected first row");
        assert_eq!(row1.get::<String>(0).unwrap(), "cm1");
        assert_eq!(row1.get::<String>(1).unwrap(), "tm1");
        assert_eq!(row1.get::<String>(2).unwrap(), "caller1");
        assert_eq!(row1.get::<i64>(3).unwrap(), 42);
        let row2 = td_rows.next().await.unwrap().expect("expected second row");
        assert_eq!(row2.get::<String>(0).unwrap(), "cm2");
        assert_eq!(row2.get::<String>(1).unwrap(), "tm2");
        assert_eq!(row2.get::<String>(2).unwrap(), "caller's_id");
        assert_eq!(row2.get::<i64>(3).unwrap(), -1);
        assert!(td_rows.next().await.unwrap().is_none());

        let mut idx_rows = db
            .conn()
            .query(
                "SELECT name FROM sqlite_master WHERE type = 'index' AND name IN ('idx_nodes_file_path', 'idx_nodes_file_path_start_line', 'idx_trait_dispatch_callers_concrete')",
                (),
            )
            .await
            .unwrap();
        let mut found = std::collections::BTreeSet::new();
        while let Some(row) = idx_rows.next().await.unwrap() {
            found.insert(row.get::<String>(0).unwrap());
        }
        assert!(!found.contains("idx_nodes_file_path"));
        assert!(found.contains("idx_nodes_file_path_start_line"));
        assert!(found.contains("idx_trait_dispatch_callers_concrete"));
    }
}
