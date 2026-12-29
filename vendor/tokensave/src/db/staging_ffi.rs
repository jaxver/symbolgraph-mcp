//! Direct synchronous `libsql_ffi` bulk-insert loader for local staging DBs.
//!
//! Bypasses `libsql`'s per-row async trait dispatch, SQL string escaping, and
//! `SQLITE_TRANSIENT` copies by preparing each `INSERT` statement once and
//! binding borrowed UTF-8 slices with `SQLITE_STATIC` (`None`).
//!
//! # Safety Contract
//!
//! Every entry point requires a non-null `sqlite3*` obtained from
//! `libsql::Connection::raw_sqlite3_handle`, exclusive synchronous access to
//! that connection for the duration of the call, and no active SQLite
//! transaction on it. Handles are never closed here.

use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int};
use std::ptr;

use libsql_ffi as ffi;

use crate::errors::{Result, TokenSaveError};
use crate::resolution::simple_ref_name;
use crate::types::{
    Edge, EdgeKind, ExecutableBodyDocument, FileRecord, Node, ResolvedBy, UnresolvedRef,
};

/// Non-null zero-length buffer so empty `&str` values bind as SQLite `''`
/// rather than `NULL`.
const EMPTY_TEXT: &[u8] = b"\0";

/// RAII wrapper that finalizes a prepared `sqlite3_stmt` on drop.
struct StmtGuard(*mut ffi::sqlite3_stmt);

impl StmtGuard {
    fn as_ptr(&self) -> *mut ffi::sqlite3_stmt {
        self.0
    }
}

impl Drop for StmtGuard {
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: `self.0` was returned by a successful `sqlite3_prepare_v2`
            // and is finalized exactly once here while the parent `sqlite3*` is
            // still open and exclusively accessed by this function.
            unsafe {
                ffi::sqlite3_finalize(self.0);
            }
            self.0 = ptr::null_mut();
        }
    }
}

/// RAII wrapper around a `BEGIN IMMEDIATE` transaction that rolls back on drop
/// unless [`Self::commit`] succeeds.
struct TxnGuard {
    db: *mut ffi::sqlite3,
    operation: &'static str,
    committed: bool,
}

impl TxnGuard {
    fn begin(db: *mut ffi::sqlite3, operation: &'static str) -> Result<Self> {
        exec_sql(db, c"BEGIN IMMEDIATE", operation)?;
        Ok(Self {
            db,
            operation,
            committed: false,
        })
    }

    fn commit(mut self) -> Result<()> {
        exec_sql(self.db, c"COMMIT", self.operation)?;
        self.committed = true;
        Ok(())
    }
}

impl Drop for TxnGuard {
    fn drop(&mut self) {
        if !self.committed && !self.db.is_null() {
            // SAFETY: `self.db` is valid and exclusively accessed; we ignore
            // rollback errors during unwinding/error cleanup.
            unsafe {
                let _ = ffi::sqlite3_exec(
                    self.db,
                    c"ROLLBACK".as_ptr(),
                    None,
                    ptr::null_mut(),
                    ptr::null_mut(),
                );
            }
        }
    }
}

fn db_err(db: *mut ffi::sqlite3, prefix: &str, operation: &str) -> TokenSaveError {
    let msg = if db.is_null() {
        "null sqlite3 handle".to_string()
    } else {
        // SAFETY: `db` is a valid open connection handle and SQLite owns the
        // returned NUL-terminated error message buffer until the next API call
        // on `db`.
        let ptr = unsafe { ffi::sqlite3_errmsg(db) };
        if ptr.is_null() {
            "unknown sqlite error".to_string()
        } else {
            // SAFETY: `sqlite3_errmsg` returns a valid NUL-terminated C string.
            unsafe { CStr::from_ptr(ptr) }
                .to_string_lossy()
                .into_owned()
        }
    };
    TokenSaveError::Database {
        message: format!("{prefix}: {msg}"),
        operation: operation.to_string(),
    }
}

fn check_raw_db(db: *mut ffi::sqlite3, operation: &str) -> Result<()> {
    if db.is_null() {
        return Err(TokenSaveError::Database {
            message: "raw sqlite3 handle is null".to_string(),
            operation: operation.to_string(),
        });
    }
    Ok(())
}

fn exec_sql(db: *mut ffi::sqlite3, sql: &CStr, operation: &str) -> Result<()> {
    // SAFETY: Caller guarantees `db` is a valid exclusively-accessed handle,
    // and `sql` is a valid NUL-terminated C string. Passing null for `errmsg`
    // avoids leaking SQLite-allocated error strings.
    let rc = unsafe { ffi::sqlite3_exec(db, sql.as_ptr(), None, ptr::null_mut(), ptr::null_mut()) };
    if rc != ffi::SQLITE_OK {
        return Err(db_err(db, "sqlite3_exec failed", operation));
    }
    Ok(())
}

fn prepare(db: *mut ffi::sqlite3, sql: &str, operation: &str) -> Result<StmtGuard> {
    let c_sql = CString::new(sql).map_err(|e| TokenSaveError::Database {
        message: format!("SQL contains embedded NUL: {e}"),
        operation: operation.to_string(),
    })?;
    let mut stmt: *mut ffi::sqlite3_stmt = ptr::null_mut();
    let sql_len =
        c_int::try_from(c_sql.as_bytes_with_nul().len()).map_err(|_| TokenSaveError::Database {
            message: "SQL length exceeds c_int::MAX".to_string(),
            operation: operation.to_string(),
        })?;
    // SAFETY: `db` is a valid exclusively-accessed handle, `c_sql` is valid for
    // `sql_len` bytes including its NUL terminator, and `stmt` is initialized on
    // `SQLITE_OK`.
    let rc =
        unsafe { ffi::sqlite3_prepare_v2(db, c_sql.as_ptr(), sql_len, &mut stmt, ptr::null_mut()) };
    if rc != ffi::SQLITE_OK || stmt.is_null() {
        if !stmt.is_null() {
            // SAFETY: Clean up any partially returned statement on failure.
            unsafe {
                ffi::sqlite3_finalize(stmt);
            }
        }
        return Err(db_err(db, "sqlite3_prepare_v2 failed", operation));
    }
    Ok(StmtGuard(stmt))
}

#[inline]
fn bind_text(
    db: *mut ffi::sqlite3,
    stmt: &StmtGuard,
    idx: c_int,
    s: &str,
    operation: &str,
) -> Result<()> {
    let len = c_int::try_from(s.len()).map_err(|_| TokenSaveError::Database {
        message: format!("text parameter at index {idx} exceeds c_int::MAX bytes"),
        operation: operation.to_string(),
    })?;
    let ptr: *const c_char = if s.is_empty() {
        EMPTY_TEXT.as_ptr().cast()
    } else {
        s.as_ptr().cast()
    };
    // SAFETY: `stmt` is valid and `ptr` points to `len` readable bytes that
    // remain alive and unmodified until `step_done` resets and clears bindings
    // (or `StmtGuard` finalizes on early error), so `SQLITE_STATIC` (`None`)
    // is sound. Embedded NUL bytes and arbitrary UTF-8 are preserved by `len`.
    let rc = unsafe { ffi::sqlite3_bind_text(stmt.as_ptr(), idx, ptr, len, None) };
    if rc != ffi::SQLITE_OK {
        return Err(db_err(db, "sqlite3_bind_text failed", operation));
    }
    Ok(())
}

#[inline]
fn bind_opt_text(
    db: *mut ffi::sqlite3,
    stmt: &StmtGuard,
    idx: c_int,
    opt: Option<&str>,
    operation: &str,
) -> Result<()> {
    match opt {
        Some(s) => bind_text(db, stmt, idx, s, operation),
        None => {
            // SAFETY: `stmt` is a valid prepared statement handle.
            let rc = unsafe { ffi::sqlite3_bind_null(stmt.as_ptr(), idx) };
            if rc != ffi::SQLITE_OK {
                return Err(db_err(db, "sqlite3_bind_null failed", operation));
            }
            Ok(())
        }
    }
}

#[inline]
fn bind_i64(
    db: *mut ffi::sqlite3,
    stmt: &StmtGuard,
    idx: c_int,
    val: i64,
    operation: &str,
) -> Result<()> {
    // SAFETY: `stmt` is a valid prepared statement handle.
    let rc = unsafe { ffi::sqlite3_bind_int64(stmt.as_ptr(), idx, val) };
    if rc != ffi::SQLITE_OK {
        return Err(db_err(db, "sqlite3_bind_int64 failed", operation));
    }
    Ok(())
}

#[inline]
fn bind_opt_i64(
    db: *mut ffi::sqlite3,
    stmt: &StmtGuard,
    idx: c_int,
    opt: Option<i64>,
    operation: &str,
) -> Result<()> {
    match opt {
        Some(val) => bind_i64(db, stmt, idx, val, operation),
        None => {
            // SAFETY: `stmt` is a valid prepared statement handle.
            let rc = unsafe { ffi::sqlite3_bind_null(stmt.as_ptr(), idx) };
            if rc != ffi::SQLITE_OK {
                return Err(db_err(db, "sqlite3_bind_null failed", operation));
            }
            Ok(())
        }
    }
}

#[inline]
fn step_done(db: *mut ffi::sqlite3, stmt: &StmtGuard, operation: &str) -> Result<()> {
    // SAFETY: `stmt` is a valid prepared statement whose bound `SQLITE_STATIC`
    // slices remain alive across `sqlite3_step`. We capture any error message
    // before resetting and always reset + clear bindings so no borrowed pointer
    // can outlive the current iteration.
    let res = unsafe {
        let rc = ffi::sqlite3_step(stmt.as_ptr());
        let res = if rc == ffi::SQLITE_DONE {
            Ok(())
        } else {
            Err(db_err(db, "sqlite3_step failed", operation))
        };
        let _ = ffi::sqlite3_reset(stmt.as_ptr());
        let _ = ffi::sqlite3_clear_bindings(stmt.as_ptr());
        res
    };
    res
}

/// Inserts nodes using a single prepared statement and `SQLITE_STATIC` binds.
///
/// # Safety
///
/// See the module-level `# Safety Contract`.
pub(crate) unsafe fn insert_nodes_bulk_ffi(
    raw_db: *mut ffi::sqlite3,
    nodes: &[Node],
) -> Result<()> {
    const OP: &str = "insert_nodes_bulk";
    if nodes.is_empty() {
        return Ok(());
    }
    check_raw_db(raw_db, OP)?;

    let txn = TxnGuard::begin(raw_db, OP)?;
    // Declared before `stmt` so on any early return/error `stmt` finalizes
    // before `terms` is dropped.
    let mut terms = String::new();
    let stmt = prepare(
        raw_db,
        "INSERT OR REPLACE INTO nodes \
         (id,kind,name,qualified_name,file_path,\
         start_line,end_line,start_column,end_column,\
         docstring,signature,visibility,is_async,\
         branches,loops,returns,max_nesting,\
         unsafe_blocks,unchecked_calls,assertions,updated_at,attrs_start_line,\
         parent_id,cognitive_complexity,distinct_operators,distinct_operands,\
         total_operators,total_operands,search_terms) \
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23,?24,?25,?26,?27,?28,?29)",
        OP,
    )?;

    for node in nodes {
        terms.clear();
        terms.push_str(&crate::text::search_terms(&node.name, &node.qualified_name));

        bind_text(raw_db, &stmt, 1, &node.id, OP)?;
        bind_text(raw_db, &stmt, 2, node.kind.as_str(), OP)?;
        bind_text(raw_db, &stmt, 3, &node.name, OP)?;
        bind_text(raw_db, &stmt, 4, &node.qualified_name, OP)?;
        bind_text(raw_db, &stmt, 5, &node.file_path, OP)?;
        bind_i64(raw_db, &stmt, 6, i64::from(node.start_line), OP)?;
        bind_i64(raw_db, &stmt, 7, i64::from(node.end_line), OP)?;
        bind_i64(raw_db, &stmt, 8, i64::from(node.start_column), OP)?;
        bind_i64(raw_db, &stmt, 9, i64::from(node.end_column), OP)?;
        bind_opt_text(raw_db, &stmt, 10, node.docstring.as_deref(), OP)?;
        bind_opt_text(raw_db, &stmt, 11, node.signature.as_deref(), OP)?;
        bind_text(raw_db, &stmt, 12, node.visibility.as_str(), OP)?;
        bind_i64(raw_db, &stmt, 13, i64::from(node.is_async), OP)?;
        bind_i64(raw_db, &stmt, 14, i64::from(node.branches), OP)?;
        bind_i64(raw_db, &stmt, 15, i64::from(node.loops), OP)?;
        bind_i64(raw_db, &stmt, 16, i64::from(node.returns), OP)?;
        bind_i64(raw_db, &stmt, 17, i64::from(node.max_nesting), OP)?;
        bind_i64(raw_db, &stmt, 18, i64::from(node.unsafe_blocks), OP)?;
        bind_i64(raw_db, &stmt, 19, i64::from(node.unchecked_calls), OP)?;
        bind_i64(raw_db, &stmt, 20, i64::from(node.assertions), OP)?;
        bind_i64(raw_db, &stmt, 21, node.updated_at as i64, OP)?;
        bind_i64(raw_db, &stmt, 22, i64::from(node.attrs_start_line), OP)?;
        bind_opt_text(raw_db, &stmt, 23, node.parent_id.as_deref(), OP)?;
        bind_i64(raw_db, &stmt, 24, i64::from(node.cognitive_complexity), OP)?;
        bind_i64(raw_db, &stmt, 25, i64::from(node.distinct_operators), OP)?;
        bind_i64(raw_db, &stmt, 26, i64::from(node.distinct_operands), OP)?;
        bind_i64(raw_db, &stmt, 27, i64::from(node.total_operators), OP)?;
        bind_i64(raw_db, &stmt, 28, i64::from(node.total_operands), OP)?;
        bind_text(raw_db, &stmt, 29, &terms, OP)?;
        step_done(raw_db, &stmt, OP)?;
    }

    drop(stmt);
    txn.commit()
}

/// Inserts pre-validated, pre-deduplicated non-`Contains` edges via prepared FFI.
///
/// # Safety
///
/// See the module-level `# Safety Contract`.
pub(crate) unsafe fn insert_edges_bulk_unchecked_ffi(
    raw_db: *mut ffi::sqlite3,
    edges: &[Edge],
) -> Result<()> {
    const OP: &str = "insert_edges_bulk_unchecked";
    if edges.is_empty() {
        return Ok(());
    }
    check_raw_db(raw_db, OP)?;

    let txn = TxnGuard::begin(raw_db, OP)?;
    let stmt = prepare(
        raw_db,
        "INSERT INTO edges (source,target,kind,line,resolved_by) VALUES (?1,?2,?3,?4,?5)",
        OP,
    )?;

    for edge in edges {
        debug_assert_ne!(edge.kind, EdgeKind::Contains);
        bind_text(raw_db, &stmt, 1, &edge.source, OP)?;
        bind_text(raw_db, &stmt, 2, &edge.target, OP)?;
        bind_text(raw_db, &stmt, 3, edge.kind.as_str(), OP)?;
        bind_opt_i64(raw_db, &stmt, 4, edge.line.map(i64::from), OP)?;
        bind_opt_i64(raw_db, &stmt, 5, edge.resolved_by.map(ResolvedBy::code), OP)?;
        step_done(raw_db, &stmt, OP)?;
    }

    drop(stmt);
    txn.commit()
}

/// Inserts unresolved references via prepared FFI, populating `reference_leaf`
/// with [`simple_ref_name`].
///
/// # Safety
///
/// See the module-level `# Safety Contract`.
pub(crate) unsafe fn insert_unresolved_refs_bulk_ffi(
    raw_db: *mut ffi::sqlite3,
    refs: &[UnresolvedRef],
) -> Result<()> {
    const OP: &str = "insert_unresolved_refs_bulk";
    if refs.is_empty() {
        return Ok(());
    }
    check_raw_db(raw_db, OP)?;

    let txn = TxnGuard::begin(raw_db, OP)?;
    let stmt = prepare(
        raw_db,
        "INSERT INTO unresolved_refs \
         (from_node_id,reference_name,reference_leaf,reference_kind,line,col,file_path) \
         VALUES (?1,?2,?3,?4,?5,?6,?7)",
        OP,
    )?;

    for uref in refs {
        bind_text(raw_db, &stmt, 1, &uref.from_node_id, OP)?;
        bind_text(raw_db, &stmt, 2, &uref.reference_name, OP)?;
        bind_text(raw_db, &stmt, 3, simple_ref_name(&uref.reference_name), OP)?;
        bind_text(raw_db, &stmt, 4, uref.reference_kind.as_str(), OP)?;
        bind_i64(raw_db, &stmt, 5, i64::from(uref.line), OP)?;
        bind_i64(raw_db, &stmt, 6, i64::from(uref.column), OP)?;
        bind_text(raw_db, &stmt, 7, &uref.file_path, OP)?;
        step_done(raw_db, &stmt, OP)?;
    }

    drop(stmt);
    txn.commit()
}

/// Upserts file records (including `kind`) via prepared FFI.
///
/// # Safety
///
/// See the module-level `# Safety Contract`.
pub(crate) unsafe fn upsert_files_bulk_ffi(
    raw_db: *mut ffi::sqlite3,
    files: &[FileRecord],
) -> Result<()> {
    const OP: &str = "upsert_files_bulk";
    if files.is_empty() {
        return Ok(());
    }
    check_raw_db(raw_db, OP)?;

    let txn = TxnGuard::begin(raw_db, OP)?;
    let stmt = prepare(
        raw_db,
        "INSERT OR REPLACE INTO files \
         (path,content_hash,size,modified_at,indexed_at,node_count,kind) \
         VALUES (?1,?2,?3,?4,?5,?6,?7)",
        OP,
    )?;

    for file in files {
        bind_text(raw_db, &stmt, 1, &file.path, OP)?;
        bind_text(raw_db, &stmt, 2, &file.content_hash, OP)?;
        bind_i64(raw_db, &stmt, 3, file.size as i64, OP)?;
        bind_i64(raw_db, &stmt, 4, file.modified_at, OP)?;
        bind_i64(raw_db, &stmt, 5, file.indexed_at, OP)?;
        bind_i64(raw_db, &stmt, 6, i64::from(file.node_count), OP)?;
        bind_text(raw_db, &stmt, 7, file.kind.as_str(), OP)?;
        step_done(raw_db, &stmt, OP)?;
    }

    drop(stmt);
    txn.commit()
}

/// Inserts executable-body FTS documents via prepared FFI.
///
/// # Safety
///
/// See the module-level `# Safety Contract`.
pub(crate) unsafe fn insert_executable_body_documents_bulk_ffi(
    raw_db: *mut ffi::sqlite3,
    docs: &[ExecutableBodyDocument],
) -> Result<()> {
    const OP: &str = "insert_executable_body_documents_bulk";
    if docs.is_empty() {
        return Ok(());
    }
    check_raw_db(raw_db, OP)?;

    let txn = TxnGuard::begin(raw_db, OP)?;
    let stmt = prepare(
        raw_db,
        "INSERT INTO executable_body_fts (node_id,file_path,body) VALUES (?1,?2,?3)",
        OP,
    )?;

    for doc in docs {
        bind_text(raw_db, &stmt, 1, &doc.node_id, OP)?;
        bind_text(raw_db, &stmt, 2, &doc.file_path, OP)?;
        bind_text(raw_db, &stmt, 3, &doc.body, OP)?;
        step_done(raw_db, &stmt, OP)?;
    }

    drop(stmt);
    txn.commit()
}

/// Inserts precomputed `trait_dispatch_callers` rows via prepared FFI.
///
/// # Safety
///
/// See the module-level `# Safety Contract`.
pub(crate) unsafe fn insert_trait_dispatch_callers_ffi(
    raw_db: *mut ffi::sqlite3,
    rows: &[(&str, &str, &str, i64)],
) -> Result<()> {
    const OP: &str = "finish_staging_bulk_load";
    if rows.is_empty() {
        return Ok(());
    }
    check_raw_db(raw_db, OP)?;

    let txn = TxnGuard::begin(raw_db, OP)?;
    let stmt = prepare(
        raw_db,
        "INSERT OR IGNORE INTO trait_dispatch_callers \
         (concrete_method_id,trait_method_id,caller_id,line) \
         VALUES (?1,?2,?3,?4)",
        OP,
    )?;

    for &(concrete_id, trait_id, caller_id, line) in rows {
        bind_text(raw_db, &stmt, 1, concrete_id, OP)?;
        bind_text(raw_db, &stmt, 2, trait_id, OP)?;
        bind_text(raw_db, &stmt, 3, caller_id, OP)?;
        bind_i64(raw_db, &stmt, 4, line, OP)?;
        step_done(raw_db, &stmt, OP)?;
    }

    drop(stmt);
    txn.commit()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::Database;
    use crate::types::{FileKind, NodeKind, Visibility};

    fn blob_bytes(row: &libsql::Row, idx: i32) -> Vec<u8> {
        row.get::<Vec<u8>>(idx).unwrap()
    }

    fn opt_blob_bytes(row: &libsql::Row, idx: i32) -> Option<Vec<u8>> {
        match row.get_value(idx).unwrap() {
            libsql::Value::Null => None,
            libsql::Value::Blob(b) => Some(b),
            libsql::Value::Text(s) => Some(s.into_bytes()),
            other => panic!("unexpected sqlite value: {other:?}"),
        }
    }

    fn sample_nodes() -> Vec<Node> {
        vec![
            Node {
                id: "n_special\0id".to_string(),
                kind: NodeKind::Function,
                name: "it's\0日本語🚀".to_string(),
                qualified_name: "mod::it's\0GetUserName".to_string(),
                file_path: "src/a'b\0c.rs".to_string(),
                start_line: 1,
                end_line: 10,
                start_column: 2,
                end_column: 3,
                docstring: Some("".to_string()), // empty string, NOT NULL
                signature: None,                 // explicit NULL
                visibility: Visibility::Pub,
                is_async: true,
                branches: 1,
                loops: 2,
                returns: 3,
                max_nesting: 4,
                unsafe_blocks: 5,
                unchecked_calls: 6,
                assertions: 7,
                updated_at: 123_456,
                attrs_start_line: 0,
                parent_id: None,
                cognitive_complexity: 8,
                distinct_operators: 9,
                distinct_operands: 10,
                total_operators: 11,
                total_operands: 12,
            },
            Node {
                id: "n_empty".to_string(),
                kind: NodeKind::Struct,
                name: "".to_string(),
                qualified_name: "pkg::Empty".to_string(),
                file_path: "src/empty.rs".to_string(),
                start_line: 5,
                end_line: 6,
                start_column: 0,
                end_column: 1,
                docstring: None,
                signature: Some("doc's\0日本語🚀".to_string()),
                visibility: Visibility::Private,
                is_async: false,
                branches: 0,
                loops: 0,
                returns: 0,
                max_nesting: 0,
                unsafe_blocks: 0,
                unchecked_calls: 0,
                assertions: 0,
                updated_at: 789,
                attrs_start_line: 4,
                parent_id: Some("n_special\0id".to_string()),
                cognitive_complexity: 0,
                distinct_operators: 0,
                distinct_operands: 0,
                total_operators: 0,
                total_operands: 0,
            },
        ]
    }

    #[tokio::test]
    async fn ffi_matches_sql_batch_row_for_row_including_nul_utf8_empty_and_null() {
        let tmp = tempfile::tempdir().unwrap();
        let ffi_db = Database::initialize_for_staging(&tmp.path().join("ffi.db"))
            .await
            .unwrap();
        let sql_db = Database::initialize_for_staging(&tmp.path().join("sql.db"))
            .await
            .unwrap();

        let nodes = sample_nodes();
        let edges = vec![
            Edge {
                source: "n_special\0id".to_string(),
                target: "n_empty".to_string(),
                kind: EdgeKind::Calls,
                line: Some(42),
                resolved_by: Some(ResolvedBy::ExactMatch),
            },
            Edge {
                source: "n_empty".to_string(),
                target: "n_special\0id".to_string(),
                kind: EdgeKind::Uses,
                line: None,
                resolved_by: None,
            },
        ];
        let refs = vec![
            UnresolvedRef {
                from_node_id: "n_special\0id".to_string(),
                reference_name: "Namespace.It's\0日本語🚀".to_string(),
                reference_kind: EdgeKind::Calls,
                line: 10,
                column: 4,
                file_path: "src/a'b\0c.rs".to_string(),
            },
            UnresolvedRef {
                from_node_id: "n_empty".to_string(),
                reference_name: "".to_string(),
                reference_kind: EdgeKind::Uses,
                line: 0,
                column: 0,
                file_path: "".to_string(),
            },
        ];
        let files = vec![
            FileRecord {
                path: "src/it's\0日本語🚀.rs".to_string(),
                content_hash: "abc".to_string(),
                size: 123,
                modified_at: 456,
                indexed_at: 789,
                node_count: 2,
                kind: FileKind::Code,
            },
            FileRecord {
                path: "".to_string(),
                content_hash: "".to_string(),
                size: 0,
                modified_at: 0,
                indexed_at: 0,
                node_count: 0,
                kind: FileKind::Artifact,
            },
        ];
        let docs = vec![
            ExecutableBodyDocument {
                node_id: "n_special\0id".to_string(),
                file_path: "src/it's\0日本語🚀.rs".to_string(),
                body: "let s = \"it's\0日本語🚀\";".to_string(),
            },
            ExecutableBodyDocument {
                node_id: "n_empty".to_string(),
                file_path: "".to_string(),
                body: "".to_string(),
            },
        ];
        let dispatch = [
            ("cm\0a", "tm'b", "caller日本語🚀", 42_i64),
            ("", "tm2", "caller2", -1_i64),
            ("cm\0a", "tm'b", "caller日本語🚀", 42_i64), // duplicate ignored
        ];

        // Load via FFI.
        // SAFETY: This test holds exclusive access to `ffi_db` with no active
        // transaction while performing synchronous FFI inserts.
        unsafe {
            let raw = ffi_db
                .conn()
                .raw_sqlite3_handle()
                .expect("local libsql connection must expose raw_sqlite3_handle")
                .cast();
            insert_nodes_bulk_ffi(raw, &nodes).unwrap();
            insert_edges_bulk_unchecked_ffi(raw, &edges).unwrap();
            insert_unresolved_refs_bulk_ffi(raw, &refs).unwrap();
            upsert_files_bulk_ffi(raw, &files).unwrap();
            insert_executable_body_documents_bulk_ffi(raw, &docs).unwrap();
            insert_trait_dispatch_callers_ffi(raw, &dispatch).unwrap();
        }

        // Load via SQL-batch reference path.
        let mut node_sql = String::from("BEGIN;\n");
        for node in &nodes {
            node_sql.push_str(
                "INSERT OR REPLACE INTO nodes \
                 (id,kind,name,qualified_name,file_path,\
                 start_line,end_line,start_column,end_column,\
                 docstring,signature,visibility,is_async,\
                 branches,loops,returns,max_nesting,\
                 unsafe_blocks,unchecked_calls,assertions,updated_at,attrs_start_line,\
                 parent_id,cognitive_complexity,distinct_operators,distinct_operands,\
                 total_operators,total_operands,search_terms) VALUES (",
            );
            crate::db::queries::push_quoted_lossless(&mut node_sql, &node.id);
            node_sql.push(',');
            crate::db::queries::push_quoted_lossless(&mut node_sql, node.kind.as_str());
            node_sql.push(',');
            crate::db::queries::push_quoted_lossless(&mut node_sql, &node.name);
            node_sql.push(',');
            crate::db::queries::push_quoted_lossless(&mut node_sql, &node.qualified_name);
            node_sql.push(',');
            crate::db::queries::push_quoted_lossless(&mut node_sql, &node.file_path);
            for v in [
                i64::from(node.start_line),
                i64::from(node.end_line),
                i64::from(node.start_column),
                i64::from(node.end_column),
            ] {
                node_sql.push(',');
                crate::db::queries::push_int(&mut node_sql, v);
            }
            for opt in [node.docstring.as_deref(), node.signature.as_deref()] {
                node_sql.push(',');
                match opt {
                    Some(s) => crate::db::queries::push_quoted_lossless(&mut node_sql, s),
                    None => node_sql.push_str("NULL"),
                }
            }
            node_sql.push(',');
            crate::db::queries::push_quoted_lossless(&mut node_sql, node.visibility.as_str());
            for v in [
                i64::from(node.is_async),
                i64::from(node.branches),
                i64::from(node.loops),
                i64::from(node.returns),
                i64::from(node.max_nesting),
                i64::from(node.unsafe_blocks),
                i64::from(node.unchecked_calls),
                i64::from(node.assertions),
                node.updated_at as i64,
                i64::from(node.attrs_start_line),
            ] {
                node_sql.push(',');
                crate::db::queries::push_int(&mut node_sql, v);
            }
            node_sql.push(',');
            match node.parent_id.as_deref() {
                Some(s) => crate::db::queries::push_quoted_lossless(&mut node_sql, s),
                None => node_sql.push_str("NULL"),
            }
            for v in [
                i64::from(node.cognitive_complexity),
                i64::from(node.distinct_operators),
                i64::from(node.distinct_operands),
                i64::from(node.total_operators),
                i64::from(node.total_operands),
            ] {
                node_sql.push(',');
                crate::db::queries::push_int(&mut node_sql, v);
            }
            node_sql.push(',');
            crate::db::queries::push_quoted_lossless(
                &mut node_sql,
                &crate::text::search_terms(&node.name, &node.qualified_name),
            );
            node_sql.push_str(");\n");
        }
        for edge in &edges {
            node_sql.push_str("INSERT INTO edges (source,target,kind,line,resolved_by) VALUES (");
            crate::db::queries::push_quoted_lossless(&mut node_sql, &edge.source);
            node_sql.push(',');
            crate::db::queries::push_quoted_lossless(&mut node_sql, &edge.target);
            node_sql.push(',');
            crate::db::queries::push_quoted_lossless(&mut node_sql, edge.kind.as_str());
            node_sql.push(',');
            match edge.line {
                Some(l) => crate::db::queries::push_int(&mut node_sql, i64::from(l)),
                None => node_sql.push_str("NULL"),
            }
            node_sql.push(',');
            match edge.resolved_by {
                Some(r) => crate::db::queries::push_int(&mut node_sql, r.code()),
                None => node_sql.push_str("NULL"),
            }
            node_sql.push_str(");\n");
        }
        for uref in &refs {
            node_sql.push_str(
                "INSERT INTO unresolved_refs \
                 (from_node_id,reference_name,reference_leaf,reference_kind,line,col,file_path) VALUES (",
            );
            crate::db::queries::push_quoted_lossless(&mut node_sql, &uref.from_node_id);
            node_sql.push(',');
            crate::db::queries::push_quoted_lossless(&mut node_sql, &uref.reference_name);
            node_sql.push(',');
            crate::db::queries::push_quoted_lossless(
                &mut node_sql,
                simple_ref_name(&uref.reference_name),
            );
            node_sql.push(',');
            crate::db::queries::push_quoted_lossless(&mut node_sql, uref.reference_kind.as_str());
            node_sql.push(',');
            crate::db::queries::push_int(&mut node_sql, i64::from(uref.line));
            node_sql.push(',');
            crate::db::queries::push_int(&mut node_sql, i64::from(uref.column));
            node_sql.push(',');
            crate::db::queries::push_quoted_lossless(&mut node_sql, &uref.file_path);
            node_sql.push_str(");\n");
        }
        for file in &files {
            node_sql.push_str(
                "INSERT OR REPLACE INTO files \
                 (path,content_hash,size,modified_at,indexed_at,node_count,kind) VALUES (",
            );
            crate::db::queries::push_quoted_lossless(&mut node_sql, &file.path);
            node_sql.push(',');
            crate::db::queries::push_quoted_lossless(&mut node_sql, &file.content_hash);
            for v in [
                file.size as i64,
                file.modified_at,
                file.indexed_at,
                i64::from(file.node_count),
            ] {
                node_sql.push(',');
                crate::db::queries::push_int(&mut node_sql, v);
            }
            node_sql.push(',');
            crate::db::queries::push_quoted_lossless(&mut node_sql, file.kind.as_str());
            node_sql.push_str(");\n");
        }
        for doc in &docs {
            node_sql.push_str("INSERT INTO executable_body_fts (node_id,file_path,body) VALUES (");
            crate::db::queries::push_quoted_lossless(&mut node_sql, &doc.node_id);
            node_sql.push(',');
            crate::db::queries::push_quoted_lossless(&mut node_sql, &doc.file_path);
            node_sql.push(',');
            crate::db::queries::push_quoted_lossless(&mut node_sql, &doc.body);
            node_sql.push_str(");\n");
        }
        for &(c, t, caller, line) in &dispatch {
            node_sql.push_str(
                "INSERT OR IGNORE INTO trait_dispatch_callers \
                 (concrete_method_id,trait_method_id,caller_id,line) VALUES (",
            );
            crate::db::queries::push_quoted_lossless(&mut node_sql, c);
            node_sql.push(',');
            crate::db::queries::push_quoted_lossless(&mut node_sql, t);
            node_sql.push(',');
            crate::db::queries::push_quoted_lossless(&mut node_sql, caller);
            node_sql.push(',');
            crate::db::queries::push_int(&mut node_sql, line);
            node_sql.push_str(");\n");
        }
        node_sql.push_str("COMMIT;\n");
        sql_db.conn().execute_batch(&node_sql).await.unwrap();

        // Compare nodes byte-for-byte including empty string vs NULL.
        let nodes_q = "SELECT CAST(id AS BLOB), kind, CAST(name AS BLOB), CAST(qualified_name AS BLOB), \
                       CAST(file_path AS BLOB), start_line, end_line, start_column, end_column, \
                       CAST(docstring AS BLOB), CAST(signature AS BLOB), visibility, is_async, \
                       branches, loops, returns, max_nesting, unsafe_blocks, unchecked_calls, assertions, \
                       updated_at, attrs_start_line, CAST(parent_id AS BLOB), cognitive_complexity, \
                       distinct_operators, distinct_operands, total_operators, total_operands, \
                       CAST(search_terms AS BLOB) \
                       FROM nodes ORDER BY rowid";
        let mut fr = ffi_db.conn().query(nodes_q, ()).await.unwrap();
        let mut sr = sql_db.conn().query(nodes_q, ()).await.unwrap();
        let mut seen = 0usize;
        loop {
            match (fr.next().await.unwrap(), sr.next().await.unwrap()) {
                (Some(a), Some(b)) => {
                    for idx in [0, 2, 3, 4, 28] {
                        assert_eq!(blob_bytes(&a, idx), blob_bytes(&b, idx), "node col {idx}");
                    }
                    for idx in [9, 10, 22] {
                        assert_eq!(
                            opt_blob_bytes(&a, idx),
                            opt_blob_bytes(&b, idx),
                            "node opt col {idx}"
                        );
                    }
                    for idx in [1, 11] {
                        assert_eq!(a.get::<String>(idx).unwrap(), b.get::<String>(idx).unwrap());
                    }
                    for idx in [
                        5, 6, 7, 8, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 23, 24, 25, 26, 27,
                    ] {
                        assert_eq!(a.get::<i64>(idx).unwrap(), b.get::<i64>(idx).unwrap());
                    }
                    // Specifically verify empty docstring stayed '' (Some(b"")), not NULL.
                    if seen == 0 {
                        assert_eq!(opt_blob_bytes(&a, 9), Some(Vec::new()));
                        assert_eq!(opt_blob_bytes(&a, 10), None);
                    }
                    seen += 1;
                }
                (None, None) => break,
                (a, b) => panic!(
                    "node row count mismatch: ffi={:?}, sql={:?}",
                    a.is_some(),
                    b.is_some()
                ),
            }
        }
        assert_eq!(seen, nodes.len());

        // Compare edges.
        let edges_q = "SELECT CAST(source AS BLOB), CAST(target AS BLOB), kind, line, resolved_by \
                       FROM edges ORDER BY rowid";
        let mut fr = ffi_db.conn().query(edges_q, ()).await.unwrap();
        let mut sr = sql_db.conn().query(edges_q, ()).await.unwrap();
        let mut seen = 0usize;
        while let (Some(a), Some(b)) = (fr.next().await.unwrap(), sr.next().await.unwrap()) {
            assert_eq!(blob_bytes(&a, 0), blob_bytes(&b, 0));
            assert_eq!(blob_bytes(&a, 1), blob_bytes(&b, 1));
            assert_eq!(a.get::<String>(2).unwrap(), b.get::<String>(2).unwrap());
            assert_eq!(a.get_value(3).unwrap(), b.get_value(3).unwrap());
            assert_eq!(a.get_value(4).unwrap(), b.get_value(4).unwrap());
            seen += 1;
        }
        assert_eq!(seen, edges.len());

        // Compare unresolved_refs including reference_leaf.
        let refs_q = "SELECT CAST(from_node_id AS BLOB), CAST(reference_name AS BLOB), \
                      CAST(reference_leaf AS BLOB), reference_kind, line, col, CAST(file_path AS BLOB) \
                      FROM unresolved_refs ORDER BY rowid";
        let mut fr = ffi_db.conn().query(refs_q, ()).await.unwrap();
        let mut sr = sql_db.conn().query(refs_q, ()).await.unwrap();
        let mut seen = 0usize;
        while let (Some(a), Some(b)) = (fr.next().await.unwrap(), sr.next().await.unwrap()) {
            for idx in [0, 1, 2, 6] {
                assert_eq!(blob_bytes(&a, idx), blob_bytes(&b, idx), "ref col {idx}");
            }
            assert_eq!(a.get::<String>(3).unwrap(), b.get::<String>(3).unwrap());
            assert_eq!(a.get::<i64>(4).unwrap(), b.get::<i64>(4).unwrap());
            assert_eq!(a.get::<i64>(5).unwrap(), b.get::<i64>(5).unwrap());
            seen += 1;
        }
        assert_eq!(seen, refs.len());

        // Compare files.
        let files_q = "SELECT CAST(path AS BLOB), CAST(content_hash AS BLOB), size, modified_at, \
                       indexed_at, node_count, kind FROM files ORDER BY rowid";
        let mut fr = ffi_db.conn().query(files_q, ()).await.unwrap();
        let mut sr = sql_db.conn().query(files_q, ()).await.unwrap();
        let mut seen = 0usize;
        while let (Some(a), Some(b)) = (fr.next().await.unwrap(), sr.next().await.unwrap()) {
            assert_eq!(blob_bytes(&a, 0), blob_bytes(&b, 0));
            assert_eq!(blob_bytes(&a, 1), blob_bytes(&b, 1));
            for idx in [2, 3, 4, 5] {
                assert_eq!(a.get::<i64>(idx).unwrap(), b.get::<i64>(idx).unwrap());
            }
            assert_eq!(a.get::<String>(6).unwrap(), b.get::<String>(6).unwrap());
            seen += 1;
        }
        assert_eq!(seen, files.len());

        // Compare executable_body_fts.
        let docs_q = "SELECT CAST(node_id AS BLOB), CAST(file_path AS BLOB), CAST(body AS BLOB) \
                      FROM executable_body_fts ORDER BY rowid";
        let mut fr = ffi_db.conn().query(docs_q, ()).await.unwrap();
        let mut sr = sql_db.conn().query(docs_q, ()).await.unwrap();
        let mut seen = 0usize;
        while let (Some(a), Some(b)) = (fr.next().await.unwrap(), sr.next().await.unwrap()) {
            for idx in [0, 1, 2] {
                assert_eq!(blob_bytes(&a, idx), blob_bytes(&b, idx), "doc col {idx}");
            }
            seen += 1;
        }
        assert_eq!(seen, docs.len());

        // Compare trait_dispatch_callers (deduplicated).
        let td_q = "SELECT CAST(concrete_method_id AS BLOB), CAST(trait_method_id AS BLOB), \
                    CAST(caller_id AS BLOB), line FROM trait_dispatch_callers ORDER BY rowid";
        let mut fr = ffi_db.conn().query(td_q, ()).await.unwrap();
        let mut sr = sql_db.conn().query(td_q, ()).await.unwrap();
        let mut seen = 0usize;
        while let (Some(a), Some(b)) = (fr.next().await.unwrap(), sr.next().await.unwrap()) {
            for idx in [0, 1, 2] {
                assert_eq!(blob_bytes(&a, idx), blob_bytes(&b, idx), "td col {idx}");
            }
            assert_eq!(a.get::<i64>(3).unwrap(), b.get::<i64>(3).unwrap());
            seen += 1;
        }
        assert_eq!(seen, 2);
    }

    async fn assert_no_dangling_txn(db: &Database) {
        db.conn().execute("BEGIN", ()).await.unwrap();
        db.conn().execute("ROLLBACK", ()).await.unwrap();
    }

    async fn count_rows(db: &Database, table: &str) -> i64 {
        let mut rows = db
            .conn()
            .query(&format!("SELECT COUNT(*) FROM {table}"), ())
            .await
            .unwrap();
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
    }

    #[tokio::test]
    async fn ffi_txn_guard_rolls_back_on_mid_batch_error() {
        let tmp = tempfile::tempdir().unwrap();
        let (db, _) = Database::initialize(&tmp.path().join("rollback_ffi.db"))
            .await
            .unwrap();

        db.conn()
            .execute_batch(
                "CREATE TRIGGER fail_nodes BEFORE INSERT ON nodes WHEN NEW.name = 'FAIL'
                 BEGIN SELECT RAISE(ABORT, 'node boom'); END;
                 CREATE TRIGGER fail_edges BEFORE INSERT ON edges WHEN NEW.line = 999
                 BEGIN SELECT RAISE(ABORT, 'edge boom'); END;
                 CREATE TRIGGER fail_refs BEFORE INSERT ON unresolved_refs WHEN NEW.line = 999
                 BEGIN SELECT RAISE(ABORT, 'ref boom'); END;
                 CREATE TRIGGER fail_files BEFORE INSERT ON files WHEN NEW.content_hash = 'FAIL'
                 BEGIN SELECT RAISE(ABORT, 'file boom'); END;
                 CREATE TRIGGER fail_td BEFORE INSERT ON trait_dispatch_callers WHEN NEW.line = 999
                 BEGIN SELECT RAISE(ABORT, 'td boom'); END;",
            )
            .await
            .unwrap();

        // 1. nodes
        let mut nodes = sample_nodes();
        let mut bad = nodes[0].clone();
        bad.id = "n_fail".to_string();
        bad.name = "FAIL".to_string();
        nodes.push(bad);
        // SAFETY: Test holds exclusive access to `db` with no active transaction.
        let raw = unsafe { db.conn().raw_sqlite3_handle().unwrap().cast() };
        assert!(unsafe { insert_nodes_bulk_ffi(raw, &nodes) }.is_err());
        assert_eq!(count_rows(&db, "nodes").await, 0);
        assert_no_dangling_txn(&db).await;

        // Seed 1 valid node so FK checks allow the first edge/ref row to pass.
        let seed = sample_nodes().into_iter().next().unwrap();
        assert!(unsafe { insert_nodes_bulk_ffi(raw, &[seed.clone()]) }.is_ok());

        // 2. edges
        let edges = vec![
            Edge {
                source: seed.id.clone(),
                target: seed.id.clone(),
                kind: EdgeKind::Calls,
                line: Some(1),
                resolved_by: None,
            },
            Edge {
                source: seed.id.clone(),
                target: seed.id.clone(),
                kind: EdgeKind::Calls,
                line: Some(999),
                resolved_by: None,
            },
        ];
        assert!(unsafe { insert_edges_bulk_unchecked_ffi(raw, &edges) }.is_err());
        assert_eq!(count_rows(&db, "edges").await, 0);
        assert_no_dangling_txn(&db).await;

        // 3. unresolved_refs
        let refs = vec![
            UnresolvedRef {
                from_node_id: seed.id.clone(),
                reference_name: "ok".to_string(),
                reference_kind: EdgeKind::Calls,
                line: 1,
                column: 0,
                file_path: "a.rs".to_string(),
            },
            UnresolvedRef {
                from_node_id: seed.id.clone(),
                reference_name: "bad".to_string(),
                reference_kind: EdgeKind::Calls,
                line: 999,
                column: 0,
                file_path: "a.rs".to_string(),
            },
        ];
        assert!(unsafe { insert_unresolved_refs_bulk_ffi(raw, &refs) }.is_err());
        assert_eq!(count_rows(&db, "unresolved_refs").await, 0);
        assert_no_dangling_txn(&db).await;

        // 4. files
        let files = vec![
            FileRecord {
                path: "ok.rs".to_string(),
                content_hash: "ok".to_string(),
                size: 1,
                modified_at: 1,
                indexed_at: 1,
                node_count: 1,
                kind: FileKind::Code,
            },
            FileRecord {
                path: "bad.rs".to_string(),
                content_hash: "FAIL".to_string(),
                size: 1,
                modified_at: 1,
                indexed_at: 1,
                node_count: 1,
                kind: FileKind::Code,
            },
        ];
        assert!(unsafe { upsert_files_bulk_ffi(raw, &files) }.is_err());
        assert_eq!(count_rows(&db, "files").await, 0);
        assert_no_dangling_txn(&db).await;

        // 5. trait_dispatch_callers
        let dispatch = [
            ("cm_ok", "tm_ok", "caller_ok", 1_i64),
            ("cm_bad", "tm_bad", "caller_bad", 999_i64),
        ];
        assert!(unsafe { insert_trait_dispatch_callers_ffi(raw, &dispatch) }.is_err());
        assert_eq!(count_rows(&db, "trait_dispatch_callers").await, 0);
        assert_no_dangling_txn(&db).await;

        // 6. executable_body_fts: SQLite forbids triggers on virtual tables, so
        // use a separate DB where the table is a regular table with a BEFORE
        // INSERT trigger to exercise mid-batch rollback for this writer.
        let (fts_db, _) = Database::initialize(&tmp.path().join("rollback_fts_ffi.db"))
            .await
            .unwrap();
        fts_db
            .conn()
            .execute_batch(
                "DROP TABLE executable_body_fts;
                 CREATE TABLE executable_body_fts (node_id TEXT, file_path TEXT, body TEXT);
                 CREATE TRIGGER fail_docs BEFORE INSERT ON executable_body_fts WHEN NEW.body = 'FAIL'
                 BEGIN SELECT RAISE(ABORT, 'doc boom'); END;",
            )
            .await
            .unwrap();
        let docs = vec![
            ExecutableBodyDocument {
                node_id: "n1".to_string(),
                file_path: "a.rs".to_string(),
                body: "ok".to_string(),
            },
            ExecutableBodyDocument {
                node_id: "n2".to_string(),
                file_path: "a.rs".to_string(),
                body: "FAIL".to_string(),
            },
        ];
        // SAFETY: Test holds exclusive access to `fts_db` with no active transaction.
        let fts_raw = unsafe { fts_db.conn().raw_sqlite3_handle().unwrap().cast() };
        assert!(unsafe { insert_executable_body_documents_bulk_ffi(fts_raw, &docs) }.is_err());
        assert_eq!(count_rows(&fts_db, "executable_body_fts").await, 0);
        assert_no_dangling_txn(&fts_db).await;
    }

    #[test]
    fn check_raw_db_rejects_null_and_empty_slices_succeed() {
        assert!(check_raw_db(ptr::null_mut(), "test_op").is_err());

        // SAFETY: Empty slices return before touching `raw_db`.
        unsafe {
            assert!(insert_nodes_bulk_ffi(ptr::null_mut(), &[]).is_ok());
            assert!(insert_edges_bulk_unchecked_ffi(ptr::null_mut(), &[]).is_ok());
            assert!(insert_unresolved_refs_bulk_ffi(ptr::null_mut(), &[]).is_ok());
            assert!(upsert_files_bulk_ffi(ptr::null_mut(), &[]).is_ok());
            assert!(insert_executable_body_documents_bulk_ffi(ptr::null_mut(), &[]).is_ok());
            assert!(insert_trait_dispatch_callers_ffi(ptr::null_mut(), &[]).is_ok());
        }
    }
}
