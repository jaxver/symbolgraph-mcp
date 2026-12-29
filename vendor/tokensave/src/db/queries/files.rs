//! File-record queries.
use super::*;
use crate::profile::DbOp;

// ---------------------------------------------------------------------------
// File operations
// ---------------------------------------------------------------------------

impl Database {
    /// Batch upserts file records (including `kind`) using chunked multi-row
    /// `INSERT OR REPLACE` batches inside one transaction.
    pub async fn upsert_files_bulk(&self, files: &[FileRecord]) -> Result<()> {
        if files.is_empty() {
            return Ok(());
        }
        let _write_guard = self.lock_writes().await;
        // SAFETY: `_write_guard` provides exclusive access to `self.conn()`
        // across this synchronous FFI call, and no SQLite transaction is active.
        if let Some(raw_db) = unsafe { self.conn().raw_sqlite3_handle() } {
            return unsafe { crate::db::staging_ffi::upsert_files_bulk_ffi(raw_db.cast(), files) };
        }
        self.conn()
            .execute("BEGIN", ())
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to begin: {e}"),
                operation: "upsert_files_bulk".to_string(),
            })?;
        let mut sql = String::with_capacity(BULK_SQL_FLUSH_BYTES.min(files.len() * 180 + 256));
        for chunk in files.chunks(500) {
            sql.push_str(
                "INSERT OR REPLACE INTO files (path,content_hash,size,modified_at,indexed_at,node_count,kind) VALUES ",
            );
            for (i, file) in chunk.iter().enumerate() {
                if i > 0 {
                    sql.push(',');
                }
                sql.push('(');
                push_quoted_lossless(&mut sql, &file.path);
                sql.push(',');
                push_quoted(&mut sql, &file.content_hash);
                sql.push(',');
                push_int(&mut sql, file.size as i64);
                sql.push(',');
                push_int(&mut sql, file.modified_at);
                sql.push(',');
                push_int(&mut sql, file.indexed_at);
                sql.push(',');
                push_int(&mut sql, i64::from(file.node_count));
                sql.push(',');
                push_quoted(&mut sql, file.kind.as_str());
                sql.push(')');
            }
            sql.push_str(";\n");
            if sql.len() >= BULK_SQL_FLUSH_BYTES {
                if let Err(e) = self.conn().execute_batch(&sql).await {
                    let _ = self.conn().execute("ROLLBACK", ()).await;
                    return Err(TokenSaveError::Database {
                        message: format!("failed to upsert file batch: {e}"),
                        operation: "upsert_files_bulk".to_string(),
                    });
                }
                sql.clear();
            }
        }
        if !sql.is_empty() {
            if let Err(e) = self.conn().execute_batch(&sql).await {
                let _ = self.conn().execute("ROLLBACK", ()).await;
                return Err(TokenSaveError::Database {
                    message: format!("failed to upsert file batch: {e}"),
                    operation: "upsert_files_bulk".to_string(),
                });
            }
        }
        if let Err(e) = self.conn().execute("COMMIT", ()).await {
            let _ = self.conn().execute("ROLLBACK", ()).await;
            return Err(TokenSaveError::Database {
                message: format!("failed to commit: {e}"),
                operation: "upsert_files_bulk".to_string(),
            });
        }
        Ok(())
    }

    /// Inserts or replaces a file record.
    /// Batch upserts multiple file records using raw SQL for throughput.
    pub async fn upsert_files(&self, files: &[FileRecord]) -> Result<()> {
        crate::profile::measure_write(
            DbOp::UpsertFiles,
            files.len(),
            self.upsert_files_unprofiled(files),
        )
        .await
    }

    /// Unprofiled body of [`Self::upsert_files`].
    async fn upsert_files_unprofiled(&self, files: &[FileRecord]) -> Result<()> {
        if files.is_empty() {
            return Ok(());
        }

        self.conn()
            .execute("BEGIN", ())
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to begin: {e}"),
                operation: "upsert_files".to_string(),
            })?;

        let stmt = self.conn()
            .prepare("INSERT OR REPLACE INTO files (path,content_hash,size,modified_at,indexed_at,node_count,kind) VALUES (?1,?2,?3,?4,?5,?6,?7)")
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to prepare: {e}"),
                operation: "upsert_files".to_string(),
            })?;

        for file in files {
            stmt.execute(params![
                file.path.as_str(),
                file.content_hash.as_str(),
                file.size as i64,
                file.modified_at,
                file.indexed_at,
                i64::from(file.node_count),
                file.kind.as_str(),
            ])
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to upsert file: {e}"),
                operation: "upsert_files".to_string(),
            })?;
            stmt.reset();
        }

        self.conn()
            .execute("COMMIT", ())
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to commit: {e}"),
                operation: "upsert_files".to_string(),
            })?;
        Ok(())
    }

    pub async fn upsert_file(&self, file: &FileRecord) -> Result<()> {
        crate::profile::measure_write(DbOp::UpsertFile, 1, self.upsert_file_unprofiled(file)).await
    }

    /// Unprofiled body of [`Self::upsert_file`].
    async fn upsert_file_unprofiled(&self, file: &FileRecord) -> Result<()> {
        self.conn()
            .execute(
                "INSERT OR REPLACE INTO files
                (path, content_hash, size, modified_at, indexed_at, node_count, kind)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    file.path.as_str(),
                    file.content_hash.as_str(),
                    file.size as i64,
                    file.modified_at,
                    file.indexed_at,
                    i64::from(file.node_count),
                    file.kind.as_str(),
                ],
            )
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to upsert file: {e}"),
                operation: "upsert_file".to_string(),
            })?;
        Ok(())
    }

    /// Retrieves a file record by path, returning `None` if not found.
    pub async fn get_file(&self, path: &str) -> Result<Option<FileRecord>> {
        let mut rows = self
            .conn()
            .query(
                "SELECT path, content_hash, size, modified_at, indexed_at, node_count, kind
                 FROM files WHERE path = ?1",
                params![path],
            )
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to query file: {e}"),
                operation: "get_file".to_string(),
            })?;

        match rows.next().await.map_err(|e| TokenSaveError::Database {
            message: format!("failed to read file row: {e}"),
            operation: "get_file".to_string(),
        })? {
            Some(row) => {
                let file = row_to_file(&row).map_err(|e| TokenSaveError::Database {
                    message: format!("failed to map file row: {e}"),
                    operation: "get_file".to_string(),
                })?;
                Ok(Some(file))
            }
            None => Ok(None),
        }
    }

    /// Lists a bounded, deterministic batch of indexed paths for .NET discovery.
    pub(crate) async fn dotnet_paths(
        &self,
        prefix: Option<&str>,
        resources: bool,
    ) -> Result<Vec<String>> {
        use crate::dotnet::constants::{CONFIG_EXT, MAX_FILES, RESX_EXT, SOURCE_EXT};

        let mut rows = self
            .conn()
            .query(
                "SELECT path FROM files
             WHERE (?1 IS NULL OR path = ?1 OR substr(path, 1, length(?1) + 1) = ?1 || '/')
               AND (lower(substr(path, -length(?2) - 1)) = '.' || ?2
                 OR (?3 AND lower(substr(path, -length(?4) - 1)) = '.' || ?4)
                 OR (?3 AND lower(substr(path, -length(?5) - 1)) = '.' || ?5))
             ORDER BY lower(substr(path, -length(?2) - 1)) = '.' || ?2, path
             LIMIT ?6",
                params![
                    prefix,
                    SOURCE_EXT,
                    resources,
                    RESX_EXT,
                    CONFIG_EXT,
                    (MAX_FILES + 1) as i64
                ],
            )
            .await?;
        let mut paths = Vec::new();
        while let Some(row) = rows.next().await? {
            paths.push(row.get(0)?);
        }
        Ok(paths)
    }

    /// Returns all file records.
    pub async fn get_all_files(&self) -> Result<Vec<FileRecord>> {
        let mut rows = self
            .conn()
            .query(
                "SELECT path, content_hash, size, modified_at, indexed_at, node_count, kind FROM files",
                (),
            )
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to query all files: {e}"),
                operation: "get_all_files".to_string(),
            })?;

        collect_rows(&mut rows, row_to_file, "get_all_files").await
    }

    /// Returns only the source-file records, excluding tracked artifacts.
    ///
    /// Use this wherever "every file" means "every file a language extractor
    /// parsed" — source-text scanners, in particular, which would otherwise
    /// read every tracked schema and fixture looking for code constructs (#323).
    pub async fn get_code_files(&self) -> Result<Vec<FileRecord>> {
        let mut rows = self
            .conn()
            .query(
                "SELECT path, content_hash, size, modified_at, indexed_at, node_count, kind
                 FROM files WHERE kind = 'code'",
                (),
            )
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to query code files: {e}"),
                operation: "get_code_files".to_string(),
            })?;

        collect_rows(&mut rows, row_to_file, "get_code_files").await
    }

    /// Deletes a file record and cascades to delete its nodes first.
    pub async fn delete_file(&self, path: &str) -> Result<()> {
        self.delete_file_graph(path, true).await
    }
}
