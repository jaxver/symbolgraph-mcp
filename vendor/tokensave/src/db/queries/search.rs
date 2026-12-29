//! Search queries.
use super::*;
use crate::profile::DbOp;

// ---------------------------------------------------------------------------
// Search
// ---------------------------------------------------------------------------

#[inline]
fn push_quoted_lossless_fast(buf: &mut String, s: &str) {
    if s.as_bytes().iter().any(|&b| b == b'\'' || b == 0) {
        push_quoted_lossless(buf, s);
    } else {
        buf.push('\'');
        buf.push_str(s);
        buf.push('\'');
    }
}

fn format_executable_body_chunk(chunk: &[ExecutableBodyDocument]) -> String {
    let estimated: usize = chunk
        .iter()
        .map(|doc| doc.node_id.len() + doc.file_path.len() + doc.body.len() + 16)
        .sum::<usize>()
        + 128;
    let mut sql = String::with_capacity(estimated);
    sql.push_str("INSERT INTO executable_body_fts (node_id,file_path,body) VALUES ");
    for (i, document) in chunk.iter().enumerate() {
        if i > 0 {
            sql.push(',');
        }
        sql.push('(');
        push_quoted_lossless_fast(&mut sql, &document.node_id);
        sql.push(',');
        push_quoted_lossless_fast(&mut sql, &document.file_path);
        sql.push(',');
        push_quoted_lossless_fast(&mut sql, &document.body);
        sql.push(')');
    }
    sql.push_str(";\n");
    sql
}

/// Converts a raw user query into a safe FTS5 MATCH expression.
///
/// Parameter binding stops SQL injection but does **not** stop FTS5 from
/// parsing the bound string as a query *expression* — `-`, `.`, `:`, `*`,
/// and friends are FTS5 syntax, so a term like `data-api` raises a syntax
/// error (#218). Each whitespace token is stripped of `"` and wrapped as a
/// quoted prefix term (`"token"*`), joined with `OR`. Returns `None` when
/// no tokenizable content remains.
pub(crate) fn to_fts_match_query(query: &str) -> Option<String> {
    let fts_query = query
        .split_whitespace()
        .filter_map(|w| {
            let sanitized: String = w.chars().filter(|c| *c != '"').collect();
            (!sanitized.is_empty()).then(|| format!("\"{sanitized}\"*"))
        })
        .collect::<Vec<_>>()
        .join(" OR ");
    (!fts_query.is_empty()).then_some(fts_query)
}

/// Converts a multi-word query into an FTS5 *phrase* expression.
///
/// [`to_fts_match_query`] joins tokens with `OR`, which is right for a
/// natural-language query but loses an exact phrase entirely: every symbol
/// matching just the common word competes on equal footing, and BM25 then
/// ranks a unique hit inside a large field — a localization catalog stored as
/// one symbol's signature — below hundreds of short generic matches (#362).
/// Matching the phrase as a phrase gives the exact hit its own channel.
/// Returns `None` for single-word queries, where the two forms are identical.
pub(crate) fn to_fts_phrase_query(query: &str) -> Option<String> {
    let words: Vec<String> = query
        .split_whitespace()
        .map(|w| w.chars().filter(|c| *c != '"').collect::<String>())
        .filter(|w| !w.is_empty())
        .collect();
    (words.len() >= 2).then(|| format!("\"{}\"", words.join(" ")))
}

impl Database {
    /// Inserts executable-body FTS documents in chunked multi-row `INSERT`
    /// batches inside one transaction. Formats chunks in parallel via `rayon`
    /// in bounded waves so peak memory stays modest while all cores escape
    /// document bodies.
    pub async fn insert_executable_body_documents_bulk(
        &self,
        documents: &[ExecutableBodyDocument],
    ) -> Result<()> {
        use rayon::iter::ParallelIterator;
        use rayon::slice::ParallelSlice;

        const CHUNK_ROWS: usize = 250;
        const WAVE_CHUNKS: usize = 64;

        if documents.is_empty() {
            return Ok(());
        }
        let _write_guard = self.lock_writes().await;
        // SAFETY: `_write_guard` provides exclusive access to `self.conn()`
        // across this synchronous FFI call, and no SQLite transaction is active.
        if let Some(raw_db) = unsafe { self.conn().raw_sqlite3_handle() } {
            return unsafe {
                crate::db::staging_ffi::insert_executable_body_documents_bulk_ffi(
                    raw_db.cast(),
                    documents,
                )
            };
        }
        self.conn()
            .execute("BEGIN", ())
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to begin executable body bulk insert: {e}"),
                operation: "insert_executable_body_documents_bulk".to_string(),
            })?;
        for wave in documents.chunks(CHUNK_ROWS * WAVE_CHUNKS) {
            let batches: Vec<String> = if wave.len() <= CHUNK_ROWS {
                vec![format_executable_body_chunk(wave)]
            } else {
                wave.par_chunks(CHUNK_ROWS)
                    .map(format_executable_body_chunk)
                    .collect()
            };
            for batch in batches {
                if let Err(e) = self.conn().execute_batch(&batch).await {
                    let _ = self.conn().execute("ROLLBACK", ()).await;
                    return Err(TokenSaveError::Database {
                        message: format!("failed to insert executable body batch: {e}"),
                        operation: "insert_executable_body_documents_bulk".to_string(),
                    });
                }
            }
        }
        if let Err(e) = self.conn().execute("COMMIT", ()).await {
            let _ = self.conn().execute("ROLLBACK", ()).await;
            return Err(TokenSaveError::Database {
                message: format!("failed to commit executable body bulk insert: {e}"),
                operation: "insert_executable_body_documents_bulk".to_string(),
            });
        }
        Ok(())
    }

    /// Replaces executable-body FTS documents in one prepared-statement
    /// transaction. Callers delete stale documents by file before supplying
    /// replacements for incremental indexing; full indexing starts from an
    /// empty table.
    pub async fn insert_executable_body_documents(
        &self,
        documents: &[ExecutableBodyDocument],
    ) -> Result<()> {
        crate::profile::measure_write(
            DbOp::InsertExecutableBodyDocuments,
            documents.len(),
            self.insert_executable_body_documents_unprofiled(documents),
        )
        .await
    }

    /// Unprofiled body of [`Self::insert_executable_body_documents`].
    async fn insert_executable_body_documents_unprofiled(
        &self,
        documents: &[ExecutableBodyDocument],
    ) -> Result<()> {
        if documents.is_empty() {
            return Ok(());
        }
        self.conn()
            .execute("BEGIN", ())
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to begin executable body insert: {e}"),
                operation: "insert_executable_body_documents".to_string(),
            })?;
        let stmt = self
            .conn()
            .prepare(
                "INSERT INTO executable_body_fts (node_id, file_path, body) VALUES (?1, ?2, ?3)",
            )
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to prepare executable body insert: {e}"),
                operation: "insert_executable_body_documents".to_string(),
            })?;
        for document in documents {
            stmt.execute(params![
                document.node_id.as_str(),
                document.file_path.as_str(),
                document.body.as_str(),
            ])
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to insert executable body: {e}"),
                operation: "insert_executable_body_documents".to_string(),
            })?;
            stmt.reset();
        }
        self.conn()
            .execute("COMMIT", ())
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to commit executable body insert: {e}"),
                operation: "insert_executable_body_documents".to_string(),
            })?;
        Ok(())
    }

    /// Searches the persistent executable-body index and returns nodes matched
    /// by at least two distinct conceptual terms. Each term uses a conservative
    /// five-character prefix so prose such as `preconditioner` can retrieve the
    /// conventional local abbreviation `precond`.
    pub async fn search_executable_bodies(
        &self,
        terms: &[String],
        candidate_limit: usize,
    ) -> Result<Vec<(Node, usize)>> {
        if terms.len() < 2 || candidate_limit == 0 {
            return Ok(Vec::new());
        }
        let mut seen = std::collections::HashSet::new();
        let prefixes: Vec<String> = terms
            .iter()
            .filter_map(|term| {
                let prefix = term
                    .chars()
                    .filter(|c| c.is_alphanumeric())
                    .take(5)
                    .collect::<String>()
                    .to_lowercase();
                (prefix.len() >= 4 && seen.insert(prefix.clone())).then_some(prefix)
            })
            .collect();
        if prefixes.len() < 2 {
            return Ok(Vec::new());
        }

        // Ask FTS for documents containing any pair of distinct concepts. This
        // guarantees useful co-occurrence candidates while letting LIMIT stop
        // the index walk early; a BM25 ORDER BY would rank every matching body
        // in a large project before applying the bound.
        let fts_query = (0..prefixes.len())
            .flat_map(|left| {
                let prefixes = &prefixes;
                ((left + 1)..prefixes.len()).map(move |right| {
                    format!("(\"{}\"* AND \"{}\"*)", prefixes[left], prefixes[right])
                })
            })
            .collect::<Vec<_>>()
            .join(" OR ");
        let mut rows = self
            .profiled_query(
                DbOp::SearchExecutableBodies,
                "SELECT node_id, body FROM executable_body_fts
                 WHERE executable_body_fts MATCH ?1
                 LIMIT ?2",
                params![fts_query, candidate_limit as i64],
            )
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to search executable bodies: {e}"),
                operation: "search_executable_bodies".to_string(),
            })?;
        let mut hits = std::collections::HashMap::new();
        while let Some(row) = rows.next().await.map_err(|e| TokenSaveError::Database {
            message: format!("failed to read executable body hit: {e}"),
            operation: "search_executable_bodies".to_string(),
        })? {
            let node_id: String = row.get(0).map_err(|e| TokenSaveError::Database {
                message: format!("failed to read executable body node id: {e}"),
                operation: "search_executable_bodies".to_string(),
            })?;
            let body: String = row.get(1).map_err(|e| TokenSaveError::Database {
                message: format!("failed to read executable body hit: {e}"),
                operation: "search_executable_bodies".to_string(),
            })?;
            let body = body.to_lowercase();
            let matched = prefixes
                .iter()
                .filter(|prefix| {
                    body.split(|c: char| !c.is_alphanumeric())
                        .any(|token| token.starts_with(prefix.as_str()))
                })
                .count();
            if matched >= 2 {
                hits.insert(node_id, matched);
            }
        }

        let ids: Vec<String> = hits.keys().cloned().collect();
        let mut nodes: Vec<(Node, usize)> = self
            .get_nodes_by_ids(&ids)
            .await?
            .into_iter()
            .filter_map(|node| hits.get(&node.id).copied().map(|count| (node, count)))
            .collect();
        nodes.sort_by(|(a, a_hits), (b, b_hits)| {
            b_hits.cmp(a_hits).then_with(|| {
                a.end_line
                    .saturating_sub(a.start_line)
                    .cmp(&b.end_line.saturating_sub(b.start_line))
            })
        });
        Ok(nodes)
    }

    /// Searches nodes by name, qualified name, docstring, or signature.
    ///
    /// Attempts an FTS5 prefix match first. If the FTS index is corrupted,
    /// it is automatically rebuilt and the query retried. If FTS returns no
    /// results, falls back to a `LIKE` query.
    /// Returns symbols whose indexed text contains `query` as an exact phrase.
    ///
    /// Empty for a single-word query, where an ordinary term match is the same
    /// thing. Best-effort: an FTS error yields no hits rather than failing the
    /// caller's search, since this is a supplementary channel (#362).
    pub async fn search_nodes_phrase(
        &self,
        query: &str,
        limit: usize,
    ) -> Result<Vec<SearchResult>> {
        match to_fts_phrase_query(query) {
            Some(phrase) => Ok(self
                .search_nodes_fts(&phrase, limit)
                .await
                .unwrap_or_default()),
            None => Ok(Vec::new()),
        }
    }

    pub async fn search_nodes(&self, query: &str, limit: usize) -> Result<Vec<SearchResult>> {
        debug_assert!(!query.is_empty(), "search_nodes called with empty query");
        debug_assert!(limit > 0, "search_nodes limit must be positive");
        let Some(fts_query) = to_fts_match_query(query) else {
            return Ok(Vec::new());
        };

        // Exact-phrase channel. A caller who types a quoted-sounding phrase is
        // giving the most specific evidence they have; it must not lose to
        // symbols that merely share one common word (#362). Best-effort: any
        // error here falls through to the ordinary path below.
        let phrase_hits: Vec<SearchResult> = match to_fts_phrase_query(query) {
            Some(phrase) => self
                .search_nodes_fts(&phrase, limit)
                .await
                .unwrap_or_default(),
            None => Vec::new(),
        };
        let merge = |general: Vec<SearchResult>| -> Vec<SearchResult> {
            if phrase_hits.is_empty() {
                return general;
            }
            let seen: HashSet<String> = phrase_hits.iter().map(|r| r.node.id.clone()).collect();
            let mut merged = phrase_hits.clone();
            merged.extend(general.into_iter().filter(|r| !seen.contains(&r.node.id)));
            merged.truncate(limit);
            merged
        };

        // Try FTS search, with one self-healing retry on corruption.
        let fts_result = self.search_nodes_fts(&fts_query, limit).await;
        match fts_result {
            Ok(results) if !results.is_empty() => return Ok(merge(results)),
            Ok(_) => {} // empty — fall through to LIKE
            Err(ref e) if Self::is_corruption_error(e) => {
                eprintln!("[tokensave] FTS index corruption detected — rebuilding…");
                if self.rebuild_fts().await.is_ok() {
                    match self.search_nodes_fts(&fts_query, limit).await {
                        Ok(results) if !results.is_empty() => return Ok(merge(results)),
                        Ok(_) => {} // fall through to LIKE
                        Err(e) => return Err(e),
                    }
                }
                // rebuild_fts failed — fall through to LIKE as last resort
            }
            Err(e) => return Err(e),
        }

        // Fallback: LIKE query
        let like_pattern = format!("%{}%", escape_like(query));
        let mut rows = self.profiled_query(DbOp::SearchNodes,
                "SELECT id, kind, name, qualified_name, file_path,
                    start_line, end_line, start_column, end_column,
                    docstring, signature, visibility, is_async, branches, loops, returns, max_nesting, unsafe_blocks, unchecked_calls, assertions, updated_at, attrs_start_line, parent_id, cognitive_complexity, distinct_operators, distinct_operands, total_operators, total_operands
                 FROM nodes
                 WHERE name LIKE ?1 ESCAPE '\\' OR qualified_name LIKE ?1 ESCAPE '\\' OR docstring LIKE ?1 ESCAPE '\\' OR signature LIKE ?1 ESCAPE '\\'
                 LIMIT ?2",
                params![like_pattern.as_str(), limit as i64],
            )
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to execute LIKE query: {e}"),
                operation: "search_nodes".to_string(),
            })?;

        let mut results = Vec::new();
        while let Some(row) = rows.next().await.map_err(|e| TokenSaveError::Database {
            message: format!("failed to read search result: {e}"),
            operation: "search_nodes".to_string(),
        })? {
            let node = row_to_node(&row).map_err(|e| TokenSaveError::Database {
                message: format!("failed to map search result: {e}"),
                operation: "search_nodes".to_string(),
            })?;
            results.push(SearchResult { node, score: 1.0 });
        }
        Ok(merge(results))
    }

    /// Returns the BM25-ranked top-`limit` FTS candidates for one search term.
    ///
    /// Ranking is per term, not repository-wide: the caller quotes a single
    /// prefix term, so `ORDER BY bm25(...)` only scores rows matching that
    /// term before `LIMIT` applies. Without the ordering the returned rows are
    /// effectively arbitrary (ascending rowid), which made context building
    /// miss strongly matching symbols for generic terms like "icon" (#264).
    /// Scores carry the negated BM25 rank (higher = better), matching
    /// `search_nodes_fts` — flattening them to `1.0` erased FTS relevance
    /// before context building's multi-signal reranking ever saw it.
    ///
    /// `file` and `doc` nodes are excluded: this fetch feeds the context
    /// builder's *symbol* candidate pool, and both kinds have their own
    /// surfacing channels (related-files collection, `tokensave_doc`). Left
    /// in, artifact file nodes (#323) and companion docs win raw-BM25 slots
    /// for common terms and displace the code symbols the query is about —
    /// rerank-time down-weighting cannot repair a pool polluted at fetch
    /// time.
    pub async fn search_nodes_bounded(
        &self,
        query: &str,
        limit: usize,
    ) -> Result<Vec<SearchResult>> {
        debug_assert!(
            !query.is_empty(),
            "search_nodes_bounded called with empty query"
        );
        debug_assert!(limit > 0, "search_nodes_bounded limit must be positive");
        let sanitized: String = query.chars().filter(|c| *c != '"').collect();
        if sanitized.is_empty() {
            return Ok(Vec::new());
        }
        let fts_query = format!("\"{sanitized}\"*");
        let result = self.search_nodes_bounded_fts(&fts_query, limit).await;
        if result.as_ref().is_err_and(Self::is_corruption_error) {
            eprintln!("[tokensave] FTS index corruption detected — rebuilding…");
            self.rebuild_fts().await?;
            return self.search_nodes_bounded_fts(&fts_query, limit).await;
        }
        result
    }

    async fn search_nodes_bounded_fts(
        &self,
        fts_query: &str,
        limit: usize,
    ) -> Result<Vec<SearchResult>> {
        let mut rows = self.profiled_query(DbOp::SearchNodesBounded,
                "SELECT n.id, n.kind, n.name, n.qualified_name, n.file_path,
                    n.start_line, n.end_line, n.start_column, n.end_column,
                    n.docstring, n.signature, n.visibility, n.is_async, n.branches, n.loops, n.returns, n.max_nesting, n.unsafe_blocks, n.unchecked_calls, n.assertions, n.updated_at, n.attrs_start_line, n.parent_id, n.cognitive_complexity, n.distinct_operators, n.distinct_operands, n.total_operators, n.total_operands,
                    bm25(nodes_fts, 10.0, 5.0, 1.0, 2.0, 3.0) AS rank
                 FROM nodes_fts
                 JOIN nodes n ON nodes_fts.rowid = n.rowid
                 WHERE nodes_fts MATCH ?1
                   AND n.kind NOT IN ('file', 'doc')
                 ORDER BY rank
                 LIMIT ?2",
                params![fts_query, limit as i64],
            )
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to execute bounded FTS query: {e}"),
                operation: "search_nodes_bounded".to_string(),
            })?;

        let mut results = Vec::new();
        while let Some(row) = rows.next().await.map_err(|e| TokenSaveError::Database {
            message: format!("failed to read bounded search result: {e}"),
            operation: "search_nodes_bounded".to_string(),
        })? {
            let node = row_to_node(&row).map_err(|e| TokenSaveError::Database {
                message: format!("failed to map bounded search result: {e}"),
                operation: "search_nodes_bounded".to_string(),
            })?;
            let rank: f64 = row.get::<f64>(28).map_err(|e| TokenSaveError::Database {
                message: format!("failed to read bounded rank: {e}"),
                operation: "search_nodes_bounded".to_string(),
            })?;
            results.push(SearchResult { node, score: -rank });
        }
        Ok(results)
    }

    /// Executes the FTS5 query and returns ranked results.
    pub(crate) async fn search_nodes_fts(
        &self,
        fts_query: &str,
        limit: usize,
    ) -> Result<Vec<SearchResult>> {
        let mut rows = self.profiled_query(DbOp::SearchNodesFts,
                "SELECT n.id, n.kind, n.name, n.qualified_name, n.file_path,
                    n.start_line, n.end_line, n.start_column, n.end_column,
                    n.docstring, n.signature, n.visibility, n.is_async, n.branches, n.loops, n.returns, n.max_nesting, n.unsafe_blocks, n.unchecked_calls, n.assertions, n.updated_at, n.attrs_start_line, n.parent_id, n.cognitive_complexity, n.distinct_operators, n.distinct_operands, n.total_operators, n.total_operands,
                    bm25(nodes_fts, 10.0, 5.0, 1.0, 2.0, 3.0) AS rank
                 FROM nodes_fts
                 JOIN nodes n ON nodes_fts.rowid = n.rowid
                 WHERE nodes_fts MATCH ?1
                 ORDER BY bm25(nodes_fts, 10.0, 5.0, 1.0, 2.0, 3.0)
                 LIMIT ?2",
                params![fts_query, limit as i64],
            )
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to execute FTS query: {e}"),
                operation: "search_nodes".to_string(),
            })?;

        let mut results = Vec::new();
        while let Some(row) = rows.next().await.map_err(|e| TokenSaveError::Database {
            message: format!("failed to read search result: {e}"),
            operation: "search_nodes".to_string(),
        })? {
            let node = row_to_node(&row).map_err(|e| TokenSaveError::Database {
                message: format!("failed to map search result: {e}"),
                operation: "search_nodes".to_string(),
            })?;
            let rank: f64 = row.get::<f64>(28).map_err(|e| TokenSaveError::Database {
                message: format!("failed to read rank: {e}"),
                operation: "search_nodes".to_string(),
            })?;
            results.push(SearchResult { node, score: -rank });
        }
        Ok(results)
    }

    /// Returns a map of `node_id` → incoming "calls" edge count for the given IDs.
    /// IDs not found in any edge target are omitted from the result.
    pub async fn batch_incoming_call_counts(
        &self,
        node_ids: &[String],
    ) -> Result<std::collections::HashMap<String, u64>> {
        let mut counts = std::collections::HashMap::new();
        if node_ids.is_empty() {
            return Ok(counts);
        }
        let placeholders = build_qmark_placeholders(node_ids.len());
        let sql = format!(
            "SELECT target, COUNT(*) AS cnt FROM edges WHERE target IN ({placeholders}) AND kind = 'calls' GROUP BY target",
        );
        let param_values: Vec<libsql::Value> = node_ids
            .iter()
            .map(|id| libsql::Value::Text(id.clone()))
            .collect();
        let mut rows = self
            .profiled_query(
                DbOp::BatchIncomingCallCounts,
                &sql,
                libsql::params_from_iter(param_values),
            )
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to batch count incoming calls: {e}"),
                operation: "batch_incoming_call_counts".to_string(),
            })?;
        while let Some(row) = rows.next().await.map_err(|e| TokenSaveError::Database {
            message: format!("failed to read batch call count row: {e}"),
            operation: "batch_incoming_call_counts".to_string(),
        })? {
            let id: String = row.get(0).unwrap_or_default();
            let cnt: u64 = row.get::<u64>(1).unwrap_or(0);
            counts.insert(id, cnt);
        }
        Ok(counts)
    }

    /// Finds nodes whose `name` column exactly matches one of the given names
    /// (case-insensitive). Used to supplement FTS results so that perfect
    /// matches are never buried by BM25 noise.
    pub async fn search_nodes_by_exact_name(
        &self,
        names: &[String],
        limit: usize,
    ) -> Result<Vec<Node>> {
        if names.is_empty() || limit == 0 {
            return Ok(Vec::new());
        }
        let placeholders = build_qmark_placeholders(names.len());
        let sql = format!(
            "SELECT id, kind, name, qualified_name, file_path,
                    start_line, end_line, start_column, end_column,
                    docstring, signature, visibility, is_async,
                    branches, loops, returns, max_nesting,
                    unsafe_blocks, unchecked_calls, assertions, updated_at, attrs_start_line, parent_id, cognitive_complexity, distinct_operators, distinct_operands, total_operators, total_operands
             FROM nodes
             WHERE LOWER(name) IN ({placeholders})
             LIMIT ?",
        );
        let mut param_values: Vec<libsql::Value> = names
            .iter()
            .map(|n| libsql::Value::Text(n.to_lowercase()))
            .collect();
        param_values.push(libsql::Value::Integer(limit as i64));

        let mut rows = self
            .profiled_query(
                DbOp::SearchNodesByExactName,
                &sql,
                libsql::params_from_iter(param_values),
            )
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to search by exact name: {e}"),
                operation: "search_nodes_by_exact_name".to_string(),
            })?;

        collect_rows(&mut rows, row_to_node, "search_nodes_by_exact_name").await
    }

    /// Searches `executable_body_fts` using BM25 ordering over content terms and returns
    /// `(Node, distinct_matched_term_count)` sorted by distinct-term coverage then shorter span.
    pub async fn search_executable_bodies_bm25(
        &self,
        terms: &[String],
        limit: usize,
    ) -> Result<Vec<(Node, usize)>> {
        if terms.is_empty() || limit == 0 {
            return Ok(Vec::new());
        }
        let mut seen = std::collections::HashSet::new();
        let clean: Vec<String> = terms
            .iter()
            .filter_map(|t| {
                let s: String = t
                    .chars()
                    .filter(|c| c.is_alphanumeric() || *c == '_')
                    .collect::<String>()
                    .to_lowercase();
                (s.len() >= 3 && seen.insert(s.clone())).then_some(s)
            })
            .take(14)
            .collect();
        if clean.is_empty() {
            return Ok(Vec::new());
        }
        let fts_query = clean
            .iter()
            .map(|t| format!("\"{t}\""))
            .collect::<Vec<_>>()
            .join(" OR ");
        let mut hits: std::collections::HashMap<String, (usize, f64)> =
            std::collections::HashMap::new();
        let mut queries: Vec<(String, usize)> = Vec::new();
        if clean.len() >= 2 {
            let pair_terms: Vec<&str> = clean.iter().take(6).map(String::as_str).collect();
            let pair_query = (0..pair_terms.len())
                .flat_map(|i| {
                    let pt = &pair_terms;
                    ((i + 1)..pt.len()).map(move |j| format!("(\"{}\" AND \"{}\")", pt[i], pt[j]))
                })
                .collect::<Vec<_>>()
                .join(" OR ");
            queries.push((pair_query, limit.max(80)));
        }
        queries.push((fts_query, (limit.saturating_mul(3)).max(120)));

        for (q_str, q_lim) in queries {
            let mut rows = self
                .conn()
                .query(
                    "SELECT node_id, body, bm25(executable_body_fts) as b
                     FROM executable_body_fts
                     WHERE executable_body_fts MATCH ?1
                     ORDER BY b
                     LIMIT ?2",
                    params![q_str, q_lim as i64],
                )
                .await
                .map_err(|e| TokenSaveError::Database {
                    message: format!("failed to bm25-search executable bodies: {e}"),
                    operation: "search_executable_bodies_bm25".to_string(),
                })?;
            while let Some(row) = rows.next().await.map_err(|e| TokenSaveError::Database {
                message: format!("failed to read executable body hit: {e}"),
                operation: "search_executable_bodies_bm25".to_string(),
            })? {
                let node_id: String = row.get(0).unwrap_or_default();
                let body: String = row.get(1).unwrap_or_default();
                let bm25: f64 = row.get(2).unwrap_or(0.0);
                let blow = body.to_lowercase();
                let matched = clean.iter().filter(|t| blow.contains(t.as_str())).count();
                if matched > 0 {
                    hits.entry(node_id)
                        .and_modify(|(m, b)| {
                            *m = (*m).max(matched);
                            *b = (*b).max(-bm25);
                        })
                        .or_insert((matched, -bm25));
                }
            }
        }
        let ids: Vec<String> = hits.keys().cloned().collect();
        let mut nodes: Vec<(Node, usize, f64)> = self
            .get_nodes_by_ids(&ids)
            .await?
            .into_iter()
            .filter_map(|node| hits.get(&node.id).copied().map(|(cnt, bm)| (node, cnt, bm)))
            .collect();
        nodes.sort_by(|(a, ac, ab), (b, bc, bb)| {
            bc.cmp(ac)
                .then_with(|| bb.partial_cmp(ab).unwrap_or(std::cmp::Ordering::Equal))
                .then_with(|| a.file_path.cmp(&b.file_path))
                .then_with(|| a.start_line.cmp(&b.start_line))
        });
        Ok(nodes.into_iter().map(|(n, c, _)| (n, c)).collect())
    }

    /// Finds nodes whose `name` contains the given word as a
    /// case-insensitive substring. Supplements FTS results when the whole
    /// window lacks literal name evidence: BM25 ranks body-text relevance
    /// and can bury a symbol whose name literally contains the query word
    /// below an unrelated cluster that merely mentions it.
    // ponytail: unanchored LIKE scans the nodes table; acceptable at local
    // index sizes, add a trigram/name-token column if find latency grows.
    pub async fn search_nodes_by_name_substring(
        &self,
        word: &str,
        limit: usize,
    ) -> Result<Vec<Node>> {
        if word.is_empty() || limit == 0 {
            return Ok(Vec::new());
        }
        let sql = "SELECT id, kind, name, qualified_name, file_path,
                    start_line, end_line, start_column, end_column,
                    docstring, signature, visibility, is_async,
                    branches, loops, returns, max_nesting,
                    unsafe_blocks, unchecked_calls, assertions, updated_at, attrs_start_line, parent_id, cognitive_complexity, distinct_operators, distinct_operands, total_operators, total_operands
             FROM nodes
             WHERE LOWER(name) LIKE '%' || LOWER(?1) || '%' ESCAPE '\\'
               AND kind != 'use'
             LIMIT ?";
        let param_values: Vec<libsql::Value> = vec![
            libsql::Value::Text(crate::db::queries::escape_like(&word.to_lowercase())),
            libsql::Value::Integer(limit as i64),
        ];

        let mut rows = self
            .conn()
            .query(sql, libsql::params_from_iter(param_values))
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to search by name substring: {e}"),
                operation: "search_nodes_by_name_substring".to_string(),
            })?;

        collect_rows(&mut rows, row_to_node, "search_nodes_by_name_substring").await
    }

    /// Like [`Self::search_nodes_by_name_substring`], but returns the best name matches first
    /// instead of table order: names that start with `word` in its own case at a word boundary
    /// (`Support` -> `SupportBundleService`, `Support_x`), then case-insensitive prefixes, then
    /// other substrings, shorter names first. With hundreds of `*support*` names an unordered
    /// `LIMIT` dropped every `Support*` class.
    pub async fn search_nodes_by_name_substring_ranked(
        &self,
        word: &str,
        limit: usize,
    ) -> Result<Vec<Node>> {
        if word.is_empty() || limit == 0 {
            return Ok(Vec::new());
        }
        let sql = "SELECT id, kind, name, qualified_name, file_path,
                    start_line, end_line, start_column, end_column,
                    docstring, signature, visibility, is_async,
                    branches, loops, returns, max_nesting,
                    unsafe_blocks, unchecked_calls, assertions, updated_at, attrs_start_line, parent_id, cognitive_complexity, distinct_operators, distinct_operands, total_operators, total_operands
             FROM nodes
             WHERE LOWER(name) LIKE '%' || ?1 || '%' ESCAPE '\\'
               AND kind != 'use'
             ORDER BY CASE
                        WHEN name = ?2 OR name GLOB ?3 THEN 0
                        WHEN LOWER(name) LIKE ?1 || '%' ESCAPE '\\' THEN 1
                        ELSE 2
                      END,
                      LENGTH(name), name
             LIMIT ?4";
        let glob_word: String = word
            .chars()
            .map(|c| match c {
                '*' | '?' | '[' | ']' => format!("[{c}]"),
                other => other.to_string(),
            })
            .collect();
        let param_values: Vec<libsql::Value> = vec![
            libsql::Value::Text(crate::db::queries::escape_like(&word.to_lowercase())),
            libsql::Value::Text(word.to_string()),
            libsql::Value::Text(format!("{glob_word}[A-Z_0-9]*")),
            libsql::Value::Integer(limit as i64),
        ];

        let mut rows = self
            .conn()
            .query(sql, libsql::params_from_iter(param_values))
            .await
            .map_err(|e| TokenSaveError::Database {
                message: format!("failed to search by ranked name substring: {e}"),
                operation: "search_nodes_by_name_substring_ranked".to_string(),
            })?;

        collect_rows(
            &mut rows,
            row_to_node,
            "search_nodes_by_name_substring_ranked",
        )
        .await
    }

    /// Returns `true` if the error is a failed schema migration (see
    /// [`crate::db::migrations::MIGRATION_FAILED`]).
    pub fn is_migration_error(e: &TokenSaveError) -> bool {
        matches!(
            e,
            TokenSaveError::Database { operation, .. }
                if operation == crate::db::migrations::MIGRATION_FAILED
        )
    }

    /// Returns `true` if the error indicates `SQLite` database corruption.
    pub fn is_corruption_error(e: &TokenSaveError) -> bool {
        match e {
            TokenSaveError::Database { message, .. } => {
                message.contains("file is not a database")
                    || message.contains("malformed")
                    || message.contains("corrupt")
                    || message.contains("disk image")
            }
            _ => false,
        }
    }
}
