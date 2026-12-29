//! Semantic candidate source (feature 004, User Story 3).
//!
//! One embedding per indexed definition symbol, stored in the generation database's vendored
//! `vectors` table as L2-normalized f16 little-endian bytes. Search is brute force over a dense
//! matrix held for the process lifetime. Callers label similarity hits `similarity`; they are
//! never relationship evidence (FR-010).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use half::f16;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokensave::types::{Node, NodeKind};

use crate::profile::{SemanticConfig, SemanticSource};

pub const RECIPE_VERSION: &str = "symbol-text-v1";
pub const POTION_MODEL_ID: &str = "minishlab/potion-code-16M-v2";
pub const POTION_REVISION: &str = "e9d2a44ca6a05ac6685f3b23709ea57eb7352d5b";
pub const POTION_DIMS: usize = 256;
const POTION_WEIGHTS_SHA256: &str =
    "75cf7a6c2171b230ad19b1e7d8e0b1aee86da5a02af8e7cacedd9921d227623c";
/// Files of the pinned Potion snapshot. Each is verified before the model loads.
const POTION_FILES: [(&str, &str); 3] = [
    ("model.safetensors", POTION_WEIGHTS_SHA256),
    (
        "tokenizer.json",
        "107bbdcbad4bff1d299b7a4c3a2fb17c52890688b7dd0e4c9deab79d3c4f3d45",
    ),
    (
        "config.json",
        "148e5691a6fcc553437156859701fba017a1ba5d340b170f17e0f3668fb861a7",
    ),
];
pub const CODERANK_MODEL_ID: &str = "nomic-ai/CodeRankEmbed";
pub const CODERANK_REVISION: &str = "3c4b60807d71f79b43f3c4363786d9493691f8b1";
pub const CODERANK_DIMS: usize = 768;
pub const CODERANK_WEIGHTS_SHA256: &str =
    "827529bcd58aef0d9082e66eeff7e7d53a02f62bd005f841a26b3d3e2fb17ebe";

const BODY_LINE_LIMIT: usize = 20;
const BODY_CHAR_LIMIT: usize = 1000;
const EMBED_BATCH: usize = 256;
#[cfg(feature = "eval-embedding-endpoint")]
const MAX_ENDPOINT_INPUTS: usize = 64;
#[cfg(feature = "eval-embedding-endpoint")]
const ENDPOINT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(300);

#[derive(Debug, thiserror::Error)]
pub enum SemanticError {
    #[error("embedding endpoint unavailable")]
    EndpointUnavailable,
    #[error("embedding endpoint must be a loopback http URL")]
    EndpointNotLoopback,
    #[error("embedding endpoint identity does not match the profile")]
    EndpointIdentityMismatch,
    #[error("embedding endpoint returned an invalid response")]
    EndpointProtocol,
    #[error("embedding endpoint support is not compiled into this build")]
    EndpointDisabled,
    #[error("semantic model is not supported: {0}")]
    UnsupportedModel(String),
    #[error("semantic model file {file} does not match its pinned sha256")]
    WeightsMismatch { file: String },
    #[error("failed to read semantic model file {file}")]
    ModelFile {
        file: String,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to read indexed source file {file}")]
    SourceFile {
        file: String,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to load semantic model: {0}")]
    ModelLoad(String),
    #[error("semantic vector storage failed: {0}")]
    Storage(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EmbeddingIdentity {
    pub model_id: String,
    pub revision: String,
    pub weights_sha256: String,
    pub dims: usize,
    pub recipe_version: String,
}

/// Manifest `embedding` block. Hashed into the generation id only when present.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EmbeddingBlock {
    #[serde(flatten)]
    pub identity: EmbeddingIdentity,
    pub vector_count: usize,
}

impl EmbeddingIdentity {
    pub fn potion() -> Self {
        Self {
            model_id: POTION_MODEL_ID.to_owned(),
            revision: POTION_REVISION.to_owned(),
            weights_sha256: POTION_WEIGHTS_SHA256.to_owned(),
            dims: POTION_DIMS,
            recipe_version: RECIPE_VERSION.to_owned(),
        }
    }

    pub fn coderank() -> Self {
        Self {
            model_id: CODERANK_MODEL_ID.to_owned(),
            revision: CODERANK_REVISION.to_owned(),
            weights_sha256: CODERANK_WEIGHTS_SHA256.to_owned(),
            dims: CODERANK_DIMS,
            recipe_version: RECIPE_VERSION.to_owned(),
        }
    }

    /// Identity for a profile's semantic source. Only the pinned models are supported.
    pub fn for_config(config: &SemanticConfig) -> Result<Option<Self>, SemanticError> {
        match config.source {
            SemanticSource::Off => Ok(None),
            SemanticSource::Potion => Ok(Some(Self::potion())),
            SemanticSource::Endpoint => {
                let model = config.model_id.as_deref().unwrap_or_default();
                let revision = config.revision.as_deref().unwrap_or_default();
                if model != CODERANK_MODEL_ID || revision != CODERANK_REVISION {
                    return Err(SemanticError::UnsupportedModel(format!(
                        "{model}@{revision}"
                    )));
                }
                Ok(Some(Self::coderank()))
            }
        }
    }

    /// Text folded into the generation fingerprint when this identity is present.
    pub fn generation_fragment(&self) -> String {
        format!(
            "embedding={}@{}\nembedding_weights={}\nembedding_dims={}\nembedding_recipe={}\n",
            self.model_id, self.revision, self.weights_sha256, self.dims, self.recipe_version
        )
    }

    /// Key stored with each vector row (`model_id@revision`).
    pub fn model_key(&self) -> String {
        format!("{}@{}", self.model_id, self.revision)
    }
}

/// Fragment hashed into a generation id; empty when the generation has no embeddings.
pub fn generation_fragment(identity: Option<&EmbeddingIdentity>) -> String {
    identity
        .map(EmbeddingIdentity::generation_fragment)
        .unwrap_or_default()
}

pub trait Embedder: Send + Sync {
    fn embed_documents(&self, texts: &[String]) -> Result<Vec<Vec<f32>>, SemanticError>;
    fn embed_query(&self, text: &str) -> Result<Vec<f32>, SemanticError>;
}

/// Definition kinds get an embedding; references, decorators, files, and namespaces do not.
pub fn is_embedded_kind(kind: &NodeKind) -> bool {
    !matches!(
        kind,
        NodeKind::Use
            | NodeKind::AnnotationUsage
            | NodeKind::Decorator
            | NodeKind::File
            | NodeKind::Namespace
    )
}

/// Splits on separators and case boundaries: `GetUserById` → `Get User By Id`, `HTTPServer` → `HTTP Server`.
pub fn split_identifier(text: &str) -> String {
    let chars: Vec<char> = text.chars().collect();
    let mut words: Vec<String> = Vec::new();
    let mut current = String::new();
    for (index, &c) in chars.iter().enumerate() {
        if !c.is_alphanumeric() {
            if !current.is_empty() {
                words.push(std::mem::take(&mut current));
            }
            continue;
        }
        let starts_word = c.is_uppercase()
            && !current.is_empty()
            && (chars[index - 1].is_lowercase()
                || chars[index - 1].is_numeric()
                || (chars[index - 1].is_uppercase()
                    && chars.get(index + 1).is_some_and(|next| next.is_lowercase())));
        if starts_word {
            words.push(std::mem::take(&mut current));
        }
        current.push(c);
    }
    if !current.is_empty() {
        words.push(current);
    }
    words.join(" ")
}

fn collapse_whitespace(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// The `symbol-text-v1` recipe. `file_lines` is the source file split into lines.
pub fn symbol_text(node: &Node, file_lines: &[String]) -> String {
    let kind = split_identifier(&format!("{:?}", node.kind)).to_lowercase();
    let mut text = format!(
        "path: {}\nkind: {}\nname: {}\n",
        node.file_path,
        kind,
        split_identifier(&node.qualified_name)
    );
    if let Some(signature) = node.signature.as_deref().filter(|s| !s.trim().is_empty()) {
        text.push_str(&format!("signature: {}\n", collapse_whitespace(signature)));
    }
    if let Some(doc) = node.docstring.as_deref().filter(|s| !s.trim().is_empty()) {
        text.push_str(&format!("doc: {}\n", collapse_whitespace(doc)));
    }
    let first = (node.start_line.max(1) - 1) as usize;
    let last = (node.end_line as usize)
        .min(file_lines.len())
        .min(first + BODY_LINE_LIMIT);
    if first < last {
        let mut body = String::new();
        for line in &file_lines[first..last] {
            body.push_str(line);
            body.push('\n');
        }
        text.push_str("body:\n");
        text.push_str(&body.chars().take(BODY_CHAR_LIMIT).collect::<String>());
    }
    text
}

/// L2-normalizes and stores as f16 little-endian.
pub fn encode_vector(values: &[f32]) -> Vec<u8> {
    let norm = values.iter().map(|v| v * v).sum::<f32>().sqrt();
    let scale = if norm > 0.0 { 1.0 / norm } else { 1.0 };
    values
        .iter()
        .flat_map(|value| f16::from_f32(value * scale).to_le_bytes())
        .collect()
}

pub fn decode_vector(bytes: &[u8]) -> Vec<f32> {
    bytes
        .chunks_exact(2)
        .map(|pair| f16::from_le_bytes([pair[0], pair[1]]).to_f32())
        .collect()
}

/// Dense row-major matrix of L2-normalized vectors, searched by brute-force dot product.
pub struct VectorIndex {
    dims: usize,
    ids: Vec<String>,
    matrix: Vec<f32>,
}

impl VectorIndex {
    pub fn new(dims: usize, rows: &[(String, Vec<u8>)]) -> Result<Self, SemanticError> {
        let mut ids = Vec::with_capacity(rows.len());
        let mut matrix = Vec::with_capacity(rows.len() * dims);
        for (id, bytes) in rows {
            if bytes.len() != dims * 2 {
                return Err(SemanticError::Storage(format!(
                    "vector for {id} has the wrong width"
                )));
            }
            ids.push(id.clone());
            matrix.extend(decode_vector(bytes));
        }
        Ok(Self { dims, ids, matrix })
    }

    /// Highest cosine similarity first; ties break on node id for determinism.
    pub fn top_k(&self, query: &[f32], k: usize) -> Vec<(String, f32)> {
        let norm = query.iter().map(|v| v * v).sum::<f32>().sqrt();
        if k == 0 || self.dims == 0 || query.len() != self.dims || norm == 0.0 {
            return Vec::new();
        }
        let mut scored: Vec<(usize, f32)> = self
            .matrix
            .chunks_exact(self.dims)
            .enumerate()
            .map(|(row, vector)| {
                let dot: f32 = vector.iter().zip(query).map(|(a, b)| a * b).sum();
                (row, dot / norm)
            })
            .collect();
        scored.sort_by(|a, b| {
            b.1.total_cmp(&a.1)
                .then_with(|| self.ids[a.0].cmp(&self.ids[b.0]))
        });
        scored.truncate(k);
        scored
            .into_iter()
            .map(|(row, score)| (self.ids[row].clone(), score))
            .collect()
    }
}

/// Vectors carried over from the previous generation for files that did not change.
#[derive(Default)]
pub struct VectorReuse {
    pub previous: HashMap<String, Vec<u8>>,
    pub reused_paths: HashSet<String>,
}

fn read_source_lines(repository: &Path, relative: &str) -> Result<Vec<String>, SemanticError> {
    let bytes =
        std::fs::read(repository.join(relative)).map_err(|source| SemanticError::SourceFile {
            file: relative.to_owned(),
            source,
        })?;
    Ok(String::from_utf8_lossy(&bytes)
        .lines()
        .map(str::to_owned)
        .collect())
}

/// One `(node_id, vector)` row per embedded node. Re-embeds only nodes not covered by `reuse`.
pub fn build_vector_rows(
    repository: &Path,
    nodes: &[Node],
    embedder: &dyn Embedder,
    dims: usize,
    reuse: &VectorReuse,
) -> Result<Vec<(String, Vec<u8>)>, SemanticError> {
    let mut vectors: Vec<Option<Vec<u8>>> = vec![None; nodes.len()];
    let mut pending: Vec<(usize, String)> = Vec::new();
    let mut files: HashMap<&str, Vec<String>> = HashMap::new();
    for (index, node) in nodes.iter().enumerate() {
        if !is_embedded_kind(&node.kind) {
            continue;
        }
        if reuse.reused_paths.contains(&node.file_path) {
            if let Some(bytes) = reuse.previous.get(&node.id) {
                vectors[index] = Some(bytes.clone());
                continue;
            }
        }
        if !files.contains_key(node.file_path.as_str()) {
            let lines = read_source_lines(repository, &node.file_path)?;
            files.insert(node.file_path.as_str(), lines);
        }
        let text = symbol_text(node, &files[node.file_path.as_str()]);
        pending.push((index, text));
    }
    for batch in pending.chunks(EMBED_BATCH) {
        let texts: Vec<String> = batch.iter().map(|(_, text)| text.clone()).collect();
        let embedded = embedder.embed_documents(&texts)?;
        if embedded.len() != batch.len() {
            return Err(SemanticError::Storage(
                "embedder returned a different number of vectors".to_owned(),
            ));
        }
        for ((index, _), vector) in batch.iter().zip(embedded) {
            if vector.len() != dims {
                return Err(SemanticError::Storage(format!(
                    "embedder returned width {} for width {dims}",
                    vector.len()
                )));
            }
            vectors[*index] = Some(encode_vector(&vector));
        }
    }
    Ok(nodes
        .iter()
        .zip(vectors)
        .filter_map(|(node, bytes)| bytes.map(|bytes| (node.id.clone(), bytes)))
        .collect())
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// Pinned Potion Code model loaded in process. Weights are verified before the load.
pub struct PotionEmbedder {
    model: model2vec_rs::model::StaticModel,
}

impl PotionEmbedder {
    pub fn load(dir: &Path) -> Result<Self, SemanticError> {
        for (file, pin) in POTION_FILES {
            let bytes =
                std::fs::read(dir.join(file)).map_err(|source| SemanticError::ModelFile {
                    file: file.to_owned(),
                    source,
                })?;
            if sha256_hex(&bytes) != pin {
                return Err(SemanticError::WeightsMismatch {
                    file: file.to_owned(),
                });
            }
        }
        let model = model2vec_rs::model::StaticModel::from_pretrained(dir, None, None, None)
            .map_err(|error| SemanticError::ModelLoad(error.to_string()))?;
        Ok(Self { model })
    }
}

impl Embedder for PotionEmbedder {
    fn embed_documents(&self, texts: &[String]) -> Result<Vec<Vec<f32>>, SemanticError> {
        Ok(self.model.encode(texts))
    }

    fn embed_query(&self, text: &str) -> Result<Vec<f32>, SemanticError> {
        Ok(self.model.encode_single(text))
    }
}

fn storage_error(error: impl std::fmt::Display) -> SemanticError {
    SemanticError::Storage(error.to_string())
}

/// Embeds the indexed definitions of one generation that `reuse` does not cover, then writes all of its
/// vectors in one transaction.
/// Returns the manifest `embedding` block describing the written vectors.
pub async fn write_generation_vectors(
    conn: &libsql::Connection,
    runtime: &SemanticRuntime,
    repository: &Path,
    nodes: &[Node],
    reuse: &VectorReuse,
) -> Result<EmbeddingBlock, SemanticError> {
    let rows = build_vector_rows(
        repository,
        nodes,
        runtime.embedder.as_ref(),
        runtime.identity.dims,
        reuse,
    )?;
    write_vectors(conn, &runtime.identity.model_key(), &rows).await?;
    Ok(EmbeddingBlock {
        identity: runtime.identity.clone(),
        vector_count: rows.len(),
    })
}

fn unix_seconds() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs() as i64)
        .unwrap_or(0)
}

/// Writes rows into the generation database's `vectors` table in one transaction.
pub async fn write_vectors(
    conn: &libsql::Connection,
    model: &str,
    rows: &[(String, Vec<u8>)],
) -> Result<(), SemanticError> {
    if rows.is_empty() {
        return Ok(());
    }
    let created_at = unix_seconds();
    let transaction = conn.transaction().await.map_err(storage_error)?;
    let stmt = transaction
        .prepare(
            "INSERT INTO vectors (node_id, embedding, model, created_at) VALUES (?1, ?2, ?3, ?4)",
        )
        .await
        .map_err(storage_error)?;
    for (node_id, bytes) in rows {
        stmt.execute(libsql::params![
            node_id.as_str(),
            bytes.clone(),
            model,
            created_at
        ])
        .await
        .map_err(storage_error)?;
        stmt.reset();
    }
    transaction.commit().await.map_err(storage_error)
}

pub async fn read_vector_rows(
    conn: &libsql::Connection,
) -> Result<Vec<(String, Vec<u8>)>, SemanticError> {
    let mut rows = conn
        .query(
            "SELECT node_id, embedding FROM vectors ORDER BY node_id",
            (),
        )
        .await
        .map_err(storage_error)?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await.map_err(storage_error)? {
        let node_id: String = row.get(0).map_err(storage_error)?;
        let bytes: Vec<u8> = row.get(1).map_err(storage_error)?;
        out.push((node_id, bytes));
    }
    Ok(out)
}

/// Root of the user model cache. Mirrors `tools/models/fetch-potion.sh`.
fn model_root() -> PathBuf {
    if let Some(root) = std::env::var_os("SYMBOLGRAPH_MODEL_CACHE") {
        return PathBuf::from(root);
    }
    let cache = std::env::var_os("XDG_CACHE_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".cache")))
        .unwrap_or_else(|| PathBuf::from(".cache"));
    cache.join("symbolgraph-mcp").join("models")
}

/// Nearest vectors considered per query before quota filtering.
pub const SIMILARITY_POOL: usize = 32;

/// Identity plus embedder for one profile's semantic source.
#[derive(Clone)]
pub struct SemanticRuntime {
    pub identity: EmbeddingIdentity,
    pub embedder: Arc<dyn Embedder>,
}

#[cfg(test)]
thread_local! {
    static TEST_RUNTIME: std::cell::RefCell<Option<SemanticRuntime>> =
        const { std::cell::RefCell::new(None) };
}

/// Installs a fake runtime on the current thread until the guard drops (tests only).
#[cfg(test)]
pub fn set_test_runtime(runtime: SemanticRuntime) -> TestRuntimeGuard {
    TEST_RUNTIME.with(|slot| *slot.borrow_mut() = Some(runtime));
    TestRuntimeGuard
}

#[cfg(test)]
pub struct TestRuntimeGuard;

#[cfg(test)]
impl Drop for TestRuntimeGuard {
    fn drop(&mut self) {
        TEST_RUNTIME.with(|slot| *slot.borrow_mut() = None);
    }
}

/// Runtime for a profile's semantic source. `Off` never loads a model or constructs a client.
pub fn runtime_for(config: &SemanticConfig) -> Result<Option<SemanticRuntime>, SemanticError> {
    if config.source == SemanticSource::Off {
        return Ok(None);
    }
    #[cfg(test)]
    if let Some(runtime) = TEST_RUNTIME.with(|slot| slot.borrow().clone()) {
        return Ok(Some(runtime));
    }
    let Some(identity) = EmbeddingIdentity::for_config(config)? else {
        return Ok(None);
    };
    let Some(embedder) = embedder_for(config)? else {
        return Ok(None);
    };
    Ok(Some(SemanticRuntime { identity, embedder }))
}

static VECTOR_CACHE: Mutex<Option<(String, Arc<VectorIndex>)>> = Mutex::new(None);

/// Dense matrix for one generation, loaded once per process and reused by later queries.
pub async fn cached_vector_index(
    generation: &str,
    conn: &libsql::Connection,
    dims: usize,
) -> Result<Arc<VectorIndex>, SemanticError> {
    let cached = VECTOR_CACHE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .as_ref()
        .filter(|(cached, _)| cached == generation)
        .map(|(_, index)| Arc::clone(index));
    if let Some(index) = cached {
        return Ok(index);
    }
    let rows = read_vector_rows(conn).await?;
    let index = Arc::new(VectorIndex::new(dims, &rows)?);
    *VECTOR_CACHE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) =
        Some((generation.to_owned(), Arc::clone(&index)));
    Ok(index)
}

/// Nearest symbol ids to the query, most similar first.
pub fn similar_node_ids(
    runtime: &SemanticRuntime,
    index: &VectorIndex,
    query: &str,
) -> Result<Vec<String>, SemanticError> {
    let vector = runtime.embedder.embed_query(query)?;
    Ok(index
        .top_k(&vector, SIMILARITY_POOL)
        .into_iter()
        .map(|(id, _)| id)
        .collect())
}

/// Identity of a loaded embedder: a Potion snapshot by model directory and pinned revision, or an
/// endpoint client by its normalized base URL.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
enum EmbedderKey {
    Potion {
        dir: PathBuf,
        revision: &'static str,
    },
    #[cfg(feature = "eval-embedding-endpoint")]
    Endpoint(String),
}

/// Embedders loaded in this process and reused by later queries. Only successful loads are stored.
static EMBEDDER_CACHE: Mutex<BTreeMap<EmbedderKey, Arc<dyn Embedder>>> =
    Mutex::new(BTreeMap::new());

/// Returns the embedder stored under `key`, running `load` only on a miss. A failed load is not
/// stored, so the next query retries it and reports its error again. Concurrent first loads can
/// both run; the first one stored wins.
fn memoized_embedder(
    key: EmbedderKey,
    load: impl FnOnce() -> Result<Arc<dyn Embedder>, SemanticError>,
) -> Result<Arc<dyn Embedder>, SemanticError> {
    let cached = EMBEDDER_CACHE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(&key)
        .cloned();
    if let Some(embedder) = cached {
        return Ok(embedder);
    }
    let embedder = load()?;
    let mut cache = EMBEDDER_CACHE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let stored = Arc::clone(cache.entry(key).or_insert(embedder));
    Ok(stored)
}

/// Pinned Potion embedder for `dir`: weights are verified and the model loaded once per process.
fn potion_embedder(dir: &Path) -> Result<Arc<dyn Embedder>, SemanticError> {
    let key = EmbedderKey::Potion {
        dir: dir.to_path_buf(),
        revision: POTION_REVISION,
    };
    memoized_embedder(key, || Ok(Arc::new(PotionEmbedder::load(dir)?)))
}

/// Embedder for a profile's semantic source. `Off` constructs nothing.
pub fn embedder_for(config: &SemanticConfig) -> Result<Option<Arc<dyn Embedder>>, SemanticError> {
    match config.source {
        SemanticSource::Off => Ok(None),
        SemanticSource::Potion => {
            let relative = config
                .model_dir
                .as_deref()
                .ok_or_else(|| SemanticError::ModelLoad("profile names no model_dir".to_owned()))?;
            Ok(Some(potion_embedder(&model_root().join(relative))?))
        }
        SemanticSource::Endpoint => endpoint_embedder(config),
    }
}

#[cfg(feature = "eval-embedding-endpoint")]
fn endpoint_embedder(config: &SemanticConfig) -> Result<Option<Arc<dyn Embedder>>, SemanticError> {
    let url = config
        .endpoint_url
        .as_deref()
        .unwrap_or_default()
        .trim_end_matches('/')
        .to_owned();
    let embedder = memoized_embedder(EmbedderKey::Endpoint(url), || {
        Ok(Arc::new(EndpointEmbedder::connect(config)?))
    })?;
    Ok(Some(embedder))
}

#[cfg(not(feature = "eval-embedding-endpoint"))]
fn endpoint_embedder(_config: &SemanticConfig) -> Result<Option<Arc<dyn Embedder>>, SemanticError> {
    Err(SemanticError::EndpointDisabled)
}

/// Evaluation-only client for the loopback CodeRankEmbed endpoint.
#[cfg(feature = "eval-embedding-endpoint")]
pub struct EndpointEmbedder {
    base_url: String,
    agent: ureq::Agent,
}

#[cfg(feature = "eval-embedding-endpoint")]
#[derive(Deserialize)]
struct HealthReply {
    model: String,
    revision: String,
    dims: usize,
}

#[cfg(feature = "eval-embedding-endpoint")]
#[derive(Deserialize)]
struct EmbeddingsReply {
    model: String,
    revision: String,
    data: Vec<EmbeddingItem>,
}

#[cfg(feature = "eval-embedding-endpoint")]
#[derive(Deserialize)]
struct EmbeddingItem {
    index: usize,
    embedding: Vec<f32>,
}

#[cfg(feature = "eval-embedding-endpoint")]
fn endpoint_error(error: ureq::Error) -> SemanticError {
    match error {
        ureq::Error::StatusCode(_) => SemanticError::EndpointProtocol,
        _ => SemanticError::EndpointUnavailable,
    }
}

#[cfg(feature = "eval-embedding-endpoint")]
impl EndpointEmbedder {
    /// Rejects non-loopback URLs before any connection, then checks `/health` identity.
    pub fn connect(config: &SemanticConfig) -> Result<Self, SemanticError> {
        let url = config
            .endpoint_url
            .as_deref()
            .unwrap_or_default()
            .trim_end_matches('/');
        if !crate::profile::loopback_url(&format!("{url}/")) {
            return Err(SemanticError::EndpointNotLoopback);
        }
        let agent = ureq::Agent::new_with_config(
            ureq::Agent::config_builder()
                .timeout_global(Some(ENDPOINT_TIMEOUT))
                .build(),
        );
        let embedder = Self {
            base_url: url.to_owned(),
            agent,
        };
        let health: HealthReply = embedder.get_json("/health")?;
        if health.model != CODERANK_MODEL_ID
            || health.revision != CODERANK_REVISION
            || health.dims != CODERANK_DIMS
        {
            return Err(SemanticError::EndpointIdentityMismatch);
        }
        Ok(embedder)
    }

    fn get_json<T: serde::de::DeserializeOwned>(&self, path: &str) -> Result<T, SemanticError> {
        let mut response = self
            .agent
            .get(format!("{}{path}", self.base_url))
            .call()
            .map_err(endpoint_error)?;
        response
            .body_mut()
            .read_json()
            .map_err(|_| SemanticError::EndpointProtocol)
    }

    fn embed(&self, inputs: &[String], input_type: &str) -> Result<Vec<Vec<f32>>, SemanticError> {
        let body = serde_json::json!({
            "model": CODERANK_MODEL_ID,
            "input": inputs,
            "input_type": input_type,
        });
        let mut response = self
            .agent
            .post(format!("{}/v1/embeddings", self.base_url))
            .send_json(&body)
            .map_err(endpoint_error)?;
        let reply: EmbeddingsReply = response
            .body_mut()
            .read_json()
            .map_err(|_| SemanticError::EndpointProtocol)?;
        if reply.model != CODERANK_MODEL_ID || reply.revision != CODERANK_REVISION {
            return Err(SemanticError::EndpointIdentityMismatch);
        }
        if reply.data.len() != inputs.len() {
            return Err(SemanticError::EndpointProtocol);
        }
        let mut vectors: Vec<Vec<f32>> = vec![Vec::new(); inputs.len()];
        for item in reply.data {
            if item.index >= inputs.len() || item.embedding.len() != CODERANK_DIMS {
                return Err(SemanticError::EndpointProtocol);
            }
            vectors[item.index] = item.embedding;
        }
        if vectors.iter().any(Vec::is_empty) {
            return Err(SemanticError::EndpointProtocol);
        }
        Ok(vectors)
    }
}

#[cfg(feature = "eval-embedding-endpoint")]
impl Embedder for EndpointEmbedder {
    fn embed_documents(&self, texts: &[String]) -> Result<Vec<Vec<f32>>, SemanticError> {
        let mut out = Vec::with_capacity(texts.len());
        for chunk in texts.chunks(MAX_ENDPOINT_INPUTS) {
            out.extend(self.embed(chunk, "document")?);
        }
        Ok(out)
    }

    fn embed_query(&self, text: &str) -> Result<Vec<f32>, SemanticError> {
        self.embed(&[text.to_owned()], "query")?
            .pop()
            .ok_or(SemanticError::EndpointProtocol)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::profile::SemanticSource;
    use tokensave::types::Visibility;

    fn symbol(kind: NodeKind, qualified: &str, file: &str, start: u32, end: u32) -> Node {
        Node {
            id: format!("{file}:{qualified}:{start}"),
            kind,
            name: qualified
                .rsplit(['.', ':'])
                .next()
                .unwrap_or(qualified)
                .to_owned(),
            qualified_name: qualified.to_owned(),
            file_path: file.to_owned(),
            start_line: start,
            attrs_start_line: start,
            end_line: end,
            start_column: 0,
            end_column: 0,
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

    fn lines(text: &[&str]) -> Vec<String> {
        text.iter().map(|line| (*line).to_owned()).collect()
    }

    #[test]
    fn recipe_splits_identifiers_and_includes_path_kind_signature_doc_and_body() {
        let mut node = symbol(
            NodeKind::Method,
            "Sample.Services.GetUserById_v2",
            "src/Users.cs",
            2,
            4,
        );
        node.signature = Some("public User GetUserById(int id)".to_owned());
        node.docstring = Some("Loads a user.".to_owned());
        let file = lines(&[
            "class Users {",
            "  public User GetUserById(int id) {",
            "    return Load(id);",
            "  }",
            "}",
        ]);
        assert_eq!(
            symbol_text(&node, &file),
            "path: src/Users.cs\nkind: method\nname: Sample Services Get User By Id v2\nsignature: public User GetUserById(int id)\ndoc: Loads a user.\nbody:\n  public User GetUserById(int id) {\n    return Load(id);\n  }\n"
        );
    }

    #[test]
    fn recipe_caps_body_at_twenty_lines_and_one_thousand_chars() {
        let long = symbol(NodeKind::Function, "long_fn", "src/long.rs", 1, 50);
        let numbered: Vec<String> = (1..=50).map(|i| format!("line {i}")).collect();
        let body = symbol_text(&long, &numbered);
        let body = body.split("body:\n").nth(1).unwrap();
        assert_eq!(body.lines().count(), 20);
        assert_eq!(body.lines().last(), Some("line 20"));

        let wide = symbol(NodeKind::Function, "wide", "src/wide.rs", 1, 1);
        let body = symbol_text(&wide, &["x".repeat(2000)]);
        let body = body.split("body:\n").nth(1).unwrap();
        assert_eq!(body.chars().count(), 1000);
    }

    #[test]
    fn recipe_omits_body_section_for_symbol_without_body() {
        let constant = symbol(NodeKind::Const, "ORDER_LIMIT", "src/config.cs", 40, 40);
        let text = symbol_text(&constant, &[]);
        assert!(!text.contains("body:"));
        assert!(text.contains("name: ORDER LIMIT\n"));
    }

    #[test]
    fn embedded_kinds_exclude_non_definition_kinds() {
        for kind in [
            NodeKind::Function,
            NodeKind::Method,
            NodeKind::Class,
            NodeKind::Struct,
            NodeKind::Interface,
        ] {
            assert!(is_embedded_kind(&kind), "{kind:?} should be embedded");
        }
        for kind in [
            NodeKind::Use,
            NodeKind::AnnotationUsage,
            NodeKind::Decorator,
            NodeKind::File,
            NodeKind::Namespace,
        ] {
            assert!(!is_embedded_kind(&kind), "{kind:?} should not be embedded");
        }
    }

    #[test]
    fn split_identifier_handles_camel_case_acronyms_and_separators() {
        assert_eq!(split_identifier("GetUserById"), "Get User By Id");
        assert_eq!(split_identifier("HTTPServer"), "HTTP Server");
        assert_eq!(split_identifier("parse_json_v2"), "parse json v2");
        assert_eq!(split_identifier("Ns.Type::method"), "Ns Type method");
    }

    #[test]
    fn vectors_are_l2_normalized_f16_and_round_trip() {
        let bytes = encode_vector(&[3.0, 4.0]);
        assert_eq!(bytes.len(), 4);
        let decoded = decode_vector(&bytes);
        assert!((decoded[0] - 0.6).abs() < 1e-3);
        assert!((decoded[1] - 0.8).abs() < 1e-3);
        let norm: f32 = decoded.iter().map(|v| v * v).sum::<f32>().sqrt();
        assert!((norm - 1.0).abs() < 1e-3);
    }

    #[test]
    fn brute_force_top_k_orders_by_dot_product_and_truncates() {
        let rows = vec![
            ("a".to_owned(), encode_vector(&[1.0, 0.0])),
            ("b".to_owned(), encode_vector(&[0.6, 0.8])),
            ("c".to_owned(), encode_vector(&[0.0, 1.0])),
        ];
        let index = VectorIndex::new(2, &rows).unwrap();
        let hits = index.top_k(&[1.0, 0.1], 2);
        let ids: Vec<&str> = hits.iter().map(|(id, _)| id.as_str()).collect();
        assert_eq!(ids, ["a", "b"]);
        assert!(hits[0].1 >= hits[1].1);
        assert!(index.top_k(&[1.0, 0.0], 0).is_empty());
    }

    #[test]
    fn vector_index_rejects_rows_with_wrong_width() {
        let rows = vec![("a".to_owned(), vec![0_u8; 3])];
        assert!(VectorIndex::new(2, &rows).is_err());
    }

    #[test]
    fn identity_for_maps_profile_sources_and_pins_models() {
        let off = SemanticConfig {
            source: SemanticSource::Off,
            model_dir: None,
            endpoint_url: None,
            model_id: None,
            revision: None,
            quota: 4,
            reserve: 0,
        };
        assert_eq!(EmbeddingIdentity::for_config(&off).unwrap(), None);

        let potion = SemanticConfig {
            source: SemanticSource::Potion,
            model_dir: Some("/models/potion".to_owned()),
            ..off.clone()
        };
        let identity = EmbeddingIdentity::for_config(&potion).unwrap().unwrap();
        assert_eq!(identity.model_id, POTION_MODEL_ID);
        assert_eq!(identity.revision, POTION_REVISION);
        assert_eq!(identity.dims, POTION_DIMS);

        let coderank = SemanticConfig {
            source: SemanticSource::Endpoint,
            endpoint_url: Some("http://127.0.0.1:8765".to_owned()),
            model_id: Some(CODERANK_MODEL_ID.to_owned()),
            revision: Some(CODERANK_REVISION.to_owned()),
            ..off.clone()
        };
        let coderank_identity = EmbeddingIdentity::for_config(&coderank).unwrap().unwrap();
        assert_eq!(coderank_identity.dims, CODERANK_DIMS);
        assert_ne!(
            identity.generation_fragment(),
            coderank_identity.generation_fragment()
        );

        let other = SemanticConfig {
            model_id: Some("other/model".to_owned()),
            ..coderank.clone()
        };
        assert!(EmbeddingIdentity::for_config(&other).is_err());
    }

    #[test]
    fn potion_loader_rejects_weights_that_do_not_match_the_pin() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("model.safetensors"),
            b"not the pinned weights",
        )
        .unwrap();
        let error = PotionEmbedder::load(dir.path())
            .err()
            .expect("a pin mismatch must fail the load");
        assert!(
            matches!(&error, SemanticError::WeightsMismatch { file } if file == "model.safetensors"),
            "unexpected error: {error}"
        );
    }

    struct CountingEmbedder {
        seen: std::sync::atomic::AtomicUsize,
    }

    impl Embedder for CountingEmbedder {
        fn embed_documents(&self, texts: &[String]) -> Result<Vec<Vec<f32>>, SemanticError> {
            self.seen
                .fetch_add(texts.len(), std::sync::atomic::Ordering::SeqCst);
            Ok(texts.iter().map(|_| vec![1.0, 0.0]).collect())
        }
        fn embed_query(&self, _text: &str) -> Result<Vec<f32>, SemanticError> {
            Ok(vec![1.0, 0.0])
        }
    }

    #[test]
    fn potion_pin_mismatch_errors_on_every_query_and_is_never_memoized() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("model.safetensors"),
            b"not the pinned weights",
        )
        .unwrap();
        for _ in 0..2 {
            let error = potion_embedder(dir.path())
                .err()
                .expect("a pin mismatch must fail every load");
            assert!(
                matches!(&error, SemanticError::WeightsMismatch { file } if file == "model.safetensors"),
                "unexpected error: {error}"
            );
        }
    }

    #[test]
    fn memoized_potion_embedder_loads_once_per_model_dir_and_pin() {
        let loads = std::sync::atomic::AtomicUsize::new(0);
        let load = || {
            loads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(Arc::new(CountingEmbedder {
                seen: std::sync::atomic::AtomicUsize::new(0),
            }) as Arc<dyn Embedder>)
        };
        let dir = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        let key = |dir: &tempfile::TempDir| EmbedderKey::Potion {
            dir: dir.path().to_path_buf(),
            revision: POTION_REVISION,
        };
        let first = memoized_embedder(key(&dir), load).unwrap();
        let second = memoized_embedder(key(&dir), load).unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(
            loads.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "a second query reloaded the model"
        );
        memoized_embedder(key(&other), load).unwrap();
        assert_eq!(loads.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    #[test]
    fn failed_embedder_loads_are_retried_and_successful_loads_are_memoized() {
        let attempts = std::sync::atomic::AtomicUsize::new(0);
        let load = || {
            if attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                return Err(SemanticError::ModelLoad("transient failure".to_owned()));
            }
            Ok(Arc::new(CountingEmbedder {
                seen: std::sync::atomic::AtomicUsize::new(0),
            }) as Arc<dyn Embedder>)
        };
        let dir = tempfile::tempdir().unwrap();
        let key = || EmbedderKey::Potion {
            dir: dir.path().to_path_buf(),
            revision: POTION_REVISION,
        };
        assert!(memoized_embedder(key(), load).is_err());
        memoized_embedder(key(), load).expect("the retry after a failed load succeeds");
        memoized_embedder(key(), load).expect("the successful load is served from the memo");
        assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    #[test]
    fn build_vector_rows_reuses_unchanged_files_and_embeds_the_rest() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("kept.rs"), "fn kept() {}\n").unwrap();
        std::fs::write(dir.path().join("changed.rs"), "fn changed() {}\n").unwrap();
        let kept = symbol(NodeKind::Function, "kept", "kept.rs", 1, 1);
        let changed = symbol(NodeKind::Function, "changed", "changed.rs", 1, 1);
        let embedder = CountingEmbedder {
            seen: std::sync::atomic::AtomicUsize::new(0),
        };
        let reuse = VectorReuse {
            previous: HashMap::from([(kept.id.clone(), encode_vector(&[0.0, 1.0]))]),
            reused_paths: HashSet::from(["kept.rs".to_owned()]),
        };
        let rows = build_vector_rows(
            dir.path(),
            &[kept.clone(), changed.clone()],
            &embedder,
            2,
            &reuse,
        )
        .unwrap();
        assert_eq!(embedder.seen.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(rows.len(), 2);
        let kept_row = rows.iter().find(|(id, _)| id == &kept.id).unwrap();
        assert_eq!(kept_row.1, encode_vector(&[0.0, 1.0]));
    }

    #[tokio::test]
    async fn vectors_round_trip_through_generation_database() {
        let dir = tempfile::tempdir().unwrap();
        let (database, _) = tokensave::db::Database::initialize(&dir.path().join("generation.db"))
            .await
            .unwrap();
        let nodes = vec![
            symbol(NodeKind::Function, "first", "a.rs", 1, 1),
            symbol(NodeKind::Function, "second", "a.rs", 2, 2),
        ];
        database.insert_nodes(&nodes).await.unwrap();
        let rows = vec![
            (nodes[0].id.clone(), encode_vector(&[1.0, 0.0])),
            (nodes[1].id.clone(), encode_vector(&[0.0, 1.0])),
        ];
        write_vectors(database.conn(), "model@rev", &rows)
            .await
            .unwrap();
        let mut read = read_vector_rows(database.conn()).await.unwrap();
        read.sort();
        let mut expected = rows.clone();
        expected.sort();
        assert_eq!(read, expected);
    }
}

#[cfg(all(test, feature = "eval-embedding-endpoint"))]
mod endpoint_tests {
    use super::*;
    use crate::profile::SemanticSource;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::mpsc;

    fn endpoint_config(url: &str) -> SemanticConfig {
        SemanticConfig {
            source: SemanticSource::Endpoint,
            model_dir: None,
            endpoint_url: Some(url.to_owned()),
            model_id: Some(CODERANK_MODEL_ID.to_owned()),
            revision: Some(CODERANK_REVISION.to_owned()),
            quota: 4,
            reserve: 0,
        }
    }

    fn read_request(socket: &mut TcpStream) -> (String, String) {
        let mut buffer = Vec::new();
        let mut chunk = [0_u8; 4096];
        let header_end = loop {
            if let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
                break position + 4;
            }
            let read = socket.read(&mut chunk).expect("read request");
            assert!(read > 0, "client closed before sending headers");
            buffer.extend_from_slice(&chunk[..read]);
        };
        let head = String::from_utf8_lossy(&buffer[..header_end]).into_owned();
        let length = head
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                if name.eq_ignore_ascii_case("content-length") {
                    value.trim().parse::<usize>().ok()
                } else {
                    None
                }
            })
            .unwrap_or(0);
        while buffer.len() < header_end + length {
            let read = socket.read(&mut chunk).expect("read body");
            assert!(read > 0, "client closed before sending body");
            buffer.extend_from_slice(&chunk[..read]);
        }
        let path = head
            .split_whitespace()
            .nth(1)
            .unwrap_or_default()
            .to_owned();
        let body = String::from_utf8_lossy(&buffer[header_end..header_end + length]).into_owned();
        (path, body)
    }

    /// Answers `requests` connections on a loopback port with `respond(path, body)` and reports each request.
    fn stub(
        requests: usize,
        respond: impl Fn(&str, &str) -> String + Send + 'static,
    ) -> (String, mpsc::Receiver<(String, String)>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind stub");
        let url = format!("http://{}", listener.local_addr().expect("stub address"));
        let (sender, receiver) = mpsc::channel();
        std::thread::spawn(move || {
            for _ in 0..requests {
                let Ok((mut socket, _)) = listener.accept() else {
                    return;
                };
                let (path, body) = read_request(&mut socket);
                let reply = respond(&path, &body);
                let _ = sender.send((path, body));
                let _ = write!(
                    socket,
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    reply.len(),
                    reply
                );
            }
        });
        (url, receiver)
    }

    fn health_reply(revision: &str) -> String {
        format!(
            r#"{{"model":"{CODERANK_MODEL_ID}","revision":"{revision}","dims":{CODERANK_DIMS}}}"#
        )
    }

    fn embeddings_reply(request_body: &str, revision: &str) -> String {
        let request: serde_json::Value = serde_json::from_str(request_body).unwrap();
        let count = request["input"].as_array().map_or(0, Vec::len);
        let vector = format!("[{}]", vec!["0.0"; CODERANK_DIMS].join(","));
        let data: Vec<String> = (0..count)
            .map(|index| format!(r#"{{"index":{index},"embedding":{vector}}}"#))
            .collect();
        format!(
            r#"{{"model":"{CODERANK_MODEL_ID}","revision":"{revision}","data":[{}]}}"#,
            data.join(",")
        )
    }

    #[test]
    fn non_loopback_url_is_rejected_before_connecting() {
        let error = EndpointEmbedder::connect(&endpoint_config("http://192.0.2.10:8765"))
            .err()
            .expect("non-loopback endpoint must be rejected");
        assert!(matches!(error, SemanticError::EndpointNotLoopback));
    }

    #[test]
    fn unreachable_endpoint_is_a_structured_unavailable_error() {
        let port = TcpListener::bind("127.0.0.1:0")
            .expect("bind")
            .local_addr()
            .expect("address")
            .port();
        let error =
            EndpointEmbedder::connect(&endpoint_config(&format!("http://127.0.0.1:{port}")))
                .err()
                .expect("nothing listens on the port");
        assert_eq!(error.to_string(), "embedding endpoint unavailable");
    }

    #[test]
    fn model_or_revision_mismatch_is_an_error_on_health_and_on_embeddings() {
        let (url, _) = stub(1, |_: &str, _: &str| {
            health_reply("0000000000000000000000000000000000000000")
        });
        let error = EndpointEmbedder::connect(&endpoint_config(&url))
            .err()
            .expect("health revision mismatch");
        assert!(matches!(error, SemanticError::EndpointIdentityMismatch));

        let (url, _) = stub(2, |path: &str, body: &str| {
            if path == "/health" {
                health_reply(CODERANK_REVISION)
            } else {
                embeddings_reply(body, "0000000000000000000000000000000000000000")
            }
        });
        let embedder = EndpointEmbedder::connect(&endpoint_config(&url)).expect("healthy endpoint");
        let error = embedder
            .embed_query("find user")
            .expect_err("embedding revision mismatch");
        assert!(matches!(error, SemanticError::EndpointIdentityMismatch));
    }

    #[test]
    fn query_inputs_are_sent_with_input_type_query() {
        let (url, received) = stub(2, |path: &str, body: &str| {
            if path == "/health" {
                health_reply(CODERANK_REVISION)
            } else {
                embeddings_reply(body, CODERANK_REVISION)
            }
        });
        let embedder = EndpointEmbedder::connect(&endpoint_config(&url)).expect("connect");
        let vector = embedder.embed_query("find user").expect("query embedding");
        assert_eq!(vector.len(), CODERANK_DIMS);

        let (health_path, _) = received.recv().unwrap();
        assert_eq!(health_path, "/health");
        let (path, body) = received.recv().unwrap();
        assert_eq!(path, "/v1/embeddings");
        let request: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(request["input_type"], "query");
        assert_eq!(request["input"][0], "find user");
        assert_eq!(request["model"], CODERANK_MODEL_ID);
    }

    #[test]
    fn repeated_queries_reuse_one_endpoint_client_and_health_check() {
        let (url, received) = stub(3, |path: &str, body: &str| {
            if path == "/health" {
                health_reply(CODERANK_REVISION)
            } else {
                embeddings_reply(body, CODERANK_REVISION)
            }
        });
        let config = endpoint_config(&url);
        for _ in 0..2 {
            let embedder = embedder_for(&config)
                .expect("endpoint embedder")
                .expect("endpoint source");
            embedder.embed_query("find user").expect("query embedding");
        }
        let paths: Vec<String> = received.try_iter().map(|(path, _)| path).collect();
        assert_eq!(paths, ["/health", "/v1/embeddings", "/v1/embeddings"]);
    }
}
