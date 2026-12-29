//! End to end through the shipped binary: index a synthetic repository, serve it over MCP stdio, and
//! check the public surface (tool list against the contract, index status, a bounded find with
//! repository-relative provenance, and a structured error). No C# worker is required.

use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{channel, Receiver};
use std::time::Duration;

const BIN: &str = env!("CARGO_BIN_EXE_symbolgraph");

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "symbolgraph-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).expect("scratch directory");
    dir
}

fn git(repo: &Path, args: &[&str]) {
    let status = Command::new("git")
        .arg("-C")
        .arg(repo)
        .args([
            "-c",
            "user.name=test",
            "-c",
            "user.email=test@example.invalid",
        ])
        .args(args)
        .stdout(Stdio::null())
        .status()
        .expect("run git");
    assert!(status.success(), "git {args:?} failed");
}

fn synthetic_repository(root: &Path) -> PathBuf {
    let repo = root.join("repo");
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../retrieval-core/testdata/csharp-dispatch/repo");
    std::fs::create_dir_all(&repo).expect("repo directory");
    for entry in std::fs::read_dir(fixture).expect("fixture directory") {
        let path = entry.expect("entry").path();
        std::fs::copy(&path, repo.join(path.file_name().expect("file name"))).expect("copy");
    }
    git(&repo, &["init", "-q"]);
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-q", "-m", "fixture"]);
    repo
}

struct Server {
    child: Child,
    lines: Receiver<Value>,
}

impl Server {
    fn start(repo: &Path, state: &Path) -> Self {
        let mut child = Command::new(BIN)
            .args(["serve", "--stdio", "--repo"])
            .arg(repo)
            .arg("--state-dir")
            .arg(state)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("start server");
        let stdout = child.stdout.take().expect("server stdout");
        let (sender, lines) = channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if let Ok(value) = serde_json::from_str::<Value>(&line) {
                    if sender.send(value).is_err() {
                        break;
                    }
                }
            }
        });
        Self { child, lines }
    }

    fn call(&mut self, id: u64, method: &str, params: Value) -> Value {
        let request = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        let stdin = self.child.stdin.as_mut().expect("server stdin");
        writeln!(stdin, "{request}").expect("write request");
        stdin.flush().expect("flush");
        loop {
            let message = self
                .lines
                .recv_timeout(Duration::from_secs(30))
                .expect("server answered within 30s");
            if message["id"] == json!(id) {
                return message["result"].clone();
            }
        }
    }

    fn tool(&mut self, id: u64, name: &str, arguments: Value) -> Value {
        let result = self.call(
            id,
            "tools/call",
            json!({"name": name, "arguments": arguments}),
        );
        result.get("structuredContent").cloned().unwrap_or(result)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn binary_serves_the_six_tool_surface_over_stdio() {
    let root = scratch("mcp");
    let repo = synthetic_repository(&root);
    let state = root.join("state");

    let indexed = Command::new(BIN)
        .arg("index")
        .arg(&repo)
        .arg("--state-dir")
        .arg(&state)
        .output()
        .expect("run index");
    assert!(indexed.status.success(), "{indexed:?}");
    assert!(
        !repo.join(".retrieval").exists() && !repo.join(state.file_name().unwrap()).exists(),
        "indexing must not write state into the repository"
    );

    let mut server = Server::start(&repo, &state);
    let initialized = server.call(
        1,
        "initialize",
        json!({"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "test", "version": "0"}}),
    );
    assert_eq!(initialized["serverInfo"]["name"], "symbolgraph-mcp");

    // The advertised tools are exactly the ones in the shipped contract.
    let contract: Value = serde_json::from_str(
        &std::fs::read_to_string(
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../contracts/product/mcp-tools.v1.json"),
        )
        .expect("contract file"),
    )
    .expect("contract json");
    let expected: Vec<String> = contract["tools"]
        .as_array()
        .expect("tools")
        .iter()
        .map(|tool| tool["name"].as_str().expect("name").to_owned())
        .collect();
    assert_eq!(expected.len(), 6, "the surface is six tools");
    let listed = server.call(2, "tools/list", json!({}));
    assert_eq!(listed["resultType"], "complete", "{listed}");
    assert_eq!(listed["ttlMs"], 3_600_000, "{listed}");
    assert_eq!(listed["cacheScope"], "private", "{listed}");
    let advertised: Vec<String> = listed["tools"]
        .as_array()
        .expect("tools")
        .iter()
        .map(|tool| tool["name"].as_str().expect("name").to_owned())
        .collect();
    // Under the shipped smart_context_v2 default, code_context is advertised first
    // and repo_status last; the set of tools matches the shipped contract exactly.
    assert_eq!(
        advertised,
        vec![
            "code_context",
            "code_find",
            "code_relationships",
            "code_impact",
            "code_tests",
            "repo_status",
        ]
    );
    let mut advertised_sorted = advertised.clone();
    advertised_sorted.sort();
    let mut expected_sorted = expected.clone();
    expected_sorted.sort();
    assert_eq!(advertised_sorted, expected_sorted);

    // Stateless MCP 2026-07-28 discovery returns ttlMs/cacheScope/resultType.
    let discovered = server.call(
        20,
        "server/discover",
        json!({"protocolVersion": "2026-07-28", "capabilities": {}}),
    );
    assert_eq!(discovered["resultType"], "complete", "{discovered}");
    assert_eq!(discovered["ttlMs"], 3_600_000, "{discovered}");
    assert_eq!(discovered["cacheScope"], "private", "{discovered}");
    assert_eq!(
        discovered["_meta"]["io.modelcontextprotocol/serverInfo"]["name"], "symbolgraph-mcp",
        "{discovered}"
    );

    // The index matches the repository it was built from.
    let status = server.tool(3, "repo_status", json!({"timeout_ms": 10000}));
    assert_eq!(status["ready"], true, "{status}");
    assert_eq!(status["stale"], false, "{status}");
    assert_eq!(status["indexed_file_count"], 17, "{status}");

    // A find is bounded, resolves the symbol, and its provenance is repository-relative.
    let found = server.tool(
        4,
        "code_find",
        json!({"query": "Report", "limit": 3, "max_bytes": 8000, "timeout_ms": 10000}),
    );
    let results = found["results"].as_array().expect("results");
    assert!(!results.is_empty() && results.len() <= 3, "{found}");
    assert!(
        results
            .iter()
            .any(|result| result["qualified_name"] == "Sample.Report"),
        "{found}"
    );
    let rendered = found.to_string();
    assert!(
        !rendered.contains(root.to_str().expect("utf-8 path")),
        "responses must not contain absolute paths"
    );

    // Optional budget parameters default automatically (ADR 0024).
    let defaulted = server.tool(5, "code_find", json!({"query": "Report"}));
    assert!(
        defaulted["results"]
            .as_array()
            .is_some_and(|r| !r.is_empty()),
        "{defaulted}"
    );

    // An explicit invalid request is a structured error, not a crash or a silent default.
    let invalid = server.tool(6, "code_find", json!({"query": "Report", "timeout_ms": 0}));
    assert_eq!(invalid["error"]["code"], "invalid_request", "{invalid}");
    assert_eq!(invalid["error"]["retryable"], false, "{invalid}");

    drop(server);
    let _ = std::fs::remove_dir_all(&root);
}
