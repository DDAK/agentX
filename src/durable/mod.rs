//! AgentX's durable server. One process owns the state directory; SQLite owns all
//! work, including admissions, pending calls, human decisions and the event log.
mod api;
mod engine;
mod schedule;
mod store;
mod tools;
use std::future::IntoFuture;

use crate::llm::{LiteLlmClient, LiteLlmConfig, Message, ToolCall};
use crate::tools::Tool;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    fs,
    path::PathBuf,
    sync::{Arc, Mutex},
};
use tokio::sync::Notify;
use uuid::Uuid;

#[derive(Debug, thiserror::Error)]
pub enum Fault {
    #[error("{0}")]
    Bad(String),
    #[error("{0}")]
    Conflict(String),
    #[error("forbidden")]
    Forbidden,
    #[error("not found")]
    Missing,
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}
impl From<rusqlite::Error> for Fault {
    fn from(e: rusqlite::Error) -> Self {
        Self::Internal(e.into())
    }
}
impl From<serde_json::Error> for Fault {
    fn from(e: serde_json::Error) -> Self {
        Self::Internal(e.into())
    }
}
impl From<std::io::Error> for Fault {
    fn from(e: std::io::Error) -> Self {
        Self::Internal(e.into())
    }
}
pub type Result<T, E = Fault> = std::result::Result<T, E>;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Actor {
    pub tenant: String,
    pub user: String,
    pub role: String,
}

#[derive(Default, Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Input {
    pub operation_id: String,
    pub thread_id: Option<Uuid>,
    pub text: String,
    pub goal: Option<String>,
    #[serde(default)]
    pub private: bool,
    pub mode: Option<String>,
    #[serde(default)]
    pub urgent: bool,
    #[serde(default)]
    pub stream: bool,
}
#[derive(Serialize, Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
pub struct Approval {
    pub operation_id: String,
    pub step: u64,
    pub allow: bool,
    pub result: Option<String>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum Status {
    Queued,
    Running,
    Parked,
    Sleeping,
    Reconcile,
    Done,
    Failed,
    Steered,
}

#[derive(Serialize, Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
struct Run {
    id: Uuid,
    thread_id: Uuid,
    actor: Actor,
    surface: String,
    text: String,
    stream: bool,
    status: Status,
    step: u64,
    rounds: usize,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    answer: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    error: Option<String>,
    #[serde(default)]
    pending: std::collections::VecDeque<ToolCall>,
    #[serde(default)]
    unlocked: Vec<String>,
    #[serde(default)]
    decision: Option<bool>,
    #[serde(default)]
    resolved: Option<String>,
    #[serde(default)]
    wake: Option<i64>,
    // Persisted before crossing a non-transactional side-effect boundary.
    #[serde(default)]
    in_flight: bool,
}

#[derive(Serialize, Deserialize)]
struct Thread {
    id: Uuid,
    tenant: String,
    goal: String,
    mode: String,
    owner: Option<String>,
    parent: Option<Uuid>,
}

#[derive(Clone)]
pub struct Runtime {
    pub(super) db: Arc<Mutex<Connection>>,
    pub(super) notify: Arc<Notify>,
    pub(super) tokens: Arc<HashMap<String, Actor>>,
    dir: Arc<PathBuf>,
    llm: Arc<LiteLlmClient>,
    mcp: Arc<Vec<Arc<dyn Tool>>>,
    max_rounds: usize,
    _lock: Arc<fs::File>,
}

fn valid_id(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 96
        && s.bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
}

pub async fn serve() -> anyhow::Result<()> {
    let tokens: HashMap<String, Actor> = serde_json::from_str(&std::env::var("AGENTX_TOKENS")?)
        .map_err(|_| anyhow::anyhow!("invalid AGENTX_TOKENS JSON"))?;
    anyhow::ensure!(
        !tokens.is_empty()
            && tokens.iter().all(|(key, a)| key.len() >= 16
                && key.bytes().all(|b| b.is_ascii_graphic())
                && valid_id(&a.tenant)
                && valid_id(&a.user)
                && matches!(a.role.as_str(), "admin" | "member")),
        "invalid bearer or identity in AGENTX_TOKENS"
    );
    let dir = PathBuf::from(
        std::env::var_os("AGENTX_STATE_DIR").unwrap_or_else(|| ".agentx/durable".into()),
    );
    anyhow::ensure!(
        !dir.as_os_str().is_empty(),
        "AGENTX_STATE_DIR cannot be empty"
    );
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.recursive(true).create(&dir)?;
    let dir = dir.canonicalize()?;
    let lock = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join("worker.lock"))?;
    lock.try_lock()
        .map_err(|e| anyhow::anyhow!("cannot own durable state directory: {e}"))?;
    let db = Connection::open(dir.join("runtime.sqlite"))?;
    store::init(&db)?;
    schedule::init(&db)?;
    // MCP servers are trusted host extensions, never inferred from a sandbox.
    let mcp = if std::env::var_os("MCP_CONFIG").is_some() {
        crate::mcp::connect_all().await
    } else {
        Vec::new()
    };
    let cfg = crate::scripting::load_config(&crate::scripting::home_dir());
    let runtime = Runtime {
        db: Arc::new(Mutex::new(db)),
        notify: Arc::new(Notify::new()),
        tokens: Arc::new(tokens),
        dir: Arc::new(dir),
        llm: Arc::new(LiteLlmClient::new(LiteLlmConfig::from_env()?)),
        max_rounds: cfg.max_iterations.unwrap_or(64),
        mcp: Arc::new(mcp),
        _lock: Arc::new(lock),
    };
    runtime.recover()?;
    runtime.load_schedules()?;
    let app = api::router(runtime.clone())?;
    let bind = std::env::var("BIND_ADDR").unwrap_or_else(|_| "127.0.0.1:8080".into());
    let listener = tokio::net::TcpListener::bind(bind).await?;
    println!("AgentX durable listening on {}", listener.local_addr()?);
    tokio::select! {
        result = axum::serve(listener,app).into_future() => result?,
        result = runtime.work() => result?,
    }
    Ok(())
}
