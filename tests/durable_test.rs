use std::convert::Infallible;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use axum::extract::State;
use axum::response::sse::{Event as SseEvent, Sse};
use axum::{routing::post, Json, Router};
use futures_util::{stream, Stream, StreamExt};
use reqwest::{Client, Method, Response, StatusCode};
use serde::Deserialize;
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, BufReader, Lines};
use tokio::net::TcpListener;
use tokio::process::{Child, ChildStdout, Command};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

const ADMIN: &str = "fixture-admin-token";
const MEMBER: &str = "fixture-member-token";
const OUTSIDER: &str = "fixture-outsider-token";
const LIMIT: Duration = Duration::from_secs(5);

// The fixture drives one completion at a time. Leaving a turn unanswered gives
// the test a real in-flight inference without depending on a scheduling delay.
struct Turn {
    request: Value,
    reply: oneshot::Sender<Vec<Value>>,
}

impl Turn {
    fn messages(&self) -> &[Value] {
        self.request["messages"].as_array().unwrap()
    }

    fn has_message(&self, role: &str, text: &str) -> bool {
        self.messages().iter().any(|message| {
            message["role"] == role
                && message["content"]
                    .as_str()
                    .is_some_and(|body| body.contains(text))
        })
    }

    fn has_tool_result(&self, id: &str) -> bool {
        self.messages()
            .iter()
            .any(|message| message["role"] == "tool" && message["tool_call_id"] == id)
    }

    fn offers(&self, name: &str) -> bool {
        self.request["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool["function"]["name"] == name)
    }

    fn tool(self, id: &str, name: &str, arguments: Value) {
        self.respond(vec![json!({"tool_calls": [{
            "index": 0,
            "id": id,
            "type": "function",
            "function": {"name": name, "arguments": arguments.to_string()},
        }]})]);
    }

    fn answer(self, text: &str) {
        self.respond(vec![json!({"content": text})]);
    }

    fn respond(self, deltas: Vec<Value>) {
        self.reply.send(deltas).expect("model connection closed");
    }
}

async fn chat(
    State(turns): State<mpsc::Sender<Turn>>,
    Json(request): Json<Value>,
) -> Sse<impl Stream<Item = Result<SseEvent, Infallible>>> {
    let (reply, wait) = oneshot::channel();
    let _ = turns.send(Turn { request, reply }).await;
    let mut frames: Vec<_> = wait
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|delta| SseEvent::default().data(json!({"choices": [{"delta": delta}]}).to_string()))
        .collect();
    frames.push(SseEvent::default().data("[DONE]"));
    Sse::new(stream::iter(frames.into_iter().map(Ok)))
}

struct Model {
    url: String,
    turns: mpsc::Receiver<Turn>,
    server: JoinHandle<()>,
}

impl Model {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/v1", listener.local_addr().unwrap());
        let (sender, turns) = mpsc::channel(4);
        let app = Router::new()
            .route("/v1/chat/completions", post(chat))
            .with_state(sender);
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self { url, turns, server }
    }

    async fn next(&mut self) -> Turn {
        let turn = timeout(LIMIT, self.turns.recv())
            .await
            .expect("timed out waiting for a model request")
            .expect("fixture stopped");
        assert_eq!(turn.request["model"], "durability-fixture");
        assert_eq!(turn.request["stream"], true);
        turn
    }
}

impl Drop for Model {
    fn drop(&mut self) {
        self.server.abort();
    }
}

struct TestServer {
    worker: Child,
    _stdout: Lines<BufReader<ChildStdout>>,
    model: Model,
    home: TempDir,
    http: Client,
    url: String,
}

impl TestServer {
    async fn start() -> Self {
        let home = tempfile::tempdir().unwrap();
        let model = Model::start().await;
        let (worker, _stdout, url) = Self::spawn(home.path(), &model.url).await;
        let http = Client::builder().no_proxy().build().unwrap();
        Self {
            worker,
            _stdout,
            model,
            home,
            http,
            url,
        }
    }

    async fn spawn(home: &Path, model_url: &str) -> (Child, Lines<BufReader<ChildStdout>>, String) {
        let tokens = json!({
            (ADMIN): {"tenant": "team", "user": "ada", "role": "admin"},
            (MEMBER): {"tenant": "team", "user": "lin", "role": "member"},
            (OUTSIDER): {"tenant": "other", "user": "eve", "role": "admin"},
        });
        let mut worker = Command::new(env!("CARGO_BIN_EXE_agentx"))
            .arg("--durable")
            .current_dir(home)
            .env_remove("AGENTX_GATEWAY")
            .env_remove("AGENTX_SCHEDULES")
            .env_remove("AGENTX_SLACK_SIGNING_SECRET")
            .env_remove("AGENTX_SLACK_CHANNELS")
            .env_remove("AGENTX_SLACK_ACTOR_TOKEN")
            .env_remove("MCP_CONFIG")
            .env("BIND_ADDR", "127.0.0.1:0")
            .env("AGENTX_TOKENS", tokens.to_string())
            .env("AGENTX_STATE_DIR", home.join("state"))
            .env("AGENTX_HOME", home.join("agentx.d"))
            .env("AGENT_MODEL", "durability-fixture")
            .env("LITELLM_BASE_URL", model_url)
            .env("LITELLM_API_KEY", "")
            .env("NO_PROXY", "127.0.0.1")
            .env("no_proxy", "127.0.0.1")
            .env("RUST_LOG", "error")
            .env("TOKIO_WORKER_THREADS", "2")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut stdout = BufReader::new(worker.stdout.take().unwrap()).lines();
        let addr = timeout(LIMIT, async {
            while let Some(line) = stdout.next_line().await.unwrap() {
                if let Some(addr) = line.strip_prefix("AgentX durable listening on ") {
                    return addr.parse::<std::net::SocketAddr>().unwrap();
                }
            }
            panic!("worker exited before announcing its listen address");
        })
        .await
        .expect("worker did not start");
        (worker, stdout, format!("http://{addr}"))
    }

    async fn restart(&mut self) {
        timeout(LIMIT, self.worker.kill()).await.unwrap().unwrap();
        (self.worker, self._stdout, self.url) =
            Self::spawn(self.home.path(), &self.model.url).await;
    }

    async fn json(
        &self,
        token: &str,
        method: Method,
        path: &str,
        body: Option<Value>,
        expected: StatusCode,
    ) -> Value {
        let mut request = self.http.request(method, format!("{}{path}", self.url));
        if !token.is_empty() {
            request = request.bearer_auth(token);
        }
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request.timeout(LIMIT).send().await.unwrap();
        let status = response.status();
        let body = response.text().await.unwrap();
        assert_eq!(status, expected, "{path}: {body}");
        serde_json::from_str(&body).unwrap_or(Value::String(body))
    }

    async fn post(&self, token: &str, path: &str, body: Value, expected: StatusCode) -> Value {
        self.json(token, Method::POST, path, Some(body), expected)
            .await
    }

    async fn get(&self, path: &str) -> Value {
        self.json(ADMIN, Method::GET, path, None, StatusCode::OK)
            .await
    }

    async fn submit(&self, body: Value) -> Value {
        self.post(ADMIN, "/runs", body, StatusCode::ACCEPTED).await
    }

    async fn events(&self, thread: &str, last_event_id: Option<i64>) -> EventFeed {
        let url = format!("{}/threads/{thread}/stream?after=0", self.url);
        let mut request = self.http.get(url).bearer_auth(ADMIN);
        if let Some(id) = last_event_id {
            request = request.header("last-event-id", id.to_string());
        }
        let response = timeout(LIMIT, request.send()).await.unwrap().unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert!(response.headers()["content-type"]
            .to_str()
            .unwrap()
            .starts_with("text/event-stream"));
        EventFeed {
            response,
            pending: Vec::new(),
            after: last_event_id.unwrap_or(0),
        }
    }
}

#[derive(Debug, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Event {
    id: i64,
    run_id: String,
    kind: String,
    data: Value,
}

struct EventFeed {
    response: Response,
    pending: Vec<u8>,
    after: i64,
}

impl EventFeed {
    async fn through(&mut self, run_id: &str, kind: &str) -> Vec<Event> {
        timeout(LIMIT, async {
            let mut events = Vec::new();
            loop {
                let event = self.next().await;
                let done = event.run_id == run_id && event.kind == kind;
                assert!(
                    event.run_id != run_id || event.kind != "failed",
                    "{event:?}"
                );
                events.push(event);
                if done {
                    return events;
                }
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "timed out waiting for event {kind} on run {run_id} after {}",
                self.after
            )
        })
    }

    async fn next(&mut self) -> Event {
        loop {
            if let Some(end) = self.pending.windows(2).position(|bytes| bytes == b"\n\n") {
                let frame: Vec<_> = self.pending.drain(..end + 2).collect();
                let frame = std::str::from_utf8(&frame).unwrap();
                let mut data = String::new();
                let mut cursor = None;
                for line in frame.lines() {
                    if let Some(value) = line.strip_prefix("data:") {
                        data.push_str(value.strip_prefix(' ').unwrap_or(value));
                        data.push('\n');
                    } else if let Some(value) = line.strip_prefix("id:") {
                        cursor = Some(value.trim().parse::<i64>().unwrap());
                    }
                }
                if data.is_empty() {
                    continue;
                }
                let event: Event = serde_json::from_str(&data).unwrap();
                assert_eq!(cursor, Some(event.id));
                assert!(
                    event.id > self.after,
                    "non-increasing event cursor: {event:?}"
                );
                self.after = event.id;
                return event;
            }
            let chunk = self
                .response
                .chunk()
                .await
                .unwrap()
                .expect("event stream closed");
            self.pending.extend_from_slice(&chunk);
        }
    }
}

fn string<'a>(value: &'a Value, key: &str) -> &'a str {
    value[key]
        .as_str()
        .unwrap_or_else(|| panic!("missing {key}: {value}"))
}

fn count(events: &[Event], kind: &str) -> usize {
    events.iter().filter(|event| event.kind == kind).count()
}

#[tokio::test]
async fn compacts_long_tool_trajectory_without_losing_goal_and_blocks_unoffered_tool() {
    let mut app = TestServer::start().await;
    let goal = "Keep the coral inventory scoped to the north reef";
    let run = app
        .submit(json!({
            "operationId": "long-run",
            "text": "Review the inventory",
            "goal": goal,
            "stream": true,
        }))
        .await;
    let run_id = string(&run, "id");
    let thread = string(&run, "threadId");
    let mut feed = app.events(thread, None).await;

    let mut turn = app.model.next().await;
    for i in 0..22 {
        assert!(turn.offers("tool_search"));
        let call = format!("search-{i}");
        turn.tool(&call, "tool_search", json!({"query": "background_status"}));
        turn = app.model.next().await;
        assert!(turn.has_tool_result(&call), "missing result for {call}");
    }
    assert!(
        turn.offers("background_status"),
        "discovered tool was not offered"
    );
    assert!(!turn.offers("browser"));
    turn.tool("unoffered", "browser", json!({"path": "inventory.html"}));

    let turn = app.model.next().await;
    assert!(turn.has_tool_result("unoffered"));
    assert!(
        turn.has_message("system", goal),
        "compaction lost the explicit goal"
    );
    assert!(
        !turn.has_tool_result("search-0"),
        "old tool results were not offloaded"
    );
    let answer = "The north reef coral inventory is ready.";
    turn.answer(answer);

    let events = feed.through(run_id, "done").await;
    assert_eq!(count(&events, "tool_call"), 22);
    assert!(count(&events, "compacted") >= 1);
    let blocked = events.iter().find(|event| event.kind == "blocked").unwrap();
    assert_eq!(blocked.data["name"], "browser");
    assert_eq!(count(&events, "blocked"), 1);
    assert!(count(&events, "token") >= 1);
    assert_eq!(app.get(&format!("/runs/{run_id}")).await["answer"], answer);
    assert_eq!(app.get(&format!("/threads/{thread}")).await["goal"], goal);
}

#[tokio::test]
async fn thread_list_is_scoped_and_queued_work_does_not_hide_an_approval() {
    let mut app = TestServer::start().await;
    let shared = app
        .submit(json!({"operationId":"team", "text":"Team change"}))
        .await;
    let id = string(&shared, "threadId");
    app.model
        .next()
        .await
        .tool("check", "request_approval", json!({"reason":"Review"}));
    app.events(id, None)
        .await
        .through(string(&shared, "id"), "parked")
        .await;
    app.submit(json!({"operationId":"next", "threadId":id, "text":"Next"}))
        .await;
    app.submit(json!({"operationId":"mine", "text":"Private change", "private":true}))
        .await;
    app.json("", Method::GET, "/threads", None, StatusCode::UNAUTHORIZED)
        .await;
    let index = app.get("/threads").await;
    assert_eq!(index["threads"][0]["goal"], "Private change");
    assert_eq!(index["threads"][1]["id"], id);
    let member = app
        .json(MEMBER, Method::GET, "/threads", None, StatusCode::OK)
        .await;
    assert_eq!(member["actor"]["role"], "member");
    assert_eq!(
        member["threads"],
        json!([{
            "id": id, "goal":"Team change", "private":false, "parentId":null,
            "runCount":2, "status":"parked"
        }])
    );
    let outside = app
        .json(OUTSIDER, Method::GET, "/threads", None, StatusCode::OK)
        .await;
    assert_eq!(outside["threads"], json!([]));
}

#[tokio::test]
async fn parked_approval_survives_restart_and_event_stream_resumes_from_cursor() {
    let mut app = TestServer::start().await;
    let input = json!({"operationId": "park", "text": "Wait for the reviewer"});
    let run = app.submit(input.clone()).await;
    let run_id = string(&run, "id");
    let thread = string(&run, "threadId");
    let run_path = format!("/runs/{run_id}");
    let decision_path = format!("{run_path}/approval");
    let thread_path = format!("/threads/{thread}");
    app.model.next().await.tool(
        "review",
        "request_approval",
        json!({"reason": "Reviewer required"}),
    );
    let before = app
        .events(thread, None)
        .await
        .through(run_id, "parked")
        .await;
    let step = app.get(&run_path).await["step"].as_u64().unwrap();
    let parked_id = before.last().unwrap().id;
    let snapshot = app.get(&thread_path).await;
    assert_eq!(snapshot["cursor"], parked_id);
    assert_eq!(snapshot["runs"][0]["status"], "parked");

    app.restart().await;
    let pending = app.get(&run_path).await;
    assert_eq!(pending["status"], "parked");
    assert_eq!(pending["step"], step);
    assert_eq!(app.submit(input).await["id"], run_id);
    app.post(
        ADMIN,
        "/runs",
        json!({"operationId": "park", "text": "Changed"}),
        StatusCode::CONFLICT,
    )
    .await;
    app.json("", Method::GET, &run_path, None, StatusCode::UNAUTHORIZED)
        .await;
    for path in [
        &run_path,
        &thread_path,
        &format!("{thread_path}/stream?after=0"),
    ] {
        app.json(OUTSIDER, Method::GET, path, None, StatusCode::NOT_FOUND)
            .await;
    }
    app.post(
        OUTSIDER,
        "/runs",
        json!({
            "operationId": "cross-tenant", "threadId": thread, "text": "Do not admit this work",
        }),
        StatusCode::NOT_FOUND,
    )
    .await;
    let approval = json!({"operationId": "approve-review", "step": step, "allow": true});
    app.post(
        OUTSIDER,
        &decision_path,
        approval.clone(),
        StatusCode::NOT_FOUND,
    )
    .await;
    app.post(
        MEMBER,
        &decision_path,
        approval.clone(),
        StatusCode::FORBIDDEN,
    )
    .await;
    app.post(
        ADMIN,
        &decision_path,
        json!({"operationId": "wrong-step", "step": step + 1, "allow": true}),
        StatusCode::CONFLICT,
    )
    .await;
    assert_eq!(app.get(&run_path).await["status"], "parked");

    let mut resumed = app.events(thread, Some(parked_id)).await;
    app.post(ADMIN, &decision_path, approval.clone(), StatusCode::OK)
        .await;
    let turn = app.model.next().await;
    assert!(turn.has_tool_result("review"));
    turn.answer("Reviewer approved the work.");
    let after = resumed.through(run_id, "done").await;
    assert_eq!(count(&after, "approved"), 1);
    assert_eq!(
        count(&after, "token"),
        0,
        "stream=false emitted partial tokens"
    );
    let replay = app.events(thread, None).await.through(run_id, "done").await;
    assert!(replay.iter().eq(before.iter().chain(&after)));
    assert_eq!(
        app.post(ADMIN, &decision_path, approval, StatusCode::OK)
            .await["id"],
        run_id
    );
    app.post(
        ADMIN,
        &decision_path,
        json!({"operationId": "stale", "step": step, "allow": true}),
        StatusCode::CONFLICT,
    )
    .await;
    assert_eq!(
        app.get(&run_path).await["answer"],
        "Reviewer approved the work."
    );
}

#[cfg(target_os = "linux")]
async fn bubblewrap_available() -> bool {
    let mut probe = Command::new("/usr/bin/bwrap")
        .args([
            "--unshare-all",
            "--unshare-user",
            "--disable-userns",
            "--ro-bind",
            "/usr",
            "/usr",
            "--symlink",
            "usr/bin",
            "/bin",
            "--symlink",
            "usr/lib",
            "/lib",
            "--symlink",
            "usr/lib64",
            "/lib64",
            "--",
            "/bin/true",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn();
    match &mut probe {
        Ok(child) => timeout(LIMIT, child.wait())
            .await
            .unwrap()
            .unwrap()
            .success(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(error) => panic!("failed to launch Bubblewrap probe: {error}"),
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn interrupted_approved_shell_requires_reconciliation_without_replaying_write() {
    if !bubblewrap_available().await {
        eprintln!("skipping crash test: Bubblewrap user namespaces unavailable");
        return;
    }
    let mut app = TestServer::start().await;
    let run = app.submit(json!({"operationId": "crash", "text": "Write the marker once", "mode": "workspace_write"})).await;
    let run_id = string(&run, "id");
    let thread = string(&run, "threadId");
    let run_path = format!("/runs/{run_id}");
    let decision_path = format!("{run_path}/approval");
    let marker = app
        .home
        .path()
        .join("state/team/threads")
        .join(thread)
        .join("workspace/marker");

    app.model.next().await.tool(
        "write-once",
        "shell",
        json!({
            "command": "printf 'effect\\n' >> marker; sleep 20",
        }),
    );
    let mut feed = app.events(thread, None).await;
    feed.through(run_id, "parked").await;
    assert!(!marker.exists(), "shell executed before approval");
    let step = app.get(&run_path).await["step"].as_u64().unwrap();
    app.post(
        ADMIN,
        &decision_path,
        json!({"operationId": "approve-write", "step": step, "allow": true}),
        StatusCode::OK,
    )
    .await;
    timeout(LIMIT, async {
        loop {
            match tokio::fs::read_to_string(&marker).await {
                Ok(content) if content == "effect\n" => break,
                Ok(content) => assert!(content.is_empty(), "unexpected marker: {content:?}"),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
                Err(error) => panic!("reading marker: {error}"),
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("approved shell did not write the marker");
    assert_eq!(app.get(&run_path).await["status"], "running");
    app.restart().await;

    let interrupted = app.get(&run_path).await;
    assert_eq!(interrupted["status"], "reconcile");
    assert_eq!(interrupted["step"], step);
    let mut feed = app.events(thread, None).await;
    let before = feed.through(run_id, "reconcile").await;
    assert_eq!(count(&before, "reconcile"), 1);
    assert_eq!(count(&before, "tool_call"), 1);
    assert_eq!(count(&before, "tool_result"), 0);
    assert_eq!(
        tokio::fs::read_to_string(&marker).await.unwrap(),
        "effect\n"
    );
    app.post(
        ADMIN,
        &decision_path,
        json!({"operationId": "missing-outcome", "step": step, "allow": true}),
        StatusCode::BAD_REQUEST,
    )
    .await;
    let receipt = "Operator observed the marker written once";
    let callback =
        json!({"operationId": "record-outcome", "step": step, "allow": true, "result": receipt});
    app.post(ADMIN, &decision_path, callback.clone(), StatusCode::OK)
        .await;
    app.post(ADMIN, &decision_path, callback, StatusCode::OK)
        .await;
    let turn = app.model.next().await;
    assert!(turn.has_tool_result("write-once"));
    assert!(turn.has_message("tool", receipt));
    turn.answer("The observed write is reconciled.");
    let after = feed.through(run_id, "done").await;
    assert_eq!(count(&after, "approved"), 1);
    assert_eq!(count(&after, "tool_call"), 0);
    assert_eq!(count(&after, "tool_result"), 1);
    assert_eq!(tokio::fs::read_to_string(marker).await.unwrap(), "effect\n");
    assert_eq!(
        app.get(&run_path).await["answer"],
        "The observed write is reconciled."
    );
}

#[tokio::test]
async fn admin_steers_an_active_run_while_other_surfaces_queue_by_priority() {
    let mut app = TestServer::start().await;
    let active = app
        .submit(json!({"operationId": "active", "text": "Inspect incoming changes"}))
        .await;
    let active_id = string(&active, "id");
    let thread = string(&active, "threadId");
    let mut feed = app.events(thread, None).await;
    let initial = app.model.next().await;

    let started = feed.through(active_id, "started").await;
    let cursor = started.last().unwrap().id;
    let ws_url = format!(
        "ws://{}/threads/{thread}/stream?after={cursor}",
        app.url.strip_prefix("http://").unwrap()
    );
    let mut request = ws_url.into_client_request().unwrap();
    request
        .headers_mut()
        .insert("authorization", format!("Bearer {ADMIN}").parse().unwrap());
    let (mut ws, _) = timeout(LIMIT, tokio_tungstenite::connect_async(request))
        .await
        .unwrap()
        .unwrap();

    let email = "Member email asks to inspect the attachments";
    let email_run = app
        .post(
            MEMBER,
            "/webhooks/email",
            json!({
                "operationId": "mail", "threadId": thread, "text": email, "urgent": true,
            }),
            StatusCode::ACCEPTED,
        )
        .await;
    let email_id = string(&email_run, "id");
    let github = "Admin GitHub asks to inspect the diffs";
    let github_run = app
        .post(
            ADMIN,
            "/webhooks/github",
            json!({
                "operationId": "github", "threadId": thread, "text": github,
            }),
            StatusCode::ACCEPTED,
        )
        .await;
    let github_id = string(&github_run, "id");
    let slack = "Admin Slack asks to inspect the summary";
    let slack_run = app
        .post(
            ADMIN,
            "/webhooks/slack",
            json!({
                "operationId": "slack", "threadId": thread, "text": slack,
            }),
            StatusCode::ACCEPTED,
        )
        .await;
    let slack_id = string(&slack_run, "id");
    let urgent = "Urgent correction: skip deleted changes";
    let urgent_run = app
        .post(
            ADMIN,
            &format!("/threads/{thread}/messages"),
            json!({
                "operationId": "urgent", "text": urgent, "urgent": true,
            }),
            StatusCode::ACCEPTED,
        )
        .await;
    let urgent_id = string(&urgent_run, "id");
    for id in [email_id, github_id, slack_id, urgent_id] {
        assert_eq!(app.get(&format!("/runs/{id}")).await["status"], "queued");
    }

    // A completed tool turn creates the next inference boundary for steering.
    initial.tool(
        "boundary",
        "tool_search",
        json!({"query": "background_status"}),
    );
    let steered = app.model.next().await;
    assert!(steered.has_message("user", urgent));
    for text in [email, github, slack] {
        assert!(!steered.has_message("user", text));
    }
    let through_steer = feed.through(urgent_id, "steered").await;
    let event = through_steer.last().unwrap();
    assert_eq!(event.data["into"], active_id);
    assert_eq!(
        app.get(&format!("/runs/{urgent_id}")).await["status"],
        "steered"
    );
    timeout(LIMIT, async {
        for expected in &through_steer {
            let frame = ws.next().await.unwrap().unwrap();
            let received: Event = serde_json::from_str(frame.to_text().unwrap()).unwrap();
            assert_eq!(&received, expected);
        }
    })
    .await
    .expect("WebSocket did not receive the same event sequence as SSE");
    steered.answer("Deleted changes skipped.");

    let expected = [
        (slack_id, slack, "The summary was checked."),
        (github_id, github, "The diffs were checked."),
        (email_id, email, "The attachments were checked."),
    ];
    for (_, text, answer) in expected {
        let turn = app.model.next().await;
        let last = turn.messages().last().unwrap();
        assert_eq!(last["role"], "user");
        assert_eq!(last["content"], text);
        turn.answer(answer);
    }
    let completed = feed.through(email_id, "done").await;
    let started = completed
        .iter()
        .filter(|event| event.kind == "started")
        .map(|event| event.run_id.as_str())
        .collect::<Vec<_>>();
    assert_eq!(started, expected.map(|(id, _, _)| id));
    let saved = app.get(&format!("/threads/{thread}")).await;
    let runs = saved["runs"].as_array().unwrap();
    assert_eq!(runs.len(), 5);
    for (id, _, answer) in [(active_id, urgent, "Deleted changes skipped.")]
        .into_iter()
        .chain(expected)
    {
        assert_eq!(
            runs.iter().find(|run| run["id"] == id).unwrap()["answer"],
            answer
        );
    }
}

#[tokio::test]
async fn approved_model_schedule_dispatches_its_task_on_the_same_thread() {
    let mut app = TestServer::start().await;
    let run = app
        .submit(json!({"operationId": "schedule", "text": "Arrange a repeating reef survey"}))
        .await;
    let run_id = string(&run, "id");
    let thread = string(&run, "threadId");
    let mut feed = app.events(thread, None).await;
    let schedules_path = format!("/threads/{thread}/schedules");
    let text = "Count observed coral colonies";
    app.model.next().await.tool(
        "reef-survey",
        "schedule_run",
        json!({
            "name": "reef-survey", "cron": "* * * * * *", "text": text,
        }),
    );
    feed.through(run_id, "parked").await;
    assert_eq!(app.get(&schedules_path).await, json!([]));
    let step = app.get(&format!("/runs/{run_id}")).await["step"]
        .as_u64()
        .unwrap();
    app.post(
        ADMIN,
        &format!("/runs/{run_id}/approval"),
        json!({
            "operationId": "approve-schedule", "step": step, "allow": true,
        }),
        StatusCode::OK,
    )
    .await;
    let turn = app.model.next().await;
    assert!(turn.has_tool_result("reef-survey"));
    turn.answer("The reef survey is scheduled.");
    feed.through(run_id, "done").await;

    let schedules = app.get(&schedules_path).await;
    assert_eq!(schedules[0]["name"], "reef-survey");
    assert_eq!(schedules[0]["threadId"], thread);
    let queued = app.model.next().await;
    assert!(queued.has_message("user", text));
    let view = app.get(&format!("/threads/{thread}")).await;
    let runs = view["runs"].as_array().unwrap();
    let scheduled = runs
        .iter()
        .find(|run| run["text"] == text && run["status"] == "running")
        .unwrap();
    assert_eq!(scheduled["surface"], "schedule");
    let scheduled_id = string(scheduled, "id");
    queued.answer("The repeating reef survey ran.");
    feed.through(scheduled_id, "done").await;
    assert_eq!(
        app.get(&format!("/runs/{scheduled_id}")).await["answer"],
        "The repeating reef survey ran."
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn killed_read_only_tool_resumes_at_its_call_not_the_previous_model_turn() {
    use rustix::fs::{mkfifoat, open, Mode, OFlags, CWD};
    if !bubblewrap_available().await {
        eprintln!("skipping crash test: Bubblewrap user namespaces unavailable");
        return;
    }
    let mut app = TestServer::start().await;
    let run = app
        .submit(json!({"operationId":"safe-recovery", "text":"Read the report"}))
        .await;
    let thread = string(&run, "threadId");
    let id = string(&run, "id");
    let workspace = app
        .home
        .path()
        .join("state/team/threads")
        .join(thread)
        .join("workspace");
    let turn = app.model.next().await;
    std::fs::create_dir_all(&workspace).unwrap();
    let report = workspace.join("report");
    mkfifoat(CWD, &report, Mode::RUSR | Mode::WUSR).unwrap();
    turn.tool("read-report", "shell", json!({"command":"cat report"}));
    // A FIFO writer can open only once the real shell is blocked reading it.
    let writer = timeout(LIMIT, async {
        loop {
            match open(&report, OFlags::WRONLY | OFlags::NONBLOCK, Mode::empty()) {
                Ok(fd) => break fd,
                Err(rustix::io::Errno::NXIO) => tokio::time::sleep(Duration::from_millis(10)).await,
                Err(e) => panic!("opening the report: {e}"),
            }
        }
    })
    .await
    .expect("shell never opened the report");
    app.worker.kill().await.unwrap();
    drop(writer);
    std::fs::remove_file(&report).unwrap();
    std::fs::write(&report, "Ready after restart").unwrap();
    (app.worker, app._stdout, app.url) = TestServer::spawn(app.home.path(), &app.model.url).await;
    let next = app.model.next().await;
    assert!(next.has_tool_result("read-report"));
    assert!(next.has_message("tool", "Ready after restart"));
    next.answer("Read complete");
    let events = app.events(thread, None).await.through(id, "done").await;
    assert_eq!(count(&events, "started"), 1);
    assert_eq!(count(&events, "tool_result"), 1);
    assert_eq!(count(&events, "reconcile"), 0);
}

#[tokio::test]
async fn delegates_without_waiting_and_resumes_the_same_coding_thread() {
    let mut app = TestServer::start().await;
    let run = app
        .submit(json!({"operationId":"delegate","text":"Inspect the repository"}))
        .await;
    let thread = string(&run, "threadId");
    app.model.next().await.tool(
        "delegate-1",
        "coding_agent",
        json!({"task":"First inspection"}),
    );
    let a = app.model.next().await;
    let b = app.model.next().await;
    let (parent, child) = if a.has_tool_result("delegate-1") {
        (a, b)
    } else {
        (b, a)
    };
    assert!(child.has_message("user", "First inspection"));
    assert!(!child.offers("coding_agent"));
    let receipt: Value = serde_json::from_str(
        parent.messages().last().unwrap()["content"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    let child_thread = string(&receipt, "threadId");
    assert_ne!(thread, child_thread);
    parent.answer("Inspection started.");
    app.events(thread, None)
        .await
        .through(string(&run, "id"), "done")
        .await;
    assert_eq!(
        app.get(&format!("/runs/{}", string(&receipt, "runId")))
            .await["status"],
        "running"
    );
    child.answer("Found a manifest.");
    app.events(child_thread, None)
        .await
        .through(string(&receipt, "runId"), "done")
        .await;
    app.submit(json!({"threadId":thread,"operationId":"resume","text":"Check it"}))
        .await;
    app.model.next().await.tool(
        "delegate-2",
        "coding_agent",
        json!({"task":"Read the manifest","threadId":child_thread}),
    );
    let a = app.model.next().await;
    let b = app.model.next().await;
    let (parent, child) = if a.has_tool_result("delegate-2") {
        (a, b)
    } else {
        (b, a)
    };
    assert!(child.has_message("assistant", "Found a manifest."));
    assert!(child.has_message("user", "Read the manifest"));
    parent.answer("Resumed.");
    child.answer("Done.");
}

#[tokio::test]
async fn private_timer_survives_a_restart_without_replaying_completed_steps() {
    let mut app = TestServer::start().await;
    let run = app
        .submit(json!({"operationId":"pause","text":"Remind me","private":true}))
        .await;
    let thread = string(&run, "threadId");
    app.json(
        MEMBER,
        Method::GET,
        &format!("/threads/{thread}"),
        None,
        StatusCode::NOT_FOUND,
    )
    .await;
    app.model
        .next()
        .await
        .tool("search", "tool_search", json!({"query":"browser"}));
    let at = chrono::Utc::now() + chrono::Duration::milliseconds(800);
    app.model
        .next()
        .await
        .tool("timer", "wait_until", json!({"at":at.to_rfc3339()}));
    app.events(thread, None)
        .await
        .through(string(&run, "id"), "sleeping")
        .await;
    app.restart().await;
    let next = app.model.next().await;
    assert!(chrono::Utc::now() >= at - chrono::Duration::milliseconds(1));
    assert!(next.has_tool_result("timer") && next.offers("browser"));
    next.answer("Reminder delivered");
    let events = app
        .events(thread, None)
        .await
        .through(string(&run, "id"), "done")
        .await;
    assert_eq!(count(&events, "started"), 1);
    assert_eq!(count(&events, "resumed"), 1);
    assert_eq!(count(&events, "tool_result"), 2);
}
