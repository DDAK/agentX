# AgentX

AgentX is a Rust coding agent with a web chat, an HTTP API and a terminal client. Use **durable mode** for work that must continue after you close the browser, wait for approval or survive a server restart.

## Changelog

### 2026-12-26 · Durable runs and web chat

- **Resume work after a restart.** SQLite checkpoints preserve queued tasks, approvals and timers. Interrupted writes pause for review instead of running twice.
- **Manage runs in the browser.** Sign in, choose a private or shared thread, review tool requests, steer active work and edit recurring schedules. Reconnecting restores missed events.
- **Delegate coding tasks.** Background workers share the parent workspace. Shell commands and local HTML previews run without network access.
- **Choose a model route.** Use Grok 4.7 through OMP, a local Ollama model or an OpenAI-compatible HTTP gateway.
- **Keep existing sessions working.** The legacy server and CLI remain available. Reconnecting an SSE client no longer lets the old worker remove the new message route.

## Getting started

[Quickstart](#quickstart) · [Model routing](#model-routing) · [Architecture](#architecture) · [Durable API](#durable-api) · [Tools and memory](#tools-and-memory) · [Legacy modes](#legacy-modes) · [Testing](#testing)

| Start with | Interface | Persistence |
|---|---|---|
| `--durable` | Authenticated web chat, HTTP, SSE and WebSocket event feeds | SQLite checkpoints and events, plus files for workspaces and memory |
| `--serve` (default) | Unauthenticated session API and web chat | Session history in files or PostgreSQL |
| `--cli` | Interactive terminal, no HTTP listener | Same session storage as `--serve` |

The first command-line argument overrides `AGENTX_MODE` (`durable`, `serve` or `cli`). AgentX loads `.env` at startup. **Running `cargo run` without a mode starts the legacy server**, unless `AGENTX_MODE` selects another mode.

## Quickstart

Run these commands from the repository root on Linux. Use Rust 1.95 or newer with Cargo, a C compiler, `pkg-config` and OpenSSL development headers. SQLite builds with the binary. The web frontend needs Node.js 22 and npm. The worker does not require Node.js.

The example uses a signed-in `omp` installation with access to `litellm/unified/grok-4.7`. For Ollama or an HTTP gateway, replace the first `export` with the settings in [Model routing](#model-routing). Install the [sandbox dependencies](#workspace-isolation) before asking the agent to run commands or render HTML.

### 1. Start the durable server

In Bash, generate a local admin token and start the worker in the background. Keep this shell open for the API examples.

```bash
export AGENTX_GATEWAY=omp
export BIND_ADDR=127.0.0.1:8080
TOKEN=$(openssl rand -hex 32)
export AGENTX_TOKENS=$(printf '{"%s":{"tenant":"team","user":"ada","role":"admin"}}' "$TOKEN")
cargo build --locked --bin agentx
target/debug/agentx --durable &
worker=$!
```

Wait for `AgentX durable listening on 127.0.0.1:8080`. Verify the mode without making a model request:

```bash
base=http://127.0.0.1:8080
curl -fsS "$base/health"
```

Expect `{"mode":"durable","status":"ok"}`. To stop the worker, run `kill "$worker"` in the same shell. Restart with the same state directory and identities to resume outstanding work.

### 2. Open the web chat

In another terminal:

```bash
cd frontend
npm install
npm run dev -- --host 127.0.0.1
```

Open [http://127.0.0.1:3030](http://127.0.0.1:3030). In the first terminal, use `printf '%s\n' "$TOKEN"` to retrieve your token privately. Paste the value into **Access token** without a `Bearer` prefix. This is an AgentX sign-in token, not a model provider key.

- Select **+** to start a thread. Set its goal, visibility and workspace access before sending the first message. If you omit the goal, AgentX uses that message. The goal and scope then stay fixed.
- Use **Details** to inspect runs, follow a coding worker back to its parent, manage schedules or send feedback. The sidebar lists the threads your identity can access.
- Closing the tab stops the event subscription, not the run. **Remember in this tab** stores the token in session storage for reloads. Otherwise the token stays in memory. **Sign out** clears it.

Vite proxies requests to `http://127.0.0.1:8080`. Set `AGENTX_API_TARGET` when starting Vite to change the upstream. Leave `VITE_API_BASE` unset for same-origin durable requests. Never put a token in a URL or a `VITE_` variable.

## Model routing

All three modes use the same [chat client](src/llm.rs). Choose one route before starting AgentX. There is no automatic failover between routes.

| Route | Configuration | Behavior |
|---|---|---|
| OMP | `AGENTX_GATEWAY=omp`, or leave both `AGENTX_GATEWAY` and `LITELLM_BASE_URL` unset | Starts `omp auth-gateway stdio` for each completion. Uses OMP credentials and the fixed model `litellm/unified/grok-4.7`. OMP returns the stream frames together at completion. |
| Ollama | `AGENTX_GATEWAY=ollama` | Defaults to `qwen4:latest` at `http://127.0.0.1:11434/v1`. Set `AGENT_MODEL` to an installed tool-capable model and `OLLAMA_BASE_URL` to change the server. |
| LiteLLM or another OpenAI-compatible server | Leave `AGENTX_GATEWAY` unset. Set `LITELLM_BASE_URL`, `AGENT_MODEL` and, if needed, `LITELLM_API_KEY`. | AgentX appends `/chat/completions` to the base URL. Include `/v1` if the gateway requires it. Streaming HTTP responses deliver deltas as they arrive. |

For example, to use an existing local LiteLLM proxy:

```bash
unset AGENTX_GATEWAY
export LITELLM_BASE_URL=http://127.0.0.1:4000/v1
export AGENT_MODEL=unified/grok-4.7
```

Use the model name advertised by your proxy. Remove any conflicting `AGENTX_GATEWAY` entry from `.env` as well. `AGENT_MAX_TOKENS` defaults to `8192` and `AGENT_TEMPERATURE` to `0.0`. Provider credentials belong in OMP or the gateway, not in the browser.

## Architecture

### Durable runtime

A **thread** owns a goal, conversation and access policy. A **run** is one submitted task in that thread. The HTTP server, scheduler and Tokio workers share a single process. SQLite holds the queue, so a browser connection is never responsible for keeping a run alive.

```mermaid
flowchart TD
    Web[Web chat] -->|HTTP through Vite or nginx| API
    Client[API clients and webhooks] --> API
    subgraph AgentX [AgentX durable process]
        API[Axum API and authorization] --> Store[Transactional store]
        Cron[UTC scheduler] --> Store
        Store -->|Ready runs| Worker[Tokio workers]
        Worker -->|Checkpoints and events| Store
        Worker --> Context[Context and memory]
        Worker --> Policy[Tool policy and approvals]
        Policy -->|Child run| Store
    end
    Store <--> DB[(SQLite)]
    Store -->|Event replay| API
    API -->|SSE| Web
    Worker -->|Chat completions| Model[OMP, Ollama or HTTP gateway]
    Context --> Files[Skills, memory and archives]
    Policy --> Sandbox[Isolated shell and browser]
    Policy --> MCP[Trusted external MCP servers]
```

[Admission and storage](src/durable/store.rs) enforce one active run per thread. The [worker loop](src/durable/engine.rs) can process different threads concurrently. It saves the model reply and pending calls before executing tools, then saves each tool result with the updated run. A coding worker has its own thread and shares the parent's workspace.

### Run states and recovery

```mermaid
stateDiagram-v2
    [*] --> queued
    queued --> running: Thread available
    queued --> steered: Urgent input joins active run
    running --> parked: Approval required
    parked --> running: Approve or deny
    running --> sleeping: Wait until a timestamp
    sleeping --> running: Timer due
    running --> running: Restart from a safe checkpoint
    running --> reconcile: Restart with uncertain side effect
    reconcile --> running: Record observed result or skip
    running --> done: Final answer
    running --> failed: Run cannot continue
    done --> [*]
    failed --> [*]
    steered --> [*]
```

A parked, sleeping or unreconciled run keeps its place in the thread without occupying a worker task. Later messages wait. An admin can mark a message `urgent` to steer an active run at its next model boundary. This does not interrupt a tool already executing.

**Recovery is not exactly-once execution.** A safe step can repeat after a crash. If a write-mode shell command, memory write or MCP call was in flight, AgentX cannot know whether its effect happened. It enters `reconcile` instead of repeating the action. Inspect the affected system before recording a result or skipping the call.

### Browser history and live replay

The [frontend](frontend/src/main.js) selects its interface from `/health`. In durable mode, the [stream reader](frontend/src/durable-api.js) uses `fetch` so it can send the bearer header. The snapshot and its cursor come from the same locked read, so events committed between the snapshot and the subscription are still delivered.

```mermaid
sequenceDiagram
    participant UI as Web chat
    participant API as Durable API
    participant DB as SQLite
    UI->>API: GET /threads with bearer token
    API-->>UI: Actor and visible threads
    UI->>API: GET /threads/{id}
    API->>DB: Read history, runs and event boundary
    DB-->>API: Snapshot at cursor C
    API-->>UI: Messages, senders, partial text, runs and C
    UI->>API: GET /threads/{id}/stream?after=C
    API-->>UI: SSE events with increasing IDs
    UI->>API: POST /threads/{id}/messages
    API->>DB: Commit run and operation receipt
    API-->>UI: 202 Accepted with run ID
    API-->>UI: Run, tool and answer events
    opt Connection drops
        UI->>API: Reconnect after last processed ID
        API-->>UI: Missed events, then live events
    end
```

## Durable API

`GET /health` is public. Other requests require `Authorization: Bearer <token>`, except signed Slack deliveries. `AGENTX_TOKENS` maps each secret to a `tenant`, `user` and `role` (`admin` or `member`). Tokens must have at least 16 printable, non-space ASCII characters. Tenant and user IDs accept 1–96 ASCII letters, digits, underscores or hyphens.

Shared threads are visible within one tenant. `private: true` restricts access to the owner, including for admins. **A member's private thread cannot receive admin approval.** Use a shared thread or an admin-owned private thread for work that requires review.

### Submit and follow a run

In the server shell, with `jq` and a version of `curl` that supports `--json`:

```bash
api() { curl -fsS -H "Authorization: Bearer $TOKEN" "$@"; }
operation=$(openssl rand -hex 16)
run=$(api "$base/runs" --json "{\"operationId\":\"$operation\",\"text\":\"Describe your available tools.\",\"stream\":true}")
id=$(jq -r .id <<<"$run")
thread=$(jq -r .threadId <<<"$run")
api "$base/runs/$id" | jq '{status,step,answer,error}'
api -N "$base/threads/$thread/stream?after=0"
```

The stream stays open for future runs. Press Ctrl-C to disconnect. Each event contains `id`, `runId`, `kind` and `data`. Use `Last-Event-ID` or `?after=` to resume. `stream: true` adds `token` events; status and tool events are recorded either way. Treat provisional text as replaceable and the `done` answer as final.

| Method and path | Purpose |
|---|---|
| `GET /threads` | Return the authenticated actor and visible thread summaries. |
| `GET /threads/{id}` | Read the goal, scope, runs, transcript, senders, partial answer and replay cursor. |
| `POST /runs` | Submit `operationId` and `text`. Optional fields are `threadId`, `goal`, `private`, `mode`, `urgent` and `stream`. Omit `threadId` to create a thread. |
| `POST /threads/{id}/messages` | Submit another run in the specified thread. |
| `GET /runs/{id}` | Inspect status, current step, pending calls, answer or error. |
| `POST /runs/{id}/approval` | Admin decision for the current `parked` or `reconcile` step. |
| `GET /threads/{id}/stream` | Subscribe via SSE or WebSocket upgrade. Both are event feeds. Send messages over HTTP. |
| `POST /threads/{id}/feedback` | Submit `{"text":"Prefer short answers"}` for the caller's memory. |
| `POST /schedules` | Admin creates or updates a named job on a thread. |
| `GET /threads/{id}/schedules` | List the thread's schedules and next execution times. |
| `POST /webhooks/{surface}` | Submit a channel event using the same body as `POST /runs`. |

Use a fresh `operationId` for each new submission, decision or schedule change. Retry the same request with the same ID if the response was lost. A replay returns the original receipt, **not** the current run status. Reusing the ID with different content returns `409`. Keep IDs unique within a tenant and avoid the reserved prefixes `internal:`, `schedule:` and `slack-events:`.

### Approvals

Inspect `pending[0].function` and `step` on the run before deciding. For example, if the current step is `3`, send this body to `POST /runs/{id}/approval`:

```json
{"operationId":"review-17","step":3,"allow":true}
```

For `parked`, `allow: false` returns a rejection to the model. For `reconcile`, `allow: true` also requires a nonempty `result` string describing what actually happened. Use `allow: false` to skip the uncertain call. Neither decision replays it. A stale step returns `409`.

### Schedules and channels

An admin can save a job in **Details** or submit `operationId`, `threadId`, `name`, `cron` and `text` to `POST /schedules`. Reusing the name on the same thread updates the job. Cron uses UTC. For example, `0 9 * * MON-FRI` runs at 09:00 on weekdays. Five fields imply second zero. Prefer named weekdays because the parser numbers Sunday as 1.

`AGENTX_SCHEDULES` points to a JSON file containing an array of startup jobs. Each entry needs `tenant`, `user`, `threadId`, `name`, `cron` and `text`. The user must be an admin with access to the existing thread. The [scheduler](src/durable/schedule.rs) commits each new run and advances its schedule together. Missed occurrences catch up in order. Dispatch pauses if the owner loses admin access.

For a generic webhook, verify the upstream sender in your adapter and map the delivery ID to `operationId`. For signed Slack Events at `/webhooks/slack`, set all three variables together:

- `AGENTX_SLACK_SIGNING_SECRET` for signature verification.
- `AGENTX_SLACK_ACTOR_TOKEN` for a dedicated member in `AGENTX_TOKENS`.
- `AGENTX_SLACK_CHANNELS` as a JSON object mapping `TEAM:CHANNEL` IDs to existing shared thread UUIDs in that member's tenant.

Slack ingestion handles messages and app mentions. It does not post replies back to Slack. An outbound adapter can consume the authenticated event feed.

## Tools and memory

### Workspace isolation

The [durable sandbox](src/sandbox.rs) supports Linux x86-64 and arm64. It needs user namespaces, seccomp, `/usr/bin/bwrap` with `--bind-fd` and `--ro-bind-fd`, Bash and `prlimit` from util-linux. The browser tool also needs Chromium. Set `AGENTX_CHROMIUM` to its absolute executable path if discovery fails. Missing isolation support fails the tool rather than running the command on the host.

A new thread does **not** inherit your checkout. To work on a repository, place a disposable copy in `<state>/<tenant>/threads/<thread-id>/workspace`. The shell sees it as `/workspace` without network access. The browser renders local HTML and assets, not arbitrary websites.

| Tool | Durable behavior |
|---|---|
| `shell`, `browser` | `read_only` is the default. In `workspace_write`, each shell call needs admin approval. The browser remains read-only. |
| `coding_agent`, `background_status` | Start a child run, check its `runId`, or pass its `threadId` to resume. Write-mode delegation requires approval. Children cannot delegate further. |
| `request_approval`, `wait_until` | Pause for an admin decision or an RFC 3339 timestamp. |
| `schedule_run` | Propose a recurring task from an admin run. Saving requires approval. |
| `tool_search`, `load_skill`, `read_offload` | Enable optional tools for this run, read a skill by name or retrieve archived content by ID. |
| `remember` | Save personal notes in an owner-only thread. Publishing tenant notes requires a shared thread, an admin run and approval. |

`AGENTX_HOME` defaults to `./agentx.d`. The checked-in [config.yaml](agentx.d/config.yaml) sets `max_iterations: 32`. Without that setting, the durable limit is 64 model rounds and the legacy limit is 32. Durable mode loads skills on demand from `skills/<name>.md` or `skills/<name>/SKILL.md`. The YAML `system_prompt` and Rhai commands apply to legacy modes only.

[Context management](src/context.rs) keeps the goal and recent tool rounds together when summarizing history. Large outputs and older messages are archived by thread. A periodic pass processes feedback and run outcomes. Tenant seed notes live at `<state>/<tenant>/memory/agent/seed.md`; personal seeds use `<state>/<tenant>/memory/users/<hex-encoded-user-id>/seed.md`. Personal memory enters private threads only.

### MCP servers

Set `MCP_CONFIG` to a trusted JSON file to enable [Model Context Protocol](src/mcp.rs) servers in durable mode. Legacy modes also look for `.mcp.json` in the working directory. Under `mcpServers`, each named server uses `command` and optional `args`/`env` for stdio, `url` for Streamable HTTP, or `sse_url` for HTTP+SSE. HTTP transports accept `headers`.

Servers run **outside the workspace sandbox**. Durable tools named `mcp__<server>__<tool>` require an admin run in `workspace_write` mode and explicit approval. Review the server's own permissions before enabling it.

### Operating the worker

- `AGENTX_STATE_DIR` defaults to `.agentx/durable`. One process locks the directory. Keep it on a private local volume outside any workspace you expose to tools. `STORAGE_BACKEND` does not change the durable store.
- Back up `runtime.sqlite` using a SQLite-aware backup or stop the worker before copying the entire state directory. Include the workspaces, memory and archives. Event history can contain tool arguments and results. There is no automatic retention policy.
- Use a supervisor for restarts. Keep the bearer mapping in a secret store. Before exposing the server beyond loopback, put TLS, request limits and rate limiting in front of it. Disable proxy buffering for SSE.

## Legacy modes

Use these modes only in a trusted environment. The session API has no bearer authentication, and `run_command` executes a host shell. `WORKSPACE_DIR` is not a security boundary. Do not expose the legacy API to untrusted clients.

```bash
# Choose one, stopping any other server on the same port first.
cargo run --locked -- --serve
cargo run --locked -- --cli
```

The [session API](src/api.rs) supports `GET` and `POST /api/sessions` and `GET /api/sessions/{id}`. Connect to `/api/sessions/{id}/ws` to send `{"text":"List files"}` and receive events. For SSE, open `/api/sessions/{id}/sse` first, then `POST` the same body to `/api/sessions/{id}/message`. These streams do not replay durable events.

- `WORKSPACE_DIR` defaults to the working directory. Filesystem sessions live in `.agentx/sessions/` below it. For PostgreSQL session storage, set `STORAGE_BACKEND=postgres` and `DATABASE_URL`. Workspace files stay on disk.
- The CLI accepts `SESSION_LABEL` for new sessions and `RESUME_SESSION` for a saved UUID. `CONFIRM_COMMANDS=true` enables the CLI confirmation hook for `run_command`. Exit with Ctrl-D.
- The [legacy registry](src/tools.rs) provides `read_file`, `write_file`, `edit_file`, `list_files`, `run_command` and `run_code`. The last runs Python in Monty with access to host tools. Legacy startup appends Markdown skills to the system prompt and registers Rhai commands from `AGENTX_HOME/commands`. See [word_count.rhai](agentx.d/commands/word_count.rhai).

### Docker Compose

The checked-in [Compose file](docker-compose.yml) runs **legacy `serve` mode**, not the durable worker. It runs the API on port 8080, the nginx frontend on 3030 and a required `postgres-mcp` service. It does not start LiteLLM. Before using it:

1. Set `LLM_NETWORK` to an existing external Docker network and configure the reachable gateway with `LITELLM_GW_URL`, `LITELLM_GW_KEY` and `LITELLM_GW_MODEL`.
2. Set `MCP_PG_DATABASE_URI` explicitly. The bundled MCP service uses unrestricted access. Use a least-privilege database account and restrict access to the published ports.
3. For filesystem sessions, run `docker compose up --build`. For the optional PostgreSQL session database, set `STORAGE_BACKEND=postgres` and `POSTGRES_PASSWORD`, then run `docker compose --profile postgres up --build`. The profile does not replace the MCP database setting.

## Testing

```bash
cargo test --locked --lib durable::api::tests
cargo test --locked --test durable_test
cargo test --locked --test api_test
(cd frontend && npm run build)
```

The durable integration tests use a local model fixture. Crash tests that need Bubblewrap can skip when user namespaces are unavailable. Run `cargo test --locked` for the full suite with the sandbox dependencies, Chromium and Python 3 installed. Set `POSTGRES_TEST_URL` to a disposable database to exercise PostgreSQL tests. The ignored `llm::tests::live_omp_grok` test requires an authorized OMP account and makes a billable request.

## License

[MIT](LICENSE)
