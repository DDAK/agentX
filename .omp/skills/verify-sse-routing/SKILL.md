---
name: verify-sse-routing
description: "Model-check AgentX's Rust SSE sender registry and replay the same-session reconnect race against the real HTTP server. Use when changing SSE registration, agent shutdown, sender ownership, or POST /message routing."
---

# Verify SSE routing on reconnect

**Property:** After a same-session SSE reconnect, the old agent's shutdown must not unregister the replacement stream's message route.

**Harm:** A client can successfully open a replacement SSE stream yet receive `404 no active SSE session` when it sends its next message.

## Run from the repository root

```sh
python3 .omp/skills/verify-sse-routing/verify.py
```

Requires Python 3, mise, and `target/debug/agentx` built from the Rust code being checked. Use `--binary` for another build and `--http-only` to replay against a scratch build without running TLC again. The runner finds or installs the checksum-pinned TLA+ tools 1.7.4 release (its JVM reports TLC 2.19) and Temurin 25.0.5.1+2.0.LTS. It keeps all artifacts and server data in temporary directories. The witness runs only on loopback, with an empty workspace, fake credentials, and no external model endpoint or MCP servers.

Exit `0` means both checks passed, `1` means a finding, and `2` means the check could not finish. Rebuild the binary after changes. The runner does not build one or infer its source revision.

Read **every TLC result** with the pstack `/statechart` skill: follow its current instructions using scratch copies of `SseRouting.tla`, `SseRouting.cfg`, and `view.mjs` from this skill. The view supplies the plain-English route and action labels. Read its `report.md` for shortest bug paths, then compare each action against the current Rust code and the HTTP witness; when the model passes, read the full state chart. A disagreement between TLC and HTTP is not a pass: first establish binary provenance and check that the model still matches lock boundaries, sender lifetimes, and cleanup ownership. A timeout or unexpected response is a witness error, not proof of the known finding.

## Coverage and bounds

Sync base `71846819dbd2cca77a9988fe5b97a0f5aac4e09e` plus the working-tree change removing stale deregistration in `src/api.rs`. The base alone violates the property.

| Code | Model or witness |
|---|---|
| [`src/api.rs`](../../../src/api.rs), `SSE_SENDERS` and `sse_handler` | The two `Register*` actions insert into the same map slot under the mutex. Replacement drops the old channel's only strong sender. Neither task mutates the map after `Agent::run` returns. |
| [`src/agent.rs`](../../../src/agent.rs), `Agent::run` | `*RunReturns` models the input receiver returning `None` after its only sender drops, with no queued work. The spawned task drops its SSE event sender on exit. The witness waits for server-side EOF on the first connection before probing the route. |
| [`src/api.rs`](../../../src/api.rs), `post_message` | It looks up the same UUID while holding the map mutex. The real POST in the witness checks the absent-route `404`; on a successful route it additionally requires `thinking` from the replacement stream, not just a `200`. |

TLC checks all schedules in a finite model: one process, one existing UUID, two SSE requests, and no queued turns before the reconnect. The registration step models the map insert, not the whole GET; channel creation, agent spawn, and response assembly are not separate states because they do not change the protected slot. A task marked running may not have been polled yet. Cleanup is separate from receiver closure, and there is no intentional server shutdown or unregister of the latest stream in scope. The terminal self-loop represents the end of this bounded scenario, not a product action. The model does not verify multiple sessions, more reconnects, client disconnect handling, queue capacity, POST send failures, WebSockets, persistence, model calls, or delivery after `thinking`.

Before trusting this check on a change to the covered code, compare the model actions and HTTP witness with that change; update both as needed without weakening the property. Move the sync commit forward **only after** confirming that both describe the code at the new commit. Use `/maintain-formal-verification-skill` for changes made without rechecking coverage.

## Regression control

In a disposable copy, put `sse_senders().await.lock().await.remove(&id);` immediately after the SSE agent returns. Build that copy and use `--http-only --binary` with its executable. The first connection registers, the replacement takes over, then the first worker exits and removes the new route. The next valid POST returns `404` instead of `200` and `thinking`. The TLA+ model is separate from the executable. To model this regression, add the old worker's cleanup as a separate action after `OldRunReturns` that sets `sender` to `"none"`. Never change the invariant to accept the missing route.
