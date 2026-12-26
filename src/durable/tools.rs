use super::{
    engine::{exposed, Policy},
    schedule::Schedule,
    store::*,
    *,
};
use crate::{
    context::Context,
    hooks::{Hook, HookEvent, HookResult},
    llm::{FunctionDefinition, ToolDefinitionParam},
    sandbox,
};
use chrono::{DateTime, Utc};

fn tool(name: &str, description: &str, fields: &[&str]) -> ToolDefinitionParam {
    let properties = fields
        .iter()
        .map(|k| (k.trim_end_matches('?').to_owned(), json!({"type":"string"})))
        .collect::<serde_json::Map<_, _>>();
    let required: Vec<_> = fields.iter().filter(|k| !k.ends_with('?')).collect();
    ToolDefinitionParam {
        kind: "function".into(),
        function: FunctionDefinition {
            name: name.into(),
            description: description.into(),
            parameters: json!({"type":"object","properties":properties,"required":required,"additionalProperties":false}),
        },
    }
}
fn string<'a>(args: &'a Value, key: &str) -> Result<&'a str> {
    args[key]
        .as_str()
        .filter(|v| !v.trim().is_empty())
        .ok_or_else(|| Fault::Bad(format!("missing {key}")))
}
fn uuid(args: &Value, key: &str) -> Result<Uuid> {
    string(args, key)?
        .parse()
        .map_err(|_| Fault::Bad(format!("invalid {key}")))
}

impl Runtime {
    pub(super) fn catalog(&self, p: &Policy) -> Vec<ToolDefinitionParam> {
        let mut defs=vec![
            tool("tool_search","Find and enable tools by name or description. Search for skills, memory, browser or background status.",&["query"]),
            tool("request_approval","Pause until an administrator approves or rejects the stated proposal.",&["reason"]),
            tool("wait_until","Suspend until a future RFC3339 timestamp with timezone.",&["at"]),
            tool("shell","Execute a bounded shell command in this thread's isolated /workspace. No network.",&["command"]),
            tool("browser","Render a local workspace HTML page and return visible text and title.",&["path"]),
            tool("coding_agent","Start or resume an asynchronous AgentX coding worker in the same workspace. Pass a returned child threadId to resume.",&["task","threadId?"]),
            tool("background_status","Inspect a delegated coding run by runId.",&["runId"]),
            tool("schedule_run","Create or update a named recurring task in this thread with UTC cron. Requires approval.",&["name","cron","text"]),
        ];
        defs.extend(crate::context::definitions());
        defs.extend(self.mcp.iter().map(|t| t.to_definition_param()));
        defs.retain(|d| p.allowed(&d.function.name));
        defs
    }
    pub(super) async fn call(
        &self,
        t: &Thread,
        ctx: &Context,
        policy: &Policy,
        catalog: &[ToolDefinitionParam],
        r: &mut Run,
        call: ToolCall,
    ) -> Result<()> {
        let name = &call.function.name;
        let args = serde_json::from_str::<Value>(&call.function.arguments).unwrap_or(Value::Null);
        let mut blocked = if !exposed(r, name) || !catalog.iter().any(|d| d.function.name == *name)
        {
            Some("unknown or unavailable tool".to_owned())
        } else {
            None
        };
        if let HookResult::Abort(reason) = policy
            .on_event(&HookEvent::BeforeToolExecution {
                tool_name: name.clone(),
                input: args.clone(),
            })
            .await
        {
            blocked = Some(reason)
        }
        let mut outcome = r.resolved.take();
        if r.decision == Some(false) {
            blocked = Some("denied by operator".into())
        }
        if blocked.is_none()
            && outcome.is_none()
            && r.decision.is_none()
            && policy.approval(name, &args)
        {
            r.status = Status::Parked;
            return self.transact(|tx| {
                save(tx, r)?;
                event(
                    tx,
                    r,
                    "parked",
                    json!({"step":r.step,"name":name,"input":args}),
                )
            });
        }
        if name == "wait_until" && blocked.is_none() {
            match args["at"]
                .as_str()
                .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            {
                Some(at) if at.timestamp_millis() > Utc::now().timestamp_millis() => {
                    r.status = Status::Sleeping;
                    r.wake = Some(at.timestamp_millis());
                    return self.transact(|tx| {
                        save(tx, r)?;
                        event(tx, r, "sleeping", json!({"step":r.step,"until":r.wake}))
                    });
                }
                Some(_) => outcome = Some("Timer elapsed".into()),
                None => blocked = Some("expected RFC3339 at".into()),
            }
        }
        let unsafe_call = (name == "shell" && t.mode == "workspace_write")
            || name.starts_with("mcp__")
            || name == "remember";
        if outcome.is_none() {
            if let Some(reason) = blocked {
                self.transact(|tx| {
                    event(
                        tx,
                        r,
                        "blocked",
                        json!({"step":r.step,"name":name,"reason":reason}),
                    )
                })?;
                outcome = Some(format!("Tool call rejected: {reason}"));
            } else {
                r.in_flight = unsafe_call;
                self.transact(|tx|{
                    save(tx,r)?;
                    event(tx,r,"tool_call",json!({"step":r.step,"name":name,"input":args,"replay":if unsafe_call{"unsafe"}else{"safe"}}))
                })?;
            }
        }
        let result = match outcome {
            Some(value) => value,
            None => match self.execute(t, ctx, catalog, r, name, &args).await {
                Ok(value) => value,
                Err(Fault::Internal(e)) if e.is::<rusqlite::Error>() => return Err(e.into()),
                Err(e) => format!("Tool error: {e}"),
            },
        };
        let result = if matches!(name.as_str(), "read_offload" | "load_skill") {
            result
        } else {
            ctx.offload(&result)?
        };
        policy
            .on_event(&HookEvent::AfterToolExecution {
                tool_name: name.clone(),
                result: result.clone(),
            })
            .await;
        r.pending.pop_front();
        r.in_flight = false;
        r.decision = None;
        r.wake = None;
        self.transact(|tx| {
            message(tx, r, &Message::tool_result(call.id, &result))?;
            event(
                tx,
                r,
                "tool_result",
                json!({"step":r.step,"name":name,"result":result}),
            )?;
            r.step += 1;
            save(tx, r)
        })
    }
    async fn execute(
        &self,
        t: &Thread,
        ctx: &Context,
        catalog: &[ToolDefinitionParam],
        r: &mut Run,
        name: &str,
        args: &Value,
    ) -> Result<String> {
        let operation_id = format!("internal:{}:{}", r.id, r.step);
        let workspace = self
            .dir
            .join(&t.tenant)
            .join("threads")
            .join(t.parent.unwrap_or(t.id).to_string())
            .join("workspace");
        match name {
            "request_approval" => Ok("Approved by the operator".into()),
            "shell" => Ok(sandbox::shell(&workspace, &t.mode, string(args, "command")?).await?),
            "browser" => Ok(sandbox::browser(&workspace, &t.mode, string(args, "path")?).await?),
            "tool_search" => {
                let query = string(args, "query")?.to_lowercase();
                let mut matches = Vec::new();
                for def in catalog {
                    let f = &def.function;
                    if f.name.to_lowercase().contains(&query)
                        || f.description.to_lowercase().contains(&query)
                    {
                        if !exposed(r, &f.name) {
                            r.unlocked.push(f.name.clone());
                        }
                        matches.push(&f.name);
                        if matches.len() >= 8 {
                            break;
                        }
                    }
                }
                Ok(json!({"enabled":matches}).to_string())
            }
            "coding_agent" => {
                let task = string(args, "task")?;
                let child = args
                    .get("threadId")
                    .filter(|v| !v.is_null())
                    .map(|_| uuid(args, "threadId"))
                    .transpose()?;
                let input = Input {
                    operation_id,
                    thread_id: child,
                    text: task.into(),
                    private: t.owner.is_some(),
                    mode: Some(t.mode.clone()),
                    stream: r.stream,
                    ..Default::default()
                };
                let run =
                    self.transact(|tx| self.enqueue(tx, &r.actor, "coding", input, Some(t.id)))?;
                Ok(json!({"runId":run["id"],"threadId":run["threadId"]}).to_string())
            }
            "background_status" => {
                let id = uuid(args, "runId")?;
                let db = self.conn()?;
                let child = run_record(&db, id)?;
                self.authorize_in(&db, &r.actor, child.thread_id)?;
                if thread_record(&db, child.thread_id)?.parent != Some(t.id) {
                    return Err(Fault::Missing);
                }
                Ok(
                    json!({"status":child.status,"answer":child.answer,"error":child.error} )
                        .to_string(),
                )
            }
            "schedule_run" => Ok(self
                .schedule(
                    &r.actor,
                    Schedule {
                        operation_id,
                        thread_id: t.id,
                        name: string(args, "name")?.into(),
                        cron: string(args, "cron")?.into(),
                        text: string(args, "text")?.into(),
                    },
                )?
                .to_string()),
            n if n.starts_with("mcp__") => {
                let tool = self
                    .mcp
                    .iter()
                    .find(|t| t.name() == n)
                    .ok_or(Fault::Missing)?;
                tool.execute(args.clone())
                    .await
                    .map_err(|e| Fault::Bad(e.to_string()))
            }
            _ => Ok(ctx.execute(name, args, &r.actor.user, r.actor.role == "admin")?),
        }
    }
}
