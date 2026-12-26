use super::*;
use rusqlite::Transaction;

pub(super) fn init(db: &Connection) -> Result<()> {
    db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;
        CREATE TABLE IF NOT EXISTS threads(id TEXT PRIMARY KEY, body TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS runs(id TEXT PRIMARY KEY, thread TEXT NOT NULL REFERENCES threads, priority INTEGER NOT NULL, body TEXT NOT NULL, status TEXT AS (body->>'status'));
        CREATE INDEX IF NOT EXISTS queue ON runs(status,priority DESC);
        CREATE INDEX IF NOT EXISTS by_thread ON runs(thread,status);
        CREATE UNIQUE INDEX IF NOT EXISTS active ON runs(thread) WHERE status IN ('running','reconcile','parked','sleeping');
        CREATE TABLE IF NOT EXISTS operations(tenant TEXT,key TEXT,request TEXT NOT NULL,response TEXT NOT NULL, PRIMARY KEY(tenant,key));
        CREATE TABLE IF NOT EXISTS messages(thread TEXT NOT NULL,body TEXT NOT NULL);
        CREATE INDEX IF NOT EXISTS history ON messages(thread);
        CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY,thread TEXT NOT NULL,run TEXT NOT NULL,kind TEXT NOT NULL,data TEXT NOT NULL);
        CREATE INDEX IF NOT EXISTS replay ON events(thread,id);")?;
    Ok(())
}

pub(super) fn save(db: &Connection, r: &Run) -> Result<()> {
    db.execute(
        "UPDATE runs SET body=? WHERE id=?",
        params![serde_json::to_string(r)?, r.id.to_string()],
    )?;
    Ok(())
}
pub(super) fn event(db: &Connection, r: &Run, kind: &str, data: Value) -> Result<()> {
    db.execute(
        "INSERT INTO events(thread,run,kind,data) VALUES(?,?,?,?)",
        params![
            r.thread_id.to_string(),
            r.id.to_string(),
            kind,
            data.to_string()
        ],
    )?;
    Ok(())
}
pub(super) fn message(db: &Connection, r: &Run, msg: &Message) -> Result<()> {
    db.execute(
        "INSERT INTO messages VALUES(?,?)",
        params![r.thread_id.to_string(), serde_json::to_string(msg)?],
    )?;
    Ok(())
}
pub(super) fn history(db: &Connection, id: Uuid) -> Result<Vec<Message>> {
    let mut stmt = db.prepare("SELECT body FROM messages WHERE thread=? ORDER BY rowid")?;
    let rows = stmt.query_map([id.to_string()], |row| row.get::<_, String>(0))?;
    rows.map(|row| Ok(serde_json::from_str(&row?)?)).collect()
}
fn record<T: serde::de::DeserializeOwned>(db: &Connection, sql: &str, id: Uuid) -> Result<T> {
    let body: String = db
        .query_row(sql, [id.to_string()], |row| row.get(0))
        .optional()?
        .ok_or(Fault::Missing)?;
    Ok(serde_json::from_str(&body)?)
}
pub(super) fn thread_record(db: &Connection, id: Uuid) -> Result<Thread> {
    record(db, "SELECT body FROM threads WHERE id=?", id)
}
pub(super) fn run_record(db: &Connection, id: Uuid) -> Result<Run> {
    record(db, "SELECT body FROM runs WHERE id=?", id)
}

fn previous(db: &Connection, a: &Actor, key: &str, request: &Value) -> Result<Option<Value>> {
    if key.trim().is_empty() || key.len() > 256 {
        return Err(Fault::Bad("invalid operationId".into()));
    }
    let old = db
        .query_row(
            "SELECT request,response FROM operations WHERE tenant=? AND key=?",
            params![a.tenant, key],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        )
        .optional()?;
    match old {
        Some((req, resp)) if req == request.to_string() => Ok(Some(serde_json::from_str(&resp)?)),
        Some(_) => Err(Fault::Conflict(
            "operationId already used for a different request".into(),
        )),
        None => Ok(None),
    }
}
fn receipt(db: &Connection, a: &Actor, key: &str, request: &Value, r: &Run) -> Result<Value> {
    let response = serde_json::to_value(r)?;
    db.execute(
        "INSERT INTO operations VALUES(?,?,?,?)",
        params![a.tenant, key, request.to_string(), response.to_string()],
    )?;
    Ok(response)
}
fn external_key(key: &str) -> Result<()> {
    if key.starts_with("schedule:") || key.starts_with("internal:") {
        return Err(Fault::Bad("reserved operationId".into()));
    }
    Ok(())
}

impl Runtime {
    pub(super) fn conn(&self) -> Result<std::sync::MutexGuard<'_, Connection>> {
        self.db
            .lock()
            .map_err(|_| Fault::Internal(anyhow::anyhow!("state store poisoned")))
    }
    pub(super) fn transact<T>(&self, f: impl FnOnce(&Transaction<'_>) -> Result<T>) -> Result<T> {
        let mut db = self.conn()?;
        let tx = db.transaction()?;
        let value = f(&tx)?;
        tx.commit()?;
        self.notify.notify_waiters();
        Ok(value)
    }
    pub(super) fn authorize_in(&self, db: &Connection, a: &Actor, id: Uuid) -> Result<()> {
        let t = thread_record(db, id)?;
        if t.tenant != a.tenant || t.owner.as_ref().is_some_and(|u| u != &a.user) {
            return Err(Fault::Missing);
        }
        Ok(())
    }
    pub(super) fn authorize(&self, a: &Actor, id: Uuid) -> Result<()> {
        self.authorize_in(&*self.conn()?, a, id)
    }
    pub(super) fn submit(&self, a: &Actor, surface: &str, input: Input) -> Result<Value> {
        external_key(&input.operation_id)?;
        self.transact(|tx| self.submit_in(tx, a, surface, input))
    }
    pub(super) fn submit_in(
        &self,
        tx: &Transaction<'_>,
        a: &Actor,
        surface: &str,
        input: Input,
    ) -> Result<Value> {
        self.enqueue(tx, a, surface, input, None)
    }
    pub(super) fn enqueue(
        &self,
        tx: &Transaction<'_>,
        a: &Actor,
        surface: &str,
        input: Input,
        parent: Option<Uuid>,
    ) -> Result<Value> {
        if input.text.trim().is_empty()
            || input.text.len() > 32768
            || input
                .goal
                .as_ref()
                .is_some_and(|s| s.trim().is_empty() || s.len() > 8192)
            || !valid_id(surface)
        {
            return Err(Fault::Bad("invalid text, goal or surface".into()));
        }
        let request = json!([a, surface, input, parent]);
        if let Some(response) = previous(tx, a, &input.operation_id, &request)? {
            return Ok(response);
        }
        let thread_id = match input.thread_id {
            Some(id) => {
                self.authorize_in(tx, a, id)?;
                let t = thread_record(tx, id)?;
                if input.goal.as_ref().is_some_and(|g| g != &t.goal)
                    || input.mode.as_ref().is_some_and(|m| m != &t.mode)
                    || (input.private && t.owner.is_none())
                    || parent.is_some() && t.parent != parent
                {
                    return Err(Fault::Conflict("thread scope is immutable".into()));
                }
                id
            }
            None => {
                let mode = input.mode.unwrap_or_else(|| "read_only".into());
                if !matches!(mode.as_str(), "read_only" | "workspace_write") {
                    return Err(Fault::Bad("invalid mode".into()));
                }
                let t = Thread {
                    id: Uuid::new_v4(),
                    tenant: a.tenant.clone(),
                    goal: input.goal.unwrap_or_else(|| input.text.clone()),
                    mode,
                    owner: input.private.then(|| a.user.clone()),
                    parent,
                };
                tx.execute(
                    "INSERT INTO threads VALUES(?,?)",
                    params![t.id.to_string(), serde_json::to_string(&t)?],
                )?;
                t.id
            }
        };
        let priority = (if a.role == "admin" && input.urgent {
            100
        } else {
            0
        }) + (if a.role == "admin" { 10 } else { 0 })
            + match surface {
                "api" | "web" | "ws" | "slack" => 3,
                "schedule" => 0,
                _ => 1,
            };
        let r = Run {
            id: Uuid::new_v4(),
            thread_id,
            actor: a.clone(),
            surface: surface.to_owned(),
            text: input.text,
            stream: input.stream,
            status: Status::Queued,
            step: 0,
            rounds: 0,
            answer: None,
            error: None,
            pending: Default::default(),
            unlocked: vec![],
            decision: None,
            resolved: None,
            wake: None,
            in_flight: false,
        };
        tx.execute(
            "INSERT INTO runs(id,thread,priority,body) VALUES(?,?,?,?)",
            params![
                r.id.to_string(),
                thread_id.to_string(),
                priority,
                serde_json::to_string(&r)?
            ],
        )?;
        event(
            tx,
            &r,
            "queued",
            json!({"surface":surface,"user":a.user,"priority":priority,"text":r.text}),
        )?;
        receipt(tx, a, &input.operation_id, &request, &r)
    }
    pub(super) fn run(&self, a: &Actor, id: Uuid) -> Result<Value> {
        let db = self.conn()?;
        let r = run_record(&db, id)?;
        self.authorize_in(&db, a, r.thread_id)?;
        Ok(serde_json::to_value(r)?)
    }
    pub(super) fn threads(&self, a: &Actor) -> Result<Value> {
        let db = self.conn()?;
        // A newly queued message must not hide an approval blocking the thread.
        let mut query = db.prepare_cached(
            "SELECT t.id, substr(t.body->>'goal', 1, 120), t.body->>'parent',
                    t.body->>'owner' IS NOT NULL, count(r.id),
                    coalesce(max(r.status) FILTER (WHERE r.status IN ('running','parked','reconcile','sleeping')),
                        (SELECT status FROM runs WHERE thread=t.id ORDER BY rowid DESC LIMIT 1))
             FROM threads t JOIN runs r ON r.thread=t.id
             WHERE t.body->>'tenant'=?1 AND (t.body->>'owner' IS NULL OR t.body->>'owner'=?2)
             GROUP BY t.id
             ORDER BY (SELECT max(id) FROM events WHERE thread=t.id) DESC",
        )?;
        let rows = query.query_map(params![a.tenant, a.user], |row| {
            Ok(json!({
                "id": row.get::<_, String>(0)?, "goal": row.get::<_, String>(1)?,
                "parentId": row.get::<_, Option<String>>(2)?, "private": row.get::<_, bool>(3)?,
                "runCount": row.get::<_, i64>(4)?, "status": row.get::<_, String>(5)?,
            }))
        })?;
        let threads = rows.collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(json!({"actor": a, "threads": threads}))
    }
    pub(super) fn thread(&self, a: &Actor, id: Uuid) -> Result<Value> {
        let db = self.conn()?;
        self.authorize_in(&db, a, id)?;
        let t = thread_record(&db, id)?;
        let mut query = db.prepare("SELECT body FROM runs WHERE thread=? ORDER BY rowid")?;
        let runs = query
            .query_map([id.to_string()], |row| row.get::<_, String>(0))?
            .map(|row| Ok(serde_json::from_str::<Value>(&row?)?))
            .collect::<Result<Vec<_>>>()?;
        // Read the stream boundary under the same lock as history. Uncommitted
        // assistant text lives only in the token events until the model returns.
        let (cursor, partial): (i64, Option<String>) = db.query_row(
            "SELECT coalesce(max(id),0), group_concat(data->>'text','' ORDER BY id)
                    FILTER (WHERE kind='token') FROM events WHERE thread=?1 AND id >=
                    coalesce((SELECT max(id) FROM events WHERE thread=?1 AND kind NOT IN ('token','queued')),0)",
            [id.to_string()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        // User messages are committed with these events, in execution order
        // rather than enqueue order (priority and steering can reorder runs).
        let mut authors = db.prepare_cached(
            "SELECT data->>'user' FROM events WHERE thread=? AND kind IN ('started','steered') ORDER BY id",
        )?;
        let senders = authors
            .query_map([id.to_string()], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(json!({
            "id": id, "goal": t.goal, "mode": t.mode, "private": t.owner.is_some(),
            "parentId": t.parent, "runs": runs, "messages": history(&db,id)?,
            "cursor": cursor, "partial": partial, "senders": senders,
        }))
    }
    pub(super) fn events(&self, a: &Actor, id: Uuid, after: i64) -> Result<Vec<Value>> {
        let db = self.conn()?;
        self.authorize_in(&db, a, id)?;
        let mut query = db.prepare(
            "SELECT id,run,kind,data FROM events WHERE thread=? AND id>? ORDER BY id LIMIT 128",
        )?;
        let rows = query.query_map(params![id.to_string(), after], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
            ))
        })?;
        rows.map(|row|{let (id,run,kind,data)=row?;Ok(json!({"id":id,"runId":run,"kind":kind,"data":serde_json::from_str::<Value>(&data)?}))}).collect()
    }
    pub(super) fn approve(&self, a: &Actor, id: Uuid, body: Approval) -> Result<Value> {
        if a.role != "admin" {
            return Err(Fault::Forbidden);
        }
        external_key(&body.operation_id)?;
        self.transact(|tx| {
            let mut r = run_record(tx, id)?;
            self.authorize_in(tx, a, r.thread_id)?;
            let request = json!(["approval", a, id, body]);
            if let Some(old) = previous(tx, a, &body.operation_id, &request)? {
                return Ok(old);
            }
            if r.step != body.step || !matches!(r.status, Status::Parked | Status::Reconcile) {
                return Err(Fault::Conflict("no pending decision at that step".into()));
            }
            if r.status == Status::Reconcile {
                r.resolved = Some(if body.allow {
                    body.result
                        .filter(|s| !s.trim().is_empty() && s.len() <= 32768)
                        .ok_or_else(|| {
                            Fault::Bad(
                                "supply the observed result; interrupted actions cannot be retried"
                                    .into(),
                            )
                        })?
                } else {
                    "Interrupted action skipped by operator".into()
                });
            }
            r.decision = Some(body.allow);
            r.status = Status::Running;
            save(tx, &r)?;
            event(
                tx,
                &r,
                if body.allow { "approved" } else { "denied" },
                json!({"step":r.step,"user":a.user}),
            )?;
            receipt(tx, a, &body.operation_id, &request, &r)
        })
    }
    pub(super) fn recover(&self) -> Result<()> {
        self.transact(|tx| {
            let mut stmt =
                tx.prepare("SELECT body FROM runs WHERE status='running' AND body->>'inFlight'=1")?;
            let rows = stmt
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            for row in rows {
                let mut r: Run = serde_json::from_str(&row)?;
                r.status = Status::Reconcile;
                r.in_flight = false;
                save(tx, &r)?;
                event(
                    tx,
                    &r,
                    "reconcile",
                    json!({"step":r.step,"call":r.pending.front()}),
                )?;
            }
            Ok(())
        })
    }
}
