use super::{Actor, Fault, Input, Result, Runtime};
use chrono::{DateTime, Utc};
use cron::Schedule as Cron;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{collections::HashSet, fs};
use uuid::Uuid;

const TICK_LIMIT: usize = 32;

pub(super) fn init(db: &Connection) -> Result<()> {
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS schedules (
            id TEXT PRIMARY KEY NOT NULL,
            tenant TEXT NOT NULL,
            thread TEXT NOT NULL REFERENCES threads(id),
            name TEXT NOT NULL,
            owner TEXT NOT NULL,
            cron TEXT NOT NULL,
            text TEXT NOT NULL,
            next_due INTEGER,
            last_due INTEGER,
            UNIQUE (tenant, thread, name)
        );
        CREATE INDEX IF NOT EXISTS schedules_due ON schedules(next_due, id) WHERE next_due IS NOT NULL;
        CREATE TABLE IF NOT EXISTS schedule_operations (
            tenant TEXT NOT NULL,
            key TEXT NOT NULL,
            request TEXT NOT NULL,
            response TEXT NOT NULL,
            PRIMARY KEY (tenant, key)
        );",
    )?;
    Ok(())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Schedule {
    pub operation_id: String,
    pub thread_id: Uuid,
    pub name: String,
    pub cron: String,
    pub text: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Definition {
    thread_id: Uuid,
    name: String,
    cron: String,
    text: String,
}

#[derive(Deserialize)]
struct Preset {
    tenant: String,
    user: String,
    #[serde(flatten)]
    definition: Definition,
}

struct Due<'a> {
    actor: &'a Actor,
    id: String,
    thread: Uuid,
    cron: String,
    text: String,
    at: i64,
}

impl Runtime {
    pub(super) fn schedule(&self, actor: &Actor, body: Schedule) -> Result<Value> {
        self.schedule_at(actor, body, Utc::now())
    }

    fn schedule_at(&self, actor: &Actor, body: Schedule, now: DateTime<Utc>) -> Result<Value> {
        if actor.role != "admin" {
            return Err(Fault::Forbidden);
        }
        if body.operation_id.trim().is_empty() || body.operation_id.len() > 256 {
            return Err(Fault::Bad("invalid operationId".into()));
        }
        let Schedule {
            operation_id,
            thread_id,
            name,
            cron,
            text,
        } = body;
        let definition = Definition {
            thread_id,
            name,
            cron,
            text,
        };
        self.transact(|tx| {
            self.authorize_in(tx, actor, thread_id)?;
            let request = serde_json::to_string(&(actor, &definition))?;
            let previous = tx.query_row(
                "SELECT request, response FROM schedule_operations WHERE tenant = ? AND key = ?",
                params![actor.tenant, operation_id],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            ).optional()?;
            if let Some((saved, response)) = previous {
                if saved != request {
                    return Err(Fault::Conflict("operationId already used for a different schedule request".into()));
                }
                return Ok(serde_json::from_str(&response)?);
            }
            let (id, next) = upsert(tx, actor, &definition, now)?;
            let response = view(&id, thread_id, definition.name.trim(), definition.cron.trim(), &definition.text, next)?;
            tx.execute(
                "INSERT INTO schedule_operations (tenant, key, request, response) VALUES (?, ?, ?, ?)",
                params![actor.tenant, operation_id, request, response.to_string()],
            )?;
            Ok(response)
        })
    }

    pub(super) fn schedules(&self, actor: &Actor, id: Uuid) -> Result<Value> {
        let db = self.conn()?;
        self.authorize_in(&db, actor, id)?;
        let mut stmt = db.prepare_cached(
            "SELECT id, name, cron, text, next_due FROM schedules WHERE tenant = ? AND thread = ? ORDER BY name",
        )?;
        let mut rows = stmt.query(params![actor.tenant, id.to_string()])?;
        let mut result = Vec::new();
        while let Some(row) = rows.next()? {
            result.push(view(
                row.get_ref(0)?.as_str().map_err(invalid_row)?,
                id,
                row.get_ref(1)?.as_str().map_err(invalid_row)?,
                row.get_ref(2)?.as_str().map_err(invalid_row)?,
                row.get_ref(3)?.as_str().map_err(invalid_row)?,
                row.get(4)?,
            )?);
        }
        Ok(Value::Array(result))
    }

    pub(super) fn load_schedules(&self) -> Result<()> {
        if let Some(path) = std::env::var_os("AGENTX_SCHEDULES") {
            let presets: Vec<Preset> = serde_json::from_slice(&fs::read(path)?).map_err(|_| {
                Fault::Bad("AGENTX_SCHEDULES must contain an array of schedule definitions".into())
            })?;
            self.apply_presets(&presets, Utc::now())?;
        }
        Ok(())
    }

    fn apply_presets(&self, presets: &[Preset], now: DateTime<Utc>) -> Result<()> {
        let mut names = HashSet::new();
        self.transact(|tx| {
            for preset in presets {
                let d = &preset.definition;
                if !names.insert((&preset.tenant, d.thread_id, d.name.trim())) {
                    return Err(Fault::Bad("duplicate schedule in AGENTX_SCHEDULES".into()));
                }
                let actor = self
                    .schedule_admin(&preset.tenant, &preset.user)
                    .ok_or(Fault::Forbidden)?;
                self.authorize_in(tx, actor, d.thread_id)?;
                upsert(tx, actor, d, now)?;
            }
            Ok(())
        })
    }

    fn schedule_admin(&self, tenant: &str, user: &str) -> Option<&Actor> {
        self.tokens
            .values()
            .find(|a| a.role == "admin" && a.tenant == tenant && a.user == user)
    }

    pub(super) fn tick(&self) -> Result<()> {
        self.tick_at(Utc::now())
    }

    fn tick_at(&self, now: DateTime<Utc>) -> Result<()> {
        let mut db = self.conn()?;
        let tx = db.transaction()?;
        let mut due = Vec::new();
        {
            let mut stmt = tx.prepare_cached(
                "SELECT tenant, owner, id, thread, cron, text, next_due
                 FROM schedules WHERE next_due <= ? ORDER BY next_due, id",
            )?;
            let mut rows = stmt.query([now.timestamp()])?;
            while due.len() < TICK_LIMIT {
                let Some(row) = rows.next()? else { break };
                let tenant = row.get_ref(0)?.as_str().map_err(invalid_row)?;
                let user = row.get_ref(1)?.as_str().map_err(invalid_row)?;
                let Some(actor) = self.schedule_admin(tenant, user) else {
                    continue;
                };
                let thread = row.get_ref(3)?.as_str().map_err(invalid_row)?;
                due.push(Due {
                    actor,
                    id: row.get(2)?,
                    thread: Uuid::parse_str(thread).map_err(anyhow::Error::from)?,
                    cron: row.get(4)?,
                    text: row.get(5)?,
                    at: row.get(6)?,
                });
            }
        }
        if due.is_empty() {
            return Ok(());
        }
        for job in due {
            let cron = parse_cron(&job.cron)?;
            let next = next_due(&cron, &utc(job.at)?);
            self.submit_in(
                &tx,
                job.actor,
                "schedule",
                Input {
                    operation_id: format!("schedule:{}:{}", job.id, job.at),
                    thread_id: Some(job.thread),
                    text: job.text,
                    ..Input::default()
                },
            )?;
            // The run, its operation receipt, and the schedule cursor commit together.
            tx.execute(
                "UPDATE schedules SET next_due = ?, last_due = ? WHERE id = ?",
                params![next, job.at, job.id],
            )?;
        }
        tx.commit()?;
        drop(db);
        self.notify.notify_waiters();
        Ok(())
    }
}

fn upsert(
    db: &Connection,
    actor: &Actor,
    d: &Definition,
    now: DateTime<Utc>,
) -> Result<(String, Option<i64>)> {
    let name = d.name.trim();
    let cron = d.cron.trim();
    if name.is_empty() || name.len() > 96 {
        return Err(Fault::Bad("schedule name must be 1 to 96 bytes".into()));
    }
    if d.text.trim().is_empty() || d.text.len() > 32768 {
        return Err(Fault::Bad("schedule text must be 1 to 32768 bytes".into()));
    }
    let cron_spec = parse_cron(cron)?;
    let thread = d.thread_id.to_string();
    let existing = db.query_row(
        "SELECT id, cron, next_due, last_due FROM schedules WHERE tenant = ? AND thread = ? AND name = ?",
        params![actor.tenant, thread, name],
        |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, Option<i64>>(2)?, row.get::<_, Option<i64>>(3)?)),
    ).optional()?;
    let upcoming = |last: Option<i64>| -> Result<Option<i64>> {
        let after = last.map(utc).transpose()?.map_or(now, |last| last.max(now));
        next_due(&cron_spec, &after)
            .map(Some)
            .ok_or_else(|| Fault::Bad("cron has no future occurrence".into()))
    };
    let (id, next) = match existing {
        Some((id, old_cron, next, last)) => {
            // A text edit or preset reload must not discard pending occurrences.
            let next = if old_cron == cron || cron_spec.timeunitspec_eq(&parse_cron(&old_cron)?) {
                next
            } else {
                upcoming(last)?
            };
            db.execute(
                "UPDATE schedules SET owner = ?, cron = ?, text = ?, next_due = ? WHERE id = ?",
                params![actor.user, cron, d.text, next, id],
            )?;
            (id, next)
        }
        None => {
            let id = Uuid::new_v4().to_string();
            let next = upcoming(None)?;
            db.execute(
                "INSERT INTO schedules (id, tenant, thread, name, owner, cron, text, next_due) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                params![id, actor.tenant, thread, name, actor.user, cron, d.text, next],
            )?;
            (id, next)
        }
    };
    Ok((id, next))
}

fn parse_cron(expr: &str) -> Result<Cron> {
    if expr.len() > 512 {
        return Err(Fault::Bad("cron must be at most 512 bytes".into()));
    }
    let parsed = if expr.split_whitespace().count() == 5 {
        Cron::try_from(format!("0 {expr}"))
    } else {
        Cron::try_from(expr)
    };
    parsed.map_err(|_| Fault::Bad("invalid UTC cron expression".into()))
}

fn next_due(cron: &Cron, after: &DateTime<Utc>) -> Option<i64> {
    cron.after(after).next().map(|at| at.timestamp())
}

fn utc(seconds: i64) -> Result<DateTime<Utc>> {
    DateTime::from_timestamp(seconds, 0)
        .ok_or_else(|| anyhow::anyhow!("invalid schedule timestamp").into())
}

fn invalid_row(error: rusqlite::types::FromSqlError) -> Fault {
    Fault::Internal(error.into())
}

fn view(
    id: &str,
    thread: Uuid,
    name: &str,
    cron: &str,
    text: &str,
    next: Option<i64>,
) -> Result<Value> {
    Ok(json!({
        "id": id,
        "threadId": thread,
        "name": name,
        "cron": cron,
        "text": text,
        "nextRunAt": next.map(utc).transpose()?,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        durable::store,
        llm::{LiteLlmClient, LiteLlmConfig},
    };
    use chrono::TimeZone;
    use std::{
        path::Path,
        sync::{Arc, Mutex},
    };
    use tokio::sync::Notify;

    fn actor(tenant: &str, user: &str, role: &str) -> Actor {
        Actor {
            tenant: tenant.into(),
            user: user.into(),
            role: role.into(),
        }
    }

    fn runtime(dir: &Path, actors: &[&Actor]) -> Runtime {
        let db = Connection::open(dir.join("schedule-test.sqlite")).unwrap();
        store::init(&db).unwrap();
        init(&db).unwrap();
        Runtime {
            db: Arc::new(Mutex::new(db)),
            notify: Arc::new(Notify::new()),
            tokens: Arc::new(
                actors
                    .iter()
                    .enumerate()
                    .map(|(i, actor)| (format!("fixture-token-{i:04}"), (*actor).clone()))
                    .collect(),
            ),
            dir: Arc::new(dir.to_path_buf()),
            llm: Arc::new(LiteLlmClient::new(LiteLlmConfig {
                base_url: "omp://local".into(),
                api_key: String::new(),
                default_model: "fixture".into(),
                max_tokens: 32,
                temperature: 0.0,
            })),
            mcp: Arc::new(Vec::new()),
            max_rounds: 1,
            _lock: Arc::new(tempfile::tempfile_in(dir).unwrap()),
        }
    }

    fn thread(rt: &Runtime, actor: &Actor, private: bool) -> Uuid {
        let run = rt
            .submit(
                actor,
                "api",
                Input {
                    operation_id: "create-thread".into(),
                    text: "Start a thread".into(),
                    private,
                    ..Input::default()
                },
            )
            .unwrap();
        serde_json::from_value(run["threadId"].clone()).unwrap()
    }

    fn at(second: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2030, 1, 1, 0, 0, second).unwrap()
    }

    fn job(id: Uuid, key: &str, expr: &str, text: &str) -> Schedule {
        Schedule {
            operation_id: key.into(),
            thread_id: id,
            name: "check".into(),
            cron: expr.into(),
            text: text.into(),
        }
    }

    fn next(rt: &Runtime, actor: &Actor, id: Uuid) -> Value {
        rt.schedules(actor, id).unwrap()[0]["nextRunAt"].clone()
    }

    fn dispatched(rt: &Runtime, actor: &Actor, id: Uuid) -> Vec<String> {
        rt.thread(actor, id).unwrap()["runs"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|run| run["surface"] == "schedule")
            .map(|run| run["text"].as_str().unwrap().to_owned())
            .collect()
    }

    #[test]
    fn cron_parses_utc_minute_second_year_and_alias_forms() {
        let minute = Some(at(0).timestamp() + 300);
        assert_eq!(
            next_due(&parse_cron("*/5 * * * *").unwrap(), &at(0)),
            minute
        );
        assert_eq!(
            next_due(&parse_cron("0 */5 * * * *").unwrap(), &at(0)),
            minute
        );
        let finite = parse_cron("15 0 0 1 JAN * 2030").unwrap();
        assert_eq!(next_due(&finite, &at(14)), Some(at(15).timestamp()));
        assert_eq!(next_due(&finite, &at(15)), None);
        assert_eq!(
            next_due(&parse_cron("@daily").unwrap(), &at(0)),
            Some(at(0).timestamp() + 86400)
        );
        for invalid in [
            "",
            "@frequently",
            "@daily garbage",
            "60 * * * * *",
            "*/0 * * * * *",
        ] {
            assert!(
                matches!(parse_cron(invalid), Err(Fault::Bad(_))),
                "{invalid}"
            );
        }
    }

    #[test]
    fn upserts_require_admin_thread_access_and_idempotent_keys() {
        let dir = tempfile::tempdir().unwrap();
        let ada = actor("team", "ada", "admin");
        let member = actor("team", "max", "member");
        let peer = actor("team", "sam", "admin");
        let other = actor("elsewhere", "ada", "admin");
        let rt = runtime(dir.path(), &[&ada, &member, &peer, &other]);
        let id = thread(&rt, &ada, true);
        let initial = || job(id, "once", "15 * * * * *", "first");
        assert!(matches!(
            rt.schedule_at(&member, initial(), at(0)),
            Err(Fault::Forbidden)
        ));
        for actor in [&peer, &other] {
            assert!(matches!(
                rt.schedule_at(actor, initial(), at(0)),
                Err(Fault::Missing)
            ));
            assert!(matches!(rt.schedules(actor, id), Err(Fault::Missing)));
        }
        let saved = rt.schedule_at(&ada, initial(), at(0)).unwrap();
        assert_eq!(saved["nextRunAt"], json!(at(15)));
        let different = job(id, "once", "15 * * * * *", "different");
        assert!(matches!(
            rt.schedule_at(&ada, different, at(0)),
            Err(Fault::Conflict(_))
        ));
        let edited = rt
            .schedule_at(&ada, job(id, "two", "15 * * * * *", "edited"), at(16))
            .unwrap();
        assert_eq!(edited["id"], saved["id"]);
        assert_eq!(edited["nextRunAt"], json!(at(15)));
        assert_eq!(rt.schedule_at(&ada, initial(), at(16)).unwrap(), saved);
        assert_eq!(rt.schedules(&ada, id).unwrap()[0]["text"], "edited");
        let other_id = thread(&rt, &other, false);
        assert_eq!(
            rt.schedule_at(
                &other,
                job(other_id, "once", "15 * * * * *", "other"),
                at(0)
            )
            .unwrap()["text"],
            "other"
        );
    }

    #[test]
    fn failed_dispatch_rolls_back_and_restart_does_not_duplicate_a_run() {
        let dir = tempfile::tempdir().unwrap();
        let ada = actor("team", "ada", "admin");
        let rt = runtime(dir.path(), &[&ada]);
        let id = thread(&rt, &ada, false);
        let cron = "15 0 0 1 1 * 2030";
        let saved = rt
            .schedule_at(&ada, job(id, "create", cron, "scheduled text"), at(0))
            .unwrap();
        rt.conn()
            .unwrap()
            .execute_batch(
                "CREATE TEMP TRIGGER fail_advance BEFORE UPDATE OF next_due ON schedules
             BEGIN SELECT RAISE(ABORT, 'injected failure'); END;",
            )
            .unwrap();
        assert!(matches!(rt.tick_at(at(15)), Err(Fault::Internal(_))));
        assert!(dispatched(&rt, &ada, id).is_empty());
        assert_eq!(next(&rt, &ada, id), json!(at(15)));
        drop(rt);

        let rt = runtime(dir.path(), &[&ada]);
        rt.tick_at(at(17)).unwrap();
        assert_eq!(next(&rt, &ada, id), Value::Null);
        let key: String = rt
            .conn()
            .unwrap()
            .query_row(
                "SELECT key FROM operations WHERE tenant = ? AND key LIKE 'schedule:%'",
                ["team"],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            key,
            format!(
                "schedule:{}:{}",
                saved["id"].as_str().unwrap(),
                at(15).timestamp()
            )
        );
        drop(rt);

        let rt = runtime(dir.path(), &[&ada]);
        rt.tick_at(at(18)).unwrap();
        assert_eq!(dispatched(&rt, &ada, id), ["scheduled text"]);
    }

    #[test]
    fn changed_cadence_after_a_clock_rollback_cannot_refire_an_instant() {
        let dir = tempfile::tempdir().unwrap();
        let ada = actor("team", "ada", "admin");
        let rt = runtime(dir.path(), &[&ada]);
        let id = thread(&rt, &ada, false);
        rt.schedule_at(&ada, job(id, "create", "15 * * * * *", "first"), at(0))
            .unwrap();
        rt.tick_at(at(17)).unwrap();
        rt.schedule_at(&ada, job(id, "edit", "15,20 * * * * *", "second"), at(10))
            .unwrap();
        assert_eq!(next(&rt, &ada, id), json!(at(20)));
        rt.tick_at(at(17)).unwrap();
        rt.tick_at(at(20)).unwrap();
        assert_eq!(dispatched(&rt, &ada, id), ["first", "second"]);
    }

    #[test]
    fn presets_require_a_configured_admin_and_reload_without_losing_due_work() {
        let dir = tempfile::tempdir().unwrap();
        let ada = actor("team", "ada", "admin");
        let member = actor("team", "max", "member");
        let rt = runtime(dir.path(), &[&ada, &member]);
        let id = thread(&rt, &ada, false);
        let presets = |second_user: &str| {
            serde_json::from_value::<Vec<Preset>>(json!([
            {"tenant":"team", "user":"ada", "threadId":id, "name":"first", "cron":"15 * * * * *", "text":"first"},
            {"tenant":"team", "user":second_user, "threadId":id, "name":"second", "cron":"20 * * * * *", "text":"second"}
        ])).unwrap()
        };
        assert!(matches!(
            rt.apply_presets(&presets("max"), at(0)),
            Err(Fault::Forbidden)
        ));
        assert_eq!(rt.schedules(&ada, id).unwrap(), json!([]));
        rt.apply_presets(&presets("ada"), at(0)).unwrap();
        drop(rt);

        let rt = runtime(dir.path(), &[&ada, &member]);
        rt.apply_presets(&presets("ada"), at(16)).unwrap();
        assert_eq!(next(&rt, &ada, id), json!(at(15)));
        rt.tick_at(at(20)).unwrap();
        assert_eq!(dispatched(&rt, &ada, id), ["first", "second"]);
    }
}
