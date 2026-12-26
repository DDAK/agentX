use super::{schedule::Schedule, Actor, Approval, Fault, Input, Result, Runtime};
use axum::{
    body::Bytes,
    extract::{
        ws::{
            rejection::WebSocketUpgradeRejection, Message as WsMessage, WebSocket, WebSocketUpgrade,
        },
        DefaultBodyLimit, FromRequest, FromRequestParts, Path, Query, Request as AxumRequest,
        State,
    },
    http::{header, request::Parts, HeaderMap, StatusCode},
    response::{
        sse::{Event as SseEvent, KeepAlive, Sse},
        IntoResponse, Response,
    },
    routing::{get, post},
    Json, Router,
};
use futures_util::stream;
use hmac::{Hmac, Mac};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::Sha256;
use std::{borrow::Cow, collections::HashMap, env, sync::Arc, time::Duration};
use uuid::Uuid;

const SLACK_OPERATION_PREFIX: &str = "slack-events:";
const SLACK_MAX_CLOCK_SKEW_SECS: u64 = 300;
const SLACK_TIMESTAMP: &str = "x-slack-request-timestamp";
const SLACK_SIGNATURE: &str = "x-slack-signature";

#[derive(Clone)]
struct ApiState {
    runtime: Runtime,
    slack: Option<Arc<Slack>>,
}

pub(super) fn router(runtime: Runtime) -> anyhow::Result<Router> {
    let slack = Slack::from_env(&runtime)?.map(Arc::new);
    Ok(routes(ApiState { runtime, slack }))
}

fn routes(state: ApiState) -> Router {
    Router::new()
        .route(
            "/health",
            get(|| async { Json(json!({"status": "ok", "mode": "durable"})) }),
        )
        .route("/threads", get(list_threads))
        .route("/runs", post(start_run))
        .route("/runs/{id}", get(get_run))
        .route("/runs/{id}/approval", post(approve))
        .route("/threads/{id}", get(get_thread))
        .route("/threads/{id}/messages", post(send_message))
        .route("/threads/{id}/stream", get(thread_stream))
        .route("/threads/{id}/feedback", post(feedback))
        .route("/threads/{id}/schedules", get(schedules))
        .route("/schedules", post(schedule))
        .route(
            "/webhooks/slack",
            post(slack_webhook).layer(DefaultBodyLimit::max(256 * 1024)),
        )
        .route("/webhooks/{surface}", post(webhook))
        .with_state(state)
}

impl IntoResponse for Fault {
    fn into_response(self) -> Response {
        let (status, error): (_, Cow<'static, str>) = match self {
            Self::Bad(error) => (StatusCode::BAD_REQUEST, error.into()),
            Self::Conflict(error) => (StatusCode::CONFLICT, error.into()),
            Self::Forbidden => (StatusCode::FORBIDDEN, "forbidden".into()),
            Self::Missing => (StatusCode::NOT_FOUND, "not found".into()),
            Self::Internal(_) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal server error".into(),
            ),
        };
        (status, Json(json!({"error": error}))).into_response()
    }
}

struct Auth(Actor);

impl FromRequestParts<ApiState> for Auth {
    type Rejection = Response;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &ApiState,
    ) -> std::result::Result<Self, Self::Rejection> {
        bearer_actor(&state.runtime, &parts.headers).map(|actor| Self(actor.clone()))
    }
}

fn bearer_actor<'a>(
    runtime: &'a Runtime,
    headers: &HeaderMap,
) -> std::result::Result<&'a Actor, Response> {
    let actor = single_header(headers, header::AUTHORIZATION.as_str())
        .and_then(|value| value.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
        .and_then(|(_, token)| runtime.tokens.get(token.trim_start_matches(' ')));
    actor.ok_or_else(|| {
        (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, "Bearer")],
            Json(json!({"error": "bearer authentication required"})),
        )
            .into_response()
    })
}

fn single_header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    let all = headers.get_all(name);
    let mut values = all.iter();
    let value = values.next()?.to_str().ok()?;
    values.next().is_none().then_some(value)
}

fn public_operation_id(id: &str) -> Result<()> {
    if id.starts_with("internal:") || id.starts_with(SLACK_OPERATION_PREFIX) {
        return Err(Fault::Bad("operationId uses a reserved prefix".into()));
    }
    Ok(())
}

fn accept(
    runtime: &Runtime,
    actor: &Actor,
    surface: &str,
    input: Input,
) -> Result<(StatusCode, Json<Value>)> {
    public_operation_id(&input.operation_id)?;
    let run = runtime.submit(actor, surface, input)?;
    Ok((StatusCode::ACCEPTED, Json(run)))
}

async fn start_run(
    State(state): State<ApiState>,
    Auth(actor): Auth,
    Json(input): Json<Input>,
) -> Result<(StatusCode, Json<Value>)> {
    accept(&state.runtime, &actor, "api", input)
}

async fn send_message(
    State(state): State<ApiState>,
    Auth(actor): Auth,
    Path(id): Path<Uuid>,
    Json(mut input): Json<Input>,
) -> Result<(StatusCode, Json<Value>)> {
    if input.thread_id.is_some_and(|thread| thread != id) {
        return Err(Fault::Bad("threadId must match the request path".into()));
    }
    input.thread_id = Some(id);
    accept(&state.runtime, &actor, "api", input)
}

async fn get_run(
    State(state): State<ApiState>,
    Auth(actor): Auth,
    Path(id): Path<Uuid>,
) -> Result<Json<Value>> {
    state.runtime.run(&actor, id).map(Json)
}

async fn list_threads(State(state): State<ApiState>, Auth(actor): Auth) -> Result<Json<Value>> {
    state.runtime.threads(&actor).map(Json)
}

async fn get_thread(
    State(state): State<ApiState>,
    Auth(actor): Auth,
    Path(id): Path<Uuid>,
) -> Result<Json<Value>> {
    state.runtime.thread(&actor, id).map(Json)
}

async fn approve(
    State(state): State<ApiState>,
    Auth(actor): Auth,
    Path(id): Path<Uuid>,
    Json(body): Json<Approval>,
) -> Result<Json<Value>> {
    public_operation_id(&body.operation_id)?;
    state.runtime.approve(&actor, id, body).map(Json)
}

#[derive(Deserialize)]
struct Feedback {
    text: String,
}

async fn feedback(
    State(state): State<ApiState>,
    Auth(actor): Auth,
    Path(id): Path<Uuid>,
    Json(body): Json<Feedback>,
) -> Result<StatusCode> {
    state.runtime.feedback(&actor, id, &body.text)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn schedule(
    State(state): State<ApiState>,
    Auth(actor): Auth,
    Json(body): Json<Schedule>,
) -> Result<Json<Value>> {
    public_operation_id(&body.operation_id)?;
    state.runtime.schedule(&actor, body).map(Json)
}

async fn schedules(
    State(state): State<ApiState>,
    Auth(actor): Auth,
    Path(id): Path<Uuid>,
) -> Result<Json<Value>> {
    state.runtime.schedules(&actor, id).map(Json)
}

async fn webhook(
    State(state): State<ApiState>,
    Auth(actor): Auth,
    Path(surface): Path<String>,
    Json(input): Json<Input>,
) -> Result<(StatusCode, Json<Value>)> {
    if !super::valid_id(&surface) {
        return Err(Fault::Bad("invalid webhook surface".into()));
    }
    accept(&state.runtime, &actor, &surface, input)
}

#[derive(Deserialize)]
struct StreamQuery {
    after: Option<i64>,
}

fn stream_cursor(headers: &HeaderMap, query: StreamQuery) -> Result<i64> {
    let after = if headers.contains_key("last-event-id") {
        single_header(headers, "last-event-id")
            .and_then(|value| value.parse::<i64>().ok())
            .ok_or_else(|| Fault::Bad("Last-Event-ID must be a non-negative integer".into()))?
    } else {
        query.after.unwrap_or(0)
    };
    if after < 0 {
        return Err(Fault::Bad("stream cursor must be non-negative".into()));
    }
    Ok(after)
}

struct Feed {
    runtime: Runtime,
    actor: Actor,
    thread: Uuid,
    after: i64,
    pending: std::vec::IntoIter<Value>,
}

impl Feed {
    async fn next(&mut self) -> Result<(i64, Value)> {
        loop {
            if let Some(event) = self.pending.next() {
                let id = event["id"].as_i64().ok_or_else(|| {
                    Fault::Internal(anyhow::anyhow!("durable event has no numeric cursor"))
                })?;
                self.after = id;
                return Ok((id, event));
            }
            let notified = self.runtime.notify.notified();
            let events = self.runtime.events(&self.actor, self.thread, self.after)?;
            if events.is_empty() {
                let _ = tokio::time::timeout(Duration::from_secs(1), notified).await;
            } else {
                self.pending = events.into_iter();
            }
        }
    }
}

async fn thread_stream(
    State(state): State<ApiState>,
    Auth(actor): Auth,
    Path(id): Path<Uuid>,
    Query(query): Query<StreamQuery>,
    headers: HeaderMap,
    upgrade: std::result::Result<WebSocketUpgrade, WebSocketUpgradeRejection>,
) -> Result<Response> {
    let after = stream_cursor(&headers, query)?;
    state.runtime.authorize(&actor, id)?;
    let feed = Feed {
        runtime: state.runtime,
        actor,
        thread: id,
        after,
        pending: Vec::new().into_iter(),
    };
    match upgrade {
        Ok(ws) => Ok(ws
            .max_message_size(16 * 1024)
            .max_frame_size(16 * 1024)
            .on_upgrade(move |socket| socket_feed(socket, feed))),
        Err(error) if headers.contains_key(header::UPGRADE) => Ok(error.into_response()),
        Err(_) => {
            let events = stream::try_unfold(feed, |mut feed| async move {
                let (id, event) = feed
                    .next()
                    .await
                    .map_err(|_| std::io::Error::other("durable event stream stopped"))?;
                let event = SseEvent::default().id(id.to_string()).json_data(event)?;
                Ok::<_, axum::BoxError>(Some((event, feed)))
            });
            Ok((
                [(header::CACHE_CONTROL, "no-store")],
                Sse::new(events).keep_alive(KeepAlive::default()),
            )
                .into_response())
        }
    }
}

async fn socket_feed(mut socket: WebSocket, mut feed: Feed) {
    loop {
        tokio::select! {
            incoming = socket.recv() => {
                match incoming {
                    None | Some(Err(_)) | Some(Ok(WsMessage::Close(_))) => return,
                    _ => {}
                }
            }
            event = feed.next() => {
                let Ok((_, event)) = event else { return };
                if socket.send(WsMessage::Text(event.to_string().into())).await.is_err() {
                    return;
                }
            }
        }
    }
}

struct Slack {
    signing_secret: String,
    actor: Actor,
    routes: HashMap<String, HashMap<String, Uuid>>,
}

impl Slack {
    fn from_env(runtime: &Runtime) -> anyhow::Result<Option<Self>> {
        fn setting(name: &str) -> anyhow::Result<Option<String>> {
            match env::var(name) {
                Ok(value) => Ok(Some(value)),
                Err(env::VarError::NotPresent) => Ok(None),
                Err(env::VarError::NotUnicode(_)) => anyhow::bail!("{name} must be UTF-8"),
            }
        }

        let (secret, channels, token) = (
            setting("AGENTX_SLACK_SIGNING_SECRET")?,
            setting("AGENTX_SLACK_CHANNELS")?,
            setting("AGENTX_SLACK_ACTOR_TOKEN")?,
        );
        let (signing_secret, channels, token) = match (secret, channels, token) {
            (None, None, None) => return Ok(None),
            (Some(secret), Some(channels), Some(token)) if !secret.trim().is_empty() => {
                (secret, channels, token)
            }
            _ => anyhow::bail!("set AGENTX_SLACK_SIGNING_SECRET, AGENTX_SLACK_CHANNELS, and AGENTX_SLACK_ACTOR_TOKEN together"),
        };
        Self::new(runtime, signing_secret, &channels, &token).map(Some)
    }

    fn new(
        runtime: &Runtime,
        signing_secret: String,
        channels: &str,
        token: &str,
    ) -> anyhow::Result<Self> {
        let actor = runtime
            .tokens
            .get(token)
            .filter(|actor| actor.role == "member")
            .cloned()
            .ok_or_else(|| {
                anyhow::anyhow!("AGENTX_SLACK_ACTOR_TOKEN must name a member in AGENTX_TOKENS")
            })?;
        let channels: HashMap<String, Uuid> = serde_json::from_str(channels).map_err(|_| {
            anyhow::anyhow!("AGENTX_SLACK_CHANNELS must map TEAM:CHANNEL keys to thread UUIDs")
        })?;
        let mut routes: HashMap<String, HashMap<String, Uuid>> = HashMap::new();
        let db = runtime.conn()?;
        for (route, thread_id) in channels {
            let (team, channel) = route
                .split_once(':')
                .filter(|(team, channel)| slack_id(team, b"T") && slack_id(channel, b"CDG"))
                .ok_or_else(|| {
                    anyhow::anyhow!("AGENTX_SLACK_CHANNELS keys must be TEAM:CHANNEL Slack IDs")
                })?;
            let invalid_route = || {
                anyhow::anyhow!(
                "AGENTX_SLACK_CHANNELS must target existing shared threads in the configured actor's tenant"
            )
            };
            let thread =
                super::store::thread_record(&db, thread_id).map_err(|error| match error {
                    Fault::Missing => invalid_route(),
                    _ => anyhow::anyhow!("could not validate AGENTX_SLACK_CHANNELS"),
                })?;
            if thread.tenant != actor.tenant || thread.owner.is_some() {
                return Err(invalid_route());
            }
            routes
                .entry(team.into())
                .or_default()
                .insert(channel.into(), thread_id);
        }
        Ok(Self {
            signing_secret,
            actor,
            routes,
        })
    }

    fn event_input(&self, team: &str, event_id: &str, event: SlackEvent) -> Option<Input> {
        let SlackEvent::Message(event) = event else {
            return None;
        };
        if event.subtype.is_some() || event.bot_id.is_some() {
            return None;
        }
        let thread = *self.routes.get(team)?.get(&event.channel)?;
        let user = event.user.filter(|user| slack_id(user, b"UW"))?;
        let text = event.text.filter(|text| !text.trim().is_empty())?;
        Some(Input {
            operation_id: format!("{SLACK_OPERATION_PREFIX}{event_id}"),
            thread_id: Some(thread),
            text: format!("[Slack {team}/{user}]\n{text}"),
            ..Input::default()
        })
    }
}

fn slack_id(id: &str, prefixes: &[u8]) -> bool {
    let bytes = id.as_bytes();
    (2..=64).contains(&bytes.len())
        && prefixes.contains(&bytes[0])
        && bytes[1..]
            .iter()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum SlackEnvelope {
    UrlVerification {
        challenge: String,
    },
    EventCallback {
        team_id: String,
        event_id: String,
        event: SlackEvent,
    },
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum SlackEvent {
    #[serde(alias = "app_mention")]
    Message(SlackMessage),
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
struct SlackMessage {
    channel: String,
    user: Option<String>,
    subtype: Option<String>,
    bot_id: Option<String>,
    text: Option<String>,
}

async fn slack_webhook(
    State(state): State<ApiState>,
    request: AxumRequest,
) -> std::result::Result<Response, Response> {
    let headers = request.headers();
    if headers.contains_key(SLACK_SIGNATURE) || headers.contains_key(SLACK_TIMESTAMP) {
        let slack = state
            .slack
            .as_deref()
            .ok_or_else(|| Fault::Forbidden.into_response())?;
        let (mut parts, body) = request.into_parts();
        let headers = std::mem::take(&mut parts.headers);
        let body = Bytes::from_request(AxumRequest::from_parts(parts, body), &state)
            .await
            .map_err(IntoResponse::into_response)?;
        return signed_slack(&state.runtime, slack, &headers, &body)
            .map_err(IntoResponse::into_response);
    }
    let actor = bearer_actor(&state.runtime, headers)?;
    let Json(input) = Json::<Input>::from_request(request, &state)
        .await
        .map_err(IntoResponse::into_response)?;
    accept(&state.runtime, actor, "slack", input)
        .map(IntoResponse::into_response)
        .map_err(IntoResponse::into_response)
}

fn signed_slack(
    runtime: &Runtime,
    slack: &Slack,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<Response> {
    if !verify_slack(
        &slack.signing_secret,
        headers,
        body,
        chrono::Utc::now().timestamp(),
    ) {
        return Err(Fault::Forbidden);
    }
    let envelope = serde_json::from_slice(body)
        .map_err(|_| Fault::Bad("invalid Slack Events payload".into()))?;
    match envelope {
        SlackEnvelope::UrlVerification { challenge } => {
            Ok(Json(json!({"challenge": challenge})).into_response())
        }
        SlackEnvelope::EventCallback {
            team_id,
            event_id,
            event,
        } => {
            if !(3..=64).contains(&event_id.len())
                || !event_id.starts_with("Ev")
                || !event_id.bytes().all(|b| b.is_ascii_alphanumeric())
            {
                return Err(Fault::Bad("invalid Slack event_id".into()));
            }
            if let Some(input) = slack.event_input(&team_id, &event_id, event) {
                runtime.submit(&slack.actor, "slack", input)?;
            }
            Ok(StatusCode::OK.into_response())
        }
        SlackEnvelope::Other => Ok(StatusCode::OK.into_response()),
    }
}

fn verify_slack(secret: &str, headers: &HeaderMap, body: &[u8], now: i64) -> bool {
    let Some(timestamp) = single_header(headers, SLACK_TIMESTAMP) else {
        return false;
    };
    if !timestamp.bytes().all(|byte| byte.is_ascii_digit())
        || timestamp
            .parse::<i64>()
            .map_or(true, |time| now.abs_diff(time) > SLACK_MAX_CLOCK_SKEW_SECS)
    {
        return false;
    }
    let Some(hex) =
        single_header(headers, SLACK_SIGNATURE).and_then(|value| value.strip_prefix("v0="))
    else {
        return false;
    };
    let mut signature = [0; 32];
    if hex.len() != signature.len() * 2 {
        return false;
    }
    for (out, pair) in signature.iter_mut().zip(hex.as_bytes().chunks_exact(2)) {
        let (Some(high), Some(low)) = (
            char::from(pair[0]).to_digit(16),
            char::from(pair[1]).to_digit(16),
        ) else {
            return false;
        };
        *out = ((high << 4) | low) as u8;
    }
    let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(secret.as_bytes()) else {
        return false;
    };
    mac.update(b"v0:");
    mac.update(timestamp.as_bytes());
    mac.update(b":");
    mac.update(body);
    mac.verify_slice(&signature).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        durable::store,
        llm::{LiteLlmClient, LiteLlmConfig},
    };
    use axum::{body::Body, http::Request};
    use http_body_util::BodyExt;
    use std::sync::Mutex;
    use tower::ServiceExt;

    const MEMBER_TOKEN: &str = "transport-test-member";
    const OUTSIDER_TOKEN: &str = "transport-test-outsider";
    const SLACK_ACTOR_TOKEN: &str = "transport-test-slack";

    fn bearer(token: &str) -> String {
        format!("Bearer {token}")
    }

    fn fixture() -> (ApiState, Uuid) {
        let actor = |tenant: &str| Actor {
            tenant: tenant.into(),
            user: "member".into(),
            role: "member".into(),
        };
        let db = rusqlite::Connection::open_in_memory().unwrap();
        store::init(&db).unwrap();
        let runtime = Runtime {
            db: Arc::new(Mutex::new(db)),
            notify: Arc::new(tokio::sync::Notify::new()),
            tokens: Arc::new(HashMap::from([
                (MEMBER_TOKEN.into(), actor("test")),
                (OUTSIDER_TOKEN.into(), actor("outside")),
                (
                    SLACK_ACTOR_TOKEN.into(),
                    Actor {
                        user: "slack".into(),
                        ..actor("test")
                    },
                ),
            ])),
            dir: Arc::new(std::path::PathBuf::new()),
            llm: Arc::new(LiteLlmClient::new(LiteLlmConfig {
                base_url: "http://127.0.0.1:1/v1".into(),
                api_key: String::new(),
                default_model: "test".into(),
                max_tokens: 1000,
                temperature: 0.0,
            })),
            mcp: Arc::new(Vec::new()),
            max_rounds: 8,
            _lock: Arc::new(tempfile::tempfile().unwrap()),
        };
        let initial = runtime
            .submit(
                &actor("test"),
                "api",
                Input {
                    operation_id: "create-thread".into(),
                    text: "Triage incidents".into(),
                    ..Input::default()
                },
            )
            .unwrap();
        let thread = serde_json::from_value(initial["threadId"].clone()).unwrap();
        let slack = Arc::new(
            Slack::new(
                &runtime,
                "example signing secret".into(),
                &json!({"T01:C02": thread}).to_string(),
                SLACK_ACTOR_TOKEN,
            )
            .unwrap(),
        );
        (
            ApiState {
                runtime,
                slack: Some(slack),
            },
            thread,
        )
    }

    async fn response_json(response: Response) -> Value {
        serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap()
    }

    fn request(path: &str, token: &str, body: &Value) -> Request<Body> {
        Request::post(path)
            .header(header::AUTHORIZATION, bearer(token))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .unwrap()
    }

    fn slack_request(body: Value) -> Request<Body> {
        let body = body.to_string();
        let timestamp = chrono::Utc::now().timestamp();
        let mut mac = Hmac::<Sha256>::new_from_slice(b"example signing secret").unwrap();
        mac.update(format!("v0:{timestamp}:{body}").as_bytes());
        Request::post("/webhooks/slack")
            .header(SLACK_TIMESTAMP, timestamp.to_string())
            .header(
                SLACK_SIGNATURE,
                format!("v0={:x}", mac.finalize().into_bytes()),
            )
            .body(Body::from(body))
            .unwrap()
    }

    #[test]
    fn slack_signature_authenticates_exact_bytes_and_rejects_replay() {
        let secret = "example signing secret";
        let body = r#"{"type": "url_verification", "challenge":"example"}"#;
        let timestamp = 1_700_000_000;
        let signature = "v0=8d821100ccee4fd562d3abf8841480a18ee307f0f2c94f44e049cfac12cc8a13";
        let mut headers = HeaderMap::new();
        headers.insert(SLACK_TIMESTAMP, timestamp.to_string().parse().unwrap());
        headers.insert(SLACK_SIGNATURE, signature.parse().unwrap());
        assert!(verify_slack(
            secret,
            &headers,
            body.as_bytes(),
            timestamp + 300
        ));
        assert!(!verify_slack(
            secret,
            &headers,
            body.as_bytes(),
            timestamp + 301
        ));
        assert!(!verify_slack(
            secret,
            &headers,
            body.as_bytes(),
            timestamp - 301
        ));
        assert!(!verify_slack(
            secret,
            &headers,
            body.replace(' ', "").as_bytes(),
            timestamp
        ));
        headers.append(SLACK_SIGNATURE, signature.parse().unwrap());
        assert!(!verify_slack(secret, &headers, body.as_bytes(), timestamp));
    }

    #[test]
    fn slack_cannot_target_private_threads_even_when_the_actor_owns_them() {
        let (state, _) = fixture();
        let actor = &state.runtime.tokens[SLACK_ACTOR_TOKEN];
        let private_run = state
            .runtime
            .submit(
                actor,
                "api",
                Input {
                    operation_id: "private-incident".into(),
                    text: "Private incident".into(),
                    private: true,
                    ..Input::default()
                },
            )
            .unwrap();
        let slack = Slack::new(
            &state.runtime,
            "example signing secret".into(),
            &json!({"T01:C02": private_run["threadId"]}).to_string(),
            SLACK_ACTOR_TOKEN,
        );
        assert!(slack.is_err());
    }

    #[tokio::test]
    async fn slack_handshake_and_retries_do_not_expose_or_duplicate_thread_data() {
        let (state, thread) = fixture();
        let app = routes(state);
        let handshake = json!({
            "type": "url_verification", "challenge": "known", "token": "obsolete-secret"
        });
        let mut forged = slack_request(handshake.clone());
        forged.headers_mut().remove(SLACK_SIGNATURE);
        let denied = app.clone().oneshot(forged).await.unwrap();
        assert_eq!(denied.status(), StatusCode::FORBIDDEN);
        let challenge = app.clone().oneshot(slack_request(handshake)).await.unwrap();
        assert_eq!(challenge.status(), StatusCode::OK);
        assert_eq!(
            response_json(challenge).await,
            json!({"challenge": "known"})
        );

        let event = |team: &str, id: &str, bot: Option<&str>| {
            json!({
                "type": "event_callback", "team_id": team, "event_id": id,
                "event": {"type": "message", "user": "U03", "channel": "C02",
                          "bot_id": bot, "text": "Check the incident"}
            })
        };
        for input in [
            event("T01", "Ev05", None),
            event("T01", "Ev05", None),
            event("T99", "Ev06", None),
            event("T01", "Ev07", Some("B04")),
            json!({"type": "event_callback", "team_id": "T01", "event_id": "Ev08",
                   "event": {"type": "team_join", "user": {"id": "U03"}}}),
        ] {
            let response = app.clone().oneshot(slack_request(input)).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert!(response
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .is_empty());
        }
        let thread = app
            .oneshot(
                Request::get(format!("/threads/{thread}"))
                    .header(header::AUTHORIZATION, bearer(MEMBER_TOKEN))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let thread = response_json(thread).await;
        let runs = thread["runs"].as_array().unwrap();
        assert_eq!(runs.len(), 2);
        assert_eq!(runs[1]["text"], "[Slack T01/U03]\nCheck the incident");
        assert_eq!(runs[1]["actor"]["role"], "member");
    }

    #[tokio::test]
    async fn generic_events_use_shared_threads_and_sse_reconnects_without_replay() {
        let (state, thread) = fixture();
        let app = routes(state);
        let body = json!({"operationId": "gh:delivery", "threadId": thread, "text": "New PR"});
        let spoof =
            json!({"operationId": "slack-events:Ev05", "threadId": thread, "text": "Spoof"});
        let rejected = app
            .clone()
            .oneshot(request("/webhooks/slack", MEMBER_TOKEN, &spoof))
            .await
            .unwrap();
        assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);
        let response = app
            .clone()
            .oneshot(request("/webhooks/github", MEMBER_TOKEN, &body))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let run = response_json(response).await;
        let response = app
            .clone()
            .oneshot(request("/webhooks/github", MEMBER_TOKEN, &body))
            .await
            .unwrap();
        assert_eq!(response_json(response).await["id"], run["id"]);
        let mut changed = body.clone();
        changed["text"] = json!("Changed PR");
        let conflict = app
            .clone()
            .oneshot(request("/webhooks/github", MEMBER_TOKEN, &changed))
            .await
            .unwrap();
        assert_eq!(conflict.status(), StatusCode::CONFLICT);
        changed["operationId"] = json!("external-mail:delivery");
        let denied = app
            .clone()
            .oneshot(request("/webhooks/email", OUTSIDER_TOKEN, &changed))
            .await
            .unwrap();
        assert_eq!(denied.status(), StatusCode::NOT_FOUND);
        for surface in ["email", "support-tickets"] {
            changed["operationId"] = json!(format!("{surface}:delivery"));
            let response = app
                .clone()
                .oneshot(request(
                    &format!("/webhooks/{surface}"),
                    MEMBER_TOKEN,
                    &changed,
                ))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::ACCEPTED);
            assert_eq!(response_json(response).await["threadId"], json!(thread));
        }

        let stream = |token: &str| {
            Request::get(format!("/threads/{thread}/stream?after=0"))
                .header(header::AUTHORIZATION, bearer(token))
                .header("last-event-id", "1")
                .body(Body::empty())
                .unwrap()
        };
        let denied = app.clone().oneshot(stream(OUTSIDER_TOKEN)).await.unwrap();
        assert_eq!(denied.status(), StatusCode::NOT_FOUND);
        let mut anonymous = stream(MEMBER_TOKEN);
        anonymous.headers_mut().remove(header::AUTHORIZATION);
        let missing_auth = app.clone().oneshot(anonymous).await.unwrap();
        assert_eq!(missing_auth.status(), StatusCode::UNAUTHORIZED);
        let resumed = app.oneshot(stream(MEMBER_TOKEN)).await.unwrap();
        assert_eq!(resumed.status(), StatusCode::OK);
        assert_eq!(resumed.headers()[header::CONTENT_TYPE], "text/event-stream");
        let mut body = resumed.into_body();
        let frame = tokio::time::timeout(Duration::from_secs(1), body.frame())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap();
        let message = std::str::from_utf8(&frame).unwrap();
        assert!(message.lines().any(|line| line == "id: 2"));
        let event: Value = serde_json::from_str(
            message
                .lines()
                .find_map(|line| line.strip_prefix("data: "))
                .unwrap(),
        )
        .unwrap();
        assert_eq!(event["runId"], run["id"]);
        assert_eq!(event["kind"], "queued");
    }

    #[tokio::test]
    async fn websocket_replays_the_same_thread_events_and_checks_auth() {
        use futures_util::StreamExt;
        use tokio_tungstenite::{
            connect_async,
            tungstenite::{client::IntoClientRequest, Error},
        };

        let (state, thread) = fixture();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "ws://{}/threads/{thread}/stream?after=0",
            listener.local_addr().unwrap()
        );
        let server =
            tokio::spawn(async move { axum::serve(listener, routes(state)).await.unwrap() });
        let request = |token: &str| {
            let mut request = url.as_str().into_client_request().unwrap();
            request
                .headers_mut()
                .insert(header::AUTHORIZATION, bearer(token).parse().unwrap());
            request
        };
        let blocked = connect_async(request(OUTSIDER_TOKEN)).await;
        assert!(
            matches!(blocked, Err(Error::Http(response)) if response.status() == StatusCode::NOT_FOUND)
        );
        let (mut socket, _) = connect_async(request(MEMBER_TOKEN)).await.unwrap();
        let frame = tokio::time::timeout(Duration::from_secs(1), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let event: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
        assert_eq!(event["id"], 1);
        assert_eq!(event["kind"], "queued");
        server.abort();
    }
}
