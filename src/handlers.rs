#![allow(clippy::unused_async)]

use axum::Extension;
use axum::Form;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum_extra::{TypedHeader, headers};
use constant_time_eq::constant_time_eq;
use serde::{Deserialize, Serialize};
use serde_with::{json::JsonString, serde_as};
use std::borrow::Cow;
use std::collections::HashSet;
use std::num::NonZeroU64;
use std::sync::Arc;

use crate::app_error::AppError;
use crate::app_state::AppState;
use crate::auth::AuthContext;
use crate::db;
use crate::narrow::Narrow;
use crate::notice::process_notice;
use crate::queues::{ClientEventEntry, ClientInfo, QueueId};
use crate::response::{ErrorCode, json_error, json_error_code, json_success};
use crate::types::{RealmId, UserId};

// Keep these in sync with zerver/tornado/event_queue.py.
const DEFAULT_EVENT_QUEUE_TIMEOUT_SECS: u32 = 60 * 10;
const MOBILE_EVENT_QUEUE_TIMEOUT_SECS: u32 = 12 * 60 * 60;
const MAX_QUEUE_TIMEOUT_SECS: u32 = 7 * 24 * 60 * 60;

type EventId = i64;

#[allow(dead_code, clippy::struct_excessive_bools)]
#[serde_as]
#[derive(Debug, Deserialize)]
pub struct GetEventsRequest {
    user_client: Option<Cow<'static, str>>,
    #[serde_as(as = "JsonString")]
    #[serde(default)]
    last_event_id: Option<EventId>,
    queue_id: Option<QueueId>,
    #[serde_as(as = "JsonString")]
    #[serde(default)]
    apply_markdown: bool,
    #[serde_as(as = "JsonString")]
    #[serde(default)]
    client_gravatar: bool,
    #[serde_as(as = "JsonString")]
    #[serde(default)]
    slim_presence: bool,
    #[serde_as(as = "JsonString")]
    #[serde(default)]
    simplified_presence_events: bool,
    #[serde_as(as = "JsonString")]
    #[serde(default)]
    all_public_streams: bool,
    #[serde_as(as = "JsonString")]
    #[serde(default)]
    event_types: Option<HashSet<String>>,
    #[serde_as(as = "JsonString")]
    #[serde(default)]
    dont_block: bool,
    #[serde_as(as = "JsonString")]
    #[serde(default)]
    narrow: Narrow,
    #[serde_as(as = "JsonString")]
    #[serde(default)]
    idle_queue_timeout: Option<IdleQueueTimeout>,
    #[serde_as(as = "JsonString")]
    #[serde(default)]
    bulk_message_deletion: bool,
    #[serde_as(as = "JsonString")]
    #[serde(default)]
    stream_typing_notifications: bool,
    #[serde_as(as = "JsonString")]
    #[serde(default)]
    user_settings_object: bool,
    #[serde_as(as = "JsonString")]
    #[serde(default)]
    pronouns_field_type_supported: Option<bool>,
    #[serde_as(as = "JsonString")]
    #[serde(default)]
    linkifier_url_template: bool,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum IdleQueueTimeout {
    Secs(NonZeroU64),
    Keyword(Keyword),
}

#[derive(Debug, Deserialize)]
enum Keyword {
    #[serde(rename = "mobile")]
    Mobile,
}

#[derive(Serialize)]
struct GetEventsResponse {
    events: Vec<ClientEventEntry>,
    queue_id: QueueId,
    #[serde(skip_serializing_if = "Option::is_none")]
    idle_queue_timeout_secs: Option<u32>,
}

fn bad_queue_id(queue_id: &QueueId) -> Response {
    (
        StatusCode::BAD_REQUEST,
        json_error_code(
            format!("Bad event queue id: {queue_id}"),
            ErrorCode::BadEventQueueId,
        ),
    )
        .into_response()
}

fn get_events_response(
    events: Vec<ClientEventEntry>,
    queue_id: QueueId,
    queue_timeout: Option<u32>,
) -> Response {
    (
        TypedHeader(headers::CacheControl::new().with_no_store().with_private()),
        json_success(GetEventsResponse {
            events,
            queue_id,
            idle_queue_timeout_secs: queue_timeout,
        }),
    )
        .into_response()
}

async fn get_events_backend(
    state: Arc<AppState>,
    user_profile_id: UserId,
    realm_id: RealmId,
    args: GetEventsRequest,
) -> Result<Response, AppError> {
    tracing::debug!("get_events_backend user={user_profile_id:?} {args:?}");

    if args.all_public_streams {
        // TODO/boq: check if the user is allowed to access public streams
    }

    let (queue_id, receiver) = {
        let mut queues = state.queues.lock().unwrap();

        if let Some(queue_id) = args.queue_id {
            let Some(client) = queues.by_id(user_profile_id, &queue_id) else {
                return Ok(bad_queue_id(&queue_id));
            };

            let events = client.queue.peek_events(args.last_event_id);
            if !events.is_empty() || args.dont_block {
                // We're about to serialize the events to build the response. Holding the mutex
                // any longer is unnecessary and blocks other tasks.
                drop(queues);
                return Ok(get_events_response(events, queue_id, None));
            }

            if let Some(receiver) = client.queue.wait_for_events() {
                (queue_id, receiver)
            } else {
                let events = client.queue.peek_events(args.last_event_id);
                drop(queues);
                return Ok(get_events_response(events, queue_id, None));
            }
        } else if args.dont_block {
            let events = vec![];
            let queue_timeout = match args.idle_queue_timeout {
                None => DEFAULT_EVENT_QUEUE_TIMEOUT_SECS,
                Some(IdleQueueTimeout::Keyword(Keyword::Mobile)) => MOBILE_EVENT_QUEUE_TIMEOUT_SECS,
                Some(IdleQueueTimeout::Secs(secs)) => {
                    u32::try_from(secs.get()).unwrap_or(MAX_QUEUE_TIMEOUT_SECS)
                }
            }
            .min(MAX_QUEUE_TIMEOUT_SECS);

            let info = ClientInfo {
                user_profile_id,
                realm_id,
                queue_timeout,
                event_types: args.event_types,
                client_type_name: args.user_client.unwrap_or(Cow::Borrowed("unknown-client")), // TODO/boq: detect from User-Agent
                apply_markdown: args.apply_markdown,
                client_gravatar: args.client_gravatar,
                slim_presence: args.slim_presence,
                simplified_presence_events: args.simplified_presence_events,
                all_public_streams: args.all_public_streams,
                narrow: args.narrow,
                bulk_message_deletion: args.bulk_message_deletion,
                stream_typing_notifications: args.stream_typing_notifications,
                user_settings_object: args.user_settings_object,
                pronouns_field_type_supported: args.pronouns_field_type_supported.unwrap_or(true), // TODO/boq: detect from User-Agent
                linkifier_url_template: args.linkifier_url_template,
            };
            let queue_id = queues.register(info);
            return Ok(get_events_response(events, queue_id, Some(queue_timeout)));
        } else {
            return Ok((
                StatusCode::BAD_REQUEST,
                json_error("Missing 'queue_id' argument"),
            )
                .into_response());
        }
    };

    let mut shutdown_rx = state.shutdown_rx.clone();
    let events = tokio::select! {
        result = receiver => {
            if result.is_ok() {
                let mut queues = state.queues.lock().unwrap();
                let Some(client) = queues.by_id(user_profile_id, &queue_id) else {
                    return Ok(bad_queue_id(&queue_id));
                };
                client.queue.peek_events(args.last_event_id)
            } else {
                vec![]
            }
        }
        () = shutdown_rx.wait() => vec![],
    };

    Ok(get_events_response(events, queue_id, None))
}

/// Handle `GET /`.
pub async fn get_root() -> &'static str {
    "boq 🤖\n"
}

#[derive(Debug, Deserialize)]
pub struct PostNotifyTornadoRequest {
    secret: String,
    data: String,
}

/// Handle `POST /api/internal/notify_tornado`.
pub async fn post_notify_tornado(
    State(state): State<Arc<AppState>>,
    Form(PostNotifyTornadoRequest { secret, data }): Form<PostNotifyTornadoRequest>,
) -> Result<Response, AppError> {
    // TODO/boq: Like upstream's authenticate_internal_api, also require
    // that the request come from a local address.

    if !constant_time_eq(secret.as_bytes(), state.shared_secret.as_bytes()) {
        return Ok((StatusCode::FORBIDDEN, json_error("Access denied")).into_response());
    }

    process_notice(&state, serde_json::from_str(&data)?)?;
    Ok(json_success(()).into_response())
}

/// Handle `GET /json/events` and `GET /api/v1/events`.
pub async fn get_events(
    State(state): State<Arc<AppState>>,
    Extension(AuthContext { user_id, realm_id }): Extension<AuthContext>,
    Form(args): Form<GetEventsRequest>,
) -> impl IntoResponse {
    // TODO/boq: check user port

    get_events_backend(state, user_id, realm_id, args).await
}

#[derive(Debug, Deserialize)]
pub struct DeleteEventsRequest {
    queue_id: QueueId,
}

/// Handle `GET /json/events` and `GET /api/v1/events`.
pub async fn delete_events(
    State(state): State<Arc<AppState>>,
    Extension(AuthContext { user_id, .. }): Extension<AuthContext>,
    Form(args): Form<DeleteEventsRequest>,
) -> Response {
    let mut queues = state.queues.lock().unwrap();
    if queues.delete(user_id, args.queue_id) {
        json_success(()).into_response()
    } else {
        bad_queue_id(&args.queue_id)
    }
}

#[derive(Debug, Deserialize)]
pub struct PostEventsInternalRequest {
    secret: String,
    user_profile_id: UserId,
    #[serde(flatten)]
    args: GetEventsRequest,
}

/// Handle `POST /api/v1/events/internal`.
pub async fn post_events_internal(
    State(state): State<Arc<AppState>>,
    Form(PostEventsInternalRequest {
        secret,
        user_profile_id,
        mut args,
    }): Form<PostEventsInternalRequest>,
) -> Result<Response, AppError> {
    tracing::debug!("post_events_internal user_profile_id={user_profile_id} args={args:?}");

    if !constant_time_eq(secret.as_bytes(), state.shared_secret.as_bytes()) {
        return Ok((StatusCode::FORBIDDEN, json_error("Access denied")).into_response());
    }

    let db_connection = db::Connection::get(&state.db_pool).await?;
    let sql = "SELECT realm_id FROM zerver_userprofile WHERE id = $1";
    let (_, session_row) = db_connection
        .query_opt(sql, &[(&user_profile_id, db::Type::INT4)])
        .await?;
    let Some(session_row) = session_row else {
        return Ok(StatusCode::UNAUTHORIZED.into_response());
    };

    let realm_id: RealmId = session_row.get(0);

    args.user_client.get_or_insert_with(|| "internal".into());

    // TODO/boq: publish UserActivity record

    get_events_backend(state, user_profile_id, realm_id, args).await
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::test_helpers::{
        TEST_SHARED_SECRET, make_app_state, make_client_info, post_form, response_json,
    };

    fn alert_words_notice(user_profile_id: UserId) -> String {
        json!({
            "event": {"type": "alert_words", "alert_words": ["boq"]},
            "users": [user_profile_id],
        })
        .to_string()
    }

    #[tokio::test]
    async fn test_notify_tornado() {
        let (state, _notifications_rx) = make_app_state();
        let queue_id = state.queues.lock().unwrap().register(make_client_info(11));

        let response = post_form(
            &state,
            "/api/internal/notify_tornado",
            &[
                ("secret", TEST_SHARED_SECRET),
                ("data", &alert_words_notice(11)),
            ],
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response_json(response).await,
            json!({"result": "success", "msg": ""}),
        );

        let mut queues = state.queues.lock().unwrap();
        let events = queues.by_id(11, &queue_id).unwrap().queue.peek_events(None);
        assert_eq!(
            serde_json::to_value(events).unwrap(),
            json!([{"id": 0, "type": "alert_words", "alert_words": ["boq"]}]),
        );
    }

    #[tokio::test]
    async fn test_notify_tornado_wrong_secret() {
        let (state, _notifications_rx) = make_app_state();
        let queue_id = state.queues.lock().unwrap().register(make_client_info(11));

        let response = post_form(
            &state,
            "/api/internal/notify_tornado",
            &[
                ("secret", "wrong-secret"),
                ("data", &alert_words_notice(11)),
            ],
        )
        .await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);

        let mut queues = state.queues.lock().unwrap();
        let events = queues.by_id(11, &queue_id).unwrap().queue.peek_events(None);
        assert!(events.is_empty());
    }

    #[tokio::test]
    async fn test_idle_queue_timeout() {
        let (state, _notifications_rx) = make_app_state();

        let u64_max = u64::MAX.to_string();
        let valid_cases = [
            (None, DEFAULT_EVENT_QUEUE_TIMEOUT_SECS),
            (Some("null"), DEFAULT_EVENT_QUEUE_TIMEOUT_SECS),
            (Some("\"mobile\""), MOBILE_EVENT_QUEUE_TIMEOUT_SECS),
            (Some("1"), 1),
            (Some("3600"), 3600),
            (Some("700000"), MAX_QUEUE_TIMEOUT_SECS),
            (Some("10000000000"), MAX_QUEUE_TIMEOUT_SECS),
            (Some(u64_max.as_str()), MAX_QUEUE_TIMEOUT_SECS),
        ];

        for (raw_timeout, expected) in valid_cases {
            let query = match raw_timeout {
                Some(value) => format!("dont_block=true&idle_queue_timeout={value}"),
                None => "dont_block=true".to_string(),
            };
            let args: GetEventsRequest = serde_urlencoded::from_str(&query).unwrap();
            let response = get_events_backend(Arc::clone(&state), 11, 1, args)
                .await
                .into_response();
            assert_eq!(response.status(), StatusCode::OK);

            let body = response_json(response).await;
            assert_eq!(body["idle_queue_timeout_secs"], expected);

            let queue_id: QueueId = serde_json::from_value(body["queue_id"].clone()).unwrap();
            let mut queues = state.queues.lock().unwrap();
            assert_eq!(
                queues.by_id(11, &queue_id).unwrap().info().queue_timeout,
                expected
            );
        }

        // 18446744073709551616 is u64::MAX + 1.
        for invalid in ["0", "-1", "\"invalid\"", "18446744073709551616"] {
            let query = format!("dont_block=true&idle_queue_timeout={invalid}");
            let error = serde_urlencoded::from_str::<GetEventsRequest>(&query).unwrap_err();
            assert_eq!(
                error.to_string(),
                "data did not match any variant of untagged enum IdleQueueTimeout",
                "idle_queue_timeout={invalid}",
            );
        }
    }
}
