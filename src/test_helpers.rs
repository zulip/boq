use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Body;
use axum::http::Request;
use axum::http::header::CONTENT_TYPE;
use axum::response::Response;
use tokio::sync::mpsc;
use tower::ServiceExt;

use crate::app_server::router;
use crate::app_state::AppState;
use crate::avatar::AvatarSettings;
use crate::notification_sender::{Notification, NotificationSender};
use crate::queues::{ClientInfo, Queues};
use crate::shutdown;
use crate::types::UserId;

pub const TEST_SHARED_SECRET: &str = "test-shared-secret";

/// Builds an `AppState` that needs no running services.
/// The db_pool we construct is just a dummy object, so code that
/// needs a database connection will fail.
/// TODO/boq: Wire this up with a real db connection once we want
/// to test code that needs to make database queries.
///
/// The returned receiver can be used to inspect the notifications that the
/// code under test wants to enqueue.
pub fn make_app_state() -> (Arc<AppState>, mpsc::Receiver<Notification>) {
    let (_shutdown_tx, shutdown_rx) = shutdown::channel().unwrap();

    let mut db_config = deadpool_postgres::Config::new();
    db_config.dbname = Some("unused".to_string());
    let db_pool = db_config
        .create_pool(
            Some(deadpool_postgres::Runtime::Tokio1),
            tokio_postgres::NoTls,
        )
        .unwrap();

    let (notification_sender, notifications_rx) = NotificationSender::new();

    let state = AppState {
        shared_secret: TEST_SHARED_SECRET.to_string(),
        secret_key: "test-secret-key".to_string(),
        avatar_settings: AvatarSettings {
            enable_gravatar: false,
            default_avatar_uri: "/static/images/default-avatar.png".to_string(),
            avatar_salt: "test-avatar-salt".to_string(),
        },
        shutdown_rx,
        db_pool,
        queues: Mutex::new(Queues::new()),
        notification_sender,
    };
    (Arc::new(state), notifications_rx)
}

pub fn make_client_info(user_profile_id: UserId) -> ClientInfo {
    ClientInfo {
        user_profile_id,
        realm_id: 1,
        event_types: None,
        client_type_name: "test".into(),
        apply_markdown: false,
        client_gravatar: false,
        slim_presence: false,
        simplified_presence_events: false,
        all_public_streams: false,
        queue_timeout: Duration::from_secs(600),
        narrow: vec![],
        bulk_message_deletion: false,
        stream_typing_notifications: false,
        user_settings_object: false,
        pronouns_field_type_supported: true,
        linkifier_url_template: false,
    }
}

/// Sends a form-encoded POST request through boq's router, following the
/// pattern in axum's testing example:
/// <https://github.com/tokio-rs/axum/blob/3f8956d/examples/testing/src/main.rs>
pub async fn post_form(state: &Arc<AppState>, uri: &str, params: &[(&str, &str)]) -> Response {
    let body = url::form_urlencoded::Serializer::new(String::new())
        .extend_pairs(params)
        .finish();
    let request = Request::post(uri)
        .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from(body))
        .unwrap();
    router(Arc::clone(state)).oneshot(request).await.unwrap()
}

pub async fn response_json(response: Response) -> serde_json::Value {
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    serde_json::from_slice(&body).unwrap()
}
