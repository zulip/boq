use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::mpsc::{self, error::TrySendError};
use tokio::time::sleep;

use crate::notice::{OfflineNotice, OfflinePushNotice};
use crate::rabbitmq::{RECONNECT_DELAY, RabbitMQConfig, declare_durable_queue};
use crate::shutdown;

pub struct NotificationSender {
    tx: mpsc::Sender<Notification>,
    dropped_count: AtomicU64,
}

#[derive(Debug)]
pub enum Notification {
    MobilePush(OfflinePushNotice),
    Email(OfflineNotice),
}

struct PublishFailed {
    notification: Notification,
    error: anyhow::Error,
}

const MOBILE_PUSH_QUEUE_NAME: &str = "missedmessage_mobile_notifications";
const EMAIL_NOTIFICATION_QUEUE_NAME: &str = "missedmessage_emails";

// Bounds memory if publishes stall for a long time;
// past this, new notifications are dropped rather than queued.
const NOTIFICATION_CHANNEL_CAPACITY: usize = 1_000_000;

impl NotificationSender {
    pub fn new() -> (NotificationSender, mpsc::Receiver<Notification>) {
        let (tx, rx) = mpsc::channel(NOTIFICATION_CHANNEL_CAPACITY);

        let sender = NotificationSender {
            tx,
            dropped_count: AtomicU64::new(0),
        };
        (sender, rx)
    }

    pub fn send(&self, notification: Notification) {
        match self.tx.try_send(notification) {
            Ok(()) => {
                if self.dropped_count.load(Ordering::Relaxed) != 0 {
                    let dropped = self.dropped_count.swap(0, Ordering::Relaxed);
                    if dropped != 0 {
                        tracing::info!(
                            "notification queue has room again; {dropped} notifications were dropped"
                        );
                    }
                }
            }
            Err(TrySendError::Full(notification)) => {
                let previously_dropped = self.dropped_count.fetch_add(1, Ordering::Relaxed);
                if previously_dropped.is_multiple_of(10_000) {
                    tracing::error!(
                        "notification queue is full; dropped {notification:?} ({} dropped so far)",
                        previously_dropped + 1
                    );
                }
            }
            Err(TrySendError::Closed(_)) => {
                tracing::error!("notification publisher channel closed; dropping the notification");
            }
        }
    }
}

pub async fn run_publisher(
    rabbitmq_config: RabbitMQConfig,
    mut rx: mpsc::Receiver<Notification>,
    mut shutdown_rx: shutdown::Receiver,
) {
    let mut unpublished: Option<Notification> = None;
    let reconnect_loop = async {
        loop {
            let rabbitmq_channel = connect_until_success(&rabbitmq_config).await;
            let Err(publish_failed) =
                publish_until_failure(&rabbitmq_channel, &mut rx, unpublished.take()).await
            else {
                return;
            };

            let PublishFailed {
                notification,
                error,
            } = publish_failed;
            unpublished = Some(notification);
            tracing::error!(
                "RabbitMQ publisher failed, reconnecting in {RECONNECT_DELAY:?}: {error:#}"
            );
            sleep(RECONNECT_DELAY).await;
        }
    };
    tokio::select! {
        () = reconnect_loop => (),
        () = shutdown_rx.wait() => ()
    };
}

async fn publish_until_failure(
    rabbitmq_channel: &lapin::Channel,
    rx: &mut mpsc::Receiver<Notification>,
    unpublished: Option<Notification>,
) -> Result<(), PublishFailed> {
    if let Some(notification) = unpublished {
        publish_notification(rabbitmq_channel, notification).await?;
    }
    while let Some(notification) = rx.recv().await {
        // We .await each publish before starting the next one. If we ever
        // need more throughput here, we can switch to futures-util's
        // join_all to run multiple publishes concurrently, while fetching
        // backlogged notifications in bulk via rx.recv_many().
        publish_notification(rabbitmq_channel, notification).await?;
    }
    Ok(())
}

async fn publish_notification(
    rabbitmq_channel: &lapin::Channel,
    notification: Notification,
) -> Result<(), PublishFailed> {
    let (rabbitmq_queue_name, payload) = match &notification {
        Notification::MobilePush(notice) => (MOBILE_PUSH_QUEUE_NAME, serde_json::to_vec(notice)),
        Notification::Email(notice) => (EMAIL_NOTIFICATION_QUEUE_NAME, serde_json::to_vec(notice)),
    };
    let payload = match payload {
        Ok(payload) => payload,
        Err(error) => {
            // There's nothing to do with a notification we can't serialize other than log it
            // and drop.
            tracing::error!("failed to serialize notification {notification:?}: {error:#}");
            return Ok(());
        }
    };

    if let Err(error) = rabbitmq_channel
        .basic_publish(
            "".into(),
            rabbitmq_queue_name.into(),
            lapin::options::BasicPublishOptions::default(),
            &payload,
            lapin::BasicProperties::default().with_delivery_mode(2),
        )
        .await
    {
        let error = anyhow::Error::new(error).context(format!(
            "failed to publish {notification:?} to {rabbitmq_queue_name}"
        ));
        return Err(PublishFailed {
            notification,
            error,
        });
    };
    Ok(())
}

async fn connect_until_success(rabbitmq_config: &RabbitMQConfig) -> lapin::Channel {
    loop {
        match connect(rabbitmq_config).await {
            Ok(channel) => return channel,
            Err(error) => {
                tracing::error!(
                    "RabbitMQ publisher failed to connect, retrying in {RECONNECT_DELAY:?}: {error:#}"
                );
                sleep(RECONNECT_DELAY).await;
            }
        }
    }
}

async fn connect(rabbitmq_config: &RabbitMQConfig) -> anyhow::Result<lapin::Channel> {
    tracing::debug!(
        "publisher connecting to RabbitMQ on {}@{}:{}",
        rabbitmq_config.username,
        rabbitmq_config.host,
        rabbitmq_config.port
    );
    let rabbitmq_connection = rabbitmq_config.connect().await?;
    // We create a channel without .basic_qos here, as the publisher
    // uses it for sending-only, and doesn't consume.
    let rabbitmq_channel = rabbitmq_connection.create_channel().await?;
    let (mobile_result, emails_result) = tokio::join!(
        declare_durable_queue(&rabbitmq_channel, MOBILE_PUSH_QUEUE_NAME.into()),
        declare_durable_queue(&rabbitmq_channel, EMAIL_NOTIFICATION_QUEUE_NAME.into()),
    );
    mobile_result?;
    emails_result?;
    tracing::debug!("publisher successfully connected");
    Ok(rabbitmq_channel)
}
