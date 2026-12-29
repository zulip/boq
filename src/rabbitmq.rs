use amq_protocol_types::{FieldTable, ShortString};
use amq_protocol_uri::{AMQPAuthority, AMQPQueryString, AMQPScheme, AMQPUri, AMQPUserInfo};
use anyhow::{Context, Result};
use futures_lite::StreamExt;
use lapin::message::Delivery;
use lapin::options::{BasicAckOptions, BasicConsumeOptions, BasicQosOptions, QueueDeclareOptions};
use lapin::{Channel, Connection, ConnectionProperties, Consumer};
use std::sync::Arc;
use tokio::time::{Duration, sleep, timeout};

use crate::app_state::AppState;
use crate::notice::process_notice;

pub const RABBITMQ_PORT: u16 = 5672;

/// How long to wait before reconnecting after a failed or lost connection,
/// matching Tornado's TornadoQueueClient.
pub const RECONNECT_DELAY: Duration = Duration::from_secs(2);

/// How long a single connection attempt may take, including setting up
/// its channel and queues. Tornado's TornadoQueueClient gets the same
/// bound from pika's default stack_timeout, which covers TCP and the
/// AMQP handshake.
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Clone)]
pub struct RabbitMQConfig {
    pub host: String,
    pub port: u16,
    pub username: String,
    pub password: String,
}

impl RabbitMQConfig {
    pub async fn connect(&self) -> Result<Connection> {
        Connection::connect_uri(
            AMQPUri {
                scheme: AMQPScheme::AMQP,
                authority: AMQPAuthority {
                    userinfo: AMQPUserInfo {
                        username: self.username.clone(),
                        password: self.password.clone(),
                    },
                    host: self.host.clone(),
                    port: self.port,
                },
                vhost: "/".into(),
                query: AMQPQueryString::default(),
            },
            ConnectionProperties::default(),
        )
        .await
        .with_context(|| {
            format!(
                "failed to connect to RabbitMQ at {}:{}",
                self.host, self.port
            )
        })
    }
}

struct NoticeConsumer {
    channel: Channel,
    consumer: Consumer,
}

impl NoticeConsumer {
    async fn connect(
        config: &RabbitMQConfig,
        notify_queue_name: ShortString,
    ) -> Result<NoticeConsumer> {
        tracing::debug!(
            "RabbitMQ consumer connecting to queue {notify_queue_name} on {}@{}:{}",
            config.username,
            config.host,
            config.port
        );
        let connection = config.connect().await?;

        let channel = connection.create_channel().await?;
        channel.basic_qos(100, BasicQosOptions::default()).await?;
        declare_durable_queue(&channel, notify_queue_name.clone()).await?;

        let notify_consumer = channel
            .basic_consume(
                notify_queue_name.clone(),
                "consumer".into(),
                BasicConsumeOptions::default(),
                FieldTable::default(),
            )
            .await?;

        tracing::debug!("RabbitMQ consumer listening on queue {notify_queue_name}");

        Ok(NoticeConsumer {
            channel,
            consumer: notify_consumer,
        })
    }

    async fn handle_delivery(&self, state: &Arc<AppState>, delivery: Delivery) -> Result<()> {
        tracing::debug!(
            "RabbitMQ: delivery_tag={:?} exchange={:?} routing_key={:?} redelivered={:?} data={:?}",
            delivery.delivery_tag,
            delivery.exchange,
            delivery.routing_key,
            delivery.redelivered,
            String::from_utf8_lossy(&delivery.data),
        );
        if let Err(error) = process_delivery(state, &delivery) {
            // On error, we log and ACK to discard the notice. The only errors
            // process_delivery can return are serde failures to parse the
            // notice, so discarding is the correct approach: there is nothing
            // we can do with a malformed notice.
            //
            // If process_delivery ever gains errors worth retrying, we will
            // need to add a retry mechanism here.
            tracing::error!(
                "failed to process delivery <{:?}>: {:#} | payload: {}",
                delivery.delivery_tag,
                error,
                String::from_utf8_lossy(&delivery.data),
            );
        }
        self.channel
            .basic_ack(delivery.delivery_tag, BasicAckOptions::default())
            .await?;
        Ok(())
    }

    /// # Cancellation safety
    ///
    /// Cancelled at an arbitrary .await on shutdown (see run_consumer), so
    /// everything called from here must be safe to cancel then. In-process
    /// state doesn't matter, since we're exiting, but state that outlives the
    /// process, like RabbitMQ's, does. For example, processing a notice
    /// without acking it would make the next boq process it again.
    async fn consume_until_failure(mut self, state: Arc<AppState>) -> Result<!> {
        while let Some(delivery) = self.consumer.next().await {
            self.handle_delivery(&state, delivery?).await?;
        }
        anyhow::bail!("RabbitMQ consumer was canceled");
    }
}

pub async fn run_consumer(
    rabbitmq_config: RabbitMQConfig,
    notify_queue_name: ShortString,
    state: Arc<AppState>,
) {
    let mut shutdown_rx = state.shutdown_rx.clone();
    tokio::select! {
        _ = consume_with_reconnects(&rabbitmq_config, &notify_queue_name, &state) => (),
        () = shutdown_rx.wait() => (),
    }
}

async fn consume_with_reconnects(
    rabbitmq_config: &RabbitMQConfig,
    notify_queue_name: &ShortString,
    state: &Arc<AppState>,
) -> ! {
    loop {
        let consumer = connect_until_success("consumer", async || {
            NoticeConsumer::connect(rabbitmq_config, notify_queue_name.clone()).await
        })
        .await;
        let Err(error) = consumer.consume_until_failure(Arc::clone(state)).await;
        tracing::error!("RabbitMQ consumer failed, reconnecting in {RECONNECT_DELAY:?}: {error:#}");
        sleep(RECONNECT_DELAY).await;
    }
}

// TODO/boq: Take `impl AsyncFn() -> Result<T>` once rustc can prove that
// the futures returned by AsyncFn closures are Send, as tokio::spawn
// requires. Blocked on https://github.com/rust-lang/rust/issues/110338.
pub async fn connect_until_success<T, Fut>(name: &str, connect: impl Fn() -> Fut) -> T
where
    Fut: Future<Output = Result<T>>,
{
    tracing::info!("RabbitMQ {name} connecting");
    loop {
        let error = match timeout(CONNECT_TIMEOUT, connect()).await {
            Ok(Ok(connected)) => {
                tracing::info!("RabbitMQ {name} connected");
                return connected;
            }
            Ok(Err(error)) => error,
            Err(_) => anyhow::anyhow!("timed out after {CONNECT_TIMEOUT:?}"),
        };
        tracing::error!(
            "RabbitMQ {name} failed to connect, retrying in {RECONNECT_DELAY:?}: {error:#}"
        );
        sleep(RECONNECT_DELAY).await;
    }
}

pub async fn declare_durable_queue(channel: &Channel, queue_name: ShortString) -> Result<()> {
    channel
        .queue_declare(
            queue_name.clone(),
            QueueDeclareOptions {
                durable: true,
                ..QueueDeclareOptions::default()
            },
            FieldTable::default(),
        )
        .await
        .with_context(|| format!("failed to declare queue {queue_name}"))?;
    Ok(())
}

fn process_delivery(state: &Arc<AppState>, delivery: &Delivery) -> Result<()> {
    let notice =
        serde_json::from_slice(&delivery.data).with_context(|| "failed to parse notice")?;
    process_notice(state, notice).with_context(|| "failed to process notice")
}
