use amq_protocol_types::{FieldTable, ShortString};
use amq_protocol_uri::{AMQPAuthority, AMQPQueryString, AMQPScheme, AMQPUri, AMQPUserInfo};
use anyhow::{Context, Result};
use futures_lite::StreamExt;
use lapin::message::Delivery;
use lapin::options::{BasicAckOptions, BasicConsumeOptions, BasicQosOptions, QueueDeclareOptions};
use lapin::{Channel, Connection, ConnectionProperties, Consumer};
use std::sync::Arc;

use crate::app_state::AppState;
use crate::notice::process_notice;

pub const RABBITMQ_PORT: u16 = 5672;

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
        .with_context(|| "failed to connect to RabbitMQ")
    }
}

pub struct RabbitMQ {
    channel: Channel,
    consumer: Consumer,
}

impl RabbitMQ {
    async fn connect(config: &RabbitMQConfig, notify_queue_name: ShortString) -> Result<RabbitMQ> {
        tracing::debug!(
            "connecting to queue {notify_queue_name} on {}@{}:{}",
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

        tracing::debug!("listening on queue {notify_queue_name}");

        Ok(RabbitMQ {
            channel,
            consumer: notify_consumer,
        })
    }

    async fn handle_delivery(&mut self, state: &Arc<AppState>, delivery: Delivery) -> Result<()> {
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

    pub async fn run(mut self, state: Arc<AppState>) -> Result<()> {
        let mut shutdown_rx = state.shutdown_rx.clone();
        loop {
            tokio::select! {
                delivery = self.consumer.next() => {
                    let Some(delivery) = delivery else {
                        anyhow::bail!("RabbitMQ consumer was canceled");
                    };
                    self.handle_delivery(&state, delivery?).await?;
                }
                () = shutdown_rx.wait() => break,
            }
        }
        Ok(())
    }
}

pub async fn run_consumer(
    rabbitmq_config: RabbitMQConfig,
    notify_queue_name: ShortString,
    state: Arc<AppState>,
) -> Result<()> {
    let rabbitmq = RabbitMQ::connect(&rabbitmq_config, notify_queue_name)
        .await
        .with_context(|| "failed to set up RabbitMQ")?;

    rabbitmq.run(state).await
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
