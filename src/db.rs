use std::time::Duration;

use anyhow::{Context, Result};
use deadpool_postgres::{Manager, ManagerConfig, Object, Pool, RecyclingMethod, Runtime};
use scopeguard::ScopeGuard;
use tokio::time::timeout;
use tokio_postgres::Row;
use tokio_postgres::types::ToSql;
pub use tokio_postgres::types::Type;

/// The timeout applied to socket-level connection attempts. If the hostname
/// resolves to multiple IP addresses, this will apply to each address
/// separately.
/// <https://docs.rs/tokio-postgres/latest/tokio_postgres/config/struct.Config.html#method.connect_timeout>
const POSTGRES_CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
/// Maximum time to create a brand-new pooled connection.
const POSTGRES_POOL_CREATE_TIMEOUT: Duration = Duration::from_secs(5);
/// Maximum time `pool.get()` waits for a free slot before returning a timeout.
const POSTGRES_POOL_WAIT_TIMEOUT: Duration = Duration::from_secs(5);

/// Client-side timeout for a single query, enforced via `tokio::time::timeout`.
/// Bounds queries even when PostgreSQL cannot respond (e.g., a hung server or
/// network stall), discarding the connection if hit.
const QUERY_TIMEOUT: Duration = Duration::from_secs(5);

/// Server-side `statement_timeout` parameter passed to PostgreSQL. Shorter
/// than `QUERY_TIMEOUT` so that when PostgreSQL is slow but responsive, it
/// cancels the query itself and the connection stays reusable.
const POSTGRES_STATEMENT_TIMEOUT: Duration = Duration::from_secs(4);

pub fn create_pool(password: String) -> Result<Pool> {
    let mut pg_config = tokio_postgres::Config::new();
    pg_config
        .host("localhost")
        .user("zulip")
        .password(password)
        .dbname("zulip")
        .application_name("boq")
        .connect_timeout(POSTGRES_CONNECT_TIMEOUT)
        // So that the kernel notices a dead connection sitting idle in the
        // pool.
        .keepalives_idle(Duration::from_secs(10))
        .keepalives_interval(Duration::from_secs(5))
        // How long transmitted data may remain unacknowledged before the
        // kernel closes the connection. We don't set keepalives_retries
        // because, per tcp(7), "when used with the TCP keepalive
        // (SO_KEEPALIVE) option, TCP_USER_TIMEOUT will override keepalive
        // to determine when to close a connection due to keepalive failure".
        .tcp_user_timeout(Duration::from_secs(30))
        .options(format!(
            "-c statement_timeout={}",
            POSTGRES_STATEMENT_TIMEOUT.as_millis()
        ));

    let manager = Manager::from_config(
        pg_config,
        tokio_postgres::NoTls,
        ManagerConfig {
            recycling_method: RecyclingMethod::Fast,
        },
    );

    Ok(Pool::builder(manager)
        .wait_timeout(Some(POSTGRES_POOL_WAIT_TIMEOUT))
        .create_timeout(Some(POSTGRES_POOL_CREATE_TIMEOUT))
        .runtime(Runtime::Tokio1)
        .build()?)
}

pub struct Connection(Object);

impl Connection {
    pub async fn get(pool: &Pool) -> Result<Connection> {
        Ok(Connection(
            pool.get()
                .await
                .with_context(|| "failed to get database connection")?,
        ))
    }

    /// Uses `query_typed_opt`, with each parameter's PostgreSQL type given
    /// explicitly, so the query runs in one round trip. Plain `query_opt`
    /// first prepares the statement to learn the parameter types, because
    /// tokio-postgres sends parameters in binary and must know their types
    /// to encode them.
    pub async fn query_opt(
        self,
        sql: &str,
        params: &[(&(dyn ToSql + Sync), Type)],
    ) -> Result<(Connection, Option<Row>)> {
        // If the guard is dropped mid-query (on timeout, or when the HTTP
        // request we're serving is canceled and hyper drops the request's
        // future), discard the connection rather than returning it to the pool
        // still busy with the abandoned query.
        let guard = scopeguard::guard(self.0, |object| {
            tracing::warn!("discarding a database connection whose query was interrupted");
            drop(Object::take(object));
        });
        match timeout(QUERY_TIMEOUT, guard.query_typed_opt(sql, params)).await {
            Ok(result) => {
                let object = ScopeGuard::into_inner(guard);
                Ok((Connection(object), result?))
            }
            Err(_) => anyhow::bail!("database query timed out after {QUERY_TIMEOUT:?}"),
        }
    }
}
