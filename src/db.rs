use std::time::Duration;

use anyhow::Result;
use deadpool_postgres::{Manager, ManagerConfig, Pool, RecyclingMethod, Runtime};

/// The timeout applied to socket-level connection attempts. If the hostname
/// resolves to multiple IP addresses, this will apply to each address
/// separately.
/// <https://docs.rs/tokio-postgres/latest/tokio_postgres/config/struct.Config.html#method.connect_timeout>
const POSTGRES_CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
/// Maximum time to create a brand-new pooled connection.
const POSTGRES_POOL_CREATE_TIMEOUT: Duration = Duration::from_secs(5);
/// Maximum time `pool.get()` waits for a free slot before returning a timeout.
const POSTGRES_POOL_WAIT_TIMEOUT: Duration = Duration::from_secs(5);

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
        .tcp_user_timeout(Duration::from_secs(30));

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
