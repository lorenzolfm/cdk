//! Deadpool-backed [`SqlBackend`] for SQLite.

use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use cdk_common::database::Error;
use cdk_sql_common::database::SqlBackend;
use deadpool::managed::{TimeoutType, Timeouts};
use deadpool::Runtime;
use tokio::sync::RwLock;

use super::common::Config;
use super::connection::{SqliteConnection, SqliteTransaction};
use super::manager::{Manager, OpenConnections, Pool, PoolError};

pub(crate) fn database_error<E>(error: E) -> Error
where
    E: std::error::Error + Send + Sync + 'static,
{
    Error::Database(Box::new(error))
}

/// SQLite backend that delegates connection pooling to Deadpool.
#[derive(Clone)]
pub struct SqliteBackend {
    pub(crate) inner: Arc<BackendInner>,
}

#[derive(Debug)]
pub(crate) struct BackendInner {
    pool: Pool,
    open: Arc<OpenConnections>,
    in_memory: bool,
    initialized: Arc<AtomicBool>,
    // Read guards cover in-flight acquisitions, checked-out leases, and async
    // rollback cleanup. `close` takes the write guard before draining idle
    // connections from Deadpool and waiting for every physical connection to
    // finish closing.
    lifecycle: Arc<RwLock<()>>,
}

impl BackendInner {
    pub(crate) fn pool(&self) -> &Pool {
        &self.pool
    }

    pub(crate) fn discard_memory(&self) {
        if self.in_memory {
            self.pool.close();
        }
    }
}

impl fmt::Debug for SqliteBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SqliteBackend")
            .field("in_memory", &self.inner.in_memory)
            .field("status", &self.inner.pool().status())
            .finish()
    }
}

#[async_trait::async_trait]
impl SqlBackend for SqliteBackend {
    type Config = Config;
    type Connection = SqliteConnection;
    type Transaction = SqliteTransaction;

    fn new(config: Config) -> Result<Self, Error> {
        let runtime = tokio::runtime::Handle::try_current().map_err(database_error)?;
        let in_memory = config.path.is_none();
        let initialized = Arc::new(AtomicBool::new(false));
        let open = Arc::new(OpenConnections::default());
        let manager = Manager::new(
            config.path,
            config.password,
            runtime,
            open.clone(),
            initialized.clone(),
        );
        let pool = Pool::builder(manager)
            .runtime(Runtime::Tokio1)
            .max_size(if in_memory { 1 } else { 20 })
            .timeouts(Timeouts {
                wait: Some(Duration::from_secs(5)),
                create: Some(Duration::from_secs(10)),
                recycle: Some(Duration::from_secs(10)),
            })
            .build()
            .map_err(database_error)?;
        Ok(Self {
            inner: Arc::new(BackendInner {
                pool,
                open,
                in_memory,
                initialized,
                lifecycle: Arc::new(RwLock::new(())),
            }),
        })
    }

    async fn acquire(&self) -> Result<Self::Connection, Error> {
        tokio::runtime::Handle::try_current()
            .map_err(|_| Error::Internal("SQLite operations require a Tokio runtime".to_owned()))?;
        if self.inner.pool().is_closed() {
            return Err(database_error(PoolError::Closed));
        }
        let lifecycle = self.inner.lifecycle.clone().read_owned().await;
        if self.inner.pool().is_closed() {
            return Err(database_error(PoolError::Closed));
        }
        let object = match self.inner.pool().get().await {
            Ok(object) => object,
            Err(error) => {
                if self.inner.in_memory
                    && self.inner.initialized.load(Ordering::Acquire)
                    && !matches!(error, PoolError::Timeout(TimeoutType::Wait))
                {
                    self.inner.pool().close();
                }
                return Err(database_error(error));
            }
        };
        if self.inner.pool().is_closed() {
            drop(object);
            return Err(database_error(PoolError::Closed));
        }
        Ok(SqliteConnection::new(object, self.inner.clone(), lifecycle))
    }

    async fn close(&self) -> Result<(), Error> {
        self.inner.pool.close();
        let _closed = self.inner.lifecycle.write().await;
        // Drain any idle connections that `Pool::close` could not remove while
        // a permit was held by a returning or cancelled borrower.
        self.inner.pool.retain(|_, _| false);
        // Also wait for connections closing on blocking workers, including
        // connections detached after failed cleanup or cancelled creation.
        self.inner.open.wait_closed().await;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
