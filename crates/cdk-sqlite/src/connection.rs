//! Connections and transactions checked out from the Deadpool pool.

use std::sync::Arc;
use std::time::Duration;

use cdk_common::database::Error;
use cdk_sql_common::database::{
    CleanupOutcome, ConnectionMetrics, DatabaseExecutor, DbBackend, DiscardReason, SqlConnection,
    SqlTransaction,
};
use cdk_sql_common::stmt::{Column, Statement};
use sqlite_thin::Connection;
use tokio::sync::{oneshot, Mutex, OwnedRwLockReadGuard};

use super::async_sqlite;
use super::backend::{database_error, BackendInner};
use super::manager::{InteractError, Object};

/// Driver name reported to the SQL stores.
const BACKEND_NAME: &str = "sqlite";

/// Upper bound for waiting on a running closure and rolling back a dirty
/// connection on drop.
const CLEANUP_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, thiserror::Error)]
enum ConnectionError {
    #[error("SQLite connection was consumed by a cancelled operation")]
    Consumed,
    #[error("SQLite blocking operation panicked")]
    WorkerPanic,
    #[error("SQLite blocking operation was aborted")]
    WorkerAborted,
}

/// Where a statement runs, which decides what its checkout is left with.
#[derive(Debug, Clone, Copy)]
enum Scope {
    /// Outside a transaction: the statement is finished when it returns.
    Autocommit,
    /// Inside `BEGIN IMMEDIATE`: the checkout stays dirty until `COMMIT` or `ROLLBACK`.
    Transaction,
}

/// Final statement sent to close an explicit transaction.
#[derive(Debug, Clone, Copy)]
enum FinishCommand {
    Commit,
    Rollback,
}

impl FinishCommand {
    fn as_sql(self) -> &'static str {
        match self {
            Self::Commit => "COMMIT",
            Self::Rollback => "ROLLBACK",
        }
    }
}

/// Owned checkout resources whose drop order releases the pooled connection
/// before updating active-connection metrics and releasing the close barrier.
#[derive(Debug)]
struct CheckedOut {
    object: Object,
    _metrics: ConnectionMetrics,
    // Drop after `object` and `_metrics` so `close` only completes once the
    // pooled connection and active-connection gauge have been released.
    _lifecycle: OwnedRwLockReadGuard<()>,
}

/// One Deadpool checkout.
///
/// A dirty lease may have an open transaction or a blocking closure still
/// running. Dropping it does not return the connection to Deadpool directly:
/// a cleanup task first waits for any running closure, then runs `ROLLBACK` if
/// not in autocommit mode, and removes the connection from the pool if that
/// fails or times out.
#[derive(Debug)]
struct Lease {
    checkout: Option<CheckedOut>,
    dirty: bool,
    pending: Option<oneshot::Receiver<()>>,
    owner: Arc<BackendInner>,
}

impl Lease {
    fn object(&self) -> &Object {
        &self
            .checkout
            .as_ref()
            .expect("lease owns its checkout until drop")
            .object
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if !self.dirty {
            return;
        }
        let Some(checkout) = self.checkout.take() else {
            return;
        };
        let pending = self.pending.take();
        let owner = self.owner.clone();
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                let cleanup = Cleanup::new(checkout, owner);
                runtime.spawn(async move {
                    let result = tokio::time::timeout(CLEANUP_TIMEOUT, async {
                        // Cancelling `interact` does not cancel its blocking
                        // closure. Wait for that closure before rolling back,
                        // including when it has not started running yet.
                        if let Some(pending) = pending {
                            let _ = pending.await;
                        }
                        cleanup
                            .object()
                            .interact(|conn| -> sqlite_thin::Result<bool> {
                                if conn.is_autocommit() {
                                    Ok(true)
                                } else {
                                    conn.execute_batch("ROLLBACK")?;
                                    Ok(conn.is_autocommit())
                                }
                            })
                            .await
                    })
                    .await;
                    let outcome = match result {
                        Ok(Ok(Ok(true))) => CleanupOutcome::RolledBack,
                        Ok(Ok(Ok(false))) | Ok(Ok(Err(_))) | Ok(Err(_)) => {
                            CleanupOutcome::Discarded(DiscardReason::RollbackError)
                        }
                        Err(_) => CleanupOutcome::Discarded(DiscardReason::Timeout),
                    };
                    cleanup.finish(outcome);
                });
            }
            Err(_) => {
                // Without a runtime, detach the connection immediately while
                // keeping the `object` -> `_metrics` -> `_lifecycle` drop order.
                Cleanup::new(checkout, owner)
                    .finish(CleanupOutcome::Discarded(DiscardReason::RuntimeUnavailable));
            }
        }
    }
}

/// A dirty connection waiting for asynchronous rollback. Dropping it before
/// [`Self::finish`] detaches the connection from the pool as cancelled.
struct Cleanup {
    object: Option<Object>,
    owner: Arc<BackendInner>,
    _metrics: ConnectionMetrics,
    _lifecycle: OwnedRwLockReadGuard<()>,
}

impl Cleanup {
    fn new(checkout: CheckedOut, owner: Arc<BackendInner>) -> Self {
        Self {
            object: Some(checkout.object),
            owner,
            _metrics: checkout._metrics,
            _lifecycle: checkout._lifecycle,
        }
    }

    fn object(&self) -> &Object {
        self.object
            .as_ref()
            .expect("cleanup owns its connection until finish or drop")
    }

    fn finish(mut self, outcome: CleanupOutcome) {
        if let Some(object) = self.object.take() {
            outcome.record(DbBackend::Sqlite);
            match outcome {
                CleanupOutcome::RolledBack => drop(object),
                CleanupOutcome::Discarded(_) => {
                    self.owner.discard_memory();
                    drop(Object::take(object));
                }
            }
        }
    }
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        if let Some(object) = self.object.take() {
            CleanupOutcome::Discarded(DiscardReason::TaskCancelled).record(DbBackend::Sqlite);
            self.owner.discard_memory();
            drop(Object::take(object));
        }
    }
}

fn interact_error(error: InteractError) -> Error {
    database_error(match error {
        InteractError::Panic => ConnectionError::WorkerPanic,
        InteractError::Aborted => ConnectionError::WorkerAborted,
    })
}

/// Owned SQLite connection checked out from Deadpool.
#[derive(Debug)]
pub struct SqliteConnection {
    lease: Mutex<Option<Lease>>,
}

impl SqliteConnection {
    pub(crate) fn new(
        object: Object,
        owner: Arc<BackendInner>,
        lifecycle: OwnedRwLockReadGuard<()>,
    ) -> Self {
        Self {
            lease: Mutex::new(Some(Lease {
                checkout: Some(CheckedOut {
                    object,
                    _metrics: ConnectionMetrics::acquired(),
                    _lifecycle: lifecycle,
                }),
                dirty: false,
                pending: None,
                owner,
            })),
        }
    }

    /// Run `operation` on a blocking worker with this checkout's connection.
    ///
    /// SQLite calls block on I/O and on busy waits up to the busy timeout, so
    /// running them on Tokio's blocking pool keeps async workers responsive and
    /// lets a cancelled caller hand the checkout to cleanup.
    async fn run<T, F>(&self, scope: Scope, operation: F) -> Result<T, Error>
    where
        T: Send + 'static,
        F: FnOnce(&mut Connection) -> Result<T, Error> + Send + 'static,
    {
        let mut slot = self.lease.lock().await;
        // Taking the lease means cancellation leaves this adapter unusable and
        // hands its connection to rollback, even when the adapter survives.
        let mut lease = slot
            .take()
            .ok_or_else(|| database_error(ConnectionError::Consumed))?;
        lease.dirty = true;
        let (finished, pending) = oneshot::channel();
        lease.pending = Some(pending);
        let result = lease
            .object()
            .interact(move |conn| {
                // Dropping the sender signals completion even when operation panics.
                let _finished = finished;
                operation(conn)
            })
            .await;
        lease.pending = None;
        let result = result.map_err(interact_error)?;
        lease.dirty = match scope {
            Scope::Autocommit => false,
            Scope::Transaction => true,
        };
        *slot = Some(lease);
        result
    }
}

#[async_trait::async_trait]
impl SqlConnection for SqliteConnection {
    type Transaction = SqliteTransaction;

    async fn begin_transaction(mut self) -> Result<Self::Transaction, Error> {
        let started = self
            .run(Scope::Transaction, |conn| {
                match conn.execute_batch("BEGIN IMMEDIATE") {
                    Ok(()) => Ok(Ok(())),
                    Err(error) => Ok(Err((database_error(error), conn.is_autocommit()))),
                }
            })
            .await?;
        match started {
            Ok(()) => Ok(SqliteTransaction(self)),
            Err((error, true)) => {
                if let Some(lease) = self.lease.get_mut().as_mut() {
                    lease.dirty = false;
                }
                Err(error)
            }
            Err((error, false)) => Err(error),
        }
    }
}

#[async_trait::async_trait]
impl DatabaseExecutor for SqliteConnection {
    fn name() -> &'static str {
        BACKEND_NAME
    }

    async fn execute(&self, statement: Statement) -> Result<usize, Error> {
        self.run(Scope::Autocommit, move |c| {
            async_sqlite::execute(c, statement)
        })
        .await
    }

    async fn fetch_one(&self, statement: Statement) -> Result<Option<Vec<Column>>, Error> {
        self.run(Scope::Autocommit, move |c| {
            async_sqlite::fetch_one(c, statement)
        })
        .await
    }

    async fn fetch_all(&self, statement: Statement) -> Result<Vec<Vec<Column>>, Error> {
        self.run(Scope::Autocommit, move |c| {
            async_sqlite::fetch_all(c, statement)
        })
        .await
    }

    async fn pluck(&self, statement: Statement) -> Result<Option<Column>, Error> {
        self.run(Scope::Autocommit, move |c| {
            async_sqlite::pluck(c, statement)
        })
        .await
    }

    async fn batch(&self, statement: Statement) -> Result<(), Error> {
        self.run(Scope::Autocommit, move |c| {
            async_sqlite::batch(c, statement)
        })
        .await
    }
}

/// SQLite transaction retaining its Deadpool checkout until finalization or cleanup.
#[derive(Debug)]
pub struct SqliteTransaction(SqliteConnection);

impl SqliteTransaction {
    async fn finish(mut self, command: FinishCommand) -> Result<(), Error> {
        let mut lease = self
            .0
            .lease
            .get_mut()
            .take()
            .ok_or_else(|| database_error(ConnectionError::Consumed))?;
        lease.dirty = true;
        let (finished, pending) = oneshot::channel();
        lease.pending = Some(pending);
        let result = lease
            .object()
            .interact(move |conn| {
                let _finished = finished;
                conn.execute_batch(command.as_sql()).map_err(database_error)
            })
            .await;
        lease.pending = None;
        result.map_err(interact_error)??;
        lease.dirty = false;
        Ok(())
    }
}

#[async_trait::async_trait]
impl SqlTransaction for SqliteTransaction {
    async fn commit(self) -> Result<(), Error> {
        self.finish(FinishCommand::Commit).await
    }

    async fn rollback(self) -> Result<(), Error> {
        self.finish(FinishCommand::Rollback).await
    }
}

#[async_trait::async_trait]
impl DatabaseExecutor for SqliteTransaction {
    fn name() -> &'static str {
        BACKEND_NAME
    }

    async fn execute(&self, statement: Statement) -> Result<usize, Error> {
        self.0
            .run(Scope::Transaction, move |c| {
                async_sqlite::execute(c, statement)
            })
            .await
    }

    async fn fetch_one(&self, statement: Statement) -> Result<Option<Vec<Column>>, Error> {
        self.0
            .run(Scope::Transaction, move |c| {
                async_sqlite::fetch_one(c, statement)
            })
            .await
    }

    async fn fetch_all(&self, statement: Statement) -> Result<Vec<Vec<Column>>, Error> {
        self.0
            .run(Scope::Transaction, move |c| {
                async_sqlite::fetch_all(c, statement)
            })
            .await
    }

    async fn pluck(&self, statement: Statement) -> Result<Option<Column>, Error> {
        self.0
            .run(Scope::Transaction, move |c| {
                async_sqlite::pluck(c, statement)
            })
            .await
    }

    async fn batch(&self, statement: Statement) -> Result<(), Error> {
        self.0
            .run(Scope::Transaction, move |c| {
                async_sqlite::batch(c, statement)
            })
            .await
    }
}

#[cfg(test)]
mod tests;
