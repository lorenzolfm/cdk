use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use cdk_sql_common::pool::{self, DatabasePool};
use cdk_sql_common::value::Value;
use sqlite_thin::{ffi, Connection, OptionalExtension, SqliteError};

use crate::async_sqlite;
use crate::sqlcipher_key::SqlcipherKey;

/// Error returned when a [`SqliteConfig`] cannot be built
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SqliteConfigError {
    /// The database file path is empty
    #[error("SQLite database path is empty")]
    EmptyPath,
}

/// A non-empty path to the database file.
#[derive(Debug, Clone, PartialEq, Eq)]
struct DatabaseFile(PathBuf);

impl DatabaseFile {
    fn new(path: PathBuf) -> Result<Self, SqliteConfigError> {
        if path.as_os_str().is_empty() {
            return Err(SqliteConfigError::EmptyPath);
        }

        Ok(Self(path))
    }

    /// The name handed to SQLite.
    fn sqlite_name(&self) -> &Path {
        &self.0
    }
}

/// An in-memory database lives inside a single connection.
const MEMORY_CONNECTIONS_MAX: usize = 1;

// The discarded-connection guard reads a second open as a lost database. That
// holds only while the pool keeps a single connection.
const _: () = assert!(MEMORY_CONNECTIONS_MAX == 1);

/// Where the database lives.
enum Location {
    File(DatabaseFile),
    /// The database exists only inside its single connection.
    Memory {
        /// Set once opened, so a second open means that connection was discarded.
        opened: AtomicBool,
    },
}

impl Clone for Location {
    fn clone(&self) -> Self {
        match self {
            Self::File(file) => Self::File(file.clone()),
            // A cloned config describes a new pool with its own database.
            Self::Memory { .. } => Self::Memory {
                opened: AtomicBool::new(false),
            },
        }
    }
}

impl fmt::Debug for Location {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::File(file) => f.debug_tuple("File").field(&file.sqlite_name()).finish(),
            Self::Memory { .. } => f.write_str("Memory"),
        }
    }
}

/// The config needed to open SQLite connections.
///
/// Build it with [`SqliteConfig::file`] or [`SqliteConfig::memory`]. Every
/// connection opened from one config reaches the same database.
#[derive(Clone)]
pub struct SqliteConfig {
    location: Location,
    password: Option<SqlcipherKey>,
}

impl SqliteConfig {
    /// A database stored in the file at `path`.
    pub fn file<P>(path: P) -> Result<Self, SqliteConfigError>
    where
        P: Into<PathBuf>,
    {
        Ok(Self {
            location: Location::File(DatabaseFile::new(path.into())?),
            password: None,
        })
    }

    /// A database held in memory and lost when it is dropped.
    ///
    /// It has a single connection. If that connection is discarded, every later
    /// operation fails instead of silently starting over with an empty database.
    /// A clone of this config describes a separate database.
    pub fn memory() -> Self {
        Self {
            location: Location::Memory {
                opened: AtomicBool::new(false),
            },
            password: None,
        }
    }

    /// Set the SQLCipher key used to open the database.
    pub fn with_password(mut self, password: SqlcipherKey) -> Self {
        self.password = Some(password);
        self
    }
}

impl fmt::Debug for SqliteConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SqliteConfig")
            .field("location", &self.location)
            .field("password", &self.password)
            .finish()
    }
}

impl pool::DatabaseConfig for SqliteConfig {
    fn default_timeout(&self) -> Duration {
        Duration::from_secs(5)
    }

    fn max_size(&self) -> usize {
        match self.location {
            Location::File(_) => 20,
            Location::Memory { .. } => MEMORY_CONNECTIONS_MAX,
        }
    }
}

fn cant_open(message: &str) -> pool::Error<sqlite_thin::Error> {
    pool::Error::Resource(sqlite_thin::Error::SqliteFailure(
        SqliteError::new(ffi::SQLITE_CANTOPEN),
        Some(message.to_owned()),
    ))
}

fn open_file(file: &DatabaseFile) -> Result<Connection, pool::Error<sqlite_thin::Error>> {
    let name = file.sqlite_name();
    if let Some(parent) = name.parent() {
        if !parent.as_os_str().is_empty() && !parent.exists() {
            return Err(pool::Error::Resource(sqlite_thin::Error::InvalidPath(
                name.to_path_buf(),
            )));
        }
    }

    Ok(Connection::open(name)?)
}

/// Sqlite connection manager
#[derive(Debug)]
pub struct SqliteConnectionManager;

impl DatabasePool for SqliteConnectionManager {
    type Config = SqliteConfig;

    type Connection = async_sqlite::AsyncSqlite;

    type Error = sqlite_thin::Error;

    fn drop(resource: Self::Connection) {
        resource.close();
    }

    fn new_resource(
        config: &Self::Config,
        stale: Arc<AtomicBool>,
        _timeout: Duration,
    ) -> Result<Self::Connection, pool::Error<Self::Error>> {
        let conn = match &config.location {
            Location::File(file) => open_file(file)?,
            Location::Memory { opened } => {
                if opened.load(Ordering::SeqCst) {
                    // Handing out a fresh, empty database would silently drop
                    // every previous write, so make all later operations fail.
                    tracing::error!(
                        "In-memory SQLite connection was discarded; its database is lost"
                    );
                    return Err(cant_open(
                        "in-memory database was lost after its connection was discarded",
                    ));
                }
                Connection::open_in_memory()?
            }
        };

        if let Some(password) = config.password.as_ref() {
            // SQLCipher confirms a key it applied with a single `ok` row.
            let accepted: Option<String> = conn
                .pragma_update_and_check(None, "key", password.as_str(), |row| row.get(0))
                .optional()?;
            let Some("ok") = accepted.as_deref() else {
                return Err(pool::Error::Resource(sqlite_thin::Error::SqliteFailure(
                    SqliteError::new(ffi::SQLITE_ERROR),
                    Some("SQLCipher did not accept the database key".to_owned()),
                )));
            };
        }

        conn.execute_batch(
            r#"
            pragma busy_timeout = 10000;
            pragma journal_mode = WAL;
            pragma synchronous = FULL;
            pragma temp_store = memory;
            pragma mmap_size = 5242880;
            pragma cache = shared;
            "#,
        )?;

        conn.busy_timeout(Duration::from_secs(10))?;

        if let Location::Memory { opened } = &config.location {
            opened.store(true, Ordering::SeqCst);
        }

        Ok(async_sqlite::AsyncSqlite::new(conn, stale))
    }
}

impl From<PathBuf> for SqliteConfig {
    fn from(path: PathBuf) -> Self {
        path.to_str().unwrap_or_default().into()
    }
}

impl From<(PathBuf, SqlcipherKey)> for SqliteConfig {
    fn from((path, password): (PathBuf, SqlcipherKey)) -> Self {
        (path.to_str().unwrap_or_default(), password).into()
    }
}

impl From<&PathBuf> for SqliteConfig {
    fn from(path: &PathBuf) -> Self {
        path.to_str().unwrap_or_default().into()
    }
}

impl From<&str> for SqliteConfig {
    fn from(path: &str) -> Self {
        if path.contains(":memory:") {
            Self::memory()
        } else {
            Self {
                location: Location::File(DatabaseFile(path.into())),
                password: None,
            }
        }
    }
}

impl From<(&str, SqlcipherKey)> for SqliteConfig {
    fn from((path, password): (&str, SqlcipherKey)) -> Self {
        Self::from(path).with_password(password)
    }
}

/// Convert cdk_sql_common::value::Value to a SQLite value
#[inline(always)]
pub fn to_sqlite(v: Value) -> sqlite_thin::types::Value {
    match v {
        Value::Blob(blob) => sqlite_thin::types::Value::Blob(blob),
        Value::Integer(i) => sqlite_thin::types::Value::Integer(i),
        Value::Null => sqlite_thin::types::Value::Null,
        Value::Text(t) => sqlite_thin::types::Value::Text(t),
        Value::Real(r) => sqlite_thin::types::Value::Real(r),
    }
}

/// Convert a SQLite value to cdk_sql_common::value::Value
#[inline(always)]
pub fn from_sqlite(v: sqlite_thin::types::Value) -> Value {
    match v {
        sqlite_thin::types::Value::Blob(blob) => Value::Blob(blob),
        sqlite_thin::types::Value::Integer(i) => Value::Integer(i),
        sqlite_thin::types::Value::Null => Value::Null,
        sqlite_thin::types::Value::Text(t) => Value::Text(t),
        sqlite_thin::types::Value::Real(r) => Value::Real(r),
    }
}

#[cfg(test)]
mod tests {
    use super::{SqliteConfig, SqliteConfigError};

    #[tokio::test]
    #[cfg(not(feature = "sqlcipher"))]
    async fn key_that_sqlite_does_not_apply_fails_to_open() {
        use std::sync::atomic::AtomicBool;
        use std::sync::Arc;
        use std::time::Duration;

        use cdk_sql_common::pool::{self, DatabasePool};

        use super::SqliteConnectionManager;

        // Plain SQLite ignores the key pragma, so the key is never applied.
        let config = SqliteConfig::memory().with_password("key".parse().expect("non-empty key"));

        let result = SqliteConnectionManager::new_resource(
            &config,
            Arc::new(AtomicBool::new(false)),
            Duration::from_secs(5),
        );

        match result {
            Err(pool::Error::Resource(sqlite_thin::Error::SqliteFailure(_, Some(message)))) => {
                assert!(
                    message.contains("did not accept the database key"),
                    "{message}"
                );
            }
            Err(other) => panic!("unexpected error: {other}"),
            Ok(_) => panic!("a key that was not applied must not open the database"),
        }
    }

    #[test]
    fn config_debug_redacts_sqlcipher_password() {
        let secret = "sqlcipher-password-secret";
        let config = SqliteConfig::file("wallet.sqlite")
            .expect("valid path")
            .with_password(secret.parse().expect("non-empty key"));

        let debug = format!("{config:?}");

        assert!(debug.contains("wallet.sqlite"));
        assert!(debug.contains("[REDACTED]"));
        assert!(!debug.contains(secret));
    }

    #[test]
    fn empty_path_is_rejected() {
        assert_eq!(
            SqliteConfig::file("").map(|_| ()),
            Err(SqliteConfigError::EmptyPath)
        );
    }
}
