use std::{future::Future, pin::Pin};

use vitrail_sqlite::{
    SchemaAccess, SqliteSchema, VitrailClient,
    sqlx::{
        self, Executor as _,
        sqlite::{SqliteConnection, SqlitePoolOptions},
    },
};

fn initialize_connection<'connection>(
    connection: &'connection mut SqliteConnection,
    migration_sql: String,
) -> Pin<Box<dyn Future<Output = Result<(), sqlx::Error>> + Send + 'connection>> {
    Box::pin(async move {
        (&mut *connection)
            .execute("PRAGMA foreign_keys = ON")
            .await?;

        if !migration_sql.trim().is_empty() {
            (&mut *connection)
                .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(migration_sql)))
                .await?;
        }

        Ok(())
    })
}

/// Creates a self-initializing SQLite client backed by an in-memory database.
///
/// Each SQLite in-memory connection owns a separate database, so the pool is
/// intentionally limited to one connection. Schema setup is performed through
/// `after_connect` to ensure the foreign-key setting and generated migration are
/// applied to the exact connection used by the client, including any replacement
/// connection SQLx may create.
pub(crate) async fn in_memory_client<S>() -> Result<VitrailClient, sqlx::Error>
where
    S: SchemaAccess,
{
    let migration_sql = SqliteSchema::from_schema_access::<S>()
        .migrate_from(&SqliteSchema::empty())
        .to_sql();

    let options =
        SqlitePoolOptions::new()
            .max_connections(1)
            .after_connect(move |connection, _metadata| {
                initialize_connection(connection, migration_sql.clone())
            });

    VitrailClient::with_options(options, "sqlite::memory:").await
}
