//! Integration identity checkpoint (port of upstream
//! `src/server/integration-identity.ts`): persists the
//! expected Composio public key per owner so a changed
//! identity is detected across restarts. The table is
//! created under the setup lock on first use, mirroring
//! upstream; `db.rs` also creates it at initialize time.

use std::sync::Arc;

use sqlx::PgPool;
use tokio::sync::OnceCell;

use crate::approvals::Tx;

const IDENTITY_CHANGED: &str =
    "Nod’s saved app identity changed. Restore its app data to reconnect.";

type ReadyCell = Arc<OnceCell<Result<(), String>>>;

pub struct IntegrationIdentityCheckpointDb {
    pool: PgPool,
    owner_id: String,
    ready: std::sync::Mutex<Option<ReadyCell>>,
}

impl IntegrationIdentityCheckpointDb {
    pub fn new(pool: PgPool, owner_id: String) -> Arc<Self> {
        Arc::new(Self {
            pool,
            owner_id,
            ready: std::sync::Mutex::new(None),
        })
    }

    fn ready_cell(&self) -> Arc<OnceCell<Result<(), String>>> {
        let mut guard = self.ready.lock().expect("checkpoint cell lock");
        guard
            .get_or_insert_with(|| Arc::new(OnceCell::new()))
            .clone()
    }

    async fn ready(&self) -> Result<(), String> {
        let cell = self.ready_cell();
        let result = cell
            .get_or_init(|| async {
                let mut tx = self.pool.begin().await.map_err(|error| error.to_string())?;
                lock_setup(&mut tx, "integration-identities").await?;
                sqlx::query(
                    "CREATE TABLE IF NOT EXISTS integration_identities \
                     (owner_id text PRIMARY KEY, public_key text NOT NULL)",
                )
                .execute(tx.as_mut())
                .await
                .map_err(|error| error.to_string())?;
                tx.commit().await.map_err(|error| error.to_string())
            })
            .await;
        match result {
            Ok(()) => Ok(()),
            Err(error) => {
                let mut guard = self.ready.lock().expect("checkpoint cell lock");
                if guard
                    .as_ref()
                    .is_some_and(|current| Arc::ptr_eq(current, &cell))
                {
                    *guard = None;
                }
                Err(error.clone())
            }
        }
    }
}

async fn lock_setup(tx: &mut Tx<'_>, key: &str) -> Result<(), String> {
    loop {
        let found: Option<(String,)> =
            sqlx::query_as("SELECT key FROM nod_locks WHERE key=$1 FOR UPDATE")
                .bind(key)
                .fetch_optional(tx.as_mut())
                .await
                .map_err(|error| error.to_string())?;
        if found.is_some() {
            return Ok(());
        }
        sqlx::query("INSERT INTO nod_locks(key) VALUES($1) ON CONFLICT DO NOTHING")
            .bind(key)
            .execute(tx.as_mut())
            .await
            .map_err(|error| error.to_string())?;
    }
}

#[async_trait::async_trait]
impl nod_ports::IntegrationIdentityCheckpoint for IntegrationIdentityCheckpointDb {
    async fn read(&self) -> Result<Option<String>, String> {
        self.ready().await?;
        sqlx::query_scalar("SELECT public_key FROM integration_identities WHERE owner_id=$1")
            .bind(&self.owner_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(|error| error.to_string())
    }

    async fn commit(&self, public_key: &str) -> Result<(), String> {
        self.ready().await?;
        let committed: Option<String> = sqlx::query_scalar(
            "INSERT INTO integration_identities(owner_id,public_key) VALUES($1,$2) \
             ON CONFLICT(owner_id) DO UPDATE SET public_key=excluded.public_key \
             WHERE integration_identities.public_key=excluded.public_key \
             RETURNING public_key",
        )
        .bind(&self.owner_id)
        .bind(public_key)
        .fetch_optional(&self.pool)
        .await
        .map_err(|error| error.to_string())?;
        if committed.is_none() {
            return Err(IDENTITY_CHANGED.to_string());
        }
        Ok(())
    }
}
