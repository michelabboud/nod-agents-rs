//! Model-usage ledger and spending limits (port of
//! `src/server/ledger.ts` record/limits/read paths). The single
//! production writer is `record_usage`; provider wrappers in later
//! phases only build `UsageEvent`s that feed it.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use nod_ports::agent::{PreparationRefusal, PreparationReserve};
use serde_json::{Value, json};
use sqlx::{PgPool, Row};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::vault::iso_millis;

pub const SPENDING_LIMIT_REACHED: &str = "This month’s spending limit is reached.";
pub const DEFAULT_TASK_USD: f64 = 5.0;
pub const NEW_OWNER_MONTHLY_USD: f64 = 200.0;
pub const DEFAULT_PREPARATION_USD: f64 = 5.0;
const STEP_PAGE: i64 = 200;

const ZONE: &str = "COALESCE((SELECT time_zone FROM preferences WHERE owner_id=$1),'UTC')";
const MONTH_START: &str = "(date_trunc('month', now() AT TIME ZONE COALESCE((SELECT time_zone FROM preferences WHERE owner_id=$1),'UTC')) AT TIME ZONE COALESCE((SELECT time_zone FROM preferences WHERE owner_id=$1),'UTC'))";
const PLAN_USAGE: &str = "(cost_usd IS NULL AND (details->>'estimateUsd')::float8>0)";

fn unpriced_usage(prefix: &str) -> String {
    format!(
        "({prefix}details->>'status'='succeeded' AND COALESCE({prefix}cost_usd,({prefix}details->>'estimateUsd')::float8,0)=0)"
    )
}

#[derive(Debug, Clone)]
pub struct UsageEvent {
    pub id: String,
    pub turn_id: Option<Uuid>,
    pub cost_usd: Option<f64>,
    pub run_id: Option<Uuid>,
    pub parent_run_id: Option<Uuid>,
    pub session_id: Option<Uuid>,
    pub browser_id: Option<String>,
    /// Event details minus id/costUsd/turnId (stored as details JSONB).
    pub details: Value,
}

fn sanitize_cost(value: Option<f64>) -> Option<f64> {
    value.filter(|v| v.is_finite() && *v >= 0.0)
}

/// The only production INSERT into model_usage (upstream usageSql).
/// Owner check rides the LEFT JOIN turns; ON CONFLICT keeps the first
/// writer for an id.
pub async fn record_usage(
    pool: &PgPool,
    owner_id: &str,
    usage: &UsageEvent,
) -> Result<(), sqlx::Error> {
    let created_at = OffsetDateTime::now_utc();
    sqlx::query(
        "INSERT INTO model_usage(id,owner_id,turn_id,cost_usd,created_at,run_id,parent_run_id,session_id,browser_id,details) \
         SELECT $1,$2,t.id,$4,$5::timestamptz,$6,$7,$8,$9,$10::jsonb \
         FROM (VALUES($3::uuid)) u(id) LEFT JOIN turns t ON t.id=u.id \
         WHERE t.id IS NULL OR t.owner_id=$2 ON CONFLICT(id) DO NOTHING",
    )
    .bind(&usage.id)
    .bind(owner_id)
    .bind(usage.turn_id)
    .bind(sanitize_cost(usage.cost_usd))
    .bind(created_at)
    .bind(usage.run_id)
    .bind(usage.parent_run_id)
    .bind(usage.session_id)
    .bind(&usage.browser_id)
    .bind(&usage.details)
    .execute(pool)
    .await?;
    // OTLP usage telemetry (Gap-4 row 14, upstream `ledger.ts:428`
    // `telemetry?.record(...)` beside the usage write): recorded
    // only after the ledger row lands; a no-op sink when
    // OTEL_EXPORTER_OTLP_ENDPOINT is unset.
    nod_providers::otlp::global_record(&nod_providers::otlp::record_from_details(
        &usage.id,
        usage.turn_id.map(|turn| turn.to_string()).as_deref(),
        &usage.details,
        sanitize_cost(usage.cost_usd),
    ));
    Ok(())
}

/// Record one executed action with its trust basis (upstream
/// `ledger.action`, `ledger.ts:693`): INSERT…SELECT over the turn
/// row so a foreign turn records nothing. Name truncated to 200
/// chars upstream-shaped.
pub async fn record_action(
    pool: &PgPool,
    owner_id: &str,
    turn_id: Uuid,
    name: &str,
    basis: &Value,
) -> Result<(), sqlx::Error> {
    let name: String = name.chars().take(200).collect();
    sqlx::query(
        "INSERT INTO app_actions(owner_id,turn_id,action,basis) \
         SELECT $1,id,$3,$4::jsonb FROM turns WHERE id=$2 AND owner_id=$1",
    )
    .bind(owner_id)
    .bind(turn_id)
    .bind(name)
    .bind(basis)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn spent_this_month(pool: &PgPool, owner_id: &str) -> Result<f64, sqlx::Error> {
    let sql = format!(
        "SELECT COALESCE((SELECT sum(cost_usd::text::numeric) FROM model_usage \
         WHERE owner_id=$1 AND created_at>={MONTH_START}),0)::float8"
    );
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql.as_str()))
        .bind(owner_id)
        .fetch_one(pool)
        .await
}

pub async fn limits_view(pool: &PgPool, owner_id: &str) -> Result<Value, sqlx::Error> {
    let sql = format!(
        "SELECT monthly_usd,task_usd,COALESCE((SELECT sum(cost_usd::text::numeric) \
         FROM model_usage WHERE owner_id=$1 AND created_at>={MONTH_START}),0)::float8 AS spent \
         FROM spending_limits WHERE owner_id=$1"
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .bind(owner_id)
        .fetch_optional(pool)
        .await?;
    match row {
        Some(row) => {
            let monthly: Option<f64> = row.try_get("monthly_usd").unwrap_or(None);
            let spent: f64 = row.try_get("spent").unwrap_or(0.0);
            let task: Option<f64> = row.try_get("task_usd").unwrap_or(None);
            Ok(json!({
                "limit": monthly.map(|m| json!({ "monthlyUsd": m, "reached": spent >= m })),
                "taskUsd": task,
            }))
        }
        None => Ok(json!({ "limit": Value::Null, "taskUsd": DEFAULT_TASK_USD })),
    }
}

/// Whether the monthly limit is reached (upstream reachedLimit,
/// without the pending-flush step: writes here are synchronous).
pub async fn limit_reached(pool: &PgPool, owner_id: &str) -> Result<Option<f64>, sqlx::Error> {
    let view = limits_view(pool, owner_id).await?;
    if view["limit"]["reached"].as_bool().unwrap_or(false) {
        Ok(view["limit"]["monthlyUsd"].as_f64())
    } else {
        Ok(None)
    }
}

fn parse_usd(value: &Value, nullable: bool) -> Result<Option<f64>, String> {
    if value.is_null() {
        if nullable {
            return Ok(None);
        }
        return Err("Check the spending limit values.".to_string());
    }
    let Some(number) = value.as_f64() else {
        return Err("Check the spending limit values.".to_string());
    };
    let cents = (number * 100.0).round();
    if number.partial_cmp(&1.0) != Some(std::cmp::Ordering::Greater)
        && number.partial_cmp(&1.0) != Some(std::cmp::Ordering::Equal)
        || !cents.is_finite()
        || cents / 100.0 != number
    {
        return Err("Check the spending limit values.".to_string());
    }
    Ok(Some(number))
}

/// PUT /api/trust/limit body handling (upstream setLimits): null
/// monthly/task = unlimited/default-on-delete, preparationUsd never
/// null. An all-default row is deleted.
pub async fn set_limits(pool: &PgPool, owner_id: &str, body: &Value) -> Result<Value, String> {
    let Some(object) = body.as_object() else {
        return Err("Check the spending limit values.".to_string());
    };
    if object
        .keys()
        .any(|k| !["monthlyUsd", "taskUsd", "preparationUsd"].contains(&k.as_str()))
        || object.is_empty()
    {
        return Err(if object.is_empty() {
            "Choose a limit to change.".to_string()
        } else {
            "Check the spending limit values.".to_string()
        });
    }
    let monthly = match object.get("monthlyUsd") {
        Some(v) => Some(parse_usd(v, true)?),
        None => None,
    };
    let task = match object.get("taskUsd") {
        Some(v) => Some(parse_usd(v, true)?),
        None => None,
    };
    let preparation = match object.get("preparationUsd") {
        Some(v) => Some(parse_usd(v, false)?.expect("non-null preparation")),
        None => None,
    };
    let mut tx = pool.begin().await.map_err(|e| e.to_string())?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1,0))")
        .bind(format!("preparation-budget:{owner_id}"))
        .execute(tx.as_mut())
        .await
        .map_err(|e| e.to_string())?;
    sqlx::query(
        "INSERT INTO spending_limits(owner_id,monthly_usd) VALUES($1,NULL) ON CONFLICT DO NOTHING",
    )
    .bind(owner_id)
    .execute(tx.as_mut())
    .await
    .map_err(|e| e.to_string())?;
    let _before: Option<(Option<f64>, Option<f64>, Option<f64>)> = sqlx::query_as(
        "SELECT monthly_usd,task_usd,preparation_usd FROM spending_limits WHERE owner_id=$1 FOR UPDATE",
    )
    .bind(owner_id)
    .fetch_optional(tx.as_mut())
    .await
    .map_err(|e| e.to_string())?;
    if let Some(value) = monthly {
        sqlx::query("UPDATE spending_limits SET monthly_usd=$2 WHERE owner_id=$1")
            .bind(owner_id)
            .bind(value)
            .execute(tx.as_mut())
            .await
            .map_err(|e| e.to_string())?;
    }
    if let Some(value) = task {
        sqlx::query("UPDATE spending_limits SET task_usd=$2 WHERE owner_id=$1")
            .bind(owner_id)
            .bind(value)
            .execute(tx.as_mut())
            .await
            .map_err(|e| e.to_string())?;
    }
    if let Some(value) = preparation {
        sqlx::query("UPDATE spending_limits SET preparation_usd=$2 WHERE owner_id=$1")
            .bind(owner_id)
            .bind(value)
            .execute(tx.as_mut())
            .await
            .map_err(|e| e.to_string())?;
    }
    sqlx::query(
        "DELETE FROM spending_limits WHERE owner_id=$1 AND monthly_usd IS NULL \
         AND task_usd=$2 AND preparation_usd=$3",
    )
    .bind(owner_id)
    .bind(DEFAULT_TASK_USD)
    .bind(DEFAULT_PREPARATION_USD)
    .execute(tx.as_mut())
    .await
    .map_err(|e| e.to_string())?;
    tx.commit().await.map_err(|e| e.to_string())?;
    limits_view(pool, owner_id).await.map_err(|e| e.to_string())
}

/// Ensures the persisted preparation-decline table exists
/// (upstream 4a733329 `preparation_declines`, created in ledger
/// initialize; the Rust ledger has no init hook and the schema
/// list in `db.rs` is outside slice 6C, so creation rides the
/// read path idempotently). A decline records the largest
/// refused request size this month: check-ins stay paused until
/// a request of that size fits again, across restarts.
async fn ensure_preparation_declines(pool: &PgPool) -> Result<(), sqlx::Error> {
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS preparation_declines (\
         owner_id text PRIMARY KEY, month timestamptz NOT NULL,\
         maximum_usd numeric NOT NULL CHECK (maximum_usd >= 0))",
    )
    .execute(pool)
    .await?;
    Ok(())
}

const DECLINE_UPSERT_SQL: &str = "INSERT INTO preparation_declines(owner_id,month,maximum_usd) VALUES($1,$2,$3) \
     ON CONFLICT(owner_id) DO UPDATE SET month=EXCLUDED.month, \
       maximum_usd=CASE WHEN preparation_declines.month=EXCLUDED.month \
         THEN GREATEST(preparation_declines.maximum_usd,EXCLUDED.maximum_usd) \
         ELSE EXCLUDED.maximum_usd END";

/// Records a refused preparation request size for this month
/// (upstream 4a733329 reserve-decline upsert): same-month entries
/// keep the greatest refused size; a new month replaces.
pub async fn record_preparation_decline(
    pool: &PgPool,
    owner_id: &str,
    month: OffsetDateTime,
    maximum_usd: f64,
) -> Result<(), sqlx::Error> {
    ensure_preparation_declines(pool).await?;
    sqlx::query(DECLINE_UPSERT_SQL)
        .bind(owner_id)
        .bind(month)
        .bind(maximum_usd)
        .execute(pool)
        .await?;
    Ok(())
}

/// Clears any recorded preparation decline (upstream
/// `clearPreparationDecline`, fired when the model choice
/// changes so a differently-priced model is not held to the old
/// refusal).
pub async fn clear_preparation_decline(pool: &PgPool, owner_id: &str) -> Result<(), sqlx::Error> {
    ensure_preparation_declines(pool).await?;
    sqlx::query("DELETE FROM preparation_declines WHERE owner_id=$1")
        .bind(owner_id)
        .execute(pool)
        .await?;
    Ok(())
}

/// A granted preparation reservation (upstream `reserve` success
/// handle): the scope id, the budget month it was granted in, and
/// the estimate it holds. Settlement adjusts the held amount by
/// the actual spend; see `settle_preparation_reservation`.
#[derive(Debug, Clone)]
pub struct PreparationReservation {
    pub id: Uuid,
    pub month: OffsetDateTime,
    pub estimate_usd: f64,
}

/// Why a preparation reserve did not grant a reservation. A
/// decline carries the budget `month` and the refused size
/// (`maximum_usd`, the estimate that did not fit) plus the
/// monthly allowance it did not fit (`limit_usd`); the decline
/// row is already persisted when this error surfaces, so callers
/// only map it to the `preparation_limit` failure kind and must
/// not dispatch. `InvalidEstimate` is the unpriced-model refusal
/// (no finite non-negative estimate): fail-closed, no decline is
/// recorded because no proven size exists. `Database` is any
/// store failure: also fail-closed, also without a decline.
#[derive(Debug)]
pub enum PreparationReserveError {
    Declined {
        month: OffsetDateTime,
        maximum_usd: f64,
        limit_usd: f64,
    },
    InvalidEstimate,
    Database(sqlx::Error),
}

impl std::fmt::Display for PreparationReserveError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Declined { limit_usd, .. } => write!(
                f,
                "The next model request does not fit the ${limit_usd} monthly preparation allowance. \
                 Change the preparation limit in Usage to continue."
            ),
            Self::InvalidEstimate => write!(
                f,
                "Automatic preparation stopped because this model has no cost estimate."
            ),
            Self::Database(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for PreparationReserveError {}

impl From<sqlx::Error> for PreparationReserveError {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error)
    }
}

/// Atomically reserves `estimate_usd` against the owner's monthly
/// preparation allowance under the `preparation-budget:<owner>`
/// advisory lock (upstream `ledger.reserve`, 4a733329). Callers
/// invoke this only inside a preparation scope, before dispatch;
/// owner/chat requests never reserve. Committed spend is the
/// unreserved preparation usage this month plus, per open
/// reservation, the greater of its held maximum and what its
/// tagged settlements already cost. Refusal is strict: the
/// estimate is granted only when committed is below the maximum
/// and committed plus estimate does not exceed it (an exact fit
/// is granted). On refusal the decline (budget month + refused
/// size) is upserted and the transaction committed BEFORE the
/// `Declined` error is returned, so the refusal is durable
/// across restarts even though the caller surfaces an error. On
/// success any decline for another month, or no larger than this
/// estimate, is deleted and the reservation accumulates under
/// the scope id. A `None`, non-finite, or negative estimate
/// refuses as `InvalidEstimate` without touching the store.
pub async fn try_reserve_preparation(
    pool: &PgPool,
    owner_id: &str,
    preparation_id: Uuid,
    estimate_usd: Option<f64>,
) -> Result<PreparationReservation, PreparationReserveError> {
    let Some(estimate) = estimate_usd.filter(|v| v.is_finite() && *v >= 0.0) else {
        return Err(PreparationReserveError::InvalidEstimate);
    };
    ensure_preparation_declines(pool).await?;
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1,0))")
        .bind(format!("preparation-budget:{owner_id}"))
        .execute(tx.as_mut())
        .await?;
    let month_sql = format!("SELECT {MONTH_START}");
    let month: OffsetDateTime = sqlx::query_scalar(sqlx::AssertSqlSafe(month_sql.as_str()))
        .bind(owner_id)
        .fetch_one(tx.as_mut())
        .await?;
    sqlx::query("DELETE FROM preparation_reservations WHERE owner_id=$1 AND month<$2")
        .bind(owner_id)
        .bind(month)
        .execute(tx.as_mut())
        .await?;
    let maximum_row: Option<Option<f64>> =
        sqlx::query_scalar("SELECT preparation_usd FROM spending_limits WHERE owner_id=$1")
            .bind(owner_id)
            .fetch_optional(tx.as_mut())
            .await?;
    let maximum = maximum_row.flatten().unwrap_or(DEFAULT_PREPARATION_USD);
    let committed: f64 = sqlx::query_scalar(
        "WITH unreserved AS (\
           SELECT COALESCE(SUM(COALESCE(m.cost_usd::text::numeric,(m.details->>'estimateUsd')::numeric,0)),0) AS total \
           FROM model_usage m \
           WHERE m.owner_id=$1 AND m.created_at>=$2 \
             AND m.details->>'preparation'='true' \
             AND NOT EXISTS (SELECT 1 FROM preparation_reservations r \
               WHERE r.owner_id=m.owner_id AND r.id::text=m.details->>'preparationId' AND r.month=$2)), \
         reserved AS (\
           SELECT COALESCE(SUM(GREATEST(r.maximum_usd, COALESCE((SELECT SUM(COALESCE(m2.cost_usd::text::numeric,(m2.details->>'estimateUsd')::numeric,0)) \
             FROM model_usage m2 WHERE m2.owner_id=$1 AND m2.details->>'preparationId'=r.id::text AND m2.created_at>=r.month),0))),0) AS total \
           FROM preparation_reservations r \
           WHERE r.owner_id=$1 AND r.month=$2) \
         SELECT (unreserved.total+reserved.total)::float8 FROM unreserved, reserved",
    )
    .bind(owner_id)
    .bind(month)
    .fetch_one(tx.as_mut())
    .await?;
    if committed >= maximum || committed + estimate > maximum {
        sqlx::query(DECLINE_UPSERT_SQL)
            .bind(owner_id)
            .bind(month)
            .bind(estimate)
            .execute(tx.as_mut())
            .await?;
        tx.commit().await?;
        return Err(PreparationReserveError::Declined {
            month,
            maximum_usd: estimate,
            limit_usd: maximum,
        });
    }
    sqlx::query(
        "DELETE FROM preparation_declines WHERE owner_id=$1 AND (month<>$2 OR maximum_usd<=$3)",
    )
    .bind(owner_id)
    .bind(month)
    .bind(estimate)
    .execute(tx.as_mut())
    .await?;
    sqlx::query(
        "INSERT INTO preparation_reservations(owner_id,id,month,maximum_usd) VALUES($1,$2,$3,$4) \
         ON CONFLICT(owner_id,id,month) DO UPDATE SET \
           maximum_usd=preparation_reservations.maximum_usd+EXCLUDED.maximum_usd",
    )
    .bind(owner_id)
    .bind(preparation_id)
    .bind(month)
    .bind(estimate)
    .execute(tx.as_mut())
    .await?;
    tx.commit().await?;
    Ok(PreparationReservation {
        id: preparation_id,
        month,
        estimate_usd: estimate,
    })
}

/// Settles a granted reservation against what the request
/// actually cost (upstream reserve `settle(spentUsd)`): the held
/// maximum becomes the greater of zero and its previous value
/// plus spent minus estimate. Call exactly once per granted
/// reserve, after the usage row tagged with this reservation id
/// is recorded; a `None`, non-finite, or negative spend settles
/// nothing, matching upstream.
pub async fn settle_preparation_reservation(
    pool: &PgPool,
    owner_id: &str,
    reservation: &PreparationReservation,
    spent_usd: Option<f64>,
) -> Result<(), PreparationReserveError> {
    let Some(spent) = spent_usd.filter(|v| v.is_finite() && *v >= 0.0) else {
        return Ok(());
    };
    sqlx::query(
        "UPDATE preparation_reservations SET \
           maximum_usd=GREATEST(0,maximum_usd+$4::text::numeric-$5::text::numeric) \
         WHERE owner_id=$1 AND id=$2 AND month=$3",
    )
    .bind(owner_id)
    .bind(reservation.id)
    .bind(reservation.month)
    .bind(spent)
    .bind(reservation.estimate_usd)
    .execute(pool)
    .await?;
    Ok(())
}

/// Releases a settled reservation once its tagged usage covers
/// the held maximum (upstream `releasePreparation`, run when a
/// preparation scope finishes): the row is deleted and the spend
/// then counts through the unreserved term of
/// `preparation_limit`. Usage writes are synchronous in this
/// ledger, so no pending-usage check is needed.
pub async fn release_preparation_reservation(
    pool: &PgPool,
    owner_id: &str,
    reservation: &PreparationReservation,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "DELETE FROM preparation_reservations WHERE owner_id=$1 AND id=$2 AND month=$3 \
           AND maximum_usd<=COALESCE((SELECT SUM(COALESCE(cost_usd::text::numeric,(details->>'estimateUsd')::numeric,0)) \
             FROM model_usage WHERE owner_id=$1 AND details->>'preparationId'=$2::text AND created_at>=$3),0)",
    )
    .bind(owner_id)
    .bind(reservation.id)
    .bind(reservation.month)
    .execute(pool)
    .await?;
    Ok(())
}

/// DB-backed [`PreparationReserve`] adapter over
/// [`try_reserve_preparation`]: one instance per preparation
/// scope (one claimed turn), so every reserve in the scope
/// accumulates under the same scope id and its tagged usage
/// sums to the whole scope spend. Composition lives in
/// `nod-server` because `nod-providers` cannot depend on it.
pub struct DbPreparationReserve {
    pool: PgPool,
    owner_id: String,
    scope_id: Uuid,
}

impl DbPreparationReserve {
    pub fn new(pool: PgPool, owner_id: String, scope_id: Uuid) -> Self {
        Self {
            pool,
            owner_id,
            scope_id,
        }
    }
}

#[async_trait::async_trait]
impl PreparationReserve for DbPreparationReserve {
    async fn reserve(
        &self,
        estimate_usd: f64,
    ) -> Result<Arc<dyn nod_ports::agent::PreparationReservation>, PreparationRefusal> {
        match try_reserve_preparation(
            &self.pool,
            &self.owner_id,
            self.scope_id,
            Some(estimate_usd),
        )
        .await
        {
            Ok(granted) => Ok(Arc::new(DbPreparationReservation {
                pool: self.pool.clone(),
                owner_id: self.owner_id.clone(),
                id: granted.id.to_string(),
                granted,
                settled: AtomicBool::new(false),
                released: AtomicBool::new(false),
            })),
            // The ledger decline names the refused estimate in
            // `maximum_usd` and the allowance in `limit_usd`; the
            // port refusal carries the allowance, so forward
            // `limit_usd`, never `maximum_usd`.
            Err(PreparationReserveError::Declined { limit_usd, .. }) => {
                Err(PreparationRefusal::Declined {
                    maximum_usd: limit_usd,
                })
            }
            Err(PreparationReserveError::InvalidEstimate) => Err(PreparationRefusal::Unavailable(
                PreparationReserveError::InvalidEstimate.to_string(),
            )),
            Err(PreparationReserveError::Database(error)) => {
                Err(PreparationRefusal::Unavailable(error.to_string()))
            }
        }
    }
}

/// Handle for one granted [`DbPreparationReserve`] reservation.
/// `settle` and `release` are idempotent (CAS-guarded) so a
/// repeated call cannot double-adjust the held maximum.
struct DbPreparationReservation {
    pool: PgPool,
    owner_id: String,
    id: String,
    granted: PreparationReservation,
    settled: AtomicBool,
    released: AtomicBool,
}

#[async_trait::async_trait]
impl nod_ports::agent::PreparationReservation for DbPreparationReservation {
    fn id(&self) -> &str {
        &self.id
    }

    async fn settle(&self, spent_usd: Option<f64>) {
        if self.settled.swap(true, Ordering::SeqCst) {
            return;
        }
        let _ =
            settle_preparation_reservation(&self.pool, &self.owner_id, &self.granted, spent_usd)
                .await;
    }

    async fn release(&self) {
        if self.released.swap(true, Ordering::SeqCst) {
            return;
        }
        let _ = release_preparation_reservation(&self.pool, &self.owner_id, &self.granted).await;
    }
}

pub async fn preparation_limit(pool: &PgPool, owner_id: &str) -> Result<Value, sqlx::Error> {
    ensure_preparation_declines(pool).await?;
    let sql = format!(
        "WITH budget AS MATERIALIZED (SELECT COALESCE((SELECT preparation_usd FROM spending_limits WHERE owner_id=$1),{DEFAULT_PREPARATION_USD})::text::numeric AS maximum, {MONTH_START} AS month, \
         COALESCE((SELECT sum(COALESCE(cost_usd::text::numeric,(details->>'estimateUsd')::numeric,0)) FROM model_usage \
           WHERE owner_id=$1 AND created_at>={MONTH_START} AND details->>'preparation'='true'),0) AS spent, \
         COALESCE((SELECT sum(GREATEST(0,r.maximum_usd-COALESCE((SELECT sum(COALESCE(m.cost_usd::text::numeric,(m.details->>'estimateUsd')::numeric,0)) \
           FROM model_usage m WHERE m.owner_id=$1 AND m.details->>'preparationId'=r.id::text AND m.created_at>=r.month),0))) \
           FROM preparation_reservations r WHERE r.owner_id=$1 AND r.month={MONTH_START}),0) AS reserved), \
         declined AS (SELECT month,maximum_usd FROM preparation_declines WHERE owner_id=$1) \
         SELECT b.maximum::float8,b.spent::float8,b.reserved::float8, \
           b.spent+b.reserved>=b.maximum AS exhausted, \
           b.spent+b.reserved>=b.maximum OR (COALESCE(b.month=d.month,false) AND b.spent+b.reserved+COALESCE(d.maximum_usd,0)>b.maximum) AS reached \
         FROM budget b LEFT JOIN declined d ON true"
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .bind(owner_id)
        .fetch_one(pool)
        .await?;
    Ok(json!({
        "monthlyUsd": row.try_get::<f64, _>("maximum").unwrap_or(0.0),
        "spentUsd": row.try_get::<f64, _>("spent").unwrap_or(0.0),
        "reservedUsd": row.try_get::<f64, _>("reserved").unwrap_or(0.0),
        // f5be4dec: `exhausted` is the allowance itself used up;
        // `reached` additionally holds while a declined request
        // size still does not fit (check-ins pause on `reached`,
        // other preparation only on `exhausted`).
        "exhausted": row.try_get::<bool, _>("exhausted").unwrap_or(false),
        "reached": row.try_get::<bool, _>("reached").unwrap_or(false),
    }))
}

// ---------------------------------------------------------------------------
// Trust read model presentation (ledger.ts describe/presentStep and
// action-presentation.ts toolTitle/recordedAction).
// ---------------------------------------------------------------------------

/// Visible-text approximation of upstream remark rendering for entry
/// titles: images keep alt text, links keep their text, HTML tags and
/// emphasis markers drop.
fn visible_text(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let text: Vec<char> = input.chars().collect();
    let mut i = 0;
    while i < text.len() {
        match text[i] {
            '<' => {
                // Drop tag (and HTML comments wholesale).
                while i < text.len() && text[i] != '>' {
                    i += 1;
                }
                i += 1;
            }
            '!' if i + 1 < text.len() && text[i + 1] == '[' => {
                i += 2;
                while i < text.len() && text[i] != ']' {
                    out.push(text[i]);
                    i += 1;
                }
                // skip (url)
                if i < text.len() && text[i] == ']' {
                    i += 1;
                    if i < text.len() && text[i] == '(' {
                        while i < text.len() && text[i] != ')' {
                            i += 1;
                        }
                        i += 1;
                    }
                }
            }
            '[' => {
                i += 1;
                while i < text.len() && text[i] != ']' {
                    out.push(text[i]);
                    i += 1;
                }
                if i < text.len() && text[i] == ']' {
                    i += 1;
                    if i < text.len() && text[i] == '(' {
                        while i < text.len() && text[i] != ')' {
                            i += 1;
                        }
                        i += 1;
                    }
                }
            }
            '*' | '_' | '`' => {
                i += 1;
            }
            '#' => {
                // Heading marker at line start only.
                if out.is_empty() || out.ends_with('\n') {
                    while i < text.len() && text[i] == '#' {
                        i += 1;
                    }
                    if i < text.len() && text[i] == ' ' {
                        i += 1;
                    }
                } else {
                    out.push('#');
                    i += 1;
                }
            }
            _ => {
                out.push(text[i]);
                i += 1;
            }
        }
    }
    out
}

fn message_title(value: Option<&str>) -> String {
    let Some(value) = value else {
        return String::new();
    };
    let excerpt: String = value.trim().chars().take(2000).collect();
    if excerpt.is_empty() {
        return String::new();
    }
    let visible = visible_text(&excerpt);
    visible
        .trim()
        .lines()
        .next()
        .unwrap_or("")
        .trim()
        .chars()
        .take(120)
        .collect()
}

fn first_line_title(value: Option<&str>) -> String {
    value
        .and_then(|text| text.trim().lines().next())
        .map(|line| line.chars().take(120).collect())
        .unwrap_or_default()
}

fn describe(
    source: &str,
    source_id: &str,
    text: Option<&str>,
    schedule: Option<&str>,
    task: Option<&(String, bool)>,
    screened: bool,
) -> (String, String) {
    let title = message_title(text);
    if source == "user" {
        return (
            "chat".to_string(),
            if title.is_empty() {
                "Your message".to_string()
            } else {
                title
            },
        );
    }
    if source == "task" {
        return (
            "task".to_string(),
            if title.is_empty() {
                "Task work".to_string()
            } else {
                title
            },
        );
    }
    if source == "schedule" {
        let found = first_line_title(schedule);
        return (
            "schedule".to_string(),
            if found.is_empty() {
                "Scheduled task".to_string()
            } else {
                found
            },
        );
    }
    if let Some(rest) = source_id.strip_prefix("task-check:") {
        let _ = rest;
        return match task {
            Some((task_title, started)) => {
                if *started {
                    ("started".to_string(), format!("Checked on {task_title}"))
                } else {
                    ("task".to_string(), format!("Checked on {task_title}"))
                }
            }
            None => ("task".to_string(), "Checked on a task".to_string()),
        };
    }
    if source == "resume" {
        return (
            "resume".to_string(),
            if source_id.starts_with("confirmation:") {
                "Ran an action you approved".to_string()
            } else {
                "Continued a task".to_string()
            },
        );
    }
    if source_id.starts_with("proactivity:") {
        return (
            "check".to_string(),
            if screened {
                "Checked source changes".to_string()
            } else {
                "Assessed source changes".to_string()
            },
        );
    }
    if source_id.starts_with("activity-check:") {
        return ("check".to_string(), "Checked a connected app".to_string());
    }
    if source_id.starts_with("reaction:") {
        return ("chat".to_string(), "Your reaction".to_string());
    }
    if let Some((task_title, true)) = task {
        return ("started".to_string(), task_title.clone());
    }
    (
        "event".to_string(),
        "Woke for an email or app event".to_string(),
    )
}

/// trust-basis.ts becauseOf + ledger.ts reasonOf.
fn reason_of(basis: Option<&Value>, said: bool, whole: bool) -> Option<Value> {
    let basis = basis?;
    let kind = basis.get("kind").and_then(|v| v.as_str())?;
    if kind == "read" {
        return None;
    }
    if kind == "approved" {
        return Some(json!({ "kind": "approved" }));
    }
    if kind == "scheduleApproval" {
        return Some(json!({ "kind": "scheduleApproval" }));
    }
    let message_id = basis.get("messageId").and_then(|v| v.as_str());
    if (kind == "message" || (kind == "schedule" && message_id.is_some())) && !said {
        return None;
    }
    let quote = basis.get("quote")?;
    let mut out = json!({ "kind": kind, "text": quote });
    if kind == "message" && whole {
        out["whole"] = json!(true);
    }
    Some(out)
}

fn tool_title(summary: &str) -> String {
    const TOOLS: &[(&str, &str)] = &[
        ("codemode", "Ran code"),
        ("bash", "Ran a command"),
        ("read", "Read a file"),
        ("write", "Wrote a file"),
        ("edit", "Edited a file"),
        ("find", "Looked for files"),
        ("ls", "Listed files"),
        ("web search", "Searched the web"),
        ("fetch content", "Read a web page"),
        ("get search content", "Read search results"),
        ("source check", "Checked a source"),
        ("read source", "Read a source"),
        ("flights", "Searched flights"),
        ("browser", "Used the browser"),
        ("browser run", "Used the browser"),
        ("sign in", "Signed in"),
        ("pay", "Entered a card"),
        ("browser session", "Opened a saved session"),
        ("apps", "Used a connected app"),
        ("files", "Handled local files"),
        ("computer", "Used an app"),
        ("manage apps", "Checked connected apps"),
        ("manage personal context", "Checked schedules or memory"),
        ("skills", "Used a skill"),
        ("send message", "Sent you a message"),
        ("follow up", "Queued a follow-up"),
        ("delegate", "Started a helper"),
        ("ask user", "Asked you"),
        ("react to message", "Reacted to a message"),
        ("task", "Updated the task"),
        ("share file", "Shared a file"),
        ("create audio", "Made audio"),
    ];
    if let Some((_, title)) = TOOLS.iter().find(|(key, _)| *key == summary) {
        return title.to_string();
    }
    if let Some(step) = summary.strip_prefix("browser ") {
        return format!("Browser: {}", step.replace('_', " "));
    }
    if let Some(step) = summary.strip_prefix("computer ") {
        const STEPS: &[(&str, &str)] = &[
            ("apps", "Checked open apps"),
            ("open", "Opened the app"),
            ("snapshot", "Read the window"),
            ("find", "Looked for a control"),
            ("screenshot", "Looked at the window"),
            ("press", "Pressed a control"),
            ("set_value", "Filled in a field"),
            ("type", "Typed text"),
            ("select", "Chose an option"),
            ("focus", "Selected a field"),
            ("key", "Used a shortcut"),
            ("keep_out", "Kept an app out"),
        ];
        return STEPS
            .iter()
            .find(|(key, _)| *key == step)
            .map(|(_, title)| title.to_string())
            .unwrap_or_else(|| "Used an app".to_string());
    }
    if let Some(rest) = summary.strip_prefix("mcp  ") {
        let server = rest.split("  ").next().unwrap_or("");
        if !server.is_empty() {
            return format!("Used {server}");
        }
    }
    summary.to_string()
}

fn humanize_action(action: &str) -> String {
    // Fallback until the full action-presentation port lands with
    // approvals/apps (Phase 2d/4): NOD_memory_save -> "Memory save".
    let base = action.strip_prefix("NOD_").unwrap_or(action);
    let words = base.replace('_', " ");
    let mut chars = words.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().collect::<String>() + chars.as_str(),
        None => words,
    }
}

fn recorded_action(action: &str, target: Option<&str>) -> (String, Option<String>) {
    if action == "NOD_browser" {
        if let Some(target) = target.filter(|t| !t.is_empty()) {
            return (format!("Browser: {target}"), None);
        }
        return ("Browser".to_string(), None);
    }
    let label = match action {
        "NOD_workspace_command" => "Run a workspace command".to_string(),
        "NOD_notification_preferences_update" => "Change settings".to_string(),
        _ => humanize_action(action),
    };
    (label, target.map(str::to_string).filter(|t| !t.is_empty()))
}

fn present_step(row: &sqlx::postgres::PgRow) -> Value {
    let at: OffsetDateTime = row.get("at");
    let at = iso_millis(at);
    let helper: bool = row.try_get("helper").unwrap_or(false);
    let kind: String = row.get("kind");
    let mut out = json!({ "at": at });
    if helper {
        out["helper"] = json!(true);
    }
    if kind == "command" {
        let command: Value = row.try_get("command").unwrap_or(Value::Null);
        let failed = command.get("state").and_then(|v| v.as_str()) == Some("failed")
            || command
                .get("exitCode")
                .and_then(|v| v.as_i64())
                .is_some_and(|code| code != 0);
        out["kind"] = json!("tool");
        out["title"] = json!("Workspace command");
        if !command.is_null() {
            out["command"] = command;
        }
        if failed {
            out["failed"] = json!(true);
        }
        return out;
    }
    if kind == "model" {
        let usage: Value = row.try_get("usage").unwrap_or(json!({}));
        let num = |key: &str| usage.get(key).and_then(|v| v.as_f64()).unwrap_or(0.0);
        let input = num("inputTokens") + num("cacheReadTokens") + num("cacheWriteTokens");
        let output = num("outputTokens");
        let cost: Option<f64> = row.try_get("cost").unwrap_or(None);
        let plan = if cost.is_none() && num("estimateUsd") > 0.0 {
            if usage.get("provider").and_then(|v| v.as_str()) == Some("anthropic") {
                "Claude plan"
            } else {
                "ChatGPT plan"
            }
        } else {
            ""
        };
        let format_tokens = |count: f64| -> String {
            if count >= 1000.0 {
                let text = format!("{:.1}", count / 1000.0);
                format!("{}k", text.strip_suffix(".0").unwrap_or(&text))
            } else {
                (count as i64).to_string()
            }
        };
        let category_label = match usage.get("category").and_then(|v| v.as_str()) {
            Some("review") => Some("Check"),
            Some("memory") => Some("Memory"),
            Some("task_classification") => Some("Sorting"),
            Some("tasks") => Some("Planning"),
            _ => None,
        };
        let model = usage
            .get("model")
            .and_then(|v| v.as_str())
            .filter(|m| !m.is_empty())
            .unwrap_or("Model");
        let title = match category_label {
            Some(label) => format!("{label} · {model}"),
            None => model.to_string(),
        };
        out["kind"] = json!("model");
        out["title"] = json!(title);
        if input > 0.0 || output > 0.0 || !plan.is_empty() {
            let mut parts: Vec<String> = Vec::new();
            if input > 0.0 || output > 0.0 {
                parts.push(format!(
                    "{} in · {} out",
                    format_tokens(input),
                    format_tokens(output)
                ));
            }
            if !plan.is_empty() {
                parts.push(plan.to_string());
            }
            out["detail"] = json!(parts.join(" · "));
        }
        if cost.is_some_and(|c| c > 0.0) {
            out["costUsd"] = json!(cost.unwrap());
        }
        if usage.get("status").and_then(|v| v.as_str()) == Some("failed") {
            out["failed"] = json!(true);
        }
        return out;
    }
    if kind == "action" {
        let basis: Option<Value> = row.try_get("basis").unwrap_or(None);
        let said: bool = row.try_get("said").unwrap_or(false);
        let whole: bool = row.try_get("whole").unwrap_or(false);
        let summary: String = row.try_get("summary").unwrap_or_default();
        let detail: Option<String> = row.try_get("detail").unwrap_or(None);
        let (label, target) = recorded_action(&summary, detail.as_deref());
        out["kind"] = json!("action");
        out["title"] = json!(label);
        if let Some(target) = target {
            out["detail"] = json!(target);
        }
        if let Some(because) = reason_of(basis.as_ref(), said, whole) {
            out["because"] = because;
        }
        return out;
    }
    if kind == "reply" {
        let summary: String = row.try_get("summary").unwrap_or_default();
        let first = summary.lines().next().unwrap_or("");
        let detail = strip_link_markdown(first);
        out["kind"] = json!("reply");
        out["title"] = json!("Replied");
        out["detail"] = json!(detail);
        return out;
    }
    let event_type: String = row.try_get("type").unwrap_or_default();
    let summary: String = row.try_get("summary").unwrap_or_default();
    if event_type == "step" || event_type == "thought" {
        out["kind"] = json!("note");
        out["title"] = json!(summary.chars().take(500).collect::<String>());
        return out;
    }
    out["kind"] = json!("tool");
    out["title"] = json!(tool_title(&summary));
    let detail: Option<String> = row.try_get("detail").unwrap_or(None);
    if let Some(detail) = detail.filter(|d| !d.is_empty()) {
        out["detail"] = json!(detail);
    }
    if event_type == "tool_failed" {
        out["failed"] = json!(true);
    }
    out
}

fn strip_link_markdown(line: &str) -> String {
    // [text](url) -> text, ** removed (upstream reply detail rule).
    let mut out = String::new();
    let chars: Vec<char> = line.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        if chars[i] == '[' {
            i += 1;
            while i < chars.len() && chars[i] != ']' {
                out.push(chars[i]);
                i += 1;
            }
            if i < chars.len() && chars[i] == ']' {
                i += 1;
                if i < chars.len() && chars[i] == '(' {
                    while i < chars.len() && chars[i] != ')' {
                        i += 1;
                    }
                    i += 1;
                }
            }
        } else if chars[i] == '*' && i + 1 < chars.len() && chars[i + 1] == '*' {
            i += 2;
        } else {
            out.push(chars[i]);
            i += 1;
        }
    }
    out
}

const WORKSPACE_COMMANDS_SQL: &str = "SELECT s.id,u.owner_id,u.task_id,s.turn_id, \
  s.command->>'command' AS command,e.command AS result, \
  CASE WHEN e.type='tool_complete' THEN 'finished' WHEN e.type='tool_failed' THEN 'failed' \
    WHEN u.status='running' THEN 'running' ELSE 'interrupted' END AS state, \
  s.parent_run_id IS NOT NULL AS helper,s.created_at AS \"startedAt\",e.created_at AS \"finishedAt\" \
  FROM turn_events s JOIN turns u ON u.id=s.turn_id \
  LEFT JOIN LATERAL ( \
    SELECT c.type,c.command,c.created_at FROM turn_events c \
    WHERE c.turn_id=s.turn_id AND c.call_id=s.call_id AND c.type IN ('tool_complete','tool_failed') \
    ORDER BY c.created_at,c.id LIMIT 1 \
  ) e ON true \
  WHERE s.type='tool_start' AND s.call_id IS NOT NULL AND s.command->>'command' IS NOT NULL";

fn workspace_command_view(row: &sqlx::postgres::PgRow) -> Value {
    let result: Option<Value> = row.try_get("result").unwrap_or(None);
    let exit_code = result
        .as_ref()
        .and_then(|r| r.get("exitCode"))
        .and_then(|v| v.as_i64());
    let output = result
        .as_ref()
        .and_then(|r| r.get("output"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let started: OffsetDateTime = row.get("startedAt");
    let finished: Option<OffsetDateTime> = row.try_get("finishedAt").unwrap_or(None);
    json!({
        "id": row.get::<Uuid, _>("id"),
        "command": row.try_get::<Option<String>, _>("command").unwrap_or(None),
        "state": row.try_get::<String, _>("state").unwrap_or_default(),
        "exitCode": exit_code,
        "output": output,
        "helper": row.try_get::<bool, _>("helper").unwrap_or(false),
        "startedAt": iso_millis(started),
        "finishedAt": finished.map(iso_millis),
    })
}

const ENTRIES_SELECT: &str = "SELECT u.id,u.source,u.source_id,u.channel,u.status,u.error,u.created_at, \
         to_char(u.created_at AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') AS cursor, \
         (SELECT m.id FROM messages m JOIN threads th ON th.id=m.thread_id \
           WHERE m.owner_id=$1 AND th.owner_id=$1 AND th.archived_at IS NULL AND m.hidden_at IS NULL \
             AND m.thread_id=u.thread_id AND ((m.turn_id=u.id AND m.role='assistant') OR m.id=u.message_id) \
           ORDER BY (m.turn_id=u.id AND m.role='assistant') DESC NULLS LAST,m.created_at DESC,m.id DESC LIMIT 1) AS message_id, \
         left(COALESCE((SELECT text FROM messages WHERE id=u.message_id AND owner_id=$1),u.prompt),400) AS text,c.cost,c.models,c.plan,c.unpriced, \
         (SELECT title FROM schedules WHERE owner_id=$1 AND id::text=split_part(u.source_id,':',2)) AS schedule, \
         (SELECT json_build_object('title',t.title,'started',t.activity_key IS NOT NULL) FROM tasks t \
           WHERE t.owner_id=$1 AND t.session_id=u.session_id LIMIT 1) AS task, \
         EXISTS(SELECT 1 FROM turn_events e WHERE e.turn_id=u.id AND e.type='source_screened') AS screened, \
         (SELECT json_agg(json_build_object('action',a.action,'target',a.target,'basis',a.basis,'said',m.id IS NOT NULL, \
             'whole',regexp_replace(lower(m.text),'[^[:alnum:]]+','','g')=regexp_replace(lower(a.basis->>'quote'),'[^[:alnum:]]+','','g')) ORDER BY a.created_at) \
           FROM app_actions a LEFT JOIN messages m ON a.basis->>'kind' IN ('message','schedule') \
             AND m.owner_id=$1 AND m.id=(a.basis->>'messageId')::uuid \
           WHERE a.turn_id=u.id AND a.owner_id=$1) AS actions \
       FROM turns u \
       LEFT JOIN LATERAL (SELECT count(*) AS used,sum(cost_usd)::float8 AS cost, \
           bool_or(PLAN_USAGE_SQL) AS plan,bool_or(UNPRICED_SQL) AS unpriced, \
           jsonb_agg(DISTINCT jsonb_build_object( \
             'provider',NULLIF(details->>'provider',''), \
             'model',NULLIF(details->>'model',''), \
             'billing',CASE WHEN cost_usd IS NULL AND details ? 'estimateUsd' THEN 'plan' ELSE 'api' END)) AS models \
         FROM model_usage WHERE turn_id=u.id AND owner_id=$1) c ON true \
       WHERE u.owner_id=$1 AND ($2::timestamptz IS NULL OR (u.created_at,u.id)<($2,$3::uuid)) \
         AND ($4::uuid IS NULL OR u.session_id=$4) \
         AND ($5::timestamptz IS NULL OR u.created_at>=$5) AND ($6::timestamptz IS NULL OR u.created_at<$6) \
         AND ($8::timestamptz IS NULL OR (u.created_at,u.id)>($8,$9::uuid)) \
         AND (c.used>0 OR EXISTS(SELECT 1 FROM app_actions a WHERE a.turn_id=u.id AND a.owner_id=$1)) \
       ORDER BY u.created_at DESC,u.id DESC LIMIT $7";

fn entries_sql() -> String {
    ENTRIES_SELECT
        .replace("PLAN_USAGE_SQL", PLAN_USAGE)
        .replace("UNPRICED_SQL", &unpriced_usage(""))
}

async fn select_entries(
    pool: &PgPool,
    owner_id: &str,
    before: Option<(String, Uuid)>,
    session: Option<Uuid>,
    limit: i64,
    start: Option<OffsetDateTime>,
    end: Option<OffsetDateTime>,
) -> Result<(Vec<Value>, Vec<(String, Uuid)>), sqlx::Error> {
    let (before_at, before_id) = match &before {
        Some((at, id)) => (
            OffsetDateTime::parse(at, &time::format_description::well_known::Rfc3339)
                .ok()
                .or_else(|| {
                    // Cursor values come from to_char(...US...) which is
                    // RFC3339-shaped; fall back to verbatim string compare
                    // failure upstream (zod iso.datetime rejects earlier).
                    OffsetDateTime::parse(
                        at,
                        &time::macros::format_description!(
                            "[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond]Z"
                        ),
                    )
                    .ok()
                }),
            Some(*id),
        ),
        None => (None, None),
    };
    let rows = sqlx::query(sqlx::AssertSqlSafe(entries_sql().as_str()))
        .bind(owner_id)
        .bind(before_at)
        .bind(before_id)
        .bind(session)
        .bind(start)
        .bind(end)
        .bind(limit)
        .bind(None::<OffsetDateTime>)
        .bind(None::<Uuid>)
        .fetch_all(pool)
        .await?;
    let mut cursors = Vec::new();
    let mut entries = Vec::new();
    for row in &rows {
        let id: Uuid = row.get("id");
        let cursor: String = row.get("cursor");
        cursors.push((cursor, id));
        let source: String = row.get("source");
        let source_id: String = row.try_get("source_id").unwrap_or_default();
        let text: Option<String> = row.try_get("text").unwrap_or(None);
        let schedule: Option<String> = row.try_get("schedule").unwrap_or(None);
        let task_value: Option<Value> = row.try_get("task").unwrap_or(None);
        let task = task_value.as_ref().map(|t| {
            (
                t.get("title")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string(),
                t.get("started").and_then(|v| v.as_bool()).unwrap_or(false),
            )
        });
        let screened: bool = row.try_get("screened").unwrap_or(false);
        let (kind, title) = describe(
            &source,
            &source_id,
            text.as_deref(),
            schedule.as_deref(),
            task.as_ref(),
            screened,
        );
        let status: String = row.get("status");
        let error: Option<String> = row.try_get("error").unwrap_or(None);
        let cost: f64 = row.try_get("cost").unwrap_or(0.0);
        let plan: Option<bool> = row.try_get("plan").unwrap_or(None);
        let unpriced: Option<bool> = row.try_get("unpriced").unwrap_or(None);
        let mut models: Vec<Value> = row
            .try_get::<Option<Value>, _>("models")
            .unwrap_or(None)
            .and_then(|v| v.as_array().cloned())
            .unwrap_or_default();
        models.sort_by(|a, b| {
            let key = |m: &Value| {
                format!(
                    "{}:{}:{}",
                    m.get("provider").and_then(|v| v.as_str()).unwrap_or(""),
                    m.get("model").and_then(|v| v.as_str()).unwrap_or(""),
                    m.get("billing").and_then(|v| v.as_str()).unwrap_or("")
                )
            };
            key(a).cmp(&key(b))
        });
        let actions: Vec<Value> = row
            .try_get::<Option<Value>, _>("actions")
            .unwrap_or(None)
            .and_then(|v| v.as_array().cloned())
            .unwrap_or_default()
            .iter()
            .map(|item| {
                let action = item.get("action").and_then(|v| v.as_str()).unwrap_or("");
                let target = item.get("target").and_then(|v| v.as_str());
                let (label, target) = recorded_action(action, target);
                let mut out = json!({ "label": label });
                if let Some(target) = target {
                    out["target"] = json!(target);
                }
                let basis = item.get("basis").filter(|b| !b.is_null());
                let said = item.get("said").and_then(|v| v.as_bool()).unwrap_or(false);
                let whole = item.get("whole").and_then(|v| v.as_bool()).unwrap_or(false);
                if let Some(because) = reason_of(basis, said, whole) {
                    out["because"] = because;
                }
                if basis.and_then(|b| b.get("kind")).and_then(|v| v.as_str()) == Some("read") {
                    out["read"] = json!(true);
                }
                out
            })
            .collect();
        let created: OffsetDateTime = row.get("created_at");
        let channel: String = row.try_get("channel").unwrap_or_default();
        let mut entry = json!({
            "id": id,
            "messageId": row.try_get::<Option<Uuid>, _>("message_id").unwrap_or(None),
            "at": iso_millis(created),
            "title": title,
            "source": kind,
            "channel": channel.split(':').next().unwrap_or(""),
            "error": if status == "failed" { json!(error) } else { Value::Null },
            "costUsd": if cost > 0.0 { json!(cost) } else { Value::Null },
            "models": models,
            "actions": actions,
        });
        if cost <= 0.0 {
            if plan.unwrap_or(false) {
                entry["pricing"] = json!("plan");
            } else if unpriced.unwrap_or(false) {
                entry["pricing"] = json!("unpriced");
            }
        }
        entries.push(entry);
    }
    Ok((entries, cursors))
}

pub async fn entries_page(
    pool: &PgPool,
    owner_id: &str,
    before: Option<(String, Uuid)>,
    session: Option<Uuid>,
) -> Result<Value, sqlx::Error> {
    let (rows, cursors) = select_entries(pool, owner_id, before, session, 31, None, None).await?;
    let page: Vec<Value> = rows.into_iter().take(30).collect();
    let next = if cursors.len() > 30 {
        let (at, id) = cursors[29].clone();
        json!({ "at": at, "id": id })
    } else {
        Value::Null
    };
    Ok(json!({ "entries": page, "next": next }))
}

fn step_union_sql() -> String {
    format!(
        "SELECT e.turn_id,e.created_at AS at,'event' AS kind,e.type,e.summary,e.site AS detail,NULL::jsonb AS basis, \
           false AS said,false AS whole,NULL::jsonb AS usage,NULL::float8 AS cost,e.parent_run_id IS NOT NULL AS helper,e.id::text AS id,NULL::jsonb AS command \
         FROM turn_events e JOIN turns u ON u.id=e.turn_id AND u.owner_id=$1 \
         WHERE e.turn_id=ANY($2::uuid[]) AND e.type IN ('step','thought','tool_complete','tool_failed') \
           AND e.command IS NULL \
           AND NOT (e.type<>'step' AND e.type<>'thought' AND e.summary IN ('apps','files')) \
         UNION ALL \
         SELECT a.turn_id,a.created_at,'action',NULL,a.action,a.target,a.basis,m.id IS NOT NULL, \
           COALESCE(regexp_replace(lower(m.text),'[^[:alnum:]]+','','g')=regexp_replace(lower(a.basis->>'quote'),'[^[:alnum:]]+','','g'),false), \
           NULL,NULL,a.parent_run_id IS NOT NULL,a.id::text,NULL \
         FROM app_actions a LEFT JOIN messages m ON a.basis->>'kind' IN ('message','schedule') \
           AND m.owner_id=$1 AND m.id=(a.basis->>'messageId')::uuid \
         WHERE a.owner_id=$1 AND a.turn_id=ANY($2::uuid[]) \
         UNION ALL \
         SELECT turn_id,created_at,'model',NULL,NULL,NULL,NULL,false,false,details,cost_usd,parent_run_id IS NOT NULL,id,NULL \
         FROM model_usage WHERE owner_id=$1 AND turn_id=ANY($2::uuid[]) \
         UNION ALL \
         SELECT turn_id,created_at,'reply',NULL,left(text,300),NULL,NULL,false,false,NULL,NULL,false,id::text,NULL \
         FROM messages WHERE owner_id=$1 AND turn_id=ANY($2::uuid[]) AND role='assistant' AND hidden_at IS NULL AND text<>'' \
         UNION ALL \
         SELECT turn_id,\"startedAt\",'command',NULL,NULL,NULL,NULL,false,false,NULL,NULL,helper,id::text, \
           jsonb_build_object('id',id,'command',command,'state',state,'exitCode',result->'exitCode') || \
             CASE WHEN $3::boolean THEN jsonb_build_object('output',COALESCE(result->>'output','')) ELSE '{{}}'::jsonb END \
         FROM ({WORKSPACE_COMMANDS_SQL}) commands WHERE owner_id=$1 AND turn_id=ANY($2::uuid[])"
    )
}

pub async fn steps_page(
    pool: &PgPool,
    owner_id: &str,
    turn_id: Uuid,
    offset: i64,
) -> Result<Value, sqlx::Error> {
    let sql = format!(
        "SELECT * FROM ({}) s ORDER BY array_position($2::uuid[],s.turn_id),s.at,s.id OFFSET $4 LIMIT $5",
        step_union_sql()
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .bind(owner_id)
        .bind([turn_id])
        .bind(false)
        .bind(offset)
        .bind(STEP_PAGE)
        .fetch_all(pool)
        .await?;
    let total_sql = format!(
        "SELECT count(*)::int AS total FROM ({}) s",
        step_union_sql()
    );
    let total: i32 = sqlx::query_scalar(sqlx::AssertSqlSafe(total_sql.as_str()))
        .bind(owner_id)
        .bind([turn_id])
        .bind(false)
        .fetch_one(pool)
        .await?;
    let steps: Vec<Value> = rows.iter().map(present_step).collect();
    Ok(json!({ "steps": steps, "total": total }))
}

pub async fn command_view(pool: &PgPool, owner_id: &str, id: Uuid) -> Result<Value, sqlx::Error> {
    let sql =
        format!("SELECT * FROM ({WORKSPACE_COMMANDS_SQL}) commands WHERE id=$1 AND owner_id=$2");
    let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .bind(id)
        .bind(owner_id)
        .fetch_optional(pool)
        .await?;
    match row {
        Some(row) => Ok(json!({ "command": workspace_command_view(&row) })),
        None => Err(sqlx::Error::RowNotFound),
    }
}

pub async fn trust_read(pool: &PgPool, owner_id: &str) -> Result<Value, sqlx::Error> {
    let summary_sql = format!(
        "WITH usage_window AS ( \
           SELECT \
             COALESCE(sum(cost_usd) FILTER (WHERE created_at>now()-interval '7 days'),0)::float8 AS week, \
             COALESCE(sum((details->>'estimateUsd')::float8) FILTER (WHERE {PLAN_USAGE} AND created_at>now()-interval '7 days'),0)::float8 AS week_plan, \
             COALESCE(sum((details->>'estimateUsd')::float8) FILTER (WHERE {PLAN_USAGE} AND created_at>={MONTH_START}),0)::float8 AS month_plan, \
             COALESCE(bool_or({UNPRICED} AND created_at>={MONTH_START}),false) AS unpriced, \
             COALESCE(bool_or(cost_usd IS NULL AND details ? 'estimateUsd' AND created_at>={MONTH_START}),false) AS plan_usage \
           FROM model_usage \
           WHERE owner_id=$1 AND created_at>=LEAST({MONTH_START},now()-interval '7 days') \
         ) \
         SELECT \
           (SELECT count(*) FROM turn_events e JOIN turns u ON u.id=e.turn_id \
             WHERE u.owner_id=$1 AND e.type='tool_complete' AND e.created_at>now()-interval '7 days')::int AS things, \
           (SELECT count(*) FROM app_actions WHERE owner_id=$1 \
             AND created_at>now()-interval '7 days')::int AS actions, \
           usage_window.week, \
           usage_window.week_plan, \
           usage_window.month_plan, \
           usage_window.unpriced, \
           usage_window.plan_usage, \
           {MONTH_START} AS start, \
           extract(day FROM date_trunc('month', now() AT TIME ZONE {ZONE}) + interval '1 month - 1 day')::int AS days, \
           extract(day FROM now() AT TIME ZONE {ZONE})::int AS today, \
           extract(epoch FROM now()-{MONTH_START})::float8/86400 AS elapsed \
         FROM usage_window",
        UNPRICED = unpriced_usage("")
    );
    let summary = sqlx::query(sqlx::AssertSqlSafe(summary_sql.as_str()))
        .bind(owner_id)
        .fetch_one(pool)
        .await?;
    let daily_sql = format!(
        "SELECT extract(day FROM created_at AT TIME ZONE {ZONE})::int AS day,sum(cost_usd)::float8 AS cost \
         FROM model_usage WHERE owner_id=$1 AND created_at>={MONTH_START} GROUP BY 1"
    );
    let daily = sqlx::query(sqlx::AssertSqlSafe(daily_sql.as_str()))
        .bind(owner_id)
        .fetch_all(pool)
        .await?;
    let background_sql = format!(
        "WITH spent AS ( \
           SELECT m.cost_usd,m.turn_id,m.details,u.session_id,u.thread_id,u.source FROM model_usage m \
           LEFT JOIN turns u ON u.id=m.turn_id AND u.owner_id=m.owner_id \
           WHERE m.owner_id=$1 AND m.created_at>={MONTH_START} AND m.cost_usd>0), \
         origin AS ( \
           SELECT DISTINCT ON (f.session_id) f.session_id,f.source FROM turns f \
           WHERE f.owner_id=$1 AND f.session_id IN (SELECT session_id FROM spent) ORDER BY f.session_id,f.created_at,f.id) \
         SELECT s.turn_id IS NULL AS outside,CASE WHEN s.turn_id IS NULL THEN s.details->>'category' END AS category, \
           CASE WHEN s.turn_id IS NULL THEN s.details->>'operation' END AS operation,sum(s.cost_usd)::float8 AS cost \
         FROM spent s LEFT JOIN origin o ON o.session_id=s.session_id \
         WHERE s.turn_id IS NULL OR (s.session_id<>s.thread_id AND s.source<>'user' AND o.source NOT IN ('user','task')) \
         GROUP BY 1,2,3"
    );
    let background = sqlx::query(sqlx::AssertSqlSafe(background_sql.as_str()))
        .bind(owner_id)
        .fetch_all(pool)
        .await?;
    let page = entries_page(pool, owner_id, None, None).await?;
    let limits = limits_view(pool, owner_id).await?;
    let preparation = preparation_limit(pool, owner_id).await?;
    let days_total: i32 = summary.try_get("days").unwrap_or(0);
    let today: i32 = summary.try_get("today").unwrap_or(0);
    let elapsed_raw: f64 = summary.try_get("elapsed").unwrap_or(0.0);
    let mut daily_values: Vec<f64> = vec![0.0; today.max(0) as usize];
    for row in &daily {
        let day: i32 = row.try_get("day").unwrap_or(0);
        let cost: Option<f64> = row.try_get("cost").unwrap_or(None);
        if day >= 1 && (day as usize) <= daily_values.len() {
            daily_values[(day - 1) as usize] = cost.unwrap_or(0.0);
        }
    }
    let spent: f64 = daily_values.iter().sum();
    let elapsed = elapsed_raw.clamp(0.0, days_total as f64);
    let mut outside: Vec<(String, f64)> = Vec::new();
    let mut background_usd = 0.0f64;
    for row in &background {
        let cost: f64 = row.try_get("cost").unwrap_or(0.0);
        background_usd += cost;
        let turnless: bool = row.try_get("outside").unwrap_or(false);
        if turnless {
            let category: Option<String> = row.try_get("category").unwrap_or(None);
            let operation: Option<String> = row.try_get("operation").unwrap_or(None);
            let kind = match (category.as_deref(), operation.as_deref()) {
                (Some("review"), Some("access")) => "email",
                (Some("memory"), Some("style")) => "style",
                (Some("memory"), _) => "memory",
                (Some("tasks"), _) => "ideas",
                _ => "other",
            };
            match outside.iter_mut().find(|(k, _)| k == kind) {
                Some((_, total)) => *total += cost,
                None => outside.push((kind.to_string(), cost)),
            }
        }
    }
    let start: OffsetDateTime = summary.get("start");
    let mut view = json!({ "entries": page["entries"], "next": page["next"] });
    view["week"] = json!({
        "things": summary.try_get::<i32, _>("things").unwrap_or(0),
        "actions": summary.try_get::<i32, _>("actions").unwrap_or(0),
        "spentUsd": summary.try_get::<f64, _>("week").unwrap_or(0.0),
        "planUsd": summary.try_get::<f64, _>("week_plan").unwrap_or(0.0),
    });
    view["month"] = json!({
        "start": iso_millis(start),
        "days": days_total,
        "elapsedDays": elapsed,
        "spentUsd": spent,
        "forecastUsd": (spent / elapsed.max(1.0)) * days_total as f64,
        "planUsd": summary.try_get::<f64, _>("month_plan").unwrap_or(0.0),
        "daily": daily_values,
        "unpriced": summary.try_get::<bool, _>("unpriced").unwrap_or(false),
        "planUsage": summary.try_get::<bool, _>("plan_usage").unwrap_or(false),
        "backgroundUsd": background_usd,
        "outside": outside
            .iter()
            .map(|(kind, cost)| json!({ "kind": kind, "costUsd": cost }))
            .collect::<Vec<_>>(),
    });
    view["limit"] = limits["limit"].clone();
    view["taskUsd"] = limits["taskUsd"].clone();
    view["preparation"] = preparation;
    Ok(view)
}

// ---- usage forecasts (ledger.ts usageForecastColumns and readers) ----

pub const TOKEN_KEYS: [&str; 5] = ["input", "output", "cacheRead", "cacheWrite", "cacheWrite1h"];
const TOKEN_DETAILS: [&str; 5] = [
    "inputTokens",
    "outputTokens",
    "cacheReadTokens",
    "cacheWriteTokens",
    "cacheWrite1hTokens",
];

fn token_columns_sql() -> Vec<String> {
    TOKEN_DETAILS
        .iter()
        .map(|key| format!("(m.details->>'{key}')::float8"))
        .collect()
}

/// Builds the shared forecast column list. Thresholds travel as one
/// float8[] parameter at `first_parameter` (upstream binds each
/// threshold separately; band values are identical).
fn usage_forecast_columns(
    first_parameter: usize,
    include_plan_estimates: bool,
    threshold_count: usize,
) -> String {
    let tokens = token_columns_sql();
    let forecast_agent = "m.details->>'category'='agent'";
    let cost_with_plan = "COALESCE(m.cost_usd,(m.details->>'estimateUsd')::float8)";
    let needs_cost = format!(
        "(m.details->>'category' IS DISTINCT FROM 'agent' OR COALESCE(GREATEST({}),0)=0)",
        tokens.join(",")
    );
    let unpriced_zero = format!(
        "({needs_cost} AND {} AND m.details->>'pricing' IS DISTINCT FROM 'reported')",
        unpriced_usage("m.")
    );
    let other = "m.details->>'category' IS DISTINCT FROM 'agent'";
    let agent_cost = if include_plan_estimates {
        cost_with_plan.to_string()
    } else {
        "m.cost_usd".to_string()
    };
    let sum = |column: &str, filter: &str| {
        format!("COALESCE(sum({column}) FILTER (WHERE {filter}),0)::float8")
    };
    let mut base: Vec<String> = TOKEN_KEYS
        .iter()
        .zip(tokens.iter())
        .map(|(key, column)| format!("{} AS \"{key}\"", sum(column, forecast_agent)))
        .collect();
    let input_expr = [tokens[0].clone(), tokens[2].clone(), tokens[3].clone()]
        .iter()
        .map(|column| format!("COALESCE({column},0)"))
        .collect::<Vec<_>>()
        .join("+");
    let bands: Vec<String> = (0..threshold_count)
        .map(|index| {
            let threshold = format!("(${first_parameter}::float8[])[{}]", index + 1);
            let above = format!("{forecast_agent} AND {input_expr}>{threshold}");
            format!(
                "ARRAY[{threshold},{}]",
                tokens
                    .iter()
                    .map(|column| sum(column, &above))
                    .collect::<Vec<_>>()
                    .join(",")
            )
        })
        .collect();
    let other_coverage = if include_plan_estimates {
        String::new()
    } else {
        format!(
            ", count(*) FILTER (WHERE ({needs_cost} AND {cost_with_plan} IS NULL \
             AND (COALESCE(m.details->>'status','succeeded') NOT IN ('failed','cancelled') \
               OR GREATEST({})>0)) OR {unpriced_zero})>0 AS unpriced",
            tokens.join(",")
        )
    };
    base.push(format!(
        "{} AS \"agentUsd\"",
        sum(&agent_cost, forecast_agent)
    ));
    base.push(format!("{} AS \"otherUsd\"", sum(cost_with_plan, other)));
    base.push(
        "COALESCE(array_agg(DISTINCT m.details->>'model') FILTER (WHERE \
         m.details->>'category'='agent' AND m.details->>'model' IS NOT NULL),'{}') AS models"
            .to_string(),
    );
    base.push(format!(
        "COALESCE(array_agg(DISTINCT CASE WHEN {agent_cost} IS NOT NULL THEN m.details->>'pricingSignature' END) \
         FILTER (WHERE {forecast_agent} AND GREATEST({})>0),'{{}}') AS \"pricingSignatures\"",
        tokens.join(",")
    ));
    format!(
        "{},\n        to_jsonb(ARRAY[{}]::float8[]) AS \"tokensAbove\"{}",
        base.join(",\n        "),
        bands.join(","),
        other_coverage
    )
}

type UsageRow = (
    f64,
    f64,
    f64,
    f64,
    f64,
    f64,
    f64,
    Vec<String>,
    Vec<Option<String>>,
    Value,
);

fn usage_from_row(row: &UsageRow, unpriced: bool) -> crate::schedules::WorkUsage {
    let mut tokens_above: Vec<(f64, Vec<f64>)> = Vec::new();
    if let Some(bands) = row.9.as_array() {
        for band in bands {
            if let Some(items) = band.as_array()
                && let Some((threshold, rest)) = items.split_first()
                && let Some(threshold) = threshold.as_f64()
            {
                tokens_above.push((threshold, rest.iter().filter_map(Value::as_f64).collect()));
            }
        }
    }
    crate::schedules::WorkUsage {
        input: row.0,
        output: row.1,
        cache_read: row.2,
        cache_write: row.3,
        cache_write_1h: Some(row.4),
        agent_usd: row.5,
        other_usd: row.6,
        models: row.7.clone(),
        pricing_signatures: Some(row.8.clone()),
        tokens_above: Some(tokens_above),
        unpriced,
        recorded_usd: None,
        work: None,
    }
}

/// ledger.ts `sessionUsage`: per-session forecast usage rows.
pub async fn session_usage(
    pool: &PgPool,
    owner_id: &str,
    session_ids: &[Uuid],
    thresholds: &[f64],
) -> Result<std::collections::HashMap<String, crate::schedules::WorkUsage>, sqlx::Error> {
    let mut out = std::collections::HashMap::new();
    if session_ids.is_empty() {
        return Ok(out);
    }
    let unique: Vec<Uuid> = {
        let mut seen = std::collections::HashSet::new();
        session_ids
            .iter()
            .copied()
            .filter(|id| seen.insert(*id))
            .collect()
    };
    let columns = usage_forecast_columns(3, false, thresholds.len());
    type SessionUsageRow = (
        Uuid,
        f64,
        f64,
        f64,
        f64,
        f64,
        f64,
        f64,
        Vec<String>,
        Vec<Option<String>>,
        Value,
        bool,
    );
    let rows: Vec<SessionUsageRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT u.session_id AS \"sessionId\",{columns} \
         FROM model_usage m JOIN turns u ON u.id=m.turn_id AND u.owner_id=m.owner_id \
         WHERE m.owner_id=$1 AND u.session_id=ANY($2::uuid[]) GROUP BY u.session_id"
    )))
    .bind(owner_id)
    .bind(&unique)
    .bind(thresholds)
    .fetch_all(pool)
    .await?;
    for (session_id, i, o, cr, cw, cw1, agent, other, models, sigs, above, unpriced) in rows {
        let row: UsageRow = (i, o, cr, cw, cw1, agent, other, models, sigs, above);
        out.insert(session_id.to_string(), usage_from_row(&row, unpriced));
    }
    Ok(out)
}

/// ledger.ts `sessionCosts`: recorded cost per session, null unless
/// every usage row has a recorded cost.
pub async fn session_costs(
    pool: &PgPool,
    owner_id: &str,
    session_ids: &[Uuid],
) -> Result<std::collections::HashMap<String, Option<f64>>, sqlx::Error> {
    let mut out = std::collections::HashMap::new();
    if session_ids.is_empty() {
        return Ok(out);
    }
    let unique: Vec<Uuid> = {
        let mut seen = std::collections::HashSet::new();
        session_ids
            .iter()
            .copied()
            .filter(|id| seen.insert(*id))
            .collect()
    };
    let rows: Vec<(Uuid, Option<f64>)> = sqlx::query_as(
        "SELECT u.session_id AS \"sessionId\", \
         CASE WHEN count(m.cost_usd)=count(*) THEN sum(m.cost_usd)::float8 END AS \"costUsd\" \
         FROM model_usage m JOIN turns u ON u.id=m.turn_id AND u.owner_id=m.owner_id \
         WHERE m.owner_id=$1 AND u.session_id=ANY($2::uuid[]) GROUP BY u.session_id",
    )
    .bind(owner_id)
    .bind(&unique)
    .fetch_all(pool)
    .await?;
    for (session_id, cost) in rows {
        out.insert(session_id.to_string(), cost);
    }
    Ok(out)
}

/// ledger.ts `recentTurnUsage`: priced recent-turn samples.
pub async fn recent_turn_usage(
    pool: &PgPool,
    owner_id: &str,
    turn_id: Option<Uuid>,
    project_at_api_rates: bool,
    thresholds: &[f64],
) -> Result<Vec<crate::schedules::WorkUsage>, sqlx::Error> {
    let columns = usage_forecast_columns(3, true, thresholds.len());
    let tokens = token_columns_sql();
    let forecast_agent = "m.details->>'category'='agent'";
    let cost_with_plan = "COALESCE(m.cost_usd,(m.details->>'estimateUsd')::float8)";
    let needs_cost = format!(
        "(m.details->>'category' IS DISTINCT FROM 'agent' OR COALESCE(GREATEST({}),0)=0)",
        tokens.join(",")
    );
    let unpriced_zero = format!(
        "({needs_cost} AND {} AND m.details->>'pricing' IS DISTINCT FROM 'reported')",
        unpriced_usage("m.")
    );
    let sample_cost = if project_at_api_rates {
        cost_with_plan.to_string()
    } else {
        "m.cost_usd".to_string()
    };
    let zero_with_tokens = if project_at_api_rates {
        format!(
            " OR (sum({sample_cost})=0 AND bool_or({forecast_agent} AND GREATEST({})>0))",
            tokens.join(",")
        )
    } else {
        String::new()
    };
    let priced = format!(
        "count({sample_cost})=count(*) AND (sum({sample_cost})>0{zero_with_tokens}) \
         AND count(*) FILTER (WHERE {unpriced_zero})=0"
    );
    type RecentUsageRow = (
        f64,
        bool,
        f64,
        f64,
        f64,
        f64,
        f64,
        f64,
        f64,
        Vec<String>,
        Vec<Option<String>>,
        Value,
    );
    let rows: Vec<RecentUsageRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "WITH priced AS ( \
      SELECT m.turn_id,(u.source IN ('task','schedule') OR u.task_id IS NOT NULL) AS work, \
        row_number() OVER (PARTITION BY u.source IN ('task','schedule') OR u.task_id IS NOT NULL \
          ORDER BY max(m.created_at) DESC,m.turn_id DESC) AS position \
      FROM model_usage m JOIN turns u ON u.id=m.turn_id AND u.owner_id=m.owner_id \
      WHERE m.owner_id=$1 AND u.status='succeeded' GROUP BY m.turn_id,u.source,u.task_id \
      HAVING {priced} \
    ), recent AS (SELECT turn_id,work FROM priced WHERE position<=20), \
    candidates AS ( \
      SELECT turn_id,work FROM recent \
      UNION ALL SELECT $2::uuid,false WHERE NOT EXISTS (SELECT 1 FROM recent) \
    ) \
    SELECT sum({sample_cost})::float8 AS \"recordedUsd\",bool_or(c.work) AS work,{columns} \
    FROM model_usage m JOIN candidates c ON c.turn_id=m.turn_id \
    WHERE m.owner_id=$1 GROUP BY m.turn_id \
    HAVING {priced}"
    )))
    .bind(owner_id)
    .bind(turn_id)
    .bind(thresholds)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(
            |(recorded_usd, work, i, o, cr, cw, cw1, agent, other, models, sigs, above)| {
                let row: UsageRow = (i, o, cr, cw, cw1, agent, other, models, sigs, above);
                let mut usage = usage_from_row(&row, false);
                usage.recorded_usd = Some(recorded_usd);
                usage.work = Some(work);
                usage
            },
        )
        .collect())
}

// ---- work usage (ledger.ts workUsage) --------------------------------------

fn empty_work_usage() -> crate::schedules::WorkUsage {
    crate::schedules::WorkUsage {
        input: 0.0,
        output: 0.0,
        cache_read: 0.0,
        cache_write: 0.0,
        cache_write_1h: Some(0.0),
        agent_usd: 0.0,
        other_usd: 0.0,
        models: Vec::new(),
        pricing_signatures: Some(Vec::new()),
        tokens_above: Some(Vec::new()),
        unpriced: false,
        recorded_usd: None,
        work: None,
    }
}

fn add_work_usage(target: &mut crate::schedules::WorkUsage, usage: &crate::schedules::WorkUsage) {
    target.input += usage.input;
    target.output += usage.output;
    target.cache_read += usage.cache_read;
    target.cache_write += usage.cache_write;
    target.agent_usd += usage.agent_usd;
    target.other_usd += usage.other_usd;
    target.cache_write_1h =
        Some(target.cache_write_1h.unwrap_or(0.0) + usage.cache_write_1h.unwrap_or(0.0));
    for model in &usage.models {
        if !target.models.contains(model) {
            target.models.push(model.clone());
        }
    }
    target.models.sort();
    let target_sigs = target.pricing_signatures.get_or_insert_with(Vec::new);
    if let Some(sigs) = &usage.pricing_signatures {
        for sig in sigs {
            if !target_sigs.contains(sig) {
                target_sigs.push(sig.clone());
            }
        }
    }
    let bands = target.tokens_above.get_or_insert_with(Vec::new);
    if let Some(usage_bands) = &usage.tokens_above {
        for (index, band) in usage_bands.iter().enumerate() {
            if let Some(previous) = bands.get_mut(index) {
                for (slot, value) in previous.1.iter_mut().zip(band.1.iter()) {
                    *slot += *value;
                }
            } else {
                bands.push(band.clone());
            }
        }
    }
}

/// Emit integral floats as integers, matching upstream's JS number
/// serialization (`100`, not `100.0`) for token counts and whole-dollar
/// amounts.
fn usage_number(value: f64) -> Value {
    if value.fract() == 0.0 && value.abs() < 9_007_199_254_740_992.0 {
        json!(value as i64)
    } else {
        json!(value)
    }
}

fn work_usage_json(usage: &crate::schedules::WorkUsage) -> Value {
    let tokens_above: Vec<Value> = usage
        .tokens_above
        .clone()
        .unwrap_or_default()
        .into_iter()
        .map(|(threshold, band)| {
            let mut row = vec![usage_number(threshold)];
            row.extend(band.into_iter().map(usage_number));
            Value::Array(row)
        })
        .collect();
    json!({
        "input": usage_number(usage.input),
        "output": usage_number(usage.output),
        "cacheRead": usage_number(usage.cache_read),
        "cacheWrite": usage_number(usage.cache_write),
        "cacheWrite1h": usage_number(usage.cache_write_1h.unwrap_or(0.0)),
        "agentUsd": usage_number(usage.agent_usd),
        "otherUsd": usage_number(usage.other_usd),
        "models": usage.models,
        "pricingSignatures": usage.pricing_signatures.clone().unwrap_or_default(),
        "tokensAbove": tokens_above,
    })
}

fn model_choice_key_part(selection: &Option<Value>) -> Value {
    match selection {
        None => Value::Null,
        Some(selection) => json!([
            selection
                .get("connectionId")
                .cloned()
                .unwrap_or(Value::Null),
            selection.get("modelId").cloned().unwrap_or(Value::Null),
            selection.get("effort").cloned().unwrap_or(Value::Null),
        ]),
    }
}

/// ledger.ts `workUsage`: last-30-days usage grouped into
/// chat/schedule/background lanes plus per-schedule,
/// per-task, and own-model-selection buckets.
pub async fn work_usage(
    pool: &PgPool,
    owner_id: &str,
    thresholds: &[f64],
) -> Result<Value, sqlx::Error> {
    let columns = usage_forecast_columns(2, true, thresholds.len());
    let kind_sql = crate::tasks::work_kind_sql("x", "x.thread_id");
    let origin_sql = crate::tasks::work_origin_sql("x");
    type WorkUsageRow = (
        String,
        Option<String>,
        Option<String>,
        Option<Value>,
        Option<Value>,
        f64,
        f64,
        f64,
        f64,
        f64,
        f64,
        f64,
        Vec<String>,
        Vec<Option<String>>,
        Value,
    );
    let rows: Vec<WorkUsageRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "WITH recent AS ( \
           SELECT m.owner_id,m.cost_usd,m.details,u.session_id,u.thread_id \
           FROM model_usage m JOIN turns u ON u.id=m.turn_id AND u.owner_id=m.owner_id \
           WHERE m.owner_id=$1 AND m.created_at>=now()-interval '30 days' \
         ), origins AS ( \
           SELECT x.session_id,{kind_sql} AS kind,work_schedule.id::text AS schedule_id, \
             work_task.id::text AS task_id,work_task.model AS task_model,work_schedule.model AS schedule_model \
           FROM (SELECT DISTINCT owner_id,session_id,thread_id FROM recent) x {origin_sql} \
         ), sessions AS ( \
           SELECT session_id,kind,schedule_id,task_id,task_model, \
             CASE WHEN kind='schedule' THEN schedule_model END AS schedule_model \
           FROM origins \
         ) \
         SELECT x.kind,x.schedule_id AS \"scheduleId\",x.task_id AS \"taskId\", \
           x.task_model AS \"taskModel\",x.schedule_model AS \"scheduleModel\",{columns} \
         FROM recent m JOIN sessions x ON x.session_id=m.session_id \
         GROUP BY x.kind,x.schedule_id,x.task_id,x.task_model,x.schedule_model"
    )))
    .bind(owner_id)
    .bind(thresholds)
    .fetch_all(pool)
    .await?;
    let mut lanes: std::collections::HashMap<String, crate::schedules::WorkUsage> = [
        ("chat", empty_work_usage()),
        ("schedule", empty_work_usage()),
        ("background", empty_work_usage()),
    ]
    .into_iter()
    .map(|(kind, usage)| (kind.to_string(), usage))
    .collect();
    let mut schedules: std::collections::HashMap<String, crate::schedules::WorkUsage> =
        std::collections::HashMap::new();
    let mut tasks: std::collections::HashMap<String, crate::schedules::WorkUsage> =
        std::collections::HashMap::new();
    type OwnEntry = (
        String,
        String,
        Option<Value>,
        Option<Value>,
        crate::schedules::WorkUsage,
    );
    let mut own_entries: Vec<OwnEntry> = Vec::new();
    for (
        kind,
        schedule_id,
        task_id,
        task_model,
        schedule_model,
        i,
        o,
        cr,
        cw,
        cw1,
        agent,
        other,
        models,
        sigs,
        above,
    ) in rows
    {
        let usage_row: UsageRow = (i, o, cr, cw, cw1, agent, other, models, sigs, above);
        let usage = usage_from_row(&usage_row, false);
        if task_model.is_some() || schedule_model.is_some() {
            let key = serde_json::to_string(&json!([
                kind,
                model_choice_key_part(&task_model),
                model_choice_key_part(&schedule_model),
            ]))
            .unwrap_or_default();
            let entry = own_entries
                .iter_mut()
                .find(|(existing_key, _, _, _, _)| *existing_key == key);
            match entry {
                Some((_, _, _, _, totals)) => add_work_usage(totals, &usage),
                None => own_entries.push((
                    key,
                    kind.clone(),
                    task_model.clone(),
                    schedule_model.clone(),
                    usage.clone(),
                )),
            }
        } else if let Some(lane) = lanes.get_mut(&kind) {
            add_work_usage(lane, &usage);
        }
        if let Some(schedule_id) = &schedule_id {
            add_work_usage(
                schedules
                    .entry(schedule_id.clone())
                    .or_insert_with(empty_work_usage),
                &usage,
            );
        }
        if let Some(task_id) = &task_id {
            add_work_usage(
                tasks
                    .entry(task_id.clone())
                    .or_insert_with(empty_work_usage),
                &usage,
            );
        }
    }
    let own: Vec<Value> = own_entries
        .into_iter()
        .map(|(_, kind, task_model, schedule_model, totals)| {
            let mut entry = work_usage_json(&totals);
            entry["kind"] = json!(kind);
            entry["task"] = task_model.unwrap_or(Value::Null);
            entry["schedule"] = schedule_model.unwrap_or(Value::Null);
            entry
        })
        .collect();
    let to_map = |map: std::collections::HashMap<String, crate::schedules::WorkUsage>| {
        let mut out = serde_json::Map::new();
        for (key, usage) in map {
            out.insert(key, work_usage_json(&usage));
        }
        Value::Object(out)
    };
    Ok(json!({
        "lanes": {
            "chat": work_usage_json(&lanes["chat"]),
            "schedule": work_usage_json(&lanes["schedule"]),
            "background": work_usage_json(&lanes["background"]),
        },
        "schedules": to_map(schedules),
        "tasks": to_map(tasks),
        "own": own,
    }))
}

// ---- trust export (activity-log.ts) -----------------------------------------

/// Upstream `cell()`: formula-injection guard plus quoting.
fn csv_cell(text: &str) -> String {
    let safe = if text
        .chars()
        .next()
        .is_some_and(|c| matches!(c, '=' | '+' | '-' | '@' | '\t' | '\r' | '\n'))
    {
        format!("'{text}")
    } else {
        text.to_string()
    };
    if safe.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", safe.replace('"', "\"\""))
    } else {
        safe
    }
}

fn csv_line(fields: &[String]) -> String {
    let mut line = fields
        .iter()
        .map(|field| csv_cell(field))
        .collect::<Vec<_>>()
        .join(",");
    line.push_str("\r\n");
    line
}

fn cost_text(cost: Option<f64>) -> String {
    cost.map(|value| format!("{value:.6}")).unwrap_or_default()
}

/// shared/trust.ts `becauseText`.
fn because_text(because: &Value) -> String {
    let kind = because.get("kind").and_then(Value::as_str).unwrap_or("");
    if kind == "approved" {
        return "You approved it".to_string();
    }
    if kind == "scheduleApproval" {
        return "You approved this schedule".to_string();
    }
    if kind == "message" && because.get("whole").and_then(Value::as_bool) == Some(true) {
        return "You asked for it".to_string();
    }
    let quote = format!(
        "“{}”",
        because.get("text").and_then(Value::as_str).unwrap_or("")
    );
    match kind {
        "message" => format!("You said {quote}"),
        "schedule" => format!("Your schedule says {quote}"),
        "standing" => format!("Your standing instruction says {quote}"),
        _ => format!("Your rule says {quote}"),
    }
}

fn vault_reason_text(reason: &str) -> String {
    // shared/vault-activity.ts `vaultReasons`.
    match reason {
        "owner" => "You requested it",
        "asked" => "You asked",
        "schedule" => "Schedule",
        "always" => "Always for this site",
        "allowed" => "You allowed it",
        "revoked" => "You removed access",
        "entered" => "You entered it",
        "picked" => "You chose it",
        "mailbox" => "From your email",
        "readonly" => "Read-only work",
        "background" => "Background work",
        "injection" => "A page had instructions",
        "unrequested" => "You didn’t mention it",
        "rule" => "Your rule",
        "payment" | "code_typed" | "said_yes" => "You approved",
        _ => "",
    }
    .to_string()
}

fn vault_site(origin: &str) -> String {
    let after_scheme = origin
        .split_once("://")
        .map(|(_, rest)| rest)
        .unwrap_or(origin);
    let host = after_scheme
        .split(['/', '?', '#'])
        .next()
        .unwrap_or_default();
    let host = host.rsplit('@').next().unwrap_or(host);
    let host = host.split(':').next().unwrap_or(host);
    let host = host.strip_prefix("www.").unwrap_or(host);
    if host.is_empty() {
        "Website".to_string()
    } else {
        host.to_string()
    }
}

fn vault_amount_text(amount_minor: Option<i64>, currency: Option<&str>) -> String {
    // Narrowing vs upstream Intl currency formatting: Rust has
    // no ICU, so amounts render as `{major}.{minor:02} {CODE}`.
    match (amount_minor, currency) {
        (Some(minor), Some(currency)) if !currency.is_empty() => {
            let sign = if minor < 0 { "-" } else { "" };
            let absolute = minor.unsigned_abs();
            format!("{sign}{}.{:02} {currency}", absolute / 100, absolute % 100)
        }
        _ => String::new(),
    }
}

/// shared/vault-activity.ts `vaultActivityTitle` (locale-free
/// money rendering; see `vault_amount_text`).
fn vault_activity_title(
    action: &str,
    origin: &str,
    item_kind: Option<&str>,
    amount_minor: Option<i64>,
    currency: Option<&str>,
) -> String {
    let where_site = vault_site(origin);
    let amount = vault_amount_text(amount_minor, currency);
    let amount_prefix = if amount.is_empty() {
        String::new()
    } else {
        format!("{amount} ")
    };
    let card = item_kind == Some("card");
    match action {
        "card" => format!("Submitted card for {amount_prefix}at {where_site}"),
        "uncertain" => format!("Result unknown at {where_site}"),
        "permission" => {
            if card {
                "Changed payment permission".to_string()
            } else {
                format!("Changed access to {where_site}")
            }
        }
        "reveal" => {
            if card {
                "Revealed a saved card value".to_string()
            } else {
                format!("Revealed a saved value for {where_site}")
            }
        }
        "session" => format!("Opened a saved session on {where_site}"),
        "code" => format!("Entered a code on {where_site}"),
        "held" => {
            if card {
                format!("Didn’t pay at {where_site}")
            } else {
                format!("Didn’t sign in to {where_site}")
            }
        }
        "asked" => {
            if card {
                format!("Asked to pay {amount_prefix}at {where_site}")
            } else {
                format!("Asked to sign in to {where_site}")
            }
        }
        _ => format!("Submitted a login to {where_site}"),
    }
}

fn source_label(source: &str) -> &'static str {
    // activity-log.ts `sources`.
    match source {
        "chat" => "Chat",
        "task" => "Task",
        "started" => "Task Nod started",
        "schedule" => "Schedule",
        "event" => "App event",
        "check" => "Activity check",
        "resume" => "Continued work",
        _ => "",
    }
}

fn step_kind_label(kind: &str) -> &'static str {
    match kind {
        "model" => "Model",
        "action" => "Action",
        "tool" => "Tool",
        "note" => "Note",
        "reply" => "Reply",
        _ => "",
    }
}

/// Multi-turn steps for the export (generalizes `steps_page`
/// to `turn_ids[]` with command output included). Returns
/// `(step value, zone-formatted time)` grouped in the order
/// `turn_ids` were given.
async fn steps_for_turns(
    pool: &PgPool,
    owner_id: &str,
    turn_ids: &[Uuid],
    output: bool,
    zone: &str,
) -> Result<std::collections::HashMap<Uuid, Vec<(Value, String)>>, sqlx::Error> {
    let mut grouped: std::collections::HashMap<Uuid, Vec<(Value, String)>> =
        std::collections::HashMap::new();
    if turn_ids.is_empty() {
        return Ok(grouped);
    }
    let sql = format!(
        "SELECT s.*, to_char(s.at AT TIME ZONE $4, 'YYYY-MM-DD HH24:MI:SS') AS formatted_at \
         FROM ({}) s ORDER BY array_position($2::uuid[],s.turn_id),s.at,s.id LIMIT $5",
        step_union_sql()
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .bind(owner_id)
        .bind(turn_ids)
        .bind(output)
        .bind(zone)
        .bind(200_000_i64)
        .fetch_all(pool)
        .await?;
    for row in &rows {
        let turn_id: Uuid = row.get("turn_id");
        let formatted: String = row.try_get("formatted_at").unwrap_or_default();
        grouped
            .entry(turn_id)
            .or_default()
            .push((present_step(row), formatted));
    }
    Ok(grouped)
}

#[derive(Debug, Deserialize)]
pub struct ExportQuery {
    pub from: Option<String>,
    pub to: Option<String>,
    pub session: Option<String>,
}

fn parse_iso_date(raw: &str) -> bool {
    raw.len() == 10
        && time::Date::parse(
            raw,
            &time::macros::format_description!("[year]-[month]-[day]"),
        )
        .is_ok()
}

/// `GET /api/trust/export` (activity-log.ts `registerRoutes`):
/// CSV of trust entries with steps and vault activity in the
/// requested range, streamed upstream; built whole here with
/// identical bytes.
pub async fn export_handler(
    State(state): State<AppState>,
    Query(query): Query<ExportQuery>,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;
    let bad =
        || ApiError::new(StatusCode::BAD_REQUEST, "Check the activity range.").into_response();
    if query
        .from
        .as_deref()
        .is_some_and(|from| !parse_iso_date(from))
        || query.to.as_deref().is_some_and(|to| !parse_iso_date(to))
    {
        return bad();
    }
    let session = match &query.session {
        Some(raw) => match Uuid::parse_str(raw) {
            Ok(id) => Some(id),
            Err(_) => return bad(),
        },
        None => None,
    };
    let pool = match state.require_pool() {
        Ok(pool) => pool.clone(),
        Err(error) => return error.into_response(),
    };
    let to_effective = query.to.clone().or_else(|| query.from.clone());
    let bounds: Result<(String, Option<OffsetDateTime>, Option<OffsetDateTime>, String), sqlx::Error> =
        sqlx::query_as(
            "WITH z AS (SELECT COALESCE((SELECT time_zone FROM preferences WHERE owner_id=$1),'UTC') AS zone) \
             SELECT zone, ($2::date::timestamp AT TIME ZONE zone) AS start_at, \
               (($3::date+1)::timestamp AT TIME ZONE zone) AS end_at, \
               to_char(now() AT TIME ZONE zone,'YYYY-MM-DD') AS today FROM z",
        )
        .bind(&state.owner_id)
        .bind(query.from.clone())
        .bind(to_effective)
        .fetch_one(&pool)
        .await;
    let (zone, start, end, today) = match bounds {
        Ok(bounds) => bounds,
        Err(error) => return ApiError::internal("trust_export_bounds", error).into_response(),
    };
    // Entries in the range, newest first (200-row pages).
    let mut entries: Vec<Value> = Vec::new();
    let mut before: Option<(String, Uuid)> = None;
    loop {
        let (rows, cursors) = match select_entries(
            &pool,
            &state.owner_id,
            before.clone(),
            session,
            200,
            start,
            end,
        )
        .await
        {
            Ok(page) => page,
            Err(error) => return ApiError::internal("trust_export_entries", error).into_response(),
        };
        let count = rows.len();
        entries.extend(rows);
        if count < 200 {
            break;
        }
        before = cursors.last().cloned();
        if before.is_none() {
            break;
        }
    }
    // Zone-formatted entry times in one query.
    let entry_ids: Vec<Uuid> = entries
        .iter()
        .filter_map(|entry| {
            entry
                .get("id")
                .and_then(Value::as_str)
                .and_then(|raw| Uuid::parse_str(raw).ok())
        })
        .collect();
    let mut entry_times: std::collections::HashMap<String, String> =
        std::collections::HashMap::new();
    if !entry_ids.is_empty() {
        let rows: Vec<(Uuid, String)> = match sqlx::query_as(
            "SELECT id, to_char(created_at AT TIME ZONE $2,'YYYY-MM-DD HH24:MI:SS') AS formatted \
             FROM turns WHERE owner_id=$1 AND id=ANY($3::uuid[])",
        )
        .bind(&state.owner_id)
        .bind(&zone)
        .bind(&entry_ids)
        .fetch_all(&pool)
        .await
        {
            Ok(rows) => rows,
            Err(error) => return ApiError::internal("trust_export_times", error).into_response(),
        };
        for (id, formatted) in rows {
            entry_times.insert(id.to_string(), formatted);
        }
    }
    let steps = match steps_for_turns(&pool, &state.owner_id, &entry_ids, true, &zone).await {
        Ok(steps) => steps,
        Err(error) => return ApiError::internal("trust_export_steps", error).into_response(),
    };
    // Vault activity in range, ascending; suppressed with a
    // session range (upstream activity-log.ts).
    struct VaultRow {
        at: OffsetDateTime,
        formatted: String,
        action: String,
        origin: String,
        item_kind: Option<String>,
        task: String,
        reason: String,
        amount_minor: Option<i64>,
        currency: Option<String>,
        basis: Option<Value>,
        said: bool,
    }
    let mut vault_rows: Vec<VaultRow> = Vec::new();
    if session.is_none() {
        #[allow(clippy::type_complexity)]
        let rows: Vec<(
            OffsetDateTime,
            String,
            String,
            String,
            Option<String>,
            String,
            String,
            Option<i64>,
            Option<String>,
            Option<Value>,
            bool,
        )> = match sqlx::query_as(
            "SELECT at, to_char(at AT TIME ZONE $4,'YYYY-MM-DD HH24:MI:SS') AS formatted, \
                 action, origin, item_kind, task, reason, amount_minor, currency, basis, \
                 EXISTS(SELECT 1 FROM messages m WHERE a.basis->>'kind' IN ('message','schedule') \
                   AND m.owner_id=$1 AND m.id=(a.basis->>'messageId')::uuid) AS said \
                 FROM vault_activity a WHERE owner_id=$1 \
                   AND ($2::timestamptz IS NULL OR at>=$2) \
                   AND ($3::timestamptz IS NULL OR at<$3) \
                 ORDER BY at ASC, id ASC",
        )
        .bind(&state.owner_id)
        .bind(start)
        .bind(end)
        .bind(&zone)
        .fetch_all(&pool)
        .await
        {
            Ok(rows) => rows,
            Err(error) => return ApiError::internal("trust_export_vault", error).into_response(),
        };
        for (
            at,
            formatted,
            action,
            origin,
            item_kind,
            task,
            reason,
            amount_minor,
            currency,
            basis,
            said,
        ) in rows
        {
            vault_rows.push(VaultRow {
                at,
                formatted,
                action,
                origin,
                item_kind,
                task,
                reason,
                amount_minor,
                currency,
                basis,
                said,
            });
        }
    }
    let empty = String::new();
    let mut out = String::from("\u{feff}");
    out.push_str(&csv_line(&[
        format!("Time ({zone})"),
        "Request".to_string(),
        "Source".to_string(),
        "Kind".to_string(),
        "Step".to_string(),
        "Detail".to_string(),
        "Allowed by".to_string(),
        "Cost (USD)".to_string(),
        "Command".to_string(),
        "Exit code".to_string(),
        "State".to_string(),
        "Output".to_string(),
    ]));
    let mut vault_index = 0usize;
    let vault_line = |row: &VaultRow, out: &mut String| {
        let allowed_by = match reason_of(row.basis.as_ref(), row.said, false) {
            Some(because) => because_text(&because),
            None => vault_reason_text(&row.reason),
        };
        out.push_str(&csv_line(&[
            row.formatted.clone(),
            row.task.clone(),
            "Vault".to_string(),
            "Vault".to_string(),
            vault_activity_title(
                &row.action,
                &row.origin,
                row.item_kind.as_deref(),
                row.amount_minor,
                row.currency.as_deref(),
            ),
            empty.clone(),
            allowed_by,
            empty.clone(),
            empty.clone(),
            empty.clone(),
            empty.clone(),
            empty.clone(),
        ]));
    };
    for entry in &entries {
        let entry_at = entry.get("at").and_then(Value::as_str).and_then(|raw| {
            OffsetDateTime::parse(raw, &time::format_description::well_known::Rfc3339).ok()
        });
        if let Some(at) = entry_at {
            while vault_index < vault_rows.len() && vault_rows[vault_index].at < at {
                vault_line(&vault_rows[vault_index], &mut out);
                vault_index += 1;
            }
        }
        let entry_id = entry
            .get("id")
            .and_then(Value::as_str)
            .and_then(|raw| Uuid::parse_str(raw).ok());
        let formatted_time = entry_id
            .and_then(|id| entry_times.get(&id.to_string()))
            .cloned()
            .unwrap_or_else(|| {
                entry
                    .get("at")
                    .and_then(Value::as_str)
                    .map(|at| at.chars().take(19).collect())
                    .unwrap_or_default()
            });
        let base = [
            entry
                .get("title")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            source_label(entry.get("source").and_then(Value::as_str).unwrap_or("")).to_string(),
        ];
        let error_text = entry
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let entry_steps = entry_id.and_then(|id| steps.get(&id));
        match entry_steps {
            Some(steps_for_entry) if !steps_for_entry.is_empty() => {
                for (step, formatted) in steps_for_entry {
                    let command = step.get("command");
                    let text_field = |key: &str| -> String {
                        command
                            .and_then(|c| c.get(key))
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string()
                    };
                    let exit_code = command
                        .and_then(|c| c.get("exitCode"))
                        .and_then(Value::as_i64)
                        .map(|code| code.to_string())
                        .unwrap_or_default();
                    let failed_suffix = if step.get("failed").and_then(Value::as_bool) == Some(true)
                    {
                        " (failed)"
                    } else {
                        ""
                    };
                    out.push_str(&csv_line(&[
                        formatted.clone(),
                        base[0].clone(),
                        base[1].clone(),
                        step_kind_label(step.get("kind").and_then(Value::as_str).unwrap_or(""))
                            .to_string(),
                        format!(
                            "{}{failed_suffix}",
                            step.get("title").and_then(Value::as_str).unwrap_or("")
                        ),
                        step.get("detail")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string(),
                        step.get("because").map(because_text).unwrap_or_default(),
                        cost_text(step.get("costUsd").and_then(Value::as_f64)),
                        text_field("command"),
                        exit_code,
                        text_field("state"),
                        text_field("output"),
                    ]));
                }
            }
            _ => {
                out.push_str(&csv_line(&[
                    formatted_time.clone(),
                    base[0].clone(),
                    base[1].clone(),
                    empty.clone(),
                    empty.clone(),
                    empty.clone(),
                    empty.clone(),
                    cost_text(entry.get("costUsd").and_then(Value::as_f64)),
                    empty.clone(),
                    empty.clone(),
                    empty.clone(),
                    empty.clone(),
                ]));
            }
        }
        if !error_text.is_empty() {
            out.push_str(&csv_line(&[
                formatted_time,
                base[0].clone(),
                base[1].clone(),
                "Error".to_string(),
                error_text,
                empty.clone(),
                empty.clone(),
                empty.clone(),
                empty.clone(),
                empty.clone(),
                empty.clone(),
                empty.clone(),
            ]));
        }
    }
    while vault_index < vault_rows.len() {
        vault_line(&vault_rows[vault_index], &mut out);
        vault_index += 1;
    }
    let mut response = out.into_bytes().into_response();
    let insert = |name: &'static str, value: String, response: &mut axum::response::Response| {
        if let Ok(value) = axum::http::HeaderValue::from_str(&value) {
            response
                .headers_mut()
                .insert(axum::http::header::HeaderName::from_static(name), value);
        }
    };
    insert(
        "content-type",
        "text/csv; charset=utf-8".to_string(),
        &mut response,
    );
    insert(
        "cache-control",
        "private, no-store".to_string(),
        &mut response,
    );
    insert(
        "x-content-type-options",
        "nosniff".to_string(),
        &mut response,
    );
    insert(
        "content-disposition",
        format!("attachment; filename=\"nod-activity-{today}.csv\""),
        &mut response,
    );
    response
}

pub async fn work_usage_handler(State(state): State<AppState>) -> ApiResult<Value> {
    let pool = state.require_pool()?.clone();
    let thresholds = match &state.models {
        Some(models) => models.pricing_thresholds().await,
        None => Vec::new(),
    };
    let view = work_usage(&pool, &state.owner_id, &thresholds)
        .await
        .map_err(ledger_error)?;
    Ok(AxumJson(view))
}

// ---------------------------------------------------------------------------
// HTTP routes.
// ---------------------------------------------------------------------------

use axum::{
    Json as AxumJson,
    extract::{Path as AxumPath, Query, State},
    http::StatusCode,
};
use serde::Deserialize;

use crate::{ApiError, ApiResult, AppState};

fn ledger_error(error: sqlx::Error) -> ApiError {
    if matches!(error, sqlx::Error::RowNotFound) {
        return ApiError::new(StatusCode::NOT_FOUND, "Workspace command not found.");
    }
    ApiError::internal("ledger_db", error)
}

pub async fn trust_handler(State(state): State<AppState>) -> ApiResult<Value> {
    let pool = state.require_pool()?.clone();
    let view = trust_read(&pool, &state.owner_id)
        .await
        .map_err(ledger_error)?;
    Ok(AxumJson(view))
}

#[derive(Debug, Deserialize)]
pub struct EntriesQuery {
    pub at: Option<String>,
    pub id: Option<String>,
    pub session: Option<String>,
}

pub async fn entries_handler(
    State(state): State<AppState>,
    Query(query): Query<EntriesQuery>,
) -> ApiResult<Value> {
    if query.at.is_some() != query.id.is_some() {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Check the trust entries query.",
        ));
    }
    let before = match (&query.at, &query.id) {
        (Some(at), Some(id)) => Some((
            at.clone(),
            Uuid::parse_str(id).map_err(|_| {
                ApiError::new(StatusCode::BAD_REQUEST, "Check the trust entries query.")
            })?,
        )),
        _ => None,
    };
    let session = match &query.session {
        Some(raw) => Some(Uuid::parse_str(raw).map_err(|_| {
            ApiError::new(StatusCode::BAD_REQUEST, "Check the trust entries query.")
        })?),
        None => None,
    };
    let pool = state.require_pool()?.clone();
    let page = entries_page(&pool, &state.owner_id, before, session)
        .await
        .map_err(ledger_error)?;
    Ok(AxumJson(page))
}

#[derive(Debug, Deserialize)]
pub struct StepsQuery {
    pub offset: Option<String>,
}

pub async fn steps_handler(
    State(state): State<AppState>,
    AxumPath(raw_id): AxumPath<String>,
    Query(query): Query<StepsQuery>,
) -> ApiResult<Value> {
    let id = Uuid::parse_str(&raw_id)
        .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Check the trust steps query."))?;
    let offset: i64 = match &query.offset {
        None => 0,
        Some(raw) => raw
            .parse()
            .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Check the trust steps query."))?,
    };
    if offset < 0 {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Check the trust steps query.",
        ));
    }
    let pool = state.require_pool()?.clone();
    let page = steps_page(&pool, &state.owner_id, id, offset)
        .await
        .map_err(ledger_error)?;
    Ok(AxumJson(page))
}

pub async fn command_handler(
    State(state): State<AppState>,
    AxumPath(raw_id): AxumPath<String>,
) -> ApiResult<Value> {
    let id = Uuid::parse_str(&raw_id)
        .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Check the workspace command id."))?;
    let pool = state.require_pool()?.clone();
    let view = command_view(&pool, &state.owner_id, id)
        .await
        .map_err(ledger_error)?;
    Ok(AxumJson(view))
}

pub async fn set_limit_handler(
    State(state): State<AppState>,
    AxumJson(body): AxumJson<Value>,
) -> ApiResult<Value> {
    let pool = state.require_pool()?.clone();
    let view = set_limits(&pool, &state.owner_id, &body)
        .await
        .map_err(|message| ApiError::new(StatusCode::BAD_REQUEST, &message))?;
    Ok(AxumJson(view))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn preparation_decline_persists_until_it_fits() {
        // f5be4dec + 4a733329: a refused preparation size keeps
        // `reached` true (but not `exhausted`) across reads until
        // the allowance fits it or the decline is cleared; a
        // smaller refusal never shrinks the recorded size.
        let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
        let pool = sqlx::pool::PoolOptions::new()
            .connect(&url)
            .await
            .expect("connect to disposable Postgres");
        let owner = format!("preparation-decline-{}", Uuid::new_v4());
        crate::db::initialize_database(&pool, &owner)
            .await
            .expect("initialize full schema");
        set_limits(&pool, &owner, &json!({ "preparationUsd": 5 }))
            .await
            .expect("set preparation limit");
        let month_start: OffsetDateTime = sqlx::query_scalar(
            "SELECT (date_trunc('month', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC')::timestamptz",
        )
        .fetch_one(&pool)
        .await
        .expect("month start");
        let limit = preparation_limit(&pool, &owner).await.expect("limit");
        assert_eq!(limit["reached"], false, "{limit}");
        assert_eq!(limit["exhausted"], false, "{limit}");

        record_preparation_decline(&pool, &owner, month_start, 6.0)
            .await
            .expect("record decline");
        let limit = preparation_limit(&pool, &owner).await.expect("limit");
        assert_eq!(limit["reached"], true, "{limit}");
        assert_eq!(limit["exhausted"], false, "{limit}");

        record_preparation_decline(&pool, &owner, month_start, 5.5)
            .await
            .expect("record smaller decline");
        let limit = preparation_limit(&pool, &owner).await.expect("limit");
        assert_eq!(limit["reached"], true, "{limit}");

        set_limits(&pool, &owner, &json!({ "preparationUsd": 7 }))
            .await
            .expect("raise preparation limit");
        let limit = preparation_limit(&pool, &owner).await.expect("limit");
        assert_eq!(limit["reached"], false, "{limit}");

        set_limits(&pool, &owner, &json!({ "preparationUsd": 5 }))
            .await
            .expect("lower preparation limit");
        let limit = preparation_limit(&pool, &owner).await.expect("limit");
        assert_eq!(limit["reached"], true, "{limit}");
        clear_preparation_decline(&pool, &owner)
            .await
            .expect("clear decline");
        let limit = preparation_limit(&pool, &owner).await.expect("limit");
        assert_eq!(limit["reached"], false, "{limit}");

        // Reserve seam (prep-ledger): a refusal persists its
        // decline (budget month + refused size) BEFORE the error
        // surfaces, grants no reservation, and writes no usage.
        // The read split then holds `reached` without `exhausted`.
        let refused = try_reserve_preparation(&pool, &owner, Uuid::new_v4(), Some(6.0)).await;
        match refused {
            Err(PreparationReserveError::Declined {
                month,
                maximum_usd,
                limit_usd,
            }) => {
                assert_eq!(month, month_start);
                assert_eq!(maximum_usd, 6.0);
                assert_eq!(limit_usd, 5.0);
            }
            other => panic!("expected Declined, got {other:?}"),
        }
        let decline_row: Option<(OffsetDateTime, f64)> = sqlx::query_as(
            "SELECT month,maximum_usd::float8 FROM preparation_declines WHERE owner_id=$1",
        )
        .bind(&owner)
        .fetch_optional(&pool)
        .await
        .expect("decline row");
        assert_eq!(decline_row, Some((month_start, 6.0)));
        let reservations: i64 =
            sqlx::query_scalar("SELECT count(*) FROM preparation_reservations WHERE owner_id=$1")
                .bind(&owner)
                .fetch_one(&pool)
                .await
                .expect("reservation count");
        assert_eq!(reservations, 0);
        let usage_rows: i64 =
            sqlx::query_scalar("SELECT count(*) FROM model_usage WHERE owner_id=$1")
                .bind(&owner)
                .fetch_one(&pool)
                .await
                .expect("usage count");
        assert_eq!(usage_rows, 0);
        let limit = preparation_limit(&pool, &owner).await.expect("limit");
        assert_eq!(limit["reached"], true, "{limit}");
        assert_eq!(limit["exhausted"], false, "{limit}");
        assert_eq!(limit["reservedUsd"], 0.0, "{limit}");

        // A smaller second refusal through the seam never shrinks
        // the recorded decline.
        let refused = try_reserve_preparation(&pool, &owner, Uuid::new_v4(), Some(5.5)).await;
        match refused {
            Err(PreparationReserveError::Declined { maximum_usd, .. }) => {
                assert_eq!(maximum_usd, 5.5);
            }
            other => panic!("expected Declined, got {other:?}"),
        }
        let decline_row: Option<(OffsetDateTime, f64)> = sqlx::query_as(
            "SELECT month,maximum_usd::float8 FROM preparation_declines WHERE owner_id=$1",
        )
        .bind(&owner)
        .fetch_optional(&pool)
        .await
        .expect("decline row");
        assert_eq!(decline_row, Some((month_start, 6.0)));

        // A fitting smaller reserve succeeds but does not clear
        // the larger decline: check-ins stay reached.
        let fitting = try_reserve_preparation(&pool, &owner, Uuid::new_v4(), Some(4.0))
            .await
            .expect("fitting reserve");
        assert_eq!(fitting.estimate_usd, 4.0);
        assert_eq!(fitting.month, month_start);
        let limit = preparation_limit(&pool, &owner).await.expect("limit");
        assert_eq!(limit["reservedUsd"], 4.0, "{limit}");
        assert_eq!(limit["reached"], true, "{limit}");
        assert_eq!(limit["exhausted"], false, "{limit}");
        sqlx::query("DELETE FROM preparation_reservations WHERE owner_id=$1")
            .bind(&owner)
            .execute(&pool)
            .await
            .expect("cleanup reservations");

        // A reserve at the declined size clears the decline for
        // good: lowering the limit again does not resurrect it.
        set_limits(&pool, &owner, &json!({ "preparationUsd": 7 }))
            .await
            .expect("raise preparation limit");
        try_reserve_preparation(&pool, &owner, Uuid::new_v4(), Some(6.0))
            .await
            .expect("reserve at declined size");
        let decline_row: Option<(OffsetDateTime, f64)> = sqlx::query_as(
            "SELECT month,maximum_usd::float8 FROM preparation_declines WHERE owner_id=$1",
        )
        .bind(&owner)
        .fetch_optional(&pool)
        .await
        .expect("decline row");
        assert_eq!(decline_row, None);
        let limit = preparation_limit(&pool, &owner).await.expect("limit");
        assert_eq!(limit["reached"], false, "{limit}");
        assert_eq!(limit["exhausted"], false, "{limit}");
        sqlx::query("DELETE FROM preparation_reservations WHERE owner_id=$1")
            .bind(&owner)
            .execute(&pool)
            .await
            .expect("cleanup reservations");
        set_limits(&pool, &owner, &json!({ "preparationUsd": 5 }))
            .await
            .expect("lower preparation limit");
        let limit = preparation_limit(&pool, &owner).await.expect("limit");
        assert_eq!(limit["reached"], false, "{limit}");

        // An unpriced or invalid estimate fails closed as
        // InvalidEstimate: no decline, no reservation.
        for estimate in [None, Some(f64::NAN), Some(-1.0)] {
            let refused = try_reserve_preparation(&pool, &owner, Uuid::new_v4(), estimate).await;
            match refused {
                Err(PreparationReserveError::InvalidEstimate) => {}
                other => panic!("expected InvalidEstimate, got {other:?}"),
            }
        }
        let limit = preparation_limit(&pool, &owner).await.expect("limit");
        assert_eq!(limit["reached"], false, "{limit}");
        assert_eq!(limit["exhausted"], false, "{limit}");

        // Spent preparation usage exhausts the allowance: both
        // terms of the split hold.
        record_usage(
            &pool,
            &owner,
            &UsageEvent {
                id: format!("prep-spent-{}", Uuid::new_v4()),
                turn_id: None,
                cost_usd: Some(5.0),
                run_id: None,
                parent_run_id: None,
                session_id: None,
                browser_id: None,
                details: json!({ "preparation": true }),
            },
        )
        .await
        .expect("record spent usage");
        let limit = preparation_limit(&pool, &owner).await.expect("limit");
        assert_eq!(limit["spentUsd"], 5.0, "{limit}");
        assert_eq!(limit["exhausted"], true, "{limit}");
        assert_eq!(limit["reached"], true, "{limit}");
        sqlx::query("DELETE FROM model_usage WHERE owner_id=$1")
            .bind(&owner)
            .execute(&pool)
            .await
            .expect("cleanup usage");

        // The reserved term holds without exhausting, settlement
        // tagged by reservation id drains it, and release removes
        // the covered row.
        set_limits(&pool, &owner, &json!({ "preparationUsd": 7 }))
            .await
            .expect("raise preparation limit");
        let granted = try_reserve_preparation(&pool, &owner, Uuid::new_v4(), Some(6.0))
            .await
            .expect("reserve with headroom");
        let limit = preparation_limit(&pool, &owner).await.expect("limit");
        assert_eq!(limit["reservedUsd"], 6.0, "{limit}");
        assert_eq!(limit["exhausted"], false, "{limit}");
        assert_eq!(limit["reached"], false, "{limit}");
        record_usage(
            &pool,
            &owner,
            &UsageEvent {
                id: format!("prep-settled-{}", Uuid::new_v4()),
                turn_id: None,
                cost_usd: Some(2.0),
                run_id: None,
                parent_run_id: None,
                session_id: None,
                browser_id: None,
                details: json!({
                    "preparation": true,
                    "preparationId": granted.id.to_string(),
                }),
            },
        )
        .await
        .expect("record settled usage");
        let limit = preparation_limit(&pool, &owner).await.expect("limit");
        assert_eq!(limit["spentUsd"], 2.0, "{limit}");
        assert_eq!(limit["reservedUsd"], 4.0, "{limit}");
        assert_eq!(limit["exhausted"], false, "{limit}");
        settle_preparation_reservation(&pool, &owner, &granted, Some(2.0))
            .await
            .expect("settle reservation");
        let limit = preparation_limit(&pool, &owner).await.expect("limit");
        assert_eq!(limit["reservedUsd"], 0.0, "{limit}");
        assert_eq!(limit["spentUsd"], 2.0, "{limit}");
        release_preparation_reservation(&pool, &owner, &granted)
            .await
            .expect("release reservation");
        let reservations: i64 =
            sqlx::query_scalar("SELECT count(*) FROM preparation_reservations WHERE owner_id=$1")
                .bind(&owner)
                .fetch_one(&pool)
                .await
                .expect("reservation count");
        assert_eq!(reservations, 0);
        sqlx::query("DELETE FROM model_usage WHERE owner_id=$1")
            .bind(&owner)
            .execute(&pool)
            .await
            .expect("cleanup usage");
        set_limits(&pool, &owner, &json!({ "preparationUsd": 5 }))
            .await
            .expect("lower preparation limit");

        // Month rollover replaces the decline row, a stale-month
        // decline cannot hold `reached`, and a fitting reserve
        // clears the mismatched-month row.
        record_preparation_decline(&pool, &owner, month_start, 6.0)
            .await
            .expect("record decline");
        let next_month: OffsetDateTime = sqlx::query_scalar(
            "SELECT ((date_trunc('month', now() AT TIME ZONE 'UTC') + interval '1 month') \
             AT TIME ZONE 'UTC')::timestamptz",
        )
        .fetch_one(&pool)
        .await
        .expect("next month");
        record_preparation_decline(&pool, &owner, next_month, 1.0)
            .await
            .expect("record next-month decline");
        let decline_row: Option<(OffsetDateTime, f64)> = sqlx::query_as(
            "SELECT month,maximum_usd::float8 FROM preparation_declines WHERE owner_id=$1",
        )
        .bind(&owner)
        .fetch_optional(&pool)
        .await
        .expect("decline row");
        assert_eq!(decline_row, Some((next_month, 1.0)));
        let limit = preparation_limit(&pool, &owner).await.expect("limit");
        assert_eq!(limit["reached"], false, "{limit}");
        try_reserve_preparation(&pool, &owner, Uuid::new_v4(), Some(1.0))
            .await
            .expect("reserve after rollover");
        let decline_row: Option<(OffsetDateTime, f64)> = sqlx::query_as(
            "SELECT month,maximum_usd::float8 FROM preparation_declines WHERE owner_id=$1",
        )
        .bind(&owner)
        .fetch_optional(&pool)
        .await
        .expect("decline row");
        assert_eq!(decline_row, None);
        sqlx::query("DELETE FROM preparation_reservations WHERE owner_id=$1")
            .bind(&owner)
            .execute(&pool)
            .await
            .expect("cleanup reservations");

        // Committed spend sums open reservations: a second scope
        // that would overflow is refused at its own size.
        try_reserve_preparation(&pool, &owner, Uuid::new_v4(), Some(4.0))
            .await
            .expect("first reserve");
        let refused = try_reserve_preparation(&pool, &owner, Uuid::new_v4(), Some(2.0)).await;
        match refused {
            Err(PreparationReserveError::Declined {
                maximum_usd,
                limit_usd,
                ..
            }) => {
                assert_eq!(maximum_usd, 2.0);
                assert_eq!(limit_usd, 5.0);
            }
            other => panic!("expected Declined, got {other:?}"),
        }
        let limit = preparation_limit(&pool, &owner).await.expect("limit");
        assert_eq!(limit["reservedUsd"], 4.0, "{limit}");
        assert_eq!(limit["exhausted"], false, "{limit}");
        assert_eq!(limit["reached"], true, "{limit}");
        sqlx::query("DELETE FROM preparation_reservations WHERE owner_id=$1")
            .bind(&owner)
            .execute(&pool)
            .await
            .expect("cleanup reservations");
        clear_preparation_decline(&pool, &owner)
            .await
            .expect("clear decline");

        // Boundary (strict fit): an exact-size reserve is
        // granted, stale-month reservations are pruned inside
        // the reserve transaction, and holding the full
        // allowance reads `exhausted` (the `>=` term).
        let prev_month: OffsetDateTime = sqlx::query_scalar(
            "SELECT ((date_trunc('month', now() AT TIME ZONE 'UTC') - interval '1 month') \
             AT TIME ZONE 'UTC')::timestamptz",
        )
        .fetch_one(&pool)
        .await
        .expect("previous month");
        let stale_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO preparation_reservations(owner_id,id,month,maximum_usd) \
             VALUES($1,$2,$3,3.0)",
        )
        .bind(&owner)
        .bind(stale_id)
        .bind(prev_month)
        .execute(&pool)
        .await
        .expect("insert stale reservation");
        try_reserve_preparation(&pool, &owner, Uuid::new_v4(), Some(5.0))
            .await
            .expect("exact-fit reserve");
        let stale_rows: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM preparation_reservations WHERE owner_id=$1 AND id=$2",
        )
        .bind(&owner)
        .bind(stale_id)
        .fetch_one(&pool)
        .await
        .expect("stale count");
        assert_eq!(stale_rows, 0);
        let limit = preparation_limit(&pool, &owner).await.expect("limit");
        assert_eq!(limit["reservedUsd"], 5.0, "{limit}");
        assert_eq!(limit["exhausted"], true, "{limit}");
        assert_eq!(limit["reached"], true, "{limit}");
        sqlx::query("DELETE FROM preparation_reservations WHERE owner_id=$1")
            .bind(&owner)
            .execute(&pool)
            .await
            .expect("cleanup reservations");
        let limit = preparation_limit(&pool, &owner).await.expect("limit");
        assert_eq!(limit["reached"], false, "{limit}");
        assert_eq!(limit["exhausted"], false, "{limit}");
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn db_preparation_reserve_adapter_maps_and_is_idempotent() {
        // prepwire-agent: the ports adapter reserves under its
        // scope id, maps a decline to the ALLOWANCE (`limit_usd`,
        // never the refused estimate), and its handle settles /
        // releases exactly once however often the provider calls.
        let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
        let pool = sqlx::pool::PoolOptions::new()
            .connect(&url)
            .await
            .expect("connect to disposable Postgres");
        let owner = format!("prep-adapter-{}", Uuid::new_v4());
        crate::db::initialize_database(&pool, &owner)
            .await
            .expect("initialize full schema");
        set_limits(&pool, &owner, &json!({ "preparationUsd": 5 }))
            .await
            .expect("set preparation limit");

        let scope_id = Uuid::new_v4();
        let reserve = DbPreparationReserve::new(pool.clone(), owner.clone(), scope_id);

        // Decline: estimate 6.0 against a 5.0 allowance — the port
        // refusal carries maximum_usd = 5.0 (the allowance).
        match reserve.reserve(6.0).await {
            Err(nod_ports::agent::PreparationRefusal::Declined { maximum_usd }) => {
                assert_eq!(maximum_usd, 5.0);
            }
            Err(other) => panic!("expected Declined, got {other:?}"),
            Ok(_) => panic!("expected decline"),
        }
        // Invalid estimate: fail-closed Unavailable.
        match reserve.reserve(f64::NAN).await {
            Err(nod_ports::agent::PreparationRefusal::Unavailable(_)) => {}
            Err(other) => panic!("expected Unavailable, got {other:?}"),
            Ok(_) => panic!("expected refusal"),
        }

        // Grant of 2.0 under the scope id.
        let handle = reserve.reserve(2.0).await.expect("grant");
        assert_eq!(handle.id(), scope_id.to_string());
        let limit = preparation_limit(&pool, &owner).await.expect("limit");
        assert_eq!(limit["reservedUsd"], 2.0, "{limit}");

        // Tagged usage first (ledger ordering), then settle twice:
        // the second settle must not adjust the held maximum again
        // (2.0 + 1.0 - 2.0 = 1.0 once; twice would leave 0.0).
        record_usage(
            &pool,
            &owner,
            &UsageEvent {
                id: format!("prep-adapter-settled-{}", Uuid::new_v4()),
                turn_id: None,
                cost_usd: Some(1.0),
                run_id: None,
                parent_run_id: None,
                session_id: None,
                browser_id: None,
                details: json!({
                    "preparation": true,
                    "preparationId": scope_id.to_string(),
                }),
            },
        )
        .await
        .expect("record tagged usage");
        handle.settle(Some(1.0)).await;
        handle.settle(Some(1.0)).await;
        let held: f64 = sqlx::query_scalar(
            "SELECT maximum_usd::float8 FROM preparation_reservations \
             WHERE owner_id=$1 AND id=$2",
        )
        .bind(&owner)
        .bind(scope_id)
        .fetch_one(&pool)
        .await
        .expect("held maximum");
        assert_eq!(held, 1.0);
        let limit = preparation_limit(&pool, &owner).await.expect("limit");
        assert_eq!(limit["reservedUsd"], 0.0, "{limit}");
        assert_eq!(limit["spentUsd"], 1.0, "{limit}");

        // Release removes the covered row (held 1.0 <= tagged 1.0);
        // a second release is a no-op.
        handle.release().await;
        handle.release().await;
        let reservations: i64 =
            sqlx::query_scalar("SELECT count(*) FROM preparation_reservations WHERE owner_id=$1")
                .bind(&owner)
                .fetch_one(&pool)
                .await
                .expect("reservation count");
        assert_eq!(reservations, 0);
        sqlx::query("DELETE FROM model_usage WHERE owner_id=$1")
            .bind(&owner)
            .execute(&pool)
            .await
            .expect("cleanup usage");
    }

    #[test]
    fn cost_sanitization_matches_upstream() {
        assert_eq!(sanitize_cost(Some(1.5)), Some(1.5));
        assert_eq!(sanitize_cost(Some(0.0)), Some(0.0));
        assert_eq!(sanitize_cost(Some(-1.0)), None);
        assert_eq!(sanitize_cost(Some(f64::NAN)), None);
        assert_eq!(sanitize_cost(Some(f64::INFINITY)), None);
        assert_eq!(sanitize_cost(None), None);
    }

    #[test]
    fn usd_validation_requires_cent_exact_minimum_one() {
        assert_eq!(parse_usd(&json!(1), true).unwrap(), Some(1.0));
        assert_eq!(parse_usd(&json!(1.25), true).unwrap(), Some(1.25));
        assert_eq!(parse_usd(&json!(null), true).unwrap(), None);
        assert!(parse_usd(&json!(null), false).is_err());
        assert!(parse_usd(&json!(0.5), true).is_err());
        assert!(parse_usd(&json!(1.001), true).is_err());
        assert!(parse_usd(&json!("5"), true).is_err());
    }

    #[test]
    fn titles_and_tools_present_like_upstream() {
        assert_eq!(message_title(Some("Hello **world**")), "Hello world");
        assert_eq!(
            message_title(Some("[link](https://x.com) tail")),
            "link tail"
        );
        assert_eq!(
            describe("user", "", Some("Plan my week"), None, None, false),
            ("chat".to_string(), "Plan my week".to_string())
        );
        assert_eq!(
            describe("resume", "confirmation:abc", None, None, None, false),
            (
                "resume".to_string(),
                "Ran an action you approved".to_string()
            )
        );
        assert_eq!(tool_title("read"), "Read a file");
        assert_eq!(tool_title("browser navigate"), "Browser: navigate");
        assert_eq!(tool_title("computer set_value"), "Filled in a field");
        assert_eq!(tool_title("mcp  gmail  send"), "Used gmail");
        assert_eq!(
            recorded_action("NOD_browser", Some("open x")),
            ("Browser: open x".to_string(), None)
        );
    }

    #[test]
    fn because_of_follows_basis_rules() {
        let message = json!({ "kind": "message", "messageId": "m1", "quote": "do it" });
        assert!(reason_of(Some(&message), false, false).is_none());
        let reason = reason_of(Some(&message), true, true).unwrap();
        assert_eq!(reason["kind"], "message");
        assert_eq!(reason["whole"], true);
        let read = json!({ "kind": "read" });
        assert!(reason_of(Some(&read), true, false).is_none());
        let approved = json!({ "kind": "approved" });
        assert_eq!(
            reason_of(Some(&approved), false, false).unwrap()["kind"],
            "approved"
        );
    }

    #[test]
    fn csv_cell_escapes_formulas_and_quotes() {
        assert_eq!(csv_cell("=cmd"), "'=cmd");
        assert_eq!(csv_cell("-x"), "'-x");
        assert_eq!(csv_cell("@x"), "'@x");
        assert_eq!(csv_cell("plain"), "plain");
        assert_eq!(csv_cell("a,b"), "\"a,b\"");
        assert_eq!(csv_cell("say \"hi\""), "\"say \"\"hi\"\"\"");
        assert_eq!(csv_line(&["a".to_string(), "b".to_string()]), "a,b\r\n");
        assert_eq!(cost_text(Some(0.25)), "0.250000");
        assert_eq!(cost_text(None), "");
    }

    #[test]
    fn vault_titles_cover_card_login_held_permission() {
        assert_eq!(
            vault_activity_title(
                "reveal",
                "https://www.bank.example.com",
                Some("login"),
                None,
                None,
            ),
            "Revealed a saved value for bank.example.com"
        );
        assert_eq!(
            vault_activity_title(
                "held",
                "https://shop.example.com",
                Some("login"),
                None,
                None
            ),
            "Didn’t sign in to shop.example.com"
        );
        assert_eq!(
            vault_activity_title("held", "https://shop.example.com", Some("card"), None, None),
            "Didn’t pay at shop.example.com"
        );
        assert_eq!(
            vault_activity_title(
                "card",
                "https://shop.example.com",
                Some("card"),
                Some(1250),
                Some("USD"),
            ),
            "Submitted card for 12.50 USD at shop.example.com"
        );
        assert_eq!(
            vault_activity_title(
                "permission",
                "https://shop.example.com",
                Some("card"),
                None,
                None,
            ),
            "Changed payment permission"
        );
        assert_eq!(vault_reason_text("asked"), "You asked");
        assert_eq!(vault_reason_text("payment"), "You approved");
        assert_eq!(
            because_text(&json!({ "kind": "message", "text": "file it", "whole": true })),
            "You asked for it"
        );
        assert_eq!(
            because_text(&json!({ "kind": "schedule", "text": "weekly" })),
            "Your schedule says “weekly”"
        );
    }
}
