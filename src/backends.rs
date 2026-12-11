// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2026 Andrew Stevens

//! Production storage backends: Postgres (keys, usage, config) and Redis/Valkey
//! (budget counters). These implement the same [`crate::gateway`] traits the
//! in-memory demo backends do, so the request flow is identical.
//!
//! Redis and Valkey are wire-compatible; the `redis` crate talks to either. Use
//! whichever your platform offers (Valkey is typically cheaper on GCP).

use std::sync::Arc;

use async_trait::async_trait;
use redis::aio::ConnectionManager;
use sqlx::{PgPool, Row};
use time::{Date, Month, OffsetDateTime, UtcDateTime};

use crate::budget::{Budget, BudgetDenied, Period, RequestCtx, Reservation, Scope, resolve};
use crate::gateway::{
    BudgetBackend, KeyRecord, KeyStore, KeyStoreError, ReserveError, UsageEvent, UsageSink,
};
use crate::pricing::{ModelPrice, PriceBook};

/// Counter keys expire this many seconds after creation, so stale period
/// buckets do not accumulate. ~40 days covers a monthly period with margin.
const COUNTER_TTL_SECS: i64 = 40 * 24 * 60 * 60;

// ---------------------------------------------------------------------------
// Postgres: key store
// ---------------------------------------------------------------------------

/// Looks up API keys in Postgres by prefix (active keys only).
///
/// `serve` gives this its own small pool with a server-side
/// `statement_timeout` (see [`crate::db::build_key_pool`]), so a flood of
/// lookups cannot starve the ledger or reload of connections, and a stalled
/// lookup is ended by the server rather than left holding a connection.
pub struct PgKeyStore {
    pool: PgPool,
}

impl PgKeyStore {
    #[must_use]
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

#[async_trait]
impl KeyStore for PgKeyStore {
    async fn lookup(&self, prefix: &str) -> Result<Option<KeyRecord>, KeyStoreError> {
        // Every failure is an `Err`, never "no such key": collapsing them would
        // turn an outage into a wave of 401s. Not logged here; the HTTP gate
        // logs store failures through one rate limiter, so an unauthenticated
        // flood during an outage cannot flood the log as well.
        let conn = self.pool.acquire().await.map_err(|e| key_store_error(&e))?;
        let mut conn = CloseIfCancelled {
            conn,
            finished: false,
        };
        let row = sqlx::query(
            "SELECT id, key_hash FROM api_keys WHERE prefix = $1 AND revoked_at IS NULL",
        )
        .bind(prefix)
        .fetch_optional(&mut *conn.conn)
        .await;
        conn.finished = true;
        let row = row.map_err(|e| key_store_error(&e))?;
        let Some(row) = row else {
            return Ok(None);
        };
        // `try_get`, not `get`: a schema that drifted from this query is a
        // store failure (503), not a panic on the request path.
        let id = row
            .try_get::<uuid::Uuid, _>("id")
            .map_err(|e| key_store_error(&e))?;
        let key_hash = row
            .try_get::<String, _>("key_hash")
            .map_err(|e| key_store_error(&e))?;
        Ok(Some(KeyRecord {
            id: id.to_string(),
            key_hash,
        }))
    }
}

/// A key-pool connection that is closed, not returned to the pool, if its query
/// is abandoned.
///
/// The HTTP gate drops a lookup that misses its deadline. Returned to the pool,
/// the connection would first be pinged with no timeout (sqlx 0.8), and on a
/// network path that has gone silent that ping holds a lookup slot until the
/// kernel gives up on the socket. Marked to close instead, sqlx gives up on the
/// close after 5 seconds, and the slot is then free for the next lookup. A query that finished,
/// successfully or not, returns its connection as usual.
struct CloseIfCancelled {
    conn: sqlx::pool::PoolConnection<sqlx::Postgres>,
    finished: bool,
}

impl Drop for CloseIfCancelled {
    fn drop(&mut self) {
        if !self.finished {
            self.conn.close_on_drop();
        }
    }
}

/// Classify a sqlx error into a fixed, loggable kind. The error's own text is
/// not kept: it is not needed to act on the failure, and keeping only fixed
/// strings guarantees nothing from the request reaches the log.
fn key_store_error(e: &sqlx::Error) -> KeyStoreError {
    let kind = match e {
        sqlx::Error::PoolTimedOut => "pool_timed_out",
        sqlx::Error::PoolClosed => "pool_closed",
        sqlx::Error::Io(_) => "io",
        sqlx::Error::Tls(_) => "tls",
        sqlx::Error::Protocol(_) => "protocol",
        sqlx::Error::Database(_) => "database",
        sqlx::Error::ColumnNotFound(_)
        | sqlx::Error::ColumnDecode { .. }
        | sqlx::Error::ColumnIndexOutOfBounds { .. }
        | sqlx::Error::TypeNotFound { .. }
        | sqlx::Error::Decode(_) => "schema",
        _ => "other",
    };
    KeyStoreError {
        kind,
        code: e
            .as_database_error()
            .and_then(|d| d.code())
            .map(|c| c.into_owned()),
    }
}

// ---------------------------------------------------------------------------
// Postgres: usage sink (the spend ledger)
// ---------------------------------------------------------------------------

/// Appends usage events to `usage_events`. Best-effort: a ledger write failure
/// is logged, not surfaced to the client (the budget counter is authoritative
/// on the hot path and is reconciled from this table).
pub struct PgUsageSink {
    pool: PgPool,
}

impl PgUsageSink {
    #[must_use]
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

#[async_trait]
impl UsageSink for PgUsageSink {
    async fn record(&self, event: UsageEvent<'_>) {
        let Ok(api_key_id) = uuid::Uuid::parse_str(event.key_id) else {
            tracing::warn!(
                key_id = event.key_id,
                "usage event with non-UUID key id; skipping"
            );
            return;
        };
        let res = sqlx::query(
            "INSERT INTO usage_events \
             (api_key_id, provider, model, input_tokens, output_tokens, cost_micros, \
              gateway_micros, decision, cache_read_tokens, cache_write_tokens) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
        )
        .bind(api_key_id)
        .bind(event.provider)
        .bind(event.model)
        .bind(i64::try_from(event.usage.input_tokens).unwrap_or(i64::MAX))
        .bind(i64::try_from(event.usage.output_tokens).unwrap_or(i64::MAX))
        .bind(event.cost_micros)
        .bind(event.overhead_micros)
        .bind(event.decision)
        .bind(i64::try_from(event.usage.cache_read_tokens).unwrap_or(i64::MAX))
        .bind(i64::try_from(event.usage.cache_write_tokens).unwrap_or(i64::MAX))
        .execute(&self.pool)
        .await;
        if let Err(e) = res {
            tracing::error!(error = %e, "failed to write usage event");
        }
    }
}

// ---------------------------------------------------------------------------
// Redis/Valkey: budget backend
// ---------------------------------------------------------------------------

/// Enforces budgets with an atomic Redis/Valkey Lua check-and-increment. Holds
/// its own budget config (loaded from Postgres at startup) and computes the same
/// counter keys the in-memory backend uses.
/// Where a lost budget counter is rebuilt from.
///
/// A seam rather than a `PgPool` so the repair path can be exercised without a
/// database. The enforcement mechanism is the part of this system with the least
/// margin for error, and a repair that only runs against real Postgres is a
/// repair nobody tests.
#[async_trait]
pub trait SpendLedger: Send + Sync {
    /// Spend already recorded against `budget` for the period containing `now`.
    ///
    /// # Errors
    /// Returns a message when the spend cannot be determined. The caller must
    /// then refuse the request: admitting it would admit it unenforced.
    async fn spent_micros(&self, budget: &Budget, now: UtcDateTime) -> Result<i64, String>;
}

/// The real one: the Postgres ledger.
pub struct PgSpendLedger {
    pool: PgPool,
}

impl PgSpendLedger {
    #[must_use]
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

#[async_trait]
impl SpendLedger for PgSpendLedger {
    async fn spent_micros(&self, budget: &Budget, now: UtcDateTime) -> Result<i64, String> {
        budget_spent(&self.pool, budget, now)
            .await
            .map_err(|e| e.to_string())
    }
}

pub struct RedisBudgetBackend {
    conn: ConnectionManager,
    budgets: Vec<Budget>,
    /// For repairing a counter that is not there. See [`RESERVE_UNSEEDED`].
    ledger: Arc<dyn SpendLedger>,
    /// Serialises counter repair, so one cache loss produces one round of ledger
    /// queries rather than one per request in flight.
    repair_lock: tokio::sync::Mutex<()>,
}

impl RedisBudgetBackend {
    #[must_use]
    pub fn new(
        conn: ConnectionManager,
        budgets: Vec<Budget>,
        ledger: Arc<dyn SpendLedger>,
    ) -> Self {
        Self {
            conn,
            budgets,
            ledger,
            repair_lock: tokio::sync::Mutex::new(()),
        }
    }

    /// Rebuild the named counters from the ledger, creating only those that are
    /// genuinely absent and stamping each creation with a new generation.
    ///
    /// Only the keys the script reported missing, not every applicable budget: a
    /// `SUM` over a global monthly scope is not a query to run for a counter
    /// that is sitting there.
    async fn seed_keys(&self, keys: &[String], now: UtcDateTime) -> Result<(), String> {
        let script = redis::Script::new(SEED_LUA);
        for b in &self.budgets {
            let key = crate::budget::counter_key(&b.scope, b.period, now);
            if !keys.iter().any(|k| k == &key) {
                continue;
            }
            let spent = self.ledger.spent_micros(b, now).await?;
            let mut c = self.conn.clone();
            let created: redis::RedisResult<i64> = script
                .key(&key)
                .key(generation_key(&key))
                .arg(spent)
                .arg(COUNTER_TTL_SECS)
                .arg(new_generation())
                .invoke_async(&mut c)
                .await;
            match created {
                // 0 means someone else created it first, which is not an event.
                Ok(0) => {}
                Ok(_) => tracing::info!(
                    key = %key,
                    spent_micros = spent,
                    "budget counter was absent; restored from the ledger"
                ),
                Err(e) => {
                    tracing::warn!(error = %e, key = %key, "failed to restore budget counter")
                }
            }
        }
        Ok(())
    }
}

/// First element of [`RESERVE_LUA`]'s reply when a counter key does not exist.
///
/// An absent counter is NOT a counter at zero. It is a counter whose history
/// Valkey has lost, or has never been told: a flush, a failover to a cold
/// replica, an eviction, or simply the first request of a new budget period.
/// `INCRBY` cannot tell those apart, and creates the key at the reserve amount,
/// which silently resets the budget and lets a period's worth of spend through
/// until someone restarts the gateway.
///
/// So the script refuses instead, and the caller loads the period's spend from
/// the ledger and tries once more. The ledger is the system of record; the
/// counter is a fast copy of it. Repairing on absence makes a Valkey flush cost
/// one Postgres query per budget rather than an unenforced period.
const RESERVE_UNSEEDED: i64 = -2;

/// The seed-generation stamp beside a counter key.
///
/// Bumped every time a counter is created from the ledger rather than by
/// ordinary traffic. A reservation records the generation it saw, and a
/// settlement declines if the generation has moved: the counter it is holding a
/// reservation against no longer exists, and the one now under that key already
/// accounts for the ledger without this request in it.
///
/// A separate key rather than a field because the counter is manipulated with
/// INCRBY, and it is passed through KEYS rather than derived inside the script
/// so every key the script touches is declared.
fn generation_key(counter_key: &str) -> String {
    format!("{counter_key}:gen")
}

/// A fresh generation for a counter being created.
///
/// Random, not sequential. A sequence looks like it identifies an incarnation
/// and does not: the stamp lives in the same Valkey as the counter and dies with
/// it, so an `INCR` on the rebuilt key starts again at 1. Since the steady-state
/// generation for any counter is also 1, every rebuild after a flush, a failover
/// to a cold replica, or a TTL expiry would hand back the number a stale
/// reservation is holding, and the settle it was supposed to decline would
/// apply. That is the bug the stamp exists to prevent, reintroduced by the
/// stamp.
///
/// 53 bits because the value round-trips through Lua, where numbers are
/// doubles and anything above 2^53 stops being exact. Never 0: that is reserved
/// for a counter created before this existed, so a reservation carrying no stamp
/// still settles.
fn new_generation() -> i64 {
    use rand::RngCore;
    let raw = rand::thread_rng().next_u64() & ((1 << 53) - 1);
    i64::try_from(raw).unwrap_or(1).max(1)
}

// Reserve: check every hard budget, then increment all applicable counters.
//
// KEYS = [counter_1..counter_n, generation_1..generation_n].
// ARGV = [reserve, ttl, n, limits..., hard_flags...].
//
// Replies:
//   {RESERVE_UNSEEDED, absent_index...}  one or more counters do not exist
//   {failing_index (0-based), spent}     a hard budget would be exceeded
//   {-1, 0, gen_1..gen_n, soft_index...} admitted
const RESERVE_LUA: &str = r"
local reserve = tonumber(ARGV[1])
local ttl = tonumber(ARGV[2])
local n = tonumber(ARGV[3])
local missing = {-2}
for i = 1, n do
  if redis.call('EXISTS', KEYS[i]) == 0 then
    missing[#missing + 1] = i - 1
  end
end
if #missing > 1 then
  return missing
end
for i = 1, n do
  if ARGV[3 + n + i] == '1' then
    local cur = tonumber(redis.call('GET', KEYS[i]) or '0')
    local limit = tonumber(ARGV[3 + i])
    if cur + reserve > limit then
      return {i - 1, cur}
    end
  end
end
local out = {-1, 0}
for i = 1, n do
  redis.call('INCRBY', KEYS[i], reserve)
  if ttl > 0 then
    redis.call('EXPIRE', KEYS[i], ttl)
    redis.call('EXPIRE', KEYS[n + i], ttl)
  end
end
for i = 1, n do
  out[#out + 1] = tonumber(redis.call('GET', KEYS[n + i]) or '0')
end
for i = 1, n do
  if ARGV[3 + n + i] ~= '1' then
    local cur = tonumber(redis.call('GET', KEYS[i]) or '0')
    if cur > tonumber(ARGV[3 + i]) then
      out[#out + 1] = i - 1
    end
  end
end
return out
";

// Settle: apply (actual - reserved) to every counter, flooring at 0.
//
// KEYS = [counter_1..counter_n, generation_1..generation_n].
// ARGV = [delta, n, expected_generation...].
//
// Two ways a counter can decline the delta, and they are different failures.
//
// An ABSENT counter has no reservation to settle. INCRBY would resurrect the key
// holding only this one request's delta, and the next reserve would find it
// present, skip the repair, and under-enforce for the rest of the period.
//
// A counter whose GENERATION has moved was rebuilt from the ledger while this
// request was in flight. The rebuilt figure is the ledger's, and this request is
// not in it, so subtracting a reservation it never held would leave it under the
// truth by the whole reserved amount. Reservations are deliberately generous, so
// that delta is negative for almost every request: this is the common case
// during a cache incident, not an exotic one.
//
// Either way the ledger is still appended, and the next rebuild picks the
// request up from there.
const SETTLE_LUA: &str = r"
local delta = tonumber(ARGV[1])
local n = tonumber(ARGV[2])
for i = 1, n do
  if redis.call('EXISTS', KEYS[i]) == 1 then
    local gen = tonumber(redis.call('GET', KEYS[n + i]) or '0')
    if gen == tonumber(ARGV[2 + i]) then
      local v = redis.call('INCRBY', KEYS[i], delta)
      if v < 0 then redis.call('SET', KEYS[i], 0) end
    end
  end
end
return 1
";

// Create one counter from the ledger, but only if it is genuinely absent, and
// stamp the creation so reservations taken against the previous incarnation can
// be told apart. KEYS = [counter, generation]; ARGV = [spent, ttl, generation].
//
// The stamp is supplied by the caller and random. Deriving it here from what
// Valkey holds cannot work: after a total loss there is nothing to derive it
// from. See `new_generation`.
const SEED_LUA: &str = r"
if redis.call('EXISTS', KEYS[1]) == 1 then
  return 0
end
redis.call('SET', KEYS[1], ARGV[1])
redis.call('SET', KEYS[2], ARGV[3])
if tonumber(ARGV[2]) > 0 then
  redis.call('EXPIRE', KEYS[1], ARGV[2])
  redis.call('EXPIRE', KEYS[2], ARGV[2])
end
return 1
";

#[async_trait]
impl BudgetBackend for RedisBudgetBackend {
    async fn reserve(
        &self,
        ctx: &RequestCtx<'_>,
        reserve_micros: i64,
    ) -> Result<Reservation, ReserveError> {
        let now = UtcDateTime::now();
        let slots = resolve(&self.budgets, ctx, now);
        // Mandatory backstop: no applicable budget means reject, never allow.
        if slots.is_empty() {
            return Err(ReserveError::Denied(BudgetDenied {
                scope: "<none>".to_owned(),
                period: "n/a",
                limit_micros: 0,
                spent_micros: 0,
                cost_micros: reserve_micros,
            }));
        }

        let n = slots.len();
        let script = redis::Script::new(RESERVE_LUA);
        let build = || {
            let mut invocation = script.prepare_invoke();
            for s in &slots {
                invocation.key(&s.counter_key);
            }
            for s in &slots {
                invocation.key(generation_key(&s.counter_key));
            }
            invocation
                .arg(reserve_micros)
                .arg(COUNTER_TTL_SECS)
                .arg(n as i64);
            for s in &slots {
                invocation.arg(s.limit_micros);
            }
            for s in &slots {
                invocation.arg(i32::from(s.hard_stop));
            }
            invocation
        };

        let mut conn = self.conn.clone();
        // A cache failure is a BACKEND error (503), not a budget denial (402),
        // and its detail is never shown to the client.
        let mut result: Vec<i64> = build()
            .invoke_async(&mut conn)
            .await
            .map_err(|e| ReserveError::Backend(e.to_string()))?;

        // One or more counters were missing. Rebuild just those from the ledger
        // and run the script once more.
        //
        // Serialised across the whole backend. A cache loss makes every request
        // in flight discover the same absent counters at the same moment, and
        // without this each of them would run its own `SUM` over the period.
        // That turns a Valkey blip into a Postgres incident, and the connection
        // pool would start timing out before any repair landed. Whoever holds
        // the lock repairs; everyone else re-runs the script when they get it
        // and finds the work already done.
        if result.first().copied() == Some(RESERVE_UNSEEDED) {
            let _repairing = self.repair_lock.lock().await;
            result = build()
                .invoke_async(&mut conn)
                .await
                .map_err(|e| ReserveError::Backend(e.to_string()))?;
            if result.first().copied() == Some(RESERVE_UNSEEDED) {
                let absent: Vec<String> = result
                    .iter()
                    .skip(1)
                    .filter_map(|i| usize::try_from(*i).ok())
                    .filter_map(|i| slots.get(i))
                    .map(|s| s.counter_key.clone())
                    .collect();
                self.seed_keys(&absent, now)
                    .await
                    .map_err(|e| ReserveError::Backend(format!("counter repair failed: {e}")))?;
                result = build()
                    .invoke_async(&mut conn)
                    .await
                    .map_err(|e| ReserveError::Backend(e.to_string()))?;
                // Once. A second failure means something is actively removing
                // keys, and admitting the request would be admitting it
                // unenforced.
                if result.first().copied() == Some(RESERVE_UNSEEDED) {
                    return Err(ReserveError::Backend(
                        "budget counter still absent after repair".to_owned(),
                    ));
                }
            }
        }

        let failing = result.first().copied().unwrap_or(-1);
        if failing >= 0 {
            let spent = result.get(1).copied().unwrap_or(0);
            let slot = &slots[usize::try_from(failing).unwrap_or(0)];
            return Err(ReserveError::Denied(BudgetDenied {
                scope: slot.scope.clone(),
                period: slot.period.as_str(),
                limit_micros: slot.limit_micros,
                spent_micros: spent,
                cost_micros: reserve_micros,
            }));
        }

        // Soft budgets are counted but never refused. Without this they were
        // also silent, so `--hard-stop false` produced a cap that did nothing
        // and said nothing, which is worse than having no cap at all: the
        // operator believes they are being watched.
        // The admitted reply is {-1, 0, gen_1..gen_n, soft_index...}.
        let generations: Vec<i64> = result.iter().skip(2).take(n).copied().collect();

        for idx in result.iter().skip(2 + n) {
            let Ok(i) = usize::try_from(*idx) else {
                continue;
            };
            let Some(slot) = slots.get(i) else { continue };
            tracing::warn!(
                scope = %slot.scope,
                period = slot.period.as_str(),
                limit_micros = slot.limit_micros,
                "soft budget exceeded; the request was NOT refused because this budget \
                 was created with `--hard-stop false`"
            );
        }

        let entries = slots
            .into_iter()
            .map(|s| (s.counter_key, reserve_micros))
            .collect();
        Ok(Reservation::from_entries(entries).with_generations(generations))
    }

    async fn commit(&self, reservation: &Reservation, actual_micros: i64) {
        // Every entry shares the same reserved amount, so the delta is uniform.
        // Settle ALL counters in ONE atomic EVAL (mirrors reserve) so a mid-way
        // failure cannot leave some counters settled and others inflated.
        let entries = reservation.entries();
        let Some((_, reserved)) = entries.first() else {
            return;
        };
        let delta = actual_micros - reserved;
        let n = entries.len();
        // A reservation taken before this field existed, or by a backend that
        // does not stamp, settles against generation 0, which is what an
        // untouched counter reports. Falling back to 0 rather than skipping
        // keeps an upgrade from stranding every reservation in flight across it.
        let generations = reservation.generations();
        let script = redis::Script::new(SETTLE_LUA);
        let mut invocation = script.prepare_invoke();
        for (key, _) in entries {
            invocation.key(key);
        }
        for (key, _) in entries {
            invocation.key(generation_key(key));
        }
        invocation.arg(delta).arg(n as i64);
        for i in 0..n {
            invocation.arg(generations.get(i).copied().unwrap_or(0));
        }
        let mut conn = self.conn.clone();
        let res: redis::RedisResult<i64> = invocation.invoke_async(&mut conn).await;
        if let Err(e) = res {
            tracing::error!(error = %e, "failed to settle budget counters");
        }
    }
}

// ---------------------------------------------------------------------------
// Loaders: budget config and prices from Postgres
// ---------------------------------------------------------------------------

fn scope_from_row(scope_type: &str, scope_id: Option<String>) -> Option<Scope> {
    match scope_type {
        "global" => Some(Scope::Global),
        // Canonical form, so a row written in any accepted form still matches
        // its key. One that is not a UUID at all is kept as it is, where it can
        // never match, and is reported by the unmatchable-budget warning rather
        // than dropped: dropping a budget is a silent fail-open.
        "api_key" => {
            scope_id.map(|id| Scope::ApiKey(crate::budget::canonical_key_id(&id).unwrap_or(id)))
        }
        "provider" => scope_id.map(Scope::Provider),
        "model" => scope_id.map(Scope::Model),
        _ => None,
    }
}

fn period_from_str(p: &str) -> Period {
    match p {
        "daily" => Period::Daily,
        "weekly" => Period::Weekly,
        _ => Period::Monthly,
    }
}

/// Load all budget configs from Postgres.
///
/// # Errors
/// Returns any query error.
pub async fn load_budgets(pool: &PgPool) -> Result<Vec<Budget>, sqlx::Error> {
    let rows =
        sqlx::query("SELECT scope_type, scope_id, period, limit_micros, hard_stop FROM budgets ORDER BY scope_type, scope_id, period")
            .fetch_all(pool)
            .await?;
    let mut budgets = Vec::with_capacity(rows.len());
    for row in rows {
        let scope_type: String = row.get("scope_type");
        let scope_id: Option<String> = row.get("scope_id");
        let Some(scope) = scope_from_row(&scope_type, scope_id) else {
            continue;
        };
        budgets.push(Budget {
            scope,
            period: period_from_str(&row.get::<String, _>("period")),
            limit_micros: row.get::<i64, _>("limit_micros"),
            hard_stop: row.get::<bool, _>("hard_stop"),
        });
    }
    // Two rows can now name one key (one canonical, one not, written before
    // migration 0011 or outside the CLI). Both would reserve against the same
    // counter, so merge them to the stricter budget and say so.
    let (budgets, merged) = crate::budget::merge_duplicate_budgets(budgets);
    for m in &merged {
        tracing::warn!(
            budget = %m,
            "two budgets name the same scope and period; enforcing the stricter one. \
             Remove the duplicate row"
        );
    }
    Ok(budgets)
}

/// Load the currently-effective prices into a [`PriceBook`].
///
/// # Errors
/// Returns any query error.
pub async fn load_prices(
    pool: &PgPool,
    fallback: crate::pricing::CacheRateFallback,
    long_context: crate::pricing::LongContextTier,
) -> Result<PriceBook, sqlx::Error> {
    let rows = sqlx::query(
        "SELECT provider, model, input_per_1m_micros, output_per_1m_micros, \
                cache_read_per_1m_micros, cache_write_per_1m_micros, \
                long_context_threshold_tokens, long_context_input_permille, \
                long_context_output_permille \
         FROM model_prices WHERE effective_to IS NULL",
    )
    .fetch_all(pool)
    .await?;
    let prices: Vec<ModelPrice> = rows
        .into_iter()
        .map(|row| {
            // NULL cache rates resolve to a conservative multiple of the input
            // rate rather than to zero, so a model priced before cache rates
            // existed can never meter cache tokens as free.
            ModelPrice::new(
                row.get::<String, _>("provider"),
                row.get::<String, _>("model"),
                row.get::<i64, _>("input_per_1m_micros"),
                row.get::<i64, _>("output_per_1m_micros"),
            )
            .with_cache_rates(
                row.get::<Option<i64>, _>("cache_read_per_1m_micros"),
                row.get::<Option<i64>, _>("cache_write_per_1m_micros"),
                fallback,
            )
            // Per-model tier where set, deployment default otherwise, resolved
            // per field so a model can take just the threshold or just the
            // multiples.
            .with_long_context_row(
                row.get::<Option<i64>, _>("long_context_threshold_tokens"),
                row.get::<Option<i32>, _>("long_context_input_permille"),
                row.get::<Option<i32>, _>("long_context_output_permille"),
                long_context,
            )
        })
        .collect();
    // One warning per reload naming the models being over-charged on purpose,
    // so an operator sees it here rather than in a variance review later.
    let unpriced: Vec<String> = prices
        .iter()
        .filter(|p| p.cache_rates_are_fallback)
        .map(|p| format!("{}/{}", p.provider, p.model))
        .collect();
    if !unpriced.is_empty() {
        tracing::warn!(
            models = %unpriced.join(", "),
            "no cache rates configured; charging cache tokens at a conservative \
             multiple of the input rate, which OVER-charges cache reads. Set real \
             rates with `admin price set --cache-read-per-1m/--cache-write-per-1m`"
        );
    }
    // A resolved tier mixes per-model columns with the deployment default, so
    // the combination is never seen by a database CHECK and boot validation only
    // saw the default. Validate what each model actually ended up with.
    for p in &prices {
        if let Err(e) = p.long_context.validate() {
            return Err(sqlx::Error::Protocol(format!(
                "model {}/{} resolves to an invalid long-context tier: {e}",
                p.provider, p.model
            )));
        }
    }
    // Surface tiers that are set but inert: multiples configured against a zero
    // threshold do nothing AND suppress the under-charge warning, so a long
    // request on that model bills flat with no signal at all.
    let inert: Vec<String> = prices
        .iter()
        .filter(|p| {
            // Only when the ROW set an uplift of its own. A model deliberately
            // disabled with `--long-context-threshold 0` inherits the deployment
            // multiples and resolves to exactly this shape, and warning about it
            // on every reload (every 15s by default) would drown the signal this
            // warning exists to carry.
            //
            // The resolved multiples are checked as well as the flag: the flag
            // says the row asked for an uplift, and this says one survived
            // resolution. They agree today, and if a future change to
            // `resolve_row` makes them disagree, the quiet direction is the one
            // that does not invent a warning.
            p.long_context_uplift_from_row
                && p.long_context.threshold_tokens == 0
                && (p.long_context.multiple_permille > 1_000
                    || p.long_context.output_multiple_permille > 1_000)
        })
        .map(|p| format!("{}/{}", p.provider, p.model))
        .collect();
    if !inert.is_empty() {
        tracing::warn!(
            models = %inert.join(", "),
            "long-context multiples are set but the threshold is 0, so they do \
             nothing and no under-charge warning will fire. Set \
             `admin price set --long-context-threshold`"
        );
    }
    Ok(PriceBook::from_prices(prices))
}

/// The `[start, end)` window of `period` containing `now`, in UTC.
///
/// Each bound is a UTC midnight. `end` is the first day of the next period,
/// computed as a calendar date rather than by adding seconds. `time`'s dates
/// end at 9999-12-31, so the start of the next period cannot always be named,
/// and this panics: from 9999-12-31 for a daily period, from 9999-12-27 (the
/// last Monday) for a weekly one, and from 9999-12-01 for a monthly one. A
/// real clock never gets that far.
fn period_window(period: Period, now: UtcDateTime) -> (UtcDateTime, UtcDateTime) {
    let at_midnight = |d: Date| d.midnight().as_utc();
    let next_day = |d: Date| d.next_day().expect("the clock is before 9999-12-31");
    let d = now.date();
    match period {
        Period::Daily => (at_midnight(d), at_midnight(next_day(d))),
        Period::Weekly => {
            let back = i64::from(d.weekday().number_days_from_monday());
            let start = d - time::Duration::days(back);
            (
                at_midnight(start),
                at_midnight(start + time::Duration::days(7)),
            )
        }
        Period::Monthly => {
            let first = d.replace_day(1).expect("day 1 exists in every month");
            let (ny, nm) = match d.month() {
                Month::December => (d.year() + 1, Month::January),
                m => (d.year(), m.next()),
            };
            let next =
                Date::from_calendar_date(ny, nm, 1).expect("the clock is before December 9999");
            (at_midnight(first), at_midnight(next))
        }
    }
}

/// Current-period spend for one budget, summed from the durable ledger. Counts
/// every charged row (`cost_micros > 0`), not just `allowed`, so a billed error
/// still counts against the budget. Shared by the reconciler, the reserve path's
/// counter repair, and the read-only admin endpoints, so all three compute spend
/// identically.
///
/// # Errors
/// Returns the Postgres query error. Callers on the request path must refuse the
/// request rather than treating an unknown figure as zero.
pub async fn budget_spent(
    pool: &PgPool,
    budget: &Budget,
    now: UtcDateTime,
) -> Result<i64, sqlx::Error> {
    // sqlx 0.8 encodes `OffsetDateTime`, not `UtcDateTime`. Both bounds are
    // UTC, so the conversion only changes the type.
    let (start, end) = period_window(budget.period, now);
    let (start, end) = (OffsetDateTime::from(start), OffsetDateTime::from(end));
    let base = "SELECT COALESCE(SUM(cost_micros), 0)::bigint FROM usage_events \
                WHERE cost_micros > 0 AND started_at >= $1 AND started_at < $2";
    let spent = match &budget.scope {
        Scope::Global => {
            sqlx::query_scalar::<_, i64>(base)
                .bind(start)
                .bind(end)
                .fetch_one(pool)
                .await?
        }
        Scope::ApiKey(id) => {
            let Ok(uid) = uuid::Uuid::parse_str(id) else {
                return Ok(0);
            };
            sqlx::query_scalar::<_, i64>(&format!("{base} AND api_key_id = $3"))
                .bind(start)
                .bind(end)
                .bind(uid)
                .fetch_one(pool)
                .await?
        }
        Scope::Provider(p) => {
            sqlx::query_scalar::<_, i64>(&format!("{base} AND provider = $3"))
                .bind(start)
                .bind(end)
                .bind(p)
                .fetch_one(pool)
                .await?
        }
        Scope::Model(pm) => {
            let Some((prov, model)) = pm.split_once(':') else {
                return Ok(0);
            };
            sqlx::query_scalar::<_, i64>(&format!("{base} AND provider = $3 AND model = $4"))
                .bind(start)
                .bind(end)
                .bind(prov)
                .bind(model)
                .fetch_one(pool)
                .await?
        }
    };
    Ok(spent)
}

/// Run usage-ledger partition maintenance: create the current month's partition
/// and the two after it, and drop any partition older than `window` (a zero window keeps
/// everything). Delegates to the `tollgate_usage_maintain` SQL function so the
/// partition logic lives with the schema.
pub async fn run_usage_maintenance(
    pool: &PgPool,
    window: std::time::Duration,
) -> Result<(), sqlx::Error> {
    let secs = i64::try_from(window.as_secs()).unwrap_or(i64::MAX);
    sqlx::query("SELECT tollgate_usage_maintain($1 * interval '1 second')")
        .bind(secs)
        .execute(pool)
        .await?;
    Ok(())
}

/// Seed Redis/Valkey counters for budgets whose current-period counter key does
/// not yet exist, from the durable ledger. Used on hot-reload so a budget added
/// at runtime enforces against spend already incurred this period rather than
/// starting at zero.
///
/// Existing counters are never touched: the write goes through [`SEED_LUA`],
/// which re-checks existence inside the script, so a counter that live traffic
/// created while the ledger was being queried survives. The reserve path repairs
/// a missing counter with the same script, so this is no longer the only writer
/// of an absent key and the old EXISTS-then-SET could have reset a counter
/// created in that window. Going through the script also means this path stamps
/// a generation, which a counter creation must always do.
pub async fn seed_missing_counters(
    pool: &PgPool,
    conn: &ConnectionManager,
    budgets: &[Budget],
) -> Result<usize, sqlx::Error> {
    let now = UtcDateTime::now();
    let mut seeded = 0usize;
    for b in budgets {
        let key = crate::budget::counter_key(&b.scope, b.period, now);
        let mut c = conn.clone();
        // On any Redis error, assume the key exists (skip): never overwrite a
        // live counter, which could reset spend and permit overspend.
        let exists: bool = redis::cmd("EXISTS")
            .arg(&key)
            .query_async(&mut c)
            .await
            .unwrap_or(true);
        if exists {
            continue;
        }
        let spent = budget_spent(pool, b, now).await?;
        let mut c2 = conn.clone();
        // The same script the reserve path repairs with, so this door into
        // counter creation stamps a new generation too. Without the stamp, a
        // counter lost and then recreated here would look to a settlement like
        // the counter it reserved against, and that settlement would subtract a
        // reservation the new counter never held.
        //
        // The script re-checks existence, so traffic that created the counter
        // while the ledger was being queried keeps it.
        let res: redis::RedisResult<i64> = redis::Script::new(SEED_LUA)
            .key(&key)
            .key(generation_key(&key))
            .arg(spent)
            .arg(COUNTER_TTL_SECS)
            .arg(new_generation())
            .invoke_async(&mut c2)
            .await;
        match res {
            Ok(_) => seeded += 1,
            Err(e) => {
                tracing::warn!(error = %e, key = %key, "failed to seed new budget counter");
            }
        }
    }
    Ok(seeded)
}

/// Rebuild every budget's current-period counter from the Postgres
/// `usage_events` ledger, at startup.
///
/// The boot half of the durability story. The reserve path repairs a counter it
/// finds missing during a request; this one runs once before traffic and raises
/// every counter to at least what the ledger says, catching spend that happened
/// while this process was down.
///
/// Raising only, never lowering: a best-effort ledger write can be lost after
/// its counter was already incremented, so the counter can legitimately sit
/// ahead of the ledger, and setting it back down would permit overspend for the
/// rest of the period.
///
/// # Errors
/// Returns the Postgres query error. Individual Valkey write failures are logged
/// per budget and do not fail the whole pass.
pub async fn reconcile_counters(
    pool: &PgPool,
    conn: &ConnectionManager,
    budgets: &[Budget],
) -> Result<usize, sqlx::Error> {
    let now = UtcDateTime::now();
    let mut restored = 0usize;
    for b in budgets {
        let spent = budget_spent(pool, b, now).await?;

        let key = crate::budget::counter_key(&b.scope, b.period, now);
        let mut c = conn.clone();
        // Never LOWER a live counter. A best-effort ledger write can be lost after
        // the counter was already incremented, leaving Redis ahead of the ledger;
        // setting the counter down to the ledger sum would then permit overspend
        // for the rest of the period. Reconcile up to max(current, ledger) so the
        // counter is only ever raised.
        //
        // This instance's own traffic has not started, but another instance's
        // has: on Cloud Run several serve at once, so a reserve landing between
        // this GET and its SET is lost. The window is one round trip and the
        // loss is bounded by what fits in it, so this is a known gap rather than
        // a solved problem. The absent-counter branch below does not have it,
        // because that path is a single script.
        let current: Option<i64> = match redis::cmd("GET").arg(&key).query_async(&mut c).await {
            Ok(v) => v,
            Err(e) => {
                // Do NOT default to 0 on a read error: that could lower a live
                // counter and permit overspend. Skip this key and retry next boot.
                tracing::warn!(error = %e, key = %key, "reconcile: counter read failed; skipping");
                continue;
            }
        };
        // An ABSENT counter is a creation, and creations carry a generation
        // stamp so a settlement can tell one incarnation of a counter from the
        // next. Raising an EXISTING counter is not: nothing about it has been
        // forgotten, so reservations against it are still valid.
        if current.is_none() {
            let mut c3 = conn.clone();
            let seeded: redis::RedisResult<i64> = redis::Script::new(SEED_LUA)
                .key(&key)
                .key(generation_key(&key))
                .arg(spent)
                .arg(COUNTER_TTL_SECS)
                .arg(new_generation())
                .invoke_async(&mut c3)
                .await;
            match seeded {
                Ok(_) => restored += 1,
                Err(e) => {
                    tracing::error!(error = %e, key = %key, "failed to reconcile budget counter");
                }
            }
            continue;
        }
        let value = spent.max(current.unwrap_or(0));
        // The generation's TTL is refreshed alongside the counter's. If it
        // expired first, a reservation in flight would settle against a missing
        // stamp, read 0, mismatch, and be declined: a settle silently dropped
        // for a counter that was never lost. A no-op when the stamp is absent.
        let res: redis::RedisResult<()> = redis::pipe()
            .set(&key, value)
            .ignore()
            .expire(&key, COUNTER_TTL_SECS)
            .ignore()
            .expire(generation_key(&key), COUNTER_TTL_SECS)
            .ignore()
            .query_async(&mut c)
            .await;
        if let Err(e) = res {
            tracing::error!(error = %e, key = %key, "failed to reconcile budget counter");
        } else {
            restored += 1;
        }
    }
    Ok(restored)
}

/// Two keys that a Valkey cluster places in different hash slots (6922 and
/// 11113), used by the boot probe in [`connect_valkey`].
const PROBE_KEYS: [&str; 2] = ["tollgate:probe:a", "tollgate:probe:b"];

/// Why `serve` stops when its Valkey server answers like a cluster.
pub const CLUSTER_MODE_REFUSAL: &str = "Valkey at TOLLGATE_REDIS__URL runs in \
     cluster mode: it refused a script that touches two keys (CROSSSLOT), or gave \
     another reply only a cluster sends (CLUSTERDOWN, TRYAGAIN). Tollgate's budget \
     scripts touch several keys at once and need a server with cluster mode \
     disabled. On Memorystore for Valkey, create the instance with cluster mode \
     disabled (the Terraform module does).";

/// True for the replies only a server in cluster mode gives: keys in different
/// slots (CROSSSLOT), slots not served (CLUSTERDOWN), or a slot being moved
/// (TRYAGAIN).
fn is_cluster_reply(e: &redis::RedisError) -> bool {
    use redis::{ErrorKind, ServerErrorKind};
    matches!(
        e.kind(),
        ErrorKind::Server(
            ServerErrorKind::CrossSlot | ServerErrorKind::ClusterDown | ServerErrorKind::TryAgain
        )
    )
}

/// How long the startup check keeps retrying while Valkey reports a temporary
/// state, and how often. Cloud Run's startup probe in the Terraform module
/// allows about 31 s, so this leaves room for the rest of startup.
const PROBE_RETRY_FOR: std::time::Duration = std::time::Duration::from_secs(15);
const PROBE_RETRY_EVERY: std::time::Duration = std::time::Duration::from_millis(500);

/// True while a server is briefly unable to run scripts: it is loading its
/// data (LOADING), running a long script (BUSY, or no answer in time, since a
/// busy server stays silent until its busy threshold), or it is a replica that
/// has lost its primary (MASTERDOWN). The startup check waits these out; any
/// other error stops it at once.
fn is_transient(e: &redis::RedisError) -> bool {
    use redis::{ErrorKind, ServerErrorKind};
    matches!(
        e.kind(),
        ErrorKind::Server(ServerErrorKind::BusyLoading | ServerErrorKind::MasterDown)
    ) || e.code() == Some("BUSY")
        || e.is_timeout()
}

/// Connects to Valkey and checks that it runs a script touching two keys, as
/// every budget script does.
///
/// A server in cluster mode refuses such scripts with CROSSSLOT, so without
/// this check the gateway would start and then answer every budgeted request
/// with 503. The probe is sent the way the budget scripts are (`EVALSHA`, with
/// `SCRIPT LOAD` the first time), so it needs the same commands, plus key
/// access to `tollgate:probe:*`. It writes no keys; it adds one entry to the
/// script cache.
///
/// This detects cluster mode only. It does not prove the server accepts
/// writes: a read-only replica passes it.
///
/// While the server reports a temporary state (see [`is_transient`]) the check
/// waits 500 ms and tries again, for about 15 s, then gives up.
///
/// # Errors
/// Fails if the connection fails, if the server refuses the probe because it
/// runs in cluster mode ([`CLUSTER_MODE_REFUSAL`]), if a temporary state lasts
/// longer than the retry window, or if the probe fails for any other reason.
/// The URL is never included, since it can carry a password.
pub async fn connect_valkey(client: redis::Client) -> anyhow::Result<ConnectionManager> {
    use anyhow::Context as _;

    let mut conn = ConnectionManager::new(client)
        .await
        .context("connecting to Redis")?;
    check_runs_multi_key_scripts(&mut conn, PROBE_RETRY_FOR).await?;
    Ok(conn)
}

/// The startup check itself, with the retry window as a parameter so tests can
/// shorten it.
async fn check_runs_multi_key_scripts(
    conn: &mut ConnectionManager,
    retry_for: std::time::Duration,
) -> anyhow::Result<()> {
    use anyhow::Context as _;

    let deadline = tokio::time::Instant::now() + retry_for;
    loop {
        let probe: redis::RedisResult<i64> = redis::Script::new("return 1")
            .key(PROBE_KEYS[0])
            .key(PROBE_KEYS[1])
            .invoke_async(conn)
            .await;
        match probe {
            Ok(1) => return Ok(()),
            Ok(other) => anyhow::bail!(
                "Valkey answered {other} to a script that returns 1; check TOLLGATE_REDIS__URL"
            ),
            Err(e) if is_cluster_reply(&e) => anyhow::bail!(CLUSTER_MODE_REFUSAL),
            Err(e) if is_transient(&e) && tokio::time::Instant::now() < deadline => {
                tracing::warn!(error = %e, "Valkey is not ready to run scripts yet; retrying");
                tokio::time::sleep(PROBE_RETRY_EVERY).await;
            }
            Err(e) => {
                return Err(anyhow::Error::new(e))
                    .context("checking that Valkey runs scripts touching several keys");
            }
        }
    }
}

/// Enforcement tests against a REAL Valkey/Redis.
///
/// These exist because the ordinary unit suite uses an in-memory budget backend
/// and therefore never executes RESERVE_LUA or SETTLE_LUA at all. A green
/// `cargo test` proves nothing about the enforcement mechanism, which makes it
/// useless as a gate on a `redis` crate upgrade. These run the real scripts
/// through the real client.
///
/// Ignored by default because they need a server. Run them with:
///
/// ```text
/// docker compose -f compose/docker-compose.yaml up -d valkey
/// TOLLGATE_TEST_REDIS_URL=redis://127.0.0.1:23379 cargo test --lib redis_live -- --ignored --test-threads=1
/// ```
///
/// Run the whole file on the CURRENT redis version and again on the candidate,
/// and compare. A behavioural difference is a finding to explain before merge.
///
/// The `startup_check_*` tests change `busy-reply-threshold`, block the server
/// for a few seconds and add then delete an ACL user, so do not point them at
/// a server anything else is using.
#[cfg(test)]
mod redis_live_tests {
    use super::*;
    use crate::budget::{Period, Scope};

    fn url() -> Option<String> {
        std::env::var("TOLLGATE_TEST_REDIS_URL").ok()
    }

    /// A ledger that has recorded nothing.
    ///
    /// These tests delete their counters to start clean, and a deleted counter
    /// now sends the reserve path to the ledger to rebuild it. With this, it
    /// rebuilds to zero, which is what a fresh test period should be, and the
    /// tests keep measuring the Lua rather than Postgres.
    struct ZeroLedger;

    #[async_trait]
    impl SpendLedger for ZeroLedger {
        async fn spent_micros(&self, _b: &Budget, _now: UtcDateTime) -> Result<i64, String> {
            Ok(0)
        }
    }

    async fn backend(budgets: Vec<Budget>) -> (RedisBudgetBackend, ConnectionManager) {
        let url = url().expect("TOLLGATE_TEST_REDIS_URL must be set for these tests");
        let client = redis::Client::open(url).expect("redis url parses");
        let conn = ConnectionManager::new(client)
            .await
            .expect("valkey reachable");
        (
            RedisBudgetBackend::new(conn.clone(), budgets, Arc::new(ZeroLedger)),
            conn,
        )
    }

    fn global(limit: i64, hard: bool) -> Budget {
        Budget {
            scope: Scope::Global,
            period: Period::Monthly,
            limit_micros: limit,
            hard_stop: hard,
        }
    }

    fn key_budget(id: &str, limit: i64, hard: bool) -> Budget {
        Budget {
            scope: Scope::ApiKey(id.to_owned()),
            period: Period::Monthly,
            limit_micros: limit,
            hard_stop: hard,
        }
    }

    fn ctx(key_id: &str) -> RequestCtx<'_> {
        RequestCtx {
            key_id,
            provider: "mock",
            model: "m",
        }
    }

    /// Wipe only this test's keys so a shared server is not clobbered.
    async fn reset(conn: &mut ConnectionManager, pattern: &str) {
        let keys: Vec<String> = redis::cmd("KEYS")
            .arg(pattern)
            .query_async(conn)
            .await
            .unwrap_or_default();
        for k in keys {
            let _: i64 = redis::cmd("DEL")
                .arg(&k)
                .query_async(conn)
                .await
                .unwrap_or(0);
        }
    }

    async fn counter(conn: &mut ConnectionManager, key: &str) -> i64 {
        redis::cmd("GET")
            .arg(key)
            .query_async::<Option<i64>>(conn)
            .await
            .expect("GET works")
            .unwrap_or(0)
    }

    #[tokio::test]
    #[ignore = "needs a live Valkey; see module docs"]
    async fn reserve_increments_every_applicable_counter() {
        let id = "live-a";
        let (be, mut conn) =
            backend(vec![global(1_000_000, true), key_budget(id, 500_000, true)]).await;
        reset(&mut conn, "*live-a*").await;
        reset(&mut conn, "tollgate:*global*").await;

        let res = be.reserve(&ctx(id), 1_000).await.expect("within budget");
        for (key, reserved) in res.entries() {
            assert_eq!(*reserved, 1_000);
            assert_eq!(counter(&mut conn, key).await, 1_000, "counter {key}");
            // The generation stamp must expire WITH its counter. If SEED_LUA
            // ever stopped setting that TTL, a stamp could outlive its counter
            // by up to the full window and start declining valid settles.
            let gen_ttl: i64 = redis::cmd("TTL")
                .arg(generation_key(key))
                .query_async(&mut conn)
                .await
                .expect("TTL works");
            assert!(gen_ttl > 0, "generation stamp for {key} has no expiry");
            // TTL must be set, or a counter outlives its period forever.
            let ttl: i64 = redis::cmd("TTL")
                .arg(key)
                .query_async(&mut conn)
                .await
                .unwrap();
            assert!(ttl > 0, "counter {key} has no TTL");
        }
    }

    /// A ledger holding one fixed figure, to stand for spend already recorded.
    struct FixedLedger(i64);

    #[async_trait]
    impl SpendLedger for FixedLedger {
        async fn spent_micros(&self, _b: &Budget, _now: UtcDateTime) -> Result<i64, String> {
            Ok(self.0)
        }
    }

    /// A ledger that cannot answer.
    struct BrokenLedger;

    #[async_trait]
    impl SpendLedger for BrokenLedger {
        async fn spent_micros(&self, _b: &Budget, _now: UtcDateTime) -> Result<i64, String> {
            Err("ledger unavailable".to_owned())
        }
    }

    #[tokio::test]
    #[ignore = "needs a live Valkey; see module docs"]
    async fn a_flushed_counter_is_rebuilt_from_the_ledger_not_reset_to_zero() {
        // The failure this prevents: Valkey loses a counter (FLUSHALL, a
        // failover to a cold replica, an eviction), INCRBY recreates it at the
        // reserve amount, and the budget silently starts the period again. A
        // month of spend goes through unenforced with nothing logged.
        let id = "live-flush";
        let budgets = vec![key_budget(id, 100_000, true)];
        let url = url().expect("TOLLGATE_TEST_REDIS_URL must be set for these tests");
        let client = redis::Client::open(url).expect("redis url parses");
        let mut conn = ConnectionManager::new(client)
            .await
            .expect("valkey reachable");
        reset(&mut conn, "*live-flush*").await;

        // The ledger says this budget has already spent 99,000 of its 100,000
        // this period. Valkey knows nothing: its counter is gone.
        let be = RedisBudgetBackend::new(conn.clone(), budgets, Arc::new(FixedLedger(99_000)));

        // A 5,000 reserve must be DENIED, because 99,000 + 5,000 is over. Before
        // the repair this was admitted: the counter did not exist, so it read as
        // zero and 5,000 fitted easily.
        let err = be
            .reserve(&ctx(id), 5_000)
            .await
            .expect_err("must be denied against the ledger's spend");
        match err {
            ReserveError::Denied(d) => {
                assert_eq!(d.spent_micros, 99_000, "denial must cite the rebuilt spend");
            }
            other => panic!("expected Denied, got {other:?}"),
        }

        // And the counter is now present at the ledger's figure, so the next
        // request does not pay for the repair again.
        let key = crate::budget::counter_key(
            &Scope::ApiKey(id.to_owned()),
            Period::Monthly,
            UtcDateTime::now(),
        );
        assert_eq!(counter(&mut conn, &key).await, 99_000);

        // A reserve that DOES fit is admitted and increments from the rebuilt
        // figure, not from zero.
        be.reserve(&ctx(id), 500).await.expect("500 still fits");
        assert_eq!(counter(&mut conn, &key).await, 99_500);
    }

    #[tokio::test]
    #[ignore = "needs a live Valkey; see module docs"]
    async fn a_counter_that_cannot_be_rebuilt_refuses_the_request() {
        // Fail closed. If the counter is gone AND the ledger cannot say what was
        // spent, there is no number to enforce against, and admitting the
        // request would admit it unenforced. A 503 is the honest answer.
        let id = "live-noledger";
        let budgets = vec![key_budget(id, 100_000, true)];
        let url = url().expect("TOLLGATE_TEST_REDIS_URL must be set for these tests");
        let client = redis::Client::open(url).expect("redis url parses");
        let mut conn = ConnectionManager::new(client)
            .await
            .expect("valkey reachable");
        reset(&mut conn, "*live-noledger*").await;

        let be = RedisBudgetBackend::new(conn.clone(), budgets, Arc::new(BrokenLedger));
        let err = be.reserve(&ctx(id), 1).await.expect_err("must refuse");
        match err {
            ReserveError::Backend(m) => assert!(
                m.contains("counter repair failed"),
                "unexpected message: {m}"
            ),
            other => panic!("expected Backend, got {other:?}"),
        }
    }

    #[tokio::test]
    #[ignore = "needs a live Valkey; see module docs"]
    async fn a_settle_from_before_a_rebuild_does_not_drag_the_counter_down() {
        // The hole the absent-key check alone left open. Skipping a settle only
        // while the counter is MISSING is not enough: once another request has
        // rebuilt it, the key is present again, and a settle still in flight
        // from before the loss subtracts a reservation the new counter never
        // held. Reserves are deliberately generous, so that delta is negative
        // for almost every request, and the counter ends up under the truth by
        // the whole reserved amount until the next restart.
        let id = "live-gen";
        let budgets = vec![key_budget(id, 10_000_000, true)];
        let url = url().expect("TOLLGATE_TEST_REDIS_URL must be set for these tests");
        let client = redis::Client::open(url).expect("redis url parses");
        let mut conn = ConnectionManager::new(client)
            .await
            .expect("valkey reachable");
        reset(&mut conn, "*live-gen*").await;

        // The ledger says 40,000 has been spent this period.
        let be = RedisBudgetBackend::new(conn.clone(), budgets, Arc::new(FixedLedger(40_000)));
        let key = crate::budget::counter_key(
            &Scope::ApiKey(id.to_owned()),
            Period::Monthly,
            UtcDateTime::now(),
        );

        // Request A reserves 30,000 against the rebuilt counter: 40k + 30k.
        let a = be.reserve(&ctx(id), 30_000).await.expect("A fits");
        assert_eq!(counter(&mut conn, &key).await, 70_000);

        // The cache loses the counter while A is still in flight. BOTH keys go:
        // a flush, an eviction, or a failover to a cold replica does not
        // politely leave the generation stamp behind, and an earlier version of
        // this test deleted only the counter, which is why it passed against a
        // stamp that could not actually tell two incarnations apart.
        let _: i64 = redis::cmd("DEL")
            .arg(&key)
            .arg(generation_key(&key))
            .query_async(&mut conn)
            .await
            .expect("DEL works");

        // Request B arrives, finds it absent, and rebuilds it from the ledger.
        let b = be.reserve(&ctx(id), 5_000).await.expect("B fits");
        assert_eq!(
            counter(&mut conn, &key).await,
            45_000,
            "rebuilt to the ledger figure plus B's reservation"
        );

        // A now settles, cheaply: delta is 1,000 - 30,000 = -29,000. The
        // counter it reserved against is gone, so this must do nothing.
        be.commit(&a, 1_000).await;
        assert_eq!(
            counter(&mut conn, &key).await,
            45_000,
            "a settle from before the rebuild must not touch the new counter"
        );

        // B, which reserved against the CURRENT counter, settles normally.
        be.commit(&b, 2_000).await;
        assert_eq!(counter(&mut conn, &key).await, 42_000);
    }

    #[tokio::test]
    #[ignore = "needs a live Valkey; see module docs"]
    async fn settling_against_a_vanished_counter_does_not_resurrect_it() {
        // If the counter disappears between reserve and settle, the delta has
        // nothing to apply to. INCRBY would recreate the key holding just this
        // one request's delta, and the next reserve would find it present, skip
        // the repair, and under-enforce for the rest of the period.
        let id = "live-vanish";
        let budgets = vec![key_budget(id, 100_000, true)];
        let (be, mut conn) = backend(budgets).await;
        reset(&mut conn, "*live-vanish*").await;

        let res = be.reserve(&ctx(id), 10_000).await.expect("fits");
        for (key, _) in res.entries() {
            let _: i64 = redis::cmd("DEL")
                .arg(key)
                .query_async(&mut conn)
                .await
                .expect("DEL works");
        }
        be.commit(&res, 1_000).await;

        for (key, _) in res.entries() {
            let exists: bool = redis::cmd("EXISTS")
                .arg(key)
                .query_async(&mut conn)
                .await
                .expect("EXISTS works");
            assert!(!exists, "settle must not recreate {key}");
        }
    }

    #[tokio::test]
    #[ignore = "needs a live Valkey; see module docs"]
    async fn denial_is_atomic_and_touches_nothing() {
        // The second (per-key) budget is the one that cannot fit. RESERVE_LUA
        // must check ALL budgets before incrementing ANY, or a denied request
        // leaves the global counter inflated and slowly starves the deployment.
        let id = "live-b";
        let (be, mut conn) =
            backend(vec![global(1_000_000, true), key_budget(id, 100, true)]).await;
        reset(&mut conn, "*live-b*").await;
        reset(&mut conn, "tollgate:*global*").await;

        let before: Vec<i64> = {
            let probe = be.reserve(&ctx(id), 1).await.expect("tiny reserve fits");
            be.commit(&probe, 1).await;
            let mut v = Vec::new();
            for (key, _) in probe.entries() {
                v.push(counter(&mut conn, key).await);
            }
            v
        };

        let err = be
            .reserve(&ctx(id), 10_000)
            .await
            .expect_err("must be denied");
        match err {
            ReserveError::Denied(_) => {}
            other => panic!("expected Denied, got {other:?}"),
        }

        let probe = be
            .reserve(&ctx(id), 1)
            .await
            .expect("tiny reserve still fits");
        for (i, (key, _)) in probe.entries().iter().enumerate() {
            let now = counter(&mut conn, key).await;
            assert_eq!(
                now,
                before[i] + 1,
                "denied reserve must not have moved {key}"
            );
        }
    }

    #[tokio::test]
    #[ignore = "needs a live Valkey; see module docs"]
    async fn settle_applies_the_delta_exactly_once() {
        let id = "live-c";
        let (be, mut conn) = backend(vec![
            global(10_000_000, true),
            key_budget(id, 10_000_000, true),
        ])
        .await;
        reset(&mut conn, "*live-c*").await;
        reset(&mut conn, "tollgate:*global*").await;

        let res = be.reserve(&ctx(id), 100).await.expect("fits");
        be.commit(&res, 40).await;
        for (key, _) in res.entries() {
            assert_eq!(
                counter(&mut conn, key).await,
                40,
                "counter {key} after settle"
            );
        }
    }

    #[tokio::test]
    #[ignore = "needs a live Valkey; see module docs"]
    async fn settle_floors_at_zero_and_never_goes_negative() {
        // A counter knocked DOWN mid-flight, by a manual correction or a
        // partial restore, must not be driven negative by the settle delta, or
        // the next period starts with free budget.
        //
        // The counter is lowered rather than deleted, and its generation stamp
        // is left alone. Deleting it would make this test pass without the floor
        // existing at all: settle now skips an absent counter, and the `counter`
        // helper reads a missing key as 0, so the assertion would hold whatever
        // the floor did. Pinning a guard requires reaching the guard.
        let id = "live-d";
        let (be, mut conn) = backend(vec![
            global(10_000_000, true),
            key_budget(id, 10_000_000, true),
        ])
        .await;
        reset(&mut conn, "*live-d*").await;
        reset(&mut conn, "tollgate:*global*").await;

        let res = be.reserve(&ctx(id), 1_000).await.expect("fits");
        for (key, _) in res.entries() {
            let _: () = redis::cmd("SET")
                .arg(key)
                .arg(100)
                .arg("KEEPTTL")
                .query_async(&mut conn)
                .await
                .expect("SET works");
        }
        // Settling at zero cost applies a delta of -1000 to a counter holding
        // 100. Without the floor it lands at -900.
        be.commit(&res, 0).await;
        for (key, _) in res.entries() {
            assert_eq!(counter(&mut conn, key).await, 0, "counter {key} floored");
        }
    }

    #[tokio::test]
    #[ignore = "needs a live Valkey; see module docs"]
    async fn concurrent_reserves_admit_exactly_the_budgeted_number() {
        // THE atomicity test. 50 concurrent reserves of R against a hard cap of
        // 10R must admit exactly 10. Any interleaving that reads a stale counter
        // admits more, which is overspend. This is what proves EVAL atomicity
        // still holds end to end through whatever client version is in the build.
        let id = "live-e";
        const R: i64 = 1_000;
        const ALLOWED: i64 = 10;
        let (be, mut conn) = backend(vec![
            global(100_000_000, true),
            key_budget(id, R * ALLOWED, true),
        ])
        .await;
        reset(&mut conn, "*live-e*").await;
        reset(&mut conn, "tollgate:*global*").await;

        let be = std::sync::Arc::new(be);
        let mut set = tokio::task::JoinSet::new();
        for _ in 0..50 {
            let be = be.clone();
            set.spawn(async move { be.reserve(&ctx("live-e"), R).await.is_ok() });
        }
        let mut admitted = 0;
        while let Some(r) = set.join_next().await {
            if r.expect("task did not panic") {
                admitted += 1;
            }
        }
        assert_eq!(
            admitted, ALLOWED,
            "exactly {ALLOWED} reserves may be admitted"
        );
    }

    #[tokio::test]
    #[ignore = "needs a live Valkey; see module docs"]
    async fn script_survives_a_script_flush() {
        // Script::invoke_async uses EVALSHA and must fall back to EVAL on
        // NOSCRIPT. If that fallback ever regresses, every request starts
        // failing the moment the server's script cache is cleared, which
        // happens on failover and restart.
        let id = "live-f";
        let (be, mut conn) = backend(vec![
            global(10_000_000, true),
            key_budget(id, 10_000_000, true),
        ])
        .await;
        reset(&mut conn, "*live-f*").await;
        reset(&mut conn, "tollgate:*global*").await;

        be.reserve(&ctx(id), 10).await.expect("first reserve");
        let _: String = redis::cmd("SCRIPT")
            .arg("FLUSH")
            .query_async(&mut conn)
            .await
            .expect("script flush");
        be.reserve(&ctx(id), 10)
            .await
            .expect("reserve must survive a script cache flush");
    }

    /// Settle is NOT idempotent: SETTLE_LUA applies `INCRBY delta` with a
    /// negative delta, so running it twice for one reservation lowers the
    /// counter BELOW true spend and hands out free budget. Nothing in the
    /// script or the schema prevents a replay; the only thing that does is the
    /// client never sending the command twice.
    ///
    /// This test is the one that actually gates a client upgrade. It kills the
    /// connection underneath an in-flight settle and asserts the counter is
    /// either fully settled or not settled at all, never settled twice.
    #[tokio::test]
    #[ignore = "needs a live Valkey; see module docs"]
    async fn settle_is_never_applied_twice_across_a_connection_kill() {
        let id = "live-g";
        let (be, mut conn) = backend(vec![
            global(10_000_000, true),
            key_budget(id, 10_000_000, true),
        ])
        .await;
        reset(&mut conn, "*live-g*").await;
        reset(&mut conn, "tollgate:*global*").await;

        // How many rounds lost the settle entirely, reported so it is visible
        // that the reconnect path was really exercised rather than the test
        // passing because nothing ever happened.
        let mut lost = 0;
        for round in 0..25 {
            let res = be.reserve(&ctx(id), 1_000).await.expect("fits");
            let keys: Vec<String> = res.entries().iter().map(|(k, _)| k.clone()).collect();
            let before: Vec<i64> = {
                let mut v = Vec::new();
                for k in &keys {
                    v.push(counter(&mut conn, k).await);
                }
                v
            };

            // Kill every client connection FIRST, then settle. This forces the
            // manager down its reconnect path deterministically on every round.
            //
            // Racing the kill against an in-flight settle does not work: tokio's
            // sleep granularity is around a millisecond while a local settle
            // completes in microseconds, so the kill always lands after the
            // command has already completed and the test passes without ever
            // exercising anything. Killing first is both deterministic and the
            // case the client's retry behaviour actually governs.
            let mut killer = conn.clone();
            let _: redis::RedisResult<i64> = redis::cmd("CLIENT")
                .arg("KILL")
                .arg("TYPE")
                .arg("normal")
                .query_async(&mut killer)
                .await;
            be.commit(&res, 400).await;

            // Reserved 1000, settling to 400 means a delta of -600. The counter
            // must have moved by 0 (settle lost) or exactly -600 (settle
            // applied). -1200 means it was applied twice.
            for (i, k) in keys.iter().enumerate() {
                let now = counter(&mut conn, k).await;
                let moved = now - before[i];
                assert!(
                    moved == 0 || moved == -600,
                    "round {round}: counter {k} moved by {moved}; expected 0 or -600. \
                     -1200 means the settle was REPLAYED, which lowers counters below \
                     true spend and permits overspend"
                );
                if i == 0 && moved == 0 {
                    lost += 1;
                }
            }
        }
        // Reported, not asserted. Every round forced a reconnect by construction,
        // so the replay path was exercised regardless of the split. A settle
        // LOST after a kill is safe (counters stay inflated, spend is
        // over-counted, never under). A settle applied TWICE is the failure the
        // per-round assertion above catches.
        eprintln!(
            "settle-after-kill: {lost}/25 rounds lost the settle, {}/25 applied it once",
            25 - lost
        );
    }

    #[tokio::test]
    #[ignore = "needs a live Valkey; see module docs"]
    async fn reserve_is_never_applied_twice_across_a_connection_kill() {
        // Mirror of the settle case. A replayed reserve inflates counters, which
        // is the safe direction but still wrong, and it indicates the client
        // replays commands, which would make the settle case unsafe too.
        let id = "live-h";
        let (be, mut conn) = backend(vec![
            global(100_000_000, true),
            key_budget(id, 100_000_000, true),
        ])
        .await;
        reset(&mut conn, "*live-h*").await;
        reset(&mut conn, "tollgate:*global*").await;

        for round in 0..25 {
            let mut killer = conn.clone();
            let probe_key = {
                let r = be.reserve(&ctx(id), 1).await.expect("probe");
                be.commit(&r, 1).await;
                r.entries()[0].0.clone()
            };
            let before = counter(&mut conn, &probe_key).await;

            // Kill first, then reserve, for the same reason as the settle case.
            let _: redis::RedisResult<i64> = redis::cmd("CLIENT")
                .arg("KILL")
                .arg("TYPE")
                .arg("normal")
                .query_async(&mut killer)
                .await;
            if let Ok(r) = be.reserve(&ctx(id), 1_000).await {
                be.commit(&r, 1_000).await;
            }
            let moved = counter(&mut conn, &probe_key).await - before;
            assert!(
                moved == 0 || moved == 1_000,
                "round {round}: counter moved by {moved}; 2000 means the reserve was REPLAYED"
            );
        }
    }

    /// The boot probe accepts a server with cluster mode disabled. Control for
    /// `redis_cluster_mode_live_tests::cluster_mode_server_is_refused`.
    #[tokio::test]
    #[ignore = "needs a live Valkey; see module docs"]
    async fn standalone_server_passes_the_probe() {
        let url = url().expect("TOLLGATE_TEST_REDIS_URL must be set for these tests");
        let client = redis::Client::open(url).expect("redis url parses");
        connect_valkey(client)
            .await
            .expect("a server with cluster mode disabled passes the probe");
    }

    /// Keeps the server busy for about `millis`: sets its busy threshold to
    /// `threshold_ms` (it stays silent to other clients until then, and answers
    /// BUSY after), runs a script that loops forever and writes nothing (so it
    /// can be killed), and sends SCRIPT KILL after `millis` until it lands. A
    /// script cannot time itself, since TIME is fixed for the whole script.
    /// Returns the killer task and the previous threshold, which the caller
    /// restores.
    async fn hold_server_busy(
        threshold_ms: u64,
        millis: u64,
    ) -> (tokio::task::JoinHandle<()>, String) {
        let url = url().expect("TOLLGATE_TEST_REDIS_URL must be set for these tests");
        let client = redis::Client::open(url).expect("redis url parses");
        let mut admin = client
            .get_multiplexed_async_connection()
            .await
            .expect("valkey reachable");
        let old: Vec<String> = redis::cmd("CONFIG")
            .arg("GET")
            .arg("busy-reply-threshold")
            .query_async(&mut admin)
            .await
            .expect("CONFIG GET works");
        let () = redis::cmd("CONFIG")
            .arg("SET")
            .arg("busy-reply-threshold")
            .arg(threshold_ms)
            .query_async(&mut admin)
            .await
            .expect("CONFIG SET works");
        let mut busy = client
            .get_multiplexed_async_connection()
            .await
            .expect("valkey reachable");
        // The reply never comes back in time and is not needed.
        tokio::spawn(async move {
            let _: redis::RedisResult<i64> = redis::cmd("EVAL")
                .arg("while true do end")
                .arg(0)
                .query_async(&mut busy)
                .await;
        });
        let killer = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(millis)).await;
            // Until the threshold passes the server does not answer, so a
            // SCRIPT KILL can time out; keep sending it until it lands, or
            // the script is already gone (NOTBUSY).
            for _ in 0..100 {
                let r: redis::RedisResult<()> = redis::cmd("SCRIPT")
                    .arg("KILL")
                    .query_async(&mut admin)
                    .await;
                match r {
                    Ok(()) => return,
                    Err(e) if e.code() == Some("NOTBUSY") => return,
                    Err(_) => tokio::time::sleep(std::time::Duration::from_millis(200)).await,
                }
            }
            panic!("SCRIPT KILL never landed; kill the script by hand");
        });
        // Let the script start before the caller probes.
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        (killer, old[1].clone())
    }

    /// SCRIPT KILL is acknowledged a moment before the script stops, so the
    /// server can still answer BUSY here; keep trying until it does not.
    async fn restore_busy_threshold(old: &str) {
        let url = url().expect("TOLLGATE_TEST_REDIS_URL must be set for these tests");
        let client = redis::Client::open(url).expect("redis url parses");
        let mut admin = client
            .get_multiplexed_async_connection()
            .await
            .expect("valkey reachable");
        for _ in 0..50 {
            let r: redis::RedisResult<()> = redis::cmd("CONFIG")
                .arg("SET")
                .arg("busy-reply-threshold")
                .arg(old)
                .query_async(&mut admin)
                .await;
            match r {
                Ok(()) => return,
                Err(e) if e.code() == Some("BUSY") => {
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
                Err(e) => panic!("restoring busy-reply-threshold failed: {e}"),
            }
        }
        panic!("server still busy; restore busy-reply-threshold to {old} by hand");
    }

    /// A server busy for a moment is waited out, not treated as a failure.
    #[tokio::test]
    #[ignore = "needs a live Valkey; see module docs"]
    async fn startup_check_waits_out_a_busy_server() {
        let (_, mut conn) = backend(vec![]).await;
        let (killer, old) = hold_server_busy(100, 2_000).await;
        let started = std::time::Instant::now();
        let result =
            check_runs_multi_key_scripts(&mut conn, std::time::Duration::from_secs(10)).await;
        let waited = started.elapsed();
        killer.await.expect("SCRIPT KILL task ends");
        restore_busy_threshold(&old).await;
        result.expect("the check passes once the server is free");
        assert!(
            waited >= std::time::Duration::from_millis(1_000),
            "the check passed after {waited:?}, while the server was still busy"
        );
    }

    /// With a realistic busy threshold the server first says nothing, so the
    /// client times out, then answers BUSY. Both are waited out.
    #[tokio::test]
    #[ignore = "needs a live Valkey; see module docs"]
    async fn startup_check_waits_out_a_server_that_is_silent_then_busy() {
        let (_, mut conn) = backend(vec![]).await;
        let (killer, old) = hold_server_busy(1_500, 3_000).await;
        let started = std::time::Instant::now();
        let result =
            check_runs_multi_key_scripts(&mut conn, std::time::Duration::from_secs(10)).await;
        let waited = started.elapsed();
        killer.await.expect("SCRIPT KILL task ends");
        restore_busy_threshold(&old).await;
        result.expect("the check passes once the server is free");
        assert!(
            waited >= std::time::Duration::from_millis(2_000),
            "the check passed after {waited:?}, while the server was still busy"
        );
    }

    /// Control for the tests above: a busy state that outlasts the retry window
    /// fails the check with the server's BUSY reply.
    #[tokio::test]
    #[ignore = "needs a live Valkey; see module docs"]
    async fn startup_check_gives_up_when_the_server_stays_busy() {
        let (_, mut conn) = backend(vec![]).await;
        let (killer, old) = hold_server_busy(100, 3_000).await;
        let result =
            check_runs_multi_key_scripts(&mut conn, std::time::Duration::from_secs(1)).await;
        killer.await.expect("SCRIPT KILL task ends");
        restore_busy_threshold(&old).await;
        let err = result.expect_err("a server busy past the window must fail the check");
        assert!(
            format!("{err:#}").contains("BUSY"),
            "unexpected error: {err:#}"
        );
    }

    /// A lasting error is not retried: a user without access to the probe keys
    /// fails the check at once, well inside the retry window.
    #[tokio::test]
    #[ignore = "needs a live Valkey; see module docs"]
    async fn startup_check_does_not_retry_a_lasting_error() {
        const USER: &str = "tollgate-test-noprobe";
        let (_, mut admin) = backend(vec![]).await;
        let () = redis::cmd("ACL")
            .arg("SETUSER")
            .arg(USER)
            .arg("reset")
            .arg("on")
            .arg(">tollgate-test-noprobe-pw")
            .arg("~tollgate:global*")
            .arg("+@all")
            .arg("-@dangerous")
            .query_async(&mut admin)
            .await
            .expect("ACL SETUSER works");
        let (_, mut conn) = backend(vec![]).await;
        let auth: redis::RedisResult<()> = redis::cmd("AUTH")
            .arg(USER)
            .arg("tollgate-test-noprobe-pw")
            .query_async(&mut conn)
            .await;
        if let Err(e) = auth {
            let _: redis::RedisResult<i64> = redis::cmd("ACL")
                .arg("DELUSER")
                .arg(USER)
                .query_async(&mut admin)
                .await;
            panic!("AUTH as the restricted user failed: {e}");
        }
        let started = std::time::Instant::now();
        let result =
            check_runs_multi_key_scripts(&mut conn, std::time::Duration::from_secs(10)).await;
        let waited = started.elapsed();
        let _: i64 = redis::cmd("ACL")
            .arg("DELUSER")
            .arg(USER)
            .query_async(&mut admin)
            .await
            .expect("ACL DELUSER works");
        let err = result.expect_err("a user without access to the probe keys must fail");
        assert!(
            format!("{err:#}").contains("NoPerm"),
            "unexpected error: {err:#}"
        );
        assert!(
            waited < std::time::Duration::from_secs(1),
            "a lasting error was retried for {waited:?}"
        );
    }
}

/// Tests against a REAL Valkey running in cluster mode.
///
/// Ignored by default because they need a server. Start a one-node cluster
/// and run them with:
///
/// ```text
/// docker run -d --name valkey-cluster -p 127.0.0.1:23380:23380 valkey/valkey:8-alpine \
///     valkey-server --port 23380 --cluster-enabled yes
/// docker exec valkey-cluster valkey-cli -p 23380 CLUSTER ADDSLOTSRANGE 0 16383
/// TOLLGATE_TEST_REDIS_CLUSTER_URL=redis://127.0.0.1:23380 cargo test --lib redis_cluster_mode_live -- --ignored --test-threads=1
/// ```
///
/// Wait for `CLUSTER INFO` to show `cluster_state:ok` before running them.
#[cfg(test)]
mod redis_cluster_mode_live_tests {
    use super::*;
    use crate::budget::{Period, Scope};

    fn client() -> redis::Client {
        let url = std::env::var("TOLLGATE_TEST_REDIS_CLUSTER_URL")
            .expect("TOLLGATE_TEST_REDIS_CLUSTER_URL must be set for these tests");
        redis::Client::open(url).expect("redis url parses")
    }

    struct ZeroLedger;

    #[async_trait]
    impl SpendLedger for ZeroLedger {
        async fn spent_micros(&self, _b: &Budget, _now: UtcDateTime) -> Result<i64, String> {
            Ok(0)
        }
    }

    /// The startup check that `serve` runs refuses a server in cluster mode,
    /// naming the cause.
    #[tokio::test]
    #[ignore = "needs a live Valkey in cluster mode; see module docs"]
    async fn cluster_mode_server_is_refused() {
        let err = connect_valkey(client())
            .await
            .expect_err("a server in cluster mode must be refused");
        assert_eq!(err.to_string(), CLUSTER_MODE_REFUSAL);
    }

    /// Control for the test above: the same server really does refuse the
    /// reserve script for a request that matches two budgets, so the refusal
    /// is not tested against a server that would have worked.
    #[tokio::test]
    #[ignore = "needs a live Valkey in cluster mode; see module docs"]
    async fn cluster_mode_server_refuses_the_reserve_script() {
        let conn = ConnectionManager::new(client())
            .await
            .expect("valkey reachable");
        let budgets = vec![
            Budget {
                scope: Scope::Global,
                period: Period::Monthly,
                limit_micros: 1_000_000,
                hard_stop: true,
            },
            Budget {
                scope: Scope::ApiKey("cluster-a".to_owned()),
                period: Period::Monthly,
                limit_micros: 500_000,
                hard_stop: true,
            },
        ];
        let be = RedisBudgetBackend::new(conn, budgets, Arc::new(ZeroLedger));
        let ctx = RequestCtx {
            key_id: "cluster-a",
            provider: "mock",
            model: "m",
        };
        match be.reserve(&ctx, 1_000).await {
            Err(ReserveError::Backend(msg)) => {
                assert!(msg.contains("CrossSlot"), "unexpected backend error: {msg}");
            }
            Err(other) => panic!("expected a CrossSlot backend error, got {other:?}"),
            Ok(_) => panic!("a cluster-mode server ran a script across two slots"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cluster_only_replies_are_recognised() {
        for kind in [
            redis::ErrorKind::Server(redis::ServerErrorKind::CrossSlot),
            redis::ErrorKind::Server(redis::ServerErrorKind::ClusterDown),
            redis::ErrorKind::Server(redis::ServerErrorKind::TryAgain),
        ] {
            let e = redis::RedisError::from((kind, "cluster reply"));
            assert!(is_cluster_reply(&e), "{kind:?}");
        }
    }

    #[test]
    fn other_valkey_errors_are_not_taken_for_cluster_mode() {
        for kind in [
            redis::ErrorKind::Server(redis::ServerErrorKind::NoPerm),
            redis::ErrorKind::Server(redis::ServerErrorKind::BusyLoading),
            redis::ErrorKind::Server(redis::ServerErrorKind::MasterDown),
            redis::ErrorKind::Io,
            redis::ErrorKind::AuthenticationFailed,
        ] {
            let e = redis::RedisError::from((kind, "refused"));
            assert!(!is_cluster_reply(&e), "{kind:?}");
        }
    }

    #[test]
    fn temporary_server_states_are_retried() {
        for kind in [
            redis::ErrorKind::Server(redis::ServerErrorKind::BusyLoading),
            redis::ErrorKind::Server(redis::ServerErrorKind::MasterDown),
        ] {
            let e = redis::RedisError::from((kind, "not now"));
            assert!(is_transient(&e), "{kind:?}");
        }
        let timed_out = redis::RedisError::from(std::io::Error::from(std::io::ErrorKind::TimedOut));
        assert!(is_transient(&timed_out));
    }

    #[test]
    fn lasting_errors_are_not_retried() {
        for kind in [
            redis::ErrorKind::Server(redis::ServerErrorKind::CrossSlot),
            redis::ErrorKind::Server(redis::ServerErrorKind::ClusterDown),
            redis::ErrorKind::Server(redis::ServerErrorKind::TryAgain),
            redis::ErrorKind::Server(redis::ServerErrorKind::NoPerm),
            redis::ErrorKind::Server(redis::ServerErrorKind::ReadOnly),
            redis::ErrorKind::Server(redis::ServerErrorKind::ResponseError),
            redis::ErrorKind::Io,
            redis::ErrorKind::AuthenticationFailed,
        ] {
            let e = redis::RedisError::from((kind, "refused"));
            assert!(!is_transient(&e), "{kind:?}");
        }
    }

    #[test]
    fn probe_keys_are_distinct() {
        // The probe proves nothing if both keys are the same key.
        assert_ne!(PROBE_KEYS[0], PROBE_KEYS[1]);
    }

    fn at(y: i32, m: u8, d: u8, h: u8) -> UtcDateTime {
        at_ns(y, m, d, h, 0, 0, 0)
    }

    fn at_ns(y: i32, m: u8, d: u8, h: u8, mi: u8, s: u8, ns: u32) -> UtcDateTime {
        Date::from_calendar_date(y, Month::try_from(m).unwrap(), d)
            .unwrap()
            .with_hms_nano(h, mi, s, ns)
            .unwrap()
            .as_utc()
    }

    /// The ledger window behind every budget figure: UTC midnights, ISO weeks
    /// from Monday, calendar months. Expected bounds are written out by hand.
    #[test]
    fn period_windows_are_utc_calendar_periods() {
        let cases = [
            // Exact midnight starts a new day; one nanosecond before it does not.
            (
                Period::Daily,
                at_ns(2026, 12, 1, 0, 0, 0, 0),
                at(2026, 12, 1, 0),
                at(2026, 12, 2, 0),
            ),
            (
                Period::Daily,
                at_ns(2026, 11, 30, 23, 59, 59, 999_999_999),
                at(2026, 11, 30, 0),
                at(2026, 12, 1, 0),
            ),
            (
                Period::Monthly,
                at_ns(2026, 12, 31, 23, 59, 59, 999_999_999),
                at(2026, 12, 1, 0),
                at(2027, 1, 1, 0),
            ),
            (
                Period::Monthly,
                at_ns(2027, 1, 1, 0, 0, 0, 0),
                at(2027, 1, 1, 0),
                at(2027, 2, 1, 0),
            ),
            (
                Period::Daily,
                at(2024, 2, 29, 12),
                at(2024, 2, 29, 0),
                at(2024, 3, 1, 0),
            ),
            (
                Period::Daily,
                at(2026, 12, 31, 23),
                at(2026, 12, 31, 0),
                at(2027, 1, 1, 0),
            ),
            (
                Period::Weekly,
                at(2027, 1, 1, 9),
                at(2026, 12, 28, 0),
                at(2027, 1, 4, 0),
            ),
            (
                Period::Weekly,
                at(2027, 1, 4, 0),
                at(2027, 1, 4, 0),
                at(2027, 1, 11, 0),
            ),
            (
                Period::Weekly,
                at(2027, 1, 3, 23),
                at(2026, 12, 28, 0),
                at(2027, 1, 4, 0),
            ),
            (
                Period::Monthly,
                at(2026, 12, 15, 8),
                at(2026, 12, 1, 0),
                at(2027, 1, 1, 0),
            ),
            (
                Period::Monthly,
                at(2024, 2, 10, 0),
                at(2024, 2, 1, 0),
                at(2024, 3, 1, 0),
            ),
            (
                Period::Monthly,
                at(2026, 1, 31, 23),
                at(2026, 1, 1, 0),
                at(2026, 2, 1, 0),
            ),
        ];
        for (period, now, start, end) in cases {
            assert_eq!(period_window(period, now), (start, end), "{period:?} {now}");
        }
    }

    /// The load path, not just the CLI: a row stored in any form `parse_str`
    /// accepts, by an older binary or by hand, still enforces against its key,
    /// and one that is not a UUID is kept (to be reported), never dropped.
    #[test]
    fn scope_from_row_canonicalises_api_key_ids_and_keeps_bad_ones() {
        assert_eq!(
            scope_from_row(
                "api_key",
                Some("A1A2A3A4B1B2C1C2D1D2D3D4D5D6D7D8".to_owned())
            ),
            Some(Scope::ApiKey(
                "a1a2a3a4-b1b2-c1c2-d1d2-d3d4d5d6d7d8".to_owned()
            ))
        );
        assert_eq!(
            scope_from_row("api_key", Some("not-a-uuid".to_owned())),
            Some(Scope::ApiKey("not-a-uuid".to_owned()))
        );
        assert_eq!(
            scope_from_row("provider", Some("vertex".to_owned())),
            Some(Scope::Provider("vertex".to_owned()))
        );
    }
}

/// Live tests of the spend query against a real Postgres. `#[ignore]`d so a
/// developer without a server is not blocked. Run them with:
///
/// ```text
/// docker compose -f compose/docker-compose.yaml up -d postgres
/// TOLLGATE_TEST_DATABASE_URL=postgres://tollgate:tollgate@127.0.0.1:23432/postgres \
///   cargo test --locked --lib pg_live -- --ignored --test-threads=1
/// ```
///
/// The URL names a database the user can create others from. The test only
/// connects to it, to create a database `tg_<uuid>` of its own and to drop it
/// again; everything else, migrations included, runs in that new database.
#[cfg(test)]
mod pg_live_spend_tests {
    use super::*;
    use futures_util::FutureExt;
    use sqlx::Executor as _;
    use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
    use time::{Date, Month};

    fn at(y: i32, m: u8, d: u8, h: u8, mi: u8, s: u8, ns: u32) -> UtcDateTime {
        Date::from_calendar_date(y, Month::try_from(m).unwrap(), d)
            .unwrap()
            .with_hms_nano(h, mi, s, ns)
            .unwrap()
            .as_utc()
    }

    fn budget(scope: Scope, period: Period) -> Budget {
        Budget {
            scope,
            period,
            limit_micros: 1,
            hard_stop: true,
        }
    }

    /// Rows either side of a day, an ISO week, a month and a year boundary,
    /// written as SQL literals so no Rust timestamp code touches them. Each
    /// cost is a distinct power of two, so a sum names exactly the rows it
    /// counted. Returns the two key ids.
    async fn seed(pool: &PgPool) -> (uuid::Uuid, uuid::Uuid) {
        let mut ids = Vec::new();
        for prefix in ["tgk_0000000000000001", "tgk_0000000000000002"] {
            let id: uuid::Uuid = sqlx::query_scalar(
                "INSERT INTO api_keys (key_hash, prefix, label) VALUES ('x', $1, 'live') RETURNING id",
            )
            .bind(prefix)
            .fetch_one(pool)
            .await
            .unwrap();
            ids.push(id);
        }
        let (k1, k2) = (ids[0], ids[1]);
        let rows: [(uuid::Uuid, &str, &str, i64, &str, &str); 9] = [
            (
                k1,
                "vertex",
                "m1",
                1,
                "allowed",
                "2026-11-30 23:59:59.999999+00",
            ),
            (k1, "vertex", "m1", 2, "allowed", "2026-12-01 00:00:00+00"),
            (
                k1,
                "vertex",
                "m1",
                4,
                "allowed",
                "2026-12-31 23:59:59.999999+00",
            ),
            (k1, "vertex", "m1", 8, "allowed", "2027-01-01 00:00:00+00"),
            (
                k1,
                "vertex",
                "m1",
                16,
                "allowed",
                "2027-01-03 23:59:59.999999+00",
            ),
            (k1, "vertex", "m1", 32, "allowed", "2027-01-04 00:00:00+00"),
            // 2026-11-30 23:30 UTC, written with an offset.
            (k1, "vertex", "m1", 64, "allowed", "2026-12-01 00:30:00+01"),
            (
                k2,
                "anthropic",
                "m2",
                128,
                "allowed",
                "2026-12-01 01:00:00+00",
            ),
            // Never counted: a zero-cost row inside the 2026-12-01 day, its
            // week and December, each of which a case below sums.
            (k1, "vertex", "m1", 0, "error", "2026-12-01 06:00:00+00"),
        ];
        for (key, provider, model, cost, decision, started) in rows {
            sqlx::query(
                "INSERT INTO usage_events (api_key_id, provider, model, cost_micros, decision, started_at) \
                 VALUES ($1, $2, $3, $4, $5, $6::timestamptz)",
            )
            .bind(key)
            .bind(provider)
            .bind(model)
            .bind(cost)
            .bind(decision)
            .bind(started)
            .execute(pool)
            .await
            .unwrap();
        }
        (k1, k2)
    }

    /// Expected sums are written out by hand from the rows above. The windows
    /// are UTC whatever the session's time zone, because the bounds go to
    /// Postgres as absolute instants.
    async fn check(pool: &PgPool, k1: uuid::Uuid, tz: &str) {
        let key1 = Scope::ApiKey(k1.to_string());
        let vertex = Scope::Provider("vertex".to_owned());
        let m2 = Scope::Model("anthropic:m2".to_owned());
        let last_ns = 999_999_999;
        let cases: Vec<(Scope, Period, UtcDateTime, i64)> = vec![
            // Day: the row at the next midnight and the zero-cost row are out.
            (
                Scope::Global,
                Period::Daily,
                at(2026, 11, 30, 12, 0, 0, 0),
                1 + 64,
            ),
            (
                Scope::Global,
                Period::Daily,
                at(2026, 11, 30, 23, 59, 59, last_ns),
                1 + 64,
            ),
            (
                Scope::Global,
                Period::Daily,
                at(2026, 12, 1, 0, 0, 0, 0),
                2 + 128,
            ),
            (key1.clone(), Period::Daily, at(2026, 12, 1, 0, 0, 0, 0), 2),
            (
                vertex.clone(),
                Period::Daily,
                at(2026, 12, 1, 0, 0, 0, 0),
                2,
            ),
            (m2.clone(), Period::Daily, at(2026, 12, 1, 0, 0, 0, 0), 128),
            (
                Scope::Global,
                Period::Daily,
                at(2026, 12, 31, 23, 59, 59, last_ns),
                4,
            ),
            (Scope::Global, Period::Daily, at(2027, 1, 1, 0, 0, 0, 0), 8),
            // ISO week, Monday to Monday. 2026-11-30 and 2027-01-04 are Mondays.
            (
                Scope::Global,
                Period::Weekly,
                at(2026, 12, 2, 9, 0, 0, 0),
                1 + 2 + 64 + 128,
            ),
            (
                key1.clone(),
                Period::Weekly,
                at(2026, 12, 2, 9, 0, 0, 0),
                1 + 2 + 64,
            ),
            (
                Scope::Global,
                Period::Weekly,
                at(2027, 1, 3, 23, 59, 59, last_ns),
                4 + 8 + 16,
            ),
            (
                Scope::Global,
                Period::Weekly,
                at(2027, 1, 4, 0, 0, 0, 0),
                32,
            ),
            // Month, across the year end.
            (
                Scope::Global,
                Period::Monthly,
                at(2026, 11, 15, 0, 0, 0, 0),
                1 + 64,
            ),
            (
                Scope::Global,
                Period::Monthly,
                at(2026, 12, 1, 0, 0, 0, 0),
                2 + 4 + 128,
            ),
            (
                vertex.clone(),
                Period::Monthly,
                at(2026, 12, 1, 0, 0, 0, 0),
                2 + 4,
            ),
            (
                Scope::Global,
                Period::Monthly,
                at(2026, 12, 31, 23, 59, 59, last_ns),
                2 + 4 + 128,
            ),
            (
                Scope::Global,
                Period::Monthly,
                at(2027, 1, 1, 0, 0, 0, 0),
                8 + 16 + 32,
            ),
        ];
        for (scope, period, now, want) in cases {
            let got = budget_spent(pool, &budget(scope.clone(), period), now)
                .await
                .unwrap();
            assert_eq!(
                got, want,
                "{scope} {period:?} at {now}, session time zone {tz}"
            );
        }
        // The reserve path's repair reads the ledger through the same query.
        let ledger = PgSpendLedger::new(pool.clone());
        assert_eq!(
            ledger
                .spent_micros(
                    &budget(Scope::Global, Period::Monthly),
                    at(2027, 1, 1, 0, 0, 0, 0)
                )
                .await
                .unwrap(),
            8 + 16 + 32,
            "spent_micros, session time zone {tz}"
        );
    }

    /// Creates `tg_<uuid>` from the admin URL, runs `body` against it, then
    /// drops it, also when `body` panics. The body gets the admin URL's
    /// connection options with only the database changed, so `sslmode` and
    /// every other parameter carry over, and it runs only once a session on
    /// those options reports `tg_<uuid>` as its current database. A failed
    /// drop is reported on stderr and the original panic carries on; after a
    /// passing body it fails the test. A killed run cannot drop it
    /// (DEVELOPMENT.md says how to remove what is left).
    async fn in_fresh_database<F, Fut>(body: F)
    where
        F: FnOnce(PgConnectOptions) -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        let admin_opts: PgConnectOptions = std::env::var("TOLLGATE_TEST_DATABASE_URL")
            .expect("TOLLGATE_TEST_DATABASE_URL names a database to create others from")
            .parse()
            .expect("a Postgres URL");
        let name = format!("tg_{}", uuid::Uuid::new_v4().simple());
        let admin = PgPoolOptions::new()
            .max_connections(1)
            .connect_with(admin_opts.clone())
            .await
            .expect("connects");
        admin
            .execute(format!("CREATE DATABASE {name}").as_str())
            .await
            .expect("creates a database");
        let test_opts = admin_opts.clone().database(&name);
        let outcome = std::panic::AssertUnwindSafe(async {
            // Before anything runs: the options must reach the new database,
            // never the one the URL names.
            let probe = PgPoolOptions::new()
                .max_connections(1)
                .connect_with(test_opts.clone())
                .await
                .expect("connects to the test database");
            let current: String = sqlx::query_scalar("SELECT current_database()")
                .fetch_one(&probe)
                .await
                .expect("reads the current database");
            probe.close().await;
            assert_eq!(current, name, "the test would run outside its own database");
            body(test_opts).await;
        })
        .catch_unwind()
        .await;
        let dropped = admin
            .execute(format!("DROP DATABASE {name} WITH (FORCE)").as_str())
            .await;
        admin.close().await;
        match (outcome, dropped) {
            (Ok(()), Ok(_)) => {}
            (Ok(()), Err(e)) => panic!("test database {name} not dropped: {e}"),
            (Err(panic), dropped) => {
                if let Err(e) = dropped {
                    eprintln!("test database {name} not dropped: {e}");
                }
                std::panic::resume_unwind(panic);
            }
        }
    }

    /// A pool on `opts` whose sessions use time zone `tz`.
    async fn pool_in(opts: &PgConnectOptions, tz: &'static str) -> PgPool {
        PgPoolOptions::new()
            .max_connections(2)
            .after_connect(move |conn, _| {
                Box::pin(async move {
                    conn.execute(format!("SET TIME ZONE '{tz}'").as_str())
                        .await?;
                    Ok(())
                })
            })
            .connect_with(opts.clone())
            .await
            .expect("connects")
    }

    #[tokio::test]
    #[ignore = "needs a Postgres server: set TOLLGATE_TEST_DATABASE_URL"]
    async fn pg_live_budget_spent_windows_at_period_boundaries() {
        in_fresh_database(|opts| async move {
            let pool = pool_in(&opts, "UTC").await;
            crate::db::run_migrations(&pool).await.expect("migrates");
            // Months outside the ones the migration creates still need a home.
            pool.execute(
                "CREATE TABLE usage_events_live_default PARTITION OF usage_events DEFAULT",
            )
            .await
            .unwrap();
            let (k1, _) = seed(&pool).await;
            check(&pool, k1, "UTC").await;
            pool.close().await;
            // The same answers when the session is not on UTC, including a
            // zone whose offset is not a whole hour.
            for tz in ["Pacific/Chatham", "America/St_Johns"] {
                let pool = pool_in(&opts, tz).await;
                check(&pool, k1, tz).await;
                pool.close().await;
            }
        })
        .await;
    }
}
