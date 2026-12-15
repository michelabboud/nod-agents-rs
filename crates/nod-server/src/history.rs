//! History search (port of `src/server/history.ts`): full-text +
//! BM25-ish ranking over messages in the owner's active thread,
//! with cursor pagination and neighbor-context expansion.

use serde_json::{Value, json};
use sqlx::{PgPool, Row};
use uuid::Uuid;

pub fn active_thread_sql(alias: &str) -> String {
    format!(
        "{alias}.thread_id=(SELECT th.id FROM threads th WHERE th.owner_id={alias}.owner_id AND th.archived_at IS NULL)"
    )
}

pub fn withdrawn_sql(alias: &str) -> String {
    format!(
        "EXISTS(SELECT 1 FROM turns w WHERE w.owner_id={alias}.owner_id AND w.withdrawn \
         AND (w.id={alias}.turn_id OR w.message_id={alias}.id))"
    )
}

#[derive(Debug, Clone)]
pub struct HistoryMessage {
    pub id: String,
    pub role: String,
    pub text: String,
    pub shortened: bool,
    pub created_at: time::OffsetDateTime,
    pub matched: Option<bool>,
    /// Chat display name (`"Nod"` or the bot's name; upstream
    /// `chat`), set on neighbor-expanded results.
    pub chat: Option<String>,
}

#[derive(Debug, Clone)]
pub struct HistoryResult {
    pub turns: Vec<Value>,
    pub messages: Vec<HistoryMessage>,
    pub complete: bool,
    pub total_matches: i64,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct HistoryQuery {
    pub query: Option<String>,
    pub before: Option<Uuid>,
    pub cursor: Option<Uuid>,
    pub from: Option<String>,
    pub to: Option<String>,
    pub around: Option<Uuid>,
    pub order_newest: bool,
}

pub struct HistorySearch {
    pool: PgPool,
    owner_id: String,
    standing: bool,
    include_turns: bool,
}

fn left_chars(text: &str, n: usize) -> String {
    text.chars().take(n).collect()
}

impl HistorySearch {
    pub fn new(pool: PgPool, owner_id: String, standing: bool, include_turns: bool) -> Self {
        Self {
            pool,
            owner_id,
            standing,
            include_turns,
        }
    }

    fn kept(&self, alias: &str) -> String {
        if self.standing {
            format!(
                " AND NOT ({alias}.role='user' AND {})",
                withdrawn_sql(alias)
            )
        } else {
            String::new()
        }
    }

    pub async fn search(&self, input: &HistoryQuery) -> Result<HistoryResult, String> {
        let query = input
            .query
            .as_deref()
            .map(str::trim)
            .filter(|q| !q.is_empty())
            .map(str::to_string);
        if query.is_none() && input.around.is_none() && input.from.is_none() && input.to.is_none() {
            return Err("Search with query, from or to, or read around a result id.".to_string());
        }
        if let (Some(from), Some(to)) = (&input.from, &input.to)
            && from > to
        {
            return Err("The start date must not follow the end date.".to_string());
        }
        if let Some(around) = input.around {
            return self.search_around(around).await;
        }
        let boundary_at: Option<time::OffsetDateTime> = match input.before {
            None => None,
            Some(before) => {
                let sql = format!(
                    "SELECT m.created_at AS at FROM messages m WHERE m.id=$2 AND m.owner_id=$1 AND m.hidden_at IS NULL AND {}\n             UNION ALL SELECT u.created_at FROM turns u WHERE u.id=$2 AND u.owner_id=$1 AND {} LIMIT 1",
                    active_thread_sql("m"),
                    active_thread_sql("u")
                );
                let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                    .bind(&self.owner_id)
                    .bind(before)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(|e| e.to_string())?;
                match row {
                    Some(row) => Some(row.get("at")),
                    None => {
                        return Err("This history result is unavailable.".to_string());
                    }
                }
            }
        };
        let relevance = query.is_some() && !input.order_newest;
        let terms = "WITH terms AS (SELECT replace(plainto_tsquery('english',coalesce($2,''))::text,'&','|')::tsquery AS q,\n      coalesce((SELECT time_zone FROM preferences WHERE owner_id=$1),'UTC') AS zone,\n      (SELECT th.id FROM threads th WHERE th.owner_id=$1 AND th.archived_at IS NULL) AS thread_id)";
        let scope = |alias: &str| -> String {
            let mut scoped = format!("{alias}.owner_id=$1 AND {alias}.thread_id=terms.thread_id");
            if input.before.is_some() {
                scoped.push_str(&format!(
                    " AND ({alias}.created_at,{alias}.id)<($3,$4::uuid)"
                ));
            } else {
                scoped.push_str(" AND ($3::timestamptz IS NULL OR $4::uuid IS NULL OR TRUE)");
            }
            if input.from.is_some() {
                scoped.push_str(&format!(
                    " AND ({alias}.created_at AT TIME ZONE terms.zone)::date>=$5"
                ));
            } else {
                scoped.push_str(" AND ($5::date IS NULL OR TRUE)");
            }
            if input.to.is_some() {
                scoped.push_str(&format!(
                    " AND ({alias}.created_at AT TIME ZONE terms.zone)::date<=$6"
                ));
            } else {
                scoped.push_str(" AND ($6::date IS NULL OR TRUE)");
            }
            scoped
        };
        let where_clause = |alias: &str, column: &str| -> String {
            if query.is_some() {
                format!(
                    "{} AND to_tsvector('english',{column}) @@ terms.q",
                    scope(alias)
                )
            } else {
                scope(alias)
            }
        };
        let ordered = |alias: &str, column: &str| -> String {
            let rank = if relevance {
                format!("ts_rank_cd(to_tsvector('english',{column}),terms.q,1) DESC,")
            } else {
                String::new()
            };
            format!("{rank}{alias}.created_at DESC,{alias}.id DESC")
        };
        let turns_future = async {
            if !self.include_turns {
                return Ok::<Vec<Value>, String>(Vec::new());
            }
            let sql = format!(
                "{terms} SELECT u.id::text AS id,left(u.prompt,200) AS title,u.status,u.source,u.created_at,split_part(u.channel,':',1) AS channel\n       FROM turns u CROSS JOIN terms WHERE {} ORDER BY {} LIMIT 15",
                where_clause("u", "u.prompt"),
                ordered("u", "u.prompt")
            );
            let bound = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(&self.owner_id)
                .bind(query.clone())
                .bind(boundary_at)
                .bind(input.before)
                .bind(input.from.clone())
                .bind(input.to.clone());
            let rows = bound
                .fetch_all(&self.pool)
                .await
                .map_err(|e| e.to_string())?;
            Ok(rows
                .iter()
                .map(|row| {
                    json!({
                        "id": row.get::<String, _>("id"),
                        "title": row.get::<String, _>("title"),
                        "status": row.get::<String, _>("status"),
                        "source": row.get::<String, _>("source"),
                        "created_at": crate::memory::format_iso_ms(row.get("created_at")),
                        "channel": row.get::<String, _>("channel"),
                    })
                })
                .collect())
        };
        let (turns, page) = tokio::try_join!(turns_future, async {
            let order_rank = if relevance { "score DESC," } else { "" };
            let sql = format!(
                "{terms}, docs AS (\n         SELECT m.id,m.owner_id,m.turn_id,m.role,m.text,m.created_at,to_tsvector('english',m.text) AS v\n         FROM messages m CROSS JOIN terms WHERE {} AND m.hidden_at IS NULL{}),\n       corpus_size AS (\n         SELECT CASE WHEN (SELECT count(*) FROM (SELECT DISTINCT lexeme FROM unnest(tsvector_to_array(to_tsvector('english',coalesce($2,'')))) lexeme) lex)>1\n           THEN (SELECT count(*)::float8 FROM messages m CROSS JOIN terms WHERE {} AND m.hidden_at IS NULL{})\n           ELSE 1::float8 END AS n),\n       weights AS (\n         SELECT w,ln(1+((SELECT n FROM corpus_size)-count(*)+0.5)/(count(*)+0.5)) AS idf\n         FROM (SELECT DISTINCT lexeme AS w FROM unnest(tsvector_to_array(to_tsvector('english',coalesce($2,'')))) lexeme) words\n         JOIN docs ON docs.v @@ quote_literal(w)::tsquery GROUP BY w),\n       scores AS (\n         SELECT d.id,d.role,d.text,d.created_at,coalesce(sum(weights.idf),0) AS score\n         FROM docs d LEFT JOIN weights ON d.v @@ quote_literal(weights.w)::tsquery\n         GROUP BY d.id,d.role,d.text,d.created_at),\n       ranked AS (\n         SELECT id,role,text,created_at,row_number() OVER (ORDER BY {order_rank}created_at DESC,id DESC) AS place FROM scores),\n       position AS (SELECT place FROM ranked WHERE id=$7::uuid),\n       hits AS (SELECT * FROM ranked WHERE $7::uuid IS NULL OR place>(SELECT place FROM position) ORDER BY place LIMIT 21)\n       SELECT hits.id,hits.role,left(hits.text,6000) AS text,length(hits.text)>6000 AS shortened,hits.created_at,hits.place,\n         (SELECT count(*)::int FROM ranked) AS total FROM hits ORDER BY place",
                where_clause("m", "m.text"),
                self.kept("m"),
                scope("m"),
                self.kept("m"),
            );
            let bound = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(&self.owner_id)
                .bind(query.clone())
                .bind(boundary_at)
                .bind(input.before)
                .bind(input.from.clone())
                .bind(input.to.clone())
                .bind(input.cursor);
            bound.fetch_all(&self.pool).await.map_err(|e| e.to_string())
        })?;
        if let Some(cursor) = input.cursor
            && page.is_empty()
        {
            let sql = format!(
                "{terms} SELECT m.id FROM messages m CROSS JOIN terms WHERE {} AND m.hidden_at IS NULL{} AND m.id=$7::uuid",
                where_clause("m", "m.text"),
                self.kept("m")
            );
            let bound = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(&self.owner_id)
                .bind(query.clone())
                .bind(boundary_at)
                .bind(input.before)
                .bind(input.from.clone())
                .bind(input.to.clone())
                .bind(cursor);
            let rows = bound
                .fetch_all(&self.pool)
                .await
                .map_err(|e| e.to_string())?;
            if rows.is_empty() {
                return Err("This history cursor does not match the search.".to_string());
            }
        }
        let total: i64 = page.first().map_or(0, |row| row.get("total"));
        let picked: Vec<&sqlx::postgres::PgRow> = page.iter().take(20).collect();
        let next_cursor = if page.len() > 20 {
            picked
                .last()
                .map(|row| row.get::<Uuid, _>("id").to_string())
        } else {
            None
        };
        let messages = if picked.is_empty() {
            Vec::new()
        } else {
            let ids: Vec<Uuid> = picked.iter().map(|row| row.get("id")).collect();
            let neighbor_limit: i32 = if query.is_some() { 1 } else { 0 };
            let sql = format!(
                "WITH terms AS (\n             SELECT replace(plainto_tsquery('english',coalesce($4,''))::text,'&','|')::tsquery AS q,\n               (SELECT th.id FROM threads th WHERE th.owner_id=$1 AND th.archived_at IS NULL) AS thread_id),\n           picked AS (\n             SELECT m.id,m.thread_id,m.bot_id,m.created_at,ids.place\n             FROM unnest($2::uuid[]) WITH ORDINALITY ids(id,place)\n             CROSS JOIN terms\n             JOIN messages m ON m.id=ids.id AND m.owner_id=$1 AND m.thread_id=terms.thread_id AND m.hidden_at IS NULL),\n           neighbors AS (\n             SELECT n.id,n.owner_id,n.role,n.text,n.turn_id,n.created_at,n.bot_id,p.id=n.id AS hit,p.place\n             FROM picked p CROSS JOIN LATERAL (\n               (SELECT b.id,b.owner_id,b.role,b.text,b.turn_id,b.created_at,b.bot_id FROM messages b\n                WHERE b.owner_id=$1 AND b.thread_id=p.thread_id AND b.bot_id IS NOT DISTINCT FROM p.bot_id AND b.hidden_at IS NULL AND (b.created_at,b.id)<(p.created_at,p.id)\n                ORDER BY b.created_at DESC,b.id DESC LIMIT $3)\n               UNION ALL\n               (SELECT c.id,c.owner_id,c.role,c.text,c.turn_id,c.created_at,c.bot_id FROM messages c WHERE c.id=p.id)\n               UNION ALL\n               (SELECT a.id,a.owner_id,a.role,a.text,a.turn_id,a.created_at,a.bot_id FROM messages a\n                WHERE a.owner_id=$1 AND a.thread_id=p.thread_id AND a.bot_id IS NOT DISTINCT FROM p.bot_id AND a.hidden_at IS NULL AND (a.created_at,a.id)>(p.created_at,p.id)\n                ORDER BY a.created_at,a.id LIMIT $3)\n             ) n),\n           shown AS (\n             SELECT id,owner_id,role,text,turn_id,created_at,bot_id,bool_or(hit) AS match,min(place) AS place\n             FROM neighbors GROUP BY id,owner_id,role,text,turn_id,created_at,bot_id)\n           SELECT s.id,s.role,CASE WHEN length(s.text)<=1200 THEN s.text\n             ELSE ts_headline('english',s.text,terms.q,'StartSel=\"\",StopSel=\"\",MaxWords=60,MinWords=20,MaxFragments=3,FragmentDelimiter=\" … \"') END AS text,\n             length(s.text)>1200 AS shortened,s.turn_id,s.created_at,\n             split_part(COALESCE(u.channel,'web'),':',1) AS channel,s.match,COALESCE(b.name,'Nod') AS chat\n           FROM shown s CROSS JOIN terms LEFT JOIN turns u ON u.id=s.turn_id AND u.owner_id=$1 LEFT JOIN bots b ON b.id=s.bot_id AND b.owner_id=$1\n           WHERE TRUE{} ORDER BY s.place,s.created_at,s.id",
                self.kept("s")
            );
            let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(&self.owner_id)
                .bind(&ids)
                .bind(neighbor_limit)
                .bind(query.clone())
                .fetch_all(&self.pool)
                .await
                .map_err(|e| e.to_string())?;
            rows.iter()
                .map(|row| HistoryMessage {
                    id: row.get::<Uuid, _>("id").to_string(),
                    role: row.get("role"),
                    text: row.get("text"),
                    shortened: row.get("shortened"),
                    created_at: row.get("created_at"),
                    matched: row.get("match"),
                    chat: row.try_get("chat").ok().flatten(),
                })
                .collect()
        };
        Ok(HistoryResult {
            turns,
            messages,
            complete: next_cursor.is_none(),
            total_matches: total,
            next_cursor,
        })
    }

    async fn search_around(&self, around: Uuid) -> Result<HistoryResult, String> {
        let sql = format!(
            "WITH target AS (\n           SELECT m.created_at,m.id,m.bot_id FROM messages m WHERE m.id=$2 AND m.owner_id=$1 AND m.hidden_at IS NULL AND {}\n           UNION ALL\n           (SELECT m.created_at,m.id,m.bot_id FROM turns u JOIN messages m ON m.turn_id=u.id AND m.owner_id=u.owner_id AND m.thread_id=u.thread_id\n            WHERE u.id=$2 AND u.owner_id=$1 AND {} AND m.hidden_at IS NULL\n            ORDER BY m.created_at,m.id LIMIT 1)),\n         hit AS (SELECT created_at,id,bot_id FROM target LIMIT 1),\n         nearby AS (\n           (SELECT m.* FROM messages m,hit WHERE m.owner_id=$1 AND m.hidden_at IS NULL AND m.bot_id IS NOT DISTINCT FROM hit.bot_id AND {} AND (m.created_at,m.id)<(hit.created_at,hit.id) ORDER BY m.created_at DESC,m.id DESC LIMIT 5)\n           UNION ALL (SELECT m.* FROM messages m,hit WHERE m.id=hit.id)\n           UNION ALL (SELECT m.* FROM messages m,hit WHERE m.owner_id=$1 AND m.hidden_at IS NULL AND m.bot_id IS NOT DISTINCT FROM hit.bot_id AND {} AND (m.created_at,m.id)>(hit.created_at,hit.id) ORDER BY m.created_at,m.id LIMIT 5))\n         SELECT id,role,CASE WHEN id=(SELECT id FROM hit) THEN text ELSE left(text,6000) END AS text,\n           id<>(SELECT id FROM hit) AND length(text)>6000 AS shortened,turn_id,created_at,COALESCE((SELECT b.name FROM bots b WHERE b.id=nearby.bot_id AND b.owner_id=$1),'Nod') AS chat FROM nearby ORDER BY created_at,id",
            active_thread_sql("m"),
            active_thread_sql("u"),
            active_thread_sql("m"),
            active_thread_sql("m")
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&self.owner_id)
            .bind(around)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| e.to_string())?;
        if rows.is_empty() {
            return Err("This history result is unavailable.".to_string());
        }
        let messages = rows
            .iter()
            .map(|row| HistoryMessage {
                id: row.get::<Uuid, _>("id").to_string(),
                role: row.get("role"),
                text: row.get("text"),
                shortened: row.get("shortened"),
                created_at: row.get("created_at"),
                matched: None,
                chat: row.try_get("chat").ok().flatten(),
            })
            .collect();
        Ok(HistoryResult {
            turns: Vec::new(),
            messages,
            complete: true,
            total_matches: 1,
            next_cursor: None,
        })
    }
}

pub fn left_text(text: &str, chars: usize) -> String {
    left_chars(text, chars)
}
