use anyhow::{Context, Result};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

const MAX_ATTEMPTS: u32 = 4;

#[derive(Clone, Debug)]
pub struct DocumentMetadata {
    pub content_hash: String,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
}

pub struct Frontier {
    connection: Mutex<Connection>,
}

impl Frontier {
    pub fn open(path: &str) -> Result<Self> {
        if let Some(parent) = std::path::Path::new(path).parent() {
            std::fs::create_dir_all(parent).context("create frontier directory")?;
        }
        let connection = Connection::open(path).context("open crawl frontier database")?;
        connection
            .execute_batch(
                "PRAGMA journal_mode=WAL;
             PRAGMA synchronous=FULL;
             PRAGMA busy_timeout=5000;
             CREATE TABLE IF NOT EXISTS crawl_frontier (
                 url TEXT PRIMARY KEY NOT NULL,
                 origin TEXT NOT NULL,
                 state TEXT NOT NULL CHECK(state IN ('queued','fetching','indexed','failed')),
                 attempts INTEGER NOT NULL DEFAULT 0,
                 available_at INTEGER NOT NULL DEFAULT 0,
                 last_error TEXT,
                 created_at INTEGER NOT NULL,
                 updated_at INTEGER NOT NULL
             );
             CREATE INDEX IF NOT EXISTS crawl_frontier_ready
                 ON crawl_frontier(state, available_at, created_at);
             CREATE INDEX IF NOT EXISTS crawl_frontier_origin
                 ON crawl_frontier(origin, state, available_at);
             CREATE TABLE IF NOT EXISTS domain_schedule (
                 origin TEXT PRIMARY KEY NOT NULL,
                 next_allowed_at INTEGER NOT NULL DEFAULT 0,
                 window_started_at INTEGER NOT NULL DEFAULT 0,
                 requests_in_window INTEGER NOT NULL DEFAULT 0,
                 request_delay_secs INTEGER NOT NULL DEFAULT 1,
                 crawl_budget INTEGER NOT NULL DEFAULT 200,
                 budget_window_secs INTEGER NOT NULL DEFAULT 86400
             );
             CREATE TABLE IF NOT EXISTS document_metadata (
                 url TEXT PRIMARY KEY NOT NULL,
                 origin TEXT NOT NULL,
                 content_hash TEXT NOT NULL,
                 etag TEXT,
                 last_modified TEXT,
                 last_crawled_at INTEGER NOT NULL,
                 last_seen_at INTEGER NOT NULL
             );
             CREATE INDEX IF NOT EXISTS document_metadata_due
                 ON document_metadata(origin, last_crawled_at);",
            )
            .context("initialize crawl frontier schema")?;

        // Migrate rows written by the earlier frontier schema. Legacy indexed
        // URLs have no content fingerprint yet, so queue them for one full refresh.
        let now = now_seconds();
        connection
            .execute(
                "INSERT OR IGNORE INTO domain_schedule(origin, window_started_at)
             SELECT DISTINCT origin, ?1 FROM crawl_frontier",
                [now],
            )
            .context("initialize schedules for existing origins")?;
        connection
            .execute(
                "UPDATE crawl_frontier SET state='queued', attempts=0,
                    available_at=?1, updated_at=?1
             WHERE state='indexed'
               AND NOT EXISTS (
                   SELECT 1 FROM document_metadata
                   WHERE document_metadata.url=crawl_frontier.url
               )",
                [now],
            )
            .context("queue legacy documents for metadata migration")?;

        // A process may have stopped after claiming a URL. Re-queue interrupted work.
        connection
            .execute(
                "UPDATE crawl_frontier SET state='queued', available_at=?1, updated_at=?1
             WHERE state='fetching'",
                [now],
            )
            .context("recover interrupted frontier entries")?;

        Ok(Self {
            connection: Mutex::new(connection),
        })
    }

    pub fn enqueue(&self, url: &str, origin: &str) -> Result<bool> {
        let now = now_seconds();
        let connection = self
            .connection
            .lock()
            .map_err(|_| anyhow::anyhow!("frontier lock poisoned"))?;
        connection.execute(
            "INSERT OR IGNORE INTO domain_schedule(origin, window_started_at)
             VALUES (?1, ?2)",
            params![origin, now],
        )?;
        let changed = connection
            .execute(
                "INSERT OR IGNORE INTO crawl_frontier
             (url, origin, state, attempts, available_at, created_at, updated_at)
             VALUES (?1, ?2, 'queued', 0, ?3, ?3, ?3)
             ON CONFLICT(url) DO UPDATE SET
               state='queued', attempts=0, available_at=excluded.available_at,
               last_error=NULL, updated_at=excluded.updated_at
             WHERE crawl_frontier.state='failed'
               AND crawl_frontier.updated_at<=excluded.updated_at-604800",
                params![url, origin, now],
            )
            .context("enqueue crawl URL")?;
        Ok(changed == 1)
    }

    pub fn next_pending_seed(&self) -> Result<Option<String>> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| anyhow::anyhow!("frontier lock poisoned"))?;
        let now = now_seconds();
        Ok(connection
            .query_row(
                "SELECT f.url FROM crawl_frontier f
             JOIN domain_schedule d ON d.origin=f.origin
             WHERE f.state='queued' AND f.available_at<=?1
               AND d.next_allowed_at<=?1
               AND (d.window_started_at + d.budget_window_secs<=?1
                    OR d.requests_in_window<d.crawl_budget)
             ORDER BY f.created_at, f.url LIMIT 1",
                [now],
                |row| row.get(0),
            )
            .optional()?)
    }

    pub fn claim_next(&self, origin: &str) -> Result<Option<String>> {
        let mut connection = self
            .connection
            .lock()
            .map_err(|_| anyhow::anyhow!("frontier lock poisoned"))?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let now = now_seconds();

        transaction.execute(
            "INSERT OR IGNORE INTO domain_schedule(origin, window_started_at)
             VALUES (?1, ?2)",
            params![origin, now],
        )?;

        let schedule: (i64, i64, i64, i64, i64) = transaction.query_row(
            "SELECT next_allowed_at, window_started_at, requests_in_window,
                    request_delay_secs, crawl_budget
             FROM domain_schedule WHERE origin=?1",
            [origin],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            },
        )?;
        let window_secs: i64 = transaction.query_row(
            "SELECT budget_window_secs FROM domain_schedule WHERE origin=?1",
            [origin],
            |row| row.get(0),
        )?;

        let window_expired = schedule.1 + window_secs <= now;
        let used = if window_expired { 0 } else { schedule.2 };
        if schedule.0 > now || used >= schedule.4 {
            transaction.commit()?;
            return Ok(None);
        }

        let url: Option<String> = transaction
            .query_row(
                "SELECT url FROM crawl_frontier
             WHERE origin=?1 AND state='queued' AND available_at<=?2
             ORDER BY available_at, created_at, url LIMIT 1",
                params![origin, now],
                |row| row.get(0),
            )
            .optional()?;

        if let Some(ref url) = url {
            transaction.execute(
                "UPDATE crawl_frontier
                 SET state='fetching', attempts=attempts+1, updated_at=?2
                 WHERE url=?1 AND state='queued'",
                params![url, now],
            )?;
            transaction.execute(
                "UPDATE domain_schedule
                 SET next_allowed_at=?2 + request_delay_secs,
                     window_started_at=CASE WHEN ?3 THEN ?2 ELSE window_started_at END,
                     requests_in_window=CASE WHEN ?3 THEN 1 ELSE requests_in_window+1 END
                 WHERE origin=?1",
                params![origin, now, window_expired],
            )?;
        }
        transaction.commit()?;
        Ok(url)
    }

    pub fn document_metadata(&self, url: &str) -> Result<Option<DocumentMetadata>> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| anyhow::anyhow!("frontier lock poisoned"))?;
        Ok(connection
            .query_row(
                "SELECT content_hash, etag, last_modified FROM document_metadata WHERE url=?1",
                [url],
                |row| {
                    Ok(DocumentMetadata {
                        content_hash: row.get(0)?,
                        etag: row.get(1)?,
                        last_modified: row.get(2)?,
                    })
                },
            )
            .optional()?)
    }

    pub fn enqueue_due(&self, origin: &str, stale_after_secs: i64, limit: usize) -> Result<usize> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| anyhow::anyhow!("frontier lock poisoned"))?;
        let now = now_seconds();
        let changed = connection
            .execute(
                "UPDATE crawl_frontier
             SET state='queued', available_at=?3, attempts=0, last_error=NULL, updated_at=?3
             WHERE url IN (
                 SELECT url FROM document_metadata
                 WHERE origin=?1 AND last_crawled_at<=?2
                 ORDER BY last_crawled_at ASC LIMIT ?4
             ) AND state='indexed'",
                params![origin, now - stale_after_secs, now, limit as i64],
            )
            .context("schedule stale documents for recrawl")?;
        Ok(changed)
    }

    pub fn schedule_due_documents(
        &self,
        stale_after_secs: i64,
        per_origin_limit: usize,
    ) -> Result<usize> {
        let cutoff = now_seconds() - stale_after_secs;
        let origins = {
            let connection = self
                .connection
                .lock()
                .map_err(|_| anyhow::anyhow!("frontier lock poisoned"))?;
            let mut statement = connection.prepare(
                "SELECT DISTINCT origin FROM document_metadata
                 WHERE last_crawled_at<=?1 ORDER BY origin",
            )?;
            let rows = statement.query_map([cutoff], |row| row.get::<_, String>(0))?;
            rows.collect::<rusqlite::Result<Vec<_>>>()?
        };
        let mut scheduled = 0;
        for origin in origins {
            scheduled += self.enqueue_due(&origin, stale_after_secs, per_origin_limit)?;
        }
        Ok(scheduled)
    }

    pub fn mark_indexed(
        &self,
        url: &str,
        origin: &str,
        content_hash: &str,
        etag: Option<&str>,
        last_modified: Option<&str>,
    ) -> Result<()> {
        let mut connection = self
            .connection
            .lock()
            .map_err(|_| anyhow::anyhow!("frontier lock poisoned"))?;
        let now = now_seconds();
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        transaction.execute(
            "UPDATE crawl_frontier SET state='indexed', last_error=NULL, updated_at=?2 WHERE url=?1",
            params![url, now],
        )?;
        transaction
            .execute(
                "INSERT INTO document_metadata
             (url, origin, content_hash, etag, last_modified, last_crawled_at, last_seen_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6)
             ON CONFLICT(url) DO UPDATE SET
               origin=excluded.origin, content_hash=excluded.content_hash,
               etag=excluded.etag, last_modified=excluded.last_modified,
               last_crawled_at=excluded.last_crawled_at, last_seen_at=excluded.last_seen_at",
                params![url, origin, content_hash, etag, last_modified, now],
            )
            .context("update indexed document metadata")?;
        transaction.commit()?;
        Ok(())
    }

    pub fn mark_not_modified(&self, url: &str) -> Result<()> {
        let mut connection = self
            .connection
            .lock()
            .map_err(|_| anyhow::anyhow!("frontier lock poisoned"))?;
        let now = now_seconds();
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        transaction.execute(
            "UPDATE crawl_frontier SET state='indexed', last_error=NULL, updated_at=?2 WHERE url=?1",
            params![url, now],
        )?;
        transaction.execute(
            "UPDATE document_metadata SET last_crawled_at=?2, last_seen_at=?2 WHERE url=?1",
            params![url, now],
        )?;
        transaction.commit()?;
        Ok(())
    }

    pub fn mark_gone(&self, url: &str, reason: &str) -> Result<()> {
        let mut connection = self
            .connection
            .lock()
            .map_err(|_| anyhow::anyhow!("frontier lock poisoned"))?;
        let now = now_seconds();
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        transaction.execute(
            "UPDATE crawl_frontier SET state='failed', last_error=?2, updated_at=?3 WHERE url=?1",
            params![url, reason, now],
        )?;
        transaction.execute("DELETE FROM document_metadata WHERE url=?1", [url])?;
        transaction.commit()?;
        Ok(())
    }

    pub fn mark_skipped(&self, url: &str, reason: &str) -> Result<()> {
        self.set_state(url, "failed", Some(reason))
    }

    pub fn mark_retryable_failure(
        &self,
        url: &str,
        reason: &str,
        retry_after_secs: Option<u64>,
    ) -> Result<()> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| anyhow::anyhow!("frontier lock poisoned"))?;
        let now = now_seconds();
        let override_delay = retry_after_secs.map(|v| v.min(86_400) as i64);
        connection
            .execute(
                "UPDATE crawl_frontier
             SET state=CASE WHEN attempts>=?2 THEN 'failed' ELSE 'queued' END,
                 available_at=?3 + CASE
                   WHEN attempts>=?2 THEN 0
                   WHEN ?5 IS NOT NULL THEN ?5
                   ELSE MIN(3600, 5 * (1 << MIN(10, MAX(0, attempts-1)))) END,
                 last_error=?4, updated_at=?3
             WHERE url=?1 AND state='fetching'",
                params![url, MAX_ATTEMPTS, now, reason, override_delay],
            )
            .context("record crawl failure")?;
        Ok(())
    }

    pub fn set_domain_policy(
        &self,
        origin: &str,
        delay_secs: u64,
        crawl_budget: u64,
        window_secs: u64,
    ) -> Result<()> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| anyhow::anyhow!("frontier lock poisoned"))?;
        let now = now_seconds();
        connection
            .execute(
                "INSERT INTO domain_schedule
             (origin, window_started_at, request_delay_secs, crawl_budget, budget_window_secs)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(origin) DO UPDATE SET
               request_delay_secs=excluded.request_delay_secs,
               crawl_budget=excluded.crawl_budget,
               budget_window_secs=excluded.budget_window_secs",
                params![
                    origin,
                    now,
                    delay_secs.clamp(1, 3600) as i64,
                    crawl_budget.clamp(1, 100_000) as i64,
                    window_secs.clamp(60, 2_592_000) as i64
                ],
            )
            .context("configure per-domain crawl policy")?;
        Ok(())
    }

    fn set_state(&self, url: &str, state: &str, reason: Option<&str>) -> Result<()> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| anyhow::anyhow!("frontier lock poisoned"))?;
        connection
            .execute(
                "UPDATE crawl_frontier SET state=?2, last_error=?3, updated_at=?4
             WHERE url=?1",
                params![url, state, reason, now_seconds()],
            )
            .context("update crawl frontier state")?;
        Ok(())
    }

    #[cfg(test)]
    pub fn state_for_test(&self, url: &str) -> Result<Option<String>> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| anyhow::anyhow!("frontier lock poisoned"))?;
        Ok(connection
            .query_row(
                "SELECT state FROM crawl_frontier WHERE url=?1",
                [url],
                |row| row.get(0),
            )
            .optional()?)
    }
}

fn now_seconds() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_db(name: &str) -> String {
        std::env::temp_dir()
            .join(format!("search-{name}-{}.sqlite", std::process::id()))
            .to_string_lossy()
            .into_owned()
    }

    #[test]
    fn open_migrates_legacy_indexed_frontier_rows() {
        let path = temp_db("frontier-migration");
        let _ = std::fs::remove_file(&path);
        {
            let legacy = Connection::open(&path).unwrap();
            legacy
                .execute_batch(
                    "CREATE TABLE crawl_frontier (
                    url TEXT PRIMARY KEY NOT NULL,
                    origin TEXT NOT NULL,
                    state TEXT NOT NULL CHECK(state IN ('queued','fetching','indexed','failed')),
                    attempts INTEGER NOT NULL DEFAULT 0,
                    available_at INTEGER NOT NULL DEFAULT 0,
                    last_error TEXT,
                    created_at INTEGER NOT NULL,
                    updated_at INTEGER NOT NULL
                );
                INSERT INTO crawl_frontier
                    (url, origin, state, attempts, available_at, created_at, updated_at)
                VALUES ('https://legacy.test/', 'https://legacy.test', 'indexed', 1, 0, 1, 1);",
                )
                .unwrap();
        }
        let frontier = Frontier::open(&path).unwrap();
        assert_eq!(
            frontier
                .state_for_test("https://legacy.test/")
                .unwrap()
                .as_deref(),
            Some("queued")
        );
        assert_eq!(
            frontier.next_pending_seed().unwrap().as_deref(),
            Some("https://legacy.test/")
        );
        drop(frontier);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{path}-wal"));
        let _ = std::fs::remove_file(format!("{path}-shm"));
    }

    #[test]
    fn frontier_recovers_claimed_urls_after_reopen() {
        let path = temp_db("frontier-recovery");
        let _ = std::fs::remove_file(&path);
        let url = "https://example.com/";
        {
            let frontier = Frontier::open(&path).unwrap();
            frontier.enqueue(url, "https://example.com").unwrap();
            assert_eq!(
                frontier
                    .claim_next("https://example.com")
                    .unwrap()
                    .as_deref(),
                Some(url)
            );
            assert_eq!(
                frontier.state_for_test(url).unwrap().as_deref(),
                Some("fetching")
            );
        }
        {
            let frontier = Frontier::open(&path).unwrap();
            std::thread::sleep(std::time::Duration::from_secs(1));
            assert_eq!(
                frontier.state_for_test(url).unwrap().as_deref(),
                Some("queued")
            );
            assert_eq!(
                frontier
                    .claim_next("https://example.com")
                    .unwrap()
                    .as_deref(),
                Some(url)
            );
            frontier
                .mark_indexed(url, "https://example.com", "hash", None, None)
                .unwrap();
            assert_eq!(
                frontier.state_for_test(url).unwrap().as_deref(),
                Some("indexed")
            );
            assert_eq!(
                frontier
                    .document_metadata(url)
                    .unwrap()
                    .unwrap()
                    .content_hash,
                "hash"
            );
        }
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{path}-wal"));
        let _ = std::fs::remove_file(format!("{path}-shm"));
    }

    #[test]
    fn scheduler_requeues_documents_when_their_refresh_time_is_due() {
        let path = temp_db("frontier-refresh");
        let _ = std::fs::remove_file(&path);
        let frontier = Frontier::open(&path).unwrap();
        let url = "https://refresh.test/";
        let origin = "https://refresh.test";
        frontier.enqueue(url, origin).unwrap();
        assert!(frontier.claim_next(origin).unwrap().is_some());
        frontier
            .mark_indexed(url, origin, "fingerprint", None, None)
            .unwrap();
        assert_eq!(
            frontier.state_for_test(url).unwrap().as_deref(),
            Some("indexed")
        );
        assert_eq!(frontier.schedule_due_documents(0, 10).unwrap(), 1);
        assert_eq!(
            frontier.state_for_test(url).unwrap().as_deref(),
            Some("queued")
        );
        drop(frontier);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{path}-wal"));
        let _ = std::fs::remove_file(format!("{path}-shm"));
    }

    #[test]
    fn frontier_deduplicates_urls_and_enforces_domain_budget() {
        let path = temp_db("frontier-budget");
        let _ = std::fs::remove_file(&path);
        let frontier = Frontier::open(&path).unwrap();
        frontier
            .set_domain_policy("https://a.test", 1, 1, 3600)
            .unwrap();
        assert!(frontier
            .enqueue("https://a.test/1", "https://a.test")
            .unwrap());
        assert!(!frontier
            .enqueue("https://a.test/1", "https://a.test")
            .unwrap());
        assert!(frontier
            .enqueue("https://a.test/2", "https://a.test")
            .unwrap());
        assert!(frontier.claim_next("https://a.test").unwrap().is_some());
        assert!(frontier.claim_next("https://a.test").unwrap().is_none());
        drop(frontier);
        let _ = std::fs::remove_file(path);
    }
}
