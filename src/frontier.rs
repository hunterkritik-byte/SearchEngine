use anyhow::{Context, Result};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

const MAX_ATTEMPTS: u32 = 4;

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
                 ON crawl_frontier(origin, state, available_at, created_at);",
            )
            .context("initialize crawl frontier schema")?;
        // A process may have stopped after claiming a URL. Re-queue those leases.
        let now = now_seconds();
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
        let changed = connection
            .execute(
                "INSERT OR IGNORE INTO crawl_frontier
             (url, origin, state, attempts, available_at, created_at, updated_at)
             VALUES (?1, ?2, 'queued', 0, ?3, ?3, ?3)",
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
        Ok(connection
            .query_row(
                "SELECT url FROM crawl_frontier
             WHERE state='queued' AND available_at<=?1
             ORDER BY created_at, url LIMIT 1",
                [now_seconds()],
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
        let url: Option<String> = transaction
            .query_row(
                "SELECT url FROM crawl_frontier
             WHERE origin=?1 AND state='queued' AND available_at<=?2
             ORDER BY created_at, url LIMIT 1",
                params![origin, now],
                |row| row.get(0),
            )
            .optional()?;
        if let Some(ref url) = url {
            transaction.execute(
                "UPDATE crawl_frontier SET state='fetching', attempts=attempts+1, updated_at=?2
                 WHERE url=?1 AND state='queued'",
                params![url, now],
            )?;
        }
        transaction.commit()?;
        Ok(url)
    }

    pub fn mark_indexed(&self, url: &str) -> Result<()> {
        self.set_state(url, "indexed", None, 0)
    }

    pub fn mark_skipped(&self, url: &str, reason: &str) -> Result<()> {
        self.set_state(url, "failed", Some(reason), 0)
    }

    pub fn mark_retryable_failure(&self, url: &str, reason: &str) -> Result<()> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| anyhow::anyhow!("frontier lock poisoned"))?;
        let now = now_seconds();
        connection.execute(
            "UPDATE crawl_frontier
             SET state=CASE WHEN attempts>=?2 THEN 'failed' ELSE 'queued' END,
                 available_at=?3 + CASE WHEN attempts>=?2 THEN 0 ELSE MIN(300, 5 * (1 << (attempts-1))) END,
                 last_error=?4, updated_at=?3
             WHERE url=?1 AND state='fetching'",
            params![url, MAX_ATTEMPTS, now, reason],
        ).context("record crawl failure")?;
        Ok(())
    }

    fn set_state(&self, url: &str, state: &str, reason: Option<&str>, delay: i64) -> Result<()> {
        let connection = self
            .connection
            .lock()
            .map_err(|_| anyhow::anyhow!("frontier lock poisoned"))?;
        connection
            .execute(
                "UPDATE crawl_frontier SET state=?2, last_error=?3, available_at=?4, updated_at=?4
             WHERE url=?1",
                params![url, state, reason, now_seconds() + delay],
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

    #[test]
    fn frontier_recovers_claimed_urls_after_reopen() {
        let path =
            std::env::temp_dir().join(format!("search-frontier-{}.sqlite", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let url = "https://example.com/";
        {
            let frontier = Frontier::open(path.to_str().unwrap()).unwrap();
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
            let frontier = Frontier::open(path.to_str().unwrap()).unwrap();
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
            frontier.mark_indexed(url).unwrap();
            assert_eq!(
                frontier.state_for_test(url).unwrap().as_deref(),
                Some("indexed")
            );
        }
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(path.with_extension("sqlite-wal"));
        let _ = std::fs::remove_file(path.with_extension("sqlite-shm"));
    }

    #[test]
    fn frontier_deduplicates_canonical_urls() {
        let path = std::env::temp_dir().join(format!(
            "search-frontier-dedupe-{}.sqlite",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        let frontier = Frontier::open(path.to_str().unwrap()).unwrap();
        assert!(frontier
            .enqueue("https://example.com/", "https://example.com")
            .unwrap());
        assert!(!frontier
            .enqueue("https://example.com/", "https://example.com")
            .unwrap());
        drop(frontier);
        let _ = std::fs::remove_file(path);
    }
}
