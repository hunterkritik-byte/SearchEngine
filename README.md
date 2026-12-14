# SearchEngine

An independent, open-source web search engine built from the ground up.

The goal is to build a transparent search system with its own crawler, document pipeline, index, ranking and user-facing search experience. AI-assisted retrieval may be added later, but ordinary search results remain independently useful and source-grounded.

## Current milestone: local end-to-end engine

This branch contains the first working service implementation:

- **Crawler:** fetches a seed origin, follows same-origin links, applies robots.txt allow/disallow rules (including wildcard and end-anchor patterns), uses a conservative one-request-per-second delay, and stores discovered URLs in a SQLite crawl frontier.
- **Document extraction:** extracts page title, description, body text and links from HTML.
- **Index:** stores documents in a persistent local Tantivy index.
- **Crawl state:** persists queued, fetching, indexed and failed URL states in `./data/index.frontier.sqlite`; interrupted fetching leases are returned to the queue on process startup. Transient network/5xx failures use bounded exponential retry (up to four attempts).
- **Ranking:** uses Tantivy's BM25 retrieval with a 3× title boost and 1.5× description boost.
- **Result presentation:** generates contextual body snippets and supports bounded offset pagination (`limit` 1–50; `offset` 0–10,000).
- **API:** exposes health, crawl and search endpoints.
- **Bounds:** caps each crawl at 50 pages and each downloaded HTML body at 2 MiB; does not follow redirects; accepts only HTTP(S) seeds and rejects localhost and non-public IP literals.

This is an early, single-process prototype—not a web-scale search index. The crawler validates DNS answers and pins them into its HTTP client, disables redirects, and is intentionally bound to `127.0.0.1`. Pending URLs survive restarts and are automatically picked up by a single-process background worker. The worker serializes crawl batches with API-triggered crawls; distributed worker coordination is not yet implemented. Do not expose it directly to the public internet until network egress controls, authentication, abuse protection, multi-worker coordination, and operational limits are implemented and reviewed.

## Run locally

Requirements: stable Rust toolchain.

```bash
cargo fmt --all
cargo test --all-targets
cargo run
```

The API listens on `http://127.0.0.1:3000`, stores its index under `./data/index`, and stores crawl state in `./data/index.frontier.sqlite`.

## API

Check service health:

```bash
curl http://127.0.0.1:3000/health
```

Crawl a small number of pages from a site you are authorized to crawl:

```bash
curl -X POST http://127.0.0.1:3000/v1/crawl \
  -H 'content-type: application/json' \
  -d '{"seed_url":"https://example.com/","max_pages":5}'
```

Search indexed documents:

```bash
curl --get http://127.0.0.1:3000/v1/search \
  --data-urlencode 'q=example domain' \
  --data-urlencode 'limit=10'
```

Search response fields include the URL, title, description, contextual snippet and retrieval score. Use `offset` with `limit` for pagination. Body text is stored in the local index to generate snippets. The score is a ranking signal, not a calibrated relevance probability.

## Development

CI runs formatting checks, Clippy and tests on pushes to `main` and `work/**`, and on pull requests.

Planned next steps:

1. Validate the implementation with CI and integration tests against a local fixture server.
2. Add safe DNS resolution/pinning and robust URL canonicalization.
3. Add distributed worker coordination, durable per-host rate-limit state and richer crawl lifecycle management.
4. Add search evaluation datasets and relevance metrics before tuning ranking.
5. Build the search UI and operational deployment.
6. Add link/freshness signals and, later, semantic retrieval with citations.

## License

Apache-2.0 (to be added with the repository license file).
