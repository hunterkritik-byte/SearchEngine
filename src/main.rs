use anyhow::{anyhow, Context, Result};
use axum::{
    extract::{Query, State},
    http::StatusCode,
    response::{Html as AxumHtml, IntoResponse},
    routing::{get, post},
    Json, Router,
};
use futures_util::StreamExt;
use regex::Regex;
use reqwest::{header, Client};
use scraper::{Html, Selector};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    net::{IpAddr, SocketAddr},
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
use tantivy::{
    collector::TopDocs,
    doc,
    query::QueryParser,
    schema::{Field, Schema, Value, STORED, STRING, TEXT},
    Index, IndexReader, IndexWriter, TantivyDocument, Term,
};
use tokio::time::sleep;
mod frontier;
use frontier::Frontier;
use tracing::{error, info, warn};
use url::Url;

const USER_AGENT: &str = "SearchEngineBot/0.1 (+https://github.com/hunterkritik-byte/SearchEngine)";
const MAX_PAGE_BYTES: usize = 2 * 1024 * 1024;
const DEFAULT_MAX_PAGES: usize = 10;
const HARD_MAX_PAGES: usize = 50;

#[derive(Clone)]
struct AppState {
    index: Index,
    reader: IndexReader,
    writer: Arc<Mutex<IndexWriter>>,
    fields: Fields,
    frontier: Arc<Frontier>,
    crawl_lock: Arc<tokio::sync::Mutex<()>>,
}

#[derive(Clone, Copy)]
struct Fields {
    url: Field,
    title: Field,
    description: Field,
    body: Field,
}

#[derive(Deserialize)]
struct CrawlRequest {
    seed_url: String,
    max_pages: Option<usize>,
}

#[derive(Serialize)]
struct CrawlResponse {
    seed_url: String,
    indexed: usize,
    skipped: usize,
    message: String,
}

#[derive(Deserialize)]
struct SearchRequest {
    q: String,
    limit: Option<usize>,
    offset: Option<usize>,
}

#[derive(Serialize)]
struct SearchResponse {
    query: String,
    total_returned: usize,
    offset: usize,
    results: Vec<SearchResult>,
}

#[derive(Serialize)]
struct SearchResult {
    url: String,
    title: String,
    description: String,
    snippet: String,
    score: f32,
}

#[derive(Serialize)]
struct HealthResponse {
    status: &'static str,
    service: &'static str,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "search_engine=info".into()),
        )
        .init();

    let state = Arc::new(build_state("./data/index")?);
    start_frontier_worker(state.clone());
    let app = Router::new()
        .route("/", get(frontend))
        .route("/health", get(health))
        .route("/v1/search", get(search))
        .route("/v1/crawl", post(crawl))
        .with_state(state);

    // Keep the first milestone local-only until deployment hardening is complete.
    let address = "127.0.0.1:3000";
    let listener = tokio::net::TcpListener::bind(address).await?;
    info!(%address, "SearchEngine API listening");
    axum::serve(listener, app).await?;
    Ok(())
}

fn start_frontier_worker(state: Arc<AppState>) {
    tokio::spawn(async move {
        loop {
            if let Err(error) = state.frontier.schedule_due_documents(86_400, 100) {
                error!(%error, "could not schedule stale documents for refresh");
            }
            let pending = match state.frontier.next_pending_seed() {
                Ok(value) => value,
                Err(error) => {
                    error!(%error, "could not inspect persistent crawl frontier");
                    sleep(Duration::from_secs(10)).await;
                    continue;
                }
            };
            let Some(seed_text) = pending else {
                sleep(Duration::from_secs(10)).await;
                continue;
            };
            let _crawl_guard = state.crawl_lock.lock().await;
            let seed = match canonicalize_url(&seed_text) {
                Ok(seed) => seed,
                Err(error) => {
                    warn!(%error, "discarding invalid URL from persistent frontier");
                    sleep(Duration::from_secs(10)).await;
                    continue;
                }
            };
            if let Err(error) = validate_seed_url(&seed) {
                warn!(%error, url = %seed, "discarding unsafe URL from persistent frontier");
                let _ = state.frontier.mark_skipped(seed.as_str(), &error);
                continue;
            }
            match build_pinned_client(&seed).await {
                Ok(client) => {
                    if let Err(error) =
                        crawl_origin_with_client(&state, &client, seed, HARD_MAX_PAGES).await
                    {
                        error!(%error, "background crawl batch failed");
                    }
                }
                Err(error) => {
                    warn!(%error, url = %seed, "could not prepare client for resumed crawl")
                }
            }
            sleep(Duration::from_secs(2)).await;
        }
    });
}

fn build_state(path: impl AsRef<Path>) -> Result<AppState> {
    let mut builder = Schema::builder();
    let fields = Fields {
        url: builder.add_text_field("url", STRING | STORED),
        title: builder.add_text_field("title", TEXT | STORED),
        description: builder.add_text_field("description", TEXT | STORED),
        body: builder.add_text_field("body", TEXT | STORED),
    };
    let schema = builder.build();
    std::fs::create_dir_all(path.as_ref()).context("create index directory")?;
    let directory = tantivy::directory::MmapDirectory::open(path.as_ref())?;
    let index = Index::open_or_create(directory, schema)?;
    let writer = index.writer(50_000_000)?;
    let reader = index.reader()?;
    let frontier_path = path.as_ref().with_extension("frontier.sqlite");
    let frontier = Arc::new(Frontier::open(
        frontier_path
            .to_str()
            .context("frontier path is not valid UTF-8")?,
    )?);
    Ok(AppState {
        index,
        reader,
        writer: Arc::new(Mutex::new(writer)),
        fields,
        frontier,
        crawl_lock: Arc::new(tokio::sync::Mutex::new(())),
    })
}

async fn frontend() -> AxumHtml<&'static str> {
    AxumHtml(include_str!("../web/index.html"))
}

async fn health() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok",
        service: "search-engine",
    })
}

async fn search(
    State(state): State<Arc<AppState>>,
    Query(request): Query<SearchRequest>,
) -> Result<Json<SearchResponse>, ApiError> {
    let query_text = request.q.trim();
    if query_text.is_empty() || query_text.len() > 512 {
        return Err(ApiError::bad_request("q must contain 1 to 512 characters"));
    }
    let limit = request.limit.unwrap_or(10).clamp(1, 50);
    let offset = request.offset.unwrap_or(0).min(10_000);
    state.reader.reload().map_err(ApiError::internal)?;
    let searcher = state.reader.searcher();
    let mut parser = QueryParser::for_index(
        &state.index,
        vec![
            state.fields.title,
            state.fields.description,
            state.fields.body,
        ],
    );
    parser.set_field_boost(state.fields.title, 3.0);
    parser.set_field_boost(state.fields.description, 1.5);
    let parsed = parser
        .parse_query(query_text)
        .map_err(|_| ApiError::bad_request("query could not be parsed"))?;
    let hits = searcher
        .search(&parsed, &TopDocs::with_limit(limit).and_offset(offset))
        .map_err(ApiError::internal)?;

    let mut results = Vec::with_capacity(hits.len());
    for (score, address) in hits {
        let document: TantivyDocument = searcher.doc(address).map_err(ApiError::internal)?;
        results.push(SearchResult {
            url: stored_text(&document, state.fields.url),
            title: stored_text(&document, state.fields.title),
            description: stored_text(&document, state.fields.description),
            snippet: make_snippet(&stored_text(&document, state.fields.body), query_text, 240),
            score,
        });
    }
    Ok(Json(SearchResponse {
        query: query_text.to_owned(),
        total_returned: results.len(),
        offset,
        results,
    }))
}

fn make_snippet(body: &str, query: &str, max_chars: usize) -> String {
    let body = body.split_whitespace().collect::<Vec<_>>().join(" ");
    if body.is_empty() || max_chars == 0 {
        return String::new();
    }
    let lower = body.to_ascii_lowercase();
    let start = query
        .split_whitespace()
        .map(|term| term.trim_matches(|c: char| !c.is_alphanumeric()))
        .filter(|term| !term.is_empty())
        .filter_map(|term| lower.find(&term.to_lowercase()))
        .min()
        .unwrap_or(0);
    let mut char_start = body[..start]
        .char_indices()
        .map(|(i, _)| i)
        .next_back()
        .unwrap_or(0);
    char_start = char_start.saturating_sub(80);
    while !body.is_char_boundary(char_start) {
        char_start -= 1;
    }
    let tail = &body[char_start..];
    let mut end = tail
        .char_indices()
        .nth(max_chars)
        .map(|(i, _)| i)
        .unwrap_or(tail.len());
    while !tail.is_char_boundary(end) {
        end -= 1;
    }
    let prefix = if char_start > 0 { "…" } else { "" };
    let suffix = if char_start + end < body.len() {
        "…"
    } else {
        ""
    };
    format!("{prefix}{}{suffix}", tail[..end].trim())
}

fn stored_text(document: &TantivyDocument, field: Field) -> String {
    document
        .get_first(field)
        .and_then(|value| value.as_str())
        .unwrap_or_default()
        .to_owned()
}

async fn crawl(
    State(state): State<Arc<AppState>>,
    Json(request): Json<CrawlRequest>,
) -> Result<Json<CrawlResponse>, ApiError> {
    let _crawl_guard = state.crawl_lock.lock().await;
    let seed = canonicalize_url(&request.seed_url).map_err(ApiError::bad_request)?;
    validate_seed_url(&seed).map_err(ApiError::bad_request)?;
    let client = build_pinned_client(&seed)
        .await
        .map_err(ApiError::bad_request)?;
    let max_pages = request
        .max_pages
        .unwrap_or(DEFAULT_MAX_PAGES)
        .clamp(1, HARD_MAX_PAGES);
    let (indexed, skipped) = crawl_origin_with_client(&state, &client, seed.clone(), max_pages)
        .await
        .map_err(ApiError::internal)?;
    Ok(Json(CrawlResponse {
        seed_url: seed.to_string(),
        indexed,
        skipped,
        message: "Crawl batch finished. Pending URLs are persisted and processed by the background frontier worker."
            .into(),
    }))
}

fn canonicalize_url(raw: &str) -> std::result::Result<Url, String> {
    let mut url = Url::parse(raw).map_err(|_| "URL must be absolute".to_string())?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err("only http and https URLs are supported".into());
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err("URLs containing credentials are not accepted".into());
    }
    if let Some(host) = url.host_str() {
        if !host.starts_with('[') {
            let normalized = host.trim_end_matches('.').to_ascii_lowercase();
            url.set_host(Some(&normalized))
                .map_err(|_| "invalid URL host".to_string())?;
        }
    }
    // Url normalizes IDNs, host casing, dot segments and default ports. Fragments
    // are client-side identifiers and must not create duplicate crawl documents.
    url.set_fragment(None);
    Ok(url)
}

fn validate_seed_url(url: &Url) -> std::result::Result<(), String> {
    match url.host().ok_or("URL must contain a host")? {
        url::Host::Domain(host) => {
            if host.eq_ignore_ascii_case("localhost") || host.ends_with(".localhost") {
                return Err("local hosts are not crawlable".into());
            }
        }
        url::Host::Ipv4(ip) if is_non_public_ip(IpAddr::V4(ip)) => {
            return Err("non-public IP addresses are not crawlable".into());
        }
        url::Host::Ipv6(ip) if is_non_public_ip(IpAddr::V6(ip)) => {
            return Err("non-public IP addresses are not crawlable".into());
        }
        _ => {}
    }
    Ok(())
}

fn is_non_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            let o = ip.octets();
            ip.is_private()
                || ip.is_loopback()
                || ip.is_link_local()
                || ip.is_broadcast()
                || ip.is_unspecified()
                || ip.is_multicast()
                || o[0] == 0
                || o[0] >= 240
                || (o[0] == 100 && (o[1] & 0b1100_0000) == 0b0100_0000)
                || (o[0] == 192 && o[1] == 0 && o[2] == 0)
                || (o[0] == 192 && o[1] == 0 && o[2] == 2)
                || (o[0] == 192 && o[1] == 88 && o[2] == 99)
                || (o[0] == 198 && (o[1] == 18 || o[1] == 19))
                || (o[0] == 198 && o[1] == 51 && o[2] == 100)
                || (o[0] == 203 && o[1] == 0 && o[2] == 113)
        }
        IpAddr::V6(ip) => {
            let s = ip.segments();
            let global_unicast = s[0] & 0xe000 == 0x2000;
            let documentation = s[0] == 0x2001 && s[1] == 0x0db8;
            let teredo = s[0] == 0x2001 && s[1] == 0;
            !global_unicast
                || documentation
                || teredo
                || ip.is_loopback()
                || ip.is_unspecified()
                || ip.is_multicast()
                || ip
                    .to_ipv4_mapped()
                    .is_some_and(|v4| is_non_public_ip(IpAddr::V4(v4)))
        }
    }
}

async fn build_pinned_client(url: &Url) -> std::result::Result<Client, String> {
    let host = url.host().ok_or("URL must contain a host")?;
    let port = url.port_or_known_default().ok_or("URL has no known port")?;
    let (host_name, addresses, is_domain) = match host {
        url::Host::Domain(domain) => {
            let addresses = tokio::net::lookup_host((domain, port))
                .await
                .map_err(|_| "DNS resolution failed".to_string())?
                .collect::<Vec<_>>();
            (domain.to_owned(), addresses, true)
        }
        url::Host::Ipv4(ip) => (
            ip.to_string(),
            vec![SocketAddr::new(IpAddr::V4(ip), port)],
            false,
        ),
        url::Host::Ipv6(ip) => (
            ip.to_string(),
            vec![SocketAddr::new(IpAddr::V6(ip), port)],
            false,
        ),
    };
    validate_dns_addresses(&addresses)?;
    let mut unique = addresses;
    unique.sort_unstable();
    unique.dedup();
    let mut builder = Client::builder()
        .user_agent(USER_AGENT)
        .timeout(Duration::from_secs(15))
        .redirect(reqwest::redirect::Policy::none());
    if is_domain {
        builder = builder.resolve_to_addrs(&host_name, &unique);
    }
    builder
        .build()
        .map_err(|_| "could not construct DNS-pinned HTTP client".to_string())
}

fn validate_dns_addresses(addresses: &[SocketAddr]) -> std::result::Result<(), String> {
    if addresses.is_empty()
        || addresses
            .iter()
            .any(|address| is_non_public_ip(address.ip()))
    {
        return Err("DNS resolved to an empty or non-public address set".into());
    }
    Ok(())
}

async fn crawl_origin_with_client(
    state: &AppState,
    client: &Client,
    seed: Url,
    max_pages: usize,
) -> Result<(usize, usize)> {
    let origin = seed.origin().ascii_serialization();
    state.frontier.set_domain_policy(&origin, 1, 200, 86_400)?;
    state.frontier.enqueue_due(&origin, 86_400, 100)?;
    let robots_url = seed.join("/robots.txt")?;
    let robots_body = match client.get(robots_url).send().await {
        Ok(response) if response.status().is_success() => response.text().await.unwrap_or_default(),
        Ok(_) => String::new(),
        Err(error) => {
            warn!(%error, "could not retrieve robots.txt; leaving frontier queued");
            return Ok((0, 1));
        }
    };
    let robots = RobotsRules::parse(&robots_body, USER_AGENT);
    state.frontier.enqueue(seed.as_str(), &origin)?;
    let (mut indexed, mut skipped, mut processed) = (0, 0, 0);

    while processed < max_pages {
        if processed > 0 {
            sleep(Duration::from_secs(1)).await;
        }
        let Some(url_text) = state.frontier.claim_next(&origin)? else {
            break;
        };
        processed += 1;
        let url = Url::parse(&url_text)?;
        if url.origin().ascii_serialization() != origin || !robots.allows(url.path()) {
            state
                .frontier
                .mark_skipped(&url_text, "disallowed by origin or robots.txt")?;
            skipped += 1;
            continue;
        }
        let previous = state.frontier.document_metadata(&url_text)?;
        let mut page_request = client.get(url.clone());
        if let Some(metadata) = &previous {
            if let Some(etag) = &metadata.etag {
                page_request = page_request.header(header::IF_NONE_MATCH, etag);
            }
            if let Some(last_modified) = &metadata.last_modified {
                page_request = page_request.header(header::IF_MODIFIED_SINCE, last_modified);
            }
        }
        let response = match page_request.send().await {
            Ok(response) if response.status() == StatusCode::NOT_MODIFIED => {
                state.frontier.mark_not_modified(&url_text)?;
                continue;
            }
            Ok(response) if response.status().is_success() => response,
            Ok(response)
                if response.status() == StatusCode::NOT_FOUND
                    || response.status() == StatusCode::GONE =>
            {
                let reason = format!("HTTP {}", response.status());
                remove_indexed_document(state, &url_text)?;
                state.frontier.mark_gone(&url_text, &reason)?;
                skipped += 1;
                continue;
            }
            Ok(response)
                if response.status().as_u16() == 429 || response.status().is_server_error() =>
            {
                let retry_after = response
                    .headers()
                    .get(header::RETRY_AFTER)
                    .and_then(|value| value.to_str().ok())
                    .and_then(|value| value.parse::<u64>().ok());
                let reason = format!("HTTP {}", response.status());
                state
                    .frontier
                    .mark_retryable_failure(&url_text, &reason, retry_after)?;
                skipped += 1;
                continue;
            }
            Ok(response) => {
                let reason = format!("HTTP {}", response.status());
                state.frontier.mark_skipped(&url_text, &reason)?;
                skipped += 1;
                continue;
            }
            Err(error) => {
                warn!(url = %url, %error, "page request failed");
                state
                    .frontier
                    .mark_retryable_failure(&url_text, &error.to_string(), None)?;
                skipped += 1;
                continue;
            }
        };
        if response.url().origin().ascii_serialization() != origin {
            state
                .frontier
                .mark_skipped(&url_text, "response origin changed")?;
            skipped += 1;
            continue;
        }
        let is_html = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.to_ascii_lowercase().contains("text/html"));
        if !is_html {
            remove_indexed_document(state, &url_text)?;
            state
                .frontier
                .mark_gone(&url_text, "response is no longer HTML")?;
            skipped += 1;
            continue;
        }
        let etag = response
            .headers()
            .get(header::ETAG)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let last_modified = response
            .headers()
            .get(header::LAST_MODIFIED)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let bytes = match bounded_body(response).await {
            Ok(bytes) => bytes,
            Err(error) => {
                warn!(url = %url, %error, "page body rejected");
                state.frontier.mark_skipped(&url_text, &error.to_string())?;
                skipped += 1;
                continue;
            }
        };
        let html = String::from_utf8_lossy(&bytes);
        let page = extract_page(&url, &html);
        for link in &page.links {
            if link.origin().ascii_serialization() == origin && robots.allows(link.path()) {
                state.frontier.enqueue(link.as_str(), &origin)?;
            }
        }
        if page.body.trim().is_empty() {
            remove_indexed_document(state, &url_text)?;
            state
                .frontier
                .mark_gone(&url_text, "extracted page body is empty")?;
            skipped += 1;
            continue;
        }
        let content_hash = content_hash(&page);
        let changed = previous
            .as_ref()
            .map_or(true, |metadata| metadata.content_hash != content_hash);
        if changed {
            {
                let writer = state
                    .writer
                    .lock()
                    .map_err(|_| anyhow!("index writer lock poisoned"))?;
                writer.delete_term(Term::from_field_text(state.fields.url, url.as_str()));
                writer.add_document(doc!(
                    state.fields.url => url.as_str(),
                    state.fields.title => page.title,
                    state.fields.description => page.description,
                    state.fields.body => page.body
                ))?;
            }
            state
                .writer
                .lock()
                .map_err(|_| anyhow!("index writer lock poisoned"))?
                .commit()?;
            state.reader.reload()?;
            indexed += 1;
        } else {
            state.frontier.mark_not_modified(&url_text)?;
            info!(url = %url, "page unchanged; refreshed crawl timestamp");
            continue;
        }
        state.frontier.mark_indexed(
            &url_text,
            &origin,
            &content_hash,
            etag.as_deref(),
            last_modified.as_deref(),
        )?;
        info!(url = %url, indexed, "page indexed");
    }

    Ok((indexed, skipped))
}

fn content_hash(page: &ExtractedPage) -> String {
    let mut hasher = Sha256::new();
    hasher.update(page.title.as_bytes());
    hasher.update([0]);
    hasher.update(page.description.as_bytes());
    hasher.update([0]);
    hasher.update(page.body.as_bytes());
    format!("{:x}", hasher.finalize())
}

fn remove_indexed_document(state: &AppState, url: &str) -> Result<()> {
    {
        let writer = state
            .writer
            .lock()
            .map_err(|_| anyhow!("index writer lock poisoned"))?;
        writer.delete_term(Term::from_field_text(state.fields.url, url));
    }
    state
        .writer
        .lock()
        .map_err(|_| anyhow!("index writer lock poisoned"))?
        .commit()?;
    state.reader.reload()?;
    Ok(())
}
async fn bounded_body(response: reqwest::Response) -> Result<Vec<u8>> {
    let mut stream = response.bytes_stream();
    let mut body = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        if body.len() + chunk.len() > MAX_PAGE_BYTES {
            return Err(anyhow!("response exceeds {MAX_PAGE_BYTES} byte limit"));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

struct ExtractedPage {
    title: String,
    description: String,
    body: String,
    links: Vec<Url>,
}

fn extract_page(page_url: &Url, html: &str) -> ExtractedPage {
    let document = Html::parse_document(html);
    let title_selector = Selector::parse("title").expect("static selector");
    let description_selector =
        Selector::parse(r#"meta[name="description"]"#).expect("static selector");
    let body_selector = Selector::parse("body").expect("static selector");
    let link_selector = Selector::parse("a[href]").expect("static selector");
    let title = document
        .select(&title_selector)
        .next()
        .map(|node| node.text().collect::<Vec<_>>().join(" "))
        .unwrap_or_default()
        .trim()
        .to_owned();
    let description = document
        .select(&description_selector)
        .next()
        .and_then(|node| node.value().attr("content"))
        .unwrap_or_default()
        .trim()
        .to_owned();
    let body = document
        .select(&body_selector)
        .next()
        .map(|node| node.text().collect::<Vec<_>>().join(" "))
        .unwrap_or_default()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let mut links = Vec::new();
    for node in document.select(&link_selector) {
        if let Some(href) = node.value().attr("href") {
            if let Ok(joined) = page_url.join(href) {
                if let Ok(link) = canonicalize_url(joined.as_str()) {
                    if matches!(link.scheme(), "http" | "https")
                        && link.username().is_empty()
                        && link.password().is_none()
                    {
                        links.push(link);
                    }
                }
            }
        }
    }
    ExtractedPage {
        title,
        description,
        body,
        links,
    }
}

type RobotsRule = (bool, String);
type RobotsGroup = (Vec<String>, Vec<RobotsRule>);

struct RobotsRules {
    rules: Vec<RobotsRule>,
}

impl RobotsRules {
    fn parse(content: &str, user_agent: &str) -> Self {
        let mut groups: Vec<RobotsGroup> = Vec::new();
        let (mut agents, mut rules, mut saw_rule) = (Vec::new(), Vec::new(), false);
        for raw_line in content.lines() {
            let line = raw_line.split('#').next().unwrap_or("").trim();
            let Some((key, value)) = line.split_once(':') else {
                continue;
            };
            let (key, value) = (key.trim().to_ascii_lowercase(), value.trim());
            if key == "user-agent" {
                if saw_rule {
                    groups.push((agents, rules));
                    agents = Vec::new();
                    rules = Vec::new();
                    saw_rule = false;
                }
                agents.push(value.to_ascii_lowercase());
            } else if key == "allow" || key == "disallow" {
                saw_rule = true;
                if !value.is_empty() {
                    rules.push((key == "allow", value.to_owned()));
                }
            }
        }
        if !agents.is_empty() {
            groups.push((agents, rules));
        }
        let agent = user_agent
            .split('/')
            .next()
            .unwrap_or(user_agent)
            .to_ascii_lowercase();
        let specific = groups
            .iter()
            .filter(|(agents, _)| agents.iter().any(|a| a != "*" && agent.contains(a)))
            .map(|(_, rules)| rules.clone())
            .collect::<Vec<_>>();
        let selected = if specific.is_empty() {
            groups
                .iter()
                .filter(|(agents, _)| agents.iter().any(|a| a == "*"))
                .map(|(_, rules)| rules.clone())
                .collect::<Vec<_>>()
        } else {
            specific
        };
        Self {
            rules: selected.into_iter().flatten().collect(),
        }
    }

    fn allows(&self, path: &str) -> bool {
        self.rules
            .iter()
            .filter(|(_, pattern)| robots_pattern_matches(path, pattern))
            .max_by_key(|(allow, pattern)| (pattern.trim_end_matches(char::from(36)).len(), *allow))
            .map(|(allow, _)| *allow)
            .unwrap_or(true)
    }
}

fn robots_pattern_matches(path: &str, pattern: &str) -> bool {
    let end_marker = char::from(36).to_string();
    let anchored_end = pattern.ends_with(&end_marker);
    let body = pattern.strip_suffix(&end_marker).unwrap_or(pattern);
    let mut expression = String::from("^");
    for (index, part) in body.split('*').enumerate() {
        if index > 0 {
            expression.push_str(".*");
        }
        expression.push_str(&regex::escape(part));
    }
    if anchored_end {
        expression.push('$');
    }
    Regex::new(&expression).is_ok_and(|matcher| matcher.is_match(path))
}

#[derive(Debug)]
struct ApiError {
    status: StatusCode,
    message: String,
}

impl ApiError {
    fn bad_request(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            message: message.into(),
        }
    }
    fn internal(error: impl std::fmt::Display) -> Self {
        error!(%error, "request failed");
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: "internal server error".into(),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> axum::response::Response {
        (
            self.status,
            Json(serde_json::json!({ "error": self.message })),
        )
            .into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn content_hash_changes_when_extracted_document_changes() {
        let url = Url::parse("https://example.com/").unwrap();
        let first = extract_page(
            &url,
            "<html><head><title>First</title></head><body>alpha</body></html>",
        );
        let same = extract_page(
            &url,
            "<html><head><title>First</title></head><body>alpha</body></html>",
        );
        let changed = extract_page(
            &url,
            "<html><head><title>Second</title></head><body>beta</body></html>",
        );
        assert_eq!(content_hash(&first), content_hash(&same));
        assert_ne!(content_hash(&first), content_hash(&changed));
    }

    #[test]
    fn robots_uses_longest_match_and_allow_wins_ties() {
        let rules = RobotsRules::parse(
            "User-agent: *\nDisallow: /private\nAllow: /private/public\n",
            USER_AGENT,
        );
        assert!(!rules.allows("/private/account"));
        assert!(rules.allows("/private/public/page"));
        assert!(rules.allows("/about"));
    }

    #[test]
    fn robots_supports_wildcards_and_end_anchors() {
        let rules = RobotsRules::parse("User-agent: *\nDisallow: /private/*/draft$\n", USER_AGENT);
        assert!(!rules.allows("/private/team/draft"));
        assert!(rules.allows("/private/team/draft/revision"));
    }

    #[test]
    fn rejects_non_public_seed_hosts() {
        assert!(canonicalize_url("http://localhost/admin")
            .and_then(|u| validate_seed_url(&u).map(|_| u))
            .is_err());
        assert!(canonicalize_url("http://127.0.0.1/")
            .and_then(|u| validate_seed_url(&u).map(|_| u))
            .is_err());
        assert!(canonicalize_url("https://example.com/")
            .and_then(|u| validate_seed_url(&u).map(|_| u))
            .is_ok());
    }

    #[test]
    fn canonicalization_removes_fragments_and_normalizes_host_and_default_port() {
        let url = canonicalize_url("HTTP://ExAmPlE.COM:80/a/../b#section").unwrap();
        assert_eq!(url.as_str(), "http://example.com/b");
    }

    #[test]
    fn canonicalization_preserves_query_semantics() {
        let url = canonicalize_url("https://example.com/search?b=2&a=1#top").unwrap();
        assert_eq!(url.as_str(), "https://example.com/search?b=2&a=1");
    }

    #[test]
    fn rejects_mixed_public_and_private_dns_answers() {
        let addresses = [
            "8.8.8.8:443".parse().unwrap(),
            "127.0.0.1:443".parse().unwrap(),
        ];
        assert!(validate_dns_addresses(&addresses).is_err());
        assert!(validate_dns_addresses(&[]).is_err());
        assert!(validate_dns_addresses(&["8.8.8.8:443".parse().unwrap()]).is_ok());
    }

    #[test]
    fn rejects_reserved_and_special_use_ip_ranges() {
        for ip in [
            "224.0.0.1",
            "192.0.2.1",
            "198.51.100.2",
            "203.0.113.3",
            "240.0.0.1",
            "100.64.0.1",
            "2001:db8::1",
            "ff02::1",
        ] {
            assert!(
                is_non_public_ip(ip.parse().unwrap()),
                "expected {ip} to be rejected"
            );
        }
        assert!(!is_non_public_ip("8.8.8.8".parse().unwrap()));
        assert!(!is_non_public_ip("2606:4700:4700::1111".parse().unwrap()));
    }

    #[tokio::test]
    async fn document_lifecycle_updates_changed_pages_and_removes_gone_urls() {
        use axum::{response::IntoResponse, routing::get, Router};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let version = Arc::new(AtomicUsize::new(0));
        let handler_version = version.clone();
        let fixture = Router::new()
            .route("/robots.txt", get(|| async { "User-agent: *\nAllow: /" }))
            .route("/", get(move || {
                let version = handler_version.load(Ordering::SeqCst);
                async move {
                    match version {
                        0 => axum::response::Html("<html><head><title>Version One</title></head><body>oldtoken lifecycle</body></html>").into_response(),
                        1 => axum::response::Html("<html><head><title>Version Two</title></head><body>newtoken lifecycle</body></html>").into_response(),
                        _ => (StatusCode::NOT_FOUND, "gone").into_response(),
                    }
                }
            }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, fixture).await.unwrap() });
        let path = std::env::temp_dir().join(format!("search-lifecycle-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        let state = build_state(&path).unwrap();
        let client = Client::builder()
            .user_agent(USER_AGENT)
            .timeout(Duration::from_secs(3))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let seed = Url::parse(&format!("http://{address}/")).unwrap();
        let origin = seed.origin().ascii_serialization();

        assert_eq!(
            crawl_origin_with_client(&state, &client, seed.clone(), 1)
                .await
                .unwrap()
                .0,
            1
        );
        let old = search(
            State(Arc::new(state.clone())),
            Query(SearchRequest {
                q: "oldtoken".into(),
                limit: Some(5),
                offset: Some(0),
            }),
        )
        .await
        .unwrap()
        .0;
        assert_eq!(old.total_returned, 1);

        version.store(1, Ordering::SeqCst);
        state.frontier.enqueue_due(&origin, 0, 10).unwrap();
        sleep(Duration::from_secs(1)).await;
        assert_eq!(
            crawl_origin_with_client(&state, &client, seed.clone(), 1)
                .await
                .unwrap()
                .0,
            1
        );
        let old = search(
            State(Arc::new(state.clone())),
            Query(SearchRequest {
                q: "oldtoken".into(),
                limit: Some(5),
                offset: Some(0),
            }),
        )
        .await
        .unwrap()
        .0;
        let new = search(
            State(Arc::new(state.clone())),
            Query(SearchRequest {
                q: "newtoken".into(),
                limit: Some(5),
                offset: Some(0),
            }),
        )
        .await
        .unwrap()
        .0;
        assert_eq!(old.total_returned, 0);
        assert_eq!(new.total_returned, 1);

        version.store(2, Ordering::SeqCst);
        state.frontier.enqueue_due(&origin, 0, 10).unwrap();
        sleep(Duration::from_secs(1)).await;
        crawl_origin_with_client(&state, &client, seed, 1)
            .await
            .unwrap();
        let removed = search(
            State(Arc::new(state.clone())),
            Query(SearchRequest {
                q: "newtoken".into(),
                limit: Some(5),
                offset: Some(0),
            }),
        )
        .await
        .unwrap()
        .0;
        assert_eq!(removed.total_returned, 0);

        server.abort();
        let _ = std::fs::remove_dir_all(path);
    }

    #[tokio::test]
    async fn fixture_server_crawl_indexes_searchable_content() {
        use axum::{routing::get, Router};
        use std::sync::atomic::{AtomicUsize, Ordering};

        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let fixture = Router::new()
            .route("/robots.txt", get(|| async { "User-agent: *\\nAllow: /" }))
            .route("/", get(|| async {
                axum::response::Html("<html><head><title>Fixture Search</title></head><body>fixturetoken crawlerintegration</body></html>")
            }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, fixture).await.unwrap() });

        let path = std::env::temp_dir().join(format!(
            "search-engine-fixture-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let state = build_state(&path).unwrap();
        let client = Client::builder()
            .user_agent(USER_AGENT)
            .timeout(Duration::from_secs(3))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let seed = Url::parse(&format!("http://{address}/")).unwrap();
        let result = crawl_origin_with_client(&state, &client, seed, 1)
            .await
            .unwrap();
        assert_eq!(result.0, 1);

        let response = search(
            State(Arc::new(state)),
            Query(SearchRequest {
                q: "fixturetoken".into(),
                limit: Some(5),
                offset: Some(0),
            }),
        )
        .await
        .unwrap()
        .0;
        assert_eq!(response.total_returned, 1);
        assert_eq!(response.results[0].title, "Fixture Search");
        assert!(response.results[0].snippet.contains("fixturetoken"));

        server.abort();
        let _ = std::fs::remove_dir_all(path);
    }

    #[test]
    fn extracts_document_metadata_and_links() {
        let url = Url::parse("https://example.com/").unwrap();
        let page = extract_page(&url,
            "<html><head><title>Example title</title><meta name='description' content='A description'></head><body><p>Search engine test</p><a href='/docs'>Docs</a></body></html>");
        assert_eq!(page.title, "Example title");
        assert!(page.body.contains("Search engine test"));
        assert_eq!(page.links[0].as_str(), "https://example.com/docs");
    }
}
