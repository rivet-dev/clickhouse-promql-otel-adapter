//! Queries rotate across comma-separated replicas, and a replica whose
//! connection fails hands the query to the next one.

use axum::{Router, extract::State, http::StatusCode, routing::post};
use clickhouse_promql::storage::Store;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

async fn ok(State(requests): State<Arc<AtomicUsize>>) -> &'static str {
    requests.fetch_add(1, Ordering::SeqCst);
    "1\n"
}

async fn replica() -> (String, Arc<AtomicUsize>) {
    let requests = Arc::new(AtomicUsize::new(0));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let router = Router::new()
        .route("/", post(ok))
        .with_state(requests.clone());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (url, requests)
}

/// A replica that answers every query with a ClickHouse error, counting the
/// queries it was sent.
async fn failing() -> (String, Arc<AtomicUsize>) {
    // The use_statistics probe succeeds, so it is asked once and the
    // queries that follow alternate between the replicas.
    async fn error(State(queries): State<Arc<AtomicUsize>>, body: String) -> StatusCode {
        if body != "SELECT 2" {
            return StatusCode::OK;
        }
        queries.fetch_add(1, Ordering::SeqCst);
        StatusCode::INTERNAL_SERVER_ERROR
    }
    let queries = Arc::new(AtomicUsize::new(0));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let router = Router::new()
        .route("/", post(error))
        .with_state(queries.clone());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (url, queries)
}

/// A local URL that refuses connections: port 1 has no listener.
const CLOSED: &str = "http://127.0.0.1:1";

fn store(urls: &[&str]) -> Store {
    Store::new(urls.join(" , "), "otel".into(), "reader".into(), "".into()).unwrap()
}

#[tokio::test]
async fn queries_rotate_across_replicas() {
    let (a, a_requests) = replica().await;
    let (b, b_requests) = replica().await;
    let store = store(&[&a, &b]);
    for _ in 0..20 {
        store.query("SELECT 1", &[]).await.unwrap();
    }
    // 20 queries plus the one-time use_statistics probe, split evenly.
    let (a, b) = (
        a_requests.load(Ordering::SeqCst),
        b_requests.load(Ordering::SeqCst),
    );
    assert_eq!(a + b, 21);
    assert!(a.abs_diff(b) <= 1, "uneven split: {a} and {b}");
}

#[tokio::test]
async fn an_unreachable_replica_hands_the_query_to_the_next() {
    let (up, requests) = replica().await;
    let store = store(&[CLOSED, &up]);
    for _ in 0..10 {
        store.query("SELECT 1", &[]).await.unwrap();
    }
    assert_eq!(requests.load(Ordering::SeqCst), 11);
}

#[tokio::test]
async fn concurrent_queries_never_retry_onto_the_unreachable_replica() {
    let (up, _) = replica().await;
    let store = store(&[CLOSED, &up]);
    let tasks: Vec<_> = (0..50)
        .map(|_| {
            let store = store.clone();
            tokio::spawn(async move { store.query("SELECT 1", &[]).await })
        })
        .collect();
    for task in tasks {
        task.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn a_clickhouse_error_is_not_retried_on_another_replica() {
    let (bad, bad_queries) = failing().await;
    let (good, good_requests) = replica().await;
    let store = store(&[&bad, &good]);
    let mut failures = 0;
    for _ in 0..10 {
        if store.query("SELECT 2", &[]).await.is_err() {
            failures += 1;
        }
    }
    // Each failed query reached only the failing replica.
    assert_eq!(bad_queries.load(Ordering::SeqCst), failures);
    assert!(failures > 0);
    // The good replica saw only the other queries, plus at most the probe.
    assert!(good_requests.load(Ordering::SeqCst) <= 10 - failures + 1);
}

#[test]
fn an_empty_replica_entry_is_rejected() {
    for url in ["", "http://a:8123,", "http://a:8123,,http://b:8123"] {
        assert!(Store::new(url.into(), "otel".into(), "reader".into(), "".into()).is_err());
    }
}
