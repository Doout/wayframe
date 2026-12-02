//! Closed-loop HTTP/1 forwarding benchmark with an ephemeral loopback backend and proxy.
use anyhow::{ensure, Result};
use axum::{body::Body, response::IntoResponse, Router};
use bytes::Bytes;
use futures_util::{stream, StreamExt};
use http::{Request, StatusCode};
use serde_json::{json, Value};
use std::{net::SocketAddr, time::Instant};
use tokio::net::TcpListener;
use wayframe_http::forward::{Forwarder, HeaderPolicy, Origin};

async fn serve(app: Router) -> Result<SocketAddr> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    tokio::spawn(async move { axum::serve(listener, app).await });
    Ok(addr)
}

async fn trial(
    client: &reqwest::Client,
    url: &str,
    expected: &Bytes,
    requests: usize,
    concurrency: usize,
) -> (Value, usize) {
    let start = Instant::now();
    let calls = stream::iter(0..requests).map(|_| async {
        let start = Instant::now();
        let res = client.get(url).send().await?.error_for_status()?;
        ensure!(res.bytes().await? == *expected, "unexpected payload");
        Ok::<_, anyhow::Error>(start.elapsed().as_nanos() as u64)
    });
    let mut calls = calls.buffer_unordered(concurrency);
    let mut samples = Vec::with_capacity(requests);
    let mut errors = Vec::new();
    while let Some(result) = calls.next().await {
        match result {
            Ok(ns) => samples.push(ns),
            Err(err) => errors.push(err.to_string()),
        }
    }
    let elapsed_ns = start.elapsed().as_nanos();
    let mut sorted = samples.clone();
    sorted.sort_unstable();
    let percentile = |n: usize| sorted.get((sorted.len() * n).div_ceil(100).saturating_sub(1));
    let failures = errors.len();
    (
        json!({"elapsed_ns": elapsed_ns, "p50_ns": percentile(50), "p95_ns": percentile(95),
        "p99_ns": percentile(99), "success_ns": samples, "errors": errors}),
        failures,
    )
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    let args: Vec<usize> = std::env::args()
        .skip(1)
        .map(|s| s.parse())
        .collect::<Result<_, _>>()?;
    ensure!(
        args.len() <= 4,
        "usage: forward_cost [requests [rounds [concurrency [payload_bytes]]]]"
    );
    let [requests, rounds, concurrency, size] =
        std::array::from_fn(|i| args.get(i).copied().unwrap_or([1000, 5, 8, 128][i]));
    ensure!(
        requests > 0 && rounds > 0 && concurrency > 0,
        "counts must be positive"
    );
    let expected = Bytes::from(vec![b'X'; size]);
    let payload = expected.clone();
    let backend = serve(Router::new().fallback(move || {
        let data = payload.clone();
        async move { data }
    }))
    .await?;
    let origin: Origin = format!("http://{backend}").parse()?;
    let forwarder = Forwarder::new(HeaderPolicy::Proxy)?;
    let proxy = serve(Router::new().fallback(move |req: Request<Body>| {
        let origin = origin.clone();
        let forwarder = forwarder.clone();
        async move {
            forwarder
                .forward(&origin, req)
                .await
                .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
        }
    }))
    .await?;
    let endpoints = [
        ("direct", format!("http://{backend}/")),
        ("proxy", format!("http://{proxy}/")),
    ];
    let client = reqwest::Client::builder().no_proxy().http1_only().build()?;
    let mut trials = Vec::new();
    let mut failures = 0;
    for round in 0..rounds {
        for i in 0..2 {
            let (name, url) = &endpoints[(round + i) % 2];
            let (_, warm_errors) =
                trial(&client, url, &expected, concurrency * 2, concurrency).await;
            let (report, run_errors) = trial(&client, url, &expected, requests, concurrency).await;
            failures += warm_errors + run_errors;
            trials.push(json!({"round": round+1, "path": name, "warmup_errors": warm_errors, "timed": report}));
        }
    }
    println!(
        "{}",
        serde_json::to_string(&json!({"requests_per_path_per_round": requests,
        "rounds": rounds, "concurrency": concurrency, "payload_bytes": size, "trials": trials}))?
    );
    ensure!(failures == 0, "{failures} calls failed");
    Ok(())
}
