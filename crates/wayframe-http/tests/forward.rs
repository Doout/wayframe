use axum::{
    body::{to_bytes, Body},
    extract::ConnectInfo,
    response::Response,
    Router,
};
use bytes::Bytes;
use http::{header, Request, Version};
use http_body_util::BodyExt;
use std::{net::SocketAddr, sync::Arc};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use wayframe_http::{
    forward::{Forwarder, HeaderPolicy, Origin},
    hold_response,
};

#[tokio::test]
async fn forwarding_preserves_client_credentials_only_when_configured_and_reuses_connections() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream = listener.local_addr().unwrap();
    let origin = format!("http://{upstream}").parse::<Origin>().unwrap();
    let app = Router::new().fallback(
        move |peer: ConnectInfo<SocketAddr>, req: Request<Body>| async move {
            let (parts, body) = req.into_parts();
            assert_eq!(parts.method, "POST");
            assert_eq!(parts.version, Version::HTTP_11);
            assert_eq!(parts.headers[header::HOST], upstream.to_string());
            match parts.uri.path() {
                "/foo" => {
                    assert_eq!(parts.uri.query(), Some("q=1&name=two"));
                    assert_eq!(parts.headers[header::ACCEPT], "*/*");
                }
                "/foo%20bar" => {
                    assert_eq!(parts.uri.query(), Some("q=1%2F2"));
                    assert_eq!(parts.headers[header::ACCEPT], "application/json");
                }
                path => panic!("unexpected path {path}"),
            }
            assert!(!parts.headers.contains_key("x-secret"));
            assert!(!parts.headers.contains_key("x-forwarded-for"));
            assert_eq!(to_bytes(body, 128).await.unwrap(), "payload");
            let auth = parts
                .headers
                .get(header::AUTHORIZATION)
                .is_some_and(|v| v == "Bearer demo");
            let cookie = parts
                .headers
                .get(header::COOKIE)
                .is_some_and(|v| v == "a=b");
            assert_eq!(auth, cookie);
            Response::builder()
                .status(307)
                .header(header::SET_COOKIE, "a=new")
                .header(header::LOCATION, "/unexpected")
                .body(Body::from(format!("{auth} {}", peer.0)))
                .unwrap()
        },
    );
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await
        .unwrap()
    });
    for policy in [HeaderPolicy::Gateway, HeaderPolicy::Proxy] {
        let pass = policy == HeaderPolicy::Proxy;
        let forwarder = Forwarder::new(policy).unwrap();
        let mut observed = Vec::new();
        for (uri, accept) in [
            ("/foo?q=1&name=two", None),
            ("/foo%20bar?q=1%2F2", Some("application/json")),
        ] {
            let mut request = Request::post(uri)
                .version(Version::HTTP_2)
                .header(header::HOST, "client.invalid")
                .header(header::AUTHORIZATION, "Bearer demo")
                .header(header::COOKIE, "a=b")
                .header(header::CONNECTION, "x-secret")
                .header("x-secret", "private")
                .header("x-forwarded-for", "client.invalid");
            if let Some(accept) = accept {
                request = request.header(header::ACCEPT, accept);
            }
            let req = request.body(Body::from("payload")).unwrap();
            let res = forwarder.forward(&origin, req).await.unwrap();
            assert_eq!(res.status(), 307);
            assert_eq!(res.headers().contains_key(header::SET_COOKIE), pass);
            observed.push(
                String::from_utf8(to_bytes(res.into_body(), 128).await.unwrap().to_vec()).unwrap(),
            );
        }
        assert!(observed[0].starts_with(&format!("{pass} ")));
        assert_eq!(observed[0], observed[1]);
    }
    server.abort();
}

#[tokio::test]
async fn fixed_origin_rejects_unsupported_requests() {
    for invalid in [
        "ftp://upstream",
        "http://a:b@foo",
        "http://foo/path",
        "http://foo?key=x",
    ] {
        assert!(invalid.parse::<Origin>().is_err());
    }
    let origin = "http://127.0.0.1:1".parse().unwrap();
    let forwarder = Forwarder::new(HeaderPolicy::Proxy).unwrap();
    let long_path = format!("/{}", "a".repeat(65_533));
    for (request, expected) in [
        (Request::get("http://other.invalid/"), "origin-form"),
        (Request::get(long_path), "maximum length"),
        (Request::get("/a/../x"), "normalize"),
        (Request::get("/a/.%2E/x"), "normalize"),
        (Request::get("/a?q=it's"), "normalize"),
        (
            Request::get("/").header(header::UPGRADE, "websocket"),
            "switching",
        ),
    ] {
        let err = forwarder
            .forward(&origin, request.body(Body::empty()).unwrap())
            .await
            .unwrap_err();
        assert!(err.to_string().contains(expected), "{err}");
    }
}

#[tokio::test]
async fn resource_survives_a_live_stream_and_releases_on_error_eof_or_disposal() {
    let resource = Arc::new(());
    let body = Body::from_stream(futures_util::stream::iter([
        Ok::<_, std::io::Error>(Bytes::from_static(b"a")),
        Err(std::io::Error::other("upstream disconnected")),
    ]));
    let mut held = hold_response(Response::new(body), resource.clone());
    assert!(held.body_mut().frame().await.unwrap().is_ok());
    assert_eq!(Arc::strong_count(&resource), 2);
    assert!(held.body_mut().frame().await.unwrap().is_err());
    assert_eq!(Arc::strong_count(&resource), 1);

    let mut held = hold_response(Response::new(Body::from("end")), resource.clone());
    assert!(held.body_mut().frame().await.unwrap().is_ok());
    assert_eq!(Arc::strong_count(&resource), 1);
    let held = hold_response(Response::new(Body::from("never polled")), resource.clone());
    assert_eq!(Arc::strong_count(&resource), 2);
    drop(held);
    assert_eq!(Arc::strong_count(&resource), 1);
}

#[tokio::test]
async fn upload_and_response_stream_before_their_producers_finish() {
    use std::{convert::Infallible, time::Duration};
    use tokio::sync::Notify;
    use tokio::time::timeout;

    let upload_seen = Arc::new(Notify::new());
    let finish_response = Arc::new(Notify::new());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap())
        .parse()
        .unwrap();
    let first = upload_seen.clone();
    let finish = finish_response.clone();
    let app = Router::new().fallback(move |req: Request<Body>| {
        let first = first.clone();
        let finish = finish.clone();
        async move {
            let mut body = req.into_body();
            let chunk = body.frame().await.unwrap().unwrap().into_data().unwrap();
            assert_eq!(chunk, "first");
            first.notify_one();
            assert_eq!(to_bytes(body, 16).await.unwrap(), "second");
            Response::new(Body::from_stream(async_stream::stream! {
                yield Ok::<_, Infallible>(Bytes::from_static(b"first"));
                finish.notified().await;
                yield Ok(Bytes::from_static(b"second"));
            }))
        }
    });
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let forwarder = Forwarder::new(HeaderPolicy::Proxy).unwrap();
    let req = Request::post("/upload")
        .body(Body::from_stream(async_stream::stream! {
            yield Ok::<_, Infallible>(Bytes::from_static(b"first"));
            upload_seen.notified().await;
            yield Ok(Bytes::from_static(b"second"));
        }))
        .unwrap();
    timeout(Duration::from_secs(5), async {
        let mut body = forwarder.forward(&origin, req).await.unwrap().into_body();
        let chunk = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(chunk, "first");
        finish_response.notify_one();
        assert_eq!(to_bytes(body, 16).await.unwrap(), "second");
    })
    .await
    .unwrap();
    server.abort();
}

#[tokio::test]
async fn forwarding_filters_upstream_trailers() {
    use std::time::Duration;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap())
        .parse()
        .unwrap();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        read_request_head(&mut socket).await;
        socket
            .write_all(
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\
                Trailer: x-checksum, authorization, set-cookie\r\n\r\n\
                4\r\ndata\r\n0\r\nx-checksum: valid\r\nauthorization: private\r\n\
                set-cookie: upstream=private\r\n\r\n",
            )
            .await
            .unwrap();
    });

    tokio::time::timeout(Duration::from_secs(5), async {
        let forwarder = Forwarder::new(HeaderPolicy::Gateway).unwrap();
        let req = Request::get("/").body(Body::empty()).unwrap();
        let response = forwarder.forward(&origin, req).await.unwrap();
        assert!(!response.headers().contains_key(header::TRAILER));
        assert!(!response.headers().contains_key(header::TRANSFER_ENCODING));
        let mut body = response.into_body();
        assert_eq!(
            body.frame().await.unwrap().unwrap().into_data().unwrap(),
            "data"
        );
        let trailers = body
            .frame()
            .await
            .unwrap()
            .unwrap()
            .into_trailers()
            .unwrap();
        assert_eq!(trailers.len(), 1);
        assert_eq!(trailers["x-checksum"], "valid");
        assert!(body.frame().await.is_none());
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn forwarding_does_not_replay_a_post_when_the_upstream_drops_the_response() {
    use std::time::Duration;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap())
        .parse()
        .unwrap();
    let upstream = async {
        let (mut socket, _) = listener.accept().await.unwrap();
        let head = read_request_head(&mut socket).await;
        assert!(head.starts_with(b"GET /warm HTTP/1.1\r\n"));
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
            .await
            .unwrap();

        let head = read_request_head(&mut socket).await;
        assert!(head.starts_with(b"POST /write HTTP/1.1\r\n"));
        let mut payload = [0; 7];
        socket.read_exact(&mut payload).await.unwrap();
        assert_eq!(&payload, b"payload");
    };
    let exchange = async {
        let forwarder = Forwarder::new(HeaderPolicy::Proxy).unwrap();
        let warm = Request::get("/warm").body(Body::empty()).unwrap();
        assert_eq!(
            forwarder.forward(&origin, warm).await.unwrap().status(),
            200
        );
        let post = Request::post("/write")
            .header(header::CONTENT_LENGTH, "7")
            .body(Body::from("payload"))
            .unwrap();
        assert!(forwarder.forward(&origin, post).await.is_err());
    };
    // The listener stays open. A replay would wait for another response.
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(upstream, exchange);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn forwarding_fails_a_short_upload_without_waiting_for_a_response() {
    use std::time::Duration;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap())
        .parse()
        .unwrap();
    let upstream = async {
        let (mut socket, _) = listener.accept().await.unwrap();
        socket.read_to_end(&mut Vec::new()).await.unwrap();
    };
    let exchange = async {
        let forwarder = Forwarder::new(HeaderPolicy::Proxy).unwrap();
        let short = Request::post("/upload")
            .header(header::CONTENT_LENGTH, "5")
            .body(Body::from("a"))
            .unwrap();
        assert!(forwarder.forward(&origin, short).await.is_err());
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(upstream, exchange);
    })
    .await
    .unwrap();
}

async fn read_request_head(socket: &mut TcpStream) -> Vec<u8> {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(socket.read_u8().await.unwrap());
    }
    head
}
