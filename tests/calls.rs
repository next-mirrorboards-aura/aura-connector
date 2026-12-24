//! Wywołania programu na prawdziwym gnieździe: powód odmowy i kolejność sprawdzeń.

mod common;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use aura_chain_sdk::cell::connector::KEYS_FOR;
use aura_connector::calls::{CONNECTIONS, HOST, serve};
use aura_connector::held::Held;
use aura_connector::socket;
use common::{Hands, METHOD, SENT, me, part};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::UnixStream;

struct Connector {
    held: Arc<Held>,
    hands: Hands,
    path: PathBuf,
    _directory: tempfile::TempDir,
}

fn connector(user: impl Fn(u32) -> u32) -> Connector {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("connector.sock");
    let listener = socket::listen(&path).unwrap();
    let hands = Hands::at(SENT);
    let held = Arc::new(Held::new(hands.clock()));
    let user = user(me(directory.path()));
    let served = Arc::clone(&held);
    tokio::spawn(async move { serve(&listener, user, served).await });
    Connector {
        held,
        hands,
        path,
        _directory: directory,
    }
}

/// Wywołanie metody z listy przez połączenie `name`, z nagłówkami `more` i pustym ciałem.
fn call(name: &str, more: &str) -> String {
    format!(
        "POST {METHOD} HTTP/1.1\r\nHost: {HOST}\r\nContent-Type: application/proto\r\nContent-Length: 0\r\nAura-Connection: {name}\r\n{more}\r\n"
    )
}

/// Pierwsza odpowiedź na `request`: status, powód i cały tekst.
async fn ask(path: &Path, request: &str) -> (u16, String, String) {
    let mut stream = UnixStream::connect(path).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    answer(&mut stream).await
}

async fn answer(stream: &mut UnixStream) -> (u16, String, String) {
    let mut text = Vec::new();
    let read = async {
        while !text.ends_with(b"}") {
            let mut some = [0; 1024];
            let length = stream.read(&mut some).await.unwrap();
            assert!(
                length > 0,
                "the end in {:?}",
                String::from_utf8_lossy(&text)
            );
            text.extend_from_slice(&some[..length]);
        }
    };
    tokio::time::timeout(Duration::from_secs(5), read)
        .await
        .expect("an answer");
    let text = String::from_utf8(text).unwrap();
    let status = text.split(' ').nth(1).unwrap().parse().unwrap();
    let refusal = text
        .lines()
        .find_map(|line| line.strip_prefix("aura-connect-refusal: "))
        .unwrap_or_default()
        .to_owned();
    (status, refusal, text)
}

#[tokio::test]
async fn a_call_of_another_shape_is_refused_before_anything_else() {
    let connector = connector(|me| me);
    let good = call("files", "");
    let cases = [
        ("GET", good.replace("POST", "GET"), "request"),
        ("HTTP/1.0", good.replace("HTTP/1.1", "HTTP/1.0"), "request"),
        (
            "an upgrade",
            call("files", "Connection: upgrade\r\nUpgrade: h2c\r\n"),
            "request",
        ),
        ("a query", good.replace(METHOD, "/a.v1.A/B?x=1"), "request"),
        (
            "an absolute form",
            good.replace(METHOD, "http://aura-connector/a.v1.A/B"),
            "request",
        ),
        (
            "gRPC",
            good.replace("application/proto", "application/grpc"),
            "request",
        ),
        (
            "no type",
            good.replace("Content-Type: application/proto\r\n", ""),
            "request",
        ),
        (
            "two types",
            call("files", "Content-Type: application/json\r\n"),
            "request",
        ),
        (
            "compression",
            call("files", "Content-Encoding: gzip\r\n"),
            "request",
        ),
        (
            "trailers",
            call("files", "Trailer: Aura-More\r\n"),
            "request",
        ),
        (
            "no connection",
            good.replace("Aura-Connection: files\r\n", ""),
            "request",
        ),
        (
            "two connections",
            call("files", "Aura-Connection: whole\r\n"),
            "request",
        ),
        ("another host", good.replace(HOST, "localhost"), "host"),
        (
            "a web page",
            call("files", "Origin: https://example.test\r\n"),
            "origin",
        ),
    ];
    for (what, request, refusal) in &cases {
        let (status, got, text) = ask(&connector.path, request).await;
        assert_eq!((status, got.as_str()), (400, *refusal), "{what}: {text}");
    }
    // To samo z kluczami: kształt jest przed listą.
    connector.held.keep(part(SENT)).unwrap();
    for (what, request, refusal) in &cases {
        let (_, got, _) = ask(&connector.path, request).await;
        assert_eq!(got, *refusal, "{what}");
    }
}

#[tokio::test]
async fn the_list_and_the_keys_decide_in_their_order() {
    let connector = connector(|me| me);
    let (status, refusal, text) = ask(&connector.path, &call("other", "")).await;
    assert_eq!((status, refusal.as_str()), (503, "not_ready"), "{text}");

    connector.held.keep(part(SENT)).unwrap();
    let other_method = call("files", "").replace("GetObject", "DeleteObject");
    for (request, status, refusal, says) in [
        (call("other", ""), 403, "not_listed", "permission_denied"),
        (call("Files", ""), 403, "not_listed", "permission_denied"),
        (other_method, 403, "not_listed", "permission_denied"),
        (call("closed", ""), 403, "withheld", "the resource: role"),
        (
            call("files", ""),
            501,
            "not_sending",
            "cannot send calls yet",
        ),
        // Bez klucza to nie odmowa: takie wywołanie idzie dalej jak każde inne.
        (
            call("plain", ""),
            501,
            "not_sending",
            "cannot send calls yet",
        ),
        (
            call("whole", ""),
            501,
            "not_sending",
            "cannot send calls yet",
        ),
    ] {
        let got = ask(&connector.path, &request).await;
        assert_eq!((got.0, got.1.as_str()), (status, refusal), "{}", got.2);
        assert!(got.2.contains(says), "{}", got.2);
    }

    connector.hands.set(SENT + KEYS_FOR);
    let (_, refusal, text) = ask(&connector.path, &call("files", "")).await;
    assert_eq!(refusal, "not_ready");
    assert!(text.contains("keys_expired"), "{text}");
}

/// Odmowa nie czeka na ciało, którego nikt nie przeczyta.
#[tokio::test]
async fn a_refusal_does_not_wait_for_the_body() {
    let connector = connector(|me| me);
    let request = call("files", "").replace("Content-Length: 0", "Content-Length: 1048576");
    let (_, refusal, _) = ask(&connector.path, &request).await;
    assert_eq!(refusal, "not_ready");
}

/// Połączenie ponad limit dostaje odmowę, a miejsce wraca z końcem innego.
#[tokio::test]
async fn a_connection_beyond_the_limit_is_told_so() {
    let connector = connector(|me| me);
    let request = call("files", "");
    let mut open = Vec::new();
    for _ in 0..CONNECTIONS {
        let mut stream = UnixStream::connect(&connector.path).await.unwrap();
        stream.write_all(request.as_bytes()).await.unwrap();
        assert_eq!(answer(&mut stream).await.1, "not_ready");
        open.push(stream);
    }
    let (status, refusal, _) = ask(&connector.path, &request).await;
    assert_eq!((status, refusal.as_str()), (429, "busy"));

    open.pop();
    let mut last = String::new();
    for _ in 0..100 {
        last = ask(&connector.path, &request).await.1;
        if last == "not_ready" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(last, "not_ready");
}

#[tokio::test]
async fn another_user_gets_no_answer() {
    let connector = connector(|me| me + 1);
    let mut stream = UnixStream::connect(&connector.path).await.unwrap();
    let _ = stream.write_all(call("files", "").as_bytes()).await;
    let mut got = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut got))
        .await
        .expect("the connection ends");
    assert!(got.is_empty());
}

/// Połączenie, które milczy pięć sekund, kończy się samo: na początku, w połowie nagłówków i między
/// żądaniami. Bez tego program trzyma miejsca, z których nie korzysta.
#[tokio::test]
async fn a_silent_connection_ends_after_five_seconds() {
    let connector = connector(|me| me);
    let whole = call("files", "");
    let silent = [
        ("from the start", ""),
        ("in the headers", &whole[..whole.len() - 2]),
        ("after an answer", whole.as_str()),
    ];
    let ends = silent.map(|(name, request)| {
        let path = connector.path.clone();
        async move {
            let mut stream = UnixStream::connect(&path).await.unwrap();
            stream.write_all(request.as_bytes()).await.unwrap();
            if request.ends_with("\r\n\r\n") {
                assert_eq!(answer(&mut stream).await.1, "not_ready");
            }
            let since = Instant::now();
            let mut rest = Vec::new();
            let ended =
                tokio::time::timeout(Duration::from_secs(12), stream.read_to_end(&mut rest)).await;
            assert!(ended.is_ok(), "{name}: open after {:?}", since.elapsed());
            assert!(
                since.elapsed() > Duration::from_secs(4),
                "{name}: {:?}",
                since.elapsed()
            );
        }
    });
    let [start, headers, answered] = ends;
    tokio::join!(start, headers, answered);
}
