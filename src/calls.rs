//! `connector.sock`: wywołania programu. Program woła metodę z listy połączeń po nazwie połączenia
//! ([`CONNECTION_HEADER`]) zwykłym wywołaniem Connect po HTTP/1.1.
//!
//! Każda odmowa łącznika ma [`REFUSAL_HEADER`] i znaczy „nic nie wysłano”. Kolejność sprawdzeń jest stała:
//! kształt żądania, host, brak `Origin`, klucze, lista. Do żadnej z nich łącznik nie czyta ciała. Żądanie,
//! które nie jest poprawnym HTTP/1.1, kończy sam serwer HTTP: `400` albo `431` bez tego nagłówka.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http::{HeaderMap, HeaderName, Method, Request, Response, StatusCode, Version, header};
use http_body_util::Full;
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use crate::held::{Held, Keys};
use crate::part::Part;
use crate::socket::accept;

/// Nagłówek z nazwą połączenia z listy.
pub const CONNECTION_HEADER: HeaderName = HeaderName::from_static("aura-connection");

/// Nagłówek z powodem odmowy łącznika. Tylko on mówi, że nic nie wysłano.
pub const REFUSAL_HEADER: HeaderName = HeaderName::from_static("aura-connect-refusal");

/// Host, który podaje program: gniazdo nie ma adresu, a jedna wartość to jeden kształt żądania.
pub const HOST: &str = "aura-connector";

/// Najwięcej połączeń programu naraz; następne dostają odmowę `busy`.
pub const CONNECTIONS: usize = 64;

/// Najwięcej połączeń naraz, które dostają `busy`; następne łącznik zamyka bez słowa.
const TURNED_AWAY: usize = 16;

/// Czas na nagłówki żądania i najdłuższa bezczynność połączenia między żądaniami.
const HEADERS: Duration = Duration::from_secs(5);

/// Dlaczego łącznik nic nie wysłał.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refusal {
    /// Żądanie nie jest zwykłym wywołaniem Connect.
    Request(&'static str),
    /// Inny host niż [`HOST`].
    Host,
    /// Żądanie ze strony w przeglądarce.
    Origin,
    /// Połączenia o tej nazwie z tą metodą nie ma na liście.
    NotListed,
    /// Łącznik nie ma teraz kluczy.
    NotReady(&'static str),
    /// Usługa kluczy nie wydała kluczy zasobu tego połączenia, z tego powodu.
    Withheld(String),
    /// Wywołanie jest na liście, ale ta wersja łącznika żadnego nie wysyła.
    NotSending,
    /// Brak miejsca na kolejne połączenie.
    Busy,
}

impl Refusal {
    /// Nazwa w [`REFUSAL_HEADER`].
    pub fn name(&self) -> &'static str {
        match self {
            Self::Request(_) => "request",
            Self::Host => "host",
            Self::Origin => "origin",
            Self::NotListed => "not_listed",
            Self::NotReady(_) => "not_ready",
            Self::Withheld(_) => "withheld",
            Self::NotSending => "not_sending",
            Self::Busy => "busy",
        }
    }

    /// Status HTTP i kod Connect.
    fn code(&self) -> (StatusCode, &'static str) {
        match self {
            Self::Request(_) | Self::Host | Self::Origin => {
                (StatusCode::BAD_REQUEST, "invalid_argument")
            }
            Self::NotListed | Self::Withheld(_) => (StatusCode::FORBIDDEN, "permission_denied"),
            Self::NotReady(_) => (StatusCode::SERVICE_UNAVAILABLE, "unavailable"),
            Self::NotSending => (StatusCode::NOT_IMPLEMENTED, "unimplemented"),
            Self::Busy => (StatusCode::TOO_MANY_REQUESTS, "resource_exhausted"),
        }
    }

    fn detail(&self) -> String {
        match self {
            Self::Request(why) | Self::NotReady(why) => (*why).to_owned(),
            Self::Host => format!("a call to the connector names the host {HOST}"),
            Self::Origin => "the connector takes no calls of a web page".to_owned(),
            Self::NotListed => {
                "the list of connections of this service has no such connection and method"
                    .to_owned()
            }
            Self::Withheld(reason) => {
                format!("the key service gave no keys of the resource: {reason}")
            }
            Self::NotSending => {
                "the connector of this cell cannot send calls yet; nothing was sent, and the called service has no fault in it"
                    .to_owned()
            }
            Self::Busy => format!("the program has {CONNECTIONS} connections open already"),
        }
    }

    fn response(&self) -> Response<Full<Bytes>> {
        let (status, code) = self.code();
        let error = serde_json::json!({
            "code": code,
            "message": format!("{}: {}", self.name(), self.detail()),
        });
        Response::builder()
            .status(status)
            .header(REFUSAL_HEADER, self.name())
            .header(header::CONTENT_TYPE, "application/json")
            .body(Full::new(Bytes::from(error.to_string())))
            .expect("the parts of a refusal make a response")
    }
}

/// Odpowiada na `listener` programowi, czyli użytkownikowi `user`, z kluczy `held`.
pub async fn serve(listener: &UnixListener, user: u32, held: Arc<Held>) -> Infallible {
    let places = Arc::new(Semaphore::new(CONNECTIONS));
    let doorstep = Arc::new(Semaphore::new(TURNED_AWAY));
    let mut connections = JoinSet::new();
    loop {
        let stream = accept(listener, user).await;
        while connections.try_join_next().is_some() {}
        if let Ok(place) = Arc::clone(&places).try_acquire_owned() {
            let held = Arc::clone(&held);
            connections.spawn(async move {
                answer(stream, true, move |request| judge(request, &held.now())).await;
                drop(place);
            });
        } else if let Ok(place) = Arc::clone(&doorstep).try_acquire_owned() {
            connections.spawn(async move {
                answer(stream, false, |_| Refusal::Busy).await;
                drop(place);
            });
        }
    }
}

/// Prowadzi połączenie `stream` do końca; każde żądanie dostaje odmowę z `refuse`.
async fn answer(
    stream: UnixStream,
    keep_alive: bool,
    refuse: impl Fn(&Request<hyper::body::Incoming>) -> Refusal,
) {
    let service = hyper::service::service_fn(|request| {
        let refusal = refuse(&request);
        tracing::debug!(refusal = refusal.name(), "a call of the program");
        std::future::ready(Ok::<_, Infallible>(refusal.response()))
    });
    let ended = hyper::server::conn::http1::Builder::new()
        .timer(TokioTimer::new())
        .header_read_timeout(HEADERS)
        .keep_alive(keep_alive)
        .serve_connection(TokioIo::new(stream), service)
        .await;
    if let Err(error) = ended {
        tracing::debug!(%error, "a connection of the program");
    }
}

/// Odmowa żądania `request` przy kluczach `keys`.
fn judge<B>(request: &Request<B>, keys: &Keys) -> Refusal {
    let name = match shape(request) {
        Ok(name) => name,
        Err(refusal) => return refusal,
    };
    match keys {
        Keys::Awaiting => Refusal::NotReady("the connector awaits the keys of this service"),
        Keys::Expired => Refusal::NotReady("keys_expired: the keys of this service have expired"),
        Keys::Held(part) => listed(part, name, request.uri().path())
            .err()
            .unwrap_or(Refusal::NotSending),
    }
}

/// Nazwa połączenia z żądania o jedynym dozwolonym kształcie.
fn shape<B>(request: &Request<B>) -> Result<&str, Refusal> {
    let headers = request.headers();
    let uri = request.uri();
    if request.method() != Method::POST {
        return Err(Refusal::Request("a call is a POST"));
    }
    if request.version() != Version::HTTP_11 || headers.contains_key(header::UPGRADE) {
        return Err(Refusal::Request("a call is HTTP/1.1 and stays so"));
    }
    if uri.scheme().is_some() || uri.authority().is_some() || uri.query().is_some() {
        return Err(Refusal::Request("a call names only the path of its method"));
    }
    let content = one(headers, &header::CONTENT_TYPE);
    if !matches!(content, Some("application/proto" | "application/json")) {
        return Err(Refusal::Request(
            "a call has the content type application/proto or application/json",
        ));
    }
    if headers.contains_key(header::CONTENT_ENCODING) || headers.contains_key(header::TRAILER) {
        return Err(Refusal::Request(
            "a call has no compression and no trailers",
        ));
    }
    let name =
        one(headers, &CONNECTION_HEADER).ok_or(Refusal::Request("a call names one connection"))?;
    if one(headers, &header::HOST) != Some(HOST) {
        return Err(Refusal::Host);
    }
    if headers.contains_key(header::ORIGIN) {
        return Err(Refusal::Origin);
    }
    Ok(name)
}

/// Jedyna wartość nagłówka `name`, gdy jest dokładnie jedna i jest tekstem.
fn one<'a>(headers: &'a HeaderMap, name: &HeaderName) -> Option<&'a str> {
    let mut values = headers.get_all(name).iter();
    let value = values.next()?;
    if values.next().is_some() {
        return None;
    }
    value.to_str().ok()
}

/// Czy część `part` pozwala na metodę `path` przez połączenie `name` i ma do niej klucze.
fn listed(part: &Part, name: &str, path: &str) -> Result<(), Refusal> {
    let connection = part
        .connections
        .allows(name, path)
        .ok_or(Refusal::NotListed)?;
    match connection.resource.and_then(|id| part.keys.withheld(id)) {
        Some(reason) => Err(Refusal::Withheld(reason.to_owned())),
        None => Ok(()),
    }
}
