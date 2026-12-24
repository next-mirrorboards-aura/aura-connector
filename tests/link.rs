//! Łącze między komórką a łącznikiem na prawdziwym gnieździe.

mod common;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use aura_chain_sdk::cell::connector::KEYS_FOR;
use aura_connector::held::{Held, Keys};
use aura_connector::link::{Feed, MOST_FRAME_BYTES, PATIENCE, Told, follow};
use aura_connector::socket;
use common::{Hands, SENT, me, part, until};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{UnixListener, UnixStream};
use tokio::task::JoinHandle;

struct Cell {
    held: Arc<Held>,
    hands: Hands,
    feed: Arc<Feed>,
    path: PathBuf,
    _directory: tempfile::TempDir,
}

/// Komórka z gniazdem dla użytkownika o numerze `user(ten test)`.
fn cell(user: impl Fn(u32) -> u32) -> Cell {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("keys.sock");
    let listener = socket::listen(&path).unwrap();
    let hands = Hands::at(SENT);
    let held = Arc::new(Held::new(hands.clock()));
    let feed = Arc::new(Feed::new(Arc::clone(&held)));
    let user = user(me(directory.path()));
    let served = Arc::clone(&feed);
    tokio::spawn(async move { served.serve(&listener, user).await });
    Cell {
        held,
        hands,
        feed,
        path,
        _directory: directory,
    }
}

fn connector(path: &Path) -> (Arc<Held>, JoinHandle<()>) {
    let held = Arc::new(Held::new(Hands::at(SENT).clock()));
    let (path, taken) = (path.to_owned(), Arc::clone(&held));
    let task = tokio::spawn(async move {
        follow(&path, &taken).await;
    });
    (held, task)
}

fn issued_at(held: &Held) -> Option<u64> {
    match held.now() {
        Keys::Held(part) => Some(part.issued_at),
        Keys::Awaiting | Keys::Expired => None,
    }
}

fn told(issued_at: Option<u64>) -> Told {
    Told {
        connected: true,
        issued_at,
    }
}

async fn both(cell: &Cell, connector: &Held, want: Option<u64>) {
    let mut words = cell.feed.told();
    until(&format!("{want:?}"), || {
        let agreed = *words.borrow_and_update() == told(want) && issued_at(connector) == want;
        agreed.then_some(())
    })
    .await;
}

/// Klucze idą do łącznika, odświeżają się i znikają u niego, gdy komórka je odwoła.
#[tokio::test]
async fn the_connector_has_the_keys_the_cell_has() {
    let cell = cell(|me| me);
    let (connector, _task) = connector(&cell.path);
    both(&cell, &connector, None).await;
    cell.held.keep(part(SENT)).unwrap();
    both(&cell, &connector, Some(SENT)).await;
    cell.held.keep(part(SENT + 60)).unwrap();
    both(&cell, &connector, Some(SENT + 60)).await;
    cell.held.forget();
    both(&cell, &connector, None).await;
}

/// Łącznik po restarcie dostaje te same klucze, a komórka widzi, że w przerwie nie miał żadnych.
#[tokio::test]
async fn a_restarted_connector_gets_the_same_keys() {
    let cell = cell(|me| me);
    cell.held.keep(part(SENT)).unwrap();
    let (first, task) = connector(&cell.path);
    both(&cell, &first, Some(SENT)).await;
    task.abort();
    let words = cell.feed.told();
    until("the end of the link", || {
        (*words.borrow() == Told::default()).then_some(())
    })
    .await;
    let (second, _task) = connector(&cell.path);
    both(&cell, &second, Some(SENT)).await;
}

/// Koniec łącza zabiera łącznikowi klucze: komórka, której nie ma, nie może ich odwołać.
#[tokio::test]
async fn the_end_of_the_link_takes_the_keys() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("keys.sock");
    let listener = UnixListener::bind(&path).unwrap();
    let (connector, _task) = connector(&path);
    let (mut link, _) = listener.accept().await.unwrap();
    give(&mut link, &part(SENT).encode()).await;
    assert_eq!(link.read_u64().await.unwrap(), SENT);
    assert_eq!(issued_at(&connector), Some(SENT));
    drop(link);
    until("no keys", || issued_at(&connector).is_none().then_some(())).await;
}

/// Część, której łącznik nie bierze, kończy łącze i zabiera także poprzednie klucze.
#[tokio::test]
async fn a_part_the_connector_refuses_leaves_it_without_keys() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("keys.sock");
    let listener = UnixListener::bind(&path).unwrap();
    let (connector, _task) = connector(&path);
    let too_long = u32::try_from(MOST_FRAME_BYTES + 1).unwrap().to_be_bytes();
    let broken = [&3_u32.to_be_bytes()[..], b"\xff\xff\xff"].concat();
    let older = framed(&part(SENT).encode());
    for (what, bytes) in [
        ("broken", broken),
        ("too long", too_long.to_vec()),
        ("older", older),
    ] {
        let (mut link, _) = listener.accept().await.unwrap();
        give(&mut link, &part(SENT + 60).encode()).await;
        assert_eq!(link.read_u64().await.unwrap(), SENT + 60, "{what}");
        link.write_all(&bytes).await.unwrap();
        // Od razu, a nie dopiero po czasie na resztę ramki.
        let ended = tokio::time::timeout(PATIENCE / 2, link.read_u64()).await;
        assert!(matches!(ended, Ok(Err(_))), "{what}: {ended:?}");
        until(what, || issued_at(&connector).is_none().then_some(())).await;
    }
}

/// Inny użytkownik niż łącznik nie dostaje ani bajtu.
#[tokio::test]
async fn another_user_gets_no_keys() {
    let cell = cell(|me| me + 1);
    cell.held.keep(part(SENT)).unwrap();
    let mut link = UnixStream::connect(&cell.path).await.unwrap();
    let mut got = Vec::new();
    // Koniec albo zerwanie, ale bez bajtów.
    let _ = tokio::time::timeout(Duration::from_secs(5), link.read_to_end(&mut got))
        .await
        .expect("the link ends");
    assert!(got.is_empty());
    assert_eq!(*cell.feed.told().borrow(), Told::default());
}

/// Łącznik, który odzywa się nieproszony, traci łącze.
#[tokio::test]
async fn a_connector_that_speaks_first_loses_the_link() {
    let cell = cell(|me| me);
    let mut link = UnixStream::connect(&cell.path).await.unwrap();
    assert_eq!(link.read_u32().await.unwrap(), 0);
    link.write_u64(0).await.unwrap();
    let words = cell.feed.told();
    until("the answer", || {
        (*words.borrow() == told(None)).then_some(())
    })
    .await;
    link.write_u8(1).await.unwrap();
    let mut more = Vec::new();
    let ended = tokio::time::timeout(PATIENCE / 2, link.read_to_end(&mut more)).await;
    assert!(ended.is_ok() && more.is_empty(), "{ended:?}: {more:?}");
    assert_eq!(*words.borrow(), Told::default());
}

/// Klucze po terminie nie wychodzą z komórki, także zanim ich termin ktoś zauważy w pamięci.
#[tokio::test]
async fn expired_keys_do_not_leave_the_cell() {
    let cell = cell(|me| me);
    cell.held.keep(part(SENT)).unwrap();
    cell.hands.set(SENT + KEYS_FOR);
    let mut link = UnixStream::connect(&cell.path).await.unwrap();
    assert_eq!(link.read_u32().await.unwrap(), 0);
}

/// Strona, która milknie w połowie wymiany, traci łącze po [`PATIENCE`]: łącznik bez odpowiedzi
/// i komórka w połowie ramki.
#[tokio::test]
async fn a_side_that_falls_silent_loses_the_link() {
    let cell = cell(|me| me);
    let without_an_answer = async {
        let mut link = UnixStream::connect(&cell.path).await.unwrap();
        assert_eq!(link.read_u32().await.unwrap(), 0);
        ends_in_time(&mut link).await;
    };

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("keys.sock");
    let listener = UnixListener::bind(&path).unwrap();
    let (_held, _task) = connector(&path);
    let in_a_frame = async {
        let (mut link, _) = listener.accept().await.unwrap();
        let frame = framed(&part(SENT).encode());
        link.write_all(&frame[..frame.len() - 1]).await.unwrap();
        ends_in_time(&mut link).await;
    };
    tokio::join!(without_an_answer, in_a_frame);
}

/// Druga strona zamyka `link` bez słowa, po [`PATIENCE`], a nie wcześniej.
async fn ends_in_time(link: &mut UnixStream) {
    let since = Instant::now();
    let mut more = Vec::new();
    let ended = tokio::time::timeout(PATIENCE * 2, link.read_to_end(&mut more)).await;
    assert!(ended.is_ok() && more.is_empty(), "{ended:?}: {more:?}");
    assert!(since.elapsed() > PATIENCE * 4 / 5, "{:?}", since.elapsed());
}

fn framed(frame: &[u8]) -> Vec<u8> {
    [
        &u32::try_from(frame.len()).unwrap().to_be_bytes()[..],
        frame,
    ]
    .concat()
}

async fn give(link: &mut UnixStream, frame: &[u8]) {
    link.write_all(&framed(frame)).await.unwrap();
}
