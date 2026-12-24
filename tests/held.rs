//! Termin kluczy (FW-333) na zatrzymanym zegarze.

mod common;

use std::sync::Arc;
use std::time::Duration;

use aura_chain_sdk::cell::connector::KEYS_FOR;
use aura_chain_sdk::proto::aura::keys::v1::Withheld;
use aura_connector::held::{Held, Keys, NotKept, Older};
use aura_connector::part::Part;
use buffa::Message as _;
use common::{Hands, SENT, content, list, owner, part, secrets};

fn issued_at(keys: &Keys) -> Option<u64> {
    match keys {
        Keys::Held(part) => Some(part.issued_at),
        Keys::Awaiting | Keys::Expired => None,
    }
}

/// Klucze z zadaniem, które pilnuje ich terminu.
fn held(hands: &Hands) -> Arc<Held> {
    let held = Arc::new(Held::new(hands.clock()));
    let watched = Arc::clone(&held);
    tokio::spawn(async move { watched.expire().await });
    held
}

/// Zegar maszyny stoi, a klucze i tak kończą się po siedmiu dniach od podpisu, w tej sekundzie.
#[tokio::test(start_paused = true)]
async fn the_keys_end_at_their_term_with_a_stopped_clock() {
    let held = held(&Hands::at(SENT));
    let kept = held.keys();
    held.keep(part(SENT)).unwrap();
    tokio::time::sleep(Duration::from_secs(KEYS_FOR - 1)).await;
    assert_eq!(issued_at(&held.now()), Some(SENT));
    tokio::time::sleep(Duration::from_millis(999)).await;
    assert_eq!(issued_at(&held.now()), Some(SENT));

    tokio::time::sleep(Duration::from_millis(1)).await;
    assert!(matches!(held.now(), Keys::Expired));
    // Ta sama sekunda kończy też dostawę, która przychodzi od nowa.
    assert_eq!(held.keep(part(SENT)), Err(NotKept::Expired));
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        matches!(*kept.borrow(), Keys::Expired),
        "the keys stay in memory"
    );
}

/// Zegar cofnięty o rok nie przedłuża terminu, a przestawiony za termin kończy klucze od razu.
#[tokio::test(start_paused = true)]
async fn a_moved_clock_never_gives_more_time() {
    let hands = Hands::at(SENT);
    let held = held(&hands);
    let kept = held.keys();
    held.keep(part(SENT)).unwrap();
    hands.set(SENT - 31_536_000);
    tokio::time::sleep(Duration::from_secs(KEYS_FOR)).await;
    assert!(matches!(held.now(), Keys::Expired));

    hands.set(SENT + KEYS_FOR);
    held.keep(part(SENT + KEYS_FOR)).unwrap();
    tokio::task::yield_now().await;
    hands.set(SENT + 2 * KEYS_FOR);
    assert!(matches!(held.now(), Keys::Expired));
    // Skok zegara nikogo nie budzi: pamięć czyści najbliższe spojrzenie.
    tokio::time::sleep(Duration::from_secs(31)).await;
    assert!(matches!(*kept.borrow(), Keys::Expired));
}

/// Odświeżenie zastępuje klucze i zaczyna termin od nowa; starsza dostawa i dostawa po terminie nic nie zmieniają.
#[tokio::test(start_paused = true)]
async fn a_newer_delivery_replaces_the_keys_and_an_older_one_does_not() {
    let hands = Hands::at(SENT);
    let held = held(&hands);
    held.keep(part(SENT)).unwrap();
    tokio::time::sleep(Duration::from_secs(KEYS_FOR - 60)).await;
    held.keep(part(SENT + KEYS_FOR - 60)).unwrap();
    tokio::time::sleep(Duration::from_secs(120)).await;
    assert_eq!(issued_at(&held.now()), Some(SENT + KEYS_FOR - 60));

    assert_eq!(held.keep(part(SENT)), Err(NotKept::Older(Older)));
    assert_eq!(issued_at(&held.now()), Some(SENT + KEYS_FOR - 60));
    // Starsza zostaje starsza także po odwołaniu kluczy, a ta sama wraca.
    held.forget();
    assert!(matches!(held.now(), Keys::Awaiting));
    assert_eq!(held.keep(part(SENT)), Err(NotKept::Older(Older)));
    held.keep(part(SENT + KEYS_FOR - 60)).unwrap();

    tokio::time::sleep(Duration::from_secs(KEYS_FOR)).await;
    assert!(matches!(held.now(), Keys::Expired));
    assert_eq!(held.keep(part(SENT + KEYS_FOR - 60)), Err(NotKept::Expired));
    tokio::time::sleep(Duration::from_secs(1)).await;
    held.forget();
    assert!(
        matches!(held.now(), Keys::Expired),
        "expired keys were not called back"
    );
}

/// Odebrana rola: następna dostawa ma zasób w `withheld`, więc jego klucz znika od razu, nie po terminie, a
/// reszta usługi działa dalej (FW-333).
#[tokio::test(start_paused = true)]
async fn a_role_taken_back_takes_the_key_of_its_resource_at_once() {
    let held = held(&Hands::at(SENT));
    held.keep(part(SENT)).unwrap();
    let Keys::Held(before) = held.now() else {
        panic!("{held:?}");
    };
    assert!(before.keys.resource(11).is_some() && before.keys.withheld(11).is_none());
    drop(before);

    let mut taken_back = secrets(&content(), SENT + 60);
    taken_back.resource_keys.clear();
    taken_back.withheld.insert(
        0,
        Withheld {
            resource: 11,
            reason: "role".to_owned(),
            ..Default::default()
        },
    );
    let next = Part::new(
        &taken_back.encode_to_vec(),
        &list().encode(),
        SENT + 60,
        owner(),
    );
    held.keep(next.unwrap()).unwrap();
    let Keys::Held(after) = held.now() else {
        panic!("{held:?}");
    };
    assert!(after.keys.resource(11).is_none());
    assert_eq!(after.keys.withheld(11), Some("role"));
}

/// Dostawy częstsze niż co sekundę też nie zatrzymują policzonego czasu.
#[tokio::test(start_paused = true)]
async fn deliveries_within_a_second_do_not_stop_the_time() {
    let held = held(&Hands::at(SENT));
    held.keep(part(SENT)).unwrap();
    tokio::time::sleep(Duration::from_secs(KEYS_FOR - 60)).await;
    // Minuta i ułamek w krótszych krokach: liczone w pełnych sekundach, nie minęłyby wcale.
    for _ in 0..61 {
        held.keep(part(SENT)).unwrap();
        tokio::time::sleep(Duration::from_millis(990)).await;
    }
    assert!(matches!(held.now(), Keys::Expired));
}

/// Dostawy w czasie, gdy inny wątek pilnuje terminu, nie blokują się z nim nawzajem.
#[test]
fn deliveries_beside_the_watch_of_the_term_do_not_wait_for_each_other() {
    // Wolny zegar rozciąga chwilę, w której obie strony trzymają swoje blokady.
    let slow = || {
        std::thread::sleep(Duration::from_millis(5));
        SENT
    };
    let held = Arc::new(Held::new(Arc::new(slow) as _));
    let watched = Arc::clone(&held);
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async { watched.expire().await });
    });
    // Gotowe przed pętlą: dostawy mają iść jedna za drugą, bez przerwy na ich podpisanie.
    let parts: Vec<Part> = (0..200).map(|after| part(SENT + after)).collect();
    let (done, end) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for part in parts {
            held.keep(part).unwrap();
        }
        done.send(()).unwrap();
    });
    end.recv_timeout(Duration::from_secs(30)).unwrap();
}

/// Ta sama dostawa podana drugi raz, a także nowsza dostawa z zegarem w tyle, nie przedłużają terminu.
#[tokio::test(start_paused = true)]
async fn the_same_delivery_again_gives_no_more_time() {
    let held = held(&Hands::at(SENT));
    held.keep(part(SENT)).unwrap();
    tokio::time::sleep(Duration::from_secs(KEYS_FOR - 60)).await;
    held.keep(part(SENT)).unwrap();
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert!(matches!(held.now(), Keys::Expired));

    // Policzony czas to już koniec terminu, więc dostawa podpisana minutę po pierwszej ma tylko minutę.
    held.keep(part(SENT + 60)).unwrap();
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert!(matches!(held.now(), Keys::Expired));
}
