//! Klucze w pamięci procesu i ich termin (FW-333). Tak samo trzyma je kontener komórki i łącznik.
//!
//! Czas liczy się z późniejszej z dwóch chwil: zegara maszyny i czasu podpisu dostawy z tym, co
//! upłynęło od jej przyjęcia. Cofnięty zegar nie wydłuża więc terminu, a przestawiony naprzód najwyżej
//! go skraca.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use thiserror::Error;
use tokio::sync::watch;
use tokio::time::Instant;

use crate::part::Part;

/// Najrzadziej tak często sprawdzany jest termin: zegar maszyny może skoczyć w każdej chwili.
const LOOK: Duration = Duration::from_secs(30);

/// Zegar maszyny w sekundach Unix.
pub type Clock = Arc<dyn Fn() -> u64 + Send + Sync>;

/// Zegar systemu.
pub fn system_clock() -> Clock {
    Arc::new(|| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |since| since.as_secs())
    })
}

/// Co proces ma w pamięci.
#[derive(Debug, Clone, Default)]
pub enum Keys {
    /// Nie ma kluczy: jeszcze nie przyszły albo komórka je odwołała.
    #[default]
    Awaiting,
    /// Klucze ostatniej dostawy.
    Held(Arc<Part>),
    /// Termin ostatniej dostawy minął.
    Expired,
}

/// Dostawa starsza niż ta, którą proces już widział.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("the keys were signed before the ones this cell has had")]
pub struct Older;

/// Dostawa, której termin minął, zanim przyszła.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum NotKept {
    #[error(transparent)]
    Older(#[from] Older),
    #[error("the keys have expired")]
    Expired,
}

/// Klucze jednego procesu.
pub struct Held {
    keys: watch::Sender<Keys>,
    clock: Clock,
    /// Zostaje po [`Held::forget`].
    newest: std::sync::Mutex<Option<Newest>>,
}

/// Najnowsza dostawa i czas policzony od pierwszej: następne go nie cofają.
#[derive(Debug, Clone, Copy)]
struct Newest {
    issued_at: u64,
    /// Policzony czas w chwili `taken`, od początku ery Unix.
    time: Duration,
    taken: Instant,
}

impl std::fmt::Debug for Held {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Held")
            .field("keys", &*self.keys.borrow())
            .finish_non_exhaustive()
    }
}

impl Held {
    pub fn new(clock: Clock) -> Self {
        Self {
            keys: watch::Sender::new(Keys::Awaiting),
            clock,
            newest: std::sync::Mutex::new(None),
        }
    }

    /// Klucze i ich zmiany.
    pub fn keys(&self) -> watch::Receiver<Keys> {
        self.keys.subscribe()
    }

    /// Bieżące klucze: po terminie nigdy [`Keys::Held`], także zanim [`Held::expire`] je zapomni.
    pub fn now(&self) -> Keys {
        let keys = self.keys.borrow().clone();
        match keys {
            Keys::Held(part) if part.keys.expires_at() <= self.time() => Keys::Expired,
            keys => keys,
        }
    }

    /// Zastępuje całą poprzednią część częścią `part`.
    pub fn keep(&self, part: Part) -> Result<(), NotKept> {
        let mut newest = self.newest.lock().expect("the lock is not poisoned");
        if newest.is_some_and(|newest| part.issued_at < newest.issued_at) {
            return Err(Older.into());
        }
        if part.keys.expires_at() <= self.at(*newest) {
            return Err(NotKept::Expired);
        }
        let taken = Instant::now();
        *newest = Some(Newest {
            issued_at: part.issued_at,
            time: counted(*newest, taken).max(Duration::from_secs(part.issued_at)),
            taken,
        });
        self.keys.send_replace(Keys::Held(Arc::new(part)));
        Ok(())
    }

    /// Zapomina klucze: komórka je odwołała albo skończyło się łącze.
    pub fn forget(&self) {
        self.keys.send_if_modified(|keys| {
            let held = matches!(keys, Keys::Held(_));
            if held {
                *keys = Keys::Awaiting;
            }
            held
        });
    }

    /// Zapomina klucze, gdy mija ich termin; działa do końca procesu.
    pub async fn expire(&self) -> std::convert::Infallible {
        let mut keys = self.keys.subscribe();
        loop {
            // Czas czyta się po puszczeniu kanału: `keep` bierze obie blokady w odwrotnej kolejności.
            let expires_at = match &*keys.borrow_and_update() {
                Keys::Held(part) => Some(part.keys.expires_at()),
                Keys::Awaiting | Keys::Expired => None,
            };
            match expires_at.map(|end| end.saturating_sub(self.time())) {
                Some(0) => {
                    // Nowa część mogła przyjść po odczycie: termin sprawdza się pod blokadą kanału.
                    let time = self.time();
                    let expired = self.keys.send_if_modified(|keys| {
                        let past =
                            matches!(keys, Keys::Held(part) if part.keys.expires_at() <= time);
                        if past {
                            *keys = Keys::Expired;
                        }
                        past
                    });
                    if expired {
                        tracing::warn!("the keys of the connector have expired");
                    }
                }
                Some(left) => {
                    let look = Duration::from_secs(left).min(LOOK);
                    let _ = tokio::time::timeout(look, keys.changed()).await;
                }
                None => {
                    keys.changed()
                        .await
                        .expect("the sender lives as long as this borrow");
                }
            }
        }
    }

    /// Czas, z którego liczy się termin, w sekundach Unix.
    fn time(&self) -> u64 {
        self.at(*self.newest.lock().expect("the lock is not poisoned"))
    }

    fn at(&self, newest: Option<Newest>) -> u64 {
        (self.clock)().max(counted(newest, Instant::now()).as_secs())
    }
}

/// Czas policzony od dostaw do chwili `now`; bez dostawy zero.
fn counted(newest: Option<Newest>, now: Instant) -> Duration {
    newest.map_or(Duration::ZERO, |newest| {
        newest.time.saturating_add(now - newest.taken)
    })
}
