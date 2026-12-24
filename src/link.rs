//! `keys.sock`: jedno łącze od kontenera komórki ([`Feed`]) do łącznika ([`follow`]).
//!
//! Komórka wysyła część ([`Part`]) po połączeniu i po każdej zmianie. Wiadomość to długość (u32,
//! big-endian) i tyle bajtów ramki; długość zero odwołuje klucze. Łącznik odpowiada na każdą ośmioma
//! bajtami: czasem podpisu części, którą teraz ma, albo zerem. Dopiero ta odpowiedź mówi, że klucze są
//! w użyciu, więc komórka pokazuje ją nadawcy.
//!
//! Koniec łącza zabiera łącznikowi klucze: nowe daje dopiero nowe łącze.

use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use aura_chain_sdk::cell::connections::MOST_LIST_BYTES;
use aura_chain_sdk::secrets::MOST_SECRET_BYTES;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::watch;
use zeroize::Zeroizing;

use crate::held::{Held, Keys};
use crate::part::Part;
use crate::socket::{PAUSE, accept};

/// Najdłuższa ramka: największy sekret, największa lista i to, czyja jest część.
pub const MOST_FRAME_BYTES: usize = MOST_SECRET_BYTES + MOST_LIST_BYTES + 4 * 1024;

/// Najdłużej tyle druga strona łącza bierze wiadomość albo na nią odpowiada.
const PATIENCE: Duration = Duration::from_secs(5);

/// Co łącznik mówi o sobie na łączu.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Told {
    /// Czy łącznik jest połączony.
    pub connected: bool,
    /// Czas podpisu części, którą łącznik ma.
    pub issued_at: Option<u64>,
}

/// Strona komórki: klucze, które ma łącznik dostać, i to, co o nich mówi.
#[derive(Debug)]
pub struct Feed {
    held: Arc<Held>,
    told: watch::Sender<Told>,
}

impl Feed {
    pub fn new(held: Arc<Held>) -> Self {
        Self {
            held,
            told: watch::Sender::new(Told::default()),
        }
    }

    /// Ostatnie słowo łącznika i jego zmiany.
    pub fn told(&self) -> watch::Receiver<Told> {
        self.told.subscribe()
    }

    /// Podaje klucze łącznikowi, czyli użytkownikowi `user` na `listener`, po jednym połączeniu naraz.
    pub async fn serve(&self, listener: &UnixListener, user: u32) -> std::convert::Infallible {
        loop {
            let mut stream = accept(listener, user).await;
            self.told.send_replace(Told {
                connected: true,
                issued_at: None,
            });
            let ended = self.feed(&mut stream).await;
            self.told.send_replace(Told::default());
            tracing::info!(why = %ended, "the link to the connector ended");
            tokio::time::sleep(PAUSE).await;
        }
    }

    /// Prowadzi jedno łącze do końca i mówi, dlaczego się skończyło.
    async fn feed(&self, stream: &mut UnixStream) -> io::Error {
        let mut keys = self.held.keys();
        loop {
            keys.borrow_and_update();
            // Bieżące klucze z terminem, a nie wartość z kanału: po terminie nie wychodzą.
            let part = match self.held.now() {
                Keys::Held(part) => Some(part),
                Keys::Awaiting | Keys::Expired => None,
            };
            let exchanged = tokio::time::timeout(PATIENCE, async {
                write(stream, part.as_deref()).await?;
                stream.read_u64().await
            })
            .await
            .unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()));
            let issued_at = match exchanged {
                Ok(0) => None,
                Ok(issued_at) => Some(issued_at),
                Err(error) => return error,
            };
            if issued_at != part.as_ref().map(|part| part.issued_at) {
                tracing::error!("the connector did not take the keys it was given");
            }
            self.told.send_replace(Told {
                connected: true,
                issued_at,
            });

            // Łącznik sam niczego nie zaczyna, więc każdy bajt albo koniec zamyka łącze.
            tokio::select! {
                changed = keys.changed() => {
                    if changed.is_err() {
                        return io::Error::other("the cell ends");
                    }
                }
                read = stream.read_u8() => return match read {
                    Ok(_) => io::Error::other("the connector spoke first"),
                    Err(error) => error,
                },
            }
        }
    }
}

/// Bierze klucze z gniazda `path` do `held`, łącze po łączu; `connected` mówi, czy łącze jest.
pub async fn follow(path: &Path, held: &Held) -> std::convert::Infallible {
    let mut waiting = false;
    loop {
        match UnixStream::connect(path).await {
            Ok(mut stream) => {
                waiting = false;
                let ended = take(&mut stream, held).await;
                held.forget();
                tracing::info!(why = %ended, "the link to the cell ended");
            }
            Err(error) if !waiting => {
                waiting = true;
                tracing::info!(%error, "waiting for the cell");
            }
            Err(_) => {}
        }
        tokio::time::sleep(PAUSE).await;
    }
}

/// Bierze klucze z jednego łącza do jego końca i mówi, dlaczego się skończyło.
async fn take(stream: &mut UnixStream, held: &Held) -> io::Error {
    loop {
        let frame = match read(stream).await {
            Ok(frame) => frame,
            Err(error) => return error,
        };
        let issued_at = match frame {
            None => {
                held.forget();
                0
            }
            Some(frame) => match Part::decode(&frame) {
                Ok(part) => {
                    let issued_at = part.issued_at;
                    match held.keep(part) {
                        Ok(()) => issued_at,
                        Err(why) => return refused(held, &why),
                    }
                }
                Err(why) => return refused(held, &why),
            },
        };
        let answered = tokio::time::timeout(PATIENCE, stream.write_all(&issued_at.to_be_bytes()))
            .await
            .unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()));
        if let Err(error) = answered {
            return error;
        }
    }
}

/// Część, której łącznik nie bierze, zabiera mu też poprzednią: komórka ją już zastąpiła.
fn refused(held: &Held, why: &dyn std::fmt::Display) -> io::Error {
    held.forget();
    tracing::error!(%why, "the connector refused its keys");
    io::Error::new(io::ErrorKind::InvalidData, why.to_string())
}

async fn write(stream: &mut UnixStream, part: Option<&Part>) -> io::Result<()> {
    let frame = part.map(Part::encode).unwrap_or_default();
    let length = u32::try_from(frame.len())
        .ok()
        .filter(|_| frame.len() <= MOST_FRAME_BYTES)
        .ok_or_else(|| io::Error::other("the keys are longer than a frame"))?;
    stream.write_u32(length).await?;
    stream.write_all(&frame).await
}

/// Następna wiadomość; długość sprawdza, zanim weźmie pamięć.
async fn read(stream: &mut UnixStream) -> io::Result<Option<Zeroizing<Vec<u8>>>> {
    let length = usize::try_from(stream.read_u32().await?).unwrap_or(usize::MAX);
    if length == 0 {
        return Ok(None);
    }
    if length > MOST_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "a frame that is too long",
        ));
    }
    let mut frame = Zeroizing::new(vec![0; length]);
    tokio::time::timeout(PATIENCE, stream.read_exact(&mut frame))
        .await
        .unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()))?;
    Ok(Some(frame))
}
