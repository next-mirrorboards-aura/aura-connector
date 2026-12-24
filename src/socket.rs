//! Gniazda uniksowe komórki: kto nasłuchuje, ten sprawdza użytkownika po drugiej stronie
//! (z jądra, `SO_PEERCRED`). Prawa pliku nie są granicą: łączy się inny użytkownik, więc są otwarte,
//! a granicą jest wolumen i ten użytkownik.

use std::io;
use std::os::unix::fs::{FileTypeExt as _, PermissionsExt as _};
use std::path::Path;
use std::time::Duration;

use tokio::net::{UnixListener, UnixStream};

/// Przerwa po połączeniu, którego nie udało się przyjąć, i przed kolejną próbą połączenia.
pub(crate) const PAUSE: Duration = Duration::from_millis(100);

/// Nasłuchuje pod `path`. Usuwa gniazdo, którego nikt już nie słucha; żywe gniazdo albo cokolwiek innego
/// pod tą ścieżką to błąd.
pub fn listen(path: &Path) -> io::Result<UnixListener> {
    match std::fs::symlink_metadata(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
        Ok(found) if !found.file_type().is_socket() => {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "something other than a socket is there",
            ));
        }
        Ok(_) => match std::os::unix::net::UnixStream::connect(path) {
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::AddrInUse,
                    "another process listens there",
                ));
            }
            Err(error) if error.kind() == io::ErrorKind::ConnectionRefused => {
                std::fs::remove_file(path)?;
            }
            Err(error) => return Err(error),
        },
    }
    let listener = UnixListener::bind(path)?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o666))?;
    Ok(listener)
}

/// Następne połączenie użytkownika `user`. Inny użytkownik nie dostaje ani bajtu.
pub async fn accept(listener: &UnixListener, user: u32) -> UnixStream {
    loop {
        let refused = match listener.accept().await {
            Ok((stream, _)) => match stream.peer_cred() {
                Ok(peer) if peer.uid() == user => return stream,
                Ok(peer) => format!("the user {} is not {user}", peer.uid()),
                Err(error) => error.to_string(),
            },
            Err(error) => error.to_string(),
        };
        tracing::warn!(refused, "a connection to the socket");
        tokio::time::sleep(PAUSE).await;
    }
}
