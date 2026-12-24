//! Pod ścieżką gniazda słucha najwyżej jeden proces, a obcego pliku nikt nie usuwa.

use std::io::ErrorKind;
use std::os::unix::fs::PermissionsExt as _;

use aura_connector::socket::listen;

#[tokio::test]
async fn a_socket_nobody_listens_on_is_replaced_and_a_live_one_is_not() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("s.sock");
    let first = listen(&path).unwrap();
    let mode = std::fs::metadata(&path).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o666);
    assert_eq!(listen(&path).unwrap_err().kind(), ErrorKind::AddrInUse);
    drop(first);
    drop(listen(&path).unwrap());
}

#[tokio::test]
async fn a_file_or_a_link_at_the_path_stays() {
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("file");
    std::fs::write(&file, "x").unwrap();
    assert_eq!(listen(&file).unwrap_err().kind(), ErrorKind::AlreadyExists);
    assert_eq!(std::fs::read(&file).unwrap(), b"x");

    let link = directory.path().join("link");
    std::os::unix::fs::symlink(directory.path().join("s.sock"), &link).unwrap();
    assert_eq!(listen(&link).unwrap_err().kind(), ErrorKind::AlreadyExists);
    assert!(std::fs::symlink_metadata(&link).unwrap().is_symlink());
}
