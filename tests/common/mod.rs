//! Prawdziwe części łącznika: delegacja usługi podpisana kluczem jej tożsamości i klucze zasobów.

#![allow(dead_code)]

use std::os::unix::fs::MetadataExt as _;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use aura_chain_sdk::cell::connections::{Connection, Connections};
use aura_chain_sdk::cell::connector::KEYS_FOR;
use aura_chain_sdk::proto::aura::cell::v1::ConnectorSecrets;
use aura_chain_sdk::proto::aura::keys::v1::{Keyless, OpenKey, ResourceKey, Withheld};
use aura_connector::held::Clock;
use aura_connector::part::{Owner, Part, PartError};
use buffa::Message as _;
use k256::ecdsa::SigningKey;
use mirrorboards_chain_sdk::delegation;
use mirrorboards_chain_sdk::proto::mirrorboards::identity::v1::{
    DelegationContent, DelegationKind,
};

pub const SENT: u64 = 1_798_000_000;
pub const LEASE: &str = "aura1owner/7/1/1/aura1provider";
pub const METHOD: &str = "/aura.xs3.v1.Bucket/GetObject";

const IDENTITY_KEY: [u8; 32] = [7; 32];
const SERVICE_KEY: [u8; 32] = [9; 32];

pub fn owner() -> Owner {
    Owner {
        installation: "aura-localnet".to_owned(),
        chain_id: "mirrorboards-localnet".to_owned(),
        service: "mania/notes".to_owned(),
        lease: LEASE.to_owned(),
    }
}

/// Treść delegacji usługi `owner()`.
pub fn content() -> DelegationContent {
    DelegationContent {
        chain_id: owner().chain_id,
        identity: 41,
        kind: DelegationKind::DELEGATION_KIND_SERVICE.into(),
        key: public(&SERVICE_KEY),
        installation: owner().installation,
        lease: owner().lease,
        ..Default::default()
    }
}

pub fn public(key: &[u8; 32]) -> Vec<u8> {
    let key = SigningKey::from_slice(key).unwrap();
    key.verifying_key()
        .to_encoded_point(true)
        .as_bytes()
        .to_vec()
}

/// Lista z zasobem 11 (`files`), zasobem 12 bez roli (`closed`), zasobem 15 bez klucza (`plain`) i z całą
/// usługą (`whole`).
pub fn list() -> Connections {
    let connection = |name: &str, resource| Connection {
        methods: vec![METHOD.to_owned()],
        name: name.to_owned(),
        resource,
        service: 9,
        target: "aura/xs3".to_owned(),
    };
    Connections::new(vec![
        connection("closed", Some(12)),
        connection("files", Some(11)),
        connection("plain", Some(15)),
        connection("whole", None),
    ])
    .unwrap()
}

/// Sekret łącznika z dostawy z chwili `issued_at` z delegacją o treści `content`.
pub fn secrets(content: &DelegationContent, issued_at: u64) -> ConnectorSecrets {
    ConnectorSecrets {
        delegation: delegation::sign(content, &IDENTITY_KEY).unwrap(),
        signing_key: SERVICE_KEY.to_vec(),
        resource_keys: vec![ResourceKey {
            resource: 11,
            epoch: 1,
            names_key: vec![3; 32],
            write_key: vec![4; 32],
            public_key: vec![5; 32],
            open: vec![OpenKey {
                epoch: 1,
                key: vec![6; 32],
                ..Default::default()
            }],
            ..Default::default()
        }],
        withheld: vec![Withheld {
            resource: 12,
            reason: "role".to_owned(),
            ..Default::default()
        }],
        keyless: vec![Keyless {
            resource: 15,
            ..Default::default()
        }],
        expires_at: issued_at + KEYS_FOR,
        ..Default::default()
    }
}

pub fn try_part(
    content: &DelegationContent,
    issued_at: u64,
    owner: Owner,
) -> Result<Part, PartError> {
    let secrets = secrets(content, issued_at).encode_to_vec();
    Part::new(&secrets, &list().encode(), issued_at, owner)
}

/// Dobra część z dostawy z chwili `issued_at`.
pub fn part(issued_at: u64) -> Part {
    try_part(&content(), issued_at, owner()).unwrap()
}

/// Zegar maszyny, który przestawia test.
#[derive(Clone)]
pub struct Hands(Arc<AtomicU64>);

impl Hands {
    pub fn at(time: u64) -> Self {
        Self(Arc::new(AtomicU64::new(time)))
    }

    pub fn set(&self, time: u64) {
        self.0.store(time, Ordering::SeqCst);
    }

    pub fn clock(&self) -> Clock {
        let time = Arc::clone(&self.0);
        Arc::new(move || time.load(Ordering::SeqCst))
    }
}

/// Użytkownik tego testu.
pub fn me(directory: &Path) -> u32 {
    std::fs::metadata(directory).unwrap().uid()
}

/// Czeka, aż `reached` da wartość; po 10 s to błąd testu.
pub async fn until<T>(what: &str, mut reached: impl FnMut() -> Option<T>) -> T {
    let looked = async {
        loop {
            if let Some(value) = reached() {
                return value;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), looked)
        .await
        .unwrap_or_else(|_| panic!("{what}: not reached"))
}
