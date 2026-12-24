//! Część łącznika z jednej dostawy: klucze, lista połączeń i to, czyja jest. Ramkę
//! ([`ConnectorFrame`]) składa kontener komórki z sekretu pakietu i z koperty, a tymi samymi regułami
//! czyta ją łącznik.

use aura_chain_sdk::cell::connections::{Connections, ConnectionsError};
use aura_chain_sdk::cell::connector::{ConnectorError, ConnectorKeys};
use aura_chain_sdk::proto::aura::cell::v1::ConnectorFrame;
use buffa::Message as _;
use k256::ecdsa::SigningKey;
use mirrorboards_chain_sdk::at::At;
use mirrorboards_chain_sdk::delegation::{self, DelegationError};
use thiserror::Error;
use zeroize::{Zeroize as _, Zeroizing};

/// Czyja jest część: to, co kontener komórki wie z koperty i najmu, a nie z pakietu.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Owner {
    /// Instalacja aury (chain-id łańcucha aury).
    pub installation: String,
    /// Chain-id łańcucha Mirrorboards.
    pub chain_id: String,
    /// Pełna nazwa tożsamości usługi.
    pub service: String,
    /// Najem komórki.
    pub lease: String,
}

/// Sprawdzona część. `Debug` nie pokazuje kluczy.
#[derive(Debug)]
pub struct Part {
    pub owner: Owner,
    /// Numer tożsamości usługi, z delegacji jej klucza podpisu.
    pub number: u64,
    pub connections: Connections,
    pub keys: ConnectorKeys,
    /// Chwila podpisu pakietu w sekundach Unix.
    pub issued_at: u64,
}

/// Dlaczego część nie jest częścią tej komórki.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum PartError {
    #[error("the frame is not a message of its shape")]
    Frame,
    #[error(transparent)]
    Connections(#[from] ConnectionsError),
    #[error(transparent)]
    Keys(#[from] ConnectorError),
    #[error("the delegation of the signing key: {0}")]
    Delegation(#[from] DelegationError),
    #[error("the delegation is not for the {0} of this cell")]
    Owner(&'static str),
}

impl Part {
    /// Część z sekretu `secrets` pakietu podpisanego w `issued_at` i z listy `connections` z koperty
    /// komórki `owner`. Zgadza się klucz podpisu z delegacją, delegacja z komórką, a zasoby z listą.
    ///
    /// Podpisu delegacji część nie sprawdza: klucz tożsamości zna tylko łańcuch, a sprawdza go strażnik
    /// każdej wołanej usługi. Zła delegacja nie daje więc niczego poza odmową.
    pub fn new(
        secrets: &[u8],
        connections: &str,
        issued_at: u64,
        owner: Owner,
    ) -> Result<Self, PartError> {
        let connections = Connections::decode(connections)?;
        let keys = ConnectorKeys::decode(secrets, issued_at)?;
        keys.fits(&connections)?;

        let claimed = delegation::claimed_service(keys.delegation())?;
        let signing = SigningKey::from_slice(keys.signing_key())
            .map_err(|_| PartError::Owner("signing key"))?;
        let public = signing.verifying_key().to_encoded_point(true);
        for (same, what) in [
            (claimed.chain_id == owner.chain_id, "Mirrorboards chain"),
            (claimed.installation == owner.installation, "installation"),
            (claimed.at() == At::Lease(&owner.lease), "lease"),
            (claimed.key == public.as_bytes(), "signing key"),
        ] {
            if !same {
                return Err(PartError::Owner(what));
            }
        }
        Ok(Self {
            number: claimed.identity,
            owner,
            connections,
            keys,
            issued_at,
        })
    }

    /// Część z ramki `bytes`.
    pub fn decode(bytes: &[u8]) -> Result<Self, PartError> {
        let mut frame = ConnectorFrame::decode_from_slice(bytes).map_err(|_| PartError::Frame)?;
        let secrets = Zeroizing::new(std::mem::take(&mut frame.secrets));
        if !frame.__buffa_unknown_fields.is_empty() {
            return Err(PartError::Frame);
        }
        let connections = std::str::from_utf8(&frame.connections).map_err(|_| PartError::Frame)?;
        Self::new(
            &secrets,
            connections,
            frame.issued_at,
            Owner {
                installation: frame.installation,
                chain_id: frame.chain_id,
                service: frame.service,
                lease: frame.lease,
            },
        )
    }

    /// Ramka tej części.
    pub fn encode(&self) -> Zeroizing<Vec<u8>> {
        let mut frame = ConnectorFrame {
            secrets: self.keys.encode().to_vec(),
            connections: self.connections.encode().into_bytes(),
            issued_at: self.issued_at,
            installation: self.owner.installation.clone(),
            chain_id: self.owner.chain_id.clone(),
            service: self.owner.service.clone(),
            lease: self.owner.lease.clone(),
            ..Default::default()
        };
        let bytes = Zeroizing::new(frame.encode_to_vec());
        frame.secrets.zeroize();
        bytes
    }
}
