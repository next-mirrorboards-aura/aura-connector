//! Część łącznika należy do jednej komórki.

mod common;

use aura_chain_sdk::cell::connector::ConnectorError;
use aura_chain_sdk::proto::aura::cell::v1::ConnectorFrame;
use aura_connector::link::MOST_FRAME_BYTES;
use aura_connector::part::{Owner, Part, PartError};
use buffa::Message as _;
use common::{LEASE, SENT, content, list, owner, part, public, secrets, try_part};
use mirrorboards_chain_sdk::delegation::DelegationError;

#[test]
fn a_part_comes_back_from_its_frame() {
    let sent = part(SENT);
    let frame = sent.encode();
    assert!(frame.len() < MOST_FRAME_BYTES);
    let got = Part::decode(&frame).unwrap();
    assert_eq!((got.number, got.issued_at), (41, SENT));
    assert_eq!(got.owner, owner());
    assert_eq!(got.connections.encode(), list().encode());
    assert_eq!(got.keys.encode(), sent.keys.encode());
    assert_eq!(got.encode(), frame);
}

/// Delegacja innej komórki, innego łańcucha albo innego klucza nie jest częścią tej komórki.
#[test]
fn a_delegation_of_another_cell_is_refused() {
    type Change = fn(&mut Owner);
    let owners: [(&str, Change); 3] = [
        ("installation", |o| o.installation = "aura-other".to_owned()),
        ("Mirrorboards chain", |o| {
            o.chain_id = "mirrorboards-other".to_owned()
        }),
        ("lease", |o| o.lease = LEASE.replace("/7/", "/8/")),
    ];
    for (what, change) in owners {
        let mut other = owner();
        change(&mut other);
        let error = try_part(&content(), SENT, other).unwrap_err();
        assert_eq!(error, PartError::Owner(what));
    }

    let mut key = content();
    key.key = public(&[8; 32]);
    let error = try_part(&key, SENT, owner()).unwrap_err();
    assert_eq!(error, PartError::Owner("signing key"));

    // Miejsce o nazwie najmu to nie najem.
    let mut place = content();
    place.place = std::mem::take(&mut place.lease);
    let error = try_part(&place, SENT, owner()).unwrap_err();
    assert_eq!(error, PartError::Owner("lease"));

    let mut client = content();
    client.kind =
        mirrorboards_chain_sdk::proto::mirrorboards::identity::v1::DelegationKind::DELEGATION_KIND_CLIENT.into();
    let error = try_part(&client, SENT, owner()).unwrap_err();
    assert_eq!(error, PartError::Delegation(DelegationError::Kind));
}

#[test]
fn a_part_that_does_not_fit_its_list_is_refused() {
    let mut less = secrets(&content(), SENT);
    less.keyless.clear();
    let error = Part::new(&less.encode_to_vec(), &list().encode(), SENT, owner()).unwrap_err();
    assert!(
        matches!(error, PartError::Keys(ConnectorError::List)),
        "{error:?}"
    );

    let whole = secrets(&content(), SENT).encode_to_vec();
    let error = Part::new(&whole, "[]", SENT, owner()).unwrap_err();
    assert!(matches!(error, PartError::Connections(_)), "{error:?}");

    // Termin liczy się od podpisu pakietu, więc inny czas podpisu to inna dostawa.
    let error = Part::new(&whole, &list().encode(), SENT - 1, owner()).unwrap_err();
    assert!(matches!(error, PartError::Keys(_)), "{error:?}");
}

#[test]
fn a_frame_of_another_shape_is_refused() {
    let frame = part(SENT).encode();
    assert_eq!(
        Part::decode(&frame[..frame.len() - 1]).unwrap_err(),
        PartError::Frame
    );
    assert_eq!(Part::decode(b"\xff").unwrap_err(), PartError::Frame);

    let mut more = ConnectorFrame::decode_from_slice(&frame).unwrap();
    more.__buffa_unknown_fields.push(buffa::UnknownField {
        number: 15,
        data: buffa::UnknownFieldData::Varint(1),
    });
    assert_eq!(
        Part::decode(&more.encode_to_vec()).unwrap_err(),
        PartError::Frame
    );

    let mut binary = ConnectorFrame::decode_from_slice(&frame).unwrap();
    binary.connections = vec![0xff];
    assert_eq!(
        Part::decode(&binary.encode_to_vec()).unwrap_err(),
        PartError::Frame
    );
}

/// Logi piszą część przez `Debug`: bez klucza podpisu, bez kluczy zasobów i bez delegacji.
#[test]
fn the_keys_are_not_in_the_debug_text() {
    let part = part(SENT);
    let text = format!("{part:?}");
    for key in ["9, 9, 9", "3, 3, 3", "4, 4, 4", "6, 6, 6", "0909", "0606"] {
        assert!(!text.contains(key), "{key} in {text}");
    }
}
