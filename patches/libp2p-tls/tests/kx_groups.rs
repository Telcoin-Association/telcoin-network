//! Key exchange group tests for the carried libp2p-tls patch (issue #1942).

use rustls::NamedGroup;
use rustls::crypto::aws_lc_rs::kx_group::{SECP256R1, X25519, X25519MLKEM768};
use rustls::pki_types::ServerName;
use rustls::{ClientConnection, ServerConnection};
use std::sync::Arc;

use libp2p_identity::Keypair;
use libp2p_tls::{
    ConfigError, make_client_config, make_client_config_with_kx_groups,
    make_server_config_with_kx_groups,
};

#[test]
fn prefers_x25519_mlkem768() {
    let keypair = Keypair::generate_ed25519();
    let config = make_client_config(&keypair, None).unwrap();

    assert_eq!(
        config.crypto_provider().kx_groups[0].name(),
        NamedGroup::X25519MLKEM768
    );
}

fn pump(
    client: &mut ClientConnection,
    server: &mut ServerConnection,
    budget: u8,
) -> Result<(), Box<dyn std::error::Error>> {
    if budget == 0 || (!client.is_handshaking() && !server.is_handshaking()) {
        Ok(())
    } else {
        let mut client_flight = Vec::new();
        client.write_tls(&mut client_flight)?;
        if !client_flight.is_empty() {
            server.read_tls(&mut client_flight.as_slice())?;
            server.process_new_packets()?;
        }

        let mut server_flight = Vec::new();
        server.write_tls(&mut server_flight)?;
        if !server_flight.is_empty() {
            client.read_tls(&mut server_flight.as_slice())?;
            client.process_new_packets()?;
        }

        pump(client, server, budget.saturating_sub(1))
    }
}

fn handshake(
    client: rustls::ClientConfig,
    server: rustls::ServerConfig,
) -> Result<Option<NamedGroup>, Box<dyn std::error::Error>> {
    let mut client = ClientConnection::new(Arc::new(client), ServerName::try_from("l")?)?;
    let mut server = ServerConnection::new(Arc::new(server))?;

    pump(&mut client, &mut server, 16)?;

    Ok(client
        .negotiated_key_exchange_group()
        .map(|group| group.name()))
}

fn client(
    groups: &[&'static dyn rustls::crypto::SupportedKxGroup],
) -> Result<rustls::ClientConfig, ConfigError> {
    let keypair = Keypair::generate_ed25519();
    make_client_config_with_kx_groups(&keypair, None, groups)
}

fn server(
    groups: &[&'static dyn rustls::crypto::SupportedKxGroup],
) -> Result<rustls::ServerConfig, ConfigError> {
    let keypair = Keypair::generate_ed25519();
    make_server_config_with_kx_groups(&keypair, groups)
}

/// The explicit group list is offered and accepted in order, most preferred first.
#[test]
fn kx_group_list_restricts_the_offered_groups() -> Result<(), Box<dyn std::error::Error>> {
    let client = client(&[X25519, SECP256R1])?;

    assert_eq!(
        client
            .crypto_provider()
            .kx_groups
            .iter()
            .map(|group| group.name())
            .collect::<Vec<_>>(),
        vec![NamedGroup::X25519, NamedGroup::secp256r1]
    );

    let server = server(&[X25519, SECP256R1])?;

    assert_eq!(
        server
            .crypto_provider()
            .kx_groups
            .iter()
            .map(|group| group.name())
            .collect::<Vec<_>>(),
        vec![NamedGroup::X25519, NamedGroup::secp256r1]
    );

    Ok(())
}

/// Both peers prefer X25519MLKEM768, so that group is negotiated.
#[test]
fn two_entry_list_negotiates_the_first_entry_between_full_peers()
-> Result<(), Box<dyn std::error::Error>> {
    let client = client(&[X25519MLKEM768, X25519])?;
    let server = server(&[X25519MLKEM768, X25519])?;

    assert_eq!(handshake(client, server)?, Some(NamedGroup::X25519MLKEM768));

    Ok(())
}

/// The client falls back to X25519 when the server only supports X25519.
#[test]
fn two_entry_list_falls_back_to_the_second_entry_against_an_x25519_only_peer()
-> Result<(), Box<dyn std::error::Error>> {
    let client = client(&[X25519MLKEM768, X25519])?;
    let server = server(&[X25519])?;

    assert_eq!(handshake(client, server)?, Some(NamedGroup::X25519));

    Ok(())
}

/// Disjoint key exchange group lists make the handshake fail.
#[test]
fn disjoint_lists_fail_the_handshake() -> Result<(), Box<dyn std::error::Error>> {
    let client = client(&[X25519MLKEM768])?;
    let server = server(&[X25519])?;

    assert!(handshake(client, server).is_err());

    Ok(())
}

/// An empty key exchange group list is rejected by both builders.
#[test]
fn empty_list_is_a_builder_error() -> Result<(), Box<dyn std::error::Error>> {
    assert!(matches!(client(&[]), Err(ConfigError::Builder(_))));
    assert!(matches!(server(&[]), Err(ConfigError::Builder(_))));

    Ok(())
}
