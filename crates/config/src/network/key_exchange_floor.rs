//! Floor pin for the key exchange group order of the TLS client config.
//!
//! This test lives outside `quic.rs` because the QUIC release fixtures compile that file
//! against stock `libp2p` builds without the `tls` feature or a `rustls` dependency.

/// The TLS client config the transport dials with offers the X25519MLKEM768 hybrid first,
/// so a remote that supports it negotiates it. This pins the `prefer-post-quantum` feature
/// of the workspace `rustls` dependency: without it the provider lists X25519 first.
#[test]
fn prefers_x25519_mlkem768_first() -> Result<(), libp2p::tls::certificate::GenError> {
    let key = libp2p::identity::Keypair::generate_ed25519();
    let config = libp2p::tls::make_client_config(&key, None)?;
    let first = config.crypto_provider().kx_groups.first().map(|group| group.name());
    assert_eq!(first, Some(rustls::NamedGroup::X25519MLKEM768));
    Ok(())
}
