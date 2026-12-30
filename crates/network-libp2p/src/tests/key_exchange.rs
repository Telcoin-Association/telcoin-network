//! Tests of the TLS key exchange policy of the QUIC transport.
//!
//! Two patched peers negotiate the X25519MLKEM768 hybrid group in both directions. A peer
//! whose TLS stack offers X25519 alone is refused under the strict policy, with the
//! application close code `0x4b58`, and is recorded as a downgrade under the default policy. A
//! two-entry list `[X25519MLKEM768, X25519]` negotiates the hybrid group between two patched
//! peers and falls back to X25519 against a classical-only client, while the default hybrid-only
//! list refuses that client before any policy runs.

use crate::{
    consensus::{key_exchange_wiring, rustls_kx_groups},
    error::NetworkError,
    metrics::SwarmMetrics,
    quic_incoming::client_hello_model::{
        worst_case_client_hello_bytes, CLIENT_HELLO_OVERHEAD_BYTES,
        ML_KEM_768_ENCAPSULATION_KEY_BYTES, X25519_KEY_BYTES,
    },
    types::NetworkType,
};
use assert_matches::assert_matches;
use futures::{future::poll_fn, StreamExt as _};
use libp2p::{
    core::{
        transport::{DialOpts, ListenerId, PortUse, Transport as _, TransportEvent},
        Endpoint,
    },
    identity::Keypair,
    multiaddr::Protocol,
    quic::{tokio::Transport as QuicTransport, Config as QuicTransportConfig, Error as QuicError},
    Multiaddr, PeerId,
};
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use parking_lot::Mutex;
use rustls::{
    client::{
        danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
        ResolvesClientCert,
    },
    pki_types::{CertificateDer, ServerName, UnixTime},
    quic::{ClientConnection, Version},
    DigitallySignedStruct, NamedGroup, SignatureScheme,
};
use std::{net::SocketAddr, pin::Pin, sync::Arc, time::Duration};
use tn_config::{KeyExchangeGroupError, KeyExchangeGroupName, QuicConfig};

/// Upper bound on the time one test waits to converge.
const WAIT: Duration = Duration::from_secs(20);

/// The application close code the transport sends on a key exchange downgrade ("KX").
const DOWNGRADE_CODE: u32 = 0x4b58;

/// The two-entry list of the issue #1942 acceptance test, most preferred first.
const TWO_ENTRY: &[KeyExchangeGroupName] =
    &[KeyExchangeGroupName::X25519Mlkem768, KeyExchangeGroupName::X25519];

/// Every `(peer, group)` the transport reported, one entry per completed handshake.
type Observed = Arc<Mutex<Vec<(PeerId, Option<NamedGroup>)>>>;

/// The outcome of one inbound handshake as the listener's upgrade future saw it.
type Inbound = Result<PeerId, QuicError>;

/// A transport config with the given strict switch that records every negotiated group.
fn observing_config(keypair: &Keypair, strict: bool, observed: &Observed) -> QuicTransportConfig {
    let mut config = QuicTransportConfig::new(keypair);
    config.require_post_quantum_key_exchange = strict;
    let sink = Arc::clone(observed);
    config.key_exchange_observer =
        Some(Arc::new(move |peer: &PeerId, group: Option<NamedGroup>| {
            sink.lock().push((*peer, group))
        }));
    config
}

/// A transport config like [`observing_config`] that offers exactly `groups`, most preferred
/// first.
fn observing_config_with_groups(
    keypair: &Keypair,
    strict: bool,
    observed: &Observed,
    groups: &[KeyExchangeGroupName],
) -> eyre::Result<QuicTransportConfig> {
    observing_config(keypair, strict, observed)
        .with_key_exchange_groups(&rustls_kx_groups(groups)?)
        .map_err(Into::into)
}

/// Pure ML-KEM names map to the error the startup check raises, so the transport never
/// installs a group this build cannot negotiate.
#[test]
fn rustls_kx_groups_refuses_pure_ml_kem_names() {
    assert_matches!(
        rustls_kx_groups(&[KeyExchangeGroupName::Mlkem768]),
        Err(KeyExchangeGroupError::PureMlKem(KeyExchangeGroupName::Mlkem768))
    );
    assert_matches!(
        rustls_kx_groups(&[KeyExchangeGroupName::Mlkem1024]),
        Err(KeyExchangeGroupError::PureMlKem(KeyExchangeGroupName::Mlkem1024))
    );
}

/// Listen on a loopback port and give back the transport and its listen address.
async fn listen(config: QuicTransportConfig) -> eyre::Result<(QuicTransport, Multiaddr)> {
    let mut transport = QuicTransport::new(config);
    transport.listen_on(ListenerId::next(), "/ip4/127.0.0.1/udp/0/quic-v1".parse()?)?;
    let event = poll_fn(|cx| Pin::new(&mut transport).poll(cx)).await;
    event
        .into_new_address()
        .map(|addr| (transport, addr))
        .ok_or_else(|| eyre::eyre!("first listener event is not a new address"))
}

/// Drive a listener in the background and report the outcome of every inbound handshake, and
/// every listener error (a handshake the QUIC accept already refused), in the order the listener
/// reports them.
fn serve(
    mut transport: QuicTransport,
) -> (tokio::task::JoinHandle<()>, tokio::sync::mpsc::UnboundedReceiver<Inbound>) {
    let (outcomes, inbound) = tokio::sync::mpsc::unbounded_channel();
    let events = futures::stream::poll_fn(move |cx| Pin::new(&mut transport).poll(cx).map(Some));
    let task = tokio::spawn(events.for_each(move |event| {
        let outcomes = outcomes.clone();
        match event {
            TransportEvent::Incoming { upgrade, .. } => {
                let _handshake = tokio::spawn(async move {
                    let _delivered = outcomes.send(upgrade.await.map(|(peer, _connection)| peer));
                });
            }
            TransportEvent::ListenerError { error, .. } => {
                let _delivered = outcomes.send(Err(error));
            }
            TransportEvent::NewAddress { .. }
            | TransportEvent::AddressExpired { .. }
            | TransportEvent::ListenerClosed { .. } => {}
        }
        futures::future::ready(())
    }));
    (task, inbound)
}

/// The UDP socket address of a loopback listen address.
fn socket_addr(addr: &Multiaddr) -> eyre::Result<SocketAddr> {
    addr.iter()
        .find_map(|protocol| if let Protocol::Udp(port) = protocol { Some(port) } else { None })
        .map(|port| SocketAddr::from(([127, 0, 0, 1], port)))
        .ok_or_else(|| eyre::eyre!("listen address {addr} has no udp port"))
}

/// Accepts any server certificate: the classical-only client only exercises the key exchange.
#[derive(Debug)]
struct AcceptAnyServer;

impl ServerCertVerifier for AcceptAnyServer {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        rustls::crypto::aws_lc_rs::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// Presents one fixed libp2p certificate to every server. rustls' `with_client_auth_cert`
/// parses the certificate with webpki, which rejects the critical libp2p extension
/// (`UnsupportedCriticalExtension`), so the certified key is built directly instead.
#[derive(Debug)]
struct FixedClientCert(Arc<rustls::sign::CertifiedKey>);

impl ResolvesClientCert for FixedClientCert {
    fn resolve(
        &self,
        _root_hint_subjects: &[&[u8]],
        _sigschemes: &[SignatureScheme],
    ) -> Option<Arc<rustls::sign::CertifiedKey>> {
        Some(Arc::clone(&self.0))
    }

    fn has_certs(&self) -> bool {
        true
    }
}

/// A quinn client that presents a libp2p certificate for `keypair` and offers X25519 alone:
/// what a peer without ML-KEM support looks like on the wire.
fn classical_only_client(keypair: &Keypair) -> eyre::Result<quinn::ClientConfig> {
    let (certificate, key) = libp2p_tls::certificate::generate(keypair)?;
    let mut provider = rustls::crypto::aws_lc_rs::default_provider();
    provider.kx_groups = vec![rustls::crypto::aws_lc_rs::kx_group::X25519];
    let signing_key = provider.key_provider.load_private_key(key)?;
    let certified = rustls::sign::CertifiedKey::new(vec![certificate], signing_key);
    let mut tls = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AcceptAnyServer))
        .with_client_cert_resolver(Arc::new(FixedClientCert(Arc::new(certified))));
    tls.alpn_protocols = vec![b"libp2p".to_vec()];
    quinn::crypto::rustls::QuicClientConfig::try_from(tls)
        .map(|crypto| quinn::ClientConfig::new(Arc::new(crypto)))
        .map_err(Into::into)
}

/// Dial the listener at `addr` from a classical-only client. The endpoint is returned so
/// that the caller keeps it alive; dropping it would close the connection.
async fn dial_classical_only(
    keypair: &Keypair,
    addr: &Multiaddr,
) -> eyre::Result<(quinn::Endpoint, Result<quinn::Connection, quinn::ConnectionError>)> {
    let endpoint = quinn::Endpoint::client("127.0.0.1:0".parse()?)?;
    let connecting =
        endpoint.connect_with(classical_only_client(keypair)?, socket_addr(addr)?, "l")?;
    tokio::time::timeout(WAIT, connecting)
        .await
        .map(|dialed| (endpoint, dialed))
        .map_err(Into::into)
}

/// Two patched peers negotiate the hybrid group in both directions and report the right peer,
/// also under the strict policy.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hybrid_group_negotiated_between_patched_peers() -> eyre::Result<()> {
    let (key_a, key_b) = (Keypair::generate_ed25519(), Keypair::generate_ed25519());
    let (seen_a, seen_b) = (Observed::default(), Observed::default());
    let (mut transport_a, _addr_a) = listen(observing_config(&key_a, true, &seen_a)).await?;
    let (transport_b, addr_b) = listen(observing_config(&key_b, true, &seen_b)).await?;
    let dial =
        transport_a.dial(addr_b, DialOpts { role: Endpoint::Dialer, port_use: PortUse::Reuse })?;
    let (server_a, _inbound_a) = serve(transport_a);
    let (server_b, mut inbound_b) = serve(transport_b);
    let (peer_seen_by_a, _connection) = tokio::time::timeout(WAIT, dial).await??;
    let peer_seen_by_b = tokio::time::timeout(WAIT, inbound_b.recv())
        .await?
        .ok_or_else(|| eyre::eyre!("listener b stopped"))??;
    assert_eq!(peer_seen_by_a, key_b.public().to_peer_id());
    assert_eq!(peer_seen_by_b, key_a.public().to_peer_id());
    assert_eq!(
        seen_a.lock().as_slice(),
        [(key_b.public().to_peer_id(), Some(NamedGroup::X25519MLKEM768))]
    );
    assert_eq!(
        seen_b.lock().as_slice(),
        [(key_a.public().to_peer_id(), Some(NamedGroup::X25519MLKEM768))]
    );
    server_a.abort();
    server_b.abort();
    Ok(())
}

/// With the two-entry list on both sides, two patched peers negotiate the first entry in both
/// directions.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_entry_list_negotiates_first_entry_when_both_support_it() -> eyre::Result<()> {
    let (key_a, key_b) = (Keypair::generate_ed25519(), Keypair::generate_ed25519());
    let (seen_a, seen_b) = (Observed::default(), Observed::default());
    let (mut transport_a, _addr_a) =
        listen(observing_config_with_groups(&key_a, false, &seen_a, TWO_ENTRY)?).await?;
    let (transport_b, addr_b) =
        listen(observing_config_with_groups(&key_b, false, &seen_b, TWO_ENTRY)?).await?;
    let dial =
        transport_a.dial(addr_b, DialOpts { role: Endpoint::Dialer, port_use: PortUse::Reuse })?;
    let (server_a, _inbound_a) = serve(transport_a);
    let (server_b, mut inbound_b) = serve(transport_b);
    let (peer_seen_by_a, _connection) = tokio::time::timeout(WAIT, dial).await??;
    let peer_seen_by_b = tokio::time::timeout(WAIT, inbound_b.recv())
        .await?
        .ok_or_else(|| eyre::eyre!("listener b stopped"))??;
    assert_eq!(peer_seen_by_a, key_b.public().to_peer_id());
    assert_eq!(peer_seen_by_b, key_a.public().to_peer_id());
    assert_eq!(
        seen_a.lock().as_slice(),
        [(key_b.public().to_peer_id(), Some(NamedGroup::X25519MLKEM768))]
    );
    assert_eq!(
        seen_b.lock().as_slice(),
        [(key_a.public().to_peer_id(), Some(NamedGroup::X25519MLKEM768))]
    );
    server_a.abort();
    server_b.abort();
    Ok(())
}

/// The strict check of the transport refuses a completed classical handshake: the upgrade
/// fails with the downgrade error and the client sees the `0x4b58` close. The listener is built
/// through the carried libp2p-quic setters, not through `key_exchange_wiring`, because the
/// startup validation refuses a strict config whose list carries a classical group. The test
/// therefore covers the runtime check a validated node keeps as its last line.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn strict_transport_refuses_classical_handshake_without_startup_validation(
) -> eyre::Result<()> {
    let seen = Observed::default();
    let (listener, addr) =
        listen(observing_config_with_groups(&Keypair::generate_ed25519(), true, &seen, TWO_ENTRY)?)
            .await?;
    let (server, mut inbound) = serve(listener);
    let client_key = Keypair::generate_ed25519();
    let (_endpoint, dialed) = dial_classical_only(&client_key, &addr).await?;
    let outcome = tokio::time::timeout(WAIT, inbound.recv())
        .await?
        .ok_or_else(|| eyre::eyre!("listener stopped"))?;
    assert_matches!(outcome, Err(QuicError::KeyExchangeDowngrade(Some(NamedGroup::X25519))));
    assert_eq!(
        seen.lock().as_slice(),
        [(client_key.public().to_peer_id(), Some(NamedGroup::X25519))]
    );
    let closed = dialed
        .map(|connection| futures::future::Either::Left(async move { connection.closed().await }))
        .unwrap_or_else(|error| futures::future::Either::Right(futures::future::ready(error)));
    let error = tokio::time::timeout(WAIT, closed).await?;
    assert_matches!(
        error,
        quinn::ConnectionError::ApplicationClosed(ref close)
            if close.error_code == quinn::VarInt::from_u32(DOWNGRADE_CODE)
    );
    server.abort();
    Ok(())
}

/// With the two-entry list, a listener under the default policy falls back to the second entry
/// against a client that offers X25519 alone, and records the classical group.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_entry_list_falls_back_to_second_entry_against_an_x25519_only_peer() -> eyre::Result<()>
{
    let seen = Observed::default();
    let (listener, addr) = listen(observing_config_with_groups(
        &Keypair::generate_ed25519(),
        false,
        &seen,
        TWO_ENTRY,
    )?)
    .await?;
    let (server, mut inbound) = serve(listener);
    let client_key = Keypair::generate_ed25519();
    let (_endpoint, dialed) = dial_classical_only(&client_key, &addr).await?;
    let _connection = dialed?;
    let outcome = tokio::time::timeout(WAIT, inbound.recv())
        .await?
        .ok_or_else(|| eyre::eyre!("listener stopped"))?;
    assert_matches!(outcome, Ok(peer) if peer == client_key.public().to_peer_id());
    assert_eq!(
        seen.lock().as_slice(),
        [(client_key.public().to_peer_id(), Some(NamedGroup::X25519))]
    );
    server.abort();
    Ok(())
}

/// The default list carries the hybrid group alone, so under the default policy a client that
/// offers X25519 alone fails the TLS handshake inside the QUIC accept: the listener reports the
/// connection error as a listener error, no inbound handshake starts, and nothing is recorded.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn default_list_refuses_classical_only_peer_in_lenient_mode() -> eyre::Result<()> {
    let seen = Observed::default();
    let (listener, addr) = listen(observing_config_with_groups(
        &Keypair::generate_ed25519(),
        false,
        &seen,
        &QuicConfig::default().key_exchange_groups,
    )?)
    .await?;
    let (server, mut inbound) = serve(listener);
    let client_key = Keypair::generate_ed25519();
    let (_endpoint, dialed) = dial_classical_only(&client_key, &addr).await?;
    assert!(dialed.is_err());
    let outcome = tokio::time::timeout(WAIT, inbound.recv())
        .await?
        .ok_or_else(|| eyre::eyre!("listener stopped"))?;
    assert_matches!(outcome, Err(QuicError::Connection(_)));
    assert!(seen.lock().is_empty());
    server.abort();
    Ok(())
}

/// The node copies the strict switch into the transport config and installs the observer that
/// counts every handshake. Losing either line would make strict mode a silent no-op.
#[test]
fn node_wiring_copies_strict_switch_and_installs_observer() -> eyre::Result<()> {
    let quic_config =
        QuicConfig { require_post_quantum_key_exchange: true, ..QuicConfig::default() };
    let recorder = DebuggingRecorder::new();
    let config = metrics::with_local_recorder(&recorder, || {
        let metrics = SwarmMetrics::new_for(&NetworkType::Worker(2));
        let transport = QuicTransportConfig::new(&Keypair::generate_ed25519());
        key_exchange_wiring(&quic_config, metrics, transport)
    })?;
    assert!(config.require_post_quantum_key_exchange);
    let observer = config
        .key_exchange_observer
        .ok_or_else(|| eyre::eyre!("no key exchange observer installed"))?;
    observer(&PeerId::random(), Some(NamedGroup::X25519));
    let counted =
        recorder.snapshotter().snapshot().into_vec().into_iter().find_map(|(key, _, _, value)| {
            let x25519_series = key.key().name() == "tn_network.key_exchange_negotiated_total"
                && key
                    .key()
                    .labels()
                    .any(|label| label.key() == "group" && label.value() == "X25519");
            x25519_series.then_some(value)
        });
    assert!(matches!(counted, Some(DebugValue::Counter(1))), "{counted:?}");
    Ok(())
}

/// The node installs the configured group list on the transport. A listener built through
/// `key_exchange_wiring` from the default config (the hybrid group alone, lenient mode) refuses
/// a client that offers X25519 alone inside the QUIC accept. The stock rustls list of the
/// transport would accept that client, so a lost list fails this test.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn key_exchange_wiring_installs_the_default_list() -> eyre::Result<()> {
    let keypair = Keypair::generate_ed25519();
    let metrics = SwarmMetrics::new_for(&NetworkType::Worker(2));
    let config =
        key_exchange_wiring(&QuicConfig::default(), metrics, QuicTransportConfig::new(&keypair))?;
    assert!(!config.require_post_quantum_key_exchange);
    let (listener, addr) = listen(config).await?;
    let (server, mut inbound) = serve(listener);
    let (_endpoint, dialed) = dial_classical_only(&Keypair::generate_ed25519(), &addr).await?;
    assert!(dialed.is_err());
    let outcome = tokio::time::timeout(WAIT, inbound.recv())
        .await?
        .ok_or_else(|| eyre::eyre!("listener stopped"))?;
    assert_matches!(outcome, Err(QuicError::Connection(_)));
    server.abort();
    Ok(())
}

/// `key_exchange_wiring` runs the startup validation, so every swarm gets every rule. A strict
/// config whose list carries a classical group and a list with a duplicate are both refused
/// before the transport config is rebuilt.
#[test]
fn key_exchange_wiring_refuses_a_list_the_startup_validation_refuses() {
    let wire = |quic_config: &QuicConfig| {
        key_exchange_wiring(
            quic_config,
            SwarmMetrics::new_for(&NetworkType::Worker(2)),
            QuicTransportConfig::new(&Keypair::generate_ed25519()),
        )
        .map(|_config| ())
    };
    let strict_with_classical = QuicConfig {
        require_post_quantum_key_exchange: true,
        key_exchange_groups: TWO_ENTRY.to_vec(),
        ..QuicConfig::default()
    };
    assert_matches!(
        wire(&strict_with_classical),
        Err(NetworkError::KeyExchangeGroups(KeyExchangeGroupError::ClassicalInStrictMode(
            KeyExchangeGroupName::X25519
        )))
    );
    let duplicate = QuicConfig {
        key_exchange_groups: vec![
            KeyExchangeGroupName::X25519Mlkem768,
            KeyExchangeGroupName::X25519Mlkem768,
        ],
        ..QuicConfig::default()
    };
    assert_matches!(
        wire(&duplicate),
        Err(NetworkError::KeyExchangeGroups(KeyExchangeGroupError::Duplicate(
            KeyExchangeGroupName::X25519Mlkem768
        )))
    );
}

/// QUIC transport parameter bytes of the measured hello: the upper end of the 60 to 150
/// bytes a node sends.
const TRANSPORT_PARAMETER_BYTES: usize = 150;

/// A real ClientHello for the default hybrid-only list stays under the model. The hello is
/// built through the carried `libp2p-tls` client config and a rustls QUIC client connection.
/// The measured hello is within the upper bound of the model for that list, and the measured
/// bytes outside the key share are within `CLIENT_HELLO_OVERHEAD_BYTES`, so a rustls or
/// `libp2p-tls` change that grows the hello past the constant fails here.
#[test]
fn measured_hybrid_only_client_hello_is_within_the_model_upper_bound() -> eyre::Result<()> {
    let groups = rustls_kx_groups(&QuicConfig::default().key_exchange_groups)?;
    let keypair = Keypair::generate_ed25519();
    let tls = libp2p_tls::make_client_config_with_kx_groups(&keypair, None, &groups)?;
    let mut connection = ClientConnection::new(
        Arc::new(tls),
        Version::V1,
        ServerName::try_from("l")?,
        vec![0; TRANSPORT_PARAMETER_BYTES],
    )?;
    let mut hello = Vec::new();
    let _keys = connection.write_hs(&mut hello);
    let measured = hello.len();
    let key_share = ML_KEM_768_ENCAPSULATION_KEY_BYTES + X25519_KEY_BYTES;
    let overhead = measured
        .checked_sub(key_share)
        .ok_or_else(|| eyre::eyre!("the {measured}-byte hello holds no hybrid key share"))?;
    let upper_bound = key_share + CLIENT_HELLO_OVERHEAD_BYTES;
    assert!(
        measured <= upper_bound,
        "the measured ClientHello is {measured} bytes but the upper bound of the model is {upper_bound} bytes"
    );
    assert!(
        CLIENT_HELLO_OVERHEAD_BYTES >= overhead,
        "the measured overhead is {overhead} bytes but CLIENT_HELLO_OVERHEAD_BYTES is {CLIENT_HELLO_OVERHEAD_BYTES}"
    );
    assert!(
        measured <= worst_case_client_hello_bytes(),
        "the measured ClientHello is {measured} bytes, above the worst case of the model"
    );
    Ok(())
}

/// Recorded fields of one tracing event, as `(name, Debug value)` pairs.
#[derive(Clone, Debug, Default)]
struct EventFields(
    /// The pairs in the order the event recorded them.
    Vec<(String, String)>,
);

impl EventFields {
    /// Read one field by name, without relying on tracing's field ordering.
    fn value(&self, name: &str) -> Option<&str> {
        self.0.iter().find(|(key, _)| key == name).map(|(_, value)| value.as_str())
    }
}

impl tracing::field::Visit for EventFields {
    /// Keep the field as its name and its `Debug` text. Every other record method lands here.
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.push((field.name().to_owned(), format!("{value:?}")));
    }
}

/// Tracing sink that keeps the level, target and fields of every event seen on the test thread.
#[derive(Clone, Debug, Default)]
struct LevelCapture(
    /// One `(level, target, fields)` entry for each event, in emission order.
    Arc<Mutex<Vec<(tracing::Level, String, EventFields)>>>,
);

impl LevelCapture {
    /// The fields of every transport event (target prefix `libp2p_quic`) written at `level`.
    fn transport_events(&self, level: tracing::Level) -> Vec<EventFields> {
        self.0
            .lock()
            .iter()
            .filter(|(seen, target, _)| *seen == level && target.starts_with("libp2p_quic"))
            .map(|(_, _, fields)| fields.clone())
            .collect()
    }

    /// The number of transport events at `level` whose `message` field contains `text`.
    fn transport_count(&self, level: tracing::Level, text: &str) -> usize {
        self.transport_events(level)
            .iter()
            .filter(|fields| fields.value("message").is_some_and(|message| message.contains(text)))
            .count()
    }
}

impl tracing::Subscriber for LevelCapture {
    /// Every callsite is enabled, so that no level is filtered before the sink sees it.
    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        true
    }
    /// Spans are not tracked: every span gets the same identifier.
    fn new_span(&self, _attributes: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    /// Span values are not kept.
    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}
    /// Span relations are not kept.
    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}
    /// Span entry is not kept.
    fn enter(&self, _span: &tracing::span::Id) {}
    /// Span exit is not kept.
    fn exit(&self, _span: &tracing::span::Id) {}
    /// Keep the level, the target and the fields of the event.
    fn event(&self, event: &tracing::Event<'_>) {
        let mut fields = EventFields::default();
        event.record(&mut fields);
        self.0.lock().push((
            *event.metadata().level(),
            event.metadata().target().to_owned(),
            fields,
        ));
    }
}

/// Number of classical-only clients the inbound test drives against one strict listener.
const INBOUND_HANDSHAKES: usize = 3;

/// Presents one fixed libp2p certificate to every client. Like [`FixedClientCert`], it keeps
/// rustls away from the webpki parse that rejects the critical libp2p extension, which
/// `with_single_cert` runs.
#[derive(Debug)]
struct FixedServerCert(
    /// The libp2p certificate and its signing key.
    Arc<rustls::sign::CertifiedKey>,
);

impl rustls::server::ResolvesServerCert for FixedServerCert {
    /// Give the same certified key for every client hello.
    fn resolve(
        &self,
        _client_hello: rustls::server::ClientHello<'_>,
    ) -> Option<Arc<rustls::sign::CertifiedKey>> {
        Some(Arc::clone(&self.0))
    }
}

/// Classical-only QUIC server (the shape of an old build) that this node dials; the mirror of
/// [`classical_only_client`]. It presents a libp2p certificate for `keypair`, offers X25519
/// alone and asks for no client certificate.
fn classical_only_server(keypair: &Keypair) -> eyre::Result<quinn::ServerConfig> {
    let (certificate, key) = libp2p_tls::certificate::generate(keypair)?;
    let mut provider = rustls::crypto::aws_lc_rs::default_provider();
    provider.kx_groups = vec![rustls::crypto::aws_lc_rs::kx_group::X25519];
    let signing_key = provider.key_provider.load_private_key(key)?;
    let certified = rustls::sign::CertifiedKey::new(vec![certificate], signing_key);
    let mut tls = rustls::ServerConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_no_client_auth()
        .with_cert_resolver(Arc::new(FixedServerCert(Arc::new(certified))));
    tls.alpn_protocols = vec![b"libp2p".to_vec()];
    quinn::crypto::rustls::QuicServerConfig::try_from(tls)
        .map(|crypto| quinn::ServerConfig::with_crypto(Arc::new(crypto)))
        .map_err(Into::into)
}

/// Binds a classical-only server on localhost and accepts exactly one connection. The caller
/// must be inside a tokio runtime: the endpoint driver and the accept task are spawned on it.
fn serve_classical_only(
    keypair: &Keypair,
) -> eyre::Result<(Multiaddr, tokio::task::JoinHandle<eyre::Result<quinn::Connection>>)> {
    let endpoint =
        quinn::Endpoint::server(classical_only_server(keypair)?, "127.0.0.1:0".parse()?)?;
    let port = endpoint.local_addr()?.port();
    let addr: Multiaddr = format!("/ip4/127.0.0.1/udp/{port}/quic-v1").parse()?;
    let accepted = tokio::spawn(async move {
        let incoming = endpoint
            .accept()
            .await
            .ok_or_else(|| eyre::eyre!("classical server endpoint closed"))?;
        let connecting = incoming.accept()?;
        tokio::time::timeout(WAIT, connecting).await?.map_err(eyre::Report::from)
    });
    Ok((addr, accepted))
}

/// Issue #1951, inbound side: a strict listener refuses every classical-only client, the
/// observer and the node metric count each handshake, and the transport writes the downgrade
/// line at `debug`. A remote peer decides how many inbound handshakes arrive, so a `warn` line
/// for each one would let that peer flood the log.
#[tokio::test]
async fn inbound_classical_handshakes_log_no_warn() -> eyre::Result<()> {
    // The sink is a thread-local default. On the current_thread runtime every spawned task,
    // including the transport driver and the upgrade tasks, is polled on the test thread, so
    // the sink sees every transport event.
    let sink = LevelCapture::default();
    let _guard = tracing::subscriber::set_default(sink.clone());
    let seen = Observed::default();
    // The two-entry list lets the classical handshake complete, so that the transport logs it.
    // The startup validation refuses that list together with the strict switch, so the switch is
    // set on the transport config after the wiring.
    let quic_config =
        QuicConfig { key_exchange_groups: TWO_ENTRY.to_vec(), ..QuicConfig::default() };
    let recorder = DebuggingRecorder::new();
    let mut config = metrics::with_local_recorder(&recorder, || {
        let metrics = SwarmMetrics::new_for(&NetworkType::Worker(2));
        let transport = QuicTransportConfig::new(&Keypair::generate_ed25519());
        key_exchange_wiring(&quic_config, metrics, transport)
    })?;
    config.require_post_quantum_key_exchange = true;
    // Keep the observer the node installs, so that the real metric counts, and record each
    // report next to it.
    let count_handshake = config
        .key_exchange_observer
        .take()
        .ok_or_else(|| eyre::eyre!("no key exchange observer installed"))?;
    let record = Arc::clone(&seen);
    config.key_exchange_observer =
        Some(Arc::new(move |peer: &PeerId, group: Option<NamedGroup>| {
            record.lock().push((*peer, group));
            count_handshake(peer, group)
        }));
    let (listener, addr) = listen(config).await?;
    let (server, mut inbound) = serve(listener);
    let listener_addr = &addr;
    let closes = futures::stream::iter(0..INBOUND_HANDSHAKES)
        .then(move |_| async move {
            let (_endpoint, dialed) =
                dial_classical_only(&Keypair::generate_ed25519(), listener_addr).await?;
            let closed = dialed.map_or_else(
                |error| futures::future::Either::Right(futures::future::ready(error)),
                |connection| {
                    futures::future::Either::Left(async move { connection.closed().await })
                },
            );
            tokio::time::timeout(WAIT, closed).await.map_err(eyre::Report::from)
        })
        .collect::<Vec<eyre::Result<quinn::ConnectionError>>>()
        .await
        .into_iter()
        .collect::<eyre::Result<Vec<_>>>()?;
    let outcomes = tokio::time::timeout(
        WAIT,
        futures::stream::poll_fn(|cx| inbound.poll_recv(cx))
            .take(INBOUND_HANDSHAKES)
            .collect::<Vec<Inbound>>(),
    )
    .await?;
    assert_eq!(outcomes.len(), INBOUND_HANDSHAKES);
    outcomes.iter().for_each(|outcome| {
        assert_matches!(outcome, Err(QuicError::KeyExchangeDowngrade(Some(NamedGroup::X25519))));
    });
    let groups = seen.lock().iter().map(|(_, group)| *group).collect::<Vec<_>>();
    assert_eq!(groups, vec![Some(NamedGroup::X25519); INBOUND_HANDSHAKES]);
    let warns = sink.transport_events(tracing::Level::WARN);
    assert!(warns.is_empty(), "{warns:?}");
    assert_eq!(sink.transport_count(tracing::Level::DEBUG, "non post-quantum"), INBOUND_HANDSHAKES);
    assert_eq!(closes.len(), INBOUND_HANDSHAKES);
    closes.iter().for_each(|error| {
        assert_matches!(
            error,
            quinn::ConnectionError::ApplicationClosed(close)
                if close.error_code == quinn::VarInt::from_u32(DOWNGRADE_CODE)
        );
    });
    let expected = u64::try_from(INBOUND_HANDSHAKES)?;
    let counted =
        recorder.snapshotter().snapshot().into_vec().into_iter().find_map(|(key, _, _, value)| {
            let x25519_series = key.key().name() == "tn_network.key_exchange_negotiated_total"
                && key
                    .key()
                    .labels()
                    .any(|label| label.key() == "group" && label.value() == "X25519");
            x25519_series.then_some(value)
        });
    assert!(
        matches!(counted, Some(DebugValue::Counter(count)) if count == expected),
        "{counted:?}"
    );
    server.abort();
    Ok(())
}

/// Issue #1951, outbound side: this node chose to dial the peer, so one classical handshake
/// writes exactly one `warn` line, with the `Outbound` direction, and no `debug` downgrade
/// line.
#[tokio::test]
async fn outbound_classical_handshake_logs_one_warn() -> eyre::Result<()> {
    // The sink is a thread-local default. On the current_thread runtime every spawned task,
    // including the transport driver and the upgrade tasks, is polled on the test thread, so
    // the sink sees every transport event.
    let sink = LevelCapture::default();
    let _guard = tracing::subscriber::set_default(sink.clone());
    let (server_key, node_key) = (Keypair::generate_ed25519(), Keypair::generate_ed25519());
    let seen = Observed::default();
    let (server_addr, server) = serve_classical_only(&server_key)?;
    let (mut transport, _addr) = listen(observing_config(&node_key, false, &seen)).await?;
    let dial = transport
        .dial(server_addr, DialOpts { role: Endpoint::Dialer, port_use: PortUse::Reuse })?;
    let (node, _inbound) = serve(transport);
    let (peer, _connection) = tokio::time::timeout(WAIT, dial).await??;
    assert_eq!(peer, server_key.public().to_peer_id());
    let _server_connection = server.await??;
    assert_eq!(seen.lock().as_slice(), [(peer, Some(NamedGroup::X25519))]);
    let warns = sink.transport_events(tracing::Level::WARN);
    assert_eq!(warns.len(), 1, "{warns:?}");
    assert!(warns.iter().all(|event| event.value("direction") == Some("Outbound")), "{warns:?}");
    assert!(
        warns.iter().all(|event| {
            event.value("message").is_some_and(|message| message.contains("non post-quantum"))
        }),
        "{warns:?}"
    );
    assert_eq!(sink.transport_count(tracing::Level::DEBUG, "non post-quantum"), 0);
    node.abort();
    Ok(())
}
