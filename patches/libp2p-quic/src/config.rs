// Copyright 2017-2020 Parity Technologies (UK) Ltd.
//
// Permission is hereby granted, free of charge, to any person obtaining a
// copy of this software and associated documentation files (the "Software"),
// to deal in the Software without restriction, including without limitation
// the rights to use, copy, modify, merge, publish, distribute, sublicense,
// and/or sell copies of the Software, and to permit persons to whom the
// Software is furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS
// OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
// FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER
// DEALINGS IN THE SOFTWARE.

use std::{num::NonZeroUsize, sync::Arc, time::Duration};

use libp2p_identity::PeerId;
use quinn::{
    MtuDiscoveryConfig, VarInt,
    crypto::rustls::{NoInitialCipherSuite, QuicClientConfig, QuicServerConfig},
    rustls::{NamedGroup, crypto::SupportedKxGroup},
};

use crate::incoming::IncomingStats;

/// Observer of the key exchange group each TLS handshake negotiated. It is
/// called with the remote peer and the group; `None` means that quinn exposed
/// no rustls handshake data for the connection.
pub type KeyExchangeObserver = Arc<dyn Fn(&PeerId, Option<NamedGroup>) + Send + Sync>;

/// Config for the transport.
#[derive(Clone)]
pub struct Config {
    /// Timeout for the initial handshake when establishing a connection.
    /// The actual timeout is the minimum of this and the [`Config::max_idle_timeout`].
    pub handshake_timeout: Duration,
    /// Maximum duration of inactivity in ms to accept before timing out the connection.
    pub max_idle_timeout: u32,
    /// Period of inactivity before sending a keep-alive packet.
    /// Must be set lower than the idle_timeout of both
    /// peers to be effective.
    ///
    /// See [`quinn::TransportConfig::keep_alive_interval`] for more
    /// info.
    pub keep_alive_interval: Duration,
    /// Maximum number of incoming bidirectional streams that may be open
    /// concurrently by the remote peer.
    pub max_concurrent_stream_limit: u32,

    /// Max unacknowledged data in bytes that may be sent on a single stream.
    pub max_stream_data: u32,

    /// Max unacknowledged data in bytes that may be sent in total on all streams
    /// of a connection.
    pub max_connection_data: u32,

    /// Support QUIC version draft-29 for dialing and listening.
    ///
    /// Per default only QUIC Version 1 / [`libp2p_core::multiaddr::Protocol::QuicV1`]
    /// is supported.
    ///
    /// If support for draft-29 is enabled servers support draft-29 and version 1 on all
    /// QUIC listening addresses.
    /// As client the version is chosen based on the remote's address.
    #[deprecated(note = "QUIC draft versions are no longer supported")]
    pub support_draft_29: bool,

    /// TLS client config for the inner [`quinn::ClientConfig`].
    client_tls_config: Arc<QuicClientConfig>,
    /// TLS server config for the inner [`quinn::ServerConfig`].
    server_tls_config: Arc<QuicServerConfig>,
    /// Libp2p identity of the node.
    keypair: libp2p_identity::Keypair,

    /// Parameters governing MTU discovery. See [`MtuDiscoveryConfig`] for details.
    mtu_discovery_config: Option<MtuDiscoveryConfig>,

    /// Answer every incoming connection attempt whose source address is not
    /// validated with a QUIC Retry packet (RFC 9000 section 8.1), before the
    /// listener creates any connection state for it. The remote must echo the
    /// Retry token from its address to get a handshake.
    ///
    /// Default `false` (upstream behavior: accept every attempt).
    pub retry_unvalidated_incoming: bool,

    /// Lifetime of the Retry tokens this endpoint issues.
    /// `None` keeps the quinn default. See [`quinn::ServerConfig::retry_token_lifetime`].
    pub retry_token_lifetime: Option<Duration>,

    /// Maximum number of incoming attempts one endpoint holds before the
    /// listener decides on them. Further Initial packets are dropped.
    /// `None` keeps the quinn default. See [`quinn::ServerConfig::max_incoming`].
    pub max_incoming: Option<usize>,

    /// Maximum bytes buffered for one incoming attempt before the listener
    /// decides on it. `None` keeps the quinn default.
    /// See [`quinn::ServerConfig::incoming_buffer_size`].
    pub incoming_buffer_size: Option<u64>,

    /// Maximum bytes buffered for all incoming attempts of one endpoint.
    /// `None` keeps the quinn default.
    /// See [`quinn::ServerConfig::incoming_buffer_size_total`].
    pub incoming_buffer_size_total: Option<u64>,

    /// Maximum number of Retry, Refuse or Ignore outcomes a listener handles in
    /// one poll. When a listener reaches it, the listener wakes its task and
    /// returns `Poll::Pending`, so that the task yields to the executor.
    /// An Accept outcome always returns an event at once. Values below 1 act as 1.
    pub max_incoming_outcomes_per_poll: usize,

    /// Shared counters of the listener decisions. Keep a clone of the [`Arc`]
    /// before the transport is built to read them.
    pub incoming_stats: Arc<IncomingStats>,

    /// Where a listener decides on inbound connection attempts and accepts them.
    ///
    /// `None` (default) keeps the inline path: the listener decides and accepts
    /// inside `Transport::poll`, on the swarm task. `Some(capacity)`: each
    /// listener spawns one task on the provider runtime that waits for attempts,
    /// applies the Retry policy and the per-poll outcome cap, runs
    /// `Incoming::accept`, and queues the accepted handshakes in a bounded channel
    /// of `capacity` entries until the swarm takes them. The bound is explicit: at
    /// most `capacity` accepted handshakes wait for the swarm, and
    /// [`Config::max_incoming`] bounds the attempts ahead of them.
    ///
    /// A measurement prototype for telcoin-network issue #1741, not a production
    /// default.
    pub inbound_accept_task: Option<NonZeroUsize>,

    /// Refuse every connection, inbound and outbound, whose TLS handshake did
    /// not negotiate the X25519MLKEM768 hybrid key exchange group. Such a
    /// connection is closed with an application error and its upgrade fails
    /// with [`Error::KeyExchangeDowngrade`](crate::Error::KeyExchangeDowngrade).
    ///
    /// Default `false`: every negotiated group is accepted and only reported
    /// through [`Config::key_exchange_observer`].
    ///
    /// Whatever the switch, the transport logs every handshake that did not
    /// negotiate the hybrid, before the switch applies: at `debug` for an
    /// inbound handshake (the remote dialed this node, the line runs before
    /// peer admission, and the observer counts it) and at `warn` for an
    /// outbound handshake (this node dialed the remote). A hybrid handshake
    /// is logged at `debug` in both directions.
    pub require_post_quantum_key_exchange: bool,

    /// Called after every completed handshake, inbound and outbound, with the
    /// remote peer and the negotiated key exchange group, before
    /// [`Config::require_post_quantum_key_exchange`] applies.
    ///
    /// Default `None`.
    pub key_exchange_observer: Option<KeyExchangeObserver>,
}

/// Errors from installing a key exchange group list on a [`Config`].
#[derive(Debug, thiserror::Error)]
pub enum KeyExchangeGroupsError {
    /// The carried libp2p-tls builders rejected the list or the node identity.
    #[error("rebuilding the TLS configurations with the key exchange group list failed: {0}")]
    Tls(#[from] libp2p_tls::ConfigError),
    /// quinn found no cipher suite for the QUIC Initial packets in a rebuilt configuration.
    #[error("the rebuilt TLS configuration has no QUIC initial cipher suite: {0}")]
    Quic(#[from] NoInitialCipherSuite),
}

#[expect(deprecated)]
impl Config {
    /// Creates a new configuration object with default values.
    pub fn new(keypair: &libp2p_identity::Keypair) -> Self {
        let client_tls_config = Arc::new(
            QuicClientConfig::try_from(libp2p_tls::make_client_config(keypair, None).unwrap())
                .unwrap(),
        );
        let server_tls_config = Arc::new(
            QuicServerConfig::try_from(libp2p_tls::make_server_config(keypair).unwrap()).unwrap(),
        );
        Self {
            client_tls_config,
            server_tls_config,
            support_draft_29: false,
            handshake_timeout: Duration::from_secs(5),
            max_idle_timeout: 10 * 1000,
            max_concurrent_stream_limit: 256,
            keep_alive_interval: Duration::from_secs(5),
            max_connection_data: 15_000_000,

            // Ensure that one stream is not consuming the whole connection.
            max_stream_data: 10_000_000,
            keypair: keypair.clone(),
            mtu_discovery_config: Some(Default::default()),
            retry_unvalidated_incoming: false,
            retry_token_lifetime: None,
            max_incoming: None,
            incoming_buffer_size: None,
            incoming_buffer_size_total: None,
            max_incoming_outcomes_per_poll: 128,
            incoming_stats: Arc::new(IncomingStats::default()),
            inbound_accept_task: None,
            require_post_quantum_key_exchange: false,
            key_exchange_observer: None,
        }
    }

    /// Set the upper bound to the max UDP payload size that MTU discovery will search for.
    pub fn mtu_upper_bound(mut self, value: u16) -> Self {
        self.mtu_discovery_config
            .get_or_insert_with(Default::default)
            .upper_bound(value);
        self
    }

    /// Disable MTU path discovery (it is enabled by default).
    pub fn disable_path_mtu_discovery(mut self) -> Self {
        self.mtu_discovery_config = None;
        self
    }

    /// Use only `groups` for the key exchange of every TLS handshake.
    ///
    /// When the node dials, it offers these groups in this order, most preferred first. When
    /// the node listens, it accepts only the groups in this list, and the order of the dialer
    /// decides among them: the rustls 0.23.46 server takes the first group the client offers
    /// that it also supports. The order of this list sets no preference for the listener.
    ///
    /// Both the client and the server TLS configuration are rebuilt from the node identity
    /// through the carried libp2p-tls list builders. An empty list, or a list rustls cannot use
    /// with TLS 1.3, is an error. The stock [`Config::new`] keeps the rustls default list. The
    /// key exchange policy, [`Config::require_post_quantum_key_exchange`] and
    /// [`Config::key_exchange_observer`], is unchanged by this call.
    pub fn with_key_exchange_groups(
        mut self,
        groups: &[&'static dyn SupportedKxGroup],
    ) -> Result<Self, KeyExchangeGroupsError> {
        let client = libp2p_tls::make_client_config_with_kx_groups(&self.keypair, None, groups)?;
        let server = libp2p_tls::make_server_config_with_kx_groups(&self.keypair, groups)?;
        self.client_tls_config = Arc::new(QuicClientConfig::try_from(client)?);
        self.server_tls_config = Arc::new(QuicServerConfig::try_from(server)?);
        Ok(self)
    }
}

/// How a transport treats the key exchange group a TLS handshake negotiated.
/// Built once per transport from the [`Config`] and handed to every
/// [`Connecting`](crate::Connecting) future.
#[derive(Clone)]
pub(crate) struct KeyExchangePolicy {
    /// See [`Config::require_post_quantum_key_exchange`].
    pub(crate) require_post_quantum: bool,
    /// See [`Config::key_exchange_observer`].
    observer: Option<KeyExchangeObserver>,
}

impl KeyExchangePolicy {
    /// Copy the key exchange settings out of a transport [`Config`].
    pub(crate) fn new(config: &Config) -> Self {
        Self {
            require_post_quantum: config.require_post_quantum_key_exchange,
            observer: config.key_exchange_observer.clone(),
        }
    }

    /// Report a negotiated group to the observer, when one is set.
    pub(crate) fn observe(&self, peer_id: &PeerId, group: Option<NamedGroup>) {
        self.observer
            .iter()
            .for_each(|observer| observer(peer_id, group));
    }
}

impl std::fmt::Debug for KeyExchangePolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeyExchangePolicy")
            .field("require_post_quantum", &self.require_post_quantum)
            .field("observer", &self.observer.is_some())
            .finish()
    }
}

/// Represents the inner configuration for [`quinn`].
#[derive(Debug, Clone)]
pub(crate) struct QuinnConfig {
    pub(crate) client_config: quinn::ClientConfig,
    pub(crate) server_config: quinn::ServerConfig,
    pub(crate) endpoint_config: quinn::EndpointConfig,
}

#[expect(deprecated)]
impl From<Config> for QuinnConfig {
    fn from(config: Config) -> QuinnConfig {
        let Config {
            client_tls_config,
            server_tls_config,
            max_idle_timeout,
            max_concurrent_stream_limit,
            keep_alive_interval,
            max_connection_data,
            max_stream_data,
            support_draft_29,
            handshake_timeout: _,
            keypair,
            mtu_discovery_config,
            retry_unvalidated_incoming: _,
            retry_token_lifetime,
            max_incoming,
            incoming_buffer_size,
            incoming_buffer_size_total,
            max_incoming_outcomes_per_poll: _,
            incoming_stats,
            inbound_accept_task: _,
            require_post_quantum_key_exchange: _,
            key_exchange_observer: _,
        } = config;
        let mut transport = quinn::TransportConfig::default();
        // Disable uni-directional streams.
        transport.max_concurrent_uni_streams(0u32.into());
        transport.max_concurrent_bidi_streams(max_concurrent_stream_limit.into());
        // Disable datagrams.
        transport.datagram_receive_buffer_size(None);
        transport.keep_alive_interval(Some(keep_alive_interval));
        transport.max_idle_timeout(Some(VarInt::from_u32(max_idle_timeout).into()));
        transport.allow_spin(false);
        transport.stream_receive_window(max_stream_data.into());
        transport.receive_window(max_connection_data.into());
        transport.mtu_discovery_config(mtu_discovery_config);
        let transport = Arc::new(transport);

        let mut server_config = quinn::ServerConfig::with_crypto(server_tls_config);
        server_config.transport = Arc::clone(&transport);
        // Disables connection migration.
        // Long-term this should be enabled, however we then need to handle address change
        // on connections in the `Connection`.
        server_config.migration(false);
        if let Some(lifetime) = retry_token_lifetime {
            server_config.retry_token_lifetime(lifetime);
        }
        if let Some(max_incoming) = max_incoming {
            server_config.max_incoming(max_incoming);
        }
        if let Some(size) = incoming_buffer_size {
            server_config.incoming_buffer_size(size);
        }
        if let Some(size) = incoming_buffer_size_total {
            server_config.incoming_buffer_size_total(size);
        }

        let mut client_config = quinn::ClientConfig::new(client_tls_config);
        client_config.transport_config(transport);

        let mut endpoint_config = keypair
            .derive_secret(b"libp2p quic stateless reset key")
            .map(|secret| {
                let reset_key = Arc::new(ring::hmac::Key::new(ring::hmac::HMAC_SHA256, &secret));
                quinn::EndpointConfig::new(reset_key)
            })
            .unwrap_or_default();

        endpoint_config.incoming_stats(Arc::clone(incoming_stats.endpoint()));
        if !support_draft_29 {
            endpoint_config.supported_versions(vec![1]);
        }

        QuinnConfig {
            client_config,
            server_config,
            endpoint_config,
        }
    }
}

#[cfg(test)]
mod tests {
    use quinn::rustls::crypto::aws_lc_rs::kx_group::{X25519, X25519MLKEM768};
    use quinn_proto::{
        Side, TransportError,
        crypto::{ClientConfig as _, ServerConfig as _, Session},
        transport_parameters::TransportParameters,
    };

    use super::*;

    /// Errors from setting up the in-memory handshake.
    type SetupError = Box<dyn std::error::Error>;

    /// Start a client session on `client` and a server session on `server`.
    fn sessions(
        client: &Config,
        server: &Config,
    ) -> Result<(Box<dyn Session>, Box<dyn Session>), SetupError> {
        // Decoding an empty extension yields the default transport parameters.
        let mut empty: &[u8] = &[];
        let params = TransportParameters::read(Side::Client, &mut empty)?;
        let client = Arc::clone(&client.client_tls_config).start_session(1, "l", &params)?;
        let server = Arc::clone(&server.server_tls_config).start_session(1, &params);
        Ok((client, server))
    }

    /// Hand each pending handshake chunk of `from` to `to` as soon as it is written. rustls
    /// stops a chunk at every encryption level change and wants the levels read in separate
    /// calls, so the chunks are never joined.
    fn pump(from: &mut dyn Session, to: &mut dyn Session) -> Result<(), TransportError> {
        let mut bytes = Vec::new();
        from.write_handshake(&mut bytes);
        if bytes.is_empty() {
            Ok(())
        } else {
            to.read_handshake(&bytes).and_then(|_| pump(from, to))
        }
    }

    /// Exchange handshake flights until both sides finish. `Ok(false)` means that the
    /// handshake was still open after `rounds_left` more round trips.
    fn complete(
        client: &mut dyn Session,
        server: &mut dyn Session,
        rounds_left: u8,
    ) -> Result<bool, TransportError> {
        pump(client, server)?;
        pump(server, client)?;
        let open = client.is_handshaking() || server.is_handshaking();
        if open {
            rounds_left.checked_sub(1).map_or(Ok(false), |left| complete(client, server, left))
        } else {
            Ok(true)
        }
    }

    /// Whether a TLS handshake between the client side of `client` and the server side of
    /// `server` completes in memory. A rejected handshake is an error; a handshake still open
    /// after four round trips is `Ok(false)`.
    fn handshakes(client: &Config, server: &Config) -> Result<bool, SetupError> {
        let (mut client, mut server) = sessions(client, server)?;
        complete(client.as_mut(), server.as_mut(), 4).map_err(Into::into)
    }

    /// The setter installs the list on both TLS configurations: each single-entry list still
    /// handshakes with the stock default list in both directions, while the two disjoint
    /// single-entry lists are rejected in both directions.
    #[test]
    fn with_key_exchange_groups_rebuilds_both_tls_configs() -> Result<(), SetupError> {
        let keypair = libp2p_identity::Keypair::generate_ed25519();
        let stock = Config::new(&keypair);
        let hybrid_only = Config::new(&keypair).with_key_exchange_groups(&[X25519MLKEM768])?;
        let x25519_only = Config::new(&keypair).with_key_exchange_groups(&[X25519])?;

        assert!(handshakes(&stock, &hybrid_only)?);
        assert!(handshakes(&hybrid_only, &stock)?);
        assert!(handshakes(&stock, &x25519_only)?);
        assert!(handshakes(&x25519_only, &stock)?);
        assert!(handshakes(&hybrid_only, &x25519_only).is_err());
        assert!(handshakes(&x25519_only, &hybrid_only).is_err());
        Ok(())
    }

    /// An empty list is rejected by the libp2p-tls builders, never replaced by a default.
    #[test]
    fn with_key_exchange_groups_rejects_an_empty_list() {
        let result = Config::new(&libp2p_identity::Keypair::generate_ed25519())
            .with_key_exchange_groups(&[]);

        assert!(matches!(result, Err(KeyExchangeGroupsError::Tls(_))));
    }

    /// The strict switch and the observer survive the rebuild of the TLS configurations.
    #[test]
    fn with_key_exchange_groups_keeps_the_policy() -> Result<(), KeyExchangeGroupsError> {
        let observer: KeyExchangeObserver = Arc::new(|_: &PeerId, _: Option<NamedGroup>| {});
        let mut config = Config::new(&libp2p_identity::Keypair::generate_ed25519());
        config.require_post_quantum_key_exchange = true;
        config.key_exchange_observer = Some(Arc::clone(&observer));

        let config = config.with_key_exchange_groups(&[X25519MLKEM768])?;

        assert!(config.require_post_quantum_key_exchange);
        assert!(
            config
                .key_exchange_observer
                .is_some_and(|kept| Arc::ptr_eq(&kept, &observer))
        );
        Ok(())
    }
}
