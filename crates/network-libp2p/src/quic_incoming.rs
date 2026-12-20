//! Bounds for incoming QUIC connection attempts.
//!
//! Every swarm (the primary and each worker) owns one QUIC listener endpoint, so every
//! value here is per endpoint. The process-wide bound is `(1 + workers)` times each value.
//!
//! The listener answers an attempt from an address that is not validated with a QUIC Retry
//! (RFC 9000 section 8.1) before it creates connection state. Until the listener decides,
//! quinn holds the attempt in a bounded queue; the values below size that queue from the
//! peer and connection limits of the node.

use libp2p::quic::{Config as QuicTransportConfig, IncomingStats};
use std::sync::Arc;

/// Default largest UDP payload of a quinn endpoint: quinn-proto sets
/// `EndpointConfig::max_udp_payload_size` to 1500 - 28 (Ethernet MTU minus the IP and UDP
/// headers).
const MAX_UDP_PAYLOAD_BYTES: u64 = 1472;

/// Datagrams quinn buffers for one attempt AFTER the first one, before the listener decides
/// on it. quinn does not charge the first datagram of an attempt against
/// `incoming_buffer_size`. The 4 cover the second Initial datagram of a post-quantum hybrid
/// ClientHello, one retransmit of each of the two Initial datagrams, and one spare.
const DATAGRAMS_PER_ATTEMPT: u64 = 4;

/// Incoming attempts per legitimate connection: the first Initial gets a Retry, the second
/// Initial carries the Retry token and gets accepted.
const ATTEMPTS_PER_CONNECTION: usize = 2;

/// Retry, Refuse or Ignore outcomes one listener poll handles before it yields. Equal to the
/// tokio cooperative budget of one task poll.
const OUTCOMES_PER_POLL: usize = 128;

/// Queue bounds for incoming QUIC attempts on one listener endpoint.
///
/// Derivation (defaults: `max_priority_peers` 45, 8 connections per peer):
/// - `L = max_priority_peers * max_connections_per_peer` legitimate concurrent connections (360);
/// - `max_incoming = ATTEMPTS_PER_CONNECTION * L` (720);
/// - `incoming_buffer_size = MAX_UDP_PAYLOAD_BYTES * DATAGRAMS_PER_ATTEMPT` (5888 bytes), for the
///   datagrams after the first one of an attempt;
/// - `incoming_buffer_size_total = max_incoming * incoming_buffer_size` (4_239_360 bytes).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct QuicIncomingLimits {
    /// Maximum attempts queued before the listener decides.
    max_incoming: usize,
    /// Maximum bytes buffered for one queued attempt.
    incoming_buffer_size: u64,
    /// Maximum bytes buffered for all queued attempts.
    incoming_buffer_size_total: u64,
    /// Retry, Refuse or Ignore outcomes per listener poll.
    outcomes_per_poll: usize,
}

impl QuicIncomingLimits {
    /// Derive the bounds from the peer limit and the per-peer connection limit.
    pub(crate) fn new(max_priority_peers: usize, max_connections_per_peer: u32) -> Self {
        let per_peer = usize::try_from(max_connections_per_peer).unwrap_or(usize::MAX);
        let max_incoming = max_priority_peers
            .saturating_mul(per_peer)
            .saturating_mul(ATTEMPTS_PER_CONNECTION)
            .max(ATTEMPTS_PER_CONNECTION);
        let incoming_buffer_size = MAX_UDP_PAYLOAD_BYTES.saturating_mul(DATAGRAMS_PER_ATTEMPT);
        let incoming_buffer_size_total =
            u64::try_from(max_incoming).unwrap_or(u64::MAX).saturating_mul(incoming_buffer_size);
        Self {
            max_incoming,
            incoming_buffer_size,
            incoming_buffer_size_total,
            outcomes_per_poll: OUTCOMES_PER_POLL,
        }
    }

    /// Write the bounds, the Retry switch and the shared counters into a QUIC transport
    /// config. The Retry token lifetime keeps the quinn default.
    pub(crate) fn apply(
        &self,
        config: &mut QuicTransportConfig,
        retry_unvalidated: bool,
        stats: Arc<IncomingStats>,
    ) {
        config.retry_unvalidated_incoming = retry_unvalidated;
        config.max_incoming = Some(self.max_incoming);
        config.incoming_buffer_size = Some(self.incoming_buffer_size);
        config.incoming_buffer_size_total = Some(self.incoming_buffer_size_total);
        config.max_incoming_outcomes_per_poll = self.outcomes_per_poll;
        config.incoming_stats = stats;
    }

    /// Copy of these bounds with a different per-poll outcome cap (tests only).
    #[cfg(test)]
    pub(crate) fn with_outcomes_per_poll(self, outcomes_per_poll: usize) -> Self {
        Self { outcomes_per_poll, ..self }
    }

    /// The bounds as `(max_incoming, incoming_buffer_size, incoming_buffer_size_total)`
    /// (tests only).
    #[cfg(test)]
    pub(crate) fn queue_bounds(&self) -> (usize, u64, u64) {
        (self.max_incoming, self.incoming_buffer_size, self.incoming_buffer_size_total)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ML_KEM_1024_ENCAPSULATION_KEY_BYTES: usize = 1568;
    const P384_POINT_BYTES: usize = 97;
    const ML_KEM_768_ENCAPSULATION_KEY_BYTES: usize = 1184;
    const X25519_KEY_BYTES: usize = 32;
    /// Upper bound of the model for the ClientHello bytes outside the key shares, QUIC transport
    /// parameters included. The measurement test below keeps it from going stale.
    const CLIENT_HELLO_OVERHEAD_BYTES: usize = 512;
    const QUIC_MIN_INITIAL_DATAGRAM_BYTES: usize = 1200;
    /// QUIC transport parameter bytes of the measured hello: the upper end of the 60 to 150
    /// bytes a node sends.
    const TRANSPORT_PARAMETER_BYTES: usize = 150;

    /// Worst case: both hybrid key shares (X25519MLKEM768 = 1184 + 32 bytes,
    /// SecP384r1MLKEM1024 = 1568 + 97 bytes) plus the fixed ClientHello overhead.
    fn worst_case_client_hello_bytes() -> usize {
        (ML_KEM_768_ENCAPSULATION_KEY_BYTES + X25519_KEY_BYTES)
            + (ML_KEM_1024_ENCAPSULATION_KEY_BYTES + P384_POINT_BYTES)
            + CLIENT_HELLO_OVERHEAD_BYTES
    }

    /// The upper bound of the model for a ClientHello with both hybrid key shares is 3393 bytes
    /// (2881 bytes of key shares plus 512 bytes of overhead). The bound is within the 5888 bytes
    /// that quinn buffers for the datagrams after the first one of an attempt. The comparison
    /// does not count the first datagram, which quinn does not charge, so it is on the safe side.
    #[test]
    fn ml_kem_1024_hybrid_client_hello_upper_bound_is_within_the_buffered_bytes(
    ) -> Result<(), std::num::TryFromIntError> {
        let worst_case = worst_case_client_hello_bytes();
        let datagram_bytes = usize::try_from(MAX_UDP_PAYLOAD_BYTES)?;
        assert!(
            datagram_bytes >= QUIC_MIN_INITIAL_DATAGRAM_BYTES,
            "inbound datagram size {datagram_bytes} must be at least the RFC 9000 minimum {QUIC_MIN_INITIAL_DATAGRAM_BYTES}"
        );
        let buffered = usize::try_from(DATAGRAMS_PER_ATTEMPT)?.saturating_mul(datagram_bytes);
        assert!(
            worst_case <= buffered,
            "the ClientHello upper bound is {worst_case} bytes but quinn buffers {buffered} bytes after the first datagram"
        );
        Ok(())
    }

    /// The 3393-byte upper bound takes at most three 1200-byte datagrams. The two after the
    /// first one are within `DATAGRAMS_PER_ATTEMPT`, which counts the datagrams after the first.
    #[test]
    fn ml_kem_1024_hybrid_client_hello_upper_bound_is_within_the_buffered_datagram_count(
    ) -> Result<(), std::num::TryFromIntError> {
        let datagrams_at_most =
            worst_case_client_hello_bytes().div_ceil(QUIC_MIN_INITIAL_DATAGRAM_BYTES);
        let after_first = datagrams_at_most.saturating_sub(1);
        let recorded = usize::try_from(DATAGRAMS_PER_ATTEMPT)?;
        assert_eq!(
            datagrams_at_most, 3,
            "the ClientHello upper bound takes {datagrams_at_most} 1200-byte datagrams, expected 3"
        );
        assert!(
            after_first <= recorded,
            "the ClientHello upper bound takes {after_first} datagrams after the first but DATAGRAMS_PER_ATTEMPT is {recorded}"
        );
        Ok(())
    }

    /// A real ClientHello for the default hybrid-only list stays under the model. The hello is
    /// built through the carried `libp2p-tls` client config and a rustls QUIC client connection.
    /// The measured hello is within the upper bound of the model for that list, and the measured
    /// bytes outside the key share are within `CLIENT_HELLO_OVERHEAD_BYTES`, so a rustls or
    /// `libp2p-tls` change that grows the hello past the constant fails here.
    #[test]
    fn measured_hybrid_only_client_hello_is_within_the_model_upper_bound() -> eyre::Result<()> {
        let groups = crate::consensus::rustls_kx_groups(
            &tn_config::QuicConfig::default().key_exchange_groups,
        )?;
        let keypair = libp2p::identity::Keypair::generate_ed25519();
        let tls = libp2p_tls::make_client_config_with_kx_groups(&keypair, None, &groups)?;
        let mut connection = rustls::quic::ClientConnection::new(
            Arc::new(tls),
            rustls::quic::Version::V1,
            rustls::pki_types::ServerName::try_from("l")?,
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
}
