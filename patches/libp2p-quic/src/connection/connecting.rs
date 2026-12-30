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

//! Future that drives a QUIC connection until is has performed its TLS handshake.

use std::{
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use futures::{
    future::{Either, FutureExt, Select, select},
    prelude::*,
};
use futures_timer::Delay;
use libp2p_identity::PeerId;
use quinn::{
    VarInt,
    rustls::{NamedGroup, pki_types::CertificateDer},
};
use quinn_proto::TransportError;

use crate::{Connection, ConnectionError, Error, config::KeyExchangePolicy};

/// The key exchange group every handshake must negotiate under
/// [`Config::require_post_quantum_key_exchange`](crate::Config::require_post_quantum_key_exchange):
/// the X25519 + ML-KEM-768 hybrid.
pub(crate) const REQUIRED_KEY_EXCHANGE_GROUP: NamedGroup = NamedGroup::X25519MLKEM768;

/// Application error code of the CONNECTION_CLOSE frame sent when a handshake
/// negotiated another key exchange group under the strict policy ("KX").
const KEY_EXCHANGE_DOWNGRADE_CODE: u32 = 0x4b58;

/// Reason bytes of the CONNECTION_CLOSE frame sent on a key exchange downgrade.
const KEY_EXCHANGE_DOWNGRADE_REASON: &[u8] = b"post-quantum key exchange required";

/// Which side opened the QUIC connection whose handshake completed. The log
/// level of a non post-quantum key exchange depends on it: an inbound line is
/// under remote control before peer admission, an outbound line names a peer
/// this node chose to dial (telcoin-network #1951).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum HandshakeDirection {
    /// The remote dialed this node: the listener accepted the connection.
    Inbound,
    /// This node dialed the remote.
    Outbound,
}

impl HandshakeDirection {
    /// The direction of a handshake from its inbound observation: the guard is
    /// held only while an inbound handshake runs, so its absence means a dial.
    fn of(incoming: Option<crate::incoming::HandshakeGuard>) -> Self {
        incoming.map_or(Self::Outbound, |_guard| Self::Inbound)
    }
}

/// A QUIC connection currently being negotiated.
#[derive(Debug)]
pub struct Connecting {
    /// Live inbound handshake observation, absent for outbound dials.
    incoming: Option<crate::incoming::HandshakeGuard>,
    /// The handshake raced against its configured deadline.
    connecting: Select<quinn::Connecting, Delay>,
    /// How to treat the key exchange group the handshake negotiates.
    key_exchange: KeyExchangePolicy,
}

impl Connecting {
    /// Race a QUIC handshake against the configured transport deadline.
    pub(crate) fn new(
        connection: quinn::Connecting,
        timeout: Duration,
        key_exchange: KeyExchangePolicy,
    ) -> Self {
        Connecting {
            incoming: None,
            connecting: select(connection, Delay::new(timeout)),
            key_exchange,
        }
    }

    /// Attach the incoming observation after accept succeeded, before the swarm event.
    pub(crate) fn observe_incoming(mut self, stats: &std::sync::Arc<crate::IncomingStats>) -> Self {
        self.incoming = Some(stats.handshake());
        self
    }
}

impl Connecting {
    fn remote_peer_id(connection: &quinn::Connection) -> Result<PeerId, Error> {
        fn transport_err(reason: &str) -> Error {
            Error::Connection(ConnectionError(quinn::ConnectionError::TransportError(
                TransportError {
                    code: quinn::TransportErrorCode::PROTOCOL_VIOLATION,
                    frame: None,
                    reason: reason.to_string(),
                },
            )))
        }

        let identity = connection
            .peer_identity()
            .ok_or_else(|| transport_err("No crypto identity in quinn's Connection"))?;
        let certificates: Box<Vec<CertificateDer>> = identity
            .downcast()
            .map_err(|_| transport_err("Could not downcast identity"))?;
        let end_entity = certificates
            .first()
            .ok_or_else(|| transport_err("No certificate found"))?;
        let p2p_cert = libp2p_tls::certificate::parse(end_entity)
            .map_err(|_| transport_err("Could not parse certificate"))?;
        Ok(p2p_cert.peer_id())
    }

    /// Log the completed handshake with the peer, the negotiated key exchange
    /// group and the handshake direction. The required hybrid is logged at
    /// `debug`. Any other group is logged at `warn` for an outbound handshake,
    /// where this node chose the peer and the line is actionable, and at
    /// `debug` for an inbound handshake, which runs before peer admission and
    /// so must not let any remote host write `warn` lines at will
    /// (telcoin-network #1951). The observer carries the production signal in
    /// both directions. Kept out of `poll` so that the tracing expansion stays
    /// in one small function.
    fn report_key_exchange(
        peer_id: &PeerId,
        group: Option<NamedGroup>,
        direction: HandshakeDirection,
    ) {
        match direction {
            HandshakeDirection::Outbound if group != Some(REQUIRED_KEY_EXCHANGE_GROUP) => {
                tracing::warn!(
                    peer = %peer_id,
                    key_exchange_group = ?group,
                    direction = ?direction,
                    "QUIC handshake negotiated a non post-quantum key exchange group"
                );
            }
            HandshakeDirection::Inbound if group != Some(REQUIRED_KEY_EXCHANGE_GROUP) => {
                tracing::debug!(
                    peer = %peer_id,
                    key_exchange_group = ?group,
                    direction = ?direction,
                    "QUIC handshake negotiated a non post-quantum key exchange group"
                );
            }
            HandshakeDirection::Inbound | HandshakeDirection::Outbound => {
                tracing::debug!(
                    peer = %peer_id,
                    key_exchange_group = ?group,
                    direction = ?direction,
                    "QUIC handshake complete"
                );
            }
        }
    }

    /// The key exchange group the TLS handshake negotiated, read from quinn's
    /// rustls handshake data. `None` when quinn exposes no handshake data or
    /// the data does not come from rustls.
    fn negotiated_key_exchange_group(connection: &quinn::Connection) -> Option<NamedGroup> {
        connection
            .handshake_data()
            .and_then(|data| data.downcast::<quinn::crypto::rustls::HandshakeData>().ok())
            .and_then(|data| data.negotiated_key_exchange_group)
    }

    /// Refuse the connection unless the handshake negotiated
    /// [`REQUIRED_KEY_EXCHANGE_GROUP`]: close it with an application error so
    /// that the remote learns the reason, and fail the upgrade.
    fn enforce_post_quantum_key_exchange(
        connection: &quinn::Connection,
        group: Option<NamedGroup>,
    ) -> Result<(), Error> {
        if group == Some(REQUIRED_KEY_EXCHANGE_GROUP) {
            Ok(())
        } else {
            connection.close(
                VarInt::from_u32(KEY_EXCHANGE_DOWNGRADE_CODE),
                KEY_EXCHANGE_DOWNGRADE_REASON,
            );
            Err(Error::KeyExchangeDowngrade(group))
        }
    }
}

impl Future for Connecting {
    type Output = Result<(PeerId, Connection), Error>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let outcome = futures::ready!(self.connecting.poll_unpin(cx));
        let direction = HandshakeDirection::of(self.incoming.take());
        let connection = match outcome {
            Either::Right(_) => return Poll::Ready(Err(Error::HandshakeTimedOut)),
            Either::Left((connection, _)) => connection.map_err(ConnectionError)?,
        };

        let peer_id = Self::remote_peer_id(&connection)?;
        let group = Self::negotiated_key_exchange_group(&connection);
        self.key_exchange.observe(&peer_id, group);
        Self::report_key_exchange(&peer_id, group, direction);
        if self.key_exchange.require_post_quantum {
            Self::enforce_post_quantum_key_exchange(&connection, group)?;
        }
        let muxer = Connection::new(connection);
        Poll::Ready(Ok((peer_id, muxer)))
    }
}
