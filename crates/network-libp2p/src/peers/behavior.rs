//! Implement the libp2p network behavior to manage peers in the swarm.

use super::{
    manager::PeerManager, public_share::PublicShareExceeded, types::DialRequest, PeerEvent,
};
use crate::{
    diagnostics::bounded_error,
    metrics::{ConnectionDirection, ListenFailureReason},
    peers::types::ConnectionType,
};
use libp2p::{
    core::{transport::PortUse, ConnectedPoint, Endpoint},
    swarm::{
        behaviour::ConnectionEstablished,
        dial_opts::{DialOpts, PeerCondition},
        dummy::ConnectionHandler,
        ConnectionClosed, ConnectionDenied, ConnectionId, DialError, DialFailure, FromSwarm,
        ListenFailure, NetworkBehaviour, THandler, THandlerInEvent, ToSwarm,
    },
    Multiaddr, PeerId,
};
use std::task::{Context, Poll};
use tracing::{debug, info, trace};

/// A policy denial owned by the peer manager, preserved through libp2p's error wrapper.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PeerAdmissionDenied {
    /// The remote identity is this swarm's own identity.
    LocalPeer,
    /// The authenticated remote peer is banned.
    BannedPeer,
    /// The remote address has no supported, unbanned IP address.
    InvalidIp,
    /// The Closed admission policy refuses this peer.
    ClosedAdmission,
    /// The public connection share refuses this peer without privilege.
    PublicShare(PublicShareExceeded),
}

impl PeerAdmissionDenied {
    /// Every policy denial, in label order.
    pub(crate) const ALL: [Self; 6] = [
        Self::LocalPeer,
        Self::BannedPeer,
        Self::InvalidIp,
        Self::ClosedAdmission,
        Self::PublicShare(PublicShareExceeded::Share),
        Self::PublicShare(PublicShareExceeded::PerPeer),
    ];

    /// The bounded metric reason for this policy denial.
    pub(crate) fn reason(&self) -> &'static str {
        match self {
            Self::LocalPeer => "peer_manager_local_peer",
            Self::BannedPeer => "peer_manager_banned_peer",
            Self::InvalidIp => "peer_manager_invalid_ip",
            Self::ClosedAdmission => "peer_manager_closed_admission",
            Self::PublicShare(exceeded) => exceeded.reason(),
        }
    }
}

impl std::fmt::Display for PeerAdmissionDenied {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let message = match self {
            Self::LocalPeer => "self-connection: remote peer id is our own",
            Self::BannedPeer => "peer is banned",
            Self::InvalidIp => "Connection denied: peer has no valid unbanned IP addresses",
            Self::ClosedAdmission => "closed connection admission policy",
            Self::PublicShare(PublicShareExceeded::Share) => "public connection share is full",
            Self::PublicShare(PublicShareExceeded::PerPeer) => {
                "peer without privilege holds its connection limit"
            }
        };
        f.write_str(message)
    }
}

impl std::error::Error for PeerAdmissionDenied {}

/// Why discovery leaves a peer alone (#1910): the peer manager neither offers it from the
/// discovery pool nor lets a dial it did not request start, and refuses such a dial before it
/// sends anything. Such dials are Kademlia's query dials, the dial a request-response send or a
/// stream open to a peer that is not connected starts, and gossipsub's dials to explicit peers.
/// See `PeerManager::discovery_refusal` for the peers a committee member never refuses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DiscoveryRefusal {
    /// A committee member this node, outside the committee, was not configured to reach.
    UnlistedValidator,
    /// The peer's last dial failed, or the last connection this node opened to it closed at once,
    /// inside the dial back-off.
    DialBackoff,
}

impl std::fmt::Display for DiscoveryRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::UnlistedValidator => {
                "committee member this node, outside the committee, does not dial"
            }
            Self::DialBackoff => "peer is in the dial back-off after a failed dial",
        })
    }
}

impl std::error::Error for DiscoveryRefusal {}

/// Whether the peer manager refused this dial before it sent anything, for the Closed admission
/// policy or because discovery leaves the peer alone (an unlisted validator, the dial back-off).
fn is_untracked_dial_denial(error: &DialError) -> bool {
    is_discovery_refusal(error)
        || matches!(
            error,
            DialError::Denied { cause }
                if cause
                    .downcast_ref::<PeerAdmissionDenied>()
                    .is_some_and(|denied| matches!(denied, PeerAdmissionDenied::ClosedAdmission))
        )
}

/// Whether the peer manager refused this dial because discovery leaves the peer alone (#1910).
fn is_discovery_refusal(error: &DialError) -> bool {
    matches!(
        error,
        DialError::Denied { cause } if cause.downcast_ref::<DiscoveryRefusal>().is_some()
    )
}

/// Whether this dial reached the network and failed there: a transport error (unreachable, a
/// handshake that timed out, a refused connection) or a remote that answered with another identity.
/// A refusal before sending, a dial condition that skipped it, and a local abort are not failures
/// of the peer.
fn is_failed_dial_attempt(error: &DialError) -> bool {
    matches!(error, DialError::Transport(_) | DialError::WrongPeerId { .. })
}

impl NetworkBehaviour for PeerManager {
    type ConnectionHandler = ConnectionHandler;
    type ToSwarm = PeerEvent;

    fn handle_pending_outbound_connection(
        &mut self,
        _connection_id: ConnectionId,
        maybe_peer: Option<PeerId>,
        addresses: &[Multiaddr], // kad may dial by PeerId only
        _effective_role: Endpoint,
    ) -> Result<Vec<Multiaddr>, ConnectionDenied> {
        // Check before the in-flight shortcut and Kademlia registration. Unknown identities
        // cannot start a Closed dial; every established connection is checked again.
        self.check_admission(maybe_peer.as_ref(), ConnectionDirection::Outbound)?;
        // kademlia can initiate dial attempts
        //
        // ensure PeerId isn't banned if known and register dial attempt
        if let Some(peer_id) = maybe_peer {
            // refuse to dial our own identity. Kademlia can auto-dial an address
            // it learned for a peer id (e.g. our own record re-learned via a
            // hairpin address); if that id is ours, deny it here before a
            // self-connection is established.
            if self.is_local_peer(&peer_id) {
                debug!(target: "peer-manager", ?peer_id, "denying outbound connection to local peer id");
                return Err(ConnectionDenied::new("refusing to dial self"));
            }
            // PeerManager and Kad may initiate dials
            // intercept kad dial attempts, sanitize, and register
            if self.dial_attempt_already_registered(&peer_id) {
                if self.peer_banned(&peer_id) {
                    debug!(target: "peer-manager", ?peer_id, "rejecting in-flight dial for banned peer");
                    return Err(ConnectionDenied::new(
                        "Outbound connection to banned peer".to_string(),
                    ));
                }
                // peer manager has already approved this dial attempt
                return Ok(vec![]);
            }

            // a dial the peer manager did not request (kad, or a stream open to a peer that is
            // not connected): discovery's exclusions apply (#1910)
            if let Some(denied) = self.discovery_refusal(&peer_id) {
                debug!(target: "peer-manager", ?peer_id, %denied, "denying unrequested dial attempt");
                return Err(ConnectionDenied::new(denied));
            }

            debug!(target: "peer-manager", ?peer_id, ?addresses, "kad initiated dial attempt for peer");
            // peer is not registered, ensure can be dialed
            if self.can_dial(&peer_id) {
                trace!(target: "peer-manager", ?peer_id, "can_dial success");
                self.register_dial_attempt(peer_id, None);
            } else {
                debug!(target: "peer-manager", ?peer_id, "can_dial failed");
                return Err(ConnectionDenied::new(
                    "Outbound connection to peer denied: peer cannot be dialed".to_string(),
                ));
            }
        }

        // do not check peer connection limits since kad may try to find better peers for routing
        // excess peers are pruned next heartbeat
        //
        // a kad dial counts as outbound, so the prune's outbound floor protects it like a dial the
        // peer manager chose, although its target came from another peer's answer (issue #1939)
        //
        // NOTE: kademlia extends addresses by default
        // See swarm `WithPeerId::build` -> DialOpts
        Ok(vec![])
    }

    // filter connections
    fn handle_pending_inbound_connection(
        &mut self,
        _connection_id: ConnectionId,
        _local_addr: &Multiaddr,
        remote_addr: &Multiaddr,
    ) -> Result<(), ConnectionDenied> {
        self.sanitize_ip_addr(remote_addr)
    }

    fn handle_established_inbound_connection(
        &mut self,
        connection_id: ConnectionId,
        peer: PeerId,
        _local_addr: &Multiaddr,
        remote_addr: &Multiaddr,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        // drop a self-connection (loopback/hairpin back to our own id) without
        // scoring it. The inbound peer id is only known at this stage, so this is
        // the earliest point an inbound self-connection can be rejected.
        if self.is_local_peer(&peer) {
            return Err(ConnectionDenied::new(PeerAdmissionDenied::LocalPeer));
        }
        // ensure banned peers are not accepted
        if self.peer_banned(&peer) {
            return Err(ConnectionDenied::new(PeerAdmissionDenied::BannedPeer));
        }
        // Check admission after the local and ban checks, so those denials keep their labels.
        self.check_admission(Some(&peer), ConnectionDirection::Inbound)?;
        // A peer without privilege takes a public share slot; a full share refuses it here.
        self.reserve_public_connection(connection_id, peer)?;

        self.reserve_source(connection_id, peer, remote_addr, ConnectionDirection::Inbound)?;
        Ok(ConnectionHandler)
    }

    fn handle_established_outbound_connection(
        &mut self,
        connection_id: ConnectionId,
        peer: PeerId,
        addr: &Multiaddr,
        _role_override: Endpoint,
        _port_use: PortUse,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        trace!(target: "peer-manager", ?peer, ?addr, "outbound connection established");
        // drop a self-connection without scoring it (backstop for the pending
        // guard in case a self-dial still reaches the established stage).
        if self.is_local_peer(&peer) {
            debug!(target: "peer-manager", ?peer, ?addr, "denying outbound self-connection");
            return Err(ConnectionDenied::new("self-connection: remote peer id is our own"));
        }
        if self.peer_banned(&peer) {
            bounded_error!(PeerAdmission, target: "peer-manager", ?peer, ?addr, "established outbound connection with banned peer - disconnecting...");
            return Err(ConnectionDenied::new("peer is banned"));
        }

        // kad may dial peers by PeerId only, so always santize ban IPs after connection established
        self.sanitize_ip_addr(addr)?;
        // Check admission after the local, ban and IP checks, so those denials keep their causes.
        self.check_admission(Some(&peer), ConnectionDirection::Outbound)?;
        // A peer without privilege takes a public share slot; a full share refuses it here.
        self.reserve_public_connection(connection_id, peer)?;

        self.reserve_source(connection_id, peer, addr, ConnectionDirection::Outbound)?;
        Ok(ConnectionHandler)
    }

    fn on_swarm_event(&mut self, event: FromSwarm<'_>) {
        self.on_source_swarm_event(&event);
        match event {
            FromSwarm::ConnectionEstablished(ConnectionEstablished {
                peer_id, endpoint, ..
            }) => {
                // NOTE: The ConnectionEstablished event must be handled because
                // NetworkBehaviour::handle_established_inbound_connection and
                // NetworkBehaviour::handle_established_outbound_connection are fallible.
                //
                // Another behaviour can terminate the connection early, making it unsafe to
                // assume a peer is connected until this event is received.
                self.on_connection_established(peer_id, endpoint)
            }
            FromSwarm::ConnectionClosed(ConnectionClosed {
                peer_id,
                connection_id,
                endpoint,
                remaining_established,
                ..
            }) => {
                self.on_connection_closed(peer_id, connection_id, endpoint, remaining_established)
            }
            FromSwarm::DialFailure(DialFailure { peer_id, error, connection_id }) => {
                debug!(target: "peer-manager", ?peer_id, ?error, "failed to dial peer");
                // An established outbound hook may hold a public share slot: free it.
                self.release_public_connection(connection_id);
                self.on_dial_failure(peer_id, error);
            }
            FromSwarm::ListenFailure(ListenFailure { error, connection_id, .. }) => {
                // An established inbound hook may hold a public share slot when another
                // behaviour refuses the connection: free it here. Peers are registered only on
                // ConnectionEstablished, after every behaviour has accepted. The swarm and
                // connection_limits own pending slots and clean them up on this same event.
                // Do not disconnect the peer or complete a concurrent outbound dial here.
                // Counters replace per-attempt logs on this remotely driven failure path.
                self.metrics.record_listen_failure(ListenFailureReason::from_error(error));
                self.release_public_connection(connection_id);
            }
            FromSwarm::ExternalAddrConfirmed(_) => {
                // The external address was confirmed: possible to support NAT traversal
                self.metrics.record_external_addr_confirmed();
            }
            _ => {
                // `FromSwarm` is non-exhaustive
                //
                // remaining events are handled by `SwarmEvent`s
            }
        }
    }

    fn on_connection_handler_event(
        &mut self,
        _peer_id: PeerId,
        _connection_id: libp2p::swarm::ConnectionId,
        _event: libp2p::swarm::THandlerOutEvent<Self>,
    ) {
        // "dummy handler" - no events
    }

    fn poll(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<ToSwarm<Self::ToSwarm, THandlerInEvent<Self>>> {
        // poll heartbeat
        while self.heartbeat_ready(cx) {
            self.heartbeat();
        }

        // pass the next event to the swarm if the manager's events aren't empty
        if let Some(next_event) = self.poll_events() {
            return Poll::Ready(ToSwarm::GenerateEvent(next_event));
        }

        // process dial requests after all events drained
        if let Some(request) = self.next_dial_request() {
            let DialRequest { peer_id, multiaddrs, reply } = request;

            debug!(target: "network", ?peer_id, "network behavior processing next dial request");

            // register to send result back to caller
            self.register_dial_attempt(peer_id, reply);

            // swarm to dial peer
            return Poll::Ready(ToSwarm::Dial {
                opts: DialOpts::peer_id(peer_id)
                    .condition(PeerCondition::Disconnected)
                    .addresses(multiaddrs)
                    // Try signed endpoints in order, with one connection attempt at a time.
                    .override_dial_concurrency_factor(std::num::NonZeroU8::MIN)
                    .build(),
            });
        }

        Poll::Pending
    }
}

impl PeerManager {
    /// Logic to ensure a pending connection supports ipv4 or ipv6, and that the ip address isn't
    /// banned.
    fn sanitize_ip_addr(&self, remote_addr: &Multiaddr) -> Result<(), ConnectionDenied> {
        // only support ipv4 and ipv6
        if !self.has_valid_unbanned_ips(std::slice::from_ref(remote_addr)) {
            return Err(ConnectionDenied::new(PeerAdmissionDenied::InvalidIp));
        }
        Ok(())
    }

    /// Handle on connection established event from the swarm.
    ///
    /// The ConnectionEstablished event must be handled separately because
    /// NetworkBehaviour::handle_established_inbound_connection and
    /// NetworkBehaviour::handle_established_outbound_connection are fallible.
    ///
    /// Another behavior can terminate the connection early, making it unsafe to
    /// assume a peer is connected until this event is received.
    fn on_connection_established(&mut self, peer_id: PeerId, endpoint: &ConnectedPoint) {
        debug!(
            target: "peer-manager",
            ?peer_id,
            multiaddr = ?endpoint.get_remote_address(),
            "connection established"
        );

        // register peers as connected by this point
        // even if the peer is to be immediately disconnected with peer-exchange (PX)
        let multiaddr = match endpoint {
            ConnectedPoint::Listener { send_back_addr, .. } => {
                self.record_peer_connected(&peer_id);
                self.register_peer_connection(
                    &peer_id,
                    ConnectionType::IncomingConnection { multiaddr: send_back_addr.clone() },
                );
                self.metrics.record_connection_established("in");
                send_back_addr.clone()
            }
            ConnectedPoint::Dialer { address, .. } => {
                self.record_peer_connected(&peer_id);
                self.register_peer_connection(
                    &peer_id,
                    ConnectionType::OutgoingConnection { multiaddr: address.clone() },
                );
                self.record_outbound_established(peer_id);
                self.metrics.record_connection_established("out");
                address.clone()
            }
        };

        // check connection limits
        if self.peer_limit_reached(endpoint) && !self.peer_is_privileged(&peer_id) {
            debug!(target: "peer-manager", ?peer_id, "peer limit reached - disconnecting with PX");
            // gracefully disconnect and indicate excess peers
            self.disconnect_peer(peer_id, true);
            return;
        }

        self.push_event(PeerEvent::PeerConnected(peer_id, multiaddr));

        // log successful connection establishment
        info!(
            target: "network",
            ?endpoint,
            "new connection established",
        );
    }

    /// Handle the connection closed event.
    ///
    /// The public share slot is freed per connection, ahead of the check of the peer's remaining
    /// connections; the peer state changes only when its last connection closes.
    fn on_connection_closed(
        &mut self,
        peer_id: PeerId,
        connection_id: ConnectionId,
        _endpoint: &ConnectedPoint,
        remaining_established: usize,
    ) {
        self.release_public_connection(connection_id);
        if remaining_established == 0 {
            // a connection this node opened that closed at once backs the peer off (#1910)
            self.record_peer_disconnected(peer_id);
            // there are no more connections
            if self.is_peer_connected_or_disconnecting(&peer_id) {
                // if the peer's connection status is either `Connected` or `Disconnecting`,
                // ensure the application layer is notified the peer has disconnected
                self.push_event(PeerEvent::PeerDisconnected(peer_id));
                debug!(target: "peer-manager", ?peer_id, "peer disconnected");
            }

            // if this node has too many peers, disconnect from the peer.
            // when this happens, the peer manager still needs to register this peer
            self.register_disconnected(&peer_id);

            self.metrics.record_connection_closed();
        }
    }

    /// Dial attempt failed.
    ///
    /// NOTE: `AllPeers` is only updated if the peer is _not_ already connected. It's possible that
    /// an outgoing dial attempt fails because the peer connected during the dial.
    pub(super) fn on_dial_failure(&mut self, peer_id: Option<PeerId>, error: &DialError) {
        // a dial the back-off or the unlisted-validator rule refused sent nothing, so it is not
        // a failure of the network: counting it would skew the dial success fraction
        if !is_discovery_refusal(error) {
            self.metrics.record_dial_failure();
        }
        if let Some(peer_id) = peer_id {
            // A policy denial of an untracked peer adds no table entry, so refused discovery
            // candidates do not churn the table. A peer that `dial_peer` registered as Dialing
            // still moves to Disconnected.
            let untracked_denial =
                is_untracked_dial_denial(error) && !self.is_tracked_peer(&peer_id);
            // discovery and kad leave a peer whose dial failed alone for a while (#1910). A
            // second connection that fails to a peer already connected says nothing about
            // reaching it
            if is_failed_dial_attempt(error) && !self.is_connected(&peer_id) {
                self.back_off_dials(peer_id);
            }
            if !self.is_connected(&peer_id) && !untracked_denial {
                self.register_disconnected(&peer_id);
            }

            // return the genuine dial error to the dialer. `register_disconnected` no longer
            // consumes the reply channel with a hardcoded cause, so the real `DialError`
            // (wrong key, refused, firewall, timeout) reaches the caller.
            self.notify_dial_result(&peer_id, Err(error.into()));
        }
    }
}
