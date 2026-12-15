//! Admission matrices and deterministic fallback, renewal, and rotation regressions.

use super::*;
use crate::{
    common::{create_multiaddr, random_ip_addr},
    peers::behavior::{DiscoveryRefusal, PeerAdmissionDenied},
    types::NetworkType,
    AdmissionFallback, CommitteeUpdate,
};
use libp2p::{
    core::{transport::PortUse, ConnectedPoint, Endpoint},
    swarm::{
        behaviour::ConnectionEstablished, ConnectionClosed, ConnectionDenied, ConnectionId,
        DialError, DialFailure, FromSwarm, ListenError, ListenFailure, NetworkBehaviour as _,
    },
};
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use rand::{rngs::StdRng, SeedableRng as _};
use tn_types::{now, BlsKeypair, NetworkKeypair};

/// One independently generated authenticated identity and its verified record.
struct AdmissionPeer {
    /// BLS identity owning the record.
    bls: BlsPublicKey,
    /// Validated record supplied through the manager's internal cache path.
    info: NetworkInfo,
}

impl AdmissionPeer {
    /// Generate an independent record fixture.
    fn new() -> Self {
        Self {
            bls: *BlsKeypair::generate(&mut StdRng::from_os_rng()).public(),
            info: NetworkInfo {
                pubkey: NetworkKeypair::generate_ed25519().public().into(),
                multiaddrs: vec![create_multiaddr(None)],
                timestamp: now(),
                rpc: None,
            },
        }
    }
    /// Return the transport identity authenticated at establishment.
    fn id(&self) -> PeerId {
        self.info.pubkey.clone().into()
    }
}

/// Resolved admission window with every permitted peer class.
struct AdmissionFixture {
    /// Swarm manager under test.
    manager: PeerManager,
    /// Local BLS identity counted without a remote connection.
    local: BlsPublicKey,
    /// Previous committee peer.
    previous: AdmissionPeer,
    /// Current committee peer.
    current: AdmissionPeer,
    /// Next committee peer.
    next: AdmissionPeer,
    /// Configured bootstrap peer, with no reputation privilege.
    bootstrap: AdmissionPeer,
    /// Explicitly configured trusted peer.
    trusted: AdmissionPeer,
    /// Unrelated authenticated peer.
    ordinary: AdmissionPeer,
}

impl AdmissionFixture {
    /// Build the same policy on a primary or any worker ID.
    fn new(network: NetworkType, mode: AdmissionMode) -> Self {
        let local = *BlsKeypair::generate(&mut StdRng::from_os_rng()).public();
        let mut manager = PeerManager::new(
            PeerId::random(),
            &PeerConfig::default(),
            PeerManagerMetrics::new_for(&network),
        );
        manager.configure_admission(AdmissionConfig::new(mode, Duration::from_secs(300)), local);
        let previous = AdmissionPeer::new();
        let current = AdmissionPeer::new();
        let next = AdmissionPeer::new();
        [&previous, &current, &next].into_iter().for_each(|peer| {
            manager.cache_known_peer(peer.bls, peer.info.clone());
        });
        let bootstrap = AdmissionPeer::new();
        manager.add_bootstrap_peer(bootstrap.bls, bootstrap.info.clone());
        let trusted = AdmissionPeer::new();
        let (reply, _rx) = oneshot::channel();
        manager.add_trusted_peer_and_dial(trusted.bls, trusted.info.clone(), reply);
        let ordinary = AdmissionPeer::new();
        let mut fixture =
            Self { manager, local, previous, current, next, bootstrap, trusted, ordinary };
        fixture.renew(7);
        fixture
    }
    /// Renew the immutable authoritative window.
    fn renew(&mut self, epoch: u64) {
        self.publish(CommitteeUpdate::Renewal, epoch);
    }
    /// Send the immutable authoritative window. Return `true` when the update was applied.
    fn publish(&mut self, update: CommitteeUpdate, epoch: u64) -> bool {
        self.manager.update_committees_at(
            update,
            epoch,
            HashSet::from([self.previous.bls]),
            HashSet::from([self.local, self.current.bls]),
            HashSet::from([self.next.bls]),
        )
    }
}

/// Apply both authenticated hooks and the known-identity pending hook to a peer.
fn assert_admission_hooks(manager: &mut PeerManager, peer: PeerId, permitted: bool) {
    let addr = create_multiaddr(None);
    assert_eq!(
        manager
            .handle_established_inbound_connection(
                ConnectionId::new_unchecked(1),
                peer,
                &addr,
                &addr
            )
            .is_ok(),
        permitted,
        "inbound"
    );
    assert_eq!(
        manager
            .handle_established_outbound_connection(
                ConnectionId::new_unchecked(2),
                peer,
                &addr,
                Endpoint::Dialer,
                PortUse::New
            )
            .is_ok(),
        permitted,
        "outbound"
    );
    assert_eq!(
        manager
            .handle_pending_outbound_connection(
                ConnectionId::new_unchecked(3),
                Some(peer),
                &[addr],
                Endpoint::Dialer
            )
            .is_ok(),
        permitted,
        "pending or Kademlia"
    );
}

/// All peer classes receive the same decision on the primary and multiple workers.
#[tokio::test]
async fn admission_peer_class_matrix_every_swarm() {
    [NetworkType::Primary, NetworkType::Worker(0), NetworkType::Worker(2)].into_iter().for_each(
        |network| {
            let mut fixture = AdmissionFixture::new(network, AdmissionMode::Closed);
            assert_eq!(fixture.manager.admission_status().effective(), AdmissionMode::Closed);
            let permitted = [
                &fixture.previous,
                &fixture.current,
                &fixture.next,
                &fixture.bootstrap,
                &fixture.trusted,
            ]
            .map(AdmissionPeer::id);
            permitted
                .into_iter()
                .for_each(|peer| assert_admission_hooks(&mut fixture.manager, peer, true));
            fixture.manager.temporarily_banned.insert(fixture.current.id());
            assert_admission_hooks(&mut fixture.manager, fixture.current.id(), false);
            fixture.manager.temporarily_banned.remove(&fixture.current.id());
            let ordinary = fixture.ordinary.id();
            assert_admission_hooks(&mut fixture.manager, ordinary, false);
            assert!(fixture.manager.peers.get_peer(&ordinary).is_none());
            assert!(!fixture.manager.is_connected(&ordinary));
            assert!(!fixture.manager.peer_is_important(&fixture.bootstrap.id()));
            assert!(fixture.manager.admission_is_privileged(&fixture.bootstrap.id()));
            assert!(fixture
                .manager
                .handle_pending_outbound_connection(
                    ConnectionId::new_unchecked(4),
                    None,
                    &[],
                    Endpoint::Dialer
                )
                .is_err());
        },
    );
}

/// A policy installed during an in-flight dial is checked at pending and established hooks.
#[tokio::test]
async fn admission_inflight_and_resumed_dials_recheck_latest_policy() {
    let mut fixture = AdmissionFixture::new(NetworkType::Worker(2), AdmissionMode::Open);
    let ordinary = fixture.ordinary.id();
    fixture.manager.register_dial_attempt(ordinary, None);
    fixture.manager.configure_admission(
        AdmissionConfig::new(AdmissionMode::Closed, Duration::from_secs(300)),
        fixture.local,
    );
    assert_admission_hooks(&mut fixture.manager, ordinary, false);
    assert_admission_hooks(&mut fixture.manager, fixture.current.id(), true);
}

/// Missing, stale, conflicting, and unresolved inputs recover through authoritative renewal.
#[tokio::test(start_paused = true)]
async fn admission_faults_fallback_and_recover() {
    let mut fixture = AdmissionFixture::new(NetworkType::Primary, AdmissionMode::Closed);
    let ordinary = fixture.ordinary.id();
    fixture.manager.invalidate_admission();
    fixture.manager.update_committees(
        HashSet::new(),
        HashSet::from([fixture.ordinary.bls]),
        HashSet::new(),
    );
    assert_eq!(fixture.manager.admission_status().fallback(), Some(AdmissionFallback::Missing));
    assert_admission_hooks(&mut fixture.manager, ordinary, true);
    fixture.renew(7);
    assert!(fixture.manager.peers.is_committee_member(&fixture.current.bls));
    // Compatibility membership replacement prunes old records. Recovery stays in Grace
    // until the retried lookups return verified records for the authoritative window.
    assert_eq!(fixture.manager.admission_status().effective(), AdmissionMode::Grace);
    [&fixture.previous, &fixture.current, &fixture.next].into_iter().for_each(|peer| {
        fixture.manager.cache_known_peer(peer.bls, peer.info.clone());
    });
    fixture.manager.update_committees_at(
        CommitteeUpdate::EpochStart,
        8,
        HashSet::new(),
        HashSet::new(),
        HashSet::new(),
    );
    assert_eq!(fixture.manager.admission_status().fallback(), Some(AdmissionFallback::Missing));
    assert_eq!(fixture.manager.admission_status().epoch(), Some(7));
    fixture.renew(7);
    fixture.manager.known_peers.remove(&fixture.previous.bls);
    fixture.manager.events.clear();
    fixture.renew(7);
    assert_eq!(fixture.manager.admission_status().effective(), AdmissionMode::Grace);
    assert!(fixture.manager.events.iter().any(|event| matches!(event,
        PeerEvent::MissingAuthorities(keys) if keys.contains(&fixture.previous.bls))));
    fixture.manager.cache_known_peer(fixture.previous.bls, fixture.previous.info.clone());
    tokio::time::advance(Duration::from_secs(300)).await;
    assert_eq!(fixture.manager.admission_status().fallback(), Some(AdmissionFallback::Stale));
    assert_admission_hooks(&mut fixture.manager, ordinary, true);
    fixture.renew(7);
    fixture.renew(6);
    assert_eq!(fixture.manager.admission_status().epoch(), Some(7));
    assert_eq!(fixture.manager.admission_status().fallback(), Some(AdmissionFallback::Stale));
    fixture.renew(7);
    fixture.manager.update_committees_at(
        CommitteeUpdate::EpochStart,
        7,
        HashSet::new(),
        HashSet::from([fixture.local]),
        HashSet::new(),
    );
    assert_eq!(
        fixture.manager.admission_status().fallback(),
        Some(AdmissionFallback::Contradictory)
    );
    assert_admission_hooks(&mut fixture.manager, ordinary, true);
    fixture.renew(7);
    fixture.manager.known_peers.remove(&fixture.next.bls);
    assert_eq!(fixture.manager.admission_status().effective(), AdmissionMode::Grace);
    assert_eq!(fixture.manager.admission_status().fallback(), Some(AdmissionFallback::Unresolved));
    assert_admission_hooks(&mut fixture.manager, ordinary, true);
    fixture.manager.cache_known_peer(fixture.next.bls, fixture.next.info.clone());
    assert_eq!(fixture.manager.admission_status().effective(), AdmissionMode::Closed);
    assert_admission_hooks(&mut fixture.manager, ordinary, false);
}

/// Quorum counts ignore config stubs and connected peers; ambiguous identity maps stay Closed.
#[tokio::test]
async fn admission_resolution_is_separate_from_connections_and_grants() {
    let mut fixture = AdmissionFixture::new(NetworkType::Worker(0), AdmissionMode::Closed);
    assert_eq!(fixture.manager.admission_status().resolved_current(), 2);
    assert_eq!(fixture.manager.admission_status().required_current(), 2);
    assert_eq!(fixture.manager.admission_status().connected_current(), 0);
    fixture.manager.stub_records.insert(fixture.current.bls);
    assert_eq!(fixture.manager.admission_status().resolved_current(), 1);
    assert_eq!(fixture.manager.admission_status().effective(), AdmissionMode::Grace);
    assert!(!fixture.manager.admission_is_privileged(&fixture.bootstrap.id()));
    fixture.manager.stub_records.remove(&fixture.current.bls);
    let contradictory =
        NetworkInfo { pubkey: fixture.current.info.pubkey.clone(), ..fixture.next.info.clone() };
    fixture.manager.cache_known_peer(fixture.next.bls, contradictory);
    assert_eq!(fixture.manager.admission_status().fallback(), None);
    assert_eq!(fixture.manager.admission_status().effective(), AdmissionMode::Closed);
    assert_eq!(fixture.manager.admission_status().contradicted(), 2);
    fixture.manager.cache_known_peer(fixture.next.bls, fixture.next.info.clone());
    assert_eq!(fixture.manager.admission_status().effective(), AdmissionMode::Closed);
    assert_eq!(fixture.manager.admission_status().contradicted(), 0);
}

/// A window member's restored record that claims a bootstrap peer's network key cannot open a
/// Closed swarm. The bootstrap victim stays admitted and the status counts both identities.
#[tokio::test]
async fn admission_record_collision_keeps_closed_and_victim() {
    let mut fixture = AdmissionFixture::new(NetworkType::Primary, AdmissionMode::Closed);
    let victim = fixture.bootstrap.id();
    let ordinary = fixture.ordinary.id();
    assert_eq!(fixture.manager.admission_status().effective(), AdmissionMode::Closed);
    assert_eq!(fixture.manager.admission_status().contradicted(), 0);
    let forged =
        NetworkInfo { pubkey: fixture.bootstrap.info.pubkey.clone(), ..fixture.next.info.clone() };
    fixture.manager.add_restored_peer(fixture.next.bls, forged);
    let status = fixture.manager.admission_status();
    assert_eq!(status.fallback(), None);
    assert_eq!(status.effective(), AdmissionMode::Closed);
    assert_eq!(status.contradicted(), 2);
    assert_admission_hooks(&mut fixture.manager, victim, true);
    assert_admission_hooks(&mut fixture.manager, ordinary, false);
}

/// An identical same-epoch epoch-start send applies the committee update again in Open mode, as
/// the unversioned update did. An identical renewal only renews the lease.
#[tokio::test]
async fn admission_epoch_start_reentry_reapplies_committee_update() {
    let mut fixture = AdmissionFixture::new(NetworkType::Primary, AdmissionMode::Open);
    let current = fixture.current.id();
    fixture.manager.temporarily_banned.insert(current);
    assert!(!fixture.publish(CommitteeUpdate::Renewal, 7));
    assert!(fixture.manager.temporarily_banned.contains(&current));
    assert!(fixture.publish(CommitteeUpdate::EpochStart, 7));
    assert!(!fixture.manager.temporarily_banned.contains(&current));
    assert_eq!(fixture.manager.admission_status().epoch(), Some(7));
    assert_eq!(fixture.manager.admission_status().effective(), AdmissionMode::Open);
}

/// Recovering Closed revokes ordinary live peers while preserving grants under discovery pressure.
#[tokio::test]
async fn admission_live_rotation_and_discovery_pressure() {
    let mut fixture = AdmissionFixture::new(NetworkType::Primary, AdmissionMode::Open);
    let ordinary = fixture.ordinary.id();
    fixture.manager.register_peer_connection(
        &ordinary,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(None) },
    );
    fixture.manager.register_peer_connection(
        &fixture.bootstrap.id(),
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(None) },
    );
    fixture.manager.config.target_num_peers = 0;
    fixture.manager.configure_admission(
        AdmissionConfig::new(AdmissionMode::Closed, Duration::from_secs(300)),
        fixture.local,
    );
    fixture.renew(7);
    assert!(fixture
        .manager
        .events
        .iter()
        .any(|event| matches!(event, PeerEvent::DisconnectPeer(peer) if *peer == ordinary)));
    assert!(!fixture.manager.peer_banned(&ordinary));
    fixture.manager.prune_connected_peers();
    assert!(fixture.manager.is_connected(&fixture.bootstrap.id()));
    fixture.manager.register_peer_connection(
        &fixture.previous.id(),
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(None) },
    );
    fixture.manager.update_committees_at(
        CommitteeUpdate::EpochStart,
        8,
        HashSet::from([fixture.current.bls]),
        HashSet::from([fixture.local, fixture.next.bls]),
        HashSet::new(),
    );
    assert_admission_hooks(&mut fixture.manager, fixture.previous.id(), false);
    assert_admission_hooks(&mut fixture.manager, fixture.current.id(), true);
    assert_admission_hooks(&mut fixture.manager, fixture.next.id(), true);
}

/// Grace and Open preserve ordinary admission; fallback never grants a policy budget exemption.
#[tokio::test]
async fn admission_compatibility_modes_and_zero_lease() {
    [AdmissionMode::Open, AdmissionMode::Grace].into_iter().for_each(|mode| {
        let mut fixture = AdmissionFixture::new(NetworkType::Primary, mode);
        assert_admission_hooks(&mut fixture.manager, fixture.ordinary.id(), true);
        assert!(!fixture.manager.admission_is_privileged(&fixture.ordinary.id()));
        fixture.manager.temporarily_banned.insert(fixture.ordinary.id());
        assert_admission_hooks(&mut fixture.manager, fixture.ordinary.id(), false);
        let local_peer = fixture.manager.local_peer_id;
        assert_admission_hooks(&mut fixture.manager, local_peer, false);
    });
    let mut fixture = AdmissionFixture::new(NetworkType::Primary, AdmissionMode::Closed);
    fixture.manager.configure_admission(
        AdmissionConfig::new(AdmissionMode::Closed, Duration::ZERO),
        fixture.local,
    );
    assert_eq!(fixture.manager.admission_status().effective(), AdmissionMode::Open);
    assert_eq!(fixture.manager.admission_status().fallback(), Some(AdmissionFallback::Stale));
}

/// A Closed refusal has its own listen-failure reason and a counter by direction.
/// Ban denials keep their own label because admission is checked after them.
#[tokio::test]
async fn admission_closed_denial_is_typed_and_counted() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
        let mut fixture = AdmissionFixture::new(NetworkType::Primary, AdmissionMode::Closed);
        let ordinary = fixture.ordinary.id();
        let addr = create_multiaddr(None);
        let denial = fixture
            .manager
            .handle_established_inbound_connection(
                ConnectionId::new_unchecked(1),
                ordinary,
                &addr,
                &addr,
            )
            .err()
            .expect("Closed refuses an ordinary inbound peer");
        assert!(denial
            .downcast_ref::<PeerAdmissionDenied>()
            .is_some_and(|cause| matches!(cause, PeerAdmissionDenied::ClosedAdmission)));
        fixture.manager.on_swarm_event(FromSwarm::ListenFailure(ListenFailure {
            local_addr: &addr,
            send_back_addr: &addr,
            error: &ListenError::Denied { cause: denial },
            connection_id: ConnectionId::new_unchecked(1),
            peer_id: Some(ordinary),
        }));
        assert!(fixture
            .manager
            .handle_pending_outbound_connection(
                ConnectionId::new_unchecked(2),
                Some(ordinary),
                &[],
                Endpoint::Dialer
            )
            .is_err());
        fixture.manager.temporarily_banned.insert(ordinary);
        let banned = fixture
            .manager
            .handle_established_inbound_connection(
                ConnectionId::new_unchecked(3),
                ordinary,
                &addr,
                &addr,
            )
            .err()
            .expect("a banned peer is refused");
        assert!(banned
            .downcast_ref::<PeerAdmissionDenied>()
            .is_some_and(|cause| matches!(cause, PeerAdmissionDenied::BannedPeer)));
    });

    let snapshot = snapshotter.snapshot().into_vec();
    let counter = |name: &str, label: &str, value: &str| {
        snapshot
            .iter()
            .find(|(key, ..)| {
                key.key().name() == name
                    && key.key().labels().any(|l| l.key() == label && l.value() == value)
            })
            .map(|(_, _, _, metric)| match metric {
                DebugValue::Counter(c) => *c,
                DebugValue::Gauge(_) | DebugValue::Histogram(_) => {
                    panic!("{name} must be a counter")
                }
            })
    };
    assert_eq!(counter("tn_network.closed_admission_denied_total", "direction", "in"), Some(1));
    assert_eq!(counter("tn_network.closed_admission_denied_total", "direction", "out"), Some(1));
    assert_eq!(
        counter("tn_network.listen_failures_total", "reason", "peer_manager_closed_admission"),
        Some(1)
    );
}

/// Every counter in the recorder as `(key, value)` pairs.
fn admission_counters(recorder: &DebuggingRecorder) -> Vec<(metrics::Key, u64)> {
    recorder
        .snapshotter()
        .snapshot()
        .into_vec()
        .into_iter()
        .filter_map(|(key, _, _, value)| match value {
            DebugValue::Counter(count) => Some((key.key().clone(), count)),
            DebugValue::Gauge(_) | DebugValue::Histogram(_) => None,
        })
        .collect()
}

/// Every `(key, value)` pair named `name` whose labels include `label`.
fn admission_series<'a>(
    counters: &'a [(metrics::Key, u64)],
    name: &'a str,
    label: (&'a str, &'a str),
) -> impl Iterator<Item = u64> + 'a {
    counters
        .iter()
        .filter(move |(key, _)| {
            key.name() == name && key.labels().any(|l| l.key() == label.0 && l.value() == label.1)
        })
        .map(|(_, count)| *count)
}

/// An allowed inbound connection moves no denial series. One Closed refusal of an inbound
/// peer moves only `closed_admission_denied_total{direction="in"}`.
#[tokio::test]
async fn admission_closed_counts_only_refused_inbound_connections() {
    let recorder = DebuggingRecorder::new();
    metrics::with_local_recorder(&recorder, || {
        let mut fixture = AdmissionFixture::new(NetworkType::Primary, AdmissionMode::Closed);
        let addr = create_multiaddr(None);
        assert!(fixture
            .manager
            .handle_established_inbound_connection(
                ConnectionId::new_unchecked(1),
                fixture.current.id(),
                &addr,
                &addr,
            )
            .is_ok());

        let before = admission_counters(&recorder);
        let closed = "tn_network.closed_admission_denied_total";
        ["in", "out"].into_iter().for_each(|direction| {
            assert_eq!(
                admission_series(&before, closed, ("direction", direction)).collect::<Vec<_>>(),
                vec![0],
                "{closed}{{direction={direction}}} must be registered at zero"
            );
        });
        let source: Vec<_> = before
            .iter()
            .filter(|(key, _)| key.name() == "tn_network.source_admission_denied_total")
            .map(|(_, count)| *count)
            .collect();
        assert!(!source.is_empty(), "source admission series must be registered at zero");
        assert!(source.iter().all(|count| *count == 0), "an allowed peer is not a source denial");
        let peer_manager: Vec<_> = before
            .iter()
            .filter(|(key, _)| {
                key.name() == "tn_network.listen_failures_total"
                    && key
                        .labels()
                        .any(|l| l.key() == "reason" && l.value().starts_with("peer_manager_"))
            })
            .map(|(_, count)| *count)
            .collect();
        assert!(!peer_manager.is_empty(), "peer manager reasons must be registered at zero");
        assert!(peer_manager.iter().all(|count| *count == 0), "an allowed peer is not a failure");

        assert!(fixture
            .manager
            .handle_established_inbound_connection(
                ConnectionId::new_unchecked(2),
                fixture.ordinary.id(),
                &addr,
                &addr,
            )
            .err()
            .is_some_and(|denial| denial
                .downcast_ref::<PeerAdmissionDenied>()
                .is_some_and(|cause| matches!(cause, PeerAdmissionDenied::ClosedAdmission))));

        let after = admission_counters(&recorder);
        let moved: Vec<_> = after
            .iter()
            .filter(|(key, count)| {
                before.iter().find(|(old, _)| old == key).map_or(0, |(_, old)| *old) != *count
            })
            .cloned()
            .collect();
        assert_eq!(moved.len(), 1, "only the inbound Closed series may move: {moved:?}");
        assert_eq!(
            admission_series(&moved, closed, ("direction", "in")).collect::<Vec<_>>(),
            vec![1]
        );
    });
}

/// A real Closed dial failure adds no table entry for an untracked peer, a Dialing peer still
/// moves to Disconnected, and discovery skips unauthorized candidates.
#[tokio::test]
async fn admission_closed_dial_failure_and_discovery_scope() {
    let mut fixture = AdmissionFixture::new(NetworkType::Primary, AdmissionMode::Closed);
    let ordinary = fixture.ordinary.id();
    let deliver_denied_dial = |manager: &mut PeerManager| {
        let cause = manager
            .handle_pending_outbound_connection(
                ConnectionId::new_unchecked(1),
                Some(ordinary),
                &[],
                Endpoint::Dialer,
            )
            .expect_err("Closed refuses an ordinary dial");
        manager.on_swarm_event(FromSwarm::DialFailure(DialFailure {
            peer_id: Some(ordinary),
            error: &DialError::Denied { cause },
            connection_id: ConnectionId::new_unchecked(1),
        }));
    };
    deliver_denied_dial(&mut fixture.manager);
    assert!(fixture.manager.peers.get_peer(&ordinary).is_none());

    fixture.manager.peers.register_dial_attempt(ordinary, None);
    deliver_denied_dial(&mut fixture.manager);
    assert!(fixture.manager.peers.get_peer(&ordinary).is_some_and(|peer| {
        matches!(peer.connection_status(), ConnectionStatus::Disconnected { .. })
    }));

    let candidate =
        |peer: &AdmissionPeer| PeerInfo { peer_id: peer.id(), addrs: peer.info.multiaddrs.clone() };
    let candidates = vec![candidate(&fixture.ordinary), candidate(&fixture.current)];
    fixture.manager.process_peers_for_discovery(candidates);
    assert!(!fixture.manager.discovery_peers.contains_key(&ordinary));
    assert!(fixture.manager.discovery_peers.contains_key(&fixture.current.id()));
}

/// Revoking a peer on an IP banned after it connected creates no ban when the connection closes.
#[tokio::test]
async fn admission_revocation_on_banned_ip_creates_no_ban() {
    let mut fixture = AdmissionFixture::new(NetworkType::Primary, AdmissionMode::Open);
    let ip = random_ip_addr();
    let addr = create_multiaddr(Some(ip));
    let ordinary = fixture.ordinary.id();
    fixture.manager.register_peer_connection(
        &ordinary,
        ConnectionType::IncomingConnection { multiaddr: addr.clone() },
    );
    // two banned peers on the same IP ban that IP after the ordinary peer connected
    [PeerId::random(), PeerId::random()].into_iter().for_each(|offender| {
        fixture.manager.register_peer_connection(
            &offender,
            ConnectionType::IncomingConnection { multiaddr: addr.clone() },
        );
        fixture.manager.process_penalty(offender, Penalty::Fatal);
        fixture.manager.register_disconnected(&offender);
    });
    assert!(fixture.manager.is_ip_banned(&ip));
    fixture.manager.events.clear();

    fixture.manager.configure_admission(
        AdmissionConfig::new(AdmissionMode::Closed, Duration::from_secs(300)),
        fixture.local,
    );
    fixture.renew(7);
    assert!(fixture
        .manager
        .events
        .iter()
        .any(|event| matches!(event, PeerEvent::DisconnectPeer(peer) if *peer == ordinary)));
    fixture.manager.on_swarm_event(FromSwarm::ConnectionClosed(ConnectionClosed {
        peer_id: ordinary,
        connection_id: ConnectionId::new_unchecked(1),
        endpoint: &ConnectedPoint::Listener { local_addr: addr.clone(), send_back_addr: addr },
        cause: None,
        remaining_established: 0,
    }));

    // a ban would set Banned, raise the IP ban count, and emit `PeerEvent::Banned`
    assert!(!fixture
        .manager
        .events
        .iter()
        .any(|event| matches!(event, PeerEvent::Banned(peer) if *peer == ordinary)));
    assert!(!fixture.manager.temporarily_banned.contains(&ordinary));
    assert!(fixture.manager.peers.get_peer(&ordinary).is_some_and(|peer| {
        matches!(peer.connection_status(), ConnectionStatus::Disconnected { .. })
    }));
}

/// A window update queries a key again when its cached record is older than the record age
/// limit, so a Closed swarm can learn a rotated network key. Fresh records are not queried.
#[tokio::test]
async fn admission_renewal_requeries_outdated_window_record() {
    let mut fixture = AdmissionFixture::new(NetworkType::Primary, AdmissionMode::Closed);
    let retired = AdmissionPeer::new();
    fixture.previous = AdmissionPeer {
        bls: retired.bls,
        info: NetworkInfo { timestamp: now().saturating_sub(2 * 60 * 60), ..retired.info },
    };
    fixture.renew(8);
    fixture.manager.cache_known_peer(fixture.previous.bls, fixture.previous.info.clone());
    let queried = |manager: &PeerManager, key: &BlsPublicKey| {
        manager
            .events
            .iter()
            .any(|event| matches!(event, PeerEvent::MissingAuthorities(keys) if keys.contains(key)))
    };

    // Without an age limit, a learned record is never queried again.
    fixture.manager.events.clear();
    fixture.renew(8);
    assert!(!queried(&fixture.manager, &fixture.previous.bls));

    // With a one-hour limit, an identical renewal queries the two-hour-old record again.
    fixture.manager.configure_record_max_age(Duration::from_secs(60 * 60));
    fixture.manager.events.clear();
    fixture.renew(8);
    assert!(queried(&fixture.manager, &fixture.previous.bls));
    assert!(!queried(&fixture.manager, &fixture.current.bls));
    assert!(!queried(&fixture.manager, &fixture.next.bls));
}

/// A discovery candidate for `peer`.
fn candidate(peer: &AdmissionPeer) -> PeerInfo {
    PeerInfo { peer_id: peer.id(), addrs: peer.info.multiaddrs.clone() }
}

/// Offer each candidate to discovery and report which of them the pool kept.
fn kept_by_discovery(manager: &mut PeerManager, candidates: &[PeerInfo]) -> Vec<bool> {
    manager.process_peers_for_discovery(candidates.to_vec());
    candidates.iter().map(|info| manager.discovery_peers.contains_key(&info.peer_id)).collect()
}

/// A Kademlia dial the peer manager did not request: `Ok`, or the refusal it carries.
fn kad_dial(manager: &mut PeerManager, peer: PeerId) -> Result<(), Option<DiscoveryRefusal>> {
    manager
        .handle_pending_outbound_connection(
            ConnectionId::new_unchecked(9),
            Some(peer),
            &[],
            Endpoint::Dialer,
        )
        .map(|_| ())
        .map_err(|denied| denied.downcast_ref::<DiscoveryRefusal>().copied())
}

/// A node outside the committee (#1910) leaves the committee members it was not configured to
/// reach out of discovery and refuses Kademlia's dials to them, whatever their slot, while a
/// member it lists as a bootstrap peer and an ordinary peer stay eligible. Its own dials to the
/// members go ahead. Once it is in the next committee, every member is eligible again.
#[tokio::test]
async fn discovery_leaves_unlisted_validators_to_committee_members() {
    let mut fixture = AdmissionFixture::new(NetworkType::Primary, AdmissionMode::Open);
    // the bootstrap peer is a committee member too; this node is in no slot until `joining`
    let slots = |fixture: &mut AdmissionFixture, epoch, joining: bool| {
        let mut next = HashSet::from([fixture.next.bls]);
        if joining {
            next.insert(fixture.local);
        }
        fixture.manager.update_committees_at(
            CommitteeUpdate::EpochStart,
            epoch,
            HashSet::from([fixture.previous.bls]),
            HashSet::from([fixture.current.bls, fixture.bootstrap.bls]),
            next,
        )
    };
    assert!(slots(&mut fixture, 8, false));
    let members = [fixture.previous.id(), fixture.current.id(), fixture.next.id()];
    let (bootstrap, ordinary) = (fixture.bootstrap.id(), fixture.ordinary.id());
    let candidates = [
        candidate(&fixture.previous),
        candidate(&fixture.current),
        candidate(&fixture.next),
        candidate(&fixture.bootstrap),
        candidate(&fixture.ordinary),
    ];
    assert_eq!(
        kept_by_discovery(&mut fixture.manager, &candidates),
        [false, false, false, true, true],
        "unlisted members of every slot are left out"
    );
    for member in members {
        assert_eq!(
            kad_dial(&mut fixture.manager, member),
            Err(Some(DiscoveryRefusal::UnlistedValidator)),
            "kad does not dial an unlisted member"
        );
    }
    assert_eq!(kad_dial(&mut fixture.manager, bootstrap), Ok(()));
    assert_eq!(kad_dial(&mut fixture.manager, ordinary), Ok(()));
    // a dial the peer manager requested (the epoch-start committee dial) is not held
    fixture.manager.peers.register_dial_attempt(members[1], None);
    assert_eq!(kad_dial(&mut fixture.manager, members[1]), Ok(()), "the manager's own dial");

    // in the next committee this node needs every member (the current one is being dialled)
    fixture.manager.discovery_peers.clear();
    assert!(slots(&mut fixture, 9, true));
    let others = [candidates[0].clone(), candidates[2].clone()];
    assert_eq!(
        kept_by_discovery(&mut fixture.manager, &others),
        [true, true],
        "an incoming member reaches every member"
    );
    assert_eq!(kad_dial(&mut fixture.manager, members[0]), Ok(()));
    assert_eq!(kad_dial(&mut fixture.manager, members[2]), Ok(()));
}

/// A dial that fails on the network holds its peer back from discovery and Kademlia for the dial
/// back-off (#1910); the peer manager's own dials go ahead. A refusal before sending and a local
/// abort are not failures of the peer, and a refused untracked peer adds no table entry.
#[tokio::test]
async fn a_failed_dial_backs_the_peer_off_discovery_and_kad() {
    let mut fixture = AdmissionFixture::new(NetworkType::Primary, AdmissionMode::Open);
    let failed = AdmissionPeer::new();
    let aborted = AdmissionPeer::new();
    let refused = AdmissionPeer::new();
    let deliver = |manager: &mut PeerManager, peer: PeerId, error: DialError| {
        manager.on_swarm_event(FromSwarm::DialFailure(DialFailure {
            peer_id: Some(peer),
            error: &error,
            connection_id: ConnectionId::new_unchecked(1),
        }));
    };
    deliver(&mut fixture.manager, failed.id(), DialError::Transport(Vec::new()));
    deliver(&mut fixture.manager, aborted.id(), DialError::Aborted);
    let cause = ConnectionDenied::new(DiscoveryRefusal::DialBackoff);
    deliver(&mut fixture.manager, refused.id(), DialError::Denied { cause });

    let candidates = [candidate(&failed), candidate(&aborted), candidate(&refused)];
    assert_eq!(
        kept_by_discovery(&mut fixture.manager, &candidates),
        [false, true, true],
        "only the failed dial backs its peer off"
    );
    assert_eq!(
        kad_dial(&mut fixture.manager, failed.id()),
        Err(Some(DiscoveryRefusal::DialBackoff))
    );
    assert!(fixture.manager.peers.get_peer(&refused.id()).is_none(), "no entry for a refusal");
    // the peer manager's own dial is not held
    fixture.manager.peers.register_dial_attempt(failed.id(), None);
    assert_eq!(kad_dial(&mut fixture.manager, failed.id()), Ok(()));
}

/// A failed dial on the network, delivered as the swarm reports it.
fn fail_dial(manager: &mut PeerManager, peer: PeerId) {
    manager.on_swarm_event(FromSwarm::DialFailure(DialFailure {
        peer_id: Some(peer),
        error: &DialError::Transport(Vec::new()),
        connection_id: ConnectionId::new_unchecked(9),
    }));
}

/// No node lets the dial back-off hold its configured peers, and a node in the committee does not
/// let it hold the committee members either (#1910 review): after a failed dial, the dial a vote
/// request, batch report, certificate fetch or sync stream starts to such a peer that is not
/// connected goes ahead, as it is how the node reconnects to them after an outage. An ordinary peer
/// stays held. Once the node leaves the committee, the back-off holds the members again, but not
/// its configured peers.
#[tokio::test]
async fn the_back_off_never_holds_configured_peers_and_spares_members_in_the_committee() {
    let mut fixture = AdmissionFixture::new(NetworkType::Primary, AdmissionMode::Open);
    let members = [fixture.previous.id(), fixture.current.id(), fixture.next.id()];
    let configured = [fixture.bootstrap.id(), fixture.trusted.id()];
    let ordinary = fixture.ordinary.id();
    for peer in members.into_iter().chain(configured).chain([ordinary]) {
        fail_dial(&mut fixture.manager, peer);
        assert!(fixture.manager.dial_backoff.contains(&peer), "a failed dial backs any peer off");
    }
    for peer in members.into_iter().chain(configured) {
        assert_eq!(kad_dial(&mut fixture.manager, peer), Ok(()), "a member's dial goes ahead");
    }
    assert_eq!(kad_dial(&mut fixture.manager, ordinary), Err(Some(DiscoveryRefusal::DialBackoff)));

    // out of every slot but the previous one, the node holds the members again
    assert!(fixture.manager.update_committees_at(
        CommitteeUpdate::EpochStart,
        8,
        HashSet::from([fixture.local, fixture.current.bls]),
        HashSet::from([fixture.previous.bls]),
        HashSet::from([fixture.next.bls]),
    ));
    for peer in members.into_iter().chain(configured) {
        // the dials above registered, so fail each again to leave it unregistered
        fail_dial(&mut fixture.manager, peer);
    }
    for peer in members {
        assert_eq!(
            kad_dial(&mut fixture.manager, peer),
            Err(Some(DiscoveryRefusal::DialBackoff)),
            "outside the committee the back-off holds a member"
        );
    }
    let configured_candidates = [candidate(&fixture.bootstrap), candidate(&fixture.trusted)];
    assert_eq!(
        kept_by_discovery(&mut fixture.manager, &configured_candidates),
        [true, true],
        "discovery still offers a configured peer"
    );
    for peer in configured {
        assert_eq!(kad_dial(&mut fixture.manager, peer), Ok(()), "a configured peer is never held");
    }
}

/// A connection to a backed-off peer, in either direction, ends its back-off (#1910 review), and a
/// dial that fails while the peer is connected does not back it off.
#[tokio::test]
async fn a_connection_to_the_peer_ends_its_back_off() {
    let mut fixture = AdmissionFixture::new(NetworkType::Primary, AdmissionMode::Open);
    let addr = create_multiaddr(None);
    let listener = ConnectedPoint::Listener { local_addr: addr.clone(), send_back_addr: addr };
    let backed_off = AdmissionPeer::new().id();
    let connected = AdmissionPeer::new().id();
    fail_dial(&mut fixture.manager, backed_off);
    assert_eq!(fixture.manager.discovery_refusal(&backed_off), Some(DiscoveryRefusal::DialBackoff));
    for (id, peer) in [(1, backed_off), (2, connected)] {
        fixture.manager.on_swarm_event(FromSwarm::ConnectionEstablished(ConnectionEstablished {
            peer_id: peer,
            connection_id: ConnectionId::new_unchecked(id),
            endpoint: &listener,
            failed_addresses: &[],
            other_established: 0,
        }));
    }
    assert_eq!(fixture.manager.discovery_refusal(&backed_off), None, "the peer dialled in");
    // a second connection to a connected peer fails
    fail_dial(&mut fixture.manager, connected);
    assert_eq!(fixture.manager.discovery_refusal(&connected), None, "the peer is reachable");
    // the inbound connection closing does not put the first peer back
    fixture.manager.on_swarm_event(FromSwarm::ConnectionClosed(ConnectionClosed {
        peer_id: backed_off,
        connection_id: ConnectionId::new_unchecked(1),
        endpoint: &listener,
        cause: None,
        remaining_established: 0,
    }));
    assert_eq!(fixture.manager.discovery_refusal(&backed_off), None);
}

/// A dial the peer manager refused for discovery's reasons sent nothing, so it is not counted as a
/// failed dial (#1910 review); a failed dial on the network is.
#[tokio::test]
async fn a_refused_dial_is_not_counted_as_a_dial_failure() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
        let mut fixture = AdmissionFixture::new(NetworkType::Primary, AdmissionMode::Open);
        let peer = AdmissionPeer::new().id();
        let cause = ConnectionDenied::new(DiscoveryRefusal::DialBackoff);
        fixture.manager.on_swarm_event(FromSwarm::DialFailure(DialFailure {
            peer_id: Some(peer),
            error: &DialError::Denied { cause },
            connection_id: ConnectionId::new_unchecked(1),
        }));
        fail_dial(&mut fixture.manager, peer);
    });
    let failures = snapshotter.snapshot().into_vec().into_iter().find_map(|(key, _, _, value)| {
        (key.key().name() == "tn_network.dial_failures_total").then_some(value)
    });
    assert!(matches!(failures, Some(DebugValue::Counter(1))), "{failures:?}");
}

/// An outbound connection that closes within the fresh-connection window backs its peer off, as
/// one to a node that admits only listed identities does right after the handshake (#1910). A
/// longer outbound connection and an inbound one that closes at once do not.
#[tokio::test(start_paused = true)]
async fn a_connection_closed_at_once_backs_the_peer_off() {
    let mut fixture = AdmissionFixture::new(NetworkType::Primary, AdmissionMode::Open);
    let addr = create_multiaddr(None);
    let dialer = ConnectedPoint::Dialer {
        address: addr.clone(),
        role_override: Endpoint::Dialer,
        port_use: PortUse::New,
    };
    let listener = ConnectedPoint::Listener { local_addr: addr.clone(), send_back_addr: addr };
    let short = AdmissionPeer::new();
    let long = AdmissionPeer::new();
    let inbound = AdmissionPeer::new();
    for (peer, endpoint, lasted) in [
        (&short, &dialer, FRESH_CONNECTION_WINDOW - Duration::from_secs(1)),
        (&long, &dialer, FRESH_CONNECTION_WINDOW),
        (&inbound, &listener, Duration::ZERO),
    ] {
        let connection_id = ConnectionId::new_unchecked(1);
        fixture.manager.on_swarm_event(FromSwarm::ConnectionEstablished(ConnectionEstablished {
            peer_id: peer.id(),
            connection_id,
            endpoint,
            failed_addresses: &[],
            other_established: 0,
        }));
        tokio::time::advance(lasted).await;
        fixture.manager.on_swarm_event(FromSwarm::ConnectionClosed(ConnectionClosed {
            peer_id: peer.id(),
            connection_id,
            endpoint,
            cause: None,
            remaining_established: 0,
        }));
    }
    assert!(fixture.manager.outbound_established.is_empty(), "closed connections leave no entry");
    assert_eq!(
        [&short, &long, &inbound].map(|peer| fixture.manager.discovery_refusal(&peer.id())),
        [Some(DiscoveryRefusal::DialBackoff), None, None]
    );
}

/// A validator under effective Closed starts no random Kademlia lookup from its discovery
/// heartbeat (#1910): most of the dials the lookup starts would go to peers outside the admitted
/// set and be refused. Under Open the same short pool still asks for one.
#[tokio::test]
async fn a_closed_discovery_heartbeat_starts_no_random_lookup() {
    for (mode, lookup) in [(AdmissionMode::Closed, false), (AdmissionMode::Open, true)] {
        let mut fixture = AdmissionFixture::new(NetworkType::Primary, mode);
        fixture.manager.events.clear();
        fixture.manager.discovery_heartbeat();
        assert_eq!(
            fixture.manager.events.iter().any(|event| matches!(event, PeerEvent::Discovery)),
            lookup,
            "{mode:?}"
        );
    }
}
