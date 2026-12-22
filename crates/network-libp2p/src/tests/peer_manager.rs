//! Unit tests for peer manager

use super::*;
use crate::{
    common::{create_multiaddr, random_ip_addr},
    consensus::partial_peers_from_get_closest_timeout,
    peers::{PeerAdmissionDenied, PublicShareExceeded},
    LoadPenalty,
};
use assert_matches::assert_matches;
use libp2p::{
    core::Endpoint,
    kad::GetClosestPeersError,
    swarm::{
        behaviour::ConnectionEstablished, ConnectionClosed, ConnectionDenied, ConnectionId,
        DialError, FromSwarm, NetworkBehaviour as _,
    },
};
use rand::{rngs::StdRng, SeedableRng as _};
use std::{
    collections::{HashMap, HashSet},
    net::{Ipv4Addr, Ipv6Addr},
    time::Duration,
};
use tn_config::{KeyConfig, NetworkConfig, ScoreConfig};
use tn_storage::mem_db::MemDatabase;
use tn_test_utils::CommitteeFixture;
use tn_types::{now, BlsKeypair, NetworkKeypair, NetworkPublicKey};
use tokio::time::{sleep, timeout};

/// Produce a deterministic BLS identity with an independently authenticated transport key.
fn configured_hub(seed: u8) -> (BlsPublicKey, tn_types::P2pNode) {
    let mut rng = StdRng::from_seed([seed; 32]);
    let bls = *BlsKeypair::generate(&mut rng).public();
    (
        bls,
        tn_types::P2pNode {
            network_key: NetworkKeypair::generate_ed25519().public().into(),
            network_address: create_multiaddr(None),
            rpc: None,
        },
    )
}

/// Clear queued events, advance one heartbeat period, and poll the heartbeat.
async fn advance_heartbeat(manager: &mut PeerManager, context: &mut Context<'_>) {
    manager.events.clear();
    tokio::time::advance(manager.heartbeat.period()).await;
    assert!(manager.heartbeat_ready(context));
}

/// For each key, whether a queued event asks kad to look it up.
fn looked_up(manager: &PeerManager, keys: &[BlsPublicKey]) -> Vec<bool> {
    keys.iter()
        .map(|key| {
            manager.events.iter().any(|event| {
                matches!(event, PeerEvent::MissingAuthorities(missing) if missing.contains(key))
            })
        })
        .collect()
}

/// Every provenance in the admission and retention policy matrix.
#[derive(Clone, Copy)]
enum PeerRole {
    /// No operator hint or committee membership.
    Ordinary,
    /// A discovery hint without retention or load privileges.
    Bootstrap,
    /// An operator-provisioned hub.
    Trusted,
    /// A member of the previous committee.
    Previous,
    /// A member of the current committee.
    Current,
    /// A member of the next committee.
    Next,
}

/// Admission hints, retention, and exemptions compose: committee members are exempt from all
/// penalties for now, and hubs outside the committee from load penalties only.
#[tokio::test]
async fn trusted_peer_policy_matrix() -> eyre::Result<()> {
    [
        PeerRole::Ordinary,
        PeerRole::Bootstrap,
        PeerRole::Trusted,
        PeerRole::Previous,
        PeerRole::Current,
        PeerRole::Next,
    ]
    .into_iter()
    .enumerate()
    .try_for_each(|(case, role)| -> eyre::Result<()> {
        let mut manager = create_test_peer_manager(None);
        let (bls, endpoint) = configured_hub(10 + u8::try_from(case)?);
        let id: PeerId = endpoint.network_key.clone().into();
        let info = NetworkInfo {
            pubkey: endpoint.network_key.clone(),
            multiaddrs: vec![endpoint.network_address.clone()],
            timestamp: now(),
            rpc: None,
        };
        manager.peers.upsert_peer(bls, info.pubkey.clone(), info.multiaddrs.clone());
        if matches!(role, PeerRole::Previous | PeerRole::Current | PeerRole::Next) {
            manager.cache_known_peer(bls, info.clone());
        }
        match role {
            PeerRole::Ordinary => {}
            PeerRole::Bootstrap => manager.add_bootstrap_peer(bls, info),
            PeerRole::Trusted => {
                manager.add_trusted_peers([(bls, endpoint.clone())].into_iter().collect())
            }
            PeerRole::Previous => {
                manager.update_committees(HashSet::from([bls]), HashSet::new(), HashSet::new())
            }
            PeerRole::Current => {
                manager.update_committees(HashSet::new(), HashSet::from([bls]), HashSet::new())
            }
            PeerRole::Next => {
                manager.update_committees(HashSet::new(), HashSet::new(), HashSet::from([bls]))
            }
        }
        assert_eq!(manager.auth_to_peer(bls).is_some(), case >= 1, "case {case}: admission hint");
        assert_eq!(manager.peer_is_important(&id), case >= 2, "case {case}: retention");
        assert!(manager.register_peer_connection(
            &id,
            ConnectionType::IncomingConnection { multiaddr: endpoint.network_address }
        ));
        let before = manager.peer_score(&id);
        manager.process_penalty(id, Penalty::Load(crate::LoadPenalty::SlowPeer));
        assert_eq!(manager.peer_score(&id) == before, case >= 2, "case {case}: load policy");
        manager.process_penalty(id, Penalty::Fatal);
        assert_eq!(manager.peer_score(&id) == before, case >= 3, "case {case}: protocol policy");
        manager.register_disconnected(&id);
        assert_eq!(
            manager.peers.get_peer(&id).is_some_and(|peer| matches!(
                peer.connection_status(),
                ConnectionStatus::Banned { .. }
            )),
            case <= 2,
            "case {case}: protocol ban, committee members exempt"
        );
        Ok(())
    })
}

/// Outages never abandon a hub while unrelated peers stay connected, including across rotation.
#[tokio::test(start_paused = true)]
async fn trusted_hub_retries_prolonged_outage_and_epoch_rotation() -> eyre::Result<()> {
    use futures::{StreamExt as _, TryStreamExt as _};
    let mut manager = create_test_peer_manager(None);
    let other = register_peer(&mut manager, None);
    manager.config.target_num_peers = 1;
    let (bls, endpoint) = configured_hub(1);
    let id: PeerId = endpoint.network_key.clone().into();
    manager.add_trusted_peers([(bls, endpoint.clone())].into_iter().collect());
    let first = manager.dial_requests.pop_front().ok_or_else(|| eyre::eyre!("initial hub dial"))?;
    assert_eq!(first.peer_id, id);
    manager.register_disconnected(&id);
    let mut manager = futures::stream::iter(0..20)
        .map(Ok::<_, eyre::Report>)
        .try_fold(manager, |mut manager, epoch| {
            let endpoint = endpoint.clone();
            async move {
                tokio::time::advance(TRUSTED_RETRY_MAX).await;
                manager.update_committees(HashSet::new(), HashSet::from([bls]), HashSet::new());
                let waker = futures::task::noop_waker();
                let mut context = std::task::Context::from_waker(&waker);
                manager.heartbeat_ready(&mut context);
                assert_eq!(manager.dial_requests.len(), 1, "one retry in epoch {epoch}");
                let dial =
                    manager.dial_requests.pop_front().ok_or_else(|| eyre::eyre!("hub retry"))?;
                assert_eq!(dial.peer_id, id);
                assert_eq!(dial.multiaddrs, vec![endpoint.network_address.clone()]);
                assert!(manager.is_connected(&other));
                assert_eq!(manager.trusted_dials.len(), 1);
                manager.register_disconnected(&id);
                Ok(manager)
            }
        })
        .await?;
    assert!(manager.trusted_dials.values().all(|dial| dial.backoff == TRUSTED_RETRY_MAX));
    assert!(manager.register_peer_connection(
        &id,
        ConnectionType::IncomingConnection { multiaddr: endpoint.network_address.clone() }
    ));
    assert!(manager.dial_requests.is_empty());
    manager.register_disconnected(&id);
    tokio::time::advance(TRUSTED_RETRY_INITIAL).await;
    manager.retry_trusted_peers();
    assert_eq!(manager.dial_requests.len(), 1);
    manager.dial_requests.clear();
    assert!(manager.register_peer_connection(
        &id,
        ConnectionType::IncomingConnection { multiaddr: endpoint.network_address }
    ));
    tokio::time::advance(TRUSTED_RETRY_MAX).await;
    manager.retry_trusted_peers();
    assert!(manager.dial_requests.is_empty());
    assert!(manager.peer_is_important(&id));
    Ok(())
}

/// Learned records cannot remap a configured BLS identity or claim its transport identity.
#[tokio::test(start_paused = true)]
async fn trusted_hub_rejects_conflicting_learned_identity() -> eyre::Result<()> {
    let mut manager = create_test_peer_manager(None);
    let (bls, expected) = configured_hub(20);
    let (other_bls, other) = configured_hub(21);
    manager.add_trusted_peers([(bls, expected.clone())].into_iter().collect());
    manager.cache_known_peer(
        bls,
        NetworkInfo {
            pubkey: other.network_key,
            multiaddrs: vec![other.network_address],
            timestamp: now(),
            rpc: None,
        },
    );
    assert_eq!(manager.known_peers.get(&bls).map(|info| &info.pubkey), Some(&expected.network_key));
    manager.cache_known_peer(
        other_bls,
        NetworkInfo {
            pubkey: expected.network_key.clone(),
            multiaddrs: vec![expected.network_address.clone()],
            timestamp: now(),
            rpc: None,
        },
    );
    assert!(!manager.known_peers.contains_key(&other_bls));
    let peer_id = PeerId::from(expected.network_key.clone());
    manager.add_self_advertised_peer(
        peer_id,
        other_bls,
        NetworkInfo {
            pubkey: expected.network_key.clone(),
            multiaddrs: vec![expected.network_address.clone()],
            timestamp: now(),
            rpc: None,
        },
    );
    assert!(manager.auth_to_peer(other_bls).is_none());
    assert_eq!(manager.peer_to_bls(&peer_id), None);
    assert!(!manager.is_peer_validator(&peer_id));
    assert!(manager.peer_is_important(&peer_id));
    let waker = futures::task::noop_waker();
    let mut context = Context::from_waker(&waker);
    let tick = manager.heartbeat.period().saturating_add(Duration::from_secs(1));
    manager.events.clear();
    tokio::time::advance(tick).await;
    assert!(manager.heartbeat_ready(&mut context));
    assert!(manager.events.iter().any(|event| {
        matches!(event, PeerEvent::MissingAuthorities(keys) if keys.contains(&bls))
    }));
    manager.events.clear();
    tokio::time::advance(tick).await;
    assert!(manager.heartbeat_ready(&mut context));
    assert!(manager.events.iter().any(|event| {
        matches!(event, PeerEvent::MissingAuthorities(keys) if keys.contains(&bls))
    }));
    manager.add_discovered_peer(
        bls,
        NetworkInfo {
            pubkey: expected.network_key,
            multiaddrs: vec![expected.network_address],
            timestamp: now(),
            rpc: None,
        },
    );
    assert_eq!(manager.peer_to_bls(&peer_id), Some(bls));
    assert!(!manager.is_peer_validator(&peer_id));
    manager.update_committees(HashSet::new(), HashSet::from([bls]), HashSet::new());
    assert!(manager.is_peer_validator(&peer_id));
    manager.events.clear();
    tokio::time::advance(tick).await;
    assert!(manager.heartbeat_ready(&mut context));
    assert!(!manager.events.iter().any(|event| {
        matches!(event, PeerEvent::MissingAuthorities(keys) if keys.contains(&bls))
    }));
    Ok(())
}

/// Exponential backoff has a finite cap, and in-flight or repeated registrations never duplicate.
#[tokio::test(start_paused = true)]
async fn trusted_hub_backoff_and_duplicate_registration_are_bounded() -> eyre::Result<()> {
    let mut manager = create_test_peer_manager(None);
    let (bls, endpoint) = configured_hub(2);
    let id: PeerId = endpoint.network_key.clone().into();
    let hubs = [(bls, endpoint)].into_iter().collect::<std::collections::BTreeMap<_, _>>();
    manager.add_trusted_peers(hubs.clone());
    manager.add_trusted_peers(hubs.clone());
    assert_eq!(manager.dial_requests.len(), 1);
    tokio::time::advance(TRUSTED_RETRY_INITIAL).await;
    manager.retry_trusted_peers();
    assert_eq!(manager.dial_requests.len(), 1, "a queued dial is never duplicated");
    manager.dial_requests.clear();
    manager.register_dial_attempt(id, None);
    tokio::time::advance(TRUSTED_RETRY_MAX).await;
    manager.add_trusted_peers(hubs);
    assert!(manager.dial_requests.is_empty(), "an in-flight dial is never duplicated");
    manager.register_disconnected(&id);
    manager.retry_trusted_peers();
    assert_eq!(manager.dial_requests.len(), 1);
    manager.dial_requests.clear();
    manager.register_dial_attempt(id, None);
    manager.register_disconnected(&id);
    tokio::time::advance(TRUSTED_RETRY_INITIAL).await;
    manager.retry_trusted_peers();
    assert!(manager.dial_requests.is_empty(), "second delay is two seconds");
    tokio::time::advance(TRUSTED_RETRY_INITIAL).await;
    manager.retry_trusted_peers();
    assert_eq!(manager.dial_requests.len(), 1);
    assert!(manager.trusted_dials.values().all(|dial| dial.backoff <= TRUSTED_RETRY_MAX));
    assert_eq!(manager.trusted_dials.len(), 1);
    Ok(())
}

/// A restored record that matches the configured binding survives hub registration, so the hub
/// still resolves its BLS identity and needs no lookup. The configured binding wins a conflict.
#[tokio::test(start_paused = true)]
async fn trusted_hub_keeps_matching_restored_record() -> eyre::Result<()> {
    let mut manager = create_test_peer_manager(None);
    let (bls, endpoint) = configured_hub(30);
    let (conflicted, configured) = configured_hub(31);
    let (_, other) = configured_hub(32);
    let peer_id = PeerId::from(endpoint.network_key.clone());
    manager.add_restored_peer(
        bls,
        NetworkInfo {
            pubkey: endpoint.network_key.clone(),
            multiaddrs: vec![endpoint.network_address.clone()],
            timestamp: now(),
            rpc: None,
        },
    );
    manager.add_restored_peer(
        conflicted,
        NetworkInfo {
            pubkey: other.network_key,
            multiaddrs: vec![other.network_address],
            timestamp: now(),
            rpc: None,
        },
    );
    assert_eq!(manager.peer_to_bls(&peer_id), Some(bls));
    manager.add_trusted_peers(
        [(bls, endpoint), (conflicted, configured.clone())].into_iter().collect(),
    );
    assert!(!manager.record_unlearned(&bls));
    assert_eq!(manager.peer_to_bls(&peer_id), Some(bls));
    assert!(manager.record_unlearned(&conflicted));
    assert_eq!(
        manager.known_peers.get(&conflicted).map(|info| &info.pubkey),
        Some(&configured.network_key)
    );
    let waker = futures::task::noop_waker();
    let mut context = Context::from_waker(&waker);
    advance_heartbeat(&mut manager, &mut context).await;
    assert_eq!(looked_up(&manager, &[bls, conflicted]), [false, true]);
    Ok(())
}

/// Kad lookups go only to configured hubs with an unresolved record: never to bootstrap-only
/// keys, only to the connected hub's own key on a new connection, and with a per-hub exponential
/// backoff from the heartbeat interval that resets once the record resolves.
#[tokio::test(start_paused = true)]
async fn trusted_hub_lookups_back_off_and_skip_bootstrap_keys() -> eyre::Result<()> {
    let mut manager = create_test_peer_manager(None);
    let (hub, endpoint) = configured_hub(40);
    let (other_hub, other_endpoint) = configured_hub(41);
    let (boot, boot_endpoint) = configured_hub(42);
    let hub_id = PeerId::from(endpoint.network_key.clone());
    let other_id = PeerId::from(other_endpoint.network_key.clone());
    manager.add_bootstrap_peer(
        boot,
        NetworkInfo {
            pubkey: boot_endpoint.network_key,
            multiaddrs: vec![boot_endpoint.network_address],
            timestamp: now(),
            rpc: None,
        },
    );
    manager.add_trusted_peers(
        [(hub, endpoint.clone()), (other_hub, other_endpoint.clone())].into_iter().collect(),
    );
    let waker = futures::task::noop_waker();
    let mut context = Context::from_waker(&waker);
    let period = manager.heartbeat.period();
    let keys = [hub, other_hub, boot];

    // Heartbeats 1 and 2 look up both hubs; the delay is then four periods.
    advance_heartbeat(&mut manager, &mut context).await;
    assert_eq!(looked_up(&manager, &keys), [true, true, false]);
    advance_heartbeat(&mut manager, &mut context).await;
    assert_eq!(looked_up(&manager, &keys), [true, true, false]);

    // Heartbeat 3 and a new connection inside the backoff start no lookup.
    advance_heartbeat(&mut manager, &mut context).await;
    assert_eq!(looked_up(&manager, &keys), [false, false, false]);
    assert!(manager.register_peer_connection(
        &hub_id,
        ConnectionType::IncomingConnection { multiaddr: endpoint.network_address.clone() }
    ));
    assert_eq!(looked_up(&manager, &keys), [false, false, false]);

    // At heartbeat 4 both hubs are due. A new connection looks up only the connected hub's own
    // key, and the heartbeat then looks up only the other hub.
    manager.events.clear();
    tokio::time::advance(period).await;
    assert!(manager.register_peer_connection(
        &other_id,
        ConnectionType::IncomingConnection { multiaddr: other_endpoint.network_address.clone() }
    ));
    assert_eq!(looked_up(&manager, &keys), [false, true, false]);
    manager.events.clear();
    assert!(manager.heartbeat_ready(&mut context));
    assert_eq!(looked_up(&manager, &keys), [true, false, false]);

    // The delay doubled to eight periods: heartbeats 5 to 7 are quiet, heartbeat 8 looks up both.
    manager.events.clear();
    tokio::time::advance(period.saturating_mul(3)).await;
    assert!(manager.heartbeat_ready(&mut context));
    assert_eq!(looked_up(&manager, &keys), [false, false, false]);
    advance_heartbeat(&mut manager, &mut context).await;
    assert_eq!(looked_up(&manager, &keys), [true, true, false]);

    // A resolved record stops lookups for that hub and resets its delay.
    manager.add_discovered_peer(
        hub,
        NetworkInfo {
            pubkey: endpoint.network_key,
            multiaddrs: vec![endpoint.network_address],
            timestamp: now(),
            rpc: None,
        },
    );
    advance_heartbeat(&mut manager, &mut context).await;
    assert_eq!(looked_up(&manager, &keys), [false, false, false]);
    assert_eq!(manager.trusted_dials.get(&hub).map(|dial| dial.lookup_backoff), Some(period));
    assert!(manager.trusted_dials.values().all(|dial| dial.lookup_backoff <= TRUSTED_LOOKUP_MAX));
    Ok(())
}

/// Exercise status-only recovery through the manager, including its independent ban cache.
async fn assert_trusted_hub_status_only_ban_recovers(duration: Duration) -> eyre::Result<()> {
    let mut config = NetworkConfig::default();
    config.peer_config_mut().excess_peers_reconnection_timeout = duration;
    let mut manager = create_test_peer_manager(Some(config));
    let (bls, endpoint) = configured_hub(5);
    let id: PeerId = endpoint.network_key.clone().into();
    manager.add_trusted_peers([(bls, endpoint.clone())].into_iter().collect());
    assert_eq!(manager.peer_score(&id), Some(ScoreConfig::default().default_score));
    manager.dial_requests.clear();
    assert!(manager.register_peer_connection(
        &id,
        ConnectionType::IncomingConnection { multiaddr: endpoint.network_address }
    ));
    (0..4).for_each(|_| manager.process_penalty(id, Penalty::Medium));
    assert!(manager
        .events
        .iter()
        .any(|event| { matches!(event, PeerEvent::DisconnectPeer(peer_id) if *peer_id == id) }));
    manager.register_disconnected(&id);
    assert!(manager
        .peers
        .get_peer(&id)
        .is_some_and(|peer| matches!(peer.connection_status(), ConnectionStatus::Banned { .. })));
    assert!(manager.temporarily_banned.contains(&id));
    manager.retry_trusted_peers();
    assert!(manager.dial_requests.is_empty());

    // Tokio drives retry scheduling, but both ban records use std::time::Instant. Model cache
    // expiry with an empty cache and age the status explicitly, without a wall-clock sleep.
    // Cache expiry itself is covered by its injected-clock tests in cache_peers.rs.
    tokio::time::advance(duration + manager.heartbeat.period()).await;
    manager.temporarily_banned =
        BannedPeerCache::new(duration, manager.config.max_temporarily_banned_peers);
    let expired = std::time::Instant::now()
        .checked_sub(duration)
        .ok_or_else(|| eyre::eyre!("ban duration exceeds monotonic clock range"))?;
    manager
        .peers
        .get_peer_mut(&id)
        .ok_or_else(|| eyre::eyre!("missing hub"))?
        .set_connection_status(ConnectionStatus::Banned { instant: expired });
    manager.events.clear();
    manager.heartbeat();
    assert!(manager.peers.get_peer(&id).is_some_and(|peer| matches!(
        peer.connection_status(),
        ConnectionStatus::Disconnected { .. }
    )));
    assert!(!manager.peer_banned(&id));
    assert!(manager
        .events
        .iter()
        .any(|event| { matches!(event, PeerEvent::Unbanned(peer_id) if *peer_id == id) }));
    manager.retry_trusted_peers();
    assert!(manager.dial_requests.iter().any(|request| request.peer_id == id));
    Ok(())
}

/// Four Medium penalties must not permanently strand a configured, non-committee hub.
#[tokio::test(start_paused = true)]
async fn trusted_hub_status_only_ban_recovers() -> eyre::Result<()> {
    assert_trusted_hub_status_only_ban_recovers(
        tn_config::PeerConfig::default().excess_peers_reconnection_timeout,
    )
    .await
}

/// The manager passes its configured timeout through to status recovery.
#[tokio::test(start_paused = true)]
async fn trusted_hub_status_only_ban_recovers_with_custom_timeout() -> eyre::Result<()> {
    assert_trusted_hub_status_only_ban_recovers(Duration::from_secs(17)).await
}

/// A hub outside the committee keeps its protocol ban across rotation and reinstall, and
/// committee admission forgives it because committee members are exempt for now.
#[tokio::test(start_paused = true)]
async fn trusted_hub_protocol_ban_survives_rotation_and_reinstallation() -> eyre::Result<()> {
    let mut manager = create_test_peer_manager(None);
    manager.peers = AllPeers::new(Duration::from_secs(5), 0, 0, Arc::new(ScoreConfig::default()));
    let (bls, endpoint) = configured_hub(3);
    let id: PeerId = endpoint.network_key.clone().into();
    let hubs = [(bls, endpoint.clone())].into_iter().collect::<std::collections::BTreeMap<_, _>>();
    manager.add_trusted_peers(hubs.clone());
    manager.dial_requests.clear();
    assert!(manager.register_peer_connection(
        &id,
        ConnectionType::IncomingConnection { multiaddr: endpoint.network_address }
    ));
    let before = manager.peer_score(&id);
    manager.process_penalty(id, Penalty::Load(crate::LoadPenalty::KademliaFlood));
    assert_eq!(manager.peer_score(&id), before);
    manager.process_penalty(id, Penalty::Fatal);
    manager.register_disconnected(&id);
    manager.update_committees(HashSet::new(), HashSet::from([configured_hub(4).0]), HashSet::new());
    manager.add_trusted_peers(hubs);
    tokio::time::advance(TRUSTED_RETRY_MAX).await;
    manager.retry_trusted_peers();
    assert!(manager.dial_requests.is_empty());
    assert!(manager
        .peers
        .get_peer(&id)
        .is_some_and(|peer| matches!(peer.connection_status(), ConnectionStatus::Banned { .. })));
    manager.update_committees(HashSet::new(), HashSet::from([bls]), HashSet::new());
    assert!(!manager.peer_banned(&id), "committee admission forgives a committee member");
    Ok(())
}

/// Committee members in every tracked slot stay unscored and unbanned under repeated penalties.
#[tokio::test]
async fn committee_members_are_exempt_from_all_penalties() -> eyre::Result<()> {
    (0..3u8).try_for_each(|slot| -> eyre::Result<()> {
        let mut manager = create_test_peer_manager(None);
        let (bls, endpoint) = configured_hub(20 + slot);
        let id: PeerId = endpoint.network_key.clone().into();
        let info = NetworkInfo {
            pubkey: endpoint.network_key.clone(),
            multiaddrs: vec![endpoint.network_address.clone()],
            timestamp: now(),
            rpc: None,
        };
        manager.peers.upsert_peer(bls, info.pubkey.clone(), info.multiaddrs.clone());
        manager.cache_known_peer(bls, info);
        let [previous, current, next] =
            [0u8, 1, 2]
                .map(|index| if index == slot { HashSet::from([bls]) } else { HashSet::new() });
        manager.update_committees(previous, current, next);
        assert!(manager.register_peer_connection(
            &id,
            ConnectionType::IncomingConnection { multiaddr: endpoint.network_address }
        ));
        let before = manager.peer_score(&id);
        manager.process_penalty(id, Penalty::Fatal);
        (0..20).for_each(|_| manager.process_penalty(id, Penalty::Medium));
        assert_eq!(manager.peer_score(&id), before, "slot {slot}: score unchanged");
        assert!(!manager.peer_banned(&id), "slot {slot}: never banned");
        manager.register_disconnected(&id);
        assert!(
            manager.peers.get_peer(&id).is_some_and(|peer| !matches!(
                peer.connection_status(),
                ConnectionStatus::Banned { .. }
            )),
            "slot {slot}: not banned after disconnect"
        );
        Ok(())
    })
}

/// Convert a configured dial hint into the peer manager's record format.
fn launch_peer_info(peer: &tn_types::P2pNode) -> NetworkInfo {
    NetworkInfo {
        pubkey: peer.network_key.clone(),
        multiaddrs: vec![peer.network_address.clone()],
        timestamp: now(),
        rpc: peer.rpc.clone(),
    }
}

/// Seeding preserves unrelated bootstrap/trusted peers and survives committee rotation.
#[tokio::test]
async fn committee_seeding_unions_bootstrap_and_trusted_peers() -> eyre::Result<()> {
    let peers = tn_types::test_utils::bootstrap_servers_fixture();
    let mut entries = peers.into_iter();
    let (seed_key, seed) = entries.next().ok_or_else(|| eyre::eyre!("missing seed"))?;
    let (bootstrap_key, bootstrap) =
        entries.next().ok_or_else(|| eyre::eyre!("missing bootstrap"))?;
    let (trusted_key, trusted) =
        entries.next().ok_or_else(|| eyre::eyre!("missing trusted peer"))?;
    let mut manager = create_test_peer_manager(None);
    manager.add_bootstrap_peer(bootstrap_key, launch_peer_info(&bootstrap.primary));
    let (reply, _receiver) = tokio::sync::oneshot::channel();
    manager.add_trusted_peer_and_dial(trusted_key, launch_peer_info(&trusted.primary), reply);
    // Matching duplicate bootstrap hints deterministically use the launch address.
    let mut old_info = launch_peer_info(&seed.primary);
    old_info.multiaddrs = vec!["/ip4/127.0.0.1/udp/1/quic-v1".parse()?];
    manager.add_bootstrap_peer(seed_key, old_info);
    manager.seed_committee_peers(BTreeMap::from([(seed_key, seed.primary.clone())]))?;
    manager.seed_committee_peers(BTreeMap::from([(seed_key, seed.primary.clone())]))?;
    manager.update_committees(HashSet::new(), HashSet::from([seed_key]), HashSet::new());
    manager.update_committees(HashSet::new(), HashSet::new(), HashSet::new());
    assert_eq!(manager.known_peers.len(), 3);
    assert_eq!(
        manager.known_peers.get(&seed_key).map(|info| &info.multiaddrs),
        Some(&vec![seed.primary.network_address])
    );
    assert_eq!(
        manager.known_peers.get(&bootstrap_key).map(|info| &info.pubkey),
        Some(&bootstrap.primary.network_key)
    );
    assert_eq!(
        manager.known_peers.get(&trusted_key).map(|info| &info.pubkey),
        Some(&trusted.primary.network_key)
    );
    Ok(())
}

/// A configured stub that contradicts the inventory rejects the whole seed batch.
#[tokio::test]
async fn committee_seeding_rejects_conflicting_configured_stub_atomically() -> eyre::Result<()> {
    let peers = tn_types::test_utils::bootstrap_servers_fixture();
    let (key, peer) = peers.iter().next().ok_or_else(|| eyre::eyre!("missing seed"))?;
    let other = peers.values().nth(1).ok_or_else(|| eyre::eyre!("missing other peer"))?;
    let mut manager = create_test_peer_manager(None);
    manager.add_bootstrap_peer(*key, launch_peer_info(&other.primary));
    let inventory = peers.iter().map(|(key, peer)| (*key, peer.primary.clone())).collect();
    assert!(manager.seed_committee_peers(inventory).is_err());
    assert_eq!(manager.known_peers.len(), 1);
    assert!(manager.committee_peers.is_empty());
    assert_eq!(
        manager.known_peers.get(key).map(|info| &info.pubkey),
        Some(&other.primary.network_key)
    );
    assert_ne!(peer.primary.network_key, other.primary.network_key);
    Ok(())
}

/// A restored record under a key outside the inventory cannot stop seeding.
#[tokio::test]
async fn committee_seeding_drops_planted_restored_record() -> eyre::Result<()> {
    let peers = tn_types::test_utils::bootstrap_servers_fixture();
    let (key, peer) = peers.iter().next().ok_or_else(|| eyre::eyre!("missing seed"))?;
    let (outside_key, _) = peers.iter().nth(1).ok_or_else(|| eyre::eyre!("missing other peer"))?;
    let mut manager = create_test_peer_manager(None);
    // the persisted kad store is peer-fillable: a row can bind any key to a seeded network key
    manager.add_restored_peer(*outside_key, launch_peer_info(&peer.primary));
    manager.seed_committee_peers(BTreeMap::from([(*key, peer.primary.clone())]))?;
    assert!(!manager.known_peers.contains_key(outside_key));
    assert_eq!(
        manager.known_peers.get(key).map(|info| &info.pubkey),
        Some(&peer.primary.network_key)
    );
    assert_eq!(
        manager.peers.bls_for_peer(&PeerId::from(peer.primary.network_key.clone())),
        Some(*key),
    );
    Ok(())
}

/// A stale restored record under an inventory key gives way to the launch bindings.
#[tokio::test]
async fn committee_seeding_replaces_stale_restored_record() -> eyre::Result<()> {
    let peers = tn_types::test_utils::bootstrap_servers_fixture();
    let (key, peer) = peers.iter().next().ok_or_else(|| eyre::eyre!("missing seed"))?;
    let (other_key, other) =
        peers.iter().nth(1).ok_or_else(|| eyre::eyre!("missing other peer"))?;
    let mut manager = create_test_peer_manager(None);
    manager.add_restored_peer(*key, launch_peer_info(&other.primary));
    let inventory = peers.iter().map(|(key, peer)| (*key, peer.primary.clone())).collect();
    manager.seed_committee_peers(inventory)?;
    assert_eq!(manager.known_peers.len(), peers.len());
    assert_eq!(
        manager.known_peers.get(key).map(|info| &info.pubkey),
        Some(&peer.primary.network_key)
    );
    assert_eq!(
        manager.known_peers.get(other_key).map(|info| &info.pubkey),
        Some(&other.primary.network_key)
    );
    assert_eq!(
        manager.peers.bls_for_peer(&PeerId::from(other.primary.network_key.clone())),
        Some(*other_key),
    );
    Ok(())
}

/// Seeding preserves a restored record's signed metadata and rejects older relayed records.
#[tokio::test]
async fn committee_seeding_keeps_matching_restored_record() -> eyre::Result<()> {
    let peers = tn_types::test_utils::bootstrap_servers_fixture();
    let (key, peer) = peers.iter().next().ok_or_else(|| eyre::eyre!("missing seed"))?;
    let mut manager = create_test_peer_manager(None);
    let mut restored = launch_peer_info(&peer.primary);
    restored.multiaddrs = vec!["/ip4/127.0.0.1/udp/1/quic-v1".parse()?];
    restored.timestamp = 1_000;
    let rpc = RpcInfo {
        http: "https://validator.example.com:8545/".parse()?,
        ws: Some("wss://validator.example.com:8546/".parse()?),
    };
    restored.rpc = Some(rpc.clone());
    let signed = restored.timestamp;
    manager.add_restored_peer(*key, restored);
    manager.seed_committee_peers(BTreeMap::from([(*key, peer.primary.clone())]))?;
    let cached = manager.known_peers.get(key).ok_or_else(|| eyre::eyre!("missing record"))?;
    assert_eq!(cached.timestamp, signed);
    assert_eq!(cached.rpc.as_ref(), Some(&rpc));
    assert_eq!(cached.multiaddrs, vec![peer.primary.network_address.clone()]);
    assert!(!manager.stub_records.contains(key));
    assert!(manager.pinned_peers.contains(key));
    let mut stale = cached.clone();
    stale.timestamp = signed.saturating_sub(1);
    stale.rpc = None;
    manager.add_self_advertised_peer(PeerId::random(), *key, stale);
    let cached = manager.known_peers.get(key).ok_or_else(|| eyre::eyre!("missing record"))?;
    assert_eq!(cached.timestamp, signed);
    assert_eq!(cached.rpc.as_ref(), Some(&rpc));
    Ok(())
}

/// Discovery cannot silently re-key or move a seeded launch validator.
#[tokio::test]
async fn committee_seeding_keeps_identity_and_address_fixed() -> eyre::Result<()> {
    let peers = tn_types::test_utils::bootstrap_servers_fixture();
    let (key, peer) = peers.iter().next().ok_or_else(|| eyre::eyre!("missing seed"))?;
    let (other_key, other) =
        peers.iter().nth(1).ok_or_else(|| eyre::eyre!("missing other peer"))?;
    let mut manager = create_test_peer_manager(None);
    manager.seed_committee_peers(BTreeMap::from([(*key, peer.primary.clone())]))?;
    let mut changed_seed = peer.primary.clone();
    changed_seed.network_address = "/ip4/127.0.0.1/udp/1/quic-v1".parse()?;
    assert!(manager.seed_committee_peers(BTreeMap::from([(*key, changed_seed)])).is_err());
    let (reply, receiver) = oneshot::channel();
    manager.add_trusted_peer_and_dial(*key, launch_peer_info(&other.primary), reply);
    assert!(receiver.await?.is_err());
    manager.cache_known_peer(*key, launch_peer_info(&other.primary));
    manager.cache_known_peer(*other_key, launch_peer_info(&peer.primary));
    manager.add_self_advertised_peer(
        PeerId::from(peer.primary.network_key.clone()),
        *other_key,
        launch_peer_info(&peer.primary),
    );
    assert!(!manager.known_peers.contains_key(other_key));
    assert_eq!(
        manager.peers.bls_for_peer(&PeerId::from(peer.primary.network_key.clone())),
        Some(*key),
    );
    let mut moved = launch_peer_info(&peer.primary);
    moved.multiaddrs = vec!["/ip4/127.0.0.1/udp/1/quic-v1".parse()?];
    manager.cache_known_peer(*key, moved);
    assert_eq!(
        manager.known_peers.get(key).map(|info| &info.pubkey),
        Some(&peer.primary.network_key)
    );
    assert_eq!(
        manager.known_peers.get(key).map(|info| &info.multiaddrs),
        Some(&vec![peer.primary.network_address.clone()])
    );
    Ok(())
}

/// Register a member of the current committee and give back its transport peer id.
fn current_committee_peer(manager: &mut PeerManager, seed: u8) -> PeerId {
    let (bls, endpoint) = configured_hub(seed);
    let info = NetworkInfo {
        pubkey: endpoint.network_key.clone(),
        multiaddrs: vec![endpoint.network_address.clone()],
        timestamp: now(),
        rpc: None,
    };
    manager.peers.upsert_peer(bls, info.pubkey.clone(), info.multiaddrs.clone());
    manager.cache_known_peer(bls, info);
    manager.update_committees(HashSet::new(), HashSet::from([bls]), HashSet::new());
    endpoint.network_key.into()
}

/// Offer an established inbound connection to the peer manager, as the swarm does.
fn offer_inbound(
    manager: &mut PeerManager,
    connection: usize,
    peer: PeerId,
) -> Result<(), ConnectionDenied> {
    let addr = create_multiaddr(None);
    manager
        .handle_established_inbound_connection(
            ConnectionId::new_unchecked(connection),
            peer,
            &addr,
            &addr,
        )
        .map(|_| ())
}

/// Whether a refusal carries the given public connection share denial.
fn is_public_share_denial(denial: &ConnectionDenied, expected: PublicShareExceeded) -> bool {
    denial
        .downcast_ref::<PeerAdmissionDenied>()
        .is_some_and(|cause| *cause == PeerAdmissionDenied::PublicShare(expected))
}

/// A full public connection share still admits a privileged peer, and refuses a third public
/// peer with the public share denial.
#[tokio::test]
async fn public_share_full_still_admits_a_privileged_peer() {
    let mut manager = create_test_peer_manager(None);
    manager.configure_public_share(PublicConnectionShare::of(3, 8));
    let committee = current_committee_peer(&mut manager, 40);
    assert!(manager.peer_is_privileged(&committee), "the committee peer is privileged");
    let (first, second, third) = (PeerId::random(), PeerId::random(), PeerId::random());
    assert!(offer_inbound(&mut manager, 1, first).is_ok());
    assert!(offer_inbound(&mut manager, 2, second).is_ok());
    assert!(offer_inbound(&mut manager, 3, committee).is_ok(), "reserve admits committee");
    let denial = offer_inbound(&mut manager, 4, third).err();
    assert!(
        denial.is_some_and(|denial| is_public_share_denial(&denial, PublicShareExceeded::Share))
    );
    assert_eq!(manager.public_share.held(), 2);
}

/// Closing one connection of a public peer frees its slot even when the peer keeps another
/// connection, so the refused public peer is admitted next.
#[tokio::test]
async fn closing_a_public_connection_frees_its_slot() {
    let mut manager = create_test_peer_manager(None);
    manager.configure_public_share(PublicConnectionShare::of(3, 8));
    let (holder, refused) = (PeerId::random(), PeerId::random());
    assert!(offer_inbound(&mut manager, 1, holder).is_ok());
    assert!(offer_inbound(&mut manager, 2, holder).is_ok());
    let denial = offer_inbound(&mut manager, 3, refused).err();
    assert!(
        denial.is_some_and(|denial| is_public_share_denial(&denial, PublicShareExceeded::Share))
    );
    let addr = create_multiaddr(None);
    manager.on_swarm_event(FromSwarm::ConnectionClosed(ConnectionClosed {
        peer_id: holder,
        connection_id: ConnectionId::new_unchecked(1),
        endpoint: &ConnectedPoint::Listener { local_addr: addr.clone(), send_back_addr: addr },
        cause: None,
        remaining_established: 1,
    }));
    assert_eq!(manager.public_share.held_by(&holder), 1);
    assert!(offer_inbound(&mut manager, 4, refused).is_ok(), "the freed slot admits the peer");
}

/// Establish an inbound connection as the swarm does: the admission hook, then the event.
fn establish_inbound(manager: &mut PeerManager, connection: usize, peer: PeerId) {
    let addr = create_multiaddr(None);
    assert!(offer_inbound(manager, connection, peer).is_ok());
    manager.on_swarm_event(FromSwarm::ConnectionEstablished(
        libp2p::swarm::behaviour::ConnectionEstablished {
            peer_id: peer,
            connection_id: ConnectionId::new_unchecked(connection),
            endpoint: &ConnectedPoint::Listener { local_addr: addr.clone(), send_back_addr: addr },
            failed_addresses: &[],
            other_established: 0,
        },
    ));
}

/// Close the last connection of `peer` as the swarm does.
fn close_last_connection(manager: &mut PeerManager, connection: usize, peer: PeerId) {
    let addr = create_multiaddr(None);
    manager.on_swarm_event(FromSwarm::ConnectionClosed(ConnectionClosed {
        peer_id: peer,
        connection_id: ConnectionId::new_unchecked(connection),
        endpoint: &ConnectedPoint::Listener { local_addr: addr.clone(), send_back_addr: addr },
        cause: None,
        remaining_established: 0,
    }));
}

/// When a public peer's key is self-advertised from a second network key, the connection of the
/// first peer id is closed, without a ban, and its close is tracked (issue #1924).
#[tokio::test]
async fn test_record_move_disconnects_the_previous_peer_id() {
    let mut manager = create_test_peer_manager(None);
    manager.configure_public_share(PublicConnectionShare::of(10, 8));
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([27; 32])).public();
    let first = random_network_info();
    let first_id: PeerId = first.pubkey.clone().into();
    establish_inbound(&mut manager, 1, first_id);
    manager.add_self_advertised_peer(first_id, bls, first);
    let second = random_network_info();
    let second_id: PeerId = second.pubkey.clone().into();
    establish_inbound(&mut manager, 2, second_id);
    collect_all_events(&mut manager);

    manager.add_self_advertised_peer(second_id, bls, second);

    assert_eq!(manager.peer_to_bls(&second_id), Some(bls), "the key moved to the second id");
    assert_eq!(manager.peer_to_bls(&first_id), None);
    let events = collect_all_events(&mut manager);
    assert!(
        matches!(events.as_slice(), [PeerEvent::DisconnectPeer(id)] if *id == first_id),
        "only the first id is disconnected: {events:?}"
    );
    let peer = manager.peers.get_peer(&first_id).expect("the first id keeps a record");
    assert_matches!(peer.connection_status(), ConnectionStatus::Disconnecting { banned: false });
    assert!(!manager.peer_banned(&first_id), "the move is not misbehavior");
    assert!(manager.is_connected(&second_id));

    close_last_connection(&mut manager, 1, first_id);

    let events = collect_all_events(&mut manager);
    assert!(
        events
            .iter()
            .any(|event| matches!(event, PeerEvent::PeerDisconnected(id) if *id == first_id)),
        "the close of the first id reaches the application: {events:?}"
    );
    assert_eq!(manager.public_share.held_by(&first_id), 0);
    assert_eq!(manager.public_share.held(), 1, "the second id keeps its slot");
}

/// A committee member's record moved by a newer cached record closes the previous peer id's
/// connection too (issue #1924).
#[tokio::test]
async fn test_committee_record_move_disconnects_the_previous_peer_id() {
    let mut manager = create_test_peer_manager(None);
    let (bls, endpoint) = configured_hub(28);
    let first = NetworkInfo {
        pubkey: endpoint.network_key.clone(),
        multiaddrs: vec![endpoint.network_address],
        timestamp: now(),
        rpc: None,
    };
    let first_id: PeerId = first.pubkey.clone().into();
    manager.cache_known_peer(bls, first);
    manager.update_committees(HashSet::new(), HashSet::from([bls]), HashSet::new());
    establish_inbound(&mut manager, 1, first_id);
    collect_all_events(&mut manager);

    let mut second = random_network_info();
    second.timestamp = now() + 1;
    let second_id: PeerId = second.pubkey.clone().into();
    manager.cache_known_peer(bls, second);

    assert_eq!(manager.peer_to_bls(&second_id), Some(bls), "the key moved to the second id");
    let events = collect_all_events(&mut manager);
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, PeerEvent::DisconnectPeer(id) if *id == first_id))
            .count(),
        1,
        "the first id is disconnected once: {events:?}"
    );
}

fn create_test_peer_manager(network_config: Option<NetworkConfig>) -> PeerManager {
    let network_config = network_config.unwrap_or_default();
    let all_nodes =
        CommitteeFixture::builder(MemDatabase::default).with_network_config(network_config).build();
    let mut authorities = all_nodes.authorities();
    let authority_1 = authorities.next().expect("first authority");
    let config = authority_1.consensus_config();
    PeerManager::new(
        PeerId::random(),
        config.network_config().peer_config(),
        crate::metrics::PeerManagerMetrics::new_for(&crate::types::NetworkType::Primary),
    )
}

/// Helper function to extract events of a certain type
fn extract_events<'a>(
    events: &'a [PeerEvent],
    event_type: fn(&'a PeerEvent) -> bool,
) -> Vec<&'a PeerEvent> {
    events.iter().filter(|e| event_type(e)).collect()
}

/// Helper to get all events from the peer manager
fn collect_all_events(peer_manager: &mut PeerManager) -> Vec<PeerEvent> {
    let mut events = Vec::new();
    while let Some(event) = peer_manager.poll_events() {
        events.push(event);
    }
    events
}

/// Register a peer connection and return its PeerId
fn register_peer(peer_manager: &mut PeerManager, multiaddr: Option<Multiaddr>) -> PeerId {
    let peer_id = PeerId::random();
    let multiaddr = multiaddr.unwrap_or_else(|| create_multiaddr(None));
    let connection = ConnectionType::IncomingConnection { multiaddr };
    assert!(peer_manager.register_peer_connection(&peer_id, connection));
    peer_id
}

#[tokio::test]
async fn test_register_disconnected_basic() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = PeerId::random();
    let multiaddr = create_multiaddr(None);

    // register connection
    let connection = ConnectionType::IncomingConnection { multiaddr };
    assert!(peer_manager.register_peer_connection(&peer_id, connection));

    // register disconnection
    peer_manager.register_disconnected(&peer_id);

    // assert peer is no longer connected
    assert!(!peer_manager.is_connected(&peer_id));

    // assert no events from disconnect without ban
    assert!(peer_manager.poll_events().is_none());
}

#[tokio::test]
async fn test_register_disconnected_with_banned_peer() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = PeerId::random();
    let multiaddr = create_multiaddr(None);

    // register connection
    let connection = ConnectionType::IncomingConnection { multiaddr };
    assert!(peer_manager.register_peer_connection(&peer_id, connection));

    // Apply a severe penalty to trigger ban
    peer_manager.process_penalty(peer_id, Penalty::Fatal);

    // clear events from reported penalty
    let mut disconnect_events = Vec::new();
    while let Some(event) = peer_manager.poll_events() {
        disconnect_events.push(event);
    }

    // assert peer is set for disconnect
    let disconnect_event =
        extract_events(&disconnect_events, |e| matches!(e, PeerEvent::DisconnectPeer(_))).len();
    assert!(disconnect_event == 1, "Expect one disconnect event");
    assert_matches!(
        disconnect_events.first().unwrap(),
        PeerEvent::DisconnectPeer(id) if *id == peer_id
    );

    // register disconnection
    peer_manager.register_disconnected(&peer_id);

    // There should be no additional ban events since the peer is already banned
    let mut banned_events = Vec::new();
    while let Some(event) = peer_manager.poll_events() {
        banned_events.push(event);
    }

    let banned_event = extract_events(&banned_events, |e| matches!(e, PeerEvent::Banned(_))).len();
    assert!(banned_event == 1, "Expect one banned event");
    assert_matches!(
        banned_events.first().unwrap(),
        PeerEvent::Banned(id) if *id == peer_id
    );

    // assert peer is still banned after disconnection
    assert!(peer_manager.peer_banned(&peer_id), "Peer should remain banned after disconnection");
}

/// Trusted peers bypass load penalties but remain eligible for protocol bans.
#[tokio::test]
async fn test_add_trusted_peer() -> eyre::Result<()> {
    let config = ScoreConfig::default();
    let mut peer_manager = create_test_peer_manager(None);
    let keys = KeyConfig::new_with_testing_key(BlsKeypair::generate(&mut StdRng::from_os_rng()));
    let peer_bls = keys.primary_public_key();
    let peer_netkey = keys.primary_network_public_key();
    let peer_id: PeerId = peer_netkey.clone().into();
    let multiaddr = create_multiaddr(None);

    // Create a oneshot channel to simulate the reply channel
    let (sender, _receiver) = oneshot::channel();

    // Add trusted peer
    peer_manager.add_trusted_peer_and_dial(
        peer_bls,
        NetworkInfo {
            pubkey: peer_netkey,
            multiaddrs: vec![multiaddr.clone()],
            timestamp: now(),
            rpc: None,
        },
        sender,
    );

    let score =
        peer_manager.peer_score(&peer_id).ok_or_else(|| eyre::eyre!("missing trusted score"))?;
    assert_eq!(score, config.max_score);

    // Verify a dial request was created
    let dial_request =
        peer_manager.next_dial_request().ok_or_else(|| eyre::eyre!("missing trusted dial"))?;
    assert_eq!(dial_request.peer_id, peer_id);
    assert_eq!(dial_request.multiaddrs, vec![multiaddr]);

    // Load penalties do not affect a trusted peer's score or ban status.
    peer_manager.process_penalty(peer_id, Penalty::Load(LoadPenalty::Timeout));
    assert!(!peer_manager.peer_banned(&peer_id));
    assert_eq!(peer_manager.peer_score(&peer_id), Some(config.max_score));

    // Protocol violations can still ban a trusted peer.
    peer_manager.process_penalty(peer_id, Penalty::Fatal);
    assert!(peer_manager.peer_banned(&peer_id));
    Ok(())
}

#[tokio::test]
async fn test_dial_peer_success() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = PeerId::random();
    let multiaddr = create_multiaddr(None);

    // Create a oneshot channel to simulate the reply channel
    let (sender, receiver) = oneshot::channel();

    // Dial peer
    peer_manager.dial_peer(peer_id, vec![multiaddr.clone()], Some(sender));

    // Verify a dial request was created
    let dial_request = peer_manager.next_dial_request();
    assert!(dial_request.is_some());
    let request = dial_request.unwrap();
    assert_eq!(request.peer_id, peer_id);
    assert_eq!(request.multiaddrs, vec![multiaddr.clone()]);

    // Register the dial attempt
    peer_manager.register_dial_attempt(peer_id, request.reply);

    // update connection status to trigger dial result
    assert!(peer_manager
        .register_peer_connection(&peer_id, ConnectionType::IncomingConnection { multiaddr }));

    let result = timeout(Duration::from_millis(500), receiver).await.unwrap().unwrap();
    assert!(result.is_ok());
}

#[tokio::test]
async fn test_dial_peer_already_dialing_error() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = PeerId::random();
    let multiaddr = create_multiaddr(None);

    // Create a oneshot channel to simulate the reply channel
    let (sender, _receiver) = oneshot::channel();

    // Dial peer for the first time
    peer_manager.dial_peer(peer_id, vec![multiaddr.clone()], Some(sender));

    // Verify a dial request was created
    let dial_request = peer_manager.next_dial_request().unwrap();

    // Register the dial attempt
    peer_manager.register_dial_attempt(peer_id, dial_request.reply);

    // Create another oneshot channel
    let (sender2, receiver2) = oneshot::channel();

    // Try to dial the same peer again
    peer_manager.dial_peer(peer_id, vec![multiaddr.clone()], Some(sender2));

    // Verify no new dial request was created (since we already dialing)
    assert!(peer_manager.next_dial_request().is_none());

    // Verify the error from the oneshot channel
    let result = timeout(Duration::from_millis(500), receiver2).await.unwrap().unwrap();
    assert!(result.is_err());
}

#[tokio::test]
async fn test_dial_peer_already_connected() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = PeerId::random();
    let multiaddr = create_multiaddr(None);

    // Register a connected peer
    let connection = ConnectionType::IncomingConnection { multiaddr: multiaddr.clone() };
    assert!(peer_manager.register_peer_connection(&peer_id, connection));
    assert!(peer_manager.is_connected(&peer_id));

    // Create a oneshot channel
    let (sender, receiver) = oneshot::channel();

    // Try to dial the already connected peer
    peer_manager.dial_peer(peer_id, vec![multiaddr.clone()], Some(sender));

    // Verify no dial request was created
    assert!(peer_manager.next_dial_request().is_none());

    // Verify the error from the oneshot channel
    let result = timeout(Duration::from_millis(500), receiver).await;
    let channel_result = result.unwrap().unwrap();
    assert!(channel_result.is_err()); // Dial should have failed with an error
}

// Regression for #745: a dial failure must surface the *real* `DialError` to the
// caller, not the hardcoded "dial attempt timedout" string. Pre-fix, `on_dial_failure`
// -> `register_disconnected` consumed the reply channel with the timeout literal before
// the genuine cause could be delivered, so every distinct failure (wrong key, refused,
// firewall, timeout) looked identical to an operator onboarding a validator.
#[tokio::test]
async fn test_dial_failure_surfaces_real_error() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = PeerId::random();

    // register an in-flight dial so a reply channel is pending
    let (sender, receiver) = oneshot::channel();
    peer_manager.register_dial_attempt(peer_id, Some(sender));

    // a concrete, non-timeout failure cause
    let error = DialError::Aborted;
    let expected = NetworkError::from(&error).to_string();
    peer_manager.on_dial_failure(Some(peer_id), &error);

    let result = timeout(Duration::from_millis(500), receiver).await.unwrap().unwrap();
    let err = result.expect_err("dial failure must report an error");
    assert_eq!(
        err.to_string(),
        expected,
        "the real DialError must reach the caller, not a hardcoded cause"
    );

    // and specifically not the old hardcoded timeout literal
    let old_timeout = NetworkError::Dial("dial attempt timedout".to_string()).to_string();
    assert_ne!(
        err.to_string(),
        old_timeout,
        "regression: the real dial error was erased by the hardcoded timeout string"
    );
}

/// A burst of requests from a peer with no BLS key costs it one Mild penalty, however many arrive
/// before its record does. Each further charge needs another interval.
#[tokio::test(start_paused = true)]
async fn test_unidentified_requests_are_charged_once_per_interval() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer = register_peer(&mut peer_manager, None);
    let before = peer_manager.peer_score(&peer).expect("peer tracked");

    (0..100).for_each(|_| peer_manager.penalize_unidentified_request(peer));
    assert_eq!(peer_manager.peer_score(&peer), Some(before - 1.0), "one Mild penalty");
    assert!(peer_manager.is_connected(&peer), "a burst does not disconnect the peer");

    // one peer's charge does not cover for another
    let other = register_peer(&mut peer_manager, None);
    peer_manager.penalize_unidentified_request(other);
    assert_eq!(peer_manager.peer_score(&other), Some(before - 1.0), "each peer pays for itself");

    tokio::time::advance(UNIDENTIFIED_CHARGE_INTERVAL - Duration::from_millis(1)).await;
    peer_manager.penalize_unidentified_request(peer);
    assert_eq!(peer_manager.peer_score(&peer), Some(before - 1.0), "still the same interval");

    tokio::time::advance(Duration::from_millis(1)).await;
    (0..100).for_each(|_| peer_manager.penalize_unidentified_request(peer));
    assert_eq!(peer_manager.peer_score(&peer), Some(before - 2.0), "one more in the next");
}

/// A peer that keeps sending without ever identifying itself is disconnected.
///
/// The paused clock does not drive the score's decay, so the second half checks that decay at the
/// default scores cannot hold the score above the threshold for good. It would if the charges
/// were as far apart as the default heartbeats.
#[tokio::test(start_paused = true)]
async fn test_unidentified_charges_add_up_to_a_disconnect() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer = register_peer(&mut peer_manager, None);
    let disconnected = |manager: &PeerManager| {
        manager
            .events
            .iter()
            .any(|event| matches!(event, PeerEvent::DisconnectPeer(id) if *id == peer))
    };
    let score = ScoreConfig::default();
    let charges = (score.default_score - score.min_score_before_disconnect) as usize;
    for charge in 1..=charges {
        assert!(!disconnected(&peer_manager), "disconnected before charge {charge}");
        peer_manager.penalize_unidentified_request(peer);
        tokio::time::advance(UNIDENTIFIED_CHARGE_INTERVAL).await;
    }
    assert!(disconnected(&peer_manager), "disconnected at the threshold");

    // with one Mild penalty per interval the score falls towards the fixed point of
    // `score = score * kept - 1`
    let lowest = |interval: Duration| {
        let kept = (score.halflife_decay() * interval.as_secs_f64()).exp();
        -1.0 / (1.0 - kept)
    };
    let heartbeat = Duration::from_secs(tn_config::PeerConfig::default().heartbeat_interval);
    assert!(lowest(UNIDENTIFIED_CHARGE_INTERVAL) < score.min_score_before_disconnect);
    assert!(lowest(heartbeat) > score.min_score_before_disconnect);
}

/// A peer that configuration names is bound to its key by a stub. It is not charged for requests
/// it sends while its signed record is still to come, whichever way configuration names it.
#[tokio::test(start_paused = true)]
async fn test_configured_peers_are_not_charged_for_unidentified_requests() -> eyre::Result<()> {
    type Configure = fn(&mut PeerManager, BlsPublicKey, tn_types::P2pNode) -> eyre::Result<()>;
    let kinds: [(&str, Configure); 4] = [
        ("explicit", |manager, key, node| {
            manager.add_known_peer(key, launch_peer_info(&node));
            Ok(())
        }),
        ("bootstrap", |manager, key, node| {
            manager.add_bootstrap_peer(key, launch_peer_info(&node));
            Ok(())
        }),
        ("trusted", |manager, key, node| {
            manager.add_trusted_peers(BTreeMap::from([(key, node)]));
            Ok(())
        }),
        ("committee", |manager, key, node| {
            Ok(manager.seed_committee_peers(BTreeMap::from([(key, node)]))?)
        }),
    ];
    for (seed, (kind, configure)) in (52..).zip(kinds) {
        let mut peer_manager = create_test_peer_manager(None);
        let (key, node) = configured_hub(seed);
        let peer = PeerId::from(node.network_key.clone());
        let multiaddr = node.network_address.clone();
        configure(&mut peer_manager, key, node)?;
        let connection = ConnectionType::IncomingConnection { multiaddr };
        assert!(peer_manager.register_peer_connection(&peer, connection), "{kind}");
        assert_eq!(peer_manager.peer_to_bls(&peer), None, "a {kind} stub confirms no identity");

        let before = peer_manager.peer_score(&peer).expect("configured peer tracked");
        for _ in 0..25 {
            peer_manager.penalize_unidentified_request(peer);
            tokio::time::advance(UNIDENTIFIED_CHARGE_INTERVAL).await;
        }
        assert_eq!(peer_manager.peer_score(&peer), Some(before), "a {kind} peer is not charged");
        assert!(peer_manager.is_connected(&peer), "a {kind} peer stays connected");
    }
    Ok(())
}

#[tokio::test]
async fn test_process_penalty_mild() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = register_peer(&mut peer_manager, None);

    // Apply multiple mild penalties
    for _ in 0..5 {
        peer_manager.process_penalty(peer_id, Penalty::Mild);
    }

    let config = ScoreConfig::default();
    let score_after_penalty = peer_manager.peer_score(&peer_id).unwrap();
    assert!(score_after_penalty < config.default_score);

    let events = collect_all_events(&mut peer_manager);
    assert!(events.is_empty());

    // Verify peer is not banned after mild penalties
    assert!(!peer_manager.peer_banned(&peer_id));
}

#[tokio::test]
async fn test_process_penalty_medium() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = register_peer(&mut peer_manager, None);

    // Apply medium penalties
    for _ in 0..3 {
        peer_manager.process_penalty(peer_id, Penalty::Medium);
    }

    // Apply one more medium penalty which should trigger disconnection
    peer_manager.process_penalty(peer_id, Penalty::Medium);

    // Get events
    let events = collect_all_events(&mut peer_manager);

    // There should be a disconnect event
    let disconnect_events = extract_events(&events, |e| matches!(e, PeerEvent::DisconnectPeer(_)));
    assert!(
        matches!(
            disconnect_events.first().unwrap(), PeerEvent::DisconnectPeer(id) if *id == peer_id
        ),
        "Expected disconnect event after medium penalties"
    );

    let config = ScoreConfig::default();
    let score_after_penalty = peer_manager.peer_score(&peer_id).unwrap();
    assert!(score_after_penalty <= config.min_score_before_disconnect);
}

#[tokio::test]
async fn test_process_penalty_severe() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = register_peer(&mut peer_manager, None);

    // Apply severe penalties
    peer_manager.process_penalty(peer_id, Penalty::Severe);

    // Clear events
    collect_all_events(&mut peer_manager);

    // Apply one more severe penalty which should trigger disconnection
    peer_manager.process_penalty(peer_id, Penalty::Severe);

    // Get events
    let events = collect_all_events(&mut peer_manager);

    // There should be a disconnect event
    let disconnect_events = extract_events(&events, |e| matches!(e, PeerEvent::DisconnectPeer(_)));
    assert!(
        matches!(
            disconnect_events.first().unwrap(), PeerEvent::DisconnectPeer(id) if *id == peer_id
        ),
        "Expected disconnect event after severe penalties"
    );

    let config = ScoreConfig::default();
    let score_after_penalty = peer_manager.peer_score(&peer_id).unwrap();
    assert!(score_after_penalty <= config.min_score_before_disconnect);
}

#[tokio::test]
async fn test_process_penalty_fatal() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = register_peer(&mut peer_manager, None);

    // Apply a fatal penalty
    peer_manager.process_penalty(peer_id, Penalty::Fatal);

    // Get events
    let events = collect_all_events(&mut peer_manager);

    // There should be a disconnect event
    let disconnect_events = extract_events(&events, |e| matches!(e, PeerEvent::DisconnectPeer(_)));
    assert!(
        matches!(
            disconnect_events.first().unwrap(), PeerEvent::DisconnectPeer(id) if *id == peer_id
        ),
        "Expected disconnect event after fatal penalty"
    );

    let config = ScoreConfig::default();
    let score_after_penalty = peer_manager.peer_score(&peer_id).unwrap();
    assert!(score_after_penalty <= config.min_score_before_disconnect);

    // Register disconnection
    peer_manager.register_disconnected(&peer_id);

    // Get events
    let events = collect_all_events(&mut peer_manager);

    // There should be a banned event
    let banned_events = extract_events(&events, |e| matches!(e, PeerEvent::Banned(_)));
    assert!(
        matches!(
            banned_events.first().unwrap(), PeerEvent::Banned(id) if *id == peer_id
        ),
        "Expected banned event after fatal penalty"
    );

    // Verify peer is banned
    assert!(peer_manager.peer_banned(&peer_id));
    let banned_score = peer_manager.peer_score(&peer_id).unwrap();
    assert!(banned_score <= config.min_score_before_ban);
}

#[tokio::test]
async fn test_heartbeat_maintenance() {
    // custom network config with short heartbeat interval for peer manager
    let mut network_config = NetworkConfig::default();
    network_config.peer_config_mut().score_config.score_halflife = 0.5;
    let default_score = network_config.peer_config().score_config.default_score;

    let mut peer_manager = create_test_peer_manager(Some(network_config));
    let peer_id = register_peer(&mut peer_manager, None);

    // Apply a mild penalty
    peer_manager.process_penalty(peer_id, Penalty::Mild);
    let score_after_penalty = peer_manager.peer_score(&peer_id).unwrap();
    assert!(score_after_penalty < default_score);

    // Clear events
    collect_all_events(&mut peer_manager);

    // halflife set to 0.5
    sleep(Duration::from_secs(1)).await;

    // trigger heartbeat for update
    peer_manager.heartbeat();

    // Verify the peer score increases after heartbeats (penalties decay)
    let score_after_heartbeat = peer_manager.peer_score(&peer_id).unwrap();
    assert!(score_after_heartbeat > score_after_penalty, "Score should increase after heartbeats");
}

#[tokio::test]
async fn test_temporarily_banned_peer() {
    let mut network_config = NetworkConfig::default();
    // make the temp ban very short
    let temp_ban_duration = Duration::from_millis(10);
    network_config.peer_config_mut().excess_peers_reconnection_timeout = temp_ban_duration;

    let mut peer_manager = create_test_peer_manager(Some(network_config));
    let peer_id = register_peer(&mut peer_manager, None);

    // Disconnect the peer with PX (this should temp ban the peer)
    peer_manager.disconnect_peer(peer_id, true);

    // Get events
    let events = collect_all_events(&mut peer_manager);

    // Verify there's exactly one disconnect with PX event
    let disconnect_px_events =
        extract_events(&events, |e| matches!(e, PeerEvent::DisconnectPeerX(_, _)));
    assert_matches!(
        disconnect_px_events.as_slice(),
        [PeerEvent::DisconnectPeerX(id, _)] if *id == peer_id,
        "Expected exactly one disconnect event with peer exchange"
    );

    // Verify peer is temporarily banned
    assert!(peer_manager.peer_banned(&peer_id), "Peer should be temporarily banned");

    // sleep for temp ban duration
    let _ = sleep(temp_ban_duration * 2).await;

    // Run heartbeat to clear temporary bans
    peer_manager.heartbeat();

    // Get events
    let events = collect_all_events(&mut peer_manager);

    // Verify there's an unbanned event
    let unbanned_events = extract_events(&events, |e| matches!(e, PeerEvent::Unbanned(_)));
    assert!(
        matches!(
            unbanned_events.first().unwrap(), PeerEvent::Unbanned(id) if *id == peer_id
        ),
        "Expected peer is unbanned"
    );

    // Verify peer is no longer banned
    assert!(!peer_manager.peer_banned(&peer_id), "Peer should not be banned after heartbeat");
}

#[tokio::test]
async fn test_process_peer_exchange() {
    let mut peer_manager = create_test_peer_manager(None);

    // Create peer exchange data
    let multiaddr1 = create_multiaddr(None);
    let multiaddr2 = create_multiaddr(None);

    let mut exchange_map = HashMap::new();
    let multiaddrs1 = HashSet::from([multiaddr1]);
    let multiaddrs2 = HashSet::from([multiaddr2]);
    let mut rng = StdRng::from_seed([0; 32]);
    let bls1 = *BlsKeypair::generate(&mut rng).public();
    let bls2 = *BlsKeypair::generate(&mut rng).public();
    let net1: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().clone().into();
    let net2: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().clone().into();
    let peer_id1 = net1.clone().into();
    let peer_id2 = net2.clone().into();
    exchange_map.insert(bls1, (net1, multiaddrs1));
    exchange_map.insert(bls2, (net2, multiaddrs2));

    let exchange = PeerExchangeMap::from(exchange_map);

    // Process the peer exchange
    peer_manager.process_peer_exchange(exchange);

    // verify peers were added to discovery
    assert!(peer_manager.discovery_peers.contains_key(&peer_id1));
    assert!(peer_manager.discovery_peers.contains_key(&peer_id2));

    // discovery heartbeat to initiate dial requests
    peer_manager.discovery_heartbeat();

    // verify dial requests were created for both peers
    let _ = peer_manager.next_dial_request().expect("peer 1 exchange");
    let _ = peer_manager.next_dial_request().expect("peer 2 exchange");

    // verify no more dial requests
    assert!(peer_manager.next_dial_request().is_none());
}

/// Peer exchange entries keyed by their authenticated BLS key.
type EligibleExchangeMap = HashMap<BlsPublicKey, (NetworkPublicKey, HashSet<Multiaddr>)>;

/// Helper to build an exchange map of `count` eligible peers, returning the map and its ids.
fn eligible_exchange_map(count: usize, seed: u8) -> (EligibleExchangeMap, HashSet<PeerId>) {
    let mut rng = StdRng::from_seed([seed; 32]);
    (0..count).fold(
        (HashMap::new(), HashSet::new()),
        |(mut exchange_map, mut exchanged_peers), _| {
            let bls = *BlsKeypair::generate(&mut rng).public();
            let net: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().clone().into();
            let peer_id: PeerId = net.clone().into();
            exchanged_peers.insert(peer_id);
            exchange_map.insert(bls, (net, HashSet::from([create_multiaddr(None)])));
            (exchange_map, exchanged_peers)
        },
    )
}

#[tokio::test]
async fn test_process_peer_exchange_bounds_discovery_to_missing_target() {
    let mut peer_manager = create_test_peer_manager(None);
    let max_discovery_peers = peer_manager.config.max_discovery_peers();

    // pre-seed some discovery peers so the missing target is smaller than the max
    let preseeded = 3;
    let preseeded_peers: HashSet<PeerId> = (0..preseeded)
        .map(|_| {
            let peer_id = PeerId::random();
            peer_manager.discovery_peers.insert(peer_id, vec![create_multiaddr(None)]);
            peer_id
        })
        .collect();

    // build an exchange map with more eligible peers than the missing target
    let (exchange_map, exchanged_peers) = eligible_exchange_map(max_discovery_peers + 8, 1);

    // process the oversized exchange
    peer_manager.process_peer_exchange(PeerExchangeMap::from(exchange_map));

    // verify the sample tops up to the max, not to max + preseeded or the full map size
    assert_eq!(peer_manager.discovery_peers.len(), max_discovery_peers);

    // verify the pre-seeded peers survive and exactly the missing target came from the exchange
    assert!(preseeded_peers.iter().all(|id| peer_manager.discovery_peers.contains_key(id)));
    let sampled =
        peer_manager.discovery_peers.keys().filter(|id| exchanged_peers.contains(id)).count();
    assert_eq!(sampled, max_discovery_peers - preseeded);
}

#[tokio::test]
async fn test_process_peer_exchange_skips_when_discovery_full() {
    let mut peer_manager = create_test_peer_manager(None);
    let max_discovery_peers = peer_manager.config.max_discovery_peers();

    // fill discovery peers to the max
    (0..max_discovery_peers).for_each(|_| {
        peer_manager.discovery_peers.insert(PeerId::random(), vec![create_multiaddr(None)]);
    });

    // process an exchange with eligible peers
    let (exchange_map, exchanged_peers) = eligible_exchange_map(5, 2);
    peer_manager.process_peer_exchange(PeerExchangeMap::from(exchange_map));

    // verify nothing was added from the exchange
    assert_eq!(peer_manager.discovery_peers.len(), max_discovery_peers);
    assert!(peer_manager.discovery_peers.keys().all(|id| !exchanged_peers.contains(id)));
}

/// Helper to build a distinct, deterministic multiaddr per index.
///
/// All addresses target the same IP with different ports, the shape of a dial-amplification
/// payload aimed at one victim host (issue #1183).
fn multiaddr_for_index(i: usize) -> Multiaddr {
    Multiaddr::empty()
        .with(Ipv4Addr::new(203, 0, 113, 1).into())
        .with(Protocol::Tcp(8000 + u16::try_from(i).expect("index fits u16")))
}

#[tokio::test]
async fn test_process_peer_exchange_rejects_oversized_multiaddr_list() {
    let mut peer_manager = create_test_peer_manager(None);

    let mut rng = StdRng::from_seed([0; 32]);
    let bls_oversized = *BlsKeypair::generate(&mut rng).public();
    let bls_at_cap = *BlsKeypair::generate(&mut rng).public();
    let net_oversized: NetworkPublicKey =
        NetworkKeypair::generate_ed25519().public().clone().into();
    let net_at_cap: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().clone().into();
    let peer_id_oversized: PeerId = net_oversized.clone().into();
    let peer_id_at_cap: PeerId = net_at_cap.clone().into();

    // one entry with one address more than an honest peer's store can hold
    let oversized: HashSet<_> =
        (0..crate::peers::MAX_MULTIADDRS_PER_PEER + 1).map(multiaddr_for_index).collect();
    assert_eq!(oversized.len(), crate::peers::MAX_MULTIADDRS_PER_PEER + 1);

    // one entry exactly at the cap
    let at_cap: HashSet<_> =
        (0..crate::peers::MAX_MULTIADDRS_PER_PEER).map(multiaddr_for_index).collect();
    assert_eq!(at_cap.len(), crate::peers::MAX_MULTIADDRS_PER_PEER);

    let mut exchange_map = HashMap::new();
    exchange_map.insert(bls_oversized, (net_oversized, oversized));
    exchange_map.insert(bls_at_cap, (net_at_cap, at_cap));

    peer_manager.process_peer_exchange(PeerExchangeMap::from(exchange_map));

    // the oversized entry is rejected; the at-cap entry is stored
    assert!(
        !peer_manager.discovery_peers.contains_key(&peer_id_oversized),
        "entry over MAX_MULTIADDRS_PER_PEER must not enter discovery"
    );
    assert!(
        peer_manager.discovery_peers.contains_key(&peer_id_at_cap),
        "entry at MAX_MULTIADDRS_PER_PEER must enter discovery"
    );
}

#[tokio::test]
async fn test_discovery_heartbeat_purges_oversized_multiaddr_entry() {
    let mut peer_manager = create_test_peer_manager(None);

    // an oversized entry stored before the cap existed (or through any future ingest gap)
    let peer_id = PeerId::random();
    let addrs: Vec<_> =
        (0..crate::peers::MAX_MULTIADDRS_PER_PEER + 1).map(multiaddr_for_index).collect();
    peer_manager.discovery_peers.insert(peer_id, addrs);

    peer_manager.discovery_heartbeat();

    // the heartbeat re-checks eligibility: the entry is purged, never dialed
    assert!(
        !peer_manager.discovery_peers.contains_key(&peer_id),
        "oversized entry must be purged by the heartbeat"
    );
    assert!(peer_manager.next_dial_request().is_none(), "oversized entry must not be dialed");
}

#[tokio::test]
async fn test_prune_connected_peers() {
    let mut peer_manager = create_test_peer_manager(None);

    // Register many peers
    let max_peers = peer_manager.config.max_peers();
    let mut peer_ids = Vec::new();
    for _ in 0..(max_peers * 2) {
        let peer_id = register_peer(&mut peer_manager, None);
        peer_ids.push(peer_id);
    }

    // Force pruning via heartbeat
    peer_manager.heartbeat();

    // Get events
    let events = collect_all_events(&mut peer_manager);

    // Verify there are disconnect events (from pruning)
    let disconnect_events = extract_events(&events, |e| {
        matches!(e, PeerEvent::DisconnectPeerX(_, _)) || matches!(e, PeerEvent::DisconnectPeer(_))
    });

    assert!(!disconnect_events.is_empty(), "Expected disconnect events from pruning");
}

/// Regression guard for issue #1893: one peer above `target_num_peers`, every public peer at the
/// default score. The heartbeat prunes the youngest connection and keeps the older ones. The
/// existing `test_prune_connected_peers` checks only that something was pruned, which is how the
/// random order among equal scores went unnoticed.
#[tokio::test]
async fn test_prune_connected_peers_drops_youngest_first() {
    let mut peer_manager = create_test_peer_manager(None);
    let target = peer_manager.config.target_num_peers;
    let base = std::time::Instant::now();

    // target + 1 connected public peers; peer k connected k seconds after the first, so the last
    // registered peer is the youngest
    let peer_ids = (0..=target).map(|_| register_peer(&mut peer_manager, None)).collect::<Vec<_>>();
    peer_ids.iter().zip(0u64..).for_each(|(peer_id, secs)| {
        peer_manager
            .peers
            .get_peer_mut(peer_id)
            .into_iter()
            .for_each(|peer| peer.set_connected_since(Some(base + Duration::from_secs(secs))))
    });
    let youngest = peer_ids.last().copied();

    // the heartbeat prunes exactly one peer: the youngest moves to `Disconnecting` and leaves the
    // connected set, every older peer stays
    peer_manager.heartbeat();
    let remaining = peer_manager
        .peers
        .connected_peers_by_score_and_routability()
        .into_iter()
        .map(|(peer_id, _)| peer_id)
        .collect::<HashSet<_>>();
    let pruned =
        peer_ids.iter().filter(|peer_id| !remaining.contains(peer_id)).copied().collect::<Vec<_>>();
    assert_eq!(
        pruned,
        youngest.into_iter().collect::<Vec<_>>(),
        "only the youngest connection is pruned"
    );
    assert_eq!(remaining.len(), target, "every older peer stays connected");
}

/// Register a public peer that this node dialed.
fn register_outbound_peer(peer_manager: &mut PeerManager) -> PeerId {
    let peer_id = PeerId::random();
    let connection = ConnectionType::OutgoingConnection { multiaddr: create_multiaddr(None) };
    assert!(peer_manager.register_peer_connection(&peer_id, connection));
    peer_id
}

/// Start peer `k`'s connection span `k` seconds after the first, so the last peer is the youngest.
fn age_peers_in_order(peer_manager: &mut PeerManager, peer_ids: &[PeerId]) {
    let base = std::time::Instant::now();
    peer_ids.iter().zip(0u64..).for_each(|(peer_id, secs)| {
        peer_manager
            .peers
            .get_peer_mut(peer_id)
            .into_iter()
            .for_each(|peer| peer.set_connected_since(Some(base + Duration::from_secs(secs))))
    });
}

/// The peers still connected after a prune.
fn connected_peer_ids(peer_manager: &PeerManager) -> HashSet<PeerId> {
    peer_manager
        .peers
        .connected_peers_by_score_and_routability()
        .into_iter()
        .map(|(peer_id, _)| peer_id)
        .collect()
}

/// Regression guard for issue #1939: a node above its target holding `target` older inbound peers
/// and `target_outbound_peers` younger outbound peers, all at the default score. Youngest first
/// alone would prune every outbound peer; the floor keeps them and prunes inbound peers instead.
#[tokio::test]
async fn test_prune_connected_peers_keeps_outbound_floor() {
    let mut peer_manager = create_test_peer_manager(None);
    let target = peer_manager.config.target_num_peers;
    let floor = peer_manager.config.target_outbound_peers();
    assert!(floor > 0 && floor < target, "the default config has a usable floor");

    let inbound = (0..target).map(|_| register_peer(&mut peer_manager, None)).collect::<Vec<_>>();
    let outbound =
        (0..floor).map(|_| register_outbound_peer(&mut peer_manager)).collect::<Vec<_>>();
    let all = inbound.iter().chain(&outbound).copied().collect::<Vec<_>>();
    age_peers_in_order(&mut peer_manager, &all);

    peer_manager.heartbeat();
    let remaining = connected_peer_ids(&peer_manager);
    assert_eq!(remaining.len(), target, "the prune reaches the target");
    assert!(
        outbound.iter().all(|peer_id| remaining.contains(peer_id)),
        "every outbound peer stays"
    );
    // the youngest inbound peers make up the excess
    let pruned = inbound.iter().filter(|peer_id| !remaining.contains(peer_id)).collect::<Vec<_>>();
    assert_eq!(pruned, inbound[target - floor..].iter().collect::<Vec<_>>());
}

/// Outbound peers above the floor are pruned in the usual order: the two youngest go first, then
/// the floor holds and the youngest inbound peers make up the rest of the excess.
#[tokio::test]
async fn test_prune_connected_peers_prunes_outbound_above_floor() {
    let mut peer_manager = create_test_peer_manager(None);
    let target = peer_manager.config.target_num_peers;
    let floor = peer_manager.config.target_outbound_peers();

    let inbound = (0..target).map(|_| register_peer(&mut peer_manager, None)).collect::<Vec<_>>();
    let outbound =
        (0..floor + 2).map(|_| register_outbound_peer(&mut peer_manager)).collect::<Vec<_>>();
    let all = inbound.iter().chain(&outbound).copied().collect::<Vec<_>>();
    age_peers_in_order(&mut peer_manager, &all);

    peer_manager.heartbeat();
    let remaining = connected_peer_ids(&peer_manager);
    assert_eq!(remaining.len(), target, "the prune reaches the target");
    let pruned_out =
        outbound.iter().filter(|peer_id| !remaining.contains(peer_id)).collect::<Vec<_>>();
    assert_eq!(pruned_out, outbound[floor..].iter().collect::<Vec<_>>(), "the two youngest go");
    let pruned_in =
        inbound.iter().filter(|peer_id| !remaining.contains(peer_id)).collect::<Vec<_>>();
    assert_eq!(pruned_in, inbound[target - floor..].iter().collect::<Vec<_>>());
}

/// Exempt peers this node dialed count toward the floor and are never pruned themselves. With
/// `target_outbound_peers` trusted outbound peers the floor is already met, so the public outbound
/// peers are pruned youngest first like any other.
///
/// With the floor met, the right prune is the one `main` made before the floor existed, so this
/// test passes there too. It guards against a floor that leaves exempt peers out of its count,
/// which would keep the public outbound peers and prune three inbound peers instead.
#[tokio::test]
async fn test_prune_connected_peers_counts_exempt_outbound_toward_floor() {
    let mut peer_manager = create_test_peer_manager(None);
    let target = peer_manager.config.target_num_peers;
    let floor = peer_manager.config.target_outbound_peers();
    let mut rng = StdRng::from_seed([7; 32]);

    let trusted = (0..floor)
        .map(|_| {
            let bls = *BlsKeypair::generate(&mut rng).public();
            let net: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().into();
            let peer_id: PeerId = net.clone().into();
            peer_manager.peers.add_trusted_peer(bls, net);
            let connection =
                ConnectionType::OutgoingConnection { multiaddr: create_multiaddr(None) };
            assert!(peer_manager.register_peer_connection(&peer_id, connection));
            peer_id
        })
        .collect::<Vec<_>>();
    assert!(trusted.iter().all(|peer_id| peer_manager.peer_policy(peer_id).protects_retention()));
    let inbound =
        (0..target - floor + 1).map(|_| register_peer(&mut peer_manager, None)).collect::<Vec<_>>();
    let public_out = (0..2).map(|_| register_outbound_peer(&mut peer_manager)).collect::<Vec<_>>();
    let all = trusted.iter().chain(&inbound).chain(&public_out).copied().collect::<Vec<_>>();
    age_peers_in_order(&mut peer_manager, &all);

    // target + 3 connected: the two public outbound peers and the youngest inbound peer go
    peer_manager.heartbeat();
    let remaining = connected_peer_ids(&peer_manager);
    assert_eq!(remaining.len(), target, "the prune reaches the target");
    assert!(trusted.iter().all(|peer_id| remaining.contains(peer_id)), "trusted peers stay");
    assert!(public_out.iter().all(|peer_id| !remaining.contains(peer_id)));
    let pruned_in =
        inbound.iter().filter(|peer_id| !remaining.contains(peer_id)).collect::<Vec<_>>();
    assert_eq!(pruned_in, inbound.last().into_iter().collect::<Vec<_>>());
}

/// An outbound peer at or below the disconnect threshold gets no place in the floor. It was
/// penalized while not connected, which disconnects nothing, and then dialed again; the prune is
/// the only thing that closes it, so it goes first even though the floor is not exceeded.
#[tokio::test]
async fn test_prune_connected_peers_floor_skips_peer_below_disconnect_threshold() {
    let mut peer_manager = create_test_peer_manager(None);
    let target = peer_manager.config.target_num_peers;
    let floor = peer_manager.config.target_outbound_peers();

    // penalized below the disconnect threshold, but not to a ban, while not connected
    let low = register_outbound_peer(&mut peer_manager);
    peer_manager.register_disconnected(&low);
    (0..3).for_each(|_| peer_manager.process_penalty(low, Penalty::Severe));
    assert!(!peer_manager.peer_banned(&low));

    let inbound = (0..target).map(|_| register_peer(&mut peer_manager, None)).collect::<Vec<_>>();
    let outbound =
        (0..floor - 1).map(|_| register_outbound_peer(&mut peer_manager)).collect::<Vec<_>>();
    let connection = ConnectionType::OutgoingConnection { multiaddr: create_multiaddr(None) };
    assert!(peer_manager.register_peer_connection(&low, connection), "dialed again");
    let all = inbound.iter().chain(&outbound).chain([&low]).copied().collect::<Vec<_>>();
    age_peers_in_order(&mut peer_manager, &all);

    peer_manager.heartbeat();
    let remaining = connected_peer_ids(&peer_manager);
    assert_eq!(remaining.len(), target, "the prune reaches the target");
    assert!(!remaining.contains(&low), "the low-scoring outbound peer is pruned");
    assert!(
        outbound.iter().all(|peer_id| remaining.contains(peer_id)),
        "the other outbound peers stay"
    );
    let pruned_in =
        inbound.iter().filter(|peer_id| !remaining.contains(peer_id)).collect::<Vec<_>>();
    assert_eq!(pruned_in, inbound[target - (floor - 1)..].iter().collect::<Vec<_>>());
}

/// Regression (#1926): the heartbeat prune queues exactly one `DisconnectPeerX` per pruned peer.
///
/// The swarm task turns each `DisconnectPeerX` into a goodbye, so a duplicate sends the peer a
/// second goodbye and spends two entries of the `max_px_disconnects` budget on it.
#[tokio::test]
async fn test_prune_queues_one_disconnect_px_per_pruned_peer() {
    let mut peer_manager = create_test_peer_manager(None);

    // one peer above the target
    for _ in 0..=peer_manager.config.target_num_peers {
        register_peer(&mut peer_manager, None);
    }
    collect_all_events(&mut peer_manager);

    peer_manager.heartbeat();

    let events = collect_all_events(&mut peer_manager);
    let disconnect_events = extract_events(&events, |e| {
        matches!(e, PeerEvent::DisconnectPeerX(_, _) | PeerEvent::DisconnectPeer(_))
    });
    let pruned = assert_matches!(
        disconnect_events.as_slice(),
        [PeerEvent::DisconnectPeerX(pruned, _)] => *pruned,
        "expected one DisconnectPeerX for the one excess peer"
    );
    assert!(peer_manager.peer_banned(&pruned), "pruned peer should be temporarily banned");
}

/// Regression (#1926): a connection over the peer limit queues exactly one `DisconnectPeerX`.
#[tokio::test]
async fn test_connection_over_peer_limit_queues_one_disconnect_px() {
    let mut peer_manager = create_test_peer_manager(None);
    for _ in 0..peer_manager.config.max_peers() {
        register_peer(&mut peer_manager, None);
    }
    collect_all_events(&mut peer_manager);

    // an inbound connection from one more ordinary peer
    let peer_id = PeerId::random();
    let multiaddr = create_multiaddr(None);
    let endpoint =
        ConnectedPoint::Listener { local_addr: multiaddr.clone(), send_back_addr: multiaddr };
    peer_manager.on_swarm_event(FromSwarm::ConnectionEstablished(ConnectionEstablished {
        peer_id,
        connection_id: ConnectionId::new_unchecked(0),
        endpoint: &endpoint,
        failed_addresses: &[],
        other_established: 0,
    }));

    let events = collect_all_events(&mut peer_manager);
    let disconnect_events = extract_events(&events, |e| {
        matches!(e, PeerEvent::DisconnectPeerX(_, _) | PeerEvent::DisconnectPeer(_))
    });
    assert_matches!(
        disconnect_events.as_slice(),
        [PeerEvent::DisconnectPeerX(id, _)] if *id == peer_id,
        "expected one DisconnectPeerX for the peer over the limit"
    );
    assert!(peer_manager.peer_banned(&peer_id), "peer should be temporarily banned");
}

#[tokio::test]
async fn test_is_peer_connected_or_disconnecting() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = register_peer(&mut peer_manager, None);

    // Verify peer is considered connected
    assert!(peer_manager.is_peer_connected_or_disconnecting(&peer_id));

    // Disconnect the peer (but don't register disconnection yet)
    peer_manager.disconnect_peer(peer_id, false);

    // Peer should still be considered as connected or disconnecting
    assert!(peer_manager.is_peer_connected_or_disconnecting(&peer_id));

    // Register disconnection
    peer_manager.register_disconnected(&peer_id);

    // Peer should no longer be considered connected or disconnecting
    assert!(!peer_manager.is_peer_connected_or_disconnecting(&peer_id));
}

/// Validator authorization requires a learned record and authoritative committee membership.
#[tokio::test]
async fn test_is_validator() -> eyre::Result<()> {
    let all_nodes = CommitteeFixture::builder(MemDatabase::default).build();
    let mut authorities = all_nodes.authorities();
    let authority_1 = authorities.next().ok_or_else(|| eyre::eyre!("missing first authority"))?;
    let config = authority_1.consensus_config();
    let mut peer_manager = PeerManager::new(
        PeerId::random(),
        config.network_config().peer_config(),
        crate::metrics::PeerManagerMetrics::new_for(&crate::types::NetworkType::Primary),
    );
    let validator = *authority_1.authority().protocol_key();
    let validator_peer_id: PeerId = config.key_config().primary_network_public_key().into();
    let random_peer_id = PeerId::random();

    let info = NetworkInfo {
        pubkey: config.key_config().primary_network_public_key(),
        multiaddrs: vec![config.primary_address()],
        timestamp: now(),
        rpc: None,
    };
    peer_manager.cache_known_peer(validator, info);

    // set the current committee (no previous/next committee for this test)
    let committee = config.committee_pub_keys();
    peer_manager.update_committees(HashSet::new(), committee, HashSet::new());

    // Verify the registered committee member is a validator
    assert!(peer_manager.is_peer_validator(&validator_peer_id));

    // Verify random peer is not a validator
    assert!(!peer_manager.is_peer_validator(&random_peer_id));
    Ok(())
}

#[tokio::test]
async fn test_update_committees_triggers_missing_authorities_for_unknown_next_keys() {
    let mut peer_manager = create_test_peer_manager(None);

    // generate a bls key that was never registered via add_known_peer
    let unknown_bls = *BlsKeypair::generate(&mut StdRng::from_seed([9; 32])).public();

    // update with a next committee that contains the unknown key
    peer_manager.update_committees(HashSet::new(), HashSet::new(), HashSet::from([unknown_bls]));

    // exactly one MissingAuthorities event referencing the unknown key should be emitted
    let events = collect_all_events(&mut peer_manager);
    let missing_events = extract_events(&events, |e| matches!(e, PeerEvent::MissingAuthorities(_)));
    assert!(missing_events.len() == 1, "Expect one missing authorities event");
    assert_matches!(
        missing_events.first().unwrap(),
        PeerEvent::MissingAuthorities(missing) if missing.contains(&unknown_bls)
    );
}

#[tokio::test]
async fn test_update_committees_does_not_trigger_for_unknown_previous() {
    let mut peer_manager = create_test_peer_manager(None);

    // generate a bls key that was never registered via add_known_peer
    let unknown_bls = *BlsKeypair::generate(&mut StdRng::from_seed([9; 32])).public();

    // the unknown key appears ONLY in the previous committee (peers rotating out are not chased)
    peer_manager.update_committees(HashSet::from([unknown_bls]), HashSet::new(), HashSet::new());

    // no MissingAuthorities event should be emitted for a previous-only unknown key
    let events = collect_all_events(&mut peer_manager);
    let missing_events = extract_events(&events, |e| matches!(e, PeerEvent::MissingAuthorities(_)));
    assert!(
        missing_events.is_empty(),
        "previous-committee-only unknown keys must not trigger MissingAuthorities"
    );
}

#[tokio::test]
async fn test_prepare_committee_dial_unbans_without_touching_slots() {
    let mut peer_manager = create_test_peer_manager(None);

    // build a known committee member
    let mut rng = StdRng::from_seed([3; 32]);
    let bls = *BlsKeypair::generate(&mut rng).public();
    let netkey: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().into();
    let peer_id: PeerId = netkey.clone().into();
    let info = NetworkInfo {
        pubkey: netkey,
        multiaddrs: vec![create_multiaddr(None)],
        timestamp: now(),
        rpc: None,
    };
    peer_manager.add_known_peer(bls, info);

    // manually temp-ban the peer
    peer_manager.temporarily_banned.insert(peer_id);
    assert!(peer_manager.peer_banned(&peer_id));

    // prepare the committee for dialing
    peer_manager.prepare_committee_dial(HashSet::from([bls]));

    // the peer is unbanned but the committee slots remain untouched
    assert!(!peer_manager.peer_banned(&peer_id), "prepare_committee_dial should unban the peer");
    assert!(
        !peer_manager.is_peer_validator(&peer_id),
        "prepare_committee_dial must not populate committee slots"
    );
}

/// Config stubs authorize validators only after discovery verifies their signed binding.
#[tokio::test]
async fn test_add_known_peer_closes_validator_gap_on_discovery() {
    // GAP FIX (full): a committee member set by bls before its network identity is known is tracked
    // in the slot but does not yet resolve to a validator by its libp2p id. The moment kad
    // discovery confirms the identity via `add_known_peer`, the lazy-trust hook makes it a
    // validator and marks it important -- without waiting for the next epoch's
    // `update_committees`.
    let mut peer_manager = create_test_peer_manager(None);

    // a committee member whose network identity is not yet known to this node
    let mut rng = StdRng::from_seed([7; 32]);
    let bls = *BlsKeypair::generate(&mut rng).public();
    let netkey: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().into();
    let peer_id: PeerId = netkey.clone().into();
    let info = NetworkInfo {
        pubkey: netkey,
        multiaddrs: vec![create_multiaddr(None)],
        timestamp: now(),
        rpc: None,
    };

    // set the current committee with the member present by bls, BEFORE discovering its peer id
    peer_manager.update_committees(HashSet::new(), HashSet::from([bls]), HashSet::new());

    // GAP: the member is tracked by bls, but its libp2p id does not resolve to a validator yet
    assert!(!peer_manager.is_peer_validator(&peer_id), "unknown peer id must not resolve yet");

    // kad discovery confirms the network identity, which applies committee trust immediately
    peer_manager.add_known_peer(bls, info.clone());
    assert!(!peer_manager.is_peer_validator(&peer_id), "config hints cannot authorize validators");
    peer_manager.cache_known_peer(bls, info);

    // gap closed the instant discovery completed: validator + important (trusted)
    assert!(peer_manager.is_peer_validator(&peer_id), "discovered member must now be a validator");
    assert!(
        peer_manager.peer_is_important(&peer_id),
        "discovered member must be trusted/important"
    );
}

/// Build a well-formed [`NetworkInfo`] with a fresh, random network identity.
fn random_network_info() -> NetworkInfo {
    let netkey: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().into();
    NetworkInfo {
        pubkey: netkey,
        multiaddrs: vec![create_multiaddr(None)],
        timestamp: now(),
        rpc: None,
    }
}

#[tokio::test]
async fn test_discovered_peers_bounded_to_committee_membership() {
    // Regression (issue #827): a flood of signature-valid kad records for fresh, non-committee keys
    // must not grow `known_peers`. Only records whose key is a tracked committee member are cached.
    let mut peer_manager = create_test_peer_manager(None);

    // a single legitimate current-committee member, tracked by bls before its identity is known
    let mut rng = StdRng::from_seed([11; 32]);
    let committee_bls = *BlsKeypair::generate(&mut rng).public();
    peer_manager.update_committees(HashSet::new(), HashSet::from([committee_bls]), HashSet::new());
    assert!(peer_manager.known_peers.is_empty(), "no records cached before discovery");

    // an attacker publishes many valid records for endless fresh keys it controls; none are
    // committee members, so every one is dropped and `known_peers` never grows
    let mut attacker_rng = StdRng::from_seed([42; 32]);
    for _ in 0..1_000 {
        let attacker_bls = *BlsKeypair::generate(&mut attacker_rng).public();
        peer_manager.add_discovered_peer(attacker_bls, random_network_info());
    }
    assert!(
        peer_manager.known_peers.is_empty(),
        "non-committee discovered records must all be dropped"
    );

    // the legitimate committee member's record, arriving via the same discovery path, IS cached
    peer_manager.add_discovered_peer(committee_bls, random_network_info());
    assert!(
        peer_manager.known_peers.contains_key(&committee_bls),
        "a committee member discovered via kad must be cached"
    );
    assert!(peer_manager.known_peers.len() == 1, "only the committee member is cached");
}

#[tokio::test]
async fn test_self_advertised_connected_peer_confirmed_not_cached_and_bounded() {
    // Issue #827 gate refinement: a non-committee peer that pushes its OWN record over its own
    // authenticated connection (kad-put `source` == the record's advertised network identity) has
    // its bls<->peer-id identity confirmed so a live connection (e.g. an nvv in the gossip mesh) is
    // retained, but it is NOT added to the committee-only `known_peers` cache. A relayed record
    // (source != identity) confirms nothing, and a flood of fresh keys over one connection stays
    // bounded because the peer store re-keys by peer id.
    let mut peer_manager = create_test_peer_manager(None);

    // a non-committee peer self-advertises its own record: source == the advertised network id
    let netkey: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().into();
    let self_peer_id: PeerId = netkey.clone().into();
    let info = NetworkInfo {
        pubkey: netkey,
        multiaddrs: vec![create_multiaddr(None)],
        timestamp: now(),
        rpc: None,
    };
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([7; 32])).public();
    peer_manager.add_self_advertised_peer(self_peer_id, bls, info);

    // identity confirmed in the peer store (resolvable by peer id) ...
    assert_eq!(
        peer_manager.peer_to_bls(&self_peer_id),
        Some(bls),
        "self-advertised connected peer must have its identity confirmed"
    );
    // ... but NOT cached in the committee-only known_peers
    assert!(
        peer_manager.known_peers.is_empty(),
        "self-advertised non-committee peer must not enter the committee-only known_peers cache"
    );

    // a relayed record (source is not the advertised identity) confirms nothing and is not cached,
    // so a peer can never displace an identity it does not control
    let relayed = random_network_info();
    let relayed_bls = *BlsKeypair::generate(&mut StdRng::from_seed([8; 32])).public();
    let unrelated_source = PeerId::random();
    peer_manager.add_self_advertised_peer(unrelated_source, relayed_bls, relayed);
    assert_eq!(
        peer_manager.peer_to_bls(&unrelated_source),
        None,
        "a relayed record must not confirm an identity the sender does not control"
    );
    assert!(peer_manager.known_peers.is_empty(), "relayed record must not be cached");

    // a flood of fresh bls keys all self-advertised over ONE connection stays bounded: the peer
    // store re-keys by peer id (one confirmed identity per connection) so only the latest survives,
    // and known_peers never grows
    let flood_netkey: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().into();
    let flood_peer_id: PeerId = flood_netkey.clone().into();
    let mut attacker_rng = StdRng::from_seed([42; 32]);
    let last_bls = (0..1_000).fold(bls, |_, _| {
        let next_bls = *BlsKeypair::generate(&mut attacker_rng).public();
        let info = NetworkInfo {
            pubkey: flood_netkey.clone(),
            multiaddrs: vec![create_multiaddr(None)],
            timestamp: now(),
            rpc: None,
        };
        peer_manager.add_self_advertised_peer(flood_peer_id, next_bls, info);
        next_bls
    });
    assert!(
        peer_manager.known_peers.is_empty(),
        "a self-advertised flood must never grow the committee-only known_peers cache"
    );
    assert_eq!(
        peer_manager.peer_to_bls(&flood_peer_id),
        Some(last_bls),
        "the flooded connection retains exactly one (the latest) confirmed identity, not 1000"
    );
}

#[tokio::test]
async fn test_self_advertised_multiaddr_set_is_bounded() {
    // Regression (GHSA-29v6-gvv5-45gx): a non-committee peer that republishes its OWN signed
    // record over and over, each time advertising a brand-new distinct multiaddr, must not grow
    // its stored multiaddr set without bound. Before the fix every accepted record `extend`ed the
    // peer's `multiaddrs` set, so 1_000 records left ~1_000 addresses on a single entry (unbounded
    // memory growth and O(N) reputation/ban scans). The per-peer cap now bounds the set regardless
    // of how many records the peer publishes, while a legitimate single-address peer is unaffected.
    let mut peer_manager = create_test_peer_manager(None);

    // one non-committee peer, self-advertising over its own connection (source == advertised id, so
    // the sender has proven it owns the transport key and takes the confirm-identity path)
    let netkey: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().into();
    let peer_id: PeerId = netkey.clone().into();
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([21; 32])).public();

    for _ in 0..1_000 {
        let info = NetworkInfo {
            pubkey: netkey.clone(),
            multiaddrs: vec![create_multiaddr(None)],
            timestamp: now(),
            rpc: None,
        };
        peer_manager.add_self_advertised_peer(peer_id, bls, info);
    }

    let count = peer_manager.peer_multiaddr_count(&peer_id);
    assert!(
        matches!(count, Some(n) if n <= crate::peers::MAX_MULTIADDRS_PER_PEER),
        "a self-advertised republish flood must keep the stored multiaddr set within \
         MAX_MULTIADDRS_PER_PEER ({}), got {count:?}",
        crate::peers::MAX_MULTIADDRS_PER_PEER
    );
}

#[tokio::test]
async fn test_known_peers_pruned_on_rotation_but_pinned_survive() {
    // Regression (issue #827): committee members discovered in one epoch must not accumulate across
    // rotations, while operator-provisioned (pinned) peers must never be evicted.
    let mut peer_manager = create_test_peer_manager(None);
    let mut rng = StdRng::from_seed([13; 32]);

    // an operator/bootstrap peer added via `add_known_peer` is pinned even though it is never a
    // committee member
    let pinned_bls = *BlsKeypair::generate(&mut rng).public();
    peer_manager.add_known_peer(pinned_bls, random_network_info());

    // a committee member discovered this epoch via the kad path
    let member_bls = *BlsKeypair::generate(&mut rng).public();
    peer_manager.update_committees(HashSet::new(), HashSet::from([member_bls]), HashSet::new());
    peer_manager.add_discovered_peer(member_bls, random_network_info());
    assert!(peer_manager.known_peers.contains_key(&member_bls), "member cached while in committee");
    assert!(peer_manager.known_peers.contains_key(&pinned_bls), "pinned peer cached");

    // next epoch: `member_bls` falls out of every slot (a member still in `previous` would be kept
    // one more epoch); a fresh committee replaces it
    let mut next_rng = StdRng::from_seed([99; 32]);
    let new_member = *BlsKeypair::generate(&mut next_rng).public();
    peer_manager.update_committees(HashSet::new(), HashSet::from([new_member]), HashSet::new());

    // the rotated-out member is pruned; the pinned operator peer survives
    assert!(
        !peer_manager.known_peers.contains_key(&member_bls),
        "rotated-out member must be pruned"
    );
    assert!(
        peer_manager.known_peers.contains_key(&pinned_bls),
        "pinned operator peer must survive rotation"
    );
}

#[tokio::test]
async fn test_restored_records_not_pinned_and_pruned_at_rotation() {
    // Records restored from the persisted kad store at startup are peer-fillable third-party
    // records (DHT storage duty), so they must NOT be pinned: the first committee rotation prunes
    // every restored key that does not sit in a tracked slot, restoring the issue #827 bound that
    // a pinning restore would bypass. The restore also binds each key's peer id, and the store
    // persists rows for tracked keys that must never be bound, so the same rotation unbinds every
    // pruned key whose peer has not been dialed or connected since startup.
    let mut peer_manager = create_test_peer_manager(None);
    let mut rng = StdRng::from_seed([17; 32]);

    let restored_a = *BlsKeypair::generate(&mut rng).public();
    let restored_b = *BlsKeypair::generate(&mut rng).public();
    let dialed = *BlsKeypair::generate(&mut rng).public();
    let [info_a, info_b, info_dialed] = std::array::from_fn(|_| random_network_info());
    let peer_a = PeerId::from(info_a.pubkey.clone());
    let peer_b = PeerId::from(info_b.pubkey.clone());
    let peer_dialed = PeerId::from(info_dialed.pubkey.clone());
    peer_manager.add_restored_peer(restored_a, info_a);
    peer_manager.add_restored_peer(restored_b, info_b);
    peer_manager.add_restored_peer(dialed, info_dialed);
    assert!(peer_manager.auth_to_peer(restored_a).is_some(), "restored record a resolvable");
    assert!(peer_manager.auth_to_peer(restored_b).is_some(), "restored record b resolvable");
    assert_eq!(peer_manager.peer_to_bls(&peer_a), Some(restored_a), "the restore binds a");
    // a dial gives the record a connection status, which the rotation must not discard
    peer_manager.register_dial_attempt(peer_dialed, None);

    // first rotation: only `restored_b` occupies a tracked committee slot
    peer_manager.update_committees(HashSet::new(), HashSet::from([restored_b]), HashSet::new());

    assert!(
        peer_manager.auth_to_peer(restored_a).is_none(),
        "restored non-member must be pruned at the first rotation"
    );
    assert_eq!(peer_manager.peer_to_bls(&peer_a), None, "and its peer id unbound");
    assert!(
        peer_manager.auth_to_peer(restored_b).is_some(),
        "restored committee member must be retained"
    );
    assert_eq!(peer_manager.peer_to_bls(&peer_b), Some(restored_b), "with its binding");
    assert!(peer_manager.auth_to_peer(dialed).is_none(), "a dialed non-member is pruned too");
    assert_eq!(
        peer_manager.peer_to_bls(&peer_dialed),
        Some(dialed),
        "but its peer record is left to the ordinary peer pruning"
    );
}

#[tokio::test]
async fn test_bootstrap_peer_pins_existing_entry_without_overwrite() {
    // A bootstrap peer whose record was already restored (unpinned) from persistence must still
    // be pinned — otherwise the first rotation would prune it — while the existing, possibly
    // richer record is not overwritten by the config-derived stub.
    let mut peer_manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([23; 32])).public();

    // restored (unpinned) record with distinctive multiaddrs
    let restored_info = random_network_info();
    let restored_addrs = restored_info.multiaddrs.clone();
    peer_manager.add_restored_peer(bls, restored_info);

    // the operator's bootstrap config carries a different (stub) address for the same key
    let bootstrap_info = random_network_info();
    assert_ne!(restored_addrs, bootstrap_info.multiaddrs, "addresses must differ for this test");
    peer_manager.add_bootstrap_peer(bls, bootstrap_info);

    // the restored record won: no overwrite
    let (_, multiaddrs) = peer_manager.auth_to_peer(bls).expect("bootstrap peer resolvable");
    assert_eq!(multiaddrs, restored_addrs, "existing record must not be overwritten");

    // rotate to a committee that does NOT include the bootstrap peer: it survives, pinned
    let new_member = *BlsKeypair::generate(&mut StdRng::from_seed([99; 32])).public();
    peer_manager.update_committees(HashSet::new(), HashSet::from([new_member]), HashSet::new());
    let (_, multiaddrs) =
        peer_manager.auth_to_peer(bls).expect("bootstrap peer must survive rotation");
    assert_eq!(multiaddrs, restored_addrs, "pinned entry keeps the restored record");
}

#[tokio::test]
async fn test_discovered_peer_stale_record_ignored() {
    // Timestamp monotonicity (defect D2): `get_record` query results bypass the store-side
    // `is_newer_record` check entirely (close_kad_query -> add_discovered_peer), so without a
    // cache-side guard a stale-but-valid record served as the only query response would regress
    // a fresher `known_peers` entry.
    let mut peer_manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([31; 32])).public();
    peer_manager.update_committees(HashSet::new(), HashSet::from([bls]), HashSet::new());

    // cache the committee member's record at timestamp T
    let mut fresh = random_network_info();
    fresh.timestamp = 1_000;
    let fresh_addrs = fresh.multiaddrs.clone();
    peer_manager.add_discovered_peer(bls, fresh);

    // an older record arriving via the same discovery path is dropped
    let mut stale = random_network_info();
    stale.timestamp = 999;
    assert_ne!(stale.multiaddrs, fresh_addrs, "addresses must differ for this test");
    peer_manager.add_discovered_peer(bls, stale);
    let cached = peer_manager.known_peers.get(&bls).expect("member record cached");
    assert_eq!(cached.multiaddrs, fresh_addrs, "stale record must not regress the cached entry");
    assert_eq!(cached.timestamp, 1_000, "cached timestamp unchanged");

    // a strictly newer record applies
    let mut newer = random_network_info();
    newer.timestamp = 1_001;
    let newer_addrs = newer.multiaddrs.clone();
    peer_manager.add_discovered_peer(bls, newer);
    let cached = peer_manager.known_peers.get(&bls).expect("member record cached");
    assert_eq!(cached.multiaddrs, newer_addrs, "newer record must replace the cached entry");
    assert_eq!(cached.timestamp, 1_001, "cached timestamp advanced");
}

#[tokio::test]
async fn test_discovered_peer_equal_timestamp_keeps_existing() {
    // EQUAL timestamps keep the existing entry (benign replay churn) — the same rule as the
    // store-side `is_newer_record` check.
    let mut peer_manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([37; 32])).public();
    peer_manager.update_committees(HashSet::new(), HashSet::from([bls]), HashSet::new());

    let mut original = random_network_info();
    original.timestamp = 1_000;
    let original_addrs = original.multiaddrs.clone();
    peer_manager.add_discovered_peer(bls, original);

    // a same-timestamp record with different addresses must not displace the cached entry
    let mut replay = random_network_info();
    replay.timestamp = 1_000;
    assert_ne!(replay.multiaddrs, original_addrs, "addresses must differ for this test");
    peer_manager.add_discovered_peer(bls, replay);

    let cached = peer_manager.known_peers.get(&bls).expect("member record cached");
    assert_eq!(
        cached.multiaddrs, original_addrs,
        "equal-timestamp record must keep the existing entry"
    );
}

#[tokio::test]
async fn test_self_advertised_stale_record_ignored() {
    // A pushed record can pass the store-side `is_newer_record` check yet still be older than the
    // cached entry (the cache learned a fresher record via a query result the store never saw).
    // The committee branch of `add_self_advertised_peer` must not regress the cache.
    let mut peer_manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([41; 32])).public();
    peer_manager.update_committees(HashSet::new(), HashSet::from([bls]), HashSet::new());

    // cache the committee member's record at timestamp T via kad discovery
    let mut fresh = random_network_info();
    fresh.timestamp = 1_000;
    let fresh_addrs = fresh.multiaddrs.clone();
    peer_manager.add_discovered_peer(bls, fresh);

    // a stale record pushed over the peer's own authenticated connection (source == advertised)
    let mut stale = random_network_info();
    stale.timestamp = 999;
    let source: PeerId = stale.pubkey.clone().into();
    assert_ne!(stale.multiaddrs, fresh_addrs, "addresses must differ for this test");
    peer_manager.add_self_advertised_peer(source, bls, stale);

    let cached = peer_manager.known_peers.get(&bls).expect("member record cached");
    assert_eq!(
        cached.multiaddrs, fresh_addrs,
        "stale self-advertised record must not regress the cache"
    );
    assert_eq!(cached.timestamp, 1_000, "cached timestamp unchanged");
}

#[tokio::test]
async fn test_self_advertised_identical_record_rebinds_evicted_member() {
    // A committee member whose record was evicted pushes the SAME record again over its own
    // connection. The cache drops it as not newer, so only the re-bind from the cached record
    // restores its identity (issue #1649).
    let mut peer_manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([47; 32])).public();
    peer_manager.update_committees(HashSet::new(), HashSet::from([bls]), HashSet::new());

    let mut record = random_network_info();
    record.timestamp = 1_000;
    let source: PeerId = record.pubkey.clone().into();
    peer_manager.add_self_advertised_peer(source, bls, record.clone());
    assert_eq!(peer_manager.peer_to_bls(&source), Some(bls));

    assert!(peer_manager.peers.evict_confirmed(bls).is_some(), "member record evicted");
    assert_eq!(peer_manager.peer_to_bls(&source), None);

    // a relayed copy cannot bind the member's key to the relayer, nor restore the member
    let relayer = PeerId::random();
    peer_manager.add_self_advertised_peer(relayer, bls, record.clone());
    assert_eq!(peer_manager.peer_to_bls(&relayer), None);
    assert_eq!(peer_manager.peer_to_bls(&source), None);

    peer_manager.add_self_advertised_peer(source, bls, record);
    assert_eq!(peer_manager.peer_to_bls(&source), Some(bls), "binding restored from the cache");
    assert!(peer_manager.peers.is_peer_validator(&source));
    assert_eq!(
        peer_manager.known_peers.get(&bls).map(|info| info.timestamp),
        Some(1_000),
        "cached record unchanged"
    );
}

#[tokio::test]
async fn test_discovered_identical_record_rebinds_evicted_member() {
    // Kad variant: a query result carrying the cached record again restores the evicted binding
    // (issue #1649).
    let mut peer_manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([53; 32])).public();
    peer_manager.update_committees(HashSet::new(), HashSet::from([bls]), HashSet::new());

    let mut record = random_network_info();
    record.timestamp = 1_000;
    let peer_id: PeerId = record.pubkey.clone().into();
    peer_manager.add_discovered_peer(bls, record.clone());
    assert!(peer_manager.peers.evict_confirmed(bls).is_some(), "member record evicted");
    assert_eq!(peer_manager.peer_to_bls(&peer_id), None);

    peer_manager.add_discovered_peer(bls, record);
    assert_eq!(peer_manager.peer_to_bls(&peer_id), Some(bls), "binding restored from the cache");
    assert!(peer_manager.peers.is_peer_validator(&peer_id));
}

#[tokio::test]
async fn test_update_committees_rebinds_evicted_member() {
    // A slot member evicted while its cached record stayed is bound and trusted again at the next
    // committee update (issue #1649).
    let mut peer_manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([59; 32])).public();
    peer_manager.update_committees(HashSet::new(), HashSet::from([bls]), HashSet::new());

    let record = random_network_info();
    let peer_id: PeerId = record.pubkey.clone().into();
    peer_manager.add_discovered_peer(bls, record);
    assert!(peer_manager.peers.evict_confirmed(bls).is_some(), "member record evicted");
    assert_eq!(peer_manager.peer_to_bls(&peer_id), None);

    // the member rotates from the current slot into the previous slot
    peer_manager.update_committees(HashSet::from([bls]), HashSet::new(), HashSet::new());
    assert_eq!(peer_manager.peer_to_bls(&peer_id), Some(bls), "binding restored from the cache");
    assert!(peer_manager.peers.is_peer_validator(&peer_id));
}

#[tokio::test]
async fn test_operator_add_overwrites_newer_kad_record() {
    // Operator-provisioned paths deliberately bypass the staleness guard: `add_known_peer`
    // (the AddExplicitPeer handler) inserts unconditionally, so an operator can always repair a
    // bad cached record regardless of its timestamp. In production these handlers stamp now().
    let mut peer_manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([43; 32])).public();
    peer_manager.update_committees(HashSet::new(), HashSet::from([bls]), HashSet::new());

    // a kad-discovered record with a high timestamp
    let mut discovered = random_network_info();
    discovered.timestamp = 10_000;
    let discovered_addrs = discovered.multiaddrs.clone();
    peer_manager.add_discovered_peer(bls, discovered);

    // the operator provisions the peer with a LOWER timestamp and different addresses: it wins
    let mut operator = random_network_info();
    operator.timestamp = 5_000;
    let operator_addrs = operator.multiaddrs.clone();
    assert_ne!(operator_addrs, discovered_addrs, "addresses must differ for this test");
    peer_manager.add_known_peer(bls, operator);

    let cached = peer_manager.known_peers.get(&bls).expect("member record cached");
    assert_eq!(cached.multiaddrs, operator_addrs, "operator record must overwrite the kad record");
    assert_eq!(cached.timestamp, 5_000, "operator record timestamp wins");
}

#[tokio::test]
async fn test_pinned_peer_kad_record_bypasses_staleness_guard() {
    // An operator-provisioned (pinned) entry's timestamp is a local now() provisioning stamp,
    // not a peer-signed record timestamp, and node records are signed once at peer startup. The
    // staleness guard must therefore not apply to pinned entries: the peer's real signed record
    // (older stamp, but carrying rpc info and real multiaddrs) must still replace the operator
    // stub — the flow exercised end-to-end by `test_advertise_rpc_via_kad`.
    let mut peer_manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([47; 32])).public();
    peer_manager.update_committees(HashSet::new(), HashSet::from([bls]), HashSet::new());

    // the operator stub: pinned, rpc-less, stamped AFTER the peer signed its own record
    let mut stub = random_network_info();
    stub.timestamp = 10_000;
    peer_manager.add_known_peer(bls, stub);

    // the peer's real record arrives via kad with its startup-signed (older) timestamp
    let (mut real, rpc) = random_network_info_with_rpc();
    real.timestamp = 5_000;
    let real_addrs = real.multiaddrs.clone();
    peer_manager.add_discovered_peer(bls, real);

    let cached = peer_manager.known_peers.get(&bls).expect("member record cached");
    assert_eq!(cached.multiaddrs, real_addrs, "signed record must refresh the pinned stub");
    assert_eq!(cached.rpc, Some(rpc), "advertised rpc must reach the cache despite older stamp");
}

#[tokio::test]
async fn test_self_advertised_record_from_pinned_peer_cached_before_committee_seed() {
    // The production ordering for a node joining with a cold datadir: `AddBootstrapPeers` pins an
    // rpc-less stub for every committee validator, each validator then pushes its real rpc-bearing
    // record on first connect, and only afterwards does the epoch loop seed the worker swarm's
    // committee slots. The pushed record must be cached while the committee set is still empty:
    // the push is one-shot, and the pinned stub otherwise satisfies every re-discovery trigger.
    //
    // fails on main: the committee gate in `add_self_advertised_peer` ran before the worker
    // swarm's slots were seeded, so the record was discarded and the stub kept forever.
    let mut peer_manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([53; 32])).public();

    // (a) the cold-store bootstrap stub: pinned, rpc-less
    peer_manager.add_bootstrap_peer(bls, random_network_info());

    // (b) the peer pushes its own signed record over its authenticated connection while the
    // committee set is still empty
    let (real, rpc) = random_network_info_with_rpc();
    let real_addrs = real.multiaddrs.clone();
    let source: PeerId = real.pubkey.clone().into();
    peer_manager.add_self_advertised_peer(source, bls, real);

    // (c) the epoch loop seeds the committee afterwards
    peer_manager.update_committees(HashSet::new(), HashSet::from([bls]), HashSet::new());

    // (d) the advertised rpc is resolvable and the real record replaced the stub
    assert_eq!(
        peer_manager.current_committee_rpcs(),
        vec![(bls, rpc)],
        "record pushed before the committee seed must be cached for a pinned peer"
    );
    let cached = peer_manager.known_peers.get(&bls).expect("member record cached");
    assert_eq!(cached.multiaddrs, real_addrs, "real record must replace the bootstrap stub");
}

#[tokio::test]
async fn test_learned_pinned_record_not_regressed_by_older_push() {
    // The staleness exemption is scoped to the stub, not to the pin. Once a pinned peer's real
    // record (peer-signed timestamp T) is cached, an older validly-signed record for the same
    // key — relayed over kad PUT by ANY connected peer, since the committee/pinned branch does
    // not require `source == advertised` — must not regress the cached multiaddrs/rpc. Pins are
    // never cleared, so keying the exemption on `pinned_peers` would leave every bootstrap
    // validator open to this replay for the life of the process.
    let mut peer_manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([73; 32])).public();

    // pinned + stubbed via bootstrap config
    peer_manager.add_bootstrap_peer(bls, random_network_info());
    assert!(peer_manager.stub_records.contains(&bls), "bootstrap entry starts as a stub");

    // the peer's real record lands over its own connection and replaces the stub
    let (mut real, rpc) = random_network_info_with_rpc();
    real.timestamp = 1_000;
    let real_addrs = real.multiaddrs.clone();
    let own_source: PeerId = real.pubkey.clone().into();
    peer_manager.add_self_advertised_peer(own_source, bls, real);
    assert!(!peer_manager.stub_records.contains(&bls), "stub cleared after learning");

    // an older record for the same key arrives from an UNRELATED source (replay)
    let mut older = random_network_info();
    older.timestamp = 999;
    assert_ne!(older.multiaddrs, real_addrs, "addresses must differ for this test");
    peer_manager.add_self_advertised_peer(PeerId::random(), bls, older);

    let cached = peer_manager.known_peers.get(&bls).expect("record cached");
    assert_eq!(cached.timestamp, 1_000, "older replay must not regress the cached timestamp");
    assert_eq!(cached.multiaddrs, real_addrs, "older replay must not regress the multiaddrs");
    assert_eq!(cached.rpc, Some(rpc), "older replay must not drop the advertised rpc");
}

/// A corrected self-advertisement repairs a pinned record and its live identity and RPC info.
#[tokio::test]
async fn test_self_advertised_future_record_repair() -> Result<(), &'static str> {
    let mut manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([80; 32])).public();
    manager.add_bootstrap_peer(bls, random_network_info());
    let mut future = random_network_info();
    future.timestamp = u64::MAX;
    manager.add_self_advertised_peer(future.pubkey.clone().into(), bls, future);
    let (mut corrected, rpc) = random_network_info_with_rpc();
    corrected.timestamp = now();
    let peer: PeerId = corrected.pubkey.clone().into();
    manager.add_self_advertised_peer(peer, bls, corrected.clone());
    let cached = manager.known_peers.get(&bls).ok_or("missing corrected record")?;
    assert_eq!(cached.pubkey, corrected.pubkey);
    assert_eq!(cached.multiaddrs, corrected.multiaddrs);
    assert_eq!(cached.rpc, Some(rpc));
    assert_eq!(manager.auth_to_peer(bls).map(|(peer, _)| peer), Some(peer));
    let mut replay = random_network_info();
    replay.timestamp = corrected.timestamp.saturating_sub(1);
    manager.add_self_advertised_peer(replay.pubkey.clone().into(), bls, replay);
    assert_eq!(manager.known_peers.get(&bls).map(|info| &info.pubkey), Some(&corrected.pubkey));
    Ok(())
}

/// A query correction repairs restored metadata and updates committee and pinned copies.
#[tokio::test]
async fn test_discovered_future_record_repair_after_restore() -> Result<(), &'static str> {
    let mut manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([81; 32])).public();
    manager.update_committees(HashSet::new(), HashSet::from([bls]), HashSet::new());
    let mut future = random_network_info();
    future.timestamp = u64::MAX;
    manager.add_restored_peer(bls, future);
    manager
        .restore_record_timestamp(bls, crate::freshness::RecordTimestamp::admit(u64::MAX, 1_000));
    manager.add_bootstrap_peer(bls, random_network_info());
    let (mut corrected, rpc) = random_network_info_with_rpc();
    corrected.timestamp = u64::MAX - 1;
    let timestamp = crate::freshness::RecordTimestamp::admit(corrected.timestamp, 1_000);
    manager.add_discovered_peer_with_timestamp(bls, corrected.clone(), timestamp);
    assert_eq!(manager.record_timestamp(&bls, corrected.timestamp), Some(timestamp));
    let cached = manager.known_peers.get(&bls).ok_or("missing corrected record")?;
    assert_eq!(cached.pubkey, corrected.pubkey);
    assert_eq!(cached.multiaddrs, corrected.multiaddrs);
    assert_eq!(cached.rpc, Some(rpc));
    assert_eq!(
        manager.auth_to_peer(bls).map(|(peer, _)| peer),
        Some(corrected.pubkey.clone().into())
    );
    manager.update_committees(HashSet::new(), HashSet::new(), HashSet::new());
    assert!(manager.known_peers.contains_key(&bls), "pinned correction survives rotation");
    assert!(manager.known_timestamps.contains_key(&bls));
    Ok(())
}

#[tokio::test]
async fn test_learned_pinned_record_not_regressed_by_older_query_result() {
    // Same invariant on the `get_record` result path: a single stale responder must not regress
    // a learned record held under a pinned key.
    let mut peer_manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([79; 32])).public();
    peer_manager.update_committees(HashSet::new(), HashSet::from([bls]), HashSet::new());
    peer_manager.add_bootstrap_peer(bls, random_network_info());

    let (mut real, rpc) = random_network_info_with_rpc();
    real.timestamp = 1_000;
    let real_addrs = real.multiaddrs.clone();
    peer_manager.add_discovered_peer(bls, real);
    assert!(!peer_manager.stub_records.contains(&bls), "stub cleared after learning");

    let mut older = random_network_info();
    older.timestamp = 999;
    assert_ne!(older.multiaddrs, real_addrs, "addresses must differ for this test");
    peer_manager.add_discovered_peer(bls, older);

    let cached = peer_manager.known_peers.get(&bls).expect("record cached");
    assert_eq!(cached.timestamp, 1_000, "older query result must not regress the timestamp");
    assert_eq!(cached.multiaddrs, real_addrs, "older query result must not regress multiaddrs");
    assert_eq!(cached.rpc, Some(rpc), "older query result must not drop the advertised rpc");
}

/// Resolution observations follow learned records, exclude self, and replace all three slots.
#[tokio::test]
async fn committee_convergence_tracks_resolution_and_rotation() {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let mut manager = create_test_peer_manager(None);
    let [local, learned, stub, missing, incoming] = [101, 102, 103, 104, 105]
        .map(|seed| *BlsKeypair::generate(&mut StdRng::from_seed([seed; 32])).public());
    let (info, _) = random_network_info_with_rpc();
    manager.add_restored_peer(learned, info);
    let (stub_info, _) = random_network_info_with_rpc();
    manager.add_known_peer(stub, stub_info.clone());
    manager.update_committees(
        HashSet::from([local, learned]),
        HashSet::from([learned, stub, missing]),
        HashSet::from([stub, incoming]),
    );
    metrics::with_local_recorder(&recorder, || manager.observe_committee_resolution(local));
    // The debugging recorder drains every gauge when taking a snapshot.
    let observations = std::cell::RefCell::new(snapshotter.snapshot().into_vec());
    let refresh = || *observations.borrow_mut() = snapshotter.snapshot().into_vec();
    let gauge = |name: &str, slot: &str| {
        observations.borrow().iter().find_map(|(key, _, _, value)| {
            (key.key().name() == name
                && key.key().labels().count() == 2
                && key.key().labels().any(|label| label.key() == "slot" && label.value() == slot))
            .then_some(value)
            .and_then(|value| match value {
                DebugValue::Gauge(value) => Some(value.0),
                DebugValue::Counter(_) | DebugValue::Histogram(_) => None,
            })
        })
    };
    assert_eq!(gauge("tn_network.committee_required_members", "previous"), Some(1.0));
    assert_eq!(gauge("tn_network.committee_unresolved_members", "previous"), Some(0.0));
    assert_eq!(gauge("tn_network.committee_required_members", "current"), Some(3.0));
    assert_eq!(gauge("tn_network.committee_unresolved_members", "current"), Some(2.0));
    assert_eq!(gauge("tn_network.committee_unresolved_members", "next"), Some(2.0));
    let snapshot = manager.committee_rpc_snapshot();
    assert_eq!(snapshot.members().len(), 3);
    assert_eq!(
        snapshot.rpcs().iter().map(|(key, _)| *key).collect::<HashSet<_>>(),
        HashSet::from([learned])
    );
    // Accepting verified metadata upgrades a stub without requiring a restart.
    manager.add_restored_peer(stub, stub_info);
    metrics::with_local_recorder(&recorder, || manager.observe_committee_resolution(local));
    refresh();
    assert_eq!(gauge("tn_network.committee_unresolved_members", "current"), Some(1.0));
    assert_eq!(manager.committee_rpc_snapshot().rpcs().len(), 2);
    manager.update_committees(HashSet::from([learned]), HashSet::from([incoming]), HashSet::new());
    metrics::with_local_recorder(&recorder, || manager.observe_committee_resolution(local));
    refresh();
    assert_eq!(gauge("tn_network.committee_required_members", "current"), Some(1.0));
    assert_eq!(gauge("tn_network.committee_unresolved_members", "current"), Some(1.0));
    assert_eq!(gauge("tn_network.committee_required_members", "next"), Some(0.0));
    assert!(manager.committee_rpc_snapshot().rpcs().is_empty());
}

/// Build a [`NetworkInfo`] like [`random_network_info`], but advertising a valid [`RpcInfo`].
fn random_network_info_with_rpc() -> (NetworkInfo, RpcInfo) {
    let rpc = RpcInfo {
        http: "https://validator.example.com:8545/".parse().expect("http url"),
        ws: Some("wss://validator.example.com:8546/".parse().expect("ws url")),
    };
    let mut info = random_network_info();
    info.rpc = Some(rpc.clone());
    (info, rpc)
}

#[tokio::test]
async fn test_current_committee_rpcs_scoped_to_current_committee() {
    let mut peer_manager = create_test_peer_manager(None);

    // a pinned rpc-advertising peer; pinning keeps its record through committee rotation
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([21; 32])).public();
    let (info, rpc) = random_network_info_with_rpc();
    peer_manager.add_known_peer(bls, info);

    // known and advertising, but not a current-committee member: excluded
    assert!(
        peer_manager.current_committee_rpcs().is_empty(),
        "pinned non-committee peer must not appear in the snapshot"
    );

    // once the peer joins the current committee its advertised rpc is returned
    peer_manager.update_committees(HashSet::new(), HashSet::from([bls]), HashSet::new());
    assert_eq!(
        peer_manager.current_committee_rpcs(),
        vec![(bls, rpc)],
        "current-committee member's advertised rpc must be returned"
    );
}

#[tokio::test]
async fn test_current_committee_rpcs_excludes_previous_and_next_only_members() {
    let mut peer_manager = create_test_peer_manager(None);
    let mut rng = StdRng::from_seed([22; 32]);

    // rpc-advertising peers with known records, seeded only into previous and next
    let previous_bls = *BlsKeypair::generate(&mut rng).public();
    let next_bls = *BlsKeypair::generate(&mut rng).public();
    let (previous_info, _) = random_network_info_with_rpc();
    let (next_info, _) = random_network_info_with_rpc();
    peer_manager.add_known_peer(previous_bls, previous_info);
    peer_manager.add_known_peer(next_bls, next_info);
    peer_manager.update_committees(
        HashSet::from([previous_bls]),
        HashSet::new(),
        HashSet::from([next_bls]),
    );
    // isolate the call under test from anything update_committees emitted
    collect_all_events(&mut peer_manager);

    // neither the outgoing nor the incoming member appears in the snapshot
    assert!(
        peer_manager.current_committee_rpcs().is_empty(),
        "previous/next-only members must not appear in the snapshot"
    );
    // and no discovery is triggered: the current committee has no missing records
    let events = collect_all_events(&mut peer_manager);
    let missing_events = extract_events(&events, |e| matches!(e, PeerEvent::MissingAuthorities(_)));
    assert!(
        missing_events.is_empty(),
        "previous/next-only members must not trigger discovery from the snapshot call"
    );
}

/// A signed record without RPC resolves a bootstrap stub and stops metadata discovery.
#[tokio::test]
async fn test_current_committee_rpcs_ignores_members_without_advertised_rpc() {
    let mut peer_manager = create_test_peer_manager(None);

    // A configured dial hint is upgraded by a record that actually advertises no RPC.
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([23; 32])).public();
    let record = random_network_info();
    peer_manager.add_bootstrap_peer(bls, record.clone());
    peer_manager.update_committees(HashSet::new(), HashSet::from([bls]), HashSet::new());
    peer_manager.add_discovered_peer(bls, record.clone());
    // Reapplying bootstrap configuration must not turn a resolved record back into a stub.
    peer_manager.add_bootstrap_peer(bls, record);
    // isolate the call under test from anything update_committees emitted
    collect_all_events(&mut peer_manager);

    // the member advertised nothing, so it is excluded from the snapshot ...
    assert!(
        peer_manager.current_committee_rpcs().is_empty(),
        "member without advertised rpc must be excluded"
    );
    // ... and its record is learned, so no futile re-discovery is triggered
    let events = collect_all_events(&mut peer_manager);
    let missing_events = extract_events(&events, |e| matches!(e, PeerEvent::MissingAuthorities(_)));
    assert!(
        missing_events.is_empty(),
        "a learned record without rpc must not trigger discovery from the snapshot call"
    );
}

/// All operator-provisioned insertion paths leave signed metadata eligible for discovery.
#[tokio::test]
async fn test_current_committee_rpcs_fetches_provisioned_records() {
    let mut peer_manager = create_test_peer_manager(None);
    let mut rng = StdRng::from_seed([25; 32]);
    let bootstrap = *BlsKeypair::generate(&mut rng).public();
    let explicit = *BlsKeypair::generate(&mut rng).public();
    let trusted = *BlsKeypair::generate(&mut rng).public();
    let current = HashSet::from([bootstrap, explicit, trusted]);
    let (reply, _reply_rx) = tokio::sync::oneshot::channel();
    peer_manager.add_bootstrap_peer(bootstrap, random_network_info());
    peer_manager.add_known_peer(explicit, random_network_info());
    peer_manager.add_trusted_peer_and_dial(trusted, random_network_info(), reply);
    peer_manager.update_committees(HashSet::new(), current.clone(), HashSet::new());
    collect_all_events(&mut peer_manager);

    assert!(peer_manager.current_committee_rpcs().is_empty());
    let events = collect_all_events(&mut peer_manager);
    assert!(
        events.iter().any(|event| matches!(
            event,
            PeerEvent::MissingAuthorities(keys)
                if keys.iter().copied().collect::<HashSet<_>>() == current
        )),
        "configured dial hints must not suppress signed-record discovery"
    );
}

/// A late observer can fetch an older signed record after learning only bootstrap dial hints.
#[tokio::test]
async fn test_current_committee_rpcs_upgrades_late_bootstrap_record() {
    let mut peer_manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([26; 32])).public();
    let (mut record, rpc) = random_network_info_with_rpc();
    record.timestamp = 5_000;
    let mut bootstrap = record.clone();
    bootstrap.timestamp = 10_000;
    bootstrap.rpc = None;
    peer_manager.add_bootstrap_peer(bls, bootstrap.clone());
    peer_manager.update_committees(HashSet::new(), HashSet::from([bls]), HashSet::new());
    collect_all_events(&mut peer_manager);

    assert!(peer_manager.current_committee_rpcs().is_empty());
    let events = collect_all_events(&mut peer_manager);
    assert!(
        events.iter().any(|event| matches!(
            event,
            PeerEvent::MissingAuthorities(keys) if keys.as_slice() == [bls]
        )),
        "the late observer must request the validator's signed RPC advertisement"
    );

    peer_manager.find_authorities(vec![bls]);
    let events = collect_all_events(&mut peer_manager);
    assert!(
        events.iter().any(|event| matches!(
            event,
            PeerEvent::MissingAuthorities(keys) if keys.as_slice() == [bls]
        )),
        "explicit authority discovery must also upgrade configured dial hints"
    );

    peer_manager.add_discovered_peer(bls, record);
    peer_manager.add_bootstrap_peer(bls, bootstrap);
    assert_eq!(peer_manager.current_committee_rpcs(), vec![(bls, rpc)]);
    let events = collect_all_events(&mut peer_manager);
    assert!(
        !events.iter().any(|event| matches!(event, PeerEvent::MissingAuthorities(_))),
        "a resolved bootstrap record must stop triggering metadata discovery"
    );
}

#[tokio::test]
async fn test_current_committee_rpcs_triggers_discovery_for_missing_records() {
    let mut peer_manager = create_test_peer_manager(None);

    // a current-committee member whose node record was never discovered
    let unknown_bls = *BlsKeypair::generate(&mut StdRng::from_seed([24; 32])).public();
    peer_manager.update_committees(HashSet::new(), HashSet::from([unknown_bls]), HashSet::new());
    // drain the MissingAuthorities that update_committees itself emitted so the assertions
    // below observe only what the snapshot call emits
    collect_all_events(&mut peer_manager);

    // no record means no rpc entry, but the call re-triggers kad discovery for the member
    assert!(
        peer_manager.current_committee_rpcs().is_empty(),
        "member without a record has no rpc to report"
    );
    let events = collect_all_events(&mut peer_manager);
    let missing_events = extract_events(&events, |e| matches!(e, PeerEvent::MissingAuthorities(_)));
    assert!(missing_events.len() == 1, "expect one fresh missing authorities event");
    assert_matches!(
        missing_events.first().unwrap(),
        PeerEvent::MissingAuthorities(missing) if *missing == [unknown_bls]
    );
}

#[tokio::test]
async fn test_current_committee_rpcs_rediscovers_members_held_as_bootstrap_stub() {
    // A bootstrap stub is a config-derived dial hint, not the peer's advertisement record: it
    // carries no rpc and says nothing about whether the peer advertises one. A current member
    // held only as a stub must be chased exactly like an unknown member, and the chase must go
    // quiet once the real record lands.
    let mut peer_manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([59; 32])).public();

    // the cold-store bootstrap stub for a current-committee member
    peer_manager.add_bootstrap_peer(bls, random_network_info());
    peer_manager.update_committees(HashSet::new(), HashSet::from([bls]), HashSet::new());
    // isolate the call under test from anything update_committees emitted
    collect_all_events(&mut peer_manager);

    // the stub has no rpc to report ...
    assert!(
        peer_manager.current_committee_rpcs().is_empty(),
        "bootstrap stub has no rpc to report"
    );
    // ... and, being unlearned, re-triggers kad discovery for the member
    let events = collect_all_events(&mut peer_manager);
    let missing_events = extract_events(&events, |e| matches!(e, PeerEvent::MissingAuthorities(_)));
    assert_eq!(missing_events.len(), 1, "expect one missing authorities event for the stub");
    assert_matches!(
        missing_events.first().unwrap(),
        PeerEvent::MissingAuthorities(missing) if *missing == [bls]
    );

    // the peer's real record arrives via kad: the snapshot converges and the chase stops
    let (real, rpc) = random_network_info_with_rpc();
    peer_manager.add_discovered_peer(bls, real);
    assert_eq!(
        peer_manager.current_committee_rpcs(),
        vec![(bls, rpc)],
        "learned record's rpc must be returned"
    );
    let events = collect_all_events(&mut peer_manager);
    let missing_events = extract_events(&events, |e| matches!(e, PeerEvent::MissingAuthorities(_)));
    assert!(missing_events.is_empty(), "a learned record must not be re-discovered");
}

#[tokio::test]
async fn test_current_committee_rpcs_no_rediscovery_for_learned_record_without_rpc() {
    // Chasing is keyed on "is the record learned?", not "does it carry an rpc?": a validator
    // that genuinely advertises nothing must not cause kad churn, including one whose stub was
    // replaced by an rpc-less learned record.
    let mut peer_manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([61; 32])).public();

    // the member starts as a bootstrap stub, so it is chased ...
    peer_manager.add_bootstrap_peer(bls, random_network_info());
    peer_manager.update_committees(HashSet::new(), HashSet::from([bls]), HashSet::new());
    collect_all_events(&mut peer_manager);

    // ... until its own signed record arrives, advertising no rpc
    peer_manager.add_discovered_peer(bls, random_network_info());
    collect_all_events(&mut peer_manager);

    assert!(
        peer_manager.current_committee_rpcs().is_empty(),
        "member without advertised rpc must be excluded"
    );
    let events = collect_all_events(&mut peer_manager);
    let missing_events = extract_events(&events, |e| matches!(e, PeerEvent::MissingAuthorities(_)));
    assert!(
        missing_events.is_empty(),
        "a learned record without rpc must not trigger discovery from the snapshot call"
    );
}

#[tokio::test]
async fn test_find_authorities_chases_bootstrap_stubs() {
    // `find_authorities` shares the unlearned predicate with `trigger_missing_authorities`: a
    // bootstrap stub is reported as missing until the peer's own record replaces it.
    let mut peer_manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([67; 32])).public();

    peer_manager.add_bootstrap_peer(bls, random_network_info());
    collect_all_events(&mut peer_manager);

    // the stub is chased
    peer_manager.find_authorities(vec![bls]);
    let events = collect_all_events(&mut peer_manager);
    let missing_events = extract_events(&events, |e| matches!(e, PeerEvent::MissingAuthorities(_)));
    assert_eq!(missing_events.len(), 1, "find_authorities emits one event");
    assert_matches!(
        missing_events.first().unwrap(),
        PeerEvent::MissingAuthorities(missing) if *missing == [bls]
    );

    // the peer's real record arrives via kad (admitted because the key is now a committee member)
    peer_manager.update_committees(HashSet::new(), HashSet::from([bls]), HashSet::new());
    collect_all_events(&mut peer_manager);
    let (real, _) = random_network_info_with_rpc();
    peer_manager.add_discovered_peer(bls, real);

    // `find_authorities` always emits one event; its payload is now empty
    peer_manager.find_authorities(vec![bls]);
    let events = collect_all_events(&mut peer_manager);
    let missing_events = extract_events(&events, |e| matches!(e, PeerEvent::MissingAuthorities(_)));
    assert_eq!(missing_events.len(), 1, "find_authorities emits one event");
    assert_matches!(
        missing_events.first().unwrap(),
        PeerEvent::MissingAuthorities(missing) if missing.is_empty()
    );
}

#[tokio::test]
async fn test_bootstrap_peer_does_not_mark_learned_record_as_stub() {
    // `add_bootstrap_peer` never overwrites an existing record, so it must not mark a learned
    // record as a stub either: doing so would make discovery chase a record it already holds.
    let mut peer_manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([71; 32])).public();

    // the member's own record is learned first (e.g. a warm kad store)
    peer_manager.update_committees(HashSet::new(), HashSet::from([bls]), HashSet::new());
    let (learned, rpc) = random_network_info_with_rpc();
    peer_manager.add_discovered_peer(bls, learned);
    collect_all_events(&mut peer_manager);

    // then the operator's bootstrap config lands for the same key
    peer_manager.add_bootstrap_peer(bls, random_network_info());
    assert!(!peer_manager.stub_records.contains(&bls), "learned record must stay learned");
    assert!(peer_manager.pinned_peers.contains(&bls), "bootstrap peer must be pinned");

    // the learned rpc is still reported and the member is not chased
    assert_eq!(peer_manager.current_committee_rpcs(), vec![(bls, rpc)]);
    let events = collect_all_events(&mut peer_manager);
    let missing_events = extract_events(&events, |e| matches!(e, PeerEvent::MissingAuthorities(_)));
    assert!(missing_events.is_empty(), "a learned record must not be re-discovered");
}

#[tokio::test]
async fn test_register_outgoing_connection() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = PeerId::random();
    let multiaddr = create_multiaddr(None);

    // Create a oneshot channel
    let (sender, receiver) = oneshot::channel();

    // Register dial attempt
    peer_manager.register_dial_attempt(peer_id, Some(sender));

    // Register outgoing connection
    let connection = ConnectionType::OutgoingConnection { multiaddr: multiaddr.clone() };
    assert!(peer_manager.register_peer_connection(&peer_id, connection));

    // Verify dial success was sent
    let result = timeout(Duration::from_millis(500), receiver).await.unwrap().unwrap();
    assert!(result.is_ok());

    // Verify peer is connected
    assert!(peer_manager.is_connected(&peer_id));
}

#[tokio::test]
async fn test_peer_limit_reached() {
    let mut peer_manager = create_test_peer_manager(None);

    // Create many connected peers to reach the limit
    let mut peer_ids = Vec::new();
    for _ in 0..50 {
        let peer_id = register_peer(&mut peer_manager, None);
        peer_ids.push(peer_id);
    }

    // Create endpoint for inbound connection
    let multiaddr = create_multiaddr(None);
    let endpoint = ConnectedPoint::Listener {
        local_addr: multiaddr.clone(),
        send_back_addr: multiaddr.clone(),
    };

    // Check if peer limit is reached
    assert!(peer_manager.peer_limit_reached(&endpoint), "Peer limit should be reached");
}

#[tokio::test]
async fn test_peers_for_exchange() {
    let mut peer_manager = create_test_peer_manager(None);

    // Register some peers
    for i in 0..5 {
        let network_key: NetworkPublicKey = NetworkKeypair::generate_ed25519().public().into();
        let peer_id: PeerId = network_key.clone().into();
        let addr = create_multiaddr(None);

        let multiaddr = addr.clone();
        let connection = ConnectionType::IncomingConnection { multiaddr };
        assert!(peer_manager.register_peer_connection(&peer_id, connection));
        let mut rng = StdRng::from_seed([i; 32]);
        let bls = *BlsKeypair::generate(&mut rng).public();
        peer_manager.add_known_peer(
            bls,
            NetworkInfo {
                pubkey: network_key,
                multiaddrs: vec![addr],
                timestamp: now(),
                rpc: None,
            },
        );
    }

    // Get peers for exchange
    let exchange = peer_manager.peers_for_exchange();

    // Verify we have peers in the exchange
    assert!(!exchange.0.is_empty(), "Should have peers for exchange");

    // Each peer should have their multiaddr in the exchange
    for (_, (_, addrs)) in exchange.into_iter() {
        assert!(!addrs.is_empty(), "Each peer should have at least one multiaddr");
    }
}

#[tokio::test]
async fn test_banned_peer_dial_fails_and_ip_ban() {
    let mut peer_manager = create_test_peer_manager(None);
    let ip = random_ip_addr();
    let multiaddr = create_multiaddr(Some(ip));
    let peer_id = register_peer(&mut peer_manager, Some(multiaddr.clone()));

    // Initially IP is not banned
    assert!(!peer_manager.is_ip_banned(&ip));

    // Apply fatal penalty
    peer_manager.process_penalty(peer_id, Penalty::Fatal);

    // Clear events
    collect_all_events(&mut peer_manager);

    // Register disconnection to finalize the first ban for ip
    peer_manager.register_disconnected(&peer_id);
    assert!(!peer_manager.is_ip_banned(&ip));

    // Clear events
    let events = collect_all_events(&mut peer_manager);

    // there should be a banned event
    let banned_events = extract_events(&events, |e| matches!(e, PeerEvent::Banned(_)));
    assert!(
        matches!(
            banned_events.first().unwrap(), PeerEvent::Banned(id) if *id == peer_id
        ),
        "Expected banned event after fatal penalty"
    );

    // assert behavior stops connection
    let connection_id = ConnectionId::new_unchecked(0);
    let local = create_multiaddr(None);

    // handle banned peer id trying to reconnect
    let reconnect_attempt = peer_manager.handle_established_inbound_connection(
        connection_id,
        peer_id,
        &local,
        &multiaddr,
    );

    // assert inbound connection fails
    assert!(reconnect_attempt.is_err());

    // register different malicious peer id from same ip
    let peer_id = PeerId::random();
    let connection = ConnectionType::IncomingConnection { multiaddr: multiaddr.clone() };
    assert!(peer_manager.register_peer_connection(&peer_id, connection));

    // apply fatal penalty
    peer_manager.process_penalty(peer_id, Penalty::Fatal);

    // Register disconnection to finalize the first ban for ip
    peer_manager.register_disconnected(&peer_id);

    // verify IP is now banned after second peer banned from ip
    assert!(peer_manager.is_ip_banned(&ip));

    // assert pending dial attempt fails
    let dial_attempt =
        peer_manager.handle_pending_inbound_connection(connection_id, &local, &multiaddr);
    assert!(dial_attempt.is_err());
}

// Regression: a peer whose reputation is Banned but whose ConnectionStatus
// has been flipped back to Disconnected (via the Unbanned transition) must
// NOT be dialable. Pre-fix `can_dial` only consulted status + the
// temporarily_banned LRU, so it returned `true` here and `kad` was free to
// re-dial the banned peer.
#[tokio::test]
async fn test_can_dial_rejects_reputation_banned_disconnected_peer() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = register_peer(&mut peer_manager, None);

    // drive peer to reputation=Banned, ConnectionStatus=Banned
    peer_manager.process_penalty(peer_id, Penalty::Fatal);
    peer_manager.register_disconnected(&peer_id);
    assert!(peer_manager.peer_banned(&peer_id));

    // flip ConnectionStatus Banned -> Disconnected without touching reputation
    let _ = peer_manager.peers.update_connection_status(&peer_id, NewConnectionStatus::Unbanned);

    // clear temporarily_banned to isolate the rep-based ban check
    peer_manager.temporarily_banned.remove(&peer_id);

    // sanity: state is rep-banned + Disconnected + not temp-banned
    assert!(!peer_manager.temporarily_banned.contains(&peer_id));
    assert!(peer_manager.peer_banned(&peer_id), "rep+IP ban predicate still flags peer");
    assert!(
        peer_manager.peers.can_dial(&peer_id),
        "low-level can_dial returns true for Disconnected status"
    );

    // The unified can_dial must reject the dial because reputation is Banned.
    assert!(
        !peer_manager.can_dial(&peer_id),
        "can_dial must reject reputation-banned peer in Disconnected status"
    );
}

// Regression: `PeerAction::Ban` must arm `temporarily_banned`, matching the
// behavior of `Disconnect`/`DisconnectWithPX`. Without this, a peer that
// transitions directly into the banned state via `process_ban` would slip
// through the temp-ban LRU veto.
#[tokio::test]
async fn test_peer_action_ban_arms_temporarily_banned() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = register_peer(&mut peer_manager, None);

    assert!(!peer_manager.temporarily_banned.contains(&peer_id));

    peer_manager.apply_peer_action(peer_id, PeerAction::Ban(Vec::new()));

    assert!(
        peer_manager.temporarily_banned.contains(&peer_id),
        "PeerAction::Ban must arm temporarily_banned"
    );
}

// A ban admission that overflows the bounded temporarily-banned cache must unban the evicted
// oldest peer, mirroring the age-based eviction path. Otherwise the evicted peer would linger on
// the gossipsub blacklist (installed via the `Banned` event) after leaving the reconnection cache.
#[tokio::test]
async fn test_size_cap_eviction_emits_unbanned() {
    let mut network_config = NetworkConfig::default();
    network_config.peer_config_mut().max_temporarily_banned_peers = 2;
    let mut peer_manager = create_test_peer_manager(Some(network_config));

    // ban three distinct peers into a cache capped at two; the first (oldest) is evicted.
    let peers: Vec<PeerId> = (0..3).map(|_| PeerId::random()).collect();
    peers.iter().for_each(|&peer| {
        peer_manager.apply_peer_action(peer, PeerAction::Ban(Vec::new()));
    });

    // occupancy never exceeds the cap and the oldest peer was evicted.
    assert_eq!(peer_manager.temporarily_banned.len(), 2, "cache must stay within its size cap");
    assert!(
        !peer_manager.temporarily_banned.contains(&peers[0]),
        "the oldest peer must be evicted on overflow"
    );

    // the evicted oldest peer is unbanned, so downstream blacklist state is released for it.
    let events = collect_all_events(&mut peer_manager);
    let unbanned = extract_events(&events, |e| matches!(e, PeerEvent::Unbanned(_)));
    assert!(
        unbanned.iter().any(|e| matches!(e, PeerEvent::Unbanned(id) if *id == peers[0])),
        "cap eviction must emit PeerEvent::Unbanned for the evicted oldest peer"
    );
}

// Regression: an in-flight dial whose peer became banned mid-dial must be
// rejected at `handle_pending_outbound_connection`. Pre-fix, the
// `dial_attempt_already_registered` short-circuit returned `Ok(vec![])` with
// no ban check, leaving the dial to fail later at the established stage and
// triggering a tight retry loop.
#[tokio::test]
async fn test_pending_outbound_rejected_when_dialing_state_and_banned() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = PeerId::random();

    // put peer into Dialing state so `dial_attempt_already_registered` returns true
    peer_manager.register_dial_attempt(peer_id, None);
    assert!(peer_manager.dial_attempt_already_registered(&peer_id));

    // ban the peer mid-dial via temp-ban LRU
    peer_manager.temporarily_banned.insert(peer_id);
    assert!(peer_manager.peer_banned(&peer_id));

    let connection_id = ConnectionId::new_unchecked(0);
    let result = peer_manager.handle_pending_outbound_connection(
        connection_id,
        Some(peer_id),
        &[],
        Endpoint::Dialer,
    );

    assert!(
        result.is_err(),
        "pending outbound connection must be denied for banned peer in Dialing state"
    );
}

#[test]
fn test_extract_ip_from_multiaddr() {
    // test ipv4
    let ipv4 = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1));
    let addr = Multiaddr::empty().with(ipv4.into()).with(Protocol::Tcp(8080));
    assert_eq!(PeerManager::extract_ip_from_multiaddr(&addr), Some(ipv4));

    // test ipv6
    let ipv6 = IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 1));
    let addr = Multiaddr::empty().with(ipv6.into()).with(Protocol::Tcp(8080));
    assert_eq!(PeerManager::extract_ip_from_multiaddr(&addr), Some(ipv6));

    // test no ip (e.g., only tcp)
    let addr = Multiaddr::empty().with(Protocol::Tcp(8080));
    assert_eq!(PeerManager::extract_ip_from_multiaddr(&addr), None);

    // test unsupported protocol
    let addr = Multiaddr::empty().with(Protocol::Dns("example.com".into()));
    assert_eq!(PeerManager::extract_ip_from_multiaddr(&addr), None);
}

#[tokio::test]
async fn test_has_valid_unbanned_ips_with_valid_ips() {
    let peer_manager = create_test_peer_manager(None);
    let addr = create_multiaddr(None);
    assert!(peer_manager.has_valid_unbanned_ips(&[addr]));
}

#[tokio::test]
async fn test_has_valid_unbanned_ips_with_no_valid_ips() {
    let peer_manager = create_test_peer_manager(None);
    let addr = Multiaddr::empty().with(Protocol::Tcp(8080)); // No IP

    assert!(!peer_manager.has_valid_unbanned_ips(&[addr]));
}

#[tokio::test]
async fn test_has_valid_unbanned_ips_with_banned_ip() {
    let mut peer_manager = create_test_peer_manager(None);
    let addr = create_multiaddr(None);
    let peer_id = PeerId::random();

    // connect and ban the peer to ban the ip
    let connection = ConnectionType::IncomingConnection { multiaddr: addr.clone() };
    peer_manager.register_peer_connection(&peer_id, connection);
    peer_manager.process_penalty(peer_id, Penalty::Fatal);
    peer_manager.register_disconnected(&peer_id);

    // create another peer with same ip (need 2 peers from same ip for ip ban)
    let peer_id2 = PeerId::random();
    let connection2 = ConnectionType::IncomingConnection { multiaddr: addr.clone() };
    peer_manager.register_peer_connection(&peer_id2, connection2);
    peer_manager.process_penalty(peer_id2, Penalty::Fatal);
    peer_manager.register_disconnected(&peer_id2);

    // IP should be banned
    assert!(!peer_manager.has_valid_unbanned_ips(&[addr]));
}

#[tokio::test]
async fn test_has_valid_unbanned_ips_early_return_on_banned() {
    let mut peer_manager = create_test_peer_manager(None);
    let banned_ip = random_ip_addr();
    let valid_ip = random_ip_addr();

    // ban the first ip
    let peer_id = PeerId::random();
    let addr1 = create_multiaddr(Some(banned_ip));
    let connection = ConnectionType::IncomingConnection { multiaddr: addr1.clone() };
    peer_manager.register_peer_connection(&peer_id, connection);
    peer_manager.process_penalty(peer_id, Penalty::Fatal);
    peer_manager.register_disconnected(&peer_id);

    let peer_id2 = PeerId::random();
    let connection2 = ConnectionType::IncomingConnection { multiaddr: addr1.clone() };
    peer_manager.register_peer_connection(&peer_id2, connection2);
    peer_manager.process_penalty(peer_id2, Penalty::Fatal);
    peer_manager.register_disconnected(&peer_id2);

    // create multiaddrs with banned ip first, valid ip second
    let addr2 = create_multiaddr(Some(valid_ip));

    // should return false on first banned ip (early return)
    assert!(!peer_manager.has_valid_unbanned_ips(&[addr1, addr2]));
}

#[tokio::test]
async fn test_process_peers_for_discovery_filters_duplicates() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = PeerId::random();
    let addr = create_multiaddr(None);
    let peer_info = PeerInfo { peer_id, addrs: vec![addr.clone()] };

    // add same peer twice
    peer_manager.process_peers_for_discovery(vec![peer_info.clone()]);
    peer_manager.process_peers_for_discovery(vec![peer_info.clone()]);

    // should only have one entry
    assert_eq!(peer_manager.discovery_peers.len(), 1);
    assert_eq!(peer_manager.discovery_peers.remove(&peer_id), Some(vec![addr]));
}

// Regression (issue #1252): `process_peers_for_discovery` bounds the set to
// `max_discovery_peers` at insert time, so overshoot never persists until the
// next heartbeat prune. The bound is enforced by random eviction over old and
// new entries alike, never by rejecting newcomers, so no first-come occupant
// can starve fresh kad results out of the pool.
#[tokio::test]
async fn test_process_peers_for_discovery_caps_inserts() {
    let mut peer_manager = create_test_peer_manager(None);
    let max_discovery = peer_manager.config.max_discovery_peers();

    // flood past the cap in a single batch
    let flood: Vec<_> = (0..max_discovery + 10)
        .map(|_| PeerInfo { peer_id: PeerId::random(), addrs: vec![create_multiaddr(None)] })
        .collect();
    peer_manager.process_peers_for_discovery(flood);

    // capped at insert time - no transient overshoot
    assert_eq!(peer_manager.discovery_peers.len(), max_discovery);

    // at the cap, another batch still leaves the set exactly at the cap
    let second_flood: Vec<_> = (0..10)
        .map(|_| PeerInfo { peer_id: PeerId::random(), addrs: vec![create_multiaddr(None)] })
        .collect();
    peer_manager.process_peers_for_discovery(second_flood);
    assert_eq!(peer_manager.discovery_peers.len(), max_discovery);

    // an address update for a tracked peer replaces its entry without growing
    // the set, and with no excess nothing is evicted
    let tracked_id = peer_manager.discovery_peers.keys().next().copied();
    let new_addr = create_multiaddr(None);
    tracked_id.into_iter().for_each(|tracked_id| {
        peer_manager.process_peers_for_discovery(vec![PeerInfo {
            peer_id: tracked_id,
            addrs: vec![new_addr.clone()],
        }]);
        assert_eq!(peer_manager.discovery_peers.len(), max_discovery);
        assert_eq!(peer_manager.discovery_peers.remove(&tracked_id), Some(vec![new_addr.clone()]));
    });
}

// Regression (issue #777 Part B): the node's own peer id must never be added to
// the discovery feed. A self entry (learned via kad closest-peers or peer
// exchange) would otherwise be selected for a self-dial during the heartbeat.
#[tokio::test]
async fn test_self_id_filtered_from_discovery() {
    let mut peer_manager = create_test_peer_manager(None);
    let local = peer_manager.local_peer_id;
    let other = PeerId::random();
    let addr = create_multiaddr(None);

    // our own id is not eligible; a normal peer is
    assert!(!peer_manager
        .eligible_for_discovery(&PeerInfo { peer_id: local, addrs: vec![addr.clone()] }, None));
    assert!(peer_manager
        .eligible_for_discovery(&PeerInfo { peer_id: other, addrs: vec![addr.clone()] }, None));

    // feeding self + a normal peer through the discovery sink registers only the
    // normal peer
    peer_manager.process_peers_for_discovery(vec![
        PeerInfo { peer_id: local, addrs: vec![addr.clone()] },
        PeerInfo { peer_id: other, addrs: vec![addr.clone()] },
    ]);
    assert!(!peer_manager.discovery_peers.contains_key(&local));
    assert_eq!(peer_manager.discovery_peers.remove(&other), Some(vec![addr]));
}

// Regression (issue #777 Part B): routing the node's own peer id through the
// dial path is a no-op (no dial request, no self-penalty) and reports success so
// retrying callers do not treat it as a failure.
#[tokio::test]
async fn test_self_dial_request_is_noop() {
    let mut peer_manager = create_test_peer_manager(None);
    let local = peer_manager.local_peer_id;
    // mirror the observed hairpin address (192.168.8.1)
    let hairpin = create_multiaddr(Some(IpAddr::V4(Ipv4Addr::new(192, 168, 8, 1))));
    let (sender, receiver) = oneshot::channel();

    peer_manager.dial_peer(local, vec![hairpin], Some(sender));

    // no dial request was queued
    assert!(peer_manager.next_dial_request().is_none());
    // the caller is told the no-op succeeded (so `dial_peer_bls` does not retry)
    let result = timeout(Duration::from_millis(500), receiver).await.unwrap().unwrap();
    assert!(result.is_ok());
    // the node never scored or tracked itself
    assert!(!peer_manager.peer_banned(&local));
    assert!(peer_manager.peer_score(&local).is_none());
}

// Regression (issue #777 Part B): a penalty targeting the node's own id is a
// no-op, even a `Fatal` one — a self-connection can never ban the node.
#[tokio::test]
async fn test_self_penalty_is_noop() {
    let mut peer_manager = create_test_peer_manager(None);
    let local = peer_manager.local_peer_id;

    peer_manager.process_penalty(local, Penalty::Fatal);

    assert!(!peer_manager.peer_banned(&local));
    assert!(peer_manager.peer_score(&local).is_none());
    let events = collect_all_events(&mut peer_manager);
    assert!(extract_events(&events, |e| matches!(e, PeerEvent::Banned(_))).is_empty());
}

// Regression (issue #777 Part B): a self-connection is denied without scoring at
// the connection-establishment handlers. The pending-outbound guard is the
// precise fix for kad auto-dialing our own re-learned record; the established
// handlers are the backstop. A normal peer is still accepted.
#[tokio::test]
async fn test_self_connection_denied() {
    let mut peer_manager = create_test_peer_manager(None);
    let local = peer_manager.local_peer_id;
    let other = PeerId::random();
    let connection_id = ConnectionId::new_unchecked(0);
    let addr = create_multiaddr(None);

    // kad-initiated dial of our own id is denied at the pending stage
    assert!(peer_manager
        .handle_pending_outbound_connection(connection_id, Some(local), &[], Endpoint::Dialer)
        .is_err());
    // a normal peer is allowed to be dialed
    assert!(peer_manager
        .handle_pending_outbound_connection(connection_id, Some(other), &[], Endpoint::Dialer)
        .is_ok());

    // an inbound self-connection (loopback/hairpin) is dropped
    assert!(peer_manager
        .handle_established_inbound_connection(connection_id, local, &addr, &addr)
        .is_err());

    // and no self-penalty was ever recorded by any of the above
    assert!(!peer_manager.peer_banned(&local));
    assert!(peer_manager.peer_score(&local).is_none());
}

#[tokio::test]
async fn test_get_closest_peers_timeout_recovers_partial_peers() {
    // Regression: a kademlia `GetClosestPeers` query that times out still reports
    // the peers it located before expiring, and those peers must reach the
    // discovery pool instead of being discarded along with the failed query.
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = PeerId::random();
    let addr = create_multiaddr(None);
    let peer_info = PeerInfo { peer_id, addrs: vec![addr.clone()] };

    // kademlia surfaces a timeout carrying the closest peers found so far
    let err = GetClosestPeersError::Timeout { key: peer_id.to_bytes(), peers: vec![peer_info] };

    // the recovery helper must hand back exactly the peers the query located
    let recovered = partial_peers_from_get_closest_timeout(err);
    assert_eq!(recovered.len(), 1);

    // feeding them through the discovery sink registers the peer as a discovery
    // candidate, exactly as a successful query would have
    peer_manager.process_peers_for_discovery(recovered);
    assert_eq!(peer_manager.discovery_peers.remove(&peer_id), Some(vec![addr]));
}

#[tokio::test]
async fn test_process_peers_for_discovery_filters_no_valid_ip() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = PeerId::random();
    let invalid_addr = Multiaddr::empty().with(Protocol::Tcp(8080)); // No IP
    let peer_info = PeerInfo { peer_id, addrs: vec![invalid_addr] };

    peer_manager.process_peers_for_discovery(vec![peer_info]);

    // should not be added
    assert_eq!(peer_manager.discovery_peers.len(), 0);
}

#[tokio::test]
async fn test_process_peers_for_discovery_filters_banned_ip() {
    let mut peer_manager = create_test_peer_manager(None);
    let addr = create_multiaddr(None);

    // ban the ip first (need 2 peers from same ip)
    let banned_peer1 = PeerId::random();
    let connection1 = ConnectionType::IncomingConnection { multiaddr: addr.clone() };
    peer_manager.register_peer_connection(&banned_peer1, connection1);
    peer_manager.process_penalty(banned_peer1, Penalty::Fatal);
    peer_manager.register_disconnected(&banned_peer1);

    let banned_peer2 = PeerId::random();
    let connection2 = ConnectionType::IncomingConnection { multiaddr: addr.clone() };
    peer_manager.register_peer_connection(&banned_peer2, connection2);
    peer_manager.process_penalty(banned_peer2, Penalty::Fatal);
    peer_manager.register_disconnected(&banned_peer2);

    // try to add a new peer with banned ip
    let new_peer = PeerId::random();
    let peer_info = PeerInfo { peer_id: new_peer, addrs: vec![addr] };

    peer_manager.process_peers_for_discovery(vec![peer_info]);

    // should not be added
    assert_eq!(peer_manager.discovery_peers.len(), 0);
}

#[tokio::test]
async fn test_process_peers_for_discovery_filters_connected_peers() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = PeerId::random();
    let addr = create_multiaddr(None);

    // connect the peer first
    let connection = ConnectionType::IncomingConnection { multiaddr: addr.clone() };
    peer_manager.register_peer_connection(&peer_id, connection);

    // try to add to discovery
    let peer_info = PeerInfo { peer_id, addrs: vec![addr] };

    peer_manager.process_peers_for_discovery(vec![peer_info]);

    // should not be added (can't dial connected peers)
    assert_eq!(peer_manager.discovery_peers.len(), 0);
}

#[tokio::test]
async fn test_process_peers_for_discovery_filters_dialing_peers() {
    let mut peer_manager = create_test_peer_manager(None);
    let peer_id = PeerId::random();
    let addr = create_multiaddr(Some(random_ip_addr()));

    // register dial attempt
    peer_manager.register_dial_attempt(peer_id, None);

    // try to add to discovery
    let peer_info = PeerInfo { peer_id, addrs: vec![addr] };

    peer_manager.process_peers_for_discovery(vec![peer_info]);

    // should not be added (already dialing)
    assert_eq!(peer_manager.discovery_peers.len(), 0);
}

#[tokio::test]
async fn test_process_peers_for_discovery_accepts_valid_peers() {
    let mut peer_manager = create_test_peer_manager(None);

    // Create multiple valid peers
    let peer1 = PeerInfo {
        peer_id: PeerId::random(),
        addrs: vec![create_multiaddr(Some(random_ip_addr()))],
    };
    let peer2 = PeerInfo {
        peer_id: PeerId::random(),
        addrs: vec![create_multiaddr(Some(random_ip_addr()))],
    };
    let peer3 = PeerInfo {
        peer_id: PeerId::random(),
        addrs: vec![create_multiaddr(Some(random_ip_addr()))],
    };

    peer_manager.process_peers_for_discovery(vec![peer1, peer2, peer3]);

    // all should be added
    assert_eq!(peer_manager.discovery_peers.len(), 3);
}

#[tokio::test]
async fn test_process_peers_for_discovery_mixed_valid_invalid() {
    let mut peer_manager = create_test_peer_manager(None);

    let valid_peer = PeerInfo {
        peer_id: PeerId::random(),
        addrs: vec![create_multiaddr(Some(random_ip_addr()))],
    };

    let invalid_peer_no_ip = PeerInfo {
        peer_id: PeerId::random(),
        addrs: vec![Multiaddr::empty().with(Protocol::Tcp(8080))],
    };

    let connected_peer_id = PeerId::random();
    let addr = create_multiaddr(Some(random_ip_addr()));
    peer_manager.register_peer_connection(
        &connected_peer_id,
        ConnectionType::IncomingConnection { multiaddr: addr.clone() },
    );
    let connected_peer = PeerInfo { peer_id: connected_peer_id, addrs: vec![addr] };

    peer_manager.process_peers_for_discovery(vec![valid_peer, invalid_peer_no_ip, connected_peer]);

    // only the valid peer should be added
    assert_eq!(peer_manager.discovery_peers.len(), 1);
}

#[tokio::test]
async fn test_discovery_heartbeat_filters_ineligible_peers() {
    let mut peer_manager = create_test_peer_manager(None);

    // add a valid peer to discovery
    let valid_peer = PeerId::random();
    let valid_addr = create_multiaddr(None);
    peer_manager.discovery_peers.insert(valid_peer, vec![valid_addr.clone()]);

    // add a peer with no valid ip
    let invalid_peer = PeerId::random();
    let invalid_addr = Multiaddr::empty().with(Protocol::Tcp(8080));
    peer_manager.discovery_peers.insert(invalid_peer, vec![invalid_addr]);

    // add a connected peer (ineligible)
    let connected_peer = PeerId::random();
    let connected_addr = create_multiaddr(None);
    peer_manager.register_peer_connection(
        &connected_peer,
        ConnectionType::IncomingConnection { multiaddr: connected_addr.clone() },
    );
    peer_manager.discovery_peers.insert(connected_peer, vec![connected_addr]);

    // run heartbeat
    peer_manager.discovery_heartbeat();

    // assert valid peer is dialing
    let valid_peer_dial_request =
        peer_manager.dial_requests.pop_front().expect("valid peer dial request");

    assert_matches!(
        valid_peer_dial_request,
        DialRequest { peer_id, multiaddrs, .. }
        if peer_id == valid_peer && multiaddrs == vec![valid_addr]
    );
    // assert all discoveries are empty
    assert!(!peer_manager.discovery_peers.contains_key(&valid_peer));
    assert!(!peer_manager.discovery_peers.contains_key(&invalid_peer));
    assert!(!peer_manager.discovery_peers.contains_key(&connected_peer));
    // assert discovery event emitted
    let event = peer_manager.events.pop_front().expect("discovery event");
    assert_matches!(event, PeerEvent::Discovery);
}

#[tokio::test]
async fn test_discovery_heartbeat_respects_target_peers() {
    let mut peer_manager = create_test_peer_manager(None);

    // connect enough peers to meet target
    let target = peer_manager.config.target_num_peers;
    for _ in 0..target {
        let peer_id = PeerId::random();
        let addr = create_multiaddr(None);
        peer_manager.register_peer_connection(
            &peer_id,
            ConnectionType::IncomingConnection { multiaddr: addr },
        );
    }

    // add max discovery peers
    let target = peer_manager.config.max_discovery_peers();
    for _ in 0..target {
        let discovery_peer = PeerId::random();
        peer_manager.discovery_peers.insert(discovery_peer, vec![create_multiaddr(None)]);
    }

    let initial_discovery_count = peer_manager.discovery_peers.len();

    // run heartbeat
    peer_manager.discovery_heartbeat();

    // should not dial any peers (target reached)
    assert_eq!(peer_manager.dial_requests.len(), 0);
    // do not emit discovery event
    assert_eq!(peer_manager.events.len(), 0);
    // discovery peers should still be in the pool
    assert_eq!(peer_manager.discovery_peers.len(), initial_discovery_count);
}

#[tokio::test]
async fn test_discovery_heartbeat_prunes_excess_peers() {
    let mut peer_manager = create_test_peer_manager(None);
    let max_discovery = peer_manager.config.max_discovery_peers();

    // Add more than max discovery peers
    let excess_count = max_discovery + 10;
    for _ in 0..excess_count {
        let peer_id = PeerId::random();
        peer_manager.discovery_peers.insert(peer_id, vec![create_multiaddr(None)]);
    }

    // too many before heartbeat
    assert!(peer_manager.discovery_peers.len() > max_discovery);

    // run heartbeat
    peer_manager.discovery_heartbeat();

    // should prune down to max (or slightly less if some were dialed)
    assert!(peer_manager.discovery_peers.len() <= max_discovery);
}

#[tokio::test]
async fn test_discovery_heartbeat_removes_banned_ip_peers() {
    let mut peer_manager = create_test_peer_manager(None);
    let addr = create_multiaddr(None);

    // Ban the IP by banning 2 peers from that IP
    let banned_peer1 = PeerId::random();
    peer_manager.register_peer_connection(
        &banned_peer1,
        ConnectionType::IncomingConnection { multiaddr: addr.clone() },
    );
    peer_manager.process_penalty(banned_peer1, Penalty::Fatal);
    peer_manager.register_disconnected(&banned_peer1);

    let banned_peer2 = PeerId::random();
    peer_manager.register_peer_connection(
        &banned_peer2,
        ConnectionType::IncomingConnection { multiaddr: addr.clone() },
    );
    peer_manager.process_penalty(banned_peer2, Penalty::Fatal);
    peer_manager.register_disconnected(&banned_peer2);

    // add a discovery peer with the banned ip
    let discovery_peer = PeerId::random();
    peer_manager.discovery_peers.insert(discovery_peer, vec![addr]);

    // run heartbeat
    peer_manager.discovery_heartbeat();

    // discovery peer with banned ip should be removed
    assert!(!peer_manager.discovery_peers.contains_key(&discovery_peer));
}

/// The cheap-work bound remains independent of the scoring thresholds.
#[tokio::test(start_paused = true)]
async fn test_put_record_rate_limit_sheds_after_threshold() {
    let mut peer_manager = create_test_peer_manager(None);
    let source = PeerId::random();

    // the first window's worth of records are accepted
    (0..MAX_PUT_RECORDS_PER_WINDOW).for_each(|_| {
        assert_eq!(peer_manager.put_record_rate_limited(source), PutRecordRate::Allowed)
    });

    // the next record in the same window is shed without a penalty
    assert_eq!(peer_manager.put_record_rate_limited(source), PutRecordRate::Shed);
}

/// The first threshold crossing is scored once below the hard ceiling.
#[tokio::test(start_paused = true)]
async fn test_put_record_rate_limit_penalizes_flood_once_per_window() {
    let mut peer_manager = create_test_peer_manager(None);
    let source = PeerId::random();

    // The honest safe band is shed without a penalty above the cheap-work bound.
    (0..PUT_RECORD_PENALTY_THRESHOLD).for_each(|i| {
        let expected = if i < MAX_PUT_RECORDS_PER_WINDOW {
            PutRecordRate::Allowed
        } else {
            PutRecordRate::Shed
        };
        assert_eq!(peer_manager.put_record_rate_limited(source), expected, "message {}", i + 1);
    });

    // the message past the penalty threshold floods, exactly once
    assert_eq!(peer_manager.put_record_rate_limited(source), PutRecordRate::Flooding);

    // further messages in the same window are shed, not re-penalized
    assert_eq!(peer_manager.put_record_rate_limited(source), PutRecordRate::Shed);
    assert_eq!(peer_manager.put_record_rate_limited(source), PutRecordRate::Shed);
}

/// A fixed PutRecord budget renews exactly when its interval expires.
#[tokio::test(start_paused = true)]
async fn test_put_record_window_resets_after_interval() {
    let mut peer_manager = create_test_peer_manager(None);
    let source = PeerId::random();

    (0..=MAX_PUT_RECORDS_PER_WINDOW).for_each(|_| {
        peer_manager.put_record_rate_limited(source);
    });
    assert_eq!(peer_manager.put_record_rate_limited(source), PutRecordRate::Shed);

    tokio::time::advance(PUT_RECORD_RATE_WINDOW - Duration::from_millis(1)).await;
    assert_eq!(peer_manager.put_record_rate_limited(source), PutRecordRate::Shed);
    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(peer_manager.put_record_rate_limited(source), PutRecordRate::Allowed);
}

/// Expired windows permit a fresh one-time flood penalty.
#[tokio::test(start_paused = true)]
async fn test_put_record_window_reset_clears_penalized() {
    let mut peer_manager = create_test_peer_manager(None);
    let source = PeerId::random();

    // drive the source past the penalty threshold so the window is marked penalized
    (0..PUT_RECORD_PENALTY_THRESHOLD).for_each(|_| {
        peer_manager.put_record_rate_limited(source);
    });
    assert_eq!(peer_manager.put_record_rate_limited(source), PutRecordRate::Flooding);
    assert!(peer_manager.put_record_windows.get(&source).expect("window exists").penalized);

    // Expiry starts a clean window that can receive a fresh flood penalty.
    tokio::time::advance(PUT_RECORD_RATE_WINDOW).await;
    assert_eq!(peer_manager.put_record_rate_limited(source), PutRecordRate::Allowed);
    assert!(!peer_manager.put_record_windows.get(&source).expect("window exists").penalized);
}

/// Reconnecting cannot refill a partially consumed PutRecord budget.
#[tokio::test(start_paused = true)]
async fn test_put_record_partial_budget_survives_reconnect() {
    let mut peer_manager = create_test_peer_manager(None);
    let source = register_peer(&mut peer_manager, None);

    assert_eq!(peer_manager.put_record_rate_limited(source), PutRecordRate::Allowed);
    assert!(peer_manager.put_record_windows.contains_key(&source));

    peer_manager.register_disconnected(&source);
    assert!(peer_manager.put_record_windows.contains_key(&source));
    assert!(peer_manager.register_peer_connection(
        &source,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(None) },
    ));
    (1..MAX_PUT_RECORDS_PER_WINDOW).for_each(|_| {
        assert_eq!(peer_manager.put_record_rate_limited(source), PutRecordRate::Allowed);
    });
    assert_eq!(peer_manager.put_record_rate_limited(source), PutRecordRate::Shed);
}

/// Reconnecting the same source cannot restore an exhausted PutRecord budget.
#[tokio::test(start_paused = true)]
async fn test_put_record_exhausted_budget_survives_reconnect() {
    let mut peer_manager = create_test_peer_manager(None);
    let source = register_peer(&mut peer_manager, None);

    (0..MAX_PUT_RECORDS_PER_WINDOW).for_each(|_| {
        assert_eq!(peer_manager.put_record_rate_limited(source), PutRecordRate::Allowed);
    });
    peer_manager.register_disconnected(&source);
    assert!(peer_manager.put_record_windows.contains_key(&source));
    assert!(peer_manager.register_peer_connection(
        &source,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(None) },
    ));
    assert_eq!(peer_manager.put_record_rate_limited(source), PutRecordRate::Shed);

    tokio::time::advance(PUT_RECORD_RATE_WINDOW).await;
    assert_eq!(peer_manager.put_record_rate_limited(source), PutRecordRate::Allowed);
}

/// The local identity never allocates rate-limit state, even above the hard ceiling.
#[tokio::test]
async fn test_put_record_rate_limit_never_applies_to_local_peer() {
    let mut peer_manager = create_test_peer_manager(None);
    let local = peer_manager.local_peer_id;

    // the local id is exempt no matter how many records arrive, and never allocates a window
    (0..=PUT_RECORD_DISCONNECT_THRESHOLD).for_each(|_| {
        assert_eq!(peer_manager.put_record_rate_limited(local), PutRecordRate::Allowed)
    });
    assert!(!peer_manager.put_record_windows.contains_key(&local));
}

/// Rate-limit metrics distinguish unscored sheds from penalty escalations.
#[tokio::test(start_paused = true)]
async fn test_put_record_rate_limit_metric_counts_shed_and_flood() {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();

    metrics::with_local_recorder(&recorder, || {
        let mut peer_manager = create_test_peer_manager(None);
        let source = PeerId::random();
        // Allowed through the work bound, then shed until the first flood penalty.
        (0..=PUT_RECORD_PENALTY_THRESHOLD).for_each(|_| {
            peer_manager.put_record_rate_limited(source);
        });
    });

    let snapshot = snapshotter.snapshot().into_vec();
    let count_for = |outcome: &str| {
        snapshot
            .iter()
            .find(|(key, ..)| {
                key.key().name() == "tn_network.put_records_rate_limited_total"
                    && key.key().labels().any(|l| l.key() == "outcome" && l.value() == outcome)
            })
            .map(|(_, _, _, value)| match value {
                DebugValue::Counter(c) => *c,
                DebugValue::Gauge(_) | DebugValue::Histogram(_) => {
                    panic!("rate-limit metric must be a counter")
                }
            })
            .unwrap_or_else(|| panic!("no rate-limit counter for outcome {outcome}"))
    };

    // Every message between the work and penalty thresholds is shed without scoring.
    let expected_shed = u64::try_from(PUT_RECORD_PENALTY_THRESHOLD - MAX_PUT_RECORDS_PER_WINDOW)
        .expect("shed count fits in u64");
    assert_eq!(count_for("shed"), expected_shed);
    assert_eq!(count_for("flood"), 1);
}

/// An upstream store-cap change must not silently exceed the honest safe band.
#[test]
fn test_put_record_penalty_threshold_above_honest_ceiling() {
    let honest_ceiling = libp2p::kad::store::MemoryStoreConfig::default().max_records;
    assert_eq!(honest_ceiling, KAD_MAX_STORED_RECORDS);
    assert!(PUT_RECORD_PENALTY_THRESHOLD > honest_ceiling);
}

/// The hard ceiling is inclusive; each subsequent message escalates the penalty.
#[tokio::test(start_paused = true)]
async fn test_put_record_rate_limit_repeats_penalty_above_hard_ceiling() {
    let mut peer_manager = create_test_peer_manager(None);
    let source = PeerId::random();
    (0..=PUT_RECORD_PENALTY_THRESHOLD).for_each(|_| {
        peer_manager.put_record_rate_limited(source);
    });
    ((PUT_RECORD_PENALTY_THRESHOLD + 1)..PUT_RECORD_DISCONNECT_THRESHOLD).for_each(|_| {
        assert_eq!(peer_manager.put_record_rate_limited(source), PutRecordRate::Shed);
    });
    (0..3).for_each(|_| {
        assert_eq!(peer_manager.put_record_rate_limited(source), PutRecordRate::Flooding);
    });
}

/// Reconnecting cannot restore the allowance or clear an already assessed penalty.
#[tokio::test(start_paused = true)]
async fn test_put_record_window_survives_reconnect() -> eyre::Result<()> {
    let mut peer_manager = create_test_peer_manager(None);
    let source = register_peer(&mut peer_manager, None);
    (0..=MAX_PUT_RECORDS_PER_WINDOW).for_each(|_| {
        peer_manager.put_record_rate_limited(source);
    });
    peer_manager.register_disconnected(&source);
    assert!(peer_manager.register_peer_connection(
        &source,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(None) },
    ));
    assert_eq!(peer_manager.put_record_rate_limited(source), PutRecordRate::Shed);
    ((MAX_PUT_RECORDS_PER_WINDOW + 2)..PUT_RECORD_PENALTY_THRESHOLD).for_each(|_| {
        assert_eq!(peer_manager.put_record_rate_limited(source), PutRecordRate::Shed);
    });
    assert_eq!(peer_manager.put_record_rate_limited(source), PutRecordRate::Flooding);
    peer_manager.register_disconnected(&source);
    assert!(peer_manager.register_peer_connection(
        &source,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(None) },
    ));
    assert_eq!(peer_manager.put_record_rate_limited(source), PutRecordRate::Shed);
    let window = peer_manager
        .put_record_windows
        .get(&source)
        .ok_or_else(|| eyre::eyre!("the over-limit window must survive reconnect"))?;
    assert!(window.penalized);
    tokio::time::advance(PUT_RECORD_RATE_WINDOW).await;
    assert_eq!(peer_manager.put_record_rate_limited(source), PutRecordRate::Allowed);
    Ok(())
}

/// Heartbeats retain active windows and reclaim expired state without another message.
#[tokio::test(start_paused = true)]
async fn test_put_record_window_heartbeat_expires_disconnected_source() {
    let mut peer_manager = create_test_peer_manager(None);
    let source = register_peer(&mut peer_manager, None);
    (0..=MAX_PUT_RECORDS_PER_WINDOW).for_each(|_| {
        peer_manager.put_record_rate_limited(source);
    });
    peer_manager.register_disconnected(&source);
    peer_manager.heartbeat();
    assert!(peer_manager.put_record_windows.contains_key(&source));
    tokio::time::advance(PUT_RECORD_RATE_WINDOW).await;
    peer_manager.heartbeat();
    assert!(!peer_manager.put_record_windows.contains_key(&source));
}

/// The rolling AddProvider allowance is exactly five accepted messages per minute.
#[tokio::test(start_paused = true)]
async fn test_add_provider_rate_limited_trips_after_budget() {
    let mut peer_manager = create_test_peer_manager(None);
    let provider = PeerId::random();

    // Use the protocol allowance literally so raising the constant breaks the regression.
    (0..5).for_each(|i| {
        assert!(
            !peer_manager.add_provider_rate_limited(provider),
            "message {i} within budget must be admitted"
        );
    });

    // The next message in the same window is over budget and is limited.
    assert!(
        peer_manager.add_provider_rate_limited(provider),
        "message past the per-window budget must be rate limited"
    );
}

/// Expired admissions free the sliding budget without rejected messages extending it.
#[tokio::test(start_paused = true)]
async fn test_add_provider_rate_limit_resets_after_window() {
    let mut peer_manager = create_test_peer_manager(None);
    let provider = PeerId::random();

    // Exhaust the budget so the next call trips.
    (0..=MAX_ADD_PROVIDERS_PER_WINDOW).for_each(|_| {
        let _ = peer_manager.add_provider_rate_limited(provider);
    });
    assert!(peer_manager.add_provider_rate_limited(provider), "budget exhausted, so limited");

    tokio::time::advance(ADD_PROVIDER_RATE_WINDOW - Duration::from_millis(1)).await;
    assert!(peer_manager.add_provider_rate_limited(provider));
    tokio::time::advance(Duration::from_millis(1)).await;
    assert!(
        !peer_manager.add_provider_rate_limited(provider),
        "a new window after the interval must be admitted"
    );
    assert_eq!(
        peer_manager.add_provider_windows.get(&provider).expect("window present").admitted.len(),
        1,
        "the reset window counts only the current message"
    );
}

/// The local provider never consumes a tracked AddProvider budget.
#[tokio::test]
async fn test_add_provider_rate_limit_exempts_local_peer() {
    let mut peer_manager = create_test_peer_manager(None);
    let local = peer_manager.local_peer_id;

    // The node's own id is never limited and never allocates a window.
    (0..MAX_ADD_PROVIDERS_PER_WINDOW * 2).for_each(|_| {
        assert!(!peer_manager.add_provider_rate_limited(local), "local peer is exempt");
    });
    assert!(
        !peer_manager.add_provider_windows.contains_key(&local),
        "the local peer must not allocate a rate window"
    );
}

/// Reconnecting the same provider cannot restore an exhausted sliding budget.
#[tokio::test(start_paused = true)]
async fn test_add_provider_window_survives_reconnect() {
    let mut peer_manager = create_test_peer_manager(None);
    let provider = register_peer(&mut peer_manager, None);

    (0..MAX_ADD_PROVIDERS_PER_WINDOW)
        .for_each(|_| assert!(!peer_manager.add_provider_rate_limited(provider)));
    peer_manager.register_disconnected(&provider);
    assert!(
        peer_manager.add_provider_windows.contains_key(&provider),
        "disconnecting must preserve the live budget"
    );
    assert!(peer_manager.register_peer_connection(
        &provider,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(None) },
    ));
    assert!(peer_manager.add_provider_rate_limited(provider));

    tokio::time::advance(ADD_PROVIDER_RATE_WINDOW).await;
    assert!(!peer_manager.add_provider_rate_limited(provider));
}

/// A prior fixed-window boundary frees only the individually expired admission.
#[tokio::test(start_paused = true)]
async fn test_add_provider_sliding_window_prevents_boundary_burst() {
    let mut peer_manager = create_test_peer_manager(None);
    let provider = PeerId::random();

    assert!(!peer_manager.add_provider_rate_limited(provider));
    tokio::time::advance(Duration::from_secs(59)).await;
    (1..MAX_ADD_PROVIDERS_PER_WINDOW)
        .for_each(|_| assert!(!peer_manager.add_provider_rate_limited(provider)));
    assert!(peer_manager.add_provider_rate_limited(provider));

    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(!peer_manager.add_provider_rate_limited(provider));
    assert!(peer_manager.add_provider_rate_limited(provider), "the four recent admissions remain");

    tokio::time::advance(Duration::from_secs(59)).await;
    (1..MAX_ADD_PROVIDERS_PER_WINDOW)
        .for_each(|_| assert!(!peer_manager.add_provider_rate_limited(provider)));
    assert!(peer_manager.add_provider_rate_limited(provider), "the admission at 60s remains");
}

/// Heartbeat sweeps disconnected identities only once their complete budgets expire.
#[tokio::test(start_paused = true)]
async fn test_kad_rate_windows_heartbeat_retains_live_and_sweeps_expired() {
    let mut peer_manager = create_test_peer_manager(None);
    let source = PeerId::random();

    assert_eq!(peer_manager.put_record_rate_limited(source), PutRecordRate::Allowed);
    assert!(!peer_manager.add_provider_rate_limited(source));
    tokio::time::advance(Duration::from_secs(30)).await;
    assert!(!peer_manager.add_provider_rate_limited(source));
    peer_manager.register_disconnected(&source);

    tokio::time::advance(Duration::from_secs(30)).await;
    peer_manager.heartbeat();
    assert!(!peer_manager.put_record_windows.contains_key(&source));
    assert!(
        peer_manager.add_provider_windows.contains_key(&source),
        "the newest sliding admission is still live"
    );

    tokio::time::advance(Duration::from_secs(30)).await;
    peer_manager.heartbeat();
    assert!(peer_manager.add_provider_windows.is_empty());
}

/// Identity churn cannot exceed either hard cap or evict a live source's budget.
#[tokio::test(start_paused = true)]
async fn test_kad_rate_windows_hard_cap_preserves_live_budgets() {
    let mut peer_manager = create_test_peer_manager(None);
    let tracked: Vec<PeerId> = (0..1024).map(|_| PeerId::random()).collect();
    // Refill the shared budget before each record: this test pins per-source tracking, and
    // the shared budget has its own tests.
    tracked.iter().for_each(|source| {
        peer_manager.put_record_budget = PutRecordBudget::new(Instant::now());
        assert_eq!(peer_manager.put_record_rate_limited(*source), PutRecordRate::Allowed);
        assert!(!peer_manager.add_provider_rate_limited(*source));
        peer_manager.register_disconnected(source);
    });
    assert_eq!(peer_manager.put_record_windows.len(), 1024);
    assert_eq!(peer_manager.add_provider_windows.len(), 1024);

    (0..32).for_each(|_| {
        let source = PeerId::random();
        assert_eq!(peer_manager.put_record_rate_limited(source), PutRecordRate::Shed);
        assert!(peer_manager.add_provider_rate_limited(source));
        assert!(!peer_manager.put_record_windows.contains_key(&source));
        assert!(!peer_manager.add_provider_windows.contains_key(&source));
    });
    assert_eq!(peer_manager.put_record_windows.len(), 1024);
    assert_eq!(peer_manager.add_provider_windows.len(), 1024);

    // Full maps preserve each tracked source's remaining allowance and exhaustion.
    tracked.iter().for_each(|source| {
        (1..MAX_PUT_RECORDS_PER_WINDOW).for_each(|_| {
            peer_manager.put_record_budget = PutRecordBudget::new(Instant::now());
            assert_eq!(peer_manager.put_record_rate_limited(*source), PutRecordRate::Allowed);
        });
        (1..MAX_ADD_PROVIDERS_PER_WINDOW)
            .for_each(|_| assert!(!peer_manager.add_provider_rate_limited(*source)));
        assert_eq!(peer_manager.put_record_rate_limited(*source), PutRecordRate::Shed);
        assert!(peer_manager.add_provider_rate_limited(*source));
    });
    let local = peer_manager.local_peer_id;
    assert_eq!(peer_manager.put_record_rate_limited(local), PutRecordRate::Allowed);
    assert!(!peer_manager.add_provider_rate_limited(local));
    assert_eq!(peer_manager.put_record_windows.len(), 1024);
    assert_eq!(peer_manager.add_provider_windows.len(), 1024);

    // Expiry restores capacity through heartbeat, with no live entry eviction.
    tokio::time::advance(Duration::from_secs(60)).await;
    peer_manager.heartbeat();
    assert!(peer_manager.put_record_windows.is_empty());
    assert!(peer_manager.add_provider_windows.is_empty());
    let newcomer = PeerId::random();
    assert_eq!(peer_manager.put_record_rate_limited(newcomer), PutRecordRate::Allowed);
    assert!(!peer_manager.add_provider_rate_limited(newcomer));
}

/// Send [`MAX_PUT_RECORDS_PER_WINDOW`] inbound kad `PutRecord`s from each source at `at`.
fn put_record_round(
    peer_manager: &mut PeerManager,
    sources: &[PeerId],
    at: Instant,
) -> Vec<PutRecordRate> {
    sources
        .iter()
        .flat_map(|source| (0..MAX_PUT_RECORDS_PER_WINDOW).map(move |_| *source))
        .map(|source| peer_manager.put_record_rate_limited_at(source, at))
        .collect()
}

/// Count the outcomes that let a record through to the verify.
fn allowed_count(rates: &[PutRecordRate]) -> usize {
    rates.iter().filter(|rate| **rate == PutRecordRate::Allowed).count()
}

/// Untrusted sources share one verify budget, a budget shed never scores the source, and a
/// committee source bypasses the budget.
#[tokio::test(start_paused = true)]
async fn test_put_record_shared_budget_sheds_untrusted_and_spares_validator() -> eyre::Result<()> {
    let mut peer_manager = create_test_peer_manager(None);
    let start = Instant::now();
    let sources: Vec<PeerId> = (0..8).map(|_| PeerId::random()).collect();

    // Each source stays inside its own window, so only the shared budget sheds.
    let rates = put_record_round(&mut peer_manager, &sources, start);
    assert_eq!(allowed_count(&rates), usize::try_from(PUT_RECORD_BUDGET_BURST)?);
    assert!(!rates.contains(&PutRecordRate::Flooding), "a budget shed never scores the source");
    assert_eq!(
        peer_manager.put_record_rate_limited_at(PeerId::random(), start),
        PutRecordRate::Shed
    );

    let (bls, endpoint) = configured_hub(40);
    let validator: PeerId = endpoint.network_key.clone().into();
    let info = NetworkInfo {
        pubkey: endpoint.network_key.clone(),
        multiaddrs: vec![endpoint.network_address.clone()],
        timestamp: now(),
        rpc: None,
    };
    peer_manager.peers.upsert_peer(bls, info.pubkey.clone(), info.multiaddrs.clone());
    peer_manager.cache_known_peer(bls, info);
    peer_manager.update_committees(HashSet::new(), HashSet::from([bls]), HashSet::new());
    assert!(peer_manager.peer_policy(&validator).exempts_shared_record_budget());
    assert_eq!(peer_manager.put_record_rate_limited_at(validator, start), PutRecordRate::Allowed);
    Ok(())
}

/// At an aligned window boundary the per-source windows alone admit a second full round; the
/// shared budget admits none of it, then refills at its steady rate.
#[tokio::test(start_paused = true)]
async fn test_put_record_shared_budget_bounds_window_boundary_burst() -> eyre::Result<()> {
    let mut peer_manager = create_test_peer_manager(None);
    let start = Instant::now();
    let sources: Vec<PeerId> = (0..8).map(|_| PeerId::random()).collect();
    let burst = usize::try_from(PUT_RECORD_BUDGET_BURST)?;

    let first = put_record_round(&mut peer_manager, &sources, start);
    assert_eq!(allowed_count(&first), burst);

    // Expire every window at `start`, so each source gets a fresh per-source allowance.
    let expired = start
        .checked_sub(PUT_RECORD_RATE_WINDOW)
        .ok_or_else(|| eyre::eyre!("start predates one rate window"))?;
    peer_manager.put_record_windows.values_mut().for_each(|window| window.started = expired);
    let second = put_record_round(&mut peer_manager, &sources, start);
    assert_eq!(allowed_count(&second), 0, "per-source windows alone would admit this round");
    assert_eq!(allowed_count(&first) + allowed_count(&second), burst);

    // One second later the budget has refilled at its steady rate, and no faster.
    let refill = usize::try_from(PUT_RECORD_BUDGET_REFILL_PER_SEC)?;
    let later = start + Duration::from_secs(1);
    let fresh: Vec<PutRecordRate> = (0..=refill)
        .map(|_| peer_manager.put_record_rate_limited_at(PeerId::random(), later))
        .collect();
    assert_eq!(fresh.first(), Some(&PutRecordRate::Allowed));
    assert_eq!(allowed_count(&fresh), refill);
    Ok(())
}

/// The shared budget refills per whole elapsed second, keeps the partial-second remainder,
/// and never holds more than its burst.
#[tokio::test(start_paused = true)]
async fn test_put_record_budget_refills_whole_seconds_up_to_burst() -> eyre::Result<()> {
    let start = Instant::now();
    let burst = usize::try_from(PUT_RECORD_BUDGET_BURST)?;
    let refill = usize::try_from(PUT_RECORD_BUDGET_REFILL_PER_SEC)?;
    // One more attempt than the burst, so a count below the attempts proves the last one failed.
    let takes = |budget: &mut PutRecordBudget, at: Instant| {
        (0..=PUT_RECORD_BUDGET_BURST).filter(|_| budget.try_take(at)).count()
    };

    let mut budget = PutRecordBudget::new(start);
    assert_eq!(takes(&mut budget, start), burst);
    assert_eq!(takes(&mut budget, start + Duration::from_secs(1)), refill);
    assert_eq!(takes(&mut budget, start + Duration::from_secs(3600)), burst, "idle caps at burst");

    // A partial second credits nothing, and its remainder carries into the next refill.
    let mut empty = PutRecordBudget { tokens: 0, last_refill: start };
    assert!(!empty.try_take(start + Duration::from_millis(600)));
    assert_eq!(takes(&mut empty, start + Duration::from_millis(1200)), refill);
    assert_eq!(takes(&mut empty, start + Duration::from_millis(2000)), refill);
    Ok(())
}

/// A shared budget shed has its own metric label, apart from per-source sheds and floods.
#[tokio::test(start_paused = true)]
async fn test_put_record_rate_limit_metric_counts_budget_shed() {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();

    metrics::with_local_recorder(&recorder, || {
        let mut peer_manager = create_test_peer_manager(None);
        // One record per distinct source, so only the shared budget sheds.
        (0..=PUT_RECORD_BUDGET_BURST).for_each(|_| {
            peer_manager.put_record_rate_limited(PeerId::random());
        });
    });

    let snapshot = snapshotter.snapshot().into_vec();
    let has_outcome = |outcome: &str| {
        snapshot.iter().any(|(key, ..)| {
            key.key().name() == "tn_network.put_records_rate_limited_total"
                && key.key().labels().any(|l| l.key() == "outcome" && l.value() == outcome)
        })
    };
    let count_for = |outcome: &str| {
        snapshot
            .iter()
            .find(|(key, ..)| {
                key.key().name() == "tn_network.put_records_rate_limited_total"
                    && key.key().labels().any(|l| l.key() == "outcome" && l.value() == outcome)
            })
            .map(|(_, _, _, value)| match value {
                DebugValue::Counter(c) => *c,
                DebugValue::Gauge(_) | DebugValue::Histogram(_) => {
                    panic!("rate-limit metric must be a counter")
                }
            })
            .unwrap_or_else(|| panic!("no rate-limit counter for outcome {outcome}"))
    };

    assert_eq!(count_for("budget"), 1);
    assert!(!has_outcome("shed"), "a budget shed is not a per-source shed");
    assert!(!has_outcome("flood"), "a budget shed never scores the source");
}

/// A source-budget denial is counted with its direction and reason.
#[tokio::test]
async fn test_source_admission_denial_metric_records_reason() {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use serde::Deserialize as _;

    // One connection per peer, room for two everywhere else: the second lease is `PeerFull`.
    let fields = [
        ("max_connections", 2u64),
        ("max_connections_per_peer", 1),
        ("max_connections_per_address", 2),
        ("max_connections_per_prefix", 2),
        ("max_sources", 2),
        ("ipv4_prefix_length", 24),
        ("ipv6_prefix_length", 64),
    ];
    let config =
        tn_config::SourceAdmissionConfig::deserialize(serde::de::value::MapDeserializer::<
            _,
            serde::de::value::Error,
        >::new(fields.into_iter()))
        .expect("valid source limits");
    let endpoint = libp2p::Multiaddr::empty()
        .with(libp2p::multiaddr::Protocol::Ip4(std::net::Ipv4Addr::new(192, 0, 2, 1)))
        .with(libp2p::multiaddr::Protocol::Udp(9000))
        .with(libp2p::multiaddr::Protocol::QuicV1);
    let peer = PeerId::random();

    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
        let mut peer_manager = create_test_peer_manager(None);
        let budget = crate::source_admission::SourceAdmissionBudget::new(&config)
            .expect("valid source budget");
        peer_manager.set_source_budget(Some(budget));
        assert!(peer_manager
            .reserve_source(
                ConnectionId::new_unchecked(1),
                peer,
                &endpoint,
                crate::metrics::ConnectionDirection::Inbound
            )
            .is_ok());
        assert!(peer_manager
            .reserve_source(
                ConnectionId::new_unchecked(2),
                peer,
                &endpoint,
                crate::metrics::ConnectionDirection::Inbound
            )
            .is_err());
    });

    let snapshot = snapshotter.snapshot().into_vec();
    let denied = snapshot
        .iter()
        .find(|(key, ..)| {
            key.key().name() == "tn_network.source_admission_denied_total"
                && key.key().labels().any(|l| l.key() == "direction" && l.value() == "in")
                && key.key().labels().any(|l| l.key() == "reason" && l.value() == "peer_full")
        })
        .map(|(_, _, _, value)| match value {
            DebugValue::Counter(c) => *c,
            DebugValue::Gauge(_) | DebugValue::Histogram(_) => {
                panic!("source admission denial metric must be a counter")
            }
        });
    assert_eq!(denied, Some(1));
}

/// Membership is recomputed from the local BLS key on every committee update: a member expects
/// every other member, a non-member expects 0, and the committee size stays exported either way.
#[tokio::test]
async fn test_committee_expected_follows_local_membership() {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    let key = |seed: u8| *BlsKeypair::generate(&mut StdRng::from_seed([seed; 32])).public();
    let local = key(0);
    let with_local: HashSet<BlsPublicKey> = (0..4).map(key).collect();
    let without_local: HashSet<BlsPublicKey> = (4..8).map(key).collect();

    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    // a snapshot clears the recorded values, so read both gauges from one snapshot per update
    let committee_gauges = || {
        let snapshot = snapshotter.snapshot().into_vec();
        let gauge = |name: &str| {
            snapshot.iter().find_map(|(composite, _, _, value)| match value {
                DebugValue::Gauge(gauge) if composite.key().name() == name => Some(gauge.0),
                DebugValue::Gauge(_) | DebugValue::Counter(_) | DebugValue::Histogram(_) => None,
            })
        };
        (gauge("tn_network.committee_size"), gauge("tn_network.committee_peers_expected"))
    };

    let observed = metrics::with_local_recorder(&recorder, || {
        let mut peer_manager = create_test_peer_manager(None);
        peer_manager.local_bls_key = Some(local);
        [with_local.clone(), without_local.clone(), with_local.clone()]
            .into_iter()
            .map(|current| {
                peer_manager.update_committees(HashSet::new(), current, HashSet::new());
                committee_gauges()
            })
            .collect::<Vec<_>>()
    });

    // member, rotated out, rotated back in: the size stays 4 and expected follows membership
    assert_eq!(
        observed,
        vec![(Some(4.0), Some(3.0)), (Some(4.0), Some(0.0)), (Some(4.0), Some(3.0))]
    );
}

/// A BLS key whose record is reputation-banned under peer id `P1` is self-advertised by a second
/// peer id `P2` with an open, still anonymous connection (issue #1925).
///
/// Returns the manager, the key, `P2`, and the address `P1` was observed on. `P1` is `Banned` when
/// `p1_closed` is set, otherwise still `Disconnecting { banned: true }` at the merge. A third
/// banned peer shares `P1`'s IP, so `P1`'s observed address counts as banned only while a second
/// banned record holds it.
fn merge_banned_record_onto_open_connection(
    p1_closed: bool,
) -> (PeerManager, BlsPublicKey, PeerId, std::net::IpAddr) {
    let mut peer_manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([25; 32])).public();

    // `P1` is bound to the key, observed on `ip_addr`, and reputation-banned
    let first = random_network_info();
    let p1: PeerId = first.pubkey.clone().into();
    let banned_ip = std::net::IpAddr::from(Ipv4Addr::new(10, 0, 1, 1));
    let ip_addr = create_multiaddr(Some(banned_ip));
    assert!(peer_manager.register_peer_connection(
        &p1,
        ConnectionType::IncomingConnection { multiaddr: ip_addr.clone() }
    ));
    peer_manager.add_self_advertised_peer(p1, bls, first);
    peer_manager.process_penalty(p1, Penalty::Fatal);
    if p1_closed {
        peer_manager.register_disconnected(&p1);
    }

    // another banned peer on the same IP: with the key's record it makes the IP banned
    let neighbor = PeerId::random();
    assert!(peer_manager.register_peer_connection(
        &neighbor,
        ConnectionType::IncomingConnection { multiaddr: ip_addr.clone() }
    ));
    peer_manager.process_penalty(neighbor, Penalty::Fatal);
    peer_manager.register_disconnected(&neighbor);
    assert_eq!(peer_manager.peers.ip_banned(&banned_ip), p1_closed);

    // `P2` connects anonymously and then self-advertises the banned key
    let second = random_network_info();
    let p2: PeerId = second.pubkey.clone().into();
    assert!(peer_manager.register_peer_connection(
        &p2,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(None) }
    ));
    collect_all_events(&mut peer_manager);
    peer_manager.add_self_advertised_peer(p2, bls, second);
    (peer_manager, bls, p2, banned_ip)
}

/// The merge must start the ban of the connection it promotes, not only carry the score.
fn assert_merged_ban_ends_connection(p1_closed: bool) {
    let (mut peer_manager, bls, p2, banned_ip) =
        merge_banned_record_onto_open_connection(p1_closed);
    assert_eq!(peer_manager.peer_to_bls(&p2), Some(bls), "P2 holds the key's record");
    assert!(peer_manager.peer_banned(&p2), "the ban is carried");

    // the live connection is disconnected and its ban is pending
    let events = collect_all_events(&mut peer_manager);
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, PeerEvent::DisconnectPeer(id) if *id == p2))
            .count(),
        1,
        "the merged connection is closed once: {events:?}"
    );
    let peer = peer_manager.peers.get_peer(&p2).expect("promoted record");
    assert_matches!(peer.connection_status(), ConnectionStatus::Disconnecting { banned: true });

    // once the connection closes the ban completes and the IPs of the key's record stay counted
    peer_manager.register_disconnected(&p2);
    let events = collect_all_events(&mut peer_manager);
    assert!(
        events.iter().any(|event| matches!(event, PeerEvent::Banned(id) if *id == p2)),
        "the completed ban is announced for P2: {events:?}"
    );
    let peer = peer_manager.peers.get_peer(&p2).expect("promoted record");
    assert_matches!(peer.connection_status(), ConnectionStatus::Banned { .. });
    assert_eq!(
        peer.known_ip_addresses().count(),
        2,
        "P2's own IP and the IP the key was banned from"
    );
    assert!(peer_manager.peers.ip_banned(&banned_ip), "P1's IP stays banned");
}

/// A banned record displaced onto an open connection ends it (issue #1925).
#[tokio::test]
async fn test_merge_of_banned_record_disconnects_open_connection() {
    assert_merged_ban_ends_connection(true);
}

/// A ban still pending on the displaced record is not lost by the merge (issue #1925).
#[tokio::test]
async fn test_merge_of_disconnecting_banned_record_disconnects_open_connection() {
    assert_merged_ban_ends_connection(false);
}

/// A merge that carries no ban leaves the open connection alone.
#[tokio::test]
async fn test_merge_of_unbanned_record_keeps_open_connection() {
    let mut peer_manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([26; 32])).public();
    let first = random_network_info();
    let p1: PeerId = first.pubkey.clone().into();
    peer_manager.add_self_advertised_peer(p1, bls, first);
    let second = random_network_info();
    let p2: PeerId = second.pubkey.clone().into();
    assert!(peer_manager.register_peer_connection(
        &p2,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(None) }
    ));
    collect_all_events(&mut peer_manager);

    peer_manager.add_self_advertised_peer(p2, bls, second);

    assert_eq!(peer_manager.peer_to_bls(&p2), Some(bls));
    assert!(collect_all_events(&mut peer_manager).is_empty());
    assert!(peer_manager.is_connected(&p2));
}

/// A merge onto a record that is already `Banned` must keep the banned-IP counts equal to the
/// record's own IP set, so unbanning it later lifts only what it counted (issue #1925).
#[tokio::test]
async fn test_merge_onto_banned_record_counts_carried_ips() {
    let mut peer_manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([27; 32])).public();
    let ip_x = std::net::IpAddr::from(Ipv4Addr::new(10, 0, 2, 1));
    let ip_y = std::net::IpAddr::from(Ipv4Addr::new(10, 0, 2, 2));

    // a pinned key bound to `P1`, observed on `X`, in good standing and disconnected
    let first = random_network_info();
    let p1: PeerId = first.pubkey.clone().into();
    assert!(peer_manager.register_peer_connection(
        &p1,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(Some(ip_x)) }
    ));
    peer_manager.add_known_peer(bls, first);
    peer_manager.register_disconnected(&p1);

    // two unrelated banned peers on `X` ban the IP
    for _ in 0..2 {
        let other = PeerId::random();
        assert!(peer_manager.register_peer_connection(
            &other,
            ConnectionType::IncomingConnection { multiaddr: create_multiaddr(Some(ip_x)) }
        ));
        peer_manager.process_penalty(other, Penalty::Fatal);
        peer_manager.register_disconnected(&other);
    }
    assert!(peer_manager.peers.ip_banned(&ip_x));

    // `P2` connects from `Y`, is banned and closes: its record counts `Y` only
    let second = random_network_info();
    let p2: PeerId = second.pubkey.clone().into();
    assert!(peer_manager.register_peer_connection(
        &p2,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(Some(ip_y)) }
    ));
    peer_manager.process_penalty(p2, Penalty::Fatal);
    peer_manager.register_disconnected(&p2);

    // a relayed record binds the pinned key to `P2`: the record keeps `P2`'s ban and gains `X`
    peer_manager.add_discovered_peer(bls, second);
    assert_eq!(peer_manager.peer_to_bls(&p2), Some(bls), "P2 holds the key's record");
    assert!(peer_manager.peers.get_peer(&p2).is_some_and(|peer| {
        peer.connection_status().is_banned() && peer.known_ip_addresses().count() == 2
    }));
    assert!(peer_manager.peers.ip_banned(&ip_x));

    // unbanning the record lifts only what it counted: `Y`, not the IP two other peers hold
    let action = peer_manager.peers.update_connection_status(&p2, NewConnectionStatus::Unbanned);
    assert_matches!(action, PeerAction::Unban(_));
    assert!(peer_manager.peers.ip_banned(&ip_x), "X stays banned for the two other peers");
    assert!(!peer_manager.peers.ip_banned(&ip_y));
}

/// A connection already closing without a ban at the merge completes the carried ban when it
/// closes (issue #1925).
#[tokio::test]
async fn test_merge_of_banned_record_onto_closing_connection_completes_ban() {
    let mut peer_manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([28; 32])).public();

    // `P1` holds the key and is banned
    let first = random_network_info();
    let p1: PeerId = first.pubkey.clone().into();
    assert!(peer_manager.register_peer_connection(
        &p1,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(None) }
    ));
    peer_manager.add_self_advertised_peer(p1, bls, first);
    peer_manager.process_penalty(p1, Penalty::Fatal);
    peer_manager.register_disconnected(&p1);

    // `P2` is anonymous and already closing without a ban when it self-advertises the key
    let second = random_network_info();
    let p2: PeerId = second.pubkey.clone().into();
    assert!(peer_manager.register_peer_connection(
        &p2,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(None) }
    ));
    let _ = peer_manager
        .peers
        .update_connection_status(&p2, NewConnectionStatus::Disconnecting { banned: false });
    collect_all_events(&mut peer_manager);
    peer_manager.add_self_advertised_peer(p2, bls, second);

    // no second disconnect is ordered, but the ban now completes with the close
    assert_eq!(peer_manager.peer_to_bls(&p2), Some(bls));
    assert!(collect_all_events(&mut peer_manager).is_empty());
    let peer = peer_manager.peers.get_peer(&p2).expect("promoted record");
    assert_matches!(peer.connection_status(), ConnectionStatus::Disconnecting { banned: true });
    peer_manager.register_disconnected(&p2);
    let events = collect_all_events(&mut peer_manager);
    assert!(
        events.iter().any(|event| matches!(event, PeerEvent::Banned(id) if *id == p2)),
        "the completed ban is announced for P2: {events:?}"
    );
    let peer = peer_manager.peers.get_peer(&p2).expect("promoted record");
    assert_matches!(peer.connection_status(), ConnectionStatus::Banned { .. });
}

/// How a pinned key's record reaches the node in the issue #1938 tests.
#[derive(Clone, Copy, Debug)]
enum PinnedRecordArrival {
    /// `P2` pushes the record while the key's cached entry is still the operator's stub.
    PushOverStub,
    /// `P2` pushes a newer record after `P1` replaced the stub with its own signed record.
    PushOverLearned,
    /// A relayed or queried record names `P2`.
    Relayed,
}

/// A pinned key outside the committee is reputation-banned under peer id `P1`, then its record
/// binds it to a second peer id `P2` that is not yet bound to a key (issue #1938).
///
/// The key is pinned as a bootstrap peer when `bootstrap` is set, otherwise as an explicit peer.
/// `P2` is connected when the record arrives, unless `p2_open` is unset: then it has already
/// closed. A second banned peer shares `P1`'s IP, so the IP counts as banned only while the key's
/// record counts it too. Returns the manager, `P2` and that IP.
fn merge_banned_pinned_record(
    bootstrap: bool,
    arrival: PinnedRecordArrival,
    p2_open: bool,
) -> (PeerManager, PeerId, std::net::IpAddr) {
    let mut peer_manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([38; 32])).public();
    let banned_ip = std::net::IpAddr::from(Ipv4Addr::new(10, 0, 38, 1));

    // the operator pins the key with `P1`'s network key; `P1` connects from `banned_ip`, and is
    // banned for a protocol fault
    let mut first = random_network_info();
    first.timestamp = now() - 60;
    let p1: PeerId = first.pubkey.clone().into();
    if bootstrap {
        peer_manager.add_bootstrap_peer(bls, first.clone());
    } else {
        peer_manager.add_known_peer(bls, first.clone());
    }
    assert!(peer_manager.register_peer_connection(
        &p1,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(Some(banned_ip)) }
    ));
    if matches!(arrival, PinnedRecordArrival::PushOverLearned) {
        peer_manager.add_self_advertised_peer(p1, bls, first);
    }
    peer_manager.process_penalty(p1, Penalty::Fatal);
    peer_manager.register_disconnected(&p1);

    // another banned peer on the same IP: with the key's record it makes the IP banned
    let neighbor = PeerId::random();
    assert!(peer_manager.register_peer_connection(
        &neighbor,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(Some(banned_ip)) }
    ));
    peer_manager.process_penalty(neighbor, Penalty::Fatal);
    peer_manager.register_disconnected(&neighbor);
    assert!(peer_manager.peers.ip_banned(&banned_ip));

    // `P2` connects anonymously from another address, and closes again unless `p2_open`
    let second = random_network_info();
    let p2: PeerId = second.pubkey.clone().into();
    assert!(peer_manager.register_peer_connection(
        &p2,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(None) }
    ));
    if !p2_open {
        peer_manager.register_disconnected(&p2);
    }
    collect_all_events(&mut peer_manager);
    match arrival {
        PinnedRecordArrival::PushOverStub | PinnedRecordArrival::PushOverLearned => {
            peer_manager.add_self_advertised_peer(p2, bls, second)
        }
        PinnedRecordArrival::Relayed => peer_manager.add_discovered_peer(bls, second),
    }
    assert_eq!(peer_manager.peer_to_bls(&p2), Some(bls), "P2 holds the key's record");
    (peer_manager, p2, banned_ip)
}

/// A pinned key's banned record bound onto an open connection ends it, and the ban completes
/// when the connection closes, for a bootstrap or explicit pin and a pushed or relayed record
/// (issue #1938).
#[tokio::test]
async fn test_pinned_merge_of_banned_record_disconnects_open_connection() {
    for bootstrap in [false, true] {
        for arrival in [
            PinnedRecordArrival::PushOverStub,
            PinnedRecordArrival::PushOverLearned,
            PinnedRecordArrival::Relayed,
        ] {
            let case = format!("bootstrap={bootstrap} {arrival:?}");
            let (mut peer_manager, p2, banned_ip) =
                merge_banned_pinned_record(bootstrap, arrival, true);

            // the live connection is disconnected and its ban is pending
            let events = collect_all_events(&mut peer_manager);
            assert_eq!(
                events
                    .iter()
                    .filter(|event| matches!(event, PeerEvent::DisconnectPeer(id) if *id == p2))
                    .count(),
                1,
                "{case}: the merged connection is closed once: {events:?}"
            );
            let status =
                *peer_manager.peers.get_peer(&p2).expect("promoted record").connection_status();
            assert!(
                matches!(status, ConnectionStatus::Disconnecting { banned: true }),
                "{case}: {status:?}"
            );

            // the close completes the ban, which counts the IP the key was banned from again
            peer_manager.register_disconnected(&p2);
            let events = collect_all_events(&mut peer_manager);
            assert!(
                events.iter().any(|event| matches!(event, PeerEvent::Banned(id) if *id == p2)),
                "{case}: the completed ban is announced for P2: {events:?}"
            );
            let status =
                *peer_manager.peers.get_peer(&p2).expect("promoted record").connection_status();
            assert!(matches!(status, ConnectionStatus::Banned { .. }), "{case}: {status:?}");
            assert!(peer_manager.peers.ip_banned(&banned_ip), "{case}: P1's IP is banned again");
        }
    }
}

/// A pinned key's banned record relayed onto a peer id whose connection has already closed is
/// banned at once, and counts the IP the key was banned from again (issue #1938).
#[tokio::test]
async fn test_pinned_merge_of_banned_record_onto_closed_connection_bans_it() {
    for bootstrap in [false, true] {
        let (mut peer_manager, p2, banned_ip) =
            merge_banned_pinned_record(bootstrap, PinnedRecordArrival::Relayed, false);

        let events = collect_all_events(&mut peer_manager);
        assert!(
            events.iter().any(|event| matches!(event, PeerEvent::Banned(id) if *id == p2)),
            "bootstrap={bootstrap}: the ban is announced for P2: {events:?}"
        );
        assert!(
            !events.iter().any(|event| matches!(event, PeerEvent::DisconnectPeer(id) if *id == p2)),
            "bootstrap={bootstrap}: there is no connection to close: {events:?}"
        );
        let status =
            *peer_manager.peers.get_peer(&p2).expect("promoted record").connection_status();
        assert!(
            matches!(status, ConnectionStatus::Banned { .. }),
            "bootstrap={bootstrap}: {status:?}"
        );
        assert!(
            peer_manager.peers.ip_banned(&banned_ip),
            "bootstrap={bootstrap}: P1's IP is banned again"
        );
    }
}

/// A committee member's record takes the same cache path, but the membership pass forgives the
/// carried ban before it is checked, so the open connection stays (issue #1938).
#[tokio::test]
async fn test_committee_merge_of_banned_record_keeps_open_connection() {
    let mut peer_manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([39; 32])).public();
    peer_manager.update_committees(HashSet::new(), HashSet::from([bls]), HashSet::new());

    // `P1` holds the member's record, which is banned. A penalty cannot ban a member, whose
    // protocol scoring is exempt, and `update_committees` forgives a member's record, so the
    // record is banned directly. That bans its score too (`Peer::ensure_banned` applies a Fatal
    // penalty), and the banned score is what the merge carries onto `P2`. This pins the order of
    // the cache path: the membership pass must forgive the carried ban before the ban check sees
    // it, and with the two swapped this test fails
    let mut first = random_network_info();
    first.timestamp = now() - 60;
    let p1: PeerId = first.pubkey.clone().into();
    peer_manager.add_discovered_peer(bls, first);
    assert!(peer_manager.register_peer_connection(
        &p1,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(None) }
    ));
    let _ = peer_manager.peers.update_connection_status(&p1, NewConnectionStatus::Banned);
    peer_manager.register_disconnected(&p1);
    assert!(peer_manager.peer_banned(&p1), "the member's record is banned");
    assert!(
        peer_manager.peers.get_peer(&p1).expect("member record").reputation().banned(),
        "the member's score is banned, so the merge carries a banned score"
    );

    // `P2` connects anonymously and a newer relayed record binds the member to it
    let second = random_network_info();
    let p2: PeerId = second.pubkey.clone().into();
    assert!(peer_manager.register_peer_connection(
        &p2,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(None) }
    ));
    collect_all_events(&mut peer_manager);
    peer_manager.add_discovered_peer(bls, second);

    assert_eq!(peer_manager.peer_to_bls(&p2), Some(bls), "P2 holds the member's record");
    let events = collect_all_events(&mut peer_manager);
    assert!(
        !events.iter().any(|event| matches!(
            event,
            PeerEvent::DisconnectPeer(id) | PeerEvent::Banned(id) if *id == p2
        )),
        "the forgiven member keeps its connection: {events:?}"
    );
    assert!(peer_manager.is_connected(&p2));
    assert!(!peer_manager.peer_banned(&p2));
}

/// A committee member's record restored from the cache (`rebind_from_cache`) can merge over a
/// banned record of the member, as on the cache path. The membership pass forgives the carried
/// ban before it is checked, so the open connection stays. With the two swapped in
/// `rebind_from_cache` this test fails (issue #1938 review).
///
/// The order is built by hand as in [`test_rebind_from_cache_bans_merged_record`]: a restored
/// record for network key `A`, then the key's own record for `B` before it is a member, which
/// rebinds only the peer store, then the committee.
#[tokio::test]
async fn test_committee_restore_of_banned_record_keeps_open_connection() {
    let mut peer_manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([48; 32])).public();

    let mut info_a = random_network_info();
    info_a.timestamp = now() - 120;
    let p_a: PeerId = info_a.pubkey.clone().into();
    peer_manager.add_restored_peer(bls, info_a.clone());

    let mut info_b = random_network_info();
    info_b.timestamp = now() - 60;
    let p_b: PeerId = info_b.pubkey.clone().into();
    assert!(peer_manager.register_peer_connection(
        &p_b,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(None) }
    ));
    peer_manager.add_self_advertised_peer(p_b, bls, info_b);
    assert_eq!(peer_manager.peer_to_bls(&p_b), Some(bls));
    peer_manager.update_committees(HashSet::new(), HashSet::from([bls]), HashSet::new());

    // the member's record under `B` is banned directly, score included, as in
    // `test_committee_merge_of_banned_record_keeps_open_connection`
    let _ = peer_manager.peers.update_connection_status(&p_b, NewConnectionStatus::Banned);
    peer_manager.register_disconnected(&p_b);
    assert!(peer_manager.peer_banned(&p_b), "the member's record is banned");
    assert!(
        peer_manager.peers.get_peer(&p_b).expect("member record").reputation().banned(),
        "the member's score is banned, so the restore carries a banned score"
    );

    // `A` connects and pushes the key's older record: it is stale against the cache, so the
    // cached binding is restored, merging over `B`'s banned record
    assert!(peer_manager.register_peer_connection(
        &p_a,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(None) }
    ));
    collect_all_events(&mut peer_manager);
    peer_manager.add_self_advertised_peer(p_a, bls, info_a);
    assert_eq!(peer_manager.peer_to_bls(&p_a), Some(bls), "A holds the member's record");
    let events = collect_all_events(&mut peer_manager);
    assert!(
        !events.iter().any(|event| matches!(
            event,
            PeerEvent::DisconnectPeer(id) | PeerEvent::Banned(id) if *id == p_a
        )),
        "the forgiven member keeps its connection: {events:?}"
    );
    assert!(peer_manager.is_connected(&p_a));
    assert!(!peer_manager.peer_banned(&p_a));
}

/// Answering a peer-exchange request disconnects the peer without a ban. When the peer's ban is
/// already pending, the ban still completes on close: for a plain protocol fault, and for the ban
/// a pinned key's record carried onto the connection (issue #1938).
#[tokio::test]
async fn test_peer_exchange_disconnect_keeps_pending_ban() {
    // a protocol fault on an open connection
    let mut peer_manager = create_test_peer_manager(None);
    let peer = PeerId::random();
    let ip = std::net::IpAddr::from(Ipv4Addr::new(10, 0, 38, 2));
    assert!(peer_manager.register_peer_connection(
        &peer,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(Some(ip)) }
    ));
    peer_manager.process_penalty(peer, Penalty::Fatal);
    peer_manager.disconnect_peer(peer, false);
    collect_all_events(&mut peer_manager);
    peer_manager.register_disconnected(&peer);
    let events = collect_all_events(&mut peer_manager);
    assert!(
        events.iter().any(|event| matches!(event, PeerEvent::Banned(id) if *id == peer)),
        "{events:?}"
    );
    assert!(peer_manager.peer_banned(&peer));

    // the ban a pinned key's record carried onto an open connection
    let (mut peer_manager, p2, banned_ip) =
        merge_banned_pinned_record(true, PinnedRecordArrival::Relayed, true);
    peer_manager.disconnect_peer(p2, false);
    collect_all_events(&mut peer_manager);
    peer_manager.register_disconnected(&p2);
    let events = collect_all_events(&mut peer_manager);
    assert!(
        events.iter().any(|event| matches!(event, PeerEvent::Banned(id) if *id == p2)),
        "{events:?}"
    );
    let status = *peer_manager.peers.get_peer(&p2).expect("promoted record").connection_status();
    assert!(matches!(status, ConnectionStatus::Banned { .. }), "{status:?}");
    assert!(peer_manager.peers.ip_banned(&banned_ip), "P1's IP is banned again");
}

/// A record restored from the cache (`rebind_from_cache`) can merge a pinned key's banned record
/// onto an open connection, like the cache path. Its connection is closed and the ban completes on
/// close (issue #1938).
///
/// The restore merges only when the cached record and the peer store's binding name different
/// network keys. Node startup pins every bootstrap key before it listens, so this order is built
/// by hand: a restored record for network key `A`, then the key's own record for `B` while it is
/// not yet pinned, which rebinds only the peer store, then the pin.
#[tokio::test]
async fn test_rebind_from_cache_bans_merged_record() {
    let mut peer_manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([40; 32])).public();
    let banned_ip = std::net::IpAddr::from(Ipv4Addr::new(10, 0, 40, 1));

    let mut info_a = random_network_info();
    info_a.timestamp = now() - 120;
    let p_a: PeerId = info_a.pubkey.clone().into();
    peer_manager.add_restored_peer(bls, info_a.clone());

    let mut info_b = random_network_info();
    info_b.timestamp = now() - 60;
    let p_b: PeerId = info_b.pubkey.clone().into();
    assert!(peer_manager.register_peer_connection(
        &p_b,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(Some(banned_ip)) }
    ));
    peer_manager.add_self_advertised_peer(p_b, bls, info_b);
    assert_eq!(peer_manager.peer_to_bls(&p_b), Some(bls));
    peer_manager.add_bootstrap_peer(bls, random_network_info());

    // the key is banned under `B`; a second banned peer shares its IP
    peer_manager.process_penalty(p_b, Penalty::Fatal);
    peer_manager.register_disconnected(&p_b);
    let neighbor = PeerId::random();
    assert!(peer_manager.register_peer_connection(
        &neighbor,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(Some(banned_ip)) }
    ));
    peer_manager.process_penalty(neighbor, Penalty::Fatal);
    peer_manager.register_disconnected(&neighbor);
    assert!(peer_manager.peers.ip_banned(&banned_ip));

    // `A` connects and pushes the key's older record: it is stale against the cache, so the
    // cached binding is restored, merging over `B`'s banned record
    assert!(peer_manager.register_peer_connection(
        &p_a,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(None) }
    ));
    collect_all_events(&mut peer_manager);
    peer_manager.add_self_advertised_peer(p_a, bls, info_a);
    assert_eq!(peer_manager.peer_to_bls(&p_a), Some(bls));
    let events = collect_all_events(&mut peer_manager);
    assert_closed_once_with_ban_pending(&peer_manager, p_a, &events);

    peer_manager.register_disconnected(&p_a);
    let events = collect_all_events(&mut peer_manager);
    assert_banned_once(&peer_manager, p_a, &events);
    assert!(peer_manager.peers.ip_banned(&banned_ip), "B's IP is banned again");
}

/// A key's own record that binds it to a connection that has already closed, when the key is
/// banned under another peer id, bans that peer id at once (issue #1938).
#[tokio::test]
async fn test_self_advertised_record_onto_closed_source_bans_it() {
    let mut peer_manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([41; 32])).public();
    let banned_ip = std::net::IpAddr::from(Ipv4Addr::new(10, 0, 41, 1));

    let mut first = random_network_info();
    first.timestamp = now() - 60;
    let p1: PeerId = first.pubkey.clone().into();
    assert!(peer_manager.register_peer_connection(
        &p1,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(Some(banned_ip)) }
    ));
    peer_manager.add_self_advertised_peer(p1, bls, first);
    peer_manager.process_penalty(p1, Penalty::Fatal);
    peer_manager.register_disconnected(&p1);
    let neighbor = PeerId::random();
    assert!(peer_manager.register_peer_connection(
        &neighbor,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(Some(banned_ip)) }
    ));
    peer_manager.process_penalty(neighbor, Penalty::Fatal);
    peer_manager.register_disconnected(&neighbor);
    assert!(peer_manager.peers.ip_banned(&banned_ip));

    // `P2` connects and closes before its record is processed
    let second = random_network_info();
    let p2: PeerId = second.pubkey.clone().into();
    assert!(peer_manager.register_peer_connection(
        &p2,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(None) }
    ));
    peer_manager.register_disconnected(&p2);
    collect_all_events(&mut peer_manager);
    peer_manager.add_self_advertised_peer(p2, bls, second);
    assert_eq!(peer_manager.peer_to_bls(&p2), Some(bls));

    let events = collect_all_events(&mut peer_manager);
    assert!(
        events.iter().any(|event| matches!(event, PeerEvent::Banned(id) if *id == p2)),
        "{events:?}"
    );
    assert!(
        !events.iter().any(|event| matches!(event, PeerEvent::DisconnectPeer(id) if *id == p2)),
        "{events:?}"
    );
    let status = *peer_manager.peers.get_peer(&p2).expect("promoted record").connection_status();
    assert!(matches!(status, ConnectionStatus::Banned { .. }), "{status:?}");
    assert!(peer_manager.peers.ip_banned(&banned_ip), "P1's IP is banned again");
}

/// Connect `peer` from `ip`, ban it for a protocol fault, and let its connection close.
fn ban_from_ip(peer_manager: &mut PeerManager, peer: PeerId, ip: std::net::IpAddr) {
    assert!(peer_manager.register_peer_connection(
        &peer,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(Some(ip)) }
    ));
    peer_manager.process_penalty(peer, Penalty::Fatal);
    peer_manager.register_disconnected(&peer);
}

/// Assert that `events` close `peer`'s connection exactly once and that its ban waits for the
/// close.
fn assert_closed_once_with_ban_pending(
    peer_manager: &PeerManager,
    peer: PeerId,
    events: &[PeerEvent],
) {
    let closes = events
        .iter()
        .filter(|event| matches!(event, PeerEvent::DisconnectPeer(id) if *id == peer))
        .count();
    assert_eq!(closes, 1, "the connection is closed once: {events:?}");
    let status = *peer_manager.peers.get_peer(&peer).expect("record").connection_status();
    assert!(matches!(status, ConnectionStatus::Disconnecting { banned: true }), "{status:?}");
}

/// Assert that `events` announce `peer`'s ban exactly once and that its record is banned.
fn assert_banned_once(peer_manager: &PeerManager, peer: PeerId, events: &[PeerEvent]) {
    let bans =
        events.iter().filter(|event| matches!(event, PeerEvent::Banned(id) if *id == peer)).count();
    assert_eq!(bans, 1, "the ban is announced once: {events:?}");
    let status = *peer_manager.peers.get_peer(&peer).expect("record").connection_status();
    assert!(matches!(status, ConnectionStatus::Banned { .. }), "{status:?}");
}

/// Lift `peer`'s ban through the heartbeat, as it lifts once the score has recovered and the
/// temporary ban has run out.
///
/// Both clocks are `std::time::Instant`, so the test stands in for the wait: the score is reset
/// in place of its decay, and the ban's start is moved back by the ban's duration. Only the peer
/// store's ban is lifted; the manager's reconnection cache (`temporarily_banned`) keeps its own
/// clock and holds no IP counts.
fn lift_ban_by_heartbeat(peer_manager: &mut PeerManager, peer: PeerId) {
    let duration = peer_manager.config.excess_peers_reconnection_timeout;
    let expired =
        std::time::Instant::now().checked_sub(duration).expect("ban duration within clock range");
    let record = peer_manager.peers.get_peer_mut(&peer).expect("banned record");
    record.reset_score_to_max();
    record.set_connection_status(ConnectionStatus::Banned { instant: expired });
    collect_all_events(peer_manager);
    peer_manager.heartbeat();
    let events = collect_all_events(peer_manager);
    assert!(
        events.iter().any(|event| matches!(event, PeerEvent::Unbanned(id) if *id == peer)),
        "the heartbeat lifts the ban: {events:?}"
    );
    let status = *peer_manager.peers.get_peer(&peer).expect("record").connection_status();
    assert!(matches!(status, ConnectionStatus::Disconnected { .. }), "{status:?}");
    assert!(!peer_manager.peers.peer_banned(&peer));
}

/// A dial request queued before its peer was banned is refused when it leaves the queue. The
/// record stays `Banned` with its IP counts, and the requests queued behind it are still served.
#[tokio::test]
async fn test_dial_queued_before_ban_is_refused() {
    let mut peer_manager = create_test_peer_manager(None);
    let ip = std::net::IpAddr::from(Ipv4Addr::new(10, 0, 42, 1));
    ban_from_ip(&mut peer_manager, PeerId::random(), ip);

    // the target has closed, so a dial to it is queued
    let target = PeerId::random();
    assert!(peer_manager.register_peer_connection(
        &target,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(Some(ip)) }
    ));
    peer_manager.register_disconnected(&target);
    let (reply, mut result) = tokio::sync::oneshot::channel();
    peer_manager.dial_peer(target, vec![create_multiaddr(Some(ip))], Some(reply));
    let other = PeerId::random();
    peer_manager.dial_peer(other, vec![create_multiaddr(None)], None);

    // the target is banned while its request waits
    peer_manager.process_penalty(target, Penalty::Fatal);
    assert!(peer_manager.peers.ip_banned(&ip), "two banned peers ban the IP");

    let next = peer_manager.next_dial_request().expect("the request behind it");
    assert_eq!(next.peer_id, other);
    assert!(peer_manager.next_dial_request().is_none());
    assert_matches!(result.try_recv(), Ok(Err(NetworkError::DialBannedPeer(_))));
    let status = *peer_manager.peers.get_peer(&target).expect("record").connection_status();
    assert!(matches!(status, ConnectionStatus::Banned { .. }), "{status:?}");
    assert!(peer_manager.peers.ip_banned(&ip), "the ban's IP counts are kept");
}

/// A banned record merged onto a record whose observed-IP set is already full still carries the
/// IPs its ban counted, so the completed ban counts them again. When the heartbeat lifts the
/// carried ban, every IP count is back to what other banned peers hold (issue #1938 review).
#[tokio::test]
async fn test_merge_onto_full_ip_set_keeps_banned_ips() {
    for bootstrap in [false, true] {
        let mut peer_manager = create_test_peer_manager(None);
        let bls = *BlsKeypair::generate(&mut StdRng::from_seed([43; 32])).public();
        let banned_ip = std::net::IpAddr::from(Ipv4Addr::new(10, 0, 43, 1));
        let mut first = random_network_info();
        first.timestamp = now() - 60;
        let p1: PeerId = first.pubkey.clone().into();
        if bootstrap {
            peer_manager.add_bootstrap_peer(bls, first);
        } else {
            peer_manager.add_known_peer(bls, first);
        }
        ban_from_ip(&mut peer_manager, p1, banned_ip);
        ban_from_ip(&mut peer_manager, PeerId::random(), banned_ip);
        assert!(peer_manager.peers.ip_banned(&banned_ip));

        // `P2` fills its observed-IP set from fresh addresses before its record arrives
        let second = random_network_info();
        let p2: PeerId = second.pubkey.clone().into();
        let cap = crate::peers::peer::MAX_OBSERVED_IPS_PER_PEER;
        let fresh: Vec<_> = (0..cap)
            .map(|i| {
                std::net::IpAddr::from(Ipv4Addr::new(10, 1, 43, u8::try_from(i).expect("cap")))
            })
            .collect();
        for &ip in &fresh {
            assert!(peer_manager.register_peer_connection(
                &p2,
                ConnectionType::IncomingConnection { multiaddr: create_multiaddr(Some(ip)) }
            ));
        }
        collect_all_events(&mut peer_manager);
        peer_manager.add_discovered_peer(bls, second);
        assert_eq!(peer_manager.peer_to_bls(&p2), Some(bls));
        let ips: Vec<_> =
            peer_manager.peers.get_peer(&p2).expect("record").known_ip_addresses().collect();
        assert_eq!(ips.len(), cap, "bootstrap={bootstrap}: the set stays within the cap");
        assert!(ips.contains(&banned_ip), "bootstrap={bootstrap}: P1's IP is carried");

        peer_manager.register_disconnected(&p2);
        let events = collect_all_events(&mut peer_manager);
        assert!(
            events.iter().any(|event| matches!(event, PeerEvent::Banned(id) if *id == p2)),
            "bootstrap={bootstrap}: {events:?}"
        );
        assert!(
            peer_manager.peers.ip_banned(&banned_ip),
            "bootstrap={bootstrap}: P1's IP is banned again"
        );

        // the carried ban lifts: the second banned peer still counts P1's IP, and no fresh IP is
        // counted, whether the carry kept it or dropped it
        lift_ban_by_heartbeat(&mut peer_manager, p2);
        assert_eq!(peer_manager.peers.banned_ip_count(&banned_ip), 1, "bootstrap={bootstrap}");
        assert!(!peer_manager.peers.ip_banned(&banned_ip), "bootstrap={bootstrap}");
        for ip in &fresh {
            assert_eq!(peer_manager.peers.banned_ip_count(ip), 0, "bootstrap={bootstrap}: {ip}");
        }
    }
}

/// A banned record merged onto a record that is already banned with a full observed-IP set.
/// `upsert_peer` releases the promoted record's counts before the carry and counts its new set
/// after it, so each IP stays counted for this ban exactly while the record holds it, and when
/// the heartbeat lifts the ban every IP count is back to its value before either ban, other banned
/// peers' counts included (issue #1938 review).
#[tokio::test]
async fn test_merge_onto_banned_full_ip_set_restores_ip_counts() {
    let mut peer_manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([49; 32])).public();
    let cap = crate::peers::peer::MAX_OBSERVED_IPS_PER_PEER;
    let p1_ips: Vec<_> =
        (1..=3).map(|i| std::net::IpAddr::from(Ipv4Addr::new(10, 0, 49, i))).collect();
    let p2_ips: Vec<_> = (0..cap)
        .map(|i| std::net::IpAddr::from(Ipv4Addr::new(10, 1, 49, u8::try_from(i).expect("cap"))))
        .collect();
    let all_ips: Vec<_> = p1_ips.iter().chain(&p2_ips).copied().collect();
    let counts = |peer_manager: &PeerManager| -> Vec<usize> {
        all_ips.iter().map(|ip| peer_manager.peers.banned_ip_count(ip)).collect()
    };

    // other banned peers already count one of P1's IPs and one of P2's
    ban_from_ip(&mut peer_manager, PeerId::random(), p1_ips[0]);
    ban_from_ip(&mut peer_manager, PeerId::random(), p2_ips[0]);
    let before = counts(&peer_manager);

    // the key is pinned with `P1`, which connects from three IPs and is banned
    let mut first = random_network_info();
    first.timestamp = now() - 60;
    let p1: PeerId = first.pubkey.clone().into();
    peer_manager.add_known_peer(bls, first);
    for &ip in &p1_ips {
        assert!(peer_manager.register_peer_connection(
            &p1,
            ConnectionType::IncomingConnection { multiaddr: create_multiaddr(Some(ip)) }
        ));
    }
    peer_manager.process_penalty(p1, Penalty::Fatal);
    peer_manager.register_disconnected(&p1);

    // `P2` connects anonymously from a full set of fresh IPs and is banned too
    let second = random_network_info();
    let p2: PeerId = second.pubkey.clone().into();
    for &ip in &p2_ips {
        assert!(peer_manager.register_peer_connection(
            &p2,
            ConnectionType::IncomingConnection { multiaddr: create_multiaddr(Some(ip)) }
        ));
    }
    peer_manager.process_penalty(p2, Penalty::Fatal);
    peer_manager.register_disconnected(&p2);
    assert!(peer_manager.peers.peer_banned(&p1) && peer_manager.peers.peer_banned(&p2));
    let both_banned: Vec<_> = before.iter().map(|count| count + 1).collect();
    assert_eq!(counts(&peer_manager), both_banned, "each ban counts each of its IPs once");

    // the key's record moves onto `P2`: P1's IPs come first in the merged set, which then drops
    // some of P2's own
    collect_all_events(&mut peer_manager);
    peer_manager.add_discovered_peer(bls, second);
    assert_eq!(peer_manager.peer_to_bls(&p2), Some(bls));
    let events = collect_all_events(&mut peer_manager);
    assert!(
        !events.iter().any(|event| matches!(
            event,
            PeerEvent::DisconnectPeer(id) | PeerEvent::Banned(id) if *id == p2
        )),
        "the record was already banned, so nothing new happens: {events:?}"
    );
    let status = *peer_manager.peers.get_peer(&p2).expect("record").connection_status();
    assert!(matches!(status, ConnectionStatus::Banned { .. }), "{status:?}");
    let kept: HashSet<_> =
        peer_manager.peers.get_peer(&p2).expect("record").known_ip_addresses().collect();
    assert_eq!(kept.len(), cap, "the merged set stays within the cap");
    assert!(p1_ips.iter().all(|ip| kept.contains(ip)), "P1's IPs are carried");
    let merged: Vec<_> = all_ips
        .iter()
        .zip(&before)
        .map(|(ip, count)| count + usize::from(kept.contains(ip)))
        .collect();
    assert_eq!(
        counts(&peer_manager),
        merged,
        "one ban now counts exactly the IPs the merged record holds"
    );
    assert!(peer_manager.peers.ip_banned(&p1_ips[0]), "P1's shared IP is still banned");

    // the merged ban lifts: every count is back to its value before either ban
    lift_ban_by_heartbeat(&mut peer_manager, p2);
    assert_eq!(counts(&peer_manager), before);
}

/// A record that would move a committee member's network key under a key outside every
/// committee is refused, on the cache path and on the self-advertised path, so the member's
/// connection is not closed or banned for the other key's ban.
#[tokio::test]
async fn test_record_cannot_move_a_member_network_key() {
    let mut peer_manager = create_test_peer_manager(None);
    let member_key = *BlsKeypair::generate(&mut StdRng::from_seed([44; 32])).public();
    peer_manager.update_committees(HashSet::new(), HashSet::from([member_key]), HashSet::new());
    let mut member = random_network_info();
    member.timestamp = now() - 120;
    let n: PeerId = member.pubkey.clone().into();
    peer_manager.add_discovered_peer(member_key, member.clone());
    assert_eq!(peer_manager.peer_to_bls(&n), Some(member_key));
    assert!(peer_manager.register_peer_connection(
        &n,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(None) }
    ));

    // a pinned key outside the committee, banned under `P1`
    let pinned = *BlsKeypair::generate(&mut StdRng::from_seed([45; 32])).public();
    let mut first = random_network_info();
    first.timestamp = now() - 60;
    let p1: PeerId = first.pubkey.clone().into();
    peer_manager.add_bootstrap_peer(pinned, first);
    ban_from_ip(&mut peer_manager, p1, std::net::IpAddr::from(Ipv4Addr::new(10, 0, 44, 1)));
    // a key that is neither pinned nor in a committee, bound by its own record to `P3` and banned
    // there
    let unpinned = *BlsKeypair::generate(&mut StdRng::from_seed([46; 32])).public();
    let mut third = random_network_info();
    third.timestamp = now() - 60;
    let p3: PeerId = third.pubkey.clone().into();
    assert!(peer_manager.register_peer_connection(
        &p3,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(None) }
    ));
    peer_manager.add_self_advertised_peer(p3, unpinned, third);
    assert_eq!(peer_manager.peer_to_bls(&p3), Some(unpinned));
    peer_manager.process_penalty(p3, Penalty::Fatal);
    peer_manager.register_disconnected(&p3);
    assert!(peer_manager.peer_banned(&p3));
    collect_all_events(&mut peer_manager);

    let onto_member = |timestamp| NetworkInfo {
        pubkey: member.pubkey.clone(),
        multiaddrs: member.multiaddrs.clone(),
        timestamp,
        rpc: None,
    };
    // each arrival is checked on its own: had a record moved the member's key, the merge would
    // carry that key's ban onto `N` and close the member's connection
    let member_unchanged = |peer_manager: &mut PeerManager, arrival: &str| {
        assert_eq!(
            peer_manager.peer_to_bls(&n),
            Some(member_key),
            "{arrival}: the member keeps its binding"
        );
        let events = collect_all_events(peer_manager);
        assert!(
            !events.iter().any(|event| matches!(
                event,
                PeerEvent::DisconnectPeer(id) | PeerEvent::Banned(id) if *id == n
            )),
            "{arrival}: {events:?}"
        );
        assert!(peer_manager.is_connected(&n), "{arrival}");
        assert!(!peer_manager.peer_banned(&n), "{arrival}");
    };
    peer_manager.add_discovered_peer(pinned, onto_member(now() - 30));
    member_unchanged(&mut peer_manager, "relayed record of the pinned key");
    peer_manager.add_self_advertised_peer(n, pinned, onto_member(now() - 20));
    member_unchanged(&mut peer_manager, "own record of the pinned key");
    peer_manager.add_self_advertised_peer(n, unpinned, onto_member(now() - 10));
    member_unchanged(&mut peer_manager, "own record of the unpinned key");
    assert_eq!(peer_manager.peer_to_bls(&p3), Some(unpinned), "the unpinned key stays on P3");
}

/// A key pinned at runtime with `AddTrustedPeerAndDial` takes the same cache path: its banned
/// record bound onto an open connection ends it, and the ban completes on close (issue #1938).
#[tokio::test]
async fn test_trusted_dial_pin_merge_of_banned_record_disconnects_open_connection() {
    let mut peer_manager = create_test_peer_manager(None);
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([47; 32])).public();
    let banned_ip = std::net::IpAddr::from(Ipv4Addr::new(10, 0, 47, 1));
    let first = random_network_info();
    let p1: PeerId = first.pubkey.clone().into();
    let (reply, _result) = tokio::sync::oneshot::channel();
    peer_manager.add_trusted_peer_and_dial(bls, first, reply);
    ban_from_ip(&mut peer_manager, p1, banned_ip);
    assert!(peer_manager.peer_banned(&p1), "operator trust does not exempt a protocol fault");
    ban_from_ip(&mut peer_manager, PeerId::random(), banned_ip);
    assert!(peer_manager.peers.ip_banned(&banned_ip));

    let second = random_network_info();
    let p2: PeerId = second.pubkey.clone().into();
    assert!(peer_manager.register_peer_connection(
        &p2,
        ConnectionType::IncomingConnection { multiaddr: create_multiaddr(None) }
    ));
    collect_all_events(&mut peer_manager);
    peer_manager.add_self_advertised_peer(p2, bls, second);
    assert_eq!(peer_manager.peer_to_bls(&p2), Some(bls));
    let events = collect_all_events(&mut peer_manager);
    assert_closed_once_with_ban_pending(&peer_manager, p2, &events);

    peer_manager.register_disconnected(&p2);
    let events = collect_all_events(&mut peer_manager);
    assert_banned_once(&peer_manager, p2, &events);
    assert!(peer_manager.peers.ip_banned(&banned_ip), "P1's IP is banned again");
}
