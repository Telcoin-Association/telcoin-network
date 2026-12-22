//! Tests networking using libp2p between peers.

use super::*;
use crate::{
    common::{
        create_multiaddr, TestPrimaryRequest, TestPrimaryResponse, TestWorkerRequest,
        TestWorkerResponse, TEST_HEARTBEAT_INTERVAL,
    },
    freshness::RecordTimestamp,
    is_unsupported_protocol,
    peers::UNIDENTIFIED_CHARGE_INTERVAL,
    types::{EpochPosition, GossipValidation, GossipVerdict, RecordDomain},
};
use assert_matches::assert_matches;
use eyre::eyre;
use futures::{AsyncReadExt as _, AsyncWriteExt as _};
use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};
use rand::{rngs::StdRng, SeedableRng as _};
use std::{collections::BTreeMap, num::NonZeroUsize};
use tn_config::{ConsensusConfig, NetworkConfig};
use tn_reth::test_utils::fixture_batch_with_transactions;
use tn_storage::mem_db::MemDatabase;
use tn_test_utils::{wait_until, CommitteeFixture};
use tn_types::{BlsKeypair, Certificate, Header, NetworkPublicKey, TaskManager, DEFAULT_WORKER_ID};
use tokio::{sync::mpsc, time::timeout};

/// Test topic for gossip.
const TEST_TOPIC: &str = "test-topic";

/// Build a real transport using the supplied identity, including when restarting an offline hub.
fn trusted_hub_network(
    config: ConsensusConfig<MemDatabase>,
    tasks: &TaskManager,
) -> crate::types::NetworkResult<NetworkPeer<TestWorkerRequest, TestWorkerResponse>> {
    let (events, network_events) = mpsc::channel(10);
    let network = ConsensusNetwork::new(
        config.network_config(),
        events,
        config.key_config().clone(),
        config.key_config().primary_network_keypair().clone(),
        MemDatabase::default(),
        tasks.get_spawner(),
        NetworkType::Primary,
        config.primary_address(),
        None,
    )?;
    let network_handle = network.network_handle();
    Ok(NetworkPeer { config, network_events, network_handle, network })
}

/// A hub reconnects over authenticated QUIC with the population target already satisfied.
#[tokio::test]
async fn trusted_hub_reconnects_over_transport_and_stops_on_shutdown() -> eyre::Result<()> {
    let mut settings = NetworkConfig::default();
    settings.peer_config_mut().target_num_peers = 1;
    settings.peer_config_mut().heartbeat_interval = TEST_HEARTBEAT_INTERVAL;
    let fixture =
        CommitteeFixture::builder(MemDatabase::default).with_network_config(settings).build();
    let mut configs = fixture.authorities().take(3).map(|authority| authority.consensus_config());
    let tasks = TaskManager::default();
    let NetworkPeer {
        config: local_config,
        network_handle: local,
        network: local_network,
        network_events: _local_events,
    } = trusted_hub_network(configs.next().ok_or_else(|| eyre!("local config"))?, &tasks)?;
    let NetworkPeer {
        config: hub_config,
        network_handle: hub,
        network: hub_network,
        network_events: _hub_events,
    } = trusted_hub_network(configs.next().ok_or_else(|| eyre!("hub config"))?, &tasks)?;
    let NetworkPeer {
        config: other_config,
        network_handle: other,
        network: other_network,
        network_events: _other_events,
    } = trusted_hub_network(configs.next().ok_or_else(|| eyre!("unrelated config"))?, &tasks)?;
    let local_task = tokio::spawn(local_network.run());
    let hub_task = tokio::spawn(hub_network.run());
    let other_task = tokio::spawn(other_network.run());
    local.start_listening(local_config.primary_address()).await?;
    hub.start_listening(hub_config.primary_address()).await?;
    other.start_listening(other_config.primary_address()).await?;
    let hub_bls = hub_config.key_config().primary_public_key();
    let other_bls = other_config.key_config().primary_public_key();
    let endpoint = |config: &ConsensusConfig<MemDatabase>| tn_types::P2pNode {
        network_key: config.key_config().primary_network_public_key(),
        network_address: config.primary_address(),
        rpc: None,
    };
    // Keep the existing committee connection when the hub takes us above the population target.
    local
        .update_committees(
            std::collections::HashSet::new(),
            std::collections::HashSet::from([other_bls]),
            std::collections::HashSet::new(),
        )
        .await?;
    local.add_bootstrap_peers([(other_bls, endpoint(&other_config))].into_iter().collect()).await?;
    local.dial_by_bls(other_bls).await?;
    wait_until(Duration::from_secs(15), "committee peer fills the population target", || async {
        Ok(local.established_peer_count().await? == 1)
    })
    .await?;
    local.add_trusted_peers([(hub_bls, endpoint(&hub_config))].into_iter().collect()).await?;
    wait_until(
        Duration::from_secs(15),
        "trusted hub connects alongside unrelated peer",
        || async { Ok(local.established_peer_count().await? == 2) },
    )
    .await?;
    hub_task.abort();
    assert!(hub_task.await.err().is_some_and(|error| error.is_cancelled()));
    // Count connected peers, excluding pending dials while the hub is offline.
    // `connected_peer_count` also includes pending dials.
    wait_until(
        Duration::from_secs(15),
        "hub disconnect leaves unrelated peer connected",
        || async { Ok(local.established_peer_count().await? == 1) },
    )
    .await?;
    local
        .update_committees(
            std::collections::HashSet::from([hub_bls]),
            std::collections::HashSet::from([other_bls]),
            std::collections::HashSet::new(),
        )
        .await?;
    let NetworkPeer {
        network_handle: restarted_hub,
        network,
        network_events: _restarted_events,
        ..
    } = trusted_hub_network(hub_config.clone(), &tasks)?;
    let restarted_task = tokio::spawn(network.run());
    // The QUIC endpoint of the stopped hub keeps its UDP socket until its closed connections
    // drain. Thus the first bind to the same address can fail, so retry it.
    let hub_address = hub_config.primary_address();
    wait_until(
        Duration::from_secs(15),
        "restarted hub binds the address of the stopped hub",
        || async { Ok(restarted_hub.start_listening(hub_address.clone()).await.is_ok()) },
    )
    .await?;
    wait_until(
        Duration::from_secs(15),
        "trusted hub reconnects after outage and rotation",
        || async { Ok(local.established_peer_count().await? == 2) },
    )
    .await?;
    local_task.abort();
    assert!(local_task.await.err().is_some_and(|error| error.is_cancelled()));
    assert!(
        local.connected_peer_count().await.is_err(),
        "shutdown closes the retry owner's command receiver"
    );
    restarted_task.abort();
    other_task.abort();
    let _ = restarted_task.await;
    let _ = other_task.await;
    Ok(())
}

/// A permitted advertised endpoint for record fixtures that never bind or dial it.
fn record_endpoint() -> Multiaddr {
    Multiaddr::empty()
        .with(libp2p::multiaddr::Protocol::Ip4([192, 0, 2, 1].into()))
        .with(libp2p::multiaddr::Protocol::Udp(8000))
        .with(libp2p::multiaddr::Protocol::QuicV1)
}

/// Co-sign `info` with `network_key` for the primary domain on `chain_id`, binding the network
/// key to `bls_key`. Mirrors the private `NodeRecord::network_signing_bytes` (issue #1751).
fn primary_cosignature(
    network_key: &NetworkKeypair,
    chain_id: u64,
    bls_key: &BlsPublicKey,
    info: &NetworkInfo,
) -> Vec<u8> {
    network_key
        .sign(&encode(&(
            b"telcoin-network/node-record/network-key/v1".as_slice(),
            chain_id,
            0u8,
            0u16,
            bls_key,
            info,
        )))
        .expect("ed25519 signing is infallible")
}

/// Query both public counts while processing only commands, leaving swarm progress under the
/// test's control so a pending dial cannot race a handshake or a dial failure.
async fn query_peer_counts(
    network: &mut ConsensusNetworkMemoryDB<TestWorkerRequest, TestWorkerResponse>,
) -> eyre::Result<(usize, usize)> {
    let handle = network.network_handle();
    let (counts, processed) = tokio::join!(
        async {
            Ok::<_, eyre::Report>((
                handle.connected_peer_count().await?,
                handle.established_peer_count().await?,
            ))
        },
        async {
            let command = network.commands.recv().await.ok_or_else(|| eyre!("commands closed"))?;
            network.process_command(command)?;
            let command = network.commands.recv().await.ok_or_else(|| eyre!("commands closed"))?;
            network.process_command(command)?;
            Ok::<_, eyre::Report>(())
        }
    );
    processed?;
    counts
}

/// Readiness excludes pending dials, counts each peer once in the request-routing queue, and
/// returns to zero when the established peer disconnects.
#[tokio::test]
async fn established_peer_count_excludes_pending_dials() -> eyre::Result<()> {
    use libp2p::{core::Endpoint, swarm::ConnectionId};

    let TestTypes { mut peer1, peer2, _task_manager } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let network = &mut peer1.network;
    let peer_id = *peer2.network.swarm.local_peer_id();
    let addr = peer2.config.primary_address();
    assert_eq!(query_peer_counts(network).await?, (0, 0));

    // Exercise the same registration hook as a kademlia-initiated dial, without polling the swarm.
    network.swarm.behaviour_mut().peer_manager.handle_pending_outbound_connection(
        ConnectionId::new_unchecked(1),
        Some(peer_id),
        std::slice::from_ref(&addr),
        Endpoint::Dialer,
    )?;
    assert_eq!(query_peer_counts(network).await?, (1, 0));
    let (reply, response) = oneshot::channel();
    network.process_command(NetworkCommand::SendRequestAny {
        request: TestWorkerRequest::MissingBatches(Vec::new()),
        reply,
    })?;
    assert_matches!(response.await?, Err(NetworkError::NoPeers));

    network.process_peer_manager_event(PeerEvent::PeerConnected(peer_id, addr.clone()))?;
    assert_eq!(query_peer_counts(network).await?.1, 1);

    network.process_peer_manager_event(PeerEvent::PeerConnected(peer_id, addr))?;
    assert_eq!(
        query_peer_counts(network).await?.1,
        1,
        "a second connection to the same peer must not add another routing entry"
    );

    network.process_peer_manager_event(PeerEvent::PeerDisconnected(peer_id))?;
    assert_eq!(query_peer_counts(network).await?.1, 0);
    Ok(())
}

/// The close of the last connection removes the peer from the request-routing queue when the peer
/// manager holds no record for that peer id and thus sends no `PeerDisconnected` (issue #1884).
#[tokio::test]
async fn last_connection_close_removes_peer_without_peer_manager_record() -> eyre::Result<()> {
    use libp2p::{core::ConnectedPoint, swarm::ConnectionId};

    let TestTypes { mut peer1, peer2, _task_manager } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let network = &mut peer1.network;
    let peer_id = *peer2.network.swarm.local_peer_id();
    let addr = peer2.config.primary_address();

    // Add the routing entry directly. The peer manager never sees this peer, so it holds no
    // record for the peer id: the state that a record move leaves for the old id.
    network.process_peer_manager_event(PeerEvent::PeerConnected(peer_id, addr.clone()))?;
    assert_eq!(query_peer_counts(network).await?.1, 1);

    // The swarm event is the only signal for this close. No `PeerDisconnected` follows it.
    network
        .process_event(SwarmEvent::ConnectionClosed {
            peer_id,
            connection_id: ConnectionId::new_unchecked(1),
            endpoint: ConnectedPoint::Listener { local_addr: addr.clone(), send_back_addr: addr },
            num_established: 0,
            cause: None,
        })
        .await?;
    assert_eq!(
        query_peer_counts(network).await?.1,
        0,
        "the close of the last connection must remove the routing entry"
    );
    Ok(())
}

/// Building a consensus config with a peer-score config whose `min_score > max_score` must fail
/// at construction, before any `PeerManager`/`Score` exists. This pins the startup wiring of
/// `ScoreConfig::validate` into `ConsensusConfig::new_with_committee`: without that call the bad
/// bounds would install into the global score config and only panic later, inside the running
/// swarm, at the first non-fatal peer penalty (`Score::add`'s `f64::clamp`).
#[test]
fn consensus_config_rejects_invalid_score_config() {
    let fixture = CommitteeFixture::builder(MemDatabase::default).build();
    // Borrow one authority's valid base config/storage/keys so the only invalid input is the
    // peer-score config we inject below.
    let (base_config, node_storage, key_config) = {
        let authority = fixture.authorities().next().expect("fixture yields an authority");
        let cc = authority.consensus_config();
        (cc.config().clone(), cc.node_storage().clone(), cc.key_config().clone())
    };

    let mut network_config = NetworkConfig::default();
    let score = &mut network_config.peer_config_mut().score_config;
    score.min_score = 1.0;
    score.max_score = -1.0;

    let Err(err) = ConsensusConfig::new_with_committee_for_test(
        base_config,
        node_storage,
        key_config,
        fixture.committee(),
        network_config,
    ) else {
        panic!("min_score > max_score must be rejected when the consensus config is built");
    };
    assert!(
        err.to_string().contains("min_score"),
        "the rejection must name the offending field, got: {err}"
    );
}

/// Helper function to create peers.
fn create_test_peers<Req: TNMessage, Res: TNMessage>(
    num_peers: NonZeroUsize,
    network_config: Option<NetworkConfig>,
) -> (TestPeer<Req, Res>, Vec<TestPeer<Req, Res>>, TaskManager) {
    let network_config = network_config.unwrap_or_default();

    let all_nodes = CommitteeFixture::builder(MemDatabase::default)
        .committee_size(num_peers)
        .with_network_config(network_config)
        .build();
    let authorities = all_nodes.authorities();
    let task_manager = TaskManager::default();
    let mut peers: Vec<_> = authorities
        .map(|a| {
            let config = a.consensus_config();
            let (tx, network_events) = mpsc::channel(10);
            let network_key = config.key_config().primary_network_keypair().clone();
            let db = MemDatabase::default();
            let network = ConsensusNetwork::<
                Req,
                Res,
                MemDatabase,
                mpsc::Sender<NetworkEvent<Req, Res>>,
            >::new(
                config.network_config(),
                tx,
                config.key_config().clone(),
                network_key,
                db,
                task_manager.get_spawner(),
                NetworkType::Primary,
                config.primary_address(),
                None,
            )
            .expect("peer1 network created");

            let network_handle = network.network_handle();
            TestPeer {
                config,
                _network_events: network_events,
                network_handle,
                network: Some(network),
            }
        })
        .collect();

    let target = peers.remove(0);

    // return task manager to prevent drop
    (target, peers, task_manager)
}

/// ConsensusNetwork backed by in-memory kad store.
type ConsensusNetworkMemoryDB<Req, Res> =
    ConsensusNetwork<Req, Res, MemDatabase, mpsc::Sender<NetworkEvent<Req, Res>>>;

/// A peer on TN
struct TestPeer<Req, Res, DB = MemDatabase>
where
    Req: TNMessage,
    Res: TNMessage,
{
    /// Peer's node config.
    config: ConsensusConfig<DB>,
    /// Receiver for network events.
    _network_events: mpsc::Receiver<NetworkEvent<Req, Res>>,
    /// Network handle to send commands.
    network_handle: NetworkHandle<Req, Res>,
    /// The network task.
    network: Option<ConsensusNetworkMemoryDB<Req, Res>>,
}
/// A peer on TN
struct NetworkPeer<Req, Res, DB = MemDatabase>
where
    Req: TNMessage,
    Res: TNMessage,
{
    /// Peer's node config.
    config: ConsensusConfig<DB>,
    /// Receiver for network events.
    network_events: mpsc::Receiver<NetworkEvent<Req, Res>>,
    /// Network handle to send commands.
    network_handle: NetworkHandle<Req, Res>,
    /// The network task.
    network: ConsensusNetwork<Req, Res, MemDatabase, mpsc::Sender<NetworkEvent<Req, Res>>>,
}

/// The type for holding testng components.
struct TestTypes<Req, Res, DB = MemDatabase>
where
    Req: TNMessage,
    Res: TNMessage,
{
    /// The first authority in the committee.
    peer1: NetworkPeer<Req, Res, DB>,
    /// The second authority in the committee.
    peer2: NetworkPeer<Req, Res, DB>,
    /// The owned task manager to prevent dropping.
    _task_manager: TaskManager,
}

/// Helper function to create an instance of [RequestHandler] for the first authority in the
/// committee.
fn create_test_types<Req, Res>() -> TestTypes<Req, Res>
where
    Req: TNMessage,
    Res: TNMessage,
{
    create_test_types_with_config::<Req, Res>(NetworkConfig::default())
}

/// Variant of [`create_test_types`] that lets a caller customize [`NetworkConfig`]
/// (e.g. shrink `kad_record_ttl` for a regression test).
///
/// The heartbeat-interval override applied by `create_test_types` is preserved here
/// so callers can opt into a custom kad TTL without having to also remember the
/// short heartbeat the peer manager needs in tests.
fn create_test_types_with_config<Req, Res>(mut network_config: NetworkConfig) -> TestTypes<Req, Res>
where
    Req: TNMessage,
    Res: TNMessage,
{
    // custom network config with short heartbeat interval for peer manager
    network_config.peer_config_mut().heartbeat_interval = TEST_HEARTBEAT_INTERVAL;

    let all_nodes =
        CommitteeFixture::builder(MemDatabase::default).with_network_config(network_config).build();
    let mut authorities = all_nodes.authorities();
    let authority_1 = authorities.next().expect("first authority");
    let authority_2 = authorities.next().expect("second authority");
    let config_1 = authority_1.consensus_config();
    let config_2 = authority_2.consensus_config();
    let (tx1, network_events_1) = mpsc::channel(10);
    let (tx2, network_events_2) = mpsc::channel(10);
    let task_manager = TaskManager::default();

    // peer1
    let network_key_1 = config_1.key_config().primary_network_keypair().clone();
    let peer1_network =
        ConsensusNetwork::<Req, Res, MemDatabase, mpsc::Sender<NetworkEvent<Req, Res>>>::new(
            config_1.network_config(),
            tx1,
            config_1.key_config().clone(),
            network_key_1,
            MemDatabase::default(),
            task_manager.get_spawner(),
            NetworkType::Primary,
            config_1.primary_address(),
            None,
        )
        .expect("peer1 network created");
    let network_handle_1 = peer1_network.network_handle();
    let peer1 = NetworkPeer {
        config: config_1,
        network_events: network_events_1,
        network_handle: network_handle_1,
        network: peer1_network,
    };

    // peer2
    let network_key_2 = config_2.key_config().primary_network_keypair().clone();
    let peer2_network =
        ConsensusNetwork::<Req, Res, MemDatabase, mpsc::Sender<NetworkEvent<Req, Res>>>::new(
            config_2.network_config(),
            tx2,
            config_2.key_config().clone(),
            network_key_2,
            MemDatabase::default(),
            task_manager.get_spawner(),
            NetworkType::Primary,
            config_2.primary_address(),
            None,
        )
        .expect("peer2 network created");
    let network_handle_2 = peer2_network.network_handle();
    let peer2 = NetworkPeer {
        config: config_2,
        network_events: network_events_2,
        network_handle: network_handle_2,
        network: peer2_network,
    };

    TestTypes { peer1, peer2, _task_manager: task_manager }
}

/// Wait for a peer's BLS key to be discovered via kademlia.
///
/// Polls `connected_peers()` until the expected BLS key appears,
/// indicating the kademlia record exchange has completed and the
/// `peer_to_bls` mapping is established.
async fn wait_for_peer_discovery<Req: TNMessage, Res: TNMessage>(
    handle: &NetworkHandle<Req, Res>,
    expected_bls: BlsPublicKey,
    timeout_duration: Duration,
) -> eyre::Result<()> {
    wait_until(timeout_duration, "peer BLS key discovery via kademlia", move || async move {
        Ok(handle.connected_peers().await?.contains(&expected_bls))
    })
    .await
}

#[tokio::test]
async fn test_valid_req_restt() -> eyre::Result<()> {
    // start honest peer1 network
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let NetworkPeer { config: config_1, network_handle: peer1, network, .. } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // start honest peer2 network
    let NetworkPeer {
        config: config_2,
        network_handle: peer2,
        network_events: mut network_events_2,
        network,
    } = peer2;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // start swarm listening on default any address
    peer1.start_listening(config_1.primary_address()).await?;
    peer2.start_listening(config_2.primary_address()).await?;

    let missing_block = fixture_batch_with_transactions(3).seal_slow();
    let digests = vec![missing_block.digest()];
    let batch_req = TestWorkerRequest::MissingBatches(digests);
    let batch_res = TestWorkerResponse::MissingBatches { batches: vec![missing_block] };

    // dial peer2
    peer1
        .add_explicit_peer(
            config_2.key_config().primary_public_key(),
            config_2.primary_networkkey(),
            config_2.primary_address(),
        )
        .await?;
    peer1.dial_by_bls(config_2.key_config().primary_public_key()).await?;

    // send request and wait for response
    let max_time = Duration::from_secs(5);

    // wait for peer2 to discover peer1's BLS key via kademlia
    wait_for_peer_discovery(&peer2, config_1.key_config().primary_public_key(), max_time).await?;

    let response_from_peer =
        peer1.send_request(batch_req.clone(), config_2.key_config().primary_public_key()).await?;
    let event =
        timeout(max_time, network_events_2.recv()).await?.expect("first network event received");

    // expect network event
    if let NetworkEvent::Request { request, channel, .. } = event {
        assert_eq!(request, batch_req);

        // send response
        peer2.send_response(batch_res.clone(), channel).await?;
    } else {
        panic!("unexpected network event received");
    }

    // expect response
    let NetworkResponseMessage { peer: _, result: response } =
        timeout(max_time, response_from_peer).await?.expect("outbound id recv")?;
    assert_eq!(response, batch_res);

    Ok(())
}

#[tokio::test]
async fn test_valid_req_res_connection_closed_cleanup() -> eyre::Result<()> {
    // start honest peer1 network
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let NetworkPeer { config: config_1, network_handle: peer1, network, .. } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // start honest peer2 network
    let NetworkPeer { config: config_2, network_handle: peer2, network, .. } = peer2;
    let peer2_network_task = tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // start swarm listening on default any address
    peer1.start_listening(config_1.primary_address()).await?;
    peer2.start_listening(config_2.primary_address()).await?;
    let peer2_id = peer2.local_peer_id().await?;

    let missing_block = fixture_batch_with_transactions(3).seal_slow();
    let digests = vec![missing_block.digest()];
    let batch_req = TestWorkerRequest::MissingBatches(digests);

    // dial peer2
    peer1
        .add_explicit_peer(
            config_2.key_config().primary_public_key(),
            config_2.primary_networkkey(),
            config_2.primary_address(),
        )
        .await?;
    peer1.dial_by_bls(config_2.key_config().primary_public_key()).await?;

    // expect no pending requests yet
    let count = peer1.get_pending_request_count().await?;
    assert_eq!(count, 0);

    // wait for peer2 to discover peer1's BLS key via kademlia
    wait_for_peer_discovery(
        &peer2,
        config_1.key_config().primary_public_key(),
        Duration::from_secs(5),
    )
    .await?;

    // send request and wait for response
    let _reply = peer1.send_request_direct(batch_req.clone(), peer2_id).await?;

    // peer1 has a pending_request now
    let count = peer1.get_pending_request_count().await?;
    assert_eq!(count, 1);

    // another sanity check
    let connected_peers = peer1.connected_peer_ids().await?;
    assert_eq!(connected_peers.len(), 1);

    // simulate crashed peer 2
    peer2_network_task.abort();
    assert!(peer2_network_task.await.unwrap_err().is_cancelled());

    // wait for peer1 to observe the disconnect and drain its pending request,
    // instead of guessing at how long the teardown plus outbound-failure delivery takes
    let handle = &peer1;
    wait_until(
        Duration::from_secs(5),
        "peer1 clears its pending request after peer2 disconnects",
        move || async move { Ok(handle.get_pending_request_count().await? == 0) },
    )
    .await?;

    // peer1 removes pending requests
    let count = peer1.get_pending_request_count().await?;
    assert_eq!(count, 0);

    Ok(())
}

#[tokio::test]
async fn test_valid_req_res_inbound_failure() -> eyre::Result<()> {
    // start honest peer1 network
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let NetworkPeer { config: config_1, network_handle: peer1, network, .. } = peer1;
    let peer1_network_task = tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // start honest peer2 network
    let NetworkPeer {
        config: config_2,
        network_handle: peer2,
        network_events: mut network_events_2,
        network,
    } = peer2;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // start swarm listening on default any address
    peer1.start_listening(config_1.primary_address()).await?;
    peer2.start_listening(config_2.primary_address()).await?;
    let peer2_id = peer2.local_peer_id().await?;

    let missing_block = fixture_batch_with_transactions(3).seal_slow();
    let digests = vec![missing_block.digest()];
    let batch_req = TestWorkerRequest::MissingBatches(digests);

    // dial peer2
    peer1
        .add_explicit_peer(
            config_2.key_config().primary_public_key(),
            config_2.primary_networkkey(),
            config_2.primary_address(),
        )
        .await?;
    peer1.dial_by_bls(config_2.key_config().primary_public_key()).await?;

    // expect no pending requests yet
    let count = peer1.get_pending_request_count().await?;
    assert_eq!(count, 0);

    // send request and wait for response
    let max_time = Duration::from_secs(5);

    // wait for peer2 to discover peer1's BLS key via kademlia
    wait_for_peer_discovery(&peer2, config_1.key_config().primary_public_key(), max_time).await?;

    let _response = peer1.send_request_direct(batch_req.clone(), peer2_id).await?;

    // peer1 has a pending_request now
    let count = peer1.get_pending_request_count().await?;
    assert_eq!(count, 1);

    // another sanity check
    let connected_peers = peer1.connected_peer_ids().await?;
    assert_eq!(connected_peers.len(), 1);

    // wait for peer2 to receive req
    let event =
        timeout(max_time, network_events_2.recv()).await?.expect("first network event received");

    // expect network event
    if let NetworkEvent::Request { request, cancel, .. } = event {
        assert_eq!(request, batch_req);

        // peer 1 crashes after making request
        peer1_network_task.abort();
        assert!(peer1_network_task.await.unwrap_err().is_cancelled());

        tokio::task::yield_now().await;
        timeout(Duration::from_secs(2), cancel).await?.expect("first network event received");
        assert_matches!((), ());
    } else {
        panic!("unexpected network event received");
    }

    // InboundFailure::Io(Kind(UnexpectedEof))
    Ok(())
}

#[tokio::test]
async fn test_outbound_failure_malicious_request() -> eyre::Result<()> {
    // start malicious peer1 network
    //
    // although these are valid req/res types, they are incorrect for the honest peer's
    // "worker" network
    let TestTypes { peer1, .. } = create_test_types::<TestPrimaryRequest, TestPrimaryResponse>();
    let NetworkPeer { config: config_1, network_handle: malicious_peer, network, .. } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // start honest peer2 network
    let TestTypes { peer2, .. } = create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let NetworkPeer { config: config_2, network_handle: honest_peer, network, .. } = peer2;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // start swarm listening on default any address
    malicious_peer.start_listening(config_1.primary_address()).await?;
    honest_peer.start_listening(config_2.primary_address()).await?;

    let honest_peer_id = honest_peer.local_peer_id().await?;
    let malicious_peer_id = malicious_peer.local_peer_id().await?;
    let honest_peer_addr = config_2.primary_address();
    let honest_peer_net = config_2.primary_networkkey();

    // this type already impl `TNMessage` but this could be incorrect message type
    let malicious_msg = TestPrimaryRequest::Vote {
        header: Header::default(),
        parents: vec![Certificate::default()],
    };

    // dial honest peer
    let honest_bls = config_2.key_config().primary_public_key();
    malicious_peer.add_explicit_peer(honest_bls, honest_peer_net, honest_peer_addr.clone()).await?;
    malicious_peer.dial_by_bls(honest_bls).await?;

    // wait for honest peer to discover malicious peer's BLS key via kademlia
    wait_for_peer_discovery(
        &honest_peer,
        config_1.key_config().primary_public_key(),
        Duration::from_secs(5),
    )
    .await?;

    // sleep for heartbeat
    tokio::time::sleep(Duration::from_secs(TEST_HEARTBEAT_INTERVAL)).await;

    // Capture each side's view of the other before the request.
    //
    // The contract under test: when a malformed *request* arrives at the responder, the
    // codec passes it up as `WireRequest::Malformed`. The responder charges the requester
    // a `Penalty::Medium` and drops the response channel, which closes the substream
    // without an answer. From the requester's side that surfaces as either
    // `OutboundFailure::ConnectionClosed` or `OutboundFailure::Io` with a transport-flap
    // `ErrorKind` (e.g. `UnexpectedEof`), and neither carries a penalty.
    //
    // The requester's own `Penalty::Medium` path requires the malformed bytes to be a
    // *response*. That is exercised separately by `test_outbound_failure_malicious_response`.
    let malicious_view_before = malicious_peer.peer_score(honest_peer_id).await?.unwrap();
    let honest_view_before = honest_peer.peer_score(malicious_peer_id).await?.unwrap();

    // honest peer returns `OutboundFailure` error
    let response_from_peer = malicious_peer.send_request(malicious_msg, honest_bls).await?;
    let res = timeout(Duration::from_secs(2), response_from_peer)
        .await?
        .expect("first network event received");

    assert_matches!(res, Err(NetworkError::Outbound(_)));

    // Allow time for any penalty propagation
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Responder's score (from the requester's view) is unchanged: a transport-level
    // OutboundFailure for a malformed-request scenario must not penalize the
    // responder. Otherwise a peer who cannot satisfy a request would be banned by
    // every requester — the ban-cascade that breaks observer joins on WAN.
    let malicious_view_after = malicious_peer.peer_score(honest_peer_id).await?.unwrap();
    assert_eq!(
        malicious_view_before, malicious_view_after,
        "requester must not penalize responder on transport-level OutboundFailure (before={malicious_view_before}, after={malicious_view_after})"
    );

    // The responder charged the requester for the malformed request: one Medium penalty.
    let honest_view_after = honest_peer.peer_score(malicious_peer_id).await?.unwrap();
    let charged = honest_view_before - honest_view_after;
    assert!(
        (MEDIUM_PENALTY - SCORE_DECAY_SLACK..=MEDIUM_PENALTY).contains(&charged),
        "responder must charge the requester one Medium penalty for a malformed request (before={honest_view_before}, after={honest_view_after})"
    );

    Ok(())
}

/// What one [`Penalty::Medium`] takes off a score.
const MEDIUM_PENALTY: f64 = 5.0;

/// What one [`Penalty::Mild`] takes off a score.
const MILD_PENALTY: f64 = 1.0;

/// How much of a penalty a heartbeat's decay may have given back by the time a test reads a score.
const SCORE_DECAY_SLACK: f64 = 0.1;

/// The request a [`raw_request_swarm`] of `u64` sends: eight `0xff` bytes, which are not a request
/// on any of the node's protocols.
///
/// As a consensus request or a goodbye they are a ULEB128 number that overflows (an enum variant
/// index or a map length), and as a record request they are trailing bytes after a unit.
const UNDECODABLE_REQUEST: u64 = u64::MAX;

/// What a [`raw_request_swarm`] speaks: gossipsub and one request-response protocol.
///
/// A node greets every new peer on gossipsub and bans a peer that refuses the protocol, so a raw
/// peer that is to be scored on its requests alone has to accept that greeting.
#[derive(NetworkBehaviour)]
struct RawBehaviour<C>
where
    C: Codec + Send + Clone + 'static,
{
    /// Accepts the node's gossipsub greeting. It subscribes to nothing.
    gossipsub: GossipBehaviour,
    /// The one request-response protocol under test.
    requests: request_response::Behaviour<C>,
}

/// A swarm whose behaviour is a [`RawBehaviour`] with these request and response types.
type RawSwarm<Req, Res> = Swarm<RawBehaviour<TNCodec<Req, Res>>>;

/// A swarm on chain `chain_id` that speaks gossipsub and `protocol`, a request-response protocol
/// with these types.
///
/// Whatever else the node it dials tries on it fails as unsupported, which is penalty-exempt, and
/// that node never learns a signed record for it. The network key it returns names the swarm's
/// identity.
fn raw_request_swarm<Req, Res>(
    chain_id: u64,
    protocol: StreamProtocol,
) -> eyre::Result<(NetworkPublicKey, RawSwarm<Req, Res>)>
where
    Req: Clone + Send + Sync + serde::Serialize + serde::de::DeserializeOwned + 'static,
    Res: Clone + Send + Sync + serde::Serialize + serde::de::DeserializeOwned + 'static,
{
    let keypair = NetworkKeypair::generate_ed25519();
    let network_key = keypair.public().into();
    let gossipsub = GossipBehaviour::new_with_transform(
        gossipsub::MessageAuthenticity::Signed(keypair.clone()),
        gossipsub_config(chain_id)?,
        RejectGossipKey,
    )
    .map_err(|e| eyre!("raw swarm gossipsub: {e}"))?;
    let requests = request_response::Behaviour::with_codec(
        TNCodec::<Req, Res>::new(1024 * 1024),
        vec![(protocol, ProtocolSupport::Full)],
        request_response::Config::default(),
    );
    let swarm = SwarmBuilder::with_existing_identity(keypair)
        .with_tokio()
        .with_quic()
        .with_behaviour(|_| RawBehaviour { gossipsub, requests })
        .map_err(|e| eyre!("raw swarm behaviour: {e:?}"))?
        .with_swarm_config(|c| c.with_idle_connection_timeout(Duration::from_secs(30)))
        .build();
    Ok((network_key, swarm))
}

/// A running network for a [`raw_request_swarm`] to dial.
struct RawTarget {
    /// The target's node config.
    config: ConsensusConfig<MemDatabase>,
    /// What the target hands to its application.
    network_events: mpsc::Receiver<NetworkEvent<TestWorkerRequest, TestWorkerResponse>>,
    /// Sends the target commands.
    handle: NetworkHandle<TestWorkerRequest, TestWorkerResponse>,
    /// Keeps the target's background tasks alive.
    _tasks: TaskManager,
}

impl RawTarget {
    /// Start a network of `network_type` and listen on its config's primary address.
    async fn start(network_type: NetworkType) -> eyre::Result<Self> {
        let mut settings = NetworkConfig::default();
        settings.peer_config_mut().heartbeat_interval = TEST_HEARTBEAT_INTERVAL;
        let fixture =
            CommitteeFixture::builder(MemDatabase::default).with_network_config(settings).build();
        let config = fixture.authorities().next().expect("first authority").consensus_config();
        let (events, network_events) = mpsc::channel(10);
        let tasks = TaskManager::default();
        let network = ConsensusNetwork::new(
            config.network_config(),
            events,
            config.key_config().clone(),
            config.key_config().primary_network_keypair().clone(),
            MemDatabase::default(),
            tasks.get_spawner(),
            network_type,
            config.primary_address(),
            None,
        )?;
        let handle = network.network_handle();
        tokio::spawn(async move {
            let res = network.run().await;
            debug!(target: "network", ?res, "target network shutdown");
        });
        handle.start_listening(config.primary_address()).await?;
        Ok(Self { config, network_events, handle, _tasks: tasks })
    }

    /// The chain id in the target's protocol names.
    fn chain_id(&self) -> u64 {
        self.config.network_config().libp2p_config().chain_id
    }

    /// The target's score for a peer it tracks.
    async fn score(&self, peer: PeerId) -> eyre::Result<f64> {
        self.handle.peer_score(peer).await?.ok_or_else(|| eyre!("{peer} is not tracked"))
    }

    /// Whether the target counts this peer as connected.
    async fn is_connected(&self, peer: PeerId) -> eyre::Result<bool> {
        Ok(self.handle.connected_peer_ids().await?.contains(&peer))
    }
}

/// Whether a request failed because the node answered it with something the raw peer cannot decode.
///
/// Every other failure means no answer came. Which one it is depends on how far the node got with
/// closing the stream, or the whole connection, so a test must not rely on the kind.
fn failed_on_an_answer(error: &request_response::OutboundFailure) -> bool {
    matches!(
        error,
        request_response::OutboundFailure::Io(error) if error.kind() == ErrorKind::InvalidData
    )
}

/// A peer that sends requests the node cannot decode on `protocol_for` is charged for each one
/// and disconnected once they add up (issue #250). Returns how many of them the node dropped and
/// how many the peer sent.
///
/// The peer is a raw swarm the node holds no BLS key for, so the penalty has to find it by peer
/// id. It sends one request at a time, and the node's score for it is read after each: the node
/// applies the penalty before it drops the response channel, and the peer sees the request fail
/// only once that closes the stream. The first request costs one Medium penalty and no more, so
/// a single malformed request does not disconnect anyone. The node answers none of them, and
/// nothing reaches the application.
async fn assert_malformed_requests_disconnect(
    network_type: NetworkType,
    protocol_for: fn(&NetworkType, u64) -> NetworkResult<StreamProtocol>,
) -> eyre::Result<(usize, usize)> {
    let mut target = RawTarget::start(network_type).await?;
    let chain_id = target.chain_id();
    let (raw_key, mut raw_swarm) =
        raw_request_swarm::<u64, u64>(chain_id, protocol_for(&network_type, chain_id)?)?;
    let raw_peer_id = PeerId::from(raw_key);
    raw_swarm.dial(target.config.primary_address())?;

    // one score per request the target dropped, read once the raw peer saw the request fail
    let mut scores = Vec::new();
    let mut sent = 0;
    let until_closed = async {
        loop {
            match raw_swarm.select_next_some().await {
                SwarmEvent::ConnectionEstablished { peer_id, .. } => {
                    let requests = &mut raw_swarm.behaviour_mut().requests;
                    requests.send_request(&peer_id, UNDECODABLE_REQUEST.into());
                    sent += 1;
                }
                SwarmEvent::Behaviour(RawBehaviourEvent::Requests(
                    request_response::Event::OutboundFailure { peer, error, .. },
                )) => {
                    eyre::ensure!(
                        !failed_on_an_answer(&error),
                        "the target answered a request it could not decode: {error:?}"
                    );
                    scores.push(target.score(raw_peer_id).await?);
                    if raw_swarm.is_connected(&peer) {
                        let requests = &mut raw_swarm.behaviour_mut().requests;
                        requests.send_request(&peer, UNDECODABLE_REQUEST.into());
                        sent += 1;
                    }
                }
                SwarmEvent::Behaviour(RawBehaviourEvent::Requests(
                    request_response::Event::Message {
                        message: request_response::Message::Response { .. },
                        ..
                    },
                )) => return Err(eyre!("the target answered a request it could not decode")),
                SwarmEvent::ConnectionClosed { .. } => return Ok(()),
                SwarmEvent::OutgoingConnectionError { error, .. } => {
                    return Err(eyre!("raw peer failed to connect: {error:?}"))
                }
                _ => {}
            }
        }
    };
    timeout(Duration::from_secs(20), until_closed)
        .await
        .map_err(|_| eyre!("the target never closed the connection: scores {scores:?}"))??;

    let first = scores.first().copied().expect("at least one request failed");
    assert!(
        (-MEDIUM_PENALTY..=-MEDIUM_PENALTY + SCORE_DECAY_SLACK).contains(&first),
        "the first malformed request costs one Medium penalty: {scores:?}"
    );
    let disconnect_threshold =
        target.config.network_config().peer_config().score_config.min_score_before_disconnect;
    // The close can overtake the last request's failure, so read the score again. Heartbeats may
    // have decayed it since the disconnect, by far less than the one penalty that tells the
    // threshold from the score before it.
    let last = target.score(raw_peer_id).await?;
    let lowest = scores.iter().copied().fold(last, f64::min);
    assert!(
        lowest <= disconnect_threshold + MEDIUM_PENALTY / 2.0,
        "the target disconnects at the threshold {disconnect_threshold}: {scores:?}, then {last}"
    );
    assert!(
        !target.is_connected(raw_peer_id).await?,
        "the target no longer counts the raw peer as connected"
    );
    assert!(
        target.network_events.try_recv().is_err(),
        "a malformed request is never forwarded to the application"
    );
    Ok((scores.len(), sent))
}

/// Send `count` well-formed requests that the target cannot serve, one after the other, and
/// return its score for the sender after each.
///
/// The raw peer never sends a signed record and its requests decode. The target cannot serve
/// them, because the application needs the requester's confirmed key, so it hands each one to the
/// application as an error to answer. This stands in for the application and drops the channel,
/// which fails the request on the raw peer and makes it send the next.
async fn send_unidentified_requests(
    target: &mut RawTarget,
    raw_peer_id: PeerId,
    raw_swarm: &mut RawSwarm<TestWorkerRequest, TestWorkerResponse>,
    count: usize,
) -> eyre::Result<Vec<f64>> {
    let well_formed = || WireRequest::from(TestWorkerRequest::MissingBatches(Vec::new()));
    raw_swarm.dial(target.config.primary_address())?;
    let mut scores = Vec::new();
    let until_sent = async {
        while scores.len() < count {
            tokio::select! {
                event = raw_swarm.select_next_some() => match event {
                    SwarmEvent::ConnectionEstablished { peer_id, .. } => {
                        raw_swarm.behaviour_mut().requests.send_request(&peer_id, well_formed());
                    }
                    // the application dropped the channel: send the next request
                    SwarmEvent::Behaviour(RawBehaviourEvent::Requests(
                        request_response::Event::OutboundFailure { peer, .. },
                    )) if raw_swarm.is_connected(&peer) => {
                        raw_swarm.behaviour_mut().requests.send_request(&peer, well_formed());
                    }
                    SwarmEvent::ConnectionClosed { cause, .. } => {
                        return Err(eyre!("the target closed the connection: {cause:?}"))
                    }
                    SwarmEvent::OutgoingConnectionError { error, .. } => {
                        return Err(eyre!("raw peer failed to connect: {error:?}"))
                    }
                    _ => {}
                },
                event = target.network_events.recv() => match event {
                    Some(NetworkEvent::Error(message, channel)) => {
                        eyre::ensure!(
                            message.contains("requesting peer unknown"),
                            "unexpected error for the application: {message}"
                        );
                        scores.push(target.score(raw_peer_id).await?);
                        // answer nothing: the raw peer sees the request fail and sends the next
                        drop(channel);
                    }
                    Some(NetworkEvent::Request { .. }) => {
                        return Err(eyre!("a request from an unidentified peer was forwarded"))
                    }
                    Some(_) => {}
                    None => return Err(eyre!("the target's event stream closed")),
                },
            }
        }
        Ok(())
    };
    let outcome = timeout(Duration::from_secs(20), until_sent).await;
    outcome.map_err(|_| eyre!("not every request arrived: scores {scores:?}"))??;
    Ok(scores)
}

/// More well-formed requests than Mild penalties fit between a new peer and a disconnect.
const UNIDENTIFIED_BURST: usize = 25;

/// A peer the node holds no BLS key for is charged a Mild penalty for the requests it sends, once
/// per interval and not once per request.
///
/// An honest peer can send any number before its record arrives, so a burst that would reach the
/// disconnect threshold at one penalty each leaves the peer connected.
#[tokio::test(flavor = "multi_thread")]
async fn test_requests_from_unidentified_peer_are_charged_mildly() -> eyre::Result<()> {
    let mut target = RawTarget::start(NetworkType::Primary).await?;
    let chain_id = target.chain_id();
    let (raw_key, mut raw_swarm) =
        raw_request_swarm(chain_id, NetworkType::Primary.req_res_protocol(chain_id)?)?;
    let raw_peer_id = PeerId::from(raw_key);
    let started = std::time::Instant::now();
    let scores =
        send_unidentified_requests(&mut target, raw_peer_id, &mut raw_swarm, UNIDENTIFIED_BURST)
            .await?;

    let first = scores.first().copied().expect("at least one request reached the application");
    assert!(
        (-MILD_PENALTY..=-MILD_PENALTY + SCORE_DECAY_SLACK).contains(&first),
        "the first request costs one Mild penalty: {scores:?}"
    );
    // one charge at the start and one for each full interval since, however slow the host is
    let intervals = started.elapsed().as_secs() / UNIDENTIFIED_CHARGE_INTERVAL.as_secs();
    let last = scores.last().copied().expect("at least one request reached the application");
    assert!(
        last >= -MILD_PENALTY * (1 + intervals) as f64,
        "a burst costs one Mild penalty per interval ({intervals} passed): {scores:?}"
    );
    assert!(target.is_connected(raw_peer_id).await?, "a burst does not disconnect the peer");
    Ok(())
}

/// A peer that configuration names pays nothing for the requests it sends while its signed record
/// is still to come. The node knows its key and cannot serve it yet either.
#[tokio::test(flavor = "multi_thread")]
async fn test_requests_from_configured_peer_are_free_before_its_record() -> eyre::Result<()> {
    let mut target = RawTarget::start(NetworkType::Primary).await?;
    let chain_id = target.chain_id();
    let (raw_key, mut raw_swarm) =
        raw_request_swarm(chain_id, NetworkType::Primary.req_res_protocol(chain_id)?)?;
    let raw_peer_id = PeerId::from(raw_key.clone());
    let raw_bls = *BlsKeypair::generate(&mut StdRng::from_seed([53; 32])).public();
    let endpoint = tn_types::P2pNode {
        network_key: raw_key,
        network_address: create_multiaddr(None),
        rpc: None,
    };
    target.handle.add_bootstrap_peers([(raw_bls, endpoint)].into_iter().collect()).await?;

    let scores =
        send_unidentified_requests(&mut target, raw_peer_id, &mut raw_swarm, UNIDENTIFIED_BURST)
            .await?;
    assert_eq!(scores, vec![0.0; UNIDENTIFIED_BURST], "a configured peer is never charged");
    assert_eq!(target.handle.verified_peer_bls(raw_peer_id).await?, None, "it stays unconfirmed");
    assert!(target.is_connected(raw_peer_id).await?, "a configured peer stays connected");
    Ok(())
}

/// A peer the node holds no BLS key for can ask for the node's record without a charge, whether
/// the node serves the record or refuses it. That request is part of how two peers identify
/// each other.
#[tokio::test(flavor = "multi_thread")]
async fn test_record_requests_from_unidentified_peer_are_free() -> eyre::Result<()> {
    let target = RawTarget::start(NetworkType::Primary).await?;
    let chain_id = target.chain_id();
    let (raw_key, mut raw_swarm) = raw_request_swarm::<(), RecordResponse>(
        chain_id,
        NetworkType::Primary.record_exchange_protocol(chain_id)?,
    )?;
    let raw_peer_id = PeerId::from(raw_key);
    raw_swarm.dial(target.config.primary_address())?;

    // whether the target served its record, for each request
    let mut served = Vec::new();
    let until_answered = async {
        while served.len() < UNIDENTIFIED_BURST {
            match raw_swarm.select_next_some().await {
                SwarmEvent::ConnectionEstablished { peer_id, .. } => {
                    raw_swarm.behaviour_mut().requests.send_request(&peer_id, ().into());
                }
                SwarmEvent::Behaviour(RawBehaviourEvent::Requests(
                    request_response::Event::Message {
                        peer,
                        message: request_response::Message::Response { response, .. },
                        ..
                    },
                )) => {
                    served.push(response.is_some());
                    raw_swarm.behaviour_mut().requests.send_request(&peer, ().into());
                }
                SwarmEvent::Behaviour(RawBehaviourEvent::Requests(
                    request_response::Event::OutboundFailure { error, .. },
                )) => return Err(eyre!("the target did not answer a record request: {error:?}")),
                SwarmEvent::ConnectionClosed { cause, .. } => {
                    return Err(eyre!("the target closed the connection: {cause:?}"))
                }
                SwarmEvent::OutgoingConnectionError { error, .. } => {
                    return Err(eyre!("raw peer failed to connect: {error:?}"))
                }
                _ => {}
            }
        }
        Ok(())
    };
    let outcome = timeout(Duration::from_secs(20), until_answered).await;
    outcome.map_err(|_| eyre!("not every record request was answered: {served:?}"))??;

    assert_eq!(served.first(), Some(&true), "the first request is served");
    assert!(served.contains(&false), "the serving budget refuses some: {served:?}");
    assert_eq!(target.score(raw_peer_id).await?, 0.0, "a record request is never charged");
    assert!(target.is_connected(raw_peer_id).await?, "and never costs the connection");
    Ok(())
}

/// The networks a raw peer sends malformed requests to.
const NETWORK_TYPES: [NetworkType; 2] =
    [NetworkType::Primary, NetworkType::Worker(DEFAULT_WORKER_ID)];

#[tokio::test(flavor = "multi_thread")]
async fn test_malformed_consensus_requests_disconnect_their_sender() -> eyre::Result<()> {
    for network_type in NETWORK_TYPES {
        assert_malformed_requests_disconnect(network_type, NetworkType::req_res_protocol).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_malformed_goodbyes_disconnect_their_sender() -> eyre::Result<()> {
    for network_type in NETWORK_TYPES {
        assert_malformed_requests_disconnect(network_type, NetworkType::peer_exchange_protocol)
            .await?;
    }
    Ok(())
}

/// Each malformed record request is one `inbound_invalid_data` outcome and no other.
///
/// The recorder is local to this thread, so the test keeps the target on it.
#[tokio::test]
async fn test_malformed_record_requests_disconnect_their_sender() -> eyre::Result<()> {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _recorder = metrics::set_default_local_recorder(&recorder);
    let (mut dropped, mut sent) = (0, 0);
    for network_type in NETWORK_TYPES {
        let counts = assert_malformed_requests_disconnect(
            network_type,
            NetworkType::record_exchange_protocol,
        )
        .await?;
        dropped += counts.0;
        sent += counts.1;
    }
    let outcomes = inbound_record_outcomes(&snapshotter);
    let invalid = outcomes.get("inbound_invalid_data").copied().unwrap_or_default();
    // the last request to each network can cross the disconnect, so that it fails unread
    let read = dropped - NETWORK_TYPES.len();
    assert!(
        (read as u64..=sent as u64).contains(&invalid),
        "{dropped} of {sent} requests dropped: {outcomes:?}"
    );
    assert_eq!(outcomes.len(), 1, "a malformed request has one outcome: {outcomes:?}");
    Ok(())
}

/// The `record_exchange_total` outcomes of inbound record requests since the last snapshot, summed
/// over the networks that share the recorder.
fn inbound_record_outcomes(snapshotter: &Snapshotter) -> BTreeMap<String, u64> {
    let mut outcomes = BTreeMap::new();
    for (key, _, _, value) in snapshotter.snapshot().into_vec() {
        let key = key.key();
        let outcome = key.labels().find(|label| label.key() == "outcome").map(|l| l.value());
        if let (Some(outcome), DebugValue::Counter(count)) = (outcome, value) {
            if key.name() == "tn_network.record_exchange_total"
                && outcome.starts_with("inbound_")
                && count > 0
            {
                *outcomes.entry(outcome.to_owned()).or_default() += count;
            }
        }
    }
    outcomes
}

#[tokio::test]
async fn test_outbound_failure_malicious_response() -> eyre::Result<()> {
    // honest peer 1
    let TestTypes { peer1, .. } = create_test_types::<TestPrimaryRequest, TestPrimaryResponse>();
    let NetworkPeer { config: config_1, network_handle: honest_peer, network, .. } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // malicious peer2
    //
    // although these are honest req/res types, they are incorrect for the honest peer's
    // "primary" network this allows the network to receive "correct" messages and
    // respond with bad messages
    let TestTypes { peer2, .. } = create_test_types::<TestPrimaryRequest, TestWorkerResponse>();
    let NetworkPeer {
        config: config_2,
        network_handle: malicious_peer,
        network,
        network_events: mut network_events_2,
    } = peer2;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // start swarm listening on default any address
    honest_peer.start_listening(config_1.primary_address()).await?;
    malicious_peer.start_listening(config_2.primary_address()).await?;
    let malicious_peer_id = malicious_peer.local_peer_id().await?;
    let malicious_peer_addr =
        malicious_peer.listeners().await?.first().expect("malicious_peer listen addr").clone();

    // dial malicious_peer
    let mal_bls = config_2.key_config().primary_public_key();
    honest_peer
        .add_explicit_peer(mal_bls, config_2.primary_networkkey(), malicious_peer_addr.clone())
        .await?;
    honest_peer.dial_by_bls(mal_bls).await?;

    // wait for malicious peer to discover honest peer's BLS key via kademlia
    let max_time = Duration::from_secs(2);
    wait_for_peer_discovery(&malicious_peer, config_1.key_config().primary_public_key(), max_time)
        .await?;

    // send request and wait for malicious response
    let honest_req = TestPrimaryRequest::Vote {
        header: Header::default(),
        parents: vec![Certificate::default()],
    };
    let response_from_peer =
        honest_peer.send_request_direct(honest_req.clone(), malicious_peer_id).await?;
    let event =
        timeout(max_time, network_events_2.recv()).await?.expect("first network event received");

    // expect network event
    if let NetworkEvent::Request { request, channel, .. } = event {
        assert_eq!(request, honest_req);
        // send response
        let block = fixture_batch_with_transactions(1).seal_slow();
        let malicious_reply = TestWorkerResponse::MissingBatches { batches: vec![block] };
        malicious_peer.send_response(malicious_reply, channel).await?;
    } else {
        panic!("unexpected network event received");
    }

    // expect response
    let res = timeout(max_time, response_from_peer).await?.expect("response received within time");

    // OutboundFailure::Io(Custom { kind: Other, error: Custom("Invalid value was given to the
    // function") })
    assert_matches!(res, Err(NetworkError::Outbound(_)));

    Ok(())
}

/// Regression test for cross-role network isolation.
///
/// A single node runs a primary and a worker `ConsensusNetwork` in the same
/// process; they must never negotiate a working session with one another. Before
/// role-derived protocol names, both spoke `/telcoin-network/0.0.0` (req/res) and
/// `/tn-kad/1.0.0` (kad). Because kad records are keyed on the validator's BLS
/// pubkey — identical for that validator's worker and primary — a primary could
/// ingest a *worker's* `NodeRecord` and then dial/RPC it with primary protocols,
/// penalizing and banning otherwise-healthy peers.
///
/// With `NetworkType::Primary` → `/tn-primary-<chain>/*` and `NetworkType::Worker(0)`
/// → `/tn-worker-0-<chain>/*`, the cross-role substreams never negotiate: kad never exchanges
/// records (so the worker's pushed record never resolves on the primary) and a
/// req/res request surfaces an `OutboundFailure`. Both networks use IDENTICAL
/// req/res message types here, so the only thing that can differ is the
/// role-derived protocol name.
#[tokio::test]
async fn test_primary_worker_protocol_isolation() -> eyre::Result<()> {
    // build two networks from the same committee
    let mut network_config = NetworkConfig::default();
    network_config.peer_config_mut().heartbeat_interval = TEST_HEARTBEAT_INTERVAL;

    let all_nodes =
        CommitteeFixture::builder(MemDatabase::default).with_network_config(network_config).build();
    let mut authorities = all_nodes.authorities();
    let config_1 = authorities.next().expect("first authority").consensus_config();
    let config_2 = authorities.next().expect("second authority").consensus_config();
    let (tx1, _events_1) = mpsc::channel(10);
    let (tx2, _events_2) = mpsc::channel(10);
    let task_manager = TaskManager::default();

    // peer1: PRIMARY role
    let primary_network = ConsensusNetwork::<
        TestWorkerRequest,
        TestWorkerResponse,
        MemDatabase,
        mpsc::Sender<NetworkEvent<TestWorkerRequest, TestWorkerResponse>>,
    >::new(
        config_1.network_config(),
        tx1,
        config_1.key_config().clone(),
        config_1.key_config().primary_network_keypair().clone(),
        MemDatabase::default(),
        task_manager.get_spawner(),
        NetworkType::Primary,
        config_1.primary_address(),
        None,
    )
    .expect("primary network created");
    let primary = primary_network.network_handle();
    tokio::spawn(async move {
        primary_network.run().await.expect("primary network run failed!");
    });

    // peer2: WORKER role
    let worker_network = ConsensusNetwork::<
        TestWorkerRequest,
        TestWorkerResponse,
        MemDatabase,
        mpsc::Sender<NetworkEvent<TestWorkerRequest, TestWorkerResponse>>,
    >::new(
        config_2.network_config(),
        tx2,
        config_2.key_config().clone(),
        config_2.key_config().worker_network_keypair(DEFAULT_WORKER_ID),
        MemDatabase::default(),
        task_manager.get_spawner(),
        NetworkType::Worker(0),
        config_2.worker_address(DEFAULT_WORKER_ID).expect("worker 0 address"),
        None,
    )
    .expect("worker network created");
    let worker = worker_network.network_handle();
    tokio::spawn(async move {
        worker_network.run().await.expect("worker network run failed!");
    });

    // start listening
    primary.start_listening(config_1.primary_address()).await?;
    worker
        .start_listening(config_2.worker_address(DEFAULT_WORKER_ID).expect("worker 0 address"))
        .await?;
    let worker_addr = worker.listeners().await?.first().expect("worker listen addr").clone();
    let primary_peer_id = primary.local_peer_id().await?;

    // the BLS key is identical for both of the validator's networks — exactly the
    // shared key that previously let a worker's record contaminate a primary store.
    let primary_bls = config_1.key_config().primary_public_key();
    let worker_bls = config_2.key_config().primary_public_key();

    // primary dials the worker across roles
    primary
        .add_explicit_peer(
            worker_bls,
            config_2.key_config().worker_network_public_key(DEFAULT_WORKER_ID),
            worker_addr,
        )
        .await?;
    primary.dial_by_bls(worker_bls).await?;

    // allow the QUIC transport to connect and the kad/req-res substreams to (fail
    // to) negotiate
    tokio::time::sleep(Duration::from_secs(1)).await;

    // positive control: the transport connection IS established across roles — the
    // worker sees the primary's peer id — so the isolation below is protocol-level,
    // not a failed dial.
    assert!(
        worker.connected_peer_ids().await?.contains(&primary_peer_id),
        "transport connection across roles should establish"
    );

    // kad isolation: the primary pushes its record to the worker on connect, but
    // the worker speaks a different kad protocol and never ingests it, so the
    // worker never resolves the primary's BLS key. (The worker did NOT add the
    // primary as an explicit peer, so a resolved BLS key could only come from kad.)
    assert!(
        !worker.connected_peers().await?.contains(&primary_bls),
        "worker resolved primary's BLS key — kad records crossed roles"
    );

    // req/res isolation: a request to the worker cannot negotiate a protocol,
    // the worker speaks `/tn-worker-0-<chain>/*`, not the primary's
    // `/tn-primary-<chain>/*`. With identical message types, this can ONLY be a
    // protocol-name mismatch.
    let req = TestWorkerRequest::MissingBatches(vec![]);
    let reply = primary.send_request(req, worker_bls).await?;
    let res = timeout(Duration::from_secs(5), reply).await?.expect("reply channel");
    assert_matches!(
        res,
        Err(NetworkError::Outbound(_)),
        "cross-role req/res must fail to negotiate a protocol"
    );

    Ok(())
}

/// Issue #777 Part A: a peer whose only req/res failures are `UnsupportedProtocols`
/// must never be penalized or banned.
///
/// Failing to negotiate a common protocol is honest version/role skew, not
/// misbehavior. Reusing the cross-role setup from
/// `test_primary_worker_protocol_isolation`, the primary (`/tn-primary/*`) and the
/// worker (`/tn-worker-0/*`) connect at the transport but cannot negotiate a
/// req/res protocol, so every request surfaces `OutboundFailure::UnsupportedProtocols`.
/// Pre-fix each one applied `Penalty::Severe` (−10); the requests below would drive
/// the score past `min_score_before_ban` (−50) and ban an otherwise-healthy peer.
#[tokio::test]
async fn test_unsupported_protocol_does_not_penalize() -> eyre::Result<()> {
    let mut network_config = NetworkConfig::default();
    network_config.peer_config_mut().heartbeat_interval = TEST_HEARTBEAT_INTERVAL;

    let all_nodes =
        CommitteeFixture::builder(MemDatabase::default).with_network_config(network_config).build();
    let mut authorities = all_nodes.authorities();
    let config_1 = authorities.next().expect("first authority").consensus_config();
    let config_2 = authorities.next().expect("second authority").consensus_config();
    let (tx1, _events_1) = mpsc::channel(10);
    let (tx2, _events_2) = mpsc::channel(10);
    let task_manager = TaskManager::default();

    // peer1: PRIMARY role
    let primary_network = ConsensusNetwork::<
        TestWorkerRequest,
        TestWorkerResponse,
        MemDatabase,
        mpsc::Sender<NetworkEvent<TestWorkerRequest, TestWorkerResponse>>,
    >::new(
        config_1.network_config(),
        tx1,
        config_1.key_config().clone(),
        config_1.key_config().primary_network_keypair().clone(),
        MemDatabase::default(),
        task_manager.get_spawner(),
        NetworkType::Primary,
        config_1.primary_address(),
        None,
    )
    .expect("primary network created");
    let primary = primary_network.network_handle();
    tokio::spawn(async move {
        primary_network.run().await.expect("primary network run failed!");
    });

    // peer2: WORKER role
    let worker_network = ConsensusNetwork::<
        TestWorkerRequest,
        TestWorkerResponse,
        MemDatabase,
        mpsc::Sender<NetworkEvent<TestWorkerRequest, TestWorkerResponse>>,
    >::new(
        config_2.network_config(),
        tx2,
        config_2.key_config().clone(),
        config_2.key_config().worker_network_keypair(DEFAULT_WORKER_ID),
        MemDatabase::default(),
        task_manager.get_spawner(),
        NetworkType::Worker(0),
        config_2.worker_address(DEFAULT_WORKER_ID).expect("worker 0 address"),
        None,
    )
    .expect("worker network created");
    let worker = worker_network.network_handle();
    tokio::spawn(async move {
        worker_network.run().await.expect("worker network run failed!");
    });

    primary.start_listening(config_1.primary_address()).await?;
    worker
        .start_listening(config_2.worker_address(DEFAULT_WORKER_ID).expect("worker 0 address"))
        .await?;
    let worker_addr = worker.listeners().await?.first().expect("worker listen addr").clone();
    let worker_peer_id = worker.local_peer_id().await?;
    let worker_bls = config_2.key_config().primary_public_key();

    // primary dials the worker across roles and establishes the transport connection
    primary
        .add_explicit_peer(
            worker_bls,
            config_2.key_config().worker_network_public_key(DEFAULT_WORKER_ID),
            worker_addr,
        )
        .await?;
    primary.dial_by_bls(worker_bls).await?;
    wait_until(Duration::from_secs(5), "transport connection across roles establishes", || async {
        Ok(primary.connected_peer_ids().await?.contains(&worker_peer_id))
    })
    .await?;
    assert!(
        primary.connected_peer_ids().await?.contains(&worker_peer_id),
        "transport connection across roles should establish"
    );

    // the primary's view of the worker's score before any failed requests
    let score_before = primary.peer_score(worker_peer_id).await?.expect("worker tracked");

    // fire enough cross-role requests that, pre-fix, 6 * Severe (−10) = −60 would
    // cross the ban threshold (−50)
    for _ in 0..6 {
        let reply =
            primary.send_request(TestWorkerRequest::MissingBatches(vec![]), worker_bls).await?;
        let res = timeout(Duration::from_secs(5), reply).await?.expect("reply channel");
        assert_matches!(
            res,
            Err(NetworkError::Outbound(_)),
            "cross-role req/res must fail to negotiate a protocol"
        );
    }

    // allow any (erroneous) penalty + a heartbeat to propagate
    tokio::time::sleep(Duration::from_secs(TEST_HEARTBEAT_INTERVAL + 1)).await;

    // the worker is neither penalized nor banned: still connected, score unchanged
    assert!(
        primary.connected_peer_ids().await?.contains(&worker_peer_id),
        "peer must not be disconnected for unsupported-protocol failures"
    );
    let score_after = primary.peer_score(worker_peer_id).await?.expect("worker still tracked");
    assert_eq!(
        score_before, score_after,
        "unsupported-protocol failures must not change the peer's score (before={score_before}, after={score_after})"
    );

    Ok(())
}

/// Build and run `config`'s network for `role`, keyed and addressed for that role, and
/// start it listening. Returns the network's handle and its event receiver.
async fn spawn_listening_network(
    config: &ConsensusConfig<MemDatabase>,
    role: NetworkType,
    task_manager: &TaskManager,
) -> eyre::Result<(
    NetworkHandle<TestWorkerRequest, TestWorkerResponse>,
    mpsc::Receiver<NetworkEvent<TestWorkerRequest, TestWorkerResponse>>,
)> {
    let (keypair, address) = match role {
        NetworkType::Primary => {
            (config.key_config().primary_network_keypair().clone(), config.primary_address())
        }
        NetworkType::Worker(id) => (
            config.key_config().worker_network_keypair(id),
            config.worker_address(id).ok_or_else(|| eyre!("no address for worker {id}"))?,
        ),
    };
    let (tx, events) = mpsc::channel(10);
    let network = ConsensusNetworkMemoryDB::<TestWorkerRequest, TestWorkerResponse>::new(
        config.network_config(),
        tx,
        config.key_config().clone(),
        keypair,
        MemDatabase::default(),
        task_manager.get_spawner(),
        role,
        address.clone(),
        None,
    )?;
    let handle = network.network_handle();
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });
    handle.start_listening(address).await?;
    Ok((handle, events))
}

/// A sync stream opened to a peer that does not serve the opener's sync protocol opens under
/// the swarm's lazy substream negotiation (`V1Lazy`), and the rejection fails the first read.
///
/// `V1Lazy` hands an outbound substream back before the listener confirms the protocol, and
/// `TNStreamProtocol::upgrade_outbound` returns it without reading, so the opener's request
/// travels in the same flight as the proposal. A write before the confirmation passes through
/// to the transport. The listener's rejection reaches the first read as an io error that wraps
/// `NegotiationError::Failed`, and `is_unsupported_protocol` classifies it (callers read it as
/// "this peer does not speak sync"). The connection is neither dropped nor scored.
///
/// A primary and a worker connect at the transport but serve different per-role sync
/// protocols (`/tn-primary-sync-*` vs `/tn-worker-0-sync-*`). An open from the same primary
/// to another primary is the positive control.
#[tokio::test]
async fn lazy_negotiation_sync_stream_to_wrong_role_fails_on_first_read() -> eyre::Result<()> {
    let mut network_config = NetworkConfig::default();
    network_config.peer_config_mut().heartbeat_interval = TEST_HEARTBEAT_INTERVAL;
    let all_nodes =
        CommitteeFixture::builder(MemDatabase::default).with_network_config(network_config).build();
    let mut authorities = all_nodes.authorities();
    let config_1 = authorities.next().expect("first authority").consensus_config();
    let config_2 = authorities.next().expect("second authority").consensus_config();
    let config_3 = authorities.next().expect("third authority").consensus_config();
    let task_manager = TaskManager::default();

    // the opener and the same-role target are primaries. the cross-role target is a worker
    // of a third authority: a validator's primary and worker share one BLS key, and the
    // open addresses its target by BLS key.
    let (opener, _opener_events) =
        spawn_listening_network(&config_1, NetworkType::Primary, &task_manager).await?;
    let (primary, mut primary_events) =
        spawn_listening_network(&config_2, NetworkType::Primary, &task_manager).await?;
    let (worker, _worker_events) =
        spawn_listening_network(&config_3, NetworkType::Worker(DEFAULT_WORKER_ID), &task_manager)
            .await?;
    let opener_bls = config_1.key_config().primary_public_key();
    let primary_bls = config_2.key_config().primary_public_key();
    let worker_bls = config_3.key_config().primary_public_key();
    let worker_peer_id = worker.local_peer_id().await?;
    let worker_addr = worker.listeners().await?.first().expect("worker listen addr").clone();

    opener
        .add_explicit_peer(primary_bls, config_2.primary_networkkey(), config_2.primary_address())
        .await?;
    opener
        .add_explicit_peer(
            worker_bls,
            config_3.key_config().worker_network_public_key(DEFAULT_WORKER_ID),
            worker_addr,
        )
        .await?;
    opener.dial_by_bls(primary_bls).await?;
    opener.dial_by_bls(worker_bls).await?;

    // the same-role listener hands an inbound stream up only once it resolves the opener's
    // BLS key; the cross-role connection is transport-only (no kad across roles)
    let max_time = Duration::from_secs(5);
    wait_for_peer_discovery(&primary, opener_bls, max_time).await?;
    wait_until(max_time, "transport connection across roles establishes", || async {
        Ok(opener.connected_peer_ids().await?.contains(&worker_peer_id))
    })
    .await?;

    // the worker does not serve the primary's sync protocol: the open returns the stream, the
    // request bytes go out with the proposal, and the first read reports the rejection
    let score_before = opener.peer_score(worker_peer_id).await?.expect("worker tracked");
    let mut rejected = timeout(max_time, opener.open_stream(worker_bls))
        .await??
        .expect("a lazy sync open returns the stream before the listener answers");
    rejected.write_all(&[0u8; 8]).await?;
    rejected.flush().await?;
    let first_read = timeout(max_time, rejected.read(&mut [0u8; 1])).await?;
    let error = first_read.expect_err("a rejected sync protocol must fail the first read");
    assert!(
        is_unsupported_protocol(&error),
        "the first read must report an unsupported protocol, got {error:?}"
    );

    // unsupported protocol is honest role skew: the worker stays connected and unscored
    assert!(
        opener.connected_peer_ids().await?.contains(&worker_peer_id),
        "a rejected sync open must not drop the connection"
    );
    assert_eq!(
        opener.peer_score(worker_peer_id).await?,
        Some(score_before),
        "a rejected sync open must not change the peer's score"
    );

    // positive control: the same-role open negotiates and the listener receives the stream.
    // the lazy dialer buffers its proposal until the opener's first write (the request frame
    // in production), so the opener writes before the listener can see the stream
    let mut stream = timeout(max_time, opener.open_stream(primary_bls))
        .await??
        .expect("same-role sync open must succeed");
    stream.write_all(&[0u8; 8]).await?;
    stream.flush().await?;
    let inbound = timeout(max_time, primary_events.recv()).await?;
    assert_matches!(
        inbound,
        Some(NetworkEvent::InboundStream { peer, .. }) if peer == opener_bls,
        "the same-role listener must receive the opener's stream"
    );

    Ok(())
}

/// A peer that does not speak gossipsub is still banned under the swarm's lazy negotiation.
///
/// Gossipsub proposes `/tn-meshsub-{chain}/1.1.0` and then `/1.0.0`, and `V1Lazy` applies only
/// to a dialer's last proposal: once the peer rejects `/1.1.0`, the `/1.0.0` fallback is
/// proposed lazily and the outbound substream is handed back before the rejection arrives. The
/// vendored gossipsub's outbound upgrade finishes the negotiation with a zero-length read, so
/// the rejection still disables the handler as `ProtocolUnsupported`, the behaviour reports
/// `GossipsubNotSupported`, and the node applies the fatal penalty.
///
/// The raw swarm carries only the target's req-res protocol, like the legacy peer in
/// `test_goodbye_falls_back_to_embedded_exchange_for_legacy_peer`, so every other protocol the
/// target tries on it fails as unsupported, which is penalty-exempt. The target subscribes to a
/// topic before the raw swarm dials: gossipsub only opens an outbound substream to a new peer
/// to send it the node's subscriptions.
#[tokio::test(flavor = "multi_thread")]
async fn test_peer_without_gossipsub_is_banned_under_lazy_negotiation() -> eyre::Result<()> {
    let TestTypes { peer1, _task_manager, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let NetworkPeer { config, network_events: _target_events, network_handle: target, network } =
        peer1;
    tokio::spawn(async move {
        let res = network.run().await;
        debug!(target: "network", ?res, "target network shutdown");
    });
    let target_addr = config.primary_address();
    target.start_listening(target_addr.clone()).await?;
    target.subscribe(TEST_TOPIC.into()).await?;

    let libp2p_config = config.network_config().libp2p_config();
    let raw_keypair = NetworkKeypair::generate_ed25519();
    let raw_peer_id: PeerId = raw_keypair.public().into();
    let raw_req_res = request_response::Behaviour::with_codec(
        TNCodec::<TestWorkerRequest, TestWorkerResponse>::new(libp2p_config.max_rpc_message_size),
        vec![(
            NetworkType::Primary.req_res_protocol(libp2p_config.chain_id)?,
            ProtocolSupport::Full,
        )],
        request_response::Config::default(),
    );
    let mut raw_swarm = SwarmBuilder::with_existing_identity(raw_keypair)
        .with_tokio()
        .with_quic()
        .with_behaviour(|_| raw_req_res)
        .map_err(|e| eyre!("raw swarm behaviour: {e:?}"))?
        .with_swarm_config(|c| c.with_idle_connection_timeout(Duration::from_secs(30)))
        .build();
    raw_swarm.dial(target_addr)?;
    let raw_task = tokio::spawn(async move {
        loop {
            let _ = raw_swarm.select_next_some().await;
        }
    });

    let ban_threshold = config.network_config().peer_config().score_config.min_score_before_ban;
    let target = &target;
    let banned = wait_until(
        Duration::from_secs(10),
        "target bans the peer without gossipsub",
        move || async move {
            Ok(target.peer_score(raw_peer_id).await?.is_some_and(|score| score <= ban_threshold))
        },
    )
    .await;
    raw_task.abort();
    banned
}

#[tokio::test]
async fn test_publish_to_one_peer() -> eyre::Result<()> {
    // start honest cvv network
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let NetworkPeer { config: config_1, network_handle: cvv, network, .. } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // start honest nvv network
    let NetworkPeer {
        config: config_2,
        network_handle: nvv,
        network_events: mut nvv_network_events,
        network,
    } = peer2;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // start swarm listening on default any address
    cvv.start_listening(config_1.primary_address()).await?;
    nvv.start_listening(config_2.primary_address()).await?;
    let cvv_addr = cvv.listeners().await?.first().expect("peer2 listen addr").clone();

    // subscribe
    nvv.subscribe_with_publishers(TEST_TOPIC.into(), config_1.committee_pub_keys()).await?;

    // dial cvv
    nvv.add_trusted_peer_and_dial(
        config_1.key_config().primary_public_key(),
        config_1.key_config().primary_network_public_key(),
        cvv_addr,
    )
    .await?;

    // publish random block
    let random_block = fixture_batch_with_transactions(10);
    let sealed_block = random_block.seal_slow();
    let expected_result = Vec::from(&sealed_block);

    // wait until the publisher has observed a TEST_TOPIC subscriber before publishing.
    // cvv is not subscribed itself, so `publish` fans out only to peers whose
    // subscription has already propagated here; poll for that instead of guessing.
    let topic_hash = TopicHash::from_raw(TEST_TOPIC);
    let topic_ref = &topic_hash;
    let handle = &cvv;
    wait_until(
        Duration::from_secs(5),
        "publisher observes a TEST_TOPIC subscriber",
        move || async move {
            let peers = handle.all_peers().await?;
            Ok(peers.values().any(|topics| topics.contains(topic_ref)))
        },
    )
    .await?;

    // publish on wrong topic - no peers
    let expected_failure = cvv.publish("WRONG_TOPIC".into(), expected_result.clone()).await;
    assert!(expected_failure.is_err());

    // publish correct message and wait to receive
    let _message_id = cvv.publish(TEST_TOPIC.into(), expected_result.clone()).await?;
    let event =
        timeout(Duration::from_secs(2), nvv_network_events.recv()).await?.expect("batch received");

    // assert gossip message
    if let NetworkEvent::Gossip(gossip) = event {
        assert_eq!(gossip.message.data, expected_result);
    } else {
        panic!("unexpected network event received");
    }

    Ok(())
}

/// Gossip topic of the stalled subscriber in `test_publish_to_stalled_peer_never_blocks_swarm`.
const STALL_TOPIC: &str = "stall-topic";

/// Gossip topic of the healthy subscriber in `test_publish_to_stalled_peer_never_blocks_swarm`.
const HEALTHY_TOPIC: &str = "healthy-topic";

/// The most publishes `test_publish_to_stalled_peer_never_blocks_swarm` sends to fill the send
/// queue of the stalled peer.
///
/// The publisher first writes one QUIC receive window to the stalled peer. With the default
/// `QuicConfig` that window is at most 100 MiB, which is about 8700 payloads of
/// `MAX_GOSSIP_MESSAGE_SIZE` bytes. Then gossipsub queues `connection_handler_queue_len` (5000)
/// more messages. The cap is a bound, not the expected count.
const STALL_FILL_ATTEMPTS: usize = 20_000;

/// A distinct payload of `MAX_GOSSIP_MESSAGE_SIZE` bytes for publish number `n`.
///
/// `MAX_GOSSIP_MESSAGE_SIZE` is the largest payload the publish path accepts, so the stalled
/// stream fills in the fewest publishes. Distinct payloads keep each publish out of the gossipsub
/// duplicate cache.
fn stall_payload(n: usize) -> Vec<u8> {
    n.to_le_bytes().into_iter().chain(std::iter::repeat(0)).take(MAX_GOSSIP_MESSAGE_SIZE).collect()
}

/// Issue #1656: a peer that stops reading its gossip stream never blocks the swarm task of the
/// publisher.
///
/// The stalled peer runs until it is subscribed and connected. Then its swarm is held without
/// being polled, so its connection stops reading. The publisher publishes on the topic of the
/// stalled peer until gossipsub refuses with `AllQueuesFull`. After that refusal:
///
/// - each further publish on that topic is refused at once,
/// - another command still gets an answer,
/// - a publish on the topic of a healthy peer is delivered.
///
/// The test fails if the swarm task waits for queue space or retries a refused publish: the
/// refusal does not come back within the attempt cap or the timeout, or the later command does
/// not get an answer.
#[tokio::test(flavor = "multi_thread")]
async fn test_publish_to_stalled_peer_never_blocks_swarm() -> eyre::Result<()> {
    use futures::{future, stream, StreamExt as _};

    let mut settings = NetworkConfig::default();
    settings.peer_config_mut().heartbeat_interval = TEST_HEARTBEAT_INTERVAL;
    let fixture =
        CommitteeFixture::builder(MemDatabase::default).with_network_config(settings).build();
    let mut configs = fixture.authorities().take(3).map(|authority| authority.consensus_config());
    let tasks = TaskManager::default();

    // the publisher runs normally
    let NetworkPeer { config: publisher_config, network_handle: publisher, network, .. } =
        trusted_hub_network(configs.next().expect("publisher config"), &tasks)?;
    tokio::spawn(async move {
        network.run().await.expect("publisher network run failed!");
    });

    // the stalled peer runs until `freeze`, then its swarm is held without being polled. `run`
    // stays in scope, so the swarm and its connections are not dropped.
    let NetworkPeer {
        config: stalled_config,
        network_handle: stalled,
        network: stalled_network,
        ..
    } = trusted_hub_network(configs.next().expect("stalled config"), &tasks)?;
    let (freeze, frozen) = oneshot::channel::<()>();
    let (frozen_ack, frozen_seen) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let run = stalled_network.run();
        tokio::pin!(run);
        tokio::select! {
            res = &mut run => res.expect("stalled network run failed!"),
            _ = frozen => {}
        }
        let _ = frozen_ack.send(());
        std::future::pending::<()>().await;
    });

    // the healthy peer runs normally
    let NetworkPeer {
        config: healthy_config,
        network_handle: healthy,
        network_events: mut healthy_events,
        network,
    } = trusted_hub_network(configs.next().expect("healthy config"), &tasks)?;
    tokio::spawn(async move {
        network.run().await.expect("healthy network run failed!");
    });

    // listen, subscribe each subscriber to its own topic, and dial the publisher
    publisher.start_listening(publisher_config.primary_address()).await?;
    stalled.start_listening(stalled_config.primary_address()).await?;
    healthy.start_listening(healthy_config.primary_address()).await?;
    let publisher_addr =
        publisher.listeners().await?.first().expect("publisher listen addr").clone();
    stalled
        .subscribe_with_publishers(STALL_TOPIC.into(), publisher_config.committee_pub_keys())
        .await?;
    healthy
        .subscribe_with_publishers(HEALTHY_TOPIC.into(), publisher_config.committee_pub_keys())
        .await?;
    stalled
        .add_trusted_peer_and_dial(
            publisher_config.key_config().primary_public_key(),
            publisher_config.key_config().primary_network_public_key(),
            publisher_addr.clone(),
        )
        .await?;
    healthy
        .add_trusted_peer_and_dial(
            publisher_config.key_config().primary_public_key(),
            publisher_config.key_config().primary_network_public_key(),
            publisher_addr,
        )
        .await?;

    // wait until the publisher has observed both subscriptions
    let stall_hash = TopicHash::from_raw(STALL_TOPIC);
    let healthy_hash = TopicHash::from_raw(HEALTHY_TOPIC);
    let (stall_ref, healthy_ref, handle) = (&stall_hash, &healthy_hash, &publisher);
    wait_until(
        Duration::from_secs(10),
        "publisher observes the stalled and the healthy subscriber",
        move || async move {
            let peers = handle.all_peers().await?;
            Ok(peers.values().any(|topics| topics.contains(stall_ref))
                && peers.values().any(|topics| topics.contains(healthy_ref)))
        },
    )
    .await?;

    // freeze the stalled peer and wait until its swarm is no longer polled
    freeze.send(()).map_err(|_| eyre!("stalled network stopped before the freeze"))?;
    timeout(Duration::from_secs(5), frozen_seen).await??;

    // publish distinct payloads until gossipsub refuses: the only recipient is the stalled peer
    let mut fill = std::pin::pin!(stream::iter(0..STALL_FILL_ATTEMPTS)
        .then(move |n| handle.publish(STALL_TOPIC.into(), stall_payload(n)))
        .skip_while(|res| future::ready(res.is_ok())));
    let first_refusal = timeout(Duration::from_secs(120), fill.next()).await?.ok_or_else(|| {
        eyre!("send queue of the stalled peer not full after {STALL_FILL_ATTEMPTS} publishes")
    })?;
    assert_matches!(first_refusal, Err(NetworkError::Publish(PublishError::AllQueuesFull(1))));

    // the queue stays full, and each further publish is refused at once
    let refusals =
        timeout(
            Duration::from_secs(10),
            future::join_all((1..=3).map(|n| {
                handle.publish(STALL_TOPIC.into(), stall_payload(STALL_FILL_ATTEMPTS + n))
            })),
        )
        .await?;
    assert!(
        refusals
            .iter()
            .all(|res| matches!(res, Err(NetworkError::Publish(PublishError::AllQueuesFull(1))))),
        "a full send queue refuses each publish at once"
    );

    // the swarm task still answers another command
    timeout(Duration::from_secs(5), publisher.local_peer_id()).await??;

    // a publish to the healthy peer is delivered
    let random_block = fixture_batch_with_transactions(10);
    let sealed_block = random_block.seal_slow();
    let expected_result = Vec::from(&sealed_block);
    timeout(
        Duration::from_secs(5),
        publisher.publish(HEALTHY_TOPIC.into(), expected_result.clone()),
    )
    .await??;
    let event =
        timeout(Duration::from_secs(5), healthy_events.recv()).await?.expect("gossip received");
    if let NetworkEvent::Gossip(gossip) = event {
        assert_eq!(gossip.message.data, expected_result);
    } else {
        panic!("unexpected network event received");
    }

    Ok(())
}

/// Issue #1656: a publish waits while the command channel is full and resolves when the swarm
/// task runs.
///
/// The network is built but not run, so nothing takes commands from the channel. The test sends
/// one more publish than the channel holds. When the channel is full, no caller has a result.
/// After `run()` starts, every caller gets the gossipsub result (no subscriber). A second network
/// is dropped without running: every caller that waits on it gets an error, not a hang.
#[tokio::test]
async fn test_full_command_channel_publish_waits_then_resolves() -> eyre::Result<()> {
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let spawn_publishes = |handle: &NetworkHandle<TestWorkerRequest, TestWorkerResponse>,
                           count: usize| {
        (0..count)
            .map(|n| {
                let handle = handle.clone();
                tokio::spawn(async move {
                    handle.publish(TEST_TOPIC.into(), n.to_le_bytes().to_vec()).await
                })
            })
            .collect::<Vec<_>>()
    };

    // the network is not run yet
    let NetworkPeer { network_handle: handle, network, .. } = peer1;
    let (_, capacity) = handle.command_channel_slots();
    let waiting = spawn_publishes(&handle, capacity + 1);

    // the channel fills: `capacity` publishes are in it and one more waits to send
    let slots = &handle;
    wait_until(Duration::from_secs(5), "command channel is full", move || async move {
        Ok(slots.command_channel_slots().0 == 0)
    })
    .await?;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        waiting.iter().all(|task| !task.is_finished()),
        "no publish resolves before the swarm task runs"
    );

    // the swarm task takes every command from the channel and replies to every caller
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });
    let results = timeout(Duration::from_secs(10), futures::future::join_all(waiting)).await?;
    assert_eq!(results.len(), capacity + 1);
    assert!(
        results.iter().all(|res| matches!(
            res,
            Ok(Err(NetworkError::Publish(PublishError::NoPeersSubscribedToTopic)))
        )),
        "every waiting publish gets the gossipsub result"
    );

    // a network that is dropped without running gives every waiting caller an error
    let NetworkPeer { network_handle: orphan_handle, network: orphan, .. } = peer2;
    let orphaned = spawn_publishes(&orphan_handle, capacity + 1);
    let orphan_slots = &orphan_handle;
    wait_until(Duration::from_secs(5), "orphan command channel is full", move || async move {
        Ok(orphan_slots.command_channel_slots().0 == 0)
    })
    .await?;
    drop(orphan);
    let results = timeout(Duration::from_secs(10), futures::future::join_all(orphaned)).await?;
    assert!(
        results.iter().all(|res| matches!(res, Ok(Err(_)))),
        "every caller of a dropped network gets an error"
    );

    Ok(())
}

#[tokio::test]
async fn test_unsubscribe_stops_gossip_delivery() -> eyre::Result<()> {
    // start honest cvv network
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let NetworkPeer { config: config_1, network_handle: cvv, network, .. } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // start honest nvv network
    let NetworkPeer {
        config: config_2,
        network_handle: nvv,
        network_events: mut nvv_network_events,
        network,
    } = peer2;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // start swarm listening on default any address
    cvv.start_listening(config_1.primary_address()).await?;
    nvv.start_listening(config_2.primary_address()).await?;
    let cvv_addr = cvv.listeners().await?.first().expect("peer2 listen addr").clone();

    // unsubscribing a topic that was never subscribed is a benign no-op - the epoch-start
    // gate calls this on every observer's first epoch
    assert!(!nvv.unsubscribe(TEST_TOPIC.into()).await?, "never subscribed - nothing to drop");

    // subscribe and dial
    nvv.subscribe_with_publishers(TEST_TOPIC.into(), config_1.committee_pub_keys()).await?;
    nvv.add_trusted_peer_and_dial(
        config_1.key_config().primary_public_key(),
        config_1.key_config().primary_network_public_key(),
        cvv_addr,
    )
    .await?;

    let random_block = fixture_batch_with_transactions(10);
    let sealed_block = random_block.seal_slow();
    let expected_result = Vec::from(&sealed_block);

    // wait until the publisher has observed the subscriber before publishing
    let topic_hash = TopicHash::from_raw(TEST_TOPIC);
    let topic_ref = &topic_hash;
    let handle = &cvv;
    wait_until(
        Duration::from_secs(5),
        "publisher observes a TEST_TOPIC subscriber",
        move || async move {
            handle
                .all_peers()
                .await
                .map_err(Into::into)
                .map(|peers| peers.values().any(|topics| topics.contains(topic_ref)))
        },
    )
    .await?;

    // baseline: while subscribed, gossip is delivered
    let _message_id = cvv.publish(TEST_TOPIC.into(), expected_result.clone()).await?;
    let event =
        timeout(Duration::from_secs(2), nvv_network_events.recv()).await?.expect("batch received");
    assert!(
        matches!(event, NetworkEvent::Gossip(gossip) if gossip.message.data == expected_result)
    );

    // drop the subscription - reports that it was subscribed
    assert!(nvv.unsubscribe(TEST_TOPIC.into()).await?, "was subscribed - reports the drop");

    // the unsubscribe propagates: the publisher stops seeing this peer on the topic
    wait_until(
        Duration::from_secs(5),
        "publisher observes no TEST_TOPIC subscriber",
        move || async move {
            handle
                .all_peers()
                .await
                .map_err(Into::into)
                .map(|peers| !peers.values().any(|topics| topics.contains(topic_ref)))
        },
    )
    .await?;

    // with no subscriber left, publishing on the topic has nowhere to go
    assert!(
        cvv.publish(TEST_TOPIC.into(), expected_result).await.is_err(),
        "no remaining subscribers for the topic"
    );

    Ok(())
}

#[tokio::test]
async fn test_msg_verification_ignores_unauthorized_publisher() -> eyre::Result<()> {
    // start honest cvv network
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let NetworkPeer { config: config_1, network_handle: cvv, network, .. } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // start honest nvv network
    let NetworkPeer {
        config: config_2,
        network_handle: nvv,
        network_events: mut nvv_network_events,
        network,
    } = peer2;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // start swarm listening on default any address
    cvv.start_listening(config_1.primary_address()).await?;
    nvv.start_listening(config_2.primary_address()).await?;

    let target_peer_bls = config_1.key_config().primary_public_key();
    let target_peer_net = config_1.primary_networkkey();
    let cvv_id: PeerId = target_peer_net.clone().into();
    let target_addr = config_1.primary_address();
    nvv.add_explicit_peer(target_peer_bls, target_peer_net, target_addr).await?;
    // subscribe
    nvv.subscribe_with_publishers(TEST_TOPIC.into(), config_1.committee_pub_keys()).await?;

    // dial cvv
    nvv.dial_by_bls(target_peer_bls).await?;

    // publish random block
    let random_block = fixture_batch_with_transactions(10);
    let sealed_block = random_block.seal_slow();
    let expected_result = Vec::from(&sealed_block);

    // wait until the publisher has observed a TEST_TOPIC subscriber before publishing.
    // cvv is not subscribed itself, so `publish` fans out only to peers whose
    // subscription has already propagated here; poll for that instead of guessing.
    let topic_hash = TopicHash::from_raw(TEST_TOPIC);
    let topic_ref = &topic_hash;
    let handle = &cvv;
    wait_until(
        Duration::from_secs(5),
        "publisher observes a TEST_TOPIC subscriber",
        move || async move {
            let peers = handle.all_peers().await?;
            Ok(peers.values().any(|topics| topics.contains(topic_ref)))
        },
    )
    .await?;

    // publish correct message and wait to receive
    let _message_id = cvv.publish(TEST_TOPIC.into(), expected_result.clone()).await?;
    let event =
        timeout(Duration::from_secs(2), nvv_network_events.recv()).await?.expect("batch received");

    // assert gossip message and that the resolved relayer identity is carried
    if let NetworkEvent::Gossip(gossip) = event {
        assert_eq!(gossip.message.data, expected_result);
        assert_eq!(
            gossip.relayer,
            Some(target_peer_bls),
            "resolved relayer's BLS identity must be attached to the delivered gossip"
        );
    } else {
        panic!("unexpected network event received");
    }

    // remove cvv from whitelist and try to publish again
    nvv.subscribe_with_publishers(TEST_TOPIC.into(), HashSet::new()).await?;

    let random_block = fixture_batch_with_transactions(10);
    let sealed_block = random_block.seal_slow();
    let expected_result = Vec::from(&sealed_block);
    let _message_id = cvv.publish(TEST_TOPIC.into(), expected_result.clone()).await?;

    // message should never be forwarded
    let timeout = timeout(Duration::from_secs(2), nvv_network_events.recv()).await;
    assert!(timeout.is_err());

    // assert fatal score
    let score = nvv.peer_score(cvv_id).await?;
    assert_eq!(score, Some(config_2.network_config().peer_config().score_config.min_score));

    Ok(())
}

/// Peer exchange propagates authenticated gossip after losing a direct connection to its author.
#[tokio::test(flavor = "multi_thread")]
async fn test_peer_exchange_with_excess_peers() -> eyre::Result<()> {
    tn_types::test_utils::init_test_tracing();
    // Create a custom config with very low peer limits for testing
    let target = NonZeroUsize::new(5).unwrap();
    let mut network_config = NetworkConfig::default();
    network_config.peer_config_mut().target_num_peers = 5; // entire committee + 1
    network_config.peer_config_mut().peer_excess_factor = 0.1;
    network_config.peer_config_mut().excess_peers_reconnection_timeout = Duration::from_secs(10);
    network_config.peer_config_mut().heartbeat_interval = TEST_HEARTBEAT_INTERVAL;
    network_config.libp2p_config_mut().k_bucket_size = target;

    // Set up peers with the custom config
    let (mut target_peer, mut other_peers, _target_tasks) =
        create_test_peers::<TestWorkerRequest, TestWorkerResponse>(
            target,
            Some(network_config.clone()),
        );

    // spawn target network
    let target_network = target_peer.network.take().expect("target network is some");
    let target_id = target_peer.config.authority().as_ref().expect("authority").id();
    tokio::spawn(async move {
        let res = target_network.run().await;
        debug!(target: "network", ?target_id, ?res, "target network shutdown");
    });

    // Start target peer listening
    target_peer.network_handle.start_listening(target_peer.config.primary_address()).await?;
    let target_addr = target_peer.config.primary_address();
    let target_peer_id = target_peer.network_handle.local_peer_id().await?;
    let target_peer_bls = target_peer.config.key_config().primary_public_key();
    let target_peer_net = target_peer.config.primary_networkkey();

    debug!(target: "network", ?target_peer_id, ?target_peer_bls, "target peer started");

    // start and connect the first few peers (more than target_num_peers)
    for peer in other_peers.iter_mut() {
        // spawn peer network
        let peer_network = peer.network.take().expect("peer network is some");
        let peer_id = peer.config.authority().as_ref().expect("authority").id();
        tokio::spawn(async move {
            let res = peer_network.run().await;
            debug!(target: "network", ?peer_id, ?res, "peer network shutdown");
        });

        // a committee peer can relay the target's gossip to nvv, so it must accept each
        // message (#1772)
        let (_, idle) = mpsc::channel(1);
        spawn_gossip_relay(std::mem::replace(&mut peer._network_events, idle));

        peer.network_handle.start_listening(peer.config.primary_address()).await?;

        // add peers to each other's known peers
        peer.network_handle
            .add_explicit_peer(target_peer_bls, target_peer_net.clone(), target_addr.clone())
            .await?;
        target_peer
            .network_handle
            .add_explicit_peer(
                peer.config.key_config().primary_public_key(),
                peer.config.primary_networkkey(),
                peer.config.primary_address(),
            )
            .await?;

        // subscribe to topic for gossip
        peer.network_handle
            .subscribe_with_publishers(TEST_TOPIC.into(), peer.config.committee_pub_keys())
            .await?;

        // connect to target
        peer.network_handle.dial_by_bls(target_peer_bls).await?;

        // wait for the connection to establish and libp2p state to stabilize
        let peer_handle = &peer.network_handle;
        wait_until(Duration::from_secs(5), "peer connects to target", move || async move {
            Ok(peer_handle.connected_peers().await?.contains(&target_peer_bls))
        })
        .await?;
    }

    // wait until target counts every committee peer; heartbeat pruning keeps the count at or
    // below max_peers
    let committee_size = other_peers.len();
    let target_handle = &target_peer.network_handle;
    wait_until(Duration::from_secs(9), "target counts every committee peer", move || async move {
        Ok(target_handle.connected_peer_ids().await?.len() == committee_size)
    })
    .await?;

    // check that target has limited peers
    let connected_peers = target_peer.network_handle.connected_peer_ids().await?;
    debug!(target: "network", count=connected_peers.len(), "target connected peers after pruning");

    // Should have at most max_peers connected
    let max_peers = network_config.peer_config().max_peers();
    assert!(
        connected_peers.len() <= max_peers,
        "Target should have at most {} peers, has {}",
        max_peers,
        connected_peers.len()
    );

    // create a new non-validator peer
    let TestTypes { peer1: nvv_peer, peer2, _task_manager: _nvv_tasks } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();

    let NetworkPeer {
        config: peer2_config,
        network_handle: peer2,
        network: peer2_network,
        network_events: peer2_events,
    } = peer2;

    // peer2 relays the target's gossip to nvv, so it must accept each message (#1772)
    spawn_gossip_relay(peer2_events);

    // connect peer2
    tokio::spawn(async move {
        if let Err(e) = peer2_network.run().await {
            error!(target: "network", ?e, "peer2 network run failed");
        }
    });

    peer2.start_listening(peer2_config.primary_address()).await?;

    // add peers to each other's known peers
    // add target as a bootstrap nodes
    peer2.add_explicit_peer(target_peer_bls, target_peer_net.clone(), target_addr.clone()).await?;

    // subscribe to topic for gossip
    peer2
        .subscribe_with_publishers(TEST_TOPIC.into(), vec![target_peer_bls].into_iter().collect())
        .await?;

    // connect to target
    peer2.dial_by_bls(target_peer_bls).await?;

    // wait until target counts peer2; target is then at its peer target
    wait_until(Duration::from_secs(5), "target accepts peer2", move || async move {
        Ok(target_handle.connected_peer_ids().await?.len() > committee_size)
    })
    .await?;

    // spawn nvv that goes through px
    let NetworkPeer {
        config: nvv_config,
        network_handle: nvv,
        network,
        network_events: mut nvv_events,
    } = nvv_peer;

    tokio::spawn(async move {
        if let Err(e) = network.run().await {
            error!(target: "network", ?e, "nvv network run failed");
        }
    });

    nvv.start_listening(nvv_config.primary_address()).await?;
    let nvv_peer_id = nvv.local_peer_id().await?;
    let nvv_peer_bls = nvv_config.key_config().primary_public_key();

    debug!(target: "network", ?nvv_peer_id, ?nvv_peer_bls, "nvv peer started");

    // add target as bootstrap peer
    nvv.add_explicit_peer(target_peer_bls, target_peer_net, target_addr.clone()).await?;
    // subscribe with target as authorized publisher
    nvv.subscribe_with_publishers(TEST_TOPIC.into(), vec![target_peer_bls].into_iter().collect())
        .await?;

    // connect nvv to target (which already has too many peers)
    nvv.dial_by_bls(target_peer_bls).await?;

    // wait until target prunes nvv as an excess peer and nvv reaches the mesh through the peers
    // that target exchanged; an empty nvv peer set does not count, because nvv starts empty
    let nvv_bls = *nvv_config.config().primary_bls_key();
    let nvv_handle = &nvv;
    wait_until(
        Duration::from_secs(15),
        "target prunes nvv and nvv reaches exchanged peers",
        move || async move {
            let target_drops_nvv = !target_handle.connected_peers().await?.contains(&nvv_bls);
            nvv_handle
                .connected_peer_ids()
                .await
                .map(|nvv_peers| {
                    target_drops_nvv
                        && !nvv_peers.contains(&target_peer_id)
                        && !nvv_peers.is_empty()
                })
                .map_err(eyre::Report::from)
        },
    )
    .await?;

    // assert target is disconnected from nvv
    assert!(!target_peer
        .network_handle
        .connected_peers()
        .await?
        .contains(nvv_config.config().primary_bls_key()));

    // assert nvv is disconnected from target
    let connected = nvv.connected_peer_ids().await?;
    error!(target: "network", ?connected, "nvv connected peers");
    assert!(!connected.contains(&target_peer_id));

    // `add_explicit_peer` stores only a configuration stub. A stub is a dial hint, not proof of
    // the author's BLS binding. Peer exchange does not carry signed records, so request the
    // target's signed record through kad until nvv verifies it.
    wait_until(Duration::from_secs(120), "nvv verifies disconnected gossip author", || async {
        nvv.find_authorities(vec![target_peer_bls]).await?;
        Ok(nvv.verified_peer_bls(target_peer_id).await? == Some(target_peer_bls))
    })
    .await?;

    // publish from target
    let random_block = fixture_batch_with_transactions(10);
    let sealed_block = random_block.seal_slow();
    let expected_msg = Vec::from(&sealed_block);

    target_peer.network_handle.publish(TEST_TOPIC.into(), expected_msg.clone()).await?;

    // check if nvv receives the gossip (either directly or through mesh)
    // increased timeout for CI environments with higher latency
    let mut received = false;
    let timeout = Duration::from_secs(10);
    let start = tokio::time::Instant::now();

    while !received && start.elapsed() < timeout {
        match tokio::time::timeout(Duration::from_millis(500), nvv_events.recv()).await {
            Ok(Some(NetworkEvent::Gossip(gossip))) => {
                assert_eq!(gossip.message.data, expected_msg, "Gossip message data mismatch");
                let from = gossip.relayer;
                debug!(target: "network", ?from, "nvv received gossip from peer");
                received = true;
            }
            Ok(Some(NetworkEvent::Request {
                request: TestWorkerRequest::PeerExchange(_), ..
            })) => {
                // Ignore additional peer exchanges
                continue;
            }
            Ok(Some(other)) => {
                debug!(target: "network", ?other, "nvv received other event");
            }
            _ => {}
        }
    }

    assert!(received, "nvv MUST receive gossip message through mesh propagation");

    Ok(())
}

/// Drain `events` and accept every gossip message, so the peer relays it to the mesh.
///
/// Gossipsub forwards a message only after the consumer accepts it (#1772). A test peer that
/// only relays has no consumer, so this task stands in for one.
fn spawn_gossip_relay(events: mpsc::Receiver<NetworkEvent<TestWorkerRequest, TestWorkerResponse>>) {
    let incoming = futures::stream::unfold(events, |mut events| async move {
        events.recv().await.map(|event| (event, events))
    });
    tokio::spawn(futures::StreamExt::for_each(incoming, |event| async move {
        if let NetworkEvent::Gossip(mut gossip) = event {
            gossip.validation.accept().await;
        }
    }));
}

/// A pruned peer that does not support the dedicated peer-exchange protocol still
/// receives the goodbye.
///
/// The raw swarm below advertises only the `/tn-primary-{chain}/0.0.2` req-res
/// protocol and not the dedicated peer-exchange protocol, exactly the wire
/// surface of a peer that has not adopted peer-exchange. The target's goodbye
/// attempt on `/tn-primary-peer-exchange-{chain}/0.0.1` fails with
/// `UnsupportedProtocols` (penalty-exempt) and must fall back to the
/// `PeerExchange` variant embedded in the request enum.
#[tokio::test(flavor = "multi_thread")]
async fn test_goodbye_falls_back_to_embedded_exchange_for_legacy_peer() -> eyre::Result<()> {
    tn_types::test_utils::init_test_tracing();
    // 4 committee peers fill the target to its limit; validators are protected from
    // pruning, so the raw legacy peer is deterministically the excess one
    let committee = NonZeroUsize::new(5).unwrap();
    let mut network_config = NetworkConfig::default();
    network_config.peer_config_mut().target_num_peers = 4;
    network_config.peer_config_mut().peer_excess_factor = 0.1;
    network_config.peer_config_mut().excess_peers_reconnection_timeout = Duration::from_secs(10);
    network_config.peer_config_mut().heartbeat_interval = TEST_HEARTBEAT_INTERVAL;
    network_config.libp2p_config_mut().k_bucket_size = committee;

    let (mut target_peer, mut other_peers, _task_manager) =
        create_test_peers::<TestWorkerRequest, TestWorkerResponse>(
            committee,
            Some(network_config.clone()),
        );

    // spawn target network
    let target_network = target_peer.network.take().expect("target network is some");
    tokio::spawn(async move {
        let res = target_network.run().await;
        debug!(target: "network", ?res, "target network shutdown");
    });
    target_peer.network_handle.start_listening(target_peer.config.primary_address()).await?;
    let target_addr = target_peer.config.primary_address();
    let target_peer_bls = target_peer.config.key_config().primary_public_key();
    let target_peer_net = target_peer.config.primary_networkkey();

    // fill the target with protected committee peers
    for peer in other_peers.iter_mut() {
        let peer_network = peer.network.take().expect("peer network is some");
        tokio::spawn(async move {
            let res = peer_network.run().await;
            debug!(target: "network", ?res, "peer network shutdown");
        });
        peer.network_handle.start_listening(peer.config.primary_address()).await?;
        peer.network_handle
            .add_explicit_peer(target_peer_bls, target_peer_net.clone(), target_addr.clone())
            .await?;
        target_peer
            .network_handle
            .add_explicit_peer(
                peer.config.key_config().primary_public_key(),
                peer.config.primary_networkkey(),
                peer.config.primary_address(),
            )
            .await?;
        peer.network_handle.dial_by_bls(target_peer_bls).await?;

        // wait for the connection to establish and libp2p state to stabilize
        let peer_handle = &peer.network_handle;
        wait_until(Duration::from_secs(5), "peer connects to target", move || async move {
            Ok(peer_handle.connected_peers().await?.contains(&target_peer_bls))
        })
        .await?;
    }

    // raw legacy peer: the target's main req-res protocol only, no dedicated
    // peer-exchange protocol
    let chain_id = network_config.libp2p_config().chain_id;
    let raw_keypair = NetworkKeypair::generate_ed25519();
    let raw_peer_id: PeerId = raw_keypair.public().into();
    let legacy_codec = TNCodec::<TestWorkerRequest, TestWorkerResponse>::new(
        network_config.libp2p_config().max_rpc_message_size,
    );
    let legacy_req_res = request_response::Behaviour::with_codec(
        legacy_codec,
        vec![(NetworkType::Primary.req_res_protocol(chain_id)?, ProtocolSupport::Full)],
        request_response::Config::default(),
    );
    let mut raw_swarm = SwarmBuilder::with_existing_identity(raw_keypair)
        .with_tokio()
        .with_quic()
        .with_behaviour(|_| legacy_req_res)
        .map_err(|e| eyre!("raw swarm behaviour: {e:?}"))?
        .with_swarm_config(|c| c.with_idle_connection_timeout(Duration::from_secs(30)))
        .build();

    // excess dial: accepted (max_peers = ceil(4 * 1.1) = 5), then pruned with px
    raw_swarm.dial(target_addr.clone())?;

    // drive the raw swarm: capture the legacy embedded goodbye and ack it
    let (goodbye_tx, goodbye_rx) = oneshot::channel();
    tokio::spawn(async move {
        let mut goodbye_tx = Some(goodbye_tx);
        loop {
            if let SwarmEvent::Behaviour(request_response::Event::Message {
                message:
                    request_response::Message::Request {
                        request: WireRequest::Decoded(TestWorkerRequest::PeerExchange(map)),
                        channel,
                        ..
                    },
                ..
            }) = raw_swarm.select_next_some().await
            {
                let ack = TestWorkerResponse::from(PeerExchangeMap::default());
                let _ = raw_swarm.behaviour_mut().send_response(channel, ack);
                if let Some(tx) = goodbye_tx.take() {
                    let _ = tx.send(map);
                }
            }
        }
    });

    // the target prunes the excess raw peer on a heartbeat; the goodbye must reach
    // the legacy peer on the embedded path (which requires the dedicated-protocol
    // attempt to have failed over)
    let goodbye = timeout(Duration::from_secs(TEST_HEARTBEAT_INTERVAL * 10), goodbye_rx)
        .await
        .expect("legacy peer received the goodbye before timeout")?;
    assert!(
        !goodbye.0.is_empty(),
        "the fallback goodbye should carry the target's known peers for discovery"
    );

    // the ack resolves the pending exchange and the target disconnects promptly
    let target_handle = &target_peer.network_handle;
    wait_until(Duration::from_secs(10), "target disconnects the raw legacy peer", || async {
        Ok(!target_handle.connected_peer_ids().await?.contains(&raw_peer_id))
    })
    .await?;
    assert!(
        !target_peer.network_handle.connected_peer_ids().await?.contains(&raw_peer_id),
        "target should disconnect the raw legacy peer after the goodbye"
    );

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_score_decay_and_reconnection() -> eyre::Result<()> {
    // Create a custom config with short halflife for quicker testing
    let mut network_config = NetworkConfig::default();
    network_config.peer_config_mut().score_config.score_halflife = 0.1;
    network_config.peer_config_mut().heartbeat_interval = TEST_HEARTBEAT_INTERVAL;
    let default_score = network_config.peer_config_mut().score_config.default_score;

    // Set up multiple peers with the custom config
    let (peer1, mut other_peers, _task_manager) =
        create_test_peers::<TestWorkerRequest, TestWorkerResponse>(
            NonZeroUsize::new(4).unwrap(),
            Some(network_config.clone()),
        );

    let peer2 = other_peers.remove(0);
    let TestPeer { config: config_1, network_handle: peer1, network, .. } = peer1;
    tokio::spawn(async move {
        network.expect("peer1 network available").run().await.expect("network run failed!");
    });

    let TestPeer { config: config_2, network_handle: peer2, network, .. } = peer2;
    tokio::spawn(async move {
        network.expect("peer2 network available").run().await.expect("network run failed!");
    });

    // Start listeners and establish connection
    peer1.start_listening(config_1.primary_address()).await?;
    peer2.start_listening(config_2.primary_address()).await?;

    let peer2_id: PeerId = config_2.primary_networkkey().into();
    let peer2_bls = config_2.key_config().primary_public_key();

    peer1
        .add_explicit_peer(peer2_bls, config_2.primary_networkkey(), config_2.primary_address())
        .await?;

    // Connect peers
    peer1.dial_by_bls(peer2_bls).await?;

    // Wait for peer2 to be connected (receives peer1 bls key).
    wait_until(Duration::from_secs(5), "peer2 is connected", || async {
        Ok(peer1.connected_peer_ids().await?.contains(&peer2_id))
    })
    .await?;

    // Verify connection established
    let connected_peers = peer1.connected_peer_ids().await?;
    assert!(connected_peers.contains(&peer2_id), "Peer2 should be connected");

    // Apply medium penalties to lower score but not ban
    for _ in 0..3 {
        peer1.report_penalty(peer2_bls, Penalty::Medium).await;
    }

    // Wait for the penalties to lower peer2's score below the default.
    wait_until(
        Duration::from_secs(5),
        "peer2 score drops below default after penalties",
        || async { Ok(peer1.peer_score(peer2_id).await?.is_some_and(|s| s < default_score)) },
    )
    .await?;

    // Check peer2's score is lower but still connected
    let score_after_penalty = peer1.peer_score(peer2_id).await?.unwrap();
    assert!(
        score_after_penalty < default_score,
        "{score_after_penalty} not less than {default_score}"
    );

    // Wait for scores to recover (decay toward 0) through heartbeats.
    wait_until(
        Duration::from_secs(4 * TEST_HEARTBEAT_INTERVAL + 5),
        "peer2 score recovers above the post-penalty low",
        || async { Ok(peer1.peer_score(peer2_id).await?.is_some_and(|s| s > score_after_penalty)) },
    )
    .await?;

    // Check score improved (decayed toward 0)
    let score_after_decay = peer1.peer_score(peer2_id).await?.unwrap();
    assert!(
        score_after_decay > score_after_penalty,
        "Score should decay toward 0. After penalty: {score_after_penalty}, after decay: {score_after_decay}"
    );

    // Peer should still be connected
    let connected_peers = peer1.connected_peer_ids().await?;
    assert!(
        connected_peers.contains(&peer2_id),
        "Peer2 should still be connected after score recovery"
    );

    Ok(())
}

#[tokio::test]
async fn test_banned_peer_reconnection_attempt() -> eyre::Result<()> {
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();

    let NetworkPeer { config: config_1, network_handle: honest_peer, network, .. } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    let NetworkPeer { config: config_2, network_handle: malicious_peer, network, .. } = peer2;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // Start listeners
    honest_peer.start_listening(config_1.primary_address()).await?;
    malicious_peer.start_listening(config_2.primary_address()).await?;

    let malicious_id: PeerId = config_2.primary_networkkey().into();
    let malicious_bls = config_2.key_config().primary_public_key();

    let malicious_addr = config_2.primary_address();

    // honest must resolve malicious_bls -> peer id to penalize it. the committee gate added in
    // #827 drops kad-discovered records for non-committee keys, so register the malicious peer
    // explicitly (an operator-provisioned, pinned path) instead. unlike committee membership this
    // does not make honest re-dial the peer, so the Fatal ban disconnects and stays disconnected.
    honest_peer
        .add_explicit_peer(malicious_bls, config_2.primary_networkkey(), malicious_addr.clone())
        .await?;

    // Connect malicious to honest
    malicious_peer
        .add_explicit_peer(
            config_1.key_config().primary_public_key(),
            config_1.primary_networkkey(),
            config_1.primary_address(),
        )
        .await?;
    malicious_peer.dial_by_bls(config_1.key_config().primary_public_key()).await?;

    // Wait for the connection to establish
    wait_until(Duration::from_secs(5), "malicious peer connects to honest", || async {
        Ok(honest_peer.connected_peer_ids().await?.contains(&malicious_id))
    })
    .await?;

    debug!(target: "peer-manager", ?malicious_id, ?malicious_bls, "assessing fatal penalty!!");
    // Report fatal penalty for malicious peer
    honest_peer.report_penalty(malicious_bls, Penalty::Fatal).await;

    // Wait for ban to take effect and disconnect (needs multiple heartbeat cycles on slow CI)
    tokio::time::sleep(Duration::from_secs(TEST_HEARTBEAT_INTERVAL * 3)).await;

    // Verify malicious peer is disconnected
    let connected_peers = honest_peer.connected_peer_ids().await?;
    assert!(!connected_peers.contains(&malicious_id), "Malicious peer should be disconnected");

    // Verify peer is banned
    let score = honest_peer.peer_score(malicious_id).await?.unwrap();
    let min_score = config_1.network_config().peer_config().score_config.min_score_before_ban;
    assert!(score <= min_score, "Peer should have ban-level score");

    // Now try to reconnect from malicious peer
    let honest_bls = config_1.key_config().primary_public_key();
    malicious_peer
        .add_explicit_peer(honest_bls, config_1.primary_networkkey(), config_1.primary_address())
        .await?;
    let dial_result = malicious_peer.dial_by_bls(honest_bls).await;

    // The dial command should succeed at the API level (the swarm will try to dial)
    assert!(dial_result.is_ok());

    // Wait a moment to see if connection is rejected
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Verify connection is rejected
    let connected_peers = honest_peer.connected_peer_ids().await?;
    assert!(
        !connected_peers.contains(&malicious_id),
        "Banned peer should not be allowed to reconnect"
    );

    // Try direct connection from honest to malicious (should also be refused due to banned state)
    assert!(honest_peer.dial(malicious_id, malicious_addr).await.is_err());

    // Wait a moment
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Verify connection still not established
    let connected_peers = honest_peer.connected_peer_ids().await?;
    assert!(
        !connected_peers.contains(&malicious_id),
        "Honest peer should not connect to banned peer"
    );

    Ok(())
}

/// A public (non-committee, unpinned) peer that confirmed its identity through its own pushed
/// record is banned by a penalty reported by BLS key, with no operator pin on the honest side
/// (issue #1891). Before the fix the penalty was a no-op and the peer stayed connected.
#[tokio::test]
async fn test_penalty_by_bls_bans_self_advertised_public_peer() -> eyre::Result<()> {
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();

    let NetworkPeer { config: config_1, network_handle: honest_peer, network, .. } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    let NetworkPeer { config: config_2, network_handle: malicious_peer, network, .. } = peer2;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // Start listeners
    honest_peer.start_listening(config_1.primary_address()).await?;
    malicious_peer.start_listening(config_2.primary_address()).await?;

    let malicious_id: PeerId = config_2.primary_networkkey().into();
    let malicious_bls = config_2.key_config().primary_public_key();

    // honest does NOT pin the malicious peer. it learns the `bls -> peer id` binding only from
    // the record the malicious peer pushes about itself on connect, which the committee gate
    // (#827) keeps out of `known_peers` and confirms in the peer store alone.
    malicious_peer
        .add_explicit_peer(
            config_1.key_config().primary_public_key(),
            config_1.primary_networkkey(),
            config_1.primary_address(),
        )
        .await?;
    malicious_peer.dial_by_bls(config_1.key_config().primary_public_key()).await?;

    wait_until(Duration::from_secs(5), "malicious peer connects to honest", || async {
        Ok(honest_peer.connected_peer_ids().await?.contains(&malicious_id))
    })
    .await?;

    // the self-advertised record lands after the connection: wait for the forward binding
    wait_until(Duration::from_secs(5), "honest confirms the malicious identity", || async {
        Ok(honest_peer.verified_peer_bls(malicious_id).await? == Some(malicious_bls))
    })
    .await?;

    // the penalty must resolve through the peer store, since the cache has no entry
    honest_peer.report_penalty(malicious_bls, Penalty::Fatal).await;

    // the ban disconnects on a heartbeat (several cycles on slow CI)
    wait_until(
        Duration::from_secs(TEST_HEARTBEAT_INTERVAL * 4),
        "malicious peer is disconnected",
        || async { Ok(!honest_peer.connected_peer_ids().await?.contains(&malicious_id)) },
    )
    .await?;

    let score = honest_peer
        .peer_score(malicious_id)
        .await?
        .ok_or_else(|| eyre!("no score for the malicious peer"))?;
    let min_score = config_1.network_config().peer_config().score_config.min_score_before_ban;
    assert!(score <= min_score, "Peer should have ban-level score");

    Ok(())
}

/// Every signed endpoint gets a fresh QUIC window, and the caller survives intermediate timeouts.
#[tokio::test]
async fn serial_dial_reaches_last_live_signed_address() -> eyre::Result<()> {
    // A 4 s QUIC handshake window keeps the serial fallback over three silent endpoints at about
    // 12 s, not 30 s, and still longer than the 10 s libp2p default connection timeout.
    let mut settings: NetworkConfig =
        serde_yaml::from_str("quic_config: {handshake_timeout: {secs: 4, nanos: 0}}")?;
    settings.peer_config_mut().heartbeat_interval = TEST_HEARTBEAT_INTERVAL;
    // A legacy or explicitly short peer timeout must not race the transport's fallback sequence.
    settings.peer_config_mut().dial_timeout = Duration::from_millis(1);
    let fixture =
        CommitteeFixture::builder(MemDatabase::default).with_network_config(settings).build();
    let mut configs = fixture.authorities().take(2).map(|authority| authority.consensus_config());
    let tasks = TaskManager::default();
    let mut client =
        trusted_hub_network(configs.next().ok_or_else(|| eyre!("client config"))?, &tasks)?;
    let server =
        trusted_hub_network(configs.next().ok_or_else(|| eyre!("server config"))?, &tasks)?;
    // Bound UDP sockets stay silent without returning ICMP errors or rejecting a handshake.
    let silent = futures::future::try_join_all(
        (1..crate::consensus::MAX_ADVERTISED_MULTIADDRS)
            .map(|_| tokio::net::UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))),
    )
    .await?;
    let addresses = silent
        .iter()
        .map(|socket| {
            socket.local_addr().map_err(eyre::Report::from).and_then(|endpoint| {
                format!("/ip4/{}/udp/{}/quic-v1", endpoint.ip(), endpoint.port())
                    .parse::<Multiaddr>()
                    .map_err(Into::into)
            })
        })
        .chain(std::iter::once(Ok(server.config.primary_address())))
        .collect::<eyre::Result<Vec<_>>>()?;
    let server_network = server.network.with_advertised_addresses(addresses)?;
    let server_id = *server_network.swarm.local_peer_id();
    let server_bls = server.config.key_config().primary_public_key();
    client
        .network
        .swarm
        .behaviour_mut()
        .peer_manager
        .add_known_peer(server_bls, server_network.node_record.info.clone());
    let client_task = tokio::spawn(client.network.run());
    let server_task = tokio::spawn(server_network.run());
    client.network_handle.start_listening(client.config.primary_address()).await?;
    server.network_handle.start_listening(server.config.primary_address()).await?;
    let handle = client.network_handle.clone();
    let mut dial = tokio::spawn(async move { handle.dial_by_bls(server_bls).await });
    let result = timeout(Duration::from_secs(45), async {
        let first = silent.first().ok_or_else(|| eyre!("silent first endpoint"))?;
        let mut datagram = [0_u8; 2048];
        timeout(Duration::from_secs(5), first.recv_from(&mut datagram)).await??;
        (&mut dial).await??;
        assert!(client.network_handle.connected_peer_ids().await?.contains(&server_id));
        Ok::<(), eyre::Report>(())
    })
    .await;
    dial.abort();
    client_task.abort();
    server_task.abort();
    result.map_err(eyre::Report::from).and_then(std::convert::identity)
}

#[tokio::test]
async fn test_dial_timeout_behavior() -> eyre::Result<()> {
    let mut network_config = NetworkConfig::default();
    network_config.peer_config_mut().dial_timeout = Duration::from_millis(100);

    let (mut peer1, _others, _) = create_test_peers::<TestWorkerRequest, TestWorkerResponse>(
        NonZeroUsize::new(4).unwrap(),
        None,
    );
    let network = peer1.network.take().unwrap();
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // Start listener
    peer1.network_handle.start_listening(peer1.config.primary_address()).await?;

    // Create a peer ID that doesn't exist
    let nonexistent_peer = PeerId::random();

    // Create a valid but unreachable multiaddr (use a random high port)
    let unreachable_addr = create_multiaddr(None);

    let (tx, rx) = oneshot::channel();
    let handle = peer1.network_handle.clone();
    tokio::spawn(async move {
        // Start dial attempt
        let dial_result = handle.dial(nonexistent_peer, unreachable_addr).await;
        let _ = tx.send(dial_result);
    });

    // Wait for dial timeout
    tokio::time::sleep(Duration::from_secs(TEST_HEARTBEAT_INTERVAL * 2)).await;

    assert!(rx.await.unwrap().is_err());

    // Verify dialing peer has been cleaned up
    let connected_peers = peer1.network_handle.connected_peer_ids().await?;
    assert!(!connected_peers.contains(&nonexistent_peer), "Failed dial should be cleaned up");

    Ok(())
}

#[tokio::test]
async fn test_multi_peer_mesh_formation() -> eyre::Result<()> {
    // Create multiple peers but with more realistic constraints
    let num_peers = NonZeroUsize::new(4).unwrap();
    let mut network_config = NetworkConfig::default();

    // Use default peer limits but with a faster heartbeat for testing
    network_config.peer_config_mut().heartbeat_interval = TEST_HEARTBEAT_INTERVAL;

    // committee network
    let (mut target_peer, _committee, _) = create_test_peers::<TestWorkerRequest, TestWorkerResponse>(
        num_peers,
        Some(network_config.clone()),
    );
    // create other nvvs
    let (_, mut other_peers, _) =
        create_test_peers::<TestWorkerRequest, TestWorkerResponse>(num_peers, Some(network_config));

    // Start target peer
    let target_network = target_peer.network.take().expect("target network is some");
    tokio::spawn(async move {
        let _ = target_network.run().await;
    });

    // Start target peer listening
    target_peer.network_handle.start_listening(target_peer.config.primary_address()).await?;

    let target_bls = *target_peer.config.config().primary_bls_key();
    let target_addr = target_peer.config.primary_address();
    let target_net_key = target_peer.config.primary_networkkey();

    // Subscribe target to test topic
    target_peer
        .network_handle
        .subscribe_with_publishers(
            TEST_TOPIC.into(),
            other_peers.first().unwrap().config.committee_pub_keys(),
        )
        .await?;

    // Start other peers and connect them all to the target (star topology)
    for peer in other_peers.iter_mut() {
        // Start peer network
        let peer_network = peer.network.take().expect("peer network is some");
        tokio::spawn(async move {
            let _ = peer_network.run().await;
        });

        // Start listener
        peer.network_handle.start_listening(peer.config.primary_address()).await?;

        // Connect to target peer
        peer.network_handle
            .add_explicit_peer(target_bls, target_net_key.clone(), target_addr.clone())
            .await?;
        peer.network_handle.dial_by_bls(target_bls).await?;

        // Wait for the connection to establish
        let peer_handle = &peer.network_handle;
        wait_until(Duration::from_secs(5), "peer connects to target", move || async move {
            Ok(peer_handle.connected_peers().await?.contains(&target_bls))
        })
        .await?;

        // subscribe to test topic with target peer as authorized publisher
        peer.network_handle
            .subscribe_with_publishers(TEST_TOPIC.into(), vec![target_bls].into_iter().collect())
            .await?;
    }

    // Wait for every peer to connect to the target, instead of assuming a fixed
    // number of heartbeats is enough
    let handle = &target_peer.network_handle;
    let expected = other_peers.len();
    wait_until(Duration::from_secs(10), "all peers connected to target", move || async move {
        Ok(handle.connected_peer_ids().await?.len() == expected)
    })
    .await?;

    // Verify all peers are connected to target
    let connected_peers = target_peer.network_handle.connected_peer_ids().await?;
    assert_eq!(connected_peers.len(), other_peers.len(), "All peers should be connected to target");

    // Check gossipsub mesh formation
    let mesh_peers = target_peer.network_handle.mesh_peers(TEST_TOPIC.into()).await?;
    debug!(target: "network", "Target has {} peers in its gossipsub mesh", mesh_peers.len());

    // Mesh formation takes time, we should have at least some peers in the mesh
    // Note: We can't guarantee all peers will be in the mesh due to gossipsub's internal behavior
    assert!(!mesh_peers.is_empty(), "Target should have at least some peers in its gossipsub mesh");

    // Test message propagation
    let test_data = Vec::from("test data for propagation".as_bytes());
    target_peer.network_handle.publish(TEST_TOPIC.into(), test_data.clone()).await?;

    // Wait for message propagation
    tokio::time::sleep(Duration::from_secs(1)).await;

    // Check mesh connectivity through gossipsub stats
    let gossip_peers = target_peer.network_handle.all_peers().await?;
    debug!(target: "network", "Gossipsub knows about {} peers", gossip_peers.len());
    assert!(!gossip_peers.is_empty(), "Target's gossipsub should know about its peers");

    // For each peer, check if they're subscribed to the topic
    for (peer_id, topics) in gossip_peers {
        assert!(
            topics.iter().any(|t| *t == TopicHash::from_raw(TEST_TOPIC)),
            "Peer {peer_id:?} should be subscribed to test topic"
        );
    }

    Ok(())
}

/// Committee promotion forgives reputation bans so validators can reconnect for consensus.
#[tokio::test]
async fn test_new_epoch_unbans_committee_members() -> eyre::Result<()> {
    // Start with two peers
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let NetworkPeer { config: config_1, network_handle: peer1, network, .. } = peer1;
    tokio::spawn(network.run());

    let NetworkPeer { config: config_2, network_handle: peer2, network, .. } = peer2;
    tokio::spawn(network.run());

    // Start swarm listening
    peer1.start_listening(config_1.primary_address()).await?;
    peer2.start_listening(config_2.primary_address()).await?;

    let peer2_id = peer2.local_peer_id().await?;
    let peer2_addr =
        peer2.listeners().await?.first().ok_or_else(|| eyre!("peer2 listen address"))?.clone();

    // Connect peers
    peer1
        .add_explicit_peer(
            config_2.key_config().primary_public_key(),
            config_2.key_config().primary_network_public_key(),
            peer2_addr.clone(),
        )
        .await?;
    peer1.dial_by_bls(config_2.key_config().primary_public_key()).await?;

    // Wait for the connection to establish
    wait_until(Duration::from_secs(5), "peer2 connects initially", || async {
        Ok(peer1.connected_peer_ids().await?.contains(&peer2_id))
    })
    .await?;

    // Verify connection established
    let connected_peers = peer1.connected_peer_ids().await?;
    assert!(connected_peers.contains(&peer2_id), "Peer2 should be connected initially");

    // Only load-induced bans are forgiven when a peer acquires committee privileges.
    futures::future::join_all((0..20).map(|_| {
        peer1.report_penalty(
            config_2.key_config().primary_public_key(),
            Penalty::Load(crate::LoadPenalty::KademliaFlood),
        )
    }))
    .await;

    // Wait for ban to take effect.
    wait_until(Duration::from_secs(5), "peer2 disconnects after protocol ban", || async {
        Ok(!peer1.connected_peer_ids().await?.contains(&peer2_id))
    })
    .await?;

    // Verify peer2 is disconnected and banned
    let connected_peers = peer1.connected_peer_ids().await?;
    assert!(!connected_peers.contains(&peer2_id), "Peer2 should be disconnected after ban");

    let score = peer1.peer_score(peer2_id).await?.ok_or_else(|| eyre!("peer2 score"))?;
    let min_score = config_1.network_config().peer_config().score_config.min_score;
    assert_eq!(score, min_score, "Peer2 should have ban-level score");

    // Now simulate a new epoch where peer2 is in the committee
    let committee = [config_2.key_config().primary_public_key()].into_iter().collect();

    // Seed peer1's committee with peer2
    peer1.update_committees(Default::default(), committee, Default::default()).await?;

    // The following command observes the preceding epoch update in the swarm's command queue.
    let score_after_epoch =
        peer1.peer_score(peer2_id).await?.ok_or_else(|| eyre!("peer2 score"))?;
    assert_eq!(
        score_after_epoch,
        config_1.network_config().peer_config().score_config.max_score,
        "epoch admission forgives a committee member's protocol ban"
    );

    // Ignore `AlreadyConnected` if peer2 redials first.
    let _ = peer1.dial_by_bls(config_2.key_config().primary_public_key()).await;
    wait_until(Duration::from_secs(5), "peer2 reconnects after epoch admission", || async {
        Ok(peer1.connected_peer_ids().await?.contains(&peer2_id))
    })
    .await?;

    Ok(())
}

#[tokio::test]
async fn test_new_epoch_unbans_committee_member_ip() -> eyre::Result<()> {
    // Create multiple peers for this test
    let num_peers = NonZeroUsize::new(4).unwrap();
    let (mut target_peer, _, _) =
        create_test_peers::<TestWorkerRequest, TestWorkerResponse>(num_peers, None);

    // create new committee
    let (_, mut other_peers, _) =
        create_test_peers::<TestWorkerRequest, TestWorkerResponse>(num_peers, None);

    // Start target peer network
    let target_network = target_peer.network.take().expect("target network is some");
    tokio::spawn(async move {
        target_network.run().await.expect("network run failed!");
    });

    // Start listening
    target_peer.network_handle.start_listening(target_peer.config.primary_address()).await?;

    // Take peer1 and peer2 from other_peers
    let mut peer1 = other_peers.remove(0);
    let mut peer2 = other_peers.remove(0);

    // Start peer1 network
    let peer1_network = peer1.network.take().expect("peer1 network is some");
    let peer1_network_task = tokio::spawn(async move {
        peer1_network.run().await.expect("network run failed!");
    });

    peer1.network_handle.start_listening(peer1.config.primary_address()).await?;
    let peer1_id = peer1.network_handle.local_peer_id().await?;
    let peer1_addr = peer1.config.primary_address();

    // Start peer2 network - this will be our future committee member
    // Use the SAME multiaddr as peer1 to simulate same IP
    let peer2_network = peer2.network.take().expect("peer2 network is some");
    tokio::spawn(async move {
        peer2_network.run().await.expect("network run failed!");
    });

    // For peer2, multiaddr has the same IP as peer1 (127.0.0.1)
    let peer2_addr = peer2.config.primary_address();
    // join network so kad record is available
    peer2.network_handle.start_listening(peer2_addr.clone()).await?;
    peer2.network_handle.dial(peer1_id, peer1_addr.clone()).await?;

    // Connect target to peer1
    target_peer
        .network_handle
        .add_explicit_peer(
            peer1.config.key_config().primary_public_key(),
            peer1.config.primary_networkkey(),
            peer1.config.primary_address(),
        )
        .await?;
    target_peer.network_handle.dial_by_bls(peer1.config.key_config().primary_public_key()).await?;
    // Explicitly add peer2 as well- we want to track it's score at the end.
    target_peer
        .network_handle
        .add_explicit_peer(
            peer2.config.key_config().primary_public_key(),
            peer2.config.primary_networkkey(),
            peer2.config.primary_address(),
        )
        .await?;

    // Wait for the connection to establish
    let target_handle = &target_peer.network_handle;
    wait_until(Duration::from_secs(5), "target connects to peer1", || async {
        Ok(target_handle.connected_peer_ids().await?.contains(&peer1_id))
    })
    .await?;

    // Apply fatal penalty to peer1 - should ban it and its IP
    target_peer
        .network_handle
        .report_penalty(peer1.config.key_config().primary_public_key(), Penalty::Fatal)
        .await;

    // Wait for ban to take effect
    tokio::time::sleep(Duration::from_secs(TEST_HEARTBEAT_INTERVAL)).await;

    // Verify peer1 is disconnected and banned
    let connected_peers = target_peer.network_handle.connected_peer_ids().await?;
    assert!(!connected_peers.contains(&peer1_id), "Peer1 should be disconnected after ban");

    // shutdown peer1 network
    peer1_network_task.abort();

    // allow os to make port available again
    tokio::time::sleep(Duration::from_secs(TEST_HEARTBEAT_INTERVAL)).await;

    // Now simulate a new epoch where peer2 is in the committee with the same IP as banned peer1
    let committee = vec![*peer2.config.authority().as_ref().expect("authority").protocol_key()]
        .into_iter()
        .collect();

    target_peer
        .network_handle
        .update_committees(Default::default(), committee, Default::default())
        .await?;

    // wait for connection to establish
    tokio::time::sleep(Duration::from_secs(TEST_HEARTBEAT_INTERVAL)).await;

    // verify connection established with peer2
    let peer2_score = target_peer
        .network_handle
        .peer_score(peer2.network_handle.local_peer_id().await.unwrap())
        .await?
        .unwrap();
    assert_eq!(
        peer2_score, 100.0,
        "Peer2 should have a high score despite sharing IP with banned peer1"
    );

    Ok(())
}

/// Committee admission forgives a load ban while its connection is still closing.
#[tokio::test]
async fn test_new_epoch_handles_load_disconnect() -> eyre::Result<()> {
    // Start with two peers
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let NetworkPeer { config: config_1, network_handle: peer1, network, .. } = peer1;
    tokio::spawn(network.run());

    let NetworkPeer { config: config_2, network_handle: peer2, network, .. } = peer2;
    tokio::spawn(network.run());

    // Start swarm listening
    peer1.start_listening(config_1.primary_address()).await?;
    peer2.start_listening(config_2.primary_address()).await?;

    let peer2_id = peer2.local_peer_id().await?;

    let peer2_bls = config_2.key_config().primary_public_key();
    peer1
        .add_explicit_peer(
            peer2_bls,
            config_2.key_config().primary_network_public_key(),
            config_2.primary_address(),
        )
        .await?;
    // Connect peers
    peer1.dial_by_bls(peer2_bls).await?;

    // Wait for the connection to establish
    wait_until(Duration::from_secs(5), "peer2 connects initially", || async {
        Ok(peer1.connected_peer_ids().await?.contains(&peer2_id))
    })
    .await?;

    // Verify connection established
    let connected_peers = peer1.connected_peer_ids().await?;
    assert!(connected_peers.contains(&peer2_id), "Peer2 should be connected initially");

    // Apply severe penalties to put peer in a disconnecting state pending ban
    // We need to apply penalties but not enough to cause immediate ban
    // First apply medium penalties
    futures::future::join_all((0..3).map(|_| {
        peer1.report_penalty(peer2_bls, Penalty::Load(crate::LoadPenalty::KademliaRateLimit))
    }))
    .await;

    // Then apply a severe penalty - should trigger disconnect pending ban
    peer1.report_penalty(peer2_bls, Penalty::Load(crate::LoadPenalty::KademliaFlood)).await;

    wait_until(Duration::from_secs(5), "peer2 receives load penalties", || async {
        Ok(peer1.peer_score(peer2_id).await?.is_some_and(|score| score < 0.0))
    })
    .await?;

    // Now simulate a new epoch where peer2 is in the committee
    let committee = [peer2_bls].into_iter().collect();

    // Seed peer1's committee with peer2
    peer1.update_committees(Default::default(), committee, Default::default()).await?;

    // Wait for epoch processing to lift peer2's score above zero.
    wait_until(
        Duration::from_secs(TEST_HEARTBEAT_INTERVAL + 5),
        "peer2 score turns positive after new epoch",
        || async { Ok(peer1.peer_score(peer2_id).await?.is_some_and(|s| s > 0.0)) },
    )
    .await?;

    // Verify peer2's score has improved and is trusted
    let score_after_epoch =
        peer1.peer_score(peer2_id).await?.ok_or_else(|| eyre!("peer2 score"))?;
    assert!(score_after_epoch > 0.0, "Peer2 should have a positive score after new epoch");

    // Try reconnecting peer2 if it was disconnected during the process
    if !peer1.connected_peer_ids().await?.contains(&peer2_id) {
        let dial_result = peer1.dial_by_bls(peer2_bls).await;
        assert!(dial_result.is_ok(), "Should be able to reconnect to peer2 after new epoch");

        // Wait for the connection to reestablish
        wait_until(Duration::from_secs(5), "peer2 reconnects after new epoch", || async {
            Ok(peer1.connected_peer_ids().await?.contains(&peer2_id))
        })
        .await?;
    }

    // Verify connection is established
    let connected_peers_after = peer1.connected_peer_ids().await?;
    assert!(connected_peers_after.contains(&peer2_id), "Peer2 should be connected after new epoch");

    Ok(())
}

#[tokio::test]
async fn test_rotate_does_not_disconnect_previous_committee() -> eyre::Result<()> {
    // Start with two peers
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let NetworkPeer { config: config_1, network_handle: peer1, network, .. } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    let NetworkPeer { config: config_2, network_handle: peer2, network, .. } = peer2;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    peer1.start_listening(config_1.primary_address()).await?;
    peer2.start_listening(config_2.primary_address()).await?;

    let peer2_id = peer2.local_peer_id().await?;
    let peer2_bls = config_2.key_config().primary_public_key();

    // Connect peer1 -> peer2
    peer1
        .add_explicit_peer(
            peer2_bls,
            config_2.key_config().primary_network_public_key(),
            config_2.primary_address(),
        )
        .await?;
    peer1.dial_by_bls(peer2_bls).await?;
    wait_until(Duration::from_secs(5), "peer2 connects before rotation", || async {
        Ok(peer1.connected_peer_ids().await?.contains(&peer2_id))
    })
    .await?;
    assert!(
        peer1.connected_peer_ids().await?.contains(&peer2_id),
        "peer2 should be connected before rotation"
    );

    // peer2 is in the CURRENT committee for this epoch
    peer1
        .update_committees(
            Default::default(),
            vec![peer2_bls].into_iter().collect(),
            Default::default(),
        )
        .await?;
    tokio::time::sleep(Duration::from_secs(TEST_HEARTBEAT_INTERVAL)).await;

    // Update to the next epoch where peer2 has rotated out of `current` into `previous`: it is
    // placed explicitly in the previous slot and absent from current/next. peer2 must NOT be
    // disconnected, since it still counts as a validator (is_peer_validator spans the previous
    // committee).
    peer1
        .update_committees(
            vec![peer2_bls].into_iter().collect(),
            Default::default(),
            Default::default(),
        )
        .await?;

    // Let several heartbeats run so any pruning of non-validator peers would take effect.
    tokio::time::sleep(Duration::from_secs(TEST_HEARTBEAT_INTERVAL * 3)).await;

    assert!(
        peer1.connected_peer_ids().await?.contains(&peer2_id),
        "peer2 must stay connected after rotating into the previous committee"
    );
    // peer2 stays trusted because it is still inside the three-slot window (now in `previous`), so
    // it keeps the validator (max) score it was given on entering the committee.
    let peer2_score = peer1.peer_score(peer2_id).await?.expect("peer2 score");
    assert_eq!(
        peer2_score,
        config_1.network_config().peer_config().score_config.max_score,
        "previous-committee peer should retain validator (max) score"
    );

    Ok(())
}

#[tokio::test]
async fn test_gossip_explicit_peer_includes_next_committee() -> eyre::Result<()> {
    // peer1 publishes; peer2 only ever appears in peer1's `next` committee and receives gossip.
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let NetworkPeer { config: config_1, network_handle: publisher, network, .. } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    let NetworkPeer {
        config: config_2,
        network_handle: next_peer,
        network_events: mut next_peer_events,
        network,
    } = peer2;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    publisher.start_listening(config_1.primary_address()).await?;
    next_peer.start_listening(config_2.primary_address()).await?;
    let publisher_addr =
        publisher.listeners().await?.first().expect("publisher listen addr").clone();

    let next_bls = config_2.key_config().primary_public_key();
    let next_id = next_peer.local_peer_id().await?;

    // Register peer2's network info with peer1, then place peer2 ONLY in peer1's `next` committee
    // (peer1 never had peer2 in `current`). When peer2 connects, peer1's PeerConnected handler must
    // treat it as important (is_peer_validator now spans `next`) and add it as a gossipsub explicit
    // peer, so gossip reaches it.
    publisher
        .add_explicit_peer(
            next_bls,
            config_2.key_config().primary_network_public_key(),
            config_2.primary_address(),
        )
        .await?;
    publisher
        .update_committees(
            Default::default(),
            Default::default(),
            vec![next_bls].into_iter().collect(),
        )
        .await?;

    // peer2 subscribes with peer1 as the authorized publisher and dials peer1.
    next_peer
        .subscribe_with_publishers(
            TEST_TOPIC.into(),
            vec![config_1.key_config().primary_public_key()].into_iter().collect(),
        )
        .await?;
    next_peer
        .add_trusted_peer_and_dial(
            config_1.key_config().primary_public_key(),
            config_1.key_config().primary_network_public_key(),
            publisher_addr,
        )
        .await?;

    // Allow the connection to establish and gossipsub to graft.
    wait_until(Duration::from_secs(5), "next-committee peer connects to publisher", || async {
        Ok(publisher.connected_peer_ids().await?.contains(&next_id))
    })
    .await?;

    assert!(
        publisher.connected_peer_ids().await?.contains(&next_id),
        "next-committee peer should be connected to the publisher"
    );

    // Publish and confirm the next-committee peer receives the gossip.
    let block = fixture_batch_with_transactions(10).seal_slow();
    let expected = Vec::from(&block);
    publisher.publish(TEST_TOPIC.into(), expected.clone()).await?;
    let event =
        timeout(Duration::from_secs(2), next_peer_events.recv()).await?.expect("gossip received");
    if let NetworkEvent::Gossip(gossip) = event {
        assert_eq!(gossip.message.data, expected);
    } else {
        panic!("unexpected network event received");
    }

    Ok(())
}

/// Test kad records available to new node joining the network.
#[tokio::test]
async fn test_get_kad_records() -> eyre::Result<()> {
    // used later
    let num_network_peers = 5;

    // Set up multiple peers with the custom config
    let (mut target_peer, mut committee, _) =
        create_test_peers::<TestWorkerRequest, TestWorkerResponse>(
            NonZeroUsize::new(num_network_peers).unwrap(),
            None,
        );

    // spawn target network
    let target_network = target_peer.network.take().expect("target network is some");
    let id = target_peer.config.authority().as_ref().expect("authority").id();
    let target_peer_bls = target_peer.config.key_config().primary_public_key();
    let target_peer_net = target_peer.config.primary_networkkey();
    tokio::spawn(async move {
        let res = target_network.run().await;
        debug!(target: "network", ?id, ?res, "network shutdown");
    });

    // Start target peer listening
    let target_addr = target_peer.config.primary_address();
    target_peer.network_handle.start_listening(target_addr.clone()).await?;
    let target_peer_id: PeerId =
        target_peer.config.config().node_info.primary_network_key().clone().into();

    let mut peer_mapping = vec![(target_peer_bls, target_peer_net.clone(), target_addr.clone())];
    // Start other peers and connect them one by one to the target
    for peer in committee.iter_mut() {
        // spawn peer network
        let peer_network = peer.network.take().expect("peer network is some");
        let id = peer.config.authority().as_ref().expect("authority").id();
        tokio::spawn(async move {
            let res = peer_network.run().await;
            debug!(target: "network", ?id, ?res, "network shutdown");
        });

        let peer_addr = peer.config.primary_address();
        peer.network_handle.start_listening(peer_addr).await?;

        peer_mapping.push((
            peer.config.key_config().primary_public_key(),
            peer.config.key_config().primary_network_public_key(),
            peer.config.config().node_info.primary_network_address().clone(),
        ));

        // Connect to target
        peer.network_handle
            .add_trusted_peer_and_dial(
                target_peer_bls,
                target_peer_net.clone(),
                target_addr.clone(),
            )
            .await?;

        // Wait for the connection to establish
        let peer_handle = &peer.network_handle;
        wait_until(Duration::from_secs(5), "peer connects to target", move || async move {
            Ok(peer_handle.connected_peers().await?.contains(&target_peer_bls))
        })
        .await?;

        peer.network_handle
            .subscribe_with_publishers(TEST_TOPIC.into(), peer.config.committee_pub_keys())
            .await?;
    }

    // wait until target counts every committee peer
    let target_handle = &target_peer.network_handle;
    wait_until(Duration::from_secs(3), "target counts every committee peer", move || async move {
        Ok(target_handle.connected_peer_ids().await?.len() == num_network_peers - 1)
    })
    .await?;

    // Check connected peers on target - should be limited based on config
    let connected_peers = target_peer.network_handle.connected_peer_ids().await?;

    // assert all peers connected (minus this node)
    assert_eq!(connected_peers.len(), num_network_peers - 1);

    // create non-validator peer
    let TestTypes { peer1, .. } = create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let NetworkPeer {
        config: nvv_config,
        network_handle: nvv,
        network,
        network_events: mut nvv_events,
    } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    nvv.start_listening(nvv_config.primary_address()).await?;

    // connect to target
    nvv.add_trusted_peer_and_dial(target_peer_bls, target_peer_net.clone(), target_addr.clone())
        .await?;
    // subscribe to topic
    // add target peer as authorized publisher
    nvv.subscribe_with_publishers(
        TEST_TOPIC.into(),
        vec![*target_peer.config.authority().as_ref().expect("authority").protocol_key()]
            .into_iter()
            .collect(),
    )
    .await?;

    // wait for the connection to establish
    let nvv_handle = &nvv;
    wait_until(Duration::from_secs(3), "nvv connects to target", move || async move {
        Ok(nvv_handle.connected_peers().await?.contains(&target_peer_bls))
    })
    .await?;

    // find other committee members through kad
    let authorities: Vec<BlsPublicKey> =
        committee.iter().map(|peer| peer.config.key_config().primary_public_key()).collect();
    nvv.find_authorities(authorities.clone()).await?;

    // wait until nvv dials every committee peer that kad found
    let committee_ids: Vec<PeerId> = committee
        .iter()
        .map(|peer| peer.config.config().node_info.primary_network_key().clone().into())
        .collect();
    let committee_ids = &committee_ids;
    wait_until(
        Duration::from_secs(15),
        "nvv connects to target and every committee peer",
        move || async move {
            nvv_handle
                .connected_peer_ids()
                .await
                .map(|connected| {
                    connected.contains(&target_peer_id)
                        && committee_ids.iter().all(|id| connected.contains(id))
                })
                .map_err(eyre::Report::from)
        },
    )
    .await?;

    // assert nvv is connected with other peers
    let connected = nvv.connected_peer_ids().await?;
    debug!(target: "network", ?connected, "nvv connected peers");
    assert!(connected.contains(&target_peer_id));
    for peer in committee.iter() {
        let id = peer.network_handle.local_peer_id().await?;
        debug!(target: "network", ?id, "checking connection for peer");
        assert!(connected.contains(&id));
    }

    // publish random batch
    let random_block = fixture_batch_with_transactions(10);
    let sealed_block = random_block.seal_slow();
    let expected_msg = Vec::from(&sealed_block);

    // assert gossip from disconnected target peer is received by nvv
    target_peer.network_handle.publish(TEST_TOPIC.into(), expected_msg.clone()).await?;

    // wait for gossip from disconnected peer
    match timeout(Duration::from_secs(5), nvv_events.recv()).await {
        Ok(Some(NetworkEvent::Gossip(gossip))) => {
            let GossipMessage { source, data, .. } = gossip.message;
            assert_eq!(source, Some(target_peer_id));
            assert_eq!(data, expected_msg);
        }
        Ok(None) => return Err(eyre!("Channel closed without receiving event")),
        Err(_) => return Err(eyre!("Timeout waiting for peer exchange event")),
        e => return Err(eyre!("wrong event type: {:?}", e)),
    }

    Ok(())
}

#[tokio::test]
async fn test_node_record_validation() {
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let network = peer1.network;

    // Create a kad::Record with correct publisher
    let mut peer_record = network.get_peer_record();
    assert!(network.peer_record_valid(&peer_record).is_some());
    assert!(peer2.network.peer_record_valid(&peer_record).is_some());

    // assert no publisher fails
    peer_record.publisher = None;
    // assert invalid peer record rejected with no publisher
    assert!(network.peer_record_valid(&peer_record).is_none());

    // assert publisher mismatch fails
    peer_record.publisher = Some(*peer2.network.swarm.local_peer_id());
    assert!(network.peer_record_valid(&peer_record).is_none());
}

/// A signed record may advertise at most `MAX_MULTIADDRS_PER_PEER` addresses (the record cap is
/// tied to the per-peer set cap): a record exactly at the cap is accepted, one address more is
/// rejected (GHSA-29v6-gvv5-45gx). The boundary is exact.
#[tokio::test]
async fn test_node_record_validation_rejects_oversized_multiaddr_list() {
    let TestTypes { peer1, .. } = create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let network = peer1.network;
    let key_config = peer1.config.key_config();
    let cap = crate::peers::MAX_MULTIADDRS_PER_PEER;
    let chain_id = peer1.config.network_config().libp2p_config().chain_id;

    // a correctly signed and published record carrying `count` distinct addresses
    let record_with = |count: usize| {
        let multiaddrs: Vec<Multiaddr> = (0..count)
            .filter_map(|i| {
                format!("/ip4/198.51.100.{}/udp/{}/quic-v1", i + 1, 49_000 + i).parse().ok()
            })
            .collect();
        assert_eq!(multiaddrs.len(), count, "every fixture address must parse");
        let info = NetworkInfo {
            pubkey: key_config.primary_network_public_key(),
            multiaddrs,
            timestamp: now(),
            rpc: None,
        };
        let signing_bytes =
            encode(&(b"telcoin-network/node-record/v1".as_slice(), chain_id, 0u8, 0u16, &info));
        let signature = key_config.request_signature_direct(&signing_bytes);
        let network_signature = primary_cosignature(
            &network.network_keypair,
            chain_id,
            &key_config.primary_public_key(),
            &info,
        );
        let mut record = network.get_peer_record();
        record.value = encode(&NodeRecord { info, signature, network_signature });
        record
    };

    // exactly at the cap: accepted with every address intact
    let at_cap = network.peer_record_valid(&record_with(cap));
    assert!(
        matches!(&at_cap, Some((_, node_record)) if node_record.info.multiaddrs.len() == cap),
        "a record advertising exactly MAX_MULTIADDRS_PER_PEER addresses must be accepted"
    );

    // one address over the cap: rejected
    assert!(
        network.peer_record_valid(&record_with(cap + 1)).is_none(),
        "a record advertising more than MAX_MULTIADDRS_PER_PEER addresses must be rejected"
    );
}

/// Repeated `MissingAuthorities` reports for one key must not stack duplicate
/// in-flight kad queries (issue #1135).
///
/// `trigger_missing_authorities` filters on completed outcomes (`known_peers`)
/// only, so a caller that polls `current_committee_rpcs` re-reports an
/// unresolved member on every call. Before the fix, each report issued a fresh
/// `get_record` and inserted a new `kad_record_queries` entry. The swarm is
/// never polled in this test, so no query can terminate mid-test: every entry
/// observed below is in flight by construction.
#[tokio::test]
async fn test_missing_authorities_dedupes_inflight_kad_queries() -> eyre::Result<()> {
    let TestTypes { peer1, .. } = create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;
    let unknown_a = *BlsKeypair::generate(&mut StdRng::from_seed([11; 32])).public();
    let unknown_b = *BlsKeypair::generate(&mut StdRng::from_seed([13; 32])).public();

    // positive control: a first-time key must issue exactly one query
    network.process_peer_manager_event(PeerEvent::MissingAuthorities(vec![unknown_a]))?;
    assert_eq!(network.kad_record_queries.len(), 1, "first report must issue one query");

    // a polling re-report of the same key alongside a new key: only the new
    // key may issue a query
    network
        .process_peer_manager_event(PeerEvent::MissingAuthorities(vec![unknown_a, unknown_b]))?;
    assert_eq!(network.kad_record_queries.len(), 2, "re-reported key must not issue a duplicate");
    assert_eq!(
        network.kad_record_queries.values().filter(|q| q.query.request == unknown_a).count(),
        1,
        "one in-flight query for the re-reported key"
    );
    assert_eq!(
        network.kad_record_queries.values().filter(|q| q.query.request == unknown_b).count(),
        1,
        "one in-flight query for the new key"
    );

    // steady-state polling: nothing accumulates
    network
        .process_peer_manager_event(PeerEvent::MissingAuthorities(vec![unknown_a, unknown_b]))?;
    assert_eq!(network.kad_record_queries.len(), 2, "steady-state polling must not accumulate");

    // re-arm: every terminal query path runs `close_kad_query`, so once the
    // in-flight query for a key ends, the next report must issue a fresh query
    let old_id = network
        .kad_record_queries
        .iter()
        .find(|(_, query)| query.query.request == unknown_a)
        .map(|(id, _)| *id)
        .ok_or_else(|| eyre!("in-flight query for unknown_a is tracked"))?;
    network.close_kad_query(&old_id);
    assert_eq!(network.kad_record_queries.len(), 1, "closed query must leave the map");
    network.process_peer_manager_event(PeerEvent::MissingAuthorities(vec![unknown_a]))?;
    assert_eq!(network.kad_record_queries.len(), 2, "closed key must re-arm on the next report");
    let new_id = network
        .kad_record_queries
        .iter()
        .find(|(_, query)| query.query.request == unknown_a)
        .map(|(id, _)| *id)
        .ok_or_else(|| eyre!("re-armed query for unknown_a is tracked"))?;
    assert_ne!(old_id, new_id, "re-armed query must be a fresh kad query");

    Ok(())
}

#[tokio::test]
async fn test_local_record_has_no_expiry() {
    let TestTypes { peer1, .. } = create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let record = peer1.network.get_peer_record();
    // Must be `None`. libp2p's `put_record` stores the local row as given and fills
    // `expires` only for outbound copies via `.or_else(...)`, so a `Some(_)` value here
    // causes the local RecordIter to filter our row after `kad_record_ttl` and the node
    // goes invisible. See get_peer_record() for the full reasoning.
    assert!(
        record.expires.is_none(),
        "local record must have expires: None (see nemesis-1 in security-eval-kad-table-bug.md)"
    );
}

/// End-to-end check on the nemesis-1 fix: peer 1's *own* record must survive
/// past `kad_record_ttl` (because `get_peer_record` sets `expires: None`, so the
/// local row never lapses), while peer 1's *copy of peer
/// 2's* record must drop off the read path once `expires: Some(_)` (filled in
/// by peer 2's libp2p before sending) lapses with no further republishes.
#[tokio::test]
async fn test_killed_peer_record_expires_local_record_survives() -> eyre::Result<()> {
    // Short TTL keeps the test fast. The publication interval drives
    // `refresh_own_record`. Configuration validation requires both intervals < TTL.
    let short_ttl = Duration::from_secs(2);
    let mut network_config = NetworkConfig::default();
    network_config.libp2p_config_mut().kad_record_ttl = short_ttl;
    network_config.libp2p_config_mut().kad_publication_interval = Duration::from_millis(500);
    network_config.libp2p_config_mut().kad_replication_interval = Duration::from_millis(500);

    let TestTypes { peer1, peer2, _task_manager } =
        create_test_types_with_config::<TestWorkerRequest, TestWorkerResponse>(network_config);

    let NetworkPeer {
        config: config_1, network_handle: peer1_handle, network: peer1_network, ..
    } = peer1;
    let NetworkPeer {
        config: config_2, network_handle: peer2_handle, network: peer2_network, ..
    } = peer2;

    let peer1_bls = config_1.key_config().primary_public_key();
    let peer2_bls = config_2.key_config().primary_public_key();
    let peer2_net = config_2.primary_networkkey();
    let peer2_addr = config_2.primary_address();

    let peer1_task = tokio::spawn(async move { peer1_network.run().await });
    let peer2_task = tokio::spawn(async move { peer2_network.run().await });

    peer1_handle.start_listening(config_1.primary_address()).await?;
    peer2_handle.start_listening(peer2_addr.clone()).await?;

    // Wire peer1 -> peer2 and wait for kad cross-publication.
    peer1_handle.add_trusted_peer_and_dial(peer2_bls, peer2_net, peer2_addr).await?;
    wait_for_peer_discovery(&peer1_handle, peer2_bls, Duration::from_secs(5)).await?;

    // Poll until peer1 has stored peer2's record. `publish_our_data_to_peer`
    // fires on PeerConnected, but the actual record-store write only lands
    // after a round trip.
    wait_until(Duration::from_secs(5), "peer1 receives peer2's kad record", || async {
        Ok(peer1_handle.kad_store_get(peer2_bls).await?.is_some())
    })
    .await?;

    // Sanity: peer1's own record also present before peer2 dies.
    assert!(
        peer1_handle.kad_store_get(peer1_bls).await?.is_some(),
        "own record present after startup"
    );

    // Kill peer2 — no more republishes can refresh peer1's stored copy.
    peer2_task.abort();
    let _ = peer2_task.await;

    // Wait past kad_record_ttl. Buffer covers SystemTime/Instant rounding.
    tokio::time::sleep(short_ttl + Duration::from_secs(1)).await;

    // Invariant 1: peer1's own record (expires: None) is still readable.
    assert!(
        peer1_handle.kad_store_get(peer1_bls).await?.is_some(),
        "local record must survive past kad_record_ttl (regression on nemesis-1 fix)"
    );

    // Invariant 2: peer1's copy of peer2's record (expires: Some(_)) is filtered on read.
    assert!(
        peer1_handle.kad_store_get(peer2_bls).await?.is_none(),
        "expired peer record must not be returned from kad store"
    );

    peer1_task.abort();
    let _ = peer1_task.await;
    drop(_task_manager);
    Ok(())
}

/// Periodic signing publishes newer records to an already connected peer without reconnecting.
#[tokio::test]
async fn test_own_record_refresh_reaches_peer() -> eyre::Result<()> {
    let mut config = NetworkConfig::default();
    config.libp2p_config_mut().kad_publication_interval = Duration::from_secs(1);
    let TestTypes { peer1, peer2, _task_manager } =
        create_test_types_with_config::<TestWorkerRequest, TestWorkerResponse>(config);
    let peer2_bls = peer2.config.key_config().primary_public_key();
    let peer2_addr = peer2.config.primary_address();
    let peer2_net = peer2.config.primary_networkkey();
    let initial_timestamp = peer2.network.node_record.info.timestamp;
    let peer1_addr = peer1.config.primary_address();
    let handle1 = peer1.network_handle;
    let handle2 = peer2.network_handle;
    let task1 = tokio::spawn(peer1.network.run());
    let task2 = tokio::spawn(peer2.network.run());

    let result = async {
        handle1.start_listening(peer1_addr).await?;
        handle2.start_listening(peer2_addr.clone()).await?;
        handle1.add_trusted_peer_and_dial(peer2_bls, peer2_net, peer2_addr).await?;
        wait_until(Duration::from_secs(10), "first re-signed record reaches peer", || async {
            Ok(handle1.kad_store_get(peer2_bls).await?.is_some_and(|record| {
                NodeRecord::try_decode_compat(&record.value)
                    .is_some_and(|value| value.info.timestamp > initial_timestamp)
            }))
        })
        .await?;
        let first = handle1.kad_store_get(peer2_bls).await?.ok_or_else(|| eyre!("first record"))?;
        let first_value = NodeRecord::try_decode_compat(&first.value)
            .ok_or_else(|| eyre!("first node record"))?;
        wait_until(Duration::from_secs(10), "second re-signed record reaches peer", || async {
            Ok(handle1.kad_store_get(peer2_bls).await?.is_some_and(|record| {
                NodeRecord::try_decode_compat(&record.value)
                    .is_some_and(|value| value.info.timestamp > first_value.info.timestamp)
            }))
        })
        .await?;
        let own = handle2.kad_store_get(peer2_bls).await?.ok_or_else(|| eyre!("own record"))?;
        assert!(own.expires.is_none(), "periodic signing must preserve local non-expiry");
        eyre::Ok(())
    }
    .await;

    task1.abort();
    task2.abort();
    let _ = tokio::join!(task1, task2);
    result
}

/// Unrelated signed records are not stored or used to identify a relayer; pins remain writable.
#[tokio::test]
async fn test_kad_retention_rejects_unrelated_records() -> eyre::Result<()> {
    use tn_types::Signer as _;

    let TestTypes { peer1, peer2, _task_manager } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;
    let domain = RecordDomain::new(network.config.chain_id, NetworkType::Primary);
    let mut rng = StdRng::from_seed([146; 32]);
    let unrelated_bls = BlsKeypair::generate(&mut rng);
    let unrelated_network = NetworkKeypair::generate_ed25519();
    let unrelated = NodeRecord::build(
        domain,
        unrelated_bls.public(),
        &unrelated_network,
        record_endpoint(),
        None,
        |data| unrelated_bls.sign(data),
    )?;
    let unrelated_record = kad::Record {
        key: kad::RecordKey::new(unrelated_bls.public()),
        value: encode(&unrelated),
        publisher: Some(unrelated_network.public().to_peer_id()),
        expires: None,
    };
    let relay = PeerId::random();
    network.process_kad_put_request(relay, unrelated_record.clone())?;
    assert!(network
        .swarm
        .behaviour_mut()
        .kademlia
        .store_mut()
        .get(&unrelated_record.key)
        .is_none());
    assert_eq!(network.swarm.behaviour().peer_manager.peer_to_bls(&relay), None);

    let required = peer2.network.get_peer_record();
    let required_bls = peer2.config.key_config().primary_public_key();
    let (reply, response) = tokio::sync::oneshot::channel();
    network.process_command(NetworkCommand::AddExplicitPeer {
        bls_pubkey: required_bls,
        network_pubkey: peer2.network.node_record.info.pubkey.clone(),
        addr: create_multiaddr(None),
        reply,
    })?;
    response.await??;
    network.process_kad_put_request(relay, required.clone())?;
    assert_eq!(
        network
            .swarm
            .behaviour_mut()
            .kademlia
            .store_mut()
            .get(&required.key)
            .map(|stored| stored.value.clone()),
        Some(required.value.clone())
    );

    // Model the authenticated connected owner, then verify physical deletion on its last close.
    let source = unrelated_network.public().to_peer_id();
    network
        .swarm
        .behaviour_mut()
        .kademlia
        .store_mut()
        .retain_connected(source, unrelated_record.key.clone())?;
    network.process_kad_put_request(source, unrelated_record.clone())?;
    assert_eq!(network.swarm.behaviour_mut().kademlia.store_mut().persisted_record_count(), 2);
    network.swarm.behaviour_mut().kademlia.store_mut().release_connected(&source)?;
    let store = network.swarm.behaviour_mut().kademlia.store_mut();
    assert_eq!(
        store.persisted_record_count(),
        1,
        "last-owner cleanup must delete the database row"
    );
    assert!(store.get(&unrelated_record.key).is_none());
    assert!(store.get(&required.key).is_some(), "disconnect cannot delete a pin-owned row");

    // An invalid publisher/source binding remains unauthenticated even when storage rejects it.
    let invalid_source = PeerId::random();
    let mut invalid = unrelated_record;
    invalid.publisher = Some(invalid_source);
    network.process_kad_put_request(invalid_source, invalid)?;
    assert_eq!(network.swarm.behaviour().peer_manager.peer_to_bls(&invalid_source), None);
    Ok(())
}

/// Storage admission failure cannot leave the authentication committee on an obsolete epoch.
#[tokio::test]
async fn test_kad_capacity_does_not_block_authoritative_membership() -> eyre::Result<()> {
    let TestTypes { peer1, peer2, _task_manager } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;
    let member = peer2.config.key_config().primary_public_key();
    let source = *peer2.network.swarm.local_peer_id();
    let record = peer2.network.get_peer_record();
    network.swarm.behaviour_mut().kademlia.store_mut().set_retention_budget_for_test(1)?;
    assert!(
        network
            .process_command(NetworkCommand::UpdateCommittees {
                previous: HashSet::new(),
                current: HashSet::from([member]),
                next: HashSet::new(),
            })
            .is_err(),
        "own-record reservation fills the isolated required allowance"
    );
    network.process_kad_put_request(source, record.clone())?;
    assert_eq!(network.swarm.behaviour().peer_manager.peer_to_bls(&source), Some(member));
    assert!(network.swarm.behaviour().peer_manager.auth_to_peer(member).is_some());
    assert!(network.swarm.behaviour_mut().kademlia.store_mut().get(&record.key).is_none());
    Ok(())
}

/// The libp2p-kad record job stays disabled, so the library never sends stored records.
///
/// On libp2p-kad 0.49 one job serves publication and replication, and each run sends every
/// stored third-party record. `refresh_own_record` republishes our record instead.
#[tokio::test]
async fn test_kad_record_jobs_never_republish_stored_records() -> eyre::Result<()> {
    use libp2p::swarm::NetworkBehaviour as _;

    let local = PeerId::random();
    let remote = PeerId::random();
    let own_key = kad::RecordKey::new(&b"own");
    // The remote is strictly closest to this key, so a job that sends the record must
    // create an observable query instead of terminating with no eligible destination.
    let third_key = kad::RecordKey::new(&remote.to_bytes());
    let mut own = kad::Record::new(own_key.clone(), vec![1]);
    own.publisher = Some(local);
    let mut third = kad::Record::new(third_key.clone(), vec![2]);
    third.publisher = Some(remote);
    let mut store = kad::store::MemoryStore::new(local);
    store.put(own)?;
    store.put(third)?;
    // Short intervals make a surviving job fire well inside the wait below. The configuration
    // must disable both of them.
    let mut config = kad::Config::new(libp2p::StreamProtocol::new("/tn-retention-test"));
    config
        .set_publication_interval(Some(Duration::from_millis(20)))
        .set_replication_interval(Some(Duration::from_millis(20)));
    crate::consensus::configure_record_jobs(&mut config);
    // `wait_until` takes an `Fn` condition and `poll` needs `&mut`, so the closures borrow
    // the behaviour through a cell.
    let behaviour = std::cell::RefCell::new(kad::Behaviour::with_config(local, store, config));
    behaviour.borrow_mut().add_address(&remote, "/ip4/192.0.2.1/tcp/1".parse()?);

    // The job deadline is an `Instant`, so one poll after the wait starts any job that is due.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let waker = futures::task::noop_waker();
    let mut context = std::task::Context::from_waker(&waker);
    let _ = behaviour.borrow_mut().poll(&mut context);
    let publishing: Vec<_> = behaviour
        .borrow()
        .iter_queries()
        .filter_map(|query| match query.info() {
            kad::QueryInfo::PutRecord { record, .. } => Some(record.key.clone()),
            kad::QueryInfo::Bootstrap { .. }
            | kad::QueryInfo::GetClosestPeers { .. }
            | kad::QueryInfo::GetProviders { .. }
            | kad::QueryInfo::AddProvider { .. }
            | kad::QueryInfo::GetRecord { .. } => None,
        })
        .collect();
    assert!(
        !publishing.contains(&third_key),
        "third-party periodic replication must stay disabled"
    );
    assert!(
        !publishing.contains(&own_key),
        "refresh_own_record republishes our record, not the library job"
    );

    // Serving a retained committee binding is independent of the publication job.
    behaviour.borrow_mut().get_record(third_key.clone());
    wait_until(Duration::from_secs(5), "retained committee record lookup", || {
        let waker = futures::task::noop_waker();
        let mut context = std::task::Context::from_waker(&waker);
        let found = matches!(behaviour.borrow_mut().poll(&mut context), std::task::Poll::Ready(
            libp2p::swarm::ToSwarm::GenerateEvent(kad::Event::OutboundQueryProgressed {
                result: kad::QueryResult::GetRecord(Ok(kad::GetRecordOk::FoundRecord(
                    kad::PeerRecord { record, .. }
                ))), ..
            })
        ) if record.key == third_key);
        std::future::ready(Ok(found))
    })
    .await?;
    Ok(())
}

/// An identical signed PUT carries a fresh wire expiry. The stored copy is rewritten only when
/// the copy extends its expiry by more than half the configured TTL (or the row has lapsed), so
/// a relayed copy cannot force one durable write per copy (GHSA-4947-9xvx-pv2m), and the kept
/// expiry never shrinks.
#[tokio::test]
async fn test_identical_kad_record_refreshes_expiry() -> eyre::Result<()> {
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;
    let source = *peer2.network.swarm.local_peer_id();
    let mut record = peer2.network.get_peer_record();
    network
        .swarm
        .behaviour_mut()
        .kademlia
        .store_mut()
        .retain_connected(source, record.key.clone())?;
    let ttl = network.config.kad_record_ttl;
    let instant = std::time::Instant::now();
    record.expires = Some(instant + Duration::from_secs(60));
    network.process_kad_put_request(source, record.clone())?;
    let first_expiry = network
        .swarm
        .behaviour_mut()
        .kademlia
        .store_mut()
        .get(&record.key)
        .and_then(|stored| stored.expires)
        .ok_or_else(|| eyre!("initial expiry"))?;

    // A copy that extends the expiry by less than half the TTL is a free relay: nothing is written.
    record.expires = Some(instant + Duration::from_secs(120));
    network.process_kad_put_request(source, record.clone())?;
    let stored = network
        .swarm
        .behaviour_mut()
        .kademlia
        .store_mut()
        .get(&record.key)
        .ok_or_else(|| eyre!("record after a short extension"))?
        .into_owned();
    assert_eq!(stored.value, record.value);
    assert_eq!(stored.publisher, record.publisher);
    // The store rebuilds the `Instant` on every read, so compare with a tolerance.
    let unchanged_expiry = stored.expires.ok_or_else(|| eyre!("expiry after a short extension"))?;
    assert!(
        unchanged_expiry.saturating_duration_since(first_expiry) < Duration::from_secs(1)
            && first_expiry.saturating_duration_since(unchanged_expiry) < Duration::from_secs(1),
        "a short extension must not rewrite the row"
    );

    // A copy that extends it by more than half the TTL refreshes the stored copy.
    record.expires = Some(instant + Duration::from_secs(120) + ttl / 2);
    network.process_kad_put_request(source, record.clone())?;
    let stored = network
        .swarm
        .behaviour_mut()
        .kademlia
        .store_mut()
        .get(&record.key)
        .ok_or_else(|| eyre!("refreshed record"))?
        .into_owned();
    assert_eq!(stored.value, record.value);
    assert_eq!(stored.publisher, record.publisher);
    assert!(stored.expires.is_some_and(|expiry| expiry > first_expiry + ttl / 2));

    // A replicated copy with less remaining TTL must not undo the refresh.
    let refreshed_expiry = stored.expires.ok_or_else(|| eyre!("refreshed expiry"))?;
    record.expires = Some(instant + Duration::from_secs(90));
    network.process_kad_put_request(source, record.clone())?;
    let retained_expiry = network
        .swarm
        .behaviour_mut()
        .kademlia
        .store_mut()
        .get(&record.key)
        .and_then(|stored| stored.expires)
        .ok_or_else(|| eyre!("retained expiry"))?;
    assert!(refreshed_expiry.saturating_duration_since(retained_expiry) < Duration::from_secs(1));
    Ok(())
}

/// Older and equal-timestamp conflicting records neither replace stored bytes nor penalize peers.
#[tokio::test]
async fn test_stale_kad_records_do_not_replace_or_penalize() -> eyre::Result<()> {
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;
    let source = *peer2.network.swarm.local_peer_id();
    let current = peer2.network.get_peer_record();
    network
        .swarm
        .behaviour_mut()
        .kademlia
        .store_mut()
        .retain_connected(source, current.key.clone())?;
    network.process_kad_put_request(source, current.clone())?;
    let score = network.swarm.behaviour().peer_manager.peer_score(&source);
    assert!(score.is_some(), "publisher must be tracked for the score assertion");

    [true, false].into_iter().try_for_each(|older| -> eyre::Result<()> {
        let mut info = peer2.network.node_record.info.clone();
        if older {
            info.timestamp = info.timestamp.saturating_sub(1);
        } else {
            info.multiaddrs = vec!["/ip4/192.0.2.1/udp/54321/quic-v1".parse()?];
        }
        let chain_id = peer2.config.network_config().libp2p_config().chain_id;
        let bytes =
            encode(&(b"telcoin-network/node-record/v1".as_slice(), chain_id, 0u8, 0u16, &info));
        let signature = peer2.config.key_config().request_signature_direct(&bytes);
        let network_signature = primary_cosignature(
            &peer2.network.network_keypair,
            chain_id,
            &peer2.config.key_config().primary_public_key(),
            &info,
        );
        let candidate = kad::Record {
            value: encode(&NodeRecord { info, signature, network_signature }),
            expires: Some(std::time::Instant::now() + Duration::from_secs(120)),
            ..current.clone()
        };
        assert!(network.peer_record_valid(&candidate).is_some(), "valid candidate: older={older}");
        network.process_kad_put_request(source, candidate)?;
        let stored = network
            .swarm
            .behaviour_mut()
            .kademlia
            .store_mut()
            .get(&current.key)
            .ok_or_else(|| eyre!("current record"))?
            .into_owned();
        assert_eq!(stored.value, current.value);
        assert!(stored.expires.is_none(), "stale input must not update expiry");
        assert_eq!(network.swarm.behaviour().peer_manager.peer_score(&source), score);
        Ok(())
    })
}

/// A relayed copy must not prevent its owner from confirming its identity with the same record.
#[tokio::test]
async fn test_kad_self_advertisement_confirms_equal_record_after_relay() -> eyre::Result<()> {
    check_kad_self_advertisement_after_relay(0)
}

/// An older self-advertisement still proves identity without replacing a newer stored record.
#[tokio::test]
async fn test_kad_self_advertisement_confirms_older_record_after_relay() -> eyre::Result<()> {
    check_kad_self_advertisement_after_relay(1)
}

/// A saturated kad store must not prevent an authenticated owner from confirming its identity.
#[tokio::test]
async fn test_kad_self_advertisement_confirms_when_store_is_full() -> eyre::Result<()> {
    use tn_types::Signer as _;

    let TestTypes { peer1, peer2, _task_manager } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;
    // This regression exercises physical database saturation independently of policy admission.
    // Policy admission and its process ceiling are covered by the retention tests above.
    *network.swarm.behaviour_mut().kademlia.store_mut() = crate::kad::KadStore::new(
        MemDatabase::default(),
        *network.swarm.local_peer_id(),
        peer1.config.key_config(),
        NetworkType::Primary,
    );
    let owner = *peer2.network.swarm.local_peer_id();
    let owner_bls = peer2.config.key_config().primary_public_key();
    let domain = RecordDomain::new(
        peer1.config.network_config().libp2p_config().chain_id,
        NetworkType::Primary,
    );
    let max_records = kad::store::MemoryStoreConfig::default().max_records;
    let mut rng = StdRng::from_seed([7; 32]);

    // Two valid records per relay stay below both the per-source message limit and the
    // tracked-source cap. Fill the real store through the inbound handler without confirming
    // any of the non-committee identities advertised by these relays. Refill the shared budget
    // before each record: this test pins store saturation, and the shared budget has its own
    // tests.
    std::iter::repeat_with(PeerId::random)
        .flat_map(|source| std::iter::repeat_n(source, 2))
        .take(max_records)
        .try_for_each(|source| -> eyre::Result<()> {
            network.swarm.behaviour_mut().peer_manager.refill_put_record_budget();
            let bls = BlsKeypair::generate(&mut rng);
            let netkey = NetworkKeypair::generate_ed25519();
            let record = NodeRecord::build(
                domain,
                bls.public(),
                &netkey,
                record_endpoint(),
                None,
                |data| bls.sign(data),
            )?;
            network.process_kad_put_request(
                source,
                kad::Record {
                    key: kad::RecordKey::new(bls.public()),
                    value: encode(&record),
                    publisher: Some(netkey.public().to_peer_id()),
                    expires: None,
                },
            )?;
            assert_eq!(network.swarm.behaviour().peer_manager.peer_to_bls(&source), None);
            Ok(())
        })?;
    assert_eq!(network.swarm.behaviour_mut().kademlia.store_mut().records().count(), max_records);

    let self_record = peer2.network.get_peer_record();
    let observed = peer2.network.node_record.info.timestamp;
    let timestamp = RecordTimestamp::admit(observed, observed);
    assert_eq!(
        network.record_freshness(&self_record, timestamp, observed),
        RecordFreshness::Newer,
        "owner key must be absent from the full store"
    );
    assert_matches!(
        network.swarm.behaviour_mut().kademlia.store_mut().put(self_record.clone()),
        Err(kad::store::Error::MaxRecords)
    );

    let relay = PeerId::random();
    let relay_result = network.process_kad_put_request(relay, self_record.clone());
    assert_eq!(network.swarm.behaviour().peer_manager.peer_to_bls(&owner), None);
    assert_eq!(network.swarm.behaviour().peer_manager.peer_to_bls(&relay), None);

    let owner_result = network.process_kad_put_request(owner, self_record.clone());
    assert_eq!(
        network.swarm.behaviour().peer_manager.peer_to_bls(&owner),
        Some(owner_bls),
        "an authenticated self-advertisement must confirm identity regardless of store capacity"
    );
    relay_result?;
    owner_result?;
    assert!(network.swarm.behaviour().peer_manager.auth_to_peer(owner_bls).is_none());
    let store = network.swarm.behaviour_mut().kademlia.store_mut();
    assert_eq!(store.records().count(), max_records);
    assert!(store.get(&self_record.key).is_none(), "confirmation must not bypass the store cap");
    Ok(())
}

/// Exercise relay, self-advertisement, and replay through the inbound handler with a signed record.
fn check_kad_self_advertisement_after_relay(timestamp_lag: u64) -> eyre::Result<()> {
    let TestTypes { peer1, mut peer2, _task_manager } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;
    // Model a legacy persisted row to keep the identity/freshness regression independent
    // of the new policy that refuses unrelated relayed records in production.
    let store = crate::kad::KadStore::new(
        MemDatabase::default(),
        *network.swarm.local_peer_id(),
        peer1.config.key_config(),
        NetworkType::Primary,
    );
    *network.swarm.behaviour_mut().kademlia.store_mut() = store;
    let owner = *peer2.network.swarm.local_peer_id();
    let owner_bls = peer2.config.key_config().primary_public_key();
    let relay = PeerId::random();
    let stored_record = peer2.network.get_peer_record();
    let observed = peer2.network.node_record.info.timestamp;
    let timestamp = RecordTimestamp::admit(observed, observed);

    // The network has no tracked committee. Replication can deliver this authentic record
    // before the owner's connection, but the relay cannot confirm either peer's identity.
    network.process_kad_put_request(relay, stored_record.clone())?;
    network.process_kad_put_request(relay, stored_record.clone())?;
    assert_eq!(network.swarm.behaviour().peer_manager.peer_to_bls(&owner), None);
    assert_eq!(network.swarm.behaviour().peer_manager.peer_to_bls(&relay), None);
    assert_eq!(
        network.record_freshness(&stored_record, timestamp, observed),
        RecordFreshness::Identical,
        "the relay must have populated the store"
    );

    // Sign the equal or older timestamp using the same domain as a primary node record.
    let chain_id = peer2.config.network_config().libp2p_config().chain_id;
    let mut info = peer2.network.node_record.info.clone();
    info.timestamp = info.timestamp.saturating_sub(timestamp_lag);
    let signing_bytes =
        encode(&(b"telcoin-network/node-record/v1".as_slice(), chain_id, 0u8, 0u16, &info));
    let signature = peer2.config.key_config().request_signature_direct(&signing_bytes);
    let network_signature = primary_cosignature(
        &peer2.network.network_keypair,
        chain_id,
        &peer2.config.key_config().primary_public_key(),
        &info,
    );
    peer2.network.node_record = NodeRecord { info, signature, network_signature };
    let self_record = peer2.network.get_peer_record();
    assert!(network.peer_record_valid(&self_record).is_some());
    let timestamp = RecordTimestamp::admit(peer2.network.node_record.info.timestamp, observed);
    assert_ne!(network.record_freshness(&self_record, timestamp, observed), RecordFreshness::Newer);

    network.process_kad_put_request(owner, self_record.clone())?;
    assert_eq!(
        network.swarm.behaviour().peer_manager.peer_to_bls(&owner),
        Some(owner_bls),
        "an authenticated self-advertisement must confirm identity regardless of store freshness"
    );

    // A repeat must retain identity, reputation, and the stored signed value.
    network.swarm.behaviour_mut().peer_manager.process_penalty(owner, Penalty::Mild);
    let score = network.swarm.behaviour().peer_manager.peer_score(&owner);
    assert!(score.is_some());
    network.process_kad_put_request(owner, self_record)?;
    assert_eq!(network.swarm.behaviour().peer_manager.peer_to_bls(&owner), Some(owner_bls));
    assert_eq!(network.swarm.behaviour().peer_manager.peer_score(&owner), score);
    assert!(network.swarm.behaviour().peer_manager.auth_to_peer(owner_bls).is_none());
    let stored = network
        .swarm
        .behaviour_mut()
        .kademlia
        .store_mut()
        .get(&stored_record.key)
        .ok_or_else(|| eyre!("the relayed record must remain stored"))?;
    assert_eq!(stored.key, stored_record.key);
    assert_eq!(stored.value, stored_record.value);
    assert_eq!(stored.publisher, stored_record.publisher);
    Ok(())
}

/// A newer signed record replaces a previously stored record for the same publisher.
#[tokio::test]
async fn test_newer_kad_record_replaced() -> eyre::Result<()> {
    let TestTypes { peer1, mut peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;
    let peer2_new_record = peer2.network.get_peer_record();
    // create valid peer2 record with old timestamp
    let chain_id = peer2.config.network_config().libp2p_config().chain_id;
    let domain = RecordDomain::new(chain_id, NetworkType::Primary);
    let mut peer2_info = peer2.network.node_record.info.clone();
    // timestamp in the past
    peer2_info.timestamp = now() - 10_000;
    // sign over the domain-scoped payload, mirroring the private NodeRecord::signing_bytes:
    // label + (chain_id, role=0 primary, worker_id=0) + info.
    let signing_bytes =
        encode(&(b"telcoin-network/node-record/v1".as_slice(), chain_id, 0u8, 0u16, &peer2_info));
    let signature = peer2.config.key_config().request_signature_direct(&signing_bytes);
    let network_signature = primary_cosignature(
        &peer2.network.network_keypair,
        chain_id,
        &peer2.config.key_config().primary_public_key(),
        &peer2_info,
    );
    let old_record = NodeRecord { info: peer2_info, signature, network_signature };
    // assert old record is valid
    let peer2_pubkey = peer2.config.key_config().primary_public_key();
    assert!(old_record.clone().verify(domain, &peer2_pubkey).is_some());
    // store with peer2 to generate old kad record
    peer2.network.node_record = old_record;
    let old_kad_record = peer2.network.get_peer_record();
    // the retention policy stores records only for retained owners, so pin peer2 as an
    // operator would
    network.swarm.behaviour_mut().kademlia.store_mut().pin_records([peer2_pubkey])?;
    // put old record in store
    network.swarm.behaviour_mut().kademlia.store_mut().put(old_kad_record.clone())?;
    // assert kad store is old
    let store_record = network
        .swarm
        .behaviour_mut()
        .kademlia
        .store_mut()
        .get(&peer2_new_record.key)
        .expect("peer2 record in local kad store");
    // Records carry an `Instant` `expires`, which loses precision across the
    // SystemTime <-> Instant round-trip in `KadRecord`. Compare the stable fields.
    assert_eq!(old_kad_record.key, store_record.key);
    assert_eq!(old_kad_record.value, store_record.value);
    assert_eq!(old_kad_record.publisher, store_record.publisher);

    // process new put request with newer record
    network
        .process_kad_put_request(*peer2.network.swarm.local_peer_id(), peer2_new_record.clone())?;
    // assert kad store is updated
    let store_record = network
        .swarm
        .behaviour_mut()
        .kademlia
        .store_mut()
        .get(&peer2_new_record.key)
        .expect("peer2 record in local kad store");
    assert_eq!(store_record.key, peer2_new_record.key);
    assert_eq!(store_record.value, peer2_new_record.value);
    assert_eq!(store_record.publisher, peer2_new_record.publisher);

    Ok(())
}

/// Register a connected source with no committee membership or operator allowlist exemption.
///
/// Driving the real swarm event ensures the source has a live score entry before the tests send
/// records. Merely generating a `PeerId` would let penalties disappear on an untracked peer.
fn register_untrusted_put_record_source(
    network: &mut ConsensusNetworkMemoryDB<TestWorkerRequest, TestWorkerResponse>,
) -> eyre::Result<PeerId> {
    use libp2p::{
        core::ConnectedPoint,
        swarm::{behaviour::ConnectionEstablished, ConnectionId, FromSwarm},
    };

    let source = PeerId::random();
    let address = create_multiaddr(None);
    let endpoint =
        ConnectedPoint::Listener { local_addr: address.clone(), send_back_addr: address.clone() };
    let connection_id = ConnectionId::new_unchecked(0);
    let manager = &mut network.swarm.behaviour_mut().peer_manager;
    manager.handle_established_inbound_connection(connection_id, source, &address, &address)?;
    manager.on_swarm_event(FromSwarm::ConnectionEstablished(ConnectionEstablished {
        peer_id: source,
        connection_id,
        endpoint: &endpoint,
        failed_addresses: &[],
        other_established: 0,
    }));
    assert_eq!(manager.peer_score(&source), Some(0.0), "the source must have a tracked score");
    assert!(!manager.peer_is_important(&source), "the source must not be exempt from penalties");
    assert!(!manager.peer_banned(&source), "the source must start unbanned");
    Ok(source)
}

/// Wiring regression (#1289): shedding never scores a tracked, non-exempt source, while crossing
/// the penalty threshold applies exactly one Severe penalty until the hard cutoff.
///
/// This fails if the `Shed` and `Flooding` arm bodies are transposed or scoring is removed from
/// `process_kad_put_request`, which classifier-only tests cannot observe.
#[tokio::test]
async fn test_kad_put_shed_is_unscored_and_flood_is_penalized() -> eyre::Result<()> {
    use crate::peers::{MAX_PUT_RECORDS_PER_WINDOW, PUT_RECORD_PENALTY_THRESHOLD};

    let TestTypes { peer1, peer2, _task_manager } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;
    let source = register_untrusted_put_record_source(&mut network)?;
    // Relay another node's valid signed record. The source remains an ordinary connected peer.
    let record = peer2.network.get_peer_record();
    assert_ne!(record.publisher, Some(source));
    // The retention policy stores a relayed record only for a retained owner. Pin the owner at
    // the store, so the source keeps its ordinary, non-exempt score.
    let owner_bls = peer2.config.key_config().primary_public_key();
    network.swarm.behaviour_mut().kademlia.store_mut().pin_records([owner_bls])?;

    (0..MAX_PUT_RECORDS_PER_WINDOW)
        .try_for_each(|_| network.process_kad_put_request(source, record.clone()))?;
    assert!(network.swarm.behaviour_mut().kademlia.store_mut().get(&record.key).is_some());
    assert_eq!(network.swarm.behaviour().peer_manager.peer_score(&source), Some(0.0));

    (MAX_PUT_RECORDS_PER_WINDOW..PUT_RECORD_PENALTY_THRESHOLD)
        .try_for_each(|_| network.process_kad_put_request(source, record.clone()))?;
    assert_eq!(
        network.swarm.behaviour().peer_manager.peer_score(&source),
        Some(0.0),
        "every shed message through the inclusive penalty threshold must be unscored"
    );
    assert!(!network.swarm.behaviour().peer_manager.peer_banned(&source));

    network.process_kad_put_request(source, record.clone())?;
    assert_eq!(
        network.swarm.behaviour().peer_manager.peer_score(&source),
        Some(-10.0),
        "the first flood message must apply one Severe penalty"
    );

    (0..10).try_for_each(|_| network.process_kad_put_request(source, record.clone()))?;
    assert_eq!(
        network.swarm.behaviour().peer_manager.peer_score(&source),
        Some(-10.0),
        "later shed messages below the hard cutoff must not apply another penalty"
    );
    assert!(!network.swarm.behaviour().peer_manager.peer_banned(&source));
    Ok(())
}

/// A trusted hub's excess Kademlia work is shed while its retention and score remain intact.
#[tokio::test]
async fn test_trusted_kad_flood_remains_bounded_and_protocol_bannable() -> eyre::Result<()> {
    use crate::peers::PUT_RECORD_DISCONNECT_THRESHOLD;
    let TestTypes { peer1, peer2, _task_manager } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;
    let record = peer2.network.get_peer_record();
    let source = record.publisher.ok_or_else(|| eyre::eyre!("fixture record has no publisher"))?;
    // The direct PUT fixture models a connected sender whose record has a retention owner.
    network
        .swarm
        .behaviour_mut()
        .kademlia
        .store_mut()
        .retain_connected(source, record.key.clone())?;
    let (reply, _ack) = tokio::sync::oneshot::channel();
    network.swarm.behaviour_mut().peer_manager.add_trusted_peer_and_dial(
        peer2.config.key_config().primary_public_key(),
        NetworkInfo {
            pubkey: peer2.config.key_config().primary_network_public_key(),
            multiaddrs: vec![create_multiaddr(None)],
            timestamp: now(),
            rpc: None,
        },
        reply,
    );
    let before = network.swarm.behaviour().peer_manager.peer_score(&source);
    assert!(before.is_some());
    (0..=PUT_RECORD_DISCONNECT_THRESHOLD)
        .try_for_each(|_| network.process_kad_put_request(source, record.clone()))?;
    // A different record arrives after the finite work allowance has been exhausted.
    let excess = network.get_peer_record();
    assert_ne!(excess.key, record.key);
    network.swarm.behaviour_mut().kademlia.store_mut().remove(&excess.key);
    network.process_kad_put_request(source, excess.clone())?;
    let store = network.swarm.behaviour_mut().kademlia.store_mut();
    assert!(store.get(&record.key).is_some());
    assert!(store.get(&excess.key).is_none(), "trusted peers cannot bypass the write budget");
    assert_eq!(network.swarm.behaviour().peer_manager.peer_score(&source), before);
    assert!(network.swarm.behaviour().peer_manager.peer_is_important(&source));
    // Another message class has its own finite allowance, unaffected by put-record overload.
    assert!(!network.swarm.behaviour_mut().peer_manager.add_provider_rate_limited(source));
    network.swarm.behaviour_mut().peer_manager.process_penalty(source, Penalty::Fatal);
    assert!(network.swarm.behaviour().peer_manager.peer_banned(&source));
    Ok(())
}

/// The inclusive hard cutoff still sheds after one Severe penalty. Its next message scores again
/// and drives the connected, non-exempt source through the real disconnect and temporary-ban path.
#[tokio::test]
async fn test_kad_put_hard_cutoff_disconnects_flooding_source() -> eyre::Result<()> {
    use crate::peers::PUT_RECORD_DISCONNECT_THRESHOLD;
    use libp2p::swarm::ToSwarm;
    use std::task::{Context, Poll, Waker};

    let TestTypes { peer1, peer2, _task_manager } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;
    let source = register_untrusted_put_record_source(&mut network)?;
    let record = peer2.network.get_peer_record();

    (0..PUT_RECORD_DISCONNECT_THRESHOLD)
        .try_for_each(|_| network.process_kad_put_request(source, record.clone()))?;
    assert_eq!(
        network.swarm.behaviour().peer_manager.peer_score(&source),
        Some(-10.0),
        "the exact hard cutoff must retain the once-per-window penalty"
    );
    assert!(!network.swarm.behaviour().peer_manager.peer_banned(&source));

    network.process_kad_put_request(source, record)?;
    assert_eq!(
        network.swarm.behaviour().peer_manager.peer_score(&source),
        Some(-20.0),
        "the first message above the hard cutoff must apply another Severe penalty"
    );
    let manager = &mut network.swarm.behaviour_mut().peer_manager;
    assert!(manager.peer_banned(&source), "the flood must block immediate reconnection");

    // The manager has a connection event followed by the disconnect request. Poll a bounded
    // number of queued events without running the swarm or relying on wall-clock delays.
    let mut context = Context::from_waker(Waker::noop());
    assert!(
        (0..8).any(|_| matches!(
            manager.poll(&mut context),
            Poll::Ready(ToSwarm::GenerateEvent(PeerEvent::DisconnectPeer(peer))) if peer == source
        )),
        "the hard cutoff must emit a disconnect request for the flooding source"
    );
    Ok(())
}

/// A validator that advertises an [`RpcInfo`] on its worker [`NodeRecord`] is
/// discoverable from a new node that joins the network and runs
/// `find_authorities`. The new node's `get_all_validator_rpcs` exposes exactly
/// the advertised entry, and lookups for non-advertising validators return
/// `None`.
#[tokio::test]
async fn test_advertise_rpc_via_kad() -> eyre::Result<()> {
    use crate::types::RpcInfo;

    let num_network_peers = 5;

    // Set up multiple peers with the default config
    let (mut target_peer, mut committee, _) =
        create_test_peers::<TestWorkerRequest, TestWorkerResponse>(
            NonZeroUsize::new(num_network_peers).unwrap(),
            None,
        );

    // inject an RPC descriptor into target peer's signed node record before spawn —
    // simulates a validator that configured an `rpc` endpoint.
    let rpc = RpcInfo {
        http: "https://node1.example:8545/".parse().expect("http url"),
        ws: Some("wss://node1.example:8546/".parse().expect("ws url")),
    };
    let mut target_network = target_peer.network.take().expect("target network is some");
    let mut target_info = target_network.node_record.info.clone();
    target_info.rpc = Some(rpc.clone());
    let chain_id = target_peer.config.network_config().libp2p_config().chain_id;
    let target_signing_bytes =
        encode(&(b"telcoin-network/node-record/v1".as_slice(), chain_id, 0u8, 0u16, &target_info));
    let target_signature =
        target_peer.config.key_config().request_signature_direct(&target_signing_bytes);
    let target_network_signature = primary_cosignature(
        &target_network.network_keypair,
        chain_id,
        &target_peer.config.key_config().primary_public_key(),
        &target_info,
    );
    target_network.node_record = NodeRecord {
        info: target_info,
        signature: target_signature,
        network_signature: target_network_signature,
    };

    let target_peer_bls = target_peer.config.key_config().primary_public_key();
    let target_peer_net = target_peer.config.primary_networkkey();
    let target_peer_addr = target_peer.config.primary_address();
    let id = target_peer.config.authority().as_ref().expect("authority").id();
    tokio::spawn(async move {
        let res = target_network.run().await;
        debug!(target: "network", ?id, ?res, "network shutdown");
    });
    target_peer.network_handle.start_listening(target_peer_addr.clone()).await?;

    // spawn the rest of the committee, connect each to target
    for peer in committee.iter_mut() {
        let peer_network = peer.network.take().expect("peer network is some");
        let id = peer.config.authority().as_ref().expect("authority").id();
        tokio::spawn(async move {
            let res = peer_network.run().await;
            debug!(target: "network", ?id, ?res, "network shutdown");
        });
        peer.network_handle.start_listening(peer.config.primary_address()).await?;
        peer.network_handle
            .add_trusted_peer_and_dial(
                target_peer_bls,
                target_peer_net.clone(),
                target_peer_addr.clone(),
            )
            .await?;
        let peer_handle = &peer.network_handle;
        wait_until(Duration::from_secs(5), "peer connects to target", move || async move {
            Ok(peer_handle.connected_peers().await?.contains(&target_peer_bls))
        })
        .await?;
    }

    // wait until target counts every committee peer
    let target_handle = &target_peer.network_handle;
    wait_until(Duration::from_secs(3), "target counts every committee peer", move || async move {
        Ok(target_handle.connected_peer_ids().await?.len() == num_network_peers - 1)
    })
    .await?;

    // spawn the 6th non-validator peer
    let TestTypes { peer1, .. } = create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let NetworkPeer { config: nvv_config, network_handle: nvv, network, .. } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("nvv network run failed!");
    });
    nvv.start_listening(nvv_config.primary_address()).await?;
    // seed the nvv's committee (target + the rest) BEFORE it connects so target's rpc-bearing
    // record is retained the moment it arrives via kad; the committee gate added in #827 drops
    // records for non-committee keys, and a late seed misses the record's first delivery. an nvv
    // following the chain learns the committee from epoch state.
    let committee_keys = std::iter::once(target_peer_bls)
        .chain(committee.iter().map(|p| p.config.key_config().primary_public_key()))
        .collect();
    nvv.update_committees(Default::default(), committee_keys, Default::default()).await?;
    nvv.add_trusted_peer_and_dial(
        target_peer_bls,
        target_peer_net.clone(),
        target_peer_addr.clone(),
    )
    .await?;
    let nvv_handle = &nvv;
    wait_until(Duration::from_secs(3), "nvv connects to target", move || async move {
        Ok(nvv_handle.connected_peers().await?.contains(&target_peer_bls))
    })
    .await?;

    // ask the network to locate every committee member via kad
    let authorities: Vec<BlsPublicKey> =
        committee.iter().map(|p| p.config.key_config().primary_public_key()).collect();
    nvv.find_authorities(authorities.clone()).await?;

    // wait until nvv dials every committee peer that kad found and resolves target's rpc; the
    // records of the other peers must be in place before the asserts check that they carry none
    let committee_ids: Vec<PeerId> = committee
        .iter()
        .map(|p| p.config.config().node_info.primary_network_key().clone().into())
        .collect();
    let committee_ids = &committee_ids;
    let target_rpc = &rpc;
    wait_until(
        Duration::from_secs(15),
        "nvv connects to every committee peer and resolves target rpc",
        move || async move {
            let target_rpc_known =
                nvv_handle.get_validator_rpc(target_peer_bls).await?.as_ref() == Some(target_rpc);
            nvv_handle
                .connected_peer_ids()
                .await
                .map(|connected| {
                    target_rpc_known && committee_ids.iter().all(|id| connected.contains(id))
                })
                .map_err(eyre::Report::from)
        },
    )
    .await?;

    // snapshot the advertised RPCs known on the NVV; only the target advertised
    let mut all = nvv.get_all_validator_rpcs().await?;
    all.sort_by_key(|(bls, _)| *bls);
    assert_eq!(all.len(), 1, "exactly one advertised rpc expected; got {all:?}");
    let (key, advertised) = &all[0];
    assert_eq!(*key, target_peer_bls);
    assert_eq!(*advertised, rpc);

    // direct lookup for the advertising peer matches
    assert_eq!(nvv.get_validator_rpc(target_peer_bls).await?, Some(rpc));
    // and a non-advertising peer returns None
    let other_bls = committee[0].config.key_config().primary_public_key();
    assert_eq!(nvv.get_validator_rpc(other_bls).await?, None);

    Ok(())
}

/// The late-joiner ordering of [`test_advertise_rpc_via_kad`]: the nvv pins the target as a
/// bootstrap-style stub and connects FIRST, so target's one-shot rpc-bearing record push
/// lands while the nvv's committee set is still empty, and only THEN is the committee seeded.
///
/// This is what a node joining a running network with a cold datadir actually sees in
/// production: `AddBootstrapPeers` pins a stub for every validator, each validator pushes its
/// record on first connect, and the worker swarm's committee slots are seeded afterwards from
/// epoch state. The sibling test seeds the committee before connecting and so never exercises
/// this window. The pushed record must be admitted for the pinned key while the committee set
/// is still empty (checked before the seed — otherwise the stub re-discovery that follows
/// `update_committees` would recover the record from the nvv's own kad store and mask a
/// regression of that admission), and the advertised rpc must remain resolvable after the
/// committee is seeded.
#[tokio::test]
async fn test_advertise_rpc_via_kad_late_committee_seed() -> eyre::Result<()> {
    use crate::types::RpcInfo;

    let num_network_peers = 5;

    // Set up multiple peers with the default config
    let (mut target_peer, mut committee, _) =
        create_test_peers::<TestWorkerRequest, TestWorkerResponse>(
            NonZeroUsize::new(num_network_peers).unwrap(),
            None,
        );

    // inject an RPC descriptor into target peer's signed node record before spawn —
    // simulates a validator that configured an `rpc` endpoint.
    let rpc = RpcInfo {
        http: "https://node1.example:8545/".parse().expect("http url"),
        ws: Some("wss://node1.example:8546/".parse().expect("ws url")),
    };
    let mut target_network = target_peer.network.take().expect("target network is some");
    let mut target_info = target_network.node_record.info.clone();
    target_info.rpc = Some(rpc.clone());
    let chain_id = target_peer.config.network_config().libp2p_config().chain_id;
    let target_signing_bytes =
        encode(&(b"telcoin-network/node-record/v1".as_slice(), chain_id, 0u8, 0u16, &target_info));
    let target_signature =
        target_peer.config.key_config().request_signature_direct(&target_signing_bytes);
    let target_network_signature = primary_cosignature(
        &target_network.network_keypair,
        chain_id,
        &target_peer.config.key_config().primary_public_key(),
        &target_info,
    );
    target_network.node_record = NodeRecord {
        info: target_info,
        signature: target_signature,
        network_signature: target_network_signature,
    };

    let target_peer_bls = target_peer.config.key_config().primary_public_key();
    let target_peer_net = target_peer.config.primary_networkkey();
    let target_peer_addr = target_peer.config.primary_address();
    let id = target_peer.config.authority().as_ref().expect("authority").id();
    tokio::spawn(async move {
        let res = target_network.run().await;
        debug!(target: "network", ?id, ?res, "network shutdown");
    });
    target_peer.network_handle.start_listening(target_peer_addr.clone()).await?;

    // spawn the rest of the committee, connect each to target
    for peer in committee.iter_mut() {
        let peer_network = peer.network.take().expect("peer network is some");
        let id = peer.config.authority().as_ref().expect("authority").id();
        tokio::spawn(async move {
            let res = peer_network.run().await;
            debug!(target: "network", ?id, ?res, "network shutdown");
        });
        peer.network_handle.start_listening(peer.config.primary_address()).await?;
        peer.network_handle
            .add_trusted_peer_and_dial(
                target_peer_bls,
                target_peer_net.clone(),
                target_peer_addr.clone(),
            )
            .await?;
        let peer_handle = &peer.network_handle;
        wait_until(Duration::from_secs(5), "peer connects to target", move || async move {
            Ok(peer_handle.connected_peers().await?.contains(&target_peer_bls))
        })
        .await?;
    }

    // wait until target counts every committee peer
    let target_handle = &target_peer.network_handle;
    wait_until(Duration::from_secs(3), "target counts every committee peer", move || async move {
        Ok(target_handle.connected_peer_ids().await?.len() == num_network_peers - 1)
    })
    .await?;

    // spawn the 6th non-validator peer
    let TestTypes { peer1, .. } = create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let NetworkPeer { config: nvv_config, network_handle: nvv, network, .. } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("nvv network run failed!");
    });
    nvv.start_listening(nvv_config.primary_address()).await?;

    // pin target as an operator stub and connect BEFORE the committee is seeded: this is the
    // bootstrap-stub path (`add_trusted_peer_and_dial` pins and inserts a config stub, exactly
    // like `AddBootstrapPeers`), and target's record push arrives on this first connection
    nvv.add_trusted_peer_and_dial(
        target_peer_bls,
        target_peer_net.clone(),
        target_peer_addr.clone(),
    )
    .await?;
    let nvv_handle = &nvv;
    wait_until(Duration::from_secs(5), "nvv connects to target", move || async move {
        Ok(nvv_handle.connected_peers().await?.contains(&target_peer_bls))
    })
    .await?;
    // wait until target's self-advertised push lands while the nvv's committee set is still empty
    let target_rpc = &rpc;
    wait_until(Duration::from_secs(3), "nvv caches target's pushed rpc", move || async move {
        Ok(nvv_handle.get_validator_rpc(target_peer_bls).await?.as_ref() == Some(target_rpc))
    })
    .await?;
    // the push must be admitted for the pinned key NOW, while no committee slot is seeded;
    // without this check the stub re-discovery after `update_committees` recovers the record
    // from the nvv's own kad store and masks a regression of the pinned-key admission
    assert_eq!(
        nvv.get_validator_rpc(target_peer_bls).await?,
        Some(rpc.clone()),
        "pushed record must be cached for the pinned key before the committee is seeded"
    );

    // only now does the nvv learn the committee from epoch state
    let committee_keys = std::iter::once(target_peer_bls)
        .chain(committee.iter().map(|p| p.config.key_config().primary_public_key()))
        .collect();
    nvv.update_committees(Default::default(), committee_keys, Default::default()).await?;

    // ask the network to locate every committee member via kad
    let authorities: Vec<BlsPublicKey> =
        committee.iter().map(|p| p.config.key_config().primary_public_key()).collect();
    nvv.find_authorities(authorities.clone()).await?;

    // wait until nvv dials every committee peer that kad found and resolves target's rpc; the
    // records of the other peers must be in place before the asserts check that they carry none
    let committee_ids: Vec<PeerId> = committee
        .iter()
        .map(|p| p.config.config().node_info.primary_network_key().clone().into())
        .collect();
    let committee_ids = &committee_ids;
    let target_rpc = &rpc;
    wait_until(
        Duration::from_secs(15),
        "nvv connects to every committee peer and resolves target rpc",
        move || async move {
            let target_rpc_known =
                nvv_handle.get_validator_rpc(target_peer_bls).await?.as_ref() == Some(target_rpc);
            nvv_handle
                .connected_peer_ids()
                .await
                .map(|connected| {
                    target_rpc_known && committee_ids.iter().all(|id| connected.contains(id))
                })
                .map_err(eyre::Report::from)
        },
    )
    .await?;

    // snapshot the advertised RPCs known on the NVV; only the target advertised
    let mut all = nvv.get_all_validator_rpcs().await?;
    all.sort_by_key(|(bls, _)| *bls);
    assert_eq!(all.len(), 1, "exactly one advertised rpc expected; got {all:?}");
    let (key, advertised) = &all[0];
    assert_eq!(*key, target_peer_bls);
    assert_eq!(*advertised, rpc);

    // direct lookup for the advertising peer matches
    assert_eq!(nvv.get_validator_rpc(target_peer_bls).await?, Some(rpc));
    // and a non-advertising peer returns None
    let other_bls = committee[0].config.key_config().primary_public_key();
    assert_eq!(nvv.get_validator_rpc(other_bls).await?, None);

    Ok(())
}

/// An operator can set `rpc` on a bootstrap peer entry (YAML/CLI, deserialized as a full
/// [`P2pNode`]). The `AddBootstrapPeers` handler must carry that endpoint into the peer
/// manager's stub instead of dropping it, so a node can forward transactions to the
/// configured endpoint before the peer's own record is ever learned.
#[tokio::test]
async fn test_bootstrap_peer_config_rpc_is_retained() -> eyre::Result<()> {
    use crate::types::RpcInfo;
    use std::collections::BTreeMap;
    use tn_types::P2pNode;

    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let NetworkPeer { config: config_1, network_handle: peer1, network, .. } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });
    peer1.start_listening(config_1.primary_address()).await?;

    // peer2 is only a bootstrap entry here; its network is never started
    let bootstrap_bls = peer2.config.key_config().primary_public_key();
    let rpc = RpcInfo {
        http: "https://bootstrap.example:8545/".parse().expect("http url"),
        ws: Some("wss://bootstrap.example:8546/".parse().expect("ws url")),
    };
    let bootstrap = P2pNode {
        network_address: peer2.config.primary_address(),
        network_key: peer2.config.primary_networkkey(),
        rpc: Some(rpc.clone()),
    };
    peer1.add_bootstrap_peers(BTreeMap::from([(bootstrap_bls, bootstrap)])).await?;

    // the configured endpoint resolves directly from the stub ...
    assert_eq!(peer1.get_validator_rpc(bootstrap_bls).await?, Some(rpc.clone()));

    // ... and is reported for the peer once it sits in the current committee
    peer1.update_committees(Default::default(), [bootstrap_bls].into(), Default::default()).await?;
    assert_eq!(peer1.get_all_validator_rpcs().await?, vec![(bootstrap_bls, rpc)]);

    Ok(())
}

/// A pre-upgrade kad record (no `rpc` field) is signed over the legacy,
/// un-domained encoding. After the domain-binding fix (GHSA-cc64-wfq5-56ph) that
/// signature no longer verifies against this node's `(chain, role)` domain, so
/// the record is rejected on ingest and is neither stored nor promoted into
/// `known_peers`.
#[tokio::test]
async fn test_pre_upgrade_record_rejected() -> eyre::Result<()> {
    use libp2p::kad;
    use serde::{Deserialize, Serialize};
    use tn_types::{BlsSignature, Multiaddr, NetworkPublicKey, TimestampSec};

    /// Pre-upgrade NetworkInfo shape (no `rpc` field). Field order MUST mirror
    /// the historical layout so encoded bytes match what an old peer would
    /// have written to disk.
    #[derive(Serialize, Deserialize, Debug, Clone)]
    struct OldNetworkInfo {
        pubkey: NetworkPublicKey,
        multiaddrs: Vec<Multiaddr>,
        timestamp: TimestampSec,
    }

    /// Pre-upgrade NodeRecord shape.
    #[derive(Serialize, Deserialize, Debug, Clone)]
    struct OldNodeRecord {
        info: OldNetworkInfo,
        signature: BlsSignature,
    }

    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;
    let owner_bls = peer2.config.key_config().primary_public_key();
    let owner_peer_id = *peer2.network.swarm.local_peer_id();

    // build a valid pre-upgrade record signed with peer2's BLS key
    let old_info = OldNetworkInfo {
        pubkey: peer2.config.key_config().primary_network_public_key(),
        multiaddrs: vec![peer2.config.primary_address()],
        timestamp: now(),
    };
    let signature = peer2.config.key_config().request_signature_direct(&encode(&old_info));
    let old_record = OldNodeRecord { info: old_info, signature };

    let kad_record = kad::Record {
        key: kad::RecordKey::new(&owner_bls),
        value: encode(&old_record),
        publisher: Some(owner_peer_id),
        expires: None,
    };

    // A pre-upgrade record is signed over the legacy, un-domained encoding, so it no
    // longer verifies against this node's (chain, role) domain and is rejected on
    // ingest (GHSA-cc64-wfq5-56ph).
    assert!(
        network.peer_record_valid(&kad_record).is_none(),
        "pre-upgrade record must be rejected: its signature does not cover the (chain, role) domain"
    );

    // owner is a committee member, so the committee gate (#827) would retain a valid
    // record; the rejection is purely the domain-signature gate, which runs first.
    network.swarm.behaviour_mut().peer_manager.update_committees(
        Default::default(),
        std::iter::once(owner_bls).collect(),
        Default::default(),
    );

    // an inbound put request for the legacy record is dropped: neither stored nor
    // promoted into `known_peers`.
    network.process_kad_put_request(owner_peer_id, kad_record.clone())?;
    assert!(network.swarm.behaviour_mut().kademlia.store_mut().get(&kad_record.key).is_none());
    assert!(network.swarm.behaviour().peer_manager.auth_to_peer(owner_bls).is_none());

    Ok(())
}

/// Regression (GHSA-j24g-gqj4-9vj8): an inbound `PUT_VALUE` with `publisher =
/// None` and a `key` equal to the node's own discovery-record key must NOT
/// delete the node's own record from the local store.
///
/// `publisher = None` short-circuits to the reject path before any signature
/// check, and the pre-fix reject path called `remove_record(&record.key)` with
/// the sender-supplied key. Because the node's own record is the only
/// locally-published record, that call deleted it, and since we only re-provide
/// our record at startup, the deletion persisted until restart. The reject path
/// must perform no store mutation keyed on attacker-supplied input.
#[tokio::test]
async fn test_publisherless_put_cannot_delete_own_record() -> eyre::Result<()> {
    use libp2p::kad;

    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;

    // Seed our own discovery record into the local store with the same record
    // `provide_our_data` publishes at startup: keyed on our BLS public key with
    // `publisher = Some(local_peer_id)`, the only record `remove_record` can touch.
    let own_record = network.get_peer_record();
    network.swarm.behaviour_mut().kademlia.store_mut().put(own_record.clone())?;
    assert!(
        network.swarm.behaviour_mut().kademlia.store_mut().get(&own_record.key).is_some(),
        "own discovery record present before the attack",
    );

    // An arbitrary connected peer sends a PUT keyed on our own record key with no
    // publisher. No signature and no committee membership are required.
    let attacker = *peer2.network.swarm.local_peer_id();
    let malicious = kad::Record {
        key: own_record.key.clone(),
        value: vec![0xde, 0xad, 0xbe, 0xef],
        publisher: None,
        expires: None,
    };
    network.process_kad_put_request(attacker, malicious)?;

    // The node's own authoritative record must survive intact: it is only
    // re-provided at startup, so a deletion here would persist until restart.
    // Assert it is still present AND unchanged, covering both the "delete" and
    // "mutate" halves of the advisory's acceptance criterion. (Compare the stable
    // fields; `expires` loses precision across the store's SystemTime<->Instant
    // round-trip, as noted in `test_newer_kad_record_replaced`.)
    let survived = network.swarm.behaviour_mut().kademlia.store_mut().get(&own_record.key).expect(
        "own discovery record must survive a publisher=None reject-path put (GHSA-j24g-gqj4-9vj8)",
    );
    assert_eq!(survived.key, own_record.key);
    assert_eq!(survived.value, own_record.value);
    assert_eq!(survived.publisher, own_record.publisher);

    Ok(())
}

/// Whether one snapshot of `snapshotter` holds every primary-network counter in `expected`
/// at its value.
fn primary_counters_eq(
    snapshotter: &metrics_util::debugging::Snapshotter,
    expected: &[(&str, u64)],
) -> bool {
    use metrics_util::debugging::DebugValue;

    let snapshot = snapshotter.snapshot().into_vec();
    expected.iter().all(|(name, count)| {
        snapshot.iter().any(|(key, _, _, value)| {
            key.key().name() == *name
                && key
                    .key()
                    .labels()
                    .any(|label| label.key() == "network" && label.value() == "primary")
                && matches!(value, DebugValue::Counter(seen) if seen == count)
        })
    })
}

/// Inbound `AddProvider` checks the provider's ban status first, at parity with the
/// `PutRecord` path (issue #1001). The store keeps only the local self-provide (issue
/// #1720), so no remote record is stored, and the remote-drop counter shows how far a
/// record got.
///
/// A record from an un-banned provider passes the ban filter, is dropped as a remote
/// record and is counted. A record from a banned provider is dropped by the ban filter
/// first and is not counted. Deleting the ban filter in `process_kad_add_provider` lets
/// the banned record reach the remote drop, so the counter reads 2 and the test fails.
#[tokio::test]
async fn test_add_provider_rejects_banned_provider() {
    use libp2p::kad;
    use metrics_util::debugging::DebuggingRecorder;

    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
        let TestTypes { peer1, .. } = create_test_types::<TestWorkerRequest, TestWorkerResponse>();
        let mut network = peer1.network;

        // An un-banned remote provider: its record is dropped before storage and counted.
        // libp2p guarantees `provider == source`, so the provider id is authenticated;
        // this test drives the handler directly.
        let honest = PeerId::random();
        let honest_record = kad::ProviderRecord {
            key: kad::RecordKey::new(&[0_u8; BlsPublicKey::COMPRESSED_BYTES]),
            provider: honest,
            expires: None,
            addresses: vec![],
        };
        assert!(!network.swarm.behaviour().peer_manager.peer_banned(&honest));
        network.process_kad_add_provider(Some(honest_record.clone()));
        assert!(
            network
                .swarm
                .behaviour_mut()
                .kademlia
                .store_mut()
                .providers(&honest_record.key)
                .is_empty(),
            "remote provider record is not stored (issue #1720)",
        );

        // A banned provider: register a default record then apply a Fatal penalty,
        // which crosses the ban threshold on the first hit.
        let attacker = PeerId::random();
        network.swarm.behaviour_mut().peer_manager.disconnect_peer(attacker, false);
        network.swarm.behaviour_mut().peer_manager.process_penalty(attacker, Penalty::Fatal);
        assert!(
            network.swarm.behaviour().peer_manager.peer_banned(&attacker),
            "attacker provider is banned",
        );

        // Its `AddProvider` is dropped by the ban filter: nothing lands in the store.
        let attacker_record = kad::ProviderRecord {
            key: kad::RecordKey::new(&[1_u8; BlsPublicKey::COMPRESSED_BYTES]),
            provider: attacker,
            expires: None,
            addresses: vec![],
        };
        network.process_kad_add_provider(Some(attacker_record.clone()));
        assert!(
            network
                .swarm
                .behaviour_mut()
                .kademlia
                .store_mut()
                .providers(&attacker_record.key)
                .is_empty(),
            "banned provider record is not stored (issue #1001)",
        );
    });

    assert!(
        primary_counters_eq(&snapshotter, &[("tn_network.add_provider_remote_dropped_total", 1)]),
        "only the un-banned record reaches the remote-provider drop",
    );
}

/// The sixth provider announcement from one peer is rate limited before storage and
/// counted once. The first five pass the rate limit and are then dropped as remote
/// records (issue #1720), so none of the six is stored and the sixth is not counted as a
/// remote drop.
///
/// Distinct keys make an accidental write observable even though repeated announcements
/// for the same key would replace the existing provider.
#[tokio::test]
async fn test_add_provider_rate_limit_counts_drops_before_storage() {
    use metrics_util::debugging::DebuggingRecorder;

    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
        let TestTypes { peer1, .. } = create_test_types::<TestWorkerRequest, TestWorkerResponse>();
        let mut network = peer1.network;
        let provider = PeerId::random();

        (0_u8..5).for_each(|key| {
            let record = kad::ProviderRecord {
                key: kad::RecordKey::new(&[key; BlsPublicKey::COMPRESSED_BYTES]),
                provider,
                expires: None,
                addresses: vec![],
            };
            network.process_kad_add_provider(Some(record.clone()));
            assert!(network
                .swarm
                .behaviour_mut()
                .kademlia
                .store_mut()
                .providers(&record.key)
                .is_empty());
        });

        let rejected = kad::ProviderRecord {
            key: kad::RecordKey::new(&[0xff_u8; BlsPublicKey::COMPRESSED_BYTES]),
            provider,
            expires: None,
            addresses: vec![],
        };
        network.process_kad_add_provider(Some(rejected.clone()));
        assert!(network
            .swarm
            .behaviour_mut()
            .kademlia
            .store_mut()
            .providers(&rejected.key)
            .is_empty());
    });

    assert!(primary_counters_eq(
        &snapshotter,
        &[
            ("tn_network.add_provider_remote_dropped_total", 5),
            ("tn_network.add_provider_rate_limited_total", 1),
        ],
    ));
}

/// Inbound `AddProvider` from a remote provider is dropped before storage and counted, with
/// no penalty (issue #1720). Providing a key breaks no protocol rule, so the drop must not
/// score the source. The local self-provide still reaches the store.
#[tokio::test]
async fn test_add_provider_drops_remote_provider_without_penalty() -> eyre::Result<()> {
    use metrics_util::debugging::DebuggingRecorder;

    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || -> eyre::Result<()> {
        let TestTypes { peer1, .. } = create_test_types::<TestWorkerRequest, TestWorkerResponse>();
        let mut network = peer1.network;
        let source = register_untrusted_put_record_source(&mut network)?;

        let remote = kad::ProviderRecord {
            key: kad::RecordKey::new(&[0_u8; BlsPublicKey::COMPRESSED_BYTES]),
            provider: source,
            expires: None,
            addresses: vec![],
        };
        network.process_kad_add_provider(Some(remote.clone()));
        assert!(
            network.swarm.behaviour_mut().kademlia.store_mut().providers(&remote.key).is_empty(),
            "remote provider record is not stored",
        );
        assert_eq!(
            network.swarm.behaviour().peer_manager.peer_score(&source),
            Some(0.0),
            "the drop must not penalize the source",
        );
        assert!(
            !network.swarm.behaviour().peer_manager.peer_banned(&source),
            "the drop must not ban the source",
        );

        let local = kad::ProviderRecord {
            key: kad::RecordKey::new(&[1_u8; BlsPublicKey::COMPRESSED_BYTES]),
            provider: *network.swarm.local_peer_id(),
            expires: None,
            addresses: vec![],
        };
        network.process_kad_add_provider(Some(local.clone()));
        assert_eq!(
            network.swarm.behaviour_mut().kademlia.store_mut().providers(&local.key).len(),
            1,
            "the local self-provide is stored",
        );
        Ok(())
    })?;

    assert!(
        primary_counters_eq(&snapshotter, &[("tn_network.add_provider_remote_dropped_total", 1)]),
        "the remote drop is counted once",
    );
    Ok(())
}

/// A cached URL is insufficient: coverage needs a live, matching verified record.
#[tokio::test]
async fn committee_convergence_excludes_stale_records() -> eyre::Result<()> {
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;
    let owner = peer2.config.key_config().primary_public_key();
    let publisher = *peer2.network.swarm.local_peer_id();
    let keys = peer2.config.key_config();
    let rpc = RpcInfo { http: "https://validator.example.com:8545/".parse()?, ws: None };
    let record = NodeRecord::build(
        RecordDomain::new(
            peer2.config.network_config().libp2p_config().chain_id,
            NetworkType::Primary,
        ),
        &keys.primary_public_key(),
        keys.primary_network_keypair(),
        peer2.config.primary_address(),
        Some(rpc),
        |data| keys.request_signature_direct(data),
    )?;
    network.process_command(NetworkCommand::UpdateCommittees {
        previous: HashSet::new(),
        current: HashSet::from([owner]),
        next: HashSet::new(),
    })?;
    network.swarm.behaviour_mut().peer_manager.add_restored_peer(owner, record.info.clone());
    assert_eq!(network.committee_rpc_snapshot().members(), &HashSet::from([owner]));
    assert!(network.committee_rpc_snapshot().rpcs().is_empty());
    let kad_record = kad::Record {
        key: node_record_key(&owner),
        value: encode(&record),
        publisher: Some(publisher),
        expires: None,
    };
    network.process_kad_put_request(publisher, kad_record.clone())?;
    assert_eq!(network.committee_rpc_snapshot().rpcs().len(), 1);
    network
        .swarm
        .behaviour_mut()
        .kademlia
        .store_mut()
        .put(kad::Record { expires: Some(std::time::Instant::now()), ..kad_record })?;
    assert!(network.swarm.behaviour().peer_manager.get_rpc(&owner).is_some());
    assert!(network.committee_rpc_snapshot().rpcs().is_empty());
    Ok(())
}

/// A signed record advertising an RPC endpoint with a well-formed URL but the
/// wrong scheme is accepted (the signature is authentic) and promoted with the
/// malformed endpoint stripped, without penalizing the sender.
#[tokio::test]
async fn test_malformed_rpc_scheme_stripped_on_promotion() -> eyre::Result<()> {
    use libp2p::kad;

    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;
    let owner_bls = peer2.config.key_config().primary_public_key();
    let owner_peer_id = *peer2.network.swarm.local_peer_id();

    // parseable url with a scheme RpcInfo::validate rejects
    let rpc = RpcInfo { http: "ftp://validator.example.com:8545/".parse()?, ws: None };
    let key_config = peer2.config.key_config();
    let node_record = NodeRecord::build(
        RecordDomain::new(
            peer2.config.network_config().libp2p_config().chain_id,
            NetworkType::Primary,
        ),
        &key_config.primary_public_key(),
        key_config.primary_network_keypair(),
        peer2.config.primary_address(),
        Some(rpc),
        |data| key_config.request_signature_direct(data),
    )?;

    let kad_record = kad::Record {
        key: kad::RecordKey::new(&owner_bls),
        value: encode(&node_record),
        publisher: Some(owner_peer_id),
        expires: None,
    };

    // owner is a committee member so the gated discovery path (#827) retains its record;
    // production applies committee membership from epoch state before processing records.
    // The command also updates the store's committee retention, as production does.
    network.process_command(NetworkCommand::UpdateCommittees {
        previous: HashSet::new(),
        current: HashSet::from([owner_bls]),
        next: HashSet::new(),
    })?;

    network.process_kad_put_request(owner_peer_id, kad_record.clone())?;

    // the record was stored — the signature is authentic
    assert!(network.swarm.behaviour_mut().kademlia.store_mut().get(&kad_record.key).is_some());

    // promoted into known_peers with multiaddrs intact but the rpc stripped
    let (peer_id, multiaddrs) = network
        .swarm
        .behaviour()
        .peer_manager
        .auth_to_peer(owner_bls)
        .expect("record promoted into known_peers");
    assert_eq!(peer_id, owner_peer_id);
    assert_eq!(multiaddrs, vec![peer2.config.primary_address()]);
    assert!(network.swarm.behaviour().peer_manager.get_rpc(&owner_bls).is_none());
    assert!(network.swarm.behaviour_mut().peer_manager.current_committee_rpcs().is_empty());

    // the sender was not penalized
    assert!(!network.swarm.behaviour().peer_manager.peer_banned(&owner_peer_id));

    Ok(())
}

/// Startup over a kad store holding a pre-upgrade record and a corrupt record:
/// the node constructs cleanly (no panicking decode). The legacy record is
/// signed over the un-domained legacy encoding, so it no longer verifies against
/// this node's `(chain, role)` domain (GHSA-cc64-wfq5-56ph): startup scrubs it as
/// poisoned, exactly like the corrupt record, rather than tolerating it into the
/// cache. Both records are purged from the persistent store and neither is
/// promoted into `known_peers`.
#[tokio::test]
async fn test_startup_scrubs_legacy_and_corrupt_kad_records() -> eyre::Result<()> {
    use libp2p::kad;
    use serde::{Deserialize, Serialize};
    use tn_types::{BlsKeypair, BlsSignature, Multiaddr, NetworkPublicKey, TimestampSec};

    /// Pre-upgrade NetworkInfo shape (no `rpc` field).
    #[derive(Serialize, Deserialize, Debug, Clone)]
    struct OldNetworkInfo {
        pubkey: NetworkPublicKey,
        multiaddrs: Vec<Multiaddr>,
        timestamp: TimestampSec,
    }

    /// Pre-upgrade NodeRecord shape.
    #[derive(Serialize, Deserialize, Debug, Clone)]
    struct OldNodeRecord {
        info: OldNetworkInfo,
        signature: BlsSignature,
    }

    let all_nodes = CommitteeFixture::builder(MemDatabase::default)
        .with_network_config(NetworkConfig::default())
        .build();
    let mut authorities = all_nodes.authorities();
    let authority_1 = authorities.next().expect("first authority");
    let authority_2 = authorities.next().expect("second authority");
    let config_1 = authority_1.consensus_config();
    let config_2 = authority_2.consensus_config();
    let task_manager = TaskManager::default();

    let owner_bls = config_2.key_config().primary_public_key();
    let garbage_bls = *BlsKeypair::generate(&mut rand::rng()).public();
    let db = MemDatabase::default();

    // seed the DB before the network starts, simulating records that survived
    // a node restart from before the upgrade
    {
        let mut kad_store = KadStore::new(
            db.clone(),
            PeerId::random(),
            config_1.key_config(),
            NetworkType::Primary,
        );

        // valid pre-upgrade record signed by authority 2 over the legacy encoding
        let old_info = OldNetworkInfo {
            pubkey: config_2.key_config().primary_network_public_key(),
            multiaddrs: vec![config_2.primary_address()],
            timestamp: now(),
        };
        let signature = config_2.key_config().request_signature_direct(&encode(&old_info));
        let old_record = OldNodeRecord { info: old_info, signature };
        kad_store.put(kad::Record {
            key: kad::RecordKey::new(&owner_bls),
            value: encode(&old_record),
            publisher: None,
            expires: None,
        })?;

        // garbage bytes under a valid BLS key — fails both decode layouts
        kad_store.put(kad::Record {
            key: kad::RecordKey::new(&garbage_bls),
            value: vec![0xde, 0xad, 0xbe, 0xef],
            publisher: None,
            expires: None,
        })?;
    }

    // construct the network over the seeded DB — this is the startup path that
    // panicked on pre-upgrade bytes before the compat decode
    let (tx, _network_events) = mpsc::channel(10);
    let network_key = config_1.key_config().primary_network_keypair().clone();
    let network = ConsensusNetwork::<
        TestWorkerRequest,
        TestWorkerResponse,
        MemDatabase,
        mpsc::Sender<NetworkEvent<TestWorkerRequest, TestWorkerResponse>>,
    >::new(
        config_1.network_config(),
        tx,
        config_1.key_config().clone(),
        network_key,
        db.clone(),
        task_manager.get_spawner(),
        NetworkType::Primary,
        config_1.primary_address(),
        None,
    )
    .expect("network constructs over a store holding legacy + corrupt records");

    // the legacy record's signature covers the un-domained legacy encoding, so it no
    // longer verifies against this node's (chain, role) domain: startup scrubs it as
    // poisoned rather than promoting it (GHSA-cc64-wfq5-56ph).
    assert!(
        network.swarm.behaviour().peer_manager.auth_to_peer(owner_bls).is_none(),
        "legacy record must NOT be promoted into known_peers after the domain-binding fix"
    );

    // both the corrupt record and the domain-mismatched legacy record are purged from
    // the persistent store on load.
    let store = KadStore::new(db, PeerId::random(), config_1.key_config(), NetworkType::Primary);
    assert!(store.get(&kad::RecordKey::new(&garbage_bls)).is_none(), "corrupt record purged");
    assert!(
        store.get(&kad::RecordKey::new(&owner_bls)).is_none(),
        "legacy record scrubbed as poisoned"
    );

    Ok(())
}

/// Startup verifies only its worker namespace and preserves sibling records signed by the same key.
#[tokio::test]
async fn test_worker_startup_preserves_sibling_kad_records() -> eyre::Result<()> {
    use libp2p::kad;
    use tn_config::KeyConfig;
    use tn_storage::tables::KadWorkerRecords;

    let key_config = KeyConfig::new_with_testing_key(BlsKeypair::generate(&mut rand::rng()));
    let publisher_key_config =
        KeyConfig::new_with_testing_key(BlsKeypair::generate(&mut rand::rng()));
    let owner_bls = publisher_key_config.primary_public_key();
    let key = kad::RecordKey::new(&owner_bls);
    let network_config = NetworkConfig::default();
    let chain_id = network_config.libp2p_config().chain_id;
    let task_manager = TaskManager::default();
    let db = MemDatabase::default();
    let local_network_key = key_config.worker_network_keypair(0);
    let worker_0_key = publisher_key_config.worker_network_keypair(0);
    let worker_1_key = publisher_key_config.worker_network_keypair(1);
    let worker_0_address = record_endpoint();
    let worker_0_record = NodeRecord::build(
        RecordDomain::new(chain_id, NetworkType::Worker(0)),
        &publisher_key_config.primary_public_key(),
        &worker_0_key,
        worker_0_address.clone(),
        None,
        |data| publisher_key_config.request_signature_direct(data),
    )
    .expect("sign record");
    let worker_1_record = NodeRecord::build(
        RecordDomain::new(chain_id, NetworkType::Worker(1)),
        &publisher_key_config.primary_public_key(),
        &worker_1_key,
        record_endpoint(),
        None,
        |data| publisher_key_config.request_signature_direct(data),
    )
    .expect("sign record");
    let mut store_0 = KadStore::new(
        db.clone(),
        local_network_key.public().into(),
        &key_config,
        NetworkType::Worker(0),
    );
    let mut store_1 = KadStore::new(
        db.clone(),
        key_config.worker_network_keypair(1).public().into(),
        &key_config,
        NetworkType::Worker(1),
    );
    store_0.put(kad::Record {
        key: key.clone(),
        value: encode(&worker_0_record),
        publisher: None,
        expires: None,
    })?;
    store_1.put(kad::Record {
        key: key.clone(),
        value: encode(&worker_1_record),
        publisher: None,
        expires: None,
    })?;
    let persisted = db.iter::<KadWorkerRecords>().collect::<Vec<_>>();
    assert_eq!(persisted.len(), 2);

    let (tx, _network_events) = mpsc::channel(10);
    let network = ConsensusNetwork::<
        TestWorkerRequest,
        TestWorkerResponse,
        MemDatabase,
        mpsc::Sender<NetworkEvent<TestWorkerRequest, TestWorkerResponse>>,
    >::new(
        &network_config,
        tx,
        key_config.clone(),
        local_network_key,
        db.clone(),
        task_manager.get_spawner(),
        NetworkType::Worker(0),
        worker_0_address,
        None,
    )?;
    assert_eq!(db.iter::<KadWorkerRecords>().collect::<Vec<_>>(), persisted);
    assert_eq!(
        store_0.get(&key).map(|record| record.value.clone()),
        Some(encode(&worker_0_record))
    );
    assert_eq!(
        store_1.get(&key).map(|record| record.value.clone()),
        Some(encode(&worker_1_record))
    );
    assert_eq!(
        network.swarm.behaviour().peer_manager.auth_to_peer(owner_bls).map(|(peer_id, _)| peer_id),
        Some(worker_0_key.public().into()),
    );
    Ok(())
}

/// Records restored from the persisted kad store at startup are UNPINNED: the store legitimately
/// holds arbitrary signature-valid third-party records (DHT storage duty), so a restart must not
/// convert them into permanently pinned `known_peers` entries. Restored records resolve until the
/// first committee rotation, which prunes every key outside a tracked slot — restoring the issue
/// #827 bound.
#[tokio::test]
async fn test_restored_records_survive_only_committee_rotation() -> eyre::Result<()> {
    use libp2p::kad;
    use tn_types::Signer as _;

    let all_nodes = CommitteeFixture::builder(MemDatabase::default)
        .with_network_config(NetworkConfig::default())
        .build();
    let mut authorities = all_nodes.authorities();
    let authority_1 = authorities.next().expect("first authority");
    let authority_2 = authorities.next().expect("second authority");
    let config_1 = authority_1.consensus_config();
    let config_2 = authority_2.consensus_config();
    let task_manager = TaskManager::default();

    let authority_bls = config_2.key_config().primary_public_key();

    // a third party whose signature-valid record the node stored as its DHT storage duty
    let outsider_keypair = BlsKeypair::generate(&mut StdRng::from_seed([5; 32]));
    let outsider_bls = *outsider_keypair.public();

    let db = MemDatabase::default();

    // seed the DB before the network starts with two VALID records: one for a committee
    // authority and one for the non-committee outsider
    {
        let mut kad_store = KadStore::new(
            db.clone(),
            PeerId::random(),
            config_1.key_config(),
            NetworkType::Primary,
        );

        let key_config_2 = config_2.key_config();
        // Records must be signed for the SAME (chain, role) domain the startup restore path
        // reconstructs from this node's identity (config_1, Primary), or they are scrubbed as
        // poisoned on load (GHSA-cc64-wfq5-56ph).
        let domain = RecordDomain::new(
            config_1.network_config().libp2p_config().chain_id,
            NetworkType::Primary,
        );
        let authority_record = NodeRecord::build(
            domain,
            &key_config_2.primary_public_key(),
            key_config_2.primary_network_keypair(),
            config_2.primary_address(),
            None,
            |data| key_config_2.request_signature_direct(data),
        )
        .expect("sign record");
        kad_store.put(kad::Record {
            key: kad::RecordKey::new(&authority_bls),
            value: encode(&authority_record),
            publisher: None,
            expires: None,
        })?;

        let outsider_netkey = NetworkKeypair::generate_ed25519();
        let outsider_record = NodeRecord::build(
            domain,
            outsider_keypair.public(),
            &outsider_netkey,
            record_endpoint(),
            None,
            |data| outsider_keypair.sign(data),
        )
        .expect("sign record");
        kad_store.put(kad::Record {
            key: kad::RecordKey::new(&outsider_bls),
            value: encode(&outsider_record),
            publisher: None,
            expires: None,
        })?;
    }

    // construct the network over the seeded DB — the startup restore path
    let (tx, _network_events) = mpsc::channel(10);
    let network_key = config_1.key_config().primary_network_keypair().clone();
    let mut network = ConsensusNetwork::<
        TestWorkerRequest,
        TestWorkerResponse,
        MemDatabase,
        mpsc::Sender<NetworkEvent<TestWorkerRequest, TestWorkerResponse>>,
    >::new(
        config_1.network_config(),
        tx,
        config_1.key_config().clone(),
        network_key,
        db,
        task_manager.get_spawner(),
        NetworkType::Primary,
        config_1.primary_address(),
        None,
    )?;

    // both restored records resolve after startup
    assert!(
        network.swarm.behaviour().peer_manager.auth_to_peer(authority_bls).is_some(),
        "restored authority record resolvable at startup"
    );
    assert!(
        network.swarm.behaviour().peer_manager.auth_to_peer(outsider_bls).is_some(),
        "restored outsider record resolvable at startup"
    );

    // the first committee rotation tracks only the authority; production applies committee
    // membership from epoch state the same way
    network.swarm.behaviour_mut().peer_manager.update_committees(
        Default::default(),
        std::iter::once(authority_bls).collect(),
        Default::default(),
    );

    assert!(
        network.swarm.behaviour().peer_manager.auth_to_peer(authority_bls).is_some(),
        "restored committee authority must survive rotation"
    );
    assert!(
        network.swarm.behaviour().peer_manager.auth_to_peer(outsider_bls).is_none(),
        "restored non-committee record must be pruned at the first rotation"
    );

    Ok(())
}

/// Startup restore skips the node's own persisted kad record: both primary and worker key their
/// record by the primary BLS key, and there is no point caching ourselves as a known peer.
#[tokio::test]
async fn test_restore_skips_own_record() -> eyre::Result<()> {
    use crate::kad::node_record_key;
    use libp2p::kad;

    let all_nodes = CommitteeFixture::builder(MemDatabase::default)
        .with_network_config(NetworkConfig::default())
        .build();
    let mut authorities = all_nodes.authorities();
    let authority_1 = authorities.next().expect("first authority");
    let config_1 = authority_1.consensus_config();
    let task_manager = TaskManager::default();

    let own_bls = config_1.key_config().primary_public_key();
    let db = MemDatabase::default();

    // seed the DB with a valid record for the node's OWN primary BLS key, built the same way
    // the node builds its own record
    {
        let mut kad_store = KadStore::new(
            db.clone(),
            PeerId::random(),
            config_1.key_config(),
            NetworkType::Primary,
        );
        let key_config = config_1.key_config();
        let domain = RecordDomain::new(
            config_1.network_config().libp2p_config().chain_id,
            NetworkType::Primary,
        );
        let own_record = NodeRecord::build(
            domain,
            &key_config.primary_public_key(),
            key_config.primary_network_keypair(),
            config_1.primary_address(),
            None,
            |data| key_config.request_signature_direct(data),
        )
        .expect("sign record");
        kad_store.put(kad::Record {
            key: node_record_key(&own_bls),
            value: encode(&own_record),
            publisher: None,
            expires: None,
        })?;
    }

    // construct the network over the seeded DB — the startup restore path
    let (tx, _network_events) = mpsc::channel(10);
    let network_key = config_1.key_config().primary_network_keypair().clone();
    let network = ConsensusNetwork::<
        TestWorkerRequest,
        TestWorkerResponse,
        MemDatabase,
        mpsc::Sender<NetworkEvent<TestWorkerRequest, TestWorkerResponse>>,
    >::new(
        config_1.network_config(),
        tx,
        config_1.key_config().clone(),
        network_key,
        db,
        task_manager.get_spawner(),
        NetworkType::Primary,
        config_1.primary_address(),
        None,
    )?;

    // the restore loop skipped our own record
    assert!(
        network.swarm.behaviour().peer_manager.auth_to_peer(own_bls).is_none(),
        "own record must be skipped by the startup restore"
    );

    Ok(())
}

/// Regression for issue #743: a response from a peer whose BLS identity is not
/// yet resolved must surface as the transient `PeerUnresolved`, never the
/// misleading `PeerMissing`, because the response payload itself is genuine.
#[test]
fn unresolved_response_reports_peer_unresolved_not_peer_missing() -> eyre::Result<()> {
    let response = TestWorkerResponse::MissingBatches { batches: vec![] };
    let result = resolve_response(None, response);
    assert_matches!(result, Err(NetworkError::PeerUnresolved));
    Ok(())
}

/// A resolved responder identity is attached to the genuine response payload.
#[test]
fn resolved_response_attaches_identity_to_payload() -> eyre::Result<()> {
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([7; 32])).public();
    let response = TestWorkerResponse::MissingBatches { batches: vec![] };
    let NetworkResponseMessage { peer, result } = resolve_response(Some(bls), response.clone())?;
    assert_eq!(peer, bls);
    assert_eq!(result, response);
    Ok(())
}

/// A minimal accepted gossip payload for delivery-mapping tests.
fn test_gossip_message() -> GossipMessage {
    GossipMessage {
        source: None,
        data: Vec::from("gossip-payload".as_bytes()),
        sequence_number: None,
        topic: TopicHash::from_raw(TEST_TOPIC),
    }
}

/// Regression for issue #776: an accepted gossip message whose relaying peer's
/// BLS identity has not yet resolved must still be delivered (carried as
/// `None`), never dropped. The author is authenticated during gossip
/// verification, and gossipsub will not re-deliver the `message_id` once the
/// identity resolves, so dropping here would lose the message for good.
#[test]
fn accepted_gossip_with_unresolved_relayer_is_delivered() -> eyre::Result<()> {
    let message = test_gossip_message();
    let event: NetworkEvent<TestWorkerRequest, TestWorkerResponse> =
        accepted_gossip_event(message.clone(), None, None, GossipValidation::detached());
    assert_matches!(
        event,
        NetworkEvent::Gossip(payload)
            if payload.relayer.is_none()
                && payload.author.is_none()
                && payload.message.data == message.data
    );
    Ok(())
}

/// A resolved relayer identity is attached to the delivered gossip event.
#[test]
fn accepted_gossip_with_resolved_relayer_carries_identity() -> eyre::Result<()> {
    let bls = *BlsKeypair::generate(&mut StdRng::from_seed([9; 32])).public();
    let message = test_gossip_message();
    let event: NetworkEvent<TestWorkerRequest, TestWorkerResponse> =
        accepted_gossip_event(message, Some(bls), None, GossipValidation::detached());
    assert_matches!(event, NetworkEvent::Gossip(payload) if payload.relayer == Some(bls));
    Ok(())
}

/// A reconnect recovers a rotated BLS identity, addresses and RPC metadata despite push
/// suppression in both directions, before any heartbeat retry can conceal a failed exchange.
#[tokio::test]
async fn test_record_retrieval_recovers_suppressed_update() -> eyre::Result<()> {
    let TestTypes { mut peer1, mut peer2, _task_manager } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let peer1_id = *peer1.network.swarm.local_peer_id();
    let peer2_id = *peer2.network.swarm.local_peer_id();
    let previous_key = peer2.config.key_config().primary_public_key();
    let peer1_key = peer1.config.key_config().primary_public_key();
    let peer1_record = encode(&peer1.network.node_record);
    [&mut peer1.network, &mut peer2.network].into_iter().for_each(|network| {
        network.record_retry_interval = Duration::from_secs(60);
        network.record_exchange =
            RecordExchange::new(MAX_PUBLISHED_TO_PEERS, 2, network.record_retry_interval);
    });
    let rotated_fixture = CommitteeFixture::builder(MemDatabase::default).build();
    let rotated_keys = rotated_fixture
        .authorities()
        .nth(2)
        .map(|authority| authority.consensus_config().key_config().clone())
        .ok_or_else(|| eyre!("rotated authority"))?;
    let key = rotated_keys.primary_public_key();
    assert_ne!(key, previous_key);
    peer2.network.key_config = rotated_keys;
    let chain = peer2.config.network_config().libp2p_config().chain_id;
    let mut current_info = peer2.network.node_record.info.clone();
    current_info.rpc = Some(RpcInfo { http: "https://current.example/rpc".parse()?, ws: None });
    let current_signature = peer2.network.key_config.request_signature_direct(&encode(&(
        b"telcoin-network/node-record/v1".as_slice(),
        chain,
        0u8,
        0u16,
        &current_info,
    )));
    let current_network_signature =
        primary_cosignature(&peer2.network.network_keypair, chain, &key, &current_info);
    peer2.network.node_record = NodeRecord {
        info: current_info,
        signature: current_signature,
        network_signature: current_network_signature,
    };
    let expected = encode(&peer2.network.node_record);
    let mut old_info = peer2.network.node_record.info.clone();
    old_info.timestamp = old_info.timestamp.saturating_sub(1);
    old_info.multiaddrs = vec!["/ip4/127.0.0.1/udp/1/quic-v1".parse()?];
    old_info.rpc = Some(RpcInfo { http: "https://previous.example/rpc".parse()?, ws: None });
    let old_signature = peer2.config.key_config().request_signature_direct(&encode(&(
        b"telcoin-network/node-record/v1".as_slice(),
        chain,
        0u8,
        0u16,
        &old_info,
    )));
    let mut old = peer2.network.get_peer_record();
    old.key = node_record_key(&previous_key);
    let old_network_signature =
        primary_cosignature(&peer2.network.network_keypair, chain, &previous_key, &old_info);
    old.value = encode(&NodeRecord {
        info: old_info,
        signature: old_signature,
        network_signature: old_network_signature,
    });
    peer1.network.process_kad_put_request(peer2_id, old)?;
    assert!(peer1.network.mark_published_to_peer(peer2_id));
    assert!(peer2.network.mark_published_to_peer(peer1_id));
    assert!(!peer2.network.mark_published_to_peer(peer1_id), "reconnect push remains suppressed");
    let addr1 = peer1.config.primary_address();
    let addr2 = peer2.config.primary_address();
    let net2 = peer2.config.primary_networkkey();
    let handle1 = peer1.network_handle;
    let handle2 = peer2.network_handle;
    let task1 = tokio::spawn(peer1.network.run());
    let task2 = tokio::spawn(peer2.network.run());
    let result = async {
        handle1.start_listening(addr1).await?;
        handle2.start_listening(addr2.clone()).await?;
        handle1.add_trusted_peer_and_dial(previous_key, net2, addr2).await?;
        wait_until(
            Duration::from_secs(5),
            "retrieve both records before retries despite push suppression",
            || async {
                let forward = handle1
                    .kad_store_get(key)
                    .await?
                    .is_some_and(|record| record.value == expected);
                let reverse = handle2
                    .kad_store_get(peer1_key)
                    .await?
                    .is_some_and(|record| record.value == peer1_record);
                Ok(forward && reverse)
            },
        )
        .await?;
        assert!(handle1.connected_peers().await?.contains(&key), "confirm the rotated identity");
        eyre::Ok(())
    }
    .await;
    task1.abort();
    task2.abort();
    let _ = tokio::join!(task1, task2);
    result
}

/// Authenticated transport identity must match the network identity in a returned record.
#[tokio::test]
async fn test_record_retrieval_rejects_wrong_publisher() -> eyre::Result<()> {
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;
    let wrong_peer = PeerId::random();
    let key = peer2.config.key_config().primary_public_key();
    let request =
        network.swarm.behaviour_mut().record_exchange.send_request(&wrong_peer, ().into());
    assert!(network.record_exchange.allow_request(wrong_peer));
    network.record_exchange.track(wrong_peer, request);
    network.process_record_response(wrong_peer, request, Some((key, peer2.network.node_record)))?;
    assert!(network
        .swarm
        .behaviour_mut()
        .kademlia
        .store_mut()
        .get(&node_record_key(&key))
        .is_none());
    Ok(())
}

/// Unsupported retrieval is penalty-exempt and creates at most one legacy query per known key.
#[tokio::test]
async fn test_record_retrieval_legacy_fallback_is_deduplicated() -> eyre::Result<()> {
    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;
    let peer = *peer2.network.swarm.local_peer_id();
    network.swarm.behaviour_mut().peer_manager.update_committees(
        Default::default(),
        [peer2.config.key_config().primary_public_key()].into_iter().collect(),
        Default::default(),
    );
    network.process_kad_put_request(peer, peer2.network.get_peer_record())?;
    let request = network.swarm.behaviour_mut().record_exchange.send_request(&peer, ().into());
    assert!(network.record_exchange.allow_request(peer));
    network.record_exchange.track(peer, request);
    network.process_record_exchange_event(ReqResEvent::OutboundFailure {
        peer,
        connection_id: libp2p::swarm::ConnectionId::new_unchecked(1),
        request_id: request,
        error: ReqResOutboundFailure::UnsupportedProtocols,
    })?;
    assert!(!network.swarm.behaviour().peer_manager.peer_banned(&peer));
    assert_eq!(network.kad_record_queries.len(), 1);
    network.request_legacy_record(peer);
    assert_eq!(network.kad_record_queries.len(), 1);
    Ok(())
}

/// A lazily negotiated rejection of record retrieval takes the legacy fallback.
///
/// Under the swarm's `V1Lazy` negotiation a peer without the record-exchange protocol is
/// reported on the first read as `OutboundFailure::Io` wrapping `NegotiationError::Failed`, not
/// as `UnsupportedProtocols`. The handler normalizes it, so the failure stays penalty-exempt and
/// starts the legacy Kademlia query instead of deferring the request as a transport failure.
#[tokio::test]
async fn test_record_retrieval_lazy_rejection_takes_legacy_fallback() -> eyre::Result<()> {
    use libp2p::core::upgrade::NegotiationError;
    use std::io;

    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;
    let peer = *peer2.network.swarm.local_peer_id();
    network.swarm.behaviour_mut().peer_manager.update_committees(
        Default::default(),
        [peer2.config.key_config().primary_public_key()].into_iter().collect(),
        Default::default(),
    );
    network.process_kad_put_request(peer, peer2.network.get_peer_record())?;
    let request = network.swarm.behaviour_mut().record_exchange.send_request(&peer, ().into());
    assert!(network.record_exchange.allow_request(peer));
    network.record_exchange.track(peer, request);
    network.process_record_exchange_event(ReqResEvent::OutboundFailure {
        peer,
        connection_id: libp2p::swarm::ConnectionId::new_unchecked(1),
        request_id: request,
        error: ReqResOutboundFailure::Io(io::Error::from(NegotiationError::Failed)),
    })?;
    assert!(!network.swarm.behaviour().peer_manager.peer_banned(&peer));
    assert_eq!(
        network.kad_record_queries.len(),
        1,
        "a lazy rejection must take the legacy fallback, not the deferred retry"
    );
    Ok(())
}

#[path = "record_review_tests.rs"]
mod record_review_tests;

/// Regression test for issue #828: `published_to_peers` is a per-process-lifetime de-dup gate that
/// is never cleaned on disconnect, so as an unbounded set it grew once per distinct `PeerId` ever
/// seen and would eventually OOM a RAM-capped node. It is now a capacity-bounded LRU: a flood of
/// fresh peer identities must pin it at [`MAX_PUBLISHED_TO_PEERS`] and never grow past it.
#[tokio::test]
async fn test_published_to_peers_is_bounded() {
    let TestTypes { peer1, .. } = create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;

    // The field is initialized at the intended cap and starts empty.
    assert_eq!(network.published_to_peers.cap(), MAX_PUBLISHED_TO_PEERS);
    assert_eq!(network.published_to_peers.len(), 0);

    // Each fresh, never-before-seen peer is a first-time push (this is exactly what the
    // `PeerEvent::PeerConnected` arm does when it sees a new `PeerId`). Overrun the cap and
    // assert the set never grows past it.
    let cap = MAX_PUBLISHED_TO_PEERS.get();
    for _ in 0..(cap + 100) {
        let peer_id = PeerId::random();
        assert!(
            network.mark_published_to_peer(peer_id),
            "a never-before-seen peer must register as a first-time push"
        );
        assert!(
            network.published_to_peers.len() <= cap,
            "published_to_peers must never exceed its LRU capacity"
        );
    }

    // The flood pinned the set at capacity rather than growing without bound.
    assert_eq!(
        network.published_to_peers.len(),
        cap,
        "a flood of distinct peers fills the LRU to exactly its capacity and stays there"
    );
}

/// Regression test for issue #828: bounding `published_to_peers` must not reintroduce the kad
/// re-push amplification the gate exists to prevent. An actively (re)connecting peer must stay
/// resident in the LRU - so it keeps de-duping and is never re-pushed to - even while a flood of
/// fresh peers churns the rest of the set.
#[tokio::test]
async fn test_published_to_peers_keeps_active_peer_resident() {
    let TestTypes { peer1, .. } = create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;

    // First sight of our sticky peer warrants a one-time push.
    let sticky = PeerId::random();
    assert!(
        network.mark_published_to_peer(sticky),
        "first sight of a peer must register as a first-time push"
    );

    // The sticky peer keeps reconnecting while enough fresh identities connect to overrun the
    // cap. Because every reconnect promotes it to most-recently-used, it is never the eviction
    // victim - unlike a plain insertion-order set, which would drop it after `cap` fresh inserts.
    for _ in 0..(MAX_PUBLISHED_TO_PEERS.get() + 100) {
        assert!(
            !network.mark_published_to_peer(sticky),
            "a reconnecting peer we have already pushed to must not be re-pushed"
        );
        network.mark_published_to_peer(PeerId::random());
    }

    // Despite the flood, the continually-active peer survived eviction and still de-dups.
    assert!(
        !network.mark_published_to_peer(sticky),
        "an actively reconnecting peer must survive LRU eviction (no re-push storm)"
    );
}

/// Regression for issue #819: a resolved author identity is carried on the delivered gossip
/// event so the application layer can charge an author-content fault to the author rather than
/// the forwarding relayer.
#[test]
fn accepted_gossip_carries_resolved_author_identity() -> eyre::Result<()> {
    let author = *BlsKeypair::generate(&mut StdRng::from_seed([11; 32])).public();
    let message = test_gossip_message();
    let event: NetworkEvent<TestWorkerRequest, TestWorkerResponse> =
        accepted_gossip_event(message, None, Some(author), GossipValidation::detached());
    assert_matches!(event, NetworkEvent::Gossip(payload) if payload.author == Some(author));
    Ok(())
}

/// Finding 1 (#819): the network-layer reject path must never Fatal-ban the relaying peer for an
/// author-attributable reject. An `UnauthorizedAuthor` reject charges the resolved author that
/// delivered its own frame, and no one when the author is unresolved (anonymous message or this
/// node's view lag), but never the relayer, regardless of whether either identity has resolved.
#[test]
fn author_attributable_reject_charges_the_author_never_the_relayer() {
    [true, false].into_iter().for_each(|relayer_resolved| {
        assert_eq!(
            RejectReason::UnauthorizedAuthor.penalty(
                relayer_resolved,
                true,
                GossipDelivery::ByAuthor,
                EpochPosition::Live
            ),
            RejectPenalty::FatalAuthor
        );
        assert_eq!(
            RejectReason::UnauthorizedAuthor.penalty(
                relayer_resolved,
                false,
                GossipDelivery::ByAuthor,
                EpochPosition::Live
            ),
            RejectPenalty::Skip
        );
    });
}

/// GHSA-vw36-8f6c-vppp: a frame delivered by a peer other than its author never charges the
/// author. The frame is static and gossipsub forgets its id after the duplicate-cache window, so
/// any peer that once received it could otherwise ban the author after the author leaves the
/// committee window. The relayer is not charged either (#801/#785).
#[test]
fn relayed_unauthorized_author_reject_charges_no_one() {
    [true, false].into_iter().for_each(|relayer_resolved| {
        [true, false].into_iter().for_each(|author_resolved| {
            assert_eq!(
                RejectReason::UnauthorizedAuthor.penalty(
                    relayer_resolved,
                    author_resolved,
                    GossipDelivery::Relayed,
                    EpochPosition::Live
                ),
                RejectPenalty::Skip
            );
        });
    });
}

/// `GossipDelivery::of` names the author only when the propagation source is the author; a
/// different source, or an anonymous message, is a relayed delivery.
#[test]
fn gossip_delivery_is_by_author_only_from_the_author_connection() {
    let author = PeerId::random();
    assert_eq!(GossipDelivery::of(Some(&author), &author), GossipDelivery::ByAuthor);
    assert_eq!(GossipDelivery::of(Some(&author), &PeerId::random()), GossipDelivery::Relayed);
    assert_eq!(GossipDelivery::of(None, &author), GossipDelivery::Relayed);
}

/// A replaying node never charges an unauthorized author: its allowlists belong to the
/// historical epoch it replays, so a resolved author outside them is most likely a live committee
/// member of a later epoch. The size penalty stays with the relayer; that bound is protocol wide.
#[test]
fn historical_epoch_replay_never_charges_the_author() {
    [true, false].into_iter().for_each(|relayer_resolved| {
        [true, false].into_iter().for_each(|author_resolved| {
            [GossipDelivery::ByAuthor, GossipDelivery::Relayed].into_iter().for_each(|delivery| {
                assert_eq!(
                    RejectReason::UnauthorizedAuthor.penalty(
                        relayer_resolved,
                        author_resolved,
                        delivery,
                        EpochPosition::Historical
                    ),
                    RejectPenalty::Skip
                );
            });
        });
        assert_eq!(
            RejectReason::TooLarge.penalty(
                true,
                relayer_resolved,
                GossipDelivery::Relayed,
                EpochPosition::Historical
            ),
            RejectPenalty::FatalRelayer
        );
    });
}

/// Drive the reject arm at `position` with a resolved author that no committee slot exempts, on
/// a topic whose allowlist excludes it, the frame delivered per `delivery`. Returns whether the
/// author ended up banned.
async fn unauthorized_author_banned_at(
    position: EpochPosition,
    delivery: GossipDelivery,
) -> eyre::Result<bool> {
    let TestTypes { peer1, peer2, _task_manager } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let outsider = peer1.config.key_config().primary_public_key();
    let mut network = peer1.network;
    let member = peer2.config.key_config().primary_public_key();
    let source = *peer2.network.swarm.local_peer_id();
    let record = peer2.network.get_peer_record();
    // resolve the author's BLS identity through its kad record while it holds a committee slot
    network.process_command(NetworkCommand::UpdateCommittees {
        previous: HashSet::new(),
        current: HashSet::from([member]),
        next: HashSet::new(),
    })?;
    network.process_kad_put_request(source, record)?;
    // move the window past the author: a live member two epochs ahead holds no slot here
    network.process_command(NetworkCommand::UpdateCommittees {
        previous: HashSet::new(),
        current: HashSet::from([outsider]),
        next: HashSet::new(),
    })?;
    assert_eq!(network.swarm.behaviour().peer_manager.peer_to_bls(&source), Some(member));
    let (reply, _subscribed) = tokio::sync::oneshot::channel();
    network.process_command(NetworkCommand::Subscribe {
        topic: TEST_TOPIC.to_string(),
        publishers: Some(HashSet::from([outsider])),
        reply,
    })?;
    network.process_command(NetworkCommand::SetEpochPosition { position })?;
    let propagation_source = match delivery {
        GossipDelivery::ByAuthor => source,
        GossipDelivery::Relayed => PeerId::random(),
    };
    network.process_gossip_event(GossipEvent::Message {
        propagation_source,
        message_id: gossipsub::MessageId::from(b"unauthorized-author-gossip".to_vec()),
        message: GossipMessage { source: Some(source), ..test_gossip_message() },
    })?;
    Ok(network.swarm.behaviour().peer_manager.peer_banned(&source))
}

/// A replaying node rejects the message and leaves the resolved author unbanned, even when the
/// author delivered the frame itself.
#[tokio::test]
async fn historical_replay_rejects_unauthorized_author_without_a_ban() -> eyre::Result<()> {
    assert!(
        !unauthorized_author_banned_at(EpochPosition::Historical, GossipDelivery::ByAuthor).await?,
        "a replaying node must not ban a resolved author outside the replayed allowlist"
    );
    Ok(())
}

/// A replaying node leaves the resolved author of a relayed frame unbanned as well.
#[tokio::test]
async fn historical_replay_never_bans_a_relayed_unauthorized_author() -> eyre::Result<()> {
    assert!(
        !unauthorized_author_banned_at(EpochPosition::Historical, GossipDelivery::Relayed).await?,
        "a replaying node must not ban the author of a relayed frame"
    );
    Ok(())
}

/// The same reject at the live tip still charges the resolved author when the author's own
/// connection delivered the frame: the position guard spares only a replaying node, and the
/// delivery guard spares only a frame someone else delivered.
#[tokio::test]
async fn live_epoch_still_bans_unauthorized_author() -> eyre::Result<()> {
    assert!(
        unauthorized_author_banned_at(EpochPosition::Live, GossipDelivery::ByAuthor).await?,
        "a node at the tip still bans a resolved author that delivers its own unauthorized frame"
    );
    Ok(())
}

/// GHSA-vw36-8f6c-vppp: a resolved ex-member's old frame, re-sent by a different connected peer
/// after the member left every committee slot, must not ban the member. Before the fix this
/// delivery charged `Penalty::Fatal` to the author at the live tip.
#[tokio::test]
async fn live_epoch_relayed_replay_never_bans_the_author() -> eyre::Result<()> {
    assert!(
        !unauthorized_author_banned_at(EpochPosition::Live, GossipDelivery::Relayed).await?,
        "a frame delivered by a peer other than its author must not ban the author"
    );
    Ok(())
}

/// An oversized payload is the only relayer-attributable reject — the size bound is a compile-time
/// protocol constant (`MAX_GOSSIP_MESSAGE_SIZE`), identical on every honest node and enforced on
/// both the publish and receive paths, so an honest peer never originates or forwards one — and it
/// is charged to the forwarder only once its BLS identity has resolved (the author's resolution and
/// the epoch position are irrelevant), mirroring the Accept path's unresolved-relayer skip.
#[test]
fn oversized_reject_penalizes_only_a_resolved_relayer() {
    for author_resolved in [true, false] {
        for position in [EpochPosition::Live, EpochPosition::Historical] {
            assert_eq!(
                RejectReason::TooLarge.penalty(
                    true,
                    author_resolved,
                    GossipDelivery::Relayed,
                    position
                ),
                RejectPenalty::FatalRelayer
            );
            assert_eq!(
                RejectReason::TooLarge.penalty(
                    false,
                    author_resolved,
                    GossipDelivery::Relayed,
                    position
                ),
                RejectPenalty::Skip
            );
        }
    }
}

/// #872: a node must never originate a gossip payload larger than `MAX_GOSSIP_MESSAGE_SIZE`. Honest
/// peers reject an oversized payload as `RejectReason::TooLarge` and Fatal-attribute it to the
/// relaying peer, which on the first hop is the originator — so the publish path enforces the same
/// bound as `verify_gossip`, refusing an oversized message locally with
/// `PublishError::MessageTooLarge` instead of letting the originator be banned by its peers.
#[tokio::test]
async fn oversized_publish_is_refused_locally() -> eyre::Result<()> {
    let TestTypes { peer1, .. } = create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let NetworkPeer { network_handle: cvv, network, .. } = peer1;
    tokio::spawn(async move {
        network.run().await.expect("network run failed!");
    });

    // one byte over the bound is refused at origination, before it can reach any peer
    let too_big = vec![0u8; MAX_GOSSIP_MESSAGE_SIZE + 1];
    let err = cvv.publish(TEST_TOPIC.into(), too_big).await.expect_err("oversized publish refused");
    assert_matches!(err, NetworkError::Publish(PublishError::MessageTooLarge));

    Ok(())
}

/// Regression (issue #1010): the swarm must cap the number of concurrent established connections a
/// single peer may hold. Without the `connection_limits::Behaviour` installed by `TNBehavior::new`,
/// one unbanned peer could open connections with no per-peer ceiling: the peer-count gate counts
/// *distinct* `PeerId`s, and the inbound admission callback rejects only self-connections and
/// banned peers.
///
/// This drives the exact behaviour the production path installs (`connection_limits_behaviour`)
/// through the swarm's admission + registration sequence and asserts the cap (1) fires at
/// `MAX_ESTABLISHED_CONNECTIONS_PER_PEER + 1`, (2) is per-peer (a distinct peer is unaffected), and
/// (3) counts *concurrent* connections (closing one frees a slot). Before the fix there is no such
/// behaviour, so no admission is ever denied on this basis.
#[test]
fn connection_limit_caps_established_connections_per_peer() {
    use libp2p::{
        core::ConnectedPoint,
        swarm::{
            behaviour::ConnectionEstablished, ConnectionClosed, ConnectionId, FromSwarm,
            NetworkBehaviour as _,
        },
    };

    // the behaviour installed in production; the pending inbound budget is not under test here
    let mut limits = super::connection_limits_behaviour(u32::MAX, None);
    let cap = usize::try_from(super::MAX_ESTABLISHED_CONNECTIONS_PER_PEER).expect("cap fits usize");

    let peer = PeerId::random();
    let addr = create_multiaddr(None);
    let listener =
        ConnectedPoint::Listener { local_addr: addr.clone(), send_back_addr: addr.clone() };

    // the first `cap` inbound connections from one peer are admitted and registered
    (0..cap).for_each(|i| {
        let id = ConnectionId::new_unchecked(i);
        assert!(
            limits.handle_established_inbound_connection(id, peer, &addr, &addr).is_ok(),
            "connection {i} from a peer within the cap must be admitted"
        );
        // production path: a successful admission is followed by
        // `FromSwarm::ConnectionEstablished`, which is what actually increments the
        // per-peer counter inside `connection_limits`
        limits.on_swarm_event(FromSwarm::ConnectionEstablished(ConnectionEstablished {
            peer_id: peer,
            connection_id: id,
            endpoint: &listener,
            failed_addresses: &[],
            other_established: i,
        }));
    });

    // the next connection from the SAME peer is denied by the per-peer cap
    let over_cap = ConnectionId::new_unchecked(cap);
    assert!(
        limits.handle_established_inbound_connection(over_cap, peer, &addr, &addr).is_err(),
        "connection number {} from the same peer must be denied by the per-peer cap",
        cap + 1
    );

    // a distinct peer is unaffected: the cap is per-peer, not global
    let other_peer = PeerId::random();
    assert!(
        limits
            .handle_established_inbound_connection(
                ConnectionId::new_unchecked(cap + 1),
                other_peer,
                &addr,
                &addr,
            )
            .is_ok(),
        "a distinct peer must not be denied because another peer reached the cap"
    );

    // closing one of the first peer's connections frees a slot: the cap tracks *concurrent*
    // connections, and the decrement path must work
    limits.on_swarm_event(FromSwarm::ConnectionClosed(ConnectionClosed {
        peer_id: peer,
        connection_id: ConnectionId::new_unchecked(0),
        endpoint: &listener,
        cause: None,
        remaining_established: cap - 1,
    }));
    assert!(
        limits
            .handle_established_inbound_connection(
                ConnectionId::new_unchecked(cap + 2),
                peer,
                &addr,
                &addr,
            )
            .is_ok(),
        "after one of the peer's connections closes, a fresh connection from it must be admitted"
    );
}

/// Regression: the swarm must bound the number of concurrent pending inbound connections (accepted
/// handshakes that are not yet established) across all peers. Before the fix
/// `connection_limits_behaviour` set only the per-peer established ceiling, so unfinished inbound
/// handshakes had no node-selected budget.
///
/// This drives the behaviour the production path installs through every slot transition the swarm
/// can deliver and asserts that each owned slot is released exactly once:
/// - the budget denies the first pending connection over it with a pending-incoming
///   [`libp2p::connection_limits::Exceeded`], and the denied connection takes no slot;
/// - `FromSwarm::ListenFailure` (refusal, failure, timeout or abort) frees the slot of its id;
/// - establishment frees the slot;
/// - a second release of the same id, and a release of an id that holds no slot, free nothing;
/// - after all ids are released, the full budget is available again.
///
/// The swarm-level test `connection_limit_swarm_frees_slot_of_timed_out_pending_connection` shows
/// that the swarm delivers `FromSwarm::ListenFailure` when a pending handshake times out.
#[test]
fn connection_limit_bounds_pending_incoming_connections() {
    use libp2p::{
        connection_limits::{Behaviour, Exceeded},
        swarm::{
            behaviour::ListenFailure, ConnectionId, FromSwarm, ListenError, NetworkBehaviour as _,
        },
    };

    const CAP: u32 = 3;
    let mut limits = super::connection_limits_behaviour(CAP, None);
    let addr = create_multiaddr(None);

    // the swarm asks for a pending inbound slot for connection `id`
    let pending = |limits: &mut Behaviour, id: usize| {
        limits.handle_pending_inbound_connection(ConnectionId::new_unchecked(id), &addr, &addr)
    };
    // true if connection `id` is admitted as pending
    let admit = |limits: &mut Behaviour, id: usize| pending(limits, id).is_ok();
    // true if connection `id` is denied by the pending inbound budget (and not for another reason)
    let denied_by_budget = |limits: &mut Behaviour, id: usize| {
        pending(limits, id).err().is_some_and(|denied| {
            denied.downcast_ref::<Exceeded>().is_some_and(|exceeded| {
                exceeded.limit() == CAP
                    && exceeded.to_string().contains("pending incoming connections")
            })
        })
    };
    // the swarm reports that inbound connection `id` failed before it was established
    let fail = |limits: &mut Behaviour, id: usize| {
        limits.on_swarm_event(FromSwarm::ListenFailure(ListenFailure {
            local_addr: &addr,
            send_back_addr: &addr,
            error: &ListenError::Aborted,
            connection_id: ConnectionId::new_unchecked(id),
            peer_id: None,
        }));
    };
    // the swarm establishes inbound connection `id`
    let establish = |limits: &mut Behaviour, id: usize| {
        limits
            .handle_established_inbound_connection(
                ConnectionId::new_unchecked(id),
                PeerId::random(),
                &addr,
                &addr,
            )
            .is_ok()
    };

    // fill the budget: slots {0, 1, 2}
    assert!([0, 1, 2].into_iter().all(|id| admit(&mut limits, id)), "within budget is admitted");
    assert!(denied_by_budget(&mut limits, 3), "first connection over the budget is denied");

    // the swarm follows a pending refusal with `ListenFailure`; the denied id owns no slot, so
    // this frees nothing
    fail(&mut limits, 3);
    // a release of an id that was never reserved frees nothing
    fail(&mut limits, 100);
    assert!(denied_by_budget(&mut limits, 4), "unowned releases must not free a slot");

    // failure after reservation frees exactly the one slot: {1, 2}
    fail(&mut limits, 0);
    assert!(admit(&mut limits, 5), "a failed pending connection frees its slot");
    assert!(denied_by_budget(&mut limits, 6), "one failure frees exactly one slot");

    // a second release of the same id frees nothing: still {1, 2, 5}
    fail(&mut limits, 0);
    assert!(denied_by_budget(&mut limits, 7), "a double release must not free a second slot");

    // establishment frees the slot: {2, 5}
    assert!(establish(&mut limits, 1), "establishment within the per-peer cap is admitted");
    assert!(admit(&mut limits, 8), "an established connection frees its pending slot");
    assert!(denied_by_budget(&mut limits, 9), "one establishment frees exactly one slot");

    // a later established-hook refusal is followed by `ListenFailure` for the same id; the slot was
    // already freed at establishment, so the failure frees nothing: {2, 5}
    assert!(establish(&mut limits, 8), "establishment within the per-peer cap is admitted");
    fail(&mut limits, 8);
    assert!(admit(&mut limits, 10), "the established connection's slot is free");
    assert!(denied_by_budget(&mut limits, 11), "establish then fail frees exactly one slot");

    // release every held slot {2, 5, 10}: occupancy returns to baseline and the full budget is free
    [2, 5, 10].into_iter().for_each(|id| fail(&mut limits, id));
    assert!(
        [20, 21, 22].into_iter().all(|id| admit(&mut limits, id)),
        "after all releases the full budget is available"
    );
    assert!(denied_by_budget(&mut limits, 23), "the budget still binds after a full cycle");
}

/// How long the swarm-level pending slot test waits for one listener event.
const SWARM_EVENT_TIMEOUT: Duration = Duration::from_secs(10);

/// Build a QUIC swarm on the tokio runtime. Its only behaviour is `connection_limits_behaviour(1,
/// None)`, so it holds at most one pending inbound connection, and `connection_timeout` bounds
/// every handshake.
fn quic_connection_limits_swarm(
    connection_timeout: Duration,
) -> Swarm<connection_limits::Behaviour> {
    SwarmBuilder::with_new_identity()
        .with_tokio()
        .with_quic()
        .with_behaviour(|_| super::connection_limits_behaviour(1, None))
        .expect("the behaviour constructor is infallible")
        .with_swarm_config(|config| config.with_idle_connection_timeout(Duration::from_secs(30)))
        .with_connection_timeout(connection_timeout)
        .build()
}

/// Poll only `listener` until `pick` keeps an event, and return what `pick` returns.
async fn next_listener_event<T>(
    listener: &mut Swarm<connection_limits::Behaviour>,
    mut pick: impl FnMut(SwarmEvent<std::convert::Infallible>) -> Option<T>,
) -> T {
    timeout(
        SWARM_EVENT_TIMEOUT,
        listener.by_ref().filter_map(|event| futures::future::ready(pick(event))).next(),
    )
    .await
    .expect("the listener emits the expected event in time")
    .expect("the listener event stream stays open")
}

/// Keep a listener event that decides a step of the pending slot test: an inbound connection that
/// becomes pending, an inbound connection that fails or is refused, or an established connection.
fn decisive_listener_event(
    event: SwarmEvent<std::convert::Infallible>,
) -> Option<SwarmEvent<std::convert::Infallible>> {
    matches!(
        event,
        SwarmEvent::IncomingConnection { .. }
            | SwarmEvent::IncomingConnectionError { .. }
            | SwarmEvent::ConnectionEstablished { .. }
    )
    .then_some(event)
}

/// Regression at the swarm level: a pending inbound connection that times out must free its slot.
///
/// `connection_limit_bounds_pending_incoming_connections` drives the behaviour directly, so it
/// cannot show that the swarm delivers `FromSwarm::ListenFailure` when a pending handshake times
/// out. This test runs real QUIC swarms on localhost. The listener has a budget of one pending
/// inbound connection and a 2 second transport timeout:
/// - client A sends one QUIC Initial datagram through a UDP relay and then goes silent, so its
///   handshake never completes and it holds the only slot;
/// - client B1 is refused by the pending budget while A holds the slot;
/// - the handshake of A times out, and the swarm reports a transport error, not a refusal;
/// - client B2 then connects, so the timeout freed the slot.
#[tokio::test]
async fn connection_limit_swarm_frees_slot_of_timed_out_pending_connection() {
    use libp2p::{multiaddr::Protocol, swarm::ListenError};
    use std::net::Ipv4Addr;
    use tokio::net::UdpSocket;

    // the QUIC address of a UDP port on localhost
    let quic_addr = |port: u16| {
        Multiaddr::empty()
            .with(Protocol::Ip4(Ipv4Addr::LOCALHOST))
            .with(Protocol::Udp(port))
            .with(Protocol::QuicV1)
    };

    // build every swarm before the first slot is taken, so the steps before the timeout run fast
    let mut listener = quic_connection_limits_swarm(Duration::from_secs(2));
    let mut client_a = quic_connection_limits_swarm(Duration::from_secs(10));
    let mut client_b1 = quic_connection_limits_swarm(Duration::from_secs(10));
    let mut client_b2 = quic_connection_limits_swarm(Duration::from_secs(10));
    let b2_peer_id = *client_b2.local_peer_id();

    listener.listen_on(quic_addr(0)).expect("listen on localhost");
    let listen_addr = next_listener_event(&mut listener, |event| {
        if let SwarmEvent::NewListenAddr { address, .. } = event {
            Some(address)
        } else {
            None
        }
    })
    .await;
    let listen_port = listen_addr
        .iter()
        .find_map(|protocol| if let Protocol::Udp(port) = protocol { Some(port) } else { None })
        .expect("the listen address has a UDP port");

    // A dials `front`, and the test relays the first datagram of A to the listener from `back`.
    // Nothing else is relayed and `back` is never read, so the handshake of A never completes, and
    // later retransmissions of A cannot open a second pending connection after the listener drops
    // the first. Both sockets stay open to the end of the test.
    let front = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.expect("bind the front socket");
    let back = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.expect("bind the back socket");
    let front_port = front.local_addr().expect("front socket address").port();
    let back_port = back.local_addr().expect("back socket address").port();
    client_a.dial(quic_addr(front_port)).expect("client A dials the relay");
    tokio::spawn(client_a.for_each(|_| futures::future::ready(())));
    let mut datagram = vec![0u8; 65_535];
    let (len, _) = timeout(SWARM_EVENT_TIMEOUT, front.recv_from(&mut datagram))
        .await
        .expect("client A sends its first datagram in time")
        .expect("receive the first datagram of client A");
    back.send_to(&datagram[..len], (Ipv4Addr::LOCALHOST, listen_port))
        .await
        .expect("relay the first datagram of client A");

    // step 1: the handshake of A is pending and holds the only slot
    let a_id = match next_listener_event(&mut listener, decisive_listener_event).await {
        SwarmEvent::IncomingConnection { connection_id, send_back_addr, .. }
            if send_back_addr == quic_addr(back_port) =>
        {
            Ok(connection_id)
        }
        other => Err(other),
    }
    .expect("the relayed handshake of client A must be pending");

    // step 2: the pending budget refuses B1 before the remote is authenticated
    client_b1.dial(listen_addr.clone()).expect("client B1 dials the listener");
    tokio::spawn(client_b1.for_each(|_| futures::future::ready(())));
    let event = next_listener_event(&mut listener, decisive_listener_event).await;
    assert!(
        matches!(
            &event,
            SwarmEvent::IncomingConnectionError {
                connection_id,
                error: ListenError::Denied { cause },
                peer_id: None,
                ..
            } if *connection_id != a_id
                && cause
                    .downcast_ref::<connection_limits::Exceeded>()
                    .is_some_and(|exceeded| exceeded.limit() == 1)
        ),
        "client B1 must be refused by the pending budget while client A holds the slot, got \
         {event:?}"
    );

    // step 3: the handshake of A times out; the swarm reports it, so the slot is freed
    let event = next_listener_event(&mut listener, decisive_listener_event).await;
    assert!(
        matches!(
            &event,
            SwarmEvent::IncomingConnectionError {
                connection_id,
                error: ListenError::Transport(_),
                ..
            } if *connection_id == a_id
        ),
        "the pending handshake of client A must time out, got {event:?}"
    );

    // step 4: B2 takes the freed slot and connects
    client_b2.dial(listen_addr).expect("client B2 dials the listener");
    tokio::spawn(client_b2.for_each(|_| futures::future::ready(())));
    let event = next_listener_event(&mut listener, decisive_listener_event).await;
    assert!(
        matches!(&event, SwarmEvent::IncomingConnection { .. }),
        "the handshake of client B2 must take the freed slot, got {event:?}"
    );
    let event = next_listener_event(&mut listener, decisive_listener_event).await;
    assert!(
        matches!(&event, SwarmEvent::ConnectionEstablished { peer_id, .. } if *peer_id == b2_peer_id),
        "client B2 must connect through the freed slot, got {event:?}"
    );
}

/// Repeated listener errors and malformed input preserve exact counters and command progress.
#[tokio::test]
async fn diagnostic_suppression_preserves_network_progress_and_counters() -> eyre::Result<()> {
    use crate::diagnostics::emission_tests::Capture;
    use futures::TryStreamExt as _;
    use libp2p::core::transport::ListenerId;
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _recorder = metrics::set_default_local_recorder(&recorder);
    let TestTypes { peer1, _task_manager, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let capture = Capture::default();
    let _subscriber = tracing::subscriber::set_default(capture.clone());
    let mut network = futures::stream::iter((0_u64..128).map(Ok::<_, NetworkError>))
        .try_fold(peer1.network, |mut network, identity| async move {
            network
                .process_event(SwarmEvent::ListenerError {
                    listener_id: ListenerId::next(),
                    error: std::io::Error::other(format!("changing listener error {identity}")),
                })
                .await?;
            let source = PeerId::random();
            network.process_gossip_event(GossipEvent::Message {
                propagation_source: source,
                message_id: gossipsub::MessageId::from(identity.to_le_bytes().to_vec()),
                message: test_gossip_message(),
            })?;
            let mut malformed = kad::Record::new(identity.to_le_bytes().to_vec(), vec![0xff]);
            malformed.publisher = Some(source);
            network.process_kad_put_request(source, malformed)?;
            Ok(network)
        })
        .await?;

    let (reply, received) = oneshot::channel();
    network.process_command(NetworkCommand::EstablishedPeerCount { reply })?;
    assert_eq!(received.await?, 0, "the next command still makes progress after the event stream");
    // Read the recorder once: every snapshot resets its counters to zero.
    let snapshot = snapshotter.snapshot().into_vec();
    // The listener error count carries a fixed reason class; the error text never becomes a label.
    [
        ("listener_errors_total", &[("network", "primary"), ("reason", "other")][..]),
        ("gossip_received_total", &[("network", "primary")][..]),
        ("gossip_rejected_total", &[("network", "primary")][..]),
    ]
    .into_iter()
    .for_each(|(suffix, expected)| {
        assert!(
            snapshot.iter().any(|(key, _, _, value)| {
                key.key().name() == format!("tn_network.{suffix}")
                    && key.key().labels().count() == expected.len()
                    && key
                        .key()
                        .labels()
                        .all(|label| expected.contains(&(label.key(), label.value())))
                    && matches!(value, DebugValue::Counter(128))
            }),
            "every event is counted without remote label values: {suffix}"
        );
    });

    // The transport has not been polled, so it has no active listener addresses yet.
    assert!(network.swarm.listeners().next().is_none());
    let result = network
        .process_event(SwarmEvent::ListenerClosed {
            listener_id: ListenerId::next(),
            addresses: Vec::new(),
            reason: Err(std::io::Error::other("terminal listener loss")),
        })
        .await;
    assert!(matches!(result, Err(NetworkError::AllListenersClosed)));
    assert_eq!(
        capture.message_count("no listeners for swarm"),
        1,
        "terminal loss bypasses suppression"
    );
    Ok(())
}

/// The inbound denial warning stays silent for a short burst of refusals and fires once per window
/// when refusals persist.
#[test]
fn inbound_denial_warning_fires_only_when_refusals_persist() {
    let start = tokio::time::Instant::now();
    let interval = INBOUND_DENIAL_WARN_INTERVAL;
    let mut warning = InboundDenialWarning::default();

    assert_eq!(warning.record(start), None, "the first refusal opens a window");
    assert_eq!(
        warning.record(start + interval / 2),
        None,
        "a refusal inside the window is counted"
    );
    assert_eq!(
        warning.record(start + interval),
        Some(3),
        "a refusal at the end of the window fires the warning with the window count"
    );
    assert_eq!(
        warning.record(start + interval),
        None,
        "the warning closes the window, so the next refusal opens a new one"
    );
    assert_eq!(
        warning.record(start + interval * 2),
        Some(2),
        "refusals that persist for a second window fire the warning again"
    );
}

/// The listener error log fires for the first error at once, suppresses errors inside the interval
/// and reports the suppressed count with the first error after the interval.
#[test]
fn listener_error_log_suppresses_errors_inside_the_interval() {
    let start = tokio::time::Instant::now();
    let interval = LISTENER_ERROR_LOG_INTERVAL;
    let mut log = ListenerErrorLog::default();

    assert_eq!(log.record(start), Some(0), "the first error logs at once");
    assert_eq!(
        log.record(start + interval / 2),
        None,
        "an error inside the interval is suppressed"
    );
    assert_eq!(log.record(start + interval * 3 / 4), None, "a second error is suppressed too");
    assert_eq!(
        log.record(start + interval),
        Some(2),
        "the first error after the interval logs with the suppressed count"
    );
    assert_eq!(log.record(start + interval), None, "the log restarts the interval");
    assert_eq!(
        log.record(start + interval * 2),
        Some(1),
        "the next log carries only the errors suppressed since the last log"
    );
}

/// Issue #1751: a committee BLS key cannot publish a record that names another validator's
/// network key. The forged record fails validation, and the victim's peer id is not bound to the
/// attacker's BLS key.
#[tokio::test]
async fn forged_committee_record_cannot_rebind_another_peer_id() -> eyre::Result<()> {
    use libp2p::kad;
    use tn_types::Signer as _;

    let TestTypes { peer1, peer2, .. } =
        create_test_types::<TestWorkerRequest, TestWorkerResponse>();
    let mut network = peer1.network;
    let victim_bls = peer2.config.key_config().primary_public_key();
    let victim_peer_id = *peer2.network.swarm.local_peer_id();
    let attacker = BlsKeypair::generate(&mut StdRng::from_seed([175; 32]));
    let attacker_bls = *attacker.public();
    let chain_id = peer2.config.network_config().libp2p_config().chain_id;

    // Both keys are in the current committee, so a valid record for either key reaches the
    // committee cache branch of the peer manager.
    network.process_command(NetworkCommand::UpdateCommittees {
        previous: HashSet::new(),
        current: HashSet::from([victim_bls, attacker_bls]),
        next: HashSet::new(),
    })?;
    network.process_kad_put_request(victim_peer_id, peer2.network.get_peer_record())?;

    // The attacker signs the victim's network info with its own BLS key and copies the victim's
    // co-signature, which covers the victim's BLS key and not the attacker's.
    let victim_record = peer2.network.node_record.clone();
    let payload = encode(&(
        b"telcoin-network/node-record/v1".as_slice(),
        chain_id,
        0u8,
        0u16,
        &victim_record.info,
    ));
    let forged_record = NodeRecord { signature: attacker.sign(&payload), ..victim_record };
    let forged = kad::Record {
        key: node_record_key(&attacker_bls),
        value: encode(&forged_record),
        publisher: Some(victim_peer_id),
        expires: None,
    };
    assert!(network.peer_record_valid(&forged).is_none());

    // The handler can reject the forged put with an error; only its effect is checked here.
    let _forged_put = network.process_kad_put_request(PeerId::random(), forged);
    assert_ne!(
        network.swarm.behaviour().peer_manager.peer_to_bls(&victim_peer_id),
        Some(attacker_bls)
    );
    Ok(())
}

/// A gossip validation ticket reports one verdict at most, and a ticket dropped without a
/// verdict reports `Ignore` (#1772).
#[tokio::test]
async fn gossip_validation_reports_each_verdict_once() -> eyre::Result<()> {
    let (sender, mut commands) =
        mpsc::channel::<NetworkCommand<TestWorkerRequest, TestWorkerResponse>>(4);
    let source = PeerId::random();
    let ticket = |id: &[u8]| {
        GossipValidation::new(gossipsub::MessageId::from(id.to_vec()), source, sender.clone())
    };

    // a ticket dropped without a verdict reports `Ignore` for its message and relayer
    drop(ticket(b"dropped"));
    assert!(matches!(
        commands.try_recv(),
        Ok(NetworkCommand::ReportGossipValidation {
            message_id,
            propagation_source,
            verdict: GossipVerdict::Ignore,
        }) if message_id == gossipsub::MessageId::from(b"dropped".to_vec())
            && propagation_source == source
    ));

    // `accept` reports `Accept`; a later `reject` and the drop report nothing
    let mut accepted = ticket(b"accepted");
    assert!(accepted.is_pending());
    accepted.accept().await;
    assert!(!accepted.is_pending());
    assert!(matches!(
        commands.try_recv(),
        Ok(NetworkCommand::ReportGossipValidation { verdict: GossipVerdict::Accept, .. })
    ));
    accepted.reject().await;
    drop(accepted);
    assert!(commands.try_recv().is_err(), "a ticket reports one verdict at most");

    // `reject` reports `Reject`; the drop after it reports nothing
    let mut rejected = ticket(b"rejected");
    rejected.reject().await;
    assert!(matches!(
        commands.try_recv(),
        Ok(NetworkCommand::ReportGossipValidation { verdict: GossipVerdict::Reject, .. })
    ));
    drop(rejected);
    assert!(commands.try_recv().is_err(), "a rejected ticket reports nothing on drop");

    // a detached ticket reports nothing
    drop(GossipValidation::<TestWorkerRequest, TestWorkerResponse>::detached());
    assert!(commands.try_recv().is_err(), "a detached ticket reports nothing");
    Ok(())
}

/// An accepted gossip event that never reaches the application drops its ticket, and the
/// ticket reports `Ignore` for the held message. Gossipsub then never forwards a message this
/// node did not verify (#1772). The swarm passes the reported verdict to gossipsub in the
/// `ReportGossipValidation` command arm.
#[tokio::test]
async fn dropped_gossip_event_reports_ignore() -> eyre::Result<()> {
    let (sender, mut commands) =
        mpsc::channel::<NetworkCommand<TestWorkerRequest, TestWorkerResponse>>(1);
    let message_id = gossipsub::MessageId::from(b"shed-gossip".to_vec());
    let source = PeerId::random();
    let event: NetworkEvent<TestWorkerRequest, TestWorkerResponse> = accepted_gossip_event(
        test_gossip_message(),
        None,
        None,
        GossipValidation::new(message_id.clone(), source, sender),
    );
    // the application side of the event stream is closed, as at an epoch boundary
    let (events, closed) = mpsc::channel(1);
    drop(closed);
    assert!(events.try_send(event).is_err(), "a closed event stream refuses the event");
    assert!(matches!(
        commands.try_recv(),
        Ok(NetworkCommand::ReportGossipValidation {
            message_id: reported,
            propagation_source,
            verdict: GossipVerdict::Ignore,
        }) if reported == message_id && propagation_source == source
    ));
    Ok(())
}
