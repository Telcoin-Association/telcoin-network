//! Primary tests

use crate::{
    error::PrimaryNetworkError,
    network::{
        handler::{RequestHandler, RequestedParents},
        PrimaryResponse, WorkerReceiverHandler,
    },
    state_sync::StateSynchronizer,
    ConsensusBus,
};
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    num::NonZeroUsize,
    sync::Arc,
    time::Duration,
};
use tempfile::TempDir;
use tn_network_types::{
    MockPrimaryToWorkerClient, WorkerOthersBatchMessage, WorkerOwnBatchMessage,
    WorkerToPrimaryClient,
};
use tn_primary::test_utils::make_optimal_signed_certificates;
use tn_reth::test_utils::fixture_batch_with_transactions;
use tn_storage::{consensus::ConsensusChain, mem_db::MemDatabase, CertificateStore, PayloadStore};
use tn_test_utils_committee::CommitteeFixture;
use tn_types::{
    error::HeaderError, now, now_ms, BlockNumHash, BlsPublicKey, Certificate, Committee,
    ConsensusHeaderDigest, ConsensusNumHash, ExecHeader, Hash as _, Header, HeaderDigest,
    SealedHeader, SignatureVerificationState, TaskManager, TnReceiver, B256,
};
use tokio::time::timeout;

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn test_request_vote_too_new() {
    const NUM_PARENTS: usize = 10;
    let fixture = CommitteeFixture::builder(MemDatabase::default)
        .randomize_ports(true)
        .committee_size(NonZeroUsize::new(NUM_PARENTS).unwrap())
        .build();
    let target = fixture.authorities().next().unwrap();
    let author = fixture.authorities().nth(2).unwrap();
    let author_id = author.id();
    let author_peer = *author.authority().protocol_key();

    let cb = ConsensusBus::new();
    let temp_dir = TempDir::new().unwrap();
    let consensus_chain =
        ConsensusChain::new_for_test(temp_dir.path().to_owned(), fixture.committee())
            .await
            .unwrap();
    // Need a dummy parent so we can request a vote.
    let dummy_parent = SealedHeader::seal_slow(ExecHeader::default());
    cb.app().recent_blocks().send_modify(|blocks| {
        blocks.push_latest(
            0,
            ConsensusNumHash::new(0, ConsensusHeaderDigest::default()),
            Some(dummy_parent),
        )
    });
    let task_manager = TaskManager::default();
    let synchronizer =
        StateSynchronizer::new(target.consensus_config(), cb.clone(), task_manager.get_spawner());
    synchronizer.spawn(&task_manager);
    let handler = RequestHandler::new(
        target.consensus_config(),
        cb.app().clone(),
        synchronizer.clone(),
        consensus_chain,
    );

    // Make some mock certificates that are parents of our new header.
    let committee: Committee = fixture.committee();
    let genesis =
        Certificate::genesis(&committee).iter().map(|x| x.digest()).collect::<BTreeSet<_>>();
    let ids: Vec<_> = fixture.authorities().map(|a| (a.id(), a.keypair().copy())).collect();
    let (certificates, _next_parents) =
        make_optimal_signed_certificates(1..=3, &genesis, &committee, ids.as_slice());
    let all_certificates = certificates.into_iter().collect::<Vec<_>>();
    let round_2_certs = all_certificates[NUM_PARENTS..(NUM_PARENTS * 2)].to_vec();

    // Create a test header.
    let test_header = author
        .header_builder_at_round(&fixture.committee(), 100) // Need to be bigger than the gc window
        .author(author_id)
        .latest_execution_block(BlockNumHash::default()) // dummy_hash would be correct here but this is the test...
        .parents(round_2_certs.iter().map(|c| c.digest()).collect())
        .with_payload_batch(&fixture_batch_with_transactions(10), 0)
        .build();

    // Trying to build on off of a missing execution block, will be an error.
    let result =
        timeout(Duration::from_secs(5), handler.vote(author_peer, test_header, Vec::new())).await;
    let result = result.unwrap();
    assert!(
        matches!(result, Err(PrimaryNetworkError::InvalidHeader(HeaderError::TooNew { .. }))),
        "{result:?}"
    );
}

/// Regression for #789: a committee member can craft its own round-0 header (the Vote path is
/// committee-gated). Before the fix, `check_for_missing_parents` evaluated `header.round() - 1`
/// at round 0, wrapping to `u32::MAX` on the release binary and leaving a stale
/// `(u32::MAX, digest)` requested-parent entry. The header is now rejected before parent tracking,
/// so no underflow occurs and no stale state is left behind.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn test_request_vote_round_zero_rejected() {
    const NUM_PARENTS: usize = 10;
    let fixture = CommitteeFixture::builder(MemDatabase::default)
        .randomize_ports(true)
        .committee_size(NonZeroUsize::new(NUM_PARENTS).unwrap())
        .build();
    let target = fixture.authorities().next().unwrap();
    let author = fixture.authorities().nth(2).unwrap();
    let author_id = author.id();
    let author_peer = *author.authority().protocol_key();

    let cb = ConsensusBus::new();
    let temp_dir = TempDir::new().unwrap();
    let consensus_chain =
        ConsensusChain::new_for_test(temp_dir.path().to_owned(), fixture.committee())
            .await
            .unwrap();
    // Need a dummy parent so we can request a vote.
    let dummy_parent = SealedHeader::seal_slow(ExecHeader::default());
    cb.app().recent_blocks().send_modify(|blocks| {
        blocks.push_latest(
            0,
            ConsensusNumHash::new(0, ConsensusHeaderDigest::default()),
            Some(dummy_parent),
        )
    });
    let task_manager = TaskManager::default();
    let synchronizer =
        StateSynchronizer::new(target.consensus_config(), cb.clone(), task_manager.get_spawner());
    synchronizer.spawn(&task_manager);
    let handler = RequestHandler::new(
        target.consensus_config(),
        cb.app().clone(),
        synchronizer.clone(),
        consensus_chain,
    );

    // Mock certificates to use as (bogus) parent digests on the crafted header.
    let committee: Committee = fixture.committee();
    let genesis =
        Certificate::genesis(&committee).iter().map(|x| x.digest()).collect::<BTreeSet<_>>();
    let ids: Vec<_> = fixture.authorities().map(|a| (a.id(), a.keypair().copy())).collect();
    let (certificates, _next_parents) =
        make_optimal_signed_certificates(1..=3, &genesis, &committee, ids.as_slice());
    let all_certificates = certificates.into_iter().collect::<Vec<_>>();
    let round_2_certs = all_certificates[NUM_PARENTS..(NUM_PARENTS * 2)].to_vec();

    // Craft a self-consistent round-0 header with non-empty parents, mirroring the attack shape.
    let test_header = author
        .header_builder(&fixture.committee())
        .author(author_id)
        .round(0)
        .latest_execution_block(BlockNumHash::default())
        .parents(round_2_certs.iter().map(|c| c.digest()).collect())
        .with_payload_batch(&fixture_batch_with_transactions(10), 0)
        .build();

    // The round-0 header is rejected before parent tracking: no underflow, no stale entry.
    let result =
        timeout(Duration::from_secs(5), handler.vote(author_peer, test_header, Vec::new())).await;
    let result = result.unwrap();
    assert!(
        matches!(result, Err(PrimaryNetworkError::InvalidHeader(HeaderError::InvalidRound(_)))),
        "{result:?}"
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn test_request_vote_has_missing_execution_block() {
    const NUM_PARENTS: usize = 10;
    let fixture = CommitteeFixture::builder(MemDatabase::default)
        .randomize_ports(true)
        .committee_size(NonZeroUsize::new(NUM_PARENTS).unwrap())
        .build();
    let target = fixture.authorities().next().unwrap();
    let author = fixture.authorities().nth(2).unwrap();
    let author_id = author.id();
    let author_peer = *author.authority().protocol_key();

    let certificate_store = target.consensus_config().node_storage().clone();
    let payload_store = target.consensus_config().node_storage().clone();

    let cb = ConsensusBus::new();
    let temp_dir = TempDir::new().unwrap();
    let consensus_chain =
        ConsensusChain::new_for_test(temp_dir.path().to_owned(), fixture.committee())
            .await
            .unwrap();
    // Need a dummy parent so we can request a vote.
    let dummy_parent = SealedHeader::seal_slow(ExecHeader::default());
    cb.app().recent_blocks().send_modify(|blocks| {
        blocks.push_latest(
            0,
            ConsensusNumHash::new(0, ConsensusHeaderDigest::default()),
            Some(dummy_parent),
        )
    });
    let task_manager = TaskManager::default();
    let synchronizer =
        StateSynchronizer::new(target.consensus_config(), cb.clone(), task_manager.get_spawner());
    synchronizer.spawn(&task_manager);
    let handler = RequestHandler::new(
        target.consensus_config(),
        cb.app().clone(),
        synchronizer.clone(),
        consensus_chain,
    );

    // Make some mock certificates that are parents of our new header.
    let committee: Committee = fixture.committee();
    let genesis =
        Certificate::genesis(&committee).iter().map(|x| x.digest()).collect::<BTreeSet<_>>();
    let ids: Vec<_> = fixture.authorities().map(|a| (a.id(), a.keypair().copy())).collect();
    let (certificates, _next_parents) =
        make_optimal_signed_certificates(1..=3, &genesis, &committee, ids.as_slice());
    let all_certificates = certificates.into_iter().collect::<Vec<_>>();
    let round_2_certs = all_certificates[NUM_PARENTS..(NUM_PARENTS * 2)].to_vec();
    let round_2_parents = round_2_certs[..(NUM_PARENTS / 2)].to_vec();

    // Create a test header.
    let test_header = author
        .header_builder_at_round(&fixture.committee(), 3)
        .author(author_id)
        .latest_execution_block(BlockNumHash::default()) // dummy_hash would be correct here but this is the test...
        .parents(round_2_certs.iter().map(|c| c.digest()).collect())
        .with_payload_batch(&fixture_batch_with_transactions(10), 0)
        .build();

    // Write some certificates from round 2 into the store, and leave out the rest to test
    // headers with some parents but not all available. Round 1 certificates should be written
    // into the storage as parents of round 2 certificates. But to test phase 2 they are left out.
    for cert in round_2_parents {
        for (digest, worker_id) in cert.header().payload() {
            payload_store.write_payload(digest, worker_id).unwrap();
        }
        certificate_store.write(cert.clone()).unwrap();
    }

    // Trying to build on off of a missing execution block, will be an error.
    let result =
        timeout(Duration::from_secs(5), handler.vote(author_peer, test_header, Vec::new())).await;
    let result = result.unwrap();
    assert!(result.is_err(), "{result:?}");
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn test_request_vote_older_execution_block() {
    const NUM_PARENTS: usize = 10;
    let fixture = CommitteeFixture::builder(MemDatabase::default)
        .randomize_ports(true)
        .committee_size(NonZeroUsize::new(NUM_PARENTS).unwrap())
        .build();
    let target = fixture.authorities().next().unwrap();
    let author = fixture.authorities().nth(2).unwrap();
    let author_id = author.id();
    let author_peer = *author.authority().protocol_key();

    let certificate_store = target.consensus_config().node_storage().clone();
    let payload_store = target.consensus_config().node_storage().clone();

    let cb = ConsensusBus::new();
    let temp_dir = TempDir::new().unwrap();
    let consensus_chain =
        ConsensusChain::new_for_test(temp_dir.path().to_owned(), fixture.committee())
            .await
            .unwrap();
    // Need a dummy parent so we can request a vote.
    let dummy_parent = SealedHeader::seal_slow(ExecHeader::default());
    let dummy_hash = dummy_parent.hash();
    // This will be an "older" execution block, test this still works.
    cb.app().recent_blocks().send_modify(|blocks| {
        blocks.push_latest(
            0,
            ConsensusNumHash::new(0, ConsensusHeaderDigest::default()),
            Some(dummy_parent),
        )
    });
    let mut dummy = ExecHeader { nonce: 110_u64.into(), ..Default::default() };
    dummy.nonce = 110_u64.into();
    cb.app().recent_blocks().send_modify(|blocks| {
        blocks.push_latest(
            0,
            ConsensusNumHash::new(0, ConsensusHeaderDigest::default()),
            Some(SealedHeader::seal_slow(dummy)),
        )
    });
    dummy = ExecHeader { nonce: 120_u64.into(), ..Default::default() };
    cb.app().recent_blocks().send_modify(|blocks| {
        blocks.push_latest(
            0,
            ConsensusNumHash::new(0, ConsensusHeaderDigest::default()),
            Some(SealedHeader::seal_slow(dummy)),
        )
    });
    let task_manager = TaskManager::default();
    let synchronizer =
        StateSynchronizer::new(target.consensus_config(), cb.clone(), task_manager.get_spawner());
    synchronizer.spawn(&task_manager);
    let handler = RequestHandler::new(
        target.consensus_config(),
        cb.app().clone(),
        synchronizer.clone(),
        consensus_chain,
    );

    // Make some mock certificates that are parents of our new header.
    let committee: Committee = fixture.committee();
    let genesis =
        Certificate::genesis(&committee).iter().map(|x| x.digest()).collect::<BTreeSet<_>>();
    let ids: Vec<_> = fixture.authorities().map(|a| (a.id(), a.keypair().copy())).collect();
    let (certificates, _next_parents) =
        make_optimal_signed_certificates(1..=3, &genesis, &committee, ids.as_slice());
    let all_certificates = certificates.into_iter().collect::<Vec<_>>();
    let round_2_certs = all_certificates[NUM_PARENTS..(NUM_PARENTS * 2)].to_vec();
    let round_2_parents = round_2_certs[..(NUM_PARENTS / 2)].to_vec();

    // Create a test header.
    let test_header = author
        .header_builder_at_round(&fixture.committee(), 3)
        .author(author_id)
        .latest_execution_block(BlockNumHash::new(0, dummy_hash))
        .parents(round_2_certs.iter().map(|c| c.digest()).collect())
        .with_payload_batch(&fixture_batch_with_transactions(10), 0)
        .build();

    // Write some certificates from round 2 into the store, and leave out the rest to test
    // headers with some parents but not all available. Round 1 certificates should be written
    // into the storage as parents of round 2 certificates. But to test phase 2 they are left out.
    for cert in round_2_parents {
        for (digest, worker_id) in cert.header().payload() {
            payload_store.write_payload(digest, worker_id).unwrap();
        }
        certificate_store.write(cert.clone()).unwrap();
    }

    cb.app().committed_round_updates().send_replace(2);
    // Trying to build on off of a missing execution block, will be an error.
    let result =
        timeout(Duration::from_secs(5), handler.vote(author_peer, test_header, Vec::new())).await;
    let result = result.unwrap();
    assert!(result.is_ok(), "{result:?}");
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn test_request_vote_has_missing_parents() {
    const NUM_PARENTS: usize = 10;
    let fixture = CommitteeFixture::builder(MemDatabase::default)
        .randomize_ports(true)
        .committee_size(NonZeroUsize::new(NUM_PARENTS).unwrap())
        .build();
    let target = fixture.authorities().next().unwrap();
    let author = fixture.authorities().nth(2).unwrap();
    let author_id = author.id();
    let author_peer = *author.authority().protocol_key();

    let certificate_store = target.consensus_config().node_storage().clone();
    let payload_store = target.consensus_config().node_storage().clone();

    let cb = ConsensusBus::new();
    let temp_dir = TempDir::new().unwrap();
    let consensus_chain =
        ConsensusChain::new_for_test(temp_dir.path().to_owned(), fixture.committee())
            .await
            .unwrap();
    // Need a dummy parent so we can request a vote.
    let dummy_parent = SealedHeader::seal_slow(ExecHeader::default());
    let dummy_hash = dummy_parent.hash();
    cb.app().recent_blocks().send_modify(|blocks| {
        blocks.push_latest(
            0,
            ConsensusNumHash::new(0, ConsensusHeaderDigest::default()),
            Some(dummy_parent),
        )
    });
    let task_manager = TaskManager::default();
    let synchronizer =
        StateSynchronizer::new(target.consensus_config(), cb.clone(), task_manager.get_spawner());
    synchronizer.spawn(&task_manager);
    let handler = RequestHandler::new(
        target.consensus_config(),
        cb.app().clone(),
        synchronizer.clone(),
        consensus_chain,
    );

    // Make some mock certificates that are parents of our new header.
    let committee: Committee = fixture.committee();
    let genesis =
        Certificate::genesis(&committee).iter().map(|x| x.digest()).collect::<BTreeSet<_>>();
    let ids: Vec<_> = fixture.authorities().map(|a| (a.id(), a.keypair().copy())).collect();
    let (certificates, _next_parents) =
        make_optimal_signed_certificates(1..=3, &genesis, &committee, ids.as_slice());
    let all_certificates = certificates.into_iter().collect::<Vec<_>>();
    let round_2_certs = all_certificates[NUM_PARENTS..(NUM_PARENTS * 2)].to_vec();
    let round_2_parents = round_2_certs[..(NUM_PARENTS / 2)].to_vec();
    let round_2_missing = round_2_certs[(NUM_PARENTS / 2)..].to_vec();

    // Create a test header.
    let test_header = author
        .header_builder_at_round(&fixture.committee(), 2)
        .author(author_id)
        .latest_execution_block(BlockNumHash::new(0, dummy_hash))
        .parents(round_2_certs.iter().map(|c| c.digest()).collect())
        .with_payload_batch(&fixture_batch_with_transactions(10), 0)
        .build();

    // Write some certificates from round 2 into the store, and leave out the rest to test
    // headers with some parents but not all available. Round 1 certificates should be written
    // into the storage as parents of round 2 certificates. But to test phase 2 they are left out.
    for cert in round_2_parents {
        for (digest, worker_id) in cert.header().payload() {
            payload_store.write_payload(digest, worker_id).unwrap();
        }
        certificate_store.write(cert.clone()).unwrap();
    }

    cb.app().committed_round_updates().send_replace(1);
    // TEST PHASE 1: Handler should report missing parent certificates to caller.
    let missing = if let PrimaryResponse::MissingParents(missing) =
        handler.vote(author_peer, test_header.clone(), Vec::new()).await.unwrap()
    {
        missing
    } else {
        panic!("Response not missing!");
    };

    let expected_missing: HashSet<_> = round_2_missing.iter().map(|c| c.digest()).collect();
    let received_missing: HashSet<_> = missing.into_iter().collect();
    assert_eq!(expected_missing, received_missing);

    // TEST PHASE 2: Handler should re-issue the same MissingParents when proposer retries with
    // empty parents (fresh request). This avoids a deadlock where the proposer's certifier
    // restarts and the cached state causes a fatal WrongNumberOfParents error.
    let result =
        timeout(Duration::from_secs(5), handler.vote(author_peer, test_header.clone(), Vec::new()))
            .await;
    let missing2 = if let Ok(Ok(PrimaryResponse::MissingParents(missing))) = result {
        missing
    } else {
        panic!("Expected MissingParents response on retry, got: {result:?}");
    };
    // Should re-issue the same missing parents as before.
    let received_missing2: HashSet<_> = missing2.into_iter().collect();
    assert_eq!(expected_missing, received_missing2);

    // TEST PHASE 3: With the MissingParents state still cached, a fresh empty-parents request
    // continues to re-issue MissingParents (proposer is expected to provide them).
    // Increase round threshold to simulate header becoming old, but the cached MissingParents
    // state means the handler still re-issues the same request before TooOld is checked.
    cb.app().primary_round_updates().send_replace(100);
    let result =
        timeout(Duration::from_secs(5), handler.vote(author_peer, test_header, Vec::new()))
            .await
            .unwrap();
    assert!(
        matches!(result, Ok(PrimaryResponse::MissingParents(_))),
        "Expected MissingParents on retry, got: {result:?}"
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn test_request_vote_accept_missing_parents() {
    const NUM_PARENTS: usize = 10;
    let fixture = CommitteeFixture::builder(MemDatabase::default)
        .randomize_ports(true)
        .committee_size(NonZeroUsize::new(NUM_PARENTS).unwrap())
        .build();
    let target = fixture.authorities().next().unwrap();
    let author = fixture.authorities().nth(2).unwrap();
    let author_id = author.id();
    let author_peer = *author.authority().protocol_key();

    let certificate_store = target.consensus_config().node_storage().clone();
    let payload_store = target.consensus_config().node_storage().clone();

    let cb = ConsensusBus::new();
    let temp_dir = TempDir::new().unwrap();
    let consensus_chain =
        ConsensusChain::new_for_test(temp_dir.path().to_owned(), fixture.committee())
            .await
            .unwrap();
    // Need a dummy parent so we can request a vote.
    let dummy_parent = SealedHeader::seal_slow(ExecHeader::default());
    let dummy_hash = dummy_parent.hash();
    cb.app().recent_blocks().send_modify(|blocks| {
        blocks.push_latest(
            0,
            ConsensusNumHash::new(0, ConsensusHeaderDigest::default()),
            Some(dummy_parent),
        )
    });
    let task_manager = TaskManager::default();
    let synchronizer =
        StateSynchronizer::new(target.consensus_config(), cb.clone(), task_manager.get_spawner());
    synchronizer.spawn(&task_manager);
    let handler = RequestHandler::new(
        target.consensus_config(),
        cb.app().clone(),
        synchronizer.clone(),
        consensus_chain,
    );

    // Make some mock certificates that are parents of our new header.
    let committee: Committee = fixture.committee();
    let genesis =
        Certificate::genesis(&committee).iter().map(|x| x.digest()).collect::<BTreeSet<_>>();
    let ids: Vec<_> = fixture.authorities().map(|a| (a.id(), a.keypair().copy())).collect();
    let (certificates, _next_parents) =
        make_optimal_signed_certificates(1..=3, &genesis, &committee, ids.as_slice());

    let all_certificates = certificates.into_iter().collect::<Vec<_>>();
    let round_1_certs = all_certificates[..NUM_PARENTS].to_vec();
    let round_2_certs = all_certificates[NUM_PARENTS..(NUM_PARENTS * 2)].to_vec();
    let round_2_parents = round_2_certs[..(NUM_PARENTS / 2)].to_vec();
    let round_2_missing = round_2_certs[(NUM_PARENTS / 2)..].to_vec();

    // Create a test header.
    let test_header = author
        .header_builder_at_round(&fixture.committee(), 3)
        .author(author_id)
        .parents(round_2_certs.iter().map(|c| c.digest()).collect())
        .latest_execution_block(BlockNumHash::new(0, dummy_hash))
        .with_payload_batch(&fixture_batch_with_transactions(10), 0)
        .build();

    // Populate all round 1 certificates and some round 2 certificates into the storage.
    // The new header will have some round 2 certificates missing as parents, but these parents
    // should be able to get accepted.
    for cert in round_1_certs {
        for (digest, worker_id) in cert.header().payload() {
            payload_store.write_payload(digest, worker_id).unwrap();
        }
        certificate_store.write(cert.clone()).unwrap();
    }
    for cert in round_2_parents {
        for (digest, worker_id) in cert.header().payload() {
            payload_store.write_payload(digest, worker_id).unwrap();
        }
        certificate_store.write(cert.clone()).unwrap();
    }
    // Populate new header payload so they don't have to be retrieved.
    for (digest, worker_id) in test_header.payload() {
        payload_store.write_payload(digest, worker_id).unwrap();
    }

    cb.app().committed_round_updates().send_replace(2);
    // TEST PHASE 1: Handler should report missing parent certificates to caller.
    let missing = if let PrimaryResponse::MissingParents(missing) =
        handler.vote(author_peer, test_header.clone(), Vec::new()).await.unwrap()
    {
        missing
    } else {
        panic!("Response not missing!");
    };

    let expected_missing: HashSet<_> = round_2_missing.iter().map(|c| c.digest()).collect();
    let received_missing: HashSet<_> = missing.into_iter().collect();
    assert_eq!(expected_missing, received_missing);

    // TEST PHASE 2: Handler should process missing parent certificates and succeed.
    let result =
        timeout(Duration::from_secs(5), handler.vote(author_peer, test_header, round_2_missing))
            .await
            .unwrap();
    assert!(result.is_ok(), "{result:?}");
}

/// Every author whose header cites a missing parent is recorded for it, and the gc keeps the
/// round at the limit (issue #1797).
#[test]
fn test_requested_parents_records_every_citing_author() {
    let fixture = CommitteeFixture::builder(MemDatabase::default).randomize_ports(true).build();
    let committee: Committee = fixture.committee();
    let mut digests = Certificate::genesis(&committee).into_iter().map(|x| x.digest());
    let digest = digests.next().unwrap();
    let other_digest = digests.next().unwrap();
    let mut ids = fixture.authorities().map(|a| a.id());
    let first = ids.next().unwrap();
    let second = ids.next().unwrap();

    let mut requested = RequestedParents::default();
    requested.record(4, digest, &first);
    requested.record(4, digest, &second);

    // both citing authors may supply the parent; nobody may supply a parent it was not asked for
    assert!(requested.asked(4, digest, &first));
    assert!(requested.asked(4, digest, &second));
    assert!(!requested.asked(4, other_digest, &first));
    assert!(!requested.asked(5, digest, &first));

    // gc keeps the round at the limit and drops the rounds below it
    requested.record(5, digest, &first);
    requested.drop_below(5);
    assert!(!requested.asked(4, digest, &first));
    assert!(requested.asked(5, digest, &first));
}

/// A parent cited first by an author that never supplies it is still requested from, and
/// accepted from, every later author whose header cites it (issue #1797), and never accepted from
/// an author this node did not ask for it.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn test_request_vote_missing_parent_supplied_by_any_citing_author() {
    const NUM_PARENTS: usize = 10;
    let fixture = CommitteeFixture::builder(MemDatabase::default)
        .randomize_ports(true)
        .committee_size(NonZeroUsize::new(NUM_PARENTS).unwrap())
        .build();
    let target = fixture.authorities().next().unwrap();
    // the author that cites the parents first and never supplies them
    let withholder = fixture.authorities().nth(1).unwrap();
    let withholder_id = withholder.id();
    let withholder_peer = *withholder.authority().protocol_key();
    // the honest author that cites the same parents and supplies them
    let author = fixture.authorities().nth(2).unwrap();
    let author_id = author.id();
    let author_peer = *author.authority().protocol_key();

    let certificate_store = target.consensus_config().node_storage().clone();
    let payload_store = target.consensus_config().node_storage().clone();

    let cb = ConsensusBus::new();
    let temp_dir = TempDir::new().unwrap();
    let consensus_chain =
        ConsensusChain::new_for_test(temp_dir.path().to_owned(), fixture.committee())
            .await
            .unwrap();
    // Need a dummy parent so we can request a vote.
    let dummy_parent = SealedHeader::seal_slow(ExecHeader::default());
    let dummy_hash = dummy_parent.hash();
    cb.app().recent_blocks().send_modify(|blocks| {
        blocks.push_latest(
            0,
            ConsensusNumHash::new(0, ConsensusHeaderDigest::default()),
            Some(dummy_parent),
        )
    });
    let task_manager = TaskManager::default();
    let synchronizer =
        StateSynchronizer::new(target.consensus_config(), cb.clone(), task_manager.get_spawner());
    synchronizer.spawn(&task_manager);
    let handler = RequestHandler::new(
        target.consensus_config(),
        cb.app().clone(),
        synchronizer.clone(),
        consensus_chain,
    );

    // Make some mock certificates that are parents of both new headers.
    let committee: Committee = fixture.committee();
    let genesis =
        Certificate::genesis(&committee).iter().map(|x| x.digest()).collect::<BTreeSet<_>>();
    let ids: Vec<_> = fixture.authorities().map(|a| (a.id(), a.keypair().copy())).collect();
    let (certificates, _next_parents) =
        make_optimal_signed_certificates(1..=3, &genesis, &committee, ids.as_slice());
    let all_certificates = certificates.into_iter().collect::<Vec<_>>();
    let round_1_certs = all_certificates[..NUM_PARENTS].to_vec();
    let round_2_certs = all_certificates[NUM_PARENTS..(NUM_PARENTS * 2)].to_vec();
    let round_2_parents = round_2_certs[..(NUM_PARENTS / 2)].to_vec();
    let round_2_missing = round_2_certs[(NUM_PARENTS / 2)..].to_vec();
    let expected_missing: HashSet<_> = round_2_missing.iter().map(|c| c.digest()).collect();

    // Both authors cite the same round 2 parents.
    let withholder_header = withholder
        .header_builder_at_round(&fixture.committee(), 3)
        .author(withholder_id)
        .parents(round_2_certs.iter().map(|c| c.digest()).collect())
        .latest_execution_block(BlockNumHash::new(0, dummy_hash))
        .with_payload_batch(&fixture_batch_with_transactions(10), 0)
        .build();
    let author_header = author
        .header_builder_at_round(&fixture.committee(), 3)
        .author(author_id)
        .parents(round_2_certs.iter().map(|c| c.digest()).collect())
        .latest_execution_block(BlockNumHash::new(0, dummy_hash))
        .with_payload_batch(&fixture_batch_with_transactions(10), 0)
        .build();

    // Populate all round 1 certificates and half of the round 2 certificates, so both headers
    // have the same round 2 parents missing.
    round_1_certs.iter().chain(round_2_parents.iter()).for_each(|cert| {
        cert.header().payload().iter().for_each(|(digest, worker_id)| {
            payload_store.write_payload(digest, worker_id).unwrap();
        });
        certificate_store.write(cert.clone()).unwrap();
    });
    // Populate the honest header's payload so it does not have to be retrieved.
    author_header.payload().iter().for_each(|(digest, worker_id)| {
        payload_store.write_payload(digest, worker_id).unwrap();
    });

    cb.app().committed_round_updates().send_replace(2);

    // TEST PHASE 1: the withholder cites the parents first and is told which ones are missing.
    // It never supplies them.
    let missing = if let PrimaryResponse::MissingParents(missing) =
        handler.vote(withholder_peer, withholder_header, Vec::new()).await.unwrap()
    {
        missing
    } else {
        panic!("Response not missing!");
    };
    let received_missing: HashSet<_> = missing.into_iter().collect();
    assert_eq!(expected_missing, received_missing);

    // TEST PHASE 2: the honest author cites the same parents and must be told the same missing
    // parents, although another author cited them first. Before the fix the reply was empty, so
    // the handler waited for the parents until the vote timeout.
    let response = timeout(
        Duration::from_secs(5),
        handler.vote(author_peer, author_header.clone(), Vec::new()),
    )
    .await
    .unwrap()
    .unwrap();
    let response_debug = format!("{response:?}");
    let missing = if let PrimaryResponse::MissingParents(missing) = response {
        missing
    } else {
        panic!("Expected MissingParents for the second citing author, got: {response_debug}");
    };
    let received_missing: HashSet<_> = missing.into_iter().collect();
    assert_eq!(expected_missing, received_missing);

    // TEST PHASE 3: an author this node never asked attaches the missing parents, and a round 3
    // certificate no header cites, to its first request. Nothing it attaches is processed, so its
    // vote waits for parents that never arrive and times out, and none of them is stored.
    let outsider = fixture.authorities().nth(3).unwrap();
    let outsider_header = outsider
        .header_builder_at_round(&fixture.committee(), 3)
        .author(outsider.id())
        .parents(round_2_certs.iter().map(|c| c.digest()).collect())
        .latest_execution_block(BlockNumHash::new(0, dummy_hash))
        .with_payload_batch(&fixture_batch_with_transactions(10), 0)
        .build();
    outsider_header.payload().iter().for_each(|(digest, worker_id)| {
        payload_store.write_payload(digest, worker_id).unwrap();
    });
    let uncited = all_certificates[NUM_PARENTS * 2].clone();
    assert_eq!(uncited.round(), 3);
    let attached: Vec<_> = round_2_missing.iter().cloned().chain([uncited.clone()]).collect();
    let response = timeout(
        Duration::from_secs(10),
        handler.vote(*outsider.authority().protocol_key(), outsider_header, attached),
    )
    .await
    .unwrap();
    assert!(matches!(response, Err(PrimaryNetworkError::Timeout(_))), "{response:?}");
    for digest in expected_missing.iter().chain([uncited.digest()].iter()) {
        assert!(!certificate_store.contains(digest).unwrap(), "{digest:?} was processed");
    }

    // TEST PHASE 4: the parents the honest author attaches are accepted and the vote is cast.
    // Before the fix they were dropped because another author was recorded as their only owner.
    let response =
        timeout(Duration::from_secs(5), handler.vote(author_peer, author_header, round_2_missing))
            .await
            .unwrap()
            .unwrap();
    assert!(matches!(response, PrimaryResponse::Vote(_)), "{response:?}");
}

/// A voter whose store holds half of the round 2 certificates and no round 1 certificate.
///
/// Every round 3 header from [`Self::header`] cites all round 2 certificates, so the voter asks
/// its author for the other half. Those parents verify, but their own round 1 parents are
/// missing, so the certificate manager parks them as pending until the round 1 certificates
/// arrive. The certificate fetcher has no subscriber here, so parking a parent fetches nothing.
struct PendingParentVoter {
    fixture: CommitteeFixture<MemDatabase>,
    handler: RequestHandler<MemDatabase>,
    synchronizer: StateSynchronizer<MemDatabase>,
    certificate_store: MemDatabase,
    /// Every round 1 certificate; none is stored.
    round_1_certs: Vec<Certificate>,
    /// Every round 2 certificate.
    round_2_certs: Vec<Certificate>,
    /// The round 2 certificates the voter does not hold.
    round_2_missing: Vec<Certificate>,
    dummy_hash: B256,
    _task_manager: TaskManager,
    _temp_dir: TempDir,
}

impl PendingParentVoter {
    const NUM_PARENTS: usize = 10;

    async fn new() -> Self {
        let fixture = CommitteeFixture::builder(MemDatabase::default)
            .randomize_ports(true)
            .committee_size(NonZeroUsize::new(Self::NUM_PARENTS).unwrap())
            .build();
        let target = fixture.authorities().next().unwrap();
        let certificate_store = target.consensus_config().node_storage().clone();

        let cb = ConsensusBus::new();
        let temp_dir = TempDir::new().unwrap();
        let consensus_chain =
            ConsensusChain::new_for_test(temp_dir.path().to_owned(), fixture.committee())
                .await
                .unwrap();
        // Need a dummy parent so we can request a vote.
        let dummy_parent = SealedHeader::seal_slow(ExecHeader::default());
        let dummy_hash = dummy_parent.hash();
        cb.app().recent_blocks().send_modify(|blocks| {
            blocks.push_latest(
                0,
                ConsensusNumHash::new(0, ConsensusHeaderDigest::default()),
                Some(dummy_parent),
            )
        });
        let task_manager = TaskManager::default();
        let synchronizer = StateSynchronizer::new(
            target.consensus_config(),
            cb.clone(),
            task_manager.get_spawner(),
        );
        synchronizer.spawn(&task_manager);
        let handler = RequestHandler::new(
            target.consensus_config(),
            cb.app().clone(),
            synchronizer.clone(),
            consensus_chain,
        );

        let committee: Committee = fixture.committee();
        let genesis =
            Certificate::genesis(&committee).iter().map(|x| x.digest()).collect::<BTreeSet<_>>();
        let ids: Vec<_> = fixture.authorities().map(|a| (a.id(), a.keypair().copy())).collect();
        let (certificates, _next_parents) =
            make_optimal_signed_certificates(1..=3, &genesis, &committee, ids.as_slice());
        let all_certificates = certificates.into_iter().collect::<Vec<_>>();
        let round_1_certs = all_certificates[..Self::NUM_PARENTS].to_vec();
        let round_2_certs = all_certificates[Self::NUM_PARENTS..(Self::NUM_PARENTS * 2)].to_vec();
        let round_2_missing = round_2_certs[(Self::NUM_PARENTS / 2)..].to_vec();

        // store the first half of round 2 without its round 1 parents: only the round 3 header's
        // own parents are read back
        for cert in &round_2_certs[..(Self::NUM_PARENTS / 2)] {
            certificate_store.write(cert.clone()).unwrap();
        }
        cb.app().committed_round_updates().send_replace(2);

        Self {
            fixture,
            handler,
            synchronizer,
            certificate_store,
            round_1_certs,
            round_2_certs,
            round_2_missing,
            dummy_hash,
            _task_manager: task_manager,
            _temp_dir: temp_dir,
        }
    }

    /// A round 3 header by the authority at `index` that cites every round 2 certificate, with
    /// its payload stored at the voter, and the peer key of its author. Each call builds a header
    /// with a new payload, so a second call for one author gives a different header for the same
    /// round.
    fn header(&self, index: usize) -> (BlsPublicKey, Header) {
        let author = self.fixture.authorities().nth(index).unwrap();
        let header = author
            .header_builder_at_round(&self.fixture.committee(), 3)
            .author(author.id())
            .parents(self.round_2_certs.iter().map(|c| c.digest()).collect())
            .latest_execution_block(BlockNumHash::new(0, self.dummy_hash))
            .with_payload_batch(&fixture_batch_with_transactions(10), 0)
            .build();
        for (digest, worker_id) in header.payload() {
            self.certificate_store.write_payload(digest, worker_id).unwrap();
        }
        (*author.authority().protocol_key(), header)
    }

    /// The digests of the round 2 parents the voter does not hold.
    fn missing_digests(&self) -> HashSet<HeaderDigest> {
        self.round_2_missing.iter().map(|c| c.digest()).collect()
    }

    /// Whether the voter stores none of the missing round 2 parents but counts every one of them
    /// as known, which means the certificate manager holds them all as pending.
    async fn missing_parents_pending(&self, header: &Header) -> bool {
        let unknown = self.synchronizer.identify_unkown_parents(header).await.unwrap();
        let stored = self.missing_parents_stored();
        unknown.is_empty() && stored.iter().all(|stored| !stored)
    }

    /// Whether the voter stores each missing round 2 parent, in order.
    fn missing_parents_stored(&self) -> Vec<bool> {
        self.round_2_missing
            .iter()
            .map(|c| self.certificate_store.contains(&c.digest()).unwrap())
            .collect()
    }

    /// Deliver every round 1 certificate, as the fetch that parking a parent starts would. This
    /// unlocks the pending round 2 parents, which are then stored.
    async fn supply_round_1(&self) {
        self.synchronizer
            .process_fetched_certificates_in_parallel(self.round_1_certs.clone())
            .await
            .unwrap();
    }
}

/// An author that attaches a missing parent whose own parents the voter lacks gets a vote once
/// they arrive: the attached parent is parked as pending and the vote waits for it, instead of
/// ending in an error the proposer treats as final for this voter (#1822 follow-up, issue #1797).
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn test_request_vote_waits_for_pending_attached_parent() {
    let voter = PendingParentVoter::new().await;
    let (author_peer, header) = voter.header(2);

    // TEST PHASE 1: the author is told which parents are missing.
    let response = voter.handler.vote(author_peer, header.clone(), Vec::new()).await.unwrap();
    let PrimaryResponse::MissingParents(missing) = response else {
        panic!("Expected MissingParents, got: {response:?}");
    };
    assert_eq!(voter.missing_digests(), missing.into_iter().collect::<HashSet<_>>());

    // TEST PHASE 2: the author attaches them. They verify and are parked as pending, because the
    // voter holds no round 1 certificate, and the vote waits for them. Paused time moves on only
    // once the vote is idle, so the round 1 certificates arrive while it waits.
    let vote = voter.handler.vote(author_peer, header.clone(), voter.round_2_missing.clone());
    let supply = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let pending = voter.missing_parents_pending(&header).await;
        voter.supply_round_1().await;
        pending
    };
    let (response, pending_before_supply) = tokio::join!(vote, supply);
    assert!(matches!(response, Ok(PrimaryResponse::Vote(_))), "{response:?}");
    assert!(pending_before_supply, "the attached parents were not parked as pending");
    assert!(voter.missing_parents_stored().into_iter().all(|stored| stored));
}

/// A vote that waits for a pending attached parent that never gets its own parents ends in the
/// recoverable vote timeout, keeps the author's `MissingParents` entry, and votes on a retry once
/// the parent is stored (#1822 follow-up, issue #1797).
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn test_request_vote_pending_attached_parent_times_out_recoverably() {
    let voter = PendingParentVoter::new().await;
    let (author_peer, header) = voter.header(2);
    let expected_missing = voter.missing_digests();

    // TEST PHASE 1: the author is told which parents are missing.
    let response = voter.handler.vote(author_peer, header.clone(), Vec::new()).await.unwrap();
    let PrimaryResponse::MissingParents(missing) = response else {
        panic!("Expected MissingParents, got: {response:?}");
    };
    assert_eq!(expected_missing, missing.into_iter().collect::<HashSet<_>>());

    // TEST PHASE 2: the attached parents are parked as pending and never unlocked, so the vote
    // ends in the vote timeout, which the proposer retries.
    let response =
        voter.handler.vote(author_peer, header.clone(), voter.round_2_missing.clone()).await;
    assert!(matches!(response, Err(PrimaryNetworkError::Timeout(_))), "{response:?}");
    assert!(voter.missing_parents_pending(&header).await);

    // TEST PHASE 3: the timeout kept the author's entry, so a fresh request is told the same
    // missing parents again rather than waiting for them.
    let response = voter.handler.vote(author_peer, header.clone(), Vec::new()).await.unwrap();
    let PrimaryResponse::MissingParents(missing) = response else {
        panic!("Expected MissingParents, got: {response:?}");
    };
    assert_eq!(expected_missing, missing.into_iter().collect::<HashSet<_>>());

    // TEST PHASE 4: once the round 1 certificates arrive the parents are stored, and the retry
    // with the same parents is voted.
    voter.supply_round_1().await;
    assert!(voter.missing_parents_stored().into_iter().all(|stored| stored));
    let response = voter.handler.vote(author_peer, header, voter.round_2_missing.clone()).await;
    assert!(matches!(response, Ok(PrimaryResponse::Vote(_))), "{response:?}");
}

/// A parent already held as pending is not verified again when a second citing author attaches
/// it: the copy is skipped, and the vote waits for the pending parent and is cast once it is
/// stored (#1822 follow-up).
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn test_request_vote_skips_attached_parent_already_pending() {
    let voter = PendingParentVoter::new().await;
    let (first_peer, first_header) = voter.header(2);
    let (second_peer, second_header) = voter.header(3);
    let expected_missing = voter.missing_digests();

    // TEST PHASE 1: both authors cite the missing parents and are told about them.
    for (peer, header) in [(first_peer, &first_header), (second_peer, &second_header)] {
        let response = voter.handler.vote(peer, header.clone(), Vec::new()).await.unwrap();
        let PrimaryResponse::MissingParents(missing) = response else {
            panic!("Expected MissingParents, got: {response:?}");
        };
        assert_eq!(expected_missing, missing.into_iter().collect::<HashSet<_>>());
    }

    // TEST PHASE 2: the first author attaches them. They are parked as pending, and its vote
    // times out waiting for them.
    let response =
        voter.handler.vote(first_peer, first_header, voter.round_2_missing.clone()).await;
    assert!(matches!(response, Err(PrimaryNetworkError::Timeout(_))), "{response:?}");
    assert!(voter.missing_parents_pending(&second_header).await);

    // TEST PHASE 3: the second author attaches copies whose aggregate signature does not verify.
    // A certificate's digest is its header's, so each copy has the digest of a pending parent and
    // is skipped unverified; verifying it would end the vote in an invalid signature error. The
    // vote waits for the pending parents and is cast once the round 1 certificates arrive.
    let wrong_signature = voter.round_1_certs[0].aggregated_signature().unwrap();
    let copies = voter
        .round_2_missing
        .iter()
        .cloned()
        .map(|mut cert| {
            cert.set_signature_verification_state(SignatureVerificationState::Unverified(
                wrong_signature,
            ));
            cert
        })
        .collect::<Vec<_>>();
    let vote = voter.handler.vote(second_peer, second_header, copies);
    let supply = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        voter.supply_round_1().await;
    };
    let (response, ()) = tokio::join!(vote, supply);
    assert!(matches!(response, Ok(PrimaryResponse::Vote(_))), "{response:?}");
    assert!(voter.missing_parents_stored().into_iter().all(|stored| stored));
}

/// A vote request dropped while it waits, as the network layer drops one its requester cancels,
/// leaves the author's entry in the vote guard as it found it, so a second header from that
/// author at the same round is still refused before it can record missing parents (#1822
/// follow-up).
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn test_request_vote_dropped_request_keeps_author_entry() {
    let voter = PendingParentVoter::new().await;
    let (author_peer, header) = voter.header(2);
    let (_, second_header) = voter.header(2);
    assert_ne!(header.digest(), second_header.digest());
    let expected_missing = voter.missing_digests();

    // TEST PHASE 1: the author is told which parents are missing, which the guard records.
    let response = voter.handler.vote(author_peer, header.clone(), Vec::new()).await.unwrap();
    let PrimaryResponse::MissingParents(missing) = response else {
        panic!("Expected MissingParents, got: {response:?}");
    };
    assert_eq!(expected_missing, missing.into_iter().collect::<HashSet<_>>());

    // TEST PHASE 2: the author attaches them. They are parked as pending and the vote waits for
    // them, and the request is dropped during that wait, before the vote timeout.
    let dropped = timeout(
        Duration::from_secs(1),
        voter.handler.vote(author_peer, header.clone(), voter.round_2_missing.clone()),
    )
    .await;
    assert!(dropped.is_err(), "the request ended before it was dropped: {dropped:?}");
    assert!(voter.missing_parents_pending(&header).await);

    // TEST PHASE 3: the guard still holds the author's `MissingParents` for this header, so a
    // fresh request for it is told the same missing parents at once.
    let response = voter.handler.vote(author_peer, header, Vec::new()).await;
    let Ok(PrimaryResponse::MissingParents(missing)) = response else {
        panic!("Expected MissingParents, got: {response:?}");
    };
    assert_eq!(expected_missing, missing.into_iter().collect::<HashSet<_>>());

    // TEST PHASE 4: a second header from the author at the same round is refused by the guard.
    let response = voter.handler.vote(author_peer, second_header, Vec::new()).await;
    assert!(
        matches!(
            response,
            Err(PrimaryNetworkError::InvalidHeader(HeaderError::AlreadyVotedForLaterRound {
                theirs: 3,
                ours: 3
            }))
        ),
        "{response:?}"
    );
}

#[tokio::test]
async fn test_request_vote_missing_batches() {
    let fixture = CommitteeFixture::builder(MemDatabase::default)
        .randomize_ports(true)
        .committee_size(NonZeroUsize::new(4).unwrap())
        .build();
    let primary = fixture.authorities().next().unwrap();
    let authority_id = primary.id();
    let author = fixture.authorities().nth(2).unwrap();
    let author_peer = *author.authority().protocol_key();
    let client =
        primary.consensus_config().local_network(0).expect("worker 0 local network").clone();

    let certificate_store = primary.consensus_config().node_storage().clone();
    let payload_store = primary.consensus_config().node_storage().clone();

    let cb = ConsensusBus::new();
    let temp_dir = TempDir::new().unwrap();
    let consensus_chain =
        ConsensusChain::new_for_test(temp_dir.path().to_owned(), fixture.committee())
            .await
            .unwrap();
    // Need a dummy parent so we can request a vote.
    let dummy_parent = SealedHeader::seal_slow(ExecHeader::default());
    let dummy_hash = dummy_parent.hash();
    cb.app().recent_blocks().send_modify(|blocks| {
        blocks.push_latest(
            0,
            ConsensusNumHash::new(0, ConsensusHeaderDigest::default()),
            Some(dummy_parent),
        )
    });
    let task_manager = TaskManager::default();
    let synchronizer =
        StateSynchronizer::new(primary.consensus_config(), cb.clone(), task_manager.get_spawner());
    synchronizer.spawn(&task_manager);
    let handler = RequestHandler::new(
        primary.consensus_config(),
        cb.app().clone(),
        synchronizer.clone(),
        consensus_chain,
    );

    // Make some mock certificates that are parents of our new header.
    let mut certificates = HashMap::new();
    for primary in fixture.authorities().filter(|a| a.id() != authority_id) {
        let header = primary
            .header_builder_at_round(&fixture.committee(), 1)
            .with_payload_batch(&fixture_batch_with_transactions(10), 0)
            .build();

        let certificate = fixture.certificate(&header);
        let digest = certificate.clone().digest();

        certificates.insert(digest, certificate.clone());
        certificate_store.write(certificate.clone()).unwrap();
        for (digest, worker_id) in certificate.header().payload() {
            payload_store.write_payload(digest, worker_id).unwrap();
        }
    }
    let test_header = author
        .header_builder_at_round(&fixture.committee(), 2)
        .latest_execution_block(BlockNumHash::new(0, dummy_hash))
        .parents(certificates.keys().cloned().collect())
        .with_payload_batch(&fixture_batch_with_transactions(10), 0)
        .build();

    // Set up mock worker.
    let mock_server = MockPrimaryToWorkerClient::default();

    client
        .set_primary_to_worker_local_handler(Arc::new(mock_server))
        .expect("register mock worker client");

    cb.app().committed_round_updates().send_replace(1);
    // Verify Handler synchronizes missing batches and generates a Vote.
    let _vote = timeout(Duration::from_secs(5), handler.vote(author_peer, test_header, Vec::new()))
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn test_request_vote_already_voted() {
    let fixture = CommitteeFixture::builder(MemDatabase::default)
        .randomize_ports(true)
        .committee_size(NonZeroUsize::new(4).unwrap())
        .build();
    let primary = fixture.authorities().next().unwrap();
    let id = primary.id();
    let author = fixture.authorities().nth(2).unwrap();
    let author_peer = *author.authority().protocol_key();
    let client =
        primary.consensus_config().local_network(0).expect("worker 0 local network").clone();

    let certificate_store = primary.consensus_config().node_storage().clone();
    let payload_store = primary.consensus_config().node_storage().clone();

    let cb = ConsensusBus::new();
    let temp_dir = TempDir::new().unwrap();
    let consensus_chain =
        ConsensusChain::new_for_test(temp_dir.path().to_owned(), fixture.committee())
            .await
            .unwrap();
    // Need a dummy parent so we can request a vote.
    let dummy_parent = SealedHeader::seal_slow(ExecHeader::default());
    let dummy_hash = dummy_parent.hash();
    cb.app().recent_blocks().send_modify(|blocks| {
        blocks.push_latest(
            0,
            ConsensusNumHash::new(0, ConsensusHeaderDigest::default()),
            Some(dummy_parent),
        )
    });
    let task_manager = TaskManager::default();
    let synchronizer =
        StateSynchronizer::new(primary.consensus_config(), cb.clone(), task_manager.get_spawner());
    synchronizer.spawn(&task_manager);
    let handler = RequestHandler::new(
        primary.consensus_config(),
        cb.app().clone(),
        synchronizer.clone(),
        consensus_chain,
    );

    // Make some mock certificates that are parents of our new header.
    let mut certificates = HashMap::new();
    for primary in fixture.authorities().filter(|a| a.id() != id) {
        let header = primary
            .header_builder_at_round(&fixture.committee(), 1)
            .with_payload_batch(&fixture_batch_with_transactions(10), 0)
            .build();

        let certificate = fixture.certificate(&header);
        let digest = certificate.clone().digest();

        certificates.insert(digest, certificate.clone());
        certificate_store.write(certificate.clone()).unwrap();
        for (digest, worker_id) in certificate.header().payload() {
            payload_store.write_payload(digest, worker_id).unwrap();
        }
    }

    // Set up mock worker.
    let mock_server = MockPrimaryToWorkerClient::default();

    client
        .set_primary_to_worker_local_handler(Arc::new(mock_server))
        .expect("register mock worker client");

    // Verify Handler generates a Vote.
    let test_header = author
        .header_builder_at_round(&fixture.committee(), 2)
        .parents(certificates.keys().cloned().collect())
        .latest_execution_block(BlockNumHash::new(0, dummy_hash))
        .with_payload_batch(&fixture_batch_with_transactions(10), 0)
        .build();

    cb.app().committed_round_updates().send_replace(1);
    let vote = if let PrimaryResponse::Vote(vote) = tokio::time::timeout(
        Duration::from_secs(10),
        handler.vote(author_peer, test_header.clone(), Vec::new()),
    )
    .await
    .unwrap()
    .unwrap()
    {
        vote
    } else {
        panic!("not a vote!");
    };

    // Verify the same request gets the same vote back successfully.
    let vote2 = if let PrimaryResponse::Vote(vote) =
        handler.vote(author_peer, test_header, Vec::new()).await.unwrap()
    {
        vote
    } else {
        panic!("not a vote!");
    };
    assert_eq!(vote.digest(), vote2.digest());

    // Verify a different request for the same round receives an error.
    let test_header = author
        .header_builder_at_round(&fixture.committee(), 2)
        .parents(certificates.keys().cloned().collect())
        .latest_execution_block(BlockNumHash::new(0, dummy_hash))
        .with_payload_batch(&fixture_batch_with_transactions(10), 0)
        .build();

    let response = handler.vote(author_peer, test_header, Vec::new()).await;
    assert!(response.is_err());
}

/// A new vote lands in the bus's signing record, which `tn_signingStatus` reads, under the
/// header's epoch and round. Returning the stored vote again for the same header, or refusing a
/// conflicting header, signs nothing new and leaves the record as it was.
#[tokio::test]
async fn test_created_vote_records_signing_activity() {
    let fixture = CommitteeFixture::builder(MemDatabase::default)
        .randomize_ports(true)
        .committee_size(NonZeroUsize::new(4).unwrap())
        .build();
    let primary = fixture.authorities().next().unwrap();
    let id = primary.id();
    let author = fixture.authorities().nth(2).unwrap();
    let author_peer = *author.authority().protocol_key();
    let client =
        primary.consensus_config().local_network(0).expect("worker 0 local network").clone();
    let certificate_store = primary.consensus_config().node_storage().clone();
    let payload_store = primary.consensus_config().node_storage().clone();

    let cb = ConsensusBus::new();
    let temp_dir = TempDir::new().unwrap();
    let consensus_chain =
        ConsensusChain::new_for_test(temp_dir.path().to_owned(), fixture.committee())
            .await
            .unwrap();
    let dummy_parent = SealedHeader::seal_slow(ExecHeader::default());
    let dummy_hash = dummy_parent.hash();
    cb.app().recent_blocks().send_modify(|blocks| {
        blocks.push_latest(
            0,
            ConsensusNumHash::new(0, ConsensusHeaderDigest::default()),
            Some(dummy_parent),
        )
    });
    let task_manager = TaskManager::default();
    let synchronizer =
        StateSynchronizer::new(primary.consensus_config(), cb.clone(), task_manager.get_spawner());
    synchronizer.spawn(&task_manager);
    let handler = RequestHandler::new(
        primary.consensus_config(),
        cb.app().clone(),
        synchronizer.clone(),
        consensus_chain,
    );

    // round-1 certificates from the other authorities, the parents of the header to vote on
    let mut parents = BTreeSet::new();
    for primary in fixture.authorities().filter(|a| a.id() != id) {
        let header = primary
            .header_builder_at_round(&fixture.committee(), 1)
            .with_payload_batch(&fixture_batch_with_transactions(10), 0)
            .build();
        let certificate = fixture.certificate(&header);
        parents.insert(certificate.digest());
        certificate_store.write(certificate.clone()).unwrap();
        for (digest, worker_id) in certificate.header().payload() {
            payload_store.write_payload(digest, worker_id).unwrap();
        }
    }
    client
        .set_primary_to_worker_local_handler(Arc::new(MockPrimaryToWorkerClient::default()))
        .expect("register mock worker client");
    let header_at_round_2 = || {
        author
            .header_builder_at_round(&fixture.committee(), 2)
            .parents(parents.clone())
            .latest_execution_block(BlockNumHash::new(0, dummy_hash))
            .with_payload_batch(&fixture_batch_with_transactions(10), 0)
            .build()
    };
    let test_header = header_at_round_2();
    cb.app().committed_round_updates().send_replace(1);
    let nothing_signed = *cb.app().signing_activity().borrow();
    assert_eq!((nothing_signed.vote_round(), nothing_signed.signed_at()), (None, None));

    let response = timeout(
        Duration::from_secs(10),
        handler.vote(author_peer, test_header.clone(), Vec::new()),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(matches!(response, PrimaryResponse::Vote(_)), "{response:?}");
    let created = *cb.app().signing_activity().borrow();
    assert_eq!(
        (created.epoch(), created.vote_round(), created.header_round()),
        (test_header.epoch(), Some(2), None)
    );
    assert!(created.signed_at().is_some());

    // the same request gets its stored vote back: a recast, not a new signature
    let response = handler.vote(author_peer, test_header, Vec::new()).await.unwrap();
    assert!(matches!(response, PrimaryResponse::Vote(_)), "{response:?}");
    assert_eq!(*cb.app().signing_activity().borrow(), created, "a recast records nothing");

    // a different header from the same author and round is refused
    assert!(handler.vote(author_peer, header_at_round_2(), Vec::new()).await.is_err());
    assert_eq!(*cb.app().signing_activity().borrow(), created, "a refusal records nothing");
}

#[tokio::test]
async fn test_request_vote_created_at_in_future() {
    let fixture = CommitteeFixture::builder(MemDatabase::default)
        .randomize_ports(true)
        .committee_size(NonZeroUsize::new(4).unwrap())
        .build();
    let primary = fixture.authorities().next().unwrap();
    let id = primary.id();
    let author = fixture.authorities().nth(2).unwrap();
    let author_peer = *author.authority().protocol_key();
    let client =
        primary.consensus_config().local_network(0).expect("worker 0 local network").clone();

    let certificate_store = primary.consensus_config().node_storage().clone();
    let payload_store = primary.consensus_config().node_storage().clone();

    let cb = ConsensusBus::new();
    let temp_dir = TempDir::new().unwrap();
    let consensus_chain =
        ConsensusChain::new_for_test(temp_dir.path().to_owned(), fixture.committee())
            .await
            .unwrap();
    // Need a dummy parent so we can request a vote.
    let dummy_parent = SealedHeader::seal_slow(ExecHeader::default());
    let dummy_hash = dummy_parent.hash();
    cb.app().recent_blocks().send_modify(|blocks| {
        blocks.push_latest(
            0,
            ConsensusNumHash::new(0, ConsensusHeaderDigest::default()),
            Some(dummy_parent),
        )
    });
    let task_manager = TaskManager::default();
    let synchronizer =
        StateSynchronizer::new(primary.consensus_config(), cb.clone(), task_manager.get_spawner());
    synchronizer.spawn(&task_manager);
    let handler = RequestHandler::new(
        primary.consensus_config(),
        cb.app().clone(),
        synchronizer.clone(),
        consensus_chain,
    );

    // Make some mock certificates that are parents of our new header.
    let mut certificates = HashMap::new();
    for primary in fixture.authorities().filter(|a| a.id() != id) {
        let header = primary
            .header_builder_at_round(&fixture.committee(), 1)
            .with_payload_batch(&fixture_batch_with_transactions(10), 0)
            .build();

        let certificate = fixture.certificate(&header);
        let digest = certificate.clone().digest();

        certificates.insert(digest, certificate.clone());
        certificate_store.write(certificate.clone()).unwrap();
        for (digest, worker_id) in certificate.header().payload() {
            payload_store.write_payload(digest, worker_id).unwrap();
        }
    }

    // Set up mock worker.
    let mock_server = MockPrimaryToWorkerClient::default();

    client
        .set_primary_to_worker_local_handler(Arc::new(mock_server))
        .expect("register mock worker client");

    // Verify Handler generates a Vote.

    // Set the creation time to be deep in the future (an hour)
    let created_at = now() + 60 * 60;

    let test_header = author
        .header_builder(&fixture.committee())
        .round(2)
        // The seed message binds the round, so re-stamp the signature for it.
        .seed_signature(author.seed_signature(fixture.committee().epoch(), 2))
        .parents(certificates.keys().cloned().collect())
        .latest_execution_block(BlockNumHash::new(0, dummy_hash))
        .with_payload_batch(&fixture_batch_with_transactions(10), 0)
        .created_at(created_at)
        .build();

    // an hour ahead is beyond the drift tolerance plus the vote timeout, so the header is
    // rejected for good rather than answered as retryable
    let result = handler.vote(author_peer, test_header, Vec::new()).await;
    assert!(
        matches!(
            result,
            Err(PrimaryNetworkError::InvalidHeader(HeaderError::InvalidTimestamp { .. }))
        ),
        "{result:?}"
    );

    // Verify Handler generates a Vote.

    // Make some mock certificates that are parents of our new header.
    // New certs for a new header
    let mut certificates = HashMap::new();
    for primary in fixture.authorities().filter(|a| a.id() != id) {
        let header = primary
            .header_builder_at_round(&fixture.committee(), 2)
            .with_payload_batch(&fixture_batch_with_transactions(10), 0)
            .build();

        let certificate = fixture.certificate(&header);
        let digest = certificate.clone().digest();

        certificates.insert(digest, certificate.clone());
        certificate_store.write(certificate.clone()).unwrap();
        for (digest, worker_id) in certificate.header().payload() {
            payload_store.write_payload(digest, worker_id).unwrap();
        }
    }

    // Set the creation time to be a bit in the future, inside the 250 ms drift tolerance
    let created_at = now_ms().saturating_add_millis(200);

    let test_header = author
        .header_builder(&fixture.committee())
        .round(3)
        // The seed message binds the round, so re-stamp the signature for it.
        .seed_signature(author.seed_signature(fixture.committee().epoch(), 3))
        .latest_execution_block(BlockNumHash::new(0, dummy_hash))
        .parents(certificates.keys().cloned().collect())
        .with_payload_batch(&fixture_batch_with_transactions(10), 0)
        .created_at_ms(created_at)
        .build();
    // builds without sub-second timestamps drop the millis, so compare against the header's own
    let created_at = test_header.created_at_ms();

    cb.app().committed_round_updates().send_replace(1);
    let _vote = if let PrimaryResponse::Vote(vote) =
        handler.vote(author_peer, test_header, Vec::new()).await.unwrap()
    {
        vote
    } else {
        panic!("not a vote!");
    };
    assert!(created_at <= now_ms());
}

/// The primary's worker-to-primary handler is bound to one worker id per local network
/// instance (issue #556): a message stamped with a different id is rejected before anything
/// reaches the proposer's digest channel or the payload store.
#[tokio::test]
async fn test_worker_receiver_handler_bound_to_worker_id() {
    let fixture = CommitteeFixture::builder(MemDatabase::default).build();
    let primary = fixture.authorities().next().unwrap();
    let payload_store = primary.consensus_config().node_storage().clone();
    let cb = ConsensusBus::new();
    let handler = WorkerReceiverHandler::new(1, cb.clone(), payload_store.clone());

    // mismatched ids never reach the bus or the store
    assert!(handler.report_own_batch(WorkerOwnBatchMessage::new(0, B256::random())).await.is_err());
    let foreign_digest = B256::random();
    assert!(handler
        .report_others_batch(WorkerOthersBatchMessage::new(foreign_digest, 0))
        .await
        .is_err());
    assert!(!payload_store.contains_payload(foreign_digest, 0).expect("store read"));

    // a matching id flows through: ack the digest like the proposer would
    let mut rx_digests = cb.subscribe_our_digests();
    let own_digest = B256::random();
    let ack = tokio::spawn(async move {
        let msg = rx_digests.recv().await.expect("digest reaches the bus");
        let _ = msg.ack_channel.send(());
        (msg.digest, msg.worker_id)
    });
    handler
        .report_own_batch(WorkerOwnBatchMessage::new(1, own_digest))
        .await
        .expect("matching id accepted");
    assert_eq!(ack.await.expect("ack task"), (own_digest, 1));

    let others_digest = B256::random();
    handler
        .report_others_batch(WorkerOthersBatchMessage::new(others_digest, 1))
        .await
        .expect("matching id accepted");
    assert!(payload_store.contains_payload(others_digest, 1).expect("store read"));
}
