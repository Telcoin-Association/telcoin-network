// SPDX-License-Identifier: MIT or Apache-2.0
//! Peer-to-peer network interface for Telcoin Network built using libp2p.

#![doc(
    html_logo_url = "https://www.telco.in/logos/TEL.svg",
    html_favicon_url = "https://www.telco.in/logos/TEL.svg",
    issue_tracker_base_url = "https://github.com/telcoin-association/telcoin-network/issues/"
)]
#![warn(
    missing_debug_implementations,
    missing_docs,
    unreachable_pub,
    rustdoc::all,
    unused_crate_dependencies
)]
#![deny(unused_must_use, rust_2018_idioms)]
#![cfg_attr(docsrs, feature(doc_cfg, doc_auto_cfg))]

pub mod admission;
mod codec;
mod consensus;
mod diagnostics;
pub mod error;
mod freshness;
mod gossip_config;
pub mod kad;
mod metrics;
mod peers;
mod quic_incoming;
mod record_exchange;
mod retention;
mod serve_permits;
mod service_class;
pub mod source_admission;
pub mod stream;
mod sync;
pub mod types;

// export types
pub use codec::{
    decode_message, encode_message, MalformedRequest, TNCodec, TNMessage, WireRequest,
};
pub use consensus::ConsensusNetwork;
pub use gossip_config::gossipsub_config;
pub use metrics::AdmissionShed;
pub use peers::{
    AdmissionFallback, AdmissionStatus, CommitteeUpdate, EntrySource, LoadPenalty, PeerExchangeKey,
    PeerExchangeMap, Penalty, SwarmAdmissionSnapshot, TrackedEntry, TrackedSlot,
    MAX_PEER_EXCHANGE_ADDRS_PER_PEER, MAX_PEER_EXCHANGE_ENTRIES,
};
pub use serve_permits::{ServePermit, ServePermits, MAX_PERMITS_PER_PEER};
pub use service_class::ServiceClass;
#[cfg(any(test, feature = "test-utils"))]
pub use stream::unsupported_protocol_error;
pub use stream::{is_unsupported_protocol, StreamError};
pub use sync::{
    read_frame, write_frame, DenyReason, HoldBudget, HoldLease, PeerSlot, PeerSlots, PeerTier,
    PrimarySyncRequest, ReservedPeers, ReservedPool, SyncFrame, SyncFrameError, WorkerSyncRequest,
};
pub use tn_node_record::{validate_advertised_addresses, MAX_ADVERTISED_MULTIADDRS};
pub use types::{EpochPosition, ResponseChannel};

// re-export specific libp2p types
pub use libp2p::{
    gossipsub::{Message as GossipMessage, TopicHash},
    identity::PeerId,
    Multiaddr, Stream,
};
#[cfg(test)]
#[path = "./tests/common.rs"]
pub(crate) mod common;
#[cfg(test)]
#[path = "tests/fixture_tests.rs"]
mod fixture_tests;
#[cfg(test)]
#[path = "tests/key_exchange.rs"]
mod key_exchange;
#[cfg(test)]
#[path = "tests/quic_retry.rs"]
mod quic_retry;

#[cfg(test)]
#[path = "tests/ops_artifacts_tests.rs"]
mod ops_artifacts_tests;
