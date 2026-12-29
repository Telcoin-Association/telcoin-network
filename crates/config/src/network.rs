//! Configuration for network variables.

use crate::{
    ConfigFmt, ConfigTrait, NetworkBudgetError, NetworkProcessBudget, ServeBudget,
    SourceAdmissionConfig, SwarmNetworkBudget, TelcoinDirs,
};
use libp2p::{kad::K_VALUE, multiaddr::Protocol, PeerId};
use serde::{
    de::{self, Visitor},
    Deserialize, Deserializer, Serialize,
};
use std::{collections::BTreeMap, fmt, num::NonZeroUsize, time::Duration};
use tn_types::{BlsPublicKey, BootstrapServer, Committee, Multiaddr, P2pNode, Round, WorkerId};

mod trusted;
use tracing::{info, warn};
pub use trusted::{TrustedNode, TrustedNodeConfigError};

mod quic;
pub use quic::{InboundAcceptTask, KeyExchangeGroupError, KeyExchangeGroupName, QuicConfig};
#[cfg(test)]
mod key_exchange_floor;

impl InboundAcceptTask {
    /// The accepted-handshake queue capacity of the spawned mode; `None` keeps the inline path.
    ///
    /// The node writes this to the carried transport. The release fixtures compile `quic.rs` by
    /// path against transports without such a field, so this node-only accessor lives here, where
    /// their dead-code lint never sees it.
    pub const fn spawned_capacity(self) -> Option<NonZeroUsize> {
        match self {
            Self::Inline => None,
            Self::Spawned { capacity } => Some(capacity),
        }
    }
}

impl ConfigTrait for NetworkConfig {}

/// The container for all network configurations.
#[derive(Serialize, Deserialize, Debug, Default, Clone)]
#[serde(default)]
pub struct NetworkConfig {
    /// The configurations for libp2p library.
    ///
    /// This holds parameters for configuring gossipsub and request/response.
    libp2p_config: LibP2pConfig,
    /// The configurations for incoming requests from peers missing certificates.
    sync_config: SyncConfig,
    /// The configurations for quic protocol.
    quic_config: QuicConfig,
    /// Optional process-wide allocation. Omission preserves the existing transport defaults.
    ///
    /// Each swarm keeps a privileged reserve of established connections (committee members,
    /// trusted operator peers and Closed admission grants): peers without privilege share only
    /// the connections above it. The reserve is 50 of the default 128 and scales with the
    /// allocated total: the total times 50/128, rounded down. So a small allocation still admits
    /// peers without privilege.
    process_budget: Option<NetworkProcessBudget>,
    /// Opt-in per-class serve permit budget. Omission leaves every class unbounded.
    serve_budget: ServeBudget,
    /// The configuration for managing peers.
    peer_config: PeerConfig,
    /// Connection admission policy shared by the primary and every worker swarm.
    admission: AdmissionConfig,
    /// Optional process-wide accounting of established connections by observed source.
    /// No production limits are assumed when this configuration is absent.
    source_admission: Option<SourceAdmissionConfig>,
    /// Legacy startup peer-wait budget, retained for configuration compatibility.
    ///
    /// Network readiness is sampled continuously and no longer delays epoch startup.
    peer_readiness_timeout: PeerReadinessTimeout,
    /// The hostname for the validator.
    hostname: String,
    /// Bootstrap dial hints for peer discovery, keyed by BLS public key.
    ///
    /// A nonempty map replaces the chain's default set in full; entries are never merged. The
    /// default is the list built into the binary for a named chain (`--chain`), or the genesis
    /// committee file's for a network started from datadir genesis files. An empty or absent map
    /// keeps the default. A CLI override takes precedence over this map, with an explicitly empty
    /// override selecting the default. Committee membership and gossip publisher authorization
    /// remain derived from chain state.
    bootstrap_peers: BTreeMap<BlsPublicKey, BootstrapServer>,
    /// Operator-provisioned hubs, maintained on the primary and every configured worker swarm.
    ///
    /// Keys identify BLS signers. Entries are dial hints and retention policy, never proof of
    /// remote identity or permission to publish committee-only gossip.
    trusted_nodes: BTreeMap<BlsPublicKey, TrustedNode>,
    /// Operator-owned launch inventory, independent of bootstrap selection.
    ///
    /// At genesis (epoch 0) a nonempty map must cover every committee member's primary and
    /// on-chain workers. After launch a gap is logged and discovery covers it. Bindings are
    /// fixed until a coordinated config update and restart. Addresses here take precedence
    /// over matching bootstrap hints. An empty map retains discovery-based startup.
    #[serde(deserialize_with = "deserialize_committee_peers")]
    committee_peers: BTreeMap<BlsPublicKey, BootstrapServer>,
    /// Optional local listener and advertised endpoint mappings, independent of node identities.
    endpoints: EndpointMappings,
}

/// Where the node's bootstrap dial hints came from (see
/// [`NetworkConfig::resolve_bootstrap_peers`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BootstrapSource {
    /// `--bootstrap-peers` or `--bootstrap-peers-file`.
    Cli,
    /// `bootstrap_peers` in the datadir's `network-config`.
    NetworkConfig,
    /// The list built into the binary for the named chain
    /// (`chain-configs/*/bootstrap_servers.yaml`).
    Bundled,
    /// The genesis committee file (`genesis/committee.yaml`).
    GenesisCommittee,
}

impl fmt::Display for BootstrapSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Cli => "command line",
            Self::NetworkConfig => "network-config",
            Self::Bundled => "built-in chain list",
            Self::GenesisCommittee => "genesis committee file",
        })
    }
}

/// Independent endpoint configuration for the primary and each worker transport identity.
#[derive(Serialize, Deserialize, Debug, Default, Clone)]
#[serde(default, deny_unknown_fields)]
pub struct EndpointMappings {
    /// Primary mapping; absence preserves the node-info address and listener environment override.
    primary: Option<EndpointMapping>,
    /// Worker mappings keyed by their own worker id; unknown ids fail node startup.
    workers: BTreeMap<WorkerId, EndpointMapping>,
}

impl EndpointMappings {
    /// Optional primary endpoint mapping.
    pub fn primary(&self) -> Option<&EndpointMapping> {
        self.primary.as_ref()
    }

    /// Configured worker endpoint mappings.
    pub fn workers(&self) -> &BTreeMap<WorkerId, EndpointMapping> {
        &self.workers
    }
}

/// A local bind address and an ordered list of externally reachable endpoints.
///
/// Advertised endpoints accept IP or operator-configured DNS over UDP/QUIC v1. Resolution is
/// bounded and performed once at process startup, before any network task is spawned.
#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(deny_unknown_fields)]
pub struct EndpointMapping {
    /// Optional local bind address; listener environment overrides retain precedence.
    #[serde(default)]
    listen: Option<Multiaddr>,
    /// Preferred endpoint first, with at most four resolved IP endpoints across the list.
    advertise: Vec<Multiaddr>,
}

impl EndpointMapping {
    /// The configured bind address, if present.
    pub fn listen(&self) -> Option<&Multiaddr> {
        self.listen.as_ref()
    }

    /// Ordered operator-supplied advertised endpoints, before DNS resolution.
    pub fn advertise(&self) -> &[Multiaddr] {
        &self.advertise
    }
}

/// Deserialize an operator inventory without silently accepting duplicate BLS keys.
fn deserialize_committee_peers<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<BTreeMap<BlsPublicKey, BootstrapServer>, D::Error> {
    /// Map visitor that rejects ambiguous repeated validator entries.
    struct InventoryVisitor;
    impl<'de> Visitor<'de> for InventoryVisitor {
        type Value = BTreeMap<BlsPublicKey, BootstrapServer>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a launch inventory with unique BLS keys")
        }

        fn visit_map<A: de::MapAccess<'de>>(self, mut access: A) -> Result<Self::Value, A::Error> {
            std::iter::from_fn(|| access.next_entry::<BlsPublicKey, BootstrapServer>().transpose())
                .try_fold(BTreeMap::new(), |mut peers, entry| {
                    let (key, peer) = entry?;
                    if peers.insert(key, peer).is_some() {
                        Err(de::Error::custom(format!(
                            "committee_peers: duplicate validator {key}"
                        )))
                    } else {
                        Ok(peers)
                    }
                })
        }
    }
    deserializer.deserialize_map(InventoryVisitor)
}

/// A contradictory or incomplete operator-owned launch inventory.
#[derive(Debug)]
pub enum CommitteePeerError {
    /// An actionable diagnostic including the affected validator and swarm.
    InvalidConfiguration(String),
}

impl fmt::Display for CommitteePeerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfiguration(message) => formatter.write_str(message),
        }
    }
}

impl std::error::Error for CommitteePeerError {}

impl NetworkConfig {
    /// Return this node's connection admission configuration.
    pub fn admission(&self) -> &AdmissionConfig {
        &self.admission
    }

    /// Return explicit deployment limits for source admission, when configured.
    pub fn source_admission(&self) -> Option<&SourceAdmissionConfig> {
        self.source_admission.as_ref()
    }

    /// Return the local launch inventory. Membership remains derived from chain state.
    pub fn committee_peers(&self) -> &BTreeMap<BlsPublicKey, BootstrapServer> {
        &self.committee_peers
    }

    /// Validate launch coverage and identity consistency before any swarm is spawned.
    ///
    /// Select bootstrap configuration first. Matching identities may carry different addresses;
    /// committee addresses win during seeding. Conflicting bindings, reused network identities
    /// and mismatched `/p2p` components are rejected at every epoch.
    ///
    /// Coverage is fail-closed only at genesis (epoch 0), where the inventory must list every
    /// committee member with the on-chain worker count. After launch the committee can move past
    /// the inventory, so a missing validator or a short worker list is logged and left to
    /// discovery. The local worker count sets no bar for other validators' entries.
    pub fn validate_committee_peers(
        &self,
        committee: &Committee,
        bootstrap: &BTreeMap<BlsPublicKey, BootstrapServer>,
    ) -> Result<(), CommitteePeerError> {
        if self.committee_peers.is_empty() {
            Ok(())
        } else {
            let invalid = CommitteePeerError::InvalidConfiguration;
            let required_workers = committee.number_of_workers();
            let gaps: Vec<String> = committee
                .bls_keys()
                .iter()
                .filter_map(|key| {
                    self.committee_peers.get(key).map_or_else(
                        || Some(format!("committee_peers: missing validator {key}")),
                        |peer| {
                            (peer.num_workers() < required_workers).then(|| {
                                format!(
                                    "committee_peers: validator {key} has {} workers, needs {}",
                                    peer.num_workers(),
                                    required_workers
                                )
                            })
                        },
                    )
                })
                .collect();
            if committee.epoch() == 0 {
                gaps.into_iter().next().map_or(Ok(()), |gap| Err(invalid(gap)))?;
            } else {
                gaps.iter().for_each(|gap| {
                    warn!("{gap}; discovery covers this gap until the inventory is updated");
                });
            }
            let mut identities = BTreeMap::new();
            let mut bindings = BTreeMap::new();
            [bootstrap, &self.committee_peers].into_iter().try_for_each(|peers| {
                peers.iter().try_for_each(|(key, server)| {
                    std::iter::once((None, &server.primary))
                        .chain(server.workers.iter().enumerate().map(|(id, peer)| (Some(id), peer)))
                        .try_for_each(|(worker, peer)| {
                            let role = worker.map_or_else(|| "primary".to_owned(), |id| format!("worker {id}"));
                            let peer_id = PeerId::from(peer.network_key.clone());
                            (!peer.network_address.is_empty() && !peer.network_address.iter().any(|protocol| {
                                matches!(protocol, Protocol::P2p(address_id) if address_id != peer_id)
                            })).then_some(()).ok_or_else(|| invalid(format!(
                                "committee_peers: validator {key} {role} address is empty or disagrees with network key {peer_id}"
                            )))?;
                            bindings.insert((*key, worker), peer_id).is_none_or(|previous| previous == peer_id)
                                .then_some(()).ok_or_else(|| invalid(format!(
                                    "committee_peers: conflicting bootstrap/committee network keys for validator {key} {role}"
                                )))?;
                            identities.insert(peer_id, (*key, worker)).is_none_or(|previous| previous == (*key, worker))
                                .then_some(()).ok_or_else(|| invalid(format!(
                                    "committee_peers: network identity {peer_id} is assigned to multiple validator swarms (including {key} {role})"
                                )))
                        })
                })
            })
        }
    }

    /// Check this node's advertised identity against its launch entry before spawning swarms.
    ///
    /// A local worker that the entry does not list is accepted, so a node can stage a spare
    /// worker before governance raises the on-chain count. A listed swarm must match.
    pub fn validate_local_committee_peer(
        &self,
        key: BlsPublicKey,
        worker: Option<WorkerId>,
        local: &P2pNode,
    ) -> Result<(), CommitteePeerError> {
        self.committee_peers.get(&key).map_or(Ok(()), |server| {
            let configured = worker.map_or(Some(&server.primary), |id| server.worker(id));
            configured.is_none_or(|peer| peer.network_key == local.network_key).then_some(())
                .ok_or_else(|| CommitteePeerError::InvalidConfiguration(format!(
                    "committee_peers: local validator {key}, worker {worker:?}, network key does not match node configuration"
                )))
        })
    }

    /// Validate the process budget against the primary plus every configured worker swarm.
    pub fn validate_process_budget(&self, swarm_count: usize) -> Result<(), NetworkBudgetError> {
        self.process_budget
            .as_ref()
            .map_or(Ok(()), |budget| budget.validate_swarm_count(swarm_count))
    }

    /// Reject a key exchange group list this build cannot negotiate, before any swarm is built.
    pub fn validate_key_exchange_groups(&self) -> Result<(), KeyExchangeGroupError> {
        self.quic_config.validate_key_exchange_groups()
    }

    /// Derive one swarm's resource allocation, or preserve legacy limits when not configured.
    pub fn swarm_budget(&self) -> Result<Option<SwarmNetworkBudget>, NetworkBudgetError> {
        self.process_budget.as_ref().map(NetworkProcessBudget::allocate).transpose()
    }

    /// The per-class serve permit budget. Every class is unbounded when not configured.
    pub fn serve_budget(&self) -> ServeBudget {
        self.serve_budget
    }

    /// Endpoint mappings for the primary and every independently keyed worker.
    pub fn endpoints(&self) -> &EndpointMappings {
        &self.endpoints
    }

    /// Return the configured hubs and their per-swarm endpoints.
    pub fn trusted_nodes(&self) -> &BTreeMap<BlsPublicKey, TrustedNode> {
        &self.trusted_nodes
    }

    /// Select only the configured endpoints belonging to one worker swarm.
    pub fn trusted_worker_peers(&self, worker_id: WorkerId) -> BTreeMap<BlsPublicKey, P2pNode> {
        self.trusted_nodes
            .iter()
            .filter_map(|(bls, node)| node.worker(worker_id).cloned().map(|peer| (*bls, peer)))
            .collect()
    }

    /// Validate every hub before spawning networks, including the resolved bootstrap overrides.
    ///
    /// A shared hub list can name this node too. An entry for this node's BLS key is valid only
    /// when its network keys are this node's keys. That entry is then removed, so this node
    /// never dials or retains itself. Any other entry that uses this node's network keys fails.
    pub fn validate_trusted_nodes(
        &mut self,
        bootstrap: &BTreeMap<BlsPublicKey, BootstrapServer>,
        num_workers: usize,
        local_bls: &BlsPublicKey,
        local_primary: &P2pNode,
        local_workers: &[P2pNode],
    ) -> Result<(), TrustedNodeConfigError> {
        trusted::validate(
            &self.trusted_nodes,
            bootstrap,
            num_workers,
            local_bls,
            local_primary,
            local_workers,
        )?;
        if self.trusted_nodes.remove(local_bls).is_some() {
            info!(target: "tn::config", %local_bls, "trusted_nodes names this node; entry skipped");
        }
        Ok(())
    }

    /// Return the legacy startup peer-readiness budget.
    ///
    /// Defaults to 120 seconds for configuration compatibility. Continuous network
    /// readiness monitoring does not use this budget or delay startup.
    pub fn peer_readiness_timeout(&self) -> Duration {
        self.peer_readiness_timeout.0
    }

    /// Set the legacy startup peer-readiness budget stored in configuration.
    ///
    /// This value no longer affects startup, discovery, or continuous readiness monitoring.
    pub fn set_peer_readiness_timeout(&mut self, timeout: Duration) {
        self.peer_readiness_timeout = PeerReadinessTimeout(timeout);
    }

    /// Return the configured bootstrap dial hints.
    pub fn bootstrap_peers(&self) -> &BTreeMap<BlsPublicKey, BootstrapServer> {
        &self.bootstrap_peers
    }

    /// Select bootstrap dial hints: CLI override, then network config, then the chain default.
    ///
    /// `chain_default` is the named chain's built-in list, or the genesis committee file's. The
    /// selected override or config map replaces it in full when nonempty. An empty selected map
    /// falls back to it, including when the CLI explicitly supplies `{}`.
    pub fn resolve_bootstrap_peers(
        &self,
        chain_default: &BTreeMap<BlsPublicKey, BootstrapServer>,
        cli_override: Option<&BTreeMap<BlsPublicKey, BootstrapServer>>,
    ) -> BTreeMap<BlsPublicKey, BootstrapServer> {
        let configured = cli_override.unwrap_or(&self.bootstrap_peers);
        if configured.is_empty() {
            chain_default.clone()
        } else {
            configured.clone()
        }
    }

    /// Name the source [`Self::resolve_bootstrap_peers`] selects from the same CLI override,
    /// for the startup log. `bundled` says whether the chain default is a named chain's
    /// built-in list rather than the genesis committee file's.
    pub fn bootstrap_source(
        &self,
        cli_override: Option<&BTreeMap<BlsPublicKey, BootstrapServer>>,
        bundled: bool,
    ) -> BootstrapSource {
        match cli_override {
            Some(peers) if !peers.is_empty() => BootstrapSource::Cli,
            None if !self.bootstrap_peers.is_empty() => BootstrapSource::NetworkConfig,
            _ if bundled => BootstrapSource::Bundled,
            _ => BootstrapSource::GenesisCommittee,
        }
    }

    /// Return a reference to the [SyncConfig].
    pub fn sync_config(&self) -> &SyncConfig {
        &self.sync_config
    }

    /// Return a mutable reference to the [SyncConfig].
    pub fn sync_config_mut(&mut self) -> &mut SyncConfig {
        &mut self.sync_config
    }

    /// Return a reference to the [LibP2pConfig].
    pub fn libp2p_config(&self) -> &LibP2pConfig {
        &self.libp2p_config
    }

    /// The chain id used to namespace this node's wire protocols and gossip topics.
    ///
    /// Sourced from genesis and stamped via [`Self::set_chain_id`] at node startup.
    /// Defaults to `0` until set; every protocol and topic reads this one value, so
    /// an unset id yields a self-consistent `0` namespace rather than a mismatch.
    pub fn chain_id(&self) -> u64 {
        self.libp2p_config.chain_id
    }

    /// Stamp the genesis chain id onto this config.
    ///
    /// Called once during node startup so wire protocols and gossip topics read a
    /// single, genesis-derived source. Genesis is authoritative: this overwrites
    /// whatever the (non-persisted) field held.
    pub fn set_chain_id(&mut self, chain_id: u64) {
        self.libp2p_config.chain_id = chain_id;
    }

    /// Return a mutable reference to the [LibP2pConfig].
    #[cfg(feature = "test-utils")]
    pub fn libp2p_config_mut(&mut self) -> &mut LibP2pConfig {
        &mut self.libp2p_config
    }

    /// Return a reference to the [QuicConfig].
    pub fn quic_config(&self) -> &QuicConfig {
        &self.quic_config
    }

    /// Return a reference to the [PeerConfig].
    pub fn peer_config(&self) -> &PeerConfig {
        &self.peer_config
    }

    /// The human-readable identity for this node.
    pub fn hostname(&self) -> &str {
        &self.hostname
    }

    /// Return a mutable reference to the [PeerConfig].
    #[cfg(feature = "test-utils")]
    pub fn peer_config_mut(&mut self) -> &mut PeerConfig {
        &mut self.peer_config
    }

    /// Read a network config file.
    ///
    /// Logs a warning when [`SyncConfig::max_header_time_drift_tolerance`] exceeds one second.
    pub fn read_config<TND: TelcoinDirs>(tn_datadir: &TND) -> eyre::Result<Self> {
        let path = tn_datadir.network_config_path();
        let config: Self = Self::load_from_path_or_default(path, ConfigFmt::YAML)?;

        // the voter waits out a future-dated header's lead, up to this tolerance, before deciding
        // whether to vote, so a large value lets a proposer's clock skew delay that vote as long
        let drift_tolerance = config.sync_config.max_header_time_drift_tolerance;
        if drift_tolerance > Duration::from_secs(1) {
            warn!(
                target: "tn::config",
                ?drift_tolerance,
                "max_header_time_drift_tolerance exceeds 1s; votes on future-dated headers may wait this long"
            );
        }

        Ok(config)
    }

    /// Write the current network config to file.
    pub fn write_config<TND: TelcoinDirs>(&self, tn_datadir: &TND) -> eyre::Result<()> {
        let path = tn_datadir.network_config_path();
        Self::write_to_path(path, self, ConfigFmt::YAML)
    }
}

/// Connection admission rollout mode. Authentication and resource limits apply in every mode.
#[derive(Serialize, Deserialize, Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionMode {
    /// Preserve unrestricted discovery and the existing identity and ban checks.
    #[default]
    Open,
    /// Permit discovery while operators observe and repair the admission inputs.
    Grace,
    /// Admit only committee, trusted, and bootstrap identities when inputs are complete.
    Closed,
}

/// Settings for renewable, epoch-versioned connection admission snapshots.
#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(default)]
pub struct AdmissionConfig {
    /// Requested rollout mode; an unsafe snapshot always falls back to Open or Grace.
    mode: AdmissionMode,
    /// Maximum seconds since the epoch owner last renewed the authoritative snapshot.
    snapshot_max_age_secs: u64,
}

impl Default for AdmissionConfig {
    fn default() -> Self {
        Self { mode: AdmissionMode::Open, snapshot_max_age_secs: 300 }
    }
}

impl AdmissionConfig {
    /// Construct a policy with an explicit renewal lease. A zero lease prevents Closed.
    pub fn new(mode: AdmissionMode, snapshot_max_age: Duration) -> Self {
        Self { mode, snapshot_max_age_secs: snapshot_max_age.as_secs() }
    }

    /// Return the requested rollout mode.
    pub fn mode(&self) -> AdmissionMode {
        self.mode
    }

    /// Return the snapshot lease, measured with the swarm's monotonic clock.
    pub fn snapshot_max_age(&self) -> Duration {
        Duration::from_secs(self.snapshot_max_age_secs)
    }

    /// Renew at one third of the lease, with a minimum interval of one second.
    pub fn refresh_interval(&self) -> Duration {
        Duration::from_secs((self.snapshot_max_age_secs / 3).max(1))
    }
}

/// A legacy peer-wait budget retained for configuration serialization compatibility.
#[derive(Serialize, Deserialize, Debug, Clone, Copy)]
#[serde(transparent)]
struct PeerReadinessTimeout(Duration);

impl Default for PeerReadinessTimeout {
    fn default() -> Self {
        Self(Duration::from_secs(120))
    }
}

/// The maximum size, in bytes, of a gossip message payload (`GossipMessage::data`).
///
/// This is a protocol constant, not a per-node tunable, and is deliberately identical on every
/// node. The gossip reject path Fatal-bans the *relaying* peer for delivering an oversized payload
/// (`RejectReason::TooLarge` -> `RejectPenalty::FatalRelayer`), and that attribution is sound only
/// if every honest node applies the identical bound: under gossipsub `Strict` validation a peer
/// that deems a message `TooLarge` reports `Reject` and never forwards it, so a delivered oversized
/// payload is genuine relayer misbehavior. The bound is enforced symmetrically on both the publish
/// path (the network layer refuses to originate a larger message) and the receive path, so an
/// honest node never emits one for its peers to reject. A per-node bound would instead let an
/// honest relayer configured with a larger limit be Fatal-banned for forwarding a payload that is
/// under its own limit but over ours, so the bound is fixed here network-wide rather than read from
/// operator config. The largest legitimate gossip message is a `Certificate`; 12,000 bytes is sized
/// to accommodate it.
pub const MAX_GOSSIP_MESSAGE_SIZE: usize = 12_000;

/// The prefix of the epoch-vote gossip topic. The topic is this prefix and the chain id.
pub const EPOCH_VOTE_TOPIC_PREFIX: &str = "tn-epoch-vote-";

/// The prefix of the consensus-output gossip topic. The topic is this prefix and the chain id.
pub const CONSENSUS_OUTPUT_TOPIC_PREFIX: &str = "tn-consensus-output-";

/// Configurations for libp2p library.
#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(default)]
pub struct LibP2pConfig {
    /// Maximum message size between request/response network messages in bytes.
    ///
    /// A request or response over this size is a codec violation, and the node charges the peer
    /// that sent it. Lowering this below what honest peers send therefore penalizes them.
    pub max_rpc_message_size: usize,
    /// The maximum duration to keep an idle connection alive between peers.
    ///
    /// The strategy for TN is to rely on QUIC to send keep alive messages instead of adding
    /// another behaviour to the swarm.
    pub max_idle_connection_timeout: Duration,
    /// The maximum number of pending peer-exchance disconnect messages before this node
    /// immediately disconnects.
    ///
    /// When Self::target_num_peers is reached, this node disconnects gracefully from the connected
    /// peer and exchanges peer information to faciliate discovery. The current solution
    /// requires an async task to wait for an ack before timing out. This is a workaround until
    /// a custom RPC NetworkBehaviour is implemented. The ideal approach is to use a custom
    /// `ConnectionHandler` and support an event that disconnects as soon as the message is
    /// sent.
    ///
    /// This limit is set to prevent a node from spawning too many disconnect tasks.
    pub max_px_disconnects: usize,
    /// The maximum amount of time to wait for a peer's ack during a px_disconnect before forcing
    /// the disconnect.
    pub px_disconnect_timeout: Duration,
    /// The k-bucket size for kademlia.
    pub k_bucket_size: NonZeroUsize,
    /// The TTL applied to kademlia records — both the libp2p record TTL and the
    /// local store's `expires` timestamp. Drives eviction of records that are
    /// never refreshed. Also used for provider record TTL.
    pub kad_record_ttl: Duration,
    /// How often this node republishes its own kademlia records.
    ///
    /// Must be nonzero to give republication a positive cadence. Must also be <
    /// `kad_record_ttl`, otherwise records expire before they are refreshed.
    pub kad_publication_interval: Duration,
    /// The libp2p-kad replication cadence of peers on earlier releases.
    ///
    /// This node does not use it: network-libp2p disables the libp2p-kad record job and
    /// republishes only its own record on `kad_publication_interval`. The field stays so that
    /// existing configuration files parse and validate without change.
    ///
    /// On those peers this cadence drives the dominant inbound `PutRecord` fan-in each node sees
    /// from each peer (see `MAX_PUT_RECORDS_PER_WINDOW` in network-libp2p). Pinned explicitly
    /// so the value is a deliberate choice rather than an inherited libp2p default; the
    /// default matches the libp2p default (1h).
    ///
    /// Exactly zero panics libp2p's replication job on the first swarm poll. Must also be <
    /// `kad_record_ttl`, otherwise other publishers' records expire before they are re-replicated.
    pub kad_replication_interval: Duration,
    /// The chain id, used to namespace every libp2p wire protocol and gossip
    /// topic so nodes on different chains never negotiate a connection or share
    /// a gossip mesh.
    ///
    /// Sourced from `genesis.config.chain_id` and stamped onto this config at
    /// node startup (see `NetworkConfig::set_chain_id`). It is not an operator
    /// tunable, so it is intentionally skipped during (de)serialization and
    /// never written to the config file; genesis is the single source of truth.
    #[serde(skip)]
    pub chain_id: u64,
}

impl LibP2pConfig {
    /// Reject kad cadences that would panic the network task or break record persistence.
    ///
    /// A zero `kad_replication_interval` makes libp2p's `PutRecordJob` re-arm with a deadline
    /// equal to the current time, triggering its unconditional assertion on the first swarm
    /// poll. Publication and replication must also occur before records expire. Validate at
    /// startup beside [`ScoreConfig::validate`] so an invalid cadence produces a field-named
    /// configuration error before either critical network task starts.
    pub fn validate(&self) -> eyre::Result<()> {
        eyre::ensure!(
            !self.kad_replication_interval.is_zero(),
            "LibP2pConfig.kad_replication_interval must be non-zero",
        );
        eyre::ensure!(
            self.kad_replication_interval < self.kad_record_ttl,
            "LibP2pConfig.kad_replication_interval ({:?}) must be < kad_record_ttl ({:?}) \
             or records expire before they are re-replicated",
            self.kad_replication_interval,
            self.kad_record_ttl,
        );
        eyre::ensure!(
            !self.kad_publication_interval.is_zero(),
            "LibP2pConfig.kad_publication_interval must be non-zero",
        );
        eyre::ensure!(
            self.kad_publication_interval < self.kad_record_ttl,
            "LibP2pConfig.kad_publication_interval ({:?}) must be < kad_record_ttl ({:?}) \
             or records expire before they are refreshed",
            self.kad_publication_interval,
            self.kad_record_ttl,
        );
        Ok(())
    }

    /// Return the primary gossip topic for `chain_id`.
    pub fn primary_topic(chain_id: u64) -> String {
        format!("tn-primary-{chain_id}")
    }

    /// Return the consensus-output gossip topic for `chain_id`.
    pub fn consensus_output_topic(chain_id: u64) -> String {
        format!("{CONSENSUS_OUTPUT_TOPIC_PREFIX}{chain_id}")
    }

    /// Return the epoch-vote gossip topic for `chain_id`.
    pub fn epoch_vote_topic(chain_id: u64) -> String {
        format!("{EPOCH_VOTE_TOPIC_PREFIX}{chain_id}")
    }

    /// Return the worker-batch gossip topic for worker `worker_id` on `chain_id`.
    ///
    /// Every worker has its own batch gossip mesh, so a batch gossiped by worker `k` of one
    /// validator only reaches worker `k` of the others.
    pub fn worker_batch_topic(chain_id: u64, worker_id: WorkerId) -> String {
        format!("tn-worker-{chain_id}-{worker_id}")
    }
}

impl Default for LibP2pConfig {
    fn default() -> Self {
        Self {
            max_rpc_message_size: 1024 * 1024,                    // 1 MiB
            max_idle_connection_timeout: Duration::from_secs(65), // same as quic handshake
            max_px_disconnects: 10,
            px_disconnect_timeout: Duration::from_secs(3),
            k_bucket_size: K_VALUE,
            kad_record_ttl: Duration::from_secs(48 * 60 * 60),
            kad_publication_interval: Duration::from_secs(12 * 60 * 60),
            kad_replication_interval: Duration::from_secs(60 * 60),
            // Overwritten from genesis at node startup via `NetworkConfig::set_chain_id`.
            chain_id: 0,
        }
    }
}

/// Configuration for state syncing operations.
#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(default)]
pub struct SyncConfig {
    /// Maximum number of rounds that can be skipped for a single authority when requesting missing
    /// certificates.
    pub max_skip_rounds_for_missing_certs: usize,
    /// Maximum time to spend collecting certificates from the local storage.
    pub max_db_read_time_for_fetching_certificates: Duration,
    /// Controls how far ahead of the local node's progress external certificates are allowed to
    /// be. When a certificate arrives from another node, its round number is compared against
    /// the highest round that this node has processed locally. If the difference exceeds this
    /// limit, the certificate is rejected to prevent memory exhaustion from storing too many
    /// future certificates.
    ///
    /// For example, if the local node has processed up to round 1000 and this limit is set to 500,
    /// certificates from round 1501 or higher will be rejected. This creates a sliding window of
    /// acceptable rounds that moves forward as the node processes more certificates.
    ///
    /// Memory Impact:
    /// The memory footprint scales with the number of validators (N), this limit (L), and the
    /// certificate size (S). The approximate maximum memory usage is: N * L * S.
    /// With typical values:
    ///   - 100 validators
    ///   - 1000 round limit
    ///   - 3.3KB per certificate
    ///
    /// The maximum memory usage would be: 100 * 1000 * 3.3KB = 330MB
    pub max_diff_between_external_cert_round_and_highest_local_round: u32,
    /// Maximum duration for a round to update before the GC requests certificates from peers.
    ///
    /// On the happy path, this duration should never be reached. It is a safety measure for the
    /// node to try and recover after enough parents weren't received for a round within time.
    pub max_consenus_round_timeout: Duration,
    /// The maximum number of rounds that a proposed header can be behind the node's local round.
    pub max_proposed_header_age_limit: Round,
    /// How far a header's creation time may run ahead of this node's clock before the voter
    /// stops waiting it out.
    ///
    /// This absorbs small clock drift between validators. The voter measures how far the header
    /// is ahead of local time and responds in one of three ways:
    ///
    /// - Within this tolerance, it waits out the lead in milliseconds, then decides whether to
    ///   vote.
    /// - Beyond this tolerance but within this tolerance plus [`crate::Parameters::vote_timeout`],
    ///   it answers with a retryable response and charges no penalty. The proposer retries the
    ///   request, and by then the lead may be back within tolerance.
    /// - Further ahead, it rejects the header without a score penalty. Clock skew may be local to
    ///   either peer, so rejecting the header must not prevent recovery through that peer.
    ///
    /// Defaults to 250 ms, and [`NetworkConfig::read_config`] logs a warning for values above one
    /// second.
    ///
    /// The within-tolerance check compares milliseconds when
    /// [`tn_types::forks::subsecond_timestamp_active`] holds for the header's epoch. Earlier
    /// epochs carry whole-second header timestamps, so there the check rounds this tolerance up
    /// to the next whole second: the 250 ms default behaves as 1 s.
    ///
    /// The config file accepts either a bare integer, read as whole seconds (the format older
    /// config files use, and logged as a warning when read), or a humantime string such as
    /// `"250ms"` or `"1s"`. The value is always written back as a humantime string.
    #[serde(deserialize_with = "secs_or_humantime", serialize_with = "humantime_serde::serialize")]
    pub max_header_time_drift_tolerance: Duration,
    /// The maximum number of missing certificates a CVV peer can request within GC window.
    ///
    /// NOTE: this DOES NOT affect nodes that are syncing full state.
    pub max_num_missing_certs_within_gc_round: usize,
    /// The periodic interval between rounds to directly verify certificates when verifying bulk
    /// sync transfers.
    ///
    /// This value is used by `CertificateValidator::requires_direct_verification`
    pub certificate_verification_round_interval: Round,
    /// The number of certificates to verify within each partitioned chunk.
    ///
    /// This value is used by `CertificateValidator::requires_direct_verification`
    pub certificate_verification_chunk_size: usize,
    /// How long the observer's consensus-header catch-up loop waits between polls of local
    /// storage while a missing range is being fetched.
    ///
    /// Used by `state_sync::spawn_stream_consensus_headers`. Only affects nodes that follow
    /// consensus (CVV-inactive / observer), not active CVVs.
    pub consensus_header_catch_up_poll_interval: Duration,
    /// Number of consecutive no-progress catch-up polls the observer tolerates before it
    /// re-drives a state-sync request for the missing consensus-header range.
    ///
    /// At the default poll interval this bounds a single passive wait to roughly
    /// `consensus_header_catch_up_poll_interval * consensus_header_catch_up_max_no_progress`
    /// before the observer actively re-requests the range instead of waiting for gossip.
    pub consensus_header_catch_up_max_no_progress: u32,
}

impl Default for SyncConfig {
    fn default() -> Self {
        Self {
            max_skip_rounds_for_missing_certs: 1_000,
            max_db_read_time_for_fetching_certificates: Duration::from_secs(10),
            max_diff_between_external_cert_round_and_highest_local_round: 1_000,
            max_consenus_round_timeout: Duration::from_secs(30),
            max_proposed_header_age_limit: 3,
            max_header_time_drift_tolerance: Duration::from_millis(250),
            max_num_missing_certs_within_gc_round: 50,
            certificate_verification_round_interval: 50,
            certificate_verification_chunk_size: 50,
            // 600 * 100ms = 60 seconds of passive polling before actively re-driving a request.
            consensus_header_catch_up_poll_interval: Duration::from_millis(100),
            consensus_header_catch_up_max_no_progress: 600,
        }
    }
}

impl QuicConfig {
    /// Apply an allocation as an upper bound without increasing explicitly lower QUIC settings.
    pub fn with_budget(&self, budget: Option<SwarmNetworkBudget>) -> Self {
        budget.map_or_else(
            || self.clone(),
            |budget| {
                let max_connection_data =
                    self.max_connection_data.min(budget.receive_credit_per_connection());
                Self {
                    max_concurrent_stream_limit: self
                        .max_concurrent_stream_limit
                        .min(budget.streams_per_connection()),
                    max_connection_data,
                    max_stream_data: self.max_stream_data.min(max_connection_data),
                    ..self.clone()
                }
            },
        )
    }
}

/// Configurations for network peers.
#[derive(Serialize, Deserialize, Debug, Clone, Copy)]
#[serde(default)]
pub struct PeerConfig {
    /// The interval (secs) for updating peer status.
    pub heartbeat_interval: u64,
    /// The target number of connected peers.
    pub target_num_peers: usize,
    /// The requested timeout for dialing a peer.
    /// The network raises this to cover all signed endpoints plus transport and delivery slack.
    pub dial_timeout: Duration,
    /// A fraction of `Self::target_num_peers` that is allowed to connect to this node in excess of
    /// `PeerManager::target_num_peers`.
    ///
    /// NOTE: If `Self::target_num_peers` is 20 and peer_excess_factor = 0.1 this node allows 10%
    /// more peers, i.e 22.
    pub peer_excess_factor: f32,
    /// The fraction of extra peers beyond the Self::peer_excess_factor that this node is allowed
    /// to dial for requiring subnet peers.
    ///
    /// NOTE: If the target peer limit is 50, and the excess peer limit is 55, and this node
    /// already has 55 peers, this value provisions a few more slots for dialing priority peers
    /// for validator responsibilities.
    pub priority_peer_excess: f32,
    /// A fraction of `Self::target_num_peers`: the number of peers this node dialed that the
    /// heartbeat's prune keeps.
    pub target_outbound_only_factor: f32,
    /// A fraction of `Self::target_num_peers` that sets a threshold before the node tries to
    /// discovery peers.
    ///
    /// NOTE: Self::min_outbound_only_factor must be < Self::target_outbound_only_factor.
    pub min_outbound_only_factor: f32,
    /// The minimum amount of time before peers are allowed to reconnect after this node
    /// disconnects due to too many peers.
    ///
    /// If peers try to connect before the reconnection timeout passes, the swarm denies the
    /// connection attempt. This essentially results in a temporary ban at the swarm level.
    pub excess_peers_reconnection_timeout: Duration,
    /// The maximum number of banned peers to maintain before pruning.
    pub max_banned_peers: usize,
    /// The maximum number of disconnected peers to maintain before pruning.
    pub max_disconnected_peers: usize,
    /// The maximum number of entries retained in the temporarily-banned reconnection cache.
    ///
    /// This bounds the `temporarily_banned` cache (`BannedPeerCache`), which is keyed by `PeerId`
    /// and otherwise grows only with the reputation-ban rate between heartbeats. On overflow the
    /// oldest entry is evicted, so the cache never exceeds this size regardless of ban admission
    /// rate. This is distinct from `max_banned_peers`, which bounds the reputation-ban table in
    /// `AllPeers`; this knob bounds the swarm-level reconnection-timeout cache.
    pub max_temporarily_banned_peers: usize,
    /// The config for scoring peers.
    pub score_config: ScoreConfig,
}

impl Default for PeerConfig {
    fn default() -> Self {
        // 50% more than kademlia target
        let target_num_peers = (K_VALUE.get() / 2) + K_VALUE.get();

        Self {
            heartbeat_interval: 30,
            target_num_peers,
            dial_timeout: Duration::from_secs(15),
            peer_excess_factor: 0.3,
            priority_peer_excess: 0.2,
            target_outbound_only_factor: 0.3,
            min_outbound_only_factor: 0.2,
            excess_peers_reconnection_timeout: Duration::from_secs(600),
            max_banned_peers: 100,
            max_disconnected_peers: 100,
            max_temporarily_banned_peers: 100,
            score_config: ScoreConfig::default(),
        }
    }
}

impl PeerConfig {
    /// Reject an outbound floor the heartbeat's prune cannot honour.
    ///
    /// The prune keeps `Self::target_outbound_peers` of the peers this node dialed (issue
    /// #1939). A `target_outbound_only_factor` above `1.0` puts that floor above
    /// `target_num_peers`, so the prune can leave the node above its target with only dialed
    /// peers. At the default excess factors, above about `4/3` it never removes a dialed peer
    /// that is not exempt, since a connection this node dialed is closed once
    /// `Self::max_outbound_dialing_peers` peers are connected. A `NaN` or negative factor would
    /// silently turn the floor off. Validate at startup beside [`ScoreConfig::validate`] so a bad
    /// value is refused with a field-named error.
    pub fn validate(&self) -> eyre::Result<()> {
        let factor = self.target_outbound_only_factor;
        eyre::ensure!(
            factor.is_finite() && (0.0..=1.0).contains(&factor),
            "PeerConfig.target_outbound_only_factor must be between 0.0 and 1.0, got {factor}",
        );
        Ok(())
    }

    /// The maximum number of peers allowed to connect to this node.
    pub fn max_peers(&self) -> usize {
        (self.target_num_peers as f32 * (1.0 + self.peer_excess_factor)).ceil() as usize
    }

    /// The maximum number of peers allowed when dialing a priority peer.
    ///
    /// Priority peers are known validators that dialed this node or a peer that is explicitly
    /// dialed.
    pub fn max_priority_peers(&self) -> usize {
        (self.target_num_peers as f32 * (1.0 + self.peer_excess_factor + self.priority_peer_excess))
            .ceil() as usize
    }

    /// The minimum number of outbound peers that we reach before we start another discovery query.
    pub fn min_outbound_only_peers(&self) -> usize {
        (self.target_num_peers as f32 * self.min_outbound_only_factor).ceil() as usize
    }

    /// The number of peers this node dialed that the heartbeat's prune keeps (issue #1939).
    pub fn target_outbound_peers(&self) -> usize {
        (self.target_num_peers as f32 * self.target_outbound_only_factor).ceil() as usize
    }

    /// The maximum number of peers that are connected or dialing before we refuse to do another
    /// discovery search for more outbound peers. We can use up to half the priority peer excess
    /// allocation.
    pub fn max_outbound_dialing_peers(&self) -> usize {
        (self.target_num_peers as f32
            * (1.0 + self.peer_excess_factor + self.priority_peer_excess / 2.0))
            .ceil() as usize
    }

    /// The max number of peers to maintain for potential discovery attempts.
    pub fn max_discovery_peers(&self) -> usize {
        self.target_num_peers * 2
    }
}

/// Configuration for peer scoring parameters
#[derive(Serialize, Deserialize, Clone, Debug, Copy)]
#[serde(default)]
pub struct ScoreConfig {
    /// The default score for new peers.
    pub default_score: f64,
    /// The maximum score a peer can obtain.
    pub max_score: f64,
    /// The minimum score a peer can obtain.
    pub min_score: f64,
    /// The halflife of a peer's score in seconds.
    pub score_halflife: f64,
    /// The minimum amount of time (seconds) a peer is banned before their score begins to decay.
    pub banned_before_decay_secs: u64,
    /// Aggregate score at or below which a peer is disconnected.
    ///
    /// This is the live disconnect threshold read by the reputation decision; lowering it makes
    /// the node more tolerant of misbehaving peers before disconnecting them.
    pub min_score_before_disconnect: f64,
    /// Aggregate score at or below which a peer is banned.
    ///
    /// This is the live ban threshold: it drives both the reputation decision and the ban/decay
    /// lockout, so the two always agree.
    pub min_score_before_ban: f64,
}

impl Default for ScoreConfig {
    fn default() -> Self {
        ScoreConfig {
            default_score: 0.0,
            max_score: 100.0,
            min_score: -100.0,
            // 5-minute halflife: transient WAN penalties (peer flap, slow request) decay
            // out within a couple of half-lives so they do not accumulate across the
            // observer-join window.
            score_halflife: 300.0,
            // Short lockout so a peer that crosses the ban threshold can recover within
            // one operator-attention window. DoS protection comes from the ban threshold
            // itself, not from the lockout duration — a peer that keeps misbehaving will
            // simply hit the threshold again.
            banned_before_decay_secs: 30 * 60, // 30 minutes
            min_score_before_disconnect: -20.0,
            min_score_before_ban: -50.0,
        }
    }
}

impl ScoreConfig {
    /// Returns the banned before decay duration
    pub fn banned_before_decay(&self) -> Duration {
        Duration::from_secs(self.banned_before_decay_secs)
    }

    /// Calculate the halflife decay constant =
    /// -(2.0f64.ln()) / self.score_halflife
    pub fn halflife_decay(&self) -> f64 {
        -(2.0f64.ln()) / self.score_halflife
    }

    /// Reject a score configuration that would panic or silently disable peer reputation.
    ///
    /// Every field here is read live on the peer-scoring path, so a bad value crashes or
    /// corrupts scoring at an unpredictable later moment rather than at config load:
    ///
    /// - `Score::add` clamps the aggregate score into `[min_score, max_score]` with `f64::clamp`,
    ///   which panics if `min_score > max_score` or if either bound is `NaN`.
    /// - `min_score_before_disconnect` / `min_score_before_ban` gate every reputation decision; a
    ///   `NaN` there makes each `score <= threshold` comparison false, so a misbehaving peer is
    ///   never disconnected or banned (a silent DoS-tolerance failure).
    /// - `default_score` seeds every new peer's score; a `NaN` there poisons the same comparisons
    ///   for that peer.
    /// - `Self::halflife_decay` divides `-ln(2)` by `score_halflife`; a `0.0` yields `-inf` and a
    ///   negative value flips exponential decay into unbounded growth.
    ///
    /// Validate at startup, on the same footing as `Parameters::validate`, so a bad score
    /// config fails fast with a field-named error rather than halting the running swarm at
    /// the first peer penalty.
    pub fn validate(&self) -> eyre::Result<()> {
        [
            ("default_score", self.default_score),
            ("max_score", self.max_score),
            ("min_score", self.min_score),
            ("min_score_before_disconnect", self.min_score_before_disconnect),
            ("min_score_before_ban", self.min_score_before_ban),
            ("score_halflife", self.score_halflife),
        ]
        .into_iter()
        .try_for_each(|(name, value)| {
            eyre::ensure!(value.is_finite(), "ScoreConfig.{name} must be finite, got {value}");
            Ok(())
        })?;
        eyre::ensure!(
            self.min_score <= self.max_score,
            "ScoreConfig.min_score ({}) must be <= max_score ({})",
            self.min_score,
            self.max_score,
        );
        eyre::ensure!(
            self.score_halflife > 0.0,
            "ScoreConfig.score_halflife must be > 0, got {}",
            self.score_halflife,
        );
        Ok(())
    }
}

/// Deserialize a [`Duration`] from either a bare integer of seconds or a humantime string.
///
/// The integer form keeps older config files loading: nodes persisted
/// `max_header_time_drift_tolerance: 1` when that field was a whole number of seconds, and a
/// plain humantime deserializer rejects the bare integer.
///
/// Reading the integer form logs a warning each time it is parsed. Older binaries persisted
/// their whole-second default, so an upgraded node keeps that value, rather than the sub-second
/// default, until an operator rewrites it.
fn secs_or_humantime<'de, D>(deserializer: D) -> Result<Duration, D::Error>
where
    D: Deserializer<'de>,
{
    /// Accepts an unsigned integer as seconds or a string parsed by humantime.
    struct SecsOrHumantime;

    impl Visitor<'_> for SecsOrHumantime {
        type Value = Duration;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter
                .write_str("a whole number of seconds or a humantime duration such as \"250ms\"")
        }

        fn visit_u64<E: de::Error>(self, secs: u64) -> Result<Duration, E> {
            let drift_tolerance = Duration::from_secs(secs);
            warn!(
                target: "tn::config",
                ?drift_tolerance,
                default = ?SyncConfig::default().max_header_time_drift_tolerance,
                "max_header_time_drift_tolerance is a bare integer of seconds, the format older \
                 binaries wrote, so this node runs with that tolerance instead of the default; set \
                 a humantime value such as \"250ms\" in the network config to change it"
            );
            Ok(drift_tolerance)
        }

        fn visit_str<E: de::Error>(self, value: &str) -> Result<Duration, E> {
            humantime_serde::re::humantime::parse_duration(value).map_err(E::custom)
        }
    }

    deserializer.deserialize_any(SecsOrHumantime)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::{rngs::StdRng, SeedableRng};
    use tn_types::{BlsKeypair, Multiaddr, NetworkKeypair};

    /// Default and legacy configs retain the production two-minute readiness budget.
    #[test]
    fn peer_readiness_timeout_defaults_to_two_minutes() -> eyre::Result<()> {
        assert_eq!(NetworkConfig::default().peer_readiness_timeout(), Duration::from_secs(120));
        let legacy: NetworkConfig = serde_yaml::from_str("{}")?;
        assert_eq!(legacy.peer_readiness_timeout(), Duration::from_secs(120));
        Ok(())
    }

    /// The readiness budget survives operator YAML and a configured serialization round trip.
    #[test]
    fn peer_readiness_timeout_yaml_round_trips() -> eyre::Result<()> {
        let configured: NetworkConfig =
            serde_yaml::from_str("peer_readiness_timeout: {secs: 5, nanos: 0}")?;
        assert_eq!(configured.peer_readiness_timeout(), Duration::from_secs(5));
        let mut config = NetworkConfig::default();
        config.set_peer_readiness_timeout(Duration::from_millis(125));
        let parsed: NetworkConfig = serde_yaml::from_str(&serde_yaml::to_string(&config)?)?;
        assert_eq!(parsed.peer_readiness_timeout(), Duration::from_millis(125));
        Ok(())
    }

    /// Real keys and addresses, so fixtures exercise real key decoding.
    fn bootstrap_fixture() -> eyre::Result<BTreeMap<BlsPublicKey, BootstrapServer>> {
        Ok(tn_types::test_utils::bootstrap_servers_fixture())
    }

    /// A committee at `epoch` whose members are the [`bootstrap_fixture`] servers, and that
    /// fixture as its complete launch inventory.
    fn launch_fixture(
        epoch: tn_types::Epoch,
    ) -> eyre::Result<(Committee, BTreeMap<BlsPublicKey, BootstrapServer>)> {
        let peers = bootstrap_fixture()?;
        let mut builder = tn_types::CommitteeBuilder::new(epoch);
        peers.keys().for_each(|key| builder.add_authority(*key, tn_types::Address::ZERO));
        Ok((builder.build(), peers))
    }

    /// Build hubs with explicit worker IDs from real genesis identities.
    fn trusted_fixture() -> eyre::Result<BTreeMap<BlsPublicKey, TrustedNode>> {
        bootstrap_fixture().and_then(|peers| {
            peers
                .into_iter()
                .map(|(bls, server)| {
                    let worker =
                        server.worker(0).cloned().ok_or_else(|| eyre::eyre!("genesis worker 0"))?;
                    let workers = [(0, worker), (1, server.primary.clone())].into_iter().collect();
                    Ok((bls, TrustedNode::new(server.primary, workers)))
                })
                .collect()
        })
    }

    /// Return a node identity that no fixture entry uses.
    fn outside_identity() -> (BlsPublicKey, P2pNode, Vec<P2pNode>) {
        let endpoint = || {
            P2pNode::from((NetworkKeypair::generate_ed25519().public().into(), Multiaddr::empty()))
        };
        (
            *BlsKeypair::generate(&mut StdRng::from_seed([7; 32])).public(),
            endpoint(),
            vec![endpoint(), endpoint()],
        )
    }

    /// Validate as a node whose identity no fixture entry uses.
    fn validate_outside(
        config: &mut NetworkConfig,
        bootstrap: &BTreeMap<BlsPublicKey, BootstrapServer>,
        num_workers: usize,
    ) -> Result<(), TrustedNodeConfigError> {
        let (bls, primary, workers) = outside_identity();
        config.validate_trusted_nodes(bootstrap, num_workers, &bls, &primary, &workers)
    }

    /// YAML preserves multiple hubs and explicit worker IDs, and old files need no new key.
    #[test]
    fn trusted_nodes_round_trip_multiple_workers() -> eyre::Result<()> {
        let config = NetworkConfig { trusted_nodes: trusted_fixture()?, ..Default::default() };
        let mut parsed: NetworkConfig = serde_yaml::from_str(&serde_yaml::to_string(&config)?)?;
        assert_eq!(parsed.trusted_nodes(), config.trusted_nodes());
        validate_outside(&mut parsed, &BTreeMap::new(), 2)?;
        assert!(parsed.trusted_nodes().values().all(|node| node.worker(0).is_some()
            && node.worker(1).is_some()
            && node.worker(2).is_none()));
        let legacy: NetworkConfig = serde_yaml::from_str("hostname: legacy\n")?;
        assert!(legacy.trusted_nodes().is_empty());
        Ok(())
    }

    /// Missing and unsupported worker IDs fail before any swarm can be spawned.
    #[test]
    fn trusted_nodes_require_every_supported_worker() -> eyre::Result<()> {
        let mut config = NetworkConfig { trusted_nodes: trusted_fixture()?, ..Default::default() };
        [1, 3].into_iter().try_for_each(|count| -> eyre::Result<()> {
            let error = validate_outside(&mut config, &BTreeMap::new(), count)
                .err()
                .ok_or_else(|| eyre::eyre!("expected invalid worker coverage"))?;
            assert!(error.to_string().contains(".workers: expected every worker ID"));
            Ok(())
        })
    }

    /// The startup selector keeps worker identities and addresses isolated by worker ID.
    #[test]
    fn trusted_nodes_worker_endpoint_isolation() -> eyre::Result<()> {
        let config = NetworkConfig { trusted_nodes: trusted_fixture()?, ..Default::default() };
        let worker0 = config.trusted_worker_peers(0);
        let worker1 = config.trusted_worker_peers(1);
        assert_eq!(worker0.len(), config.trusted_nodes().len());
        assert_eq!(worker1.len(), config.trusted_nodes().len());
        config.trusted_nodes().iter().for_each(|(bls, node)| {
            assert_eq!(worker0.get(bls), node.worker(0));
            assert_eq!(worker1.get(bls), node.worker(1));
            assert_ne!(worker0.get(bls), worker1.get(bls));
        });
        assert!(config.trusted_worker_peers(2).is_empty());
        Ok(())
    }

    /// Bootstrap and trusted entries may share hints, but cannot bind one BLS key to two IDs.
    #[test]
    fn trusted_nodes_reject_conflicting_bootstrap_identity() -> eyre::Result<()> {
        let bootstrap = bootstrap_fixture()?;
        let trusted: BTreeMap<_, _> = bootstrap
            .iter()
            .map(|(bls, server)| {
                (
                    *bls,
                    TrustedNode::new(
                        server.primary.clone(),
                        server
                            .workers
                            .iter()
                            .cloned()
                            .enumerate()
                            .filter_map(|(id, worker)| {
                                WorkerId::try_from(id).ok().map(|id| (id, worker))
                            })
                            .collect(),
                    ),
                )
            })
            .collect();
        let mut config = NetworkConfig { trusted_nodes: trusted, ..Default::default() };
        validate_outside(&mut config, &bootstrap, 1)?;
        let alternate =
            bootstrap.values().nth(1).ok_or_else(|| eyre::eyre!("second hub"))?.primary.clone();
        let first =
            config.trusted_nodes.values_mut().next().ok_or_else(|| eyre::eyre!("first hub"))?;
        *first = TrustedNode::new(alternate.clone(), [(0, alternate)].into_iter().collect());
        let error = validate_outside(&mut config, &bootstrap, 1)
            .err()
            .ok_or_else(|| eyre::eyre!("expected conflicting BLS binding"))?;
        assert!(error.to_string().contains("contradictory PeerId bindings"));
        Ok(())
    }

    /// A PeerId cannot be assigned to multiple BLS identities in the same swarm.
    #[test]
    fn trusted_nodes_reject_duplicate_peer_identity() -> eyre::Result<()> {
        let mut trusted = trusted_fixture()?;
        let endpoint =
            trusted.values().next().ok_or_else(|| eyre::eyre!("first hub"))?.primary().clone();
        trusted.values_mut().for_each(|node| {
            *node = TrustedNode::new(
                endpoint.clone(),
                [(0, endpoint.clone()), (1, endpoint.clone())].into_iter().collect(),
            );
        });
        let mut config = NetworkConfig { trusted_nodes: trusted, ..Default::default() };
        let error = validate_outside(&mut config, &BTreeMap::new(), 2)
            .err()
            .ok_or_else(|| eyre::eyre!("expected duplicate PeerId"))?;
        assert!(error.to_string().contains("assigned to multiple BLS keys"));
        Ok(())
    }

    /// A /p2p address suffix must identify the expected authenticated transport key.
    #[test]
    fn trusted_nodes_reject_conflicting_address_identity() -> eyre::Result<()> {
        let mut trusted = trusted_fixture()?;
        let node = trusted.values_mut().next().ok_or_else(|| eyre::eyre!("first hub"))?;
        let mut endpoint = node.primary().clone();
        endpoint.network_address.push(libp2p::multiaddr::Protocol::P2p(libp2p::PeerId::random()));
        *node = TrustedNode::new(
            endpoint,
            [(0, node.primary().clone()), (1, node.primary().clone())].into_iter().collect(),
        );
        let mut config = NetworkConfig { trusted_nodes: trusted, ..Default::default() };
        let error = validate_outside(&mut config, &BTreeMap::new(), 2)
            .err()
            .ok_or_else(|| eyre::eyre!("expected conflicting address identity"))?;
        assert!(error.to_string().contains("address /p2p identity must match network key"));
        Ok(())
    }

    /// A shared hub list may name this node; a matching self entry is valid and skipped.
    #[test]
    fn trusted_nodes_skip_matching_self_entry() -> eyre::Result<()> {
        let mut config = NetworkConfig { trusted_nodes: trusted_fixture()?, ..Default::default() };
        let (bls, node) = config
            .trusted_nodes()
            .iter()
            .next()
            .map(|(bls, node)| (*bls, node.clone()))
            .ok_or_else(|| eyre::eyre!("first hub"))?;
        let workers: Vec<_> = (0..2).filter_map(|id| node.worker(id).cloned()).collect();
        let count = config.trusted_nodes().len();
        config.validate_trusted_nodes(&BTreeMap::new(), 2, &bls, node.primary(), &workers)?;
        assert_eq!(config.trusted_nodes().len() + 1, count);
        assert!(!config.trusted_nodes().contains_key(&bls));
        Ok(())
    }

    /// This node's BLS key with another network key is a contradictory self entry.
    #[test]
    fn trusted_nodes_reject_self_bls_with_other_network_key() -> eyre::Result<()> {
        let mut config = NetworkConfig { trusted_nodes: trusted_fixture()?, ..Default::default() };
        let bls = *config.trusted_nodes().keys().next().ok_or_else(|| eyre::eyre!("first hub"))?;
        let (_, primary, workers) = outside_identity();
        let error = config
            .validate_trusted_nodes(&BTreeMap::new(), 2, &bls, &primary, &workers)
            .err()
            .ok_or_else(|| eyre::eyre!("expected self identity mismatch"))?;
        assert!(error.to_string().contains("own BLS key must use this node's network key"));
        Ok(())
    }

    /// Another hub cannot use one of this node's network keys.
    #[test]
    fn trusted_nodes_reject_other_bls_with_own_network_key() -> eyre::Result<()> {
        let mut config = NetworkConfig { trusted_nodes: trusted_fixture()?, ..Default::default() };
        let primary = config
            .trusted_nodes()
            .values()
            .next()
            .map(|node| node.primary().clone())
            .ok_or_else(|| eyre::eyre!("first hub"))?;
        let (bls, _, workers) = outside_identity();
        let error = config
            .validate_trusted_nodes(&BTreeMap::new(), 2, &bls, &primary, &workers)
            .err()
            .ok_or_else(|| eyre::eyre!("expected network key owned by this node"))?;
        assert!(error.to_string().contains("belongs to this node"));
        Ok(())
    }

    /// Launch inventory round-trips and is independent of bootstrap override selection.
    #[test]
    fn committee_peers_round_trip_and_preserve_bootstrap_selection() -> eyre::Result<()> {
        let (committee, inventory) = launch_fixture(0)?;
        let config = NetworkConfig { committee_peers: inventory.clone(), ..Default::default() };
        let parsed: NetworkConfig = serde_yaml::from_str(&serde_yaml::to_string(&config)?)?;
        assert_eq!(parsed.committee_peers(), &inventory);
        let selected = parsed.resolve_bootstrap_peers(&inventory, Some(&BTreeMap::new()));
        assert_eq!(selected, inventory);
        parsed.validate_committee_peers(&committee, &selected)?;
        assert!(NetworkConfig::default().committee_peers().is_empty());
        Ok(())
    }

    /// Missing validators and worker mappings fail at genesis only; later epochs use discovery.
    #[test]
    fn committee_peers_require_complete_launch_coverage() -> eyre::Result<()> {
        let (committee, full) = launch_fixture(0)?;
        let (later, _) = launch_fixture(1)?;
        assert_eq!((committee.epoch(), later.epoch()), (0, 1));
        let mut config = NetworkConfig { committee_peers: full.clone(), ..Default::default() };
        config.validate_committee_peers(&committee, &BTreeMap::new())?;
        config.committee_peers.values_mut().for_each(|peer| peer.workers.clear());
        assert!(config.validate_committee_peers(&committee, &BTreeMap::new()).is_err());
        config.validate_committee_peers(&later, &BTreeMap::new())?;
        config.committee_peers = full;
        config.committee_peers.pop_first().ok_or_else(|| eyre::eyre!("missing fixture peer"))?;
        assert!(config.validate_committee_peers(&committee, &BTreeMap::new()).is_err());
        config.validate_committee_peers(&later, &BTreeMap::new())?;
        Ok(())
    }

    /// Contradictory bootstrap keys, address identities and local keys are actionable errors.
    #[test]
    fn committee_peers_reject_conflicting_identity_hints() -> eyre::Result<()> {
        let (committee, committee_peers) = launch_fixture(0)?;
        let config = NetworkConfig { committee_peers, ..Default::default() };
        let (key, peer) = config
            .committee_peers
            .iter()
            .next()
            .ok_or_else(|| eyre::eyre!("missing fixture peer"))?;
        let other = config
            .committee_peers
            .values()
            .nth(1)
            .ok_or_else(|| eyre::eyre!("missing other peer"))?;
        let mut bootstrap = config.committee_peers.clone();
        bootstrap.get_mut(key).ok_or_else(|| eyre::eyre!("missing bootstrap peer"))?.primary =
            other.primary.clone();
        assert!(config.validate_committee_peers(&committee, &bootstrap).is_err());
        assert!(config.validate_local_committee_peer(*key, None, &other.primary).is_err());
        config.validate_local_committee_peer(*key, None, &peer.primary)?;
        // a staged local worker that the entry does not list is not a conflict
        config.validate_local_committee_peer(*key, Some(WorkerId::MAX), &other.primary)?;
        let mut mismatched = config.clone();
        mismatched
            .committee_peers
            .get_mut(key)
            .ok_or_else(|| eyre::eyre!("missing fixture peer"))?
            .primary
            .network_address = other.primary.network_address.clone();
        assert!(mismatched.validate_committee_peers(&committee, &BTreeMap::new()).is_err());
        Ok(())
    }

    /// One network identity cannot represent different validators or different swarms.
    #[test]
    fn committee_peers_reject_reused_network_identity() -> eyre::Result<()> {
        let (committee, committee_peers) = launch_fixture(0)?;
        let mut config = NetworkConfig { committee_peers, ..Default::default() };
        let primary = config
            .committee_peers
            .values()
            .next()
            .ok_or_else(|| eyre::eyre!("missing fixture peer"))?
            .primary
            .clone();
        let peer = config
            .committee_peers
            .values_mut()
            .nth(1)
            .ok_or_else(|| eyre::eyre!("missing other peer"))?;
        peer.primary = primary;
        assert!(config.validate_committee_peers(&committee, &BTreeMap::new()).is_err());
        Ok(())
    }

    /// Repeated YAML validator keys fail instead of silently discarding an operator entry.
    #[test]
    fn committee_peers_reject_duplicate_yaml_keys() -> eyre::Result<()> {
        let peers = bootstrap_fixture()?;
        let (key, peer) = peers.iter().next().ok_or_else(|| eyre::eyre!("missing fixture peer"))?;
        let entry = serde_yaml::to_string(&BTreeMap::from([(*key, peer.clone())]))?
            .trim_start_matches("---\n")
            .to_owned();
        let single = entry.lines().map(|line| format!("  {line}\n")).collect::<String>();
        serde_yaml::from_str::<NetworkConfig>(&format!("committee_peers:\n{single}"))?;
        let entries =
            format!("{entry}{entry}").lines().map(|line| format!("  {line}\n")).collect::<String>();
        let error = serde_yaml::from_str::<NetworkConfig>(&format!("committee_peers:\n{entries}"))
            .err()
            .ok_or_else(|| eyre::eyre!("duplicate validator was accepted"))?;
        assert!(error.to_string().contains("committee_peers: duplicate validator"), "{error}");
        Ok(())
    }

    /// Distinct worker identities round-trip and cover every configured swarm.
    #[test]
    fn committee_peers_support_multiple_worker_ids() -> eyre::Result<()> {
        let (committee, mut peers) = launch_fixture(0)?;
        peers.values_mut().for_each(|peer| {
            peer.workers.push(P2pNode {
                network_key: libp2p::identity::Keypair::generate_ed25519().public().into(),
                network_address: peer
                    .workers
                    .first()
                    .map(|worker| {
                        worker
                            .network_address
                            .iter()
                            .filter(|protocol| !matches!(protocol, Protocol::P2p(_)))
                            .collect()
                    })
                    .unwrap_or_else(libp2p::Multiaddr::empty),
                rpc: None,
            });
        });
        let config = NetworkConfig { committee_peers: peers.clone(), ..Default::default() };
        let parsed: NetworkConfig = serde_yaml::from_str(&serde_yaml::to_string(&config)?)?;
        assert_eq!(parsed.committee_peers(), &peers);
        parsed.validate_committee_peers(&committee, &BTreeMap::new()).map_err(Into::into)
    }

    /// Network config round-trips every worker and peer in the current bootstrap format.
    #[test]
    fn bootstrap_peers_yaml_round_trips_multiple_workers() -> eyre::Result<()> {
        let mut peers = bootstrap_fixture()?;
        assert!(!peers.is_empty());
        peers.values_mut().for_each(|server| server.workers.push(server.primary.clone()));
        assert!(peers.values().all(|server| server.num_workers() == 2));
        let config = NetworkConfig { bootstrap_peers: peers.clone(), ..Default::default() };
        let yaml = serde_yaml::to_string(&config)?;
        let parsed: NetworkConfig = serde_yaml::from_str(&yaml)?;
        assert_eq!(parsed.bootstrap_peers(), &peers);
        Ok(())
    }

    /// Missing files, absent keys, and explicit empty maps keep the chain default.
    #[test]
    fn bootstrap_peers_default_and_legacy_configs_use_chain_default() -> eyre::Result<()> {
        let chain_default = bootstrap_fixture()?;
        let dir = tempfile::tempdir()?;
        let missing = NetworkConfig::read_config(&dir.path().to_path_buf())?;
        assert!(missing.bootstrap_peers().is_empty());
        assert_eq!(missing.resolve_bootstrap_peers(&chain_default, None), chain_default);

        let mut legacy = serde_yaml::to_value(NetworkConfig::default())?;
        assert!(legacy
            .as_mapping_mut()
            .ok_or_else(|| eyre::eyre!("expected network config mapping"))?
            .remove(&serde_yaml::Value::String("bootstrap_peers".into()))
            .is_some());
        ["{}".to_owned(), "bootstrap_peers: {}".to_owned(), serde_yaml::to_string(&legacy)?]
            .into_iter()
            .try_for_each(|yaml| -> eyre::Result<()> {
                let parsed: NetworkConfig = serde_yaml::from_str(&yaml)?;
                assert!(parsed.bootstrap_peers().is_empty());
                assert_eq!(parsed.resolve_bootstrap_peers(&chain_default, None), chain_default);
                Ok(())
            })
    }

    /// The map inherits BootstrapServer's legacy single-worker reader.
    #[test]
    fn bootstrap_peers_accept_legacy_worker_shape() -> eyre::Result<()> {
        let expected = bootstrap_fixture()?;
        let mut peers = serde_yaml::to_value(&expected)?;
        peers
            .as_mapping_mut()
            .ok_or_else(|| eyre::eyre!("expected peer map"))?
            .iter_mut()
            .try_for_each(|(_, server)| -> eyre::Result<()> {
                let worker = server
                    .get("workers")
                    .and_then(serde_yaml::Value::as_sequence)
                    .and_then(|workers| workers.first())
                    .cloned()
                    .ok_or_else(|| eyre::eyre!("expected a worker"))?;
                let server =
                    server.as_mapping_mut().ok_or_else(|| eyre::eyre!("expected server map"))?;
                assert!(server.remove(&serde_yaml::Value::String("workers".into())).is_some());
                server.insert(serde_yaml::Value::String("worker".into()), worker);
                Ok(())
            })?;
        let mut config = serde_yaml::Mapping::new();
        config.insert(serde_yaml::Value::String("bootstrap_peers".into()), peers);
        let parsed: NetworkConfig = serde_yaml::from_value(serde_yaml::Value::Mapping(config))?;
        assert_eq!(parsed.bootstrap_peers(), &expected);
        assert!(parsed.bootstrap_peers().values().all(|server| server.num_workers() == 1));
        Ok(())
    }

    /// A nonempty configured map replaces the whole chain default, including colliding entries.
    #[test]
    fn bootstrap_peers_config_replaces_chain_default() -> eyre::Result<()> {
        let chain_default = bootstrap_fixture()?;
        let mut peers: BTreeMap<_, _> = chain_default.clone().into_iter().take(1).collect();
        peers.values_mut().for_each(|server| server.workers.push(server.primary.clone()));
        assert!(chain_default.len() > peers.len());
        let config = NetworkConfig { bootstrap_peers: peers.clone(), ..Default::default() };
        assert_eq!(config.resolve_bootstrap_peers(&chain_default, None), peers);
        Ok(())
    }

    /// CLI peers win over YAML; an explicitly empty CLI map restores the chain default.
    #[test]
    fn bootstrap_peers_cli_override_has_precedence() -> eyre::Result<()> {
        let chain_default = bootstrap_fixture()?;
        let configured = chain_default.clone().into_iter().take(1).collect();
        let mut cli: BTreeMap<_, _> = chain_default.clone().into_iter().skip(1).collect();
        cli.values_mut().for_each(|server| server.workers.push(server.primary.clone()));
        assert!(!cli.is_empty());
        let config = NetworkConfig { bootstrap_peers: configured, ..Default::default() };
        assert_eq!(config.resolve_bootstrap_peers(&chain_default, Some(&cli)), cli);
        assert_eq!(
            config.resolve_bootstrap_peers(&chain_default, Some(&BTreeMap::new())),
            chain_default
        );
        Ok(())
    }

    /// The logged source names the map [`NetworkConfig::resolve_bootstrap_peers`] selects.
    #[test]
    fn bootstrap_source_names_the_selected_map() -> eyre::Result<()> {
        let peers = bootstrap_fixture()?;
        let empty = BTreeMap::new();
        let unset = NetworkConfig::default();
        let configured = NetworkConfig { bootstrap_peers: peers.clone(), ..Default::default() };
        assert_eq!(unset.bootstrap_source(None, true), BootstrapSource::Bundled);
        assert_eq!(unset.bootstrap_source(None, false), BootstrapSource::GenesisCommittee);
        assert_eq!(configured.bootstrap_source(None, true), BootstrapSource::NetworkConfig);
        assert_eq!(configured.bootstrap_source(Some(&peers), true), BootstrapSource::Cli);
        // an explicit empty CLI map selects the default even over a configured map
        assert_eq!(configured.bootstrap_source(Some(&empty), true), BootstrapSource::Bundled);
        assert_eq!(
            configured.bootstrap_source(Some(&empty), false),
            BootstrapSource::GenesisCommittee
        );
        Ok(())
    }

    #[test]
    fn empty_yaml_deserializes_to_default() {
        let parsed: NetworkConfig = serde_yaml::from_str("{}").expect("empty mapping deserializes");
        let default = NetworkConfig::default();

        assert_eq!(parsed.hostname, default.hostname);
        assert_eq!(parsed.libp2p_config.kad_record_ttl, default.libp2p_config.kad_record_ttl);
        assert_eq!(
            parsed.libp2p_config.kad_publication_interval,
            default.libp2p_config.kad_publication_interval
        );
        assert_eq!(
            parsed.libp2p_config.kad_replication_interval,
            default.libp2p_config.kad_replication_interval
        );
        assert_eq!(parsed.peer_config.target_num_peers, default.peer_config.target_num_peers);
        assert_eq!(
            parsed.sync_config.max_skip_rounds_for_missing_certs,
            default.sync_config.max_skip_rounds_for_missing_certs
        );
        assert_eq!(parsed.quic_config.max_idle_timeout, default.quic_config.max_idle_timeout);
    }

    #[test]
    fn temporarily_banned_cap_has_valid_default() {
        // The temporarily-banned cache cap must ship with a sane, positive default so the cache is
        // bounded out of the box, parallel to `max_banned_peers`.
        let default = PeerConfig::default();
        assert!(
            default.max_temporarily_banned_peers > 0,
            "max_temporarily_banned_peers default must be positive"
        );
        assert_eq!(
            default.max_temporarily_banned_peers, 100,
            "default should mirror the sibling max_banned_peers cap"
        );

        // an empty config falls back to the default, so operators inherit the bound automatically.
        let parsed: NetworkConfig = serde_yaml::from_str("{}").expect("empty mapping deserializes");
        assert_eq!(
            parsed.peer_config.max_temporarily_banned_peers,
            default.max_temporarily_banned_peers,
        );
    }

    #[test]
    fn partial_yaml_uses_defaults_for_missing_fields() {
        // libp2p_config provided with only a subset of fields; the two new kad
        // fields (and others) are absent and must fall back to defaults.
        let yaml = r#"
libp2p_config:
  max_rpc_message_size: 2097152
  max_idle_connection_timeout:
    secs: 65
    nanos: 0
  max_px_disconnects: 10
  px_disconnect_timeout:
    secs: 3
    nanos: 0
  k_bucket_size: 20
hostname: "my-validator"
"#;
        let parsed: NetworkConfig =
            serde_yaml::from_str(yaml).expect("partial config deserializes");
        let default = LibP2pConfig::default();

        // explicitly-set field is preserved
        assert_eq!(parsed.libp2p_config.max_rpc_message_size, 2 * 1024 * 1024);
        assert_eq!(parsed.hostname, "my-validator");

        // missing new fields fall back to defaults
        assert_eq!(parsed.libp2p_config.kad_record_ttl, default.kad_record_ttl);
        assert_eq!(parsed.libp2p_config.kad_publication_interval, default.kad_publication_interval);
        assert_eq!(parsed.libp2p_config.kad_replication_interval, default.kad_replication_interval);

        // entirely-missing sub-sections also default
        assert_eq!(parsed.peer_config.target_num_peers, PeerConfig::default().target_num_peers);
    }

    #[test]
    fn legacy_libp2p_config_without_kad_fields_deserializes() {
        let default = LibP2pConfig::default();
        let serialized = serde_yaml::to_string(&default).expect("serialize default");

        // Round-trip through serde_yaml::Value so we can drop the two new
        // kad fields cleanly without depending on their serialized layout
        // (Duration serializes as a multi-line mapping).
        let mut value: serde_yaml::Value =
            serde_yaml::from_str(&serialized).expect("serialized default re-parses");
        let mapping = value.as_mapping_mut().expect("libp2p config is a mapping");
        assert!(
            mapping.remove(&serde_yaml::Value::String("kad_record_ttl".into())).is_some(),
            "kad_record_ttl must be present in the default serialization"
        );
        assert!(
            mapping.remove(&serde_yaml::Value::String("kad_publication_interval".into())).is_some(),
            "kad_publication_interval must be present in the default serialization"
        );
        assert!(
            mapping.remove(&serde_yaml::Value::String("kad_replication_interval".into())).is_some(),
            "kad_replication_interval must be present in the default serialization"
        );
        let legacy = serde_yaml::to_string(&value).expect("serialize stripped value");

        let parsed: LibP2pConfig =
            serde_yaml::from_str(&legacy).expect("legacy yaml without kad fields parses");

        assert_eq!(parsed.kad_record_ttl, default.kad_record_ttl);
        assert_eq!(parsed.kad_publication_interval, default.kad_publication_interval);
        assert_eq!(parsed.kad_replication_interval, default.kad_replication_interval);
        assert_eq!(parsed.max_rpc_message_size, default.max_rpc_message_size);
        assert_eq!(parsed.k_bucket_size, default.k_bucket_size);
    }

    /// The shipped kad cadences must pass startup validation.
    #[test]
    fn default_libp2p_config_validates() -> eyre::Result<()> {
        LibP2pConfig::default().validate()
    }

    /// Positive cadences strictly below the TTL remain valid at the upper boundary.
    #[test]
    fn libp2p_config_accepts_intervals_below_ttl() -> eyre::Result<()> {
        LibP2pConfig {
            kad_record_ttl: Duration::from_secs(2),
            kad_replication_interval: Duration::from_secs(2) - Duration::from_nanos(1),
            kad_publication_interval: Duration::from_secs(2) - Duration::from_nanos(1),
            ..Default::default()
        }
        .validate()
    }

    /// Zero, TTL-equal, and TTL-exceeding replication cadences fail with the field name.
    #[test]
    fn libp2p_config_rejects_invalid_replication_intervals() {
        let default = LibP2pConfig::default();
        [Duration::ZERO, default.kad_record_ttl, default.kad_record_ttl + Duration::from_nanos(1)]
            .into_iter()
            .for_each(|interval| {
                let config = LibP2pConfig { kad_replication_interval: interval, ..default.clone() };
                assert!(
                    config.validate().is_err_and(|error| {
                        error.to_string().contains("LibP2pConfig.kad_replication_interval")
                    }),
                    "replication interval {interval:?} must fail with a field-named error",
                );
            });
    }

    /// Zero, TTL-equal, and TTL-exceeding publication cadences fail with the field name.
    #[test]
    fn libp2p_config_rejects_invalid_publication_intervals() {
        let default = LibP2pConfig::default();
        [Duration::ZERO, default.kad_record_ttl, default.kad_record_ttl + Duration::from_nanos(1)]
            .into_iter()
            .for_each(|interval| {
                let config = LibP2pConfig { kad_publication_interval: interval, ..default.clone() };
                assert!(
                    config.validate().is_err_and(|error| {
                        error.to_string().contains("LibP2pConfig.kad_publication_interval")
                    }),
                    "publication interval {interval:?} must fail with a field-named error",
                );
            });
    }

    /// A zero record TTL cannot satisfy either positive cadence.
    #[test]
    fn libp2p_config_rejects_zero_record_ttl() {
        let config = LibP2pConfig { kad_record_ttl: Duration::ZERO, ..Default::default() };
        assert!(
            config.validate().is_err_and(|error| error.to_string().contains("kad_record_ttl")),
            "a zero record TTL must fail with an error naming the TTL",
        );
    }

    /// Operator-provided zero durations deserialize but fail the startup cadence guard.
    #[test]
    fn libp2p_config_rejects_zero_intervals_from_yaml() -> eyre::Result<()> {
        ["kad_replication_interval", "kad_publication_interval"].into_iter().try_for_each(|field| {
            let yaml = format!("libp2p_config:\n  {field}: {{secs: 0, nanos: 0}}\n");
            let parsed: NetworkConfig = serde_yaml::from_str(&yaml)?;
            assert!(
                parsed.libp2p_config().validate().is_err_and(|error| {
                    error.to_string().contains(&format!("LibP2pConfig.{field}"))
                }),
                "a deserialized zero {field} must fail with a field-named error",
            );
            Ok(())
        })
    }

    #[test]
    fn gossip_topics_are_chain_namespaced() {
        // Every gossip topic embeds the chain id so two chains never share a mesh
        // (issue #765).
        assert_eq!(LibP2pConfig::primary_topic(2017), "tn-primary-2017");
        assert_eq!(LibP2pConfig::consensus_output_topic(2017), "tn-consensus-output-2017");
        assert_eq!(LibP2pConfig::epoch_vote_topic(2017), "tn-epoch-vote-2017");
        assert_eq!(LibP2pConfig::worker_batch_topic(2017, 0), "tn-worker-2017-0");
        // each worker has its own batch mesh
        assert_ne!(
            LibP2pConfig::worker_batch_topic(2017, 0),
            LibP2pConfig::worker_batch_topic(2017, 1)
        );
        // a different chain id yields a different topic
        assert_ne!(LibP2pConfig::primary_topic(1), LibP2pConfig::primary_topic(2));
    }

    #[test]
    fn set_chain_id_is_read_back() {
        let mut config = NetworkConfig::default();
        assert_eq!(config.chain_id(), 0, "defaults to 0 until stamped from genesis");
        config.set_chain_id(2017);
        assert_eq!(config.chain_id(), 2017);
        assert_eq!(config.libp2p_config().chain_id, 2017);
    }

    #[test]
    fn chain_id_is_never_persisted() {
        // chain_id is genesis-derived, not operator-configurable: it must never be
        // written to (or read from) the config file, so genesis stays authoritative.
        let libp2p = LibP2pConfig { chain_id: 2017, ..Default::default() };
        let yaml = serde_yaml::to_string(&libp2p).expect("serialize libp2p config");
        assert!(!yaml.contains("chain_id"), "chain_id must not be serialized: {yaml}");

        // The load-bearing guard: a config file that *does* contain an explicit
        // chain_id (hand-edited by an operator) must ignore it on read, so genesis
        // stays the only source and cannot be overridden from disk.
        let from_disk: LibP2pConfig =
            serde_yaml::from_str("max_rpc_message_size: 1\nchain_id: 999\n")
                .expect("deserialize libp2p config with an explicit chain_id");
        assert_eq!(from_disk.chain_id, 0, "an on-disk chain_id must be ignored on read");
        assert_eq!(from_disk.max_rpc_message_size, 1, "other fields still load");
    }

    #[test]
    fn peer_config_refuses_an_outbound_floor_outside_zero_to_one() {
        PeerConfig::default().validate().expect("default peer config must validate");
        for factor in [0.0, 1.0] {
            let config = PeerConfig { target_outbound_only_factor: factor, ..Default::default() };
            config.validate().expect("the bounds are allowed");
        }
        for factor in [-0.1, 1.01, f32::NAN, f32::INFINITY] {
            let config = PeerConfig { target_outbound_only_factor: factor, ..Default::default() };
            let err = config.validate().expect_err("out of range");
            assert!(err.to_string().contains("target_outbound_only_factor"), "{err}");
        }
    }

    #[test]
    fn default_score_config_validates() {
        // Mirrors `Parameters::default().validate()` must succeed: the shipped default must
        // never be the thing that trips the startup guard.
        ScoreConfig::default().validate().expect("default score config must validate");
    }

    #[test]
    fn score_config_rejects_min_greater_than_max() {
        // Pins the `min_score <= max_score` invariant: without it, `Score::add`'s `f64::clamp`
        // panics on the first non-fatal peer penalty. Confirmed by mutation: deleting that
        // `ensure!` makes `validate()` return `Ok` for this config, so this test (asserting
        // `is_err`) fails.
        let config = ScoreConfig { min_score: 1.0, max_score: -1.0, ..Default::default() };
        assert!(config.validate().is_err(), "min_score greater than max_score must be rejected");
    }

    #[test]
    fn score_config_accepts_min_equal_to_max() {
        // The clamp precondition is `min <= max`, so equal bounds are valid and must not be
        // rejected (guards against an over-tight `<` check).
        let config = ScoreConfig { min_score: 5.0, max_score: 5.0, ..Default::default() };
        config.validate().expect("min_score == max_score must validate");
    }

    #[test]
    fn score_config_rejects_nan_max_score() {
        // A `NaN` bound panics `f64::clamp` regardless of ordering.
        let config = ScoreConfig { max_score: f64::NAN, ..Default::default() };
        assert!(config.validate().is_err(), "a NaN max_score must be rejected");
    }

    #[test]
    fn score_config_rejects_nan_min_score() {
        let config = ScoreConfig { min_score: f64::NAN, ..Default::default() };
        assert!(config.validate().is_err(), "a NaN min_score must be rejected");
    }

    #[test]
    fn score_config_rejects_nan_default_score() {
        // `default_score` seeds every new peer's score; a NaN there poisons every later
        // threshold comparison for that peer.
        let config = ScoreConfig { default_score: f64::NAN, ..Default::default() };
        assert!(config.validate().is_err(), "a NaN default_score must be rejected");
    }

    #[test]
    fn score_config_rejects_nan_disconnect_threshold() {
        // A NaN disconnect/ban threshold makes `score <= threshold` always false, so no peer
        // is ever disconnected or banned: a silent reputation-enforcement failure.
        let config = ScoreConfig { min_score_before_disconnect: f64::NAN, ..Default::default() };
        assert!(config.validate().is_err(), "a NaN disconnect threshold must be rejected");
    }

    #[test]
    fn score_config_rejects_nan_ban_threshold() {
        let config = ScoreConfig { min_score_before_ban: f64::NAN, ..Default::default() };
        assert!(config.validate().is_err(), "a NaN ban threshold must be rejected");
    }

    #[test]
    fn score_config_rejects_zero_halflife() {
        // `halflife_decay` divides by `score_halflife`; `0.0` yields a `-inf` decay constant.
        // Pins the `score_halflife > 0.0` invariant.
        let config = ScoreConfig { score_halflife: 0.0, ..Default::default() };
        assert!(config.validate().is_err(), "a zero score_halflife must be rejected");
    }

    #[test]
    fn score_config_rejects_negative_halflife() {
        // A negative halflife flips exponential decay into unbounded growth.
        let config = ScoreConfig { score_halflife: -1.0, ..Default::default() };
        assert!(config.validate().is_err(), "a negative score_halflife must be rejected");
    }

    /// A network config without a serve budget leaves every class unbounded, and a partial budget
    /// sets only the named class.
    #[test]
    fn serve_budget_is_optional_and_partial() -> Result<(), serde_json::Error> {
        let absent: NetworkConfig = serde_json::from_value(serde_json::json!({}))?;
        assert_eq!(absent.serve_budget(), ServeBudget::default());
        let partial: NetworkConfig =
            serde_json::from_value(serde_json::json!({ "serve_budget": { "vote": 8 } }))?;
        assert_eq!(partial.serve_budget().vote(), 8);
        assert_eq!(partial.serve_budget().epoch_record(), 0);
        assert_eq!(partial.serve_budget().certificate_sync(), 0);
        assert_eq!(partial.serve_budget().batch(), 0);
        assert_eq!(partial.serve_budget().other(), 0);
        Ok(())
    }

    /// Process allocations cap transport values and preserve lower operator settings.
    #[test]
    fn process_budget_caps_quic_without_raising_lower_settings() -> Result<(), std::io::Error> {
        let config: NetworkConfig = serde_json::from_value(serde_json::json!({
            "process_budget": {
                "swarm_count": 2,
                "max_established_connections": 4,
                "max_established_connections_per_peer": 1,
                "max_inbound_streams": 40,
                "max_receive_credit_bytes": 4000
            }
        }))?;
        config.validate_process_budget(2).map_err(std::io::Error::other)?;
        assert!(config.validate_process_budget(3).is_err());
        let budget = config.swarm_budget().map_err(std::io::Error::other)?;
        let capped = config.quic_config().with_budget(budget);
        assert_eq!(capped.max_concurrent_stream_limit, 10);
        assert_eq!(capped.max_connection_data, 1000);
        assert_eq!(capped.max_stream_data, 1000);
        let lower = QuicConfig {
            max_concurrent_stream_limit: 3,
            max_connection_data: 500,
            max_stream_data: 100,
            ..Default::default()
        }
        .with_budget(budget);
        assert_eq!(lower.max_concurrent_stream_limit, 3);
        assert_eq!(lower.max_connection_data, 500);
        assert_eq!(lower.max_stream_data, 100);
        let legacy: NetworkConfig = serde_json::from_str("{}")?;
        assert_eq!(legacy.swarm_budget(), Ok(None));
        assert_eq!(legacy.quic_config().with_budget(None).max_connection_data, 4 * 1024 * 1024);
        Ok(())
    }

    /// The built-in QUIC credit holds one full request-response message per stream with the same
    /// headroom, two stream windows per connection, and at most the libp2p stream ceiling.
    #[test]
    fn default_quic_credit_is_bounded_by_the_message_size() {
        let quic = super::QuicConfig::default();
        let rpc_message =
            u32::try_from(super::LibP2pConfig::default().max_rpc_message_size).unwrap_or(u32::MAX);
        assert_eq!(quic.max_stream_data, rpc_message.saturating_mul(2));
        assert_eq!(quic.max_connection_data, quic.max_stream_data.saturating_mul(2));
        assert_eq!(quic.max_concurrent_stream_limit, 256);
        assert_eq!(quic.with_budget(None).max_connection_data, 4 * 1024 * 1024);
    }

    #[test]
    fn score_config_rejects_nan_halflife() {
        // A NaN halflife is caught by the finite check before the `> 0.0` comparison (which a
        // NaN would fail anyway); pin it explicitly so the ordering of the two checks is safe.
        let config = ScoreConfig { score_halflife: f64::NAN, ..Default::default() };
        assert!(config.validate().is_err(), "a NaN score_halflife must be rejected");
    }

    #[test]
    fn header_drift_tolerance_defaults_to_250ms() {
        assert_eq!(
            SyncConfig::default().max_header_time_drift_tolerance,
            Duration::from_millis(250)
        );
    }

    #[test]
    fn header_drift_tolerance_reads_legacy_integer_as_seconds() -> eyre::Result<()> {
        // the shape persisted in network.yaml while the field was a whole number of seconds
        let parsed: NetworkConfig =
            serde_yaml::from_str("sync_config:\n  max_header_time_drift_tolerance: 1\n")?;
        assert_eq!(parsed.sync_config.max_header_time_drift_tolerance, Duration::from_secs(1));

        let parsed: SyncConfig = serde_yaml::from_str("max_header_time_drift_tolerance: 0")?;
        assert_eq!(parsed.max_header_time_drift_tolerance, Duration::ZERO);
        Ok(())
    }

    #[test]
    fn header_drift_tolerance_reads_humantime_strings() -> eyre::Result<()> {
        for (yaml, expected) in [
            ("max_header_time_drift_tolerance: \"250ms\"", Duration::from_millis(250)),
            ("max_header_time_drift_tolerance: 250ms", Duration::from_millis(250)),
            ("max_header_time_drift_tolerance: \"1s\"", Duration::from_secs(1)),
            ("max_header_time_drift_tolerance: 1s 500ms", Duration::from_millis(1_500)),
        ] {
            let parsed: SyncConfig = serde_yaml::from_str(yaml)?;
            assert_eq!(parsed.max_header_time_drift_tolerance, expected, "{yaml}");
        }
        Ok(())
    }

    #[test]
    fn header_drift_tolerance_rejects_malformed_values() {
        for yaml in [
            "max_header_time_drift_tolerance: -1",
            "max_header_time_drift_tolerance: 1.5",
            "max_header_time_drift_tolerance: soon",
            "max_header_time_drift_tolerance:\n  secs: 1\n  nanos: 0",
        ] {
            assert!(serde_yaml::from_str::<SyncConfig>(yaml).is_err(), "{yaml} must be rejected");
        }
    }

    #[test]
    fn header_drift_tolerance_round_trips_as_humantime() -> eyre::Result<()> {
        for tolerance in [
            Duration::ZERO,
            Duration::from_millis(250),
            Duration::from_secs(1),
            Duration::from_millis(1_500),
            Duration::from_nanos(1),
        ] {
            let config =
                SyncConfig { max_header_time_drift_tolerance: tolerance, ..Default::default() };
            let yaml = serde_yaml::to_string(&config)?;

            // the field is written as a humantime string, not serde's `{ secs, nanos }` map
            let value: serde_yaml::Value = serde_yaml::from_str(&yaml)?;
            let written = value
                .get("max_header_time_drift_tolerance")
                .and_then(serde_yaml::Value::as_str)
                .expect("drift tolerance serializes as a string");
            assert_eq!(
                written,
                humantime_serde::re::humantime::format_duration(tolerance).to_string()
            );

            let parsed: SyncConfig = serde_yaml::from_str(&yaml)?;
            assert_eq!(parsed.max_header_time_drift_tolerance, tolerance);
        }
        Ok(())
    }

    #[test]
    fn sync_config_without_header_drift_tolerance_uses_default() -> eyre::Result<()> {
        let config = SyncConfig { max_proposed_header_age_limit: 7, ..Default::default() };
        let mut value = serde_yaml::to_value(&config)?;
        let mapping = value.as_mapping_mut().expect("sync config serializes to a mapping");
        assert!(mapping
            .remove(&serde_yaml::Value::String("max_header_time_drift_tolerance".into()))
            .is_some());

        let parsed: SyncConfig = serde_yaml::from_value(value)?;
        assert_eq!(parsed.max_header_time_drift_tolerance, Duration::from_millis(250));
        // the remaining fields still load from the file rather than from the default
        assert_eq!(parsed.max_proposed_header_age_limit, config.max_proposed_header_age_limit);
        Ok(())
    }

    /// An empty `quic_config` section yields the inline accept task on the node configuration.
    #[test]
    fn empty_quic_section_keeps_the_inline_accept_task() -> Result<(), serde_yaml::Error> {
        let node: NetworkConfig = serde_yaml::from_str("quic_config: {}")?;
        assert_eq!(node.quic_config().inbound_accept_task, super::InboundAcceptTask::Inline);
        Ok(())
    }

    /// The inline accept task maps to no spawned capacity, and the spawned mode maps to its
    /// capacity, which the node writes to the carried transport.
    #[test]
    fn spawned_capacity_maps_the_accept_task() {
        let capacity = std::num::NonZeroUsize::MIN.saturating_add(63);
        assert_eq!(super::InboundAcceptTask::Inline.spawned_capacity(), None);
        let spawned = super::InboundAcceptTask::Spawned { capacity };
        assert_eq!(spawned.spawned_capacity(), Some(capacity));
    }
}
