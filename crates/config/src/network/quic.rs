//! QUIC settings shared by the node and independently resolved transport fixtures.

use serde::{Deserialize, Serialize};
use std::{num::NonZeroUsize, time::Duration};

/// Where a QUIC listener decides on inbound connection attempts and accepts them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "mode")]
pub enum InboundAcceptTask {
    /// The shipped default: the listener decides and accepts inside the swarm task.
    #[default]
    Inline,
    /// A measurement prototype for issue #1741: a dedicated task decides and accepts, and
    /// the accepted handshakes wait in a bounded queue until the swarm takes them.
    Spawned {
        /// Accepted handshakes that may wait for the swarm at one time.
        capacity: NonZeroUsize,
    },
}

/// A TLS key exchange group a QUIC endpoint offers or accepts.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyExchangeGroupName {
    /// X25519MLKEM768 hybrid group.
    #[serde(rename = "X25519MLKEM768")]
    X25519Mlkem768,
    /// X25519 classical group.
    #[serde(rename = "X25519")]
    X25519,
    /// secp256r1 classical group.
    #[serde(rename = "secp256r1")]
    Secp256r1,
    /// secp384r1 classical group.
    #[serde(rename = "secp384r1")]
    Secp384r1,
    /// SecP384r1MLKEM1024 hybrid group.
    #[serde(rename = "SecP384r1MLKEM1024")]
    SecP384r1Mlkem1024,
    /// MLKEM768 pure post-quantum group.
    #[serde(rename = "MLKEM768")]
    Mlkem768,
    /// MLKEM1024 pure post-quantum group.
    #[serde(rename = "MLKEM1024")]
    Mlkem1024,
}

impl KeyExchangeGroupName {
    /// Return true when the group contributes post-quantum key material.
    pub fn is_post_quantum(self) -> bool {
        match self {
            Self::X25519Mlkem768 | Self::SecP384r1Mlkem1024 | Self::Mlkem768 | Self::Mlkem1024 => {
                true
            }
            Self::X25519 | Self::Secp256r1 | Self::Secp384r1 => false,
        }
    }

    /// Return true when the group combines a classical and a post-quantum algorithm.
    pub fn is_hybrid(self) -> bool {
        match self {
            Self::X25519Mlkem768 | Self::SecP384r1Mlkem1024 => true,
            Self::X25519 | Self::Secp256r1 | Self::Secp384r1 | Self::Mlkem768 | Self::Mlkem1024 => {
                false
            }
        }
    }

    /// Return true when this build's rustls can negotiate the group.
    pub fn is_supported(self) -> bool {
        match self {
            // rustls 0.23.46 ends NamedGroup at X25519MLKEM768 (0x11EC); flip
            // SecP384r1Mlkem1024 to true when the lockfile moves to a rustls with
            // SecP384r1MLKEM1024. Widen `REQUIRED_KEY_EXCHANGE_GROUP` in
            // `patches/libp2p-quic/src/connection/connecting.rs` in the same change, so this
            // flip and the strict-mode check land together (issue #1959).
            Self::SecP384r1Mlkem1024 => false,
            Self::X25519Mlkem768
            | Self::X25519
            | Self::Secp256r1
            | Self::Secp384r1
            | Self::Mlkem768
            | Self::Mlkem1024 => true,
        }
    }
}

impl std::fmt::Display for KeyExchangeGroupName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::X25519Mlkem768 => write!(f, "X25519MLKEM768"),
            Self::X25519 => write!(f, "X25519"),
            Self::Secp256r1 => write!(f, "secp256r1"),
            Self::Secp384r1 => write!(f, "secp384r1"),
            Self::SecP384r1Mlkem1024 => write!(f, "SecP384r1MLKEM1024"),
            Self::Mlkem768 => write!(f, "MLKEM768"),
            Self::Mlkem1024 => write!(f, "MLKEM1024"),
        }
    }
}

/// Why a configured key exchange group list is rejected at startup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyExchangeGroupError {
    /// The list is empty.
    Empty,
    /// A group the current build cannot negotiate.
    Unsupported(KeyExchangeGroupName),
    /// A pure ML-KEM group.
    PureMlKem(KeyExchangeGroupName),
    /// The same group appears more than once.
    Duplicate(KeyExchangeGroupName),
    /// A classical group appears while post-quantum key exchange is required.
    ClassicalInStrictMode(KeyExchangeGroupName),
    /// The list holds no supported hybrid group.
    NoHybridGroup,
}

impl std::fmt::Display for KeyExchangeGroupError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Empty => write!(f, "key_exchange_groups is empty"),
            Self::Unsupported(group) => {
                write!(f, "key exchange group {group} is not supported by this build")
            }
            Self::PureMlKem(group) => {
                write!(f, "pure ML-KEM group {group} is not allowed, use a hybrid group")
            }
            Self::Duplicate(group) => write!(f, "key exchange group {group} is listed twice"),
            Self::ClassicalInStrictMode(group) => {
                write!(
                    f,
                    "classical group {group} is not allowed when \
                     require_post_quantum_key_exchange is true"
                )
            }
            Self::NoHybridGroup => {
                write!(f, "key_exchange_groups has no hybrid group, add X25519MLKEM768")
            }
        }
    }
}

impl std::error::Error for KeyExchangeGroupError {}

/// Configure the quic transport for libp2p.
#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(default)]
pub struct QuicConfig {
    /// Timeout for the initial handshake when establishing a connection.
    /// The actual timeout is the minimum of this and the [`Self::max_idle_timeout`].
    /// Each signed endpoint gets this window when dialing addresses in order.
    pub handshake_timeout: Duration,
    /// Maximum duration of inactivity in ms to accept before timing out the connection.
    pub max_idle_timeout: u32,
    /// Period of inactivity before sending a keep-alive packet.
    /// Must be set lower than the idle_timeout of both
    /// peers to be effective.
    ///
    /// This configures quinn's transport keep-alive interval.
    pub keep_alive_interval: Duration,
    /// Maximum number of incoming bidirectional streams that may be open
    /// concurrently by the remote peer.
    pub max_concurrent_stream_limit: u32,
    /// Max unacknowledged data in bytes that may be sent on a single stream.
    pub max_stream_data: u32,
    /// Max unacknowledged data in bytes that may be sent in total on all streams
    /// of a connection.
    pub max_connection_data: u32,
    /// Answer every incoming QUIC connection attempt whose source address is not
    /// validated with a QUIC Retry packet (RFC 9000 section 8.1) before the listener
    /// creates connection state. The remote must echo the token from its address.
    ///
    /// Default `true`. Set `false` only as an operator rollback switch.
    pub retry_unvalidated_incoming: bool,
    /// Where a listener decides on inbound connection attempts and accepts them.
    ///
    /// Default [`InboundAcceptTask::Inline`]. The spawned mode is a measurement prototype
    /// for issue #1741 and not a production setting.
    pub inbound_accept_task: InboundAcceptTask,
    /// Strict mode: refuse every QUIC connection, inbound and outbound, unless its TLS handshake
    /// negotiated the hybrid group (today X25519MLKEM768). Strict mode refuses a handshake that
    /// negotiated a classical group, any other group, or no group at all. Strict mode also
    /// rejects a classical entry in `key_exchange_groups` at startup. The node reports the group
    /// of every handshake through the `tn_network.key_exchange_negotiated_total` metric
    /// whether or not this is set.
    ///
    /// Default `false`. Startup refuses `true` while `key_exchange_groups` carries a classical
    /// entry, so the last rollout step is: remove the classical entries from the list on every
    /// node, then set this to `true`. With a hybrid-only list the TLS handshake already refuses
    /// a classical peer, so the switch does not change which peers connect. It asserts the
    /// policy: startup refuses a list that adds a classical entry again, and the transport
    /// refuses a completed handshake whose group is not the hybrid, which a TLS stack change
    /// could otherwise let through. Issue #1959 keeps this switch for the level-5 hybrid. See
    /// `docs/transport-patches/libp2p-quic/README.md` for the rollout.
    pub require_post_quantum_key_exchange: bool,
    /// Ordered TLS key exchange groups of the node, most preferred first. The node offers the
    /// groups in this order when it dials. When it listens, the order of the dialer decides
    /// among the groups in the list: the rustls 0.23.46 server takes the first client group
    /// that it supports, so a list with a classical fallback lets any dialer pick the classical
    /// group.
    ///
    /// Default `["X25519MLKEM768"]`. Accepted entries: X25519MLKEM768, X25519, secp256r1,
    /// secp384r1. SecP384r1MLKEM1024 parses but startup rejects it until the rustls version that
    /// ships it is in the tree. MLKEM768 and MLKEM1024 (pure ML-KEM) are always rejected
    /// (issue #1942). SECP256R1MLKEM768 is left out on purpose: one level-3 hybrid keeps the
    /// offer small, and a P-256 hybrid is a separate decision. The list must hold at least one
    /// supported hybrid group. With `require_post_quantum_key_exchange` true every entry must be
    /// a hybrid group. The node applies the list in the consensus network wiring; `apply_to`
    /// does not copy it.
    pub key_exchange_groups: Vec<KeyExchangeGroupName>,
}

/// Default ceiling on concurrent incoming bidirectional streams per connection.
///
/// This is the libp2p QUIC default. A peer opens one stream per request, gossip frame or sync
/// session, and the serve budgets hold far fewer than this in flight, so the value is headroom for
/// a well-behaved peer and a bound for a hostile one. quinn buffers data for every opened stream
/// until the swarm accepts it in index order, and every empty stream ahead of the data costs one
/// inbound upgrade timeout, so the stream ceiling also bounds how long buffered data can wait.
pub(crate) const DEFAULT_MAX_CONCURRENT_STREAM_LIMIT: u32 = 256;

/// Default receive credit per stream, in bytes: 2 MiB.
///
/// A request-response message is at most `max_rpc_message_size` (1 MiB by default), a gossip frame
/// stays under 2 MiB, and a sync frame is read in bounded chunks, so one stream window holds the
/// largest message a protocol reads in one step with the same amount of headroom. A larger message
/// still arrives: quinn re-issues stream credit as the handler reads.
pub(crate) const DEFAULT_MAX_STREAM_DATA: u32 = 2 * 1024 * 1024;

/// Default receive credit per connection, in bytes: 4 MiB, two full stream windows.
///
/// This is the most data one connection can make the node buffer before the application reads it.
/// With the per-peer and per-swarm connection ceilings of the consensus network, a free peer id
/// pins at most 32 MiB and a whole swarm at most 512 MiB. The previous 100 MiB window allowed
/// 800 MiB per peer id and had no swarm bound. Throughput per connection stays at the window over
/// the round-trip time: 40 MiB/s at 100 ms.
pub(crate) const DEFAULT_MAX_CONNECTION_DATA: u32 = 4 * 1024 * 1024;

impl Default for QuicConfig {
    fn default() -> Self {
        Self {
            handshake_timeout: Duration::from_secs(10),
            max_idle_timeout: 30 * 1_000, // 30s
            keep_alive_interval: Duration::from_secs(5),
            max_concurrent_stream_limit: DEFAULT_MAX_CONCURRENT_STREAM_LIMIT,
            max_stream_data: DEFAULT_MAX_STREAM_DATA,
            max_connection_data: DEFAULT_MAX_CONNECTION_DATA,
            retry_unvalidated_incoming: true,
            inbound_accept_task: InboundAcceptTask::Inline,
            require_post_quantum_key_exchange: false,
            key_exchange_groups: vec![KeyExchangeGroupName::X25519Mlkem768],
        }
    }
}

impl QuicConfig {
    /// Apply the shared transport settings while preserving libp2p's identity and other defaults.
    ///
    /// The node applies its incoming connection policy, its inbound accept task and its
    /// post-quantum key exchange requirement separately because the release fixtures use
    /// transports without those APIs.
    pub fn apply_to(&self, mut config: libp2p::quic::Config) -> libp2p::quic::Config {
        config.handshake_timeout = self.handshake_timeout;
        config.max_idle_timeout = self.max_idle_timeout;
        config.keep_alive_interval = self.keep_alive_interval;
        config.max_concurrent_stream_limit = self.max_concurrent_stream_limit;
        config.max_stream_data = self.max_stream_data;
        config.max_connection_data = self.max_connection_data;
        config
    }

    /// Validate the configured key exchange group list.
    ///
    /// Rejects an empty list first. Then each entry in order: groups this build cannot
    /// negotiate, pure ML-KEM groups, duplicate entries and classical groups when
    /// [`Self::require_post_quantum_key_exchange`] is true. Last, a list with no supported
    /// hybrid group: such a node could complete no handshake with a default-list peer.
    pub fn validate_key_exchange_groups(&self) -> Result<(), KeyExchangeGroupError> {
        if self.key_exchange_groups.is_empty() {
            return Err(KeyExchangeGroupError::Empty);
        }
        self.key_exchange_groups
            .iter()
            .enumerate()
            .try_for_each(|(index, group)| match () {
                _ if !group.is_supported() => Err(KeyExchangeGroupError::Unsupported(*group)),
                _ if group.is_post_quantum() && !group.is_hybrid() => {
                    Err(KeyExchangeGroupError::PureMlKem(*group))
                }
                _ if self.key_exchange_groups.iter().take(index).any(|seen| seen == group) => {
                    Err(KeyExchangeGroupError::Duplicate(*group))
                }
                _ if self.require_post_quantum_key_exchange && !group.is_post_quantum() => {
                    Err(KeyExchangeGroupError::ClassicalInStrictMode(*group))
                }
                _ => Ok(()),
            })
            .and_then(|()| {
                self.key_exchange_groups
                    .iter()
                    .any(|group| group.is_hybrid() && group.is_supported())
                    .then_some(())
                    .ok_or(KeyExchangeGroupError::NoHybridGroup)
            })
    }
}

#[cfg(test)]
mod tests {
    use super::{InboundAcceptTask, KeyExchangeGroupError, KeyExchangeGroupName, QuicConfig};
    use std::{num::NonZeroUsize, time::Duration};

    /// A nondefault accept queue capacity (64).
    const CAPACITY: NonZeroUsize = NonZeroUsize::MIN.saturating_add(63);

    /// Every configurable field must reach the transport, including nondefault operator settings.
    #[test]
    fn applies_all_transport_settings() {
        let settings = QuicConfig {
            handshake_timeout: Duration::from_secs(17),
            max_idle_timeout: 23_000,
            keep_alive_interval: Duration::from_secs(3),
            max_concurrent_stream_limit: 19,
            max_stream_data: 12_345,
            max_connection_data: 54_321,
            ..QuicConfig::default()
        };
        let key = libp2p::identity::Keypair::generate_ed25519();
        let config = settings.apply_to(libp2p::quic::Config::new(&key));
        assert_eq!(config.handshake_timeout, settings.handshake_timeout);
        assert_eq!(config.max_idle_timeout, settings.max_idle_timeout);
        assert_eq!(config.keep_alive_interval, settings.keep_alive_interval);
        assert_eq!(config.max_concurrent_stream_limit, settings.max_concurrent_stream_limit);
        assert_eq!(config.max_stream_data, settings.max_stream_data);
        assert_eq!(config.max_connection_data, settings.max_connection_data);
    }

    /// The shipped default observes the negotiated group and refuses nothing.
    #[test]
    fn post_quantum_key_exchange_is_not_required_by_default() {
        assert!(!QuicConfig::default().require_post_quantum_key_exchange);
    }

    /// The shipped default keeps the inline path.
    #[test]
    fn inline_default_keeps_the_inline_path() {
        assert_eq!(QuicConfig::default().inbound_accept_task, InboundAcceptTask::Inline);
    }

    /// The accept task setting round-trips through serde, an explicit spawned section parses,
    /// and an empty section yields the inline default.
    #[test]
    fn inbound_accept_task_round_trips() -> Result<(), serde_json::Error> {
        let spawned = QuicConfig {
            inbound_accept_task: InboundAcceptTask::Spawned { capacity: CAPACITY },
            ..QuicConfig::default()
        };
        let text = serde_json::to_string(&spawned)?;
        assert!(text.contains(r#""mode":"spawned""#), "{text}");
        assert!(text.contains(r#""capacity":64"#), "{text}");
        let parsed: QuicConfig = serde_json::from_str(&text)?;
        assert_eq!(parsed.inbound_accept_task, spawned.inbound_accept_task);
        let explicit: QuicConfig =
            serde_json::from_str(r#"{"inbound_accept_task":{"mode":"spawned","capacity":64}}"#)?;
        assert_eq!(explicit.inbound_accept_task, InboundAcceptTask::Spawned { capacity: CAPACITY });
        let empty: QuicConfig = serde_json::from_str("{}")?;
        assert_eq!(empty.inbound_accept_task, InboundAcceptTask::Inline);
        Ok(())
    }

    /// The shipped default offers the X25519MLKEM768 hybrid group and validates.
    #[test]
    fn key_exchange_groups_default_to_the_x25519_mlkem768_hybrid() {
        assert_eq!(
            QuicConfig::default().key_exchange_groups,
            vec![KeyExchangeGroupName::X25519Mlkem768]
        );
        assert_eq!(QuicConfig::default().validate_key_exchange_groups(), Ok(()));
    }

    /// The group list round-trips through serde and every declared variant parses.
    #[test]
    fn key_exchange_group_names_round_trip_through_serde() -> Result<(), serde_json::Error> {
        let text = serde_json::to_string(&QuicConfig::default())?;
        assert!(text.contains(r#""key_exchange_groups":["X25519MLKEM768"]"#), "{text}");
        let parsed: QuicConfig = serde_json::from_str(
            r#"{"key_exchange_groups":["X25519MLKEM768","X25519","secp256r1","secp384r1","SecP384r1MLKEM1024","MLKEM768","MLKEM1024"]}"#,
        )?;
        assert_eq!(
            parsed.key_exchange_groups,
            vec![
                KeyExchangeGroupName::X25519Mlkem768,
                KeyExchangeGroupName::X25519,
                KeyExchangeGroupName::Secp256r1,
                KeyExchangeGroupName::Secp384r1,
                KeyExchangeGroupName::SecP384r1Mlkem1024,
                KeyExchangeGroupName::Mlkem768,
                KeyExchangeGroupName::Mlkem1024,
            ]
        );
        let empty: QuicConfig = serde_json::from_str("{}")?;
        assert_eq!(empty.key_exchange_groups, vec![KeyExchangeGroupName::X25519Mlkem768]);
        Ok(())
    }

    /// An empty group list is rejected before any per-entry rule runs.
    #[test]
    fn empty_key_exchange_group_list_is_rejected() {
        let config = QuicConfig { key_exchange_groups: vec![], ..QuicConfig::default() };
        assert_eq!(config.validate_key_exchange_groups(), Err(KeyExchangeGroupError::Empty));
    }

    /// Pure ML-KEM groups are always rejected.
    #[test]
    fn pure_ml_kem_entries_are_rejected() {
        let mlkem768 = QuicConfig {
            key_exchange_groups: vec![KeyExchangeGroupName::Mlkem768],
            ..QuicConfig::default()
        };
        assert_eq!(
            mlkem768.validate_key_exchange_groups(),
            Err(KeyExchangeGroupError::PureMlKem(KeyExchangeGroupName::Mlkem768))
        );
        let mlkem1024 = QuicConfig {
            key_exchange_groups: vec![KeyExchangeGroupName::Mlkem1024],
            ..QuicConfig::default()
        };
        assert_eq!(
            mlkem1024.validate_key_exchange_groups(),
            Err(KeyExchangeGroupError::PureMlKem(KeyExchangeGroupName::Mlkem1024))
        );
    }

    /// The level 5 hybrid parses but is rejected until rustls ships it.
    #[test]
    fn unsupported_level_5_hybrid_is_rejected_until_rustls_ships_it() {
        // rustls 0.23.46 ends NamedGroup at X25519MLKEM768 (0x11EC); flip is_supported when the
        // lockfile moves to a rustls with SecP384r1MLKEM1024.
        let config = QuicConfig {
            key_exchange_groups: vec![
                KeyExchangeGroupName::X25519Mlkem768,
                KeyExchangeGroupName::SecP384r1Mlkem1024,
            ],
            ..QuicConfig::default()
        };
        assert_eq!(
            config.validate_key_exchange_groups(),
            Err(KeyExchangeGroupError::Unsupported(KeyExchangeGroupName::SecP384r1Mlkem1024))
        );
    }

    /// A repeated group is rejected at its second occurrence.
    #[test]
    fn duplicate_entries_are_rejected() {
        let config = QuicConfig {
            key_exchange_groups: vec![
                KeyExchangeGroupName::X25519Mlkem768,
                KeyExchangeGroupName::X25519,
                KeyExchangeGroupName::X25519Mlkem768,
            ],
            ..QuicConfig::default()
        };
        assert_eq!(
            config.validate_key_exchange_groups(),
            Err(KeyExchangeGroupError::Duplicate(KeyExchangeGroupName::X25519Mlkem768))
        );
    }

    /// A classical group is rejected when post-quantum key exchange is required.
    #[test]
    fn classical_entries_are_rejected_in_strict_mode() {
        let config = QuicConfig {
            require_post_quantum_key_exchange: true,
            key_exchange_groups: vec![
                KeyExchangeGroupName::X25519Mlkem768,
                KeyExchangeGroupName::X25519,
            ],
            ..QuicConfig::default()
        };
        assert_eq!(
            config.validate_key_exchange_groups(),
            Err(KeyExchangeGroupError::ClassicalInStrictMode(KeyExchangeGroupName::X25519))
        );
    }

    /// A classical group is accepted when post-quantum key exchange is not required.
    #[test]
    fn two_entry_list_is_accepted_in_lenient_mode() {
        let config = QuicConfig {
            key_exchange_groups: vec![
                KeyExchangeGroupName::X25519Mlkem768,
                KeyExchangeGroupName::X25519,
            ],
            ..QuicConfig::default()
        };
        assert_eq!(config.validate_key_exchange_groups(), Ok(()));
    }

    /// A lenient list with no hybrid group is rejected: the node could complete no handshake
    /// with a default-list peer.
    #[test]
    fn classical_only_list_is_rejected_in_lenient_mode() {
        let config = QuicConfig {
            key_exchange_groups: vec![KeyExchangeGroupName::X25519],
            ..QuicConfig::default()
        };
        assert_eq!(
            config.validate_key_exchange_groups(),
            Err(KeyExchangeGroupError::NoHybridGroup)
        );
    }

    /// A lenient list with the hybrid group and a classical fallback passes the hybrid rule.
    #[test]
    fn hybrid_with_classical_fallback_passes_the_hybrid_rule_in_lenient_mode() {
        let config = QuicConfig {
            key_exchange_groups: vec![
                KeyExchangeGroupName::X25519Mlkem768,
                KeyExchangeGroupName::X25519,
            ],
            ..QuicConfig::default()
        };
        assert_eq!(config.validate_key_exchange_groups(), Ok(()));
    }

    /// In strict mode the per-entry rule fires before the list-level hybrid rule.
    #[test]
    fn classical_only_list_reports_the_per_entry_rule_in_strict_mode() {
        let config = QuicConfig {
            require_post_quantum_key_exchange: true,
            key_exchange_groups: vec![KeyExchangeGroupName::X25519],
            ..QuicConfig::default()
        };
        assert_eq!(
            config.validate_key_exchange_groups(),
            Err(KeyExchangeGroupError::ClassicalInStrictMode(KeyExchangeGroupName::X25519))
        );
    }

    /// Validation reports the first entry that breaks a rule, not the last one.
    #[test]
    fn validation_reports_the_first_offending_entry() {
        let classical_first = QuicConfig {
            require_post_quantum_key_exchange: true,
            key_exchange_groups: vec![KeyExchangeGroupName::X25519, KeyExchangeGroupName::Mlkem768],
            ..QuicConfig::default()
        };
        assert_eq!(
            classical_first.validate_key_exchange_groups(),
            Err(KeyExchangeGroupError::ClassicalInStrictMode(KeyExchangeGroupName::X25519))
        );
        let pure_first = QuicConfig {
            require_post_quantum_key_exchange: true,
            key_exchange_groups: vec![KeyExchangeGroupName::Mlkem768, KeyExchangeGroupName::X25519],
            ..QuicConfig::default()
        };
        assert_eq!(
            pure_first.validate_key_exchange_groups(),
            Err(KeyExchangeGroupError::PureMlKem(KeyExchangeGroupName::Mlkem768))
        );
    }
}
