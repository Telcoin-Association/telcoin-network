# Peers

Every Telcoin Network node keeps a reputation score for every peer it has met.
Malformed responses, failed validation, protocol abuse, and DHT flooding all report a penalty into that one score, and a peer whose score falls far enough is disconnected and then banned.
Reputation is the only defense that touches every subsystem, so it is also the answer to "why did that node stop talking to me".

This page is for RPC providers, dapp and indexer operators, bridge partners, and validators.
It documents the score model, the penalty magnitudes, the connection ceilings a node enforces, the two separate ban tables, how IP bans are derived, and the metrics that expose all of it.

The implementation lives in
[`crates/network-libp2p/src/peers/manager.rs`](https://github.com/Telcoin-Association/telcoin-network/blob/main/crates/network-libp2p/src/peers/manager.rs),
[`crates/network-libp2p/src/peers/score.rs`](https://github.com/Telcoin-Association/telcoin-network/blob/main/crates/network-libp2p/src/peers/score.rs), and
[`crates/network-libp2p/src/peers/all_peers.rs`](https://github.com/Telcoin-Association/telcoin-network/blob/main/crates/network-libp2p/src/peers/all_peers.rs),
with every default in
[`crates/config/src/network.rs`](https://github.com/Telcoin-Association/telcoin-network/blob/main/crates/config/src/network.rs).
[Gossip](gossip.md), [Discovery](discovery.md), [Request-Response](request-response.md), and [Sync Streams](sync-streams.md) describe the subsystems that report the penalties.

## The score model

A peer starts at `0.0` and is clamped to the range `[-100.0, 100.0]`.
The score decays exponentially toward zero with a half-life of 300 seconds:

```text
decay_factor = e^(-ln(2) / 300 * seconds_since_last_update)
new_score    = old_score * decay_factor
```

Decay applies equally to positive and negative scores, so a peer that behaves for ten minutes has shed roughly three quarters of any penalty it accumulated.
A peer's reputation is derived from its current score every time it is read, never stored, so an operator who changes the thresholds changes behavior immediately.

## Penalties and thresholds

Penalties have four severities and an explicit cause. `Mild`, `Medium`, `Severe`, and `Fatal` report attributable protocol or validation failures. `Penalty::Load(LoadPenalty)` reports transient load, with a typed cause that determines the score change for ordinary peers.

| Severity | Score change | Examples |
|----------|--------------|----------|
| Mild | -1.0 | Invalid requests; requests from a peer the node has not identified, at most once every five seconds; `LoadPenalty::Timeout` and `LoadPenalty::SlowPeer`. |
| Medium | -5.0 | Malformed requests and responses; `LoadPenalty::StreamRateLimit` and `LoadPenalty::KademliaRateLimit`. |
| Severe | -10.0 | Invalid validation data; `LoadPenalty::KademliaFlood`. |
| Fatal | Set to -100.0 | Invalid signatures, invalid encoding, and authenticated protocol violations. |

Members of the previous, current, and next committees are exempt from all penalties for now. Operator-provisioned hubs outside those committees ignore load penalties, and protocol penalties apply to them as to every other peer. A peer that is both a hub and a committee member gets the committee exemption. Rate-limited work is still dropped for privileged peers, so an exemption never creates an unlimited service allowance.

The score thresholds remain -20.0 for disconnection and -50.0 for a ban. From a fresh score of 0.0, ignoring decay, 50 mild, 10 medium, or 5 severe penalties cause a ban. Each report is evaluated immediately.

Crossing the ban threshold delays score decay for 30 minutes. Epoch rotation, identity discovery, and repeated hub installation preserve the protocol penalties and bans of a hub outside the committee. Committee admission at each epoch unbans every committee member and resets its score.

A node that replays a historical epoch does not charge an unauthorized gossip author. Its publisher allowlists belong to the replayed epoch, and the live committee of a later epoch publishes on the same topics. The message is still dropped. The node reads its position from its certified epoch records at each epoch entry. A certificate that verifies exists only after the epoch closed. An epoch without a certified record counts as live, and the author penalty applies.

## What makes a peer important

A peer's identity is either `Confirmed`, carrying its BLS public key, or `Unidentified`, carrying its libp2p PeerId. Transport authentication proves the remote network key, and signed node records prove their advertised BLS binding. Configuration supplies expected identities and address hints; it does not replace either verification.

Operator allowlisting remains sticky across epoch rotation. Validator membership derives from the previous, current, and next committee sets. Both grant connection-retention privileges, independently of permission to publish committee-only gossip. Committee membership also grants exemption from all penalties for now. Operator allowlisting grants exemption from load-induced penalties only. Finite connection, stream, message, and rate budgets continue to apply.

Bootstrap entries supply discovery hints. They do not acquire operator retention or load privileges automatically. A compatible trusted entry takes precedence for persistent dial addresses. Conflicting BLS/PeerId bindings fail startup with the offending configuration field.

### Trusted hub configuration

Add `trusted_nodes` to the network configuration, keyed by each hub's BLS public key. Replace the key placeholders with the corresponding values from that hub's node information. This example is for a node configured with worker IDs 0 and 1:

```yaml
trusted_nodes:
  "<hub BLS public key>":
    primary:
      network_key: "<hub primary network key>"
      network_address: /ip4/203.0.113.10/udp/9000/quic-v1
    workers:
      0:
        network_key: "<hub worker 0 network key>"
        network_address: /ip4/203.0.113.10/udp/9001/quic-v1
      1:
        network_key: "<hub worker 1 network key>"
        network_address: /ip4/203.0.113.10/udp/9002/quic-v1
```

Every locally configured worker ID must be present, including workers provisioned ahead of activation. Missing or out-of-range IDs, contradictory BLS/PeerId assignments, and mismatched `/p2p` address suffixes reject startup before any swarm is spawned. An absent or empty `trusted_nodes` map preserves existing configurations. The primary uses only `primary`; worker `k` uses only `workers[k]`.

Registration succeeds even when a hub is offline. The first dial is immediate, followed by delays of 1, 2, 4, 8, 16, 32, and at most 60 seconds during an outage. A successful connection resets the delay. Dial attempts continue across epoch transitions and while unrelated peers satisfy the discovery population target. An in-flight dial is never duplicated.

Each swarm owns one shared retry timer and one schedule per configured hub. Dropping the network task cancels all its retries. Repeated registration preserves connection state and protocol bans. Learned records cannot replace configured identities; changing a hub's network key requires updating the configuration and restarting the node.

When a connection becomes available, missing signed records for configured peers are queried through Kademlia. Unresolved records are retried on the existing peer-manager heartbeat, with at most one lookup in flight per key. This also allows a replacement peer-exchange connection to confirm a hub whose first record push was interrupted. Configuration alone never authorizes its gossip.

## Connection limits

Every limit derives from one target, which itself derives from Kademlia's bucket size `K_VALUE` of 20:

```text
target_num_peers        = (K_VALUE / 2) + K_VALUE     = (20 / 2) + 20    = 30
max_peers               = ceil(30 * (1 + 0.3))                           = 39
max_outbound_dialing    = ceil(30 * (1 + 0.3 + 0.2 / 2))                 = 42
max_priority_peers      = ceil(30 * (1 + 0.3 + 0.2))                     = 45
target_outbound_peers   = ceil(30 * 0.3)                                 =  9
min_outbound_only_peers = ceil(30 * 0.2)                                 =  6
max_discovery_peers     = 30 * 2                                         = 60
```

Three of these are enforced on the connection path today.
An inbound connection is refused once connected-or-dialing peers reach 39.
An outbound connection is refused once connected peers reach 42, the higher ceiling reflecting that this node chose to dial.
The discovery candidate pool is trimmed to 60.
An important peer bypasses both connection ceilings.
The heartbeat's prune reads the target of 9 outbound peers (see [The heartbeat](#the-heartbeat)), and the QUIC listener sizes its queue of incoming connection attempts from the 45 priority peers.
The 6 minimum outbound-only is configured and resolvable but is not read by any production code path at present.

A separate per-peer ceiling caps concurrent established connections from a single peer at **8**.
A peer needs at most one inbound and one outbound connection at a time, so eight is headroom for reconnection churn while bounding a hostile peer to a fixed, small fan-out.

Peers without privilege also share a public connection share: each such peer holds at most **2** established connections, and together they hold at most the swarm total minus a privileged reserve of **50** at the default total of 128, so 78 of those connections are public.
Privileged peers (members of the previous, current and next committees, trusted operator peers, and peers that an effective Closed admission policy authorizes) take no public slot, so the reserve stays free to them whatever free identities do; they keep the per-peer ceiling of 8 and the swarm total.
Bootstrap peers hold no such privilege.
A `process_budget` keeps this split: the reserve is the swarm total times 50/128, rounded down, so a small budget still admits peers without privilege.
A refusal counts as `peer_manager_public_share` when the share is full and as `peer_manager_public_peer_connections` when the peer already holds its 2 connections.

Each swarm also caps pending inbound connections (handshakes that are not yet established) at **1024**.
This cap is a memory bound only, not an admission policy.
QUIC Retry, enabled by default, validates the source address before a handshake can occupy a slot.
If `retry_unvalidated_incoming` is disabled as an operator rollback, a forged QUIC Initial datagram can hold a slot for the QUIC handshake timeout (10 seconds by default), so a small cap would let a cheap flood refuse honest peers.
Refusals show in `inbound_connections_denied_total` with `stage="transport_cap"` and `reason="pending_incoming_limit"`.

Signed endpoints are dialed in record order, one at a time.
Each endpoint gets its own QUIC handshake window, which defaults to 10 seconds.
The outer transport timeout covers `MAX_ADVERTISED_MULTIADDRS` handshake windows plus 5 seconds of slack, or 45 seconds with the current four-address cap and defaults.
This lets a live endpoint connect after earlier endpoints go silent during an address migration, without parallel handshakes.
The effective peer-manager timeout is the greater of the configured `dial_timeout` and the outer transport timeout plus another 5 seconds, or at least 50 seconds by default.
The heartbeat marks a peer still dialing past that bound disconnected, because dialing peers count against the inbound limit.

## Post-quantum key exchange

The `require_post_quantum_key_exchange` key of the QUIC config, default `false`, refuses every connection whose TLS handshake did not negotiate the `X25519MLKEM768` hybrid key exchange group.
Each completed handshake counts in `tn_network.key_exchange_negotiated_total` under the `group` label of the group it negotiated.
Under the default list only `X25519MLKEM768` can complete a handshake, so the other series stay at zero; the counter informs the rollout only while the list carries a classical fallback.
The six `group` series (`X25519MLKEM768`, `X25519`, `secp256r1`, `secp384r1`, `other`, `none`) register at zero when the node starts, so a missing series means a missing scrape, not a quiet group.
The transport logs the hybrid at `debug` and any other outcome at `warn`, with the peer id.
A refused handshake fails with `KeyExchangeDowngrade`, and the peer sees a `CONNECTION_CLOSE` with the application error code `0x4b58`.
The `key_exchange_groups` key of the QUIC config is the list of TLS key exchange groups of the node, most preferred first; default `["X25519MLKEM768"]`.
The node offers the groups in this order when it dials.
When it listens, the order of the dialer decides among the groups in the list, so a list with a classical fallback lets any dialer pick the classical group.
Accepted names: `X25519MLKEM768`, `X25519`, `secp256r1`, `secp384r1`, `SecP384r1MLKEM1024` (rejected at startup until the rustls release that ships it), `MLKEM768` and `MLKEM1024` (always rejected: pure ML-KEM is not offered).
The node refuses to start on an empty list, a duplicate, an unsupported name, a list with no hybrid group, or a classical name while `require_post_quantum_key_exchange` is true.
The node logs the effective list and the strict key once at `info` when it starts.
With the default list a peer that offers no hybrid group fails the TLS handshake itself, in both policy modes, and the counter records nothing for it.
With the two-entry list `["X25519MLKEM768", "X25519"]`, which the node accepts only while `require_post_quantum_key_exchange` is `false`, a classical-only peer falls back to `X25519`, the handshake completes, and the counter records it.
Rollout from a list with a classical fallback: watch the counter until no classical series grows, remove the classical entries from `key_exchange_groups` on every node, then set `require_post_quantum_key_exchange` to `true`.
Do not set the key to `true` while the list carries a classical entry: the node refuses to start.
With a hybrid-only list TLS already refuses a classical peer, so the key does not change which peers connect.
The key asserts the policy: startup refuses a list that adds a classical entry again, and the transport refuses a completed handshake whose group is not the hybrid, which a TLS stack change could otherwise let through.
Issue #1959 keeps the key for the level-5 hybrid.

## The heartbeat

The heartbeat runs every 30 seconds and does all periodic maintenance.
It times out stale dials, decays every non-exempt peer's score, unbans peers whose decayed score has recovered, updates the peer-count gauges, releases expired DHT rate-limit budgets, and refills the discovery pool.
It can never penalize a peer: penalties only arrive from the application layer.

The heartbeat then prunes back to the target of 30 connected peers.
Candidates are sorted by score, then by Kademlia routability, then by connection age, so the lowest-scoring peers that do not participate in routing are dropped first and, among equals, the youngest connection goes first.
Exact ties are broken at random.
Important peers are filtered out of the candidate list entirely.
Peers this node dialed are kept while there are 9 (`target_outbound_peers`) or fewer of them, counting important peers it dialed, so inbound connections cannot push out the peers this node dialed.
A peer counts as dialed when this node opened the first connection of its current connection span.
When both sides dial at once and the remote's connection completes first, the span counts as inbound, so the floor can count a peer short but never extra.
If only such peers are left to prune, the node stays above 30.
The floor looks at direction and score, not at who the peer is, and it never dials to fill itself: discovery dials only while the node has fewer than 30 peers connected or dialing.
Under Open admission (the default), a dial Kademlia opens for its own queries counts, and a query's targets come from other peers' answers, so a remote peer can place peers of its choosing in the floor's free slots, at most 9.
A peer inside the floor is also kept over a higher-scoring inbound peer, as long as its score stays above the disconnect threshold.
A dialed peer at or below that threshold has no place in the floor and does not count toward it, an important one included.
A peer can be connected at that score, for example after a penalty while it was not connected, which disconnects nothing, and a later dial; short of a ban, only the prune then closes it.
Pruned peers are disconnected with a peer-exchange payload so they can find other nodes, and are temporarily banned so they do not immediately reconnect.

## Two ban tables

A node maintains two ban tables that never merge, because they answer different questions.

**Reputation bans** live with the peer record.
They are earned by score, they carry the peer's observed IP addresses into the per-IP ban counter, they blacklist the peer in gossipsub, and they end only when decay lifts the score back above the ban threshold.
At most 100 reputation bans are retained; when that fills, the oldest are pruned and their peers unbanned, keeping the freshest bans.

**Temporary bans** live in a separate LRU cache keyed by peer id, with a 600-second timeout and a cap of 100 entries.
They are applied for excess-peer disconnects, for reputation disconnects, and alongside reputation bans, and they prevent reconnection at the swarm level without touching the peer's stored state.
They also outlive the peer record, so a peer pruned from the database can still be refused on the basis of its earlier temporary ban.
Because the cache is only swept on the heartbeat, the effective ban duration is quantized to the 30-second interval.

Keeping them separate is what lets a peer be refused a connection while its stored reputation is still healthy — an over-capacity node turning peers away is not accusing them of anything.
Committee members are lifted out of the temporary-ban cache on every rotation so a follow-up dial can reach them.

## IP bans

An IP address is banned once **more than one** banned peer is associated with it.

The per-IP counter is fed **only** by IPs observed on real inbound and outbound connections.
Self-advertised addresses from signed peer records are never counted, and this is load-bearing: an advertised address is attacker-controlled, so counting it would let a peer get a third party's IP banned by simply claiming it.
The two address sets are deliberately independent — the advertised multiaddr set is capped at 1 entry per peer and drives dialing and peer exchange, while the observed-IP set drives ban accounting and nothing else.

The observed set is capped at **16** IPs per peer, enough for dual-stack, DHCP renewal, and mobile roaming.
At the cap a new IP is refused rather than evicting an old one.
That keeps the set growing monotonically, which matters because per-IP counts are incremented from the set when a ban starts and decremented from it when the ban ends: an eviction between those two reads would strand a count and leave an IP banned after its peer was unbanned, penalizing every honest peer sharing it.

Committee members have their observed IPs removed from the counter when they join, so a validator's address cannot be blocked during its initial connection storm.

## Layered refusal

The peer manager is the first behaviour in the node's libp2p behaviour list, and the per-peer connection limiter is second.
Behaviour callbacks run in declaration order and short-circuit on the first denial, so a banned peer is rejected before gossipsub, request-response, or Kademlia register any per-peer state for it, and an over-cap connection is denied before those behaviours allocate anything either.

Refusal happens at several points along the same connection: on the pending outbound dial, on the pending inbound connection whose source IP is checked against the IP ban list, and again on each established connection.
As a final backstop, a banned peer that nonetheless reaches the `PeerConnected` event is refused registration and disconnected outright, rather than being added to the routing table where it would drive a redial loop.

## Why committee records never expire

The map that resolves a validator's BLS public key to its network address has no TTL, by design.
An expiry-driven resolution failure would be a consensus liveness bug: a validator whose record aged out mid-epoch would simply stop being recognized by its peers.

The map is bounded structurally instead of by time.
An entry survives only if it is pinned — an operator-provisioned trusted, bootstrap, or explicit peer, whose count is set by node configuration — or if its key still sits in one of the three tracked committee slots.
Every committee rotation prunes the rest.
Records restored from local persistence at startup are deliberately not pinned, and records learned from the DHT are cached only for keys already in a tracked committee slot, so neither path can grow the map without bound.

The peer store protects committee records in the same way.
Disconnected and banned pruning skip the record of every member of the previous, current, and next committees, because that record holds the binding from the member's peer id to its BLS key.
Without the binding, this node no longer recognizes the member as a validator.
Three committee sizes bound the exempt set, so the pruning caps still bound memory.
If another path removes a member's record, the node restores it from the cached network record when a refreshed copy of that record is dropped as stale or identical, and again at every committee update.
The restore does not change the cached record or its timestamp, and it binds a key only to the peer id that the cached record names, so a relayed copy cannot bind a member's key to the relayer.

## Metrics

Every series below is exported under the `tn_network` prefix and carries a `network` label whose value is `primary` or `worker-{worker_id}`, so read each series per label — the primary and worker swarms are independent.

| Metric | What it tells you |
|--------|-------------------|
| `connected_peers` | Peers currently connected, sampled each heartbeat. Compare against the target of 30 and the ceiling of 39. |
| `known_peers` | Committee members with a resolved network record. A value below the committee size means discovery is still chasing keys. |
| `discovery_peers` | Dial candidates held in the discovery pool, capped at 60. Persistently low means discovery is starved. |
| `banned_peers` | Size of the temporary-ban cache, not the reputation-ban table. Rises during excess-peer churn. |
| `peers_banned_total` | Cumulative reputation bans. This is the flow that matches the ban threshold; `banned_peers` is a different stock. |
| `dial_backoff_peers` | Peers in the dial back-off ([Discovery](discovery.md)): their last dial failed, or a connection this node opened to them closed at once, within the last two minutes, and they have not connected since. |
| `peer_penalties_total` | Penalties reported, labelled `severity` (`mild`, `medium`, `severe`, `fatal`), `class` (`load` or `protocol`), and `outcome` (`applied`, or `exempt` when the peer's trust basis suppressed the score change). Applied penalties are the leading indicator for bans. |
| `connections_established_total` | Connections established, labelled `direction` with `in` or `out`. |
| `connections_closed_total` | Connections closed, all directions. |
| `dial_failures_total` | Failed dial attempts. A dial refused by the dial back-off or the unlisted-validator rule sends nothing and is not counted. |
| `inbound_connections_denied_total` | Inbound connections refused, counted once per refusal and labelled `stage` and `reason`. `stage` is `transport_cap` for a connection limit (`reason` `pending_incoming_limit`, `established_per_peer_limit`, `established_total_limit` or `other_limit`), `pre_auth` for `peer_manager_invalid_ip`, `authenticated_policy` for the other `peer_manager_*` reasons and the source admission reasons, and `unknown` for `reason` `unknown`. A sustained `pending_incoming_limit` rate means the pending ceiling is full. |
| `listen_failures_total` | Failed inbound attempts that the peer manager observes, labelled `reason`: `peer_manager_local_peer`, `peer_manager_banned_peer`, `peer_manager_invalid_ip`, `peer_manager_closed_admission`, `peer_manager_public_share`, `peer_manager_public_peer_connections`, `other_behaviour_denied`, `transport`, `wrong_peer_id`, `local_peer_id` or `aborted`. Every reason is registered at zero. The `peer_manager_*` reasons also count in `inbound_connections_denied_total`. |
| `closed_admission_denied_total` | Connections refused by Closed admission, labelled `direction` (`in` or `out`). Both directions are registered at zero. |
| `listener_errors_total` | Non-fatal listener errors, labelled `reason` with the I/O error kind: `address_in_use`, `address_not_available`, `permission_denied`, `connection`, `timed_out`, `invalid_data`, `other` or `unknown`. Every error is counted. The log line fires at most once per interval and reports how many errors it skipped. |
| `listeners_closed_total` | Closed listeners, labelled `outcome` (`ok` or `error`). |
| `external_addr_confirmed` | `1` once any external address is confirmed, meaning NAT traversal is possible. Stuck at `0` means inbound connectivity is unlikely. |
| `gossip_published_total` | Gossip messages published by this node. |
| `gossip_received_total` | Gossip messages received from peers. |
| `gossip_rejected_total` | Gossip messages that failed publisher verification. Sustained non-zero means a peer is publishing to a topic it is not authorized for. |
| `add_provider_rate_limited_total` | Inbound DHT provider announcements dropped by the per-source rate limit. |
| `outbound_requests_pending` | Outbound requests in flight. |
| `outbound_request_failures_total` | Outbound request failures, labelled `kind` with the failure cause. |
| `px_disconnects_pending` | Graceful peer-exchange disconnects awaiting the peer's acknowledgement. |

## Source of truth

| Behavior | Code |
|----------|------|
| Score decay, penalty magnitudes, thresholds | `crates/network-libp2p/src/peers/score.rs` |
| Penalty severities, trust basis, peer identity | `crates/network-libp2p/src/peers/types.rs` |
| Per-peer state, observed IPs, exemption | `crates/network-libp2p/src/peers/peer.rs` |
| Reputation bans, committee slots, pruning | `crates/network-libp2p/src/peers/all_peers.rs` |
| Heartbeat, connection limits, temporary bans, `known_peers` | `crates/network-libp2p/src/peers/manager.rs` |
| Per-IP ban counter and threshold | `crates/network-libp2p/src/peers/banned.rs` |
| Temporary-ban LRU cache | `crates/network-libp2p/src/peers/cache.rs` |
| Connection denial ordering | `crates/network-libp2p/src/peers/behavior.rs`, `crates/network-libp2p/src/consensus.rs` |
| Metric names and labels | `crates/network-libp2p/src/metrics.rs` |
| `PeerConfig` and `ScoreConfig` defaults | `crates/config/src/network.rs` |

This page mirrors those files.
Update this page when those files change.
