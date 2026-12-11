# Discovery

Telcoin Network nodes find each other through a Kademlia DHT of signed node records.
A record maps a validator's BLS public key to the network key and address its swarm is listening on, so a node holding a committee's key list can resolve every member to a dialable peer.

This page is for RPC providers, dapp and indexer operators, bridge partners, and validators who need to know how a node locates the committee, what it admits into its routing table, and what it rejects.
Every value below is the constant the node compiles with.

The record format and its signing domain live in [`crates/network-libp2p/src/types.rs`](https://github.com/Telcoin-Association/telcoin-network/blob/main/crates/network-libp2p/src/types.rs).
The discovery loop lives in [`crates/network-libp2p/src/consensus.rs`](https://github.com/Telcoin-Association/telcoin-network/blob/main/crates/network-libp2p/src/consensus.rs).
The persistent DHT store lives in [`crates/network-libp2p/src/kad.rs`](https://github.com/Telcoin-Association/telcoin-network/blob/main/crates/network-libp2p/src/kad.rs).
[Transport](transport.md) covers the protocols these queries negotiate and [Peers](peers.md) covers the reputation scoring that discovery feeds.

## The node record

A node record is keyed on the **primary's BLS public key**, on the primary network and on every worker network alike.
One key therefore resolves an entire node: the primary swarm and each worker swarm publish their own record under the same key, on their own DHT.

The value is a signed `NetworkInfo`: the swarm's network public key, its advertised multiaddrs, a publication timestamp, and optional RPC endpoint information.
Only worker records carry RPC info, and only for validators that choose to advertise it publicly.
The timestamp is what lets a node keep the freshest record when several arrive for the same key.

## Domain separation

The bytes a record's BLS signature covers are wider than the bytes on the wire:

```text
signed_payload = label            # "telcoin-network/node-record/v1"
               || chain_id        # from genesis
               || role            # 0 = primary, 1 = worker
               || worker_id       # 0 for a primary record
               || NetworkInfo     # the only part transmitted
```

The label, chain id, role, and worker id form a domain that is **never transmitted**.
A verifier rebuilds the domain from its own network identity, so a record verifies only where it was meant to be published.
A validly signed worker record does not verify on the primary DHT, a worker 0 record does not verify on worker 1, and a record signed for one chain does not verify on another.
This is what closes cross-role and cross-chain record replay.

The trailing `v1` is the signed-payload schema version.
Records signed by software predating the domain do not verify and are dropped after an upgrade, including at startup when the persisted store is reloaded.

## What validation requires

An inbound record is accepted only when all of the following hold.

1. The record key parses as a BLS public key.
2. The signature verifies against that key over the domain the verifier rebuilt for itself.
3. The record advertises at most **1** multiaddr.
   An honest node publishes exactly one address per record, so a longer list is only an attempt to write attacker-chosen bytes into the peer entry.
4. The record's publisher equals the peer id derived from the network public key inside the record.
   Without this, a peer could republish someone else's stale record under its own connection.

A record that fails any of these earns the sender a `Fatal` penalty, which bans immediately.
A record that is valid but older than the one already stored is ignored without penalty: republication after a restart is normal.

Passing validation is not the same as entering the resolution cache.
A record learned from a DHT query is cached only when its BLS key belongs to the previous, current, or next committee.
A peer that pushes its **own** record over its own authenticated connection has its key-to-peer-id binding confirmed so the live connection survives, but a non-committee key never enters the committee resolution cache.

## Kademlia configuration

- **`Mode::Server`, unconditionally.**
  Every node serves DHT queries, including observers and RPC nodes.
  A node that only consumed the DHT would take routing capacity without returning any.
- **Manual k-bucket inserts.**
  libp2p never adds a peer to the routing table on its own; a peer is added when the node's own peer manager registers the connection, and removed when it disconnects or is banned.
  Discovery and reputation therefore share one admission decision.
- **k-bucket size 20**, the standard Kademlia replication parameter.
- **Record TTL 48 hours**, applied to both records and provider records.
- **Republication every 12 hours**, comfortably inside the TTL so a node's own record never lapses.
- **60 second query timeout.**
  A closest-peers query that times out still yields the peers it reached, and those are kept: queries are slowest exactly when the node is short of peers and needs them most.
- **`FilterBoth` record filtering.**
  No inbound record or provider record reaches the store without first passing through the validation above.
  This makes the node's own handler the sole write path for peer-supplied data.

## The record store

The store is persistent, backed by the consensus database rather than memory, so a restart does not erase what the node learned.
Rows are namespaced by the same role discriminant and worker id that the signing domain uses, so a primary and each of its workers keep entirely separate record and provider tables in the shared database.

Sizing bounds the node's DHT storage duty at 1024 records, a 65 KiB maximum value size, 1024 provided keys, and 20 providers per key.
Provider records carry the same 48 hour TTL, which means a saturated provider table expires nothing for two days; the eviction scan that runs when the table is full is therefore throttled to at most once per 60 seconds so a full table cannot be turned into a full-table scan per inbound message.

Rows whose bytes no longer decode — after a schema change or on-disk corruption — are purged at startup instead of failing the read.

## Six ways a node finds the committee

1. **Bootstrap peers.**
   The first contacts come from the bootstrap servers selected at startup: `--bootstrap-peers`, then `bootstrap_peers` in `network-config`, then the chain's default set, which is the list built into the binary for `--chain` or else the genesis committee file's ([Bootstrap peers](../getting-started/bootstrap-peers.md)).
   The primary network takes each server's primary address; a worker network takes that server's entry for its own worker id, and skips servers that run fewer workers.
   Bootstrap peers are registered once per process, before committee membership is applied, and are pinned so committee rotation never evicts them.
2. **Trusted and explicit peers.**
   Operator-provisioned peers are pinned the same way and are penalty-exempt: severe and fatal penalties are recorded but never applied, so a trusted peer cannot be scored out of the peer set.
   See [Peers](peers.md) for what exemption covers.
3. **Record lookup on missing authorities.**
   When the committee changes, or when a caller asks for validator RPC endpoints, the node issues a DHT record lookup for every committee key it cannot yet resolve.
   Polling callers report the same key as missing on every call, so lookups are deduped against in-flight queries: at most one live query per key, re-armed as soon as that query ends.
   Without the dedupe, one unreachable authority would fan out into duplicate queries for as long as it stayed unreachable.
4. **Closest-peers walk on the discovery heartbeat.**
   The peer manager's heartbeat runs every 30 seconds.
   When the pool of dialable discovery candidates is below its target, the node issues a closest-peers query for a random key, which is the standard Kademlia way to sample unfamiliar regions of the routing table.
   A node under effective Closed admission skips that query.
   Most peers a random query meets are outside its admitted set, so most of the dials the query starts would be refused and counted as denials.
   It reaches its admitted peers without the query: through the committee dials at each epoch start, and the dials that vote, certificate and batch traffic starts to a member that is not connected.
   Candidates are dialed at random from the pool until the connection target is met.
5. **Peer exchange on graceful disconnect.**
   A node that is over its peer target disconnects gracefully and sends a peer-exchange map first, which the receiver folds into its discovery pool.
   Exchange results fill spare capacity only, never displacing existing entries, which keeps DHT-discovered peers ahead of hearsay from a departing connection.
6. **Direct record push to first-time peers.**
   On a first connection the node pushes its own record straight to the new peer, so that peer can resolve its BLS key immediately instead of waiting up to 12 hours for the next republication.
   The de-dup set behind this is a 10,000-entry LRU, so a peer that reconnects repeatedly is pushed to once, not once per connection.

Every candidate from any source is filtered before it is dialed: never the node's own identity, at most one address, at least one valid IP, no banned IP, and not already connected or dialing.
Two more filters keep a node from dialing peers that will not take the connection:

- A node in neither the current nor the next committee leaves out committee members it was not given as bootstrap, trusted or committee peers. Validators commonly admit only each other and a few listed nodes, so such a dial from a public node is dropped at their firewall.
- A peer whose last dial failed, or whose last connection opened by this node closed within ten seconds, is left out for two minutes, or until a connection to it in either direction succeeds. No node holds back its own bootstrap, trusted or committee peers this way, and a node in the current or next committee does not hold back committee members either.

The same two filters refuse, before anything is sent, every dial the peer manager did not ask for:

- a dial Kademlia starts during a query or its bootstrap;
- the dial a request starts to a peer that is not connected: vote requests, batch reports, and certificate fetches, which go to every other committee member;
- a sync stream opened to a peer that is not connected; consensus-output, epoch-pack and batch sync pick from connected peers, so this is a peer that has just disconnected, and the sync moves on to its next peer;
- gossipsub's dials to its explicit peers, the trusted peers and validators it is connected to.

For a committee member, then, the back-off does not touch its traffic to the committee: the only peers it refuses are ones outside the committee and its configured peers.
Dials the node asks for itself, to its bootstrap peers, trusted peers and committee, are never filtered.

## Why query results are not written back

A record that arrives as the answer to a lookup is promoted only into the in-memory resolution cache.
It is deliberately not written to the persistent store.

The node needs the resolution, not the record.
Storing a third-party record would enlist libp2p's replication job to republish it on every replication run, roughly hourly, turning every node into an hourly replicator of records it was never asked to serve.
It would also spend the store's record cap — the node's actual DHT storage duty — on query traffic.
Nothing is lost, because peers push their own records on first connect, and that is the path that legitimately fills the store.

## Rate limits on inbound writes

Two inbound message types write to the consensus database, and both are rate-limited per source before any signature is verified or any row is touched.

| Message | Budget | Window | Over budget |
|---------|--------|--------|-------------|
| `PutRecord` | 30 per source | 60s fixed | dropped, `Medium` penalty |
| `AddProvider` | 5 per provider | 60s sliding | dropped, `Medium` penalty |

Each admitted `PutRecord` costs a roughly 1 ms BLS verification plus a database write on the same task that relays consensus gossip, and a self-signed record from an unbanned peer passes every other check, so without a budget one peer could starve the event loop with valid records.
Honest traffic sits far below both numbers: a node refreshes its record on the 12 hour republication cadence and libp2p's roughly hourly replication run, which is a handful of messages per minute even after a restart.
Each admitted `AddProvider` costs a row decode, merge, re-encode, and a physical database commit, and repeating it for a key already stored skips the store's capacity gate entirely; honest traffic peaks at about one message per peer per minute.

Both window maps are capped at 1024 tracked sources.
At capacity, a source that is not already tracked is **denied** rather than evicting a tracked one.
The alternative would hand an attacker a reset button: cycle fresh peer identities until your own tracking entry is evicted, then start a fresh budget.

A `Medium` penalty bans a peer after roughly ten occurrences; [Peers](peers.md) has the full scoring model.

## Epoch startup

Process startup initializes swarm listeners, registers bootstrap peers and starts bootstrap dials before the epoch loop.
Epoch setup refreshes committee membership and starts committee dials without waiting for peers.
A node outside the committee starts them only for a swarm that has no peer yet.
A process-lifetime monitor samples the primary and every configured worker swarm every five seconds, with a one-second bound on each established-peer probe.
When enabled with `--healthcheck` (a port binds loopback; a socket address binds that interface), `GET /health/network` returns a cached versioned JSON snapshot: `503` until every configured swarm has an established peer, then `200`.
Connectivity can recover while the node remains running; this route does not certify consensus, sync readiness or RPC transaction acceptance.

Bootstrap and committee dials retry with backoff doubling to a cap of 120 seconds.
Each dial outcome wait is bounded to one second, including command admission; timing out does not cancel the swarm's transport dial.
An already-dialing reply means the attempt is still pending, so retries continue until a dial succeeds or the peer is already connected.
A retry task gives up after repeated failures only once at least one other peer is established, so a completely isolated node keeps trying its remaining routes in.
Startup dial tasks survive epoch turnover; committee dials started by epoch setup use the epoch task manager and are cancelled at its boundary.

> [!NOTE]
> Reaching a peer is only the first step.
> A connection still has to clear the peer manager's admission checks and, for gossip, the topic publisher allowlists described in [Gossip](gossip.md).

## Source of truth

| Behavior | Code |
|----------|------|
| Record format, signing domain, validation | `crates/network-libp2p/src/types.rs` (`NodeRecord`, `RecordDomain`) |
| Kademlia configuration, discovery loop, record push | `crates/network-libp2p/src/consensus.rs` |
| Persistent record and provider store, sizing | `crates/network-libp2p/src/kad.rs` (`KadStore`) |
| Inbound rate limits, discovery heartbeat, peer pools | `crates/network-libp2p/src/peers/manager.rs` |
| Advertised address cap | `crates/network-libp2p/src/peers/peer.rs` (`MAX_MULTIADDRS_PER_PEER`) |
| TTL, republication interval, k-bucket size, peer targets | `crates/config/src/network.rs` |
| Process-lifetime swarm setup, bootstrap registration and dials | `crates/node/src/manager/node.rs` |
| Per-epoch committee refresh and dials | `crates/node/src/manager/node/start_epoch.rs` |
| Bounded dial retries and isolation recovery | `crates/node/src/network_dial.rs` |
| Cached network reachability and health routes | `crates/node/src/network_readiness.rs`, `crates/node/src/health.rs` |

This page mirrors those files.
Update this page when those files change.
