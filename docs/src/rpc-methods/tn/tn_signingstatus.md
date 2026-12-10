# tn\_signingStatus

Returns whether the node signed a header or a vote in the recent rounds of its current epoch, with the rounds and the age the answer rests on.
Use it after restarting a validator to confirm that it takes part in consensus again, and to monitor that every validator keeps signing.
[tn\_nodeMode](tn_nodemode.md) cannot tell you this on its own: `CvvActive` is the mode a validator starts in, and it stays set while the node signs nothing, for example when it has lost its peers.

A validator signs each header it proposes and a vote for each peer header it accepts, so a validator that takes part signs several times every round.
`signing` is `true` only when all of these hold:

* the node is an active committee member (`nodeMode` is `"CvvActive"`);
* its newest header or vote is at most 10 rounds below `currentRound`;
* it made that header or vote at most 30 seconds ago.

The round bound catches a node that still signs but has fallen behind the committee.
The time bound catches a node cut off from its peers: it learns of no newer round and keeps sending its last header again, which is no new signature, so within 30 seconds it reports `false`.
A committee that stops making progress as a whole stops every member signing, and each then reports `false`.

The record covers only the epoch the node is in.
Entering an epoch starts it empty, so `signing` is `false` until the node first signs in that epoch.
A header the node sends again unchanged, after a restart or when its proposal times out, and a vote it returns again for a header it already voted for are not counted.
The answer is read from memory and touches no storage.

A validator that serves this method keeps `tn` on a loopback-only listener; the warning on the [`tn` namespace page](README.md) explains why a validator must not expose `tn` publicly.

#### Parameters

`None`

#### Returns

`Object` - The node's signing status:

* `epoch`: `Number` - The epoch the node last entered.
  The rounds below belong to it.
* `nodeMode`: `String` - The node's consensus participation mode, as [tn\_nodeMode](tn_nodemode.md) reports it: `"CvvActive"`, `"CvvInactive"` or `"Observer"`.
* `currentRound`: `Number` - The highest round of `epoch` the node knows of: the largest of the round its proposer is in, its committed round, and the leader round of the newest consensus header of `epoch` it has seen.
  A node that has fallen behind learns the committee's round from that header.
* `lastHeaderRound`: `Number` or `null` - The highest round of a header the node proposed in `epoch`, or `null` if it has proposed none.
* `lastVoteRound`: `Number` or `null` - The highest round of a peer header the node voted for in `epoch`, or `null` if it has voted for none.
* `lastSignatureAgeMs`: `Number` or `null` - Milliseconds since the node last proposed a header or voted for one in `epoch`, or `null` if it has done neither.
* `signing`: `Boolean` - Whether the node is signing, by the rule above.

#### Example

#### Request

```
curl http://localhost:8545 \
 -X POST \
 -H "Content-Type: application/json" \
 --data '{"jsonrpc":"2.0","method":"tn_signingStatus","params":[],"id":1}'
```

#### Result

```
{
  "jsonrpc": "2.0",
  "id": 1,
  "result": {
    "epoch": 812,
    "nodeMode": "CvvActive",
    "currentRound": 1446,
    "lastHeaderRound": 1446,
    "lastVoteRound": 1445,
    "lastSignatureAgeMs": 412,
    "signing": true
  }
}
```
