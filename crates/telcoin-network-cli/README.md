# Validator Node Operator Guide

Technical reference for running a Telcoin Network validator node. Covers key generation, genesis ceremony, node startup, configuration, networking, monitoring, and troubleshooting.

The `telcoin-network` binary has three subcommands:

- keytool: generate cryptographic keys, check or change the BLS key passphrase, and export staking arguments
- genesis: produce the chain genesis from validator configs (only applicable for new network deployments)
- node: run the validator or observer node

## Prerequisites

Hardware: [Hardware requirements](../../docs/src/getting-started/hardware-requirements.md) has the sizing model, the benchmark results and the observer profiles.
The validator figures below are the minimum and recommended tiers from that page, set from the 2026-09 benchmark; the page says which figures are measured and which are modelled.
CPU and memory are twice the measured single-worker figures, a margin for the multi-worker rollout.

| Resource | Minimum | Recommended |
| -------- | ------- | ----------- |
| CPU      | 8 physical cores | 16 physical cores, PassMark single-thread 3,500+ |
| RAM      | 32 GB ECC, no swap | 64 GB ECC, no swap |
| Disk     | 2 TB TLC NVMe SSD, 10,000+ sustained write IOPS, 300+ MB/s, rated 2+ DWPD | 4 TB TLC NVMe SSD, 20,000+ sustained IOPS, 500+ MB/s, rated 1+ DWPD |
| Network  | 200 Mbps symmetric | 1 Gbps |

Software:

- Linux (Debian/Ubuntu recommended) or macOS
- Rust 1.94+ toolchain (if building from source)
- Docker 24+ (if using container deployment)
- `cmake`, `libclang-16-dev`, `pkg-config`, `libssl-dev`, `libapr1-dev` (build dependencies on Debian)

Build from source:

```bash
cargo build -p telcoin-network --bin telcoin-network --release
```

The binary lands at `target/release/telcoin-network`.

## Key generation

Generate validator credentials with the `keytool generate` subcommand. This creates a BLS keypair, derives network identity keys, and writes a `node-info.yaml` file describing the node's public identity.

```bash
telcoin-network keytool generate validator \
    --datadir /var/lib/telcoin \
    --address 0xYOUR_EXECUTION_ADDRESS
```

For observer nodes (no consensus participation):

```bash
telcoin-network keytool generate observer \
    --datadir /var/lib/telcoin \
    --address 0xYOUR_EXECUTION_ADDRESS
```

Without `--external-*-addr` flags the listeners bind 127.0.0.1, so peers on other hosts cannot connect to the node; it still dials them, which is all an observer needs (see [Run an observer against testnet](#run-an-observer-against-testnet)).

### keytool generate flags

| Flag                               | Default                    | Description                                                                                                           |
| ---------------------------------- | -------------------------- | --------------------------------------------------------------------------------------------------------------------- |
| `--address`, `--execution-address` | required                   | EVM address for fee recipient. Pass `0` for the zero address. Env: `EXECUTION_ADDRESS`                                |
| `--workers`                        | `1`                        | Worker entries to write, with consecutive ids from 0 (range: 1-65536). Cover the count governance sets; see [Worker-count changes](../../docs/src/getting-started/validator-operations.md#worker-count-changes) |
| `--force`, `--overwrite`           | `false`                    | Overwrite existing keys. Existing keys are lost permanently                                                           |
| `--name`                           | auto-derived               | Human-readable node name written to `node-info.yaml` (logging/RPC only). Defaults to `node-<bs58 of BLS key>`         |
| `--external-primary-addr`          | localhost with random port | External multiaddr for the primary P2P network. Format: `/ip4/HOST/udp/PORT/quic-v1`. Env: `TN_EXTERNAL_PRIMARY_ADDR` |
| `--external-worker-addrs`          | localhost with random port | Comma-separated multiaddrs for worker P2P networks. Env: `TN_EXTERNAL_WORKER_ADDRS`                                   |

### BLS passphrase handling

The `--bls-passphrase-source` global flag controls how the BLS private key is encrypted at rest. It applies to `keytool generate` (encryption), and to `node`, `keytool verify`, `keytool rewrap` and `keytool generate pop` (decryption).

| Value           | Behavior                                                                                                                                                                                                                                                                                                                                                                    |
| --------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `env` (default) | Read passphrase from `TN_BLS_PASSPHRASE` environment variable. The variable is removed from the process environment immediately after reading; on Linux the value bytes of every `TN_BLS_PASSPHRASE=` entry are zeroed first. The name and a run of zero bytes as long as the value stay visible in `/proc/<pid>/environ`, so the passphrase length can still be read there |
| `stdin`         | Read the first line from stdin until EOF. All trailing whitespace, including the newline, is trimmed. `keytool rewrap` reads the new passphrase from the second line                                                                                                                                                                                                        |
| `ask`           | Prompt interactively on the terminal (foreground TTY required)                                                                                                                                                                                                                                                                                                              |
| `no-passphrase` | Store the key unencrypted. Testing only; never use in production                                                                                                                                                                                                                                                                                                            |
| `credential`    | Read the systemd credential named by `--bls-passphrase-credential` from `$CREDENTIALS_DIRECTORY`. Removes one final `\n` or `\r\n` only; other whitespace is kept                                                                                                                                                                                                           |

`stdin` and `credential` treat whitespace differently. `stdin` trims all trailing whitespace from the line, while `credential` removes only the final line ending. A passphrase that ends in a space works with `credential` and `env`, but `stdin` cuts the space off. The `credential` source fails when `CREDENTIALS_DIRECTORY` is unset or empty, when the credential file is missing or unreadable, when its content is not valid UTF-8, or when it is empty once the line ending is removed. Commands that need no passphrase (`db`, `keytool set-rpc`) do not read the credential.

#### Running under systemd

With systemd 250 or newer, store the passphrase as an encrypted credential and let the unit hand it to the node:

```bash
# prompts for the passphrase without echoing it; -n leaves off the trailing newline
systemd-ask-password -n "BLS passphrase:" | systemd-creds encrypt --name=bls-passphrase - /etc/telcoin/bls-passphrase.cred
```

```ini
[Service]
LoadCredentialEncrypted=bls-passphrase:/etc/telcoin/bls-passphrase.cred
ExecStart=/usr/local/bin/telcoin-network --bls-passphrase-source credential node --datadir /var/lib/telcoin --http
```

A unit that restarts the node on failure (`Restart=on-failure`) also needs `RestartPreventExitStatus=10`: the node exits with status 10 when it has forked, and a restart meets the same fork (see [Exit status](../../docs/src/getting-started/validator-operations.md#exit-status)).

systemd decrypts the credential when the unit starts and places it in the unit's credential directory, which it names in `CREDENTIALS_DIRECTORY`. The node reads the passphrase from there, so it never appears on the command line, in the unit's `Environment=`, or in the process environment. `LoadCredential=bls-passphrase:<path>` works the same way for an unencrypted file. To use another credential name, pass `--bls-passphrase-credential <NAME>` or set `TN_BLS_PASSPHRASE_CREDENTIAL`; an empty value keeps the default, `bls-passphrase`. The name is checked only when the `credential` source reads it.

An existing unit that passes the passphrase through `Environment=TN_BLS_PASSPHRASE=...` or an `EnvironmentFile=` moves to the credential in five steps:

1. Encrypt the passphrase with the `systemd-creds encrypt` command above.
2. Replace the `Environment=` or `EnvironmentFile=` line with `LoadCredentialEncrypted=bls-passphrase:<path>`, where `<path>` is the file step 1 wrote. If the environment file sets other variables too, keep the `EnvironmentFile=` line, delete only the `TN_BLS_PASSPHRASE` line from that file, and add the `LoadCredentialEncrypted=` line next to it.
3. Add `--bls-passphrase-source credential` to `ExecStart=` before the `node` subcommand, as in the example above.
4. Run `systemctl daemon-reload` and restart the unit.
5. Confirm in the journal (`journalctl -u <unit>`) that the node started. Then check that the node's environment no longer holds the variable: `sudo cat /proc/$(systemctl show -p MainPID --value <unit>)/environ | tr '\0' '\n' | grep '^TN_BLS_PASSPHRASE='` prints nothing.

The key file `node-keys/bls.kw` and the passphrase do not change, so nothing is re-keyed. The previous unit keeps working as the rollback, because `env` remains the default source: restore it, and its environment file if step 2 changed that, then reload and restart.

Encrypted keys use AES-256-GCM-SIV with PBKDF2-HMAC-SHA256 key derivation (1,000,000 iterations). The encrypted file is saved as `node-keys/bls.kw`; unencrypted keys are saved as `node-keys/bls.key`.

The current binary decrypts the BLS key into node process memory and does not provide an HSM or remote signer interface. See [Validator production operations](../../docs/src/getting-started/validator-operations.md#bls-key-custody) for production custody, backup, and isolation guidance.

When a passphrase is supplied but `node-keys/bls.kw` does not exist, `node` and `keytool generate pop` stop with an error instead of reading a cleartext `bls.key`. To use a cleartext key on purpose, pass `--bls-passphrase-source no-passphrase`. Mainnet refuses a cleartext key; see [Mainnet checks](#mainnet-checks).

### Checking and changing the BLS passphrase

`keytool verify` opens the BLS key with the passphrase from `--bls-passphrase-source` and prints the key file and its public key. It writes nothing, `node-info.yaml` included. It exits 0 when the key opens and 1 when it does not: a wrong passphrase, or a missing or unreadable key.

```bash
telcoin-network --bls-passphrase-source ask keytool verify --datadir /var/lib/telcoin
```

Compare the `bls_public_key` it prints with the one in `node-info.yaml`, which is the key registered on-chain.

`keytool rewrap` changes the passphrase of `node-keys/bls.kw`. It opens the key with the current passphrase, wraps the same key under the new one, and writes the new `bls.kw` through an owner-only temp file, fsync and rename, so a failed rewrap leaves the old file whole. The key does not change: the public key, the network keys, `node-info.yaml` and the on-chain registration stay as they are, so no other validator has to do anything. The new file is wrapped at the production work factor, so a key the node warns was wrapped with a weak KDF is upgraded by a rewrap that gives the same passphrase as current and new.

How the two passphrases are supplied depends on the source:

| Source          | Current passphrase                                               | New passphrase                 |
| --------------- | ---------------------------------------------------------------- | ------------------------------ |
| `stdin`         | first line of stdin                                              | second line of stdin           |
| `ask`           | prompted once on the terminal                                    | prompted twice on the terminal |
| `env`           | `TN_BLS_PASSPHRASE`                                              | prompted twice on the terminal |
| `credential`    | the systemd credential                                           | prompted twice on the terminal |
| `no-passphrase` | none: refused, a cleartext `bls.key` has no passphrase to change | none                           |

Only `stdin` reads both without a terminal, so use it in scripts. Both lines are trimmed of trailing whitespace, as for any `stdin` passphrase. An empty new passphrase is refused. The current passphrase is checked before the new one is asked for.

`rewrap` keeps the previous file as `node-keys/bls.kw.bak` (mode 0600). The next node start that opens `bls.kw` with the new passphrase removes it and logs the removal at info; until then, the backup is the way back if the new passphrase was mistyped. A start that fails to open the key keeps it. `rewrap` refuses to run while a node holds the data directory.

To rotate the passphrase:

1. Stop the node.
2. Run `keytool rewrap`, interactively:

   ```bash
   telcoin-network --bls-passphrase-source ask keytool rewrap --datadir /var/lib/telcoin
   ```

   or from a script, with both passphrases on stdin:

   ```bash
   # each command prints one passphrase line from your secret store
   { print-current-passphrase; print-new-passphrase; } \
     | telcoin-network --bls-passphrase-source stdin keytool rewrap --datadir /var/lib/telcoin
   ```

3. Check the new passphrase: `keytool verify` with it exits 0 and prints the same `bls_public_key` as before.
4. Replace the passphrase where the node reads it. For the systemd credential, encrypt the new passphrase over the old credential file with the `systemd-creds encrypt` command in [Running under systemd](#running-under-systemd).
5. Start the node. It opens the key with the new passphrase and removes `bls.kw.bak`.

To roll back before step 5, move `node-keys/bls.kw.bak` over `node-keys/bls.kw`; the key then opens with the previous passphrase again.

When the reason for the rotation is a leaked passphrase, every copy of `bls.kw` wrapped under it still opens with it: `bls.kw.bak` and any earlier backup of `node-keys/`. Delete `bls.kw.bak` as soon as step 3 passes rather than waiting for the node start, and replace older backups. If the key file leaked together with the passphrase, the key itself is compromised and a new passphrase does not protect it.

### Generated files

After running `keytool generate`, the data directory contains:

```
<datadir>/
  node-info.yaml           # public node identity (safe to share)
  node-keys/
    bls.key  or  bls.kw    # BLS private key (plain or encrypted)
    bls.kw.bak              # previous bls.kw after keytool rewrap, until the next node start
    primary.seed            # seed for primary network key derivation
    worker.seed             # seed for worker network key derivation
```

### node-info.yaml

Contains the node's public identity. This file is shared with other validators during the genesis ceremony. Nothing in it is secret.

Fields:

- `name`: human-readable identifier (e.g. `node-JMQq7ZqVT`)
- `bls_public_key`: Base58-encoded BLS12-381 public key (96 bytes compressed)
- `p2p_info.primary`: primary network multiaddr and Ed25519 public key
- `p2p_info.workers`: one entry per worker, in worker ID order, each with the worker's network multiaddr, Ed25519 public key, and optional `rpc` endpoint (see [Advertising a JSON-RPC endpoint](#advertising-a-json-rpc-endpoint))
- `execution_address`: EVM address that receives block rewards
- `proof_of_possession`: BLS signature binding the public key to the execution address

Files written by v0.14.0-adiri and earlier have a single `worker:` map in place of `workers:`. The node and keytool still read that shape, and a keytool command that rewrites the file (`set-rpc`, `generate pop`) saves it as a `workers:` list.

Example:

```yaml
name: "node-JMQq7ZqVT"
bls_public_key: "mCss5AWBd69e6Na..."
p2p_info:
  primary:
    network_address: "/ip4/34.31.250.229/udp/49590/quic-v1/p2p/12D3KooW..."
    network_key: "4XTTM1f3EZanf..."
    rpc: ~ # stays empty; only worker entries advertise an endpoint
  workers:
    - network_address: "/ip4/34.31.250.229/udp/49594/quic-v1/p2p/12D3KooW..."
      network_key: "4XTTMD3rST8E7..."
      rpc: ~ # set with --rpc-http at generation or with keytool set-rpc
execution_address: "0xefaacf04b92298a88200aa50aa6bb7bfce587b17"
proof_of_possession: "kFa9r..."
```

### Rotating the execution address

To stake or earn rewards under a different execution address, the proof of possession has to be re-signed. The PoP commits to the execution address, so the original signature fails on-chain `stake()` verification once the address changes (the symptom is a "proof of possession is incorrect" revert).

`keytool generate pop` re-signs the proof of possession for a new address using the node's *existing* keys. It never generates or overwrites keys — the BLS key, network identity keys, p2p peer IDs, and node name stay byte-for-byte identical. Only `execution_address` and `proof_of_possession` in `node-info.yaml` change.

```bash
telcoin-network keytool generate pop \
    --datadir /var/lib/telcoin \
    --address 0xNEW_EXECUTION_ADDRESS
```

The command requires existing keys and a `node-info.yaml` under `--datadir`; it errors if either is missing (run `keytool generate validator|observer` first). When the new address differs from the current one it logs a warning, re-signs, and prints the new proof of possession. The `proof-of-possession` alias and the `EXECUTION_ADDRESS` env var both work, mirroring `generate validator|observer`.

After rotating, re-export the staking arguments for the new address (see [Staking registration](#staking-registration)):

```bash
telcoin-network --bls-passphrase-source no-passphrase keytool export-staking-args \
    --node-info /var/lib/telcoin/node-info.yaml
```

### Advertising a JSON-RPC endpoint

A node can advertise an optional JSON-RPC endpoint to peers over Kademlia so observers can forward transactions to it and the `node-record-api` daemon can list it on a public site. The endpoint is stored in `node-info.yaml` under `p2p_info.workers[0].rpc` (worker 0's entry) and advertised by the worker network when the node runs.

`keytool set-rpc` sets or clears that endpoint. It is a config-only edit — no keys are read and the BLS passphrase is ignored — so it requires an existing `node-info.yaml` under `--datadir`; run `keytool generate validator|observer` first (it errors with that hint otherwise).

```bash
telcoin-network keytool set-rpc \
    --datadir /var/lib/telcoin \
    --http https://rpc.validator.example.com/ \
    --ws wss://rpc.validator.example.com/
```

`--http` is the required HTTP/HTTPS endpoint; `--ws` is the optional WebSocket endpoint. Both are validated with the same check node startup applies — `--http` must use the `http` or `https` scheme and `--ws` must use `ws` or `wss` — so a bad scheme fails immediately instead of being advertised and rejected by peers.

Remove a previously-advertised endpoint with `--clear`:

```bash
telcoin-network keytool set-rpc --datadir /var/lib/telcoin --clear
```

`--clear` conflicts with `--http`/`--ws`, and omitting all flags is an error (`--http` is required unless `--clear`).

Validators should set this endpoint, because observers forward the transactions they accept to it. Advertise an `https://` URL served by a gateway or TLS reverse proxy, never the node's own RPC ports, and never a private address: observers refuse to dial one. [Validator production operations](../../docs/src/getting-started/validator-operations.md#advertising-an-rpc-endpoint) has the full rules.

## Genesis ceremony

The genesis ceremony runs once per network. One coordinator collects all validators' `node-info.yaml` files, runs the `genesis` command, and distributes the output to every participant.
For new nodes joining an existing network (testnet or mainnet), this step should be skipped.

### Directory layout before genesis

Collect all validator node-info files into a `genesis/validators/` directory under the shared datadir:

```
<shared-datadir>/
  genesis/
    validators/
      validator-1.yaml     # node-info.yaml from validator 1
      validator-2.yaml     # node-info.yaml from validator 2
      validator-3.yaml     # ...
      validator-N.yaml
```

### Running genesis

```bash
telcoin-network genesis \
    --datadir <shared-datadir> \
    --chain-id 2017 \
    --consensus-registry-owner 0xGOVERNANCE_MULTISIG \
    --basefee-address 0xBASEFEE_RECIPIENT \
    --initial-stake-per-validator 1000000 \
    --epoch-duration-in-secs 21600  # 6 hours, as on mainnet and testnet
```

### genesis flags

| Flag                                                 | Default        | Description                                                                               |
| ---------------------------------------------------- | -------------- | ----------------------------------------------------------------------------------------- |
| `--chain-id`                                         | `911329` (0xde7e1) | Numeric chain ID. Accepts decimal or `0x`-prefixed hex                                |
| `--consensus-registry-owner`                         | `0x...07a0`    | Owner address for the ConsensusRegistry contract. Use a governance multisig in production |
| `--basefee-address`                                  | `0x...07a0`    | Address that receives all transaction base fees                                           |
| `--initial-stake-per-validator`, `--stake`           | `1000000`      | TEL staked per validator at genesis (input in whole TEL, stored as wei)                   |
| `--min-withdraw-amount`, `--min_withdraw`            | `1000`         | Minimum TEL withdrawal amount                                                             |
| `--epoch-block-rewards`, `--block_rewards_per_epoch` | `25806`        | Total block rewards per epoch in TEL                                                      |
| `--epoch-duration-in-secs`, `--epoch_length`         | `28800`        | Epoch duration in seconds (default: 8 hours; mainnet and testnet use `21600`, 6 hours)    |
| `--issuance-balance`                                 | `0`            | TEL credited to the Issuance contract at genesis, the pot epoch rewards are paid from     |
| `--max-header-delay-ms`                              | none           | Max delay between header proposals (milliseconds)                                         |
| `--min-header-delay-ms`                              | none           | Min delay between header proposals (milliseconds)                                         |
| `--max-batch-delay-ms`                               | none           | Max delay before a worker seals a batch of pending transactions (milliseconds)            |
| `--dev-funded-account`                               | none           | Fund a deterministic test account. Never use in production                                |
| `--accounts`                                         | none           | Path to a YAML file mapping addresses to genesis accounts                                 |

### Genesis output files

The command produces three files:

1. `genesis/genesis.yaml`: EVM genesis block with chain config, hardforks, and alloc (includes ConsensusRegistry contract and precompiles)
2. `parameters.yaml`: consensus protocol parameters
3. `genesis/committee.yaml`: committee membership with BLS public keys and bootstrap network addresses

### Distributing genesis

Copy the three output files to each validator's data directory:

```bash
for VALIDATOR in validator-1 validator-2 validator-3 validator-4; do
    mkdir -p "./$VALIDATOR/genesis"
    cp genesis/genesis.yaml  "./$VALIDATOR/genesis/"
    cp genesis/committee.yaml "./$VALIDATOR/genesis/"
    cp parameters.yaml       "./$VALIDATOR/"
done
```

Each validator's data directory should now look like:

```
<validator-datadir>/
  node-info.yaml
  node-keys/
    bls.kw
    primary.seed
    worker.seed
  genesis/
    genesis.yaml
    committee.yaml
  parameters.yaml
```

## Starting the node

### Joining a named chain

For public networks with embedded genesis configs:

```bash
telcoin-network node \
    --datadir /var/lib/telcoin \
    --chain adiri \
    --http \
    --metrics 127.0.0.1:9101
```

Available named chains: `adiri` and `test-net`, which both load the Adiri testnet config, and `mainnet`.

The `--chain` flag overrides local genesis files with the embedded config for that network.

#### Run an observer against testnet

Build a release version of the node software with the `adiri` feature (required to join the
adiri testnet — the node refuses the `--chain adiri` flag at startup without it):
`cargo build -p telcoin-network --bin telcoin-network --release --features adiri`

Generate a config and keys for your observer node:
`target/release/telcoin-network keytool generate observer --datadir DATADIR --address 0x4444444444444444444444444444444444444444 --bls-passphrase-source ask`

This will use DATADIR for storage and set your "execution" address to 0x4444444444444444444444444444444444444444. Note an observer does not recieve credit for execution but this option needs to be set anyway (at time of writing). Use an address you control or a dummy like above. This will also ask for the password for your nodes BLS key, this will need to be entered when started (or it can be put in an ENV var for injection).

Start your observer node:
`target/release/telcoin-network node -vvv --http --chain adiri --bls-passphrase-source ask --datadir DATADIR`

keytool writes 127.0.0.1 listeners when no `--external-*-addr` flag is given. Peers on other hosts cannot connect to them, and an observer needs none to: it dials the bootstrap peers from a socket bound to every interface, so it works outbound-only and a firewall can drop inbound UDP.
[Transport](../../docs/src/network/transport.md#listener-addresses) describes the listener addresses.

Make sure DATADIR matches the config command above and use the same password for reading the key.

Node role is derived from committee membership: a key outside the current committee runs as an
observer. To take a validator out of consensus, exit it on chain.


### Using local config

When running a private network or local testnet, omit `--chain` and point `--datadir` at a directory containing the genesis files:

```bash
telcoin-network node \
    --datadir /var/lib/telcoin \
    --http \
    --metrics 127.0.0.1:9101
```

### node flags

| Flag                     | Default        | Description                                                                                                                                                                                         |
| ------------------------ | -------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `--chain`                | none           | Join a named network (`adiri`, `test-net`, `mainnet`)                                                                                                                                               |
| `--bootstrap-peers`      | none           | Bootstrap dial hints as a YAML or JSON map keyed by BLS public key, for this process only. `{}` selects the default set (built in for `--chain`, else the genesis committee file's)                |
| `--bootstrap-peers-file` | none           | Read the `--bootstrap-peers` map from a file (same format; checked at argument parsing). Conflicts with `--bootstrap-peers`. A relative path resolves from the working directory, `/` under systemd |
| `--instance`             | none           | Instance number (1-200) for port offsetting. See [Multi-instance setup](#multi-instance-setup)                                                                                                      |
| `--metrics`              | none           | Enable Prometheus metrics at this socket address (e.g. `127.0.0.1:9101`)                                                                                                                            |
| `--healthcheck`          | none           | Health listener: a port (binds `127.0.0.1`) or a socket address (`[::1]:8080`, `0.0.0.0:8080`). Env: `HEALTHCHECK_TCP_PORT`                                                                         |
| `--node-name`            | auto-generated | Name for OpenTelemetry service identification                                                                                                                                                       |
| `--tracing-url`          | none           | OpenTelemetry collector URL (e.g. `http://192.168.1.2:4317`). Env: `TN_TRACING_URL`                                                                                                                 |
| `--with-unused-ports`    | `false`        | Let the OS assign all ports (mutually exclusive with `--instance`)                                                                                                                                  |

### Mainnet checks

Mainnet uses chain id 731. On that chain id the node refuses to start in two cases, and no flag lifts either:

- The BLS key was read from the cleartext `node-keys/bls.key` without a passphrase, for example with `--bls-passphrase-source no-passphrase`. Use a passphrase-encrypted key (`bls.kw`) and a passphrase source instead.
- The binary was built with the `faucet` feature. A faucet build also refuses the embedded mainnet genesis, whatever chain id its config carries.

When the node loads its key from `bls.kw` and a cleartext `bls.key` is still in `node-keys/`, it starts on mainnet but logs a WARN naming that file. The node never reads it, but it is a cleartext copy of a BLS private key, so delete it.

A faucet build starts on any other chain only with `--allow-faucet-on-chain` set, except adiri (chain id 2017), which needs no flag. The in-tree devnets (`etc/compose.yaml`, `etc/local-testnet.sh`) build without the faucet and need nothing; a `make docker-devnet` faucet image on the chain id 487 genesis from `etc/genesis.sh` must set `TN_ALLOW_FAUCET_ON_CHAIN=true` where it is deployed.

| Flag                      | Default | Description                                                                                      |
| ------------------------- | ------- | ------------------------------------------------------------------------------------------------ |
| `--allow-faucet-on-chain` | `false` | Let a faucet build start on a chain other than adiri or mainnet. Env: `TN_ALLOW_FAUCET_ON_CHAIN` |

The flag shows in `node --help` but not in `node -h`. `TN_ALLOW_FAUCET_ON_CHAIN` accepts `1`/`0`, `true`/`false`, `yes`/`no`, `on`/`off`, `t`/`f` and `y`/`n`, in any case. An empty value leaves the flag off. Any other value is an argument error, and `node` or `db load-state` exits without starting. `db load-state` takes `--allow-faucet-on-chain` as well.

At startup, before these checks, the node logs one INFO line with the build features and the loaded chain:

```text
node build: faucet=false adiri=false chain_id=731 genesis_hash=0x...
```

`faucet` is true for any binary that carries the faucet mint, however the feature was enabled, including `adiri` builds. `telcoin-network --version` lists the cli crate's own features on its `Build Features:` line, so it agrees with the startup line for the supported builds: a `faucet` build lists `faucet`, and an `adiri` build lists both `adiri` and `faucet`. A build that enables `tn-node/faucet` or `tn-reth/faucet` directly logs `faucet=true` at startup but does not list `faucet` in `--version`, so use the startup line to check for the faucet mint.

### global flags

These flags apply to all subcommands:

| Flag                          | Default                 | Description                                                                                                   |
| ----------------------------- | ----------------------- | ------------------------------------------------------------------------------------------------------------- |
| `--datadir`                   | OS-specific (see below) | Path to the data directory                                                                                    |
| `--bls-passphrase-source`     | `env`                   | How to obtain the BLS passphrase: `env`, `stdin`, `ask`, `no-passphrase`, `credential`                        |
| `--bls-passphrase-credential` | `bls-passphrase`        | Credential name the `credential` source reads; empty selects the default. Env: `TN_BLS_PASSPHRASE_CREDENTIAL` |
| `-v` ... `-vvvvv`             | none                    | Verbosity level (info, debug, trace, etc.)                                                                    |
| `--log.stdout.format`         | default                 | Log output format (e.g. `log-fmt`)                                                                            |
| `--color`                     | `auto`                  | Color mode: `always`, `auto`, `never`                                                                         |

Default data directory by platform:

| Platform | Path                                                                       |
| -------- | -------------------------------------------------------------------------- |
| Linux    | `$XDG_DATA_HOME/telcoin-network/` or `$HOME/.local/share/telcoin-network/` |
| macOS    | `$HOME/Library/Application Support/telcoin-network/`                       |
| Windows  | `{FOLDERID_RoamingAppData}/telcoin-network/`                               |

## Configuration reference

### Environment variables

| Variable                       | Used by             | Description                                                                                                                                                     |
| ------------------------------ | ------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `TN_BLS_PASSPHRASE`            | keytool, node       | BLS key passphrase (removed from env after read; on Linux the value bytes of every entry are zeroed, so the name and one zero byte per value byte stay visible) |
| `TN_BLS_PASSPHRASE_CREDENTIAL` | keytool, node       | Credential name for `--bls-passphrase-source credential`                                                                                                        |
| `CREDENTIALS_DIRECTORY`        | keytool, node       | Set by systemd; where the `credential` source looks                                                                                                             |
| `EXECUTION_ADDRESS`            | keytool generate    | Fee recipient address                                                                                                                                           |
| `TN_EXTERNAL_PRIMARY_ADDR`     | keytool generate    | External multiaddr for primary P2P                                                                                                                              |
| `TN_EXTERNAL_WORKER_ADDRS`     | keytool generate    | External multiaddrs for worker P2P (comma-separated)                                                                                                            |
| `TN_TRACING_URL`               | node                | OpenTelemetry collector endpoint                                                                                                                                |
| `HEALTHCHECK_TCP_PORT`         | node                | Health listener bind: port or socket address (same as `--healthcheck`)                                                                                          |
| `TN_FORWARD_TXS`               | node                | Target list for `--forward-txs`, kept off the command line                                                                                                      |
| `TN_ALLOW_FAUCET_ON_CHAIN`     | node, db load-state | Faucet-build opt-in for a chain other than adiri or mainnet, same as `--allow-faucet-on-chain`; see [Mainnet checks](#mainnet-checks)                           |
| `RUST_LOG`                     | all                 | Standard Rust log filter directive (e.g. `info,evm=debug`)                                                                                                      |

## Data directory layout

Complete tree after the node has run:

```
<datadir>/
  node-info.yaml                  # node public identity
  parameters.yaml                 # consensus parameters
  network-config                  # network settings (YAML), written with defaults on first start
  node-keys/                      # private key material
    bls.key  or  bls.kw           #   BLS keypair (plain or encrypted)
    bls.kw.bak                    #   previous bls.kw after keytool rewrap, until the next start
    primary.seed                  #   primary network key seed
    worker.seed                   #   worker network key seed
  genesis/                        # chain genesis data
    genesis.yaml                  #   EVM genesis block
    committee.yaml                #   committee membership (+ bootstrap peers without --chain)
  db/                             # execution layer database (reth): tn-lmdb.dat (mdbx.dat
                                  #   in a build with the legacy `mdbx` feature); the default
                                  #   build moves an MDBX database onto tn-lmdb at its first
                                  #   start and leaves the marker mdbx-migrated (the copy is
                                  #   built in tn-lmdb-migrating/, gone once the migration is done)
  static_files/                   # execution layer static files (block data)
  execution-reset-<UTC time>/     # what `db reset-execution` moved aside (db/, static_files/,
                                  #   restored-state-floor); `.partial` while it moves them
  load-state-in-progress          # marker: a `db load-state` is writing chain data (or stopped
                                  #   part-way); the node refuses to start while it is there
  consensus-db/                   # consensus protocol database
    tndb/                         #   consensus DB (tndb): one log per environment
      epoch/                      #     certificates, votes, payloads, last proposal
      kad/                        #     peer records
      cache/                      #     batch cache
      mdbx-migrated               #     marker: the one-time copy from MDBX is done
    epochs/                       #   per-epoch consensus packs, epoch records, certificate packs
```

[Database commands](../../docs/src/getting-started/validator-operations.md#database-commands) lists
the `telcoin-network db` commands: what each does and checks, whether it needs the node stopped, and
whether it writes. Each prints the datadir it acts on to stderr first.

`telcoin-network db stats` prints the static files, the storage format (the layout, and
`tx_bodies=pointers` or `inline`) and each table of the execution database: rows, pages and size. The default (tn-lmdb) build needs the node stopped: it refuses while a node
holds the datadir, and holds the datadir while it runs, so a node started meanwhile is refused
until the report finishes. It never runs the MDBX to tn-lmdb migration: an MDBX database not yet
migrated is refused until the node has started once, and an `mdbx.dat` the node refuses too
(beside the marker, or beside a `tn-lmdb.dat` no migration left) is refused as the node refuses
it. A build with the legacy `mdbx` feature reads while the node runs, and refuses a tn-lmdb
database (`db/tn-lmdb.dat`, or the marker `db/mdbx-migrated`) as the node does.
`telcoin-network db load-state` never runs the migration either: it restores into a fresh
datadir, and the default build refuses a `db/` holding `mdbx.dat`, or an unfinished migration
(`db/tn-lmdb-migrating/` beside `tn-lmdb.dat`, which the node's next start finishes), before
anything opens it.

`db load-state` writes `load-state-in-progress` into the datadir before it writes any chain data
there (in a datadir that holds none, before it creates the execution database; where some was there
before, once it has found the execution database at genesis), and removes it when the restore is
complete. A run stopped part-way
(killed, out of memory, power lost) leaves it, and the node refuses to start while it is there
(`db reset-execution` and `db migrate-execution` refuse the datadir too): the execution and
consensus databases are incomplete. Run `db load-state` again with the same
bundle: it removes the chain data the stopped run created (`db/`, `static_files/`, `consensus-db/`
and `restored-state-floor`) and restores again. Keys and config stay. If the stopped run wrote into
a chain-data directory that was there before it, the rerun names it and stops: move it aside and run
`db load-state` again (a validator whose `consensus-db/` goes aside stays stopped until the network
has closed the last epoch it took part in). A failed run (a bad bundle, say) removes what it created
itself. `db load-state` refuses, before it writes anything, a datadir whose `consensus-db/epochs`
holds the bundle epoch's pack (`epoch-N`, or an interrupted install of it, `epoch-N.replaced`): the
restore rebuilds that pack and does not replace one.

`telcoin-network db migrate-execution` runs the MDBX to tn-lmdb migration of the execution
database with the node stopped, instead of at the node's next start: it refuses while a node
holds the datadir, holds the datadir while it runs, takes the node's `--db.*` flags (pass what
the node runs with, so the migrated file gets the same page size, reservation and growth step),
finishes a migration a stopped start left after its commit point, refuses what the node's start
refuses, and prints the rows migrated per table. With no MDBX database it has nothing to do. A
build with the legacy `mdbx` feature refuses it.

`telcoin-network db reset-execution --force` moves the execution database (`db/`, `static_files/`
and `restored-state-floor`) into `execution-reset-<UTC time>/` under the datadir, so the next start
rebuilds it from genesis in the storage layout new datadirs get; without `--force` it prints what
would move. It refuses while a node holds the datadir. It also refuses, dry run included, a
datadir whose consensus database lacks the pack of an epoch below the latest one it holds, at or
below the epoch the node resumes from (its latest-consensus hint; a pack counts as the node's start
finds it: the epoch's `data` log), as a datadir bootstrapped with `db load-state` does (it holds
consensus only from the restored epoch on) and one that lost a past pack does: the rebuild
re-executes every epoch from 0 from the node's own packs, and the node fetches only the packs of
the epochs after the one it resumes from, so every start would stop at the gap. A pack missing
after that epoch (a catch-up stopped while several pack imports ran) does not refuse: the next start
fetches it from peers. Such a node puts back each missing past `epoch-N/` from a backup taken
after that epoch closed (a sealed epoch's pack never changes; check the copy with `db validate`
first), or rebuilds as a new one, with `consensus-db/` moved aside first. A validator whose whole `consensus-db/` is
restored from a backup, or moved aside to rebuild as a new one, stays stopped until the network has
closed the last epoch it took part in: the votes and proposals it made since the backup (or all of
them) leave with the `consensus-db/` it replaces ([Consensus database
backups](../../docs/src/getting-started/validator-operations.md#consensus-database-backups)).
`--for-swap` skips this refusal for the side-observer swap, which copies a synced observer's
execution database in and keeps `consensus-db/`. Both modes refuse a datadir an
unfinished `db load-state` left (its `load-state-in-progress` marker), with the node's message:
rerun `db load-state` with the same bundle instead. While a reset is unfinished (an `execution-reset-*.partial`
directory holding an entry), the node, `db load-state`, `db stats`, `db check` and `db
migrate-execution` refuse the datadir, and running the reset again finishes it. An empty one (left
when the entries are moved back to undo an unfinished reset) blocks nothing. The layouts, the
upgrade from `v0.17.0-adiri`, the side-observer swap and the rollback of a reset are in the tn-reth
README's "Storage layouts" and "Upgrading a testnet node" sections; rolling a datadir back to an
earlier release is not supported once this release has started on it.

## RPC configuration

Enable the HTTP and WebSocket RPC servers with `--http` and `--ws`. By default, both bind to `127.0.0.1`.

### RPC flags

| Flag                                     | Default               | Description                                                     |
| ---------------------------------------- | --------------------- | --------------------------------------------------------------- |
| `--http`                                 | disabled              | Enable the HTTP-RPC server                                      |
| `--http.addr`                            | `127.0.0.1`           | HTTP listen address                                             |
| `--http.port`                            | `8545`                | HTTP listen port                                                |
| `--http.api`                             | `eth,net,web3,rpc,tn` | RPC namespaces to serve over HTTP (see below)                   |
| `--http.corsdomain`                      | none                  | Allowed CORS origins                                            |
| `--ws`                                   | disabled              | Enable the WebSocket-RPC server                                 |
| `--ws.addr`                              | `127.0.0.1`           | WebSocket listen address                                        |
| `--ws.port`                              | `8546`                | WebSocket listen port                                           |
| `--ws.api`                               | `eth,net,web3,rpc,tn` | RPC namespaces to serve over WebSocket (see below)              |
| `--ws.origins`                           | any origin            | Allowed WebSocket origins                                       |
| `--ipcdisable`                           | `false`               | Disable the IPC-RPC server                                      |
| `--ipcpath`                              | `/tmp/tn.ipc`         | IPC socket path                                                 |
| `--rpc.jwtsecret`                        | none                  | Hex-encoded JWT secret for RPC auth                             |
| `--rpc.max-request-size`                 | `15` (MB)             | Max request payload size                                        |
| `--rpc.max-response-size`                | `160` (MB)            | Max response payload size                                       |
| `--rpc.max-subscriptions-per-connection` | `128`                 | Max subscriptions per WebSocket or IPC connection               |
| `--rpc.max-connections`                  | `500`                 | Max concurrent RPC connections                                  |
| `--rpc.max-tracing-requests`             | CPU-dependent         | Max concurrent tracing requests (`debug`, `trace`)              |
| `--rpc.proof-permits`                    | `25`                  | Max concurrent `eth_getProof`, `eth_simulateV1`, `eth_callMany` and `eth_callBundle` requests per worker |
| `--rpc.max-trace-filter-blocks`          | `100`                 | Max block range of one `trace_filter` request                   |
| `--rpc.max-blocks-per-filter`            | `100000`              | Max block range for `eth_getLogs` and filters (0 = no limit)    |
| `--rpc.max-logs-per-response`            | `20000`               | Max logs in one `eth_getLogs` or filter response (0 = no limit) |
| `--rpc.gascap`                           | `50000000`            | Max gas for `eth_call` and the call-tracing methods             |
| `--rpc.txfeecap`                         | `0` (no cap)          | Max transaction fee via RPC (0 = no cap)                        |
| `--forward-txs`                          | none                  | Forward `eth_sendRawTransaction` and `eth_sendRawTransactionSync` to an ordered failover list of validator RPC targets instead of the local pool. Env: `TN_FORWARD_TXS`. See [Public RPC nodes](../../docs/src/getting-started/public-rpc-nodes.md) |
| `--sanitize-txs`                         | `false`               | Decode each transaction, recover its signer, and check the transaction type and chain id before forwarding (requires `--forward-txs`). See [Public RPC nodes](../../docs/src/getting-started/public-rpc-nodes.md#sanitizing-submissions) |
| `--forward-txs-mirror`                   | `false`               | After a target accepts a forwarded transaction, also insert it into this node's pool, so `eth_getTransactionByHash` and the `pending` nonce see it before it executes; the copy is never batched or forwarded again (requires `--forward-txs`). See [Public RPC nodes](../../docs/src/getting-started/public-rpc-nodes.md#pool-mirror) |

### available RPC namespaces

`eth`, `net`, `web3`, `rpc`, `tn`, `debug`, `trace`

With no `--http.api` flag, or with `--http.api all` (likewise `--ws.api`), a transport serves
`eth`, `net`, `web3`, `rpc` and `tn`. An explicit list is served exactly as written, so
`--http.api eth,net,web3` serves no `tn_*` methods; name `tn` to keep them. `none` serves
nothing.

The `debug` and `trace` namespaces are expensive to serve on an archive node and are never part
of the default set or of `all`: name them explicitly (for example
`--http.api eth,net,web3,rpc,tn,debug,trace`) to enable them, which logs a warning at startup. A
selection whose first entry is `all` (for example `all,debug`) parses as plain `all` and the rest
of the list is ignored, so list every namespace by name instead. Names are case-sensitive.

The IPC endpoint (`--ipcpath`, enabled unless `--ipcdisable`) serves the default set.

The `admin` and `txpool` modules, and any other name not listed above, are dropped from a
selection with a warning.

See [Enabling Namespaces](../../docs/src/rpc-methods/enabling-namespaces.md) for the cost of each
namespace, the limits, and how to check what a node serves.

### Transaction pool

| Flag                         | Default | Description                                                                                |
| ---------------------------- | ------- | ------------------------------------------------------------------------------------------ |
| `--txpool.max-account-slots` | `256`   | Max pending transactions per sender. Telcoin Network raises Reth's default of 16 to 256; any explicit value is honored, including 16 |
| `--txpool.minimal-protocol-fee` | `10000000000` | Lowest fee cap, in wei, of a transaction the pool admits. Telcoin Network raises Reth's default of 7 wei to the protocol's minimum base fee: 10 gwei, or 7 wei in an `adiri` build. Any explicit value is honored with no clamp; a value below the minimum base fee admits transactions that a worker on the EIP-1559 fee strategy never includes |

`tn node --help` lists every Reth transaction-pool flag, but each of these parses and has no effect:

| Flags | Why they do nothing |
| ----- | ------------------- |
| `--txpool.blobpool-max-count`, `--txpool.blobpool-max-size`, `--txpool.blob-cache-size`, `--txpool.max-cached-entries`, `--blobpool.pricebump`, `--txpool.disable-blobs-support` | The pool rejects blob (EIP-4844) transactions, so blob support is always off. As in Reth, `--txpool.disable-blobs-support` cannot be passed with the first three or with `--blobpool.pricebump` |
| `--txpool.transactions-backup` (alias `--txpool.journal`), `--txpool.disable-transactions-backup` (alias `--txpool.disable-journal`) | The pool is held in memory only; nothing is saved or restored across a restart (#415). The two flags cannot be passed together |
| `--txpool.no-local-transactions-propagation` | No transaction enters the pool with local origin, and the node does not gossip transactions over devp2p |

## Networking

### P2P transport

All peer-to-peer communication uses QUIC (v1) over UDP, managed by libp2p. Each node runs two QUIC endpoints:

| Endpoint | Conventional port | Purpose                                |
| -------- | ----------------- | -------------------------------------- |
| Primary  | UDP 49590         | Consensus headers, certificates, votes |
| Worker   | UDP 49594         | Transaction batches                    |

The node has no default for these ports. It takes them from the addresses recorded in `node-info.yaml` at key generation (see [External address configuration](#external-address-configuration)), or from `PRIMARY_LISTENER_MULTIADDR` and `WORKER_LISTENER_MULTIADDR` (worker 0) when set. Validators use the ports above by convention; other free UDP ports work if peers can reach them.

### External address configuration

On a public-facing machine, set the external addresses during key generation so other validators can reach your node:

```bash
telcoin-network keytool generate validator \
    --datadir /var/lib/telcoin \
    --address 0xYOUR_ADDRESS \
    --external-primary-addr /ip4/YOUR_PUBLIC_IP/udp/49590/quic-v1 \
    --external-worker-addrs /ip4/YOUR_PUBLIC_IP/udp/49594/quic-v1
```

If not set, addresses default to `127.0.0.1` with a random port (only useful for local testing).

### Peer discovery

Nodes discover each other through Kademlia DHT (libp2p). Bootstrap peers are selected once at startup: the list built into the binary for `--chain`, or else the genesis committee file's, unless `bootstrap_peers` in `network-config` or `--bootstrap-peers` replaces it. Key parameters:

- K-bucket size: 20
- Record TTL: 48 hours
- Publication interval: 12 hours
- Query timeout: 60 seconds

### QUIC transport settings

| Parameter              | Value      |
| ---------------------- | ---------- |
| Handshake timeout      | 65 seconds |
| Max idle timeout       | 30 seconds |
| Keep-alive interval    | 5 seconds  |
| Max concurrent streams | 10,000     |
| Max stream data        | 50 MiB     |
| Max connection data    | 100 MiB    |

### Firewall requirements

Inbound (must be open; the P2P rows use the conventional ports, so substitute the ports in your `node-info.yaml` if you chose others):

| Port  | Protocol | Service                                                       |
| ----- | -------- | ------------------------------------------------------------- |
| 49590 | UDP      | Primary consensus P2P                                         |
| 49594 | UDP      | Worker consensus P2P                                          |
| 8545  | TCP      | HTTP RPC (if enabled; restrict to trusted sources)            |
| 8546  | TCP      | WebSocket RPC (if enabled; restrict to trusted sources)       |
| 9101  | TCP      | Prometheus metrics (if enabled; bind loopback or a private interface, see [Private observability listeners](../../docs/src/getting-started/observability-listeners.md)) |
| 8080  | TCP      | Health check (if enabled; bind loopback or a private interface)   |

Outbound: Unrestricted UDP for QUIC connections to peers.

These are application port requirements, not a complete production perimeter. The node does not configure host firewall rules. See [Validator production operations](../../docs/src/getting-started/validator-operations.md#firewall-configuration) for the recommended validator, sentry, observer, and management separation. Never create firewall rules from DHT or peer exchange data.

## Consensus parameters

The `parameters.yaml` file controls consensus timing and behavior. The node reads it at startup and refuses to start when the file is missing or fails to parse, or when a value fails one of the [checks that stop the node](#checks-that-stop-the-node). Duration values accept human-readable strings (e.g. `3s`, `500ms`).

| Field                                   | Default  | Description                                         |
| --------------------------------------- | -------- | --------------------------------------------------- |
| `header_num_of_batches_threshold`       | `5`      | Batch digests needed before proposing a header      |
| `max_header_num_of_batches`             | `10`     | Maximum batch digests per header                    |
| `max_header_delay`                      | `2500ms` | Maximum wait time between header proposals          |
| `min_header_delay`                      | `1000ms` | Minimum wait time; allows early header proposal     |
| `vote_timeout`                          | `5s`     | Voter-side limit per vote request; at least `max_header_delay` + [`max_header_time_drift_tolerance`](#max_header_time_drift_tolerance-network-config) (rounded up to whole seconds pre-fork) and below 9 s: the 10 s libp2p request timeout less the voter's 1 s execution wait |
| `gc_depth`                              | `50`     | Consensus rounds retained before garbage collection |
| `sync_retry_delay`                      | `5s`     | Delay before retrying sync requests                 |
| `sync_retry_nodes`                      | `3`      | Number of random committee nodes to query on retry  |
| `max_batch_delay`                       | `1s`     | Worker timeout before sealing a batch               |
| `max_concurrent_requests`               | `500000` | Max concurrent requests from untrusted entities     |
| `batch_vote_timeout`                    | `10s`    | Timeout for batch voting requests                   |
| `basefee_address`                       | required | Base-fee recipient; must match every peer           |
| `parallel_fetch_request_delay_interval` | `5s`     | Delay between parallel certificate fetch requests   |
| `allow_private_forward_targets`         | `false`  | Let observer forwarding dial non-public RPC hosts   |

### `allow_private_forward_targets`

An observer forwards each transaction it accepts to the JSON-RPC endpoint the owning validator advertised on its node record, so the dial target is chosen by a committee member rather than by this node. Left at the default `false`, an advertised endpoint on a loopback, private (RFC 1918), link-local, unique-local, shared-address-space or unspecified address is refused and logged once at `warn` with the advertising validator's BLS key, so a committee member cannot direct this node's outbound HTTP at hosts inside its own perimeter.

The check reads the host as written and never resolves DNS. It refuses IP literals in every spelling (dotted-quad, decimal, octal, hex, IPv4-mapped and NAT64/6to4 IPv6) and the names reserved to resolve locally (`localhost`, `*.localhost`, `*.local`), but a hostname that merely resolves to a private address is still dialed. Treat this as a guard against an advertised internal address, not as complete egress filtering. Operators who need the stronger property should restrict outbound traffic from observer nodes at the network layer.

Set it to `true` only when every committee member is under the same operator as this node - single-host and docker-compose deployments, where validators legitimately advertise a loopback or private address (the compose testnet's validators advertise their gateways' `10.10.0.4N` addresses). On a public network it re-enables dialing arbitrary internal addresses.

`basefee_address` is the one field here without a default. It is consensus-critical: the
EVM credits this account on every transaction, so its balance enters the state root and every node
on the network must hold the same value. A parameters file that omits the key fails to parse, so
the node refuses to start rather than falling back in silence. The `genesis` commands write the
key for you, and the `mainnet` and `adiri` chain presets carry their own value.

Example, the testnet preset (`chain-configs/testnet/parameters.yaml`). It leaves `vote_timeout` at the 5 s default:

```yaml
---
header_num_of_batches_threshold: 5
max_header_num_of_batches: 10
max_header_delay: 3s
min_header_delay: 1s
gc_depth: 50
sync_retry_delay: 5s
sync_retry_nodes: 3
max_batch_delay: 1s
max_concurrent_requests: 500000
batch_vote_timeout:
  secs: 10
  nanos: 0
basefee_address: "0x00000000000000000000000000000000000007a0"
parallel_fetch_request_delay_interval:
  secs: 5
  nanos: 0
```

### Checks that stop the node

Beyond parsing `parameters.yaml`, the node checks the values below each time it sets up consensus for an epoch: as it starts, at every epoch boundary, and when it re-enters the current epoch after its role changes.
The `vote_timeout` checks are the exception: they bound the node's own votes, so they run only for an epoch the node can still vote in.
An epoch that its committee has already closed, shown by a stored epoch record carrying that committee's certificate, is replayed without them; a node catching up from genesis or from an old snapshot passes through such epochs.
Validators and observers run the same checks.
When one fails, the node logs `epoch returned error` and then `Error running node:` with a message that names the field, and exits.
Fix the file and restart.

The node reads `parameters.yaml` and `network-config` only at startup, so a bad value stops the node while it starts, as it enters its first epoch.
A node that is catching up skips the `vote_timeout` checks for every epoch whose certified record it holds; records sync ahead of execution, so a bad `vote_timeout` normally stops it at the first epoch it can still vote in.
The only input to these checks that changes between epochs is whether the sub-second timestamp fork is active, and that only loosens the `vote_timeout` bound, so a value that passes them for one epoch passes them at every later epoch boundary.

| Requirement                                                              | Why                                                                                                                                                                                                  |
| ------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `gc_depth` above 10                                                      | The node's activity window is `gc_depth` minus 10 rounds; at 10 or less the window is empty and the node cannot stay active                                                                         |
| `gc_depth` at most 50                                                    | The consensus-pack reader is sized for this bound, so a deeper setting could commit output that no node can reconstruct later                                                                        |
| `max_header_num_of_batches` from 1 to 10                                 | At 0 the proposer puts no batches in a header and drains no transactions; above 10, as with `gc_depth`, output could exceed what the reader reconstructs                                              |
| `header_num_of_batches_threshold` from 1 to `max_header_num_of_batches`  | At 0 the proposer seals empty headers; above the maximum the two limits contradict each other                                                                                                        |
| `min_header_delay` at most `max_header_delay`                            | The minimum is an early-proposal point inside the maximum's window; inverted, the maximum always expires first and the minimum never takes effect                                                   |
| `vote_timeout` at least `max_header_delay` plus the voter's longest drift wait | A vote request must stay open for a full header cadence plus the time the voter may spend waiting out a future-dated header. The drift wait is `max_header_time_drift_tolerance` once the sub-second timestamp fork is active for the epoch, and the tolerance rounded up to whole seconds before it (1 s for the 250 ms default) |
| `vote_timeout` below 9 s                                                 | The libp2p request timeout is 10 s and covers the whole exchange; at or above it the transport cancels a slow vote before `vote_timeout` fires. The voter waits up to 1 s for execution before it takes the author lock and starts `vote_timeout`, so that wait plus `vote_timeout` must stay below 10 s |

With `--chain adiri` or `--chain mainnet`, the node takes these parameters from the preset built into the binary and does not read the datadir's `parameters.yaml`, so the drift tolerance in `network-config` is the only value in these checks an operator sets.
Neither preset sets `vote_timeout`, so it is 5 s.
The testnet preset's `max_header_delay` is 3 s, which leaves room for a tolerance of up to 2 s; the mainnet preset's is 1 s, which leaves room for up to 4 s.
The default `250ms` and a legacy `1` pass with both.

One condition only logs a warning: `max_header_delay` below 1 s while the sub-second timestamp fork is not active for the epoch.
Header timestamps are then still whole seconds, so rounds can stall at second boundaries.

A `network-config` that fails to parse, including a `max_header_time_drift_tolerance` in a form the node does not accept, stops the node earlier in startup, when it reads that file.

### `max_header_time_drift_tolerance` (network-config)

How far a header's creation time may run ahead of this node's clock before the node stops waiting it out.
It is not in `parameters.yaml`.
It lives in the network config, the file `network-config` in the data directory (YAML, no file extension), under `sync_config`:

```yaml
sync_config:
  max_header_time_drift_tolerance: 250ms
```

The default is `250ms`.
Write the value as a humantime string such as `250ms`, `1s` or `1s 500ms`.
A bare whole number is read as seconds (`1` is one second); that is the format older binaries wrote, and the node logs a warning each time it reads one.
Anything else fails to parse and the node does not start: a negative number, a fraction such as `1.5`, text humantime cannot read, or the `secs:` / `nanos:` form other durations in the file use.
The node also logs a warning at startup when the value is above 1 s, because a vote can wait that long.

When a validator gets a vote request, it measures how far the header's creation time is ahead of its own clock:

- Within the tolerance, it waits out the difference, then decides whether to vote.
- Beyond the tolerance but within the tolerance plus `vote_timeout` (5.25 s at the defaults), it does not vote yet. It answers with a retryable response, the proposer is not penalized, and the proposer retries the request; by then the difference may be back within the tolerance. The validator counts these deferrals in `tn_primary_votes_deferred_future_header_total` and logs a warning once per proposer and round.
- Further ahead, it rejects the header and gives the proposer a severe peer penalty.

Before the sub-second timestamp fork is active for an epoch, header timestamps are whole seconds and the first check compares whole seconds against the tolerance rounded up.
The 250 ms default then waits out a difference of up to 1 s, the same as `1`; the rejection point is still the tolerance plus `vote_timeout`, measured in milliseconds.

The tolerance is local.
Validators with different values agree on every block; the value only changes when this validator votes and when it penalizes a proposer.
`vote_timeout` has to cover `max_header_delay` plus the longest of these waits, or the node stops (see [Checks that stop the node](#checks-that-stop-the-node)).

#### Datadirs from older binaries keep one second

The node writes `network-config` only when the file is missing, and never rewrites an existing one.
A datadir first started by a binary from before sub-second timestamps, such as `v0.15.0-adiri`, holds the whole number that binary wrote, `max_header_time_drift_tolerance: 1`, and a newer binary keeps reading it as one second.
The 250 ms default reaches only datadirs a newer binary creates.

To see the value:

```bash
grep -n max_header_time_drift_tolerance <datadir>/network-config
```

To use the default, delete that line: a missing key takes the default.
To choose a value, write it as a humantime string, for example `max_header_time_drift_tolerance: 250ms`.
The node reads the file once, at startup, so restart it after an edit.

#### Rolling back to an older binary

A node that has started a tndb release (the consensus DB under `consensus-db/tndb`) cannot roll back to an MDBX release such as `v0.15.0-adiri`: the move from MDBX is one-way and one-time, and the older binary would start with no record of this validator's votes and proposals. See [Upgrade and rollback](../../docs/src/getting-started/validator-operations.md#release-and-network-update-process). The rest of this section applies to a node that has not yet started a tndb release.

Binaries from before sub-second timestamps, such as `v0.15.0-adiri`, read this field as a whole number of seconds and reject a string.
A `network-config` holding a humantime value (every datadir a newer binary created, and any file edited to a value such as `250ms`) fails to parse on an older binary, and that binary does not start.
Before rolling back, do one of these:

- Set the line to a whole number of seconds, for example `max_header_time_drift_tolerance: 1`.
- Delete the line. Each binary then runs its own default: one second on the older binary, 250 ms on a newer one. The file then works with both binaries.
- Remove the file. The older binary writes a new one with its defaults, which also resets every other network setting in it.

## Monitoring

### Prometheus metrics

Enable with `--metrics <ADDR:PORT>`:

```bash
telcoin-network node --metrics 127.0.0.1:9101
```

The endpoint serves the Prometheus text format (`Content-Type: text/plain; version=0.0.4`)
and exposes two namespaces:

- `tn_*` — telcoin-network instrumentation: consensus (`tn_primary_*`), batches
  (`tn_worker_*`, `tn_batch_builder_*`), execution (`tn_engine_*`, `tn_executor_*`),
  networking (`tn_network_*`, labeled `network={primary,worker}`), epoch lifecycle
  (`tn_epoch_*`), and node health (`tn_node_*`, including `tn_node_mode` and
  `tn_node_consensus_sync_distance`).
- `reth_*` — reth's built-in instrumentation (database, transaction pool, provider) plus
  process metrics (`reth_process_*`), named identically to a stock reth node so upstream
  dashboards work unchanged.

A Grafana dashboard covering both namespaces ships at
`etc/grafana/telcoin-node-metrics.json`.

If the address cannot be bound, node startup fails — the flag is an explicit request for
the endpoint, not best-effort.

Warning: the endpoint answers any connection without limits or authentication. Bind to
loopback and relay with a local collector (Prometheus, Grafana Alloy), or place the port
behind a firewall.

### OpenTelemetry tracing

Send traces to an OpenTelemetry collector (Jaeger, Grafana Tempo, etc.):

```bash
telcoin-network node \
    --tracing-url http://192.168.1.2:4317 \
    --node-name my-validator-01
```

Traces are exported every 30 seconds. Only spans with targets prefixed `telcoin` are included. The `--node-name` value becomes the OpenTelemetry service name.

### Health check endpoint

Enable a TCP health check for load balancers and monitoring:

```bash
telcoin-network node --healthcheck 127.0.0.1:8080
```

A bare port binds `127.0.0.1`; a socket address binds that interface; `0.0.0.0:<port>` must be written out to listen on every interface. Startup logs `operator listener bound` with the address and its reach. The endpoint serves three HTTP routes before closing each connection:

| Request path | Response | Meaning |
| --- | --- | --- |
| `/health/network` | Versioned JSON, `503` while not-ready and `200` when reachable | The primary and every configured worker swarm must each have an established peer. Reports aggregate reachability, configured worker ids, per-swarm probe status and established-peer counts. |
| `/health/workers` | Versioned JSON, always `200` | Worker 0's RPC transaction acceptance. Gateways read `accepting_transactions` to decide whether to forward transactions. |
| Other paths, including `/` | `200 OK` with body `OK` | Process liveness. |

Network reachability is sampled every five seconds with bounded probes and served from a cache; it can recover after peers become reachable without restarting the node.
It does not certify consensus or synchronization readiness, and is separate from transaction acceptance.

The endpoint serves up to 64 connections at a time, and a client that sends no request holds its connection for at most 2 s, so idle clients do not hold up a probe.

Warning: This endpoint has no authentication or rate limiting and exposes established-peer counts. Keep the bind private (loopback or an operator-selected interface); a firewall is defense in depth.

Migration from the port-only flag:

| Before | After |
| --- | --- |
| `--healthcheck 8080` or `HEALTHCHECK_TCP_PORT=8080` bound `0.0.0.0:8080` | Still accepted; binds `127.0.0.1:8080` |
| Probes from another host or the kubelet reached the wildcard bind | Refused; write `--healthcheck 0.0.0.0:8080` or the node's private address |

See [Private observability listeners](../../docs/src/getting-started/observability-listeners.md) for the full migration table and deployment examples.

### Log verbosity

| Flag     | Level |
| -------- | ----- |
| `-vvv`   | INFO  |
| `-vvvv`  | DEBUG |
| `-vvvvv` | TRACE |

Use `RUST_LOG` for fine-grained control:

```bash
RUST_LOG=info,consensus=debug,engine::evm=trace telcoin-network node ...
```

`engine=debug` logs execution as hashes, numbers and counts.
The `ConsensusOutput` and `ExecutedBlock` struct dumps are at trace under the target `engine::dump`, and the per-transaction EVM lines at trace under `engine::evm`, so name the target you need, as the example does.

## Multi-instance setup

The `--instance` flag adjusts port numbers so multiple nodes can run on the same machine without conflicts. Instance numbers range from 1 to 200; the CLI rejects 0 before the node starts (earlier releases accepted 0 and derived conflicting ports from it). This configuration is only recommended for spawning local networks and should not be used in production environments.

Note: `--instance` does NOT offset `--metrics` (or `--healthcheck`) — pass a distinct
address per instance, as in the example below.

### Port offset formula

| Port          | Formula              | Instance 1      | Instance 2      | Instance 3      |
| ------------- | -------------------- | --------------- | --------------- | --------------- |
| HTTP RPC      | `8545 - N + 1`       | 8545            | 8544            | 8543            |
| WebSocket RPC | `8546 + (N * 2 - 2)` | 8546            | 8548            | 8550            |
| IPC path      | `/tmp/tn.ipc-{N}`    | `/tmp/tn.ipc-1` | `/tmp/tn.ipc-2` | `/tmp/tn.ipc-3` |

Example starting four validators on one machine:

```bash
for i in 1 2 3 4; do
    telcoin-network node \
        --datadir ./validators/validator-$i \
        --instance $i \
        --metrics "127.0.0.1:910$i" \
        --http \
        -vvv &
done
```

## Docker deployment

### Building the image

From the repo root:

```bash
docker build -f etc/Dockerfile -t telcoin-network:latest .
```

The build uses a two-stage Dockerfile:

1. Builder (rust:1.94-slim-bookworm): compiles the binary with `--release`
2. Production (debian:bookworm-slim): minimal image with the binary at `/usr/local/bin/telcoin`

The production image runs as a non-root user (UID 1101). The binary is installed as `/usr/local/bin/telcoin` (renamed from `telcoin-network`). The default entrypoint is `telcoin node`.

### Docker Compose

The repository includes a compose file at `etc/compose.yaml` that runs a 4-validator local network in the mainnet topology, on a bridge network (`10.10.0.0/16`).
One-shot services generate each node's keys and the genesis; then the four validators and an observer start, each validator behind its own `worker-gateway`, and a `node-record-api` serves the validators' node records.

Environment variables the compose services read (the setup services run `etc/setup_validator.sh`, the genesis service `etc/genesis.sh`):

| Variable                     | Example                             | Purpose                                                                         |
| ---------------------------- | ----------------------------------- | ------------------------------------------------------------------------------- |
| `NODE_TYPE`                  | `observer`                          | `validator` (the default) or `observer`, passed to `keytool generate`           |
| `PRIMARY_LISTENER_MULTIADDR` | `/ip4/10.10.0.21/udp/49590/quic-v1` | QUIC endpoint for primary network                                               |
| `WORKER_LISTENER_MULTIADDR`  | `/ip4/10.10.0.21/udp/49595/quic-v1` | QUIC endpoint for worker network                                                |
| `EXECUTION_ADDRESS`          | `0x1111...`                         | Fee recipient                                                                   |
| `RPC_HTTP`                   | `http://10.10.0.41:8545/`           | RPC URL the node advertises (`keytool generate --rpc-http`), with new keys only |
| `TN_BLS_PASSPHRASE`          | (secret)                            | BLS key passphrase                                                              |
| `TN_DEV_FUNDED_ACCOUNT`      | `0x...`                             | Account the genesis funds, with a new genesis only                              |
| `RUST_LOG`                   | `info`                              | Log level                                                                       |

Running, from the repository root:

```bash
make up     # start; a second run keeps the existing genesis and chain
make down   # remove the containers and their volumes
```

Clients reach the validators through the gateways on host ports 8545-8542: a gateway sends transaction submissions to its validator and every other call to the observer.
Each validator's own RPC is a debug port on host loopback (`127.0.0.1:18545` to `127.0.0.1:18542`), and the observer's RPC is on `127.0.0.1:8541`.
Each validator advertises its gateway's bridge address (`RPC_HTTP`), and `genesis.sh` sets `allow_private_forward_targets: true` in the observer's own `parameters.yaml`, so a transaction sent to the observer is forwarded through a gateway.
That setting is for this local bridge network only: never copy it into a real node's `parameters.yaml` (see [`allow_private_forward_targets`](#allow_private_forward_targets)).

Health and metrics bind each container's compose-network address (`10.10.0.x:8080` on the nodes, `10.10.0.x:9101` on every node, gateway and `node-record-api`) and are not published to the host.
The compose `observability` profile scrapes them; see [Private observability listeners](../../docs/src/getting-started/observability-listeners.md).
`etc/README.md` lists every endpoint, the routing a client sees through a gateway, and how to check the gateway path.

## Staking registration

After key generation, export the staking arguments needed to call `ConsensusRegistry.stake()` on-chain.

```bash
telcoin-network --bls-passphrase-source no-passphrase keytool export-staking-args \
    --node-info /var/lib/telcoin/node-info.yaml
```

This command reads only public data from `node-info.yaml` and never reads the BLS private key or the data directory. The binary still resolves a passphrase source before every keytool command except `set-rpc`, and with the default `env` source and no `TN_BLS_PASSPHRASE` it exits with "passphrase is required", so pass `--bls-passphrase-source no-passphrase` as above.

### Output formats

Default (human-readable):

Prints the two arguments with byte lengths and `0x`-prefixed hex values.

JSON (`--json`):

```json
{
	"blsPubkey": "0x...",
	"signature": "0x..."
}
```

Raw calldata (`--calldata`):

Single `0x`-prefixed hex string containing ABI-encoded calldata ready to submit as transaction data to `ConsensusRegistry.stake()`.

`keytool` writes log lines to stdout, so a script that captures the `--json` or `--calldata` output must add the global `-q` flag, or the capture also holds a log line:

```bash
CALLDATA=$(telcoin-network -q --bls-passphrase-source no-passphrase \
    keytool export-staking-args --node-info /var/lib/telcoin/node-info.yaml --calldata)
```

### Contract function signature

```solidity
function stake(
    bytes calldata blsPubkey,
    ProofOfPossession calldata proofOfPossession
) external payable

struct ProofOfPossession {
    bytes signature; // 48 bytes (compressed G1)
}
```

The compressed BLS public key is 96 bytes and the proof-of-possession signature is 48 bytes. The proof of possession binds the BLS key to the validator's execution address; the native precompile verifies the signature directly against the compressed `blsPubkey`.

The transaction value must equal the `stakeAmount` of the current epoch's stake version: read the version with `getCurrentStakeVersion()`, then the config with `stakeConfig(uint8)`. See [How to Stake](../../docs/src/staking/how-to-stake.md) for the full sequence.

## Observer mode

With a key outside the current committee, a node follows consensus and executes blocks without
participating in voting or block production. Role is derived from committee membership:

```bash
telcoin-network node \
    --datadir /var/lib/telcoin \
    --http
```

### Differences from a validator

| Capability                  | Validator | Observer |
| --------------------------- | --------- | -------- |
| Receive and validate blocks | Yes       | Yes      |
| Execute EVM transactions    | Yes       | Yes      |
| Serve RPC requests          | Yes       | Yes      |
| Propose consensus headers   | Yes       | No       |
| Vote on certificates        | Yes       | No       |
| Produce transaction batches | Yes       | No       |
| Committee membership        | Yes       | No       |

Observers still require key generation (`keytool generate observer`) and the genesis files. They need the same genesis config and parameters as validators.

An observer generates its own network identity keys for P2P connectivity. If its key joins the
committee, the node takes the validator role and participates once caught up. To take a validator
out of consensus, exit it on chain.

## Security considerations

### BLS key protection

- Use a strong passphrase. The default mode (`--bls-passphrase-source env`) reads from `TN_BLS_PASSPHRASE` and clears it from the process environment immediately after reading, before any threads start.
- Encryption details are described in [BLS passphrase handling](#bls-passphrase-handling).
- Set restrictive file permissions on the key directory:

```bash
umask 0077
telcoin-network keytool generate validator ...
# Or after the fact:
chmod 700 /var/lib/telcoin/node-keys
chmod 600 /var/lib/telcoin/node-keys/*
```

### Passphrase management

- systemd: Use `--bls-passphrase-source credential` with `LoadCredentialEncrypted=` (see [Running under systemd](#running-under-systemd)).
- Production: Use `--bls-passphrase-source env` with a secrets manager that injects `TN_BLS_PASSPHRASE` into the process environment.
- Interactive: Use `--bls-passphrase-source ask` for manual startup (requires a foreground TTY).
- CI/automated: Use `--bls-passphrase-source stdin` to pipe the passphrase from a secure source.
- Never use `--bls-passphrase-source no-passphrase` outside of testing.

### Network security

- RPC endpoints: Bind to `127.0.0.1` (the default) unless you need external access. If exposing RPC, use a reverse proxy with authentication and rate limiting. The endpoint a validator advertises is the exception: observers call it without credentials, so serve it over HTTPS with rate limiting only (see [Advertising a JSON-RPC endpoint](#advertising-a-json-rpc-endpoint)).
- Health check: Bind `--healthcheck` to loopback or a private interface (`--healthcheck 127.0.0.1:8080`); the endpoint has no rate limiting (see [Health check endpoint](#health-check-endpoint)).
- Metrics: Bind `--metrics` to loopback or a private interface and restrict it to your monitoring infrastructure. Never publish port 9101 on a public interface.
- P2P ports: the primary and worker UDP ports from `node-info.yaml` (49590 and 49594 by convention) must be reachable by other validators. All other ports should be firewalled.

### Proof of possession

The proof of possession (PoP) cryptographically binds a validator's BLS public key to their execution address. This prevents a malicious actor from registering someone else's BLS key with their own address. The PoP is verified during genesis and on-chain during staking registration.
