# Networks and RPC Endpoints

> [!NOTE]
> The public RPC URLs listed below are rate limited and do not support WebSocket connections: a WebSocket upgrade to these URLs gets HTTP 405. If such functionality is required, please reach out to the team.

## Adiri Testnet

<table><thead><tr><th width="220">Parameter</th><th>Value</th></tr></thead><tbody><tr><td>Network Name</td><td>Telcoin Network Adiri Testnet</td></tr><tr><td>Chain ID</td><td><code>0x7e1</code> (2017)</td></tr><tr><td>Currency Symbol</td><td>TEL</td></tr><tr><td>Explorers</td><td><a href="https://telscan.io/">https://telscan.io/</a>, <a href="https://www.telscan.xyz/">https://www.telscan.xyz/</a></td></tr><tr><td>Public RPC URL</td><td><a href="https://rpc.adiri.tel">https://rpc.adiri.tel</a></td></tr></tbody></table>

### Unstable Testnet

Adiri Testnet may be reset from time to time to test protocol changes.

### Developer Notes

The public RPC endpoint at https://rpc.adiri.tel uses a load balancer and is primarily useful for single transactions and read queries.

Developers should prefer to connect directly with a node when running scripts or multiple consecutive transactions. Finality happens after a few seconds (up to 10s on the current testnet), and some nodes may not have updated state until then.

Developers should use [Chainlist](https://chainlist.org/?testnets=true&search=adiri) (include testnets and search "adiri") for an up-to-date list of supported RPC nodes for public use. For more developer questions, please email support@telcoin.org.

## Mainnet

| Parameter | Value |
| --- | --- |
| Network name | Telcoin Network |
| Chain ID | `731` (`0x2db`) |
| Currency symbol | TEL |
| Public RPC URL | [rpc.telcoin.network](https://rpc.telcoin.network/) |
| Safe wallet | [safe.telcoin.network](https://safe.telcoin.network/) |
| Block explorer | [telscan.io](https://telscan.io/) |

Use the public RPC URL when adding Telcoin Mainnet to a wallet or configuring a deployment. Confirm that `eth_chainId` returns `0x2db` before deploying a contract or submitting a transaction.
