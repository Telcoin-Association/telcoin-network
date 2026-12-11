# Worker gateway deployment manifests

These are **reference manifests** for running the Telcoin Network worker gateway
on Kubernetes. Treat them as a starting point, not a turnkey deployment: they
encode sane defaults and the gateway's runtime facts, but you must fill in the
placeholders below and adapt them to your cluster before applying.

```
deploy/
  k8s/
    deployment.yaml      # apps/v1 Deployment (hardened pod securityContext, replicas spread over nodes and zones)
    service.yaml         # v1 ClusterIP Services: worker-gateway (rpc 8545), worker-gateway-metrics (metrics 9100)
    servicemonitor.yaml  # monitoring.coreos.com/v1 ServiceMonitor (Prometheus Operator)
    prometheusrule.yaml  # monitoring.coreos.com/v1 PrometheusRule: alerts on worker readiness and failing forwards
    hpa.yaml             # autoscaling/v2 HPA driven by in-flight requests and worker slots in use (2 to 10 replicas)
    pdb.yaml             # policy/v1 PodDisruptionBudget (keeps at most one Ready gateway disrupted at a time; pods already terminating are not counted, so evicted pods can still be draining; not-ready pods are always evictable (AlwaysAllow))
```

The Deployment sets no `spec.replicas`, because the HPA owns the count; set `spec.replicas` if you do not install the HPA.

A Grafana dashboard for the metrics these expose lives at
`../grafana-worker-gateway.json`.

## Placeholders to replace

- **Image ref** (`deployment.yaml`): `telcoin-worker-gateway:<tag>` is a placeholder.
  Replace it with the signed release image pinned by digest: the full content of the release's `IMAGE_DIGEST-worker-gateway`, `ghcr.io/telcoin-association/tn-worker-gateway@sha256:<64 hex>`, taken once `SHA256SUMS-edge` and its signatures have verified, as the "Edge images" and "Check the edge images" steps of [Installing a release](../../../docs/src/getting-started/installing-a-release.md#edge-services-worker-gateway-and-node-record-api) show.
  The digest keeps every replica on the one image the release's signed manifest covers; a tag, `:latest` and `:adiri` above all, can move to another image, so do not deploy one.
  At a new release, run the same steps for its tag, put the new file's content in `image:` and apply the Deployment, which replaces one pod at a time (`maxSurge: 0`, `maxUnavailable: 1`).
  The release images are `linux/amd64` only, so on a cluster with nodes of other architectures add a `nodeSelector` on `kubernetes.io/arch: amd64`.
  For an image you build yourself (see the README's "Deployment" section), push it to your registry and pin it by digest the same way (`<ref>@sha256:<digest>`); `docker buildx imagetools inspect <ref>:<tag>` prints the digest after a push.
- **Upstream worker endpoints** (`deployment.yaml`):
  `WORKER_GATEWAY_UPSTREAM_RPC_URL` and `WORKER_GATEWAY_UPSTREAM_READINESS_URL`
  are placeholders pointing at an in-cluster worker Service DNS name. Replace
  them with your actual worker Service. For anything beyond a single inline
  upstream, drop those two env vars and mount a config file instead: set
  `WORKER_GATEWAY_CONFIG` (equivalently `--config`) to a path backed by a
  ConfigMap volume. The gateway requires at least one upstream and will refuse
  to start without one.
- **Healthcheck port** (`deployment.yaml`): the readiness URL is not on the worker RPC.
  It is the `/health/workers` route of the node's healthcheck listener, which the node opens only when started with `--healthcheck` (`HEALTHCHECK_TCP_PORT`); there is no default.
  A bare port (`--healthcheck 8080`) binds `127.0.0.1` only, so a gateway in another pod never reaches it and never turns ready: give the node an address instead, `--healthcheck 0.0.0.0:<port>` in a pod, whose own address is not known in advance (`etc/compose.yaml` gives each validator its bridge address, `--healthcheck 10.10.0.21:8080`).
  Replace `<HEALTHCHECK_TCP_PORT>` in `http://<node>:<HEALTHCHECK_TCP_PORT>/health/workers` with that port and make sure the node's Service exposes it to the gateway pods.
  Until you do, the URL does not parse and the gateway exits at startup.
  The listener is unauthenticated and serves at most 64 connections at a time, so admit only the gateways to it, with a NetworkPolicy on the node's pods since `0.0.0.0` lets every pod in the cluster reach it.
- **Query upstream** (`deployment.yaml`): `WORKER_GATEWAY_REDIRECT_QUERIES` (equivalently `--redirect-queries`) sends every call except `eth_sendRawTransaction` and `eth_sendRawTransactionSync` to a public JSON-RPC endpoint for the same chain, so the validator's worker receives only submissions (see the README's "Query redirect" section).
  Replace `<PUBLIC_RPC_HOST>` with that endpoint, preferably over `https`; until you do, the URL does not parse and the gateway exits at startup.
  Remove the variable only for a gateway that should send every call to its worker, never in front of a validator.
  With it set, the submission budget (`WORKER_GATEWAY_RATE_LIMIT_SUBMISSIONS`, equivalently `--rate-limit-submissions`) is on by default at the global rate limit's rate and burst (3000/s, burst 6000), so reads that empty the global bucket cannot get every submission refused with `429` (WG-09); the manifest leaves it unset so it follows `WORKER_GATEWAY_RATE_LIMIT_GLOBAL`, and removing the redirect turns it off with it (see the README's "Rate limiting" section).
  With the budget on, the global limit's `429` comes after a request's body is read, so a flood from many clients each within the per-IP limit costs body reads, bounded by the connection caps and the per-IP limit.
- **Client identity** (`deployment.yaml`): the Service is a `ClusterIP`, so clients arrive through a front, and until `WORKER_GATEWAY_TRUSTED_PROXIES` (equivalently `--trusted-proxies`) or PROXY protocol is set the gateway sees the front as every client: all of them share one `--max-connections-per-ip` (32) and `--rate-limit-per-ip` (100/s) budget per front address.
  Behind an ingress controller or another HTTP proxy, replace `<FRONT_CIDRS>` with the narrowest ranges that cover the proxy pods (not the whole pod network), and have the proxy append the address it received the connection from to `X-Forwarded-For` (see the README's "Client identity behind a front" section).
  Behind an L4 load balancer that terminates TCP, enable PROXY protocol v2 on it and replace the variable with `WORKER_GATEWAY_PROXY_PROTOCOL` and `WORKER_GATEWAY_PROXY_PROTOCOL_FROM` (equivalently `--proxy-protocol` and `--proxy-protocol-from`) set to the addresses the balancer connects from.
  Until you do one of these, `<FRONT_CIDRS>` does not parse and the gateway exits at startup.
  Remove the variable without a replacement only behind a front that preserves client addresses, such as a `LoadBalancer` Service with `externalTrafficPolicy: Local`.

## Ports and endpoints

- `rpc` / `8545` -- client JSON-RPC plus the gateway's own `/health` (liveness, always 200), `/ready` (200 when an upstream worker is ready, else 503) and `/ready/any` (200 when the gateway can serve any route, else 503).
  The probes answer here for fronts that can only check the client port; they are exempt from rate limiting but share the client connection cap.
- `probe` / `8546` -- the same three probes on a **separate** listener, enabled by `WORKER_GATEWAY_PROBE_ADDR` (equivalently `--probe-addr <addr>`), which serves nothing else.
  It sits outside the client connection cap and the rate limits, so a connection flood that holds every client slot cannot make the kubelet's probes time out and get a healthy pod restarted; both probes in the Deployment target it.
  It has no connection cap of its own, so keep it reachable from the pod's node only.
  Leaving it out of the Service, as `service.yaml` does, is not enough: any pod in the cluster can still reach it on the pod IP.
  A NetworkPolicy that admits only `8545` and `9100`, like the example below, shuts other pods out (on a network plugin that enforces NetworkPolicy) and still lets the kubelet's probes in, because a pod always accepts connections from its own node.
- `metrics` / `9100` -- Prometheus `/metrics`, enabled by
  `WORKER_GATEWAY_METRICS_ADDR` (equivalently `--metrics <addr>`). This is a
  **separate** listener from the client port, carried by its own
  cluster-internal Service, `worker-gateway-metrics`, not by the client
  Service, `worker-gateway`, which carries only `rpc` (see the security note
  below).

Whatever exposes the `rpc` port must preserve client addresses: the gateway keys `--max-connections-per-ip` and the per-IP rate limit (`--rate-limit-per-ip`) on the resolved client address (the PROXY source or the believed `X-Forwarded-For` entry), so behind an L4 front that neither keeps the source address nor sends a PROXY header (`--proxy-protocol`), both apply to the front's own address and every client shares one budget.
A front listed in `--trusted-proxies` whose `X-Forwarded-For` is believed is not held to the connection cap; its requests are rate-limited per client.

The Deployment sets `WORKER_GATEWAY_SHUTDOWN_DELAY` (equivalently `--shutdown-delay`) to `5s`.
After SIGTERM the gateway keeps accepting and serving for those 5s while `/ready` and `/ready/any` answer `503` with `"ready": false` and `"draining": true`, on the client port and on the probe port alike; then both listeners close and the gateway drains in-flight requests.
The 5s covers the endpoint controller dropping the terminating pod from the Service, which happens when the pod is deleted whatever the readiness probe says, and that change reaching kube-proxy and any load balancer fed from the endpoints.
An external load balancer or DNS health check that probes `/ready` or `/ready/any` stops routing here within those 5s only if its interval times its unhealthy threshold (plus the record TTL for DNS) fits in them; for a slower front, raise the delay and the grace period below with it.
The container has no `preStop` sleep: a sleep only postpones SIGTERM, and fronts outside Kubernetes never learn from it that the pod is going away.
The Deployment also sets `WORKER_GATEWAY_GRACEFUL_SHUTDOWN_TIMEOUT` (equivalently `--graceful-shutdown-timeout`, default: the whole-request deadline, 45s at the defaults) to `45s`, the gateway's whole-request deadline at the defaults (`--upstream-request-timeout` 35s plus `--header-read-timeout` 10s), so a request whose headers have arrived before the listener closes, such as an `eth_sendRawTransactionSync` waiting for its receipt, can still finish (a connection still sending its headers then can be cut up to `--header-read-timeout` before its own deadline, 2s more with `--proxy-protocol`); the drain ends as soon as the last request does.
The `terminationGracePeriodSeconds: 55` in the Deployment covers the 5s delay plus the 45s drain, the gateway's 1s join margin and its 1s runtime shutdown, 52s in total, so the process has room to drain in-flight proxied requests before the kubelet escalates to SIGKILL.
If you raise the delay, the drain timeout or `--upstream-request-timeout`, raise this and `minReadySeconds` with it: a rollout deletes the next old pod once its replacement has been Ready for `minReadySeconds`, so it must exceed the delay plus the drain plus 2s, or two old pods drain at once and more than `maxReplicas` + 1 gateways hold worker requests, beyond the 11 × 45 sizing of `WORKER_GATEWAY_MAX_UPSTREAM_INFLIGHT` (see the README's "Sizing for N gateways").

## Readiness and reads

`/ready` reports whether the gateway can take submissions: `200` when an upstream worker is ready, else `503`.
`/ready/any` reports whether it can serve any route: `200` when `/ready` would, or when the gateway's probes find the `WORKER_GATEWAY_REDIRECT_QUERIES` endpoint up (one `eth_chainId` call per `--readiness-poll-interval`, which flips its state after the same runs of results as a worker's readiness), else `503`.
Without a query redirect, `/ready/any` is exactly `/ready`.

Every replica polls the same worker, so when the worker is down every replica's `/ready` fails at once.
A `readinessProbe` on `/ready` would then take every replica out of the Service, and reads would stop too, although the query upstream could still serve them; removing the replicas gains submissions nothing, since every replica would answer them with the same `503` / `-32000`.
The Deployment's `readinessProbe` therefore uses `/ready/any`: the replicas stay in the Service while reads can be served, submissions get `503` / `-32000` until the worker is back, and a replica leaves only when neither the worker nor the query upstream answers; the probe allows 5 s per answer and three misses, since `/ready/any` answers from memory and a slow answer means only a runtime starved by a flood that every replica shares.

Because the Deployment's probe keeps a replica Ready while submissions fail, readiness alone will not show that the worker is down; `prometheusrule.yaml` alerts on it (see [Alerts](#alerts-prometheusrule)).

The same choice applies to an external load balancer or DNS health check, which has to check the client port (`8545`), since the probe port is not exposed.
Check `/ready/any` to keep a gateway published while it can serve reads; that suits a validator's gateways, which all share one worker.
Check `/ready` only when a gateway that cannot take submissions should receive no traffic at all, for example when the front can send submissions to another validator's gateways instead.
On the client port the probes share the client connection cap, so a connection flood can still make an external check time out.
With `--proxy-protocol`, a check from an address in `--proxy-protocol-from` (by default `--trusted-proxies`) must open with a PROXY header too (a `LOCAL` one will do), or the gateway closes it, counts it under `tn_worker_gateway_connections_refused_total{reason="proxy_header"}` and logs a warning; a bare TCP connect check that sends nothing is closed without either.

## Memory limit

The gateway buffers each request body whole before it forwards it, and `--max-inflight-request-bytes` (default 512 MiB) bounds the bytes all in-flight requests hold at once; a request that does not fit is refused with `503` / `-32010` instead of being buffered.
A body with a declared length is read into one buffer of exactly that size, so a held body costs about its reservation.
Each open connection also keeps a read buffer of up to `--http1-max-buf-size` (default 64 KiB).
Size the container's memory limit as `--max-inflight-request-bytes` + `--max-connections` × `--http1-max-buf-size` + 64 MiB for the process baseline and response streaming.
With `--redirect-queries`, add up to N × (`--max-request-bytes` + 4 KiB) for submission answers clients have not read yet, N being `--max-inflight-submissions` (256 by default), or `--max-connections` if that is lower or the cap is `0`; a connection holds a body or such an answer, never both, so at the defaults the total stays within the figure below.
At the defaults that is 512 MiB + 500 × 64 KiB + 64 MiB, about 608 MiB, and the Deployment's 1Gi limit leaves about 416 MiB over that.
Set the memory request to cover the same bound (the Deployment requests 768Mi): below it the pod is scheduled as if it needed less than clients can make it hold, and under node memory pressure the kubelet evicts the gateways first.
In a test process that also ran the client and the upstream, 128 parallel 1 MiB bodies against a 64 MiB budget peaked 81 to 83 MiB above the idle process, about 1.3 times the budget, the read buffers of all three sides' connections included.
Each extra connection adds at most `--http1-max-buf-size`.
Raising `--max-request-bytes` does not raise the memory bound, but it makes the budget cheaper to exhaust: a request reserves its declared length (or the whole cap when chunked) from its head and holds it until the request deadline (`--upstream-request-timeout` + `--header-read-timeout`, 45 s by default) even if no body byte arrives.
About `--max-inflight-request-bytes` / `--max-request-bytes` such idle requests (512 at the defaults, 35 at a 15 MiB cap) make every other body-carrying request fail with `-32010`.
On an internet-facing gateway keep that quotient at or above `--max-connections` (the gateway warns at startup otherwise); the per-client connection cap (`--max-connections-per-ip`) bounds how many of them one client can hold, except behind a front listed in `WORKER_GATEWAY_TRUSTED_PROXIES`, whose connections it does not count, so there the front has to bound how long a request may take to arrive (see the README's "Behind a reverse proxy" section).
If the limit has to stay lower, lower the budget (`--max-inflight-request-bytes 268435456`, 256 MiB, needs about 352 MiB); a 256 MiB budget is exhausted by 256 idle requests, so on an internet-facing gateway lower `--max-connections` to 256 with it (about 336 MiB).
The probe port is not counted in the formula: each open probe connection holds up to about 24 KiB of buffers for at most `--header-read-timeout`, and nothing caps how many are open, which is why it must stay unreachable from clients.

## Metrics scraping (ServiceMonitor)

`servicemonitor.yaml` uses `monitoring.coreos.com/v1`, which is provided by the
**Prometheus Operator**. It requires the Operator's CRDs to be installed in the
cluster and a Prometheus instance whose `serviceMonitorSelector` matches these
labels. It selects the `worker-gateway-metrics` Service by its
`app.kubernetes.io/component: metrics` label and scrapes its `metrics` port. If
you scrape Prometheus some other way (static config, annotations, Grafana
Alloy, ...), delete this file and point your scraper at that Service's
`metrics` port / `/metrics` path instead.

## Alerts (PrometheusRule)

`prometheusrule.yaml` uses the same Prometheus Operator CRDs as the ServiceMonitor.
Prometheus loads it only if its `ruleSelector` matches the rule's labels, so add the label your Prometheus selects on (with kube-prometheus-stack, often `release: <helm release>`).
It defines four alerts:

| Alert | Severity | Fires when |
|-------|----------|------------|
| `WorkerGatewayNoReadyUpstream` | critical | Every worker of a replica has been not-ready (`tn_worker_gateway_upstream_ready` is `0` for all of them) for 2 minutes, so the replica answers every submission with `503` / `-32000`. |
| `WorkerGatewayUpstreamNotReady` | warning | One worker has been not-ready for 10 minutes; submissions go to the next ready upstream. |
| `WorkerGatewayWorkerForwardsFailing` | warning | Over half of a replica's forwards to workers failed before the worker answered (a connect error, a timeout or another transport error, the gateway's own included) over 5 minutes, for 10 minutes. |
| `WorkerGatewayWorkerErrorAnswers` | warning | Over half of a replica's forwards to workers got an error status whose `Content-Type` is not JSON over 5 minutes, for 10 minutes. |

The last two alerts cover what the readiness gauge can miss.
When a firewall drops the worker's RPC port but not the node's healthcheck port, the upstream cycles between ready and not-ready.
Under light traffic it stays ready between the few requests that fail and is not-ready for only one to two poll intervals (5 to 10 s at the defaults) after each run of them, so a scrape usually reads the gauge as `1` while nearly every submission fails.
Under steady traffic it is not-ready most of the time, but each cycle still has a ready window, so `WorkerGatewayNoReadyUpstream` may fire now and then and `WorkerGatewayUpstreamNotReady`, which needs ten unbroken minutes, rarely does.
With `--upstream-failure-threshold 0` it never leaves ready at all.
A worker behind a proxy or TLS terminator that answers `502` for it also stays ready, because any answer counts as a sign of life; only `WorkerGatewayWorkerErrorAnswers` sees it, and only when that `502` does not carry a JSON `Content-Type`, which the gateway relays as the worker's own answer.
That alert also fires when the worker rate limits the gateway (`429`) or clients send requests the worker refuses, such as a `Content-Type` that is not JSON.
`tn_worker_gateway_routed_requests_total` has no `upstream` label, so with several workers a single failing worker that takes only part of a replica's forwards can stay under either threshold.
If you scrape without the Prometheus Operator, copy the `expr` lines into your own rule files.

## Autoscaling (HPA + prometheus-adapter)

`hpa.yaml` scales on two `Pods` custom metrics:
`tn_worker_gateway_inflight_requests` (target average 50 in flight per pod,
read load) and `tn_worker_gateway_upstream_inflight` (target average 30 per
pod, submission load), between 2 and 10 replicas; the HPA scales to the larger
result. The worker-slot target sits below
`WORKER_GATEWAY_MAX_UPSTREAM_INFLIGHT` (45): a worker-bound request over that
cap is refused at once, not queued, so under submission load alone the first
gauge stays near 45; only held submission answers that clients have not read
yet (they stay in flight after their worker slot is freed, under
`--redirect-queries`) can lift it further. Kubernetes does **not** know these
metrics natively: you need
[prometheus-adapter](https://github.com/kubernetes-sigs/prometheus-adapter) (or
an equivalent `custom.metrics.k8s.io` provider) to read the gauges from
Prometheus and surface them on the custom metrics API as per-pod metrics.

A minimal prometheus-adapter rule that exposes both gauges per pod:

```yaml
rules:
  - seriesQuery: '{__name__=~"tn_worker_gateway_(inflight_requests|upstream_inflight)",namespace!="",pod!=""}'
    resources:
      overrides:
        namespace:
          resource: namespace
        pod:
          resource: pod
    name:
      # keep the series name as-is so the HPA metric name matches
      matches: "^(.*)$"
      as: "$1"
    metricsQuery: 'avg(<<.Series>>{<<.LabelMatchers>>}) by (<<.GroupBy>>)'
```

Notes:
- Each gauge itself carries no per-pod label; prometheus-adapter attaches the
  `pod`/`namespace` association from the target Prometheus scrape labels, which
  is why the `ServiceMonitor` (or your scrape config) must land pods with those
  labels. The `metricsQuery` averages each series per pod so the HPA's
  `AverageValue` targets compare like with like.
- Verify both metrics are live before trusting the HPA:
  `kubectl get --raw "/apis/custom.metrics.k8s.io/v1beta1/namespaces/<ns>/pods/*/tn_worker_gateway_inflight_requests"`
  and
  `kubectl get --raw "/apis/custom.metrics.k8s.io/v1beta1/namespaces/<ns>/pods/*/tn_worker_gateway_upstream_inflight"`.
  If the adapter serves only one of them, the HPA still scales up on the other
  but never scales down.

`behavior` sets a 300s scale-down stabilization window (conservative, avoids
flapping when traffic dips) and a 30s scale-up window (react quickly to load).

## Security note: the metrics port is unauthenticated

The `/metrics` endpoint on port `9100` has **no authentication**.
Keep it cluster-internal: only its own `ClusterIP` Service, `worker-gateway-metrics`, carries the port, and the ServiceMonitor selects that Service by its `app.kubernetes.io/component: metrics` label.
Never change that Service's type or put an Ingress or LoadBalancer in front of it.
The client Service, `worker-gateway`, carries only `rpc`, so changing its type to reach clients does not publish `9100`.
Any pod in the cluster can still reach `9100` on the pod IP, so consider a NetworkPolicy that only admits your Prometheus scraper to it, for example:

```yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: worker-gateway-metrics
spec:
  podSelector:
    matchLabels:
      app: worker-gateway
  policyTypes: [Ingress]
  ingress:
    # allow client RPC from any source: a rule without `from` admits every
    # peer that can reach the pod, inside or outside the cluster
    - ports:
        - port: 8545
    # restrict metrics to the monitoring namespace only
    - from:
        - namespaceSelector:
            matchLabels:
              kubernetes.io/metadata.name: monitoring
      ports:
        - port: 9100
```

Adjust the `namespaceSelector` to wherever your Prometheus / prometheus-adapter
runs.
