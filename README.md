# pillion

A passive HTTP/1.1 shadow sidecar for Cloud Run. It rides along with your app
container, sniffs the inbound requests on the shared network namespace, and
replays them — fire-and-forget — at a separate lab target. It never touches the
app container and never sits in the request path.

> Live shadow, requests only, drop-on-overflow.

## What it does

```
                 Cloud Run instance
            ┌──────────────────────────────────────────────────┐
 client ──▶ │ app:8080   (ingress, owns the port, UNCHANGED)    │
            │                                                   │
            │ pillion    (NET_RAW, libpcap on the shared netns) │
            │   sniff ─▶ reassemble ─▶ parse ─▶ replay ─────────┼──▶ lab target
            └──────────────────────────────────────────────────┘
```

pillion captures traffic with libpcap (it does **not** proxy), reassembles the
TCP streams, parses the HTTP/1.1 requests out of them, retargets each request at
`LAB_URL`, and sends it. Responses from the lab are discarded. Because it's a
pure observer on the wire, the app is completely unaware of it and request
latency is unaffected.

It is deliberately lossy: if the forward queue fills, requests are dropped
rather than allowed to stall capture. A live shadow that can't keep up should
shed load, not back up.

## How it fits together

| File | Responsibility |
|------|----------------|
| [main.go](main.go) | Env config, signal handling, the libpcap capture loop, idle-flow flushing, and the readiness gate. |
| [assembler.go](assembler.go) | gopacket `reassembly.StreamFactory`; `extractRequests` reads sequential HTTP/1.1 requests off a reassembled stream (handles keep-alive pipelining and chunked bodies). Network-free, so it's directly testable. |
| [reader.go](reader.go) | `streamReader`, a non-blocking buffered byte pipe between the reassembler callback and the HTTP parser — so parsing never stalls reassembly. |
| [forwarder.go](forwarder.go) | `Forwarder`: bounded queue + worker pool, drop-on-overflow. `rewrite()` is a pure function that retargets a captured request at the lab base URL and strips hop-by-hop headers. |
| [health.go](health.go) | TCP health gate. Opens its port only **after** capture is live, which gates the app's startup via `dependsOn` so no requests are missed on cold start. |
| [pillion-service.yaml](pillion-service.yaml) | Cloud Run multi-container manifest (`NET_RAW` on the sidecar, startup probe, `dependsOn`). |

### The startup ordering trick

The whole point of the health gate is cold-start correctness. The app container
declares `dependsOn: [pillion]`, and pillion only opens its health port once the
pcap handle is live and the BPF filter is set. So a passing startup probe
genuinely means "capture is up" — the app can't receive its first request before
pillion is sniffing.

## Configuration

All config is via environment variables so the sidecar is drop-in:

| Var | Default | Meaning |
|-----|---------|---------|
| `LAB_URL` | *(required)* | Base URL of the replay target, e.g. `https://lab.example.com`. |
| `PCAP_IFACE` | `eth0` | Interface to capture on. |
| `PCAP_BPF` | `tcp port 8080` | BPF filter; match your app's `containerPort`. |
| `PCAP_SNAPLEN` | `262144` | Capture snap length; must exceed your largest request body. |
| `FORWARD_QUEUE` | `1024` | Bounded forward queue size; full ⇒ drop. |
| `FORWARD_WORKERS` | `8` | Concurrent forwarders. |
| `FLUSH_IDLE_SECS` | `30` | Flush half-open/idle flows older than this. |
| `PILLION_HC_PORT` | `12345` | Health-gate port (override if it clashes). |

## Build, test, run

```sh
go build ./...
go vet ./...
go test ./...
```

> **Note:** building requires cgo and libpcap headers (gopacket/pcap). On
> Debian/Ubuntu images that's `libpcap-dev`. If your shell has
> `GO111MODULE=off`, prefix commands with `GO111MODULE=on` or unset it.

## Deploy

Fill in every `<PLACEHOLDER>` in [pillion-service.yaml](pillion-service.yaml),
then:

```sh
gcloud run services replace pillion-service.yaml --region=<REGION>
```

The manifest requires:

- **Gen2 execution environment** — needed for full libpcap / `NET_RAW` support.
- **`NET_RAW`** granted on the pillion container only, never on the app.

CPU throttling is left at the Cloud Run default: it's per-instance and gated by
the app's request activity, so pillion gets CPU whenever the app is serving.
As a lossy test shadow that's fine. Set `run.googleapis.com/cpu-throttling:
"false"` only if you need capture to keep running during idle periods.

## Caveats & TODO

- **HTTP/1.1 only.** HTTP/2 / gRPC and TLS-terminated-in-app traffic are not
  reassembled into requests. pillion sees plaintext HTTP on the wire.
- **Auth replay is unresolved.** `rewrite()` forwards `Authorization` / `Cookie`
  headers as-is. If the lab rejects prod credentials (or you don't want prod
  creds hitting the lab), strip them there — see the `TODO` in
  [forwarder.go](forwarder.go).
- **Lossy by design.** Drops are counted (`Dropped()` / `Sent()` / `Failed()`)
  but not yet exported to Cloud Monitoring.
- Keep `maxScale` low while shadowing.
