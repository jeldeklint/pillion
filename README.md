# pillion

A passive HTTP/1.1 shadow sidecar for Cloud Run. It rides along with your app
container, sniffs the inbound requests on the shared network namespace, and
replays them — fire-and-forget — at a lab target, a Pub/Sub topic, or both. It
never touches the app container and never sits in the request path.

> Live shadow, requests only, drop-on-overflow.

## What it does

```
                 Cloud Run instance
            ┌──────────────────────────────────────────────────┐
 client ──▶ │ app:8080   (ingress, owns the port, UNCHANGED)    │
            │                                                   │
            │ pillion    (libpcap capture on the shared netns)  │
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
| [main.go](main.go) | Env config, signal handling, the libpcap capture loop, and idle-flow flushing. |
| [assembler.go](assembler.go) | gopacket `reassembly.StreamFactory`: one stream per TCP connection with a parser per direction (the response side fails to parse and is discarded). `extractRequests` reads sequential HTTP/1.1 requests off a reassembled stream (handles keep-alive pipelining and chunked bodies). Network-free, so it's directly testable. |
| [reader.go](reader.go) | `streamReader`, a buffered byte pipe between the reassembler callback and the HTTP parser. Applies backpressure while the parser is alive (libpcap delivers in bursts) and discards once it has quit, so a dead parser can never stall capture. |
| [forwarder.go](forwarder.go) | `Forwarder`: bounded queue + worker pool, drop-on-overflow, fanning each request out to every configured `sender`. `httpReplayer` is the HTTP sink; its `rewrite()` is a pure function that retargets a captured request at the lab base URL and strips hop-by-hop headers. |
| [pubsub.go](pubsub.go) | `pubsubPublisher`: the Pub/Sub sink. Publishes each captured request as its raw HTTP/1.1 wire bytes through the REST API, stdlib only. |
| [push.go](push.go) | `servePush`: the other way in. Receives those messages as Pub/Sub push deliveries and feeds them to the same forwarder, so pillion can relay from a topic to a lab (see [Relaying through Pub/Sub](#relaying-through-pubsub-when-the-sidecar-has-no-way-out)). |
| [auth.go](auth.go) | Metadata-server token sources: identity tokens for authenticated labs, access tokens for Pub/Sub. |

## Configuration

All config is via environment variables so the sidecar is drop-in:

| Var | Default | Meaning |
|-----|---------|---------|
| `LAB_URL` | *(unset)* | Base URL of the HTTP replay target, e.g. `https://lab.example.com`. At least one of `LAB_URL` / `PUBSUB_TOPIC` must be set. |
| `LAB_AUDIENCE` | *(unset)* | If set, replays carry a Google ID token minted for this audience (the lab's URL). Needed when the lab is an authenticated Cloud Run service. See [Authenticated lab targets](#authenticated-lab-targets). |
| `LAB_HEADERS` | *(unset)* | Header lines (`Name: value`, one per line) set on every HTTP replay, overriding captured headers of the same name. For a token the lab's edge requires. See [Extra headers on replays](#extra-headers-on-replays). |
| `PUBSUB_TOPIC` | *(unset)* | If set, each captured request is also published to this topic (`projects/<p>/topics/<t>`) as raw HTTP/1.1 bytes. See [Publishing to Pub/Sub](#publishing-to-pubsub). |
| `PUSH_LISTEN` | *(unset)* | If set (e.g. `:8080`), pillion doesn't capture: it serves Pub/Sub push deliveries on this address and replays the requests inside them to `LAB_URL`. See [Relaying through Pub/Sub](#relaying-through-pubsub-when-the-sidecar-has-no-way-out). |
| `PUBSUB_EMULATOR_HOST` | *(unset)* | `host:port` of a local Pub/Sub emulator. Publishes go there in plaintext with no token, as with the official clients. Local testing only. |
| `PCAP_IFACE` | `any` | Interface to capture on. `any` (libpcap's all-interfaces pseudo-device) is the right choice on Cloud Run, which has no `eth0`. |
| `PCAP_BPF` | `tcp port 8080` | BPF filter; match your app's `containerPort`. |
| `PCAP_SNAPLEN` | `262144` | Capture snap length; must exceed your largest request body. |
| `FORWARD_QUEUE` | `1024` | Bounded forward queue size; full ⇒ drop. |
| `FORWARD_WORKERS` | `8` | Concurrent forwarders. Throughput is bounded by workers ÷ target latency; see [Sizing](#publishing-to-pubsub). |
| `FLUSH_IDLE_SECS` | `10` | Flush half-open/idle flows older than this. Also bounds how long a closed connection's leftovers linger in memory, so keep it short; an idle keep-alive connection that gets flushed is simply picked up again at its next request. |

## Build, test, run

```sh
go build ./...
go vet ./...
go test ./...
```

> **Note:** building requires cgo and libpcap headers (gopacket/pcap). On
> Debian/Ubuntu images that's `libpcap-dev`. If your shell has
> `GO111MODULE=off`, prefix commands with `GO111MODULE=on` or unset it.

## Build & push the image

### Recommended: build on Cloud Build

No local Docker needed — Cloud Build compiles and pushes on Google's
infrastructure (which is amd64, so no architecture juggling):

```sh
PROJECT_ID=my-gcp-project          # the project that runs the Cloud Run service
IMAGE=europe-west1-docker.pkg.dev/$PROJECT_ID/images/pillion   # an Artifact Registry Docker repo
TAG=$(git rev-parse HEAD)          # or just "latest"

gcloud builds submit --project=$PROJECT_ID --tag "$IMAGE:$TAG" .
```

That's it — the pushed image URI is `$IMAGE:$TAG`. Use it as the `--image` for
the pillion container in the deploy commands below. Cloud Build reads the
`Dockerfile` and uploads the context per [.gcloudignore](.gcloudignore).
Building into the same project as the service lets Cloud Run pull the image
without any extra IAM.

### Alternative: build locally with Docker (x86 hosts)

```sh
gcloud auth configure-docker europe-west1-docker.pkg.dev   # one-time registry auth
docker build -t "$IMAGE:$TAG" .
docker push "$IMAGE:$TAG"
```

> **On an Apple-Silicon / ARM Mac, use Cloud Build instead.** Cloud Run needs an
> amd64 image, and building one locally on ARM means emulating an amd64 cgo
> toolchain under QEMU, which segfaults compiling libpcap/`net`. There's no clean
> single-Dockerfile fix that also works on Cloud Build's (non-BuildKit) builder,
> so the recommended path above sidesteps the whole problem.

## Deploy

pillion rides along as a sidecar on your Cloud Run service. No manifest file —
it's all `gcloud` flags. (For the Pub/Sub relay layout, [deploy.sh](deploy.sh)
runs them all; see [Relaying through Pub/Sub](#relaying-through-pubsub-when-the-sidecar-has-no-way-out).)

### First deploy: add the sidecar

If your app is already a Cloud Run service, just add a `pillion` container to it.
If not, deploy the app first (name its container so the sidecar can attach):

```sh
# (only if the service doesn't exist yet) deploy your app
gcloud run deploy <SERVICE_NAME> --project=<PROJECT_ID> --region=<REGION> \
  --container app --image=<APP_IMAGE_URI> --port=8080

# add the pillion sidecar
gcloud run services update <SERVICE_NAME> --project=<PROJECT_ID> --region=<REGION> \
  --execution-environment=gen2 \
  --container pillion --image=<PILLION_IMAGE_URI> \
    --set-env-vars="LAB_URL=https://lab.example.com,PCAP_BPF=tcp port 8080"
```

`--container pillion` adds the sidecar without touching the app container, and
`--execution-environment=gen2` provides the raw-capture support libpcap needs.

> **No cold-start ordering.** With plain flags the app isn't gated on pillion
> being live, so a request right after a cold start can be missed before capture
> is up. For a lossy test shadow that's fine.

### Day-to-day: `update --container=pillion`

Change just the sidecar later — retarget the lab, roll a new image, tweak a knob
— with the same scoped update:

```sh
# point the shadow at a different lab target
gcloud run services update <SERVICE_NAME> --project=<PROJECT_ID> --region=<REGION> \
  --container=pillion --update-env-vars=LAB_URL=https://other-lab.example.com

# roll out a new sidecar image
gcloud run services update <SERVICE_NAME> --project=<PROJECT_ID> --region=<REGION> \
  --container=pillion --image=<PILLION_IMAGE_URI>

# tweak any other knob, e.g. capture filter or worker count
gcloud run services update <SERVICE_NAME> --project=<PROJECT_ID> --region=<REGION> \
  --container=pillion --update-env-vars=PCAP_BPF="tcp port 8080",FORWARD_WORKERS=16
```

`--container=pillion` targets the sidecar by name, so the app container is left
exactly as-is. `--project` / `--region` make the command independent of whatever
`gcloud config` happens to be set to. Each call creates a new revision you can
roll back to.

### Requirements & knobs

- **Gen2 execution environment** (`--execution-environment=gen2`) — provides the
  raw packet-capture support libpcap needs. No `securityContext` / `NET_RAW` is
  required (Cloud Run rejects one anyway). Capture also works on gen1, but there
  drop `PCAP_BPF` — gen1 doesn't support a kernel BPF filter. (The default
  `PCAP_IFACE=any` is already correct for both.)
- **CPU throttling** is left at the Cloud Run default: per-instance and gated by
  the app's request activity, so pillion gets CPU whenever the app is serving.
  As a lossy test shadow that's fine; add `--no-cpu-throttling` only if you need
  capture to keep running during idle periods.

### Authenticated lab targets

If the lab is an authenticated Cloud Run service (rejects unauthenticated
calls), set `LAB_AUDIENCE` to the lab's URL. pillion then mints a Google
identity token for that audience from the instance metadata server and attaches
it to every replay (replacing any `Authorization` captured from prod — that
token is wrong-audience for the lab and shouldn't leak there). If a token can't
be minted, the request is dropped rather than sent unauthenticated.

```sh
# 1. Tell pillion to authenticate replays to the lab
gcloud run services update <SERVICE_NAME> --project=<PROJECT_ID> --region=<REGION> \
  --container=pillion --update-env-vars=LAB_AUDIENCE=https://lab-xyz.a.run.app

# 2. Let this service's runtime SA invoke the lab
gcloud run services add-iam-policy-binding <LAB_SERVICE> \
  --project=<LAB_PROJECT> --region=<REGION> \
  --member="serviceAccount:<RUNTIME_SA>" --role=roles/run.invoker
```

`LAB_AUDIENCE` is the lab's origin (scheme + host, no path), which for Cloud Run
is the same as `LAB_URL`. `<RUNTIME_SA>` is the service account the pillion
sidecar runs as (the service's runtime SA); find it with
`gcloud run services describe <SERVICE_NAME> --format='value(spec.template.spec.serviceAccountName)'`.

### Extra headers on replays

If the lab sits behind an edge that wants a token of its own, set `LAB_HEADERS`
to the header line(s) to add to every replay, exactly as they'd appear on the
wire, one per line. They override a captured header of the same name;
`LAB_AUDIENCE` still wins for `Authorization`. Keep the token out of the service
config by backing the variable with a Secret Manager secret whose payload is
the header line:

```sh
printf 'bn-token: %s' "$TOKEN" | gcloud secrets create pillion-lab-headers \
  --project=<PROJECT_ID> --data-file=-
gcloud run services update <SERVICE_NAME> --project=<PROJECT_ID> --region=<REGION> \
  --container=pillion --set-secrets=LAB_HEADERS=pillion-lab-headers:latest
```

The runtime SA needs `roles/secretmanager.secretAccessor` on that secret. A
malformed value fails at startup rather than silently replaying without it.

### Publishing to Pub/Sub

Set `PUBSUB_TOPIC` to publish every captured request to a topic, instead of or
alongside HTTP replay (with both set, each request goes to both). A message's
`data` is the request's raw HTTP/1.1 wire bytes — request line, headers, body —
so any consumer gets it back with `http.ReadRequest` (or its equivalent) and
there is no schema to agree on. Nothing is rewritten: the captured `Host`,
`Cookie` and `Authorization` go out as-is. Publishes are authenticated with an
access token from the metadata server, so the runtime SA needs to be allowed
to publish:

```sh
# 1. Point pillion at the topic
gcloud run services update <SERVICE_NAME> --project=<PROJECT_ID> --region=<REGION> \
  --container=pillion --update-env-vars=PUBSUB_TOPIC=projects/<PROJECT_ID>/topics/<TOPIC>

# 2. Let this service's runtime SA publish to it
gcloud pubsub topics add-iam-policy-binding <TOPIC> --project=<PROJECT_ID> \
  --member="serviceAccount:<RUNTIME_SA>" --role=roles/pubsub.publisher
```

One publish call per request, no batching or retries — the same lossy contract
as HTTP replay. A request over Pub/Sub's 10 MB message limit fails and is
counted.

**Sizing.** Each worker does one publish at a time, so throughput is bounded by
`FORWARD_WORKERS` ÷ publish latency. At a typical 50 ms round trip to the
Pub/Sub API the default 8 workers sustain about 160 requests/s; above that the
queue fills in seconds and the excess is dropped (and counted). Set
`FORWARD_WORKERS` to roughly `2 × peak rps × latency in seconds`, e.g. 32 for
250 rps. Workers are goroutines with one warm connection each, and in local
tests a published request cost about 150 µs of CPU, so 250 rps is a few percent
of one vCPU. Capture itself keeps up with bursts well past 50k requests/s; the
shutdown log's `capture stats` line shows whether the kernel ever dropped a
packet on you.

#### Try it locally against the emulator

No GCP needed: run the Pub/Sub emulator, point `PUBSUB_EMULATOR_HOST` at it,
and pull the captured request straight back out. Native capture needs raw
socket access (root, or the `access_bpf` group on macOS); the interface is
`lo0` on macOS, `lo` on Linux.

```sh
docker run -d --rm --name pubsub -p 127.0.0.1:8085:8085 \
  gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators \
  gcloud beta emulators pubsub start --host-port=0.0.0.0:8085 --project=demo
curl -X PUT localhost:8085/v1/projects/demo/topics/shadow
curl -X PUT localhost:8085/v1/projects/demo/subscriptions/shadow-sub \
  -H 'Content-Type: application/json' -d '{"topic":"projects/demo/topics/shadow"}'

python3 -m http.server 8080 --bind 127.0.0.1 &          # any app listening on 8080
PCAP_IFACE=lo0 PCAP_BPF='tcp port 8080' PUBSUB_EMULATOR_HOST=127.0.0.1:8085 \
  PUBSUB_TOPIC=projects/demo/topics/shadow ./pillion &

curl -s -o /dev/null 127.0.0.1:8080/api/things -d '{"message":"hello pillion"}'
curl -s -X POST localhost:8085/v1/projects/demo/subscriptions/shadow-sub:pull \
  -H 'Content-Type: application/json' -d '{"maxMessages":10}' \
  | jq -r '.receivedMessages[].message.data | @base64d'
```

The last command prints the captured `POST /api/things HTTP/1.1` request,
headers and body, byte-for-byte.

### Relaying through Pub/Sub when the sidecar has no way out

A service on Direct VPC egress with `all-traffic` and no Cloud NAT can't reach
a public lab at all: every replay is a 10 s timeout. It can still reach Pub/Sub
through Private Google Access. So split the trip: the sidecar publishes with
`PUBSUB_TOPIC`, and a second pillion, run as its own Cloud Run service with
plain egress and `PUSH_LISTEN` set, receives the messages as push deliveries
and replays them to `LAB_URL`, `LAB_HEADERS` and all. Same image, same
forwarder, same stats line.

[deploy.sh](deploy.sh) does all of the below in one idempotent go — topic,
relay, IAM, push subscription, sidecar — from a handful of env vars; its header
lists them, `DRY_RUN=1` prints the changes first, and `./deploy.sh down` removes
everything it created (the image stays):

```sh
PROJECT_ID=<PROJECT_ID> SERVICE=<SERVICE_NAME> LAB_URL=https://lab.example.com \
  LAB_HEADERS_SECRET=pillion-lab-headers ./deploy.sh
```

Step by step, it is:

```sh
# 1. Topic; the sidecar publishes to it (see Publishing to Pub/Sub for its IAM)
gcloud pubsub topics create shadow --project=<PROJECT_ID>

# 2. The relay: pillion in push mode, IAM-gated, same-project ingress only
gcloud run deploy pillion-relay --project=<PROJECT_ID> --region=<REGION> \
  --image=<PILLION_IMAGE_URI> --port=8080 --no-allow-unauthenticated --ingress=internal \
  --no-cpu-throttling --cpu=1 --memory=512Mi --max-instances=3 \
  --set-env-vars="PUSH_LISTEN=:8080,LAB_URL=https://lab.example.com,FORWARD_WORKERS=32" \
  --set-secrets=LAB_HEADERS=pillion-lab-headers:latest

# 3. Let the push subscription call it, and let Pub/Sub mint tokens for that SA
gcloud run services add-iam-policy-binding pillion-relay --project=<PROJECT_ID> --region=<REGION> \
  --member="serviceAccount:<RUNTIME_SA>" --role=roles/run.invoker
gcloud projects add-iam-policy-binding <PROJECT_ID> \
  --member="serviceAccount:service-<PROJECT_NUMBER>@gcp-sa-pubsub.iam.gserviceaccount.com" \
  --role=roles/iam.serviceAccountTokenCreator

# 4. The push subscription; keep retention short, stale shadow traffic is worthless
gcloud pubsub subscriptions create shadow-relay --project=<PROJECT_ID> --topic=shadow \
  --push-endpoint="$(gcloud run services describe pillion-relay --project=<PROJECT_ID> --region=<REGION> --format='value(status.url)')" \
  --push-auth-service-account=<RUNTIME_SA> \
  --ack-deadline=10 --message-retention-duration=10m --expiration-period=never
```

Every delivery is acknowledged as soon as it's queued, so the relay keeps
pillion's lossy contract rather than letting Pub/Sub retry into a lab that is
down. That also means the replay itself happens after the push request has
been answered, which is why the relay needs `--no-cpu-throttling`: with
request-only CPU, Cloud Run stalls those background workers between pushes and
replays time out. Always-allocated CPU requires at least 1 vCPU and 512 MiB. Pub/Sub is at-least-once, so the lab will occasionally see a request
twice. Relay throughput follows the same [sizing](#publishing-to-pubsub) rule;
Cloud Run adds instances on top.

## Caveats & TODO

- **HTTP/1.1 only.** HTTP/2 / gRPC and TLS-terminated-in-app traffic are not
  reassembled into requests. pillion sees plaintext HTTP on the wire.
- **Auth replay.** For an authenticated Cloud Run lab, set `LAB_AUDIENCE` (see
  [above](#authenticated-lab-targets)) — pillion mints an ID token and replaces
  the captured `Authorization`. Without `LAB_AUDIENCE`, headers (including
  `Cookie` and any `Authorization`) are forwarded as-is; strip them in
  `rewrite()` if you don't want prod creds reaching the lab. A token the lab's
  own edge requires goes in `LAB_HEADERS`.
- **Packet loss costs the connection.** If the kernel drops packets, the
  affected connection can't be parsed past the gap and is skipped until it's
  recycled. Likewise a keep-alive connection joined mid-message at startup.
- **Watch the `stats` line.** Once a minute (and at shutdown) pillion logs
  sent/failed/dropped, packets received and dropped by the kernel, connections
  abandoned after loss, goroutines and heap. Memory is bounded by design (the
  response side of every connection is discarded, and Go's GC is told the
  container's limit), so a climbing heap or goroutine count there is a bug.
- **Lossy by design.** Drops are counted (`Dropped()` / `Sent()` / `Failed()`)
  but not yet exported to Cloud Monitoring. Only the first delivery failure is
  logged, so a misconfigured target (bad topic, missing IAM) still shows up in
  Cloud Run logs without flooding them.
- Keep `maxScale` low while shadowing.
