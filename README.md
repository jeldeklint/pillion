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
| [assembler.go](assembler.go) | gopacket `reassembly.StreamFactory`; `extractRequests` reads sequential HTTP/1.1 requests off a reassembled stream (handles keep-alive pipelining and chunked bodies). Network-free, so it's directly testable. |
| [reader.go](reader.go) | `streamReader`, a non-blocking buffered byte pipe between the reassembler callback and the HTTP parser — so parsing never stalls reassembly. |
| [forwarder.go](forwarder.go) | `Forwarder`: bounded queue + worker pool, drop-on-overflow. `rewrite()` is a pure function that retargets a captured request at the lab base URL and strips hop-by-hop headers. |

## Configuration

All config is via environment variables so the sidecar is drop-in:

| Var | Default | Meaning |
|-----|---------|---------|
| `LAB_URL` | *(required)* | Base URL of the replay target, e.g. `https://lab.example.com`. |
| `LAB_AUDIENCE` | *(unset)* | If set, replays carry a Google ID token minted for this audience (the lab's URL). Needed when the lab is an authenticated Cloud Run service. See [Authenticated lab targets](#authenticated-lab-targets). |
| `PCAP_IFACE` | `any` | Interface to capture on. `any` (libpcap's all-interfaces pseudo-device) is the right choice on Cloud Run, which has no `eth0`. |
| `PCAP_BPF` | `tcp port 8080` | BPF filter; match your app's `containerPort`. |
| `PCAP_SNAPLEN` | `262144` | Capture snap length; must exceed your largest request body. |
| `FORWARD_QUEUE` | `1024` | Bounded forward queue size; full ⇒ drop. |
| `FORWARD_WORKERS` | `8` | Concurrent forwarders. |
| `FLUSH_IDLE_SECS` | `30` | Flush half-open/idle flows older than this. |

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
PROJECT_ID=my-gcp-project          # your GCP project id
IMAGE=eu.gcr.io/$PROJECT_ID/pillion
TAG=$(git rev-parse --short HEAD)  # or just "latest"

gcloud builds submit --project=$PROJECT_ID --tag "$IMAGE:$TAG" .
```

That's it — the pushed image URI is `eu.gcr.io/$PROJECT_ID/pillion:$TAG`. Use it
as the `--image` for the pillion container in the deploy commands below. Cloud
Build reads the `Dockerfile` and uploads the context per
[.gcloudignore](.gcloudignore).

### Alternative: build locally with Docker (x86 hosts)

```sh
gcloud auth configure-docker eu.gcr.io      # one-time auth to the EU registry
docker build -t "$IMAGE:$TAG" .
docker push "$IMAGE:$TAG"
```

> **On an Apple-Silicon / ARM Mac, use Cloud Build instead.** Cloud Run needs an
> amd64 image, and building one locally on ARM means emulating an amd64 cgo
> toolchain under QEMU, which segfaults compiling libpcap/`net`. There's no clean
> single-Dockerfile fix that also works on Cloud Build's (non-BuildKit) builder,
> so the recommended path above sidesteps the whole problem.
>
> `eu.gcr.io` is the EU Container Registry host. If your org has moved to
> Artifact Registry, the only change is the image prefix, e.g.
> `europe-docker.pkg.dev/$PROJECT_ID/<repo>/pillion` (and, for the local path,
> `gcloud auth configure-docker europe-docker.pkg.dev`).

## Deploy

pillion rides along as a sidecar on your Cloud Run service. No manifest file —
it's all `gcloud` flags.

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

## Caveats & TODO

- **HTTP/1.1 only.** HTTP/2 / gRPC and TLS-terminated-in-app traffic are not
  reassembled into requests. pillion sees plaintext HTTP on the wire.
- **Auth replay.** For an authenticated Cloud Run lab, set `LAB_AUDIENCE` (see
  [above](#authenticated-lab-targets)) — pillion mints an ID token and replaces
  the captured `Authorization`. Without `LAB_AUDIENCE`, headers (including
  `Cookie` and any `Authorization`) are forwarded as-is; strip them in
  `rewrite()` if you don't want prod creds reaching the lab.
- **Lossy by design.** Drops are counted (`Dropped()` / `Sent()` / `Failed()`)
  but not yet exported to Cloud Monitoring.
- Keep `maxScale` low while shadowing.
