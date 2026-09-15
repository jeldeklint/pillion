#!/usr/bin/env bash
# Deploy (or tear down) pillion as a shadow that goes through Pub/Sub:
#
#   app service ─(pillion sidecar: capture → publish)─▶ topic ─(push)─▶ pillion relay ─▶ LAB_URL
#
# For services whose egress can't reach the lab directly (Direct VPC egress
# without Cloud NAT, say): the sidecar only needs Pub/Sub, which Private Google
# Access provides, and the relay runs as its own Cloud Run service with plain
# egress. Everything runs as the app service's runtime SA. Idempotent: every
# step creates or updates, so re-run it to change a knob; the app service is
# only touched when the sidecar would actually change. Note that the sidecar's
# environment is replaced, not merged.
#
# Usage:
#   PROJECT_ID=my-proj SERVICE=my-api LAB_URL=https://lab.example.com ./deploy.sh        # up (default)
#   PROJECT_ID=my-proj SERVICE=my-api LAB_URL=- ./deploy.sh down                          # remove everything it created
#
# Required:
#   PROJECT_ID          project holding the app service, topic and relay
#   SERVICE             Cloud Run service to attach the pillion sidecar to
#   LAB_URL             where the relay replays to, e.g. https://lab.example.com (anything for `down`)
# Optional [default]:
#   REGION              [europe-west1]
#   IMAGE               [<REGION>-docker.pkg.dev/<PROJECT_ID>/images/pillion:latest], pinned to its digest at run time
#   BUILD               [0]  1 = build IMAGE from this checkout with Cloud Build first (tag = commit sha)
#   APP_PORT            [the service's containerPort, else 8080]  what the sidecar sniffs
#   TOPIC               [pillion-shadow]
#   SUBSCRIPTION        [<TOPIC>-relay]
#   RELAY_SERVICE       [pillion-relay]
#   LAB_HEADERS_SECRET  []   Secret Manager secret whose payload is the header line(s) the lab wants,
#                            e.g.  printf 'x-token: %s' "$TOKEN" | gcloud secrets create pillion-lab-headers --data-file=-
#   FORWARD_WORKERS     [32] for both legs; ~2 × peak rps × target latency in seconds
#   SIDECAR_CPU/MEMORY  [0.5 / 256Mi]     RELAY_CPU/MEMORY [1 / 512Mi] (the minimum with CPU always allocated)
#   RELAY_MAX_INSTANCES [3]
#   DRY_RUN             [0]  1 = print the changes instead of making them (reads still happen)
set -euo pipefail

MODE=${1:-up}
case "$MODE" in up|down) ;; *) echo "usage: $0 [up|down]" >&2; exit 2 ;; esac
: "${PROJECT_ID:?set PROJECT_ID}" "${SERVICE:?set SERVICE}" "${LAB_URL:?set LAB_URL}"
REGION=${REGION:-europe-west1}
IMAGE=${IMAGE:-$REGION-docker.pkg.dev/$PROJECT_ID/images/pillion:latest}
BUILD=${BUILD:-0}
TOPIC=${TOPIC:-pillion-shadow}
SUBSCRIPTION=${SUBSCRIPTION:-$TOPIC-relay}
RELAY_SERVICE=${RELAY_SERVICE:-pillion-relay}
LAB_HEADERS_SECRET=${LAB_HEADERS_SECRET:-}
FORWARD_WORKERS=${FORWARD_WORKERS:-32}
SIDECAR_CPU=${SIDECAR_CPU:-0.5}; SIDECAR_MEMORY=${SIDECAR_MEMORY:-256Mi}
RELAY_CPU=${RELAY_CPU:-1}; RELAY_MEMORY=${RELAY_MEMORY:-512Mi}; RELAY_MAX_INSTANCES=${RELAY_MAX_INSTANCES:-3}
DRY_RUN=${DRY_RUN:-0}

g() { gcloud --project="$PROJECT_ID" --quiet "$@"; }                 # reads
apply() { echo "+ gcloud $*"; [ "$DRY_RUN" = 1 ] || g "$@"; }         # changes
step() { printf '\n## %s\n' "$*"; }
exists() { g "$@" >/dev/null 2>&1; }
digest_of() { g artifacts docker images describe "$1" --format='value(image_summary.digest)' 2>/dev/null || true; }
service_json() { g run services describe "$SERVICE" --region="$REGION" --format=json; }
# The pillion sidecar's current image on SERVICE, or empty if there is none.
sidecar_image() { service_json | python3 -c 'import json,sys; print(next((c["image"] for c in json.load(sys.stdin)["spec"]["template"]["spec"]["containers"] if c.get("name")=="pillion"), ""))'; }

step "Identity"
PROJECT_NUMBER=$(g projects describe "$PROJECT_ID" --format='value(projectNumber)')
SA=$(service_json | python3 -c 'import json,sys; print(json.load(sys.stdin)["spec"]["template"]["spec"].get("serviceAccountName",""))')
SA=${SA:-$PROJECT_NUMBER-compute@developer.gserviceaccount.com}
PUBSUB_AGENT=service-$PROJECT_NUMBER@gcp-sa-pubsub.iam.gserviceaccount.com
echo "  runtime SA: $SA"

if [ "$MODE" = down ]; then
  step "Sidecar off $SERVICE first, so nothing publishes into a vanishing topic"
  if [ -n "$(sidecar_image)" ]; then
    apply run services update "$SERVICE" --region="$REGION" --remove-containers=pillion
  else
    echo "  no pillion container on $SERVICE"
  fi
  step "Subscription, topic, relay"
  if exists pubsub subscriptions describe "$SUBSCRIPTION"; then apply pubsub subscriptions delete "$SUBSCRIPTION"; fi
  if exists pubsub topics describe "$TOPIC"; then apply pubsub topics delete "$TOPIC"; fi
  if exists run services describe "$RELAY_SERVICE" --region="$REGION"; then apply run services delete "$RELAY_SERVICE" --region="$REGION"; fi
  step "IAM this script granted (bindings on deleted resources went with them)"
  apply iam service-accounts remove-iam-policy-binding "$SA" --member="serviceAccount:$PUBSUB_AGENT" --role=roles/iam.serviceAccountTokenCreator || true
  if [ -n "$LAB_HEADERS_SECRET" ]; then
    apply secrets remove-iam-policy-binding "$LAB_HEADERS_SECRET" --member="serviceAccount:$SA" --role=roles/secretmanager.secretAccessor || true
  fi
  step "Down. The image stays in Artifact Registry."
  exit 0
fi

if [ "$BUILD" = 1 ]; then
  step "Build $IMAGE from this checkout"
  IMAGE=${IMAGE%%:*}:$(git rev-parse HEAD)
  apply builds submit --tag="$IMAGE" .
fi
# Pin the image by digest: deploys are reproducible, and a re-run can tell
# "unchanged" from "new build" even when the tag is the same.
case "$IMAGE" in *@sha256:*) ;; *) D=$(digest_of "$IMAGE"); [ -n "$D" ] && IMAGE="${IMAGE%%:*}@$D" ;; esac
APP_PORT=${APP_PORT:-$(service_json | python3 -c 'import json,sys; c=json.load(sys.stdin)["spec"]["template"]["spec"]["containers"][0]; print((c.get("ports") or [{}])[0].get("containerPort",""))')}
APP_PORT=${APP_PORT:-8080}
echo "  image:      $IMAGE"
echo "  app port:   $APP_PORT"

step "APIs"
apply services enable run.googleapis.com pubsub.googleapis.com secretmanager.googleapis.com

step "Topic $TOPIC, publishable by the sidecar"
if ! exists pubsub topics describe "$TOPIC"; then apply pubsub topics create "$TOPIC"; fi
apply pubsub topics add-iam-policy-binding "$TOPIC" --member="serviceAccount:$SA" --role=roles/pubsub.publisher

step "Relay $RELAY_SERVICE: pillion in push mode, IAM-gated, same-project ingress"
SECRET_FLAG=
if [ -n "$LAB_HEADERS_SECRET" ]; then
  apply secrets add-iam-policy-binding "$LAB_HEADERS_SECRET" --member="serviceAccount:$SA" --role=roles/secretmanager.secretAccessor
  SECRET_FLAG=--set-secrets=LAB_HEADERS=$LAB_HEADERS_SECRET:latest
fi
# --no-cpu-throttling: the relay acks each push at once and replays from
# background workers; with request-only CPU those workers stall between pushes.
# Cloud Run allows that only with at least 1 vCPU and 512 MiB.
apply run deploy "$RELAY_SERVICE" --region="$REGION" --image="$IMAGE" --port=8080 \
  --no-allow-unauthenticated --ingress=internal --service-account="$SA" --no-cpu-throttling \
  --cpu="$RELAY_CPU" --memory="$RELAY_MEMORY" --max-instances="$RELAY_MAX_INSTANCES" \
  --set-env-vars="^|^PUSH_LISTEN=:8080|LAB_URL=$LAB_URL|FORWARD_WORKERS=$FORWARD_WORKERS" ${SECRET_FLAG:+"$SECRET_FLAG"}
RELAY_URL=$(g run services describe "$RELAY_SERVICE" --region="$REGION" --format='value(status.url)' 2>/dev/null || true)
RELAY_URL=${RELAY_URL:-https://$RELAY_SERVICE.example.run.app}   # dry run before the relay exists

step "Push auth: the subscription calls the relay as $SA, and Pub/Sub may mint that SA's tokens"
apply run services add-iam-policy-binding "$RELAY_SERVICE" --region="$REGION" --member="serviceAccount:$SA" --role=roles/run.invoker
apply iam service-accounts add-iam-policy-binding "$SA" --member="serviceAccount:$PUBSUB_AGENT" --role=roles/iam.serviceAccountTokenCreator

step "Push subscription $SUBSCRIPTION -> $RELAY_URL (short retention: stale shadow traffic is worthless)"
if exists pubsub subscriptions describe "$SUBSCRIPTION"; then
  apply pubsub subscriptions update "$SUBSCRIPTION" --push-endpoint="$RELAY_URL/" --push-auth-service-account="$SA"
else
  apply pubsub subscriptions create "$SUBSCRIPTION" --topic="$TOPIC" \
    --push-endpoint="$RELAY_URL/" --push-auth-service-account="$SA" \
    --ack-deadline=10 --message-retention-duration=10m --expiration-period=never
fi

step "Sidecar on $SERVICE: sniff port $APP_PORT, publish to the topic"
# Any update creates a revision and restarts the app's instances, so only touch
# the service when the sidecar would actually change (images compared by digest,
# CPU by millicores).
HAVE_IMAGE=$(sidecar_image)
case "$HAVE_IMAGE" in ""|*@sha256:*) ;; *) D=$(digest_of "$HAVE_IMAGE"); [ -n "$D" ] && HAVE_IMAGE="${HAVE_IMAGE%%:*}@$D" ;; esac
if service_json | WANT_IMAGE="$IMAGE" HAVE_IMAGE="$HAVE_IMAGE" WANT_CPU="$SIDECAR_CPU" WANT_MEM="$SIDECAR_MEMORY" \
     WANT_ENV="PUBSUB_TOPIC=projects/$PROJECT_ID/topics/$TOPIC,PCAP_BPF=tcp port $APP_PORT,FORWARD_WORKERS=$FORWARD_WORKERS" python3 -c '
import json, os, sys
def milli(c): c = str(c); return int(c[:-1]) if c.endswith("m") else int(float(c) * 1000)
cs = [c for c in json.load(sys.stdin)["spec"]["template"]["spec"]["containers"] if c.get("name") == "pillion"]
if not cs: sys.exit(1)
lim = cs[0].get("resources", {}).get("limits", {})
have_env = {e["name"]: e.get("value", "") for e in cs[0].get("env", [])}
want_env = dict(kv.split("=", 1) for kv in os.environ["WANT_ENV"].split(","))
same = (os.environ["HAVE_IMAGE"] == os.environ["WANT_IMAGE"] and milli(lim.get("cpu", "0")) == milli(os.environ["WANT_CPU"])
        and lim.get("memory") == os.environ["WANT_MEM"] and have_env == want_env)
sys.exit(0 if same else 1)'; then
  echo "  unchanged, leaving $SERVICE alone"
else
  apply run services update "$SERVICE" --region="$REGION" --execution-environment=gen2 \
    --container=pillion --image="$IMAGE" --cpu="$SIDECAR_CPU" --memory="$SIDECAR_MEMORY" \
    --set-env-vars="^|^PUBSUB_TOPIC=projects/$PROJECT_ID/topics/$TOPIC|PCAP_BPF=tcp port $APP_PORT|FORWARD_WORKERS=$FORWARD_WORKERS"
fi

step "Up. Both legs log a stats line every minute:"
cat <<WATCH
  gcloud logging read 'resource.type="cloud_run_revision" AND labels.container_name="pillion" AND textPayload:"stats:"' --project=$PROJECT_ID --freshness=10m --limit=3
  gcloud logging read 'resource.type="cloud_run_revision" AND resource.labels.service_name="$RELAY_SERVICE" AND textPayload:"stats:"' --project=$PROJECT_ID --freshness=10m --limit=3
WATCH
