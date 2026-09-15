#!/usr/bin/env bash
# Deploy pillion as a shadow that goes through Pub/Sub:
#
#   app service ─(pillion sidecar: capture → publish)─▶ topic ─(push)─▶ pillion relay ─▶ LAB_URL
#
# For services whose egress can't reach the lab directly (Direct VPC egress
# without Cloud NAT, say): the sidecar only needs Pub/Sub, which Private Google
# Access provides, and the relay runs as its own Cloud Run service with plain
# egress. Everything runs as the app service's runtime SA. Idempotent: every
# step creates or updates, so re-run it to change a knob. Note that the
# sidecar's environment is replaced, not merged.
#
# Required:
#   PROJECT_ID          project holding the app service, topic and relay
#   SERVICE             Cloud Run service to attach the pillion sidecar to
#   LAB_URL             where the relay replays to, e.g. https://lab.example.com
# Optional [default]:
#   REGION              [europe-west1]
#   IMAGE               [<REGION>-docker.pkg.dev/<PROJECT_ID>/images/pillion:latest]
#   BUILD               [0]  1 = build IMAGE from this checkout with Cloud Build first (tag = commit sha)
#   APP_PORT            [the service's containerPort, else 8080]  what the sidecar sniffs
#   TOPIC               [pillion-shadow]
#   SUBSCRIPTION        [<TOPIC>-relay]
#   RELAY_SERVICE       [pillion-relay]
#   LAB_HEADERS_SECRET  []   Secret Manager secret whose payload is the header line(s) the lab wants,
#                            e.g.  printf 'x-token: %s' "$TOKEN" | gcloud secrets create pillion-lab-headers --data-file=-
#   FORWARD_WORKERS     [32] for both legs; ~2 × peak rps × target latency in seconds
#   SIDECAR_CPU/MEMORY  [0.5 / 256Mi]     RELAY_CPU/MEMORY [0.5 / 256Mi]     RELAY_MAX_INSTANCES [3]
#   DRY_RUN             [0]  1 = print the changes instead of making them (reads still happen)
#
# Usage:
#   PROJECT_ID=my-proj SERVICE=my-api LAB_URL=https://lab.example.com LAB_HEADERS_SECRET=pillion-lab-headers ./deploy.sh
set -euo pipefail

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
RELAY_CPU=${RELAY_CPU:-0.5}; RELAY_MEMORY=${RELAY_MEMORY:-256Mi}; RELAY_MAX_INSTANCES=${RELAY_MAX_INSTANCES:-3}
DRY_RUN=${DRY_RUN:-0}

g() { gcloud --project="$PROJECT_ID" --quiet "$@"; }                 # reads
apply() { echo "+ gcloud $*"; [ "$DRY_RUN" = 1 ] || g "$@"; }         # changes
step() { printf '\n## %s\n' "$*"; }

if [ "$BUILD" = 1 ]; then
  step "Build $IMAGE from this checkout"
  IMAGE=${IMAGE%%:*}:$(git rev-parse HEAD)
  apply builds submit --tag="$IMAGE" .
fi

step "APIs"
apply services enable run.googleapis.com pubsub.googleapis.com secretmanager.googleapis.com

step "Identity"
PROJECT_NUMBER=$(g projects describe "$PROJECT_ID" --format='value(projectNumber)')
SA=$(g run services describe "$SERVICE" --region="$REGION" --format='value(spec.template.spec.serviceAccountName)')
SA=${SA:-$PROJECT_NUMBER-compute@developer.gserviceaccount.com}
APP_PORT=${APP_PORT:-$(g run services describe "$SERVICE" --region="$REGION" --format='value(spec.template.spec.containers[0].ports[0].containerPort)')}
APP_PORT=${APP_PORT:-8080}
echo "  runtime SA: $SA"
echo "  app port:   $APP_PORT"

step "Topic $TOPIC, publishable by the sidecar"
g pubsub topics describe "$TOPIC" >/dev/null 2>&1 || apply pubsub topics create "$TOPIC"
apply pubsub topics add-iam-policy-binding "$TOPIC" --member="serviceAccount:$SA" --role=roles/pubsub.publisher

step "Relay $RELAY_SERVICE: pillion in push mode, IAM-gated, same-project ingress"
SECRET_FLAG=
if [ -n "$LAB_HEADERS_SECRET" ]; then
  apply secrets add-iam-policy-binding "$LAB_HEADERS_SECRET" --member="serviceAccount:$SA" --role=roles/secretmanager.secretAccessor
  SECRET_FLAG=--set-secrets=LAB_HEADERS=$LAB_HEADERS_SECRET:latest
fi
apply run deploy "$RELAY_SERVICE" --region="$REGION" --image="$IMAGE" --port=8080 \
  --no-allow-unauthenticated --ingress=internal --service-account="$SA" \
  --cpu="$RELAY_CPU" --memory="$RELAY_MEMORY" --max-instances="$RELAY_MAX_INSTANCES" \
  --set-env-vars="^|^PUSH_LISTEN=:8080|LAB_URL=$LAB_URL|FORWARD_WORKERS=$FORWARD_WORKERS" ${SECRET_FLAG:+"$SECRET_FLAG"}
RELAY_URL=$(g run services describe "$RELAY_SERVICE" --region="$REGION" --format='value(status.url)' 2>/dev/null || true)
RELAY_URL=${RELAY_URL:-https://$RELAY_SERVICE.example.run.app}   # dry run before the relay exists

step "Push auth: the subscription calls the relay as $SA, and Pub/Sub may mint that SA's tokens"
apply run services add-iam-policy-binding "$RELAY_SERVICE" --region="$REGION" --member="serviceAccount:$SA" --role=roles/run.invoker
apply iam service-accounts add-iam-policy-binding "$SA" \
  --member="serviceAccount:service-$PROJECT_NUMBER@gcp-sa-pubsub.iam.gserviceaccount.com" --role=roles/iam.serviceAccountTokenCreator

step "Push subscription $SUBSCRIPTION -> $RELAY_URL (short retention: stale shadow traffic is worthless)"
if g pubsub subscriptions describe "$SUBSCRIPTION" >/dev/null 2>&1; then
  apply pubsub subscriptions update "$SUBSCRIPTION" --push-endpoint="$RELAY_URL/" --push-auth-service-account="$SA"
else
  apply pubsub subscriptions create "$SUBSCRIPTION" --topic="$TOPIC" \
    --push-endpoint="$RELAY_URL/" --push-auth-service-account="$SA" \
    --ack-deadline=10 --message-retention-duration=10m --expiration-period=never
fi

step "Sidecar on $SERVICE: sniff port $APP_PORT, publish to the topic"
apply run services update "$SERVICE" --region="$REGION" --execution-environment=gen2 \
  --container=pillion --image="$IMAGE" --cpu="$SIDECAR_CPU" --memory="$SIDECAR_MEMORY" \
  --set-env-vars="^|^PUBSUB_TOPIC=projects/$PROJECT_ID/topics/$TOPIC|PCAP_BPF=tcp port $APP_PORT|FORWARD_WORKERS=$FORWARD_WORKERS"

step "Done. Both legs log a stats line every minute:"
cat <<WATCH
  gcloud logging read 'resource.type="cloud_run_revision" AND labels.container_name="pillion" AND textPayload:"stats:"' --project=$PROJECT_ID --freshness=10m --limit=3
  gcloud logging read 'resource.type="cloud_run_revision" AND resource.labels.service_name="$RELAY_SERVICE" AND textPayload:"stats:"' --project=$PROJECT_ID --freshness=10m --limit=3
WATCH
