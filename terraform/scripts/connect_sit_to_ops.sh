#!/usr/bin/env bash
# Feed the SIT inbox queue from the OPS CNM-R SNS topic, without deploying OPS.
#
#   1. OPS: let the SIT account subscribe to the OPS topic (topic policy edit)
#   2. OPS: add SIT to the subscriber-principals SSM parameter, so a later
#           `/deploy ops` regenerates the same policy instead of undoing step 1
#   3. SIT: store the OPS topic ARN in SSM
#   4. repo: set ssm_external_cnm_topic_arn_name in terraform/tfvars/sit.tfvars
#
# Then commit sit.tfvars and run `/deploy sit`; the subscription is created there.
#
# Usage: connect_sit_to_ops.sh [--dry-run] [--yes]
#   --dry-run  show what would change, change nothing
#   --yes      do not ask before applying the OPS topic policy
#
# Env overrides: OPS_PROFILE (service-ops) SIT_PROFILE (service-sit) REGION (us-west-2)
set -euo pipefail

OPS_PROFILE=${OPS_PROFILE:-service-ops}
SIT_PROFILE=${SIT_PROFILE:-service-sit}
REGION=${REGION:-us-west-2}
SUBSCRIBERS_PARAM=/service/virtualzarr-gen/cnm-subscriber-principals
TOPIC_PARAM=/service/virtualzarr-gen/external-cnm-topic-arn
TFVARS="$(cd "$(dirname "$0")/.." && pwd)/tfvars/sit.tfvars"
TFVARS_LINE="ssm_external_cnm_topic_arn_name = \"$TOPIC_PARAM\""

DRY_RUN=0
YES=0
for arg in "$@"; do
  case "$arg" in
    --dry-run) DRY_RUN=1 ;;
    --yes) YES=1 ;;
    *) echo "unknown argument: $arg" >&2; exit 2 ;;
  esac
done

command -v jq >/dev/null || { echo "jq is required (brew install jq)" >&2; exit 1; }

ops() { aws --profile "$OPS_PROFILE" --region "$REGION" "$@"; }
sit() { aws --profile "$SIT_PROFILE" --region "$REGION" "$@"; }
run() { if [ "$DRY_RUN" = 1 ]; then echo "[dry-run] $*"; else "$@"; fi; }

OPS_ID=$(ops sts get-caller-identity --query Account --output text)
SIT_ID=$(sit sts get-caller-identity --query Account --output text)
SIT_ROOT="arn:aws:iam::${SIT_ID}:root"
TOPIC="arn:aws:sns:${REGION}:${OPS_ID}:service-virtualzarr-gen-ops-cnm-response"

echo "OPS account: $OPS_ID   SIT account: $SIT_ID"
echo "OPS topic:   $TOPIC"
echo

WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

# --- 1. OPS topic policy ----------------------------------------------------
echo "== 1. OPS topic policy: allow $SIT_ROOT to subscribe"
ops sns get-topic-attributes --topic-arn "$TOPIC" \
  --query Attributes.Policy --output text > "$WORK/policy.json"

jq --arg sit "$SIT_ROOT" '
  (.Statement[] | select(.Action == "SNS:Subscribe") | .Principal.AWS)
  |= ([.] | flatten | . + [$sit] | unique)
' "$WORK/policy.json" > "$WORK/policy.new.json"

if diff <(jq -S . "$WORK/policy.json") <(jq -S . "$WORK/policy.new.json") > "$WORK/policy.diff"; then
  if ! jq -e --arg sit "$SIT_ROOT" '
        .Statement[] | select(.Action == "SNS:Subscribe")
        | .Principal.AWS | ([.] | flatten | index($sit)) != null' \
        "$WORK/policy.json" >/dev/null; then
    echo "No SNS:Subscribe statement found in the OPS topic policy; refusing to guess." >&2
    echo "Add the statement (see variables.tf) or deploy OPS, then rerun." >&2
    exit 1
  fi
  echo "   already allowed, nothing to change"
else
  cat "$WORK/policy.diff"
  if [ "$DRY_RUN" = 0 ] && [ "$YES" = 0 ]; then
    read -r -p "Apply this policy to the OPS topic? [y/N] " answer
    [ "$answer" = y ] || [ "$answer" = Y ] || { echo "aborted"; exit 1; }
  fi
  run ops sns set-topic-attributes --topic-arn "$TOPIC" \
    --attribute-name Policy --attribute-value "file://$WORK/policy.new.json"
fi

# --- 2. OPS SSM subscriber principals ---------------------------------------
echo
echo "== 2. OPS SSM $SUBSCRIBERS_PARAM: include SIT"
CURRENT=$(ops ssm get-parameter --name "$SUBSCRIBERS_PARAM" \
  --query Parameter.Value --output text 2>/dev/null || true)
NEW=$(printf '%s\n' "${CURRENT//,/$'\n'}" "$SIT_ROOT" | sed '/^[[:space:]]*$/d' | sort -u | paste -sd, -)
if [ "$CURRENT" = "$NEW" ]; then
  echo "   already contains SIT ($NEW)"
else
  echo "   $CURRENT  ->  $NEW"
  run ops ssm put-parameter --name "$SUBSCRIBERS_PARAM" --type StringList \
    --overwrite --value "$NEW"
fi

# --- 3. SIT SSM topic ARN ---------------------------------------------------
echo
echo "== 3. SIT SSM $TOPIC_PARAM"
run sit ssm put-parameter --name "$TOPIC_PARAM" --type String --overwrite --value "$TOPIC"

# --- 4. sit.tfvars ----------------------------------------------------------
echo
echo "== 4. $TFVARS"
if grep -q '^ssm_external_cnm_topic_arn_name' "$TFVARS"; then
  echo "   already set"
elif [ "$DRY_RUN" = 1 ]; then
  echo "[dry-run] would append: $TFVARS_LINE"
else
  # the file may lack a trailing newline
  [ -n "$(tail -c1 "$TFVARS")" ] && echo >> "$TFVARS"
  echo "$TFVARS_LINE" >> "$TFVARS"
  echo "   appended: $TFVARS_LINE"
fi

cat <<EOF

Next:
  1. git add terraform/tfvars/sit.tfvars && git commit && git push
  2. /deploy sit        (creates the subscription and the queue policy)
  3. verify:
     aws --profile $OPS_PROFILE --region $REGION sns list-subscriptions-by-topic --topic-arn $TOPIC
     If the SIT queue shows PendingConfirmation, read the token from
     service-virtualzarr-gen-sit-cnm-inbox and run:
     aws --profile $SIT_PROFILE --region $REGION sns confirm-subscription --topic-arn $TOPIC --token <token>
EOF
