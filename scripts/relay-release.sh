#!/usr/bin/env bash
# Change the relay's image and config together, or not at all.
#
# An image runs only a config of its own generation. The enforcing image
# (generation 1) refuses a generation-0 config by itself. An image from
# before enforcement (generation 0) cannot check anything: with a
# generation-1 config it starts, reads no Blend v2 build list, writes no
# Blend positions and still moves the cursor. This script is the check for
# that direction, and it is the only supported way to roll out or roll back.
#
#   relay-release.sh check    --image IMG --config FILE
#   relay-release.sh apply    --image IMG --config FILE --namespace NS --deployment DEP
#                             --container NAME --config-volume VOL [--configmap-prefix P] [--dry-run]
#
# apply runs check, then creates a ConfigMap named <prefix>-<sha256[:10]> of
# FILE (never edits the one in use), then patches the Deployment once: the
# container image and the config volume's ConfigMap in the same pod
# template, so every pod starts with both or with neither. A rollback is
# apply with the old image and the old config. The previous ConfigMap is
# left in place for that.
#
# Generations: an image's is its label org.lightgate.relay.config-generation,
# else the output of `IMG config-generation`, else 0 (an image from before
# the label). A config's is its top-level config_generation, else 0.
#
# Exit: 0 applied (or check passed), 2 mismatch refused, 1 any other failure.
set -euo pipefail

die() { echo "relay-release: $*" >&2; exit 1; }
cmd=${1:-}; shift || true
IMAGE= CONFIG= NS= DEP= CONTAINER= VOLUME= PREFIX=relay-config DRY=0
while [ $# -gt 0 ]; do
  case "$1" in
    --image) IMAGE=$2; shift 2 ;;
    --config) CONFIG=$2; shift 2 ;;
    --namespace) NS=$2; shift 2 ;;
    --deployment) DEP=$2; shift 2 ;;
    --container) CONTAINER=$2; shift 2 ;;
    --config-volume) VOLUME=$2; shift 2 ;;
    --configmap-prefix) PREFIX=$2; shift 2 ;;
    --dry-run) DRY=1; shift ;;
    *) die "unknown argument $1" ;;
  esac
done
[ -n "$IMAGE" ] && [ -n "$CONFIG" ] || die "--image and --config are required"
[ -f "$CONFIG" ] || die "config $CONFIG not found"

# The image's generation, without pulling secrets or running a fold.
image_generation() {
  local g=""
  if command -v docker >/dev/null 2>&1; then
    docker image inspect "$1" >/dev/null 2>&1 || docker pull -q "$1" >/dev/null 2>&1 || true
    g=$(docker image inspect -f '{{ index .Config.Labels "org.lightgate.relay.config-generation" }}' "$1" 2>/dev/null || true)
    if [ -z "$g" ] || [ "$g" = "<no value>" ]; then
      g=$(docker run --rm --network none --entrypoint relay.lightgate.bin "$1" config-generation 2>/dev/null | tr -d '[:space:]' || true)
    fi
  elif command -v crane >/dev/null 2>&1; then
    g=$(crane config "$1" | python3 -c 'import json,sys; print((json.load(sys.stdin).get("config",{}).get("Labels") or {}).get("org.lightgate.relay.config-generation",""))')
  else
    die "need docker or crane to read the image's config generation"
  fi
  case "$g" in ''|*[!0-9]*) g=0 ;; esac
  echo "$g"
}

# The config's top-level config_generation (0 when absent).
config_generation() {
  local g
  g=$(sed -n 's/^config_generation:[[:space:]]*\([0-9][0-9]*\)[[:space:]]*\(#.*\)\{0,1\}$/\1/p' "$1" | head -1)
  [ "$(grep -c '^config_generation:' "$1" || true)" -le 1 ] || die "config $1 sets config_generation more than once"
  echo "${g:-0}"
}

IG=$(image_generation "$IMAGE")
CG=$(config_generation "$CONFIG")
echo "relay-release: image $IMAGE runs config generation $IG; config $CONFIG is generation $CG"
if [ "$IG" != "$CG" ]; then
  echo "relay-release: REFUSED: image generation $IG and config generation $CG differ. Roll the image and the config of one release together (a rollback takes the old config with the old image)." >&2
  exit 2
fi
[ "$cmd" = check ] && { echo "relay-release: check passed"; exit 0; }
[ "$cmd" = apply ] || die "usage: relay-release.sh check|apply ..."
[ -n "$NS" ] && [ -n "$DEP" ] && [ -n "$CONTAINER" ] && [ -n "$VOLUME" ] || die "apply needs --namespace --deployment --container --config-volume"

SUM=$(sha256sum "$CONFIG" | cut -c1-10)
CM="$PREFIX-$SUM"
K() { if [ "$DRY" = 1 ]; then echo "+ kubectl $*"; else kubectl "$@"; fi; }
K -n "$NS" create configmap "$CM" --from-file=relay.yaml="$CONFIG" --dry-run=client -o yaml \
  | { if [ "$DRY" = 1 ]; then cat >/dev/null; echo "+ kubectl -n $NS apply -f - (configmap $CM)"; else kubectl -n "$NS" apply -f -; fi; }
PATCH='{"spec":{"template":{"metadata":{"annotations":{"lightgate.relay/config-generation":"'$CG'","lightgate.relay/config-sha":"'$SUM'"}},'
PATCH+='"spec":{"containers":[{"name":"'$CONTAINER'","image":"'$IMAGE'"}],"volumes":[{"name":"'$VOLUME'","configMap":{"name":"'$CM'"}}]}}}}'
K -n "$NS" patch deployment "$DEP" --type strategic -p "$PATCH"
K -n "$NS" rollout status deployment "$DEP" --timeout=10m
echo "relay-release: $DEP runs $IMAGE with $CM (generation $CG)"
