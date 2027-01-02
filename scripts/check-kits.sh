#!/usr/bin/env bash
# Refuse a deploy kit that changes the Go relay outside relay-release.sh.
#
# relay-release.sh is the only check that an image and a config are of the
# same generation (see its header). A kit that patches the relay Deployment,
# applies its config, or restarts it onto a changed ConfigMap with kubectl
# directly skips that check. This scans a kit directory (read-only) and
# lists every such step; a CI job or pre-commit hook in the deploy repo runs
# it and refuses the change on exit 2.
#
#   check-kits.sh DIR [--deployment NAME] [--configmap NAME]
#
# It flags, in any file under DIR:
#   - a kubectl patch / apply / set image / edit / replace of the relay
#     Deployment or its config ConfigMap, or a rollout restart of the relay;
#   - a Deployment manifest or patch for the relay that sets an image.
# A line that runs relay-release.sh is never flagged.
# Exit: 0 clean, 2 bypasses listed, 1 usage error.
set -euo pipefail

DIR=${1:-}; shift || true
DEP=relay CM=relay-config
while [ $# -gt 0 ]; do
  case "$1" in
    --deployment) DEP=$2; shift 2 ;;
    --configmap) CM=$2; shift 2 ;;
    *) echo "check-kits: unknown argument $1" >&2; exit 1 ;;
  esac
done
[ -n "$DIR" ] && [ -d "$DIR" ] || { echo "usage: check-kits.sh DIR [--deployment NAME] [--configmap NAME]" >&2; exit 1; }

target="(deployment[s]?[ /]+${DEP}([^a-zA-Z0-9-]|$)|deploy/${DEP}([^a-zA-Z0-9-]|$)|${CM}([^a-zA-Z0-9-]|$))"
verb="kubectl[^|;&]*[[:space:]](patch|apply|set[[:space:]]+image|edit|replace|rollout[[:space:]]+restart)[[:space:]]"
found=0
while IFS= read -r line; do
  case "$line" in *relay-release.sh*) continue ;; esac
  echo "bypass: $line"
  found=1
done < <(grep -rnIE "${verb}.*${target}" "$DIR" || true)

# A relay Deployment manifest or patch that sets an image.
while IFS= read -r f; do
  if grep -qE "^kind:[[:space:]]*Deployment" "$f" && grep -qE "^[[:space:]]*name:[[:space:]]*${DEP}[[:space:]]*$" "$f" \
     && grep -qE "^[[:space:]]*image:" "$f"; then
    echo "bypass: $f: a ${DEP} Deployment manifest that sets an image (apply it only through relay-release.sh)"
    found=1
  fi
done < <(grep -rlIE "^[[:space:]]*image:" "$DIR" --include='*.yaml' --include='*.yml' || true)

[ $found -eq 0 ] && { echo "check-kits: no relay change outside relay-release.sh in $DIR"; exit 0; }
exit 2
