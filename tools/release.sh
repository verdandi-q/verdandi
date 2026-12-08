#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat >&2 <<'USAGE'
usage: tools/release.sh [--profile release|dev] [--out DIR] [--no-image] [--dry-run]
USAGE
}

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$ROOT"

PROFILE=release
OUT=""
NO_IMAGE=0
DRY=0

while (($#)); do
  case $1 in
    --profile)
      [[ $# -ge 2 ]] || { usage; exit 2; }
      PROFILE=$2
      shift 2
      ;;
    --out)
      [[ $# -ge 2 ]] || { usage; exit 2; }
      OUT=$2
      shift 2
      ;;
    --no-image)
      NO_IMAGE=1
      shift
      ;;
    --dry-run)
      DRY=1
      shift
      ;;
    -h | --help)
      usage
      exit 0
      ;;
    *)
      echo "release: unknown argument: $1" >&2
      usage
      exit 2
      ;;
  esac
done

workspace_version() {
  awk '
    /^\[workspace\.package\]/ { section = 1; next }
    /^\[/ { section = 0 }
    section && /^[[:space:]]*version[[:space:]]*=/ {
      line = $0
      sub(/^[^=]*=[[:space:]]*/, "", line)
      gsub(/[\047"]/, "", line)
      sub(/[[:space:]]+$/, "", line)
      print line
      exit
    }
  ' "$ROOT/Cargo.toml"
}

VERSION=$(workspace_version)
if [[ -z $VERSION ]]; then
  echo "release: no workspace version in Cargo.toml" >&2
  exit 2
fi

case $PROFILE in
  release | dev) ;;
  *)
    echo "release: --profile must be release or dev, got: $PROFILE" >&2
    exit 2
    ;;
esac

if [[ -n ${CARGO:-} ]]; then
  CARGO_BIN=$CARGO
elif command -v cargo >/dev/null 2>&1; then
  CARGO_BIN=$(command -v cargo)
elif [[ -x ${HOME:-}/.cargo/bin/cargo ]]; then
  CARGO_BIN=${HOME:-}/.cargo/bin/cargo
else
  echo "release: cargo was not found; set CARGO or install cargo" >&2
  exit 2
fi

[[ -n $OUT ]] || OUT="target/dist/$VERSION"

if [[ $PROFILE == release ]]; then
  BIN_DIR=target/release
else
  BIN_DIR=target/debug
fi

if ((!NO_IMAGE && !DRY)); then
  if ! command -v docker >/dev/null 2>&1; then
    echo "release: docker was not found; re-run with --no-image to skip the image" >&2
    exit 2
  fi
fi

if ((DRY)); then
  printf 'tools/safety.sh heavy %q build --profile %q -p verdandi -p verdandi-ctl\n' "$CARGO_BIN" "$PROFILE"
elif [[ -n ${VERDANDI_SAFETY_HEAVY:-} ]]; then
  "$CARGO_BIN" build --profile "$PROFILE" -p verdandi -p verdandi-ctl
else
  tools/safety.sh heavy "$CARGO_BIN" build --profile "$PROFILE" -p verdandi -p verdandi-ctl
fi

if ((DRY)); then
  printf 'mkdir -p %q\n' "$OUT"
  printf 'cp %q %q\n' "$BIN_DIR/verdandi" "$OUT/verdandi"
  printf 'cp %q %q\n' "$BIN_DIR/verdandictl" "$OUT/verdandictl"
  printf '( cd %q && sha256sum verdandi verdandictl > SHA256SUMS )\n' "$OUT"
  printf '( cd %q && sha256sum -c SHA256SUMS )\n' "$OUT"
else
  mkdir -p "$OUT"
  cp "$BIN_DIR/verdandi" "$OUT/verdandi"
  cp "$BIN_DIR/verdandictl" "$OUT/verdandictl"
  (cd "$OUT" && sha256sum verdandi verdandictl >SHA256SUMS)
  (cd "$OUT" && sha256sum -c SHA256SUMS)
fi

if ((NO_IMAGE)); then
  image=skipped
else
  if ((DRY)); then
    printf 'docker build -f deploy/Dockerfile --build-arg VERSION=%s -t verdandi:%s .\n' "$VERSION" "$VERSION"
  else
    docker build -f deploy/Dockerfile --build-arg VERSION="$VERSION" -t "verdandi:$VERSION" .
  fi
  image="verdandi:$VERSION"
fi

echo "release $VERSION $PROFILE binaries=$OUT image=$image"
