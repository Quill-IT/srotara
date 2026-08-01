#!/usr/bin/env bash
set -euo pipefail

usage() {
  echo "usage: $0 --product NAME --version VERSION --image IMAGE@sha256:DIGEST --source-url URL --cpus 2|4 --memory 8g|16g --port HOST:CONTAINER --output-dir DIR [-- command ...]" >&2
  exit 2
}

product=""
version=""
image=""
source_url=""
cpus=""
memory=""
port=""
output_dir=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --product) product="$2"; shift 2 ;;
    --version) version="$2"; shift 2 ;;
    --image) image="$2"; shift 2 ;;
    --source-url) source_url="$2"; shift 2 ;;
    --cpus) cpus="$2"; shift 2 ;;
    --memory) memory="$2"; shift 2 ;;
    --port) port="$2"; shift 2 ;;
    --output-dir) output_dir="$2"; shift 2 ;;
    --) shift; break ;;
    *) usage ;;
  esac
done
command=("$@")

[[ "$(uname -s)" == "Linux" ]] || { echo "Linux is required for authoritative peer runs" >&2; exit 1; }
[[ -n "$product" && -n "$version" && -n "$source_url" && -n "$output_dir" ]] || usage
[[ "$image" =~ @sha256:[0-9a-fA-F]{64}$ ]] || { echo "peer image must be pinned by sha256 digest" >&2; exit 1; }
[[ "$cpus" == "2" || "$cpus" == "4" ]] || usage
[[ "$memory" == "8g" || "$memory" == "16g" ]] || usage
[[ "$port" =~ ^[0-9]+:[0-9]+$ ]] || usage
command -v docker >/dev/null || { echo "docker is required" >&2; exit 1; }

mkdir -p "$output_dir"
docker pull "$image"
resolved_id="$(docker image inspect "$image" --format '{{.Id}}')"
container_name="srotara-phase0-${product//[^a-zA-Z0-9_.-]/-}"

{
  echo "product: $product"
  echo "exact_version: $version"
  echo "image_reference: $image"
  echo "resolved_image_id: $resolved_id"
  echo "public_source: $source_url"
  echo "cpus: $cpus"
  echo "memory: $memory"
  echo "port: $port"
  printf 'command:'
  printf ' %q' "${command[@]}"
  echo
} > "$output_dir/$product-run-metadata.yaml"

docker run --rm --name "$container_name" --cpus "$cpus" --memory "$memory" \
  --publish "$port" "$image" "${command[@]}"
