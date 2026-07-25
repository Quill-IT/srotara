#!/usr/bin/env sh
set -eu

repository_root="$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)"
output="$repository_root/clients/python/generated"
mkdir -p "$output"
python3 -m grpc_tools.protoc \
  "-I$repository_root/proto" \
  "--python_out=$output" \
  "--grpc_python_out=$output" \
  "$repository_root/proto/srotara/v1/srotara.proto"

