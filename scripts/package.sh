#!/usr/bin/env sh
set -eu

if [ "$#" -lt 3 ]; then
  echo "usage: package.sh <binary> <target> <output-directory> [version]" >&2
  exit 2
fi

binary="$1"
target="$2"
output_directory="$3"
version="${4:-0.1.0-alpha.1}"
repository_root="$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)"
mkdir -p "$output_directory"
output_directory="$(CDPATH= cd -- "$output_directory" && pwd)"
package_name="srotara-server-v${version}-${target}"
staging="$output_directory/$package_name"
archive="$output_directory/$package_name.tar.gz"

rm -rf -- "$staging"
mkdir -p "$staging"
cp -- "$binary" "$staging/"
cp -- "$repository_root/LICENSE" "$staging/"
cp -- "$repository_root/THIRD_PARTY_NOTICES.md" "$staging/"
cp -- "$repository_root/README.md" "$staging/"
cp -- "$repository_root/config/srotara.example.yaml" "$staging/"
cp -- "$repository_root/config/srotara.production.example.yaml" "$staging/"
mkdir -p "$staging/docs"
for document in \
  installation.md \
  operations.md \
  platform-support.md \
  production-security.md \
  storage-format-v1.md \
  upgrade-compatibility.md
do
  cp -- "$repository_root/docs/$document" "$staging/docs/"
done
cp -R -- "$repository_root/operations" "$staging/"
if [ -d "$repository_root/artifacts/sbom" ]; then
  cp -R -- "$repository_root/artifacts/sbom" "$staging/"
fi
"$binary" --version > "$staging/VERSION.txt"
tar -C "$output_directory" -czf "$archive" "$package_name"
sha256sum "$archive" > "$archive.sha256"
printf '%s\n' "$archive"
