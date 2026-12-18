#!/usr/bin/env bash
#
# Regenerates THIRD_PARTY_LICENSES.txt from the Go dependencies of the exporter
# binary (./cmd/costmodel), using go-licenses (https://github.com/google/go-licenses):
#
#   go install github.com/google/go-licenses/v2@v2.0.1
#   ./tools/third-party-licenses.sh [output file]
#
# The output file defaults to THIRD_PARTY_LICENSES.txt in the repository root.
# A relative output path is resolved from the directory the script is run from.
# Build go-licenses with the same Go toolchain that builds this module, or it
# cannot tell standard library packages apart from dependencies.
set -o errexit
set -o nounset
set -o pipefail

out="${1:-}"
case "$out" in
  "" | /*) ;;
  *) out="$PWD/$out" ;;
esac
cd "$(dirname "$0")/.."
out="${out:-THIRD_PARTY_LICENSES.txt}"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

separator='--------------------------------- (separator) ----------------------------------'

# One line per library and licence: name, version, SPDX ID and path to the licence
# file, separated by the ASCII unit separator so that empty fields are kept.
sep=$'\x1f'
printf '{{ range . }}{{ .Name }}%s{{ .Version }}%s{{ .LicenseName }}%s{{ .LicensePath }}\n{{ end }}' "$sep" "$sep" "$sep" > "$tmp/report.tmpl"
go-licenses report ./cmd/costmodel \
  --ignore github.com/opencost/opencost \
  --template "$tmp/report.tmpl" > "$tmp/report.tsv"
LC_ALL=C sort -u "$tmp/report.tsv" > "$tmp/sorted.tsv"

name=""
version=""
path=""
licenses=()

emit() {
  # go-licenses reports the path as "Unknown" when it cannot classify the
  # licence; fall back to the licence file at the root of the library's module.
  local file="$path"
  if [ ! -f "$file" ]; then
    file=""
    local moddir candidate
    moddir="$(go list -f '{{with .Module}}{{.Dir}}{{end}}' "$name" 2>/dev/null || true)"
    for candidate in LICENSE LICENSE.txt LICENSE.md COPYING; do
      if [ -n "$moddir" ] && [ -f "$moddir/$candidate" ]; then
        file="$moddir/$candidate"
        break
      fi
    done
  fi

  # go-licenses could not classify the fallback file, so its text is written
  # below under an SPDX LicenseRef instead of the name "Unknown".
  if [ "${licenses[*]}" = "Unknown" ] && [ -n "$file" ]; then
    licenses=("LicenseRef-unclassified")
  fi
  printf '%s\n' "${licenses[@]}" >> "$tmp/types.txt"

  printf '%s\n\n' "$separator"
  printf '== Dependency\n%s\n\n' "$name"
  if [ -n "$version" ]; then
    printf '== Version\n%s\n\n' "$version"
  fi
  printf '== License Type\n'
  printf 'SPDX:%s\n' "${licenses[@]}"
  printf '\n'

  if [ -n "$file" ] && [ -f "$file" ]; then
    printf '== License Text\n'
    cat "$file"
    printf '\n'
    local notice
    for notice in NOTICE NOTICE.txt NOTICE.md; do
      if [ -f "$(dirname "$file")/$notice" ]; then
        printf '== Notices\n'
        cat "$(dirname "$file")/$notice"
        printf '\n'
      fi
    done
  fi
}

# Write the dependency sections first, so that the licence list below shows the
# labels they use.
: > "$tmp/types.txt"
{
  while IFS="$sep" read -r lib_name lib_version lib_license lib_path; do
    if [ "$lib_name" != "$name" ]; then
      if [ -n "$name" ]; then
        emit
      fi
      name="$lib_name"
      version="$lib_version"
      path="$lib_path"
      licenses=()
    fi
    licenses+=("$lib_license")
  done < "$tmp/sorted.tsv"
  if [ -n "$name" ]; then
    emit
  fi
} > "$tmp/dependencies.txt"

{
  printf -- '------------------------------ Top-Level License -------------------------------\n'
  printf 'SPDX:Apache-2.0\n\n'
  printf -- '----------------------------------- Notices ------------------------------------\n'
  cat NOTICE
  printf '\n'
  printf -- '----------------------------------- Licenses -----------------------------------\n'
  LC_ALL=C sort -u "$tmp/types.txt" | sed 's/^/-  /'
  printf '\n'
  cat "$tmp/dependencies.txt"
} > "$out"
