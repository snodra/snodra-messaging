#!/bin/sh
# Writes a released version into the install lines of every README of this repository. Run from the repository root:
#
#   scripts/readme-versions.sh 0.12.0
#
# The READMEs are README.md and the README.md of every published module (a directory whose build.gradle.kts applies
# maven-publish). Each names the version once per install block, `val snodraVersion = "X.Y.Z"`, and every coordinate
# takes it from there ($snodraVersion); ReadmeTest checks that they all name one version. No file holds the version and
# no release commit is made: the release workflow runs this after Maven Central took the version and pushes the result
# as `docs: install lines at X.Y.Z`.
#
# Fails, changing nothing, when a README has no install line or a `val snodraVersion` line of another form: every
# README is prepared as FILE.next first, and the prepared files are moved into place together at the end.
set -eu

version=${1:-}
# Strictly N.N.N without leading zeros, as next-version.sh computes it.
if ! printf '%s\n' "$version" | grep -Eqx '(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)' \
  || [ "$(printf '%s\n' "$version" | wc -l)" -ne 1 ]; then
  echo "usage: $0 X.Y.Z" >&2
  exit 2
fi

readmes="README.md"
for build in */build.gradle.kts; do
  grep -q 'maven-publish' "$build" || continue
  readmes="$readmes ${build%/build.gradle.kts}/README.md"
done

# A failure leaves files prepared, or half-written: they go too, so a failed run writes nothing.
cleanup() {
  for f in $readmes; do rm -f "$f.next" "$f.tmp"; done
}
trap cleanup EXIT
cleanup # a killed run's leftovers are never read as input

for readme in $readmes; do
  if [ ! -f "$readme" ]; then
    echo "readme-versions: $readme does not exist" >&2
    exit 1
  fi
  if ! awk -v v="$version" '
    /^[ \t]*val snodraVersion[ \t=]/ {
      if ($0 ~ /^[ \t]*val snodraVersion = "[0-9]+\.[0-9]+\.[0-9]+"$/) {
        sub(/"[0-9]+\.[0-9]+\.[0-9]+"/, "\"" v "\"")
        lines = lines + 1
      } else {
        bad = 1
      }
    }
    { print }
    END { exit !(lines > 0 && !bad) }' "$readme" >"$readme.tmp"; then
    echo "readme-versions: $readme has no install line of the form val snodraVersion = \"X.Y.Z\", or one of another form" >&2
    exit 1
  fi
  mv "$readme.tmp" "$readme.next"
done

for f in $readmes; do mv "$f.next" "$f"; done
