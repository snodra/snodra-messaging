#!/bin/sh
# Tests for readme-versions.sh against copies of this repository's READMEs: sh scripts/readme-versions.test.sh
set -u
root=$(cd "$(dirname "$0")/.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
failed=0

fail() {
  echo "FAIL $*"
  failed=1
}

# The READMEs: the repository's and every published module's.
modules=""
for build in "$root"/*/build.gradle.kts; do
  grep -q 'maven-publish' "$build" || continue
  m=${build%/build.gradle.kts}
  modules="$modules ${m##*/}"
done
nmodules=$(echo $modules | wc -w | tr -d ' ')

mkdir -p "$work/scripts"
cp "$root/README.md" "$work/"
cp "$root/scripts/readme-versions.sh" "$work/scripts/"
for m in $modules; do
  mkdir "$work/$m"
  cp "$root/$m/build.gradle.kts" "$root/$m/README.md" "$work/$m/"
done
cd "$work" || exit 1
readmes="README.md"
for m in $modules; do readmes="$readmes $m/README.md"; done

[ "$nmodules" -ge 7 ] && echo "ok   $nmodules published modules" || fail "only $nmodules published modules:$modules"

if sh scripts/readme-versions.sh 9.9.9; then echo "ok   it runs"; else fail "it runs"; fi

# Every README's install lines name the new version, none names another, and only those lines changed.
for r in $readmes; do
  n=$(grep -cE '^[[:space:]]*val snodraVersion = "9\.9\.9"$' "$r")
  other=$(grep -E '^[[:space:]]*val snodraVersion' "$r" | grep -vcE '= "9\.9\.9"$')
  [ "$n" -ge 1 ] && [ "$other" -eq 0 ] && echo "ok   $r install lines" || fail "$r install lines ($n new, $other other)"
  before=$(grep -cE '^[[:space:]]*val snodraVersion = "[0-9]+\.[0-9]+\.[0-9]+"$' "$root/$r")
  changed=$(diff "$root/$r" "$r" | grep -c '^>')
  if grep -qE '^[[:space:]]*val snodraVersion = "9\.9\.9"$' "$root/$r"; then
    echo "ok   $r already at 9.9.9"
  elif [ "$changed" -eq "$before" ]; then
    echo "ok   $before lines in $r"
  else
    fail "$changed lines changed in $r, want $before"
  fi
done

# Running it again with the same version changes nothing, and succeeds.
for r in $readmes; do cp "$r" "$r.before"; done
if sh scripts/readme-versions.sh 9.9.9; then echo "ok   a second run runs"; else fail "a second run runs"; fi
for r in $readmes; do
  diff -q "$r.before" "$r" >/dev/null && echo "ok   a second run keeps $r" || fail "a second run changed $r"
  rm -f "$r.before"
done

snapshot() { cat $readmes | cksum; }

# A failed run writes nothing: not the READMEs prepared before the failure, and no temporary file.
last=${modules##* }
cp "$last/README.md" last.good
grep -v 'val snodraVersion' last.good >"$last/README.md"
before=$(snapshot)
if sh scripts/readme-versions.sh 9.9.10 2>/dev/null; then
  fail "a README without an install line fails"
else
  echo "ok   a README without an install line fails"
fi
[ "$(snapshot)" = "$before" ] && echo "ok   a failed run writes nothing" || fail "a failed run changed files"
left=$(find . -name '*.tmp' -o -name '*.next' | head -1)
[ -z "$left" ] && echo "ok   a failed run leaves no temporary file" || fail "a failed run left $left"
cp last.good "$last/README.md"

# An install line of another form (no version, a variable, a trailing comment) fails the run.
cp README.md readme.good
for bad in 'val snodraVersion = "0.11.+"' 'val snodraVersion = version' 'val snodraVersion = "1.2.3" // latest'; do
  cp readme.good README.md
  printf '\n```kotlin\n%s\n```\n' "$bad" >>README.md
  before=$(snapshot)
  if sh scripts/readme-versions.sh 9.9.11 2>/dev/null; then
    fail "the install line '$bad' fails"
  elif [ "$(snapshot)" = "$before" ]; then
    echo "ok   the install line '$bad' fails"
  else
    fail "the install line '$bad' changed files"
  fi
done
cp readme.good README.md

# A missing README fails the run.
mv "$last/README.md" last.moved
if sh scripts/readme-versions.sh 9.9.12 2>/dev/null; then fail "a missing README fails"; else echo "ok   a missing README fails"; fi
mv last.moved "$last/README.md"

# A killed run's leftovers are removed before anything is read, never taken as input.
printf 'stale\n' >README.md.next
printf 'stale\n' >"$last/README.md.tmp"
if sh scripts/readme-versions.sh 9.9.13; then echo "ok   it runs over leftovers"; else fail "it runs over leftovers"; fi
grep -q '^stale$' README.md && fail "a leftover became README.md" || echo "ok   a leftover is not read"
left=$(find . -name '*.tmp' -o -name '*.next' | head -1)
[ -z "$left" ] && echo "ok   no leftover remains" || fail "$left remains"

# Only N.N.N is a version; nothing is written for anything else.
before=$(snapshot)
for bad in 1.x 0.7 1..2 . 0.07.0 1.2.3.4 v1.2.3 '' '1.2.3
4.5.6'; do
  if sh scripts/readme-versions.sh "$bad" 2>/dev/null; then
    fail "the version '$bad' is refused"
  elif [ "$(snapshot)" = "$before" ]; then
    echo "ok   the version '$bad' is refused"
  else
    fail "the version '$bad' changed files"
  fi
done

exit $failed
