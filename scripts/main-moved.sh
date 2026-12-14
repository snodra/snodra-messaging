#!/bin/sh
# Whether main moved past a commit in a way that a newer CI run will release. Run from a clone of this repository:
#
#   scripts/main-moved.sh <sha> <main-sha>
#
# Exits 0 when main moved (a newer push's run releases), 1 when it did not, 2 on an error.
#
# It did not move when <main-sha> is <sha>, or when every commit after <sha> up to <main-sha> is a commit the release
# workflow made itself: authored by github-actions[bot], one parent, and the subject `docs: install lines at X.Y.Z`
# (scripts/readme-versions.sh). Such a commit is pushed with GITHUB_TOKEN and starts no workflow, so a run that took it
# for a newer push would leave <sha> unreleased until some unrelated later push. Anything else after <sha> (a human
# commit, even one with the same subject; a merge; a history that no longer holds <sha>) counts as moved.
#
# <main-sha> is fetched from origin when the clone does not have it.
set -eu

sha=${1:-}
main=${2:-}
if [ -z "$sha" ] || [ -z "$main" ] || [ $# -ne 2 ]; then
  echo "usage: $0 <sha> <main-sha>" >&2
  exit 2
fi

bot_name='github-actions[bot]'
bot_email='41898282+github-actions[bot]@users.noreply.github.com'

if ! sha=$(git rev-parse -q --verify "$sha^{commit}"); then
  echo "main-moved: $1 is not a commit here" >&2
  exit 2
fi
if ! git cat-file -e "$main^{commit}" 2>/dev/null; then
  git fetch -q origin main || true
fi
if ! main=$(git rev-parse -q --verify "$main^{commit}"); then
  echo "main-moved: $2 is not a commit here, nor on origin's main" >&2
  exit 2
fi

[ "$main" = "$sha" ] && exit 1

# A main that no longer holds the commit moved (a rewritten history).
git merge-base --is-ancestor "$sha" "$main" || exit 0

# Fields separated by a tab: author name, author email, parents, subject.
git log --format='%an%x09%ae%x09%P%x09%s' "$sha..$main" | awk -F '\t' -v name="$bot_name" -v email="$bot_email" '
  {
    n = n + 1
    if ($1 != name || $2 != email || split($3, parents, " ") != 1 ||
        $4 !~ /^docs: install lines at (0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$/) moved = 1
  }
  END { exit (n > 0 && !moved) ? 1 : 0 }'
