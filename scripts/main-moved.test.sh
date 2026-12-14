#!/bin/sh
# Tests for main-moved.sh against scratch repositories: sh scripts/main-moved.test.sh
set -u
script="$(cd "$(dirname "$0")" && pwd)/main-moved.sh"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
failed=0

bot_name='github-actions[bot]'
bot_email='41898282+github-actions[bot]@users.noreply.github.com'

# commit AUTHOR-NAME AUTHOR-EMAIL SUBJECT: a commit on the current branch; prints its hash.
commit() {
  # A file of its own per commit (the helper runs in a subshell), so branches merge without conflicts.
  f=$(mktemp ./file.XXXXXX)
  echo "$3" >"$f"
  git add "$f"
  GIT_AUTHOR_NAME=$1 GIT_AUTHOR_EMAIL=$2 GIT_COMMITTER_NAME=$1 GIT_COMMITTER_EMAIL=$2 git commit -q -m "$3"
  git rev-parse HEAD
}
human() { commit "Someone" "someone@example.com" "$1"; }
bot() { commit "$bot_name" "$bot_email" "$1"; }

# check NAME WANT SHA MAIN: WANT is moved, unmoved or error.
check() {
  sh "$script" "$3" "$4" >/dev/null 2>&1
  case $? in 0) got=moved ;; 1) got=unmoved ;; *) got=error ;; esac
  if [ "$got" = "$2" ]; then echo "ok   $1"; else echo "FAIL $1: want $2, got $got"; failed=1; fi
}

cd "$work" || exit 1
git init -q -b main repo
cd repo || exit 1
base=$(human "feat: the base")
z=$(human "fix: the commit under release")

check "main is the commit" unmoved "$z" "$z"

git checkout -q -b one "$z"
y=$(bot "docs: install lines at 0.12.0")
check "only the bot's install-line commit after it" unmoved "$z" "$y"

y2=$(bot "docs: install lines at 0.12.1")
check "two bot install-line commits after it" unmoved "$z" "$y2"

h=$(human "feat: a newer push")
check "a bot commit, then a human one" moved "$z" "$h"

git checkout -q -b two "$z"
fake=$(commit "Someone" "someone@example.com" "docs: install lines at 0.12.0")
check "a human commit with the bot's subject" moved "$z" "$fake"

git checkout -q -b three "$z"
odd=$(bot "docs: install lines at 0.12")
check "a bot commit with another subject" moved "$z" "$odd"

git checkout -q -b four "$z"
other=$(bot "chore: something else")
check "a bot commit that is not an install-line commit" moved "$z" "$other"

git checkout -q -b five "$z"
nameonly=$(commit "$bot_name" "someone@example.com" "docs: install lines at 0.12.0")
check "the bot's name with another email" moved "$z" "$nameonly"

git checkout -q -b six "$z"
y3=$(bot "docs: install lines at 0.12.0")
git checkout -q -b side "$z"
s=$(human "fix: a side branch")
git checkout -q six
GIT_AUTHOR_NAME=$bot_name GIT_AUTHOR_EMAIL=$bot_email GIT_COMMITTER_NAME=$bot_name GIT_COMMITTER_EMAIL=$bot_email \
  git merge -q --no-ff -m "docs: install lines at 0.12.0" side
merge=$(git rev-parse HEAD)
check "a merge (even with the bot's subject)" moved "$z" "$merge"
: "$y3" "$s"

git checkout -q -b seven "$base"
rewritten=$(bot "docs: install lines at 0.12.0")
check "a main that no longer holds the commit" moved "$z" "$rewritten"

check "an unknown commit is an error" error "0000000000000000000000000000000000000000" "$z"
check "no arguments is an error" error "" ""

exit $failed
