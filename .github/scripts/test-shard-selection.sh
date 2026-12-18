#!/usr/bin/env bash
# Runs select-ci-shards.sh and check-shard-inputs.sh against throwaway commits and fails when a case
# selects other shards than it should. The cases here are the ones that need no Maven, so a change that
# touches no module is judged without a reactor.
#
#   SHARDS_FILE the shard map, default .github/shards.json
#   UNREAD_FILE the files no test reads, default .github/unread-by-tests.txt
set -euo pipefail

repo="$(git rev-parse --show-toplevel)"
cd "$repo"
export SHARDS_FILE="$repo/${SHARDS_FILE:-.github/shards.json}"
export UNREAD_FILE="$repo/${UNREAD_FILE:-.github/unread-by-tests.txt}"
export ROOT_READERS_FILE="$repo/.github/root-readers.txt"
export DOC_MENTIONS_FILE="$repo/.github/doc-mentions.txt"
scratch="$(mktemp -d)"
trap 'git worktree remove --force "$scratch/wt" >/dev/null 2>&1 || true; rm -rf "$scratch"' EXIT

git worktree add --detach "$scratch/wt" HEAD >/dev/null
base="$(git -C "$scratch/wt" rev-parse HEAD)"
adr="$(git ls-files 'doc/architecture/decisions/*.md' | head -1)"
all="$(jq -r 'map(.name) | sort | join(",")' "$SHARDS_FILE")"
failures=0

# Starts from the base commit, appends a line to each given file, commits, and prints the selected shards sorted
select_after() {
  git -C "$scratch/wt" reset -q --hard "$base"
  local f
  for f in "$@"; do
    mkdir -p "$scratch/wt/$(dirname "$f")"
    echo "changed" >>"$scratch/wt/$f"
  done
  git -C "$scratch/wt" add -A
  git -C "$scratch/wt" -c user.name=t -c user.email=t@t commit -q -m change
  : >"$scratch/out"
  (cd "$scratch/wt" && EVENT_NAME=pull_request REF=refs/heads/topic BASE_REF="$base" GITHUB_OUTPUT="$scratch/out" \
    bash "$repo/.github/scripts/select-ci-shards.sh" >/dev/null)
  sed -n 's/^shards=//p' "$scratch/out" | jq -r 'map(.name) | sort | join(",")'
}

expect() {
  local label="$1" want="$2" got
  shift 2
  got="$(select_after "$@")"
  if [[ "$got" == "$want" ]]; then
    echo "ok   $label -> ${got:-no shard}"
  else
    echo "FAIL $label: wanted '${want:-no shard}', got '${got:-no shard}'"
    failures=$((failures + 1))
  fi
}

expect "an ADR selects no shard" "" "$adr"
expect "the runbooks select no shard" "" doc/runbooks/position-backfill.md doc/runbooks/update-event-repair.md
expect "an ADR and the readme select no shard" "" "$adr" README.md
expect "the upgrade guide selects the shards that read it" "dsl,framework" doc/migration/upgrading-to-0.35.0.md
expect "an older upgrade guide selects the shard that could be linked to it" "framework" doc/migration/upgrading-to-0.34.0.md
expect "AGENTS.md selects the shard that reads it" "framework" AGENTS.md
expect "an ADR and the upgrade guide select what the guide selects" "dsl,framework" "$adr" doc/migration/upgrading-to-0.35.0.md
expect "an unlisted file outside every module selects every shard" "$all" some-new-root-file.txt
expect "an ADR and an unlisted root file select every shard" "$all" "$adr" some-new-root-file.txt

# A test that names a doc file has to be listed as a reader or a mention, or check-shard-inputs.sh fails
guard() {
  git -C "$scratch/wt" reset -q --hard "$base"
  local dir="$scratch/wt/subscription/core/src/test/java/org/occurrent/subscription/internal"
  printf '%s\n' "class FixtureReadsDoc {" "    static final String P = \"$1\";" "}" >"$dir/FixtureReadsDoc.java"
  git -C "$scratch/wt" add -A
  (cd "$scratch/wt" && bash "$repo/.github/scripts/check-shard-inputs.sh" >"$scratch/guard.txt" 2>&1) && return 0 || return 1
}

if guard "doc/architecture/decisions/0001-x.md"; then
  echo "FAIL a test that newly names a doc file passed the guard"
  failures=$((failures + 1))
else
  echo "ok   a test that newly names a doc file fails the guard"
fi
if guard "https://github.com/johanhaleby/occurrent/blob/main/doc/architecture/decisions/0001-x.md"; then
  echo "ok   a test that names a doc file in a URL passes the guard"
else
  echo "FAIL a URL in a test failed the guard"
  failures=$((failures + 1))
fi

[[ "$failures" -eq 0 ]] || { echo "$failures case(s) failed"; exit 1; }
echo "Every case passed."
