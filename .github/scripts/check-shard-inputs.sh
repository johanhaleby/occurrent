#!/usr/bin/env bash
# Fails when a test source names the directory of another module and the map has no entry for it.
#
# select-ci-shards.sh picks shards from Maven's reactor, which only knows what a module declares as a
# dependency. A test that reads another module's files from the checkout, as NewIdStepCopiesTest reads
# the projection DSL sources, depends on that module without saying so, so a change there would skip
# the shard that runs the test. Such a read is recorded as "inputs" on the shard that owns the test in
# .github/shards.json, and the selector then picks that shard for a change under the path.
#
# This finds the reads by what a test source spells out. That is a module directory that is not the
# test's own module, not a parent or a child of it, and not preceded by a character that makes it part
# of a longer path or a URL, with a leading ../ allowed. A line that is a comment is skipped, since a javadoc that
# points at another module reads nothing. A module split between shards by class needs the input on each
# of them, because the check cannot tell which half runs the test. A path assembled from pieces is not
# found by name, so a test that walks up to the repository root has to be listed in
# .github/root-readers.txt, and the check fails on one that is not. A path under doc/ that a test names
# is checked the same way, further down.
#
#   SHARDS_FILE the shard map, default .github/shards.json
set -euo pipefail

shards_file="${SHARDS_FILE:-.github/shards.json}"

# Modules with code. An aggregator holds no source, so a path that names one names a module under it too.
dirs=()
while IFS= read -r pom; do
  d="$(dirname "$pom")"
  [[ "$d" == "." ]] && continue
  grep -q '<packaging>pom</packaging>' "$pom" && continue
  dirs+=("$d")
done < <(git ls-files '*pom.xml')

alternatives=""
for d in "${dirs[@]}"; do alternatives+="${d//./\\.}|"; done
alternatives="${alternatives%|}"

in_list() {
  local needle="$1" item
  shift
  for item in "$@"; do [[ "$item" == "$needle" ]] && return 0; done
  return 1
}

pattern="(^|[^A-Za-z0-9_./-]|\.\./)($alternatives)/"
status=0
reads=0
seen=""
rc=0
# Whole lines, so that a javadoc or a comment that points at another module is not taken for a read.
found="$(git grep -nE "$pattern" -- ':(glob)**/src/test/**')" || rc=$?
if [[ $rc -gt 1 ]]; then
  echo "::error::git grep failed while looking for the module directories named by test sources."
  exit 1
fi

while IFS= read -r line; do
  [[ -z "$line" ]] && continue
  file="${line%%:*}"
  rest="${line#*:}"
  text="${rest#*:}"
  [[ "$text" =~ ^[[:space:]]*(\*|//|/\*) ]] && continue
  m="${file%%/src/test/*}"
  matches=""
  mrc=0
  matches="$(grep -oE "$pattern" <<<"$text")" || mrc=$?
  if [[ $mrc -ne 0 ]]; then
    echo "::error::$file has a line that git grep matched and grep could not extract a module directory from, so the scan cannot be trusted."
    status=1
    continue
  fi
  while IFS= read -r match; do
    d="${match%/}"
    d="${d##*../}"
    in_list "$d" "${dirs[@]}" || d="${d:1}"
    # The test's own module, and the modules above and below it, are not another module's files.
    [[ "$d" == "$m" || "$d" == "$m"/* || "$m" == "$d"/* ]] && continue
    key="$m $d"
    [[ "$seen" == *$'\n'"$key"$'\n'* ]] && continue
    seen+=$'\n'"$key"$'\n'
    reads=$((reads + 1))
    # Every shard that runs the module has to list it, since a module split by class runs the test in only one of them.
    unmapped="$(jq -r --arg m "$m" --arg d "$d" '
      [.[]
       | select(.paths | split(" ") | any(. as $p | $m == $p or ($m | startswith($p + "/"))))
       | select(((.inputs // "") | split(" ") | any(. as $p | $p != "" and ($d == $p or ($d | startswith($p + "/"))))) | not)
       | .name
      ] | join(" ")' "$shards_file")"
    owners="$(jq -r --arg m "$m" '[.[] | select(.paths | split(" ") | any(. as $p | $m == $p or ($m | startswith($p + "/"))))] | length' "$shards_file")"
    if [[ -n "$unmapped" || "$owners" -eq 0 ]]; then
      echo "::error::$file names $d, which is outside its module $m, and these shards that run $m do not list $d under \"inputs\" in .github/shards.json: ${unmapped:-none own $m}. A change to $d would not select every shard that could run the test."
      status=1
    else
      echo "$m reads $d: listed under inputs"
    fi
  done <<<"$matches"
done <<<"$found"

# A test that walks up to the repository root builds its paths at run time, so the scan above cannot
# see what it reads. Each such file is listed, with what it reads, in .github/root-readers.txt, and a new
# one is a decision to take there.
walkers_file="${ROOT_READERS_FILE:-.github/root-readers.txt}"
wrc=0
walkers="$(git grep -lE 'user\.dir|Path\.of\(""\)|Paths\.get\(""\)|repositoryRoot\(\)' -- ':(glob)**/src/test/**')" || wrc=$?
if [[ $wrc -gt 1 ]]; then
  echo "::error::git grep failed while looking for tests that walk up to the repository root."
  exit 1
fi
while IFS= read -r walker; do
  [[ -z "$walker" ]] && continue
  if ! grep -qxF "$walker" "$walkers_file"; then
    echo "::error::$walker walks up to the repository root, so what it reads cannot be found by name, and it is not listed in $walkers_file. Add it there with what it reads, and list every module it reads as an input in .github/shards.json."
    status=1
  fi
done <<<"$walkers"

# Nothing under doc/ selects a shard unless a shard lists it as an input, see .github/unread-by-tests.txt. A test
# that names a path under doc/ either reads it, and then the shard that runs the test lists it, or only mentions
# it, in a message or an expected output, and then the test is listed in .github/doc-mentions.txt. A URL is not
# a mention, and neither is a line that is a comment. Naming a path is the only way this finds a read, so a test
# that assembles the path at run time is found as a walker above.
mentions_file="${DOC_MENTIONS_FILE:-.github/doc-mentions.txt}"
doc_pattern='(^|[^A-Za-z0-9_./-]|\.\./)doc/[A-Za-z0-9_./-]*'
doc_reads=0
drc=0
doc_found="$(git grep -nE "$doc_pattern" -- ':(glob)**/src/test/**')" || drc=$?
if [[ $drc -gt 1 ]]; then
  echo "::error::git grep failed while looking for the doc files named by test sources."
  exit 1
fi
while IFS= read -r line; do
  [[ -z "$line" ]] && continue
  file="${line%%:*}"
  rest="${line#*:}"
  text="${rest#*:}"
  [[ "$text" =~ ^[[:space:]]*(\*|//|/\*) ]] && continue
  grep -qxF "$file" "$mentions_file" && continue
  m="${file%%/src/test/*}"
  matches=""
  mrc=0
  matches="$(grep -oE "$doc_pattern" <<<"$text")" || mrc=$?
  if [[ $mrc -ne 0 ]]; then
    echo "::error::$file has a line that git grep matched and grep could not extract a doc path from, so the scan cannot be trusted."
    status=1
    continue
  fi
  while IFS= read -r match; do
    path="doc/${match#*doc/}"
    while [[ "$path" == *. ]]; do path="${path%.}"; done
    doc_reads=$((doc_reads + 1))
    unmapped="$(jq -r --arg m "$m" --arg d "$path" '
      [.[]
       | select(.paths | split(" ") | any(. as $p | $m == $p or ($m | startswith($p + "/"))))
       | select(((.inputs // "") | split(" ") | any(. as $p | $p != "" and ($d == $p or ($d | startswith($p + "/"))))) | not)
       | .name
      ] | join(" ")' "$shards_file")"
    owners="$(jq -r --arg m "$m" '[.[] | select(.paths | split(" ") | any(. as $p | $m == $p or ($m | startswith($p + "/"))))] | length' "$shards_file")"
    if [[ -n "$unmapped" || "$owners" -eq 0 ]]; then
      echo "::error::$file names $path, and these shards that run $m do not list it under \"inputs\" in .github/shards.json: ${unmapped:-none own $m}. If the test opens the file, list it there, so a change to it selects the shard. If the test only names it in a message or an expected output, list $file in $mentions_file."
      status=1
    else
      echo "$m reads $path: listed under inputs"
    fi
  done <<<"$matches"
done <<<"$doc_found"

if [[ "$status" -eq 0 ]]; then
  echo "Every doc path that a test names is an input of the shard that runs it, or the test is listed as one that only mentions it ($doc_reads checked)."
  echo "Every module directory that a test names outside its own module is listed as an input of the shard that runs the test ($reads read(s) checked)."
fi
exit "$status"
