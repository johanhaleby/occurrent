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
# of a longer path or a URL. A line that is a comment is skipped, since a javadoc that points at another module reads
# nothing. A path assembled from pieces is not found, so a test that does that has to be listed by hand.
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

pattern="(^|[^A-Za-z0-9_./-])($alternatives)/"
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
  while IFS= read -r match; do
    d="${match%/}"
    in_list "$d" "${dirs[@]}" || d="${d:1}"
    # The test's own module, and the modules above and below it, are not another module's files.
    [[ "$d" == "$m" || "$d" == "$m"/* || "$m" == "$d"/* ]] && continue
    key="$m $d"
    [[ "$seen" == *$'\n'"$key"$'\n'* ]] && continue
    seen+=$'\n'"$key"$'\n'
    reads=$((reads + 1))
    mapped="$(jq -r --arg m "$m" --arg d "$d" '
      [.[]
       | select(.paths | split(" ") | any(. as $p | $m == $p or ($m | startswith($p + "/"))))
       | select((.inputs // "") | split(" ") | any(. as $p | $p != "" and ($d == $p or ($d | startswith($p + "/")))))
      ] | length' "$shards_file")"
    if [[ "$mapped" -eq 0 ]]; then
      echo "::error::$file names $d, which is outside its module $m, and no shard that runs $m lists $d under \"inputs\" in .github/shards.json, so a change to $d would not select it."
      status=1
    else
      echo "$m reads $d: listed under inputs"
    fi
  done < <(grep -oE "$pattern" <<<"$text")
done <<<"$found"

if [[ "$status" -eq 0 ]]; then
  echo "Every module directory that a test names outside its own module is listed as an input of the shard that runs the test ($reads read(s) checked)."
fi
exit "$status"
