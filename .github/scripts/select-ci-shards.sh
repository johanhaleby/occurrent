#!/usr/bin/env bash
# Picks the test shards a push needs, from the map in .github/shards.json.
#
#   EVENT_NAME  the GitHub event (push, workflow_dispatch)
#   REF         the pushed ref, for example refs/heads/main
#   BASE_REF    what a branch is compared against, default origin/main
#   MVN         extra Maven arguments, default "-B -ntp"
#   SHARDS_FILE the shard map, default .github/shards.json
#
# Prints shards=<json array> and has_shards=<true|false> to $GITHUB_OUTPUT (stdout when unset).
# Every doubt resolves to all shards. A skipped shard is a test that did not run, and a shard run
# in vain only costs minutes.
set -euo pipefail

shards_file="${SHARDS_FILE:-.github/shards.json}"
out="${GITHUB_OUTPUT:-/dev/stdout}"
base_ref="${BASE_REF:-origin/main}"

emit() {
  local json
  json="$(jq -c 'map(del(.note))' <<<"$1")"
  echo "shards=$json" >>"$out"
  if [[ "$(jq 'length' <<<"$json")" -gt 0 ]]; then
    echo "has_shards=true" >>"$out"
  else
    echo "has_shards=false" >>"$out"
  fi
}

summary() {
  echo "$*"
  if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then echo "$*" >>"$GITHUB_STEP_SUMMARY"; fi
}

all_shards() {
  summary "Running every shard: $1"
  emit "$(jq -c . "$shards_file")"
  exit 0
}

if [[ "${EVENT_NAME:?}" == "workflow_dispatch" || "${REF:?}" == "refs/heads/main" ]]; then
  all_shards "$EVENT_NAME on $REF always runs the full matrix."
fi

base="$(git merge-base "$base_ref" HEAD 2>/dev/null)" || all_shards "no merge base with $base_ref could be computed."

changed_modules=()
add_module() {
  local m
  for m in ${changed_modules[@]+"${changed_modules[@]}"}; do [[ "$m" == "$1" ]] && return 0; done
  changed_modules+=("$1")
}

while IFS= read -r file; do
  [[ -z "$file" ]] && continue
  # Markdown outside doc/ is read by no test, so a changelog edit does not widen the selection. Tests
  # do read files under doc/, such as doc/migration/upgrading-to-0.35.0.md. Those sit outside every
  # module and select every shard.
  [[ "$file" == *.md && "$file" != doc/* ]] && continue
  [[ "$file" == .github/* ]] && all_shards "$file is under .github/."
  [[ "$(basename "$file")" == "pom.xml" ]] && all_shards "$file is a pom.xml."
  dir="$(dirname "$file")"
  while [[ "$dir" != "." && ! -f "$dir/pom.xml" ]]; do dir="$(dirname "$dir")"; done
  [[ "$dir" == "." ]] && all_shards "$file is outside every module."
  grep -q '<packaging>pom</packaging>' "$dir/pom.xml" && all_shards "$file sits in the aggregator $dir, not in a module with code."
  add_module "$dir"
done < <(git diff --name-only --no-renames "$base" HEAD)

if [[ ${#changed_modules[@]} -eq 0 ]]; then
  summary "No module changed since $base, so no shard runs."
  emit '[]'
  exit 0
fi

summary "Changed modules: ${changed_modules[*]}"

# help:active-profiles names modules by artifactId, so map each pom back to its directory.
dir_map=""
while IFS= read -r pom; do
  id="$(awk '/<parent>/{p=1} /<\/parent>/{p=0; next} !p && /<artifactId>/ {gsub(/.*<artifactId>|<\/artifactId>.*/,""); print; exit}' "$pom")"
  dir_map+="$id"$'\t'"$(dirname "$pom")"$'\n'
done < <(git ls-files '*pom.xml')

# Sets listed_dirs to the directories of the modules Maven's own reactor selects with the given
# arguments, one per line. Fails when Maven fails or names a module no pom declares.
mvn_dirs() {
  local profiles ids id dir
  # shellcheck disable=SC2086
  profiles="$(mvn ${MVN:--B -ntp} "$@" help:active-profiles 2>&1)" || return 1
  ids="$(sed -nE "s/^Active Profiles for Project '[^:]+:([^:]+):.*/\1/p" <<<"$profiles" | sort -u)"
  [[ -z "$ids" ]] && return 1
  listed_dirs=""
  while IFS= read -r id; do
    dir="$(awk -F'\t' -v id="$id" '$1 == id {print $2; exit}' <<<"$dir_map")"
    [[ -z "$dir" ]] && return 1
    listed_dirs+="$dir"$'\n'
  done <<<"$ids"
}

# The names of the shards that list a directory or one of its parents, one per line.
shards_of() {
  jq -r --arg d "$1" '.[] | select(.paths | split(" ") | any(. as $p | $d == $p or ($d | startswith($p + "/")))) | .name' "$shards_file"
}

mvn_dirs || all_shards "Maven could not list the reactor."
reactor_dirs="$listed_dirs"

in_reactor=()
outside_reactor=()
for m in "${changed_modules[@]}"; do
  if grep -qxF "$m" <<<"$reactor_dirs"; then in_reactor+=("$m"); else outside_reactor+=("$m"); fi
done

shard_names=""
if [[ ${#in_reactor[@]} -gt 0 ]]; then
  pl="$(IFS=,; echo "${in_reactor[*]}")"
  # Maven's own reactor says what depends on a changed module, test scope included.
  mvn_dirs -pl "$pl" -amd || all_shards "Maven could not compute the dependents of $pl."
  while IFS= read -r dir; do
    [[ -d "$dir/src/test" ]] || continue
    found="$(shards_of "$dir")"
    [[ -z "$found" ]] && all_shards "$dir has tests and belongs to no shard."
    shard_names+="$found"$'\n'
  done <<<"$listed_dirs"
  # Modules built on their own with -f (the examples) are not in the reactor, so their
  # dependency on a changed module is invisible to Maven. Their shards run whenever any
  # reactor module changes.
  while IFS=$'\t' read -r id dir; do
    [[ -z "$dir" || ! -d "$dir/src/test" ]] && continue
    grep -qxF "$dir" <<<"$reactor_dirs" && continue
    shard_names+="$(shards_of "$dir")"$'\n'
  done <<<"$dir_map"
fi
for dir in ${outside_reactor[@]+"${outside_reactor[@]}"}; do
  shard_names+="$(shards_of "$dir")"$'\n'
done

names_json="$(printf '%s' "$shard_names" | jq -R . | jq -sc 'map(select(. != ""))')"
selected="$(jq -c --argjson names "$names_json" '[.[] | select(.name as $n | $names | index($n))]' "$shards_file")"
summary "Selected shards: $(jq -r 'map(.name) | join(", ")' <<<"$selected")"
emit "$selected"
