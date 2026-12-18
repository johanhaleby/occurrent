#!/usr/bin/env bash
# Picks the test shards a push needs, from the map in .github/shards.json.
#
#   EVENT_NAME  the GitHub event (push, workflow_dispatch)
#   REF         the pushed ref, for example refs/heads/main
#   BASE_REF    what a branch is compared against, default origin/main
#   BEFORE      the branch tip before this push, when the event has one
#   MVN         extra Maven arguments, default "-B -ntp"
#   SHARDS_FILE the shard map, default .github/shards.json
#   UNREAD_FILE the files no test reads, default .github/unread-by-tests.txt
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
  json="$(jq -c 'map(del(.note, .inputs))' <<<"$1")"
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

# A path is skipped only when it is known that no test reads it. The files listed here are that
# knowledge, and each file entry is checked against the test and main sources of every module on every
# run, so a test that starts reading one of them selects every shard. An entry that ends in a slash is a
# directory. Sources name paths under it without opening them, in messages and in URLs, so a search by
# name would always hit, and check-shard-inputs.sh fails the build for a test that names a path under it
# which no shard lists. A file under a directory entry that a shard lists as an input selects that shard.
# Markdown anywhere else maps to its module, or selects every shard when it sits outside one and no
# shard lists it.
unread_file="${UNREAD_FILE:-.github/unread-by-tests.txt}"
unread=()
while IFS= read -r entry; do
  [[ -z "$entry" || "$entry" == '#'* ]] && continue
  if [[ "$entry" == */ ]]; then unread+=("$entry"); continue; fi
  rc=0
  git grep -qF -e "$entry" -- ':(glob)**/src/test/**' ':(glob)**/src/main/**' || rc=$?
  [[ $rc -eq 0 ]] && all_shards "a source mentions $entry, listed in $unread_file as read by no test."
  [[ $rc -ne 1 ]] && all_shards "git grep failed while checking $entry from $unread_file."
  unread+=("$entry")
done <"$unread_file" || all_shards "$unread_file could not be read."

# The paths go to a file with NUL separators and each git call is checked, so a failing git diff
# cannot pass as an empty change and a path with a newline in it stays one path. The push's own
# changes count too: a push that reverts part of an earlier one changes a path the merge base diff
# no longer shows. A new branch has no previous tip, and a previous tip that is missing here, as after
# a force push, selects every shard.
changed_files="$(mktemp)"
git diff --name-only -z --no-renames "$base" HEAD >"$changed_files" || all_shards "git diff against $base failed."
before="${BEFORE:-}"
if [[ -n "$before" && "$before" != "0000000000000000000000000000000000000000" ]]; then
  git cat-file -e "$before^{commit}" 2>/dev/null || all_shards "the previous tip $before of this branch is not in the history."
  git diff --name-only -z --no-renames "$before" HEAD >>"$changed_files" || all_shards "git diff against $before failed."
fi
[[ -s "$changed_files" ]] || all_shards "git diff against $base listed no file, which a push that started CI cannot be."

# The names of the shards whose tests read a file or a directory above it from the checkout without
# depending on its module, the "inputs" of a shard in the map, one per line.
inputs_of() {
  jq -r --arg f "$1" '.[] | select((.inputs // "") | split(" ") | any(. as $p | $p != "" and ($f == $p or ($f | startswith($p + "/"))))) | .name' "$shards_file"
}

input_names=""
while IFS= read -r -d '' file; do
  skip=""
  under_unread_dir=""
  for entry in ${unread[@]+"${unread[@]}"}; do
    if [[ "$entry" == */ ]]; then
      [[ "$file" == "$entry"* ]] && under_unread_dir=1
    else
      [[ "$file" == "$entry" ]] && skip=1
    fi
  done
  declared="$(inputs_of "$file")"
  [[ -n "$skip" && -n "$declared" ]] && all_shards "$file is listed in $unread_file as read by no test and as an input of a shard in $shards_file."
  [[ -n "$skip" ]] && continue
  input_names+="$declared"$'\n'
  [[ "$file" == .github/* ]] && all_shards "$file is under .github/."
  [[ "$(basename "$file")" == "pom.xml" ]] && all_shards "$file is a pom.xml."
  dir="$(dirname "$file")"
  while [[ "$dir" != "." && ! -f "$dir/pom.xml" ]]; do dir="$(dirname "$dir")"; done
  if [[ "$dir" == "." ]]; then
    # Outside every module, so only a shard that lists the file as an input needs it, or none when it is under a directory no test reads.
    [[ -n "$declared" || -n "$under_unread_dir" ]] && continue
    all_shards "$file is outside every module."
  fi
  grep -q '<packaging>pom</packaging>' "$dir/pom.xml" && all_shards "$file sits in the aggregator $dir, not in a module with code."
  add_module "$dir"
done <"$changed_files"

# Turns a list of shard names, one per line, into the selection.
select_named() {
  local names_json selected
  names_json="$(printf '%s' "$1" | jq -R . | jq -sc 'map(select(. != ""))')"
  selected="$(jq -c --argjson names "$names_json" '[.[] | select(.name as $n | $names | index($n))]' "$shards_file")"
  summary "Selected shards: $(jq -r 'map(.name) | join(", ")' <<<"$selected")"
  emit "$selected"
}

if [[ ${#changed_modules[@]} -eq 0 ]]; then
  if [[ -z "${input_names//$'\n'/}" ]]; then
    summary "Only files that no test reads changed since $base, so no test shard runs."
    emit '[]'
  else
    summary "No module changed since $base, only files that a shard lists as an input."
    select_named "$input_names"
  fi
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
  found="$(shards_of "$dir")"
  [[ -z "$found" ]] && all_shards "$dir is outside the reactor and no shard claims it."
  shard_names+="$found"$'\n'
done

shard_names+="$input_names"
select_named "$shard_names"
