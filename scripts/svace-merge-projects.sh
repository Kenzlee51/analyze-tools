#!/usr/bin/env bash
set -Eeuo pipefail
usage() { echo 'Usage: svace-merge-projects.sh --projects DIR [DIR ...] --output DIR'; }
die() { echo "ERROR: $*" >&2; exit 1; }
projects=(); output=''
while (($#)); do
  case "$1" in
    --projects) shift; while (($#)) && [[ $1 != --* ]]; do projects+=("$1"); shift; done ;;
    --output) (($# >= 2)) || die 'Missing output'; output=$2; shift 2 ;;
    --help|-h) usage; exit 0 ;;
    *) die "Unknown argument: $1" ;;
  esac
done
((${#projects[@]} >= 2)) || die 'Specify at least two projects'
[[ -n $output ]] || die 'Specify --output'
command -v svace >/dev/null || die 'svace not found in PATH'
output=$(realpath -m -- "$output")
[[ ! -e $output && ! -L $output ]] || die 'Output already exists'
for i in "${!projects[@]}"; do
  projects[i]=$(realpath -e -- "${projects[i]}")
  [[ -d ${projects[i]} && ${projects[i]##*/} == .svace-dir ]] || die "Expected .svace-dir: ${projects[i]}"
  root=${projects[i]%/.svace-dir}
  [[ $output != "$root" && $output != "$root/"* ]] || die 'Output must be outside source projects'
done
mkdir -p -- "$(dirname -- "$output")"
mkdir -- "$output"
work=$(mktemp -d -- "${output}.exports.XXXXXXXX")
trap 'rc=$?; if ((rc)); then echo "Failed (exit $rc). Partial output: $output; exports: $work" >&2; fi' EXIT
exec > >(tee -a "$output/merge.log") 2>&1
svace --version
cd -- "$output"
svace init
hashes=(); declare -A seen=()
for i in "${!projects[@]}"; do
  src=${projects[i]}
  echo "=== SOURCE: $src ==="
  listing=$(svace admin --svace-dir "$src" --builds)
  printf '%s\n' "$listing"
  mapfile -t ids < <(printf '%s\n' "$listing" | sed -nE 's/^[[:space:]]*\[BUILD\]([0-9a-fA-F]{40})[[:space:]]*$/\1/p')
  ((${#ids[@]})) || die "No build objects in $src"
  for hash in "${ids[@]}"; do
    [[ ! ${seen[$hash]+yes} ]] || continue
    dest="$work/$i-$hash"
    svace export-build --svace-dir "$src" --build "$hash" --path "$dest" --move false
    result=$(svace history import-data --type build --path "$dest" --move false)
    printf '%s\n' "$result"
    [[ $result == *"[BUILD]$hash"* ]] || die "Import ID not confirmed: $hash"
    seen[$hash]=1; hashes+=("$hash")
    printf '%s\t%s\n' "$hash" "$src" >> "$output/imported-builds.tsv"
  done
done
if ((${#hashes[@]} > 1)); then
  result=$(svace merge-build "${hashes[@]}")
  printf '%s\n' "$result"
  final=$(printf '%s\n' "$result" | sed -nE 's/^Resulting build object: \[BUILD\]([0-9a-fA-F]{40})[[:space:]]*$/\1/p')
else
  final=${hashes[0]}
fi
[[ $final =~ ^[0-9a-fA-F]{40}$ ]] || die 'Final build ID not confirmed'
listing=$(svace admin --builds)
printf '%s\n' "$listing"
for hash in "${hashes[@]}" "$final"; do
  [[ $listing == *"[BUILD]$hash"* ]] || die "Missing build: $hash"
done
printf '%s\n' "$final" > "$output/final-build-id.txt"
echo "SUCCESS: $final"
echo "Project: $output"
echo "Exports retained: $work"
echo "Analyze explicitly: svace analyze --build $final"
