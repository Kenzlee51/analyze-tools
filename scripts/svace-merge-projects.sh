#!/usr/bin/env bash
set -Eeuo pipefail
usage() {
  cat <<'HELP'
Usage: bash scripts/svace-merge-projects.sh [--name NAME] [--help]

Merge Svace build objects from all projects located directly under
  analyze-tools/svace-projects/<project>/.svace-dir
into a new project:
  analyze-tools/omniproject/.svace-dir

Options:
  --name NAME   Set output directory name instead of omniproject.
  -h, --help    Show this help and exit.

Examples:
  bash scripts/svace-merge-projects.sh
  bash scripts/svace-merge-projects.sh --name DL-UCC-Linux

Requirements: Bash, Svace in PATH, at least two input projects.
All unique build IDs are exported, imported and merged.
Source projects are preserved. Existing output is never overwritten.
Temporary exports are retained beside the output directory.
The output contains merge.log, imported-builds.tsv and final-build-id.txt.
Analysis is not started automatically.
HELP
}
die() { echo "ERROR: $*" >&2; exit 1; }
repo_root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
name=omniproject
while (($#)); do
  case "$1" in
    --name) (($# >= 2)) || die 'Missing name'; name=$2; shift 2 ;;
    --help|-h) usage; exit 0 ;;
    *) die "Unknown argument: $1" ;;
  esac
done
[[ $name =~ ^[a-zA-Z0-9_][a-zA-Z0-9_.-]*$ ]] || die 'Invalid project name'
input="$repo_root/svace-projects"
[[ -d $input ]] || die "Input directory missing: $input"
shopt -s nullglob
projects=()
for dir in "$input"/*/.svace-dir; do
  [[ -d $dir ]] && projects+=("$dir")
done
((${#projects[@]} >= 2)) || die "At least two projects required in $input"
output="$repo_root/$name"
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
