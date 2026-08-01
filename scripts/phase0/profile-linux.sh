#!/usr/bin/env bash
set -euo pipefail

usage() {
  echo "usage: $0 --pid PID --duration SECONDS --mode record|stat --output-dir DIR --label NAME" >&2
  exit 2
}

pid=""
duration="30"
mode="record"
output_dir=""
label="phase0"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --pid) pid="$2"; shift 2 ;;
    --duration) duration="$2"; shift 2 ;;
    --mode) mode="$2"; shift 2 ;;
    --output-dir) output_dir="$2"; shift 2 ;;
    --label) label="$2"; shift 2 ;;
    *) usage ;;
  esac
done

[[ "$(uname -s)" == "Linux" ]] || { echo "Linux is required for authoritative profiles" >&2; exit 1; }
[[ "$pid" =~ ^[1-9][0-9]*$ ]] || usage
[[ "$duration" =~ ^[1-9][0-9]*$ ]] || usage
[[ -n "$output_dir" ]] || usage
[[ "$mode" == "record" || "$mode" == "stat" ]] || usage
[[ -r "/proc/$pid/status" ]] || { echo "PID $pid is not readable" >&2; exit 1; }
command -v perf >/dev/null || { echo "perf is required" >&2; exit 1; }

mkdir -p "$output_dir"
cp "/proc/$pid/status" "$output_dir/$label.process-status.before.txt"
cp "/proc/$pid/maps" "$output_dir/$label.process-maps.before.txt"

if [[ "$mode" == "record" ]]; then
  perf record --freq 999 --call-graph dwarf --pid "$pid" \
    --output "$output_dir/$label.perf.data" -- sleep "$duration"
  perf report --stdio --input "$output_dir/$label.perf.data" \
    > "$output_dir/$label.perf-report.txt"
else
  perf stat --pid "$pid" --timeout "$((duration * 1000))" \
    --event task-clock,context-switches,cpu-migrations,page-faults,cycles,instructions,branches,branch-misses,cache-misses \
    --output "$output_dir/$label.perf-stat.txt"
fi

cp "/proc/$pid/status" "$output_dir/$label.process-status.after.txt"
cp "/proc/$pid/maps" "$output_dir/$label.process-maps.after.txt"
