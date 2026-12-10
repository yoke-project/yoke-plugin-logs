#!/usr/bin/env bash
# The watch: this Plugin against what Yoke last published. The newest programs are installed from the module
# proxy, the Plugin is built and taken into try/ by them as anyone's would be, run under a real Core, and asked
# its status and a page of the journal. A host with no journalctl fails both as unavailable; on one with it,
# they are answered. Either is the Plugin admitted, running and answering under the release. Then the same
# Plugin is run with no journal, `--source files`, on a file of the watch's own, which it reads and follows.
# Usage: watch.sh [results directory]
set -uo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
results="${1:-$root/.results}"
mkdir -p "$results" && results="$(cd "$results" && pwd)" # absolute: the script moves into try/
date -u +%Y-%m-%dT%H:%M:%SZ > "$results/started"
CASE=yoke-plugin-logs:the-watch.01

finish() { # <verdict line>...
  printf '%s\n' "$@" | tee "$results/checks.txt"
  date -u +%Y-%m-%dT%H:%M:%SZ > "$results/finished"
  ! grep -qv '^pass' "$results/checks.txt"
  exit $?
}

# Short, since the longest socket path of the instance is computed under it and bounded.
work="$(mktemp -d /tmp/w.XXX)"
trap 'kill "${running:-0}" 2>/dev/null; rm -rf "$work"' EXIT
mkdir -p "$work/bin" "$work/r" "$work/state" "$work/config/yoke"
export GOBIN="$work/bin" PATH="$work/bin:$PATH" XDG_RUNTIME_DIR="$work/r" XDG_STATE_HOME="$work/state" XDG_CONFIG_HOME="$work/config"
printf 'install_root: %s\n' "$work/apps" > "$work/config/yoke/manager.conf"

release="$(go list -m -f '{{.Version}}' github.com/yoke-project/yoke@latest)" || finish "FAIL  $CASE — the newest release of yoke cannot be read"
echo "watch: yoke $release"
echo "$release" > "$results/release"
for program in yoke yoke-compose yoke-core yoke-guardian yoke-auth; do
  go install "github.com/yoke-project/yoke/cmd/$program@$release" || finish "FAIL  $CASE — $program $release does not install"
done

cd "$root/try" || finish "FAIL  $CASE — no try/"
yoke-compose remove units.logs > /dev/null 2>&1
rm -f components/plugins/logs manifests/com.yoke.logs.yaml
said="$(yoke-compose add plugin .. --yes 2>&1)" || finish "FAIL  $CASE — the Plugin is not taken under $release: $(tail -n 2 <<<"$said" | tr '\n' ' ')"

cd "$root" || exit 1
yoke app run --from try > "$work/run.log" 2>&1 &
running=$!
for _ in $(seq 1 30); do
  grep -q 'is observable' "$work/run.log" && break
  sleep 1
done
grep -q 'is observable' "$work/run.log" || finish "FAIL  $CASE — the instance did not come up under $release: $(tail -n 3 "$work/run.log" | tr '\n' ' ')"
instance="$(sed -n '1s/ runs .*//p' "$work/run.log" | head -n 1)"

# std: yoke-plugin-logs:the-watch.01
probe() { # <instance>; says why on a failure
  for capability in query.logs.status.answer query.logs.entries.answer; do
    yoke plugin grant com.yoke.logs "$capability" --instance "$1" > /dev/null || { echo "the grant was refused"; return 1; }
  done
  yoke unit restart logs --instance "$1" > /dev/null || { echo "the unit did not restart"; return 1; }
  sleep 3
  local said
  if said="$(yoke unit ask logs logs.status --instance "$1" 2>&1)"; then
    grep -q '"version"' <<<"$said" || { echo "the status names no version: $said"; return 1; }
    said="$(echo '{"limit":5}' | yoke unit ask logs logs.entries --input - --instance "$1" 2>&1)" || { echo "the page was refused: $said"; return 1; }
    grep -q '"entries"' <<<"$said" || { echo "the page holds no entries list: $said"; return 1; }
  else
    grep -q 'journalctl' <<<"$said" || { echo "the question was refused, and not for want of journalctl: $said"; return 1; }
  fi
}

if probe "$instance" > "$work/why"; then verdict="pass  $CASE"; else verdict="FAIL  $CASE — under $release: $(cat "$work/why")"; fi
kill -INT "$running" 2>/dev/null
for _ in $(seq 1 30); do kill -0 "$running" 2>/dev/null || break; sleep 1; done

# std: yoke-plugin-logs:the-watch.02
FILES=yoke-plugin-logs:the-watch.02
app="$work/files"
mkdir -p "$app"
cp -r try/yoke.yaml try/plugins.yaml try/components try/manifests "$app/"
log="$work/sys.log"
printf 'Dec 10 10:00:00 board daemon.err watchd[7]: written before the start\n' > "$log"
sed -i "s|^    exec: components/plugins/logs$|&\\n    args: [\"--source\", \"files\", \"--file\", \"$log\"]|" "$app/yoke.yaml"
files() { # <instance>; says why on a failure
  for capability in query.logs.status.answer query.logs.entries.answer; do
    yoke plugin grant com.yoke.logs "$capability" --instance "$1" > /dev/null || { echo "the grant was refused"; return 1; }
  done
  yoke unit restart logs --instance "$1" > /dev/null || { echo "the unit did not restart"; return 1; }
  sleep 3
  printf 'Dec 10 10:00:01 board daemon.info watchd[7]: written while it runs\n' >> "$log"
  sleep 2
  local said
  said="$(yoke unit ask logs logs.status --instance "$1" 2>&1)" || { echo "the status was refused: $said"; return 1; }
  grep -q '"source":"files"' <<<"$said" || { echo "the status names no files source: $said"; return 1; }
  said="$(echo '{"identifier":"watchd"}' | yoke unit ask logs logs.entries --input - --instance "$1" 2>&1)" || { echo "the page was refused: $said"; return 1; }
  grep -q '"MESSAGE":"written before the start"' <<<"$said" || { echo "the page misses what the file held: $said"; return 1; }
  grep -q '"MESSAGE":"written while it runs"' <<<"$said" || { echo "the page misses what was written since: $said"; return 1; }
  grep -q '"PRIORITY":"3"' <<<"$said" || { echo "the priority BusyBox wrote is not kept: $said"; return 1; }
}
yoke app run --from "$app" > "$work/run2.log" 2>&1 &
running=$!
for _ in $(seq 1 30); do
  grep -q 'is observable' "$work/run2.log" && break
  sleep 1
done
if ! grep -q 'is observable' "$work/run2.log"; then
  verdict2="FAIL  $FILES — the instance did not come up under $release: $(tail -n 3 "$work/run2.log" | tr '\n' ' ')"
else
  instance="$(sed -n '1s/ runs .*//p' "$work/run2.log" | head -n 1)"
  if files "$instance" > "$work/why"; then verdict2="pass  $FILES"; else verdict2="FAIL  $FILES — under $release: $(cat "$work/why")"; fi
  kill -INT "$running" 2>/dev/null
  for _ in $(seq 1 30); do kill -0 "$running" 2>/dev/null || break; sleep 1; done
fi
finish "$verdict" "$verdict2"
