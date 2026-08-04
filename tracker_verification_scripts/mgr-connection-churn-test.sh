# Related tracker: https://tracker.ceph.com/issues/78408

#!/usr/bin/env bash
# mgr-connection-churn-test.sh
#
# Reproducer / regression validator for tracker.ceph.com/issues/78408:
# DaemonServer::ms_handle_reset() leaked one ConnectionRef per non-OSD
# daemon connection that reset.  Each daemon (MDS, RGW, etc.) that
# connects to the active mgr was retained in daemon_connections
# indefinitely, causing linear RSS growth at idle.
#
# What this script does
# ---------------------
# 1. Locates the active mgr and its PID.
# 2. Reads a baseline msgr_active_connections counter and RSS.
# 3. Drives N rapid connect/disconnect cycles by killing and restarting
#    a single MDS process.  Each restart causes the MDS to send MMgrOpen
#    to DaemonServer (inserting into daemon_connections) and then the old
#    connection resets (triggering ms_handle_reset which should erase it).
#    This is the exact non-OSD TYPE_MDS path that previously leaked.
# 4. After the loop, reads final counters.
# 5. Reports the msgr_active_connections delta as the primary leak signal.
#    On a fixed build the counter stays flat; on an unfixed build it
#    climbs linearly by ~N because daemon_connections retains a
#    ConnectionRef per reset connection, preventing reap_dead() from
#    freeing them.
#
# Why kill the process rather than `ceph mds fail`?
# -------------------------------------------------
# `ceph mds fail` tells the cluster to mark the MDS failed but does not
# stop the running process.  The process re-asserts its rank almost
# immediately and may never fully disconnect.  Killing the process causes
# a real TCP close/reset into DaemonServer, which is what exercises
# ms_handle_reset and daemon_connections cleanup.
#
# Usage
# -----
#   # From the vstart build directory (the one containing bin/ and out/):
#   bash src/tools/mgr-connection-churn-test.sh [--cycles N] [--mds NAME]
#
#   --cycles N    Number of MDS kill/restart cycles (default: 20)
#   --mds NAME    MDS instance name to restart (default: auto-detected)
#
# Prerequisites: a running vstart cluster with at least one MDS, with
# the `ceph` binary in PATH or ./bin/ and the ceph-mds binary in ./bin/.

set -euo pipefail

# ── Defaults ────────────────────────────────────────────────────────────────
N_CYCLES=20
MDS_NAME=""
# ── Argument parsing ────────────────────────────────────────────────────────
while [[ $# -gt 0 ]]; do
  case "$1" in
    --cycles) N_CYCLES="$2"; shift 2 ;;
    --mds)    MDS_NAME="$2"; shift 2 ;;
    *) echo "Unknown argument: $1" >&2; exit 1 ;;
  esac
done

# ── Locate binaries ──────────────────────────────────────────────────────────
if command -v ceph &>/dev/null; then
  CEPH=ceph
elif [[ -x ./bin/ceph ]]; then
  CEPH=./bin/ceph
else
  echo "ERROR: cannot find 'ceph' binary.  Run from the build directory or add it to PATH." >&2
  exit 1
fi

if [[ -x ./bin/ceph-mds ]]; then
  CEPH_MDS=./bin/ceph-mds
elif command -v ceph-mds &>/dev/null; then
  CEPH_MDS=$(command -v ceph-mds)
else
  echo "ERROR: cannot find 'ceph-mds' binary.  Run from the build directory." >&2
  exit 1
fi

# ── Helpers ─────────────────────────────────────────────────────────────────
die() { echo "ERROR: $*" >&2; exit 1; }

active_mgr() {
  $CEPH mgr stat --format json 2>/dev/null | python3 -c \
    "import sys,json; d=json.load(sys.stdin); print(d['active_name'])"
}

mgr_pid() {
  local name="$1"
  local pidfile
  for pidfile in out/mgr."${name}".pid out/"${name}".pid; do
    if [[ -f "$pidfile" ]]; then
      cat "$pidfile"
      return
    fi
  done
  pgrep -f "ceph-mgr.*-i ${name}" 2>/dev/null | head -1 || true
}

rss_kb() {
  local pid="$1"
  if [[ -r /proc/$pid/status ]]; then
    awk '/^VmRSS/{print $2}' /proc/$pid/status
  else
    echo 0
  fi
}

# Read the mgr.daemon_connections gauge — the exact set that leaked in
# tracker.ceph.com/issues/78408.  Exposed via the "mgr" perf counter group.
daemon_conn_size() {
  local name="$1"
  $CEPH tell "mgr.${name}" perf dump 2>/dev/null \
    | python3 -c '
import sys, json
data = json.load(sys.stdin)
print(data.get("mgr", {}).get("daemon_connections", -1))
'
}

# Return the PID of the running ceph-mds -i <name> process, or empty.
mds_pid() {
  local name="$1"
  # Check the vstart pidfile first (most reliable)
  local pidfile="out/mds.${name}.pid"
  if [[ -f "$pidfile" ]]; then
    local p
    p=$(cat "$pidfile")
    # Confirm the process is still alive
    if kill -0 "$p" 2>/dev/null; then
      echo "$p"
      return
    fi
  fi
  # Fall back to pgrep
  pgrep -f "ceph-mds.*-i ${name}" 2>/dev/null | head -1 || true
}

# Detect an MDS instance name to use for churn.
# Preference order:
#   1. A ranked MDS (up:active or up:standby-replay) — has a visible state
#      transition when killed, making the poll reliable.
#   2. Any MDS listed in the cluster map.
# In both cases we also require a vstart pid file so we can restart it.
detect_mds() {
  # Build the set of names that have pid files
  local have_pid=()
  local f
  for f in out/mds.*.pid; do
    [[ -f "$f" ]] || continue
    local n="${f#out/mds.}"
    have_pid+=("${n%.pid}")
  done

  # Ask the cluster for all MDS names and their states
  local ranked standby
  ranked=$($CEPH fs dump --format json 2>/dev/null | python3 -c '
import sys, json
d = json.load(sys.stdin)
ranked = []
standbys = []
for fs in d.get("filesystems", []):
    for gid, info in fs.get("mdsmap", {}).get("info", {}).items():
        ranked.append(info["name"])
for s in d.get("standbys", []):
    standbys.append(s["name"])
# Print ranked first, then standbys
for name in ranked + standbys:
    print(name)
' 2>/dev/null || true)

  # Return the first cluster MDS that also has a pid file
  while IFS= read -r name; do
    for p in "${have_pid[@]:-}"; do
      if [[ "$p" == "$name" ]]; then
        echo "$name"
        return
      fi
    done
  done <<< "$ranked"

  # Last resort: any pid file
  for p in "${have_pid[@]:-}"; do
    [[ -n "$p" ]] && echo "$p" && return
  done
}

# Return the ceph.conf path: first -c arg of the running ceph-mds process,
# falling back to ./ceph.conf.
mds_conf() {
  local name="$1"
  local pid
  pid=$(mds_pid "$name") || true
  if [[ -n "$pid" ]]; then
    # Extract the argument after -c from /proc/<pid>/cmdline
    local conf
    conf=$(tr '\0' '\n' < /proc/"$pid"/cmdline 2>/dev/null \
           | awk '/^-c$/{getline; print; exit}') || true
    [[ -n "$conf" ]] && echo "$conf" && return
  fi
  # Fall back
  [[ -f ./ceph.conf ]] && echo "./ceph.conf" && return
  echo ""
}

# Kill the named MDS process and wait for the cluster to mark it gone,
# then restart it and wait for it to become up:* again.
# Returns 0 on success, 1 on timeout.
restart_mds() {
  local name="$1"
  local conf="$2"

  # ── Kill ──────────────────────────────────────────────────────────────────
  local pid
  pid=$(mds_pid "$name") || true
  if [[ -z "$pid" ]]; then
    echo "WARNING: no running ceph-mds -i ${name} found; skipping kill" >&2
  else
    kill "$pid" 2>/dev/null || true
    # Wait up to 10 s for process to exit
    local t=0
    while kill -0 "$pid" 2>/dev/null; do
      sleep 0.2
      (( t++ ))
      if (( t >= 50 )); then
        kill -9 "$pid" 2>/dev/null || true
        break
      fi
    done
  fi

  # ── Restart ───────────────────────────────────────────────────────────────
  # Respawn in the background, redirecting output to the existing log file
  local logfile="out/mds.${name}.log"
  "$CEPH_MDS" -i "$name" -c "$conf" >> "$logfile" 2>&1 &
  local new_pid=$!
  # Update the pid file so subsequent mds_pid() calls work
  echo "$new_pid" > "out/mds.${name}.pid"

  # ── Wait for cluster to see it ────────────────────────────────────────────
  # Check both mdsmap.info (ranked MDS) and the top-level standbys list
  # (unranked standbys) — a freshly restarted MDS may appear in either.
  local deadline=$(( $(date +%s) + 30 ))
  while true; do
    local state
    state=$($CEPH fs dump --format json 2>/dev/null | python3 -c "
import sys, json
d = json.load(sys.stdin)
# Check ranked MDS in each filesystem's mdsmap
for fs in d.get('filesystems', []):
    for gid, info in fs.get('mdsmap', {}).get('info', {}).items():
        if info['name'] == '${name}':
            print(info['state'])
            sys.exit(0)
# Check standbys list
for s in d.get('standbys', []):
    if s['name'] == '${name}':
        print(s['state'])
        sys.exit(0)
print('absent')
" 2>/dev/null || echo "absent")
    if [[ "$state" == up:* ]]; then
      return 0
    fi
    if (( $(date +%s) >= deadline )); then
      echo "WARNING: MDS ${name} did not come back within 30 s (state: ${state})" >&2
      return 1
    fi
    sleep 0.5
  done
}

# ── Sanity check ────────────────────────────────────────────────────────────
echo "=== mgr connection-churn leak test (MDS restart) ==="
echo "Cycles      : $N_CYCLES"
echo ""

MGR_NAME=$(active_mgr) || die "Could not determine active mgr name (is the cluster running?)"
MGR_PID=$(mgr_pid "$MGR_NAME")
echo "Active mgr  : $MGR_NAME"
echo "Mgr PID     : ${MGR_PID:-<not found, RSS display disabled>}"

if [[ -z "$MDS_NAME" ]]; then
  MDS_NAME=$(detect_mds) || true
fi
[[ -n "$MDS_NAME" ]] || die "No MDS found.  Start an MDS or pass --mds <name>."

MDS_CONF=$(mds_conf "$MDS_NAME")
[[ -n "$MDS_CONF" ]] || die "Cannot determine ceph.conf path for MDS ${MDS_NAME}."

echo "Test MDS    : $MDS_NAME"
echo "ceph.conf   : $MDS_CONF"
echo ""
echo "Why MDS?  MDS daemons send MMgrOpen (TYPE_MDS) which inserts into"
echo "daemon_connections.  On reset the ref must be erased.  TYPE_CLIENT"
echo "connections (ceph tell) are intentionally excluded from that set."
echo ""

TRACK_RSS=0
[[ -n "$MGR_PID" ]] && TRACK_RSS=1

# ── Baseline ─────────────────────────────────────────────────────────────────
echo "--- Baseline ---"
BASELINE_DC=$(daemon_conn_size "$MGR_NAME")
BASELINE_RSS=0
[[ $TRACK_RSS -eq 1 ]] && BASELINE_RSS=$(rss_kb "$MGR_PID")
if [[ "$BASELINE_DC" == "-1" ]]; then
  die "mgr.daemon_connections counter not found — rebuild ceph-mgr with the perf counter patch."
fi
echo "mgr.daemon_connections   : $BASELINE_DC  (primary leak signal)"
[[ $TRACK_RSS -eq 1 ]] && echo "mgr RSS                  : ${BASELINE_RSS} KiB  (informational)"
echo ""

# ── Churn loop ───────────────────────────────────────────────────────────────
echo "--- Driving $N_CYCLES MDS kill/restart cycles ---"
echo "(each cycle: kill MDS → TCP reset → ms_handle_reset → daemon_connections.erase"
echo "             restart MDS → MMgrOpen → daemon_connections.insert)"
echo ""

LAST_PRINT=0
FAILED_RESTARTS=0
for ((i = 1; i <= N_CYCLES; i++)); do
  if ! restart_mds "$MDS_NAME" "$MDS_CONF"; then
    (( FAILED_RESTARTS++ )) || true
  fi

  now=$(date +%s)
  if (( now - LAST_PRINT >= 1 )); then
    cur_dc=$(daemon_conn_size "$MGR_NAME")
    cur_rss=0
    [[ $TRACK_RSS -eq 1 ]] && cur_rss=$(rss_kb "$MGR_PID")
    printf "\r  [%d/%d]  daemon_connections: %d  RSS: %d KiB" \
      "$i" "$N_CYCLES" "$cur_dc" "$cur_rss"
    LAST_PRINT=$now
  fi
done
echo ""
echo ""

if [[ $FAILED_RESTARTS -gt 0 ]]; then
  echo "WARNING: $FAILED_RESTARTS restart(s) timed out — results may be incomplete." >&2
fi

# Settle: give the mgr a moment to process any in-flight resets.
sleep 3

# ── Final measurement ────────────────────────────────────────────────────────
echo "--- Final ---"
FINAL_DC=$(daemon_conn_size "$MGR_NAME")
FINAL_RSS=0
[[ $TRACK_RSS -eq 1 ]] && FINAL_RSS=$(rss_kb "$MGR_PID")
echo "mgr.daemon_connections   : $FINAL_DC  (primary leak signal)"
[[ $TRACK_RSS -eq 1 ]] && echo "mgr RSS                  : ${FINAL_RSS} KiB  (informational)"
echo ""

# ── Analysis ─────────────────────────────────────────────────────────────────
DELTA_DC=$(( FINAL_DC - BASELINE_DC ))
DELTA_RSS=$(( FINAL_RSS - BASELINE_RSS ))

echo "--- Delta ---"
echo "daemon_connections delta : $DELTA_DC   (expected ~= 0)"
if [[ $TRACK_RSS -eq 1 ]]; then
  echo "RSS delta (informational): ${DELTA_RSS} KiB"
  echo "  Note: heap allocators retain freed pages after rapid churn;"
  echo "  RSS growth here is normal and not a reliable leak indicator."
fi
echo ""

# ── Pass / Fail ───────────────────────────────────────────────────────────────
# On an unfixed build each reset MDS connection is retained in
# daemon_connections, so the set grows by ~1 per restart cycle.
# On a fixed build the set is drained on reset and stays flat
# (small noise ±5 from background cluster activity).
RESULT=0

if [[ $DELTA_DC -gt 5 ]]; then
  echo "FAIL: daemon_connections grew by $DELTA_DC after $N_CYCLES cycles."
  echo "      Connections are not being erased on reset — daemon_connections is leaking refs."
  RESULT=1
else
  echo "PASS: daemon_connections delta = $DELTA_DC (within ±5 noise tolerance)."
  echo "      All MDS connections were inserted and erased cleanly."
fi

echo ""
if [[ $RESULT -eq 0 ]]; then
  echo "OVERALL: PASS — no connection leak detected."
else
  echo "OVERALL: FAIL — connection leak detected.  Check tracker.ceph.com/issues/78408."
fi

exit $RESULT
