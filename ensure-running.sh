#!/bin/bash
# strict mode: fail fast instead of continuing after errors
set -euo pipefail

PROJECT_DIR=/groups/umcg-as/tmp04/projects/paper-extracting
BRIDGE_DIR="$PROJECT_DIR/Repositories/emx2-hpc-bridge"
# next to the jobs folder, outside the repository checkout
LOG_FILE="$PROJECT_DIR/emx2_hpc_bridge.log"

# write a line in the same format as the Python logging in the bridge
log() {
  echo "$(date '+%F %T'),000 $1 ensure-running: $2" >> "$LOG_FILE"
}

# log timestamp and line number when a command fails
trap 'rc=$?; [ $rc -ne 0 ] && log ERROR "exited with $rc (line $LINENO)"' EXIT

# move to the directory of this script, if that fails, exit with error code 1
cd "$BRIDGE_DIR" || exit 1

# already running Then do nothing.
if pgrep -u "$USER" -f "emx2_hpc_bridge\.main" > /dev/null; then
  exit 0
fi

# log that we are starting the bridge
log INFO "starting emx2-hpc-bridge"

# start bridge in background, append all output to the log file
.venv/bin/python -u -m emx2_hpc_bridge.main >> "$LOG_FILE" 2>&1 < /dev/null &
