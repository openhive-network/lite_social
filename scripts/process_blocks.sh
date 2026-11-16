#! /bin/bash
# Start lite_social block processing (the app's main loop). Run after install_app.sh.
set -e
set -o pipefail

SCRIPTPATH="$( cd -- "$(dirname "$0")" >/dev/null 2>&1 || exit 1; pwd -P )"
# A requested stop (docker stop) is a clean exit; a psql failure keeps its status so a
# restart policy restarts the processor.
STOP_EXIT_STATUS=0
# shellcheck source=scripts/stop_on_signal.sh
. "$SCRIPTPATH/stop_on_signal.sh"

# Also append all output to LOG_FILE when set (haf_api_node keeps it in the datadir).
# tee -i ignores the SIGINT a stop may deliver to the process group. Bash does not wait for
# a process substitution, so on exit close our end and wait for tee: otherwise the
# container (this script is its PID 1) can end before tee has written the last lines.
if [ -n "${LOG_FILE:-}" ]; then
  exec > >(tee -ia "$LOG_FILE") 2>&1
  _log_tee_pid=$!
  trap 'exec >&- 2>&-; wait "$_log_tee_pid" 2>/dev/null || true' EXIT
fi

print_help () {
    echo "Usage: $0 [OPTION[=VALUE]]..."
    echo "  --host=VALUE          PostgreSQL host (default: haf)"
    echo "  --port=NUMBER         PostgreSQL port (default: 5432)"
    echo "  --user=NAME           PostgreSQL role (default: haf_admin)"
    echo "  --postgres-url=URL    Full PostgreSQL URL (overrides host/port/user)"
    echo "  --stop-at-block=NUM   Stop after this block (default: run indefinitely)"
    echo "  --help"
}

POSTGRES_USER=${POSTGRES_USER:-"haf_admin"}
POSTGRES_HOST=${POSTGRES_HOST:-"haf"}
POSTGRES_PORT=${POSTGRES_PORT:-5432}
POSTGRES_URL=${POSTGRES_URL:-""}
SCHEMA="lite_social"
BLOCK_LIMIT=${BLOCK_LIMIT:-null}

while [ $# -gt 0 ]; do
  case "$1" in
    --host=*)          POSTGRES_HOST="${1#*=}" ;;
    --port=*)          POSTGRES_PORT="${1#*=}" ;;
    --user=*)          POSTGRES_USER="${1#*=}" ;;
    --postgres-url=*)  POSTGRES_URL="${1#*=}" ;;
    --stop-at-block=*) BLOCK_LIMIT="${1#*=}" ;;
    --help)            print_help; exit 0 ;;
    *) echo "ERROR: '$1' is not a valid option"; print_help; exit 1 ;;
  esac
  shift
done

POSTGRES_ACCESS=${POSTGRES_URL:-"postgresql://$POSTGRES_USER@$POSTGRES_HOST:$POSTGRES_PORT/haf_block_log?application_name=lite_social_processing"}

echo "Starting lite_social processing (stop-at=${BLOCK_LIMIT})..."

# Record startup time so a container healthcheck can confirm the processor started.
date -uIseconds > /tmp/lite_social_startup_time.txt

run_stoppable psql "$POSTGRES_ACCESS" -v ON_ERROR_STOP=on \
  -c "\timing" \
  -c "SET SEARCH_PATH TO ${SCHEMA}, hive, hafd, public;" \
  -c "CALL main('${SCHEMA}'::hive.context_name, ${BLOCK_LIMIT});"
