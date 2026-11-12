#! /bin/bash
# Install the lite_social HAF app into a database that already has a running HAF instance
# and the three apps it consumes: the l2_framework (schema/context `l2`), lite_account
# (`lite_account`) and lite_posts (`lite_posts`) -- plus hivemind (context `hivemind_app`), whose
# account, community and role tables the app reads at INDEX time (community moderation ops
# are validated against the signer's hivemind role when they are applied).
#
# The schema and HAF context are `lite_social` (fixed). The custom_json id this
# installation listens on (= the in-body `app` field) defaults to `lite_social` and can be
# overridden with --app-id so a test deployment uses its own on-chain namespace (e.g.
# lite_social_test) and the release never has to filter test data out.
#
# Dependency gating: the app is registered with the HAF application registry depending on
# l2, lite_account, lite_posts and hivemind, so its loop never runs ahead of any of them.
# hivemind's registry entry is found by its context (--hivemind-app, default hivemind_app),
# not by its name: hivemind registers as `hivemind`, releases before hivemind#445 as
# `hivemind_app`. hivemind registers itself (hivemind_app.completed_block_num) only when
# its sync starts, which on a node that starts apps early (during the replay) may be after
# this install starts, so the install waits up to --hivemind-wait seconds for the entry
# before it gives up. An EMPTY --hivemind-app drops the hivemind dependency altogether,
# which is only for a database without hivemind (the harness uses a stub instead -- see
# tests/sql/).
#
# Serving: db/lite_wrapper.sql is applied after the app and registers lite_social with
# lite_posts' serving seam (lite_posts.register_intercept_extension; idempotent, so a
# reinstall re-registers and rebuilds lite_posts' dispatcher). --hivemind-role grants
# hivemind's PostgREST role what the seam reaches in lite_social; a role that does not exist
# is skipped with a warning. Install lite_posts with the same --hivemind-role.
set -e
set -o pipefail

SCRIPTPATH="$( cd -- "$(dirname "$0")" >/dev/null 2>&1 || exit 1; pwd -P )"
SRCPATH="${SCRIPTPATH}/.."
# An install cut short by a stop did not install: it exits non-zero (128 + SIGTERM).
STOP_EXIT_STATUS=143
# shellcheck source=scripts/stop_on_signal.sh
. "$SCRIPTPATH/stop_on_signal.sh"

print_help () {
    echo "Usage: $0 [OPTION[=VALUE]]..."
    echo "  --host=VALUE              PostgreSQL host (default: haf)"
    echo "  --port=NUMBER             PostgreSQL port (default: 5432)"
    echo "  --postgres-url=URL        Full PostgreSQL URL (overrides host/port)"
    echo "  --is_forking=TRUE/FALSE   Whether the app context is forking (default: true)"
    echo "  --app-id=NAME             custom_json id (= in-body app) to listen on (default: lite_social);"
    echo "                            use e.g. lite_social_test to keep test traffic out of the release namespace"
    echo "  --start-block=NUMBER|head first block to scan (default: 1 = genesis). Blocks before it are"
    echo "                            never processed: only for a fresh deployment / new custom_json namespace"
    echo "  --hivemind-app=NAME       hivemind's HAF context; the loop is gated on the registry entry"
    echo "                            holding it, whatever its name (default: hivemind_app); EMPTY removes"
    echo "                            the hivemind dependency (a database without hivemind -- tests only)"
    echo "  --hivemind-wait=SECONDS   how long to wait for hivemind's registry entry, which hivemind adds"
    echo "                            when its sync starts (default: 3600; 0 = fail at once)"
    echo "  --hivemind-role=NAME      Grant this DB role (hivemind's PostgREST role) what the lite.* social"
    echo "                            methods reach in lite_social"
    echo "  --help"
}

POSTGRES_USER=${POSTGRES_USER:-"haf_admin"}
POSTGRES_HOST=${POSTGRES_HOST:-"haf"}
POSTGRES_PORT=${POSTGRES_PORT:-5432}
POSTGRES_URL=${POSTGRES_URL:-""}
IS_FORKING=${IS_FORKING:-"true"}
APP_ID=${APP_ID:-""}
START_BLOCK=${START_BLOCK:-""}
HIVEMIND_APP=${HIVEMIND_APP-"hivemind_app"}
HIVEMIND_WAIT=${HIVEMIND_WAIT:-3600}
HIVEMIND_POLL_SECONDS=10
HIVEMIND_ROLE=${HIVEMIND_ROLE:-""}
# reported by lite.get_info (extensions[].version); the image sets it from the
# build's commit. A full sha is cut to the 8 chars of the image tag.
VERSION=${LITE_SOCIAL_VERSION:-$(git -C "$SRCPATH" rev-parse --short=8 HEAD 2>/dev/null || echo unknown)}
if [[ "$VERSION" =~ ^[0-9a-f]{40}$ ]]; then
  VERSION=${VERSION:0:8}
fi
SCHEMA="lite_social"
POSTGRES_APP_NAME=lite_social_install

while [ $# -gt 0 ]; do
  case "$1" in
    --host=*)          POSTGRES_HOST="${1#*=}" ;;
    --port=*)          POSTGRES_PORT="${1#*=}" ;;
    --postgres-url=*)   POSTGRES_URL="${1#*=}" ;;
    --is_forking=*)     IS_FORKING="${1#*=}" ;;
    --app-id=*)         APP_ID="${1#*=}" ;;
    --start-block=*)    START_BLOCK="${1#*=}" ;;
    --hivemind-app=*)   HIVEMIND_APP="${1#*=}" ;;
    --hivemind-wait=*)  HIVEMIND_WAIT="${1#*=}" ;;
    --hivemind-role=*)  HIVEMIND_ROLE="${1#*=}" ;;
    --help)             print_help; exit 0 ;;
    *) echo "ERROR: '$1' is not a valid option"; print_help; exit 1 ;;
  esac
  shift
done

if ! [[ "$HIVEMIND_WAIT" =~ ^[0-9]+$ ]]; then
  echo "ERROR: --hivemind-wait must be a number of seconds, got '$HIVEMIND_WAIT'"; exit 1
fi

POSTGRES_ACCESS=${POSTGRES_URL:-"postgresql://$POSTGRES_USER@$POSTGRES_HOST:$POSTGRES_PORT/haf_block_log?application_name=${POSTGRES_APP_NAME}"}

hivemind_registered () {
  [ -n "$(psql "$POSTGRES_ACCESS" -v ON_ERROR_STOP=on -v ctx="$HIVEMIND_APP" -tA <<< \
    "SELECT 1 FROM hafd.applications WHERE contexts @> ARRAY[:'ctx']")" ]
}

# Only waits: when the entry is still missing, db/lite_social.sql refuses the install.
if [ -n "$HIVEMIND_APP" ] && ! hivemind_registered; then
  echo "Waiting up to ${HIVEMIND_WAIT}s for hivemind (context '${HIVEMIND_APP}') to register in the HAF application registry..."
  deadline=$((SECONDS + HIVEMIND_WAIT))
  while [ "$SECONDS" -lt "$deadline" ]; do
    # sleep ignores the SIGINT run_stoppable sends; waiting on it in the background lets
    # the stop trap exit at once
    sleep "$HIVEMIND_POLL_SECONDS" &
    wait $!
    if hivemind_registered; then
      echo "hivemind registered after $((SECONDS + HIVEMIND_WAIT - deadline))s."
      break
    fi
  done
fi

echo "Installing lite_social into schema/context '${SCHEMA}' (custom_json id '${APP_ID:-$SCHEMA}', hivemind context '${HIVEMIND_APP:-<none>}')..."

run_stoppable psql "$POSTGRES_ACCESS" -v ON_ERROR_STOP=on \
  -c "CREATE SCHEMA IF NOT EXISTS ${SCHEMA};"

run_stoppable psql "$POSTGRES_ACCESS" -v ON_ERROR_STOP=on \
  -c "SET custom.is_forking = '$IS_FORKING'; SET custom.app_id = '$APP_ID'; SET custom.start_block = '$START_BLOCK'; SET custom.version = '$VERSION'; SET custom.hivemind_app = '$HIVEMIND_APP'; SET custom.hivemind_role = '$HIVEMIND_ROLE'; SET SEARCH_PATH TO ${SCHEMA};" \
  -f "$SRCPATH/db/lite_social.sql" \
  -f "$SRCPATH/db/lite_wrapper.sql"

echo "lite_social installed."
