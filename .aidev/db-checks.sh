#!/usr/bin/env bash
# The step functions are called indirectly, through `run`.
# shellcheck disable=SC2317,SC2329
# Runs inside the HAF testnet image as the maintenance script of its entrypoint,
# after PostgreSQL is up (.aidev/run-checks.sh starts it):
#
#   L2_CHECK_OUT=<report dir> L2_CHECK_STEPS="install e2e" \
#     /home/hived/docker_entrypoint.sh --execute-maintenance-script=/work/.aidev/db-checks.sh
#
# One case per step is appended to $L2_CHECK_OUT/cases.tsv (see run-checks.sh); the
# e2e step also writes its pytest junit there. The harness (HAF's
# tests/integration/haf-local-tools) is baked into the image at /haf_src and the apps
# this one installs on at /l2_framework, /lite_account, /reputation_tracker (lite_posts'
# dependency) and /lite_posts by .aidev/runtime/Dockerfile. There is no hivemind in the image: tests/sql/hivemind_app_stub.sql
# stands in for it (registry entry + the tables the app reads).
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1
src="$PWD"
out="${L2_CHECK_OUT:?L2_CHECK_OUT must name the report directory}"
cases="$out/cases.tsv"
export PATH="$HOME/.local/bin:$PATH"
harness=/haf_src/tests/integration/haf-local-tools
db_url="postgresql://haf_admin@127.0.0.1:5432/haf_block_log"
status=0

run() {  # name command...
    local name="$1"; shift
    local log="$out/$name.log" t0=$SECONDS rc=0
    echo "== $name" >&2
    "$@" > "$log" 2>&1 < /dev/null || rc=$?
    if [ "$rc" -eq 0 ]; then
        printf 'case\t%s\tpass\t%s\t\n' "$name" "$((SECONDS - t0))" >> "$cases"
    else
        status=1
        printf 'case\t%s\tfail\t%s\texit %s\t%s\n' "$name" "$((SECONDS - t0))" "$rc" "$log" >> "$cases"
    fi
}

# reputation_tracker's installer reads a version file generate_version_sql.sh writes from git,
# which the image's checkout has not: install from a staged copy carrying one.
install_reptracker() {
    local stage
    stage="$(mktemp -d)" || return 1
    cp -R /reputation_tracker/. "$stage/" || return 1
    [ -f "$stage/scripts/set_version_in_sql.pgsql" ] ||
        echo "TRUNCATE TABLE version; INSERT INTO version(git_hash) VALUES ('aidev');" \
            > "$stage/scripts/set_version_in_sql.pgsql"
    "$stage/scripts/install_app.sh" "--postgres-url=$db_url"
}

step_install() {
    # The framework, lite_account and lite_posts (the app's install needs schemas l2,
    # lite_account and lite_posts and their registry entries), as the e2e does; lite_posts
    # needs reputation_tracker's reptracker_app context, so that goes in before it.
    /l2_framework/scripts/install_app.sh "--postgres-url=$db_url" || return 1
    /lite_account/scripts/install_app.sh "--postgres-url=$db_url" || return 1
    install_reptracker || return 1
    /lite_posts/scripts/install_app.sh "--postgres-url=$db_url" || return 1
    # Without hivemind registered (and no time given to register) the install must refuse,
    # naming the missing context.
    scripts/install_app.sh "--postgres-url=$db_url" --hivemind-wait=0 > "$out/install-no-hivemind.log" 2>&1 && {
        cat "$out/install-no-hivemind.log"; echo "install without hivemind did not fail"; return 1; }
    grep -q 'no application holding context hivemind_app is registered' "$out/install-no-hivemind.log" || {
        cat "$out/install-no-hivemind.log"; echo "install without hivemind failed for another reason"; return 1; }
    # hivemind registering after the install started (early app start during a replay): the
    # install waits for it. The stub registers as current hivemind does, `hivemind`, so the
    # entry is found by its context `hivemind_app`, not by name.
    # The schema and context may exist from the refused run.
    scripts/install_app.sh "--postgres-url=$db_url" --hivemind-wait=300 > "$out/install-late-hivemind.log" 2>&1 &
    local install_pid=$!
    for _ in $(seq 60); do
        grep -q 'Waiting up to' "$out/install-late-hivemind.log" && break
        sleep 1
    done
    grep -q 'Waiting up to' "$out/install-late-hivemind.log" || {
        wait "$install_pid"; cat "$out/install-late-hivemind.log"; echo "install did not wait for hivemind"; return 1; }
    psql "$db_url" -v ON_ERROR_STOP=on -q -f tests/sql/hivemind_app_stub.sql || return 1
    wait "$install_pid" || {
        cat "$out/install-late-hivemind.log"; echo "install with a late hivemind registration failed"; return 1; }
    grep -q 'hivemind registered after' "$out/install-late-hivemind.log" || {
        cat "$out/install-late-hivemind.log"; echo "install did not report hivemind's registration"; return 1; }
    psql "$db_url" -v ON_ERROR_STOP=on -tAc \
        "SELECT depends_on FROM hafd.application_dependencies WHERE application = 'lite_social' ORDER BY 1" \
        > "$out/install-deps.txt" || return 1
    [ "$(paste -sd, "$out/install-deps.txt")" = "hivemind,l2,lite_account,lite_posts" ] || {
        cat "$out/install-deps.txt"; echo "unexpected registry dependencies"; return 1; }
    # hivemind before hivemind#445 registered as `hivemind_app`: re-register the stub so and
    # reinstall; the dependency follows the entry's name.
    psql "$db_url" -v ON_ERROR_STOP=on -q -c "SELECT hive.app_unregister('hivemind')" \
        -c "SET hivemind_stub.app_name = 'hivemind_app'" -f tests/sql/hivemind_app_stub.sql || return 1
    scripts/install_app.sh "--postgres-url=$db_url" --hivemind-wait=0 > "$out/install-old-hivemind.log" 2>&1 || {
        cat "$out/install-old-hivemind.log"; echo "install with hivemind registered as hivemind_app failed"; return 1; }
    [ "$(psql "$db_url" -v ON_ERROR_STOP=on -tAc \
        "SELECT string_agg(depends_on, ',' ORDER BY depends_on) FROM hafd.application_dependencies
         WHERE application = 'lite_social'")" = "hivemind_app,l2,lite_account,lite_posts" ] || {
        echo "unexpected registry dependencies with hivemind registered as hivemind_app"; return 1; }
    # The install registers lite_social with lite_posts' serving seam.
    [ "$(psql "$db_url" -v ON_ERROR_STOP=on -tAc \
        "SELECT lite_posts.intercept('lite', 'get_info', '{}')->'apps'->>'social'")" = "lite_social" ] || {
        echo "lite.get_info does not list apps.social after the install"; return 1; }
    # The context syncs in massive ranges far from head and live near it, and processes
    # blocks while hived replays when HAF offers that.
    [ "$(context_stages)" = "MASSIVE_PROCESSING:101:10000,live:0:1" ] || {
        context_stages; echo "unexpected synchronization stages after a fresh install"; return 1; }
    [ "$(psql "$db_url" -v ON_ERROR_STOP=on -tAc \
        "SELECT to_regprocedure('hive.app_context_set_early_block_processing(hive.contexts_group, boolean)') IS NULL
                OR (to_jsonb(c)->>'early_block_processing')::boolean
         FROM hafd.contexts c WHERE c.name = 'lite_social'")" = "t" ] || {
        echo "lite_social did not opt into early block processing"; return 1; }
    # Reinstall over installed dependencies (what a haf_api_node `up` does): it must
    # notice the context and skip, not fail -- and give a context created without
    # stages (an install from before they were declared) the stages.
    psql "$db_url" -v ON_ERROR_STOP=on -qc "UPDATE hafd.contexts SET stages = NULL WHERE name = 'lite_social'" || return 1
    scripts/install_app.sh "--postgres-url=$db_url" > "$out/install-again.log" 2>&1 || {
        cat "$out/install-again.log"; echo "second install failed"; return 1; }
    grep -q 'already exists' "$out/install-again.log" || {
        cat "$out/install-again.log"; echo "second install did not report the existing context"; return 1; }
    [ "$(context_stages)" = "MASSIVE_PROCESSING:101:10000,live:0:1" ] || {
        context_stages; echo "the reinstall did not give the existing context its stages"; return 1; }
}

context_stages() {  # lite_social's stages as name:min_head_block_distance:blocks_limit_in_group, in order
    psql "$db_url" -v ON_ERROR_STOP=on -tAc \
        "SELECT string_agg(format('%s:%s:%s', s.name, s.min_head_block_distance, s.blocks_limit_in_group), ',' ORDER BY s.ord)
         FROM hafd.contexts c CROSS JOIN LATERAL unnest(c.stages) WITH ORDINALITY AS s(name, min_head_block_distance,
              blocks_limit_in_group, processing_alarm_threshold, ord)
         WHERE c.name = 'lite_social'"
}

step_process_blocks_stop() {
    process_blocks_stops_on_term "" || return 1
    # With LOG_FILE set the output goes to the file as well, through to the last line.
    local log_file="$out/process-blocks-log-file.log"
    rm -f "$log_file"
    process_blocks_stops_on_term "$log_file" || return 1
    local line
    for line in 'Starting lite_social processing' 'Stopped (command exit status'; do
        grep -qF "$line" "$out/process-blocks.log" || {
            cat "$out/process-blocks.log"; echo "stdout lacks '$line' with LOG_FILE set"; return 1; }
        grep -qF "$line" "$log_file" || {
            cat "$log_file"; echo "LOG_FILE lacks '$line'"; return 1; }
    done
    # A psql failure that is not a stop keeps its non-zero status (restart policies apply).
    LOG_FILE="$log_file" scripts/process_blocks.sh "--postgres-url=postgresql://haf_admin@127.0.0.1:1/haf_block_log" \
        > "$out/process-blocks.log" 2>&1 && {
        cat "$out/process-blocks.log"; echo "process_blocks.sh against an unreachable database exited 0"; return 1; }
    return 0
}

process_blocks_stops_on_term() {  # LOG_FILE value
    # SIGTERM (docker stop) cancels the running CALL main: the script exits 0 within
    # seconds and leaves no session behind.
    local app_url="$db_url?application_name=lite_social_processing" log="$out/process-blocks.log" pid rc=0
    LOG_FILE="$1" scripts/process_blocks.sh "--postgres-url=$app_url" > "$log" 2>&1 &
    pid=$!
    for _ in $(seq 60); do
        [ "$(processing_sessions "state = 'active' AND query LIKE 'CALL main%'")" = 1 ] && break
        sleep 1
    done
    [ "$(processing_sessions "state = 'active' AND query LIKE 'CALL main%'")" = 1 ] || {
        kill "$pid"; cat "$log"; echo "processing did not reach CALL main"; return 1; }
    local t0=$SECONDS
    kill -TERM "$pid"
    for _ in $(seq 10); do
        kill -0 "$pid" 2>/dev/null || break
        sleep 1
    done
    kill -0 "$pid" 2>/dev/null && { kill -KILL "$pid"; cat "$log"; echo "process_blocks.sh ignored SIGTERM for 10s"; return 1; }
    wait "$pid" || rc=$?
    [ "$rc" -eq 0 ] || { cat "$log"; echo "stopped process_blocks.sh exited $rc, not 0"; return 1; }
    echo "stopped in $((SECONDS - t0))s"
    for _ in $(seq 5); do
        [ "$(processing_sessions "true")" = 0 ] && break
        sleep 1
    done
    [ "$(processing_sessions "true")" = 0 ] || { echo "the processing session outlived the stop"; return 1; }
}

processing_sessions() {  # the number of lite_social_processing sessions matching the condition
    psql "$db_url" -v ON_ERROR_STOP=on -tAc \
        "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'lite_social_processing' AND ($1)"
}

step_e2e() {
    # As scripts/run_e2e_test.sh: the test modules are staged into the harness's
    # applications dir (it provides the haf_node fixture); only ours are run.
    local apps=/haf_src/tests/integration/system/applications
    cp "$src"/tests/integration/*.py "$apps/" || return 1
    # The staged test finds this repository through LITE_SOCIAL_DIR and the apps it
    # installs first through L2_FRAMEWORK_DIR / LITE_ACCOUNT_DIR / REPUTATION_TRACKER_DIR /
    # LITE_POSTS_DIR (its file location would otherwise name the harness tree).
    export LITE_SOCIAL_DIR="$src" LITE_POSTS_DIR=/lite_posts REPUTATION_TRACKER_DIR=/reputation_tracker \
        LITE_ACCOUNT_DIR=/lite_account L2_FRAMEWORK_DIR=/l2_framework \
        HIVED_PATH=/home/hived/bin/hived GET_DEV_KEY_PATH=/home/hived/bin/get_dev_key \
        CLI_WALLET_PATH=/home/hived/bin/cli_wallet BLOCK_LOG_UTIL_PATH=/home/hived/bin/block_log_util \
        COMPRESS_BLOCK_LOG_PATH=/home/hived/bin/compress_block_log DB_URL="$db_url"
    cd "$harness" || return 1
    poetry run pytest -p no:cacheprovider -o addopts= --junitxml="$out/e2e.xml" \
        "$apps/test_lite_social.py"
}

for s in ${L2_CHECK_STEPS:?L2_CHECK_STEPS must list the steps}; do
    case "$s" in
        install) run install step_install; run process-blocks-stop step_process_blocks_stop ;;
        e2e) run e2e step_e2e ;;
        *) echo "unknown step: $s" >&2; status=1 ;;
    esac
done
exit "$status"
