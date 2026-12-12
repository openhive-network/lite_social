#!/bin/bash
# Run the lite_social integration test (tests/integration/test_lite_social.py) under the
# HAF test-tools harness, inside a testnet HAF container.
#
# lite_social is a consumer of the l2_framework, lite_account AND lite_posts, and lite_posts
# of reputation_tracker, so this needs FIVE checkouts (this repo + those four) and a testnet
# HAF image that contains the l2_framework crypto C functions (hive.l2_transaction_digest /
# l2_pubkey_to_bytea).
# hivemind is stood in for by tests/sql/hivemind_app_stub.sql (applied by the test).
#
# Env:
#   HAF_TESTNET_IMAGE  (required) testnet HAF image with the l2 crypto functions
#   HAF_SRC_DIR        (required) path to a HAF checkout (provides haf-local-tools)
#   L2_FRAMEWORK_DIR   (required) path to an l2_framework checkout
#   LITE_ACCOUNT_DIR   (required) path to a lite_account checkout
#   LITE_POSTS_DIR     (required) path to a lite_posts checkout
#   REPUTATION_TRACKER_DIR (required) path to a reputation_tracker checkout (installed before lite_posts)
#   LITE_SOCIAL_DIR    (default: repo root of this script)
#   KEEP_CONTAINER     (optional) if set, don't remove the container on exit
#   LITE_ACCOUNT_APP_ID (optional) custom_json id override: run the test in a separate on-chain namespace
#   LITE_POSTS_APP_ID  (optional) custom_json id override: run the test in a separate on-chain namespace
#   LITE_SOCIAL_APP_ID (optional) custom_json id override: run the test in a separate on-chain namespace
set -euo pipefail

SCRIPTPATH="$( cd -- "$(dirname "$0")" >/dev/null 2>&1 ; pwd -P )"
LITE_SOCIAL_DIR="${LITE_SOCIAL_DIR:-$(cd "${SCRIPTPATH}/.." && pwd)}"
: "${HAF_TESTNET_IMAGE:?set HAF_TESTNET_IMAGE to a testnet HAF image with the l2 crypto functions}"
: "${HAF_SRC_DIR:?set HAF_SRC_DIR to a HAF checkout (for tests/integration/haf-local-tools)}"
: "${L2_FRAMEWORK_DIR:?set L2_FRAMEWORK_DIR to an l2_framework checkout}"
: "${LITE_ACCOUNT_DIR:?set LITE_ACCOUNT_DIR to a lite_account checkout}"
: "${LITE_POSTS_DIR:?set LITE_POSTS_DIR to a lite_posts checkout}"
: "${REPUTATION_TRACKER_DIR:?set REPUTATION_TRACKER_DIR to a reputation_tracker checkout}"

CONTAINER="${CONTAINER_NAME:-lite-social-e2e-$$}"
# What the image carries: the checkout is mounted read-only under another owner, so git in
# the container may refuse it ("dubious ownership") and install_app.sh would record "unknown".
LITE_SOCIAL_VERSION="${LITE_SOCIAL_VERSION:-$(git -C "$LITE_SOCIAL_DIR" rev-parse HEAD 2>/dev/null || true)}"
export LITE_SOCIAL_VERSION

cleanup() { [ -n "${KEEP_CONTAINER:-}" ] || docker rm -f "$CONTAINER" >/dev/null 2>&1 || true; }
trap cleanup EXIT

echo "Starting testnet HAF container ($HAF_TESTNET_IMAGE) as $CONTAINER ..."
docker run -d --name "$CONTAINER" \
  -e LITE_ACCOUNT_APP_ID \
  -e LITE_POSTS_APP_ID \
  -e LITE_SOCIAL_APP_ID \
  -e LITE_SOCIAL_VERSION \
  -e L2_FRAMEWORK_DIR=/l2_framework \
  -e LITE_ACCOUNT_DIR=/lite_account \
  -e LITE_POSTS_DIR=/lite_posts \
  -e REPUTATION_TRACKER_DIR=/reputation_tracker \
  -e LITE_SOCIAL_DIR=/lite_social \
  -v "${HAF_SRC_DIR}:/haf_src:rw" \
  -v "${L2_FRAMEWORK_DIR}:/l2_framework:ro" \
  -v "${LITE_ACCOUNT_DIR}:/lite_account:ro" \
  -v "${LITE_POSTS_DIR}:/lite_posts:ro" \
  -v "${REPUTATION_TRACKER_DIR}:/reputation_tracker:ro" \
  -v "${LITE_SOCIAL_DIR}:/lite_social:ro" \
  "$HAF_TESTNET_IMAGE" --skip-hived >/dev/null

echo "Waiting for PostgreSQL ..."
for _ in $(seq 1 30); do
  if docker exec "$CONTAINER" pg_isready -h 127.0.0.1 -p 5432 >/dev/null 2>&1; then break; fi
  sleep 2
done

echo "Preparing the container (git, pg_hba trust for local TCP) ..."
docker exec -u 0 "$CONTAINER" bash -lc '
  set -e
  command -v git >/dev/null 2>&1 || { apt-get update -qq && apt-get install -y -qq git >/dev/null; }
  HBA=$(su postgres -c "psql -tAc \"SHOW hba_file\"")
  grep -q "127.0.0.1/32 trust" "$HBA" || { echo "host all all 127.0.0.1/32 trust" >> "$HBA"; echo "host all all ::1/128 trust" >> "$HBA"; }
  su postgres -c "psql -tAc \"SELECT pg_reload_conf()\"" >/dev/null
'

echo "Installing the test-tools (poetry) environment ..."
docker exec "$CONTAINER" bash -lc '
  set -e
  export PATH="$HOME/.local/bin:$PATH"
  # PEP 668: Debian-managed Python in the HAF image; throwaway container. The image points
  # pip at an internal cache whose name resolves flakily (IPv6-only record), so retry and
  # finally fall back to the public index. pipx>=1.19.3 needs a newer packaging than Debian
  # ships, and >=1.20.0 rejects the group-writable ~/.local/share of the HAF image.
  pip_install() { python3.14 -m pip install -q --break-system-packages pipx==1.19.2; }
  pip_install || { sleep 5; pip_install; } || { sleep 10; pip_install; } || {
    echo "pip via ${PIP_INDEX_URL:-default index} failed; falling back to public PyPI"
    unset PIP_INDEX_URL PIP_TRUSTED_HOST
    pip_install
  }
  python3.14 -m pipx install poetry==2.1.3 >/dev/null
  cd /haf_src/tests/integration/haf-local-tools && poetry install
  # the test module itself needs these (JCS sizing, bulk stub inserts); the AIDEV runtime
  # image bakes the same two into the harness env (.aidev/runtime/Dockerfile)
  poetry run pip install -q rfc8785 "psycopg[binary]"
'

echo "Staging the test ..."
docker exec "$CONTAINER" bash -lc '
  cp /lite_social/tests/integration/*.py /haf_src/tests/integration/system/applications/
'

echo "Running pytest ..."
docker exec "$CONTAINER" bash -lc '
  export PATH="$HOME/.local/bin:$PATH"
  export HIVED_PATH=/home/hived/bin/hived GET_DEV_KEY_PATH=/home/hived/bin/get_dev_key CLI_WALLET_PATH=/home/hived/bin/cli_wallet
  export BLOCK_LOG_UTIL_PATH=/home/hived/bin/block_log_util COMPRESS_BLOCK_LOG_PATH=/home/hived/bin/compress_block_log
  export DB_URL=postgresql://haf_admin@127.0.0.1:5432/haf_block_log
  export L2_FRAMEWORK_DIR=/l2_framework
  export LITE_ACCOUNT_DIR=/lite_account
  export LITE_POSTS_DIR=/lite_posts
  export REPUTATION_TRACKER_DIR=/reputation_tracker
  export LITE_SOCIAL_DIR=/lite_social
  APPS=/haf_src/tests/integration/system/applications
  cd /haf_src/tests/integration/haf-local-tools
  poetry run pytest -p no:cacheprovider -o addopts= \
    --junitxml=/tmp/lite_social_e2e_report.xml \
    "$APPS/test_lite_social.py"
'

docker cp "$CONTAINER:/tmp/lite_social_e2e_report.xml" "${LITE_SOCIAL_DIR}/lite_social_e2e_report.xml" 2>/dev/null || true
echo "E2E test passed."
