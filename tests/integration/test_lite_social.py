"""Testnet integration test for the lite_social app (hive/haf#214 Phase 3).

Runs against a testnet HAF with the four apps installed in dependency order
(l2_framework `l2`, lite_account, lite_posts, lite_social) and a stand-in for hivemind
(tests/sql/hivemind_app_stub.sql: the registry entry `hivemind_app` and the account /
community / role tables the app reads; there is no synced hivemind in CI).

Skeleton scenarios (the op set lands with hive/lite_social#1, which extends this file):
  dispatch : an L2 op signed by a registered lite account reaches the app and gets a
             receipt -- rejected as unknown while the skeleton knows no method.
  gating   : the loop is capped by hivemind's reported completed block (the registry
             dependency): with the stub holding at head-2 the dependency limit is head-2;
             released, the loop drives to head.
  install  : the second install over an existing context is a no-op (covered by the AIDEV
             install step as well).

Env (run_e2e_test.sh copies this file into the HAF tree, so paths come from the
environment): LITE_SOCIAL_DIR, LITE_POSTS_DIR, LITE_ACCOUNT_DIR, L2_FRAMEWORK_DIR, and the
custom_json ids LITE_ACCOUNT_APP_ID / LITE_POSTS_APP_ID / LITE_SOCIAL_APP_ID (a test
namespace run sets them to *_test).
"""
from __future__ import annotations

import json
import os
import subprocess
import tempfile
from pathlib import Path

import test_tools as tt
from schemas.operations.custom_json_operation import CustomJsonOperation
from sqlalchemy.sql import text

from haf_local_tools.haf_node.monolithic_workaround import apply_block_log_type_to_monolithic_workaround
from haf_local_tools.system.haf import connect_nodes

REPO_ROOT = Path(os.getenv("LITE_SOCIAL_DIR", Path(__file__).resolve().parents[2]))
L2_FRAMEWORK_DIR = Path(os.getenv("L2_FRAMEWORK_DIR", REPO_ROOT.parent / "l2_framework"))
LITE_ACCOUNT_DIR = Path(os.getenv("LITE_ACCOUNT_DIR", REPO_ROOT.parent / "lite_account"))
LITE_POSTS_DIR = Path(os.getenv("LITE_POSTS_DIR", REPO_ROOT.parent / "lite_posts"))
LS_SCHEMA = "lite_social"     # schema / HAF context (fixed)
LP_SCHEMA = "lite_posts"
LA_SCHEMA = "lite_account"
# custom_json ids (= in-body `app`), overridable so the test can run in a separate
# on-chain namespace exactly as a test deployment would.
LS = os.getenv("LITE_SOCIAL_APP_ID", LS_SCHEMA)
LP = os.getenv("LITE_POSTS_APP_ID", LP_SCHEMA)
LA = os.getenv("LITE_ACCOUNT_APP_ID", LA_SCHEMA)
STUB_SQL = REPO_ROOT / "tests" / "sql" / "hivemind_app_stub.sql"


# --------------------------------------------------------------------------- #
# install / drive
# --------------------------------------------------------------------------- #
def install_apps(haf_node) -> None:
    """l2_framework, lite_account, lite_posts, the hivemind stand-in, then lite_social."""
    url = haf_node.database_url
    for d, app_id in ((L2_FRAMEWORK_DIR, None), (LITE_ACCOUNT_DIR, LA), (LITE_POSTS_DIR, LP)):
        args = [str(d / "scripts" / "install_app.sh"), f"--postgres-url={url}"]
        if app_id is not None:
            args.append(f"--app-id={app_id}")
        subprocess.run(args, check=True)
    subprocess.run(["psql", url, "-v", "ON_ERROR_STOP=on", "-q", "-f", str(STUB_SQL)], check=True)
    subprocess.run([str(REPO_ROOT / "scripts" / "install_app.sh"), f"--postgres-url={url}", f"--app-id={LS}"],
                   check=True)


def _run_loop(url: str, schema: str, head: int) -> None:
    with tempfile.NamedTemporaryFile("w", suffix=".sql", delete=False) as f:
        f.write(f"SET search_path TO {schema}, hive, hafd, public;\n")
        f.write(f"CALL main('{schema}'::hive.context_name, {head});\n")
        path = f.name
    subprocess.run(["psql", url, "-v", "ON_ERROR_STOP=on", "-f", path], check=True)


def drive_deps_to_head(haf_node, head: int) -> None:
    for schema in ("l2", LA_SCHEMA, LP_SCHEMA):
        _run_loop(haf_node.database_url, schema, head)


def drive_to_head(haf_node, head: int) -> None:
    drive_deps_to_head(haf_node, head)
    _run_loop(haf_node.database_url, LS_SCHEMA, head)


def hold_hivemind_at(session, block: int | None) -> None:
    """Steer the stub's completed block: None releases it (HAF's irreversible head)."""
    session.execute(text("DELETE FROM hivemind_app.stub_state"))
    if block is not None:
        session.execute(text("INSERT INTO hivemind_app.stub_state VALUES (:b)"), {"b": block})
    session.commit()


def dependency_limit(session) -> int:
    return session.execute(text(
        "SELECT hive.app_dependencies_block_limit(ARRAY['lite_social']::hive.contexts_group)")).scalar()


def current_block(session, context: str) -> int:
    return session.execute(text("SELECT hive.app_get_current_block_num(:c)"), {"c": context}).scalar()


# --------------------------------------------------------------------------- #
# L2 tx / op builders (as lite_posts' test)
# --------------------------------------------------------------------------- #
def signed_fields(app: str, operations: list, expiration: str, nonce: str | None = None) -> dict:
    sf = {"app": app, "version": 1, "operations": operations, "expiration": expiration}
    if nonce is not None:
        sf["nonce"] = nonce
    return sf


def signer(wallet):
    from test_tools.__private.user_handles.get_implementation import get_implementation
    from test_tools.__private.wallet.wallet import Wallet
    bk = get_implementation(wallet, Wallet).beekeeper_wallet
    return lambda digest_hex, public_key: bk.sign_digest(sig_digest=digest_hex, key=public_key)


def digest_hex(session, sf: dict) -> str:
    return session.execute(
        text("SELECT encode(hive.l2_transaction_digest(CAST(:sf AS jsonb), NULL), 'hex')"),
        {"sf": json.dumps(sf)},
    ).scalar()


def signed_tx(session, sign, app: str, operations: list, expiration: str, keys: list[str],
              nonce: str | None = None) -> dict:
    sf = signed_fields(app, operations, expiration, nonce)
    return {**sf, "signatures": [sign(digest_hex(session, sf), pk) for pk in keys]}


def unsigned_tx(app: str, operations: list, expiration: str) -> dict:
    return {**signed_fields(app, operations, expiration), "signatures": []}


def key_member(stm: str, weight: int = 1) -> dict:
    return {"member": {"type": "secp256k1", "value": stm}, "weight": weight}


def authority(keys: list[str], threshold: int = 1) -> dict:
    return {"weight_threshold": threshold, "key_auths": [key_member(k) for k in keys], "account_auths": []}


def register_account_op(name: str, owner: dict, posting: dict) -> dict:
    return {"method": "register_account", "args": {"name": name, "owner": owner, "posting": posting}}


def future_iso(node, minutes: int = 30) -> str:
    head_time = tt.Time.parse(node.api.database.get_dynamic_global_properties().time)
    return tt.Time.serialize(head_time + tt.Time.minutes(minutes),
                             format_=tt.TimeFormats.DEFAULT_FORMAT_WITH_MILLIS)[:19]


def receipts(session, after_block: int) -> list[tuple[str, str | None]]:
    return session.execute(text(
        "SELECT status, error FROM lite_social.l2_receipts WHERE block_num > :b ORDER BY l1_op_id"),
        {"b": after_block}).fetchall()


def lite_account_registered(session, name: str) -> bool:
    return session.execute(text("SELECT EXISTS (SELECT 1 FROM lite_account.lite_accounts WHERE name = :n)"),
                           {"n": name}).scalar()


# --------------------------------------------------------------------------- #
# test
# --------------------------------------------------------------------------- #
def test_lite_social_skeleton(haf_node, record_property):
    init_node = tt.InitNode()
    apply_block_log_type_to_monolithic_workaround(init_node)
    init_node.run()
    connect_nodes(init_node, haf_node)
    haf_node.run(wait_for_live=True)
    session = haf_node.session
    install_apps(haf_node)

    deps = [d for (d,) in session.execute(text(
        "SELECT depends_on FROM hafd.application_dependencies WHERE application = 'lite_social' ORDER BY 1")).fetchall()]
    assert deps == ["hivemind_app", "l2", "lite_account", "lite_posts"]

    wallet = tt.Wallet(attach_to=init_node)
    sign = signer(wallet)
    relay = "initminer"   # broadcasts the custom_jsons (pays RC)

    alice_owner, alice_post = tt.Account("alice", secret="o"), tt.Account("alice", secret="p")
    wallet.api.import_key(alice_post.private_key)

    def broadcast(app_id: str, tx: dict) -> None:
        op = CustomJsonOperation(required_auths=[], required_posting_auths=[relay],
                                 id_=app_id, json_=json.dumps(tx))
        wallet.send([op], broadcast=True, blocking=True)

    # --- a lite account to sign with ---
    broadcast(LA, unsigned_tx(LA, [register_account_op("alice", authority([alice_owner.public_key]),
                                                       authority([alice_post.public_key]))],
                              future_iso(init_node)))
    init_node.wait_number_of_blocks(2)
    h0 = init_node.get_last_block_number()
    haf_node.wait_for_block_with_number(h0)
    drive_to_head(haf_node, h0)
    assert lite_account_registered(session, "alice")

    # --- dispatch: an op signed by alice reaches lite_social and gets a receipt ---
    broadcast(LS, signed_tx(session, sign, LS,
                            [{"method": "follow", "args": {"follower": "alice", "following": "initminer"}}],
                            future_iso(init_node), [alice_post.public_key]))
    init_node.wait_number_of_blocks(2)
    h1 = init_node.get_last_block_number()
    haf_node.wait_for_block_with_number(h1)
    drive_to_head(haf_node, h1)

    got = receipts(session, h0)
    assert len(got) == 1, got
    status, error = got[0]
    assert status == "rejected" and "unknown lite_social method: follow" in (error or ""), got

    # --- gating: hivemind's completed block caps the loop ---
    init_node.wait_number_of_blocks(4)
    h2 = init_node.get_last_block_number()
    haf_node.wait_for_block_with_number(h2)
    drive_deps_to_head(haf_node, h2)
    hold_hivemind_at(session, h2 - 2)
    assert dependency_limit(session) == h2 - 2
    _run_loop(haf_node.database_url, LS_SCHEMA, h2 - 2)
    assert current_block(session, LS_SCHEMA) == h2 - 2
    hold_hivemind_at(session, None)
    assert dependency_limit(session) >= h2
    _run_loop(haf_node.database_url, LS_SCHEMA, h2)
    assert current_block(session, LS_SCHEMA) == h2

    record_property("lite_social_head", h2)
