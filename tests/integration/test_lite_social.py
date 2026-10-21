"""Testnet integration test for the lite_social app (hive/haf#214 Phase 3).

Runs against a testnet HAF with the four apps installed in dependency order
(l2_framework `l2`, lite_account, lite_posts, lite_social) and a stand-in for hivemind
(tests/sql/hivemind_app_stub.sql: the registry entry `hivemind_app` and the account /
community / role / post tables the app reads; there is no synced hivemind in CI). The test
fills the stand-in: the L1 accounts it creates on the testnet (with ids), community
hive-100001 (mod1 a mod, member1 a member, admin1 an admin) and three L1 posts by
initminer (a root post, a reply, a deleted root post). Through lite_posts, alice attests
a root post and a reply that the gate gate1 posted for it.

Scenarios, each phase followed by the exact contents of every lite_social table and the
receipts (status and message of every L2 tx, in order):
  setup    : lite accounts alice and bob (lite_account), the gate and alice's attested
             posts (lite_posts), initminer given a posting key the test holds.
  graph    : follow / unfollow (lite->lite, lite->L1, L1->lite, re-follow and unfollow of
             a missing edge: applied, no change), unknown lite / L1 targets, L1->L1, self,
             bare names; mute removes the follow and follow removes the mute; blacklists
             independent of both; follow_blacklist / follow_muted and their rejections; an
             unknown method; alice's op signed by bob's key -> auth_failed.
  posts    : reblog of an L1 root post and of the attested root post; the L1 reply, the
             attested reply, an unknown and a deleted post, an L1 actor -> rejected;
             unreblog. subscribe / unsubscribe, an unknown community. set_profile: valid,
             replace, a large profile, an unknown key, an L1 actor; and at the l2_apply
             callback (L1 cannot carry such an op), exactly 8192 bytes of JCS applies and
             8193 is rejected.
  moderate : community_set_role (mod1 sets alice member then muted; member1, mod1 to its
             own rank, owner, a lite actor, an L1 target -> rejected; admin1 sets bob mod,
             mod1 cannot change bob, guest deletes) and community_mute_post /
             community_unmute_post (mod1 on the attested posts; member1, a non-attested
             post, a lite actor -> rejected); a wrong signer -> auth_failed.
  gating   : the loop is capped by hivemind's reported completed block (the registry
             dependency): with the stub holding at head-2 the dependency limit is head-2;
             released, the loop drives to head.
  batch    : a mix of the ops whose outcome depends on earlier ops of the same range, sent
             before lite_social processes any of their blocks and processed as ONE range
             (the context given a batching stage, as lite_posts' phase 6 does): the same
             outcome as block by block.

Env (run_e2e_test.sh copies this file into the HAF tree, so paths come from the
environment): LITE_SOCIAL_DIR, LITE_POSTS_DIR, LITE_ACCOUNT_DIR, L2_FRAMEWORK_DIR, and the
custom_json ids LITE_ACCOUNT_APP_ID / LITE_POSTS_APP_ID / LITE_SOCIAL_APP_ID (a test
namespace run sets them to *_test).
"""
from __future__ import annotations

import itertools
import json
import os
import subprocess
import tempfile
import time
from collections import Counter
from pathlib import Path

import psycopg
import rfc8785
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

COMMUNITY = "hive-100001"
# hivemind ids of the L1 accounts in the stand-in (hive_accounts), and their community roles
HIVE_ACCOUNT_IDS = {"initminer": 1, "mod1": 2, "member1": 3, "admin1": 4, "gate1": 5}
COMMUNITY_ROLES = {"mod1": 4, "member1": 2, "admin1": 6}
# hivemind posts in the stand-in: permlink -> (id, depth, counter_deleted), all by initminer
L1_POSTS = {"l1-root": (1, 0, 0), "l1-reply": (2, 1, 0), "l1-deleted": (3, 0, 1)}
TITLE, BODY, TAGS = "t", "b", ["test"]

# every lite_social table with its columns (block_num last)
TABLES = {
    "follows": "follower, following, block_num",
    "mutes": "observer, muted, block_num",
    "blacklists": "observer, target, block_num",
    "list_follows": "observer, source, kind, block_num",
    "reblogs": "did, author, permlink, block_num",
    "subscriptions": "did, community, block_num",
    "profiles": "did, profile, block_num",
    "community_roles": "community, did, role_id, set_by, block_num",
    "muted_posts": "community, author, permlink, set_by, notes, block_num",
}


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


def fill_hivemind_stub(session) -> None:
    """The hivemind state the ops are validated against (the stand-in's tables)."""
    for name, id_ in HIVE_ACCOUNT_IDS.items():
        session.execute(text("INSERT INTO hivemind_app.hive_accounts (id, name) VALUES (:i, :n)"),
                        {"i": id_, "n": name})
    session.execute(text("INSERT INTO hivemind_app.hive_communities (id, name) VALUES (1, :c)"), {"c": COMMUNITY})
    for name, role in COMMUNITY_ROLES.items():
        session.execute(text(
            "INSERT INTO hivemind_app.hive_roles (account_id, community_id, role_id) VALUES (:a, 1, :r)"),
                        {"a": HIVE_ACCOUNT_IDS[name], "r": role})
    for permlink, (id_, depth, deleted) in L1_POSTS.items():
        session.execute(text("INSERT INTO hivemind_app.hive_permlink_data (id, permlink) VALUES (:i, :p)"),
                        {"i": id_, "p": permlink})
        session.execute(text(
            "INSERT INTO hivemind_app.hive_posts (id, author_id, permlink_id, community_id, depth, counter_deleted) "
            "VALUES (:i, :a, :i, 1, :d, :x)"), {"i": id_, "a": HIVE_ACCOUNT_IDS["initminer"], "d": depth, "x": deleted})
    session.commit()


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


def content_hash(session, parent_author: str, parent_permlink: str) -> str:
    """lite_posts' content hash of a gate comment with TITLE / BODY / TAGS."""
    content = {"parent_author": parent_author, "parent_permlink": parent_permlink,
               "title": TITLE, "body": BODY, "tags": TAGS}
    return session.execute(
        text("SELECT encode(hive.l2_transaction_digest(CAST(:c AS jsonb), NULL), 'hex')"),
        {"c": json.dumps(content)},
    ).scalar()


def future_iso(node, minutes: int = 30) -> str:
    head_time = tt.Time.parse(node.api.database.get_dynamic_global_properties().time)
    return tt.Time.serialize(head_time + tt.Time.minutes(minutes),
                             format_=tt.TimeFormats.DEFAULT_FORMAT_WITH_MILLIS)[:19]


def lite(name: str) -> str:
    return f"did:lite:{name}"


def hive(name: str) -> str:
    return f"did:hive:{name}"


def op(method: str, actor: str, **args) -> dict:
    return {"method": method, "args": {"actor": actor, **args}}


def jcs_size(value) -> int:
    return len(rfc8785.dumps(value))


def sized_profile(size: int) -> dict:
    """A profile of exactly `size` bytes of JCS text (escapes and a 2-byte character included)."""
    profile = {"name": "é", "about": "\"\n"}
    profile["about"] += "x" * (size - jcs_size(profile))
    assert jcs_size(profile) == size
    return profile


def apply_rolled_back(url: str, operation: dict, block: int) -> str | None:
    """The app's l2_apply callback run on its own, then rolled back: None when the op
    applies, else its rejection message. For ops L1 cannot carry: a custom_json holds at
    most 8192 bytes, and the harness re-encodes it (never shorter than JCS), so a profile
    at the 8192-byte JCS limit never fits one."""
    with psycopg.connect(url) as conn:
        try:
            conn.execute("SELECT lite_social.l2_apply(%s::jsonb, %s)", (json.dumps(operation), block))
            return None
        except psycopg.errors.RaiseException as error:
            return error.diag.message_primary
        finally:
            conn.rollback()


# --------------------------------------------------------------------------- #
# queries
# --------------------------------------------------------------------------- #
def receipts(session, after_block: int) -> list[tuple[str, str | None, int]]:
    return session.execute(text(
        "SELECT status, error, block_num FROM lite_social.l2_receipts WHERE block_num > :b ORDER BY l1_op_id"),
        {"b": after_block}).fetchall()


def receipt_counts(session, after_block: int) -> dict:
    rows = session.execute(text(
        "SELECT status, count(*) FROM lite_social.l2_receipts WHERE block_num > :b GROUP BY status"),
        {"b": after_block}).fetchall()
    return {status: n for status, n in rows}


def profile_row(did: str, profile: dict, block: int) -> tuple:
    """A profiles row in a hashable, comparable form (the JSONB as sorted JSON text)."""
    return (did, json.dumps(profile, sort_keys=True), block)


def table_rows(session, table: str) -> set[tuple]:
    rows = session.execute(text(f"SELECT {TABLES[table]} FROM lite_social.{table}")).fetchall()
    if table == "profiles":
        return {profile_row(*r) for r in rows}
    return {tuple(r) for r in rows}


def assert_tables(session, expected: dict[str, set[tuple]]) -> None:
    """Every lite_social table holds exactly the expected rows (none when not named)."""
    for table in TABLES:
        want = expected.get(table, set())
        got = table_rows(session, table)
        assert got == want, (table, sorted(got - want), sorted(want - got))


def lite_account_registered(session, name: str) -> bool:
    return session.execute(text("SELECT EXISTS (SELECT 1 FROM lite_account.lite_accounts WHERE name = :n)"),
                           {"n": name}).scalar()


def attested_current(session, l1_author: str, permlink: str) -> bool:
    return bool(session.execute(text(
        "SELECT is_current FROM lite_posts.attested_posts WHERE l1_author = :a AND permlink = :p"),
        {"a": l1_author, "p": permlink}).scalar())


# --------------------------------------------------------------------------- #
# phases: the L2 txs of one phase and the receipt each must get
# --------------------------------------------------------------------------- #
APPLIED = ("applied", None)
AUTH_FAILED = ("auth_failed", None)


def rejected(message: str) -> tuple[str, str]:
    return ("rejected", message)


class Phase:
    """L2 txs broadcast in order (up to 5 custom_jsons per L1 tx: hived's per-account
    custom-op limit per block), each with its own nonce so equal ops stay distinct."""

    _nonces = itertools.count()

    def __init__(self, session, sign, wallet, init_node, relay: str) -> None:
        self.session, self.sign, self.wallet, self.relay = session, sign, wallet, relay
        self.expiration = future_iso(init_node)
        self.items: list[tuple[str, str, tuple[str, str | None]]] = []   # label, json, receipt

    def add(self, label: str, operation: dict, key: str, expect=APPLIED) -> None:
        tx = signed_tx(self.session, self.sign, LS, [operation], self.expiration, [key],
                       nonce=str(next(self._nonces)))
        self.items.append((label, json.dumps(tx), expect))

    def broadcast(self) -> None:
        for i in range(0, len(self.items), 5):
            self.wallet.send([CustomJsonOperation(required_auths=[], required_posting_auths=[self.relay],
                                                  id_=LS, json_=body) for _, body, _ in self.items[i:i + 5]],
                             broadcast=True, blocking=True)

    def check(self, after_block: int) -> dict[str, int]:
        """Every receipt as expected, in order; returns label -> block of the op."""
        got = receipts(self.session, after_block)
        want = [expect for _, _, expect in self.items]
        assert [(status, error) for status, error, _ in got] == want, \
            [(label, g[:2], w) for (label, _, w), g in zip(self.items, got) if g[:2] != w] or (len(got), len(want))
        assert receipt_counts(self.session, after_block) == dict(Counter(status for status, _ in want))
        return {label: block for (label, _, _), (_, _, block) in zip(self.items, got)}


# --------------------------------------------------------------------------- #
# test
# --------------------------------------------------------------------------- #
def test_lite_social(haf_node, record_property):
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
    fill_hivemind_stub(session)

    wallet = tt.Wallet(attach_to=init_node)
    sign = signer(wallet)
    relay = "initminer"   # broadcasts the custom_jsons (pays RC)

    def broadcast(app_id: str, tx: dict) -> None:
        op_ = CustomJsonOperation(required_auths=[], required_posting_auths=[relay],
                                  id_=app_id, json_=json.dumps(tx))
        wallet.send([op_], broadcast=True, blocking=True)

    def drive() -> int:
        init_node.wait_number_of_blocks(2)
        head = init_node.get_last_block_number()
        haf_node.wait_for_block_with_number(head)
        drive_to_head(haf_node, head)
        return head

    def phase() -> Phase:
        return Phase(session, sign, wallet, init_node, relay)

    # ===================================================================== #
    # Setup: L1 accounts (posting keys the test holds), lite accounts, the gate's
    # attested root post and reply.
    # ===================================================================== #
    l1_owner = tt.Account("gate1", secret="owner")
    post_key = {name: tt.Account(name, secret="posting") for name in ("gate1", "mod1", "member1", "admin1")}
    for name, key in post_key.items():
        wallet.api.create_account_with_keys("initminer", name, "{}", l1_owner.public_key, l1_owner.public_key,
                                            key.public_key, l1_owner.public_key)
        wallet.api.import_key(key.private_key)
    wallet.api.transfer_to_vesting("initminer", "gate1", tt.Asset.Test(100))   # RC for its comments
    # initminer signs L2 ops with a posting key of its own the test holds
    post_key["initminer"] = tt.Account("initminer", secret="posting")
    wallet.api.update_account_auth_key("initminer", "posting", post_key["initminer"].public_key, 1)
    wallet.api.import_key(post_key["initminer"].private_key)

    lite_keys = {name: (tt.Account(name, secret="o"), tt.Account(name, secret="p")) for name in ("alice", "bob")}
    exp = future_iso(init_node)
    for name, (owner, posting) in lite_keys.items():
        wallet.api.import_key(posting.private_key)
        broadcast(LA, unsigned_tx(LA, [register_account_op(name, authority([owner.public_key]),
                                                           authority([posting.public_key]))], exp))
        post_key[name] = posting
    key = {name: k.public_key for name, k in post_key.items()}
    broadcast(LP, signed_tx(session, sign, LP, [{"method": "register_gate", "args": {"account": "gate1"}}],
                            exp, [key["gate1"]]))
    drive()

    # gate1 posts for alice: a root post, then (past the 3 s reply interval) a reply to it
    marker = json.dumps({LP: {"attester": "alice", "alg": "lite-comment-v1"}, "tags": TAGS})
    wallet.api.post_comment("gate1", "lite-root", "", "test", TITLE, BODY, marker)
    init_node.wait_number_of_blocks(2)
    wallet.api.post_comment("gate1", "lite-reply", "gate1", "lite-root", TITLE, BODY, marker)
    drive()
    exp = future_iso(init_node)
    for permlink, (parent_author, parent_permlink) in (("lite-root", ("", "test")),
                                                       ("lite-reply", ("gate1", "lite-root"))):
        broadcast(LP, signed_tx(session, sign, LP, [{"method": "attest_post", "args": {
            "author": "alice", "l1_author": "gate1", "permlink": permlink,
            "content_hash": content_hash(session, parent_author, parent_permlink),
            "content_alg": "lite-comment-v1"}}], exp, [key["alice"]]))
    h0 = drive()
    assert lite_account_registered(session, "alice") and lite_account_registered(session, "bob")
    assert attested_current(session, "gate1", "lite-root") and attested_current(session, "gate1", "lite-reply")
    assert receipts(session, 0) == []
    state: dict[str, set[tuple]] = {}
    assert_tables(session, state)

    alice, bob, im, mod1, member1, admin1 = (lite("alice"), lite("bob"), hive("initminer"), hive("mod1"),
                                             hive("member1"), hive("admin1"))
    both_l1 = rejected("both sides are L1 accounts: hivemind owns that edge")

    # ===================================================================== #
    # Phase 1: follows, mutes, blacklists, list follows.
    # ===================================================================== #
    p = phase()
    p.add("unknown", {"method": "frobnicate", "args": {"actor": alice}}, key["alice"],
          rejected("unknown lite_social method: frobnicate"))
    p.add("f-ab", op("follow", alice, target=bob), key["alice"])
    p.add("f-ai", op("follow", alice, target=im), key["alice"])
    p.add("f-ia", op("follow", im, target=alice), key["initminer"])        # L1 -> lite, initminer's key
    p.add("f-ab-again", op("follow", alice, target=bob), key["alice"])     # applied, no change
    p.add("f-ba", op("follow", bob, target=alice), key["bob"])
    p.add("uf-ba", op("unfollow", bob, target=alice), key["bob"])
    p.add("uf-ba-again", op("unfollow", bob, target=alice), key["bob"])    # no edge: applied, no change
    p.add("f-unknown-lite", op("follow", alice, target=lite("nobody")), key["alice"],
          rejected("unknown lite account nobody"))
    p.add("f-unknown-l1", op("follow", alice, target=hive("nobody1")), key["alice"],
          rejected("unknown hive account nobody1"))
    p.add("f-l1-l1", op("follow", im, target=mod1), key["initminer"], both_l1)
    p.add("f-self", op("follow", alice, target=alice), key["alice"], rejected("cannot follow yourself"))
    p.add("f-bare-target", op("follow", alice, target="bob"), key["alice"],
          rejected("invalid identity bob: expected did:lite:<name> or did:hive:<name>"))
    p.add("f-bare-actor", op("follow", "alice", target=bob), key["alice"],
          rejected("invalid identity alice: expected did:lite:<name> or did:hive:<name>"))
    p.add("m-ai", op("mute", alice, target=im), key["alice"])              # drops f-ai
    p.add("m-ba", op("mute", bob, target=alice), key["bob"])
    p.add("m-self", op("mute", alice, target=alice), key["alice"], rejected("cannot mute yourself"))
    p.add("f-ai-2", op("follow", alice, target=im), key["alice"])          # drops m-ai
    p.add("m-ia", op("mute", im, target=alice), key["initminer"])          # drops f-ia
    p.add("b-ab", op("blacklist", alice, target=bob), key["alice"])        # f-ab stays
    p.add("b-ma", op("blacklist", mod1, target=alice), key["mod1"])
    p.add("b-ia", op("blacklist", im, target=alice), key["initminer"])
    p.add("ub-ia", op("unblacklist", im, target=alice), key["initminer"])
    p.add("b-l1-l1", op("blacklist", mod1, target=member1), key["mod1"], both_l1)
    p.add("b-self", op("blacklist", bob, target=bob), key["bob"], rejected("cannot blacklist yourself"))
    p.add("lb-am", op("follow_blacklist", alice, source=mod1), key["alice"])
    p.add("lm-ab", op("follow_muted", alice, source=bob), key["alice"])
    p.add("lm-ba", op("follow_muted", bob, source=alice), key["bob"])
    p.add("ulm-ba", op("unfollow_muted", bob, source=alice), key["bob"])
    p.add("lb-ma", op("follow_blacklist", mod1, source=alice), key["mod1"])   # L1 adopts a lite list
    p.add("lb-self", op("follow_blacklist", bob, source=bob), key["bob"],
          rejected("cannot follow your own blacklist"))
    p.add("lm-self", op("follow_muted", bob, source=bob), key["bob"], rejected("cannot follow your own mute list"))
    p.add("lm-l1-l1", op("follow_muted", im, source=mod1), key["initminer"], both_l1)
    p.add("lb-unknown", op("follow_blacklist", alice, source=lite("nobody")), key["alice"],
          rejected("unknown lite account nobody"))
    p.add("wrong-signer", op("mute", alice, target=bob), key["bob"], AUTH_FAILED)   # would drop f-ab
    p.broadcast()
    h1 = drive()
    b = p.check(h0)
    state["follows"] = {(alice, bob, b["f-ab"]), (alice, im, b["f-ai-2"])}
    state["mutes"] = {(bob, alice, b["m-ba"]), (im, alice, b["m-ia"])}
    state["blacklists"] = {(alice, bob, b["b-ab"]), (mod1, alice, b["b-ma"])}
    state["list_follows"] = {(alice, mod1, "blacklist", b["lb-am"]), (alice, bob, "muted", b["lm-ab"]),
                             (mod1, alice, "blacklist", b["lb-ma"])}
    assert_tables(session, state)

    # ===================================================================== #
    # Phase 2: reblogs, subscriptions, profiles.
    # ===================================================================== #
    alice_profile = {"name": "Alice", "about": "é \"quoted\"\n", "version": 2}
    bob_profile = {"about": "replaced"}
    p = phase()
    p.add("r-l1", op("reblog", alice, author="initminer", permlink="l1-root"), key["alice"])
    p.add("r-attested", op("reblog", alice, author="gate1", permlink="lite-root"), key["alice"])
    p.add("r-l1-reply", op("reblog", alice, author="initminer", permlink="l1-reply"), key["alice"],
          rejected("no such root post initminer/l1-reply"))
    p.add("r-attested-reply", op("reblog", alice, author="gate1", permlink="lite-reply"), key["alice"],
          rejected("no such root post gate1/lite-reply"))
    p.add("r-unknown", op("reblog", alice, author="initminer", permlink="nope"), key["alice"],
          rejected("no such root post initminer/nope"))
    p.add("r-deleted", op("reblog", alice, author="initminer", permlink="l1-deleted"), key["alice"],
          rejected("no such root post initminer/l1-deleted"))
    p.add("r-l1-actor", op("reblog", mod1, author="initminer", permlink="l1-root"), key["mod1"],
          rejected("only lite accounts reblog here"))
    p.add("r-bob", op("reblog", bob, author="initminer", permlink="l1-root"), key["bob"])
    p.add("ur-bob", op("unreblog", bob, author="initminer", permlink="l1-root"), key["bob"])
    p.add("ur-bob-again", op("unreblog", bob, author="initminer", permlink="l1-root"), key["bob"])
    p.add("s-alice", op("subscribe", alice, community=COMMUNITY), key["alice"])
    p.add("s-unknown", op("subscribe", alice, community="hive-999999"), key["alice"],
          rejected("unknown community hive-999999"))
    p.add("s-bad-name", op("subscribe", alice, community="nocommunity"), key["alice"],
          rejected("unknown community nocommunity"))
    p.add("s-bob", op("subscribe", bob, community=COMMUNITY), key["bob"])
    p.add("us-bob", op("unsubscribe", bob, community=COMMUNITY), key["bob"])
    p.add("s-l1", op("subscribe", mod1, community=COMMUNITY), key["mod1"],
          rejected("only lite accounts subscribe here"))
    p.add("pr-alice", op("set_profile", alice, profile=alice_profile), key["alice"])
    p.add("pr-bob", op("set_profile", bob, profile={"name": "Bob"}), key["bob"])
    p.add("pr-large", op("set_profile", bob, profile=sized_profile(7680)), key["bob"])   # fits one custom_json
    p.add("pr-bob-2", op("set_profile", bob, profile=bob_profile), key["bob"])   # replaces
    p.add("pr-key", op("set_profile", alice, profile={"name": "x", "nickname": "y"}), key["alice"],
          rejected("unknown profile key nickname"))
    p.add("pr-type", op("set_profile", alice, profile="x"), key["alice"], rejected("profile is not a JSON object"))
    p.add("pr-l1", op("set_profile", mod1, profile={"name": "m"}), key["mod1"],
          rejected("only lite accounts set profiles here"))
    p.broadcast()
    h2 = drive()
    b = p.check(h1)
    state["reblogs"] = {(alice, "initminer", "l1-root", b["r-l1"]), (alice, "gate1", "lite-root", b["r-attested"])}
    state["subscriptions"] = {(alice, COMMUNITY, b["s-alice"])}
    state["profiles"] = {profile_row(alice, alice_profile, b["pr-alice"]), profile_row(bob, bob_profile, b["pr-bob-2"])}
    assert_tables(session, state)
    # the size limit itself, at the callback: exactly 8192 bytes of JCS applies, one more does not
    url = haf_node.database_url
    assert apply_rolled_back(url, op("set_profile", bob, profile=sized_profile(8192)), h2) is None
    assert apply_rolled_back(url, op("set_profile", bob, profile=sized_profile(8193)), h2) == "profile too large"
    assert_tables(session, state)

    # ===================================================================== #
    # Phase 3: community moderation, against the roles in hivemind's hive_roles.
    # ===================================================================== #
    p = phase()

    def set_role(actor: str, target: str, role: str, community: str = COMMUNITY) -> dict:
        return op("community_set_role", actor, community=community, target=target, role=role)

    def mute_post(actor: str, permlink: str, author: str = "gate1", method: str = "community_mute_post",
                  **notes) -> dict:
        return op(method, actor, community=COMMUNITY, author=author, permlink=permlink, **notes)

    p.add("sr-member", set_role(mod1, alice, "member"), key["mod1"])
    p.add("sr-muted", set_role(mod1, alice, "muted"), key["mod1"])
    p.add("sr-by-member", set_role(member1, alice, "member"), key["member1"],
          rejected("only mods and up can alter roles"))
    p.add("sr-own-rank", set_role(mod1, alice, "mod"), key["mod1"], rejected("cannot promote to or above own rank"))
    p.add("sr-owner", set_role(mod1, alice, "owner"), key["mod1"], rejected("invalid role"))
    p.add("sr-lite-actor", set_role(bob, alice, "member"), key["bob"],
          rejected("community roles are set by hive accounts"))
    p.add("sr-l1-target", set_role(mod1, member1, "member"), key["mod1"],
          rejected("community roles are set here for lite accounts only"))
    p.add("sr-unknown-target", set_role(mod1, lite("nobody"), "member"), key["mod1"],
          rejected("unknown lite account nobody"))
    p.add("sr-unknown-community", set_role(mod1, alice, "member", community="hive-999999"), key["mod1"],
          rejected("unknown community hive-999999"))
    p.add("sr-bob-mod", set_role(admin1, bob, "mod"), key["admin1"])
    p.add("sr-higher", set_role(mod1, bob, "member"), key["mod1"], rejected("cannot modify higher-role user"))
    p.add("sr-bob-guest", set_role(admin1, bob, "guest"), key["admin1"])   # deletes the row
    p.add("sr-wrong-signer", set_role(mod1, bob, "member"), key["member1"], AUTH_FAILED)
    p.add("mp-root", mute_post(mod1, "lite-root", notes="off topic"), key["mod1"])
    p.add("mp-by-member", mute_post(member1, "lite-root"), key["member1"], rejected("only mods and up can mute posts"))
    p.add("mp-l1-post", mute_post(mod1, "l1-root", author="initminer"), key["mod1"],
          rejected("not an attested post initminer/l1-root"))
    p.add("mp-reply", mute_post(mod1, "lite-reply"), key["mod1"])
    p.add("ump-reply", mute_post(mod1, "lite-reply", method="community_unmute_post"), key["mod1"])
    p.add("mp-lite-actor", mute_post(alice, "lite-root"), key["alice"], rejected("posts are muted by hive accounts"))
    p.add("ump-by-member", mute_post(member1, "lite-root", method="community_unmute_post"), key["member1"],
          rejected("only mods and up can mute posts"))
    p.broadcast()
    h3 = drive()
    b = p.check(h2)
    state["community_roles"] = {(COMMUNITY, alice, -2, mod1, b["sr-muted"])}
    state["muted_posts"] = {(COMMUNITY, "gate1", "lite-root", mod1, "off topic", b["mp-root"])}
    assert_tables(session, state)

    # ===================================================================== #
    # Phase 4 -- gating: hivemind's completed block caps the loop.
    # ===================================================================== #
    init_node.wait_number_of_blocks(4)
    h4 = init_node.get_last_block_number()
    haf_node.wait_for_block_with_number(h4)
    drive_deps_to_head(haf_node, h4)
    hold_hivemind_at(session, h4 - 2)
    assert dependency_limit(session) == h4 - 2
    _run_loop(haf_node.database_url, LS_SCHEMA, h4 - 2)
    assert current_block(session, LS_SCHEMA) == h4 - 2
    hold_hivemind_at(session, None)
    assert dependency_limit(session) >= h4
    _run_loop(haf_node.database_url, LS_SCHEMA, h4)
    assert current_block(session, LS_SCHEMA) == h4
    assert receipts(session, h3) == []

    # ===================================================================== #
    # Phase 5 -- one batched range: ops depending on earlier ops of the same range land
    # in blocks lite_social has not processed yet, and the context is given a batching
    # stage so they are processed as ONE multi-block range. The outcome must be what
    # block-by-block processing yields.
    # ===================================================================== #
    p = phase()
    p.add("f-ba", op("follow", bob, target=alice), key["bob"])                 # drops m-ba
    p.add("m-ba", op("mute", bob, target=alice), key["bob"])                   # drops f-ba again
    p.add("f-ia", op("follow", im, target=alice), key["initminer"])            # drops m-ia
    p.add("f-bi", op("follow", bob, target=im), key["bob"])
    p.add("ur-attested", op("unreblog", alice, author="gate1", permlink="lite-root"), key["alice"])
    p.add("r-bob", op("reblog", bob, author="gate1", permlink="lite-root"), key["bob"])
    p.add("s-bob", op("subscribe", bob, community=COMMUNITY), key["bob"])
    p.add("sr-bob-member", set_role(mod1, bob, "member"), key["mod1"])
    p.add("sr-bob-guest", set_role(mod1, bob, "guest"), key["mod1"])
    p.add("sr-alice-member", set_role(mod1, alice, "member"), key["mod1"])
    p.add("ump-root", mute_post(mod1, "lite-root", method="community_unmute_post"), key["mod1"])
    p.add("mp-root", mute_post(mod1, "lite-root"), key["mod1"])
    p.add("pr-alice", op("set_profile", alice, profile={"name": "Alice2"}), key["alice"])
    p.add("f-unknown", op("follow", alice, target=lite("nobody")), key["alice"],
          rejected("unknown lite account nobody"))
    p.add("wrong-signer", op("follow", bob, target=alice), key["alice"], AUTH_FAILED)
    p.broadcast()
    init_node.wait_number_of_blocks(1)
    h5 = init_node.get_last_block_number()

    # a batching stage processes irreversible blocks only: wait until HAF has them
    init_node.wait_for_irreversible_block(h5)
    haf_node.wait_for_block_with_number(h5)
    for _ in range(120):
        if (session.execute(text("SELECT hive.app_get_irreversible_block()")).scalar() or 0) >= h5:
            break
        time.sleep(1)
    else:
        raise AssertionError("HAF irreversible block did not reach h5")
    drive_deps_to_head(haf_node, h5)
    assert current_block(session, LS_SCHEMA) == h4
    session.execute(text("""
        UPDATE hafd.contexts
        SET stages = ARRAY[hive.stage('MASSIVE_PROCESSING', 2, 10000, '10 seconds'),
                           hafd.live_stage()]::hafd.application_stages
        WHERE name = :c"""), {"c": LS_SCHEMA})
    session.commit()
    _run_loop(haf_node.database_url, LS_SCHEMA, h5)
    stages_used = session.execute(text(
        "SELECT array_agg(application_stage::text) FROM hafd.contexts_log "
        "WHERE context_name = :c AND event_type = 'STATE_CHANGED' AND application_block >= :b"),
        {"c": LS_SCHEMA, "b": h4}).scalar() or []
    assert "MASSIVE_PROCESSING" in stages_used, stages_used

    b = p.check(h4)
    state["follows"] |= {(im, alice, b["f-ia"]), (bob, im, b["f-bi"])}
    state["mutes"] = {(bob, alice, b["m-ba"])}
    state["reblogs"] = {r for r in state["reblogs"] if r[2] != "lite-root"} | {(bob, "gate1", "lite-root", b["r-bob"])}
    state["subscriptions"] |= {(bob, COMMUNITY, b["s-bob"])}
    state["community_roles"] = {(COMMUNITY, alice, 2, mod1, b["sr-alice-member"])}
    state["muted_posts"] = {(COMMUNITY, "gate1", "lite-root", mod1, None, b["mp-root"])}
    state["profiles"] = ({r for r in state["profiles"] if r[0] != alice}
                         | {profile_row(alice, {"name": "Alice2"}, b["pr-alice"])})
    assert_tables(session, state)

    record_property("lite_social_head", h5)
