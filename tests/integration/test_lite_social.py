"""Testnet integration test for the lite_social app (hive/haf#214 Phases 3 and 4).

Runs against a testnet HAF with the five apps installed in dependency order
(l2_framework `l2`, lite_account, reputation_tracker `reptracker_app`, lite_posts, lite_social) and a stand-in for hivemind
(tests/sql/hivemind_app_stub.sql: the registry entry holding context `hivemind_app` and the
account / community / role / post tables the app reads; there is no synced hivemind in CI). The test
fills the stand-in: the L1 accounts it creates on the testnet (with ids), community
hive-100001 (mod1 a mod, member1 a member, admin1 an admin) and three L1 posts by
initminer (a root post, a reply, a deleted root post). Through lite_posts, alice attests
a root post and a reply that the gate gate1 posted for it, and bob a root post that gate2
posted for him.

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
             (the installed stages, their massive stage moved 2 blocks from head for the
             testnet): the same outcome as block by block.
  serving  : the lite.* social methods through lite_posts.intercept, over the stand-in's
             canned posts, feed cache, follow tables, subscriptions and roles (bob unmutes
             alice, mod1 mutes alice in hive-100001 first): alice's blog (own roots +
             reblog, cursor) and feed (an L1 post from the feed cache, bob's attested root,
             bob's reblog, cursor, the one-month window), initminer's feed (hivemind's +
             alice's attested root, a lite cursor), followers / following / counts of alice
             and initminer for every type, subscribers / subscriptions / get_community /
             roles, get_profile, tag=my, the community mute (gray + hide + reason 16 in that
             community only), the vote-free _v2 form of each (the same posts, no
             active_votes, observer_vote, top_votes); then alice mutes bob and bob mutes
             initminer: alice as observer loses both in get_discussion / get_ranked_posts /
             her feed, in the _v2 forms too. get_info, a
             lite_posts reinstall, install_app.sh --hivemind-role (a fresh connection as the
             role), and no unbounded hafd.blocks scan behind the block times served.
  notify   : notifications (the exact table after each step) and their serving. The earlier
             phases' follows and reblogs; lite accounts carol, dave, ment01..ment12 and then an
             L1 account dave; carol follows / reblogs toward alice, bob and the L1 account mod1
             (unfollow, unreblog and a follow again add nothing). initminer replies to and votes
             on alice's attested post (score by hivemind's formula over the stand-in's vote
             state; the gate's own vote and the gate itself get nothing), bob replies through
             alice's own gate and attests (the source is bob); mentions as @did:lite:<name> and
             @<name> (not when an L1 account has the name), self, muted sources, 12 mentions in
             a body. account_notifications for a DID, for the gate (hivemind's answer) and for
             mod1 (hivemind's canned rows merged by date, last_id paging at every page size,
             type and min_score), an unvote updating the vote's row; unread_notifications, the
             set_last_read op (current, future, malformed, L1 actor, an older date);
             lookup_accounts; the three through the hivemind role. Last, carol mutes
             initminer, is mentioned by it, unmutes it and is mentioned again, all in one
             massive range: only the second mention notifies, as block by block.

Env (run_e2e_test.sh copies this file into the HAF tree, so paths come from the
environment): LITE_SOCIAL_DIR, LITE_POSTS_DIR, REPUTATION_TRACKER_DIR, LITE_ACCOUNT_DIR, L2_FRAMEWORK_DIR, and the
custom_json ids LITE_ACCOUNT_APP_ID / LITE_POSTS_APP_ID / LITE_SOCIAL_APP_ID (a test
namespace run sets them to *_test).
"""
from __future__ import annotations

import itertools
import json
import os
import re
import shutil
import subprocess
import tempfile
import time
from collections import Counter
from collections.abc import Callable
from pathlib import Path
from typing import Any

import psycopg
import pytest
import rfc8785
import test_tools as tt
from schemas.operations.custom_json_operation import CustomJsonOperation
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session
from sqlalchemy.sql import text

from haf_local_tools.haf_node.monolithic_workaround import apply_block_log_type_to_monolithic_workaround
from haf_local_tools.system.haf import connect_nodes

REPO_ROOT = Path(os.getenv("LITE_SOCIAL_DIR", Path(__file__).resolve().parents[2]))
L2_FRAMEWORK_DIR = Path(os.getenv("L2_FRAMEWORK_DIR", REPO_ROOT.parent / "l2_framework"))
LITE_ACCOUNT_DIR = Path(os.getenv("LITE_ACCOUNT_DIR", REPO_ROOT.parent / "lite_account"))
LITE_POSTS_DIR = Path(os.getenv("LITE_POSTS_DIR", REPO_ROOT.parent / "lite_posts"))
REPUTATION_TRACKER_DIR = Path(os.getenv("REPUTATION_TRACKER_DIR", REPO_ROOT.parent / "reputation_tracker"))
LS_SCHEMA = "lite_social"     # schema / HAF context (fixed)
LP_SCHEMA = "lite_posts"
LA_SCHEMA = "lite_account"
RT_SCHEMA = "reptracker_app"  # reputation_tracker's schema / context (its install default, which lite_posts expects)
# custom_json ids (= in-body `app`), overridable so the test can run in a separate
# on-chain namespace exactly as a test deployment would.
LS = os.getenv("LITE_SOCIAL_APP_ID", LS_SCHEMA)
LP = os.getenv("LITE_POSTS_APP_ID", LP_SCHEMA)
LA = os.getenv("LITE_ACCOUNT_APP_ID", LA_SCHEMA)
STUB_SQL = REPO_ROOT / "tests" / "sql" / "hivemind_app_stub.sql"

COMMUNITY = "hive-100001"
# hivemind ids of the L1 accounts in the stand-in (hive_accounts), and their community roles
HIVE_ACCOUNT_IDS = {"initminer": 1, "mod1": 2, "member1": 3, "admin1": 4, "gate1": 5, "gate2": 6}
COMMUNITY_ROLES = {"mod1": 4, "member1": 2, "admin1": 6}
# hivemind posts in the stand-in: permlink -> (id, depth, counter_deleted), all by initminer
L1_POSTS = {"l1-root": (1, 0, 0), "l1-reply": (2, 1, 0), "l1-deleted": (3, 0, 1)}
TITLE, BODY, TAGS = "t", "b", ["test"]
HIVEMIND_ROLE = "lite_social_hm_test"
MUTED_LITE_COMMUNITY = 16   # lite_social's muted_reasons code (db/lite_wrapper.sql)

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
def install_reptracker(url: str) -> None:
    """Install reputation_tracker from a staged copy of REPUTATION_TRACKER_DIR: its installer
    reads a version file that generate_version_sql.sh writes from git, which a read-only or
    .git-less checkout cannot give."""
    stage = Path(tempfile.mkdtemp()) / "reputation_tracker"
    shutil.copytree(REPUTATION_TRACKER_DIR, stage, ignore=shutil.ignore_patterns(".git"))
    version = stage / "scripts" / "set_version_in_sql.pgsql"
    if not version.exists():
        version.write_text("TRUNCATE TABLE version; INSERT INTO version(git_hash) VALUES ('e2e');\n")
    # it creates its schema as reptracker_owner, a HAF application owner: HAF's own database
    # grants that group CREATE, the harness's per-test database does not
    subprocess.run(["psql", url, "-v", "ON_ERROR_STOP=on", "-c",
                    "DO $$ BEGIN EXECUTE format('GRANT CREATE ON DATABASE %I TO hive_applications_owner_group',"
                    " current_database()); END $$"], check=True)
    subprocess.run([str(stage / "scripts" / "install_app.sh"), f"--postgres-url={url}"], check=True)


def install_apps(haf_node) -> None:
    """l2_framework, lite_account, reputation_tracker, lite_posts, the hivemind stand-in, then lite_social."""
    url = haf_node.database_url
    for d, app_id in ((L2_FRAMEWORK_DIR, None), (LITE_ACCOUNT_DIR, LA)):
        args = [str(d / "scripts" / "install_app.sh"), f"--postgres-url={url}"]
        if app_id is not None:
            args.append(f"--app-id={app_id}")
        subprocess.run(args, check=True)
    install_reptracker(url)
    subprocess.run([str(LITE_POSTS_DIR / "scripts" / "install_app.sh"), f"--postgres-url={url}", f"--app-id={LP}"],
                   check=True)
    subprocess.run(["psql", url, "-v", "ON_ERROR_STOP=on", "-q", "-f", str(STUB_SQL)], check=True)
    subprocess.run([str(REPO_ROOT / "scripts" / "install_app.sh"), f"--postgres-url={url}", f"--app-id={LS}"],
                   check=True)


def _run_loop(url: str, schema: str, head: int, role: str | None = None) -> None:
    with tempfile.NamedTemporaryFile("w", suffix=".sql", delete=False) as f:
        if role is not None:
            f.write(f"SET ROLE {role};\n")
        f.write(f"SET search_path TO {schema}, hive, hafd, public;\n")
        f.write(f"CALL main('{schema}'::hive.context_name, {head});\n")
        path = f.name
    subprocess.run(["psql", url, "-v", "ON_ERROR_STOP=on", "-f", path], check=True)


def drive_deps_to_head(haf_node, head: int) -> None:
    # dependency order; HAF never lets an app run ahead of its dependencies. reputation_tracker
    # runs as its own role, as its process_blocks.sh does.
    _run_loop(haf_node.database_url, "l2", head)
    _run_loop(haf_node.database_url, LA_SCHEMA, head)
    _run_loop(haf_node.database_url, RT_SCHEMA, head, role="reptracker_owner")
    _run_loop(haf_node.database_url, LP_SCHEMA, head)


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


def drive_in_one_range(session: Session, haf_node: Any, init_node: tt.InitNode, since: int, head: int) -> None:
    """lite_social from `since` (where it stands) to `head` as one massive-processing range:
    HAF has `head` irreversible (a massive stage processes irreversible blocks only) and the
    dependencies are at `head` before lite_social runs."""
    init_node.wait_for_irreversible_block(head)
    haf_node.wait_for_block_with_number(head)
    for _ in range(120):
        if (session.execute(text("SELECT hive.app_get_irreversible_block()")).scalar() or 0) >= head:
            break
        time.sleep(1)
    else:
        raise AssertionError(f"HAF irreversible block did not reach {head}")
    drive_deps_to_head(haf_node, head)
    assert current_block(session, LS_SCHEMA) == since
    _run_loop(haf_node.database_url, LS_SCHEMA, head)
    assert current_block(session, LS_SCHEMA) == head
    # the loop stops at `head` before analysing the stages again: the last range's stage
    assert session.execute(text(
        "SELECT ((loop).current_stage).name, (loop).size_of_blocks_batch, (loop).current_batch_end"
        " FROM hafd.contexts WHERE name = :c"), {"c": LS_SCHEMA}).one() == ("MASSIVE_PROCESSING", 10000, head)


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


def content_hash(session: Session, parent_author: str, parent_permlink: str, body: str = BODY) -> str:
    """lite_posts' content hash of a gate comment with TITLE / body / TAGS."""
    content = {"parent_author": parent_author, "parent_permlink": parent_permlink,
               "title": TITLE, "body": body, "tags": TAGS}
    digest: str = session.execute(
        text("SELECT encode(hive.l2_transaction_digest(CAST(:c AS jsonb), NULL), 'hex')"),
        {"c": json.dumps(content)},
    ).scalar_one()
    return digest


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
# serving (db/lite_wrapper.sql through lite_posts.intercept)
# --------------------------------------------------------------------------- #
def canned(author: str, permlink: str, parent: str = "/test", community: str | None = None) -> dict:
    """A hivemind post object as the stand-in serves it (lite_posts' stub shape)."""
    parent_author, parent_permlink = parent.split("/")
    post = {"author": author, "permlink": permlink, "parent_author": parent_author,
            "parent_permlink": parent_permlink, "body": f"body of {permlink}", "url": f"/test/@{author}/{permlink}",
            "author_reputation": 50, "stats": {"gray": False, "hide": False}, "replies": []}
    return post if community is None else {**post, "community": community}


def native(post: dict, did: str) -> dict:
    """lite_posts' native rendering of an attested post."""
    return {**post, "author": did, "author_reputation": 25, "stats": {"gray": False, "hide": False}}


def hidden(post: dict) -> dict:
    """Marked by the lite community moderation."""
    return {**post, "stats": {**post["stats"], "gray": True, "hide": True, "muted_reasons": [MUTED_LITE_COMMUNITY]}}


def add_canned(session, rows: list[tuple[str, bool, dict]]) -> None:
    """Canned posts in `ord` order: (get_discussion root, listed by ranked posts, post)."""
    for ord_, (root, ranked, post) in enumerate(rows, start=1):
        session.execute(text("SELECT hivemind_endpoints.stub_add_post(:o, :r, :k, CAST(:p AS jsonb))"),
                        {"o": ord_, "r": root, "k": ranked, "p": json.dumps(post)})
    session.commit()


def intercept(session, method: str, params, api: str = "lite"):
    res = session.execute(text("SELECT lite_posts.intercept(:a, :m, CAST(:p AS jsonb))::text"),
                          {"a": api, "m": method, "p": json.dumps(params)}).scalar()
    return None if res is None else json.loads(res)


def intercept_error(session, method: str, params) -> dict:
    """The JSON-RPC error object the intercept raises."""
    with pytest.raises(DBAPIError) as err:
        intercept(session, method, params)
    session.rollback()
    return json.loads(err.value.orig.diag.message_primary)


def sql_json(session, query: str, params: dict | None = None):
    return json.loads(session.execute(text(f"SELECT ({query})::text"), params or {}).scalar())


def keys(posts: list[dict]) -> list[tuple[str, str]]:
    return [(p["author"], p["permlink"]) for p in posts]


# the active_votes set_canned_votes gives every canned post, and their top_votes order
VOTES = [{"voter": "initminer", "rshares": 500, "percent": 5000}, {"voter": "mod1", "rshares": -900, "percent": -10000},
         {"voter": "admin1", "rshares": 10, "percent": 100}]
TOP_VOTES = [VOTES[1], VOTES[0], VOTES[2]]


def set_canned_votes(session: Session, votes: list[dict[str, Any]] | None) -> None:
    """Every canned post with `votes` as its active_votes (stats.total_votes their count), or without."""
    if votes is None:
        session.execute(text("UPDATE hivemind_endpoints.stub_posts SET post = (post - 'active_votes')"
                             " || jsonb_build_object('stats', (post->'stats') - 'total_votes')"))
    else:
        session.execute(text("UPDATE hivemind_endpoints.stub_posts SET post = post || jsonb_build_object("
                             "'active_votes', CAST(:v AS jsonb),"
                             " 'stats', post->'stats' || jsonb_build_object('total_votes', CAST(:n AS int)))"),
                        {"v": json.dumps(votes), "n": len(votes)})
    session.commit()


def vote_free(post: dict[str, Any], observer_vote: dict[str, int] | None = None,
              top: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    """hivemind's vote-free (_v2) shape of a full-form post."""
    out = {**{k: v for k, v in post.items() if k != "active_votes"}, "observer_vote": observer_vote}
    return out if top is None else {**out, "top_votes": top}


def unbounded_block_scans(session, query: str, params: dict) -> list[dict]:
    """The scans of HAF's block tables in the query's plan with no equality on `num` (as
    lite_posts' guard): a join on a block view walks hafd.blocks up to the context bound."""
    plan = session.execute(text(f"EXPLAIN (VERBOSE, FORMAT JSON) {query}"), params).scalar()
    plan = json.loads(plan) if isinstance(plan, str) else plan
    found, todo = [], [plan[0]["Plan"]]
    while todo:
        node = todo.pop()
        todo.extend(node.get("Plans", []))
        if node.get("Schema") == "hafd" and node.get("Relation Name") in ("blocks", "blocks_reversible"):
            conds = " ".join(node.get(k, "") for k in ("Index Cond", "Recheck Cond", "Filter"))
            if not re.search(r"\bnum = ", conds):
                found.append({k: node.get(k) for k in ("Node Type", "Relation Name", "Index Cond", "Filter")})
    return found


def wait_for_custom_json_index(session: Session, timeout: int = 120) -> tuple[str, str, bool]:
    """lite_social's custom_json type index (hive.register_custom_json_type_index at install),
    once hived's index controller has built it: (index name, status, valid in pg_index).
    Each poll ends the session's transaction, which CREATE INDEX CONCURRENTLY waits out."""
    query = text("""
        SELECT r.index_name, ic.status::text, i.indisvalid
        FROM hafd.custom_json_type_index_requests r
        JOIN hafd.contexts c ON c.id = r.context_id
        LEFT JOIN hafd.indexes_constraints ic
          ON ic.table_name = 'hafd.operations' AND ic.index_constraint_name = r.index_name
        LEFT JOIN pg_index i ON i.indexrelid = to_regclass('hafd.' || r.index_name)
        WHERE c.name = :c""")
    row = None
    for _ in range(timeout):
        row = session.execute(query, {"c": LS_SCHEMA}).one_or_none()
        session.commit()
        if row is not None and row[1] == "created" and row[2]:
            return row[0], row[1], row[2]
        time.sleep(1)
    builds = session.execute(text(
        "SELECT index_constraint_name, deferred_by FROM hive.missing_index_builds(1000, interval '6 hours')")).all()
    stages = session.execute(text(
        "SELECT name, ((loop).current_stage).name, current_block_num FROM hafd.contexts ORDER BY name")).all()
    session.commit()
    raise AssertionError(f"custom_json type index not built in {timeout}s: {row}; builds {builds}; contexts {stages}")


def block_time(session, block: int) -> str:
    return session.execute(text("SELECT to_char(created_at, 'YYYY-MM-DD\"T\"HH24:MI:SS')"
                                " FROM lite_social.blocks_view WHERE num = :b"), {"b": block}).scalar()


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
        self._sent = 0

    def add(self, label: str, operation: dict, key: str, expect=APPLIED) -> None:
        tx = signed_tx(self.session, self.sign, LS, [operation], self.expiration, [key],
                       nonce=str(next(self._nonces)))
        self.items.append((label, json.dumps(tx), expect))

    def broadcast(self) -> None:
        """The txs added since the last broadcast."""
        new, self._sent = self.items[self._sent:], len(self.items)
        for i in range(0, len(new), 5):
            self.wallet.send([CustomJsonOperation(required_auths=[], required_posting_auths=[self.relay],
                                                  id_=LS, json_=body) for _, body, _ in new[i:i + 5]],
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
def test_lite_social(haf_node, record_property) -> None:
    init_node = tt.InitNode()
    apply_block_log_type_to_monolithic_workaround(init_node)
    init_node.run()
    connect_nodes(init_node, haf_node)
    haf_node.run(wait_for_live=True)
    session = haf_node.session
    install_apps(haf_node)

    deps = [d for (d,) in session.execute(text(
        "SELECT depends_on FROM hafd.application_dependencies WHERE application = 'lite_social' ORDER BY 1")).fetchall()]
    # whatever hivemind's entry is named (the stub's default `hivemind`; .aidev/db-checks.sh
    # leaves the database it shares with this test with the older `hivemind_app`)
    hivemind = session.execute(text(
        "SELECT name FROM hafd.applications WHERE contexts @> ARRAY['hivemind_app']")).scalar_one()
    assert hivemind in ("hivemind", "hivemind_app")
    assert deps == sorted([hivemind, "l2", "lite_account", "lite_posts"])
    assert session.execute(text(
        "SELECT array_agg((s).name || ':' || (s).min_head_block_distance || ':' || (s).blocks_limit_in_group)"
        " FROM hafd.contexts c CROSS JOIN LATERAL unnest(c.stages) s WHERE c.name = :c"),
        {"c": LS_SCHEMA}).scalar() == ["MASSIVE_PROCESSING:101:10000", "live:0:1"]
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
    post_key = {name: tt.Account(name, secret="posting") for name in ("gate1", "gate2", "mod1", "member1", "admin1")}
    for name, key in post_key.items():
        wallet.api.create_account_with_keys("initminer", name, "{}", l1_owner.public_key, l1_owner.public_key,
                                            key.public_key, l1_owner.public_key)
        wallet.api.import_key(key.private_key)
    for gate in ("gate1", "gate2"):
        wallet.api.transfer_to_vesting("initminer", gate, tt.Asset.Test(100))   # RC for its comments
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
    for gate in ("gate1", "gate2"):
        broadcast(LP, signed_tx(session, sign, LP, [{"method": "register_gate", "args": {"account": gate}}],
                                exp, [key[gate]]))
    drive()

    # gate1 posts for alice: a root post, then (past the 3 s reply interval) a reply to it;
    # gate2 a root post for bob (one root post per author per 5 min on L1)
    def marker(attester: str) -> str:
        return json.dumps({LP: {"attester": attester, "alg": "lite-comment-v1"}, "tags": TAGS})

    wallet.api.post_comment("gate1", "lite-root", "", "test", TITLE, BODY, marker("alice"))
    wallet.api.post_comment("gate2", "bob-root", "", "test", TITLE, BODY, marker("bob"))
    init_node.wait_number_of_blocks(2)
    wallet.api.post_comment("gate1", "lite-reply", "gate1", "lite-root", TITLE, BODY, marker("alice"))
    drive()
    exp = future_iso(init_node)
    for author, gate, permlink, (parent_author, parent_permlink) in (
            ("alice", "gate1", "lite-root", ("", "test")),
            ("alice", "gate1", "lite-reply", ("gate1", "lite-root")),
            ("bob", "gate2", "bob-root", ("", "test"))):
        broadcast(LP, signed_tx(session, sign, LP, [{"method": "attest_post", "args": {
            "author": author, "l1_author": gate, "permlink": permlink,
            "content_hash": content_hash(session, parent_author, parent_permlink),
            "content_alg": "lite-comment-v1"}}], exp, [key[author]]))
    h0 = drive()
    assert lite_account_registered(session, "alice") and lite_account_registered(session, "bob")
    assert attested_current(session, "gate1", "lite-root") and attested_current(session, "gate1", "lite-reply")
    assert attested_current(session, "gate2", "bob-root")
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

    # the installed stages process massively from 101 blocks behind head; the testnet's
    # ranges are shorter, so from here on 2 blocks behind head
    session.execute(text("""
        UPDATE hafd.contexts
        SET stages = ARRAY[hive.stage('MASSIVE_PROCESSING', 2, 10000, '10 seconds'),
                           hafd.live_stage()]::hafd.application_stages
        WHERE name = :c"""), {"c": LS_SCHEMA})
    session.commit()
    drive_in_one_range(session, haf_node, init_node, h4, h5)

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

    serve(session, haf_node, phase, drive, state, key, h5)

    def gate_comment(gate: str, permlink: str, parent: str, attester: str, body: str) -> None:
        parent_author, parent_permlink = parent.split("/")
        wallet.api.post_comment(gate, permlink, parent_author, parent_permlink, TITLE, body, marker(attester))

    def attest(author: str, gate: str, permlink: str, parent: str, body: str) -> None:
        parent_author, parent_permlink = parent.split("/")
        broadcast(LP, signed_tx(session, sign, LP, [{"method": "attest_post", "args": {
            "author": author, "l1_author": gate, "permlink": permlink,
            "content_hash": content_hash(session, parent_author, parent_permlink, body),
            "content_alg": "lite-comment-v1"}}], future_iso(init_node), [key[author]]))

    notifications(session, haf_node, wallet, init_node, phase, drive, key, gate_comment, attest)


def serve(session, haf_node, phase, drive, state: dict[str, set[tuple]], key: dict[str, str], h5: int) -> None:
    """Phases 6 and 7: the social graph through lite_posts' `lite.*` seam."""
    alice, bob, im, mod1 = lite("alice"), lite("bob"), hive("initminer"), hive("mod1")
    url = haf_node.database_url

    # ===================================================================== #
    # Phase 6 -- serving. bob unmutes alice (alice follows bob's mute list), mod1 mutes alice
    # in the community; the stand-in gets hivemind's side: canned posts, feed cache, follows.
    # ===================================================================== #
    p = phase()
    p.add("um-ba", op("unmute", bob, target=alice), key["bob"])
    p.add("sr-alice-muted", op("community_set_role", mod1, community=COMMUNITY, target=alice, role="muted"),
          key["mod1"])
    p.broadcast()
    h6 = drive()
    b = p.check(h5)
    state["mutes"] = set()
    state["community_roles"] = {(COMMUNITY, alice, -2, mod1, b["sr-alice-muted"])}
    assert_tables(session, state)

    bob_root = canned("gate2", "bob-root", community=COMMUNITY)
    im_reply = canned("initminer", "im-reply", "gate2/bob-root", COMMUNITY)
    m_reply = canned("mod1", "m-reply", "gate2/bob-root", COMMUNITY)
    lite_root = canned("gate1", "lite-root", community=COMMUNITY)
    l1_new, m_post, m_old, l1_old = (canned("initminer", "l1-new"), canned("mod1", "m-post"),
                                     canned("mod1", "m-old"), canned("initminer", "l1-old"))
    l1_root = canned("initminer", "l1-root", community=COMMUNITY)
    add_canned(session, [("gate2/bob-root", True, bob_root), ("gate2/bob-root", False, im_reply),
                         ("gate2/bob-root", False, m_reply), ("gate1/lite-root", True, lite_root),
                         ("initminer/l1-new", True, l1_new), ("mod1/m-post", True, m_post),
                         ("mod1/m-old", True, m_old), ("initminer/l1-old", True, l1_old),
                         ("initminer/l1-root", True, l1_root)])
    ids = {"im": HIVE_ACCOUNT_IDS["initminer"], "mod1": HIVE_ACCOUNT_IDS["mod1"],
           "member1": HIVE_ACCOUNT_IDS["member1"], "admin1": HIVE_ACCOUNT_IDS["admin1"]}
    for sql, args in (
        # post id = 1000 - ord: l1-new 995, m-post 994, m-old 993, l1-old 992
        ("INSERT INTO hivemind_app.hive_feed_cache (post_id, account_id, block_num) VALUES"
         " (995, :im, :h), (992, :im, 1), (994, :mod1, :h), (993, :mod1, 2)", {"h": h6}),
        ("INSERT INTO hivemind_app.follows (follower, following) VALUES (:im, :mod1), (:mod1, :im)", {}),
        ("UPDATE hivemind_app.hive_accounts SET followers = 1, following = 1 WHERE id = :im", {}),
        ("INSERT INTO hivemind_app.muted (follower, following) VALUES (:im, :member1)", {}),
        ("INSERT INTO hivemind_app.blacklisted (follower, following) VALUES (:admin1, :im)", {}),
        ("INSERT INTO hivemind_app.follow_blacklisted (follower, following) VALUES (:member1, :im)", {}),
        ("INSERT INTO hivemind_app.follow_muted (follower, following) VALUES (:im, :admin1)", {}),
        ("INSERT INTO hivemind_app.hive_subscriptions (account_id, community_id, created_at)"
         " VALUES (:member1, 1, '2026-01-01')", {}),
        ("UPDATE hivemind_app.hive_communities SET title = 'Test community' WHERE id = 1", {}),
    ):
        session.execute(text(sql), {**ids, **args})
    session.commit()
    alice_root = hidden(native(lite_root, alice))   # alice is muted in the community, the post too
    bob_post = native(bob_root, bob)

    # blog: alice's attested root (at its attestation) and her later reblog of initminer's post
    blog = {"sort": "blog", "account": alice}
    reblog = {**l1_root, "reblogged_by": [alice]}
    assert intercept(session, "get_account_posts", blog) == [reblog, alice_root]
    assert intercept(session, "get_account_posts", {**blog, "limit": 1}) == [reblog]
    assert intercept(session, "get_account_posts",
                     {**blog, "start_author": "initminer", "start_permlink": "l1-root"}) == [alice_root]
    assert intercept(session, "get_account_posts", {**blog, "start_author": alice, "start_permlink": "lite-root"}) == []
    assert [p_["body"] for p_ in intercept(session, "get_account_posts", {**blog, "truncate_body": 2})] == ["bo", "bo"]

    # feed: initminer's feed cache (did:hive), bob's attested root and bob's reblog of alice's post
    feed = {"sort": "feed", "account": alice}
    want = [l1_new, {**alice_root, "reblogged_by": [bob]}, bob_post, l1_old]
    assert intercept(session, "get_account_posts", feed) == want
    assert intercept(session, "get_account_posts", {**feed, "limit": 2}) == want[:2]
    assert intercept(session, "get_account_posts",
                     {**feed, "limit": 2, "start_author": alice, "start_permlink": "lite-root"}) == want[2:]
    # the one-month window: hivemind's head moved so the cut-off is block 1
    session.execute(text("INSERT INTO hivemind_app.stub_head VALUES (1 + 864000)"))
    session.commit()
    assert intercept(session, "get_account_posts", feed) == want[:3]
    assert keys(intercept(session, "get_account_posts", {"sort": "feed", "account": "initminer"})) == \
        [("mod1", "m-post"), (alice, "lite-root"), ("mod1", "m-old")]
    session.execute(text("DELETE FROM hivemind_app.stub_head"))
    session.commit()
    for bad, message in (({"include_own": True}, "got an unexpected keyword argument 'include_own'"),
                         ({"account": "did:lite:nobody"}, "Account did:lite:nobody does not exist")):
        assert intercept_error(session, "get_account_posts", {**feed, **bad})["message"] == "Assert Exception:" + message

    # an L1 account's feed: hivemind's (mod1's posts) + the attested root of alice, whom
    # initminer follows through lite_social; a cursor on the lite row pages hivemind too
    im_feed = {"sort": "feed", "account": "initminer"}
    want = [m_post, alice_root, m_old]
    assert intercept(session, "get_account_posts", im_feed) == want
    assert intercept(session, "get_account_posts", {**im_feed, "limit": 1}) == want[:1]
    assert intercept(session, "get_account_posts",
                     {**im_feed, "limit": 1, "start_author": "mod1", "start_permlink": "m-post"}) == want[1:2]
    assert intercept(session, "get_account_posts",
                     {**im_feed, "start_author": alice, "start_permlink": "lite-root"}) == want[2:]
    assert sql_json(session, "hivemind_endpoints.bridge_api_get_account_posts(CAST(:p AS jsonb))",
                    {"p": json.dumps(im_feed)}) == [m_post, m_old]   # hivemind's own feed

    # follow lists, every type; a DID's from lite_social only, an L1 account's merged
    def rows(account: str, others: list[str], type_: str, followers: bool) -> list[dict]:
        return [{"follower": o, "following": account, "what": [type_]} if followers
                else {"follower": account, "following": o, "what": [type_]} for o in others]

    expected = {
        alice: {"blog": ([im], [im, bob]), "ignore": ([], []), "blacklisted": ([mod1], [bob]),
                "follow_blacklist": ([mod1], [mod1]), "follow_muted": ([], [bob])},
        "initminer": {"blog": ([alice, bob, "mod1"], [alice, "mod1"]), "ignore": ([], ["member1"]),
                      "blacklisted": (["admin1"], []), "follow_blacklist": (["member1"], []),
                      "follow_muted": ([], ["admin1"])},
    }
    for account, by_type in expected.items():
        for type_, (followers, following) in by_type.items():
            args = {"account": account, "type": type_}
            assert intercept(session, "get_followers", args) == rows(account, followers, type_, True), (account, type_)
            assert intercept(session, "get_following", args) == rows(account, following, type_, False), (account, type_)
    # paging across names and DIDs, a DID `start` too, and the positional form
    assert intercept(session, "get_followers", {"account": "initminer", "limit": 2}) == \
        rows("initminer", [alice, bob], "blog", True)
    assert intercept(session, "get_followers", {"account": "initminer", "start": bob}) == \
        rows("initminer", ["mod1"], "blog", True)
    assert intercept(session, "get_followers", ["initminer", "", "blog", 1]) == rows("initminer", [alice], "blog", True)
    assert intercept(session, "get_following", {"account": alice, "start": im}) == rows(alice, [bob], "blog", False)
    assert intercept_error(session, "get_followers", {"account": alice, "type": "bad"})["message"] == \
        "Assert Exception:Unsupported follow type, valid types: blog, ignore, blacklisted, follow_blacklist, follow_muted"
    assert intercept_error(session, "get_following", {"account": alice, "x": 1})["message"] == \
        "Assert Exception:got an unexpected keyword argument 'x'"
    assert intercept(session, "get_follow_count", {"account": alice}) == \
        {"account": alice, "follower_count": 1, "following_count": 2}
    assert intercept(session, "get_follow_count", {"account": "initminer"}) == \
        {"account": "initminer", "follower_count": 1 + 2, "following_count": 1 + 1}

    # communities: hivemind's member1 and the lite subscribers / roles
    subs = {d: blk for d, _, blk in state["subscriptions"]}
    assert intercept(session, "list_subscribers", {"community": COMMUNITY}) == [
        [alice, "muted", None, block_time(session, subs[alice])],
        [bob, "guest", None, block_time(session, subs[bob])],
        ["member1", "member", "", "2026-01-01T00:00:00"]]
    assert intercept(session, "list_subscribers", {"community": COMMUNITY, "last": alice, "limit": 1}) == \
        [[bob, "guest", None, block_time(session, subs[bob])]]
    assert intercept(session, "list_subscribers", {"community": COMMUNITY, "last": bob}) == \
        [["member1", "member", "", "2026-01-01T00:00:00"]]
    assert intercept(session, "list_all_subscriptions", {"account": alice}) == \
        [[COMMUNITY, "Test community", "muted", ""]]
    stock_community = sql_json(session, "hivemind_endpoints.bridge_api_get_community(CAST(:p AS jsonb))",
                               {"p": json.dumps({"name": COMMUNITY})})
    assert intercept(session, "get_community", {"name": COMMUNITY, "observer": alice}) == \
        {**stock_community, "context": {"role": "muted", "subscribed": True, "title": ""}}
    assert intercept(session, "get_community", {"name": COMMUNITY, "observer": "member1"})["context"] == \
        {"role": "member", "subscribed": True, "title": ""}
    roles = [["admin1", "admin", ""], ["mod1", "mod", ""], ["member1", "member", ""], [alice, "muted", ""]]
    assert intercept(session, "list_community_roles", {"community": COMMUNITY}) == roles
    assert intercept(session, "list_community_roles", {"community": COMMUNITY, "limit": 2}) == roles[:2]
    assert intercept(session, "list_community_roles", {"community": COMMUNITY, "last": "member1"}) == roles[3:]
    assert intercept(session, "list_community_roles", {"community": COMMUNITY, "last": alice}) == []
    assert intercept_error(session, "list_community_roles", {"community": COMMUNITY, "last": bob})["message"] == \
        "Assert Exception:invalid last"

    # profile: lite_posts' object, the set_profile metadata and the lite follow stats
    base = sql_json(session, "lite_posts.get_profile(CAST(:p AS jsonb))", {"p": json.dumps({"account": alice})})
    assert intercept(session, "get_profile", {"account": alice}) == \
        {**base, "metadata": {"profile": {"name": "Alice2"}}, "stats": {**base["stats"], "followers": 1, "following": 2}}
    assert intercept(session, "get_profile", {"account": "initminer"}) == \
        sql_json(session, "lite_posts.get_profile(CAST(:p AS jsonb))", {"p": json.dumps({"account": "initminer"})})

    # tag=my: the live root posts of the communities alice subscribes to, newest first
    my = {"sort": "created", "tag": "my", "observer": alice}
    assert intercept(session, "get_ranked_posts", my) == [bob_post, alice_root, l1_root]
    assert intercept(session, "get_ranked_posts",
                     {**my, "limit": 1, "start_author": bob, "start_permlink": "bob-root"}) == [alice_root]
    assert intercept_error(session, "get_ranked_posts", {**my, "sort": "muted"})["message"] == \
        "Assert Exception:Unsupported sort for a lite observer's communities, valid sorts: trending, hot, created, payout"

    # the community mute is the community's: bob's post there and alice's post elsewhere are not marked
    assert intercept(session, "get_ranked_posts", {"sort": "created"}) == \
        [bob_post, alice_root, l1_new, m_post, m_old, l1_old, l1_root]
    session.execute(text("UPDATE hivemind_endpoints.stub_posts SET post = post - 'community'"
                         " WHERE post->>'permlink' = 'lite-root'"))
    session.commit()
    assert intercept(session, "get_post", {"author": alice, "permlink": "lite-root"}) == \
        native({k: v for k, v in lite_root.items() if k != "community"}, alice)
    session.execute(text("UPDATE hivemind_endpoints.stub_posts SET post = post || CAST(:c AS jsonb)"
                         " WHERE post->>'permlink' = 'lite-root'"), {"c": json.dumps({"community": COMMUNITY})})
    session.commit()
    assert intercept(session, "get_post", {"author": alice, "permlink": "lite-root"}) == alice_root

    # The vote-free _v2 forms: the same social paths and visibility in hivemind's votes mode 1,
    # so the full form's posts in its order, without active_votes; observer_vote is an L1
    # observer's vote (null for a DID, and for the DID whose feed it is), top_votes on request
    set_canned_votes(session, VOTES)
    im_vote, mod1_vote = {"rshares": 500, "percent": 5000}, {"rshares": -900, "percent": -10000}

    def assert_v2(params: dict[str, Any], observer_vote: dict[str, int] | None, top: int | None = None,
                  method: str = "get_account_posts") -> None:
        full = intercept(session, method, params)
        v2 = intercept(session, method + "_v2", params if top is None else {**params, "top_votes": top})
        assert full and all(p_["active_votes"] == VOTES for p_ in full), full
        assert v2 == [vote_free(p_, observer_vote, None if top is None else TOP_VOTES[:top]) for p_ in full], \
            (method, params, v2)
        assert all("active_votes" not in p_ and p_["stats"]["total_votes"] == len(VOTES) for p_ in v2), v2

    assert keys(intercept(session, "get_account_posts", blog)) == [("initminer", "l1-root"), (alice, "lite-root")]
    assert_v2(blog, None)
    assert_v2({**blog, "observer": "initminer"}, im_vote, 2)
    assert_v2({**blog, "observer": "nobody"}, None)   # not an account hivemind knows: no vote
    assert_v2({**feed, "observer": "initminer"}, None, 1)
    assert keys(intercept(session, "get_account_posts", im_feed)) == \
        [("mod1", "m-post"), (alice, "lite-root"), ("mod1", "m-old")]
    assert_v2({**im_feed, "observer": "mod1"}, mod1_vote, 3)
    assert_v2({**im_feed, "limit": 1, "start_author": "mod1", "start_permlink": "m-post"}, None)
    assert_v2(my, None, 1, "get_ranked_posts")
    assert_v2({"sort": "created", "observer": "initminer"}, im_vote, None, "get_ranked_posts")
    # top_votes: 0..10 on the _v2 forms only
    for call, out_of_range in ((blog, 11), (feed, -1), (im_feed, 11), (my, -1)):
        method = "get_ranked_posts" if call is my else "get_account_posts"
        assert intercept_error(session, method + "_v2", {**call, "top_votes": out_of_range})["message"] == \
            f"Assert Exception:top_votes = {out_of_range} outside valid range [0:10]", call
        assert intercept_error(session, method, {**call, "top_votes": 1})["message"] == \
            "Assert Exception:got an unexpected keyword argument 'top_votes'", call
    set_canned_votes(session, None)

    # ===================================================================== #
    # Phase 7 -- a DID observer: alice mutes bob (and so unfollows him); bob mutes initminer,
    # and alice follows bob's mute list.
    # ===================================================================== #
    p = phase()
    p.add("m-ab", op("mute", alice, target=bob), key["alice"])
    p.add("m-bi", op("mute", bob, target=im), key["bob"])
    p.broadcast()
    drive()
    b = p.check(h6)
    state["follows"] = {r for r in state["follows"] if r[:2] not in ((alice, bob), (bob, im))}
    state["mutes"] = {(alice, bob, b["m-ab"]), (bob, im, b["m-bi"])}
    assert_tables(session, state)

    seen_by_alice = {"observer": alice}
    assert intercept(session, "get_ranked_posts", {"sort": "created", **seen_by_alice}) == [alice_root, m_post, m_old]
    thread = {"author": "gate2", "permlink": "bob-root"}
    assert intercept(session, "get_discussion", thread) == {
        f"{bob}/bob-root": bob_post, "initminer/im-reply": {**im_reply, "parent_author": bob},
        "mod1/m-reply": {**m_reply, "parent_author": bob}}
    assert intercept(session, "get_discussion", {**thread, **seen_by_alice}) == \
        {"mod1/m-reply": {**m_reply, "parent_author": bob}}
    assert intercept(session, "get_post", {**thread, **seen_by_alice})["stats"] == {"gray": True, "hide": False}
    # the same in the _v2 forms
    assert intercept(session, "get_ranked_posts_v2", {"sort": "created", **seen_by_alice}) == \
        [vote_free(p_) for p_ in (alice_root, m_post, m_old)]
    assert intercept(session, "get_discussion_v2", {**thread, **seen_by_alice}) == \
        {"mod1/m-reply": vote_free({**m_reply, "parent_author": bob})}
    assert intercept(session, "get_post_v2", {**thread, **seen_by_alice}) == \
        vote_free({**bob_post, "stats": {"gray": True, "hide": False}})
    assert intercept(session, "get_account_posts", feed) == []   # bob unfollowed, initminer muted through bob's list
    assert intercept(session, "get_followers", {"account": bob, "type": "ignore"}) == rows(bob, [alice], "ignore", True)
    assert intercept(session, "get_followers", {"account": "initminer", "type": "ignore"}) == \
        rows("initminer", [bob], "ignore", True)
    assert intercept(session, "get_follow_count", {"account": alice}) == \
        {"account": alice, "follower_count": 1, "following_count": 1}

    # get_info: lite_posts' probe lists the social methods and apps.social
    info = intercept(session, "get_info", {})
    v2_methods = ["get_discussion_v2", "get_post_v2", "get_ranked_posts_v2", "get_account_posts_v2"]
    assert info["methods"] == ["get_discussion", "get_post", "get_ranked_posts", "get_account_posts", "get_profile",
                               *v2_methods, "get_followers", "get_following", "get_follow_count", "list_subscribers",
                               "list_all_subscriptions", "get_community", "list_community_roles",
                               "account_notifications", "unread_notifications", "lookup_accounts"], info
    assert info["apps"] == {"posts": LP, "social": LS}, info
    assert set(v2_methods) <= set(sql_json(session, "lite_social.extension_info()->'methods'"))   # served here too
    version = session.execute(text("SELECT value FROM lite_social.app_config WHERE key = 'version'")).scalar()
    assert info["extensions"] == [{"schema": "lite_social", "version": version}], info
    # not ours: NULL, before any table is read
    assert session.execute(text("SELECT lite_social.intercept('bridge', 'get_post', '{}') IS NULL")).scalar()
    assert session.execute(text("SELECT lite_social.intercept('lite', 'get_info', '{}') IS NULL")).scalar()

    # a lite_posts reinstall rebuilds its dispatcher with lite_social still in it
    subprocess.run([str(LITE_POSTS_DIR / "scripts" / "install_app.sh"), f"--postgres-url={url}", f"--app-id={LP}"],
                   check=True)
    assert intercept(session, "get_follow_count", {"account": alice}) == \
        {"account": alice, "follower_count": 1, "following_count": 1}
    assert intercept(session, "get_info", {})["apps"] == {"posts": LP, "social": LS}

    # --hivemind-role: a fresh connection as the role serves the social methods
    subprocess.run(["psql", url, "-v", "ON_ERROR_STOP=on", "-c", f"CREATE ROLE {HIVEMIND_ROLE} NOLOGIN"], check=True)
    for d, app_id in ((LITE_POSTS_DIR, LP), (REPO_ROOT, LS)):
        subprocess.run([str(d / "scripts" / "install_app.sh"), f"--postgres-url={url}", f"--app-id={app_id}",
                        f"--hivemind-role={HIVEMIND_ROLE}"], check=True)
    missing = subprocess.run([str(REPO_ROOT / "scripts" / "install_app.sh"), f"--postgres-url={url}", f"--app-id={LS}",
                              "--hivemind-role=no_such_role"], capture_output=True, text=True, check=True)
    assert "role no_such_role does not exist: no lite_social grants" in missing.stderr, missing.stderr
    calls = [("get_followers", {"account": alice}), ("list_subscribers", {"community": COMMUNITY}),
             ("get_account_posts", blog), ("get_account_posts_v2", blog), ("get_profile", {"account": alice}),
             ("get_ranked_posts", {"sort": "created", **seen_by_alice})]
    as_role = subprocess.run(
        ["psql", url, "-v", "ON_ERROR_STOP=on", "-qtA", "-c",
         f"SET ROLE {HIVEMIND_ROLE};\n" + "\n".join(
             f"SELECT lite_posts.intercept('lite', '{m}', '{json.dumps(a)}')::text;" for m, a in calls)],
        capture_output=True, text=True, check=True).stdout.splitlines()
    assert [json.loads(line) for line in as_role] == [intercept(session, m, a) for m, a in calls], as_role

    # block times are point reads on the block views (on mainnet anything else walks hafd.blocks)
    for query, params in (
        ("SELECT created_at FROM lite_social.subscription_times WHERE did = :d AND community = :c",
         {"d": alice, "c": COMMUNITY}),
        ("SELECT st.created_at FROM lite_social.subscriptions s JOIN lite_social.subscription_times st"
         " ON st.did = s.did AND st.community = s.community WHERE s.community = :c", {"c": COMMUNITY}),
        ("SELECT EXISTS (SELECT 1 FROM lite_posts.lite_profiles lp WHERE lp.name = :n)", {"n": "alice"}),
    ):
        assert unbounded_block_scans(session, query, params) == [], query



# hivemind's notification type ids (get_notify_type_names) of the canned hivemind rows
HM_TYPE_IDS = {"reply": 12, "mention": 16, "vote": 17}
NOTIFY_MSG = {"reply": "replied to your post", "mention": "mentioned you", "vote": "voted on your post",
              "follow": "followed you", "reblog": "reblogged your post"}


def notification_rows(session: Session) -> set[tuple[Any, ...]]:
    """The notifications table as (dst, type, src, l1_author, permlink, score); every row's
    created_at is its block's time."""
    assert session.execute(text(
        "SELECT count(*) FROM lite_social.notifications n"
        " WHERE n.created_at IS DISTINCT FROM lite_social.block_time(n.block_num)")).scalar() == 0
    return {tuple(r) for r in session.execute(text(
        "SELECT dst_did, type, src, l1_author, permlink, score FROM lite_social.notifications")).fetchall()}


def rendered(session: Session, dst: str, urls: dict[tuple[str, str, str], str],
             min_score: int = 25) -> list[dict[str, Any]]:
    """dst's rows of the table as hivemind renders a notification, newest first; `urls` maps
    (type, src, permlink) to the url expected."""
    rows = session.execute(text(
        "SELECT id, type, src, permlink, score, to_char(created_at, 'YYYY-MM-DD\"T\"HH24:MI:SS')"
        " FROM lite_social.notifications WHERE dst_did = :d AND score >= :s ORDER BY id DESC"),
        {"d": dst, "s": min_score}).fetchall()
    return [{"id": str(id_), "type": type_, "score": score, "date": date,
             "msg": f"@{src.removeprefix('did:hive:')} {NOTIFY_MSG[type_]}", "url": urls[(type_, src, permlink)]}
            for id_, type_, src, permlink, score, date in rows]


def add_hivemind_notification(session: Session, account: str, type_: str, score: int, at: str, msg: str) -> None:
    """A canned hivemind notification of `account`, its id hivemind's for that time and type."""
    session.execute(text(
        "INSERT INTO hivemind_endpoints.stub_notifications (id, account, type, score, created_at, msg, url)"
        " SELECT hivemind_app.notification_id(CAST(:t AS timestamp), :ti, 1), :a, :ty, :s, CAST(:t AS timestamp), :m, :u"),
        {"t": at, "ti": HM_TYPE_IDS[type_], "a": account, "ty": type_, "s": score, "m": msg, "u": f"@{account}"})
    session.commit()


def page_through(session: Session, params: dict[str, Any], limit: int) -> list[dict[str, Any]]:
    """account_notifications page by page (`limit` per page, each page's last id the next
    last_id) until a page comes back empty."""
    got: list[dict[str, Any]] = []
    while True:
        page = intercept(session, "account_notifications",
                         {**params, "limit": limit, **({"last_id": int(got[-1]["id"])} if got else {})})
        assert len(page) <= limit, page
        if not page:
            return got
        got += page


def notifications(session: Session, haf_node: Any, wallet: tt.Wallet, init_node: tt.InitNode,
                  phase: Callable[[], Phase], drive: Callable[[], int], key: dict[str, str],
                  gate_comment: Callable[[str, str, str, str, str], None],
                  attest: Callable[[str, str, str, str, str], None]) -> None:
    """Phase 8: notifications, the read marker and lookup_accounts (see the module header)."""
    alice, bob, carol, dave, im, mod1 = (lite("alice"), lite("bob"), lite("carol"), lite("dave"), hive("initminer"),
                                         hive("mod1"))
    ment = [f"ment{i:02d}" for i in range(1, 13)]

    # lite accounts carol (who signs here), dave and ment01..ment12; then an L1 account dave
    lite_keys = {name: (tt.Account(name, secret="o"), tt.Account(name, secret="p")) for name in ["carol", "dave", *ment]}
    wallet.api.import_key(lite_keys["carol"][1].private_key)
    key["carol"] = lite_keys["carol"][1].public_key
    exp = future_iso(init_node)
    regs = [CustomJsonOperation(required_auths=[], required_posting_auths=["initminer"], id_=LA, json_=json.dumps(
                unsigned_tx(LA, [register_account_op(name, authority([owner.public_key]), authority([posting.public_key]))],
                            exp)))
            for name, (owner, posting) in lite_keys.items()]
    for i in range(0, len(regs), 5):
        wallet.send(regs[i:i + 5], broadcast=True, blocking=True)
    drive()
    assert all(lite_account_registered(session, name) for name in lite_keys)
    wallet.api.create_account("initminer", "dave", "{}")
    h8 = drive()
    # the earlier phases' follows and reblogs, by lite and L1 actors alike; a re-follow, a
    # follow after an unfollow and a reblog of one's own post add nothing
    rows = {(bob, "follow", alice, "", "", 15), (im, "follow", alice, "", "", 15), (alice, "follow", im, "", "", 15),
            (alice, "follow", bob, "", "", 15), (im, "follow", bob, "", "", 15),
            (im, "reblog", alice, "initminer", "l1-root", 15), (im, "reblog", bob, "initminer", "l1-root", 15),
            (alice, "reblog", bob, "gate1", "lite-root", 15)}
    assert notification_rows(session) == rows

    # ===================================================================== #
    # follow and reblog by a lite account, to a lite DID and to an L1 account, in two
    # blocks; unfollow, unreblog and the follow again add nothing and remove nothing
    # ===================================================================== #
    p = phase()
    p.add("f-ca", op("follow", carol, target=alice), key["carol"])
    p.add("f-cm", op("follow", carol, target=mod1), key["carol"])
    p.broadcast()
    h9 = drive()
    p.check(h8)
    p = phase()
    p.add("r-cb", op("reblog", carol, author="gate2", permlink="bob-root"), key["carol"])
    p.add("r-cm", op("reblog", carol, author="mod1", permlink="m-post"), key["carol"])
    p.add("uf-cm", op("unfollow", carol, target=mod1), key["carol"])
    p.add("ur-cb", op("unreblog", carol, author="gate2", permlink="bob-root"), key["carol"])
    p.add("f-cm-again", op("follow", carol, target=mod1), key["carol"])
    p.broadcast()
    h10 = drive()
    p.check(h9)
    rows |= {(alice, "follow", carol, "", "", 15), (mod1, "follow", carol, "", "", 15),
             (bob, "reblog", carol, "gate2", "bob-root", 15), (mod1, "reblog", carol, "mod1", "m-post", 15)}
    assert notification_rows(session) == rows

    # ===================================================================== #
    # replies, mentions and votes: initminer replies to alice's attested root post and
    # votes on it (hivemind's vote state in the stand-in), the gate votes on it too; bob
    # replies to it through alice's own gate and attests the reply; initminer's posts
    # mention lite accounts in every form
    # ===================================================================== #
    for sql in ("UPDATE hivemind_app.hive_posts SET payout = 10, abs_rshares = 1e12"
                " WHERE id = hivemind_postgrest_utilities.find_comment_id('gate1', 'lite-root', True)",
                "INSERT INTO hivemind_app.hive_votes (post_id, voter_id, rshares)"
                " VALUES (hivemind_postgrest_utilities.find_comment_id('gate1', 'lite-root', True), :im, 1e10)"):
        session.execute(text(sql), {"im": HIVE_ACCOUNT_IDS["initminer"]})
    session.commit()
    vote_score = 50   # hivemind's formula: 10 / 1e12 * 1000 * 1e10 = 100, three digits -> (3 - 1) * 25
    bob_body = "thanks @did:lite:bob and @did:lite:alice"   # self, and a recipient who mutes bob
    meta = json.dumps({"tags": TAGS})
    wallet.api.post_comment("initminer", "n-root", "", "test", TITLE, "hello @did:lite:alice", meta)
    gate_comment("gate1", "bob-reply", "gate1/lite-root", "bob", bob_body)
    init_node.wait_number_of_blocks(2)
    wallet.api.post_comment("initminer", "n-reply", "gate1", "lite-root", TITLE, BODY, meta)
    wallet.api.vote("initminer", "gate1", "lite-root", 100)
    wallet.api.vote("gate1", "gate1", "lite-root", 100)
    for permlink, body in (
            ("n-plain", "@carol, @dave, @did:lite:bob (who mutes initminer) and @nobody"),   # dave is an L1 account now
            ("n-dave", "@did:lite:dave"),
            ("n-many", " ".join(f"@{m}" if i % 2 else f"@did:lite:{m}" for i, m in enumerate(ment)))):
        init_node.wait_number_of_blocks(2)
        wallet.api.post_comment("initminer", permlink, "initminer", "n-root", TITLE, body, meta)
    attest("bob", "gate1", "bob-reply", "gate1/lite-root", bob_body)
    drive()
    assert attested_current(session, "gate1", "bob-reply")
    rows |= {(alice, "mention", im, "initminer", "n-root", 25), (alice, "reply", bob, "gate1", "bob-reply", 25),
             (alice, "reply", im, "initminer", "n-reply", 25), (alice, "vote", im, "gate1", "lite-root", vote_score),
             (carol, "mention", im, "initminer", "n-plain", 25), (dave, "mention", im, "initminer", "n-dave", 25),
             *((lite(m), "mention", im, "initminer", "n-many", 25) for m in ment[:10])}
    assert notification_rows(session) == rows   # none to the gate, from the gate or for ment11 / ment12

    # account_notifications for a DID: its rows as hivemind renders them, newest first
    urls = {("vote", im, "lite-root"): f"@{alice}/lite-root", ("reply", im, "n-reply"): "@initminer/n-reply",
            ("reply", bob, "bob-reply"): f"@{bob}/bob-reply", ("mention", im, "n-root"): "@initminer/n-root",
            ("follow", carol, ""): f"@{carol}", ("follow", im, ""): "@initminer", ("follow", bob, ""): f"@{bob}",
            ("reblog", bob, "lite-root"): f"@{alice}/lite-root"}
    want = rendered(session, alice, urls)
    assert [w["type"] for w in want].count("reply") == 2 and len(want) == 4, want
    assert intercept(session, "account_notifications", {"account": alice}) == want
    everything = rendered(session, alice, urls, min_score=0)
    assert len(everything) == 8 and [w["date"] for w in everything] == sorted((w["date"] for w in everything), reverse=True)
    assert intercept(session, "account_notifications", {"account": alice, "min_score": 0}) == everything
    assert page_through(session, {"account": alice, "min_score": 0}, 3) == everything
    assert intercept(session, "account_notifications", {"account": alice, "type": ["reply"]}) == \
        [w for w in want if w["type"] == "reply"]
    assert intercept(session, "account_notifications", {"account": alice, "type": ["vote"]})[0]["score"] == vote_score
    assert intercept_error(session, "account_notifications", {"account": lite("nobody")})["message"] == \
        "Assert Exception:Account did:lite:nobody does not exist"
    assert intercept_error(session, "account_notifications", {"account": alice, "type": ["nope"]})["message"] == \
        "Assert Exception:unknown notification type: \"nope\""

    # an L1 account: hivemind's rows merged with lite_social's by id = date. The gate's is
    # hivemind's own answer; mod1's interleaves hivemind rows around carol's two.
    gate_time = block_time(session, h10)
    add_hivemind_notification(session, "gate1", "reply", 50, gate_time, "@initminer replied to your post")
    hm_gate = sql_json(session, "hivemind_endpoints.bridge_api_account_notifications(CAST(:p AS jsonb))",
                       {"p": json.dumps({"account": "gate1"})})
    assert len(hm_gate) == 1 and intercept(session, "account_notifications", {"account": "gate1"}) == hm_gate
    t_follow, t_reblog = (session.execute(text(
        "SELECT to_char(created_at, 'YYYY-MM-DD\"T\"HH24:MI:SS') FROM lite_social.notifications"
        " WHERE dst_did = :d AND type = :t"), {"d": mod1, "t": t}).scalar() for t in ("follow", "reblog"))
    assert t_follow < t_reblog

    def shift(at: str, interval: str) -> str:
        shifted: str = session.execute(text(
            "SELECT to_char(CAST(:t AS timestamp) + CAST(:i AS interval), 'YYYY-MM-DD\"T\"HH24:MI:SS')"),
            {"t": at, "i": interval}).scalar_one()
        return shifted

    for type_, score, at in (("reply", 50, shift(t_follow, "-10 minutes")), ("mention", 25, shift(t_follow, "1 second")),
                             ("vote", 75, shift(t_reblog, "10 minutes"))):
        add_hivemind_notification(session, "mod1", type_, score, at, f"@initminer {NOTIFY_MSG[type_]}")
    hm = sql_json(session, "hivemind_endpoints.bridge_api_account_notifications(CAST(:p AS jsonb))",
                  {"p": json.dumps({"account": "mod1", "min_score": 15})})
    lt = rendered(session, mod1, {("follow", carol, ""): f"@{carol}", ("reblog", carol, "m-post"): "@mod1/m-post"}, 15)
    assert [h_["type"] for h_ in hm] == ["vote", "mention", "reply"] and [r["type"] for r in lt] == ["reblog", "follow"]
    merged = [hm[0], lt[0], hm[1], lt[1], hm[2]]
    params = {"account": "mod1", "min_score": 15}
    assert intercept(session, "account_notifications", params) == merged
    for limit in (1, 2):
        assert page_through(session, params, limit) == merged, limit
    assert intercept(session, "account_notifications", {**params, "type": ["follow"]}) == [lt[1]]
    assert intercept(session, "account_notifications", {"account": "mod1"}) == hm   # lite rows score 15
    session.execute(text("UPDATE hivemind_app.hive_accounts SET lastread_at = CAST(:t AS timestamp) WHERE name = 'mod1'"),
                    {"t": shift(t_follow, "2 seconds")})
    session.commit()
    lastread = shift(t_follow, "2 seconds").replace("T", " ")
    assert intercept(session, "unread_notifications", {"account": "mod1", "min_score": 15}) == \
        {"lastread": lastread, "unread": 1 + 1}   # hivemind's vote, carol's reblog
    assert intercept(session, "unread_notifications", {"account": "mod1"}) == {"lastread": lastread, "unread": 1}

    # an unvote updates the vote's row: one row, the unvote's block and score
    session.execute(text("UPDATE hivemind_app.hive_votes SET rshares = 0"
                         " WHERE post_id = hivemind_postgrest_utilities.find_comment_id('gate1', 'lite-root', True)"))
    session.commit()
    voted_at = session.execute(text("SELECT block_num FROM lite_social.notifications WHERE type = 'vote'")).scalar()
    wallet.api.vote("initminer", "gate1", "lite-root", 0)
    h11 = drive()
    assert session.execute(text(
        "SELECT score, block_num > :b FROM lite_social.notifications WHERE type = 'vote'"), {"b": voted_at}).fetchall() == \
        [(-1, True)]
    rows = {r for r in rows if r[1] != "vote"} | {(alice, "vote", im, "gate1", "lite-root", -1)}
    assert notification_rows(session) == rows
    assert intercept(session, "account_notifications", {"account": alice, "type": ["vote"], "min_score": 0}) == []

    # ===================================================================== #
    # the read marker: unread counts from the registration until alice sets one
    # ===================================================================== #
    registered = session.execute(text(
        "SELECT to_char(created_at, 'YYYY-MM-DD HH24:MI:SS') FROM lite_posts.lite_profiles WHERE name = 'alice'")).scalar()
    assert intercept(session, "unread_notifications", {"account": alice}) == {"lastread": registered, "unread": 3}
    now, later = future_iso(init_node, 0), future_iso(init_node, 60)
    p = phase()
    p.add("lr-future", op("set_last_read", alice, date=later), key["alice"],
          rejected(f"date {later} is after the block time"))
    p.add("lr-alice", op("set_last_read", alice, date=now), key["alice"])
    p.add("lr-bad", op("set_last_read", alice, date="2026-01-01"), key["alice"],
          rejected("invalid date 2026-01-01: expected YYYY-MM-DDTHH:MM:SS"))
    p.add("lr-l1", op("set_last_read", im, date=now), key["initminer"],
          rejected("only lite accounts set a read marker here"))
    p.broadcast()
    h12 = drive()
    b = p.check(h11)

    def read_marks() -> list[tuple[Any, ...]]:
        return [tuple(r) for r in session.execute(text(
            "SELECT did, to_char(read_at, 'YYYY-MM-DD\"T\"HH24:MI:SS'), block_num FROM lite_social.last_read")).fetchall()]

    assert read_marks() == [(alice, now, b["lr-alice"])]
    assert intercept(session, "unread_notifications", {"account": alice}) == {"lastread": now.replace("T", " "), "unread": 0}
    p = phase()
    p.add("lr-older", op("set_last_read", alice, date="2020-01-01T00:00:00"), key["alice"])   # the user's choice
    p.broadcast()
    drive()
    b = p.check(h12)
    assert read_marks() == [(alice, "2020-01-01T00:00:00", b["lr-older"])]
    assert intercept(session, "unread_notifications", {"account": alice}) == \
        {"lastread": "2020-01-01 00:00:00", "unread": 3}   # both replies and the mention

    # ===================================================================== #
    # lookup_accounts: registered lite names by prefix, as DIDs
    # ===================================================================== #
    assert intercept(session, "lookup_accounts", {"prefix": "al"}) == [alice]
    assert intercept(session, "lookup_accounts", {"prefix": "did:lite:ca"}) == [carol]
    assert intercept(session, "lookup_accounts", {"prefix": "ment"}) == [lite(m) for m in ment[:10]]
    assert intercept(session, "lookup_accounts", {"prefix": "ment", "limit": 3}) == [lite(m) for m in ment[:3]]
    assert intercept(session, "lookup_accounts", {"prefix": "zz"}) == []
    assert intercept_error(session, "lookup_accounts", {"prefix": "a", "limit": 51})["message"] == \
        "Assert Exception:limit = 51 outside valid range [1:50]"

    # the role hivemind's PostgREST runs as serves them
    calls = [("account_notifications", {"account": alice, "min_score": 0}), ("account_notifications", params),
             ("unread_notifications", {"account": alice}), ("lookup_accounts", {"prefix": "al"})]
    as_role = subprocess.run(
        ["psql", haf_node.database_url, "-v", "ON_ERROR_STOP=on", "-qtA", "-c",
         f"SET ROLE {HIVEMIND_ROLE};\n" + "\n".join(
             f"SELECT lite_posts.intercept('lite', '{m}', '{json.dumps(a)}')::text;" for m, a in calls)],
        capture_output=True, text=True, check=True).stdout.splitlines()
    assert [json.loads(line) for line in as_role] == [intercept(session, m, a) for m, a in calls], as_role

    # ===================================================================== #
    # one range: carol mutes initminer, initminer mentions carol, carol unmutes initminer
    # and initminer mentions carol again, in blocks lite_social then processes as ONE
    # massive range. As block by block, the mention while muted notifies nothing.
    # ===================================================================== #
    since = current_block(session, LS_SCHEMA)
    p = phase()
    p.add("m-ci", op("mute", carol, target=im), key["carol"])
    p.broadcast()
    init_node.wait_number_of_blocks(2)
    wallet.api.post_comment("initminer", "n-muted", "initminer", "n-root", TITLE, "hi @did:lite:carol", meta)
    init_node.wait_number_of_blocks(2)
    p.add("um-ci", op("unmute", carol, target=im), key["carol"])
    p.broadcast()
    init_node.wait_number_of_blocks(2)
    wallet.api.post_comment("initminer", "n-unmuted", "initminer", "n-root", TITLE, "hi @did:lite:carol", meta)
    init_node.wait_number_of_blocks(1)
    head = init_node.get_last_block_number()
    drive_in_one_range(session, haf_node, init_node, since, head)
    b = p.check(since)
    assert b["m-ci"] < b["um-ci"]
    assert session.execute(text("SELECT count(*) FROM lite_social.mutes WHERE observer = :c"),
                           {"c": carol}).scalar() == 0
    rows |= {(carol, "mention", im, "initminer", "n-unmuted", 25)}
    assert notification_rows(session) == rows

    # HAF builds an app-registered hafd.operations index once no context is finalizing its
    # sync (haf#500): lite_social's custom_json type index exists with the apps at head
    index_name, _, _ = wait_for_custom_json_index(session)
    assert index_name.startswith("hive_operations_custom_json_block_num_")
