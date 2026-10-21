# lite_social

The lite-account social graph: a HAF app on the [l2_framework](https://gitlab.syncad.com/hive/l2_framework)
that holds follows, mutes, blacklists, reblogs, community subscriptions, profiles and
lite-granular community moderation for **lite accounts** (`did:lite:<name>`, registered by
[lite_account](https://gitlab.syncad.com/hive/lite_account)), whose posts
[lite_posts](https://gitlab.syncad.com/hive/lite_posts) attributes on top of hivemind.
Design: hive/haf `docs/investigations/2026-10-09-lite-accounts-full-posting-experience.md`
(§3.3–3.5, §6A.3) and the implementation plan of 2026-10-15, Phase 3 (issue hive/haf#214).

## What it does

hivemind's follow / mute / reblog / subscribe / profile handlers resolve both names in
`hive_accounts` and silently drop unknown ones, so a lite account cannot appear in them.
lite_social keeps those edges in its own tables, written by L2 operations:

- signed by the **lite account's** posting key (`did:lite:<name>`, resolved through
  lite_account's authority) for everything a lite user does;
- signed by an **L1 account's** posting key (`did:hive:<name>`, the framework's own
  resolver) for edges an L1 user makes toward lite accounts (follow, mute, blacklist) and
  for community moderation of lite accounts and attested posts by a community's mods.

The lite-aware hivemind serving seam (lite_posts' `lite.*` API family) reads these tables
to serve lite feeds, blogs, follower / following / subscriber lists that mix L1 names and
DIDs, mute lists for DID observers, profiles, and the visibility rule
`hidden = hivemind(gateway) OR lite(did)`.

### Operations

Every op is `{ "method": <name>, "args": { "actor": <did>, ... } }`, authorized by
`(actor, posting)`: the actor's lite posting key, or an L1 account's own posting key
(`did:hive:<name>`, resolved by the framework; no gateway involved). Identities are DIDs in
every argument and every table: `did:lite:<name>` (a name registered in lite_account, as of
the op's block) or `did:hive:<name>` (a name in hivemind's `hive_accounts`); a bare name is
rejected. A validation failure is a `rejected` receipt carrying the message below.

| op | args | rule |
|---|---|---|
| `follow` / `unfollow` | `actor`, `target` | at least one side `did:lite`; `target` exists; not the actor. `follow` removes the actor's mute of the target (hivemind's follow state is one of follow / mute). Re-following, or unfollowing a missing edge, is applied and changes nothing |
| `mute` / `unmute` | `actor`, `target` | as `follow`; `mute` removes the actor's follow of the target |
| `blacklist` / `unblacklist` | `actor`, `target` | as `follow`; independent of follows and mutes |
| `follow_blacklist` / `unfollow_blacklist`, `follow_muted` / `unfollow_muted` | `actor`, `source` | the actor adopts `source`'s blacklist / mute list (hivemind's ops of that name); as `follow` |
| `reblog` / `unreblog` | `actor` (lite), `author`, `permlink` | `reblog`: a root post, either a current attested post (recorded by its gate `author` and permlink, as lite_posts keys it) or an L1 post in hivemind (`hive_posts`, `depth = 0`, not deleted). `unreblog` removes the row whatever became of the post |
| `subscribe` / `unsubscribe` | `actor` (lite), `community` | the community exists in hivemind's `hive_communities` |
| `set_profile` | `actor` (lite), `profile` | a JSON object of at most 8192 bytes of JCS text, keys among hivemind's `posting_json_metadata.profile` set (`name`, `about`, `location`, `website`, `profile_image`, `cover_image`, `pinned`, `version`, `blacklist_description`, `muted_list_description`); replaces the previous profile |
| `community_set_role` | `actor` (hive), `community`, `target` (lite), `role` | hivemind's `setRole` rules against the actor's role in hivemind's `hive_roles` (guest when it has none): at least mod; the new role (`muted`, `guest`, `member`, `mod`, `admin`; never `owner`) below the actor's; the target's current lite role below the actor's. `guest` deletes the row |
| `community_mute_post` / `community_unmute_post` | `actor` (hive), `community`, `author`, `permlink`, `notes` (optional) | the actor is at least mod in the community; `community_mute_post` needs a current attested post |

Role ids and the community-name grammar are hivemind's (`hive/indexer/community.py`:
muted -2, guest 0, member 2, mod 4, admin 6, owner 8; `hive-NNNN`).

**Not checked: whether a muted post is in that community.** `community_mute_post` accepts
any current attested post; the serving side hides it only when it renders the post in that
community, so a mute recorded against another community has no effect.

A *current attested post* is a `lite_posts.attested_posts` row with `is_current`, no
`retracted_block` and no `deleted_block`. Whether it is a root post is read from lite_posts
itself, not from hivemind: `bridge_posts.comment_op_id` names the gate's latest
`comment_operation`, and its `parent_author` (which an edit cannot change on L1) is one
lookup by operation id in lite_posts' context view.

Receipt messages (`rejected` unless noted):

| message | when |
|---|---|
| `unknown lite_social method: <m>` | any other method |
| `invalid identity <x>: expected did:lite:<name> or did:hive:<name>` | an actor, target or source that is no DID |
| *(`auth_failed`, no message)* | the actor's posting authority did not sign |
| `both sides are L1 accounts: hivemind owns that edge` | an edge between two `did:hive` identities |
| `unknown lite account <name>` / `unknown hive account <name>` | a target / source that does not exist |
| `cannot follow yourself`, `cannot mute yourself`, `cannot blacklist yourself` (and the `un…` ops alike), `cannot follow your own blacklist`, `cannot follow your own mute list` | the actor itself |
| `only lite accounts reblog here`, `only lite accounts subscribe here`, `only lite accounts set profiles here` | a `did:hive` actor |
| `no such root post <author>/<permlink>` | `reblog` of anything but a root post as above |
| `unknown community <name>` | not a community in hivemind (or not a community name) |
| `profile is not a JSON object`, `profile too large`, `unknown profile key <k>` | `set_profile` |
| `community roles are set by hive accounts` / `community roles are set here for lite accounts only` | `community_set_role` by a lite actor / for an L1 target |
| `invalid role`, `only mods and up can alter roles`, `cannot promote to or above own rank`, `cannot modify higher-role user` | `community_set_role` |
| `posts are muted by hive accounts`, `only mods and up can mute posts`, `not an attested post <author>/<permlink>` | `community_mute_post` / `community_unmute_post` |

**Index-time dependency.** Ops are validated when they are applied, against the state
lite_account, lite_posts and hivemind have committed (community roles in
`hivemind_app.hive_roles`, accounts, communities, posts): the app reads hivemind at
**index time**, which is why its loop is gated on it (below). The registry gate guarantees
that state is at least the op's block; a dependency may be further ahead.

## Dependencies

- A running **HAF** built with the l2_framework crypto C functions.
- The **l2_framework** app installed (schema/context `l2`).
- The **lite_account** app installed (`lite_account`).
- The **lite_posts** app installed (`lite_posts`).
- **hivemind** installed in the same database (`hivemind_app`), registered in HAF's
  application registry (hivemind registers itself when its sync starts).

The loop is gated on all four through the registry (`l2.register_app` →
`hive.app_add_dependency`), so when it processes block N the framework's authority state,
the lite-account registrations, the attested posts and hivemind's accounts, communities
and roles for N are committed. hivemind reports its committed block through
`hivemind_app.completed_block_num`; while hivemind is in massive sync, lite_social waits.

## Install

```bash
./scripts/install_app.sh --postgres-url="postgresql://haf_admin@haf:5432/haf_block_log"
# also: --app-id=NAME (custom_json id, e.g. lite_social_test for a test namespace),
#       --start-block=NUMBER|head (first block to scan; only for a fresh deployment or a new
#       namespace -- earlier blocks are never processed) and
#       --hivemind-app=NAME (hivemind's registry name, default hivemind_app; EMPTY drops the
#       dependency: for a database without hivemind, tests only)
```

Install **after** hivemind: without `hivemind_app` in `hafd.applications` the install
refuses and says so. Then run the loop (the usual HAF app pattern):

```sql
CALL lite_social.main('lite_social');
```

## Testing

`tests/integration/test_lite_social.py` is a testnet integration test run under the HAF
test-tools harness (`scripts/run_e2e_test.sh`, wired into `.gitlab-ci.yml`). It installs
the three dependency apps, the hivemind stand-in (`tests/sql/hivemind_app_stub.sql`: the
registry entry and the `hive_accounts` / `hive_communities` / `hive_roles` / `hive_posts` /
`hive_permlink_data` tables in hivemind's shape, steerable completed block) and the app,
fills the stand-in (L1 accounts, a community with a mod, a member and an admin, L1 posts),
registers lite accounts, has a gate post for one and the lite account attest it, then
sends every op with its rejections, drives all four loops and asserts after every phase
the exact table contents and every receipt -- block by block and once more in one batched
range -- and that hivemind's reported completed block caps the loop. There is no synced
hivemind in CI.

It needs a testnet HAF image carrying the l2 crypto C functions and checkouts of the
three dependencies:

```bash
HAF_TESTNET_IMAGE=<testnet-haf-with-l2-crypto> \
HAF_SRC_DIR=/path/to/haf \
L2_FRAMEWORK_DIR=/path/to/l2_framework \
LITE_ACCOUNT_DIR=/path/to/lite_account \
LITE_POSTS_DIR=/path/to/lite_posts \
  ./scripts/run_e2e_test.sh
```

`LITE_ACCOUNT_APP_ID` / `LITE_POSTS_APP_ID` / `LITE_SOCIAL_APP_ID` run it in a separate
on-chain namespace, as CI's `test_e2e_test_namespace` does.

## Tables

Schema `lite_social`, all registered with HAF (a fork undoes them). Identities are DIDs;
`block_num` is the block of the op that created or last changed the row.

- `follows(follower, following, block_num)` — PK `(follower, following)`, index on `following`.
- `mutes(observer, muted, block_num)` — PK `(observer, muted)`, index on `muted`.
- `blacklists(observer, target, block_num)` — PK `(observer, target)`, index on `target`.
- `list_follows(observer, source, kind, block_num)` — `kind` `blacklist` / `muted`: the
  observer adopts the source's list; PK `(observer, source, kind)`.
- `reblogs(did, author, permlink, block_num)` — PK `(did, author, permlink)`, index on
  `(author, permlink)`; an attested post under its gate author.
- `subscriptions(did, community, block_num)` — PK `(did, community)`, index on `community`.
- `profiles(did, profile, block_num)` — one JSONB profile per lite account.
- `community_roles(community, did, role_id, set_by, block_num)` — lite accounts' roles in
  hivemind communities (hivemind's role ids; no row = guest), `set_by` the L1 actor's DID.
- `muted_posts(community, author, permlink, set_by, notes, block_num)` — attested posts a
  community's mod muted.
- framework-provided `l2_seen_digests`, `l2_receipts`, `l2_multipart_parts`; and
  `app_config` (install-time configuration, not registered).

## Under AIDEV

See `.aidev/README.md`: AIDEV integrates into `aidev/integration` and hands off to
`master` by merge request (merge keeping the source branch).
