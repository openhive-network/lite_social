# lite_social

The lite-account social graph: a HAF app on the [l2_framework](https://gitlab.syncad.com/hive/l2_framework)
that holds follows, mutes, blacklists, reblogs, community subscriptions, profiles and
lite-granular community moderation for **lite accounts** (`did:lite:<name>`, registered by
[lite_account](https://gitlab.syncad.com/hive/lite_account)), whose posts
[lite_posts](https://gitlab.syncad.com/hive/lite_posts) attributes on top of hivemind.
Design: hive/haf `docs/investigations/2026-10-09-lite-accounts-full-posting-experience.md`
(§3.3–3.5, §6A.3) and the implementation plan of 2026-10-15, Phases 3 and 4 (issue hive/haf#214).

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
| `set_last_read` | `actor` (lite), `date` (`YYYY-MM-DDTHH:MM:SS`) | the actor's notification read marker (`last_read`); not later than the op's block time; an earlier date than the current marker is applied too |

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
| `only lite accounts set a read marker here`, `invalid date <d>: expected YYYY-MM-DDTHH:MM:SS`, `date <d> is after the block time` | `set_last_read` |

**Index-time dependency.** Ops are validated when they are applied, against the state
lite_account, lite_posts and hivemind have committed (community roles in
`hivemind_app.hive_roles`, accounts, communities, posts): the app reads hivemind at
**index time**, which is why its loop is gated on it (below). The registry gate guarantees
that state is at least the op's block; a dependency may be further ahead.

### Notifications

hivemind addresses every notification about an attested post to its gate, resolves
mentions to L1 accounts only, and knows nothing of lite_social's follows and reblogs.
lite_social keeps notifications to identities (`did:lite:<name>`, and `did:hive:<name>` for
what lite actors do to L1 accounts) in `notifications`:

| type | when | to | from | score |
|---|---|---|---|---|
| `follow` | a `follow` op adds the edge | the target | the actor | 15 |
| `reblog` | a `reblog` op adds the reblog | the attester of an attested post, else the L1 author | the actor | 15 |
| `reply` | a comment whose parent is a post attested by a lite account | the parent's attester | the commenter (`did:hive:`), or the attester of an attested reply (`did:lite:`) | 25 |
| `mention` | a comment body naming `@did:lite:<name>`, or `@<name>` when no L1 account of that name exists at the comment's block; `<name>` a registered lite account; the first 10 distinct per body | the mentioned account | as `reply` | 25 |
| `vote` | an L1 `vote_operation` on an attested post | the attester | the voter | hivemind's `calculate_notify_vote_score` over hivemind's payout and rshares |

follow and reblog are recorded when their op applies; an unfollow or unreblog removes
nothing. reply, mention and vote come from a pass over each range's L1 operations, run
after the range's L2 ops (`notify_range` in `process_blocks`):

- an L1 comment counts at its block, unless lite_posts indexed it as a marked gate comment;
  a gate comment counts as its attester's from the block its current version is
  **attested** (`bridge_posts.attested_block` in the range), whenever that comes after the
  gate's comment, so its source is the lite account and never the gate. A gate comment
  never attested notifies nobody.
- no reply when the commenter is the parent's gate (an L1 comment) or the parent's
  attester; no vote by the post's gate; no notification to oneself; no mention by a source
  the mentioned account mutes (its `mutes`, as of the comment's block). The `@<name>`
  grammar and its boundaries are hivemind's mention regex; whether an L1 account of the
  name exists is lite_account's `l1_account_exists` (fork-aware, at the comment's block).
- a reply or vote needs the parent post attested (not retracted, not deleted) when the
  pass runs; an L1 reply that precedes the attestation of its parent is not notified.

A notification is unique by `(dst_did, type, src, l1_author, permlink)`: an edit, a
re-follow or a replayed range adds nothing; a re-vote or unvote updates the vote's row
(score, block, date, id), so a voter has one row per post. `created_at` is the block's time.

Ids are hivemind's own snowflake, `hivemind_app.notification_id(created_at, type, counter)`,
with the lite type id = 32 + hivemind's id of the type (reply 44, reblog 46, follow 47,
mention 48, vote 49), a range hivemind's types (1–17) never use: lite and hivemind ids never
collide, and both order by time, so a merged list is ordered by id and one `last_id` pages
both sources.

## Dependencies

- A running **HAF** built with the l2_framework crypto C functions.
- The **l2_framework** app installed (schema/context `l2`).
- The **lite_account** app installed (`lite_account`).
- The **lite_posts** app installed (`lite_posts`).
- **hivemind** installed in the same database (context `hivemind_app`), registered in HAF's
  application registry (hivemind registers itself when its sync starts, as `hivemind`;
  releases before hivemind#445 as `hivemind_app`: lite_social finds the entry by its context).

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
#       --hivemind-app=NAME (hivemind's context, default hivemind_app; EMPTY drops the
#       dependency: for a database without hivemind, tests only),
#       --hivemind-wait=SECONDS (how long to wait for hivemind's registry entry, default 3600;
#       0 refuses at once) and
#       --hivemind-role=NAME (grant hivemind's PostgREST role what the lite.* social methods
#       reach in lite_social; a role that does not exist is skipped with a warning)
```

Install **after** hivemind, or alongside it: hivemind adds its registry entry only when its
sync starts (on a node that starts apps early, during the replay), so the install waits up to
`--hivemind-wait` seconds for an entry in `hafd.applications` holding context `hivemind_app`,
and refuses, saying so, if none appears. The dependency is declared on whatever name that
entry has. Then run the loop (the usual HAF app pattern):

```sql
CALL lite_social.main('lite_social');
```

The context syncs in stages: `MASSIVE_PROCESSING` (ranges of up to 10000 blocks while it is
more than 101 blocks behind head) and `live` near head; a range yields what processing it
block by block does. It also opts into HAF early block processing, so where hived runs with
`psql-massive-index-policy = keep-monotonic` it may process while hived replays, still held
at its dependencies' committed block. HAF has no API to change a context's stages, so for a
context created before they were declared (it then advances one block per iteration) a
reinstall over it sets them; nothing else is touched, and the loop picks them up on its next
iteration.

The install also applies `db/lite_wrapper.sql` and registers lite_social with lite_posts'
serving seam (`lite_posts.register_intercept_extension('lite_social', 'intercept',
'extension_info', 100)`; idempotent, a reinstall re-registers). Give lite_posts' install the
same `--hivemind-role`.

## Serving seam

lite_social serves through lite_posts' `lite.*` family: lite_posts' dispatcher calls
`lite_social.intercept(api, method, params)` first, which answers only `lite.*` and only
the methods below (anything else is NULL without a table read, and lite_posts' own dispatch
runs). Results are hivemind-shaped; parameters are validated with hivemind's
`hivemind_postgrest_utilities` helpers, DIDs kept out of hivemind's account validation.
`lite.get_info` lists the methods and `apps.social` (the custom_json id), and the version
under `extensions`.

| Method | Served |
|---|---|
| `get_account_posts` `sort=blog`, `account=did:lite:…` | the author's current attested root posts (at their attestation block) and its reblogs (at the reblog's block), newest by block first; reblogs carry `reblogged_by: [did]`; posts rendered native by lite_posts; cursor `start_author`/`start_permlink` (a DID for an attested post), `limit`, `truncate_body` as lite_posts' lite account listing |
| `get_account_posts` `sort=feed`, `account=did:lite:…` | the feed, below; the DID is the observer |
| `get_account_posts` `sort=feed`, `account=<L1>` | hivemind's feed merged with the current attested root posts of the lite accounts the L1 account follows here (`did:hive:<name>` follower rows), by block |
| `get_followers` / `get_following` (`account`, `start`, `type`, `limit`) | `type` blog (follows), ignore (mutes), blacklisted, follow_blacklist, follow_muted. A DID's lists from lite_social alone, every name a DID; an L1 account's are hivemind's (its stock call for blog / ignore, its tables for the others) merged with the lite rows toward / from it, by name |
| `get_follow_count` | a DID: its lite counts; an L1 account: hivemind's plus its lite follows |
| `list_subscribers` | hivemind's subscribers plus the community's lite subscribers, with their lite role (`guest` when none) |
| `list_all_subscriptions` (`account=did:lite:…`) | its subscriptions, hivemind's `[name, title, role, role title]` rows |
| `get_community` (`observer=did:lite:…`) | hivemind's community with `context.role` / `context.subscribed` from lite_social |
| `list_community_roles` | hivemind's roles plus the community's lite roles |
| `get_profile` (`account=did:lite:…`) | lite_posts' profile with `metadata.profile` = the account's `set_profile` (when set) and `stats.followers` / `stats.following` from lite_social |
| `get_ranked_posts` `tag=my`, `observer=did:lite:…` | hivemind's observer-communities selection over the DID's subscriptions (sorts created, trending, hot, payout) |
| `account_notifications` (`account`, `min_score`, `last_id`, `limit`, `type`) | hivemind's parameters (`min_score` 0..100 default 25, `limit` 1..100 default 100, `type` an array of type names, `last_id` exclusive) and 90-day window. A DID: its `notifications` rows; an L1 account: hivemind's `bridge.account_notifications` merged with the rows to `did:hive:<account>`, by id (= date) descending. Rows are hivemind's `{id, type, score, date, msg, url}`: `msg` as hivemind's (`@<src> replied to your post`, …, an L1 source by name, a lite one by DID), `url` the post (`@did:lite:<attester>/<permlink>` for an attested post) or, for a follow, the source's profile |
| `unread_notifications` (`account`, `min_score`) | `{lastread, unread}`. A DID: its `set_last_read` date, else its registration time, and its rows after it; an L1 account: hivemind's answer, its `unread` plus the rows to `did:hive:<account>` after hivemind's `lastread` |
| `lookup_accounts` (`prefix`, `limit`) | the registered lite names starting with `prefix` (a `did:lite:` prefix accepted), as DIDs by name; `limit` 1..50, default 10 |
| `get_discussion`, `get_post`, `get_ranked_posts`, `get_account_posts` (otherwise) | lite_posts' own native result, through the visibility rule |
| `get_discussion_v2`, `get_post_v2`, `get_ranked_posts_v2`, `get_account_posts_v2` | each exactly as its counterpart above (the same social paths, the same visibility rule, the same posts in the same order), plus `top_votes` (0..10, refused by the full forms), in hivemind's vote-free shape: every hivemind and lite_posts call made in hivemind's votes mode 1, so no `active_votes`; `observer_vote` is the observer's vote for an L1 observer hivemind knows, null for a DID (and in a DID's feed) |

**Feed.** hivemind's feed query with lite_social's follows in place of hivemind's:
`hive_feed_cache` rows of the L1 accounts the DID follows, the current attested root posts
of the lite accounts it follows (at their attestation block) and the reblogs of every
identity it follows, one entry per post at its earliest block, newest first; `reblogged_by`
names the followed identities that put a post there other than its author. The window is
hivemind's one month: entries newer than `hivemind_app.block_before_head('1 month')`.
Identities the DID mutes contribute nothing. An L1 account's merged feed keys hivemind's
rows by their feed entry's earliest block; a cursor naming a lite row reaches hivemind as
the hivemind entry right above it.

**Visibility** (`hidden = hivemind(gateway) OR lite(did)`), one rule
(`lite_social.visibility`) over every post list served here:

- an observer that is a DID hides the authors it mutes: its `mutes`, plus the mute lists it
  follows (`follow_muted`: the source's lite mutes and, for an L1 source, hivemind's) — what
  hivemind's `muted_accounts_by_id_view` gives an L1 observer. Their rows leave lists and
  discussions (and the `replies` naming them); `get_post` grays the post instead.
- whatever the observer, a lite author's post listed in a community where the post is in
  `muted_posts`, or where the author's `community_roles` role is muted (-2), gets
  `stats.gray = true`, `stats.hide = true` and the lite reason code **16**
  (`MUTED_LITE_COMMUNITY`) appended to `stats.muted_reasons`. hivemind's codes (0–4) are
  unchanged.

Block times served (subscription dates) are correlated point reads on the block view
(`lite_social.subscription_times`); the e2e asserts no plan behind them scans `hafd.blocks`
without an equality on `num`.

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
range -- and that hivemind's reported completed block caps the loop. It then serves the
social graph through lite_posts' seam (the `lite.*` methods above) over canned hivemind
content: the stand-in also has hivemind's serving side (the `hivemind_endpoints` functions
and `hivemind_postgrest_utilities` helpers the seam calls, over canned posts as lite_posts'
test has them, plus the feed cache, follow tables and subscriptions). There is no synced
hivemind in CI.

It needs a testnet HAF image carrying the l2 crypto C functions and checkouts of the
three dependencies and of reputation_tracker (lite_posts' dependency, installed before it):

```bash
HAF_TESTNET_IMAGE=<testnet-haf-with-l2-crypto> \
HAF_SRC_DIR=/path/to/haf \
L2_FRAMEWORK_DIR=/path/to/l2_framework \
LITE_ACCOUNT_DIR=/path/to/lite_account \
LITE_POSTS_DIR=/path/to/lite_posts \
REPUTATION_TRACKER_DIR=/path/to/reputation_tracker \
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
  observer adopts the source's list; PK `(observer, source, kind)`, index on `source`.
- `reblogs(did, author, permlink, block_num)` — PK `(did, author, permlink)`, index on
  `(author, permlink)`; an attested post under its gate author.
- `subscriptions(did, community, block_num)` — PK `(did, community)`, index on `community`.
- `profiles(did, profile, block_num)` — one JSONB profile per lite account.
- `community_roles(community, did, role_id, set_by, block_num)` — lite accounts' roles in
  hivemind communities (hivemind's role ids; no row = guest), `set_by` the L1 actor's DID.
- `muted_posts(community, author, permlink, set_by, notes, block_num)` — attested posts a
  community's mod muted.
- `notifications(id, dst_did, type, src, l1_author, permlink, community, score, created_at,
  block_num)` — PK `id`, unique `(dst_did, type, src, l1_author, permlink)`, indexes on
  `(dst_did, id DESC)` and `(dst_did, created_at)`; `l1_author` / `permlink` hivemind's key
  of the post (`''` for a follow). See *Notifications*.
- `last_read(did, read_at, block_num)` — the lite accounts' read markers (`set_last_read`).
- framework-provided `l2_seen_digests`, `l2_receipts`, `l2_multipart_parts`; and
  `app_config` (install-time configuration, not registered).
- views for serving: `social_edges(kind, actor, target)` (every edge, `kind` named as the
  follow-list `type`) and `subscription_times(did, community, created_at)`.

## Under AIDEV

See `.aidev/README.md`: AIDEV integrates into `aidev/integration` and hands off to
`master` by merge request (merge keeping the source branch).
