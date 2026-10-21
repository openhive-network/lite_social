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

Specified in hive/lite_social#1 (this skeleton rejects every op as unknown):
`follow` / `unfollow`, `mute` / `unmute`, `blacklist` / `unblacklist`,
`follow_blacklist` / `unfollow_blacklist`, `follow_muted` / `unfollow_muted`,
`reblog` / `unreblog`, `subscribe` / `unsubscribe`, `set_profile`,
`community_set_role`, `community_mute_post` / `community_unmute_post`.

Community moderation ops are validated when they are applied against the signer's role in
hivemind (`hivemind_app.hive_roles`): the app reads hivemind at **index time**, which is
why it depends on it (below).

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
registry entry and the `hive_accounts` / `hive_communities` / `hive_roles` tables in
hivemind's shape, steerable completed block) and the app, registers a lite account, sends
it L2 ops, drives all four loops and asserts the tables, the receipts and that hivemind's
reported completed block caps the loop. There is no synced hivemind in CI.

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

## Under AIDEV

See `.aidev/README.md`: AIDEV integrates into `aidev/integration` and hands off to
`master` by merge request (merge keeping the source branch).
