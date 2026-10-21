-- lite_social — the lite-account social graph on the l2_framework (issue hive/haf#214,
-- implementation plan Phase 3).
--
-- Lite accounts (did:lite:<name>, registered by the lite_account app) have no hivemind
-- account, so hivemind's follow / mute / reblog / subscribe / profile handlers cannot
-- represent them (they resolve both names in hive_accounts and drop unknowns). This app
-- holds those edges as L2 operations signed by the lite account's posting key -- and, for
-- edges an L1 account makes TOWARD lite accounts, by the L1 account's posting key
-- (the framework resolves did:hive signers). The lite-aware hivemind serving seam
-- (lite_posts' `lite.*` API, which this app extends) reads the tables.
--
-- It is a CONSUMER of the l2_framework (own schema/context/loop), of lite_account (lite
-- signer authority through l2.resolve_authority), of lite_posts (reblogs and feeds refer
-- to attested posts) AND of hivemind (community moderation ops are validated at index
-- time against the signer's role in hivemind_app.hive_roles). Its loop is gated on all
-- four through the HAF application registry, so when it processes block N their state
-- for N is committed.
--
-- The schema, the HAF context, the custom_json id, and the in-body `app` field are all
-- `lite_social` (the generic driver requires them equal); --app-id overrides the on-chain
-- id for a test namespace (lite_social_test).
--
-- Operations: every op is { "method": <name>, "args": { "actor": <did>, ... } }, authorized
-- by (actor, posting); identities are DIDs everywhere (did:lite:<name> registered in
-- lite_account, did:hive:<name> known to hivemind), bare names are rejected. Validation
-- failures RAISE from l2_apply and become `rejected` receipts carrying the message.
--   follow / unfollow, mute / unmute, blacklist / unblacklist   { actor, target }
--   follow_blacklist / unfollow_blacklist, follow_muted / unfollow_muted   { actor, source }
--       -- edges with at least one did:lite side (L1-L1 edges are hivemind's). follow and
--          mute exclude each other, as hivemind's follow state does.
--   reblog / unreblog { actor (lite), author, permlink }  -- a current attested root post
--       or an L1 root post in hivemind
--   subscribe / unsubscribe { actor (lite), community }
--   set_profile { actor (lite), profile }  -- hivemind's posting_json_metadata.profile keys
--   community_set_role { actor (hive), community, target (lite), role }
--   community_mute_post / community_unmute_post { actor (hive), community, author, permlink, notes? }
--       -- against the actor's role in hivemind_app.hive_roles, as hivemind's
--          community_set_role / mutePost rules
-- Ops are judged against the state the dependencies have committed when the op is
-- applied: at least the op's block (the registry gate), possibly later.

-- ---------------------------------------------------------------------------
-- Context + tables
-- ---------------------------------------------------------------------------
DO $$
DECLARE
  __schema VARCHAR;
  __is_forking BOOLEAN;
  __start_block TEXT;
  __first_block INT;
BEGIN
  SHOW SEARCH_PATH INTO __schema;
  __is_forking := COALESCE(current_setting('custom.is_forking', true), 'true')::BOOLEAN;

  IF hive.app_context_exists(__schema) THEN
    RAISE NOTICE 'Context % already exists; skipping install.', __schema;
    RETURN;
  END IF;

  -- Optional start block (custom.start_block = block number, or 'head' for HAF's current
  -- irreversible block): blocks before it are never scanned. Only sound when no op of this
  -- app can precede it (a fresh deployment, or a new custom_json namespace); L1 history the
  -- app relies on comes from the framework and the apps it depends on, which sync from
  -- their own start. HAF lets the block be set only while the context is detached; the
  -- first app_next_iteration attaches it.
  __start_block := NULLIF(current_setting('custom.start_block', true), '');
  IF __start_block IS NOT NULL THEN
    IF __start_block = 'head' THEN
      SELECT consistent_block INTO __first_block FROM hafd.hive_state;
    ELSE
      __first_block := __start_block::INT;
    END IF;
  END IF;

  PERFORM hive.app_create_context(
    _name => __schema, _schema => __schema, _is_forking => __is_forking,
    _is_attached => (__first_block IS NULL OR __first_block <= 1)
  );
  IF __first_block IS NOT NULL AND __first_block > 1 THEN
    PERFORM hive.app_set_current_block_num(__schema, __first_block - 1);
    RAISE NOTICE 'Context % starts at block % (earlier blocks are not scanned).', __schema, __first_block;
  END IF;

  -- standardized framework dedup + receipt + multi-part buffer tables
  PERFORM l2.setup_app_tables(__schema);

  -- The social graph. Identities are DIDs (did:lite:<name> / did:hive:<name>); block_num
  -- is the block of the op that created or last changed the row. All registered with HAF
  -- so a fork undoes them.
  CREATE TABLE IF NOT EXISTS follows (
    follower  TEXT NOT NULL,
    following TEXT NOT NULL,
    block_num INT  NOT NULL,
    CONSTRAINT pk_follows PRIMARY KEY (follower, following)
  );
  CREATE INDEX IF NOT EXISTS idx_follows_following ON follows (following);
  PERFORM hive.app_register_table(__schema, 'follows', __schema);

  CREATE TABLE IF NOT EXISTS mutes (
    observer  TEXT NOT NULL,
    muted     TEXT NOT NULL,
    block_num INT  NOT NULL,
    CONSTRAINT pk_mutes PRIMARY KEY (observer, muted)
  );
  CREATE INDEX IF NOT EXISTS idx_mutes_muted ON mutes (muted);
  PERFORM hive.app_register_table(__schema, 'mutes', __schema);

  CREATE TABLE IF NOT EXISTS blacklists (
    observer  TEXT NOT NULL,
    target    TEXT NOT NULL,
    block_num INT  NOT NULL,
    CONSTRAINT pk_blacklists PRIMARY KEY (observer, target)
  );
  CREATE INDEX IF NOT EXISTS idx_blacklists_target ON blacklists (target);
  PERFORM hive.app_register_table(__schema, 'blacklists', __schema);

  -- observer adopts source's blacklist / mute list (hivemind's follow_blacklist / follow_muted)
  CREATE TABLE IF NOT EXISTS list_follows (
    observer  TEXT NOT NULL,
    source    TEXT NOT NULL,
    kind      TEXT NOT NULL CHECK (kind IN ('blacklist', 'muted')),
    block_num INT  NOT NULL,
    CONSTRAINT pk_list_follows PRIMARY KEY (observer, source, kind)
  );
  PERFORM hive.app_register_table(__schema, 'list_follows', __schema);

  -- author/permlink as hivemind (L1 post) or lite_posts (the gate of an attested post) keys it
  CREATE TABLE IF NOT EXISTS reblogs (
    did       TEXT NOT NULL,
    author    TEXT NOT NULL,
    permlink  TEXT NOT NULL,
    block_num INT  NOT NULL,
    CONSTRAINT pk_reblogs PRIMARY KEY (did, author, permlink)
  );
  CREATE INDEX IF NOT EXISTS idx_reblogs_post ON reblogs (author, permlink);
  PERFORM hive.app_register_table(__schema, 'reblogs', __schema);

  CREATE TABLE IF NOT EXISTS subscriptions (
    did       TEXT NOT NULL,
    community TEXT NOT NULL,
    block_num INT  NOT NULL,
    CONSTRAINT pk_subscriptions PRIMARY KEY (did, community)
  );
  CREATE INDEX IF NOT EXISTS idx_subscriptions_community ON subscriptions (community);
  PERFORM hive.app_register_table(__schema, 'subscriptions', __schema);

  CREATE TABLE IF NOT EXISTS profiles (
    did       TEXT  NOT NULL,
    profile   JSONB NOT NULL,
    block_num INT   NOT NULL,
    CONSTRAINT pk_profiles PRIMARY KEY (did)
  );
  PERFORM hive.app_register_table(__schema, 'profiles', __schema);

  -- lite accounts' roles in hivemind communities (role ids as hivemind; guest = no row)
  CREATE TABLE IF NOT EXISTS community_roles (
    community TEXT     NOT NULL,
    did       TEXT     NOT NULL,
    role_id   SMALLINT NOT NULL,
    set_by    TEXT     NOT NULL,
    block_num INT      NOT NULL,
    CONSTRAINT pk_community_roles PRIMARY KEY (community, did)
  );
  PERFORM hive.app_register_table(__schema, 'community_roles', __schema);

  -- attested posts a community's mods muted (author = the gate, as lite_posts keys it)
  CREATE TABLE IF NOT EXISTS muted_posts (
    community TEXT NOT NULL,
    author    TEXT NOT NULL,
    permlink  TEXT NOT NULL,
    set_by    TEXT NOT NULL,
    notes     TEXT,
    block_num INT  NOT NULL,
    CONSTRAINT pk_muted_posts PRIMARY KEY (community, author, permlink)
  );
  PERFORM hive.app_register_table(__schema, 'muted_posts', __schema);

  -- Install-time configuration, not chain state (deliberately NOT registered with HAF):
  --   custom_json_id  the custom_json id this installation listens on (= in-body `app`)
  --   hivemind_app    hivemind's application-registry name the loop is gated on ('' = none)
  --   version         the installed lite_social version (refreshed on every install below)
  CREATE TABLE IF NOT EXISTS app_config (
    key   TEXT NOT NULL,
    value TEXT NOT NULL,
    CONSTRAINT pk_app_config PRIMARY KEY (key)
  );
  INSERT INTO app_config (key, value)
  VALUES ('custom_json_id', COALESCE(NULLIF(current_setting('custom.app_id', true), ''), __schema)),
         ('hivemind_app', COALESCE(current_setting('custom.hivemind_app', true), 'hivemind_app'))
  ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value;

  -- index to find our custom_jsons quickly
  PERFORM hive.create_custom_json_type_index(ARRAY[(SELECT value FROM app_config WHERE key = 'custom_json_id')]);
END
$$;

-- The custom_json id this installation listens on (see app_config above).
CREATE OR REPLACE FUNCTION custom_json_id()
RETURNS TEXT
LANGUAGE sql
STABLE
SET search_path TO lite_social, public
AS $$
  SELECT value FROM app_config WHERE key = 'custom_json_id'
$$;

-- The installed lite_social version (custom.version, set by install_app.sh); refreshed on
-- every install, including over an existing context.
INSERT INTO app_config (key, value)
VALUES ('version', COALESCE(NULLIF(current_setting('custom.version', true), ''), 'unknown'))
ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value;

-- Serving (db/lite_wrapper.sql) lists who follows a DID's blacklist / mute list. Outside the
-- install block so an existing deployment gets it.
CREATE INDEX IF NOT EXISTS idx_list_follows_source ON list_follows (source);

-- ---------------------------------------------------------------------------
-- Validation helpers. Each RAISEs the message the `rejected` receipt carries.
-- ---------------------------------------------------------------------------

-- The DID method ('lite' / 'hive') and name of an identity argument. Anything else --
-- a bare name included -- is rejected: identities are DIDs in op arguments and tables.
CREATE OR REPLACE FUNCTION parse_did(_did TEXT, OUT method TEXT, OUT name TEXT)
LANGUAGE plpgsql
IMMUTABLE
AS $$
BEGIN
  IF _did IS NULL OR _did !~ '^did:(lite|hive):.+$' THEN
    RAISE EXCEPTION 'invalid identity %: expected did:lite:<name> or did:hive:<name>', COALESCE(_did, '<missing>');
  END IF;
  method := split_part(_did, ':', 2);
  name := substr(_did, length(method) + 6);
END
$$;

-- The identity exists: a lite account registered by _block_num (lite_account may have
-- committed later blocks), or an account hivemind knows.
CREATE OR REPLACE FUNCTION require_identity(_did TEXT, _block_num INT)
RETURNS VOID
LANGUAGE plpgsql
STABLE
SET search_path TO lite_social, public
AS $$
DECLARE
  __id RECORD;
BEGIN
  SELECT * INTO __id FROM parse_did(_did);
  IF __id.method = 'lite' THEN
    IF NOT EXISTS (SELECT 1 FROM lite_account.lite_accounts
                   WHERE name = __id.name AND created_block <= _block_num) THEN
      RAISE EXCEPTION 'unknown lite account %', __id.name;
    END IF;
  ELSIF NOT EXISTS (SELECT 1 FROM hivemind_app.hive_accounts WHERE name = __id.name) THEN
    RAISE EXCEPTION 'unknown hive account %', __id.name;
  END IF;
END
$$;

CREATE OR REPLACE FUNCTION require_method(_did TEXT, _method TEXT, _error TEXT)
RETURNS VOID
LANGUAGE plpgsql
IMMUTABLE
SET search_path TO lite_social, public
AS $$
BEGIN
  IF (parse_did(_did)).method <> _method THEN
    RAISE EXCEPTION '%', _error;
  END IF;
END
$$;

-- An edge from _actor to _other: at least one side lite (an L1-L1 edge lives in
-- hivemind), _other exists, and it is not _actor itself.
CREATE OR REPLACE FUNCTION check_edge(_actor TEXT, _other TEXT, _self_error TEXT, _block_num INT)
RETURNS VOID
LANGUAGE plpgsql
STABLE
SET search_path TO lite_social, public
AS $$
BEGIN
  IF (parse_did(_actor)).method = 'hive' AND (parse_did(_other)).method = 'hive' THEN
    RAISE EXCEPTION 'both sides are L1 accounts: hivemind owns that edge';
  END IF;
  PERFORM require_identity(_other, _block_num);
  IF _actor = _other THEN
    RAISE EXCEPTION '%', _self_error;
  END IF;
END
$$;

-- hivemind's community id of a community name (hivemind's grammar hive-NNNN...).
CREATE OR REPLACE FUNCTION community_id(_community TEXT)
RETURNS INT
LANGUAGE plpgsql
STABLE
AS $$
DECLARE
  __id INT;
BEGIN
  IF _community ~ '^hive-\d{4,}$' THEN
    SELECT id INTO __id FROM hivemind_app.hive_communities WHERE name = _community;
  END IF;
  IF __id IS NULL THEN
    RAISE EXCEPTION 'unknown community %', COALESCE(_community, '<missing>');
  END IF;
  RETURN __id;
END
$$;

-- An L1 account's role in a community as hivemind holds it; guest (0) when it has none.
-- Role ids as hivemind's hive/indexer/community.py: muted -2, guest 0, member 2, mod 4,
-- admin 6, owner 8. (The functions reading hivemind are plpgsql, resolved when called: a
-- hivemind table is never needed to install.)
CREATE OR REPLACE FUNCTION hivemind_role(_community_id INT, _account TEXT)
RETURNS SMALLINT
LANGUAGE plpgsql
STABLE
AS $$
BEGIN
  RETURN COALESCE((SELECT r.role_id
                   FROM hivemind_app.hive_roles r
                   JOIN hivemind_app.hive_accounts a ON a.id = r.account_id
                   WHERE a.name = _account AND r.community_id = _community_id), 0);
END
$$;

-- A current attestation in lite_posts (keyed by the gate author and permlink): attested,
-- not edited since, neither retracted nor deleted.
CREATE OR REPLACE FUNCTION is_attested_post(_author TEXT, _permlink TEXT)
RETURNS BOOLEAN
LANGUAGE sql
STABLE
AS $$
  SELECT EXISTS (
    SELECT 1 FROM lite_posts.attested_posts
    WHERE l1_author = _author AND permlink = _permlink
      AND is_current AND retracted_block IS NULL AND deleted_block IS NULL)
$$;

-- A post that can be reblogged: a root post, either a current attested post or an L1
-- post hivemind holds (not deleted). An attested post's parent is read from lite_posts'
-- own record of the gate's latest comment_operation (one lookup by operation id; an edit
-- cannot change a comment's parent on L1), so it does not wait for hivemind's copy.
CREATE OR REPLACE FUNCTION is_root_post(_author TEXT, _permlink TEXT)
RETURNS BOOLEAN
LANGUAGE plpgsql
STABLE
AS $$
BEGIN
  RETURN EXISTS (
      SELECT 1 FROM lite_posts.bridge_posts bp
      WHERE bp.l1_author = _author AND bp.permlink = _permlink
        AND bp.attested_block IS NOT NULL AND bp.attested_hash = bp.current_hash
        AND bp.retracted_block IS NULL AND bp.deleted_block IS NULL
        AND (SELECT ov.body_value->>'parent_author' FROM lite_posts.operations_view ov
             WHERE ov.id = bp.comment_op_id) = '')
    OR EXISTS (
      SELECT 1 FROM hivemind_app.hive_posts p
      JOIN hivemind_app.hive_accounts a ON a.id = p.author_id
      JOIN hivemind_app.hive_permlink_data pd ON pd.id = p.permlink_id
      WHERE a.name = _author AND pd.permlink = _permlink
        AND p.depth = 0 AND p.counter_deleted = 0);
END
$$;

-- The octet length of the JCS (RFC 8785) text of a JSON value, without building it (key
-- order does not change the length). Scalars are PostgreSQL's own jsonb text: it escapes
-- strings exactly as JCS does, and numbers are integers within +-(2^53-1) (the only ones
-- the framework's L2 digest accepts, so an op carrying another never reaches the app),
-- which both print as plain digits -- also when the wire form was 1e15.
CREATE OR REPLACE FUNCTION jcs_octet_length(_v JSONB)
RETURNS INT
LANGUAGE plpgsql
IMMUTABLE
SET search_path TO lite_social, public
AS $$
BEGIN
  CASE jsonb_typeof(_v)
    WHEN 'object' THEN
      RETURN 2 + COALESCE((SELECT sum(octet_length(to_jsonb(key)::TEXT) + 1 + jcs_octet_length(value)) + count(*) - 1
                           FROM jsonb_each(_v)), 0);
    WHEN 'array' THEN
      RETURN 2 + COALESCE((SELECT sum(jcs_octet_length(value)) + count(*) - 1
                           FROM jsonb_array_elements(_v)), 0);
    ELSE
      RETURN octet_length(_v::TEXT);
  END CASE;
END
$$;

-- ---------------------------------------------------------------------------
-- Operation handlers, one per family; l2_apply dispatches to them.
-- ---------------------------------------------------------------------------

-- follow / unfollow, mute / unmute, blacklist / unblacklist. follow and mute exclude each
-- other (hivemind's follow state is one of them); blacklists are independent of both.
-- Re-adding an edge or removing a missing one is applied and changes nothing.
CREATE OR REPLACE FUNCTION apply_edge(_method TEXT, _actor TEXT, _target TEXT, _block_num INT)
RETURNS VOID
LANGUAGE plpgsql
VOLATILE
SET search_path TO lite_social, public
AS $$
BEGIN
  PERFORM check_edge(_actor, _target, 'cannot ' || regexp_replace(_method, '^un', '') || ' yourself', _block_num);
  CASE _method
    WHEN 'follow' THEN
      INSERT INTO follows(follower, following, block_num) VALUES (_actor, _target, _block_num)
        ON CONFLICT DO NOTHING;
      DELETE FROM mutes WHERE observer = _actor AND muted = _target;
    WHEN 'unfollow' THEN
      DELETE FROM follows WHERE follower = _actor AND following = _target;
    WHEN 'mute' THEN
      INSERT INTO mutes(observer, muted, block_num) VALUES (_actor, _target, _block_num)
        ON CONFLICT DO NOTHING;
      DELETE FROM follows WHERE follower = _actor AND following = _target;
    WHEN 'unmute' THEN
      DELETE FROM mutes WHERE observer = _actor AND muted = _target;
    WHEN 'blacklist' THEN
      INSERT INTO blacklists(observer, target, block_num) VALUES (_actor, _target, _block_num)
        ON CONFLICT DO NOTHING;
    WHEN 'unblacklist' THEN
      DELETE FROM blacklists WHERE observer = _actor AND target = _target;
  END CASE;
END
$$;

-- follow_blacklist / unfollow_blacklist, follow_muted / unfollow_muted: the actor adopts
-- (or drops) _source's blacklist or mute list.
CREATE OR REPLACE FUNCTION apply_list_follow(_method TEXT, _actor TEXT, _source TEXT, _block_num INT)
RETURNS VOID
LANGUAGE plpgsql
VOLATILE
SET search_path TO lite_social, public
AS $$
DECLARE
  __kind TEXT := CASE WHEN _method LIKE '%blacklist' THEN 'blacklist' ELSE 'muted' END;
BEGIN
  PERFORM check_edge(_actor, _source,
                     CASE __kind WHEN 'blacklist' THEN 'cannot follow your own blacklist'
                                 ELSE 'cannot follow your own mute list' END,
                     _block_num);
  IF _method LIKE 'unfollow_%' THEN
    DELETE FROM list_follows WHERE observer = _actor AND source = _source AND kind = __kind;
  ELSE
    INSERT INTO list_follows(observer, source, kind, block_num) VALUES (_actor, _source, __kind, _block_num)
      ON CONFLICT DO NOTHING;
  END IF;
END
$$;

-- reblog / unreblog. Only reblog checks the post: a reblog of a post deleted since can
-- still be removed.
CREATE OR REPLACE FUNCTION apply_reblog(_method TEXT, _actor TEXT, _author TEXT, _permlink TEXT, _block_num INT)
RETURNS VOID
LANGUAGE plpgsql
VOLATILE
SET search_path TO lite_social, public
AS $$
BEGIN
  PERFORM require_method(_actor, 'lite', 'only lite accounts reblog here');
  IF _method = 'unreblog' THEN
    DELETE FROM reblogs WHERE did = _actor AND author = _author AND permlink = _permlink;
    RETURN;
  END IF;
  IF NOT COALESCE(is_root_post(_author, _permlink), FALSE) THEN
    RAISE EXCEPTION 'no such root post %/%', _author, _permlink;
  END IF;
  INSERT INTO reblogs(did, author, permlink, block_num) VALUES (_actor, _author, _permlink, _block_num)
    ON CONFLICT DO NOTHING;
END
$$;

CREATE OR REPLACE FUNCTION apply_subscription(_method TEXT, _actor TEXT, _community TEXT, _block_num INT)
RETURNS VOID
LANGUAGE plpgsql
VOLATILE
SET search_path TO lite_social, public
AS $$
BEGIN
  PERFORM require_method(_actor, 'lite', 'only lite accounts subscribe here');
  PERFORM community_id(_community);
  IF _method = 'unsubscribe' THEN
    DELETE FROM subscriptions WHERE did = _actor AND community = _community;
  ELSE
    INSERT INTO subscriptions(did, community, block_num) VALUES (_actor, _community, _block_num)
      ON CONFLICT DO NOTHING;
  END IF;
END
$$;

-- set_profile: replaces the profile; keys as hivemind's posting_json_metadata.profile.
CREATE OR REPLACE FUNCTION apply_profile(_actor TEXT, _profile JSONB, _block_num INT)
RETURNS VOID
LANGUAGE plpgsql
VOLATILE
SET search_path TO lite_social, public
AS $$
DECLARE
  __key TEXT;
BEGIN
  PERFORM require_method(_actor, 'lite', 'only lite accounts set profiles here');
  IF jsonb_typeof(_profile) IS DISTINCT FROM 'object' THEN
    RAISE EXCEPTION 'profile is not a JSON object';
  END IF;
  IF jcs_octet_length(_profile) > 8192 THEN
    RAISE EXCEPTION 'profile too large';
  END IF;
  SELECT k INTO __key FROM jsonb_object_keys(_profile) AS k
  WHERE k <> ALL (ARRAY['name', 'about', 'location', 'website', 'profile_image', 'cover_image', 'pinned',
                        'version', 'blacklist_description', 'muted_list_description'])
  ORDER BY k
  LIMIT 1;
  IF __key IS NOT NULL THEN
    RAISE EXCEPTION 'unknown profile key %', __key;
  END IF;
  INSERT INTO profiles(did, profile, block_num) VALUES (_actor, _profile, _block_num)
    ON CONFLICT (did) DO UPDATE SET profile = EXCLUDED.profile, block_num = EXCLUDED.block_num
    WHERE profiles.profile IS DISTINCT FROM EXCLUDED.profile;
END
$$;

-- community_set_role: hivemind's setRole rules, the actor's role read from hivemind and
-- the lite target's from community_roles. guest removes the row.
CREATE OR REPLACE FUNCTION apply_community_role(_actor TEXT, _community TEXT, _target TEXT, _role TEXT, _block_num INT)
RETURNS VOID
LANGUAGE plpgsql
VOLATILE
SET search_path TO lite_social, public
AS $$
DECLARE
  __role_ids   CONSTANT JSONB := '{"muted": -2, "guest": 0, "member": 2, "mod": 4, "admin": 6}';
  __new_role   SMALLINT := (__role_ids->>_role)::SMALLINT;   -- owner is never assignable
  __actor_role SMALLINT;
BEGIN
  PERFORM require_method(_actor, 'hive', 'community roles are set by hive accounts');
  PERFORM require_method(_target, 'lite', 'community roles are set here for lite accounts only');
  PERFORM require_identity(_target, _block_num);
  IF __new_role IS NULL THEN
    RAISE EXCEPTION 'invalid role';
  END IF;
  __actor_role := hivemind_role(community_id(_community), (parse_did(_actor)).name);
  IF __actor_role < 4 THEN
    RAISE EXCEPTION 'only mods and up can alter roles';
  END IF;
  IF __new_role >= __actor_role THEN
    RAISE EXCEPTION 'cannot promote to or above own rank';
  END IF;
  IF COALESCE((SELECT role_id FROM community_roles WHERE community = _community AND did = _target), 0) >= __actor_role THEN
    RAISE EXCEPTION 'cannot modify higher-role user';
  END IF;

  IF __new_role = 0 THEN
    DELETE FROM community_roles WHERE community = _community AND did = _target;
  ELSE
    INSERT INTO community_roles(community, did, role_id, set_by, block_num)
    VALUES (_community, _target, __new_role, _actor, _block_num)
    ON CONFLICT (community, did) DO UPDATE
      SET role_id = EXCLUDED.role_id, set_by = EXCLUDED.set_by, block_num = EXCLUDED.block_num
      WHERE (community_roles.role_id, community_roles.set_by) IS DISTINCT FROM (EXCLUDED.role_id, EXCLUDED.set_by);
  END IF;
END
$$;

-- community_mute_post / community_unmute_post on an attested post, by a community mod.
-- Whether the post is in that community is not checked: serving hides it only when it
-- renders the post in that community. Unmuting needs no current attestation.
CREATE OR REPLACE FUNCTION apply_muted_post(_method TEXT, _actor TEXT, _community TEXT, _author TEXT,
                                            _permlink TEXT, _notes TEXT, _block_num INT)
RETURNS VOID
LANGUAGE plpgsql
VOLATILE
SET search_path TO lite_social, public
AS $$
BEGIN
  PERFORM require_method(_actor, 'hive', 'posts are muted by hive accounts');
  IF hivemind_role(community_id(_community), (parse_did(_actor)).name) < 4 THEN
    RAISE EXCEPTION 'only mods and up can mute posts';
  END IF;
  IF _method = 'community_unmute_post' THEN
    DELETE FROM muted_posts WHERE community = _community AND author = _author AND permlink = _permlink;
    RETURN;
  END IF;
  IF NOT is_attested_post(_author, _permlink) THEN
    RAISE EXCEPTION 'not an attested post %/%', _author, _permlink;
  END IF;
  INSERT INTO muted_posts(community, author, permlink, set_by, notes, block_num)
  VALUES (_community, _author, _permlink, _actor, _notes, _block_num)
  ON CONFLICT (community, author, permlink) DO UPDATE
    SET set_by = EXCLUDED.set_by, notes = EXCLUDED.notes, block_num = EXCLUDED.block_num
    WHERE (muted_posts.set_by, muted_posts.notes) IS DISTINCT FROM (EXCLUDED.set_by, EXCLUDED.notes);
END
$$;

-- ---------------------------------------------------------------------------
-- App callbacks — the only business logic the framework needs.
-- ---------------------------------------------------------------------------

-- Authority each operation requires from the L2 signatures: (actor, posting) for every
-- op -- a lite account's posting key, or an L1 account's own (did:hive, the framework's
-- resolver). An unknown method or an actor that is no DID is rejected here.
CREATE OR REPLACE FUNCTION l2_op_authority(_op JSONB)
RETURNS TABLE(account TEXT, role TEXT, alt_group INT)
LANGUAGE plpgsql
STABLE
SET search_path TO lite_social, l2, hive, hafd, public
AS $$
BEGIN
  IF NOT COALESCE(_op->>'method' = ANY (ARRAY[
       'follow', 'unfollow', 'mute', 'unmute', 'blacklist', 'unblacklist',
       'follow_blacklist', 'unfollow_blacklist', 'follow_muted', 'unfollow_muted',
       'reblog', 'unreblog', 'subscribe', 'unsubscribe', 'set_profile',
       'community_set_role', 'community_mute_post', 'community_unmute_post']), FALSE) THEN
    RAISE EXCEPTION 'unknown lite_social method: %', _op->>'method';
  END IF;
  PERFORM parse_did(_op->'args'->>'actor');
  RETURN QUERY SELECT _op->'args'->>'actor', 'posting'::TEXT, NULL::INT;
END
$$;

-- Apply one already-authorized operation.
CREATE OR REPLACE FUNCTION l2_apply(_op JSONB, _block_num INT)
RETURNS VOID
LANGUAGE plpgsql
VOLATILE
SET search_path TO lite_social, hive, hafd, public
AS $$
DECLARE
  __method TEXT  := _op->>'method';
  __args   JSONB := _op->'args';
  __actor  TEXT  := _op->'args'->>'actor';
BEGIN
  CASE
    WHEN __method IN ('follow', 'unfollow', 'mute', 'unmute', 'blacklist', 'unblacklist') THEN
      PERFORM apply_edge(__method, __actor, __args->>'target', _block_num);
    WHEN __method IN ('follow_blacklist', 'unfollow_blacklist', 'follow_muted', 'unfollow_muted') THEN
      PERFORM apply_list_follow(__method, __actor, __args->>'source', _block_num);
    WHEN __method IN ('reblog', 'unreblog') THEN
      PERFORM apply_reblog(__method, __actor, __args->>'author', __args->>'permlink', _block_num);
    WHEN __method IN ('subscribe', 'unsubscribe') THEN
      PERFORM apply_subscription(__method, __actor, __args->>'community', _block_num);
    WHEN __method = 'set_profile' THEN
      PERFORM apply_profile(__actor, __args->'profile', _block_num);
    WHEN __method = 'community_set_role' THEN
      PERFORM apply_community_role(__actor, __args->>'community', __args->>'target', __args->>'role', _block_num);
    WHEN __method IN ('community_mute_post', 'community_unmute_post') THEN
      PERFORM apply_muted_post(__method, __actor, __args->>'community', __args->>'author', __args->>'permlink',
                               __args->>'notes', _block_num);
    ELSE
      RAISE EXCEPTION 'unknown lite_social method: %', __method;
  END CASE;
END
$$;

-- ---------------------------------------------------------------------------
-- Per-range work (the procedure the HAF application registry records for this app and
-- a generic block-processing driver CALLs; l2.app_main dispatches to it too): the L2 ops
-- of the range under THIS installation's custom_json id. Defined here rather than
-- generated by l2.register_app, whose default passes the context name as the app id and
-- so would never see a test namespace's ops (lite_social_test). search_path pinned so the
-- callbacks resolve unqualified from a driver session as well.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE process_blocks(_block_range hive.blocks_range)
LANGUAGE plpgsql
SET search_path TO lite_social, l2, hive, hafd, public
AS $$
BEGIN
  PERFORM l2.process_block_range(custom_json_id(), _block_range.first_block, _block_range.last_block, current_schema());
END
$$;

-- ---------------------------------------------------------------------------
-- Registration with the HAF application registry + main loop. The dependencies are what
-- gates the loop: hive.app_next_iteration caps every range at the lowest block l2,
-- lite_account, lite_posts and hivemind have committed (hivemind reports it through its
-- registered completed-block function).
-- ---------------------------------------------------------------------------
DO $$
DECLARE
  __hivemind TEXT := (SELECT value FROM app_config WHERE key = 'hivemind_app');
  __deps hive.context_name[] := ARRAY['l2', 'lite_account', 'lite_posts']::hive.context_name[];
BEGIN
  IF __hivemind <> '' THEN
    IF NOT EXISTS (SELECT 1 FROM hafd.applications WHERE name = __hivemind) THEN
      RAISE EXCEPTION 'lite_social: application % is not registered in the HAF application registry. '
        'Install hivemind (it registers itself when its sync starts) before lite_social, '
        'or install with --hivemind-app= (empty) on a database that has no hivemind (tests only).',
        __hivemind;
    END IF;
    __deps := __deps || __hivemind::hive.context_name;
  END IF;
  PERFORM l2.register_app('lite_social'::hive.context_name, __deps, 'lite_social.process_blocks');
END
$$;

CREATE OR REPLACE PROCEDURE main(IN _context hive.context_name, IN _max_block INT = NULL)
LANGUAGE plpgsql
AS $$
BEGIN
  CALL l2.app_main(_context, _max_block);
END
$$;
