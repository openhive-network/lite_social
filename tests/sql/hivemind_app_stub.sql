-- A stand-in for hivemind in a database that has none (the harness and the AIDEV install
-- step). lite_social depends on hivemind at INDEX time: its loop is gated on the registry
-- entry holding context `hivemind_app`, its ops read hivemind_app.hive_accounts / hive_communities /
-- hive_roles (identities, communities, moderation) and hive_posts / hive_permlink_data
-- (reblogs of L1 root posts). This creates those tables in hivemind's shape
-- (hive/hivemind db/sql_scripts/schema/create_tables.sql, the columns the app reads), a
-- DETACHED context of that name (the registry needs one; detached, it never holds HAF's
-- event queue back) and the registry entry with a completed-block function the tests
-- steer through hivemind_app.stub_state: no row = HAF's irreversible head (the gate is
-- open), a row = that block (the gate holds lite_social there).
--
-- At SERVING time (db/lite_wrapper.sql, through lite_posts' seam) the app calls hivemind's
-- hivemind_endpoints.* functions and hivemind_postgrest_utilities.* helpers and reads its
-- views, follow tables, feed cache and subscriptions. Those are here too, after lite_posts'
-- own stub (its test's HIVEMIND_STUB_SQL): the endpoints return canned post objects from
-- hivemind_endpoints.stub_posts (the same post shape), validate arguments as hivemind does
-- (an unknown keyword is refused, account-position arguments take no DID), and raise
-- hivemind's JSON-RPC error shape. In votes mode 1 (the *_v2 methods) the post endpoints
-- take top_votes and return hivemind's vote-free shape built from a canned post's
-- active_votes (stub_votes, as lite_posts' stub). A canned post is added with stub_add_post, which also
-- indexes it into hive_accounts / hive_permlink_data / hive_posts (post id = 1000 - ord,
-- unless hivemind already holds the post), so the views, the feed cache and the lookups see
-- it. The follow lists, counts, subscribers, roles and the feed are computed from the
-- tables (hivemind's queries, simplified); hive_feed_cache, hive_subscriptions, hive_roles
-- and the follow tables are filled by the test. block_before_head counts from
-- stub_head when it has a row, so a test can move the feed window.
--
-- Notifications: lite_social's index-time pass reads hive_votes / hive_posts' payout and
-- rshares through hivemind's calculate_notify_vote_score and builds ids with hivemind's
-- notification_id (both copied verbatim); the serving seam calls
-- bridge_api_account_notifications / bridge_api_unread_notifications, which here answer
-- from canned rows in hivemind_endpoints.stub_notifications (hivemind's output shape,
-- hivemind's id paging) and hive_accounts.lastread_at.
--
-- The registry entry is named as current hivemind names it, `hivemind` (hivemind#445);
-- `SET hivemind_stub.app_name = 'hivemind_app'` before applying registers it under the
-- name older hivemind used. lite_social finds it by its context either way.
--
-- Idempotent. Apply with psql before scripts/install_app.sh.
CREATE SCHEMA IF NOT EXISTS hivemind_app;
CREATE SCHEMA IF NOT EXISTS hivemind_postgrest_utilities;
CREATE SCHEMA IF NOT EXISTS hivemind_endpoints;

CREATE TABLE IF NOT EXISTS hivemind_app.hive_accounts (
    id SERIAL PRIMARY KEY,
    name VARCHAR(16) COLLATE "C" NOT NULL,
    followers INTEGER NOT NULL DEFAULT 0,
    following INTEGER NOT NULL DEFAULT 0,
    lastread_at TIMESTAMP NOT NULL DEFAULT '1970-01-01 00:00:00',
    CONSTRAINT hive_accounts_ux1 UNIQUE (name)
);

CREATE TABLE IF NOT EXISTS hivemind_app.hive_communities (
    id INTEGER PRIMARY KEY,
    type_id SMALLINT NOT NULL DEFAULT 1,   -- 1 topic, 2 journal, 3 council
    name VARCHAR(16) COLLATE "C" NOT NULL,
    title VARCHAR(32) NOT NULL DEFAULT '',
    about VARCHAR(120) NOT NULL DEFAULT '',
    rank INTEGER NOT NULL DEFAULT 0,
    subscribers INTEGER NOT NULL DEFAULT 0,
    CONSTRAINT hive_communities_ux1 UNIQUE (name)
);

-- role_id: -2 muted, 0 guest, 2 member, 4 mod, 6 admin, 8 owner (hive/indexer/community.py)
CREATE TABLE IF NOT EXISTS hivemind_app.hive_roles (
    account_id INTEGER NOT NULL,
    community_id INTEGER NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT now(),
    role_id SMALLINT NOT NULL DEFAULT 0,
    title VARCHAR(140) NOT NULL DEFAULT '',
    CONSTRAINT hive_roles_pk PRIMARY KEY (account_id, community_id)
);

CREATE TABLE IF NOT EXISTS hivemind_app.hive_permlink_data (
    id SERIAL PRIMARY KEY,
    permlink VARCHAR(255) COLLATE "C" NOT NULL,
    CONSTRAINT hive_permlink_data_permlink UNIQUE (permlink)
);

-- depth 0 = a root post; counter_deleted > 0 = a deleted post (hivemind keeps the row)
CREATE TABLE IF NOT EXISTS hivemind_app.hive_posts (
    id INTEGER NOT NULL,
    parent_id INTEGER NOT NULL DEFAULT 0,
    author_id INTEGER NOT NULL,
    permlink_id INTEGER NOT NULL,
    community_id INTEGER,
    depth SMALLINT NOT NULL,
    counter_deleted INTEGER NOT NULL DEFAULT 0,
    is_pinned BOOLEAN NOT NULL DEFAULT FALSE,
    muted_reasons INTEGER NOT NULL DEFAULT 0,
    sc_trend REAL NOT NULL DEFAULT 0,
    sc_hot REAL NOT NULL DEFAULT 0,
    payout NUMERIC NOT NULL DEFAULT 0,
    pending_payout NUMERIC NOT NULL DEFAULT 0,
    abs_rshares NUMERIC NOT NULL DEFAULT 0,
    is_paidout BOOLEAN NOT NULL DEFAULT FALSE,
    CONSTRAINT hive_posts_pkey PRIMARY KEY (id),
    CONSTRAINT hive_posts_ux1 UNIQUE (author_id, permlink_id, counter_deleted)
);

-- the current state of each vote (hivemind keeps one row per voter and post)
CREATE TABLE IF NOT EXISTS hivemind_app.hive_votes (
    id SERIAL PRIMARY KEY,
    post_id INTEGER NOT NULL,
    voter_id INTEGER NOT NULL,
    rshares BIGINT NOT NULL DEFAULT 0,
    CONSTRAINT hive_votes_voter_id_post_id_unique UNIQUE (voter_id, post_id)
);

-- an account's own posts and reblogs, the rows hivemind's feed is built from
CREATE TABLE IF NOT EXISTS hivemind_app.hive_feed_cache (
    post_id INTEGER NOT NULL,
    account_id INTEGER NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT now(),
    block_num INTEGER NOT NULL,
    CONSTRAINT hive_feed_cache_pk PRIMARY KEY (account_id, post_id)
);

CREATE TABLE IF NOT EXISTS hivemind_app.hive_subscriptions (
    id SERIAL PRIMARY KEY,
    account_id INTEGER NOT NULL,
    community_id INTEGER NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT now(),
    block_num INTEGER NOT NULL DEFAULT 0,
    CONSTRAINT hive_subscriptions_ux1 UNIQUE (account_id, community_id)
);

-- hivemind's follow state, one table per edge kind (follower -> following)
CREATE TABLE IF NOT EXISTS hivemind_app.follows (
    follower INTEGER NOT NULL, following INTEGER NOT NULL, block_num INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (follower, following));
CREATE TABLE IF NOT EXISTS hivemind_app.muted (
    follower INTEGER NOT NULL, following INTEGER NOT NULL, block_num INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (follower, following));
CREATE TABLE IF NOT EXISTS hivemind_app.blacklisted (
    follower INTEGER NOT NULL, following INTEGER NOT NULL, block_num INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (follower, following));
CREATE TABLE IF NOT EXISTS hivemind_app.follow_muted (
    follower INTEGER NOT NULL, following INTEGER NOT NULL, block_num INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (follower, following));
CREATE TABLE IF NOT EXISTS hivemind_app.follow_blacklisted (
    follower INTEGER NOT NULL, following INTEGER NOT NULL, block_num INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (follower, following));

CREATE TABLE IF NOT EXISTS hivemind_app.stub_state (
    completed_block INTEGER NOT NULL
);

-- the head block_before_head counts back from (no row: hivemind's completed block)
CREATE TABLE IF NOT EXISTS hivemind_app.stub_head (
    block INTEGER NOT NULL
);

-- SECURITY DEFINER: hivemind's serving role reaches hivemind's own state; the stub's is
-- HAF's, which that role cannot read (block_before_head calls this at serving time)
CREATE OR REPLACE FUNCTION hivemind_app.completed_block_num()
RETURNS INTEGER
LANGUAGE sql
STABLE
SECURITY DEFINER
AS $$
  SELECT COALESCE((SELECT completed_block FROM hivemind_app.stub_state LIMIT 1),
                  (SELECT consistent_block FROM hafd.hive_state))
$$;

CREATE OR REPLACE FUNCTION hivemind_app.block_before_head(_time INTERVAL)
RETURNS INTEGER
LANGUAGE sql
STABLE
AS $$
  SELECT COALESCE((SELECT block FROM hivemind_app.stub_head LIMIT 1), hivemind_app.completed_block_num())
         - CAST(extract(epoch FROM _time) / 3 AS INTEGER)
$$;

-- hivemind's own (utility_functions.sql, notifications_view.sql)
CREATE OR REPLACE FUNCTION hivemind_app.hive_genesis_time()
RETURNS TIMESTAMP LANGUAGE sql IMMUTABLE AS $f$ SELECT '2016-03-24T16:00:00'::TIMESTAMP $f$;
CREATE OR REPLACE FUNCTION hivemind_app.notification_id(created_at TIMESTAMP, type_id INT, counter INT)
RETURNS BIGINT LANGUAGE plpgsql IMMUTABLE STRICT AS $f$
DECLARE
  id BIGINT;
BEGIN
  ASSERT type_id BETWEEN 0 AND 63;
  ASSERT counter BETWEEN 0 AND 4194303;
  SELECT (extract(epoch FROM (created_at - hivemind_app.hive_genesis_time()))::BIGINT << 6 | type_id) << 22 | counter INTO id;
  RETURN id;
END $f$;
CREATE OR REPLACE FUNCTION hivemind_app.calculate_notify_vote_score(_payout NUMERIC, _abs_rshares NUMERIC, _rshares BIGINT)
RETURNS INT LANGUAGE sql IMMUTABLE AS $f$
  SELECT CASE _abs_rshares = 0
    WHEN TRUE THEN CAST(0 AS INT)
    ELSE CASE
        WHEN (((_payout) / _abs_rshares) * 1000 * _rshares < 20) THEN -1
        ELSE LEAST(100, (LENGTH(CAST(CAST((((_payout) / _abs_rshares) * 1000 * _rshares) AS BIGINT) AS TEXT)) - 1) * 25)
      END
  END
$f$;

DO $$
BEGIN
  IF NOT hive.app_context_exists('hivemind_app') THEN
    PERFORM hive.app_create_context(_name => 'hivemind_app', _schema => 'hivemind_app',
                                    _is_forking => FALSE, _is_attached => FALSE);
  END IF;
  IF NOT EXISTS (SELECT 1 FROM hafd.applications WHERE contexts @> ARRAY['hivemind_app']) THEN
    PERFORM hive.app_register(COALESCE(NULLIF(current_setting('hivemind_stub.app_name', true), ''), 'hivemind'),
                              ARRAY['hivemind_app']::hive.contexts_group,
                              NULL, 'hivemind_app.completed_block_num');
  END IF;
END
$$;

-- ---------------------------------------------------------------------------
-- Serving: canned posts, hivemind's views and the endpoints the seam calls.
-- ---------------------------------------------------------------------------

-- canned hivemind content: `root` is the get_discussion it belongs to, `ranked` whether
-- get_ranked_posts / get_account_posts (sort=posts) list it (in `ord` order)
CREATE TABLE IF NOT EXISTS hivemind_endpoints.stub_posts (
  ord INT PRIMARY KEY, root TEXT NOT NULL, ranked BOOLEAN NOT NULL, post JSONB NOT NULL);
-- the authors whose reputation the stub puts below hivemind's gray line
CREATE TABLE IF NOT EXISTS hivemind_endpoints.stub_grayed (name TEXT PRIMARY KEY);
-- canned hivemind notifications of `account`, rendered as hivemind's account_notifications
CREATE TABLE IF NOT EXISTS hivemind_endpoints.stub_notifications (
  id BIGINT PRIMARY KEY, account TEXT NOT NULL, type TEXT NOT NULL, score INT NOT NULL,
  created_at TIMESTAMP NOT NULL, msg TEXT NOT NULL, url TEXT NOT NULL);

CREATE OR REPLACE VIEW hivemind_app.hive_accounts_view AS
  SELECT a.id, a.name,
         EXISTS (SELECT 1 FROM hivemind_endpoints.stub_grayed g WHERE g.name = a.name) AS is_grayed
  FROM hivemind_app.hive_accounts a;
CREATE OR REPLACE VIEW hivemind_app.live_posts_comments_view AS
  SELECT * FROM hivemind_app.hive_posts WHERE counter_deleted = 0;
CREATE OR REPLACE VIEW hivemind_app.live_posts_view AS
  SELECT * FROM hivemind_app.live_posts_comments_view WHERE depth = 0;
-- hivemind's own definition (hive_muted_accounts_by_id_view.sql)
CREATE OR REPLACE VIEW hivemind_app.muted_accounts_by_id_view AS
  SELECT follower AS observer_id, following AS muted_id FROM hivemind_app.muted
  UNION
  SELECT muted_direct.follower AS observer_id, muted_indirect.following AS muted_id
  FROM hivemind_app.follow_muted AS muted_direct
  JOIN hivemind_app.muted AS muted_indirect ON muted_direct.following = muted_indirect.follower;

-- A canned post, indexed as hivemind would hold it: the author and permlink get ids when
-- new, the post id 1000 - ord unless hivemind already holds the post.
CREATE OR REPLACE FUNCTION hivemind_endpoints.stub_add_post(_ord INT, _root TEXT, _ranked BOOLEAN, _post JSONB)
RETURNS VOID LANGUAGE plpgsql VOLATILE AS $f$
DECLARE
  __author_id INT;
  __permlink_id INT;
BEGIN
  INSERT INTO hivemind_endpoints.stub_posts VALUES (_ord, _root, _ranked, _post);
  INSERT INTO hivemind_app.hive_accounts (id, name)
  SELECT COALESCE(max(id), 0) + 1, _post->>'author' FROM hivemind_app.hive_accounts
  ON CONFLICT (name) DO NOTHING;
  INSERT INTO hivemind_app.hive_permlink_data (id, permlink)
  SELECT COALESCE(max(id), 0) + 1, _post->>'permlink' FROM hivemind_app.hive_permlink_data
  ON CONFLICT (permlink) DO NOTHING;
  __author_id := (SELECT id FROM hivemind_app.hive_accounts WHERE name = _post->>'author');
  __permlink_id := (SELECT id FROM hivemind_app.hive_permlink_data WHERE permlink = _post->>'permlink');
  INSERT INTO hivemind_app.hive_posts (id, parent_id, author_id, permlink_id, community_id, depth)
  VALUES (1000 - _ord,
          COALESCE((SELECT hp.id FROM hivemind_app.hive_posts hp
                    JOIN hivemind_app.hive_accounts ha ON ha.id = hp.author_id
                    JOIN hivemind_app.hive_permlink_data pd ON pd.id = hp.permlink_id
                    WHERE ha.name = _post->>'parent_author' AND pd.permlink = _post->>'parent_permlink'), 0),
          __author_id, __permlink_id,
          (SELECT id FROM hivemind_app.hive_communities WHERE name = _post->>'community'),
          CASE WHEN COALESCE(_post->>'parent_author', '') = '' THEN 0 ELSE 1 END)
  ON CONFLICT (author_id, permlink_id, counter_deleted) DO NOTHING;
END $f$;

CREATE OR REPLACE FUNCTION hivemind_postgrest_utilities.raise_parameter_validation_exception(_m TEXT)
RETURNS JSONB LANGUAGE plpgsql IMMUTABLE AS $f$
BEGIN RAISE EXCEPTION '%', jsonb_build_object('code', -32602, 'message', 'Assert Exception:' || _m); END $f$;
CREATE OR REPLACE FUNCTION hivemind_postgrest_utilities.raise_method_not_found_exception(_m TEXT)
RETURNS JSONB LANGUAGE plpgsql IMMUTABLE AS $f$
BEGIN RETURN hivemind_postgrest_utilities.raise_parameter_validation_exception('unknown method: ' || _m); END $f$;
CREATE OR REPLACE FUNCTION hivemind_postgrest_utilities.raise_unexpected_keyword_exception(_m TEXT)
RETURNS JSONB LANGUAGE plpgsql IMMUTABLE AS $f$
BEGIN RETURN hivemind_postgrest_utilities.raise_parameter_validation_exception(
  'got an unexpected keyword argument ''' || _m || ''''); END $f$;
CREATE OR REPLACE FUNCTION hivemind_postgrest_utilities.invalid_account_exception(_m TEXT)
RETURNS JSONB LANGUAGE plpgsql IMMUTABLE AS $f$
BEGIN RETURN hivemind_postgrest_utilities.raise_parameter_validation_exception(_m); END $f$;

CREATE OR REPLACE FUNCTION hivemind_postgrest_utilities.get_max_posts_per_call_limit()
RETURNS INTEGER LANGUAGE sql IMMUTABLE AS $f$ SELECT 20 $f$;
CREATE OR REPLACE FUNCTION hivemind_postgrest_utilities.check_community(_name TEXT)
RETURNS BOOLEAN LANGUAGE sql IMMUTABLE AS $f$ SELECT COALESCE(_name ~ '^hive-[123]\d{4,6}$', False) $f$;
CREATE OR REPLACE FUNCTION hivemind_postgrest_utilities.get_role_name(_role_id INT)
RETURNS TEXT LANGUAGE plpgsql IMMUTABLE AS $f$
BEGIN
  CASE _role_id
    WHEN -2 THEN RETURN 'muted';
    WHEN 0 THEN RETURN 'guest';
    WHEN 2 THEN RETURN 'member';
    WHEN 4 THEN RETURN 'mod';
    WHEN 6 THEN RETURN 'admin';
    WHEN 8 THEN RETURN 'owner';
    ELSE RETURN hivemind_postgrest_utilities.raise_parameter_validation_exception('role id not found');
  END CASE;
END $f$;
CREATE OR REPLACE FUNCTION hivemind_postgrest_utilities.find_account_id(_account TEXT, _check BOOLEAN)
RETURNS INT LANGUAGE plpgsql STABLE AS $f$
DECLARE __id INT := 0;
BEGIN
  IF _account <> '' THEN
    __id := COALESCE((SELECT id FROM hivemind_app.hive_accounts WHERE name = _account), 0);
    IF _check AND __id = 0 THEN
      PERFORM hivemind_postgrest_utilities.invalid_account_exception('Account ' || _account || ' does not exist');
    END IF;
  END IF;
  RETURN __id;
END $f$;
CREATE OR REPLACE FUNCTION hivemind_postgrest_utilities.find_comment_id(_author TEXT, _permlink TEXT, _check BOOLEAN)
RETURNS INT LANGUAGE plpgsql STABLE AS $f$
DECLARE __id INT;
BEGIN
  IF COALESCE(_author, '') = '' AND COALESCE(_permlink, '') = '' THEN
    RETURN 0;
  END IF;
  SELECT hp.id INTO __id
  FROM hivemind_app.live_posts_comments_view hp
  JOIN hivemind_app.hive_accounts ha ON ha.id = hp.author_id
  JOIN hivemind_app.hive_permlink_data pd ON pd.id = hp.permlink_id
  WHERE ha.name = _author AND pd.permlink = _permlink;
  IF __id IS NULL AND _check THEN
    PERFORM hivemind_postgrest_utilities.raise_parameter_validation_exception(
      'Post ' || _author || '/' || _permlink || ' does not exist');
  END IF;
  RETURN COALESCE(__id, 0);
END $f$;
CREATE OR REPLACE FUNCTION hivemind_postgrest_utilities.find_community_id(_name TEXT)
RETURNS INT LANGUAGE plpgsql STABLE AS $f$
DECLARE __id INT := (SELECT id FROM hivemind_app.hive_communities WHERE name = _name);
BEGIN
  IF __id IS NULL THEN
    PERFORM hivemind_postgrest_utilities.raise_parameter_validation_exception('Community ' || COALESCE(_name, '') || ' does not exist');
  END IF;
  RETURN __id;
END $f$;
CREATE OR REPLACE FUNCTION hivemind_postgrest_utilities.parse_integer_argument_from_json(_params JSONB, _arg_name TEXT, _exception_on_unset_field BOOLEAN)
RETURNS INTEGER LANGUAGE sql IMMUTABLE AS $f$ SELECT (NULLIF(_params->>_arg_name, ''))::NUMERIC::INT $f$;
CREATE OR REPLACE FUNCTION hivemind_postgrest_utilities.parse_bigint_argument_from_json(_params JSONB, _arg_name TEXT, _exception_on_unset_field BOOLEAN)
RETURNS BIGINT LANGUAGE sql IMMUTABLE AS $f$ SELECT (NULLIF(_params->>_arg_name, ''))::NUMERIC::BIGINT $f$;
CREATE OR REPLACE FUNCTION hivemind_postgrest_utilities.valid_bigint(
  _num BIGINT, _default_num BIGINT, _lbound BIGINT DEFAULT NULL, _ubound BIGINT DEFAULT NULL, _name TEXT DEFAULT 'integer value')
RETURNS BIGINT LANGUAGE plpgsql IMMUTABLE AS $f$
BEGIN
  _num := COALESCE(_num, _default_num);
  IF (_lbound IS NOT NULL AND _num < _lbound) OR (_ubound IS NOT NULL AND _num > _ubound) THEN
    PERFORM hivemind_postgrest_utilities.raise_parameter_validation_exception(
      _name || ' = ' || _num || ' outside valid range [' || COALESCE(_lbound::TEXT, '') || ':' || COALESCE(_ubound::TEXT, '') || ']');
  END IF;
  RETURN _num;
END $f$;
-- hivemind's own (rep_log10.sql): lite_posts renders a lite author's reputation with it
CREATE OR REPLACE FUNCTION hivemind_postgrest_utilities.rep_log10(_rep BIGINT)
RETURNS NUMERIC LANGUAGE sql IMMUTABLE AS $f$
  SELECT CASE WHEN _rep = 0 THEN 25::NUMERIC ELSE
    ROUND((
      (CASE WHEN _rep < 0 THEN -1 ELSE 1 END)
      * GREATEST(
          FLOOR(LOG(ABS(_rep::FLOAT8)))
          + ( (LOG(FLOOR(ABS(_rep::FLOAT8) / 10^(FLOOR(LOG(ABS(_rep::FLOAT8))) - 3))) + 1e-8)
            - FLOOR(LOG(FLOOR(ABS(_rep::FLOAT8) / 10^(FLOOR(LOG(ABS(_rep::FLOAT8))) - 3))) + 1e-8) )
          - 9, 0) * 9 + 25
    )::NUMERIC, 2)
  END $f$;
CREATE OR REPLACE FUNCTION hivemind_postgrest_utilities.json_date(_date TIMESTAMP DEFAULT NULL)
RETURNS TEXT LANGUAGE sql IMMUTABLE AS $f$
  SELECT CASE WHEN _date IS NULL OR _date = 'infinity' THEN '1969-12-31T23:59:59'
              ELSE to_char(_date, 'YYYY-MM-DD') || 'T' || to_char(_date, 'HH24:MI:SS') END $f$;
-- position in the array = hivemind's notification type_id
CREATE OR REPLACE FUNCTION hivemind_postgrest_utilities.get_notify_type_names()
RETURNS TEXT[] LANGUAGE sql IMMUTABLE AS $f$
  SELECT ARRAY['new_community', 'set_role', 'set_props', 'set_title', 'mute_post', 'unmute_post',
               'pin_post', 'unpin_post', 'flag_post', 'error', 'subscribe', 'reply',
               'reply_comment', 'reblog', 'follow', 'mention', 'vote']::TEXT[] $f$;
CREATE OR REPLACE FUNCTION hivemind_postgrest_utilities.parse_notify_type_ids_from_json(_params JSONB, _arg_name TEXT)
RETURNS INT[] LANGUAGE plpgsql IMMUTABLE AS $f$
DECLARE
  _elem JSONB;
  _type_id INT;
  _result INT[] := '{}';
BEGIN
  IF _params->_arg_name IS NULL OR jsonb_typeof(_params->_arg_name) = 'null' THEN
    RETURN NULL;
  END IF;
  IF jsonb_typeof(_params->_arg_name) <> 'array' THEN
    PERFORM hivemind_postgrest_utilities.raise_parameter_validation_exception('invalid ' || _arg_name || ' type');
  END IF;
  FOR _elem IN SELECT jsonb_array_elements(_params->_arg_name) LOOP
    _type_id := CASE WHEN jsonb_typeof(_elem) = 'string'
                     THEN array_position(hivemind_postgrest_utilities.get_notify_type_names(), _elem #>> '{}') END;
    IF _type_id IS NULL THEN
      PERFORM hivemind_postgrest_utilities.raise_parameter_validation_exception('unknown notification type: ' || _elem::TEXT);
    END IF;
    _result := array_append(_result, _type_id);
  END LOOP;
  RETURN NULLIF(_result, '{}');
END $f$;
CREATE OR REPLACE FUNCTION hivemind_postgrest_utilities.valid_number(
  _num INT, _default_num INT, _lbound INT DEFAULT NULL, _ubound INT DEFAULT NULL, _name TEXT DEFAULT 'integer value')
RETURNS INT LANGUAGE plpgsql IMMUTABLE AS $f$
BEGIN
  _num := COALESCE(_num, _default_num);
  IF (_lbound IS NOT NULL AND _num < _lbound) OR (_ubound IS NOT NULL AND _num > _ubound) THEN
    PERFORM hivemind_postgrest_utilities.raise_parameter_validation_exception(
      _name || ' = ' || _num || ' outside valid range [' || COALESCE(_lbound::TEXT, '') || ':' || COALESCE(_ubound::TEXT, '') || ']');
  END IF;
  RETURN _num;
END $f$;
CREATE OR REPLACE FUNCTION hivemind_postgrest_utilities.get_community_context(_account_id INT, _community_id INT)
RETURNS JSONB LANGUAGE sql STABLE AS $f$
  SELECT jsonb_build_object(
    'role', hivemind_postgrest_utilities.get_role_name(COALESCE(
              (SELECT role_id FROM hivemind_app.hive_roles WHERE account_id = _account_id AND community_id = _community_id), 0)),
    'subscribed', EXISTS (SELECT 1 FROM hivemind_app.hive_subscriptions
                          WHERE account_id = _account_id AND community_id = _community_id),
    'title', COALESCE((SELECT title FROM hivemind_app.hive_roles
                       WHERE account_id = _account_id AND community_id = _community_id), ''))
$f$;

-- the stock validation the wrappers rely on: positional args map onto the expected names,
-- an unknown keyword is rejected, and account-position args must be L1 names (no DID)
CREATE OR REPLACE FUNCTION hivemind_endpoints.stub_validate(_params JSONB, _expected TEXT[])
RETURNS JSONB LANGUAGE plpgsql IMMUTABLE AS $f$
DECLARE __k TEXT;
BEGIN
  IF jsonb_typeof(_params) = 'array' THEN
    SELECT COALESCE(jsonb_object_agg(_expected[i], _params->(i - 1)), '{}') INTO _params
    FROM generate_series(1, jsonb_array_length(_params)) AS i;
  END IF;
  FOR __k IN SELECT jsonb_object_keys(_params) LOOP
    IF NOT __k = ANY(_expected) THEN
      PERFORM hivemind_postgrest_utilities.raise_unexpected_keyword_exception(__k);
    END IF;
  END LOOP;
  FOREACH __k IN ARRAY ARRAY['author', 'start_author', 'account', 'observer', 'start', 'last'] LOOP
    IF _params->>__k LIKE '%:%' THEN
      PERFORM hivemind_postgrest_utilities.raise_parameter_validation_exception('invalid account char');
    END IF;
  END LOOP;
  RETURN _params;
END $f$;

CREATE OR REPLACE FUNCTION hivemind_postgrest_utilities.validate_json_arguments(
  _given_args JSONB, _expected_args JSON, _min_args_number INT, _special_errors_if_type_not_valid JSONB)
RETURNS JSONB LANGUAGE sql IMMUTABLE AS $f$
  SELECT hivemind_endpoints.stub_validate(_given_args, ARRAY(SELECT json_object_keys(_expected_args))) $f$;

-- ranked / account posts after the start post, in `ord` order, up to `limit`; a `tag` is a
-- community (hive-NNNNN) or a json_metadata tag, and sort=created drops grayed authors
-- outside a community, as hivemind's created selection does
CREATE OR REPLACE FUNCTION hivemind_endpoints.stub_ranked(_params JSONB, _account TEXT)
RETURNS JSONB LANGUAGE plpgsql STABLE AS $f$
DECLARE
  __start INT := 0;
  __tag   TEXT := COALESCE(NULLIF(_params->>'tag', 'all'), '');
  __comm  BOOLEAN := hivemind_postgrest_utilities.check_community(__tag);
BEGIN
  IF COALESCE(_params->>'start_author', '') <> '' THEN
    SELECT ord INTO __start FROM hivemind_endpoints.stub_posts
    WHERE post->>'author' = _params->>'start_author' AND post->>'permlink' = _params->>'start_permlink';
    IF __start IS NULL THEN
      PERFORM hivemind_postgrest_utilities.raise_parameter_validation_exception(
        'Post ' || (_params->>'start_author') || '/' || (_params->>'start_permlink') || ' does not exist');
    END IF;
  END IF;
  RETURN COALESCE((SELECT jsonb_agg(r.post ORDER BY r.ord) FROM (
    SELECT ord, post FROM hivemind_endpoints.stub_posts
    WHERE ranked AND ord > __start AND (_account IS NULL OR post->>'author' = _account)
      AND (__tag = '' OR (__comm AND post->>'community' = __tag)
           OR (NOT __comm AND COALESCE(post->'json_metadata'->'tags' ? __tag, False)))
      AND NOT (_params->>'sort' = 'created' AND NOT __comm
               AND post->>'author' IN (SELECT name FROM hivemind_endpoints.stub_grayed))
    ORDER BY ord
    LIMIT COALESCE((_params->>'limit')::INT, 20)) r), '[]');
END $f$;

-- hivemind's get_account_posts_by_feed over the stub's tables: the feed-cache rows of the
-- accounts _p.account follows, newer than the one-month cut-off, one per post at its
-- earliest block, newest first, the cursor paging strictly below its entry; reblogged_by
-- the followed accounts that put it there, the author excepted
CREATE OR REPLACE FUNCTION hivemind_endpoints.stub_feed(_p JSONB)
RETURNS JSONB LANGUAGE plpgsql STABLE AS $f$
DECLARE
  __account_id INT := hivemind_postgrest_utilities.find_account_id(_p->>'account', True);
  __post_id    INT := hivemind_postgrest_utilities.find_comment_id(
                        COALESCE(_p->>'start_author', ''), COALESCE(_p->>'start_permlink', ''), True);
  __cutoff     INT := hivemind_app.block_before_head('1 month');
  __min        INT;
BEGIN
  IF __post_id <> 0 THEN
    SELECT min(hfc.block_num) INTO __min
    FROM hivemind_app.hive_feed_cache hfc JOIN hivemind_app.follows f ON f.following = hfc.account_id
    WHERE f.follower = __account_id AND hfc.post_id = __post_id;
  END IF;
  RETURN COALESCE((
    SELECT jsonb_agg(CASE WHEN cardinality(array_remove(feed.names, p.post->>'author')) > 0
                          THEN p.post || jsonb_build_object('reblogged_by', to_jsonb(array_remove(feed.names, p.post->>'author')))
                          ELSE p.post END
                     ORDER BY feed.block_num DESC, feed.post_id DESC)
    FROM (
      SELECT hfc.post_id, min(hfc.block_num) AS block_num, array_agg(DISTINCT ha.name::TEXT ORDER BY ha.name::TEXT) AS names
      FROM hivemind_app.hive_feed_cache hfc
      JOIN hivemind_app.follows f ON f.following = hfc.account_id
      JOIN hivemind_app.hive_accounts ha ON ha.id = f.following
      WHERE f.follower = __account_id AND hfc.block_num > __cutoff
      GROUP BY hfc.post_id
      HAVING __post_id = 0 OR (min(hfc.block_num), hfc.post_id) < (__min, __post_id)
      ORDER BY 2 DESC, 1 DESC
      LIMIT COALESCE((_p->>'limit')::INT, 20)
    ) feed
    JOIN hivemind_app.hive_posts hp ON hp.id = feed.post_id
    JOIN hivemind_app.hive_accounts a ON a.id = hp.author_id
    JOIN hivemind_app.hive_permlink_data pd ON pd.id = hp.permlink_id
    JOIN hivemind_endpoints.stub_posts p ON p.post->>'author' = a.name AND p.post->>'permlink' = pd.permlink), '[]');
END $f$;

CREATE OR REPLACE FUNCTION hivemind_endpoints.stub_post(_params JSONB)
RETURNS JSONB LANGUAGE plpgsql STABLE AS $f$
DECLARE __post JSONB;
BEGIN
  SELECT post INTO __post FROM hivemind_endpoints.stub_posts
  WHERE post->>'author' = _params->>'author' AND post->>'permlink' = _params->>'permlink';
  IF __post IS NULL THEN
    PERFORM hivemind_postgrest_utilities.raise_parameter_validation_exception(
      'Post ' || (_params->>'author') || '/' || (_params->>'permlink') || ' does not exist');
  END IF;
  RETURN __post;
END $f$;

-- hivemind's argument list for a votes mode: _votes_mode 1 (the *_v2 methods) takes
-- top_votes, at hivemind's position (before the args in _after)
CREATE OR REPLACE FUNCTION hivemind_endpoints.stub_args(_args TEXT[], _votes_mode SMALLINT, _after TEXT[])
RETURNS TEXT[] LANGUAGE sql IMMUTABLE AS $f$
  SELECT CASE WHEN _votes_mode = 0 THEN _args
              ELSE ARRAY(SELECT a FROM unnest(_args) a WHERE NOT a = ANY(_after)) || 'top_votes'::TEXT
                   || ARRAY(SELECT a FROM unnest(_args) WITH ORDINALITY u(a, o) WHERE a = ANY(_after) ORDER BY o) END $f$;

-- hivemind's vote-free post shape for _votes_mode 1, from the canned active_votes
-- ({voter, rshares, percent}): active_votes goes, observer_vote is the observer's vote (null
-- when none), top_votes (0..10, validated as hivemind does) the largest |rshares| first
CREATE OR REPLACE FUNCTION hivemind_endpoints.stub_votes(_post JSONB, _params JSONB, _votes_mode SMALLINT)
RETURNS JSONB LANGUAGE plpgsql IMMUTABLE AS $f$
DECLARE
  __top INT;
  __votes JSONB := COALESCE(_post->'active_votes', '[]');
BEGIN
  IF _votes_mode = 0 OR _post IS NULL THEN
    RETURN _post;
  END IF;
  __top := hivemind_postgrest_utilities.valid_number(
    hivemind_postgrest_utilities.parse_integer_argument_from_json(_params, 'top_votes', False), 0, 0, 10, 'top_votes');
  _post := (_post - 'active_votes') || jsonb_build_object('observer_vote',
    (SELECT jsonb_build_object('rshares', v->'rshares', 'percent', v->'percent')
     FROM jsonb_array_elements(__votes) v WHERE v->>'voter' = _params->>'observer' LIMIT 1));
  IF __top > 0 THEN
    _post := _post || jsonb_build_object('top_votes', COALESCE((
      SELECT jsonb_agg(t.v ORDER BY t.o) FROM (
        SELECT jsonb_build_object('voter', v->'voter', 'rshares', v->'rshares', 'percent', v->'percent') AS v,
               row_number() OVER (ORDER BY abs((v->>'rshares')::BIGINT) DESC, v->>'voter') AS o
        FROM jsonb_array_elements(__votes) v) t
      WHERE t.o <= __top), '[]'));
  END IF;
  RETURN _post;
END $f$;

-- each canned post in _posts (a JSONB array) in the votes mode's shape
CREATE OR REPLACE FUNCTION hivemind_endpoints.stub_votes_all(_posts JSONB, _params JSONB, _votes_mode SMALLINT)
RETURNS JSONB LANGUAGE sql IMMUTABLE AS $f$
  SELECT COALESCE(jsonb_agg(hivemind_endpoints.stub_votes(p.post, _params, _votes_mode) ORDER BY p.ord), '[]')
  FROM jsonb_array_elements(_posts) WITH ORDINALITY AS p(post, ord) $f$;

CREATE OR REPLACE FUNCTION hivemind_endpoints.bridge_api_get_post(_params JSONB, _votes_mode SMALLINT DEFAULT 0)
RETURNS JSONB LANGUAGE plpgsql STABLE AS $f$
DECLARE __p JSONB := hivemind_endpoints.stub_validate(_params,
  hivemind_endpoints.stub_args(ARRAY['author', 'permlink', 'observer'], _votes_mode, '{}'));
BEGIN
  RETURN hivemind_endpoints.stub_votes(hivemind_endpoints.stub_post(__p), __p, _votes_mode);
END $f$;

CREATE OR REPLACE FUNCTION hivemind_endpoints.bridge_api_get_discussion(_params JSONB, _votes_mode SMALLINT DEFAULT 0)
RETURNS JSONB LANGUAGE plpgsql STABLE AS $f$
DECLARE __p JSONB := hivemind_endpoints.stub_validate(_params,
  hivemind_endpoints.stub_args(ARRAY['author', 'permlink', 'observer', 'muted_reasons_filter'], _votes_mode, '{}'));
BEGIN
  PERFORM hivemind_endpoints.stub_post(__p);
  RETURN (SELECT jsonb_object_agg((post->>'author') || '/' || (post->>'permlink'), hivemind_endpoints.stub_votes(post, __p, _votes_mode))
          FROM hivemind_endpoints.stub_posts WHERE root = (__p->>'author') || '/' || (__p->>'permlink'));
END $f$;

CREATE OR REPLACE FUNCTION hivemind_endpoints.bridge_api_get_ranked_posts(_params JSONB, _votes_mode SMALLINT DEFAULT 0)
RETURNS JSONB LANGUAGE plpgsql STABLE AS $f$
DECLARE __p JSONB := hivemind_endpoints.stub_validate(_params, hivemind_endpoints.stub_args(
  ARRAY['sort', 'start_author', 'start_permlink', 'limit', 'tag', 'observer', 'muted_reasons_filter', 'truncate_body'], _votes_mode, '{truncate_body}'));
BEGIN
  IF __p->>'tag' = 'my' AND COALESCE(__p->>'observer', '') = '' THEN
    PERFORM hivemind_postgrest_utilities.invalid_account_exception('invalid account (not specified)');
  END IF;
  RETURN hivemind_endpoints.stub_votes_all(hivemind_endpoints.stub_ranked(__p, NULL), __p, _votes_mode);
END $f$;

CREATE OR REPLACE FUNCTION hivemind_endpoints.bridge_api_get_account_posts(_params JSONB, _votes_mode SMALLINT DEFAULT 0)
RETURNS JSONB LANGUAGE plpgsql STABLE AS $f$
DECLARE __p JSONB := hivemind_endpoints.stub_validate(_params, hivemind_endpoints.stub_args(
  ARRAY['sort', 'account', 'start_author', 'start_permlink', 'limit', 'observer', 'truncate_body', 'include_own', 'community'],
  _votes_mode, '{truncate_body, include_own, community}'));
BEGIN
  IF __p->>'sort' = 'feed' THEN
    RETURN hivemind_endpoints.stub_votes_all(hivemind_endpoints.stub_feed(__p), __p, _votes_mode);
  END IF;
  RETURN hivemind_endpoints.stub_votes_all(hivemind_endpoints.stub_ranked(__p, __p->>'account'), __p, _votes_mode);
END $f$;

-- a profile for any account hivemind knows; hivemind's error for anyone else
CREATE OR REPLACE FUNCTION hivemind_endpoints.bridge_api_get_profile(_params JSONB)
RETURNS JSONB LANGUAGE plpgsql STABLE AS $f$
DECLARE
  __p  JSONB := hivemind_endpoints.stub_validate(_params, ARRAY['account', 'observer']);
  __id INT := (SELECT id FROM hivemind_app.hive_accounts WHERE name = __p->>'account');
BEGIN
  IF __id IS NULL THEN
    PERFORM hivemind_postgrest_utilities.raise_parameter_validation_exception(
      jsonb_build_array(jsonb_build_object(__p->>'account', 'account does not exist'))::TEXT);
  END IF;
  RETURN jsonb_build_object('id', __id, 'name', __p->>'account', 'created', '2026-01-01T00:00:00',
    'active', '2026-01-02T00:00:00', 'post_count', 3, 'reputation', 50, 'blacklists', '[]'::JSONB,
    'stats', jsonb_build_object('rank', 7, 'following', 1, 'followers', 2),
    'metadata', jsonb_build_object('profile', jsonb_build_object('name', __p->>'account')));
END $f$;

-- hivemind's extract_parameters_for_get_following_and_followers (follow API names: `type`)
CREATE OR REPLACE FUNCTION hivemind_endpoints.stub_follow_params(_params JSONB, _called_from_condenser_api BOOLEAN)
RETURNS JSONB LANGUAGE plpgsql STABLE AS $f$
DECLARE
  __p    JSONB := hivemind_endpoints.stub_validate(_params,
                    ARRAY['account', 'start', CASE WHEN _called_from_condenser_api THEN 'follow_type' ELSE 'type' END, 'limit']);
  __type TEXT := COALESCE(__p->>(CASE WHEN _called_from_condenser_api THEN 'follow_type' ELSE 'type' END), 'blog');
BEGIN
  IF __type NOT IN ('blog', 'ignore') THEN
    PERFORM hivemind_postgrest_utilities.raise_parameter_validation_exception('Unsupported follow type, valid types: blog, ignore');
  END IF;
  PERFORM hivemind_postgrest_utilities.find_account_id(__p->>'start', True);   -- make sure the account exists
  RETURN jsonb_build_object(
    'account', __p->>'account',
    'account_id', hivemind_postgrest_utilities.find_account_id(__p->>'account', True),
    'start', COALESCE(__p->>'start', ''),
    'limit', hivemind_postgrest_utilities.valid_number(
               hivemind_postgrest_utilities.parse_integer_argument_from_json(__p, 'limit', False), 1000, 1, 1000, 'limit'),
    'follow_type', __type);
END $f$;

CREATE OR REPLACE FUNCTION hivemind_endpoints.condenser_api_get_followers(_params JSONB, _called_from_condenser_api BOOLEAN)
RETURNS JSONB LANGUAGE plpgsql STABLE AS $f$
DECLARE __p JSONB := hivemind_endpoints.stub_follow_params(_params, _called_from_condenser_api);
BEGIN
  RETURN COALESCE((
    SELECT jsonb_agg(jsonb_build_object('following', __p->'account', 'follower', r.name,
                                        'what', jsonb_build_array(__p->'follow_type')) ORDER BY r.name)
    FROM (
      SELECT ha.name FROM hivemind_app.follows f JOIN hivemind_app.hive_accounts ha ON ha.id = f.follower
      WHERE f.following = (__p->>'account_id')::INT AND __p->>'follow_type' = 'blog' AND ha.name > __p->>'start'
      UNION ALL
      SELECT ha.name FROM hivemind_app.muted m JOIN hivemind_app.hive_accounts ha ON ha.id = m.follower
      WHERE m.following = (__p->>'account_id')::INT AND __p->>'follow_type' = 'ignore' AND ha.name > __p->>'start'
      ORDER BY 1
      LIMIT (__p->>'limit')::INT) r), '[]');
END $f$;

CREATE OR REPLACE FUNCTION hivemind_endpoints.condenser_api_get_following(_params JSONB, _called_from_condenser_api BOOLEAN)
RETURNS JSONB LANGUAGE plpgsql STABLE AS $f$
DECLARE __p JSONB := hivemind_endpoints.stub_follow_params(_params, _called_from_condenser_api);
BEGIN
  RETURN COALESCE((
    SELECT jsonb_agg(jsonb_build_object('following', r.name, 'follower', __p->'account',
                                        'what', jsonb_build_array(__p->'follow_type')) ORDER BY r.name)
    FROM (
      SELECT ha.name FROM hivemind_app.follows f JOIN hivemind_app.hive_accounts ha ON ha.id = f.following
      WHERE f.follower = (__p->>'account_id')::INT AND __p->>'follow_type' = 'blog' AND ha.name > __p->>'start'
      UNION ALL
      SELECT ha.name FROM hivemind_app.muted m JOIN hivemind_app.hive_accounts ha ON ha.id = m.following
      WHERE m.follower = (__p->>'account_id')::INT AND __p->>'follow_type' = 'ignore' AND ha.name > __p->>'start'
      ORDER BY 1
      LIMIT (__p->>'limit')::INT) r), '[]');
END $f$;

CREATE OR REPLACE FUNCTION hivemind_endpoints.condenser_api_get_follow_count(_params JSONB)
RETURNS JSONB LANGUAGE plpgsql STABLE AS $f$
DECLARE
  __p  JSONB := hivemind_endpoints.stub_validate(_params, ARRAY['account']);
  __id INT := hivemind_postgrest_utilities.find_account_id(__p->>'account', True);
BEGIN
  RETURN (SELECT jsonb_build_object('account', ha.name, 'following_count', ha.following, 'follower_count', ha.followers)
          FROM hivemind_app.hive_accounts ha WHERE ha.id = __id);
END $f$;

CREATE OR REPLACE FUNCTION hivemind_endpoints.bridge_api_list_subscribers(_params JSONB)
RETURNS JSONB LANGUAGE plpgsql STABLE AS $f$
DECLARE
  __p     JSONB := hivemind_endpoints.stub_validate(_params, ARRAY['community', 'last', 'limit']);
  __id    INT := hivemind_postgrest_utilities.find_community_id(__p->>'community');
  __last  TEXT := NULLIF(__p->>'last', '');
  __limit INT := hivemind_postgrest_utilities.valid_number(
                   hivemind_postgrest_utilities.parse_integer_argument_from_json(__p, 'limit', False), 100, 1, 100, 'limit');
BEGIN
  IF __last IS NOT NULL AND NOT EXISTS (
       SELECT 1 FROM hivemind_app.hive_subscriptions hs JOIN hivemind_app.hive_accounts ha ON ha.id = hs.account_id
       WHERE hs.community_id = __id AND ha.name = __last) THEN
    PERFORM hivemind_postgrest_utilities.raise_parameter_validation_exception('Subscriber ' || __last || ' does not exist');
  END IF;
  RETURN COALESCE((
    SELECT jsonb_agg(jsonb_build_array(r.name, r.role, r.title, r.created_at) ORDER BY r.name)
    FROM (
      SELECT ha.name, hivemind_postgrest_utilities.get_role_name(COALESCE(hr.role_id, 0)) AS role, hr.title,
             to_char(hs.created_at, 'YYYY-MM-DD"T"HH24:MI:SS') AS created_at
      FROM hivemind_app.hive_subscriptions hs
      LEFT JOIN hivemind_app.hive_roles hr ON hr.account_id = hs.account_id AND hr.community_id = hs.community_id
      JOIN hivemind_app.hive_accounts ha ON ha.id = hs.account_id
      WHERE hs.community_id = __id AND (__last IS NULL OR ha.name > __last)
      ORDER BY ha.name
      LIMIT __limit) r), '[]');
END $f$;

CREATE OR REPLACE FUNCTION hivemind_endpoints.bridge_api_list_all_subscriptions(_params JSONB)
RETURNS JSONB LANGUAGE plpgsql STABLE AS $f$
DECLARE
  __p  JSONB := hivemind_endpoints.stub_validate(_params, ARRAY['account']);
  __id INT := hivemind_postgrest_utilities.find_account_id(__p->>'account', True);
BEGIN
  RETURN COALESCE((
    SELECT jsonb_agg(jsonb_build_array(hc.name, hc.title, hivemind_postgrest_utilities.get_role_name(COALESCE(hr.role_id, 0)),
                                       COALESCE(hr.title, '')) ORDER BY COALESCE(hr.role_id, 0) DESC, hc.rank)
    FROM hivemind_app.hive_communities hc
    JOIN hivemind_app.hive_subscriptions hs ON hs.community_id = hc.id
    LEFT JOIN hivemind_app.hive_roles hr ON hr.account_id = hs.account_id AND hr.community_id = hc.id
    WHERE hs.account_id = __id), '[]');
END $f$;

CREATE OR REPLACE FUNCTION hivemind_endpoints.bridge_api_get_community(_params JSONB)
RETURNS JSONB LANGUAGE plpgsql STABLE AS $f$
DECLARE
  __p           JSONB := hivemind_endpoints.stub_validate(_params, ARRAY['name', 'observer']);
  __id          INT := hivemind_postgrest_utilities.find_community_id(__p->>'name');
  __observer_id INT := hivemind_postgrest_utilities.find_account_id(COALESCE(__p->>'observer', ''), True);
BEGIN
  RETURN (
    SELECT jsonb_build_object(
      'id', hc.id, 'name', hc.name, 'title', COALESCE(NULLIF(hc.title, ''), '@' || hc.name), 'about', hc.about,
      'type_id', hc.type_id, 'subscribers', hc.subscribers,
      'context', CASE WHEN __observer_id <> 0 THEN hivemind_postgrest_utilities.get_community_context(__observer_id, hc.id)
                      ELSE '{}'::JSONB END,
      'team', (SELECT jsonb_agg(jsonb_build_array(a.name, hivemind_postgrest_utilities.get_role_name(r.role_id), r.title)
                                ORDER BY r.role_id DESC, r.account_id DESC)
               FROM hivemind_app.hive_roles r JOIN hivemind_app.hive_accounts a ON a.id = r.account_id
               WHERE r.community_id = hc.id AND r.role_id BETWEEN 4 AND 8))
    FROM hivemind_app.hive_communities hc WHERE hc.id = __id);
END $f$;

CREATE OR REPLACE FUNCTION hivemind_endpoints.bridge_api_list_community_roles(_params JSONB)
RETURNS JSONB LANGUAGE plpgsql STABLE AS $f$
DECLARE
  __p         JSONB := hivemind_endpoints.stub_validate(_params, ARRAY['community', 'last', 'limit']);
  __id        INT := hivemind_postgrest_utilities.find_community_id(__p->>'community');
  __last      TEXT := NULLIF(__p->>'last', '');
  __last_role INT;
  __limit     INT := hivemind_postgrest_utilities.valid_number(
                       hivemind_postgrest_utilities.parse_integer_argument_from_json(__p, 'limit', False), 50, 1, 1000, 'limit');
BEGIN
  IF __last IS NOT NULL THEN
    __last_role := COALESCE((SELECT hr.role_id FROM hivemind_app.hive_roles hr JOIN hivemind_app.hive_accounts ha ON ha.id = hr.account_id
                             WHERE ha.name = __last AND hr.community_id = __id), 0);
    IF __last_role = 0 THEN
      PERFORM hivemind_postgrest_utilities.raise_parameter_validation_exception('invalid last');
    END IF;
  END IF;
  RETURN COALESCE((
    SELECT jsonb_agg(jsonb_build_array(r.name, r.role, r.title) ORDER BY r.role_id DESC, r.name)
    FROM (
      SELECT ha.name, hr.role_id, hivemind_postgrest_utilities.get_role_name(hr.role_id) AS role, hr.title
      FROM hivemind_app.hive_roles hr JOIN hivemind_app.hive_accounts ha ON ha.id = hr.account_id
      WHERE hr.community_id = __id AND hr.role_id <> 0
        AND (__last_role IS NULL OR NOT (hr.role_id >= __last_role AND NOT (hr.role_id = __last_role AND ha.name > __last)))
      ORDER BY hr.role_id DESC, ha.name
      LIMIT __limit) r), '[]');
END $f$;

-- hivemind's account_notifications over the canned rows: id descending below last_id,
-- min_score (default 25), type names, limit 1..100; NULL when there is none, as hivemind's
-- jsonb_agg
CREATE OR REPLACE FUNCTION hivemind_endpoints.bridge_api_account_notifications(_params JSONB)
RETURNS JSONB LANGUAGE plpgsql STABLE AS $f$
DECLARE
  __p         JSONB := hivemind_endpoints.stub_validate(_params, ARRAY['account', 'min_score', 'last_id', 'limit', 'type', 'community']);
  __min_score INT;
  __last_id   BIGINT := COALESCE(hivemind_postgrest_utilities.parse_bigint_argument_from_json(__p, 'last_id', False), 0);
  __limit     INT;
  __types     INT[] := hivemind_postgrest_utilities.parse_notify_type_ids_from_json(__p, 'type');
BEGIN
  PERFORM hivemind_postgrest_utilities.find_account_id(__p->>'account', True);
  __min_score := hivemind_postgrest_utilities.valid_number(
    hivemind_postgrest_utilities.parse_integer_argument_from_json(__p, 'min_score', False), 25, 0, 100, 'score');
  __limit := hivemind_postgrest_utilities.valid_number(
    hivemind_postgrest_utilities.parse_integer_argument_from_json(__p, 'limit', False), 100, 1, 100, 'limit');
  RETURN (
    SELECT jsonb_agg(jsonb_build_object('id', n.id::TEXT, 'type', n.type, 'score', n.score,
                                        'date', hivemind_postgrest_utilities.json_date(n.created_at),
                                        'msg', n.msg, 'url', n.url) ORDER BY n.id DESC)
    FROM (SELECT * FROM hivemind_endpoints.stub_notifications
          WHERE account = __p->>'account' AND score >= __min_score AND NOT (__last_id <> 0 AND id >= __last_id)
            AND (__types IS NULL OR array_position(hivemind_postgrest_utilities.get_notify_type_names(), type) = ANY (__types))
          ORDER BY id DESC
          LIMIT __limit) n);
END $f$;

-- hivemind's unread_notifications: lastread_at and the canned rows after it
CREATE OR REPLACE FUNCTION hivemind_endpoints.bridge_api_unread_notifications(_params JSONB)
RETURNS JSONB LANGUAGE plpgsql STABLE AS $f$
DECLARE
  __p         JSONB := hivemind_endpoints.stub_validate(_params, ARRAY['account', 'min_score']);
  __id        INT := hivemind_postgrest_utilities.find_account_id(__p->>'account', True);
  __min_score INT := hivemind_postgrest_utilities.valid_number(
                       hivemind_postgrest_utilities.parse_integer_argument_from_json(__p, 'min_score', False), 25, 0, 100, 'score');
  __lastread  TIMESTAMP := (SELECT lastread_at FROM hivemind_app.hive_accounts WHERE id = __id);
BEGIN
  RETURN jsonb_build_object(
    'lastread', to_char(__lastread, 'YYYY-MM-DD HH24:MI:SS'),
    'unread', (SELECT count(*) FROM hivemind_endpoints.stub_notifications
               WHERE account = __p->>'account' AND created_at > __lastread AND score >= __min_score));
END $f$;

GRANT USAGE ON SCHEMA hivemind_app, hivemind_postgrest_utilities, hivemind_endpoints TO PUBLIC;
GRANT SELECT ON ALL TABLES IN SCHEMA hivemind_app TO PUBLIC;
GRANT SELECT ON hivemind_endpoints.stub_posts, hivemind_endpoints.stub_grayed, hivemind_endpoints.stub_notifications TO PUBLIC;
