-- lite_social — the social graph served through lite_posts' `lite.*` seam.
--
-- lite_posts' generated dispatcher (lite_posts.intercept) calls lite_social.intercept first
-- (registered at the end of this file with lite_posts.register_intercept_extension); a
-- non-NULL result is the response, NULL hands the call to lite_posts' own dispatch. Only
-- `lite.*` is answered here, and only the methods listed in extension_info(); everything
-- else returns NULL before touching a table.
--
-- Identities: a lite account is did:lite:<name>; an L1 account is rendered by its name
-- where hivemind renders it (post authors, reblogged_by, hivemind's own list rows) and as
-- did:hive:<name> in lists built from lite_social's tables, which hold DIDs.
--
-- Visibility (one rule, lite_social.visibility, applied to every post list served here):
--   * an observer that is a DID hides the authors it mutes: its own `mutes` plus the mute
--     lists it follows (`list_follows` kind muted: the source's lite mutes, and hivemind's
--     `muted` list of an L1 source) -- what hivemind's muted_accounts_by_id_view gives an
--     L1 observer. Their rows are dropped from lists and discussions; get_post keeps the
--     post and grays it.
--   * whatever the observer, a lite author's post listed in a community where its
--     attestation is in `muted_posts`, or where the author's `community_roles` role is
--     muted (-2), gets stats.gray = stats.hide = true and the lite reason code
--     MUTED_LITE_COMMUNITY (16) appended to stats.muted_reasons. hivemind's codes (0..4)
--     are left as they are; 16 is outside them and still fits hivemind's 32-bit mask.
--
-- The feed window is hivemind's: entries newer than hivemind_app.block_before_head('1 month').
--
-- Votes: each post call also has its vote-free `_v2` form (lite_posts' `lite.*_v2`, the
-- counterpart's parameters plus `top_votes`), served by the same paths and the same
-- visibility rule with hivemind's votes mode 1 for every hivemind and lite_posts call they
-- make, so the posts and their order are the counterpart's, in hivemind's vote-free shape.
--
-- Everything referencing hivemind or lite_posts' serving functions is PL/pgSQL, resolved
-- when called; the hivemind_endpoints / hivemind_postgrest_utilities signatures used are
-- hivemind's own (hive/db/sql_scripts/postgrest).

DROP FUNCTION IF EXISTS lite_social.render_refs(JSONB, INT);
DROP FUNCTION IF EXISTS lite_social.lite_page_args(JSONB);
DROP FUNCTION IF EXISTS lite_social.lite_blog(JSONB);
DROP FUNCTION IF EXISTS lite_social.lite_feed(JSONB);
DROP FUNCTION IF EXISTS lite_social.l1_feed(JSONB);
DROP FUNCTION IF EXISTS lite_social.my_ranked_posts(JSONB, TEXT);
DROP FUNCTION IF EXISTS lite_social.serve_posts(TEXT, JSONB);

-- An identity as lite_social stores it: a DID as is, an L1 name as did:hive:<name>.
CREATE OR REPLACE FUNCTION lite_social.as_did(_name TEXT)
RETURNS TEXT
LANGUAGE sql
IMMUTABLE
AS $$
  SELECT CASE WHEN _name LIKE 'did:%' THEN _name ELSE 'did:hive:' || _name END
$$;

-- Every lite_social edge as (kind, actor, target), kind named as the follow-list `type`:
-- blog (follows), ignore (mutes), blacklisted, follow_blacklist / follow_muted (the actor
-- adopts the target's list).
CREATE OR REPLACE VIEW lite_social.social_edges AS
  SELECT 'blog'::TEXT AS kind, follower AS actor, following AS target FROM lite_social.follows
  UNION ALL
  SELECT 'ignore', observer, muted FROM lite_social.mutes
  UNION ALL
  SELECT 'blacklisted', observer, target FROM lite_social.blacklists
  UNION ALL
  SELECT 'follow_' || kind, observer, source FROM lite_social.list_follows;

-- A subscription's block time, as a correlated point read on the block view (a join pushes
-- no equality through the view's UNION and would walk hafd.blocks). A view so hivemind's
-- role needs no grant on the HAF block tables.
CREATE OR REPLACE VIEW lite_social.subscription_times AS
  SELECT s.did,
         s.community,
         (SELECT b.created_at FROM lite_social.blocks_view b WHERE b.num = s.block_num) AS created_at
  FROM lite_social.subscriptions s;

-- Raises hivemind's unknown-account error unless _did is a registered lite account.
CREATE OR REPLACE FUNCTION lite_social.check_lite_account(_did TEXT)
RETURNS VOID
LANGUAGE plpgsql
STABLE
AS $$
BEGIN
  IF _did NOT LIKE 'did:lite:%'
     OR NOT EXISTS (SELECT 1 FROM lite_posts.lite_profiles lp WHERE lp.name = substr(_did, length('did:lite:') + 1)) THEN
    RAISE EXCEPTION '%', hivemind_postgrest_utilities.invalid_account_exception('Account ' || _did || ' does not exist');
  END IF;
END
$$;

-- _params in hivemind's named form, validated by hivemind's validate_json_arguments. A
-- DID-valued key among _did_keys (object form only) is kept out of hivemind's validation,
-- which takes no DID for an account, and put back afterwards; with one kept out the
-- minimum is 0, so an unexpected keyword is still refused.
CREATE OR REPLACE FUNCTION lite_social.named_params(_params JSONB, _expected JSON, _did_keys TEXT[])
RETURNS JSONB
LANGUAGE plpgsql
STABLE
AS $$
DECLARE
  __dids JSONB;
BEGIN
  IF jsonb_typeof(_params) = 'object' AND NOT _params ? 'used_call_keyword' THEN
    __dids := (SELECT jsonb_object_agg(e.key, e.value) FROM jsonb_each(_params) AS e
               WHERE e.key = ANY (_did_keys) AND jsonb_typeof(e.value) = 'string' AND e.value #>> '{}' LIKE 'did:%');
  END IF;
  IF __dids IS NULL THEN
    RETURN hivemind_postgrest_utilities.validate_json_arguments(_params, _expected, 1, NULL);
  END IF;
  RETURN hivemind_postgrest_utilities.validate_json_arguments(
           _params - ARRAY(SELECT jsonb_object_keys(__dids)), _expected, 0, NULL) || __dids;
END
$$;

-- The identities a DID observer mutes (see the header): its own mutes and the mute lists
-- it follows, one level deep as hivemind's muted_accounts_by_id_view.
CREATE OR REPLACE FUNCTION lite_social.muted_by(_observer TEXT)
RETURNS TEXT[]
LANGUAGE plpgsql
STABLE
AS $$
BEGIN
  RETURN ARRAY(
    SELECT m.muted FROM lite_social.mutes m WHERE m.observer = _observer
    UNION
    SELECT m.muted
    FROM lite_social.list_follows lf
    JOIN lite_social.mutes m ON m.observer = lf.source
    WHERE lf.observer = _observer AND lf.kind = 'muted'
    UNION
    SELECT 'did:hive:' || ha.name
    FROM lite_social.list_follows lf
    JOIN hivemind_app.hive_accounts src ON src.name = substr(lf.source, length('did:hive:') + 1)
    JOIN hivemind_app.muted hm ON hm.follower = src.id
    JOIN hivemind_app.hive_accounts ha ON ha.id = hm.following
    WHERE lf.observer = _observer AND lf.kind = 'muted' AND lf.source LIKE 'did:hive:%');
END
$$;

-- A post the lite community moderation hides (MUTED_LITE_COMMUNITY = 16). Pure.
CREATE OR REPLACE FUNCTION lite_social.mark_hidden(_post JSONB)
RETURNS JSONB
LANGUAGE sql
IMMUTABLE
AS $$
  SELECT jsonb_set(_post, '{stats}', COALESCE(_post->'stats', '{}'::JSONB)
    || jsonb_build_object('gray', TRUE, 'hide', TRUE, 'muted_reasons',
         COALESCE((SELECT jsonb_agg(r.reason ORDER BY r.ord)
                   FROM jsonb_array_elements(_post->'stats'->'muted_reasons') WITH ORDINALITY AS r(reason, ord)
                   WHERE r.reason <> '16'::JSONB), '[]'::JSONB) || '[16]'::JSONB))
$$;

-- The visibility rule of the header over a rendered `lite.*` result: a list (JSONB array of
-- posts), one post object, or get_discussion's "author/permlink" -> post map (a dropped
-- post's key also leaves the `replies` that name it). _observer counts only as a DID.
-- No table is read unless the observer is a DID or a lite author's post is in a community.
CREATE OR REPLACE FUNCTION lite_social.visibility(_result JSONB, _observer TEXT)
RETURNS JSONB
LANGUAGE plpgsql
STABLE
AS $$
DECLARE
  __kind   TEXT;
  __posts  JSONB;
  __muted  TEXT[] := '{}';
  __marked JSONB := '{}';
  __gone   TEXT[];
BEGIN
  __kind := CASE
              WHEN jsonb_typeof(_result) = 'array' THEN 'list'
              WHEN jsonb_typeof(_result) = 'object' AND _result ? 'permlink' THEN 'post'
              WHEN jsonb_typeof(_result) = 'object' THEN 'discussion'
            END;
  IF __kind IS NULL THEN
    RETURN _result;
  END IF;
  __posts := CASE __kind
               WHEN 'list' THEN _result
               WHEN 'post' THEN jsonb_build_array(_result)
               ELSE (SELECT COALESCE(jsonb_agg(d.value), '[]'::JSONB) FROM jsonb_each(_result) AS d)
             END;

  IF _observer LIKE 'did:%' THEN
    __muted := lite_social.muted_by(_observer);
  END IF;
  IF jsonb_path_exists(__posts, '$[*] ? (@.author starts with "did:lite:" && @.community.type() == "string")') THEN
    SELECT COALESCE(jsonb_object_agg(c.key, TRUE), '{}'::JSONB) INTO __marked
    FROM (
      SELECT DISTINCT (x.post->>'community') || '/' || (x.post->>'author') || '/' || (x.post->>'permlink') AS key,
                      x.post->>'community' AS community, x.post->>'author' AS did, x.post->>'permlink' AS permlink
      FROM jsonb_array_elements(__posts) AS x(post)
      WHERE x.post->>'author' LIKE 'did:lite:%' AND jsonb_typeof(x.post->'community') = 'string'
    ) c
    WHERE EXISTS (SELECT 1 FROM lite_social.community_roles cr
                  WHERE cr.community = c.community AND cr.did = c.did AND cr.role_id = -2)
       OR EXISTS (SELECT 1
                  FROM lite_social.muted_posts mp
                  JOIN lite_posts.attested_posts ap ON ap.l1_author = mp.author AND ap.permlink = mp.permlink
                  WHERE mp.community = c.community AND mp.permlink = c.permlink
                    AND ap.lite_author = substr(c.did, length('did:lite:') + 1) AND ap.is_current);
  END IF;
  IF cardinality(__muted) = 0 AND __marked = '{}'::JSONB THEN
    RETURN _result;
  END IF;

  IF __kind = 'post' THEN
    IF lite_social.as_did(_result->>'author') = ANY (__muted) THEN
      _result := jsonb_set(_result, '{stats}', COALESCE(_result->'stats', '{}'::JSONB) || '{"gray": true}'::JSONB);
    END IF;
    IF __marked ? ((_result->>'community') || '/' || (_result->>'author') || '/' || (_result->>'permlink')) THEN
      _result := lite_social.mark_hidden(_result);
    END IF;
    RETURN _result;
  END IF;

  IF __kind = 'list' THEN
    RETURN (SELECT COALESCE(jsonb_agg(
                     CASE WHEN __marked ? ((x.post->>'community') || '/' || (x.post->>'author') || '/' || (x.post->>'permlink'))
                          THEN lite_social.mark_hidden(x.post) ELSE x.post END
                     ORDER BY x.ord), '[]'::JSONB)
            FROM jsonb_array_elements(_result) WITH ORDINALITY AS x(post, ord)
            WHERE NOT lite_social.as_did(x.post->>'author') = ANY (__muted));
  END IF;

  __gone := ARRAY(SELECT d.key FROM jsonb_each(_result) AS d
                  WHERE lite_social.as_did(d.value->>'author') = ANY (__muted));
  RETURN (SELECT COALESCE(jsonb_object_agg(d.key, d.post), '{}'::JSONB)
          FROM (
            SELECT e.key,
                   CASE WHEN __marked ? ((e.value->>'community') || '/' || (e.value->>'author') || '/' || (e.value->>'permlink'))
                        THEN lite_social.mark_hidden(e.pruned) ELSE e.pruned END AS post
            FROM (
              SELECT d0.key, d0.value,
                     CASE WHEN cardinality(__gone) > 0 AND jsonb_typeof(d0.value->'replies') = 'array'
                          THEN jsonb_set(d0.value, '{replies}', COALESCE(
                                 (SELECT jsonb_agg(r.ref ORDER BY r.ord)
                                  FROM jsonb_array_elements(d0.value->'replies') WITH ORDINALITY AS r(ref, ord)
                                  WHERE NOT (r.ref #>> '{}') = ANY (__gone)), '[]'::JSONB))
                          ELSE d0.value END AS pruned
              FROM jsonb_each(_result) AS d0
              WHERE NOT d0.key = ANY (__gone)
            ) e
          ) d);
END
$$;

-- What a post lite_social renders itself is fetched with besides author and permlink, for
-- hivemind's _votes_mode: nothing for 0; for 1 (the _v2 forms) top_votes from _p, validated
-- 0..10 as hivemind does, and _observer when it is an L1 account hivemind knows (a DID
-- cannot have voted, so its observer_vote stays null).
CREATE OR REPLACE FUNCTION lite_social.vote_args(_p JSONB, _votes_mode SMALLINT, _observer TEXT)
RETURNS JSONB
LANGUAGE plpgsql
STABLE
AS $$
BEGIN
  IF _votes_mode = 0 THEN
    RETURN '{}'::JSONB;
  END IF;
  RETURN jsonb_build_object('top_votes', hivemind_postgrest_utilities.valid_number(
           hivemind_postgrest_utilities.parse_integer_argument_from_json(_p, 'top_votes', False), 0, 0, 10, 'top_votes'))
    || CASE WHEN _observer NOT LIKE 'did:%' AND COALESCE(hivemind_postgrest_utilities.find_account_id(_observer, False), 0) <> 0
            THEN jsonb_build_object('observer', _observer) ELSE '{}'::JSONB END;
END
$$;

-- hivemind's post objects for _refs (a JSONB array of {"author", "permlink", "by"} in
-- output order: hivemind's names of an L1 post or of an attested post's gate), the body
-- cut to _truncate characters when positive, rendered native by lite_posts. "by" lists the
-- identities that put the post in the list; those other than the rendered author become
-- reblogged_by (sorted, L1 accounts by name as hivemind names them; omitted when none).
-- Each post is fetched in _votes_mode with the arguments _votes (lite_social.vote_args).
CREATE OR REPLACE FUNCTION lite_social.render_refs(_refs JSONB, _truncate INT, _votes_mode SMALLINT, _votes JSONB)
RETURNS JSONB
LANGUAGE plpgsql
STABLE
AS $$
DECLARE
  __posts JSONB;
BEGIN
  IF jsonb_typeof(_refs) IS DISTINCT FROM 'array' OR jsonb_array_length(_refs) = 0 THEN
    RETURN '[]'::JSONB;
  END IF;
  SELECT jsonb_agg(CASE WHEN _truncate > 0 THEN jsonb_set(r.post, '{body}', to_jsonb(left(r.post->>'body', _truncate)))
                        ELSE r.post END
                   ORDER BY r.ord)
  INTO __posts
  FROM (
    SELECT x.ord, hivemind_endpoints.bridge_api_get_post(
                    jsonb_build_object('author', x.ref->>'author', 'permlink', x.ref->>'permlink') || _votes,
                    _votes_mode) AS post
    FROM jsonb_array_elements(_refs) WITH ORDINALITY AS x(ref, ord)
  ) r;
  __posts := lite_posts.render_posts(__posts, True);
  RETURN (SELECT jsonb_agg(CASE WHEN b.names IS NULL THEN p.post
                                ELSE p.post || jsonb_build_object('reblogged_by', b.names) END
                           ORDER BY p.ord)
          FROM jsonb_array_elements(__posts) WITH ORDINALITY AS p(post, ord)
          JOIN jsonb_array_elements(_refs) WITH ORDINALITY AS x(ref, ord) ON x.ord = p.ord
          CROSS JOIN LATERAL (
            SELECT jsonb_agg(n.name ORDER BY n.name COLLATE "C") AS names
            FROM (SELECT DISTINCT regexp_replace(i.identity, '^did:hive:', '') AS name
                  FROM jsonb_array_elements_text(COALESCE(x.ref->'by', '[]'::JSONB)) AS i(identity)) n
            WHERE n.name <> p.post->>'author'
          ) b);
END
$$;

-- lite.get_account_posts' arguments for account = did:lite:<name> (named parameters), as
-- lite_posts.lite_account_posts validates them: start_author may be a DID (translated to
-- the gate), include_own and community are refused, an unregistered lite name gets
-- hivemind's unknown-account error, top_votes is taken in _votes_mode 1 only. post_id is
-- the cursor's hivemind post id (0: none); votes the vote_args of the call's observer.
CREATE OR REPLACE FUNCTION lite_social.lite_page_args(_params JSONB, _votes_mode SMALLINT,
  OUT lim INT, OUT truncate_body INT, OUT post_id INT, OUT votes JSONB)
LANGUAGE plpgsql
STABLE
AS $$
DECLARE
  __max INT := hivemind_postgrest_utilities.get_max_posts_per_call_limit();
  __p   JSONB := hivemind_postgrest_utilities.validate_json_arguments(lite_posts.translate_params(_params - 'account'), (CASE WHEN _votes_mode = 0
    THEN '{"sort": "string", "account": "string", "start_author": "string", "start_permlink": "string", "limit": "number", "observer": "string", "truncate_body": "number", "include_own": "boolean", "community": "string"}'
    ELSE '{"sort": "string", "account": "string", "start_author": "string", "start_permlink": "string", "limit": "number", "observer": "string", "top_votes": "number", "truncate_body": "number", "include_own": "boolean", "community": "string"}'
    END)::JSON,
    1, '{"start_permlink": "permlink must be string"}'::JSONB);
BEGIN
  IF __p->>'include_own' IS NOT NULL THEN
    RAISE EXCEPTION '%', hivemind_postgrest_utilities.raise_unexpected_keyword_exception('include_own');
  ELSIF __p->>'community' IS NOT NULL THEN
    RAISE EXCEPTION '%', hivemind_postgrest_utilities.raise_unexpected_keyword_exception('community');
  END IF;
  PERFORM lite_social.check_lite_account(_params->>'account');
  lim := hivemind_postgrest_utilities.valid_number(
    hivemind_postgrest_utilities.parse_integer_argument_from_json(__p, 'limit', False), least(20, __max), 1, __max, 'limit');
  truncate_body := hivemind_postgrest_utilities.valid_number(
    hivemind_postgrest_utilities.parse_integer_argument_from_json(__p, 'truncate_body', False), 0, 0, NULL, 'truncate_body');
  votes := lite_social.vote_args(__p, _votes_mode, __p->>'observer');
  post_id := hivemind_postgrest_utilities.find_comment_id(
    COALESCE(__p->>'start_author', ''), COALESCE(__p->>'start_permlink', ''), True);
END
$$;

-- lite.get_account_posts sort=blog for a DID: the author's current attested root posts
-- (at their attestation block) and its reblogs (at the reblog's block), newest by block
-- first (then post id); a post both is listed once, as the author's own. The cursor pages
-- strictly below its entry; a cursor not in the blog yields nothing, as in hivemind.
CREATE OR REPLACE FUNCTION lite_social.lite_blog(_params JSONB, _votes_mode SMALLINT)
RETURNS JSONB
LANGUAGE plpgsql
STABLE
AS $$
DECLARE
  __did  TEXT := _params->>'account';
  __name TEXT := substr(_params->>'account', length('did:lite:') + 1);
  __a    RECORD;
  __refs JSONB;
BEGIN
  SELECT * INTO __a FROM lite_social.lite_page_args(_params, _votes_mode);
  WITH entries AS MATERIALIZED (
    SELECT DISTINCT ON (e.post_id) e.post_id, e.block_num, e.author, e.permlink, e.reblog
    FROM (
      SELECT hp.id AS post_id, ap.attested_block AS block_num, ap.l1_author AS author, ap.permlink, FALSE AS reblog
      FROM lite_posts.attested_posts ap
      JOIN hivemind_app.hive_accounts_view ha ON ha.name = ap.l1_author
      JOIN hivemind_app.hive_permlink_data hpd ON hpd.permlink = ap.permlink
      JOIN hivemind_app.live_posts_view hp ON hp.author_id = ha.id AND hp.permlink_id = hpd.id
      WHERE ap.lite_author = __name AND ap.is_current
      UNION ALL
      SELECT hp.id, r.block_num, r.author, r.permlink, TRUE
      FROM lite_social.reblogs r
      JOIN hivemind_app.hive_accounts_view ha ON ha.name = r.author
      JOIN hivemind_app.hive_permlink_data hpd ON hpd.permlink = r.permlink
      JOIN hivemind_app.live_posts_view hp ON hp.author_id = ha.id AND hp.permlink_id = hpd.id
      WHERE r.did = __did
    ) e
    ORDER BY e.post_id, e.reblog
  )
  SELECT jsonb_agg(jsonb_build_object('author', pg.author, 'permlink', pg.permlink,
                                      'by', CASE WHEN pg.reblog THEN jsonb_build_array(__did) ELSE '[]'::JSONB END)
                   ORDER BY pg.block_num DESC, pg.post_id DESC)
  INTO __refs
  FROM (
    SELECT * FROM entries e
    WHERE __a.post_id = 0
       OR (e.block_num, e.post_id) < ((SELECT c.block_num FROM entries c WHERE c.post_id = __a.post_id), __a.post_id)
    ORDER BY e.block_num DESC, e.post_id DESC
    LIMIT __a.lim
  ) pg;
  RETURN lite_social.render_refs(__refs, __a.truncate_body, _votes_mode, __a.votes);
END
$$;

-- lite.get_account_posts sort=feed for a DID. hivemind's feed query with lite_social's
-- follows in place of hivemind's: hive_feed_cache rows of the L1 accounts the DID follows,
-- the current attested root posts of the lite accounts it follows (at their attestation
-- block) and the reblogs of every identity it follows, within the one-month window; one
-- entry per post at its earliest block, newest first (then post id), the cursor paging
-- strictly below its entry. The DID is the observer: identities it mutes contribute no
-- entry (hivemind drops a muted feed account the same way), and it has no observer_vote.
CREATE OR REPLACE FUNCTION lite_social.lite_feed(_params JSONB, _votes_mode SMALLINT)
RETURNS JSONB
LANGUAGE plpgsql
STABLE
AS $$
DECLARE
  __did    TEXT := _params->>'account';
  __a      RECORD;
  __cutoff INT;
  __muted  TEXT[];
  __refs   JSONB;
BEGIN
  SELECT * INTO __a FROM lite_social.lite_page_args(_params, _votes_mode);
  __cutoff := hivemind_app.block_before_head('1 month');
  __muted := lite_social.muted_by(__did);
  WITH followed AS (
    SELECT f.following AS did FROM lite_social.follows f
    WHERE f.follower = __did AND NOT f.following = ANY (__muted)
  ), entries AS (
    SELECT hfc.post_id, hfc.block_num, fl.did AS source
    FROM followed fl
    JOIN hivemind_app.hive_accounts ha ON ha.name = substr(fl.did, length('did:hive:') + 1)
    JOIN hivemind_app.hive_feed_cache hfc ON hfc.account_id = ha.id
    WHERE fl.did LIKE 'did:hive:%' AND hfc.block_num > __cutoff
    UNION ALL
    SELECT hp.id, ap.attested_block, fl.did
    FROM followed fl
    JOIN lite_posts.attested_posts ap ON ap.lite_author = substr(fl.did, length('did:lite:') + 1)
    JOIN hivemind_app.hive_accounts_view ha ON ha.name = ap.l1_author
    JOIN hivemind_app.hive_permlink_data hpd ON hpd.permlink = ap.permlink
    JOIN hivemind_app.live_posts_view hp ON hp.author_id = ha.id AND hp.permlink_id = hpd.id
    WHERE fl.did LIKE 'did:lite:%' AND ap.is_current AND ap.attested_block > __cutoff
    UNION ALL
    SELECT hp.id, r.block_num, fl.did
    FROM followed fl
    JOIN lite_social.reblogs r ON r.did = fl.did
    JOIN hivemind_app.hive_accounts_view ha ON ha.name = r.author
    JOIN hivemind_app.hive_permlink_data hpd ON hpd.permlink = r.permlink
    JOIN hivemind_app.live_posts_view hp ON hp.author_id = ha.id AND hp.permlink_id = hpd.id
    WHERE r.block_num > __cutoff
  ), feed AS MATERIALIZED (
    SELECT e.post_id, min(e.block_num) AS block_num, jsonb_agg(DISTINCT e.source) AS sources
    FROM entries e
    GROUP BY e.post_id
  )
  SELECT jsonb_agg(jsonb_build_object('author', ha.name, 'permlink', hpd.permlink, 'by', pg.sources)
                   ORDER BY pg.block_num DESC, pg.post_id DESC)
  INTO __refs
  FROM (
    SELECT * FROM feed f
    WHERE __a.post_id = 0
       OR (f.block_num, f.post_id) < ((SELECT c.block_num FROM feed c WHERE c.post_id = __a.post_id), __a.post_id)
    ORDER BY f.block_num DESC, f.post_id DESC
    LIMIT __a.lim
  ) pg
  JOIN hivemind_app.live_posts_view hp ON hp.id = pg.post_id
  JOIN hivemind_app.hive_accounts_view ha ON ha.id = hp.author_id
  JOIN hivemind_app.hive_permlink_data hpd ON hpd.id = hp.permlink_id;
  RETURN lite_social.render_refs(__refs, __a.truncate_body, _votes_mode, __a.votes - 'observer');
END
$$;

-- The current attested root posts, within the feed window, of the lite accounts _did
-- follows: (post id, block of the attestation, hivemind's author = the gate, permlink).
CREATE OR REPLACE FUNCTION lite_social.followed_lite_roots(_did TEXT, _cutoff INT)
RETURNS TABLE(post_id INT, block_num INT, author TEXT, permlink TEXT)
LANGUAGE plpgsql
STABLE
AS $$
BEGIN
  RETURN QUERY
  SELECT hp.id::INT, ap.attested_block, ap.l1_author, ap.permlink
  FROM lite_social.follows f
  JOIN lite_posts.attested_posts ap ON ap.lite_author = substr(f.following, length('did:lite:') + 1)
  JOIN hivemind_app.hive_accounts_view ha ON ha.name = ap.l1_author
  JOIN hivemind_app.hive_permlink_data hpd ON hpd.permlink = ap.permlink
  JOIN hivemind_app.live_posts_view hp ON hp.author_id = ha.id AND hp.permlink_id = hpd.id
  WHERE f.follower = _did AND f.following LIKE 'did:lite:%' AND ap.is_current AND ap.attested_block > _cutoff;
END
$$;

-- lite.get_account_posts sort=feed for an L1 account (named parameters): hivemind's feed,
-- merged with the current attested root posts of the lite accounts the account follows
-- through lite_social (did:hive:<name> follower rows), in the window, by block. A lite row
-- whose post is in the account's hivemind feed is hivemind's row. hivemind's rows are keyed
-- by their feed entry's earliest block, as hivemind orders them; a cursor naming a lite row
-- is handed to hivemind as the hivemind entry right above it (hivemind pages only from an
-- entry of its own feed).
CREATE OR REPLACE FUNCTION lite_social.l1_feed(_params JSONB, _votes_mode SMALLINT)
RETURNS JSONB
LANGUAGE plpgsql
STABLE
AS $$
DECLARE
  __max          INT := hivemind_postgrest_utilities.get_max_posts_per_call_limit();
  __p            JSONB;
  __account_id   INT;
  __did          TEXT;
  __include_own  BOOLEAN;
  __limit        INT;
  __truncate     INT;
  __votes        JSONB;
  __post_id      INT;
  __cutoff       INT;
  __hm_block     INT;
  __cursor_block INT;
  __anchor       INT;
  __raw          JSONB;
  __lite         JSONB;
BEGIN
  __p := hivemind_postgrest_utilities.validate_json_arguments(lite_posts.translate_params(_params), (CASE WHEN _votes_mode = 0
    THEN '{"sort": "string", "account": "string", "start_author": "string", "start_permlink": "string", "limit": "number", "observer": "string", "truncate_body": "number", "include_own": "boolean", "community": "string"}'
    ELSE '{"sort": "string", "account": "string", "start_author": "string", "start_permlink": "string", "limit": "number", "observer": "string", "top_votes": "number", "truncate_body": "number", "include_own": "boolean", "community": "string"}'
    END)::JSON,
    1, '{"start_permlink": "permlink must be string"}'::JSONB);
  __account_id := hivemind_postgrest_utilities.find_account_id(__p->>'account', True);
  __did := 'did:hive:' || (__p->>'account');
  __include_own := COALESCE((__p->>'include_own')::BOOLEAN, False);
  __limit := hivemind_postgrest_utilities.valid_number(
    hivemind_postgrest_utilities.parse_integer_argument_from_json(__p, 'limit', False), least(20, __max), 1, __max, 'limit');
  __truncate := hivemind_postgrest_utilities.valid_number(
    hivemind_postgrest_utilities.parse_integer_argument_from_json(__p, 'truncate_body', False), 0, 0, NULL, 'truncate_body');
  __votes := lite_social.vote_args(__p, _votes_mode, __p->>'observer');
  __post_id := hivemind_postgrest_utilities.find_comment_id(
    COALESCE(__p->>'start_author', ''), COALESCE(__p->>'start_permlink', ''), True);
  __cutoff := hivemind_app.block_before_head('1 month');

  IF __post_id <> 0 THEN
    SELECT min(hfc.block_num) INTO __hm_block
    FROM hivemind_app.hive_feed_cache hfc
    JOIN (SELECT f.following FROM hivemind_app.follows f WHERE f.follower = __account_id
          UNION ALL
          SELECT __account_id WHERE __include_own) f ON hfc.account_id = f.following
    WHERE hfc.post_id = __post_id;
    __cursor_block := COALESCE(__hm_block,
      (SELECT min(lr.block_num) FROM lite_social.followed_lite_roots(__did, __cutoff) lr WHERE lr.post_id = __post_id));
    IF __cursor_block IS NULL THEN
      RETURN '[]'::JSONB;   -- not in this feed: hivemind returns nothing for such a cursor either
    END IF;
    IF __hm_block IS NULL THEN
      SELECT hfc.post_id INTO __anchor
      FROM hivemind_app.hive_feed_cache hfc
      JOIN (SELECT f.following FROM hivemind_app.follows f WHERE f.follower = __account_id
            UNION ALL
            SELECT __account_id WHERE __include_own) f ON hfc.account_id = f.following
      WHERE hfc.block_num > __cutoff
      GROUP BY hfc.post_id
      HAVING (min(hfc.block_num), hfc.post_id) > (__cursor_block, __post_id)
      ORDER BY min(hfc.block_num), hfc.post_id
      LIMIT 1;
      __p := __p - 'start_author' - 'start_permlink';
      IF __anchor IS NOT NULL THEN
        __p := __p || (SELECT jsonb_build_object('start_author', ha.name, 'start_permlink', hpd.permlink)
                       FROM hivemind_app.live_posts_comments_view hp
                       JOIN hivemind_app.hive_accounts_view ha ON ha.id = hp.author_id
                       JOIN hivemind_app.hive_permlink_data hpd ON hpd.id = hp.permlink_id
                       WHERE hp.id = __anchor);
      END IF;
    END IF;
  END IF;

  __raw := hivemind_endpoints.bridge_api_get_account_posts(__p, _votes_mode);
  SELECT jsonb_agg(jsonb_build_object('author', lr.author, 'permlink', lr.permlink, 'block', lr.block_num, 'id', lr.post_id)
                   ORDER BY lr.block_num DESC, lr.post_id DESC)
  INTO __lite
  FROM (
    SELECT lr.* FROM lite_social.followed_lite_roots(__did, __cutoff) lr
    WHERE (__post_id = 0 OR (lr.block_num, lr.post_id) < (__cursor_block, __post_id))
      AND NOT EXISTS (
        SELECT 1 FROM hivemind_app.hive_feed_cache hfc
        JOIN (SELECT f.following FROM hivemind_app.follows f WHERE f.follower = __account_id
              UNION ALL
              SELECT __account_id WHERE __include_own) f ON hfc.account_id = f.following
        WHERE hfc.post_id = lr.post_id AND hfc.block_num > __cutoff)
    ORDER BY lr.block_num DESC, lr.post_id DESC
    LIMIT __limit
  ) lr;
  IF __lite IS NULL THEN
    RETURN lite_posts.render_posts(__raw, True);
  END IF;

  RETURN (
    WITH hm AS (
      SELECT h.ord, h.post, k.id,
             (SELECT min(hfc.block_num)
              FROM hivemind_app.hive_feed_cache hfc
              JOIN (SELECT f.following FROM hivemind_app.follows f WHERE f.follower = __account_id
                    UNION ALL
                    SELECT __account_id WHERE __include_own) f ON hfc.account_id = f.following
              WHERE hfc.post_id = k.id) AS block_num
      FROM jsonb_array_elements(lite_posts.render_posts(__raw, True)) WITH ORDINALITY AS h(post, ord)
      JOIN jsonb_array_elements(__raw) WITH ORDINALITY AS r(post, ord) ON r.ord = h.ord
      CROSS JOIN LATERAL (SELECT hivemind_postgrest_utilities.find_comment_id(
                                   r.post->>'author', r.post->>'permlink', False) AS id) k
    ), lt AS (
      SELECT l.post, (x.ref->>'block')::INT AS block_num, (x.ref->>'id')::INT AS id
      FROM jsonb_array_elements(lite_social.render_refs(__lite, __truncate, _votes_mode, __votes)) WITH ORDINALITY AS l(post, ord)
      JOIN jsonb_array_elements(__lite) WITH ORDINALITY AS x(ref, ord) ON x.ord = l.ord
    ), merged AS (
      SELECT hm.post, hm.block_num, hm.id FROM hm
      UNION ALL
      SELECT lt.post, lt.block_num, lt.id FROM lt
      ORDER BY 2 DESC NULLS LAST, 3 DESC
      LIMIT __limit
    )
    SELECT jsonb_agg(m.post ORDER BY m.block_num DESC NULLS LAST, m.id DESC) FROM merged m);
END
$$;

-- lite.get_ranked_posts tag=my for a DID observer: hivemind's observer-communities
-- selection with the DID's lite_social subscriptions as the community set: live root posts
-- of those communities, ranked by the sort's hivemind column (created: post id; trending:
-- sc_trend; hot: sc_hot; payout: payout + pending_payout of posts not paid out), the cursor
-- post's rank paging strictly below, muted_reasons_filter applied, grayed authors left out
-- but for current attested posts (lite_posts puts those back in `created` the same way).
CREATE OR REPLACE FUNCTION lite_social.my_ranked_posts(_params JSONB, _did TEXT, _votes_mode SMALLINT)
RETURNS JSONB
LANGUAGE plpgsql
STABLE
AS $$
DECLARE
  __max      INT := hivemind_postgrest_utilities.get_max_posts_per_call_limit();
  __p        JSONB;
  __sort     TEXT;
  __key      TEXT;
  __limit    INT;
  __truncate INT;
  __votes    JSONB;
  __post_id  INT;
  __mask     INT;
  __refs     JSONB;
BEGIN
  __p := hivemind_postgrest_utilities.validate_json_arguments(lite_posts.translate_params(_params), (CASE WHEN _votes_mode = 0
    THEN '{"sort": "string", "start_author": "string", "start_permlink": "string", "limit": "number", "tag": "string", "observer": "string", "muted_reasons_filter": "array", "truncate_body": "number"}'
    ELSE '{"sort": "string", "start_author": "string", "start_permlink": "string", "limit": "number", "tag": "string", "observer": "string", "muted_reasons_filter": "array", "top_votes": "number", "truncate_body": "number"}'
    END)::JSON,
    1, '{"start_permlink": "permlink must be string"}'::JSONB);
  __sort := __p->>'sort';
  __key := CASE __sort
             WHEN 'created' THEN 'hp.id'
             WHEN 'trending' THEN 'hp.sc_trend'
             WHEN 'hot' THEN 'hp.sc_hot'
             WHEN 'payout' THEN '(hp.payout + hp.pending_payout)'
           END;
  IF __key IS NULL THEN
    RAISE EXCEPTION '%', hivemind_postgrest_utilities.raise_parameter_validation_exception(
      'Unsupported sort for a lite observer''s communities, valid sorts: trending, hot, created, payout');
  END IF;
  PERFORM lite_social.check_lite_account(_did);
  __limit := hivemind_postgrest_utilities.valid_number(
    hivemind_postgrest_utilities.parse_integer_argument_from_json(__p, 'limit', False), least(20, __max), 1, __max, 'limit');
  __truncate := hivemind_postgrest_utilities.valid_number(
    hivemind_postgrest_utilities.parse_integer_argument_from_json(__p, 'truncate_body', False), 0, 0, NULL, 'truncate_body');
  __votes := lite_social.vote_args(__p, _votes_mode, NULL);
  __post_id := hivemind_postgrest_utilities.find_comment_id(
    COALESCE(__p->>'start_author', ''), COALESCE(__p->>'start_permlink', ''), True);
  IF jsonb_typeof(__p->'muted_reasons_filter') = 'array' THEN
    __mask := (SELECT bit_or(1 << r::INT) FROM jsonb_array_elements_text(__p->'muted_reasons_filter') AS r);
  END IF;

  -- the rank column is the sort's, so each community's top is an index walk in hivemind
  EXECUTE format($q$
    SELECT jsonb_agg(jsonb_build_object('author', x.author, 'permlink', x.permlink) ORDER BY x.key DESC, x.id DESC)
    FROM (
      SELECT p.*
      FROM (SELECT hc.id AS community_id
            FROM lite_social.subscriptions s
            JOIN hivemind_app.hive_communities hc ON hc.name = s.community
            WHERE s.did = $1) cm
      CROSS JOIN LATERAL (
        SELECT hp.id, %1$s AS key, ha.name AS author, hpd.permlink
        FROM hivemind_app.live_posts_view hp
        JOIN hivemind_app.hive_accounts_view ha ON ha.id = hp.author_id
        JOIN hivemind_app.hive_permlink_data hpd ON hpd.id = hp.permlink_id
        WHERE hp.community_id = cm.community_id
          AND %2$s
          AND ($2 = 0 OR (%1$s, hp.id) < ((SELECT %1$s FROM hivemind_app.live_posts_view hp WHERE hp.id = $2), $2))
          AND (hp.muted_reasons & $3) = 0
          AND (NOT ha.is_grayed OR EXISTS (
                SELECT 1 FROM lite_posts.attested_posts ap
                WHERE ap.l1_author = ha.name AND ap.permlink = hpd.permlink AND ap.is_current))
        ORDER BY %1$s DESC, hp.id DESC
        LIMIT $4
      ) p
      ORDER BY p.key DESC, p.id DESC
      LIMIT $4
    ) x $q$, __key, CASE WHEN __sort = 'payout' THEN 'NOT hp.is_paidout' ELSE 'TRUE' END)
  INTO __refs
  USING _did, __post_id, COALESCE(__mask, 0), __limit;
  RETURN lite_social.render_refs(__refs, __truncate, _votes_mode, __votes);
END
$$;

-- lite.get_discussion / get_post / get_ranked_posts / get_account_posts. The social
-- listings (a DID's blog and feed, an L1 account's feed, tag=my for a DID observer) are
-- served here, the rest by lite_posts' own native path (which serves a DID observer as no
-- observer); every result then goes through lite_social.visibility with the observer.
-- _method is the non-_v2 name; _votes_mode is hivemind's: 0 for it, 1 for its _v2 form.
CREATE OR REPLACE FUNCTION lite_social.serve_posts(_method TEXT, _params JSONB, _votes_mode SMALLINT)
RETURNS JSONB
LANGUAGE plpgsql
STABLE
AS $$
DECLARE
  __observer TEXT;
BEGIN
  IF jsonb_typeof(_params) = 'object' AND NOT _params ? 'used_call_keyword' THEN
    __observer := _params->>'observer';
    IF _method = 'get_account_posts' AND _params->>'account' LIKE 'did:lite:%' THEN
      IF _params->>'sort' = 'blog' THEN
        RETURN lite_social.visibility(lite_social.lite_blog(_params, _votes_mode), __observer);
      ELSIF _params->>'sort' = 'feed' THEN
        RETURN lite_social.visibility(lite_social.lite_feed(_params, _votes_mode), _params->>'account');
      END IF;
    ELSIF _method = 'get_account_posts' AND _params->>'sort' = 'feed' AND _params->>'account' NOT LIKE 'did:%' THEN
      RETURN lite_social.visibility(lite_social.l1_feed(_params, _votes_mode), __observer);
    ELSIF _method = 'get_ranked_posts' AND _params->>'tag' = 'my' AND __observer LIKE 'did:lite:%' THEN
      RETURN lite_social.visibility(lite_social.my_ranked_posts(_params, __observer, _votes_mode), __observer);
    END IF;
  END IF;
  RETURN lite_social.visibility(lite_posts.serve_bridge(_method, _params, True, _votes_mode), __observer);
END
$$;

-- hivemind's follow list of _type that its stock call does not serve (blacklisted,
-- follow_blacklist, follow_muted), from hivemind's tables: the accounts on the other side
-- of _account_id's edges, by name after _start.
CREATE OR REPLACE FUNCTION lite_social.hivemind_edges(_account_id INT, _type TEXT, _followers BOOLEAN, _start TEXT, _limit INT)
RETURNS TABLE(name TEXT)
LANGUAGE plpgsql
STABLE
AS $$
DECLARE
  __table TEXT := CASE _type WHEN 'blacklisted' THEN 'blacklisted'
                             WHEN 'follow_blacklist' THEN 'follow_blacklisted'
                             WHEN 'follow_muted' THEN 'follow_muted' END;
BEGIN
  RETURN QUERY EXECUTE format(
    'SELECT ha.name::TEXT FROM hivemind_app.%I e JOIN hivemind_app.hive_accounts ha ON ha.id = e.%I'
    ' WHERE e.%I = $1 AND ha.name > $2 ORDER BY ha.name LIMIT $3',
    __table, CASE WHEN _followers THEN 'follower' ELSE 'following' END,
    CASE WHEN _followers THEN 'following' ELSE 'follower' END)
  USING _account_id, _start, _limit;
END
$$;

-- lite.get_followers / lite.get_following (account, start, type, limit): hivemind's
-- {"follower", "following", "what": [type]} rows ordered by the other side's name, `start`
-- exclusive, type blog (default), ignore (mutes), blacklisted, follow_blacklist or
-- follow_muted, limit 1..1000 (default 1000). A DID's lists come from lite_social alone,
-- every name a DID; an L1 account's are hivemind's (its stock call for blog / ignore, its
-- tables for the other types) merged with the lite_social edges toward / from
-- did:hive:<account>. hivemind takes no DID as `start`: it is given the greatest account
-- name below it instead, which yields the same rows.
CREATE OR REPLACE FUNCTION lite_social.follow_list(_params JSONB, _followers BOOLEAN)
RETURNS JSONB
LANGUAGE plpgsql
STABLE
AS $$
DECLARE
  __p       JSONB := lite_social.named_params(_params,
                       '{"account": "string", "start": "string", "type": "string", "limit": "number"}', ARRAY['account', 'start']);
  __account TEXT := __p->>'account';
  __type    TEXT := COALESCE(__p->>'type', 'blog');
  __start   TEXT := COALESCE(__p->>'start', '');
  __other   TEXT := CASE WHEN _followers THEN 'follower' ELSE 'following' END;
  __limit   INT;
  __did     TEXT;
  __before  TEXT;
  __stock   JSONB := '[]';
  __lite    JSONB;
BEGIN
  IF __type NOT IN ('blog', 'ignore', 'blacklisted', 'follow_blacklist', 'follow_muted') THEN
    RAISE EXCEPTION '%', hivemind_postgrest_utilities.raise_parameter_validation_exception(
      'Unsupported follow type, valid types: blog, ignore, blacklisted, follow_blacklist, follow_muted');
  END IF;
  __limit := hivemind_postgrest_utilities.valid_number(
    hivemind_postgrest_utilities.parse_integer_argument_from_json(__p, 'limit', False), 1000, 1, 1000, 'limit');

  IF __account LIKE 'did:lite:%' THEN
    PERFORM lite_social.check_lite_account(__account);
    __did := __account;
  ELSE
    __did := lite_social.as_did(__account);
    IF __type IN ('blog', 'ignore') THEN
      __before := CASE WHEN __start LIKE 'did:%'
                       THEN (SELECT max(ha.name) FROM hivemind_app.hive_accounts ha WHERE ha.name < __start)
                       ELSE NULLIF(__start, '') END;
      __p := (__p - 'start') || CASE WHEN __before IS NULL THEN '{}'::JSONB ELSE jsonb_build_object('start', __before) END;
      __stock := CASE WHEN _followers THEN hivemind_endpoints.condenser_api_get_followers(__p, False)
                      ELSE hivemind_endpoints.condenser_api_get_following(__p, False) END;
    ELSE
      SELECT COALESCE(jsonb_agg(jsonb_build_object(__other, e.name,
                                  CASE WHEN _followers THEN 'following' ELSE 'follower' END, __account,
                                  'what', jsonb_build_array(__type)) ORDER BY e.name COLLATE "C"), '[]'::JSONB)
      INTO __stock
      FROM lite_social.hivemind_edges(hivemind_postgrest_utilities.find_account_id(__account, True),
                                      __type, _followers, __start, __limit) e;
    END IF;
  END IF;

  -- one query per direction, so each is an index scan on its side of the edge
  IF _followers THEN
    SELECT COALESCE(jsonb_agg(e.actor), '[]'::JSONB) INTO __lite
    FROM (SELECT e.actor FROM lite_social.social_edges e
          WHERE e.kind = __type AND e.target = __did AND e.actor COLLATE "C" > __start
          ORDER BY e.actor COLLATE "C" LIMIT __limit) e;
  ELSE
    SELECT COALESCE(jsonb_agg(e.target), '[]'::JSONB) INTO __lite
    FROM (SELECT e.target FROM lite_social.social_edges e
          WHERE e.kind = __type AND e.actor = __did AND e.target COLLATE "C" > __start
          ORDER BY e.target COLLATE "C" LIMIT __limit) e;
  END IF;

  RETURN (
    SELECT COALESCE(jsonb_agg(m.item ORDER BY m.name COLLATE "C"), '[]'::JSONB)
    FROM (
      SELECT u.name, u.item
      FROM (
        SELECT s.item->>__other AS name, s.item FROM jsonb_array_elements(__stock) AS s(item)
        UNION ALL
        SELECT l.name, jsonb_build_object(__other, l.name,
                                          CASE WHEN _followers THEN 'following' ELSE 'follower' END, __account,
                                          'what', jsonb_build_array(__type))
        FROM jsonb_array_elements_text(__lite) AS l(name)
      ) u
      ORDER BY u.name COLLATE "C"
      LIMIT __limit
    ) m);
END
$$;

-- lite.get_follow_count (account): {"account", "following_count", "follower_count"}; a
-- DID's from lite_social's follows, an L1 account's hivemind's plus its lite_social follows.
CREATE OR REPLACE FUNCTION lite_social.follow_count(_params JSONB)
RETURNS JSONB
LANGUAGE plpgsql
STABLE
AS $$
DECLARE
  __p     JSONB := lite_social.named_params(_params, '{"account": "string"}', ARRAY['account']);
  __count JSONB;
  __did   TEXT;
BEGIN
  IF __p->>'account' LIKE 'did:lite:%' THEN
    PERFORM lite_social.check_lite_account(__p->>'account');
    __did := __p->>'account';
    __count := jsonb_build_object('account', __did, 'following_count', 0, 'follower_count', 0);
  ELSE
    __count := hivemind_endpoints.condenser_api_get_follow_count(__p);
    __did := lite_social.as_did(__count->>'account');
  END IF;
  RETURN __count || jsonb_build_object(
    'following_count', (__count->>'following_count')::INT + (SELECT count(*) FROM lite_social.follows f WHERE f.follower = __did),
    'follower_count',  (__count->>'follower_count')::INT + (SELECT count(*) FROM lite_social.follows f WHERE f.following = __did));
END
$$;

-- lite.list_subscribers (community, last, limit): hivemind's [name, role, title, created]
-- rows by name, merged with the community's lite_social subscriptions ([did, lite role
-- from community_roles or guest, null, subscription block time]). A DID `last` is given to
-- hivemind as the greatest hivemind subscriber name below it.
CREATE OR REPLACE FUNCTION lite_social.list_subscribers(_params JSONB)
RETURNS JSONB
LANGUAGE plpgsql
STABLE
AS $$
DECLARE
  __p         JSONB := lite_social.named_params(_params,
                         '{"community": "string", "last": "string", "limit": "number"}', ARRAY['last']);
  __community TEXT := __p->>'community';
  __last      TEXT := NULLIF(__p->>'last', '');
  __limit     INT;
  __before    TEXT := __last;
  __stock     JSONB;
BEGIN
  __limit := hivemind_postgrest_utilities.valid_number(
    hivemind_postgrest_utilities.parse_integer_argument_from_json(__p, 'limit', False), 100, 1, 100, 'limit');
  IF __last LIKE 'did:%' THEN
    SELECT max(ha.name) INTO __before
    FROM hivemind_app.hive_subscriptions hs
    JOIN hivemind_app.hive_communities hc ON hc.id = hs.community_id
    JOIN hivemind_app.hive_accounts ha ON ha.id = hs.account_id
    WHERE hc.name = __community AND ha.name < __last;
  END IF;
  __stock := hivemind_endpoints.bridge_api_list_subscribers(
    (__p - 'last') || CASE WHEN __before IS NULL THEN '{}'::JSONB ELSE jsonb_build_object('last', __before) END);

  RETURN (
    SELECT COALESCE(jsonb_agg(m.item ORDER BY m.name COLLATE "C"), '[]'::JSONB)
    FROM (
      SELECT u.name, u.item
      FROM (
        SELECT s.item->>0 AS name, s.item FROM jsonb_array_elements(__stock) AS s(item)
        UNION ALL
        SELECT pg.did, jsonb_build_array(
                 pg.did,
                 hivemind_postgrest_utilities.get_role_name(COALESCE(
                   (SELECT cr.role_id FROM lite_social.community_roles cr WHERE cr.community = __community AND cr.did = pg.did), 0)),
                 NULL,
                 (SELECT to_char(st.created_at, 'YYYY-MM-DD"T"HH24:MI:SS') FROM lite_social.subscription_times st
                  WHERE st.did = pg.did AND st.community = __community))
        FROM (
          SELECT s.did FROM lite_social.subscriptions s
          WHERE s.community = __community AND (__last IS NULL OR s.did COLLATE "C" > __last)
          ORDER BY s.did COLLATE "C"
          LIMIT __limit
        ) pg
      ) u
      ORDER BY u.name COLLATE "C"
      LIMIT __limit
    ) m);
END
$$;

-- lite.list_all_subscriptions (account): a DID's subscriptions as hivemind's
-- [community, title, role, role title] rows (role from community_roles, guest when none;
-- lite roles carry no title), by role then community rank; an L1 account is hivemind's.
CREATE OR REPLACE FUNCTION lite_social.list_all_subscriptions(_params JSONB)
RETURNS JSONB
LANGUAGE plpgsql
STABLE
AS $$
DECLARE
  __p JSONB := lite_social.named_params(_params, '{"account": "string"}', ARRAY['account']);
BEGIN
  IF __p->>'account' NOT LIKE 'did:lite:%' THEN
    RETURN hivemind_endpoints.bridge_api_list_all_subscriptions(__p);
  END IF;
  PERFORM lite_social.check_lite_account(__p->>'account');
  RETURN (
    SELECT COALESCE(jsonb_agg(jsonb_build_array(hc.name, hc.title,
                                hivemind_postgrest_utilities.get_role_name(COALESCE(cr.role_id, 0)), '')
                              ORDER BY COALESCE(cr.role_id, 0) DESC, hc.rank), '[]'::JSONB)
    FROM lite_social.subscriptions s
    JOIN hivemind_app.hive_communities hc ON hc.name = s.community
    LEFT JOIN lite_social.community_roles cr ON cr.community = s.community AND cr.did = s.did
    WHERE s.did = __p->>'account');
END
$$;

-- lite.get_community (name, observer): hivemind's community object; for a DID observer its
-- context (role, subscribed, title) comes from lite_social.
CREATE OR REPLACE FUNCTION lite_social.get_community(_params JSONB)
RETURNS JSONB
LANGUAGE plpgsql
STABLE
AS $$
DECLARE
  __p         JSONB := lite_social.named_params(_params, '{"name": "string", "observer": "string"}', ARRAY['observer']);
  __observer  TEXT := __p->>'observer';
  __community JSONB;
BEGIN
  IF __observer NOT LIKE 'did:%' OR __observer IS NULL THEN
    RETURN hivemind_endpoints.bridge_api_get_community(__p);
  END IF;
  PERFORM lite_social.check_lite_account(__observer);
  __community := hivemind_endpoints.bridge_api_get_community(__p - 'observer');
  RETURN __community || jsonb_build_object('context', jsonb_build_object(
    'role', hivemind_postgrest_utilities.get_role_name(COALESCE(
              (SELECT cr.role_id FROM lite_social.community_roles cr
               WHERE cr.community = __community->>'name' AND cr.did = __observer), 0)),
    'subscribed', EXISTS (SELECT 1 FROM lite_social.subscriptions s
                          WHERE s.did = __observer AND s.community = __community->>'name'),
    'title', ''));
END
$$;

-- lite.list_community_roles (community, last, limit): hivemind's [name, role, title] rows
-- (role descending, then name) merged with the community's lite_social roles ([did, role,
-- '']). A DID `last` must hold a lite role (else hivemind's 'invalid last'); hivemind is
-- given the hivemind role holder right above it instead.
CREATE OR REPLACE FUNCTION lite_social.list_community_roles(_params JSONB)
RETURNS JSONB
LANGUAGE plpgsql
STABLE
AS $$
DECLARE
  __role_ids  CONSTANT JSONB := '{"muted": -2, "guest": 0, "member": 2, "mod": 4, "admin": 6, "owner": 8}';
  __p         JSONB := lite_social.named_params(_params,
                         '{"community": "string", "last": "string", "limit": "number"}', ARRAY['last']);
  __community TEXT := __p->>'community';
  __last      TEXT := NULLIF(__p->>'last', '');
  __last_role INT;
  __limit     INT;
  __before    TEXT := __last;
  __stock     JSONB;
BEGIN
  __limit := hivemind_postgrest_utilities.valid_number(
    hivemind_postgrest_utilities.parse_integer_argument_from_json(__p, 'limit', False), 50, 1, 1000, 'limit');
  IF __last LIKE 'did:%' THEN
    SELECT cr.role_id INTO __last_role FROM lite_social.community_roles cr
    WHERE cr.community = __community AND cr.did = __last;
    IF __last_role IS NULL THEN
      RAISE EXCEPTION '%', hivemind_postgrest_utilities.raise_parameter_validation_exception('invalid last');
    END IF;
    SELECT ha.name INTO __before
    FROM hivemind_app.hive_roles hr
    JOIN hivemind_app.hive_communities hc ON hc.id = hr.community_id
    JOIN hivemind_app.hive_accounts ha ON ha.id = hr.account_id
    WHERE hc.name = __community AND hr.role_id <> 0
      AND (hr.role_id > __last_role OR (hr.role_id = __last_role AND ha.name < __last))
    ORDER BY hr.role_id, ha.name DESC
    LIMIT 1;
  END IF;
  __stock := hivemind_endpoints.bridge_api_list_community_roles(
    (__p - 'last') || CASE WHEN __before IS NULL THEN '{}'::JSONB ELSE jsonb_build_object('last', __before) END);
  IF __last IS NOT NULL AND __last_role IS NULL THEN
    -- hivemind accepted it, so it holds a hivemind role
    SELECT hr.role_id INTO __last_role
    FROM hivemind_app.hive_roles hr
    JOIN hivemind_app.hive_communities hc ON hc.id = hr.community_id
    JOIN hivemind_app.hive_accounts ha ON ha.id = hr.account_id
    WHERE hc.name = __community AND ha.name = __last;
  END IF;

  RETURN (
    SELECT COALESCE(jsonb_agg(m.item ORDER BY m.role_id DESC, m.name COLLATE "C"), '[]'::JSONB)
    FROM (
      SELECT u.name, u.role_id, u.item
      FROM (
        SELECT s.item->>0 AS name, (__role_ids->>(s.item->>1))::INT AS role_id, s.item
        FROM jsonb_array_elements(__stock) AS s(item)
        UNION ALL
        SELECT cr.did, cr.role_id,
               jsonb_build_array(cr.did, hivemind_postgrest_utilities.get_role_name(cr.role_id), '')
        FROM lite_social.community_roles cr
        WHERE cr.community = __community AND cr.role_id <> 0
          AND (__last_role IS NULL OR cr.role_id < __last_role
               OR (cr.role_id = __last_role AND cr.did COLLATE "C" > __last))
      ) u
      ORDER BY u.role_id DESC, u.name COLLATE "C"
      LIMIT __limit
    ) m);
END
$$;

-- lite.get_profile for account = did:lite:<name> (named parameters): lite_posts' profile
-- object, with metadata.profile the account's set_profile when it set one and the follow
-- stats from lite_social. NULL otherwise (lite_posts serves it).
CREATE OR REPLACE FUNCTION lite_social.get_profile(_params JSONB)
RETURNS JSONB
LANGUAGE plpgsql
STABLE
AS $$
DECLARE
  __did     TEXT;
  __profile JSONB;
  __custom  JSONB;
BEGIN
  IF jsonb_typeof(_params) IS DISTINCT FROM 'object' OR _params ? 'used_call_keyword'
     OR NOT COALESCE(_params->>'account' LIKE 'did:lite:%', False) THEN
    RETURN NULL;
  END IF;
  __did := _params->>'account';
  __profile := lite_posts.get_profile(_params);
  SELECT p.profile INTO __custom FROM lite_social.profiles p WHERE p.did = __did;
  IF __custom IS NOT NULL THEN
    __profile := jsonb_set(__profile, '{metadata,profile}', __custom);
  END IF;
  RETURN jsonb_set(__profile, '{stats}', COALESCE(__profile->'stats', '{}'::JSONB) || jsonb_build_object(
    'following', (SELECT count(*) FROM lite_social.follows f WHERE f.follower = __did),
    'followers', (SELECT count(*) FROM lite_social.follows f WHERE f.following = __did)));
END
$$;

-- A notifications row as hivemind renders one ({id, type, score, date, msg, url}): an L1
-- source by its name, a lite one by its DID; the url the post (an attested post under its
-- attester's DID, as lite_posts serves it), else the source's profile.
CREATE OR REPLACE FUNCTION lite_social.render_notification(_n lite_social.notifications)
RETURNS JSONB
LANGUAGE plpgsql
STABLE
AS $$
DECLARE
  __src TEXT := regexp_replace(_n.src, '^did:hive:', '');
BEGIN
  RETURN jsonb_build_object(
    'id', _n.id::TEXT,
    'type', _n.type,
    'score', _n.score,
    'date', hivemind_postgrest_utilities.json_date(_n.created_at),
    'msg', '@' || __src || CASE _n.type WHEN 'reply' THEN ' replied to your post'
                                        WHEN 'mention' THEN ' mentioned you'
                                        WHEN 'vote' THEN ' voted on your post'
                                        WHEN 'follow' THEN ' followed you'
                                        WHEN 'reblog' THEN ' reblogged your post' END,
    'url', CASE WHEN _n.permlink <> ''
                THEN '@' || COALESCE((SELECT ap.lite_author_did FROM lite_posts.attested_posts ap
                                      WHERE ap.l1_author = _n.l1_author AND ap.permlink = _n.permlink), _n.l1_author)
                     || '/' || _n.permlink
                ELSE '@' || __src END);
END
$$;

-- lite.account_notifications (account, min_score, last_id, limit, type): hivemind's
-- parameters (min_score 0..100 default 25, limit 1..100 default 100, type an array of
-- notification type names, last_id exclusive) over hivemind's 90-day window. A DID's
-- notifications are lite_social's; an L1 account's are hivemind's merged with lite_social's
-- rows to did:hive:<account>. Both kinds of id are hivemind's time-ordered snowflake
-- (db/lite_social.sql), so the merged list is by id descending, i.e. by date, and one
-- last_id pages both: hivemind is given it as is.
CREATE OR REPLACE FUNCTION lite_social.account_notifications(_params JSONB)
RETURNS JSONB
LANGUAGE plpgsql
STABLE
AS $$
DECLARE
  __p         JSONB := lite_social.named_params(_params,
                         '{"account": "string", "min_score": "number", "last_id": "number", "limit": "number", "type": "array"}',
                         ARRAY['account']);
  __account   TEXT := __p->>'account';
  __min_score INT;
  __last_id   BIGINT;
  __limit     INT;
  __types     TEXT[];
  __did       TEXT;
  __cutoff    INT := hivemind_app.block_before_head('90 days');
  __stock     JSONB := '[]';
BEGIN
  __min_score := hivemind_postgrest_utilities.valid_number(
    hivemind_postgrest_utilities.parse_integer_argument_from_json(__p, 'min_score', False), 25, 0, 100, 'score');
  __last_id := hivemind_postgrest_utilities.valid_bigint(
    hivemind_postgrest_utilities.parse_bigint_argument_from_json(__p, 'last_id', False), 0, NULL, NULL, 'last_id');
  __limit := hivemind_postgrest_utilities.valid_number(
    hivemind_postgrest_utilities.parse_integer_argument_from_json(__p, 'limit', False), 100, 1, 100, 'limit');
  IF hivemind_postgrest_utilities.parse_notify_type_ids_from_json(__p, 'type') IS NOT NULL THEN
    __types := ARRAY(SELECT jsonb_array_elements_text(__p->'type'));
  END IF;

  IF __account LIKE 'did:lite:%' THEN
    PERFORM lite_social.check_lite_account(__account);
    __did := __account;
  ELSE
    __stock := COALESCE(hivemind_endpoints.bridge_api_account_notifications(__p), '[]');
    __did := lite_social.as_did(__account);
  END IF;

  RETURN (
    SELECT COALESCE(jsonb_agg(m.item ORDER BY m.id DESC), '[]'::JSONB)
    FROM (
      SELECT u.id, u.item
      FROM (
        SELECT (s.item->>'id')::BIGINT AS id, s.item FROM jsonb_array_elements(__stock) AS s(item)
        UNION ALL
        SELECT l.id, l.item
        FROM (
          SELECT n.id, lite_social.render_notification(n) AS item
          FROM lite_social.notifications n
          WHERE n.dst_did = __did AND (__last_id = 0 OR n.id < __last_id) AND n.score >= __min_score
            AND n.block_num > __cutoff AND (__types IS NULL OR n.type = ANY (__types))
          ORDER BY n.id DESC
          LIMIT __limit
        ) l
      ) u
      ORDER BY u.id DESC
      LIMIT __limit
    ) m);
END
$$;

-- lite.unread_notifications (account, min_score): {lastread, unread}. A DID's read marker
-- is its set_last_read date, else its registration; unread counts its notifications after
-- it (min_score default 25, hivemind's 90-day window). An L1 account's answer is
-- hivemind's, its unread plus lite_social's rows to did:hive:<account> after hivemind's
-- lastread.
CREATE OR REPLACE FUNCTION lite_social.unread_notifications(_params JSONB)
RETURNS JSONB
LANGUAGE plpgsql
STABLE
AS $$
DECLARE
  __p         JSONB := lite_social.named_params(_params, '{"account": "string", "min_score": "number"}', ARRAY['account']);
  __account   TEXT := __p->>'account';
  __min_score INT;
  __did       TEXT;
  __lastread  TIMESTAMP;
  __stock     JSONB;
BEGIN
  __min_score := hivemind_postgrest_utilities.valid_number(
    hivemind_postgrest_utilities.parse_integer_argument_from_json(__p, 'min_score', False), 25, 0, 100, 'score');
  IF __account LIKE 'did:lite:%' THEN
    PERFORM lite_social.check_lite_account(__account);
    __did := __account;
    __lastread := COALESCE((SELECT lr.read_at FROM lite_social.last_read lr WHERE lr.did = __did),
                           (SELECT lp.created_at FROM lite_posts.lite_profiles lp
                            WHERE lp.name = substr(__did, length('did:lite:') + 1)));
    __stock := jsonb_build_object('lastread', to_char(__lastread, 'YYYY-MM-DD HH24:MI:SS'), 'unread', 0);
  ELSE
    __stock := hivemind_endpoints.bridge_api_unread_notifications(__p);
    __did := lite_social.as_did(__account);
    __lastread := to_timestamp(__stock->>'lastread', 'YYYY-MM-DD HH24:MI:SS')::TIMESTAMP;
  END IF;
  RETURN __stock || jsonb_build_object('unread', (__stock->>'unread')::INT + (
    SELECT count(*) FROM lite_social.notifications n
    WHERE n.dst_did = __did AND n.created_at > __lastread AND n.score >= __min_score
      AND n.block_num > hivemind_app.block_before_head('90 days')));
END
$$;

-- lite.lookup_accounts (prefix, limit): the registered lite names starting with prefix (a
-- did:lite: prefix is accepted), as DIDs by name; limit 1..50, default 10.
CREATE OR REPLACE FUNCTION lite_social.lookup_accounts(_params JSONB)
RETURNS JSONB
LANGUAGE plpgsql
STABLE
AS $$
DECLARE
  __p      JSONB := lite_social.named_params(_params, '{"prefix": "string", "limit": "number"}', ARRAY[]::TEXT[]);
  __prefix TEXT := regexp_replace(COALESCE(__p->>'prefix', ''), '^did:lite:', '');
  __limit  INT;
BEGIN
  __limit := hivemind_postgrest_utilities.valid_number(
    hivemind_postgrest_utilities.parse_integer_argument_from_json(__p, 'limit', False), 10, 1, 50, 'limit');
  RETURN (
    SELECT COALESCE(jsonb_agg('did:lite:' || x.name ORDER BY x.name COLLATE "C"), '[]'::JSONB)
    FROM (SELECT la.name FROM lite_posts.lite_profiles la
          WHERE starts_with(la.name, __prefix)
          ORDER BY la.name COLLATE "C"
          LIMIT __limit) x);
END
$$;

-- What lite.get_info merges in (lite_posts.get_info): the methods served here, the
-- custom_json id as apps.social, the installed version.
CREATE OR REPLACE FUNCTION lite_social.extension_info()
RETURNS JSONB
LANGUAGE sql
STABLE
AS $$
  SELECT jsonb_build_object(
    'methods', jsonb_build_array('get_discussion', 'get_post', 'get_ranked_posts', 'get_account_posts',
                                 'get_discussion_v2', 'get_post_v2', 'get_ranked_posts_v2', 'get_account_posts_v2', 'get_profile',
                                 'get_followers', 'get_following', 'get_follow_count', 'list_subscribers',
                                 'list_all_subscriptions', 'get_community', 'list_community_roles',
                                 'account_notifications', 'unread_notifications', 'lookup_accounts'),
    'apps', jsonb_build_object('social', lite_social.custom_json_id()),
    'version', (SELECT value FROM lite_social.app_config WHERE key = 'version'))
$$;

-- The extension's entry point (lite_posts' dispatcher calls it first): `lite.*` methods of
-- extension_info() only; NULL for everything else without reading a table.
CREATE OR REPLACE FUNCTION lite_social.intercept(_api TEXT, _method TEXT, _params JSONB)
RETURNS JSONB
LANGUAGE plpgsql
STABLE
AS $$
BEGIN
  IF _api IS DISTINCT FROM 'lite' THEN
    RETURN NULL;
  END IF;
  CASE _method
    WHEN 'get_discussion', 'get_post', 'get_ranked_posts', 'get_account_posts' THEN
      RETURN lite_social.serve_posts(_method, _params, 0::SMALLINT);
    WHEN 'get_discussion_v2', 'get_post_v2', 'get_ranked_posts_v2', 'get_account_posts_v2' THEN
      RETURN lite_social.serve_posts(left(_method, -3), _params, 1::SMALLINT);
    WHEN 'get_profile' THEN
      RETURN lite_social.get_profile(_params);
    WHEN 'get_followers' THEN
      RETURN lite_social.follow_list(_params, True);
    WHEN 'get_following' THEN
      RETURN lite_social.follow_list(_params, False);
    WHEN 'get_follow_count' THEN
      RETURN lite_social.follow_count(_params);
    WHEN 'list_subscribers' THEN
      RETURN lite_social.list_subscribers(_params);
    WHEN 'list_all_subscriptions' THEN
      RETURN lite_social.list_all_subscriptions(_params);
    WHEN 'get_community' THEN
      RETURN lite_social.get_community(_params);
    WHEN 'list_community_roles' THEN
      RETURN lite_social.list_community_roles(_params);
    WHEN 'account_notifications' THEN
      RETURN lite_social.account_notifications(_params);
    WHEN 'unread_notifications' THEN
      RETURN lite_social.unread_notifications(_params);
    WHEN 'lookup_accounts' THEN
      RETURN lite_social.lookup_accounts(_params);
    ELSE
      RETURN NULL;
  END CASE;
END
$$;

-- Grants for the role hivemind's PostgREST runs as (install_app.sh --hivemind-role sets
-- custom.hivemind_role); a role that does not exist is skipped with a warning. lite_posts'
-- own install grants what of lite_posts the functions here use.
DO $$
DECLARE
  __role TEXT := NULLIF(current_setting('custom.hivemind_role', true), '');
BEGIN
  IF __role IS NULL THEN
    RETURN;
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = __role) THEN
    RAISE WARNING 'role % does not exist: no lite_social grants', __role;
    RETURN;
  END IF;
  EXECUTE format('GRANT USAGE ON SCHEMA lite_social TO %I', __role);
  EXECUTE format('GRANT SELECT ON lite_social.follows, lite_social.mutes, lite_social.blacklists,
      lite_social.list_follows, lite_social.reblogs, lite_social.subscriptions, lite_social.profiles,
      lite_social.community_roles, lite_social.muted_posts, lite_social.app_config,
      lite_social.social_edges, lite_social.subscription_times, lite_social.notifications,
      lite_social.last_read TO %I', __role);
  EXECUTE format('GRANT EXECUTE ON FUNCTION
      lite_social.intercept(TEXT, TEXT, JSONB),
      lite_social.extension_info(),
      lite_social.custom_json_id(),
      lite_social.as_did(TEXT),
      lite_social.check_lite_account(TEXT),
      lite_social.named_params(JSONB, JSON, TEXT[]),
      lite_social.muted_by(TEXT),
      lite_social.mark_hidden(JSONB),
      lite_social.visibility(JSONB, TEXT),
      lite_social.vote_args(JSONB, SMALLINT, TEXT),
      lite_social.render_refs(JSONB, INT, SMALLINT, JSONB),
      lite_social.lite_page_args(JSONB, SMALLINT),
      lite_social.lite_blog(JSONB, SMALLINT),
      lite_social.lite_feed(JSONB, SMALLINT),
      lite_social.followed_lite_roots(TEXT, INT),
      lite_social.l1_feed(JSONB, SMALLINT),
      lite_social.my_ranked_posts(JSONB, TEXT, SMALLINT),
      lite_social.serve_posts(TEXT, JSONB, SMALLINT),
      lite_social.hivemind_edges(INT, TEXT, BOOLEAN, TEXT, INT),
      lite_social.follow_list(JSONB, BOOLEAN),
      lite_social.follow_count(JSONB),
      lite_social.list_subscribers(JSONB),
      lite_social.list_all_subscriptions(JSONB),
      lite_social.get_community(JSONB),
      lite_social.list_community_roles(JSONB),
      lite_social.get_profile(JSONB),
      lite_social.render_notification(lite_social.notifications),
      lite_social.account_notifications(JSONB),
      lite_social.unread_notifications(JSONB),
      lite_social.lookup_accounts(JSONB)
    TO %I', __role);
END
$$;

-- Serve through lite_posts' dispatcher. Idempotent: a reinstall re-registers and rebuilds it.
SELECT lite_posts.register_intercept_extension('lite_social', 'intercept', 'extension_info', 100);
