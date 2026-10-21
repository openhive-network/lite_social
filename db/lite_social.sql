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
-- Operations (the set is specified in hive/lite_social#1; this skeleton rejects every op
-- as unknown so the driver, receipts and gating can be exercised before the ops land):
--   follow / unfollow, mute / unmute, blacklist / unblacklist, follow_blacklist /
--   unfollow_blacklist, follow_muted / unfollow_muted, reblog / unreblog,
--   subscribe / unsubscribe, set_profile, community_set_role, community_mute_post /
--   community_unmute_post.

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

-- ---------------------------------------------------------------------------
-- App callbacks — the only business logic the framework needs.
-- hive/lite_social#1 replaces both: this skeleton knows no operation, so every op is
-- rejected at the authority step and gets a `rejected` receipt naming the method.
-- ---------------------------------------------------------------------------

-- Authority each operation requires from the L2 signatures.
CREATE OR REPLACE FUNCTION l2_op_authority(_op JSONB)
RETURNS TABLE(account TEXT, role TEXT, alt_group INT)
LANGUAGE plpgsql
STABLE
SET search_path TO lite_social, l2, hive, hafd, public
AS $$
BEGIN
  RAISE EXCEPTION 'unknown lite_social method: %', _op->>'method';
END
$$;

-- Apply one already-authorized operation.
CREATE OR REPLACE FUNCTION l2_apply(_op JSONB, _block_num INT)
RETURNS VOID
LANGUAGE plpgsql
VOLATILE
SET search_path TO lite_social, hive, hafd, public
AS $$
BEGIN
  RAISE EXCEPTION 'unknown lite_social method: %', _op->>'method';
END
$$;

-- ---------------------------------------------------------------------------
-- Registration with the HAF application registry + main loop.
-- process_blocks(hive.blocks_range) is generated by l2.register_app (plain
-- l2.process_block_range over the range); an app with extra per-range work defines its
-- own before registering. The dependencies are what gates the loop: hive.app_next_iteration
-- caps every range at the lowest block l2, lite_account, lite_posts and hivemind have
-- committed (hivemind reports it through its registered completed-block function).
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
  PERFORM l2.register_app('lite_social'::hive.context_name, __deps);
END
$$;

CREATE OR REPLACE PROCEDURE main(IN _context hive.context_name, IN _max_block INT = NULL)
LANGUAGE plpgsql
AS $$
BEGIN
  CALL l2.app_main(_context, _max_block);
END
$$;
