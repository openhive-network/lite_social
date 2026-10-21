-- A stand-in for hivemind in a database that has none (the harness and the AIDEV install
-- step). lite_social depends on hivemind at INDEX time: its loop is gated on the registry
-- entry `hivemind_app` and its community moderation ops read hivemind_app.hive_accounts /
-- hive_communities / hive_roles. This creates those three tables in hivemind's shape
-- (hive/hivemind db/sql_scripts/schema/create_tables.sql, the columns the app reads), a
-- DETACHED context of that name (the registry needs one; detached, it never holds HAF's
-- event queue back) and the registry entry with a completed-block function the tests
-- steer through hivemind_app.stub_state: no row = HAF's irreversible head (the gate is
-- open), a row = that block (the gate holds lite_social there).
--
-- Idempotent. Apply with psql before scripts/install_app.sh.
CREATE SCHEMA IF NOT EXISTS hivemind_app;

CREATE TABLE IF NOT EXISTS hivemind_app.hive_accounts (
    id SERIAL PRIMARY KEY,
    name VARCHAR(16) COLLATE "C" NOT NULL,
    CONSTRAINT hive_accounts_ux1 UNIQUE (name)
);

CREATE TABLE IF NOT EXISTS hivemind_app.hive_communities (
    id INTEGER PRIMARY KEY,
    type_id SMALLINT NOT NULL DEFAULT 1,   -- 1 topic, 2 journal, 3 council
    name VARCHAR(16) COLLATE "C" NOT NULL,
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

CREATE TABLE IF NOT EXISTS hivemind_app.stub_state (
    completed_block INTEGER NOT NULL
);

CREATE OR REPLACE FUNCTION hivemind_app.completed_block_num()
RETURNS INTEGER
LANGUAGE sql
STABLE
AS $$
  SELECT COALESCE((SELECT completed_block FROM hivemind_app.stub_state LIMIT 1),
                  (SELECT consistent_block FROM hafd.hive_state))
$$;

DO $$
BEGIN
  IF NOT hive.app_context_exists('hivemind_app') THEN
    PERFORM hive.app_create_context(_name => 'hivemind_app', _schema => 'hivemind_app',
                                    _is_forking => FALSE, _is_attached => FALSE);
  END IF;
  IF NOT EXISTS (SELECT 1 FROM hafd.applications WHERE name = 'hivemind_app') THEN
    PERFORM hive.app_register('hivemind_app', ARRAY['hivemind_app']::hive.contexts_group,
                              NULL, 'hivemind_app.completed_block_num');
  END IF;
END
$$;

GRANT USAGE ON SCHEMA hivemind_app TO PUBLIC;
GRANT SELECT ON ALL TABLES IN SCHEMA hivemind_app TO PUBLIC;
