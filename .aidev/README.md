# lite_social under AIDEV

AIDEV verifies changes to this repository through the slots in `project.yaml`,
integrates them into `aidev/integration`, and hands that off to `master` through a
merge request: `aidev handoff lite-social --session <name>` opens or updates the merge
request and starts the GitLab pipeline on `aidev/integration`. Merge it **keeping the
source branch**: this project deletes source branches on merge by default, and
`aidev/integration` must survive (it is protected for that reason).

GitLab CI doesn't run for AIDEV branches (`ai/*`, `session/*`, pushes to
`aidev/integration`); see `.gitlab-ci.yml` `workflow:`. It still gates the merge into
`master`.

## Branches

- `aidev/integration` — the integration branch. Automated work lands here and nowhere else.
- `ai/*` — one branch per task, created and deleted by the platform. Do not commit to them.
- `session/*` — a session's accumulated work, landed on the integration branch as a batch.

## Suites

`.aidev/run-checks.sh <suite> <step>...` runs the named steps and writes junit under
`test-results/<suite>/` (`junit.xml`, one case per step, plus the pytest reports);
the exit code is the verdict.

| Step | What |
|---|---|
| `static` | `shellcheck` on every `*.sh` (CI's `lint_bash_scripts`, but failing on findings); `sqlfluff lint` over `db/` and `tests/`, report-only as CI's `lint_sql_scripts` is (a skipped case names the count, `sql-lint.json` has the findings) |
| `install` | the l2_framework, lite_account, reputation_tracker (lite_posts' dependency, context `reptracker_app`) and lite_posts baked into the image (`/l2_framework`, `/lite_account`, `/reputation_tracker`, `/lite_posts`: their `scripts/install_app.sh`, reputation_tracker's from a staged copy carrying the version file its installer reads), then `scripts/install_app.sh` **without hivemind, which must refuse** naming the missing `hivemind_app` registry entry; then `tests/sql/hivemind_app_stub.sql` (the hivemind stand-in) and the install again, which must register the app depending on `hivemind_app, l2, lite_account, lite_posts`; then once more: a reinstall (what a haf_api_node `up` does) must find the context and skip |
| `e2e` | `tests/integration/test_lite_social.py` under HAF's test-tools harness, as `scripts/run_e2e_test.sh` runs it in CI (it spins its own hived testnet and database, installs the dependencies, the stand-in and the app) → `e2e.xml` |

| Slot | Steps | Time |
|---|---|---|
| quick, coverage | static, install | about a minute |
| baseline | install | |
| full, canary | static, install, e2e | minutes |

There are no unit tests: the app's behaviour is only covered end to end.

`static` and `system` are unbound: AIDEV runs neither for a project. `coverage` repeats
quick: there is no coverage tooling for SQL, and preflight needs the slot bound.

## The runtime image

Every suite runs in the digest-pinned
`registry.gitlab.syncad.com/hive/lite_social/aidev-tests` image of
`runtime/Dockerfile`, as `docker run --network none --user 1000:1000 -v <workspace>:/work`:
the HAF **testnet** image (its PostgreSQL, hive_fork_manager with the L2 primitives,
hived) with the entrypoint cleared, plus git, shellcheck, sqlfluff, rfc8785, psycopg,
poetry, the HAF test-tools harness (a HAF develop checkout under `/haf_src`, its
`tests/integration/haf-local-tools` env installed, as CI's `test_e2e` clones develop) and the apps this one
installs on (`/l2_framework`, `/lite_account`, `/lite_posts`: their master at the
Dockerfile's `*_COMMIT` args), with lite_posts' own dependency `/reputation_tracker`
(its develop) — everything `scripts/run_e2e_test.sh` installs into a CI
container at run time, baked in because the suites run without network. hivemind is not
in the image; `tests/sql/hivemind_app_stub.sql` stands in for it. It is hive/haf's own
runtime pattern: `run-checks.sh` starts PostgreSQL through
`/home/hived/docker_entrypoint.sh --execute-maintenance-script=…`, which needs the image's
sudo-capable `hived` user, **uid 1000** — the uid AIDEV's hosts run the container as;
under any other uid the PostgreSQL-backed steps fail with that reason.

Run a slot by hand the way AIDEV does:

```bash
docker run --rm --network none --user 1000:1000 -v "$PWD:/work" -w /work \
  registry.gitlab.syncad.com/hive/lite_social/aidev-tests@sha256:<digest from project.yaml> \
  .aidev/run-checks.sh quick static install
```

### Re-pinning

`runtime/Dockerfile` is the image's only input (`environment.inputs`): its `FROM` pins the
HAF testnet image by digest, `HAF_COMMIT` the HAF develop commit whose harness is
baked in (CI's `test_e2e` runs develop's harness against the same image, so it follows
develop rather than the image's commit), and `L2_FRAMEWORK_COMMIT` / `LITE_ACCOUNT_COMMIT` / `LITE_POSTS_COMMIT`
/ `REPUTATION_TRACKER_COMMIT` the apps the suites install on (follow their master —
reputation_tracker's develop — as CI's `*_COMMIT` variables do). A
Dockerfile change needs a rebuild and the new digest in `project.yaml`'s
`environment.image` in the same commit (AIDEV refuses a commit that moves one without the
other):

```bash
.aidev/runtime/build.sh --push   # registry digest if aidev-<input hash> exists, else build + push
```

Build through the region's registry cache on a fleet host (`AIDEV_IMAGE_CACHE_BY_REGION`,
see aidev's docs/operations/onboarding-an-external-project.md, *Images*); from a
workstation the script builds straight from registry.gitlab.syncad.com.
