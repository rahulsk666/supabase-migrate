# supabase-migrate

Copy one Supabase project (the **source**, usually production) to another (the **target**), and keep the target in sync until you switch over. The tool works with any Supabase project: it discovers schemas, tables, primary keys, webhooks and functions itself.

**The source is only ever read.** Every API request and Supabase CLI command aimed at it is checked before it's sent, and anything that isn't a read is blocked.

| What | How |
| --- | --- |
| Schema | `supabase db push` of your app's migrations folder (`--project-dir`), or a dump of the source schema (`--schema-from source`, needs Docker) |
| Auth users | Admin API: same user IDs, email/phone, metadata and confirmation status |
| Passwords | bcrypt hashes copied, so users keep their passwords |
| Bans | `banned_until` copied |
| Data | Every table in your app schemas (default: every non-Supabase schema, usually `public`). Read with read-only SQL; written with SQL with **triggers off** on the target |
| Storage | Every bucket and file. Re-runs copy only new or changed files (eTag + size) |
| Storage URLs in data | `https://<source>.supabase.co/storage/v1/...` rewritten to the target |
| Edge Functions | `--with-functions`: from your project folder or downloaded from the source |
| Project config, webhooks | `--post-migrate`: auth/API/storage settings and every database webhook |
| Checks | `--preflight`, `--diff` and `--verify-only` |

---

## Requirements

- Python 3.10+
- [Supabase CLI](https://supabase.com/docs/guides/cli) **v3+**, logged in (`supabase login`) to an account with access to **both** projects
- A dedicated `sb_secret_...` key for each project (*Project Settings → API Keys → Secret keys → New secret key*, named e.g. `migration`). Delete both when you're done.
- Docker, only for `--schema-from source`

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
cp .env.example .env               # fill in both projects
supabase login
```

Anon and publishable keys cannot run a migration. The public URL alone is not enough: users, password hashes, schema, private rows, and functions all need a secret key plus a logged-in Supabase CLI.

---

## Local UI

```bash
python -m migrator.app
```

Open `http://127.0.0.1:8765`. The server binds to localhost only. Paste the source and target URLs and `sb_secret_...` keys, then:

1. **Preflight** — read-only checks on both projects
2. **Dry-run** — show what a migrate would do; writes nothing
3. **Migrate** — enabled only after a successful dry-run with the same URLs, keys, and flags
4. **Diff** / **Verify** — compare the two projects

The source is labeled read-only. The UI never offers a write against it. Changing a field after dry-run disables Migrate until you dry-run again. Secret keys stay in the local form and a private temp env file that is deleted after each run.

---

## Quick start

```bash
source .venv/bin/activate

# 1. Can these projects be migrated? (read-only on both)
python supabase_migrate.py --preflight --project-dir ../my-app

# 2. What would happen? (writes nothing)
python supabase_migrate.py --dry-run --project-dir ../my-app

# 3. Migrate: schema, users, passwords, bans, data, storage
#    Interactive runs ask for a dry-run first. Non-interactive runs need
#    --confirm-migrate, and only after that dry-run.
python supabase_migrate.py --project-dir ../my-app

# 4. Confirm: must report no differences
python supabase_migrate.py --diff

# 5. Switch-over (pause writes on the source first): catch up, then
#    functions, project config and webhooks
python supabase_migrate.py --project-dir ../my-app --skip-schema --with-functions --post-migrate
```

`--project-dir` is the folder that **contains** `supabase/` (with `migrations/`, `functions/` and `config.toml`). Without it, the schema is dumped from the source and functions are downloaded from the source.

Logs go to the terminal and to `migration.log`. Both can contain project data, so `migration.log` is git-ignored.

---

## Commands and options

| Flag | Effect |
| --- | --- |
| `--preflight` | Check whether the projects can be migrated (read-only on both). **Also runs before every real run, which refuses to start on any FAIL** |
| `--diff` | Show every difference: users, passwords, bans, rows (with changed columns) and files. Read-only on both |
| `--verify-only` | Compare counts: users, matching passwords and bans, rows per table, files per bucket |
| `--dry-run` | Show what a run would do. Writes nothing. Required before a real migrate |
| `--confirm-migrate` | Skip the interactive dry-run prompt. Use only after a dry-run with the same flags |
| `--project-dir DIR` | Your app folder containing `supabase/` |
| `--schema-from migrations\|source` | Schema from `--project-dir` migrations (default when given) or a dump of the source |
| `--schemas a,b` | App schemas to copy (default: every non-Supabase schema with tables) |
| `--tables t1,s.t2` | Only these tables (bare name = `public`). Data only; also limits `--diff` and `--verify-only` |
| `--keep-extra-rows` | Don't delete target rows that don't exist on the source |
| `--skip-schema`, `--skip-users`, `--skip-data`, `--skip-storage` | Skip a phase |
| `--with-functions` | Set secrets from `--functions-env` and deploy Edge Functions |
| `--functions-from dir\|source` | Deploy from `--project-dir` (default when given) or download from the source |
| `--functions-env FILE` | Secrets file (default `.env.functions`, see `.env.functions.example`) |
| `--post-migrate` | Copy project config and recreate database webhooks |
| `--skip-preflight` | Don't run the automatic preflight. Use only after reading the FAIL items |
| `--env-file`, `--log-file`, `--workers N` | Credentials file, log file, parallel file transfers (default 5) |

---

## How it works

### Data: read-only SQL in, triggers-off SQL out

For each table:

1. **Read** every row from both projects with `supabase db query`, as JSON text paged by primary key. On the source this always runs with `--read-only`. Numbers are kept exact: the JSON is parsed without passing through 64-bit floats, so big integers and `numeric` values survive.
2. **Compare** by primary key, giving rows that are new on the source, changed, or only on the target. Storage URLs are rewritten before comparing.
3. **Write** on the target inside `set session_replication_role = replica`, which turns triggers off. Changed and new rows are deleted by primary key and inserted again with the source's values. Rows only on the target are deleted, unless you pass `--keep-extra-rows`. Sequences (`serial`/identity) are then moved past the highest ID. Each call is one transaction, and small tables are written atomically.

With triggers off, the target never runs your app's side effects while copying: no points awarded, no notifications or webhooks, no auto-created rows, no recalculated totals, no `updated_at` changes. Foreign keys aren't enforced in replica mode either, so table order and foreign-key cycles don't matter. The source already guarantees integrity. The result is an exact copy, `updated_at` included.

- **Tables without a primary key:** compared as a whole and replaced entirely when they differ.
- **Generated columns:** skipped on insert. Identity columns use `OVERRIDING SYSTEM VALUE`.

### Users

`postgres` can't insert into `auth.users`, so users are created through the admin API with their original ID and password hash. Existing users get changed email, phone, metadata and confirmation status through the API. Password hashes and bans are then made to match with SQL updates; the admin API silently ignores `password_hash` on update. Hashes are never logged or put on a command line: SQL goes through a private temp file (mode 600) that's deleted straight away.

Users that exist only on the target are kept. Sessions, MFA factors and social sign-in identities aren't copied (see Limitations).

### Storage

Buckets are created with the same settings. Files are downloaded from the source and uploaded to the target. On re-runs, files with the same eTag and size are skipped.

### Read-only guards on the source

1. **API guard:** the source's HTTP clients (database, Storage and Auth) refuse everything except `GET`/`HEAD` and Storage's file-list call.
2. **CLI guard:** a `supabase` command naming the source must be `db query --read-only`, `db dump`, `migration list`, `config pull`, `functions list` or `functions download`. Anything else, or anything with `--yes`, is blocked. If the source ref isn't set, no CLI command runs at all.

---

## Preflight

Runs before every real run and refuses to start on any **FAIL**. Read-only on both projects.

| Area | Checks |
| --- | --- |
| Setup | CLI v3+, `supabase-py` version, guards active, CLI login to both projects, both secret keys (auth + storage), Docker when dumping the schema |
| Source | Schemas and tables to copy, tables without a primary key (WARN), largest table (WARN over ~500k rows) |
| Schema | Source migration history vs `--project-dir` (FAIL if the folder is missing migrations); target has every table and column (FAIL); function/trigger/policy fingerprints in both, including triggers on `auth`/`storage` (FAIL on drift); extensions only on the source (WARN) |
| Auth | MFA factors, social identities, anonymous users, non-bcrypt hashes (WARN: not copied or worth checking); banned users |
| Extras | Database webhooks (recreated by `--post-migrate`), cron jobs (WARN: not copied), files over 50 MB (WARN) |
| Target | Rows only on the target (WARN: a run deletes them unless you pass `--keep-extra-rows`) |

On a fresh target, the drift and target checks are skipped until the schema exists. Re-run `--preflight` after the schema phase.

**Schema drift** means objects created on the source by hand (SQL Editor, another repo) and never committed as migrations. It's the most common cause of failed migrations. Fix it by adding the missing objects to your migrations as a re-runnable migration (`create ... if not exists`, `create or replace`), or use `--schema-from source`.

---

## Switch-over

1. Fill in `.env.functions` with your functions' secrets.
2. Pause writes on the source (maintenance window).
3. `python supabase_migrate.py --project-dir ../my-app --skip-schema --with-functions --post-migrate`. It must end with `VERIFICATION PASSED`.
4. Check the target's **Authentication → URL Configuration**: site URL and redirect URLs are copied as-is from the source.
5. Re-enter masked credentials by hand: OAuth client secrets, SMS/Twilio tokens, SMTP password.
6. Recreate cron jobs (preflight lists them) and anything only in the dashboard: custom domains, network restrictions, add-ons.
7. Point your apps at the target's URL and publishable key, then release.
8. Clean up: delete the `migration` secret keys in both projects.

> **Never run a sync after switch-over.** Once apps write to the target, a run deletes rows created there and overwrites the rest with the source's older values. Run `--diff` before every catch-up: anything under **only in target** gets deleted unless you pass `--keep-extra-rows`.

### Webhooks (`--post-migrate`)

Every source trigger that calls `supabase_functions.http_request` (Database Webhooks) is recreated on the target, with URLs pointing at the target project:
- **Target has Database Webhooks enabled:** the trigger is recreated as-is.
- **It doesn't:** a `pg_net` trigger function, `public.migrated_webhook`, sends the same payload (`type`, `table`, `schema`, `record`, `old_record`). Headers, which may hold secrets, are stored in Vault.

Webhook headers are copied from the source, secrets included, so you don't need to re-enter them.

---

## Limitations

| Not copied | Why / what to do |
| --- | --- |
| Sessions and refresh tokens | Everyone signs in again on the target |
| MFA factors (`auth.mfa_factors`) | `postgres` can't insert into auth tables; members enrol again |
| Social sign-in identities | Same; members are re-linked by email on their first sign-in |
| Edge Function secret values | Supabase never reveals them; use `.env.functions` |
| Masked config credentials | OAuth secrets, SMS tokens, SMTP password; re-enter by hand |
| Cron jobs | Recreate by hand (preflight lists them) |
| Dashboard-only settings | Custom domains, network restrictions, backups, add-ons |
| Auth/storage triggers and policies with `--schema-from source` | The dump covers app schemas only; preflight's drift check lists what's missing |

**Large tables:** each table is compared in memory, so it's fine up to a few hundred thousand rows per table. Files are held in memory while copied; preflight warns above 50 MB.

**Tool versions:** tested with Supabase CLI 3.4 and `supabase-py` 2.34.1, pinned in `requirements.txt`. The API guard uses a `supabase-py` internal; preflight warns about other versions, and the tool won't start if the guard can't attach.

---

## Troubleshooting

| Symptom | Cause / fix |
| --- | --- |
| `Migration NOT started: preflight failed` | Fix the FAIL items it lists, or pass `--skip-preflight` if you've accepted them |
| Preflight `Schema drift` FAIL | Objects only on the source: add them to your migrations, or use `--schema-from source` |
| `... doesn't exist on the target: run the schema phase first` | Run without `--skip-schema`, or fix drift |
| `query on <ref> failed: ...` | Not logged in (`supabase login`), or no access to that project |
| `Blocked ... on the SOURCE project` | Something tried to write to the source. That's the guard working; report it |
| `Migration NOT started: run --dry-run first` | A real migrate needs a dry-run first. Run `--dry-run`, then re-run with `--confirm-migrate` |
| Verification `MISMATCH` right after a run | The source changed during the run (it's live). Run `--diff`; a catch-up run copies the rest |
| `OK, N extra kept` in verification | Rows kept with `--keep-extra-rows` |
| Duplicate-key error while writing | A row clashes on a unique column with a target row that isn't on the source (only with `--keep-extra-rows`). Remove or keep one of them, then re-run |
