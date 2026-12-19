#!/usr/bin/env bash
# Wire a MotherDuck database into the protected CI environment and switch the
# `motherduck` integration job on.
#
# The job (#822, #1793) reads one small database with a read-scaling token on a
# pulse instance: the catalog, a priced profile and query settled in the
# ledger, a refused write, and a mirror created and refreshed. A run bills a
# few compute-seconds. The job is skipped until the repository variable
# DEX_MOTHERDUCK_CI is "true", which this script sets last, once everything the
# job needs is in place.
#
# Usage:
#   scripts/setup_motherduck_ci.sh --token-file FILE --database NAME
#                                  [--schema NAME] [--repo owner/name]
#                                  [--environment name] [--no-verify]
#                                  [--off]
#
# Needs `gh` authenticated with admin on the repository, and `uv` for the
# check in step 1. It:
#   1. opens the database read-only with the token, as the job will, and checks
#      that the session is read-only and that the schema (default `main`) holds
#      at least one table; --no-verify skips this;
#   2. creates the protected environment (deployments from main only, checked
#      across every page of branch policies);
#   3. stores the token as the environment's secret DEX_TEST_MOTHERDUCK_TOKEN,
#      and the database and schema as its variables;
#   4. sets the repository variable DEX_MOTHERDUCK_CI to "true".
# --off sets DEX_MOTHERDUCK_CI to "false" and does nothing else: the job is
# skipped again, and the environment and its token stay as they are.
#
# The token is read from FILE and handed to `gh` on stdin. It is never printed,
# and never on a command line. Use a read-scaling token: MotherDuck enforces it
# as read-only, and it runs on the read-scaling pool, apart from the read/write
# instance. Rotating it is this script again with the new file.
#
# The integration workflow runs on pushes to main, weekly, and on manual
# dispatch, not on pull requests, so the job first runs after this is merged.

set -euo pipefail

TOKEN_FILE=""
DATABASE=""
SCHEMA="main"
REPO="exmergo/dex"
ENVIRONMENT="motherduck-integration"
VERIFY=true
OFF=false
while [[ $# -gt 0 ]]; do
    case "$1" in
        --token-file) TOKEN_FILE="$2"; shift 2 ;;
        --database) DATABASE="$2"; shift 2 ;;
        --schema) SCHEMA="$2"; shift 2 ;;
        --repo) REPO="$2"; shift 2 ;;
        --environment) ENVIRONMENT="$2"; shift 2 ;;
        --no-verify) VERIFY=false; shift ;;
        --off) OFF=true; shift ;;
        *) echo "unknown flag: $1" >&2; exit 2 ;;
    esac
done
command -v gh >/dev/null || { echo "gh is not installed" >&2; exit 1; }

if [[ "$OFF" == true ]]; then
    gh variable set DEX_MOTHERDUCK_CI --repo "$REPO" --body false
    echo "done: the motherduck job is off; environment $ENVIRONMENT is unchanged"
    exit 0
fi

[[ -n "$TOKEN_FILE" && -s "$TOKEN_FILE" ]] || {
    echo "--token-file FILE is required: a file holding a read-scaling token" >&2; exit 2; }
# Plain identifiers only, as .dex/config.yml requires of them.
[[ "$DATABASE" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]] || {
    echo "--database NAME is required: one database's plain name" >&2; exit 2; }
[[ "$SCHEMA" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]] || {
    echo "--schema takes a plain schema name" >&2; exit 2; }

ROOT="$(cd "$(dirname "$0")/.." && pwd)"

if [[ "$VERIFY" == true ]]; then
    command -v uv >/dev/null || {
        echo "uv is not installed (or pass --no-verify)" >&2; exit 1; }
    echo "==> checking that the token reads $DATABASE.$SCHEMA read-only"
    # The token reaches the check through the environment of this one process,
    # which is where the MotherDuck extension reads it from.
    MOTHERDUCK_TOKEN="$(tr -d '[:space:]' <"$TOKEN_FILE")" \
    DEX_SETUP_DATABASE="$DATABASE" DEX_SETUP_SCHEMA="$SCHEMA" \
        uv run --quiet --project "$ROOT/packages/dex-core" --extra motherduck \
        python - <<'PY'
import os
import sys

import duckdb

database = os.environ["DEX_SETUP_DATABASE"]
schema = os.environ["DEX_SETUP_SCHEMA"]
try:
    connection = duckdb.connect(
        f"md:{database}?attach_mode=single&saas_mode=true", read_only=True
    )
except Exception as exc:  # the extension's text can quote a local path
    sys.exit(
        f"could not open {database} with this token ({type(exc).__name__}); a "
        "database created moments ago may not be on the read-scaling replica "
        "yet: run CREATE SNAPSHOT OF it with a regular token and try again"
    )
mode = connection.execute("SELECT current_setting('access_mode')").fetchone()[0]
if str(mode).lower() != "read_only":
    sys.exit(f"the session is {mode}, not read_only")
tables = connection.execute(
    "SELECT count(*) FROM duckdb_tables() WHERE NOT internal "
    "AND database_name = ? AND schema_name = ?",
    [database, schema],
).fetchone()[0]
if not tables:
    sys.exit(f"{database}.{schema} holds no table for the suite to read")
print(f"    read-only session, {tables} table(s) in {database}.{schema}")
PY
fi

echo "==> creating the protected GitHub environment (deployments from main only)"
gh api --method PUT "repos/$REPO/environments/$ENVIRONMENT" --input - >/dev/null <<JSON
{"deployment_branch_policy":{"protected_branches":false,"custom_branch_policies":true}}
JSON
policies() {
    gh api --paginate "repos/$REPO/environments/$ENVIRONMENT/deployment-branch-policies" \
        --jq '.branch_policies[]? | "\(.id) \(.type) \(.name)"'
}
# The whole listing first, and only then any deletion: deleting while a later
# page is still to be read would shift entries past it.
ALL_POLICIES="$(policies)"
while read -r policy_id kind name; do
    [[ -n "$policy_id" ]] || continue
    if [[ "$kind" != "branch" || "$name" != "main" ]]; then
        gh api --method DELETE \
            "repos/$REPO/environments/$ENVIRONMENT/deployment-branch-policies/$policy_id" >/dev/null
    fi
done <<<"$ALL_POLICIES"
if ! policies | grep -q ' branch main$'; then
    gh api --method POST "repos/$REPO/environments/$ENVIRONMENT/deployment-branch-policies" \
        -f name=main -f type=branch >/dev/null
fi
REMAINING=$(policies | awk '{print $2" "$3}' | sort -u)
[[ "$REMAINING" == "branch main" ]] || {
    echo "the environment allows more than main: $REMAINING" >&2; exit 1; }

echo "==> publishing the token and the target to the environment"
tr -d '[:space:]' <"$TOKEN_FILE" \
    | gh secret set DEX_TEST_MOTHERDUCK_TOKEN --env "$ENVIRONMENT" --repo "$REPO"
gh variable set DEX_TEST_MOTHERDUCK_DATABASE --env "$ENVIRONMENT" --repo "$REPO" \
    --body "$DATABASE"
gh variable set DEX_TEST_MOTHERDUCK_SCHEMA --env "$ENVIRONMENT" --repo "$REPO" \
    --body "$SCHEMA"

gh secret list --env "$ENVIRONMENT" --repo "$REPO" --json name --jq '.[].name' \
    | grep -qx DEX_TEST_MOTHERDUCK_TOKEN || { echo "secret missing" >&2; exit 1; }
gh variable list --env "$ENVIRONMENT" --repo "$REPO" --json name --jq '.[].name' \
    | grep -qx DEX_TEST_MOTHERDUCK_DATABASE || { echo "variable missing" >&2; exit 1; }

# Last, once everything the job needs is in place: with the switch on, a
# missing token fails the job instead of skipping it.
echo "==> switching the job on"
gh variable set DEX_MOTHERDUCK_CI --repo "$REPO" --body true
echo "done: environment $ENVIRONMENT holds DEX_TEST_MOTHERDUCK_TOKEN, the database $DATABASE and the schema $SCHEMA; the motherduck job runs on the next push to main"
