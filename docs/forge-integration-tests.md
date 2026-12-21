# Forge integration tests

The forge client has an env-gated live integration harness. It is skipped by
default, so `go test ./...` and CI never require forge credentials or a running
Forgejo/Gitea instance.

Run it explicitly against a test instance and disposable repository:

```sh
SHUNT_FORGE_INTEGRATION=1 \
SHUNT_FORGE_INSTANCE=https://forge.example.com \
SHUNT_FORGE_TOKEN=<bot-token> \
SHUNT_FORGE_OWNER=<owner> \
SHUNT_FORGE_REPO=<repo> \
GOTOOLCHAIN=go1.26.12 go test ./internal/forge -run TestForgeIntegrationHarness -count=1 -v
```

Required variables:

| Variable | Description |
|----------|-------------|
| `SHUNT_FORGE_INTEGRATION` | Set to `1` to enable the live harness. |
| `SHUNT_FORGE_INSTANCE` | Forgejo/Gitea base URL. |
| `SHUNT_FORGE_TOKEN` | Bot API token with access to the test repo. |
| `SHUNT_FORGE_OWNER` | Repository owner or organization. |
| `SHUNT_FORGE_REPO` | Repository name. |

Optional flows:

| Variable | Description |
|----------|-------------|
| `SHUNT_FORGE_BASE` | Base-branch filter for open PRs; defaults to `main`. |
| `SHUNT_FORGE_PR_INDEX` | Fetch this PR and scan its issue timeline for scheduled auto-merge events. |
| `SHUNT_FORGE_STATUS_SHA` | Post a commit status to this SHA. Defaults to context `shunt-integration`, state `pending`. |
| `SHUNT_FORGE_STATUS_CONTEXT` | Override the status context used with `SHUNT_FORGE_STATUS_SHA`. |
| `SHUNT_FORGE_STATUS_STATE` | Override the posted status state. |
| `SHUNT_FORGE_STATUS_DESCRIPTION` | Override the posted status description. |
| `SHUNT_FORGE_STATUS_TARGET_URL` | Optional target URL for the posted status. |
| `SHUNT_FORGE_RUN_SHA` | Look up the latest Actions task status for this SHA. |
| `SHUNT_FORGE_RUN_BRANCH` | Optional branch filter for run-status lookup. |
| `SHUNT_FORGE_ALLOW_BRANCH_PROTECTION_WRITE` | Set to `1` to allow the branch-protection subtest to mutate repo settings. |
| `SHUNT_FORGE_BRANCH_PROTECTION_BRANCH` | Branch to pass to `EnsureBranchProtection` when writes are enabled. |
| `SHUNT_FORGE_BRANCH_PROTECTION_STATUS_CONTEXT` | Required status context for branch protection; defaults to `merge-queue`. |
| `SHUNT_FORGE_BRANCH_PROTECTION_BOT_USER` | Bot username to remove from the base push allow-list when writes are enabled. |
| `SHUNT_FORGE_LIVE_WRITE` | Set to `1` together with `SHUNT_FORGE_INTEGRATION=1` to enable the self-contained live write suites below. |
| `SHUNT_FORGE_BOT_USER` | Optional bot username for the staging push allow-list in the live cleanup suite; defaults to `merge-queue`. |

## Live admission and cleanup suites

`TestForgeAdmissionIntegration` (package `forge`) and
`TestEngineLiveCleanupIntegration` (package `engine`) run self-contained write
checks against a disposable repository and clean up their rules and branches:

- `ProtectedBranch` on a real rule created via the API must return its rule name,
  approval policy, and status check contexts (guards against branch-protection
  URL routes that return 404 and would otherwise look like an unprotected
  branch), and returns a zero rule for an unmatched branch.
- `CommitStatuses` returns the latest status per context after multiple posts
  on the same context.
- `cleanupBatch` retains a protected `mq/<base>/staging*` branch without logging
  `failed to delete staging branch` and still deletes an unprotected branch. The
  cleanup test refuses to delete a branch that matches an unexpected rule.

Run them with:

```sh
SHUNT_FORGE_INTEGRATION=1 \
SHUNT_FORGE_LIVE_WRITE=1 \
SHUNT_FORGE_INSTANCE=http://127.0.0.1:3000 \
SHUNT_FORGE_TOKEN=<bot-token> \
SHUNT_FORGE_OWNER=<owner> \
SHUNT_FORGE_REPO=<repo> \
SHUNT_FORGE_BOT_USER=<bot-user> \
GOTOOLCHAIN=go1.26.12 go test ./internal/forge ./internal/engine \
  -run '^(TestForgeAdmissionIntegration|TestEngineLiveCleanupIntegration)$' -count=1 -v
```

The GitHub Actions `forge-integration` job runs this exact command automatically
on every pull request against an ephemeral Forgejo container started on the
runner, so no external forge credentials are needed in CI.

Use a disposable repo for write-enabled subtests. The harness intentionally does
not schedule, cancel, or release auto-merge because those flows mutate PR state;
their request payloads are covered by unit tests.
