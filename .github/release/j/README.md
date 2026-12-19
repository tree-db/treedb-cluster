# Cluster dependency and publication queue

Leave TREEDB_RELEASE_ENABLED unset until the repository owner has approved
FIRST_STABLE (a stable v0 or v1 Go module tag), main review rules, the
qualification workflows and the main-only environments below. Later
versions increment the patch component. Set the switch to false to hold
new work and publication. The job reads the live value before writes.

* dependency-updates uses UPDATE_APP_ID and UPDATE_APP_PRIVATE_KEY for
  repository-local contents, PR and Actions writes and variables read.
  Require reviewed PRs and CI on main with no bypass. The updater cannot
  create stable tags. Set REVIEWED_AUTO_MERGE=true only if GitHub auto
  merge and mandatory approvals are configured.
* release-publisher uses WRITER_APP_ID and WRITER_APP_PRIVATE_KEY with
  contents write and Actions, administration and variables read here.
  Require reviewer approval. Enforce two active repository tag rulesets
  matching exactly refs/tags/v* without exclusions. Restrict creation
  with only the writer App allowed to bypass, and separately prohibit
  updates and deletion with no bypass.
* Configure READER_APP_ID and READER_APP_PRIVATE_KEY in dependency-updates
  and release-publisher. Request contents and Actions read across all
  four repositories. Use a separate main-only release-callback environment
  with CALLBACK_APP_ID and CALLBACK_APP_PRIVATE_KEY for Actions write
  on the engine only. Store IDs as variables and private keys as secrets.
  For a sole maintainer, keep auto-merge off, require current CI and
  resolved discussions, record independent agent review and merge manually.
  Publisher approval remains required.
  Keep credentials out of qualification runs. Review any upstream verifier
  change before updating its pinned digest.

The daily run selects the oldest pending qualified release. Dispatch
manually for immediate reconciliation or retry after merging the update.

```sh
gh workflow run sync-treedb.yml --ref main -f engine_tag="$ENGINE_TAG"
gh run list --workflow sync-treedb.yml --limit 5
gh run view "$RUN_ID" --log-failed
python3 -B -m unittest discover -s .github/release/j
```

Review go.mod and go.sum on the topic PR. After a reviewed merge, the
queue checks the selected versions and runs qualification in released
mode. If the proxy lags, leave the immutable tag alone. Dispatch again
on the same commit. A failed final handoff can add an attempt-specific
publication record. Conflicting tags, assets or branch content require
maintainer investigation. A completed release is a no-op. Check the
engine tracking issue for independent verification and the bench run.

After main advances, use `gh run rerun "$ORIGINAL_RUN" --failed` in this
repository to resume an interrupted publication. Keep the successful
prepare artifact. A retry checks the original plan and requires an existing
tag at the original commit, still an ancestor of main. If the artifact
expired, stop for maintainer review. Never move a tag to recover.
