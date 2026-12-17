# Keyed repository hygiene rollout

## Prerequisites

Confirm that `main` is the default branch and that its protection applies to
everyone who can write, including owners and automation. Verify from the
effective rules and a controlled check that direct pushes are blocked and
that required checks actually block a PR when they fail or are missing. Keep
the existing key-free required checks in place. Limit merges and branch pushes
during the rollout to the reviewed changes and synthetic trials below. The
existing repository secret remains accessible to eligible branch workflows
until the owner deletes it.

On both development machines, check each clone used to publish this repo.

- Confirm that `git config --get core.hooksPath` resolves to the reviewed
  hooks and that pre-commit and pre-push are executable. Confirm that `origin`
  names the canonical repository and that the clone has full history.
- Check that the local hygiene key file exists, is readable by the intended
  account and has mode 600. Check metadata only and keep the value out of
  console output, logs and Git.
- In a disposable synthetic clone with a dummy key, use an unreachable local
  origin and confirm that pre-push exits nonzero before running the checker
  even if an older `origin/main` is available. Verify the fetch and displayed
  SHA with a reachable origin in a clean trial. Keep the production clone
  configuration intact.

Pre-push is the publication gate. It fetches `main` from `origin` before
checking history and shows the fetched SHA. Pre-commit uses the local
`origin/main` for early feedback without a fetch. Use the default local
checker output for finding details. Local hooks cover operations in configured
clones. GitHub's checks govern merges through GitHub.

## Land the workflow and prepare the dummy configuration

1. The owner verifies and pins the action revisions in `hygiene-keyed.yml` and
   the new tag check to full commit SHAs.
2. Merge the reviewed workflows to `main` with the new allowlist still unset.
   A PR to `main` runs the base definition for `pull_request_target`, so the
   source PR cannot activate its new keyed workflow before the merge. The
   keyed workflow is limited to `main` and checks out the event's `github.sha`.
3. Create the `repository-hygiene` environment. Choose selected deployment
   branches and tags and add one exact branch rule for `main`. Leave the tag
   rules and required reviewers empty. Before setting the allowlist, land a
   reviewed temporary change on `main` that uses a **separate environment-only
   secret name**, such as `REPOSITORY_HYGIENE_SMOKE_KEY`, and a trusted test copy
   of the checker with synthetic denylist and key-check MACs. This avoids
   fallback to the existing repository secret. Preserve the production
   checker path for local hooks and keep the workflow behavior the same apart
   from the dummy inputs. Set the repository Actions variable
   `HYGIENE_TRUSTED_ACTORS` to a JSON array of the exact GitHub logins permitted
   to author and trigger same-repository PRs. An unset variable, empty string
   or empty array skips the keyed job, including on pushes to `main`.
4. Store a harmless dummy value under the separate environment secret name.
   Use only dummy values throughout the trials. The production checker would
   reject the dummy value against its real denylist.

## Verify on GitHub before cutover

In the `main` branch protection rule or ruleset, select **Keyed repository
hygiene result** from GitHub Actions as the required check, if GitHub offers
it for the PR head. Keep the key-free checks required. The result job requires
a successful keyed job. Verify that GitHub enforces this check against the
current PR head. The run uses a base SHA and reports both SHAs, and publishing
them as workflow outputs does not attach a check to the PR head.

For each row below, record the run URL and job conclusions, the trusted main
SHA, the current PR head or push SHA, the reported scanned SHA if available,
and the merge-box status. Record explicitly when there is no run or scanned
SHA. GitHub's documented refs do not establish whether the `main` environment
rule admits this `pull_request_target` job or how GitHub handles nonmatching
refs. The trials must establish both behaviors.

| Trial | Expected result and evidence |
| --- | --- |
| Clean same-repository PR | With an allowlisted author and actor, the keyed job and result job succeed. The SHA output matches the current PR head and the merge box allows it when the other requirements pass. |
| Synthetic finding | Add a harmless string matching a secret pattern to the clean trial PR. The owner can add the reviewed file in GitHub's editor because the local hook would block its push. Keep secret-scanning protections enabled. The keyed job and result job fail, the scan log has only the outcome and SHAs, and the merge box blocks. |
| Non-main environment access | On a separate trial branch, use a probe job targeting the environment on branch push and same-repository PR events. Reference only the dummy secret and log only whether it is present. For each event, record whether GitHub blocks the job or starts it with an empty secret. A present dummy value fails the trial. |
| Fork | A fork PR to `main` skips the keyed job. The result job fails and the merge box blocks. |
| New head after a passing run | Update the clean trial PR before merging. Confirm that its previous success cannot authorize the new head. A run that fetches a head different from its event SHA must fail. Verify that only a successful scan of the new head clears the requirement. |
| Other skip, failure, cancellation or no run | Test a non-allowlisted actor or author, then an unset allowlist. The keyed job skips and the result fails. A failed keyed job must fail the result, and a cancelled or missing check must leave merging blocked. Restore the allowlist after the trials and confirm the result job also follows the keyed outcome on a `main` push produced by an approved merge. |

Run the clean and new-head trials before introducing the synthetic finding.
Close trial PRs and delete the corresponding trial branches before unrelated
scans. The scanner examines all fetched branch history. With this required
check, merging a fork PR requires the owner to review and bring its commits
into a same-repository branch and open an eligible PR. A non-allowlisted
author or actor also needs an eligible review route.

## Cut over after all dummy trials pass

Keep the final workflow change under review while the dummy gate still works.
Delete the old repository-level `REPOSITORY_HYGIENE_KEY` before installing a
real environment secret. In either option below, never leave real key values
at both repository and environment scope.

- **Rotate during cutover.** The owner generates a new key and prepares the
  matching key-check MAC and denylist MACs from the authorized private source.
  Review the generated MAC changes without publishing input identifiers or
  key material. Put the new CI key only in the environment under
  `REPOSITORY_HYGIENE_KEY`. Restore the production workflow and checker with
  the matching MACs on `main` through the reviewed PR. Coordinate replacement
  of the authorized local key files on both machines with the checker update
  and verify them before resuming publication. The new checker and old key
  cannot be used together.
- **Cut over without rotation.** After deleting the repository secret, install
  the existing value from its authorized private source only in the
  environment under `REPOSITORY_HYGIENE_KEY`. Keep the production MACs and
  restore the production workflow on `main`.

Remove the dummy-only workflow changes, test checker and secret after the
transition. Verify a clean real-key `main` run and a clean same-repository PR
run against their expected SHAs. Verify that the repository secret is absent
and the required result still governs the current PR head.

| Stage | Keyed CI | Location of the real CI key | Local coverage |
| --- | --- | --- | --- |
| Before the workflow merge | Old workflow can run with the real key. | Repository secret. | Configured hooks with the current key. |
| New workflow merged, allowlist unset | New keyed job skips. Older workflow definitions can still access the repository secret. | Repository secret. | Configured hooks and the published checker. |
| Dummy trials | New workflow verifies synthetic data only. | Old repository secret still exists. | Configured hooks still use the production checker and key. |
| Old secret deleted, production setup pending | Dummy checks may still run. Real keyed CI is unavailable until the production wiring, checker and key are ready. | Absent from GitHub until installed in the environment. | Configured hooks with a matching checker and key. During rotation, pause publication until both machines agree. |
| Production verified | Eligible main runs and PRs use the environment key. | Environment only. | Configured hooks with the verified local key and published checker. |

The tag check tests ancestry in `main` without a key. Its value depends on
`main` protection and keyed checks working. It runs after the tag push.
Ancestry alone does not establish the recorded scan result of a commit.

## Stop if verification fails

Treat keyed CI as unestablished if a trial fails, the current PR head can
merge without a successful keyed scan, or production verification fails.
Pause merges and publication under the rollout. Remove dummy trial resources
under owner control. Keep any deleted repository secret absent and do not
restore repository scope for the key. The owner decides separately how to
recover, including any changes to merge enforcement. Until the old secret is
deleted, its original exposure remains.

The history review found no differences in hygiene-related files at the run
heads that could be read. That evidence does not prove the old key was never
disclosed. Previously published MACs remain in Git history after rotation.
