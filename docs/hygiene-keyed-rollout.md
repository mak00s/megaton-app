# Keyed repository hygiene rollout

## Purpose and limits

The purpose is to close the path by which CI can disclose the hygiene key.
Keyed CI detects findings after content reaches GitHub. The local pre-push
hook is the check before publication, and pre-commit gives earlier feedback.

The result job reports a detection outcome. A writer may be able to change
an ordinary PR workflow and produce a successful check with the same name.
The PR scan also cannot inspect the commit message GitHub creates at merge
time. The protected `main` push scan examines the published history afterward
and can catch findings in either case. The owner decides whether to require
the result check after testing its behavior on GitHub.

Code running as a local developer can read that developer's key file. This
includes hooks from the working branch. Separating the CI key does not close
that local disclosure path. Closing it requires moving private-identifier
checking outside the developer's authority, which is outside this rollout.

Separate keys let the owner retire or rotate one location's key without
interrupting the other locations. Anyone who obtains any one key can still
test guesses against its published denylist MACs. Previously published MACs,
including the `legacy` set, remain in Git history after retirement.

## What may be claimed, and when

- Say that the CI key is isolated only after both the `main` protection and
  the environment restriction have been verified on GitHub with the dummy
  trials below. Until then the keyed scan is "not established".
- Isolation does not make CI a pre-publication control, and it does not make
  merging safe by itself. While no trusted check can be enforced, keep the
  existing independent review and decide each merge individually.
- Run the same-name check trial only in an isolated trial with synthetic,
  non-sensitive content.
- A scan path that only a separate principal can run is a design option for
  later. Decisions on delegating pull requests to automation, or on adding
  credentials for it, wait until isolation has been demonstrated.

## Prerequisites

Confirm that `main` is the default branch and that its protection applies
to everyone who can write, including owners and automation. Verify that the
effective rules block direct pushes and that the existing required checks
apply. Keep the key-free required checks in place. Limit merges and branch
pushes during rollout to the reviewed changes and synthetic trials below.

On both development machines, check each clone used to publish this repo.

- Confirm that `git config --get core.hooksPath` resolves to the reviewed
  hooks and that both hooks are executable. Confirm that `origin` names the
  canonical repository and that the clone has full history.
- Check that the local hygiene key file exists, is readable by the intended
  account and has mode 600. Check metadata only and keep the value out of
  console output, logs and Git.
- In a disposable synthetic clone, verify that a reachable local origin
  produces the fetched SHA and that an unreachable origin stops pre-push
  even when an older `origin/main` is available. Verify that a synthetic
  outgoing commit with no ref pointing to it is scanned. Keep the production
  clone configuration intact.

## Remove the old secret, then land the workflow

1. The owner verifies and pins the Action revisions in `hygiene-keyed.yml` and
   the tag check to full commit SHAs. This can be reviewed in the rollout PR
   before any setting changes.
2. Delete the repository-level `REPOSITORY_HYGIENE_KEY` first. Before deleting,
   confirm that no runs using it are in progress or queued, and afterwards
   confirm that none remain. Do not put the old key in the environment. Until
   this deletion, any branch workflow can still request the old key, so do it
   before merging. Real keyed CI is down from this point through production
   verification. Keep the local keyed hooks and the key-free CI checks active.
   Workflow definitions that predate the rollout expect the key on pushes
   and same-repository PRs, and their hygiene job fails there until they
   include the new `main`. Before deleting, confirm that the rollout PR's own
   checks satisfy the existing merge conditions, then merge step 3 promptly.
3. Merge the reviewed workflows to `main` with `HYGIENE_TRUSTED_ACTORS` unset.
   A PR targeting `main` uses the base definition for `pull_request_target`.
   The new job retrieves its checker from the event's main SHA. The updated
   pre-push hook passes `--history-oid` only when the checker fetched from
   `main` supports it, so the rollout branch can be published with it. While
  `main` still serves the older checker, push only commits that a named
  local ref points to, because that checker scans refs and cannot be given
  a bare outgoing commit. Run the unreachable-commit check from the
  prerequisites after the new checker is on `main`.
4. Create the `repository-hygiene` environment. Choose selected deployment
   branches and tags and add one exact branch rule for `main`. Leave tag
   rules and required reviewers empty. Set `HYGIENE_TRUSTED_ACTORS` to a JSON
   array of exact GitHub logins after the dummy wiring below is ready.
5. For the synthetic HMAC trial, land a reviewed temporary change on
   `main` that wires the workflow to a separate environment-only secret name
   such as `REPOSITORY_HYGIENE_SMOKE_KEY` and a trusted test copy of the checker.
   Put the synthetic key-check MAC and synthetic denylist MAC in that copy.
   The scanner runs at the event's trusted main SHA, so MACs in a PR head
   cannot supply the fixture. Keep the production checker path intact for
   local hooks. Store a harmless dummy value matching the synthetic MACs,
   enable the allowlist and run the trials. Use no real key in these trials.

## Verify on GitHub

Record the run URL and job conclusions, the trusted main SHA, the current
PR head or push SHA, the scanned SHA if available, and the merge-box status.
For blocked jobs, record the deployment rule outcome. Record explicitly when
there is no run or scanned SHA. Verify that the main-only environment accepts
the trusted main jobs and blocks access by other refs.

| Trial | Expected result and evidence |
| --- | --- |
| Clean same-repository PR | The PR author, original actor and triggering actor are exact allowlist members. Both jobs succeed and the reported scanned SHA matches the current head. |
| New head after a passing run | Update the clean PR. The new head needs a new scan. A run whose fetched head differs from its event SHA fails. Record whether the merge box associates the result with the current head. |
| Synthetic secret pattern | Add a harmless string matching a secret pattern. The owner can add a reviewed test file in GitHub's editor because the local hook blocks its push. Keep secret-scanning protections enabled. Both jobs fail, and the scan reports the same one-line failure used for scan errors. |
| Synthetic HMAC identifier | Use only the synthetic identifier matching the dummy denylist, in content without a secret-pattern match. Verify with a clean control PR that the dummy key is accepted. The keyed scan fails for the synthetic identifier and the result job fails. |
| Non-main environment access | Use a probe targeting the environment on a branch push and a same-repository PR event. Reference only the dummy secret and log whether it is present. Record whether GitHub blocks the job or starts it with an empty secret. A present value fails the isolation trial. |
| Fork and missing allowlist | Check that a fork PR and an unset allowlist skip the keyed job and fail the result job. Record the merge-box outcome separately. |
| Malformed allowlist | Try malformed JSON, a JSON string containing the actor name, and an array with a non-string member. Validation fails before the scan step. For valid strings, verify that an exact match passes and a substring does not. |
| Rerun | Rerun an eligible PR once as an allowlisted actor and once as an unlisted actor. Record the original and rerun actors and the job conclusions. The unlisted rerun fails validation before the scan step, the only step given the key. Rerunning with a changed PR head must fail the SHA comparison. |
| Tag push | Use a synthetic tag on a commit already in `main`. The key-free ancestry check runs and the keyed workflow does not run for the tag. Try an environment probe referencing only the dummy secret on the tag push and record whether it is blocked or receives an empty value. A present value fails the isolation trial. |
| Same check name from a PR workflow | In a synthetic PR, have an ordinary PR job report success under the result job's name while the trusted scan has no successful result. Record the check origins and whether GitHub permits merging. This tests the limits of check enforcement. |
| Failure, cancellation or no run | Record GitHub's handling of a failed scan, a cancelled run and an absent check. Confirm the result job follows the keyed outcome on a normal `main` push produced by an approved merge. |

Run the clean and new-head trials before introducing synthetic findings.
Close trial PRs and delete trial branches and tags before unrelated scans.
The scanner covers all fetched history. Decide whether to require the result
job only after production is verified in step 6. If the owner elects to
require it, verify it against the current PR head while keeping existing
required checks. Forks and unlisted participants need a reviewed
same-repository PR route if that requirement blocks their merges.

## Step 6. Activate separate keys after the dummy trials pass

- **6.1** Remove the synthetic checker, trial workflow wiring and dummy
  secret. Close trial PRs, delete trial branches and tags, and confirm each
  removal. Verify that `main` once again holds the production workflow and
  that branch protection and the environment restriction are effective.
- **6.2** Under owner control, generate three independent keys, one each for
  CI and the two development machines. Generate and keep each key where it
  will be used. For CI, keep the value under owner control until installing
  it as the environment secret. Keep each development key on its own machine
  and never copy keys between locations. From the same authorized private
  identifier source, generate a key-check MAC and the complete denylist MACs
  for each key. Only the generated MACs go into Git.
- **6.3** Review and merge a PR that retains the existing `legacy` set and
  adds the three new sets, for example `ci`, `dev-a` and `dev-b`. Run
  `python3 tools/check_repository_hygiene.py --list-denylist-sets` and
  confirm visually that all sets have the same count. Compare each generated
  set with its reviewed source output as well. Equal counts alone cannot
  establish that the input identifiers were identical. The local hooks can
  still use `legacy` during this stage. Real keyed CI is still unavailable.
- **6.4** With synthetic keys in a local test, confirm that a key matching
  none of the sets fails. Then install the CI key only as the environment
  secret `REPOSITORY_HYGIENE_KEY`. Keep the repository secret absent. Confirm
  a successful keyed run for the current `main` SHA and a clean eligible PR.
- **6.5** Replace the key file on one development machine at a time. On each,
  run the publication checks with the published checker and confirm that the
  default output reports the expected set. Record the `main` SHA for each
  location and verify that CI and both machines use the same published
  checker, each with the set matching its own key.
- **6.6** Once all three locations pass with their new keys, review and merge
  a PR that removes `legacy`. Retire the old key everywhere and keep no
  backup copies of the old key files. Verify a fresh CI run and local checks
  after removal.

Record the start of the keyed CI outage when the old secret is deleted.
When production is verified, record the end of the outage and how merges
were decided during it.

Local test results cover the checker and the workflow wiring only. CI
isolation and required-check behavior are established by the trials above.

| Stage | Keyed CI | Location of the real CI key | Local coverage |
| --- | --- | --- | --- |
| Before step 2 | Old runs can use the repository key from any branch. | Old repository secret. | Existing local checker and key. |
| Step 2 through 6.3 | Real keyed CI is unavailable. Only synthetic scans run during dummy trials. | Absent from GitHub after deletion. | Both clones use `legacy` with the published checker. |
| Steps 6.4–6.5 | Eligible `main` and PR runs use the new CI set. | Environment only. | Each clone moves from `legacy` to its own set independently. |
| Step 6.6 complete | Eligible `main` and PR runs use the CI set. | Environment only. | Both clones use their own sets. The checker no longer accepts the old key. |

## Rotate one location or update the identifier list

To rotate one location, generate a new key and a new set for that location.
Review and merge a PR adding the replacement under a distinct name while
retaining the old set. Switch only that location's key, verify its scan with
the published checker, then review and merge removal of its old set. The other
locations continue using their own keys and sets.

When adding a private identifier, regenerate its MAC in **every** active set
from the same authorized private source. A location with a missing MAC will
miss the identifier. Use `--list-denylist-sets` to compare counts and review
the generated output for each set before merging.

The tag ancestry job runs after publication. It checks reachability from
`main` without a key. It does not establish the scan result of a commit.

## Stop if verification fails

If environment isolation, keyed detection or production verification fails,
treat keyed CI as unestablished and pause the rollout. The owner decides how
to recover. Keep the old repository secret absent. A same-name check that
allows merging is evidence about merge enforcement for the owner to record
and consider separately.
