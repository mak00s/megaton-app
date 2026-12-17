# Keyed repository hygiene rollout

## Current state

Steps 1–4 are complete. The workflow with pinned Actions is on `main`,
the old repository secret has been deleted, and the environment is
restricted to `main`. The environment has no secret and the allowlist is
unset. Keyed CI is suspended. The current keyed workflow failure on `main`
is expected. Resume at step 5 with dummy values.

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

## Step 5. Run the dummy trials

Land a reviewed temporary change on `main` that wires the workflow to a
separate environment-only secret such as `REPOSITORY_HYGIENE_SMOKE_KEY`
and a trusted test copy of the proposed checker. Use the generator with
synthetic identifiers and a dummy key of at least 32 bytes, and give the
fixture set the name `ci`. Run the trial scan with `--expect-set ci`.
The scanner runs at the event's trusted main SHA, so the fixture belongs
on `main`. Preserve the production checker path for local hooks. Install
the harmless dummy value matching the synthetic MACs and set
`HYGIENE_TRUSTED_ACTORS` to a JSON array of the exact GitHub logins for
the trial. Keep these trials synthetic.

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
- **6.2** Prepare three independent keys under owner control for `ci`,
  `dev-a` and `dev-b`. Use private files outside the worktree, with each
  key destined only for its assigned location. Run the generator once
  with the complete authorized private identifier list and all three key
  files, as shown below. Choose one public list version and retain the
  generator's summary of names, counts and version as rollout evidence.
- **6.3** Review and merge a PR that keeps `legacy` marked as retiring,
  adds the three generated sets, and runs the production CI scan with
  `--expect-set ci`. On the merged `main` checkout rerun the generator
  with `--verify` and the same inputs. Require `PASS` for all three sets
  and compare the version and counts with `--list-denylist-sets`. Real
  keyed CI remains unavailable at this stage.
- **6.4** Install the CI key only in the environment as
  `REPOSITORY_HYGIENE_KEY`. Set the reviewed `HYGIENE_TRUSTED_ACTORS`
  allowlist again after the dummy trial. Confirm a successful keyed scan
  for the current `main` SHA and a clean eligible PR. CI requires the
  `ci` set and rejects the `legacy` key.
- **6.5** Switch one development machine at a time. Replace its key file
  and write its assigned set name on one line in `repository-hygiene.set`
  beside it. Run the publication checks with the published checker and
  confirm that the default output reports the expected set and list version.
  In each direction, use the peer machine's actual installed key **on that
  peer** with `--expect-set` set to the first machine's selector value.
  Confirm the mismatch fails. This tests each actual key against the other
  actual selector while keeping key files on their assigned machines.
  Record the `main` SHA used by all three locations.
- **6.6** Confirm all three locations run the published checker with their
  own set. Review and merge a PR that removes `legacy`. Confirm once
  that the retired key is rejected by the published checker, without
  showing its value, and remove the old key files and any backups under
  owner control.

From 6.3 until 6.6, routine local checks can accept `legacy` only on
machines where `repository-hygiene.set` is still absent. The hooks use
`--allow-retiring-set` there for the transition. Once the selector is in
place, the hook supplies `--expect-set` and no retirement override.

Run the generator from the checkout that will receive the definitions.
Use one identifier per line in a UTF-8 file and UTF-8 key files containing
at least 32 bytes per key after trimming whitespace. Use public set names
and versions. The generator writes a Python mapping to standard output.
Add its entries under `DENYLISTS` and retain the retiring entry until 6.6.
Add `--verify` to the same command after merging to compare the requested
published sets with the source, including exact membership and list version.

```sh
python3 tools/generate_hygiene_denylists.py \
    --identifiers /private/input/identifiers.txt --list-version 2027-01-01.1 \
    --key ci=/private/keys/ci --key dev-a=/private/keys/dev-a --key dev-b=/private/keys/dev-b
```

Record the start of the keyed CI outage when the old secret is deleted.
When production is verified, record the end of the outage and how merges
were decided during it.

Local test results cover the checker and the workflow wiring only. CI
isolation and required-check behavior are established by the trials above.

| Stage | Keyed CI | Location of the real CI key | Local coverage |
| --- | --- | --- | --- |
| Step 5 through 6.2 | Real keyed CI is unavailable. Only synthetic scans run during dummy trials. | Absent from GitHub. | Both clones use the existing local key with the published checker. |
| Step 6.3 | Real keyed CI is unavailable. | Absent from GitHub. | A clone without a selector can use the retiring `legacy` set. |
| Steps 6.4–6.5 | Eligible `main` and PR runs require the `ci` set. | Environment only. | Each clone moves from `legacy` to its own set and selector independently. |
| Step 6.6 complete | Eligible `main` and PR runs use the CI set. | Environment only. | Both clones use their own sets. The checker no longer accepts the old key. |

## Rotate one location or update the identifier list

When the identifier list changes, advance the public list version and
regenerate **all** active sets in one run from the complete private source.
Review and merge them together, then run `--verify` on the published checker.
This checks exact membership as well as the version.

For a key-only rotation, generate the full batch from the same source and
list version, with the new key for the rotating location and the existing
inputs for the others. Regenerate and review only the changed set in the PR.
Verify that the other sets match the generated batch. Coordinate replacement
of the selected set and its location's key so that any mismatch fails closed
only there. Verify the updated sets with `--verify` after merging and run the
affected location's check with its explicit expected set.

The tag ancestry job runs after publication. It checks reachability from
`main` without a key. It does not establish the scan result of a commit.

## Stop if verification fails

If environment isolation, keyed detection or production verification fails,
treat keyed CI as unestablished and pause the rollout. The owner decides how
to recover. Keep the old repository secret absent. A same-name check that
allows merging is evidence about merge enforcement for the owner to record
and consider separately.
