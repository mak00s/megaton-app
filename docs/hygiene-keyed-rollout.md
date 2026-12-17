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
the harmless dummy value matching the synthetic MACs. Set
`HYGIENE_TRUSTED_ACTORS` as a **repository Actions variable** containing a
JSON array of the exact GitHub logins for the trial. The job condition
reads this variable before entering the environment. The settings change
does not trigger a run. Use an approved `main` update and a fresh event
on the trial PR. Compare the trusted and scanned SHAs with the events.
Keep these trials synthetic.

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
| Synthetic HMAC identifier | First verify that a clean control PR passes with the same dummy key and trusted checker SHA. Clean up that trial's refs. Then add only the synthetic HMAC identifier to the equivalent clean content in a fresh PR. The keyed scan and result job fail. Record both runs and confirm they used the same trusted SHA. |
| Non-main environment access | Use a probe targeting the environment on a branch push and a same-repository PR event. Reference only the dummy secret and log whether it is present. Record whether GitHub blocks the job or starts it with an empty secret. A present value fails the isolation trial. |
| Fork and missing allowlist | Check that a fork PR and an unset allowlist skip the keyed job and fail the result job. Record the merge-box outcome separately. |
| Malformed allowlist | Try malformed JSON, a JSON string containing the actor name, and an array with a non-string member. Validation fails before the scan step. For valid strings, verify that an exact match passes and a substring does not. |
| Rerun | Rerun an eligible PR once as an allowlisted actor and once as an unlisted actor. Record the original and rerun actors and the job conclusions. The unlisted rerun fails validation before the scan step, the only step given the key. Rerunning with a changed PR head must fail the SHA comparison. |
| Tag push | Use a synthetic tag on a commit already in `main`. The key-free ancestry check runs and the keyed workflow does not run for the tag. Try an environment probe referencing only the dummy secret on the tag push and record whether it is blocked or receives an empty value. A present value fails the isolation trial. |
| Same check name from a PR workflow | In a synthetic PR, have an ordinary PR job report success under the result job's name while the trusted scan has no successful result. Record the check origins and whether GitHub permits merging. This tests the limits of check enforcement. |
| Failure, cancellation or no run | Record GitHub's handling of a failed scan, a cancelled run and an absent check. Confirm the result job follows the keyed outcome on a normal `main` push produced by an approved merge. |

Run the clean and new-head trials before introducing synthetic findings.
After each trial, close its PRs and remove its branch and tag refs before
starting the next trial. Confirm those refs are absent from the next scan's
fetched history. Keep the reviewed checker SHA and dummy key fixed between
the clean HMAC control and the identifier-only trial. The scanner covers
all fetched history. Decide whether to require the result
job only after production is verified in step 6. If the owner elects to
require it, verify it against the current PR head while keeping existing
required checks. Forks and unlisted participants need a reviewed
same-repository PR route if that requirement blocks their merges.

## Step 6. Activate separate keys after the dummy trials pass

- **6.1 — PR A.** Remove the dummy secret, synthetic checker, trial wiring
  and refs, then recheck branch protection and the environment restriction.
  Review and merge the checker and generator, updated hooks, CI's
  `--expect-set ci`, and this runbook while `DENYLISTS` contains only
  `legacy`. CI remains suspended pending its new set and key.
  Immediately after the merge, pause pushes from each development clone
  until it has incorporated `main` to update the hooks, refreshed
  `origin/main`, and passed a local check with the expected checker SHA,
  set and list version. With the pre-rollout hooks, pre-push fetches the
  new checker and stops on `legacy` because it cannot opt in to the
  retiring set. A stale pre-commit can still pass against an older
  `origin/main`.
- **6.2 — Generate and verify from reviewed main.** Export the freshly reviewed
  `main` SHA into an owner-only environment inaccessible to development
  accounts, including accounts running Agents and development hooks.
  Keep the private identifier list and all three keys there for generation
  and verification. Run no development clone hooks in that environment.
  Use an export without active Git hooks and run the generator with
  `python3 -I`. It loads its sibling checker from that export for MAC
  and identifier logic. Keep the generator, its checker, and their
  dependencies from the same reviewed SHA. Never use an unmerged
  worktree's generator or import its checker for private inputs.
  Prepare the three keys for `ci`, `dev-a` and `dev-b` inside the owner-only
  environment. Use those keys there for generation and verification.
  Record the reviewed SHA and return only the public JSON and a
  non-sensitive summary to development. Keep the existing development
  keys in service through PR B so its push checks can use `legacy`.
  Install the new keys in steps 6.4 and 6.5.
- **6.3 — PR B.** Apply the JSON to the marked block, explicitly retaining
  `legacy`. Before applying, confirm the target is the checker file in the
  intended development clone. Check that the PR B diff is confined to the marked block.
  Before merging, export the checker at the candidate SHA with
  `git show "${candidate_sha}:tools/check_repository_hygiene.py" > candidate-checker.py`.
  Transfer that file to the owner-only environment as **data** and verify
  it with PR A's reviewed tools using `--candidate` and
  `--keep-set legacy`. Require a pass for every set. A verification pass
  covers the marked block. Check the rest of the diff separately. Repeat
  the export and verification for the merged `main` SHA.
- **6.4 — Activate CI.** Install the CI key only in the environment as
  `REPOSITORY_HYGIENE_KEY`. Set the reviewed `HYGIENE_TRUSTED_ACTORS`
  repository Actions variable. These settings do not start a run.
  Use an approved `main` update and a fresh event on an eligible PR
  to verify CI. Record and compare both trusted and scanned SHAs with
  the events. CI requires `ci` and rejects the `legacy` key.
- **6.5 — Switch one development machine at a time.** Install only that machine's key
  file and write its assigned set on one line in
  `~/.config/megaton-app/repository-hygiene.set`. This selector location
  stays fixed when the key path is overridden. Run publication checks
  and record the expected set, list version and checker SHA. In each
  direction, use the peer machine's actual installed key **on that peer**
  with `--expect-set` set to the first machine's actual selector value.
  Confirm rejection without moving or displaying either key.
- **6.6 — Retire legacy.** After all three locations work with their own
  sets, review and merge a data-only PR removing `legacy`. Apply the
  JSON with `--drop-set legacy` and verify the resulting candidate
  before and after merging, this time with no retirement exemption.
  Confirm rejection of the retired key once and retire its old files
  and backups under owner control.

Between PR A and retirement, routine local checks allow `legacy` only
where the fixed selector file is absent. A selector makes the hook
require the named active set. The checker accepts a retiring key only with
`--allow-retiring-set` and without an expected set. Record the keyed CI outage from deletion of the old
repository secret through successful production verification, including how
merges were decided during the outage.

### Generation, application and verification

Use UTF-8 for the private identifier list (one identifier per line) and key
files (at least 32 bytes after trimming). Keep the private inputs and the
new JSON output path outside the exported tree and inside owner-controlled
storage. The tool rejects private inputs in the export it runs from.
Enforce separation from other clones through owner-only storage and
account permissions. Run this in the isolated reviewed export:

```sh
python3 -I tools/generate_hygiene_denylists.py \
    --identifiers /private/input/identifiers.txt --list-version 2027-01-01.1 \
    --key ci=/private/keys/ci --key dev-a=/private/keys/dev-a --key dev-b=/private/keys/dev-b \
    --output /private/output/hygiene-sets.json
```

For PR B, use only the public JSON and the candidate path. This command
does not load the checker or read any private input:

```sh
python3 -I /reviewed/export/tools/generate_hygiene_denylists.py \
    --apply /private/output/hygiene-sets.json --checker tools/check_repository_hygiene.py \
    --keep-set legacy
```

Specify `--keep-set` or `--drop-set` for every installed set missing from
the JSON. To verify, return to the reviewed export, use the same private input
arguments as for generation, and replace `--output <path>` with
`--verify --candidate <path>`. During PR B add `--keep-set legacy` to exempt
the retiring set. Verification parses just the candidate's marked
assignment as literal data and does not execute the candidate Python.
It checks every registered set, including retirement flags, list versions
and exact MAC membership. For explicitly named retiring sets without
a supplied key, it requires an exact match with the trusted checker.

| Stage | Keyed CI | Local coverage |
| --- | --- | --- |
| Step 5 and PR A | Only synthetic trial runs. | Existing local keys continue working. New hooks permit `legacy` while the selector is absent. |
| Generation and PR B | Real keyed CI remains suspended. | The published checker gains the new sets. Clones without a selector still accept `legacy`. |
| CI activation and development switch | Eligible events require the `ci` set. | Each clone moves from `legacy` to the set in its own selector. |
| Legacy retirement | Eligible events require the `ci` set. | Both clones use their own sets. The old key is rejected. |

## Rotate one location or update the identifier list

For a list change, use the two-PR separation between trusted code and MAC
data. Advance the public list version and regenerate all active sets in
one isolated run from the complete private source. Apply and verify the
candidate before and after merging. For a key-only rotation, regenerate
the full batch at the same list version using a new key for the rotating
location. Review the intended set change and verify other sets against
the same batch. Coordinate the published data change with the key switch
at that one location. Published MACs, including prior versions, remain
in history.

The tag ancestry job runs after publication. It checks reachability from
`main` without a key. It does not establish the scan result of a commit.

## Stop if verification fails

If environment isolation, keyed detection or production verification fails,
treat keyed CI as unestablished and pause the rollout. The owner decides how
to recover. Keep the old repository secret absent. A same-name check that
allows merging is evidence about merge enforcement for the owner to record
and consider separately.
