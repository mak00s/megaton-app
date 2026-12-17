# Keyed repository hygiene rollout

## Current state

Steps 1–4 are complete. The workflow with pinned Actions is on `main`,
the old repository secret has been deleted, and the environment is
restricted to `main`. The environment has no secret and the allowlist is
unset. Keyed CI is suspended. The current keyed workflow failure on `main`
is expected. Resume at step 5 by merging PR A.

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
- Treat CI key isolation and key cutover as complete only after all three
  conditions are met:
  1. Run the applicable GitHub trials in step 6 and save the evidence.
  2. Remove the retiring set and verify that the old key is rejected.
  3. Verify each machine with its expected set and record the set name
     and the reviewed `main` SHA it used.
- Record the rollout as a migration until the retiring set is removed.
  For routine checks during migration, only local checks on machines
  still awaiting their switch may accept the retiring set. Step 7.5
  uses a controlled before-and-after check to document retirement.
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

## Step 5. Merge PR A

Review and merge the checker, generator, hooks, CI's `--expect-set ci`
and this runbook. The registry must contain only `legacy` at this point.
Leave the existing `legacy` data as-is and keep real keys and MACs of the
new private list out of PR A.
Keep the key-free checks active. Keyed CI stays suspended until a matching
`ci` set and key are present. Treat an unconfigured, skipped or unrun
keyed check as unverified.

After the merge, pause pushes from each development clone until it has
incorporated `main` to update the hooks, refreshed `origin/main`, and
passed a local check. Record the checker SHA, selected set and list
version. With the pre-rollout hooks, pre-push fetches the new checker
and stops on `legacy` because it cannot opt in to the retiring set.
A stale pre-commit can still pass against an older `origin/main`.

## Step 6. Rehearse with a dummy CI key

1. Follow the generation workflow in step 7.1 using a reviewed export of
   `main` after PR A. Use a harmless random dummy key of at least 32 bytes
   after trimming and two or three invented identifiers. Use a trial
   list version and generate JSON for the `ci` set only.
2. Open a data-only trial PR. Follow step 7.2 to apply the JSON with
   `--keep-set legacy`, verify the exported candidate with
   `--verify --candidate`, and confirm that the diff is confined to the
   marked block. Merge the trial PR and verify the merged candidate.
3. Install the dummy key as the environment secret `REPOSITORY_HYGIENE_KEY`.
   Set `HYGIENE_TRUSTED_ACTORS` as a repository Actions variable containing
   a JSON array of exact GitHub logins for the trial. The settings change
   does not trigger a run. Use an approved `main` update and a fresh event
   on a clean same-repository PR. Confirm that the clean control passes
   before proceeding through the other trials one at a time.
4. After the trials pass, delete the dummy environment secret, close the
   trial PRs, delete their branches and tags, and confirm the cleanup. Remove any
   temporary trial allowlist entries. Leave the synthetic `ci` data in
   `main` until PR B replaces that same set with production data. If any
   trial fails, stop before creating or installing real keys or
   proceeding with PR B. Keep the old repository secret absent.

### Trial evidence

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
| Synthetic HMAC identifier | First verify that a clean control PR passes with the same dummy key and trusted checker SHA. Clean up that trial's refs. Then add only a synthetic identifier from the trial list to the equivalent clean content in a fresh PR. The synthetic `ci` set is already on `main`. The keyed scan and result job fail. Record both runs and confirm they used the same trusted SHA. |
| Key for a different location | Local synthetic tests cover rejection when a key for a set such as `dev-a` is used with `--expect-set ci`. A GitHub trial is optional. If run, add the alternate synthetic set at the same trial list version through the same data-only process. Confirm its dummy key fails in the environment, then restore the trial `ci` key. |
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
fetched history. Restore the known-good allowlist and dummy `ci` key after
any trial that changes them. Keep the reviewed checker SHA and dummy key
fixed between the clean HMAC control and the identifier-only trial.
The scanner covers all fetched history. Decide whether to require the result
job only after production is verified in step 7. If the owner elects to
require it, verify it against the current PR head while keeping existing
required checks. Forks and unlisted participants need a reviewed
same-repository PR route if that requirement blocks their merges.

## Step 7. Generate and activate the production keys

### 7.1 Generate and verify from reviewed main

By default, generate and verify in an owner-only environment inaccessible
to development accounts, such as a dedicated OS user. Keep the canonical
identifier list and all three generation keys there, including after the
rollout. The retention supports verification before and after retiring
`legacy`, future key rotations and identifier updates. A compromise of
that storage exposes the list and all three keys.

Before placing any real inputs there, use dummy values to verify the
boundary from the ordinary development account that runs automation.
Record the account roles and the outcome of each check:

1. The development account cannot read the dummy list, generation key
   files or temporary files.
2. It cannot act with the owner environment's privileges through
   `sudo`, shared groups, writable executables or configuration, SSH keys,
   or equivalent access routes available in the deployment.
3. It cannot modify the exported scripts from the reviewed `main` SHA.

Treat the environment as isolated only after these checks pass. Keep real
inputs out if any check fails. Export the reviewed `main` SHA without
hooks and run the generator with
`python3 -I` inside the verified environment. The checker alongside it
supplies the MAC and identifier logic. Record the trusted SHA, set names,
counts and list version. Return only the public JSON and a non-sensitive
summary to development. The owner provisions the CI key in the GitHub
environment and each machine's key on its assigned machine.
After provisioning, remove handoff files and other temporary copies
outside the owner-only environment. Keep the canonical inputs in the
owner-only storage.

#### Explicit owner exception

A directory under the same account as development is an exception that
requires an explicit owner decision. Record the decision and its reason
before proceeding. Code running as that account can obtain **all three new
keys at once** while the temporary inputs are present. Deleting temporary copies cannot recover
keys already obtained. Access to all three new keys is an additional
exposure beyond the existing access to one old key.

If the owner approves this exception, use all of the following controls.

- Create a fresh owner-protected directory outside every clone. Set its
  mode to `700` and use `umask 077`. In it, use `git archive` to extract
  the reviewed `main` SHA into a separate export. Keep the private
  inputs and output outside the export but within owner-controlled
  storage. Use `python3 -I` from the export and run no development hooks.
- Keep the temporary inputs available through both candidate verifications
  in step 7.5, before and after the retirement PR merges. Provision each
  key directly at its assigned destination.
- After both verifications, remove the temporary key copies, return the
  identifier input to owner-controlled storage and remove the temporary
  directory. The generation host retains only its assigned installed key,
  if any. Keep this same-account directory out of long-term storage.

From a trusted clone, export the reviewed SHA with the shell's pipeline
failure checking enabled. The example assumes `reviewed_export` is a new
path under the protected working directory.

```bash
(
    set -eo pipefail
    umask 077
    mkdir -m 700 "$reviewed_export"
    git archive "$reviewed_sha" tools/generate_hygiene_denylists.py tools/check_repository_hygiene.py |
        tar -x -C "$reviewed_export"
)
```

Prepare separate keys for `ci`, `dev-a` and `dev-b`. Keep the existing
development keys in service through PR B so its push checks can use
`legacy`. Install the new keys only in steps 7.3 and 7.4.

### 7.2 Apply and verify PR B

Before applying, confirm that the target is the intended development
clone's checker. Apply the public JSON to the marked block, explicitly
retaining `legacy`. The incoming production `ci` replaces the synthetic
`ci` of the same name. Remove any additional trial set explicitly with
`--drop-set`. Check that PR B's diff is confined to the marked block.

Before merging, export the checker at the candidate SHA with
`git show "${candidate_sha}:tools/check_repository_hygiene.py" > candidate-checker.py`.
Bring that candidate into the trusted generation environment as data.
Use the reviewed generator with `--verify --candidate` and
`--keep-set legacy`. Require a pass for every registered set. Verification
rejects remaining synthetic MACs in `ci` and extra trial sets. Its pass
covers the marked block, so review the rest of the diff separately.
Repeat the export and verification for the merged `main` SHA.

### 7.3 Activate CI

Install the CI key only in the environment as `REPOSITORY_HYGIENE_KEY`.
Set the reviewed `HYGIENE_TRUSTED_ACTORS` repository Actions variable.
These settings do not start a run. Use an approved `main` update and a
fresh event on an eligible PR to verify CI. Record the trusted and scanned
SHAs and compare them with the events. CI requires `ci` and rejects the
`legacy` key.

### 7.4 Switch one development machine at a time

On the machine that will record the legacy rejection in 7.5, first move
the old key file to a protected path on the same machine (owner-only
permissions, outside any working tree) instead of overwriting it. Section
7.5 points `REPOSITORY_HYGIENE_KEY_FILE` at that path for the check before
and after the merge, and the file is deleted there. On other machines the
old key file is replaced.

Install only that machine's key file and write its assigned set on one
line in `~/.config/megaton-app/repository-hygiene.set`. This selector
location stays fixed when the key path is overridden. Run publication
checks and record the set, list version and checker SHA. In each
direction, use the peer machine's installed key **on that peer** with
`--expect-set` set to the first machine's selector value. Confirm
rejection while keeping both keys on their assigned machines.

### 7.5 Retire legacy

After all three locations work with their own sets, prepare a data-only PR
removing `legacy`. Apply the JSON with `--drop-set legacy` and run
`--verify --candidate` before and after merging, using the retained
identifier list and all three active keys. Omit the retirement exemption.

Immediately before the merge, use the reviewed `main` checker to scan a
clean file under owner control with `--text-file` and `--allow-retiring-set`.
Point `REPOSITORY_HYGIENE_KEY_FILE` at the old key. Unset
`REPOSITORY_HYGIENE_KEY` and `REPOSITORY_HYGIENE_EXPECT_SET` and leave out
`--expect-set`. Record the successful scan, selected `legacy` set and
checker SHA. After the merge, use the new `main` checker with the same
key file, clean file and settings. Record the new SHA and the key mismatch.
This paired check distinguishes retirement from a missing key or a different
expected-set setting. Then retire the old key files and backups under
owner control.

Between PR A and retirement, routine use of `legacy` is limited to local
checks on machines awaiting their switch. Leave the selector absent on those
machines until they switch. Once the selector is in place, the hook
requires the named active set. The checker accepts a retiring key only
with `--allow-retiring-set` and without an expected set. Record the keyed CI
outage from deletion of the old repository secret through successful
production verification, including how merges were decided during it.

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

For the trial data PR and PR B, use only the public JSON and the candidate
path. This command treats the checker as data and requires no private inputs:

```sh
python3 -I /reviewed/export/tools/generate_hygiene_denylists.py \
    --apply /private/output/hygiene-sets.json --checker tools/check_repository_hygiene.py \
    --keep-set legacy
```

An incoming set replaces the installed set with the same name. Specify
`--keep-set` or `--drop-set` for every installed set missing from the JSON.
For verification, return to the reviewed export, use the same private input
arguments as for generation, and replace `--output <path>` with
`--verify --candidate <path>`. In the trial data PR and PR B, add
`--keep-set legacy` to check the retiring set against the trusted checker
without supplying its key. Verification parses just the candidate's marked
assignment as literal data and does not execute the candidate Python.
It checks every registered set, including retirement flags, list versions
and exact MAC membership. For explicitly named retiring sets without
a supplied key, it requires an exact match with the trusted checker.

| Stage | Keyed CI | Real keys | Local coverage |
| --- | --- | --- | --- |
| 5. PR A | Suspended. | The existing retiring key is used only for local checks. | Resume pushes after updating and verifying each clone. |
| 6. Dummy trials | Uses the synthetic `ci` set and dummy environment key during trials. Returns to suspended after cleanup. | No production CI or development keys are created for the trials. | Updated clones can still use `legacy` while the selector is absent. |
| 7.1–7.2. Generate and merge PR B | Suspended until the production key is installed. | New keys are held in the owner-controlled generation location. | Local checks continue with `legacy`. |
| 7.3. Activate CI | Eligible events require the production `ci` set. | CI key in the environment. Development keys await provisioning. | Local checks continue with `legacy` until the switch. |
| 7.4. Switch development keys | Eligible events require the production `ci` set. | Each development key is installed on its assigned machine. Owner-only storage retains the verification inputs. Under the same-account exception, keep the temporary inputs through step 7.5. | Each clone uses its own set after switching. |
| 7.5. Retire legacy | Eligible events require the production `ci` set. | The owner-only canonical inputs remain available. For the same-account exception, clean up the temporary inputs after retirement verification. | Both clones use their own sets. Close the migration record after verifying rejection of the old key and the completion conditions above. |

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

## Publish PR bodies and comments

Save the exact draft body or comment to a file. Use the reviewed
`origin/main` checker and a valid local key at every stage. Stop
publication if the draft passes only without a key.

**Before PR A merges.** From the development clone, take the reviewed
checker from `origin/main`. Use a new private temporary Git repository
outside the clone, without hooks, and stage only the exact draft. In this
example, `draft_repo` is a new absolute path outside the repository and
`draft_file` is the absolute path to the draft.

```bash
(
    set -eo pipefail
    umask 077
    checker=$(git show refs/remotes/origin/main:tools/check_repository_hygiene.py)
    mkdir -m 700 "$draft_repo"
    git -C "$draft_repo" init -q --template=
    cp "$draft_file" "$draft_repo/draft.txt"
    git -C "$draft_repo" -c core.hooksPath=/dev/null add -- draft.txt
    git -C "$draft_repo" show :draft.txt | cmp - "$draft_repo/draft.txt"
    cd "$draft_repo"
    printf '%s\n' "$checker" | "${REPOSITORY_HYGIENE_PYTHON:-python3}" -I - --staged
)
```

**After PR A merges, before that machine switches.** From the development
clone, use the `hygiene_check` wrapper from [Publication Safety Checks](USAGE.md#publication-safety-checks).
Run with the retiring key and omit the expected set in both the arguments
and the environment.

```sh
(
    unset REPOSITORY_HYGIENE_EXPECT_SET
    hygiene_check --allow-retiring-set --text-file "$draft_file"
)
```

**After that machine switches.** Use the same wrapper with the assigned set.

```sh
hygiene_check --expect-set "$assigned_set" --text-file "$draft_file"
```

For an authorized publication, pass the exact checked file to the
publishing command with `--body-file`. Before PR A that file is
`$draft_repo/draft.txt`. After publication, retrieve the raw body or
comment and compare it with the checked file. Stop if they differ.
Repeat the check, publication and readback for every body edit and
every new comment.

## Stop if verification fails

If environment isolation, keyed detection or production verification fails,
treat keyed CI as unestablished and pause the rollout. After a dummy-trial
failure, stop before creating or installing real keys or proceeding with PR B.
Clean up the dummy secret and trial refs. The owner decides how to recover.
Keep the old repository secret absent. A same-name check that allows
merging is evidence about merge enforcement for the owner to record and
consider separately.
