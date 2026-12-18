# Keyed repository hygiene rollout

## Purpose and limits

Keyed CI detects findings only after a push to `main`, when it scans the
published history. It does not run for PRs, so there is no keyed CI gate
before merging. The local pre-push hook checks content before publication.
The key-free Tests workflow checks for secret patterns on pushes and PRs,
and the local pre-commit hook gives earlier feedback.

GitHub restricts `pull_request_target` by default in public repositories.
Keep that restriction in place. The keyed result job only appears on
`main` pushes and cannot serve as a required PR check. Do not require it.

Code running as a local developer can read that developer's key file. This
includes hooks from the working branch. Separating the CI key does not close
that local disclosure path. Closing it requires moving private-identifier
checking outside the developer's authority, which is outside this rollout.

Separate keys let the owner retire or rotate one location's key without
interrupting the other locations. Anyone who obtains any one key can still
test guesses against its published denylist MACs. Previously published MACs,
including the `legacy` set, remain in Git history after retirement.

## Current state

Steps 1–5 are complete. The per-location key support and the workflow
with pinned Actions are on `main`. The old repository secret was deleted,
and the `repository-hygiene` environment was created with a `main`-only
restriction. The environment secret is unset, so keyed CI is suspended.
In GitHub trials, PR events failed at startup under the public-repository
restriction, while `main` push runs started. Begin step 6 after the
push-only workflow reaches `main`.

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
- Keep the existing independent review and decide each merge individually.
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
   after trimming and two or three invented identifiers. Use a trial list
   version and generate JSON for the `ci` set only.
2. Open a data-only trial PR. Follow step 7.2 to apply the JSON with
   `--keep-set legacy`, verify the exported candidate with
   `--verify --candidate`, and confirm that the diff is confined to the
   marked block. Merge the trial PR while the environment secret is absent.
   Verify the merged candidate. On the push from this merge, the scan step
   must run with an empty key and the keyed scan and result jobs must fail. Do not install the
   dummy key until this failure is recorded. A skipped keyed job or a
   missing result job fails the trial.
3. Install the dummy key as the environment secret `REPOSITORY_HYGIENE_KEY`.
   The settings change does not trigger a run, and direct pushes to `main`
   are blocked. For the clean control, merge a harmless documentation-only
   PR through the normal checks, independent review and approval, and
   record the new push SHA and both job conclusions. After it passes, run
   the environment and result-job trials. Use a second harmless PR merge
   for the cancellation trial. Run the HMAC detection trial last with the
   same dummy key and synthetic `ci` set. Invented identifiers are single
   long words without separators that cannot occur in the private list.
4. After the trials, delete the dummy environment secret, close any open
   trial PRs, delete their branches and tags, and confirm the cleanup.
   Leave the synthetic `ci` set in `main` until PR B replaces it with
   production data. Proceed to production cutover after the trials pass.
   If a trial fails, follow the stop conditions below. Keep the old
   repository secret absent.

The workflow no longer uses `HYGIENE_TRUSTED_ACTORS`. If the variable
still exists, the owner may remove it.

### Trial evidence

Record the run URL and job conclusions, the push SHA, and the reported
trusted and scanned SHAs when available. For blocked jobs, record the
deployment rule outcome. Record explicitly when a run or a SHA is absent.

Classify every keyed run as exactly one of five states:

- not run: no run exists, the run failed at startup, or the keyed job was
  skipped or blocked. Record GitHub's stated reason.
- missing key: the scan step ran with an empty key and failed.
- incomplete scan: the scan step ran with a nonempty key that matched no
  set or not the expected set, or the checker stopped on an error.
- detection failure: the scan step ran with a matching key and reported
  a finding.
- scan success: the scan step ran with a matching key and passed.

Only the last state is a verified scan.

CI prints the same summary line for a missing key, an incomplete scan and
a detection failure, so the CI log by itself separates only "not run",
"failed" and "passed". Classify a failed run with evidence from outside
the log: whether the environment secret exists and when it was last
updated, and a local keyed scan of the same push SHA with the reviewed
`main` checker and a development key, whose default output names the
selected set and the kind of finding. Keep that output private. Until
the local scan passes, treat a failed run as a possible detection.

The main-only trigger and the
environment's own branch restriction are separate controls. The non-main
trial below verifies the environment restriction by itself.

| Trial | Expected result and evidence |
| --- | --- |
| Missing key | On the approved push that installs the synthetic `ci` set, before the dummy secret is installed, the scan step runs with an empty key and the keyed scan and result jobs fail. A skipped keyed job or an absent result job fails the trial. This run also serves as the failed-scan evidence for the result job. |
| Clean control | With the synthetic `ci` set on `main` and the matching dummy key in the environment, the keyed scan and result jobs succeed on an approved `main` update. Both reported SHAs match the push SHA. |
| Non-main environment access | On a trial branch, add a probe workflow targeting the environment on branch and tag pushes. Use a trial tag pointing to the branch commit containing the probe. The probe logs only whether the dummy secret is present. For each push, record whether GitHub blocks the job or gives it an empty secret. A present value fails the trial. The key-free ancestry job should reject the tag if its commit is outside `main` history. Delete the trial branch and tag and confirm their removal before the HMAC trial. |
| Failure, cancellation or no run | The result job succeeds only for a successful keyed job. Use the missing-key run as the failed-scan record. For cancellation, cancel the keyed job on a run started by a separate harmless PR merge, and record whether GitHub cancels the result job or runs it and reports failure. If the workflow does not run, there is no successful result. |
| Synthetic HMAC identifier | Merge a harmless change containing an invented identifier from the synthetic `ci` set via an approved PR. On the resulting `main` push, the keyed scan and result jobs fail, and both reported SHAs match the push SHA. Keep all checker changes out of this trial. The person who merged reports the failed run to the owner; record how and when the owner received it. |

The HMAC trial's identifier stays in `main` history, so keyed scans
continue to fail while the synthetic `ci` set is active, even if a later
commit removes the identifier from the working tree. Run this trial last,
then proceed to production cutover. PR B replaces the synthetic set with
the production set, which does not match the invented identifier. The
first successful production scan verifies in GitHub that the synthetic
set no longer governs the scan, alongside the candidate verification in
step 7.2.

Failures between the HMAC trial's merge and the first production scan are
expected. Record the start and end of that window with the push SHAs, and
label each failed run in it as a known trial failure. Handle a failure with
any other cause, or one outside the window, as described in "When a keyed
scan fails".

Record the end of the rehearsal separately from the first production
success: the dummy environment secret is deleted, and after PR B the
registry on `main` holds no synthetic `ci` data, as shown by candidate
verification.

Keep synthetic strings that match secret patterns out of `main`: they
would cause persistent failures in the key-free history scan. Detection
of those patterns has already been verified by the key-free CI and local
tests.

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
Installing the secret does not trigger a run. Merge a harmless
documentation-only PR through the normal checks, independent review and
approval, then verify that the keyed scan and result jobs succeed on the resulting push.
Record the push SHA and compare it with the trusted and scanned SHAs.
CI requires the production `ci` set and rejects the `legacy` key.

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
| 6. Dummy trials | Runs on `main` pushes. Verifies failure before key installation, success with a matching dummy key, then persistent HMAC detection until cutover. Returns to suspended after dummy key removal. | No production CI or development keys are created for the trials. | Updated clones can still use `legacy` while the selector is absent. |
| 7.1–7.2. Generate and merge PR B | Suspended until the production key is installed. | New keys are held in the owner-controlled generation location. | Local checks continue with `legacy`. |
| 7.3. Activate CI | `main` pushes require the production `ci` set. | CI key in the environment. Development keys await provisioning. | Local checks continue with `legacy` until the switch. |
| 7.4. Switch development keys | `main` pushes require the production `ci` set. | Each development key is installed on its assigned machine. Owner-only storage retains the verification inputs. Under the same-account exception, keep the temporary inputs through step 7.5. | Each clone uses its own set after switching. |
| 7.5. Retire legacy | `main` pushes require the production `ci` set. | The owner-only canonical inputs remain available. For the same-account exception, clean up the temporary inputs after retirement verification. | Both clones use their own sets. Close the migration record after verifying rejection of the old key and the completion conditions above. |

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

## When a keyed scan fails

Keyed CI detects after publication. A detection failure on `main` means
the content is already public, so it is handled as a possible disclosure,
not as a broken build.

- **Keyed repository hygiene alert** opens a public issue and assigns and
  mentions the repository owner when the keyed scan job does not succeed.
  The issue records the job status, commit SHA, workflow run and attempt.
  Scan findings and sensitive values must stay out of the issue, including
  its comments.
- Whoever merges into `main` waits for the keyed run on that push, records
  its state and immediately reports any state other than scan success to
  the owner directly. Wait for that record before starting another merge.
  GitHub's standard workflow failure notification can miss the owner.
- Who checks: the person or session that performed the merge. A merge
  whose keyed run was not checked counts as unverified.
- Production cutover is complete only after this monitor has been
  exercised: in the rehearsal, the HMAC detection trial must end with
  the owner actually receiving the report. Record how and when it
  arrived. Keep the manual merge check in place until a test confirms that
  the repository owner actually receives the automated issue notification.
- First actions, in order: stop further pushes and merges to this
  repository; classify the run using the five states above; if it is a
  detection failure outside a recorded trial window, find the commit and
  the kind of finding with a local keyed scan, without copying the finding
  into any public text; then hand the facts and the decision on the
  response to the owner. Rewriting history, deleting refs and contacting
  anyone else are the owner's decisions.
- A missing-key or not-run state after production cutover means the scan
  did not happen. Treat the merged content as unverified until a keyed
  scan succeeds.

## Stop if verification fails

If environment isolation, keyed detection or production verification fails,
treat keyed CI as unestablished and pause the rollout. After a dummy-trial
failure, stop before creating or installing real keys or proceeding with PR B.
Clean up the dummy secret and trial refs. The owner decides how to recover.
Keep the old repository secret absent.
