# Phase 2 code and results

[Final report (submission PDF)](report.pdf) · [Earlier r44 manuscript](typesetting/paper.md)

## Quick start

From the repository root, use Python 3.11 or newer to recalculate the main results from saved branch scores. This step uses only the standard library and takes a few seconds.

```sh
cd final
python3 reproduce.py
```

The output includes the 720-branch matrix, the live verification comparison, and the in-place cutoff estimate. The last line reads `All result checks passed.`

To run the recovery workflow on 16 fixture incidents, use a fresh output directory. The fixture drives the four methods across all six batches, including a pause and resume. It needs neither a model key nor a database server.

```sh
python3 -m venv .venv
. .venv/bin/activate
python3 -m pip install -r requirements.txt
python3 -B workflow/run_acceptance.py --out offline_run
```

On success, the runner reports `"passed": true` and `"fixture_branches": 64`. See `offline_run/STATUS.json` for counts and `offline_run/INDEPENDENT_CHECK.json` for the independent checks. To rebuild the earlier r44 edition, run `python3 typesetting/report.py`. The PDF appears in `rebuilt_report/`.

## Reading the results

| Question | Report | Saved evidence |
| --- | --- | --- |
| What did each recovery method complete and cost? | Figure 1, Tables 2 and 3 | [Branch outcomes, role outputs, paired tests and reuse](evidence/matrix/) |
| What happened when State omitted an eligible session? | Table 4 | [Omission runs and timing](evidence/state/) |
| When did review catch an incorrect plan? | Figure 3 and Section 4 | [Plan transitions](evidence/matrix/plan_paths.csv), [Planner experiments and review results](evidence/planner/) |
| How many customers recovered after the verifier rejected a result? | Section 5, Table 6 | [Live branches, claims and checkpoint results](evidence/verification/) |
| Did editing the prompt help after an alarm? | Table 7 | [Factorial assignments, outcomes and contrasts](evidence/factorial/) |
| Did the edit help when the harness identified the fault? | Section 4, Table 5 | [GLM holdout](evidence/planner/live.csv), [DeepSeek cohorts](evidence/replication/cohorts.json) |
| What varied across repeats and what did tracking cost? | Section 7 | [Same-prefix repeats](evidence/repeat/), [paired overhead measurements](evidence/overhead/) |
| When could an approval be reused? | Section 6 | [In-place branches, registration, native checks and estimates](evidence/early_cutoff/) |

## Implementation

| Course deliverable | Entry point |
| --- | --- |
| Workflow and fault schedule | [Runner](workflow/entry.py), [registered incidents](workflow/REGISTRATION.json), [analysis plan](workflow/ANALYSIS_PLAN.json) |
| Incident generator and injection harness | [Scenarios](workflow/h0/scenarios.py), [controller](workflow/h0/controller.py), [faults](workflow/h0/runtime/vendor/dbagentlab/faults.py) |
| Dependency tracking and recovery | [Controller](workflow/h0/controller.py), [in-place cutoff engine](early_cutoff/engine.py), [approval snapshot](early_cutoff/seal.py) |
| Execution guard and outcome checks | [Native database owner](workflow/h0/native_owner.py), [checker](workflow/h0/checker.py), [approval audit](early_cutoff/audit.py) |
| Example trace and analysis | [Figure 2 trace](typesetting/trace.json), [recalculation script](reproduce.py), [branch-level data](evidence/) |

The fixture uses the archived tokenizer for call accounting and the frozen history file to check inherited usage. The evidence directories contain the scored rows and summaries used by the paper. Raw provider traffic and full campaign databases are kept in the local research archive.
