"""Recalculate paper results from the scored rows in this release."""
import csv
import json
from collections import Counter, defaultdict
from math import isclose
from pathlib import Path
from statistics import mean

EVIDENCE = Path(__file__).resolve().parent / "evidence"


def rows(name):
    with (EVIDENCE / name).open(newline="") as stream:
        return list(csv.DictReader(stream))


def grouped(records, *fields):
    groups = defaultdict(list)
    for record in records:
        groups[tuple(record[field] for field in fields)].append(record)
    return groups


def formal_matrix():
    records = rows("matrix/branches.csv")
    expected = {"FULL": (165, 1431), "SELF_REPAIR": (167, 1151),
                "CONSERVATIVE": (157, 1122), "CUTOFF": (160, 1087)}
    incidents = grouped(records, "case_id")
    assert len(incidents) == 180
    for incident in incidents.values():
        assert Counter(r["method"] for r in incident) == Counter(expected.keys())
    print("Table 4, formal matrix (720 branches): completions / 180, post-fault calls and USD")
    for (method,), branch in grouped(records, "method").items():
        completed = sum(r["correct_complete"] == "True" for r in branch)
        calls = sum(int(r["new_model_calls"]) for r in branch)
        cost = sum(int(r["recovery_usage_nano"]) for r in branch) / 1e9
        assert (completed, calls) == expected[method]
        print(f"  {method:15} {completed}  {calls:4}  {cost:.4f}")
    print("Table 2: ordinary / protected completions")
    strata = grouped(records, "fault", "method", "level")
    for fault in ("N", "D", "U"):
        cells = []
        for method in expected:
            branches = [strata[fault, method, level] for level in ("soft", "soft_protected")]
            assert all(len(branch) == 30 for branch in branches)
            cells.append("/".join(str(sum(r["correct_complete"] == "True" for r in b)) for b in branches))
        print(f"  {fault}  " + "  ".join(cells))


def verification():
    omission = grouped(rows("state/arms.csv"), "structure", "method")
    print("Table 3: omission completions (15 per cell)")
    for key, branch in sorted(omission.items()):
        assert len(branch) == 15
        print(" ", *key, sum(int(r["completed"]) for r in branch))
    fault = [r for r in rows("verification/arms.csv") if int(r["block"]) > 0 and r["fault"] in ("N", "D", "U")]
    methods = grouped(fault, "method")
    completed = {}
    for (method,), branch in methods.items():
        assert len(branch) == 90
        completed[method] = sum(int(r["completed"]) for r in branch)
    assert completed == {"FULL": 85, "CONSERVATIVE": 80, "VERIFY-STOP": 25, "VERIFY-RECOVER": 74}
    print("Table 6: live verification, fault incidents:", completed)


def followups():
    print("Table 7: completions per 60 assigned incidents")
    for key, branch in sorted(grouped(rows("factorial/policies.csv"), "model", "arm").items()):
        assert len(branch) == 60
        print(" ", *key, sum(r["correct"] == "True" for r in branch))
    print("Table 5: known-location completions, original and revised prompt")
    cohorts = json.loads((EVIDENCE / "replication/cohorts.json").read_text())
    for item in cohorts["results"]:
        if item["field"] == "completed" and item["cohort"] in ("original", "replication"):
            print(" ", item["cohort"], item["stratum"], item["original"], item["revised"])
    records = rows("early_cutoff/branches.csv")
    baseline = {r["case"]: int(r["calls"]) for r in records if r["arm"] == "CUTOFF"}
    assert len(baseline) == 100
    differences = defaultdict(list)
    for r in records:
        if r["fault"] == "N" and r["arm"] == "original" and r["enriched"] == "False":
            differences[r["stratum"], r["strategy"]].append(int(r["calls"]) - baseline[r["case"]])
    effect = mean(mean(differences[s, "EARLY"]) - mean(differences[s, "CUTOFF"]) for s in ("0", "1"))
    saved = json.loads((EVIDENCE / "early_cutoff/estimates.json").read_text())
    assert isclose(effect, saved["registered_estimates"]["Q1_calls"]["effect"])
    print(f"In-place cutoff: {effect:+.3f} post-fault calls (registered contrast)")


if __name__ == "__main__":
    formal_matrix()
    verification()
    followups()
    print("All result checks passed.")
