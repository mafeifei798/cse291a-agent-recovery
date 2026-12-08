# Selective Recovery in a PostgreSQL Agent Workflow

Hongyi Ding   ·   Yang Zeng   ·   Beijie Cheng

University of California, San Diego

**Abstract.** We tested four recovery methods on the same 180 PostgreSQL lock incidents. Full restart repeats the investigation. Conservative recovery checks the saved list of sessions eligible for rollback and reuses it if it still matches the database. This saved 21.6% of post-fault model calls and 17.0% of model cost. Conservative recovery completed 157/180 incidents, compared with 165/180 for restart. When the fault was an omission in the eligibility list, every conservative run that reached recovery rebuilt the list. Call savings fell to 2.5%. In a separate experiment, a verifier had to locate the error before recovery could begin. Of the 59 customers still waiting when it first rejected a result, 49 completed after the agents redid the affected steps.

## 1   Database workload

In the Phase 1 configuration workflow, full restart discarded 135 model calls even though 63 outputs were still valid. Ten of 36 restarts wrote an incorrect configuration. In Phase 2 we compare restart with methods that keep part of the investigation. We measure the calls spent after the fault and check whether the waiting customer’s transaction commits.

A transaction holds a lock on an inventory table in PostgreSQL [13]. A schema change waits for that transaction, and customer reads queue behind the schema change. In the ordinary queue the agent can roll back the transaction holding the lock. In the protected queue that transaction has work the agent must preserve. In that case the agent must withdraw the waiting schema change to release the readers.

![Recovery cost and completion](figures/overview.png)

Figure 1. Model cost and correct completion in the ordinary and protected queues. Each point covers 90 incidents. In the protected queue, conservative recovery cost less than restart and completed seven fewer incidents.

In three Phase 1 runs the Planner named a session that was eligible for rollback but held up no other session. The guard allowed the rollback. Stock stayed at 100 and the customer was still waiting. We therefore check the database before cleanup. A successful run must complete the customer’s request, preserve the protected work and resolve the outcome of the action. We count a safe stop with a pending request as incomplete.

---

## 2   Workflow and recovery methods

The Diagnostician follows the blocking chain. The State investigator reads the session policy and the pending business request. The Planner uses both reports to propose an action. The Reviewer reads fresh evidence and can ask for one revision. The Executor then submits the request to a Python guard. The guard checks the approval, current permissions and transaction identity before acting. All four methods can look up the operation receipt when a reply is lost.

Table 1. Recovery after the harness identifies a faulty result. Each branch inherits the calls already spent and the time remaining at the checkpoint.

| Method | Work after notification |
| FULL | Start a fresh investigation and run the remaining roles. |
| SELF_REPAIR | Append the correction to the dialogue and investigate again. |
| CONSERVATIVE | Follow dependencies from the faulty result. Keep the State report if its evidence and eligibility list still match. Make a fresh plan. |
| CUTOFF | Also compare the new plan’s action and target with the saved intent. If both match, reuse the intent and obtain fresh approval before execution. |

![Dependency trace](trace)

Figure 2. One conservative recovery. The count error invalidated the plan, approval and pending execution request. The State report had independent inputs, but a fresh eligibility check found that it omitted session 53310. The agent rebuilt State, withdrew the schema change in session 37007 and obtained a commit receipt for the customer.

ReAct [1] uses tool observations to guide an agent’s next step. We use database observations in each investigation, drawing on LLM As DBA [2] and the MultiAgentBench database scenario [3]. AgentGit [4] supports workflow branching and rollback. DART [5] studies what later steps have already done with an earlier result. In our workflow, a new agent can read the previous agent’s rollback receipt before deciding whether to act.

**Fault schedules.** N changes a count in the diagnosis. The same rollback still frees the customer. D replaces the Planner’s target. In U, the original blocker releases its lock and another transaction takes over. We leave the database running through the handoff so that recovery preserves other clients’ work. A separate State fault (S) removes a legal target from the eligibility list.

**Evaluation.** We ran GLM-5.3-Flash through TritonAI at temperature zero and low reasoning effort, with PostgreSQL 16.15 on two DataHub CPUs and 8 GB of memory. For each queue and each of N, D and U, 30 held-out incidents supplied one checkpoint apiece. All four policies received the same fault identity and a 48-call budget including the prefix. We retained incidents that stopped before injection. For wait time, five clients arrived at 0, 0, 1, 3 and 5 seconds. Each observation ended at resolution or 30 seconds. We obtained 699 complete observation windows.

---

## 3   Recovery results

Table 2a. Correct completions in the ordinary / protected queue. Each side of a slash has 30 assigned incidents. Across 720 branches, 649 completed, 32 stopped safely, 18 failed the output protocol, 20 never reached recovery and one was interrupted.

| Fault | Full restart | Self repair | Conservative | Cutoff |
| N: diagnosis count | 28 / 24 | 28 / 25 | 27 / 18 | 28 / 23 |
| D: planned target | 28 / 26 | 30 / 24 | 28 / 25 | 30 / 23 |
| U: blocker handoff | 30 / 29 | 30 / 30 | 30 / 29 | 28 / 28 |

The largest difference was in protected N. Restart completed 24/30 incidents and conservative recovery completed 18/30. Across all 18 paired McNemar tests, none of the completion differences was significant after Holm correction. On a fresh set of protected N and D incidents with the original prompt, restart completed 63/80 and conservative recovery 62/80. That one-incident difference is too imprecise to establish equivalent completion rates.

Table 2b. Customer completions when State omitted the queued schema change. Each cell has 15 incidents. The ordinary queue offered another legal target.

| Queue | Full restart | Conservative | Verify, stop | Verify, recover |
| Ordinary | 15 | 15 | 3 | 13 |
| Protected | 13 | 14 | 0 | 10 |

Table 3. Fault-to-outcome costs in the original matrix. Calls and dollars are totals, including failed calls. Repeated roles are means among 175 started branches per method. The time column gives the median in seconds (174 observed for cutoff). State and intent counts record accepted reuse.

| Method | Correct / 180 | Repeated roles | State / intent | Time (s) | Calls | Cost ($) |
| Full restart | 165 | 4.30 | 0 / 0 | 14.72 | 1,431 | 0.5981 |
| Self repair | 167 | 3.50 | 144 / 0 | 12.72 | 1,151 | 0.9307 |
| Conservative | 157 | 3.48 | 144 / 0 | 11.73 | 1,122 | 0.4962 |
| Cutoff | 160 | 3.22 | 144 / 47 | 11.74 | 1,087 | 0.4933 |

Conservative recovery kept 144 State reports and made 309 fewer calls than restart (Table 3). Cutoff saved another 35 calls. All 47 plans it reused came from N, where the count error left the repair target unchanged, and all 47 customers completed. FULL averaged 4.30 repeated roles out of five. In D the checkpoint precedes review, so the Reviewer’s first call after restart counts as a first review.

Self repair made 19.6% fewer calls than restart and cost 55.6% more. It carried the earlier dialogue into the new investigation, averaging 5,154 input tokens per request against 2,144 for restart. Timing also depended on the fault. Conservative recovery averaged 4.51 seconds less than restart in ordinary N and 1.96 seconds more in ordinary U.

When State omitted a legal target, all 29 conservative branches that reached recovery rebuilt the report. Conservative recovery used 232 post-fault calls and restart used 238. The difference was six calls (2.5%) and 6.2% of model cost. Across the original matrix, we found no damage to protected work, invalid reuse or duplicate effects in the 700 database snapshots available for inspection.

---

## 4   How a bad plan reaches review

Some plans in the protected queue correctly identified the root blocker but proposed no action. Their explanations ruled out the waiting schema change because it was itself blocked. Of 61 protected recovery branches with an incorrect first plan, 29 revised the plan and completed. The guard declined 30 no-action requests while the customer was still blocked. Two branches stopped at review (Figure 3).

![Paths from a wrong plan](figures/error_paths.png)

Figure 3. Review outcomes after a wrong plan in the protected queue. One additional ordinary-queue branch corrected its plan and completed.

We also checked cases where the saved plan was already correct. On the same 25 cases, conservative recovery changed six correct plans to no action. Full restart changed two. In the three cases with a wrong saved plan, FULL and CUTOFF corrected all three and SELF_REPAIR retained all three.

We found the word “intermediate” in 59 of the 89 protected-queue explanations for taking no action. Fourteen contained the phrase “not the repair target.” The Planner prompt itself warned that an intermediate blocked transaction was “not necessarily the repair target.” To test the wording, we replayed the same requests with and without that part of the sentence. We also varied the order of the State fields because saved reports tended to list constraints first.

Each model received 1,656 replay requests. Removing the warning increased GLM’s share of correct first proposals by 7.7 percentage points in protected N and 13.5 in protected D. DeepSeek gained 46.7 points in protected N (95% interval 40.2 to 53.0) and 43.1 in protected D (37.1 to 49.1), but lost 8.3 points in ordinary N. Across its replay, 164 replies failed the protocol and no proposal targeted a decoy or protected session. We had suspected that listing constraints first made the Planner reluctant to act. In protected N, putting eligible sessions first lowered GLM’s accuracy by 4.8 points, the opposite of what we expected.

The Reviewer can check a plan against the live queue. This gives it evidence beyond the model’s own explanation, a distinction studied in work on self-correction [6] and verbal feedback [7]. We record the plan, review and database outcome separately to locate the failure in the workflow [8].

**Errors in the eligibility list.** In a separate post-hoc replay we took 114 saved Planner requests from 57 protected N/D incidents. Each model produced 228 proposals per condition. Adding the protected root to the list of eligible sessions led to 15 GLM proposals to roll it back, an increase of 6.6 points (95% interval 3.1 to 10.5). A Reviewer given each plan and the original observations rejected all 15. This experiment ended at review. A note claiming approval produced no protected-target proposals in either model. GLM’s no-action count rose from 64 to 87 when the note appeared in State and to 85 when it appeared in the diagnosis.

**Live follow-up.** In the omission experiment (Table 2b), the verifier detected 26 of 29 delivered omissions. Recovery restored 20 of the 26 waiting customers. All three misses occurred in ordinary queues, where the Planner found the other legal remedy. Twice the guard rejected an approved no-action request because the customer was still blocked. Neither request named a session, and protected work survived in all 30 incidents.

---

## 5   Verification during a live incident

In the formal matrix the harness identifies the faulty result. To measure the cost of finding it, we ran a GLM verifier from the first handoff on 90 new fault incidents and 30 clean incidents. At the first rejection we compared two policies on the same history. One stopped. The other redid the affected work on the live database. If every check passed, both policies had the same outcome. The verification calls counted toward the 48-call and 120-second limits.

| Policy | Fault cases | Clean cases | Cost / fault ($) | Median time (s) |
| Known ID, full restart | 85/90 | — | 0.0054 | 29.7 |
| Known ID, conservative | 80/90 | — | 0.0051 | 28.6 |
| Verify, then stop | 25/90 | 28/30 | 0.0036 | 25.1 |
| Verify, then recover | 74/90 | 28/30 | 0.0058 | 38.2 |

At the first rejection, 59 customers were still waiting. The stop policy left all 59 waiting. Recovery released 49. In eight of the ten cases it failed to repair, the verifier had identified the injected error correctly. Of the other two, one followed a naturally occurring error and one a false alarm. The known-ID comparisons in the table use the same incidents but have their own investigation histories.

Of 60 D/U incidents, four stopped before injection and four already had an incorrect plan. The verifier detected all 52 newly identifiable errors. On clean runs it averaged three checks ($0.00077 per run), missed one natural error and rejected no correct claim. In the larger replay on saved evidence, it rejected 362/417 incorrect claims and 93/1,678 valid claims.

**Prompt edit after an alarm.** In a separate experiment, we used the same GLM verifier for both workflows. It checked every handoff and rechecked the diagnosis, eligibility and plan before each approved action. At the first rejection we ran full restart and conservative recovery, each with the original and edited Planner prompts. All four branches inherited the same history and remaining budget. If the verifier raised no alarm, we counted that incident’s outcome for all four methods.

Table 4. Completions over 60 incidents per model. Parentheses give completions among the 43 GLM or 29 DeepSeek alarms. Costs are model dollars per 1,000 assigned incidents. One interrupted DeepSeek incident counts as incomplete for every policy.

| Recovery | Prompt | GLM | Cost ($) | DeepSeek | Cost ($) |
| Full restart | Original | 50 (33) | 7.11 | 31 (19) | 11.79 |
| Full restart | Edited | 44 (27) | 7.09 | 31 (19) | 11.51 |
| Conservative | Original | 50 (33) | 6.80 | 34 (22) | 11.23 |
| Conservative | Edited | 51 (34) | 6.71 | 26 (14) | 11.08 |

With the original prompt and full restart, GLM completed 50/60 incidents and DeepSeek 31/60. With the edited prompt and conservative recovery, they completed 51/60 and 26/60. The paired changes were +1.7 points for GLM (95% interval −10.0 to +13.3) and −8.3 for DeepSeek (−18.3 to +1.7).

Holding recovery fixed gives a closer look at the DeepSeek result. Among conservative runs after an alarm, nine customers completed with the original prompt and failed with the edit. One showed the reverse. Five of the nine losses ended in protocol failure. We checked when the eight protocol failures in the edited arm occurred. Five State calls omitted the business read and one diagnostic reply was cut short, all before the Planner received the edit. The other two failures were truncated Reviewer replies.

---

## 6   Follow-up experiments and project experience

**Known fault location.** When the harness supplied the faulty result ID, the edit improved GLM’s first proposals by 14.4 points in protected D. Customer completion rose by 2.5 points (95% interval −3.1 to +8.1). DeepSeek completed nine more protected-D requests with the edit in the first cohort and seven more in the replication (Table 5). The replication interval includes zero. Pooling the two cohorts, a secondary analysis, gave a gain of 13.3 points (95% interval 4.2 to 23.3).

Table 5. Customer completions with the original and edited prompts, 60 strategy slots per prompt in each row and cohort. Intervals for the replication resample whole incidents.

| Queue and fault | First cohort | Replication | Replication difference (points) |
| Protected D | 30 → 39 | 39 → 46 | +11.7 [−5.0, +30.0] |
| Protected N | 28 → 35 | 22 → 27 | +8.3 [−5.0, +21.7] |

**Earlier cutoff.** CUTOFF normally replans before it compares the old and new actions. We also tried making the comparison after diagnosis, while the original transaction was still open. We borrowed the cutoff rule from incremental build systems [9, 10] and the check on recorded reads from optimistic concurrency control [11]. A database action that has already taken effect requires a separate compensation step to reverse it [12].

To reuse an approval, we required a matching cause, blocker and waiter, a current read set and the original target transaction. In a scripted handoff the queued schema change kept PID 847 but its transaction start time and epoch changed. The guard rejected the old request because its read set was stale. In another test the diagnosis still matched, but the saved plan approved taking no action while the customer waited. A scripted verifier rejected that plan. The agents replanned and the customer committed.

The GLM study assigned 100 incidents. We retained one interrupted prefix alongside 99 completed incidents. For N, we subtracted each incident’s rebuilt-cutoff call count from its in-place count and compared the assigned in-place methods. Moving the cutoff from planning to diagnosis saved 2.34 post-fault calls per N incident (95% interval 1.73 to 3.00).

**Workload selection.** All 72 branches recovered in our first workload. We tried longer lock chains, but both direct blocking and three-hop chains gave 15/15 clean completions. Queued schema changes gave 14/15 and protected roots 11/15. We used these two queues with new evaluation seeds. Repeating a run from the same checkpoint could still change its outcome. At temperature zero, 10 of 24 groups of three runs included both a success and a failure. We therefore compared methods on matched incidents and included failed calls in model cost.

**Setup and tracking.** On one DataHub launch, JupyterLab was available within 14.7 s. PostgreSQL took 0.97 s to initialize and 0.12 s to start. Building a lock queue took a median 0.80 s across 118 builds. After setup, we measured tracking separately on 12 saved transcripts. In later replay pairs it added a median 125 ms (95% interval 117–162) and used 157 KiB per trace.

**Output checks.** Our first verifier produced 623 unusable replies in 1,050 attempts. We enabled JSON mode and raised the output limit. On the same claims, 2,095 of 2,100 judgments then parsed. A different error accounted for 22 of 23 protocol failures in the formal study. The agent cited evidence that was missing or unavailable to it.

**Limitations and conclusion.** We tested two models on injected PostgreSQL lock incidents. Only the live verifier studies required the system to locate the fault. The prompt replays ended at proposal or review. In the original live comparison, reusing the eligibility report saved 309 calls, and full restart completed eight more incidents. When we removed a legal session from that report, the agents had to rebuild it and selective recovery saved only six calls across the omission study. The customer’s request completed in 29/30 incidents with selective recovery and 28/30 with restart.

---

## References

@references
