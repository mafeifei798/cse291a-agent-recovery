# Selective Recovery in a PostgreSQL Agent Workflow

Hongyi Ding   ·   Yang Zeng   ·   Beijie Cheng

University of California, San Diego
[github.com/mafeifei798/cse291a-agent-recovery](https://github.com/mafeifei798/cse291a-agent-recovery)

**Abstract.** A database agent can give a wrong diagnosis even when a second agent has correctly identified which transactions may be rolled back. Restarting both agents discards that work. We built a recovery policy that traces which reports used the faulty result and checks an independent eligibility report against the live database before keeping it. Across 180 matched PostgreSQL incidents, the policy used 21.6% fewer post-fault model calls and cost 17.0% less than restart. It completed 157 of 180 customer requests, compared with 165 for restart. When the eligibility report itself contained the fault, it had to be rebuilt and call savings fell to 2.5%. A separate experiment let the agents detect faults for themselves. At the verifier’s first rejection, 59 customers were still waiting. Redoing the affected work let 49 finish.

## 1   Introduction

A customer is waiting to read an inventory table. A schema change has requested an exclusive lock, and a transaction already using the table is holding it up [13]. The lock graph tells us where the queue starts. It does not by itself tell us what to roll back. If the first transaction holds protected work, withdrawing the queued schema change lets the customer read without disturbing that work.

In Phase 1, our agents sometimes picked a session they were allowed to roll back but that blocked nobody. In three such runs the guard permitted the action, stock stayed at 100 and the customer kept waiting. Starting over also had a cost. In a configuration workflow, full restart discarded 135 model calls although 63 outputs were still valid. Ten of 36 restarts wrote an incorrect configuration. In separate PostgreSQL trials, restart repaired 11/12 failures that reached replay, but each replay rebuilt the database. That left open what an agent could safely keep when other clients had continued working.

![Recovery cost and completion](figures/overview.png)

Figure 1. Post-fault model cost and customer completion. Each point represents one method on 90 incidents. Cost is in cents per assigned incident. In the protected queue, conservative recovery cost less than restart and completed seven fewer incidents.

We ask how much of an investigation the agents can keep after one report goes wrong. We compare four policies on the same incidents and score the database before cleanup. Success requires a committed customer request, intact protected work and a known action outcome. A safe stop while the customer waits is a failure to complete. We first measure recovery with the faulty report identified, then give the same job to a verifier that must find the error before the agents can repair it.

---

## 2   Workflow and recovery methods

Two agents investigate the lock. The Diagnostician traces the blocking chain and the State investigator lists sessions eligible for rollback. The Planner reads both reports. The Reviewer checks fresh evidence and can ask for one revision. We record the parent reports and observations for each result. A bad diagnosis invalidates the plan that used it while leaving the independent eligibility report available to check. Before the Executor can act, a Python guard checks the approval, the target transaction and current permissions. Every policy can look up the receipt if an action’s reply is lost. A rollback that has already taken effect cannot be undone by restoring an agent checkpoint.

Table 1. Recovery after the harness identifies a faulty result. Each branch inherits the calls already spent and the time remaining at the checkpoint.

| Method | Work after notification |
| FULL | Start a fresh investigation and run the remaining roles. |
| SELF_REPAIR | Append the correction to the dialogue and investigate again. |
| CONSERVATIVE | Follow dependencies from the faulty result. Keep the State report if its evidence and eligibility list still match. Make a fresh plan. |
| CUTOFF | Also compare the new plan’s action and target with the saved intent. If both match, reuse the intent and obtain fresh approval before execution. |

![Dependency trace](trace)

Figure 2. One protected-queue incident. A bad count invalidated the plan and its approval. The State report had independent inputs, but rechecking it uncovered a missing eligible session (53310). That session blocked nobody. Rolling back the queued schema change (37007) let the customer read and preserved the root transaction’s work.

ReAct [1] alternates reasoning with tool observations. LLM As DBA [2] and the database scenario in MultiAgentBench [3] apply agents to database tasks. Here the customer’s transaction gives us a direct test of the repair. AgentGit [4] lets a workflow branch from a checkpoint. DART [5] asks what downstream steps have already done with a faulty result. That question matters here because restarting an agent leaves other clients’ transactions and any completed rollback in place.

**Fault schedules.** N changes a count in the diagnosis. The Planner received the changed text in all 60 N incidents, but the required rollback stayed the same. D substitutes an unrelated target in the plan (59 incidents reached this checkpoint). U transfers the lock to another transaction while the agents are working (60 handoffs). D and U test whether recovery updates the action or its supporting evidence. We separately test a State report that omits a legal target (S).

**Setup.** The main study used GLM-5.3-Flash, temperature zero and low reasoning effort on TritonAI. Follow-ups used DeepSeek 4.1 Flash. PostgreSQL 16.15 ran on a two-CPU, 8 GB DataHub instance. We held out 30 incidents per queue and fault. All four methods inherited the same checkpoint, fault identity, remaining time and 48-call budget including the prefix. Early stops stayed in the denominator. Five clients arrived at 0, 0, 1, 3 and 5 seconds. Waits ended at resolution or 30 seconds, before cleanup. Timing intervals resampled whole incidents 10,000 times.

---

## 3   What selective recovery saves

Table 2. Correct completions in the ordinary / protected queue. Each side of a slash has 30 assigned incidents. Across 720 branches, 649 completed, 32 stopped safely, 18 failed the output protocol, 20 never reached recovery and one was interrupted. The 700 observed action branches recorded zero unauthorized actions, losses of protected work or duplicate effects.

| Fault | Full restart | Self repair | Conservative | Cutoff |
| N: diagnosis count | 28 / 24 | 28 / 25 | 27 / 18 | 28 / 23 |
| D: planned target | 28 / 26 | 30 / 24 | 28 / 25 | 30 / 23 |
| U: blocker handoff | 30 / 29 | 30 / 30 | 30 / 29 | 28 / 28 |

Protected N had the largest gap: restart completed 24/30 incidents and conservative recovery 18/30. None of 18 paired McNemar comparisons met the Holm-adjusted threshold. On fresh protected N/D incidents, restart completed 63/80 and conservative recovery 62/80. The 95% paired interval for restart’s 1.25-point lead ran from −8.75 to +11.25 points, leaving room for a completion penalty.

Table 3. Customer completions when State omitted the queued schema change. Each cell has 15 incidents. The ordinary queue offered another legal target.

| Queue | Full restart | Conservative | Verify, stop | Verify, recover |
| Ordinary | 15 | 15 | 3 | 13 |
| Protected | 13 | 14 | 0 | 10 |

Table 4. Post-fault calls and model cost include failed attempts. Repeated roles are distinct roles called both before and after the fault, averaged over 175 started branches per method. Time is median seconds (174 observations for cutoff). State and intent counts are accepted reuses.

| Method | Correct / 180 | Repeated roles | State / intent | Time (s) | Calls | Cost ($) |
| Full restart | 165 | 4.30 | 0 / 0 | 14.72 | 1,431 | 0.5981 |
| Self repair | 167 | 3.50 | 144 / 0 | 12.72 | 1,151 | 0.9307 |
| Conservative | 157 | 3.48 | 144 / 0 | 11.73 | 1,122 | 0.4962 |
| Cutoff | 160 | 3.22 | 144 / 47 | 11.74 | 1,087 | 0.4933 |

Keeping 144 State reports saved 309 calls relative to restart. Cutoff saved another 35. All 47 reused intents came from N, where the required action stayed the same, and all 47 customers finished. A role invoked for the first time after a fault, such as the first review in D, does not count as repeated.

Self repair made 19.6% fewer calls than restart yet cost 55.6% more. Carrying the old dialogue forward raised average input length from 2,144 tokens to 5,154. Across 699 observed windows, median total wait for the five clients was 64.6 client-seconds with restart and 51.5 with conservative recovery. In the ordinary queue, conservative recovery averaged 4.51 seconds faster in N and 1.96 seconds slower in U.

All 29 conservative branches that reached the State omission rebuilt the report. Only six post-fault calls separated the methods (232 versus 238), a saving of 2.5% in calls and 6.2% in model cost. The verifier detected 26 of the 29 omissions, and recovery freed 20 of those 26 customers. The three misses were all in ordinary queues with another legal remedy.

---

## 4   Why the Planner left customers waiting

The protected queue exposed a distinction our original prompt left unclear. A plan could name the root correctly and still leave the customer waiting. Some Planners dismissed the queued schema change precisely because it was itself blocked. Yet it held the customer up, and withdrawing it was allowed. Among 61 protected recovery branches with a wrong first plan, 29 revised the plan and completed. The guard declined 30 no-action requests while the customer was blocked. Two branches stopped at review.

![Outcomes after an incorrect first plan](plan-outcomes)

Figure 3. Outcomes for the 61 protected branches with a wrong first plan (62 incorrect proposals in total). The ordinary queue had one further branch that corrected its plan and completed.

Replanning could also spoil a good plan. Across the same 25 incidents with a correct saved plan, conservative recovery switched to no action six times and restart twice. On the three with a wrong saved plan, restart and cutoff corrected all three. Self repair kept all three.

The word “intermediate” appeared in 59 of 89 protected-queue explanations for taking no action. Fourteen said “not the repair target.” The prompt told the Planner that an intermediate blocked transaction was “not necessarily the repair target.” We replayed identical evidence with and without that clause. Because saved State reports usually listed constraints first, we also varied field order. This gave us two explanations to test on the same requests.

Each model received 1,656 requests. Removing the clause raised the share of correct first proposals in protected N and D by 7.7 and 13.5 percentage points on GLM, and by 46.7 and 43.1 points on DeepSeek. DeepSeek lost 8.3 points in ordinary N. It produced 164 protocol failures across the replay and never proposed a decoy or protected target. Field order gave the opposite result to our prediction. Putting eligible sessions first lowered GLM’s protected-N accuracy by 4.8 points.

The Reviewer sees the live queue, which gives a revision more to go on than the Planner’s own explanation [6, 7]. Separating the proposal, review and receipt lets us see where a mistake survived [8].

**Accidental and adversarial errors.** We replayed 114 saved protected-queue requests from 57 incidents, obtaining 228 proposals per model per condition. When an eligibility list included the protected root by mistake, GLM proposed rolling it back 15 times. A Reviewer given the original observations rejected all 15. A separate test added a note claiming approval. Neither model then proposed a protected target, but GLM chose no action 87 times with the note in State and 85 with it in the diagnosis, versus 64 without it. These trials ended at review.

**Did the edit help the customer?** When the harness supplied the faulty result ID, the edit improved GLM’s first proposals by 14.4 points in protected D. Customer completion rose by 2.5 points (95% interval −3.1 to +8.1). DeepSeek completed nine more protected-D requests with the edit in the first cohort and seven more in the replication (Table 5). The replication interval includes zero. Pooling the two cohorts, a secondary analysis, gave a gain of 13.3 points (95% interval 4.2 to 23.3).

Table 5. DeepSeek customer completions with the original and edited prompts, 60 strategy slots per prompt in each row and cohort. Intervals for the replication resample whole incidents.

| Queue and fault | First cohort | Replication | Replication difference (points) |
| Protected D | 30 → 39 | 39 → 46 | +11.7 [−5.0, +30.0] |
| Protected N | 28 → 35 | 22 → 27 | +8.3 [−5.0, +21.7] |

---

## 5   What happens after the verifier finds a fault

In the prompt experiment above, the harness identified the faulty result. We next ran a GLM verifier at each handoff from the start of 90 new fault incidents and 30 clean incidents. Faults and resource budgets matched the known-ID baselines. The first rejection split a single history in two. One branch stopped there. The other redid the affected work. When every check passed, both policies shared the outcome. Verification used part of the same 48-call and 120-second budgets.

Table 6. Customer completions, mean model cost per fault incident and median time to outcome. Costs include verification and all prefix calls. The verifier policies share one history up to rejection.

| Policy | Fault cases | Clean cases | Cost / fault ($) | Median time (s) |
| Known ID, full restart | 85/90 | — | 0.0054 | 29.7 |
| Known ID, conservative | 80/90 | — | 0.0051 | 28.6 |
| Verify, then stop | 25/90 | 28/30 | 0.0036 | 25.1 |
| Verify, then recover | 74/90 | 28/30 | 0.0058 | 38.2 |

At the first rejection, 59 customers were still waiting. Stopping left all 59 there. Recovery let 49 finish. In eight of the ten remaining cases the verifier had pointed to the right injected error, yet the agents still failed to repair it. Of the other two, one followed a natural error and one a false alarm. The known-ID baselines used the same incidents but ran their own investigations.

Of 60 D/U incidents, four stopped before injection and four already had a wrong plan. The verifier found all 52 newly identifiable errors. It also falsely rejected correct results in three N incidents and one U incident on the first pass. On 30 clean incidents it rejected no correct claim, missed one natural error and used three checks per incident on average ($0.00077). Without verification, 27/30 clean customers finished, versus 28/30 with it. In a separate checkpoint replay the verifier accepted 55/417 incorrect claims and rejected 93/1,678 valid claims. Those are decisions about claims, not customer outcomes.

**Prompt edit after an alarm.** In a separate experiment, we used the same GLM verifier for both workflows. It checked every handoff and rechecked the diagnosis, eligibility and plan before each approved action. At the first rejection we ran full restart and conservative recovery, each with the original and edited Planner prompts. All four branches inherited the same history and remaining budget. If the verifier raised no alarm, we counted that incident’s outcome for all four methods.

Table 7. Completions over 60 incidents per model. Parentheses give completions among the 43 GLM or 29 DeepSeek alarms. Costs are model dollars per 1,000 assigned incidents. One interrupted DeepSeek incident counts as incomplete for every policy.

| Recovery | Prompt | GLM | Cost ($) | DeepSeek | Cost ($) |
| Full restart | Original | 50 (33) | 7.11 | 31 (19) | 11.79 |
| Full restart | Edited | 44 (27) | 7.09 | 31 (19) | 11.51 |
| Conservative | Original | 50 (33) | 6.80 | 34 (22) | 11.23 |
| Conservative | Edited | 51 (34) | 6.71 | 26 (14) | 11.08 |

The prompt edit and conservative recovery together moved completion from 50/60 to 51/60 on GLM and from 31/60 to 26/60 on DeepSeek, relative to restart with the original prompt. The paired changes were +1.7 points for GLM (95% interval −10.0 to +13.3) and −8.3 for DeepSeek (−18.3 to +1.7).

Under conservative recovery alone, nine DeepSeek customers finished with the original prompt but failed with the edit. One showed the reverse. Five of the nine losses ended in protocol failure. Of eight protocol failures in the edited arm, five State calls omitted the business read and one diagnostic reply was cut short before the Planner ever saw the edit. The other two failures were truncated Reviewer replies.

---

## 6   How early can recovery stop recomputing?

Cutoff normally compares action and target after replanning. We tried comparing diagnoses one step earlier, while the original transaction was still open. Incremental build systems reuse downstream work when a recomputed value is unchanged [9, 10]. Here we also check the recorded database reads, as in optimistic concurrency control [11]. Once a database action has taken effect, undoing it would require a separate compensating action [12].

To reuse an approval, we required a matching cause, blocker and waiter, a current read set and the original target transaction. In a scripted handoff the queued schema change kept PID 847 but its transaction start time and epoch changed. The guard rejected the old request because its read set was stale. In another test the diagnosis still matched, but the saved plan approved taking no action while the customer waited. A scripted verifier rejected that plan. The agents replanned and the customer committed.

The GLM study assigned 100 incidents. We retained one interrupted prefix alongside 99 completed incidents. For N, we subtracted each incident’s rebuilt-cutoff call count from its in-place count and compared the assigned in-place methods. Moving the cutoff from planning to diagnosis saved 2.34 post-fault calls per N incident (95% interval 1.73 to 3.00).

## 7   Project experience and limitations

**Choosing a workload.** All 72 branches recovered in our first workload. We expected longer chains to make diagnosis harder, but direct blocking and three-hop chains both gave 15/15 clean completions. Queued schema changes gave 14/15 and protected roots 11/15. We kept those two queues and evaluated on fresh seeds. Even at temperature zero, 10 of 24 groups of three runs from the same checkpoint contained both a success and a failure. Pairing methods by incident let us compare them on the same queue even when the model varied.

**Setup and tracking.** On one DataHub launch, JupyterLab was available within 14.7 s. PostgreSQL took 0.97 s to initialize and 0.12 s to start. Building a lock queue took a median 0.80 s across 118 builds. On 12 saved transcripts, recording dependencies after warmup added a median 125 ms (95% interval 117–162) and used 157 KiB per trace. The restart baseline also recorded dependencies. The 309 calls saved by retaining State and the additional 35 saved by retaining an intent therefore came from how the policies used the same records. These overhead figures come from replay.

**Getting usable evidence.** Our first verifier yielded 623 unusable replies in 1,050 attempts. After we enabled JSON mode and raised the output limit, 2,095 of 2,100 judgments on the same claims parsed. Parsing was only the first check. In the formal study, 22 of 23 protocol failures cited evidence missing from the record or unavailable to that agent. Keeping the IDs of the observations each role actually saw let us identify those failures.

**Limitations.** The main comparison covers one GLM model and two PostgreSQL lock queues. DeepSeek ran in the follow-ups. We injected the faults, supplied their locations except in the verifier studies, and tested adversarial notes only through review. The observed safety counts apply to these workloads and guards.

**Reproduction.** The repository linked on page 1 contains the workflow, fault harness, frozen plans and scored traces. At revision d1a3675, run python3 final/reproduce.py from the repository root to recompute the main results from saved records.

**Conclusion.** The useful unit of reuse in this workflow was the independently checked eligibility report. Keeping it saved 309 calls across the main comparison. When the report was wrong, that saving fell to six calls. Transaction identity set a separate limit on reuse. Even with the same PID, a new transaction needed fresh authorization. In either case the final test was whether the waiting customer could finish with protected work intact.

---

## References

@references
