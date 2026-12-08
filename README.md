# Selective recovery in a PostgreSQL agent workflow

CSE 291A, UC San Diego · Hongyi Ding, Yang Zeng and Beijie Cheng

**[Read the final report (PDF)](final/report.pdf)** · **[Run the code and reproduce the results](final/README.md)**

We tested four recovery methods on the same 180 database incidents. Checking and reusing the State report saved 309 model calls relative to full restart. Conservative recovery completed 157 incidents and restart completed 165. The final report also examines what happens when the saved report itself is wrong and when a verifier must locate the error.

![One conservative recovery. The eligibility check finds a missing session. The rebuilt plan clears the waiting schema change and the customer commits.](final/typesetting/figures/recovery_trace.png)

The [Phase 1 report](report.pdf) and its [code and reproduction instructions](PHASE1.md) cover the earlier configuration, database and training experiments.
