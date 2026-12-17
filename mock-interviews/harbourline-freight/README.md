# Harbourline Freight: steering review scaffold

Mock Build, Demo & Delivery exercise for the Databricks Delivery Solutions Architect interview.

**Start with [`PROMPT.md`](PROMPT.md).** Your 4-hour window starts when you open it.

## What's here

```
PROMPT.md                         Candidate brief: situation, room, constraints, deliverables, running order
SETUP.md                          Deploy the bundle to Databricks Free Edition and build the data
FAQ.md                            Common questions
AI_WORKFLOWS.md                   Using AI tools during the exercise
context/
  01_account_background.md        Company, commit, statement of work, milestone status
  02_stakeholder_inbox.md         Emails and messages from the people involved
  03_architecture_as_built.md     The customer's description of the current platform
  04_ops_snapshot_dictionary.md   Production system-table snapshot: data dictionary
databricks.yml                    Bundle definition
resources/                        Jobs: data generator, tracking pipeline (replica of production)
src/setup/00_generate_data.py     Builds the replica data and the production snapshot
src/pipeline/                     The customer's pipeline code (bronze, silver, gold)
src/reporting/                    SQL behind the executive dashboard
```

All companies, people and data in this scenario are fictional.
