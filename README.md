# adb-branchops-serverless

**Solution 3 - non-critical, serverless compute.** Branch footfall, teller
transaction counts, staffing, wait times, satisfaction. Not replicated.

Part of the NLB Azure Databricks "DIY DR" proof-of-concept. Platform
prerequisites are provisioned by `adb-platform-infra`.

## What's in here

| Path | Purpose |
|---|---|
| `src/pipelines/01-03_*.py` | Lakeflow Declarative Pipeline (serverless): bronze (Autoloader) → silver (branch reference join + productivity metric) → gold (monthly rollup, satisfaction ranking) |
| `src/jobs/reference_data_refresh.py` | Loads the branches reference CSV |
| `dashboards/branch_performance.lvdash.json` | Branch performance table |
| `resources/*.yml` | Bundle resources: pipeline, orchestration job, serverless SQL warehouse, dashboard |

**This solution's `src/pipelines/*.py` files are byte-for-byte identical to
`adb-branchops-hybrid`'s copies of the same files** - the schema prefix and
landing path are injected via pipeline `configuration`, not hardcoded. Only
the two repos' `resources/pipeline.yml` (serverless vs classic cluster)
differ. That's deliberate: it isolates the serverless-vs-hybrid compute
comparison from any difference in business logic.

## Deploy

```powershell
databricks bundle validate -t prod
databricks bundle deploy -t prod
databricks bundle run branchops_orchestration -t prod   # or wait for the daily 06:00 schedule
```

## Not replicated

No `dr` target, no Deep Clone job - this solution stays in France Central
only, by design (non-critical).


