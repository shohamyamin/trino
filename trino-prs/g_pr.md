## Description

Partial aggregations over `GroupId` (`GROUPING SETS`, `ROLLUP`, `CUBE`) first aggregate on all grouping columns below `GroupId`, and an intermediate aggregation above `GroupId` combines the copies. Rows that agree on all grouping columns fall into the same group in every grouping set, so combining them before `GroupId` reduces the rows that are copied and hashed.

- **Add exchanges below GroupId aggregations**: `AddExchangesBelowPartialAggregationOverGroupIdRuleSet` also matches an intermediate aggregation over `GroupId`, and estimates its effectiveness from the statistics of the rows below the partial aggregation under `GroupId`. No plan changes on its own.
- **Pre-aggregate rows below GroupId**: adds `PushPartialAggregationThroughGroupId`. The rule is skipped when statistics show that the combinations of the grouping columns are close to unique. Columns from one table scan are bounded together by the rows of that scan, and only columns from different scans are assumed to be independent. Adaptive partial aggregation still turns the pre-aggregation off when it doesn't reduce rows.

Tests: `TestPushPartialAggregationThroughGroupId`, `TestAddExchangesBelowPartialAggregationOverGroupIdRuleSet`, a plan test in `TestLogicalPlanner`, result tests in `TestGroupingSets`, and updated TPC-DS Iceberg plans for q05, q14a, q22, q27, q36, q70, q77, q80 and q86.

## Additional context and related issues

Fixes #ISSUE

Measured with [LakeDive Bench](https://github.com/LakeDive/bench) on TPC-DS SF10, Iceberg, unpartitioned tables, one node with 4 vCPU and 10 GB, 5 measured runs per query, all 99 queries, against trinodb/trino@6021807 (the commit this branch was based on when measured; the patches are unchanged after rebasing onto current master). Changes are listed where the 95% bootstrap interval excludes zero.

| Query | Wall time | CPU time |
|---|---|---|
| q22 | -84.0% | -85.7% |
| q86 | -40.9% | -45.9% |
| q70 | -32.6% | -37.5% |
| q36 | -14.2% | -18.4% |
| All 99 queries, geomean | -3.4% | -3.6% |

The plan changed in 9 queries (q05, q14, q22, q27, q36, q70, q77, q80, q86). All 9 return the same rows as the baseline, and none of them got slower. An earlier full run against trinodb/trino@9416c94, before the rebase, gave the same picture (q22 -85.1% wall and -86.0% CPU, geomean -3.4% wall), and a run of only the 9 changed queries on another machine gave -29.2% wall and -33.3% CPU geomean.

Reports, with per-query plans: [full run after the rebase](https://bench.lakedive.org/runs/20261213T180535Z-8991c9), [full run before the rebase](https://bench.lakedive.org/runs/20261130T231831Z-7ae74e), [changed plans only](https://bench.lakedive.org/runs/20261211T094407Z-ebdff0).

## Release notes

( ) This is not user-visible or is docs only, and no release notes are required.
( ) Release notes are required. Please propose a release note for me.
(x) Release notes are required, with the following suggested text:

```markdown
## General
* Improve performance of queries with `GROUPING SETS`, `ROLLUP` or `CUBE`. ({issue}`ISSUE`)
```


---
\U0001F916 Generated with [Claude Code](https://claude.com/claude-code)
