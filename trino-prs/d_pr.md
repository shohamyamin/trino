## Description

Adds `RemoveDependentGroupingKeys`. An aggregation groups only by the grouping keys that are column references, and constant keys and deterministic expressions over those columns, as in `GROUP BY x, x - 1, 1`, are computed in a projection after the aggregation. Fewer keys make hashing and the exchanges between partial and final aggregations cheaper. The rule runs in the same optimizer pass as `PreAggregateCaseAggregations` and has no session property.

The rewrite is exact only when equal grouping values can't be told apart, so the referenced columns are limited to types without distinct representations of equal values: not `double` or `real`, where 0.0 and -0.0 are one group, and not `timestamp with time zone`. Expressions that can fail are moved only when they add or subtract an integer constant. For those, the referenced key is checked against the range in which the expression overflows, and such rows evaluate the original expression, which fails as before.

Tests: rule tests in `TestRemoveDependentGroupingKeys` (planner) and query tests in `TestRemoveDependentGroupingKeys` (`sql.query`), including the overflow and floating point cases. `TestPartitionedTpcdsCostBasedPlan` and `TestTpchCostBasedPlan` pass without plan changes.

## Additional context and related issues

Fixes #ISSUE

Measured with [LakeDive Bench](https://github.com/LakeDive/bench) on ClickBench SF10, Iceberg, unpartitioned, one node with 4 vCPU and 10 GB, 5 measured runs per query, against trinodb/trino@9416c94 (the commit this branch was based on when measured; the patch is unchanged after rebasing onto current master). Changes are listed where the 95% bootstrap interval excludes zero.

| Query | Wall time | CPU time |
|---|---|---|
| q35 (`GROUP BY ClientIP, ClientIP - 1, ClientIP - 2, ClientIP - 3`) | -32.1% | -39.5% |
| q34 (`GROUP BY 1, URL`) | -6.9% | within noise |
| All 43 queries, geomean | -1.7% | -1.1% |

Only q34 and q35 change plans, and both return the same rows as the baseline.

Report, with per-query plans: [ClickBench run](https://bench.lakedive.org/runs/20261211T094407Z-e6c00c).

## Release notes

( ) This is not user-visible or is docs only, and no release notes are required.
( ) Release notes are required. Please propose a release note for me.
(x) Release notes are required, with the following suggested text:

```markdown
## General
* Improve performance of `GROUP BY` queries that group by constants or by
  expressions of other grouping columns. ({issue}`ISSUE`)
```


---
\U0001F916 Generated with [Claude Code](https://claude.com/claude-code)
