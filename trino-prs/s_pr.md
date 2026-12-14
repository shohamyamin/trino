## Description

Adds an optional optimization that executes identical plan fragments once and lets every consumer read the same output. It is disabled by default, and enabled with `optimizer.share-common-fragments` or the `share_common_fragments` session property. With the property off, plans and execution don't change.

- **Support several consumers in output buffers**: the pipelined output buffer managers take a consumer count. For partitioned output, the client buffer of consumer c and partition p has id `p * consumerCount + c`, and pages are reference counted, so memory is accounted once and released when the slowest consumer acknowledges them. Buffers with more than one consumer are created with a new `noBlockOnFull` flag, because consumers can wait for each other. Single-consumer outputs are unchanged.
- **Schedule fragments that have several consumers**: `SubPlan` and `StageManager` allow a stage with several parents. A shared stage gets the task lifecycle listeners of all consumers, is cancelled only after all of them stop reading, and the phased execution policy starts it independently of its consumers.
- **Share identical fragments between consumers**: `CommonFragmentDeduplicator` runs after fragmentation and keeps one copy of equivalent subtrees. Dynamic filters that only some copies consume are removed from the shared copy, with limits so that a copy that keeps all its filters is preferred. Only fragments with a known estimated output size up to `optimizer.share-common-fragments-max-size` (default 256MB) are shared, and nothing is shared when retries are enabled.

Docs for both properties are in `properties-optimizer.md`. Tests cover the buffers, the scheduler, the deduplicator and query results (`TestShareCommonFragments`). The commits can be split into three PRs if that is easier to review.

## Additional context and related issues

Fixes #ISSUE. Related: #5878, #22827.

Measured with [LakeDive Bench](https://github.com/LakeDive/bench) on Iceberg, unpartitioned tables, one node with 4 vCPU and 10 GB, 5 measured runs per query, against trinodb/trino@83382a0 (the commit this branch was based on when measured; the patches are unchanged after rebasing onto current master), with the feature enabled and as pushed (disabled). Changes are listed where the 95% bootstrap interval excludes zero.

TPC-DS SF10, enabled:

| Query | Wall time | CPU time | Bytes read |
|---|---|---|---|
| q47 | -66.2% | -66.7% | 401.4 MB → 133.8 MB |
| q57 | -61.2% | -62.0% | 191.8 MB → 63.9 MB |
| q14 | -53.8% | -56.1% | 2.0 GB → 1.1 GB |
| q44 | -44.5% | -47.7% | 527.0 MB → 263.5 MB |
| q23 | -10.4% | -11.4% | 1.3 GB → 1.1 GB |
| All 99 queries, geomean | -4.7% | -4.6% | |

The largest significant slowdown with the feature enabled is +5.1% CPU in q81. The sum of peak memory over the 99 queries went from 14.4 GB to 13.7 GB. Disabled, as pushed: +0.4% wall and +0.2% CPU geomean, which is within noise. q65 and q71 return rows that tie on their `ORDER BY` keys in a different order (q65 also picks different tied rows at its `LIMIT`); they differ the same way between the baseline and the build with the property off.

Recursive CTE hierarchy workload (20 queries, SF1), enabled: geomean -44.4% wall and -53.4% CPU (largest: q08 -63%, q07 -63%, q04 -60% wall; q07 -81% CPU). Two earlier runs gave -45.3% and -49.4% wall. With the property off, unchanged (+0.3%).

Other workloads, enabled: TPC-H SF10 q15 -42.3%, geomean -2.1%. A row-filter workload where an entitlement subquery repeats in every query: four queries -18% to -20%, geomean -6.3% wall and -10.3% CPU. ClickBench SF10, where no query repeats a subquery: -2.5% geomean. The two changes beyond 5% there (q00 -21%, q29 +11.5%) are in queries whose plan did not change, and q29 is also slower with the property off.

Reports, with per-query plans: [TPC-DS](https://bench.lakedive.org/runs/20261211T111858Z-a4976b), [hierarchy](https://bench.lakedive.org/runs/20261214T074403Z-a2a959), [TPC-H](https://bench.lakedive.org/runs/20261211T111656Z-6c1ffb), [row filters](https://bench.lakedive.org/runs/20261211T111339Z-a8f6b3), [ClickBench](https://bench.lakedive.org/runs/20261211T111255Z-31f489).

## Release notes

( ) This is not user-visible or is docs only, and no release notes are required.
( ) Release notes are required. Please propose a release note for me.
(x) Release notes are required, with the following suggested text:

```markdown
## General
* Add support for computing identical parts of a query once, which can improve
  performance of queries that reference a common table expression several times.
  This can be enabled with the `optimizer.share-common-fragments` configuration
  property or the `share_common_fragments` session property. ({issue}`ISSUE`)
```


---
\U0001F916 Generated with [Claude Code](https://claude.com/claude-code)
