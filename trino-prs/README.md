# Trino issues and PRs, ready to open (Dec 14, 2026)

Branches pushed to shohamyamin/trino, rebased on trinodb/trino master ede2eb2e0a:
- pr/groupid-pre-aggregation 2c394a8751
- pr/share-common-fragments 67f6df6f9b
- pr/groupby-dependent-keys 846b63dc83
Tests passed on all three (JDK 25), including TestPartitionedTpcdsCostBasedPlan and TestTpchCostBasedPlan.

| Key | Issue title | PR title | head |
|---|---|---|---|
| g | Pre-aggregate rows below GroupId for GROUPING SETS, ROLLUP and CUBE | Pre-aggregate rows below GroupId | shohamyamin:pr/groupid-pre-aggregation |
| s | Compute identical fragments once when a query repeats a common table expression | Share identical fragments between consumers | shohamyamin:pr/share-common-fragments |
| d | Remove grouping keys that are determined by other grouping keys | Remove grouping keys determined by other keys | shohamyamin:pr/groupby-dependent-keys |

Order: open each issue (type Feature), replace ISSUE in the PR body with its number (two places), then open the PR against master.
