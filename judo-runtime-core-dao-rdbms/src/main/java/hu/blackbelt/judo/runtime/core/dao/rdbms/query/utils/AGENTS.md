# AGENTS.md — `judo-runtime-core-dao-rdbms/src/main/java/hu/blackbelt/judo/runtime/core/dao/rdbms/query/utils`

| File | Purpose |
| --- | --- |
| `ContainerReferenceUtil.java` | Subselect starts from all records of type, filter or ordering uses outer record (`self`). `getReferencedOwner(SubSelect)` returns that node; two outer records throw `UnsupportedOperationException`. `usesContainerWithoutNavigation`, `usesContainerInObjectSelector` (`any()`). Used by `RdbmsResultSet`, `RdbmsNavigationJoin`, `FilterJoinProcessor`, `SelectStatementExecutor`. See change: self-in-static-collection-filter `getReferencedOwner` scans aggregated features too. `usesContainerInOrdering`: order depends on container. See change: JNG-6436 |
| `RdbmsAliasUtil.java` | Static alias-name builder for generated SQL. `getTargetColumnAlias(target, alias)` returns `alias + "_" + target.getIndex()`; `getInstanceIdsKey`/`getParentIdsKey`, `getNavigationSubSelectAlias`, `AGGREGATE_PREFIX = "aggr_"`. → see `RdbmsAliasUtil.java.AGENTS.md` |
