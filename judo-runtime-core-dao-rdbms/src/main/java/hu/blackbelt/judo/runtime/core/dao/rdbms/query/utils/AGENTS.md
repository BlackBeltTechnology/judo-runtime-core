# AGENTS.md — `judo-runtime-core-dao-rdbms/src/main/java/hu/blackbelt/judo/runtime/core/dao/rdbms/query/utils`

| File | Purpose |
| --- | --- |
| `ContainerReferenceUtil.java` | `usesContainerWithoutNavigation(SubSelect)`: subselect starts from all records of type, filter or ordering uses container (`self`). Container not on navigation path, must be joined separately. Used by `RdbmsResultSet`, `FilterJoinProcessor`, `SelectStatementExecutor`. See change: self-in-static-collection-filter |
| `RdbmsAliasUtil.java` | Static alias-name builder for generated SQL. `getTargetColumnAlias(target, alias)` returns `alias + "_" + target.getIndex()`; `getInstanceIdsKey`/`getParentIdsKey`, `getNavigationSubSelectAlias`, `AGGREGATE_PREFIX = "aggr_"`. → see `RdbmsAliasUtil.java.AGENTS.md` |
