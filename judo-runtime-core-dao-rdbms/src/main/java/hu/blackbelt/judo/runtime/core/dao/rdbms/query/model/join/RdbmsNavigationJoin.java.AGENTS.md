# `RdbmsNavigationJoin.java`

Renders a navigation `SubSelect` as a `SELECT DISTINCT` derived table joined into its container: `@Builder` ctor takes `@NonNull SubSelect query`, `RdbmsBuilderContext builderContext`, `boolean withoutFeatures`, `boolean parentIdSelected`, expands navigation joins via `rdbmsBuilder.processJoin(JoinProcessParameters...)`, collects `subJoins`/`subFeatures`/`subConditions`, sets `alias = RdbmsAliasUtil.AGGREGATE_PREFIX + query.getAlias()`, and flags `aggregatedNavigation`.

**Key exports** `getLastJoin()` (deepest join of `query.getJoins()`), `getTableNameOrSubQuery(SqlConverterContext)` emitting `(SELECT DISTINCT … FROM <subFrom> … WHERE … GROUP BY …)` with `GROUP BY` gated on `aggregatedNavigation`, `@Getter List<RdbmsOrderBy> exposedOrderBys`.

**Contracts** ctor `checkArgument`s null base / empty navigation joins; only the last navigation join's orderBys reach `exposedOrderBys`; `subFeatures` carries base id column under `RdbmsAliasUtil.getParentIdColumnAlias(query.getContainer())`.

Object selector uses container (`self`): container joined by `IN (:parentIds)`, parent ID comes from it, not from base. See change: self-in-static-collection-filter

Navigation from all records: subselect filters apply to first record as `EXISTS`; `joinedOwner` gives parent ID, first record ID never does. Owner is first table in `FROM`: HSQLDB 2.7.3 evaluates outer join in `EXISTS` wrong if it refers to joined table. See change: JNG-6523

Aggregations of sort key include calculated ones (`count() * -1`), see `OrderingUtil`. See change: JNG-6563

Aggregation in lambda uses `self` (`usesOtherOuterRecordInNavigation`): owner joined, result set is LATERAL. See change: JNG-6565 Prefix of `OrderBy` nodes set for nested queries of sort keys. See change: JNG-6568

Parent types of base, owner and ordering iterators joined directly after their node (`RdbmsBuilder.insertAncestorJoins`), at end of constructor when all are known. See change: JNG-6569
