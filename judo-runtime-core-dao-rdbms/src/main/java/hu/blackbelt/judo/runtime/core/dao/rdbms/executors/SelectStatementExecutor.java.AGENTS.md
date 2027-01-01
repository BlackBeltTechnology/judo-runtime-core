# `SelectStatementExecutor.java`

SQL read path: `executeSelect` overloads (transfer type + `DAO.QueryCustomizer`, `EReference` navigation from parents, `EAttribute` static data), `countSelect` overloads, `selectMetadata` returning `Optional<Payload>`; all route through private `runQuery`/`countQuery` and recurse via `runSubQuery`/`executeSubQuery`.
`runQuery` builds `RdbmsResultSet`, chunks `instanceIds`/`parentIds` by `chunkSize` (`Lists.partition`), merges rows into per-`Target` `LinkedHashMap`; child records nested under `RdbmsAliasUtil.getParentIdColumnAlias(query.getContainer())` key; repeated `SubSelect` recursion bounded by `maximumRecursionCount` via `subSelectStack`.
Contracts: `queryFactory.getQuery` must know the type else `IllegalArgumentException`; `Select` cloned when filter/orderBy/seek present so cached query pristine; `executeSelect(EReference)` requires prebuilt subselect (`"Subselect must be prepared by query factory"`); `executeSelect(EAttribute)` asserts exactly one row (`"Invalid result set"`); subselect needs `transferRelation`, parent-key record must resolve (`"Unknown parent ID"`).
Constructor registers every expression translator (`MeasuredDecimalConstantTranslator`, comparisons, `KleeneTranslator`, `StringComparisonTranslator`, ...) into `Translator` under `METRICS_SELECT_*`/`METRICS_COUNT_*` scoped metrics with `rdbmsBuilder.openConstantFields()` scope; `getFieldValue` coerces to declared types (custom type registration, `EEnum` → `Integer`, byte arrays → `FileType`, Timestamp/Time offset fixup). Rows are read by `LocalDateTimeColumnMapRowMapper`; custom types still get `java.sql.Timestamp`, their converters are registered for it. See change: JNG-6429

**Moved types.** `Context` (request-time filter conversion through `QueryFactory.dataExpressionToFeature`) is imported from `hu.blackbelt.judo.tatami.asm2query`, no longer from `hu.blackbelt.judo.runtime.core.query`. Its counters are the factory's `getNextSourceIndex()` / `getNextTargetIndex()`, so aliases continue after a restored query model. See change: persisted-query-model

`selectMetadata`: `__createdBy` reads `CREATE_USERNAME`, `__createdById` reads `CREATE_USER_ID`. See change: JNG-6482.

Object selector (`any()`) result goes to its own owner if filter uses `self`, no fallback to all owners. IDs are parent IDs too when only filter uses container (`ContainerReferenceUtil`). See change: self-in-static-collection-filter

Ordering uses container: subquery runs once per owner, shared records have different order. See change: JNG-6436

`isOwnerRequired`: reference queried without owner (null ID) runs without parent IDs if it navigates from all records and does not use `self`. See change: JNG-6523

Joined record repeated in several rows: `mapResults` keeps first `Payload` per ID and `Target`, all owners refer to same instance. Subqueries fill only payloads in `results`, a replaced copy would keep empty lists. `runSubQueries` runs once after last chunk, not per chunk. See change: JNG-6585
