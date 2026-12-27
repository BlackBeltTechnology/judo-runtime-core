# AGENTS.md — `judo-runtime-core-dao-rdbms-hsqldb/src/main/java/hu/blackbelt/judo/runtime/core/dao/rdbms/hsqldb`

HSQLDB binding of the generic RDBMS DAO: dialect identity, schema bootstrap, and
sequence access.

| File | Purpose |
| --- | --- |
| `HsqldbDialect.java` | Implements `Dialect` for HSQLDB. `getName()` returns the literal `"hsqldb"` used to select dialect-specific mappers and SQL fragments; `getDualTable()` returns `"INFORMATION_SCHEMA"."SYSTEM_USERS"` as the from-less select target, so generated SQL must always qualify a dual table rather than omit `FROM`. `prepareTimeZone` installs `HsqldbTimeZoneFunctions`, nothing for UTC. See change: JNG-6485. |
| `HsqldbRdbmsInit.java` | Implements `RdbmsInit` by delegating `execute(DataSource)` to `SimpleLiquibaseExecutor.createDatabase(dataSource, liquibaseModel)`. Lombok `@Builder` requires both `@NonNull liquibaseExecutor` and `@NonNull liquibaseModel`; the model is fixed at construction, so one instance bootstraps exactly one schema. |
| `HsqldbRdbmsSequence.java` | Implements `Sequence<Long>` over HSQLDB `NEXT VALUE FOR` / `CURRENT VALUE FOR` via `NamedParameterJdbcTemplate` → see `HsqldbRdbmsSequence.java.AGENTS.md` |
| `HsqldbTimeZoneFunctions.java` | Generates SQL functions converting timestamps UTC ↔ zone from Java `ZoneRules` (HSQLDB has no named zones). Binary-search `CASE`, all clock changes 1800–2200. `of(ZoneId)` cached, `getUtcToLocalName()`, `getLocalToUtcName()`, `install(DataSource)` creates missing ones. Name = zone + CRC32 of content: never replaced, zones coexist. Repeated local time → second one, skipped → moved forward (same as PostgreSQL). Creating commits: own connection, no open transaction in the thread. See change: JNG-6485. |
