# AGENTS.md — `judo-runtime-core-guice-postgresql/src/test/java/hu/blackbelt/judo/runtime/core/guice/postgresql`

Package-level JUnit tests wiring the PostgreSQL-backed guice module.

| File | Purpose |
| --- | --- |
| `JudoDefaultPostgresqlModuleTest.java` | JUnit 5 smoke test booting `JudoDefaultModule` + `JudoPostgresqlModule` against a Testcontainers `PostgreSQLContainer("postgres:16-alpine")`: picks an ephemeral host port via `ServerSocket(0)`, maps it to container port 5432, feeds container host/user/password/port into the module. `test()` asserts `injector.getInstance(DAO.class)`; `teardownDatasource()` stops the container when still running. |
| `PostgresqlDataSourceProviderTest.java` | `poolSize`, `poolSettings` reach HikariCP; unknown name rejected. Needs no database. See JNG-6056. |
| `PostgresqlDialectTimeZoneTest.java` | Testcontainers `postgres:16-alpine`. `PostgresqlDialect.prepareTimeZone` accepts region zones and fixed offsets; refuses `CET`, `EET`, `MET`, `WET` with `IllegalStateException`, because PostgreSQL ignores their daylight saving time. |
| `PostgresqlRdbmsInitTest.java` | Testcontainers PostgreSQL. Pins checksum of `create-min-max.sql` to Karaf value; covers database of Karaf, of earlier version, dropped and created again. See JNG-6487. |