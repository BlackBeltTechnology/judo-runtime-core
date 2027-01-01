# AGENTS.md — `judo-runtime-core-guice-testkit/src/test/java/hu/blackbelt/judo/runtime/core/guice/testkit`

| File | Purpose |
| --- | --- |
| `AuthenticationInterceptorTest.java` | Interceptor added to default provider: `authenticate()` and `success()` called, exception in `success()` rejects call, rejected call never reaches `success()`. See JNG-6507. |
| `InitializerScriptExecutorTest.java` | `InitializerScriptExecutor` through real `DefaultDispatcher` and HSQLDB transactions: order, repeat, rollback, missing implementation, context isolation. See JNG-6059. |
| `JudoTestAnnotationTest.java` | Tests `@JudoTest` annotation: positive/negative scenarios, transaction behavior, DataSource modes `BY_CLASS`/`BY_METHOD`/`SINGLETON`, transaction handling strategies. `@Disabled` — requires real JUDO model named `'test'` absent from test env; stays inert until model provided. |
| `JudoTestFrameworkTest.java` | Tests framework parts needing no real JUDO model: DataSource creation/management via `JudoDatasourceFixture`/`JudoTestExtension`, transaction manager availability, connectivity, error handling, resource cleanup. Export: nested suite `DataSourceFixtureTests`. |
| `OperationRegistryTest.java` | `DispatcherFunctionRegistry` through real dispatcher: missing operations (bound, unbound, abstract), register, unregister, duplicate, unknown; interceptors added while list is read. See JNG-6054. |
| `SchemaVersionCheckTest.java` | Starts application versions on same database through `JudoDefaultModule`; rules run on HSQLDB and PostgreSQL (Testcontainers). See JNG-6502. |
| `logback.xml` | Logback config: `CONSOLE` appender with `PatternLayout` `%d{HH:mm:ss.SSS} [%t] %-5level %logger{36} - %msg%n`, root level `error`. Debug output never reaches console unless root level raised. |