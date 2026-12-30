# AGENTS.md — `JudoDefaultModule.java`

| File | Purpose |
| --- | --- |
| `JudoDefaultModule.java` | `JudoDefaultModule extends AbstractModule` wiring the whole JUDO runtime DI graph. Exports `@Builder` constructor plus inner `JudoDefaultModuleBuilder` carrying a default field for every option, `getConfiguration()`, and static `generateNewSecret()` (128 random bytes from `SecureRandom.getInstanceStrong()`, Base64-encoded as `IdentifierSignerSecret` default). `configure()` first `requestInjection(configuration.getInjectModulesTo())` then chains: `configureModels()` binds `AsmModel`, `RdbmsModel`, `MeasureModel`, `ExpressionModel`, `LiquibaseModel` and optionally `KeycloakModel`/`JudoModelLoader` (when `bindModelHolder`); `configureOptions()` binds every option value under its `JudoConfigurationQualifiers` annotation; then one configurer per service, each binding the configured instance when non-null and falling back to a provider — `RdbmsResolverProvider`, `DefaultVariableResolverProvider`, `RdbmsBuilderProvider`, `QueryFactoryProvider`, `SelectStatementExecutorProvider`, `ModifyStatementExecutorProvider`, `ExtendableCoercererProvider`/`CoercererProvider`, `DataTypeManagerProvider`, `UUIDIdentifierProviderProvider`, `DefaultIdentifierSignerProvider`, `DefaultAccessManagerProvider` (eager), `DefaultAuthenticationInterceptorProviderProvider`, `ThreadContextProvider`, `DefaultMetricsCollectorProvider`, `TransformationTraceServiceProvider`, `RdbmsInstanceCollectorProvider`, `RdbmsDAOProvider`, `DefaultActorResolverProvider`, `DispatcherFunctionProviderProvider`, `OperationCallInterceptorProviderProvider`, `DefaultDispatcherProvider` (eager), `ValidatorProviderProvider`, `DefaultPayloadValidatorProvider`, `UnsupportedExportImpl` for `Export`, `PlatformTransactionManagerProvider`. Contract: configured instance beats provider binding for each service; `Export` defaults to `UnsupportedExportImpl` when none configured. |


## Persisted query model

`queryModelMode` option copied by the builder and bound as `@QueryModelMode`; no second `ExpressionModel` binding. See change: persisted-query-model

Binds `@PlatformZoneId ZoneId` from `platformZoneId`, logs it. See change: JNG-6485.

Binds `SimpleLiquibaseExecutor` to `SimpleLiquibaseExecutorProvider`: schema version check unless `rdbmsIgnoreVersionCheck`. See JNG-6502.

Default `AuthenticationInterceptorProvider` is bound as singleton: interceptors added to injected instance are called. See JNG-6507.
