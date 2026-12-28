# AGENTS.md — `JudoDefaultModuleConfiguration.java`

| File | Purpose |
| --- | --- |
| `JudoDefaultModuleConfiguration.java` | Lombok `@Builder @AllArgsConstructor @NoArgsConstructor @Getter @Setter` configuration holder with static `DEFAULT` (builder-built empty instance). Exports ~48 fields: `injectModulesTo` (object requesting injection), `judoModelLoader`, `bindModelHolder`, `queryFactoryCustomJoinDefinitions` (`Map<EReference, CustomJoinDefinition>`, defaults `ConcurrentHashMap`), `rdbmsDaoOptimisticLockEnabled` (true), `rdbmsDaoChunkSize` (1000), `rdbmsDaoMaximumRecursionCount` (3), `actorResolverCheckMappedActors` (false), `actorResolverAcceptableClients` (null), `dispatcherMetricsReturned` (false), `dispatcherEnableDefaultValidation` (true), `dispatcherCaseInsensitiveLike` (false), `dispatcherTrimString` (false), `identifierSignerSecret` (null, falls back to generated), `metricsCollectorConsumer` (no-op `Consumer`), `metricsCollectorEnabled` (false), `metricsCollectorVerbose` (false), `payloadValidatorRequiredStringValidatorOption` (`DefaultPayloadValidatorProvider.ACCEPT_NON_EMPTY`), `threadContextDebugThreadFork` (false), `threadContextInheritableContext` (true), `rdbmsSequenceStart` (1L), `rdbmsSequenceIncrement` (1L), `rdbmsSequenceCreateIfNotExists` (true), plus nullable injected-service overrides: `rdbmsResolver`, `variableResolver`, `rdbmsBuilder`, `queryFactory`, `selectStatementExecutor`, `modifyStatementExecutor`, `extendableCoercer`, `dataTypeManager`, `identifierProvider`, `identifierSigner`, `accessManager`, `authenticationInterceptorProvider`, `context`, `metricsCollector`, `transformationTraceService`, `instanceCollector`, `dao`, `actorResolver`, `dispatcherFunctionProvider`, `operationCallInterceptorProvider`, `dispatcher`, `validatorProvider`, `payloadValidator`, `export`, `platformTransactionManager`. Contract: null override means `JudoDefaultModule` falls back to default provider binding. |


## Persisted query model

`queryModelMode` (`auto` default). See change: persisted-query-model

`platformZoneId` option (null → JVM zone): expressions, `Date!now()`, `Time!now()`. See change: JNG-6485.

`rdbmsIgnoreVersionCheck` option (`false` default, same name as on Karaf). See JNG-6502.
