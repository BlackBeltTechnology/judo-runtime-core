# `DefaultVariableResolverProvider.java`

Guice `Provider<VariableResolver>`. `get()` creates `DefaultVariableResolver` and
registers suppliers/functions: `SYSTEM` suppliers
`current_timestamp`/`current_date`/`current_time`, plus `ENVIRONMENT`
(`EnvironmentVariableProvider`), `SEQUENCE` (`SequenceProvider` over injected
`Sequence`), `REQUEST` (`RequestParametersVariableProvider` over `Context`).
Function registration order fixed; names must not collide across namespaces.

**JNG-6487** Registers current user: `ACTOR` (`ActorVariableProvider`), `PRINCIPAL` (`PrincipalVariableProvider`), `USER`
(`AccessTokenVariableProvider`). `PRINCIPAL` looks up `Dispatcher` at first use, because dispatcher needs resolver.

`current_date` / `current_time` use optional `@PlatformZoneId ZoneId`, JVM zone when not bound. See JNG-6485.
