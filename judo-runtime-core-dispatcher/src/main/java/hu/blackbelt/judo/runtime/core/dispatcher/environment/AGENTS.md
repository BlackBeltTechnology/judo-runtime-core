# AGENTS.md — `judo-runtime-core-dispatcher/src/main/java/hu/blackbelt/judo/runtime/core/dispatcher/environment`

Suppliers and functions that back JQL environment variables (`SYSTEM`, `ENVIRONMENT`,
`actor`, `principal`, `SEQUENCE`, request parameters). Each one is registered into
`DefaultVariableResolver` under a category, which dispatches `category:key` lookups to them.

| File | Purpose |
| --- | --- |
| `AccessTokenVariableProvider.java` | Resolves access-token claims as `Function<String, Object>`. Reads `Dispatcher.PRINCIPAL_KEY` from `Context`; returns `JudoPrincipal.getAttributes().get(key)`, or `principal.getName()` when the principal is a plain `java.security.Principal` and key equals `name`. Requires `@NonNull context`; any other key on a plain principal logs a warning and yields `null`. |
| `ActorVariableProvider.java` | Resolves actor fields as `Function<String, Object>`. Reads the `Map` stored under `Dispatcher.ACTOR_KEY` in `Context` and returns `actor.get(key)`. Built via `@Builder`/`setContext`; absent actor map yields `null` instead of throwing. |
| `CurrentDateProvider.java` | `InstantSupplier<LocalDate>` for the `SYSTEM` date variable: day of the instant in `zoneId`. `zoneId` defaults to `ZoneId.systemDefault()` and is settable; `get()` uses the clock, `get(Instant)` the request instant. See change: JNG-6429 |
| `CurrentTimeProvider.java` | `InstantSupplier<LocalTime>`: time of the instant in `zoneId`, truncated to `ChronoUnit.MILLIS`. `zoneId` defaults to `ZoneId.systemDefault()`; callers must not expect sub-millisecond precision. |
| `CurrentTimestampProvider.java` | `InstantSupplier<LocalDateTime>`: instant in UTC, truncated to `ChronoUnit.MILLIS` (survives DB + browser round trip); stored timestamps are UTC. `zoneId` is ignored, kept for source/binary compatibility. See change: JNG-6429 |
| `DefaultVariableResolver.java` | Implements `VariableResolver` + `VariableResolverManager`; routes `category:key` lookups to registered suppliers/functions and coerces the result. → see `DefaultVariableResolver.java.AGENTS.md` |
| `EnvironmentVariableProvider.java` | Resolves OS/JVM environment as `Function<String, Object>`. Returns `System.getenv(key)` when present, otherwise falls back to `System.getProperty(key)`; needs no `Context` and never throws on a missing key. |
| `InstantSupplier.java` | `Supplier<T>` with additional `get(Instant)`. `DefaultVariableResolver` passes the request instant. See change: JNG-6429 |
| `PrincipalVariableProvider.java` | Resolves principal attributes by invoking the actor's `GET_PRINCIPAL` operation. Reads `Dispatcher.PRINCIPAL_KEY`, resolves `JudoPrincipal.getClient()` to an `EClass` via lazily built `AsmUtils`, calls that operation through `Dispatcher` and returns `payload.get(key)`. Requires `@NonNull` `context`, `asmModel`, `dispatcher`; an unresolvable client fails `checkState` with `Unknown actor:`. |
| `RequestInstant.java` | Instant shared by current date/time/timestamp of a request, static non-inheritable `ThreadLocal` (`Context` map is shared with child threads by reference, pool workers would mix instants). `open()` returns true for the owner (outermost `DefaultDispatcher.callOperation`), which must `close()` first in `finally`: leftover stops the clock of a pooled thread. No dispatcher call → no instant → system clock. See change: JNG-6429 |
| `RequestParametersVariableProvider.java` | Resolves per-request parameters as generic `Function<String, T>`. Exports constant `REQUEST_PARAMETERS_KEY = "__requestParameters"`; reads that `Map` from `Context` and returns the entry, `null` when the map or key is absent. Values are cast to the caller's `T` unchecked, so only `String`-valued parameters are safe. |
| `SequenceProvider.java` | Resolves `SEQUENCE` variables as generic `Function<String, T>` by delegating to `sequence.getNextValue(sequenceName)`. Requires `@NonNull Sequence<T> sequence`; every `apply` advances the sequence, so it must never be registered as cacheable. |
