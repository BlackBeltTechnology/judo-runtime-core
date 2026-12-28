# AGENTS.md — `judo-runtime-core-guice/src/main/java/hu/blackbelt/judo/runtime/core/guice/accessmanager`

Guice providers for the access-manager layer: the default `AccessManager` and the authentication interceptor provider.

| File | Purpose |
| --- | --- |
| `DefaultAccessManagerProvider.java` | Guice `Provider<AccessManager>`; `@Inject` constructor takes bound `AsmModel` and `AuthenticationInterceptorProvider`, `get()` passes both to `DefaultAccessManager`. Contract: `AsmModel` binding must exist; every `get()` yields a fresh `DefaultAccessManager`. Without provider `success()` of interceptors never runs. See JNG-6507. |
| `DefaultAuthenticationInterceptorProviderProvider.java` | Guice `Provider<AuthenticationInterceptorProvider>`; `get()` returns an anonymous `AuthenticationInterceptorProvider` whose `getAuthenticationInterceptors()` hands back a live `CopyOnWriteArrayList<AuthenticationInterceptor>` seeded empty. Contract: callers register interceptors by adding to the returned collection before dispatch. Bound as singleton: access manager and actor resolver share list. See JNG-6507. |