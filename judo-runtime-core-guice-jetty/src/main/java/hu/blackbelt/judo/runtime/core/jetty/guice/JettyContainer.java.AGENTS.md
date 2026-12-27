# JettyContainer.java

| File | Purpose |
| --- | --- |
| `JettyContainer.java` | Owns embedded Jetty lifecycle; `@Builder` ctor runs `start()` which sizes `QueuedThreadPool` from `maxThreads`/`minThreads`/`idleTimeout`, adds `ServerConnector` on `port` (<=0 maps to 8080), mounts `ServletContextHandler` (SESSIONS) with `SessionHandler` at `contextPath`, then `webServer.start()`; `stop()` stops server when it was created. Exposes `servletContextHandler` and qualifier-injectable `port`/`contextPath`/thread settings via `JettyConfigurations`. |

**JNG-6487** Failed start throws `IllegalStateException` with cause, so injector creation fails. `stop()` also works after failed start: pool threads are not daemons, would keep process alive.
