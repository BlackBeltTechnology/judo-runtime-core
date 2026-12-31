# JettyContainer.java

| File | Purpose |
| --- | --- |
| `JettyContainer.java` | Owns embedded Jetty lifecycle. `@Builder` ctor sizes `QueuedThreadPool` from `maxThreads`/`minThreads`/`idleTimeout` (seconds), adds `ServerConnector` on `port` (<=0 maps to 8080), mounts `ServletContextHandler` (SESSIONS) with `SessionHandler` at `contextPath`; port stays closed. `start()` opens port, `isRunning()` tells state, `stop()` waits `stopTimeout` seconds for running requests, then interrupts them. |

**JNG-6487** Failed start throws `IllegalStateException` with cause, so injector creation fails. `stop()` also works after failed start: pool threads are not daemons, would keep process alive.

**JNG-6501** Start split from creation, so servlets can be added before port opens. `Server.setStopTimeout` alone makes stop wait for requests; `StatisticsHandler` not needed.

**JNG-6548** Jetty 12, `ServletContextHandler` and `SessionHandler` from `org.eclipse.jetty.ee10.servlet`: servlets use `jakarta.servlet`.
