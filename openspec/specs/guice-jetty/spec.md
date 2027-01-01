# Guice Jetty Module Specification

## Purpose
Provides a Google Guice module (`JudoJettyModule`) that configures and manages an embedded Jetty servlet container for hosting JUDO REST/JAX-RS services, with configurable port, context path, and thread pool settings.

## Architecture
- **JudoJettyModule** (`hu.blackbelt.judo.runtime.core.jetty.guice.JudoJettyModule`): `AbstractModule` that binds Jetty configuration options and the `JettyContainer` as an eager singleton.
- **JudoJettyModuleConfiguration** (nested in `JudoJettyModule`): Lombok `@Builder` configuration with defaults (port 8181, context path "/", maxThreads 100, minThreads 10, idleTimeout 120 seconds, stopTimeout 10 seconds, autoStart true).
- **JettyConfigurations** (`hu.blackbelt.judo.runtime.core.jetty.guice.JettyConfigurations`): Binding annotations for Jetty configuration (`@JettyServerPort`, `@JettyServerContextPath`, `@JettyServerMaxThreads`, `@JettyServerMinThreads`, `@JettyServerIdleTimeout`, `@JettyServerStopTimeout`, `@JettyServerAutoStart`).
- **JettyContainer** (`hu.blackbelt.judo.runtime.core.jetty.guice.JettyContainer`): Manages the Jetty `Server` lifecycle (start/stop), configures `QueuedThreadPool`, `ServerConnector`, and `ServletContextHandler` with session support.
- **JettyContainerProvider** (`hu.blackbelt.judo.runtime.core.jetty.guice.JettyContainerProvider`): Guice `Provider` for `JettyContainer`; passes every setting and starts the server unless `autoStart` is false.

## Requirements

### Requirement: Jetty Server Lifecycle Management
`JettyContainer` SHALL manage the full lifecycle of an embedded Jetty server. Constructing it SHALL NOT open the port; `start()` opens it and `stop()` shuts the server down.

#### Scenario: Servlets are added before the port is opened
- **GIVEN** a `JudoJettyModule` built with `autoStart(false)`
- **WHEN** the injector is created and servlets are added to the context handler
- **THEN** the port SHALL be closed until `start()` is called, and requests SHALL reach the servlets after it

#### Scenario: Server uses fallback port when configured port is invalid
- **GIVEN** a `JettyContainer` with port set to 0 or negative
- **WHEN** it is constructed
- **THEN** the server SHALL fall back to port 8080

#### Scenario: Server stops gracefully
- **GIVEN** a running `JettyContainer`
- **WHEN** `stop()` is called
- **THEN** the Jetty server SHALL be stopped and `isRunning()` SHALL return false

#### Scenario: Stop during a request
- **GIVEN** a running request and a `stopTimeout` in seconds
- **WHEN** `stop()` is called
- **THEN** no new connection SHALL be accepted, a request that ends within the timeout SHALL get its response, and a longer one SHALL be interrupted

#### Scenario: Server cannot start
- **GIVEN** a port that is already in use
- **WHEN** the server is started, by the injector or with `start()`
- **THEN** the start SHALL fail with the cause, and no Jetty thread SHALL keep running

### Requirement: Thread Pool Configuration
`JettyContainer` SHALL configure the Jetty `QueuedThreadPool` with the provided max threads, min threads, and idle timeout values. The idle timeout is given in seconds.

#### Scenario: Custom thread pool settings
- **GIVEN** a `JudoJettyModule` built with `maxThreads(200)`, `minThreads(20)`, `idleTimeout(60)`
- **WHEN** the `JettyContainer` is created
- **THEN** the Jetty `QueuedThreadPool` SHALL be initialized with maxThreads=200, minThreads=20 and an idle timeout of 60 000 ms

### Requirement: Servlet Context Handler with Session Support
`JettyContainer` SHALL configure a `ServletContextHandler` with session handling enabled. It SHALL be the handler of the EE 10 servlet modules of Jetty 12 and accept `jakarta.servlet` servlets.

#### Scenario: Context handler is configured
- **GIVEN** a `JettyContainer` with contextPath "/api"
- **WHEN** the server starts
- **THEN** a `ServletContextHandler` SHALL be created with `SESSIONS` mode, the context path set to "/api", and a `SessionHandler` attached

#### Scenario: Jakarta servlet is mounted
- **GIVEN** a `jakarta.servlet.http.HttpServlet` added to the context handler
- **WHEN** a request for its path arrives
- **THEN** the servlet SHALL answer it

### Requirement: Configuration Binding
The module SHALL bind all Jetty configuration parameters via qualified annotations.

#### Scenario: Default configuration values are bound
- **GIVEN** a `JudoJettyModule` built with default configuration
- **WHEN** the injector is created
- **THEN** `@JettyServerPort` SHALL resolve to `8181`, `@JettyServerContextPath` to `"/"`, `@JettyServerMaxThreads` to `100`, `@JettyServerMinThreads` to `10`, `@JettyServerIdleTimeout` to `120`, `@JettyServerStopTimeout` to `10`, `@JettyServerAutoStart` to `true`

### Requirement: Eager Singleton Binding
The module SHALL bind `JettyContainer` as an eager singleton. The server SHALL start on injector creation unless `autoStart` is false.

#### Scenario: JettyContainer is eagerly initialized
- **GIVEN** a `JudoJettyModule` with default configuration installed in a Guice injector
- **WHEN** the injector is created
- **THEN** `JettyContainer` SHALL be instantiated and the Jetty server SHALL be running
