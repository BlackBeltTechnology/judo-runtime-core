## MODIFIED Requirements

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
