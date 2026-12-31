## MODIFIED Requirements

### Requirement: Multibinder-Based Extension Points
The module SHALL use Guice `Multibinder` to allow extensible registration of JAX-RS providers, in-interceptors, out-interceptors, and fault-interceptors via `CxfQualifiers`.

#### Scenario: Providers are registered via Multibinder
- **GIVEN** a `JudoCxfModule` with default configuration
- **WHEN** `configure()` completes
- **THEN** the `@CxfQualifiers.Providers` set SHALL contain bindings for `ClientExceptionMapper`, `RuntimeExceptionMapper`, `PayloadMessageBodyWriter`, `CrossOriginResourceSharingFilter`, `SetDefaultContentTypePreMatchContainerRequestFilter`, `JacksonXmlBindJsonProvider`, and `ISO8601DateParamHandler`

#### Scenario: Interceptors are registered via Multibinder
- **GIVEN** a `JudoCxfModule` with default configuration
- **WHEN** `configure()` completes
- **THEN** the `@CxfQualifiers.InInterceptors` set SHALL contain the `JudoAuthorizingInterceptor`, and `@CxfQualifiers.FaultInterceptors` SHALL contain the `FaultInterceptor`

## ADDED Requirements

### Requirement: Jakarta REST applications
The module SHALL run on CXF 4 and publish applications that use the `jakarta.ws.rs` API. Applications that use `javax.ws.rs` are not supported.

#### Scenario: Jakarta application is published
- **GIVEN** a `jakarta.ws.rs.core.Application` bound with a `Multibinder`
- **WHEN** the injector is created and the web server is started
- **THEN** the resources of the application SHALL answer below `/<cxfJaxRsServerPath>/<ApplicationPath>`
