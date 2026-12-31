## ADDED Requirements

### Requirement: Jakarta REST API
The exception mappers, the message body writer, the parameter converter and the request filter SHALL implement the interfaces of `jakarta.ws.rs` 4.0 and SHALL NOT refer to `javax.ws.rs` or `javax.servlet`.

#### Scenario: Bundle imports the Jakarta packages
- **WHEN** the bundle is built
- **THEN** its `Import-Package` header SHALL contain `jakarta.ws.rs` packages with the version range `[4.0,5)` and no `javax.ws.rs` or `javax.servlet` package
