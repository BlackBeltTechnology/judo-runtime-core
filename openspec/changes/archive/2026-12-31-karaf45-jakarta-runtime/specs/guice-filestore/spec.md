## ADDED Requirements

### Requirement: Jakarta servlets
The upload and download servlets SHALL be `jakarta.servlet` servlets, mounted on the context handler of the embedded web server.

#### Scenario: Upload and download on the embedded web server
- **GIVEN** an injector with `JudoJettyModule` and a file store module
- **WHEN** a file is sent to `/<name>/upload` with a valid token and then requested from `/<name>/download`
- **THEN** the downloaded content SHALL be equal to the uploaded content
