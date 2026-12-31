# Guice File Store Module Specification

## Purpose
Provides the file store of `osgi-filestore` to an application that runs on Guice without OSGi.

## Requirements

### Requirement: File store by type
`JudoFileStoreModule` SHALL bind `FileStoreService` to a directory, a table in the database of the application or an S3 bucket. The defaults SHALL be those of Karaf.

#### Scenario: Upload and download
- **WHEN** a file is posted to `/<name>/upload` with an upload token
- **THEN** the answer SHALL contain a download token, and `/<name>/download` SHALL return the same content with it

#### Scenario: Request without a valid token
- **WHEN** a request has no token, or a token of another key, application or file
- **THEN** it SHALL be refused

#### Scenario: No type
- **WHEN** the type is not set
- **THEN** there SHALL be no servlets and no `FileStoreService`, but upload tokens can still be created

### Requirement: Same data as on Karaf
The table SHALL be `STORE_<NAME>` and SHALL be created with the change set of Karaf, under the same name of the change log. Tokens SHALL have the same key, issuer and audience.

#### Scenario: Database of Karaf
- **WHEN** the application starts on a database where Karaf has created the table
- **THEN** Liquibase SHALL find nothing to do, and the existing files SHALL be available

#### Scenario: Another change log of the same name
- **WHEN** another jar on the class path contains `liquibase/changelog.xml`
- **THEN** it SHALL NOT be used

### Requirement: No OSGi at runtime
The module SHALL work without OSGi classes on the class path.

#### Scenario: Application without OSGi
- **WHEN** an application uses the module and has no OSGi classes on its class path
- **THEN** files can be uploaded and downloaded

### Requirement: Jakarta servlets
The upload and download servlets SHALL be `jakarta.servlet` servlets, mounted on the context handler of the embedded web server.

#### Scenario: Upload and download on the embedded web server
- **GIVEN** an injector with `JudoJettyModule` and a file store module
- **WHEN** a file is sent to `/<name>/upload` with a valid token and then requested from `/<name>/download`
- **THEN** the downloaded content SHALL be equal to the uploaded content
