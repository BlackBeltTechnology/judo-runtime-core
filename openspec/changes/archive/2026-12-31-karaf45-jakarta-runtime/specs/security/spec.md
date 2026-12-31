## MODIFIED Requirements

### Requirement: Realm Extraction from HTTP Requests
`RealmExtractor` SHALL extract the actor type from the `jakarta.servlet.http.HttpServletRequest` to determine the security realm for authentication.

#### Scenario: Path-based realm extraction
- **GIVEN** a `PathInfoRealmExtractor` initialized with an ASM model containing actor types
- **WHEN** `extractActorType` is called with a request whose `pathInfo` is `/com/example/MyActor/someOperation`
- **THEN** the `EClass` for `com.example.MyActor` is returned

#### Scenario: No matching actor type
- **GIVEN** a `PathInfoRealmExtractor` and a request with `pathInfo` that matches no actor
- **WHEN** `extractActorType` is called
- **THEN** `Optional.empty()` is returned

#### Scenario: Null path info
- **GIVEN** a request with null `pathInfo`
- **WHEN** `extractActorType` is called
- **THEN** `Optional.empty()` is returned
