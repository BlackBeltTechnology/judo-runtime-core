# Keycloak Admin Client Specification

## Purpose
The keycloak-admin module lets applications manage Keycloak themselves (users, passwords, realms, clients, login flows) without the Keycloak libraries. The platform does not use it.

## Architecture

### Key Classes
- `KeycloakAdmin` -- login of the administrator and general calls of the Admin REST API.
- `KeycloakRealm` -- named methods for the frequent tasks of one realm.
- `KeycloakAdminException` -- refused or unanswered call.

### Integration Points
- Uses the HTTP client of Java and Jackson only. One jar for Karaf (bundle) and for applications without Karaf.
- Data are maps in the form of the Admin REST API, so the module does not depend on the version of the server.

## Requirements

### Requirement: Exact user search
Searching a user by name or email SHALL return only users whose whole name or email is equal, without regard to case.

#### Scenario: Name contained in another name
- **GIVEN** the user `kiss.anna` and no user `anna`
- **WHEN** `findUserByName("anna")` is called
- **THEN** no user is returned

### Requirement: Values cannot change the address
Values SHALL be encoded before they get into the address of a call. An empty value, `.` and `..` SHALL be refused as a part of the path.

#### Scenario: Value with special characters
- **WHEN** a call gets the value `a/../master`
- **THEN** it is sent as one encoded part of the path

### Requirement: Login of the administrator
The client SHALL log in at the first call, use the token for further calls, and log in again before the token expires. A call refused with 401 SHALL be repeated once with a new login.

#### Scenario: Keycloak was restarted
- **GIVEN** a token that Keycloak no longer accepts
- **WHEN** a call is made
- **THEN** the client logs in again and repeats the call once

### Requirement: No secrets in errors
Errors SHALL contain the kind of the call and the reason given by Keycloak, and SHALL NOT add passwords, tokens, the sent data or the values of the path. The reason is the text of Keycloak, which can repeat a value, for example an invalid address. The token SHALL NOT be sent to the target of a redirect.

#### Scenario: Refused password
- **WHEN** Keycloak refuses a new password
- **THEN** the error contains the status and the reason, but not the password or the id of the user

### Requirement: Time limit
Every call SHALL end at the time limit, including the login, waiting for the login of another thread and a repeated call, also if the answer stops half way.

#### Scenario: Answer stops half way
- **GIVEN** a server that sends the headers and a part of the body
- **WHEN** the time limit is reached
- **THEN** the call fails with status 0

#### Scenario: Login does not answer
- **GIVEN** several threads and a server that does not answer the login
- **WHEN** all of them make a call
- **THEN** each call fails at its own time limit, not one after the other
