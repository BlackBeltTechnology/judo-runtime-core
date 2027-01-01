# AGENTS.md — `judo-runtime-core-keycloak-admin/src/main/java/hu/blackbelt/judo/runtime/core/keycloak/admin`

| File | Purpose |
| --- | --- |
| `KeycloakAdmin.java` | Keycloak Admin REST client for applications. `builder()`, `realm(name)`, `createRealm`, general `get`/`list`/`post`/`put`/`delete`. JDK `HttpClient` + Jackson only. Logs in lazily, again 10 s before expiry or once after a 401. One deadline per call (lock wait, login, call, repeat), also for a stalled body: `send` on virtual thread, NOT `sendAsync` (needs common pool, JNG-6570). Never follows redirects (token would leave). Error text has path template, never values or sent data. See change: JNG-6582 |
| `KeycloakAdminException.java` | Refused or unanswered call. `getStatus()` HTTP status, 0 = no answer, change may have happened. See change: JNG-6582 |
| `KeycloakRealm.java` | Calls of one realm: users, password, credentials, logout, actions email, clients, general calls relative to realm. `findUserByName`/`findUsersByEmail` exact, filtered again on client. `change*` read-modify-write whole object, no lock. No search by attribute on purpose (Keycloak 23 and 26 differ). See change: JNG-6582 |
| `Path.java` | Fills `{name}` places, percent-encodes values. Refuses empty, `.` and `..` as path segment. `decode` for the id in `Location`. See change: JNG-6582 |
