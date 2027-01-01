# JUDO Keycloak admin client

Client of the Keycloak Admin REST API for applications that manage Keycloak themselves: users, passwords, realms, clients, login flows. It needs only the HTTP client of Java and Jackson, no Keycloak libraries, no RESTEasy, no CXF.

The platform itself does not use it. Checking logins and synchronizing users of the model are in `judo-runtime-core-security-keycloak*`.

```java
KeycloakAdmin admin = KeycloakAdmin.builder()
    .serverUrl("https://auth.example.com/auth")   // with /auth only if the server uses it
    .username("admin").password(password)          // or .realm(..).clientId(..).clientSecret(..) for a service account
    .build();
KeycloakRealm realm = admin.realm("app");

String id = realm.createUser(Map.of("username", email, "email", email, "enabled", true));
realm.setPassword(id, password, false);
realm.changeUser(id, user -> user.put("emailVerified", true));
realm.sendActionsEmail(id, List.of("UPDATE_PASSWORD"), "app-client", "https://app.example.com/", Duration.ofDays(1));
```

Everything else is reached with the general methods. Data are maps in the form of the Admin REST API:

```java
List<Map<String, Object>> steps = realm.list("authentication/flows/{alias}/executions", alias);
```

## Rules

- Keep one instance and share it. Close it when the component stops.
- Put values in `{name}` places, never join them into the path. Only the places are encoded.
- `findUserByName` and `findUsersByEmail` match the whole text. A general `users?username=..` call without `exact=true` also returns users whose name only contains the text (JNG-6561).
- `users` returns at most 100 users without a `max` parameter.
- Searching by attribute has no method: `realm.list("users?q={query}&max=-1", "name:value")`. Use it only for simple text, Keycloak 23 and 26 read special characters in it differently, and 23 does not find long values.
- Since Keycloak 24, attributes of a user that the realm does not allow (`unmanagedAttributePolicy` of `users/profile`) are dropped without an error.
- A call that Keycloak refuses or does not answer throws `KeycloakAdminException`. `getStatus()` is 0 if there was no answer, then a change may have happened. Wrong arguments throw `IllegalArgumentException`.
- The `change` methods are not protected from a change by somebody else at the same time. Keycloak has no version check.

Tested with Keycloak 23.0.7 and 26.0.8.
