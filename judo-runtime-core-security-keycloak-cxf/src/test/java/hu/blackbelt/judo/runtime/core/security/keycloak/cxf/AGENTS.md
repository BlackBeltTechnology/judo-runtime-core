# DOX — hu/blackbelt/judo/runtime/core/security/keycloak/cxf (tests)

| File | Purpose |
|------|---------|
| `KeycloakLoginInterceptorTest.java` | `handleMessage` with valid, expired, forged and missing token: principal, attributes, `ACCESS_TOKEN_EXPIRED`, `AuthenticationException`. See change: JNG-6564. |
| `KeycloakTokenVerifierTest.java` | Accepted, expired and forged tokens, new, removed and short signing key, unknown keys in parallel, slow and unavailable Keycloak, useless answers. Adjustable clock. See change: JNG-6564. |
| `TestRealm.java` | Local HTTP server as realm `r`, issuer differs from its address. Builds tokens without jose4j. See change: JNG-6564. |
