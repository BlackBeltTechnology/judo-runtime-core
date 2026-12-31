# AGENTS.md — `judo-runtime-core-security-keycloak-cxf/src/main/java/hu/blackbelt/judo/runtime/core/security/keycloak/cxf`

| File | Purpose |
| --- | --- |
| `KeycloakLoginInterceptor.java` | CXF `Phase.UNMARSHAL` interceptor; `handleMessage` verifies `Bearer` token with `KeycloakTokenVerifier`, installs `KeycloakSecurityContext`. → see `KeycloakLoginInterceptor.java.AGENTS.md` |
| `KeycloakSecurityContext.java` | CXF `SecurityContext` carrying a `JudoPrincipal`. `isUserInRole(String)` matches the role only against the token's `azp` claim (`ISSUED_FOR_KEY`); realm/client roles never match. Callers must set `userPrincipal` before use — null principal NPEs in `isUserInRole`. |
| `KeycloakTokenVerifier.java` | Checks access tokens of one realm with `jose4j`: RSA signature, `kid` required, issuer of discovery document, subject, `typ=Bearer`, `exp`. `ofRealm(serverUrl, realm)` reads issuer and key address. `InvalidTokenException` never contains the token. Key requests at most every 10 s. See change: JNG-6564. |
