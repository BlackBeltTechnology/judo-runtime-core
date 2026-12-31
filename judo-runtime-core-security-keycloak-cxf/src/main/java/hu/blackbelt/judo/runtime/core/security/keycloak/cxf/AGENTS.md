# AGENTS.md — `judo-runtime-core-security-keycloak-cxf/src/main/java/hu/blackbelt/judo/runtime/core/security/keycloak/cxf`

| File | Purpose |
| --- | --- |
| `KeycloakLoginInterceptor.java` | CXF `Phase.UNMARSHAL` interceptor; `handleMessage` verifies `Bearer` token with `KeycloakTokenVerifier`, installs `KeycloakSecurityContext`. → see `KeycloakLoginInterceptor.java.AGENTS.md` |
| `KeycloakSecurityContext.java` | CXF `SecurityContext` carrying a `JudoPrincipal`. `isUserInRole(String)` matches the role only against the token's `azp` claim (`ISSUED_FOR_KEY`); realm/client roles never match. Callers must set `userPrincipal` before use — null principal NPEs in `isUserInRole`. |
| `KeycloakTokenVerifier.java` | Checks access tokens of one realm with `jose4j`: RSA signature, issuer, subject, `typ=Bearer`, `exp`. Constructor does not connect. `InvalidTokenException` never contains the token. See change: JNG-6564. |
| `RealmKeys.java` | Issuer and signing keys of one realm, read lazily. `kid` required, RSA >= 2048 bits. One request at a time, next one after 10 s also after a failure, keys older than 5 min are read again, known keys never wait for another thread, at most 5 other threads wait. Issuer and keys within 5 s, no redirects. Answer without RSA signing key keeps the old keys. Replaces `HttpsJwks` of `jose4j`, which does not limit failed requests. See change: JNG-6564. |
