# JUDO Security Keycloak CXF

## Overview

This module provides Apache CXF integration for Keycloak authentication. It includes:

- **KeycloakLoginInterceptor** - CXF interceptor for JWT token validation
- **KeycloakSecurityContext** - Security context wrapper for authenticated principals

The interceptor extracts Bearer tokens from HTTP requests, validates them against Keycloak, and populates the CXF security context with the authenticated principal.

## Key Components

### KeycloakLoginInterceptor

CXF phase interceptor that validates Keycloak JWT tokens and establishes security context.

```java
KeycloakLoginInterceptor interceptor = KeycloakLoginInterceptor.builder()
    .realmExtractor(realmExtractor)
    .asmModel(asmModel)
    .openIdConfigurationProvider(keycloakConnector)
    .transformationTraceService(traceService)
    .build();

// Register with CXF endpoint
endpoint.getInInterceptors().add(interceptor);
```

**Interceptor Phase**: `UNMARSHAL`

**Authentication Flow**:
1. Extract actor type from request using `RealmExtractor`
2. Get realm name from actor type annotations
3. Extract Bearer token from `Authorization` header
4. Validate token using `KeycloakTokenVerifier`
5. Map token claims to actor attributes
6. Set `SecurityContext` with `JudoPrincipal`

### KeycloakSecurityContext

Implements CXF `SecurityContext` interface, wrapping a `JudoPrincipal`.

```java
KeycloakSecurityContext context = KeycloakSecurityContext.builder()
    .userPrincipal(JudoPrincipal.builder()
        .name("username")
        .realm("my-realm")
        .client("my-app")
        .attributes(tokenAttributes)
        .build())
    .build();

// Check role (uses 'azp' claim - authorized party / issued for)
boolean hasRole = context.isUserInRole("my-app");

// Get principal
JudoPrincipal principal = context.getUserPrincipal();
```

## Authentication Flow

```
HTTP Request
    |
    v
+-------------------+
|  Extract Actor    |  RealmExtractor determines actor type from request
|  Type from URL    |
+-------------------+
    |
    v
+-------------------+
|  Get Realm from   |  Actor type has @realm annotation
|  Actor Annotation |
+-------------------+
    |
    v
+-------------------+
|  Extract Bearer   |  Authorization: Bearer <token>
|  Token            |
+-------------------+
    |
    v
+-------------------+
|  Find Realm       |  KeycloakTokenVerifier of the realm, created at the first login
|  Verifier         |
+-------------------+
    |
    v
+-------------------+
|  Verify Token     |  Signature, issuer, subject, type and expiry
+-------------------+
    |
    v
+-------------------+
|  Map Claims to    |  AttributeBinding maps token claims to actor attributes
|  Attributes       |
+-------------------+
    |
    v
+-------------------+
|  Create Security  |  JudoPrincipal with username, realm, client, attributes
|  Context          |
+-------------------+
    |
    v
+-------------------+
|  Set MDC User     |  MDC.put("user", username) for logging
+-------------------+
```

## Token Validation

`KeycloakTokenVerifier` checks the token with `jose4j`, without the Keycloak libraries. Accepted are only tokens that:

- are signed with a current RSA signing key of the realm (`RS256`, `RS384`, `RS512`) and name that key (`kid`)
- have the issuer that Keycloak reports for the realm
- have a subject, the type `Bearer` and an expiration time in the future

The audience is not checked.

Issuer and address of the keys come from `<server>/realms/<realm>/.well-known/openid-configuration`, read at the first login (`RealmKeys`). A new signing key of the realm works without a restart, the keys are read again after 5 minutes at the latest. If Keycloak does not answer, or the answer has no RSA signing key, the known keys are kept. Tokens with unknown keys cause at most one request to Keycloak in 10 seconds, also if the request fails (1 second as long as no key is known). One request is given up after 5 seconds; the login that started it waits for it, others with a known key do not. RSA keys have to be at least 2048 bits long.

## Claim Mapping

Token claims are mapped to actor attributes using `AttributeBinding` from the Keycloak model:

```
Token Claim          Actor Attribute
------------         ----------------
preferred_username   username (if claim type is USERNAME)
email                email (if claim type is EMAIL)
azp                  (used for role checking)
...                  (custom bindings from model)
```

## Error Handling

### Token Expired

```java
AuthenticationRequiredException
  - code: "ACCESS_TOKEN_EXPIRED"
  - level: ERROR
```

### Invalid Token

```java
AuthenticationException("Authentication failed")
```

Exceptions caught:
- `TokenNotActiveException` - Token expired
- `VerificationException` - Signature invalid
- `JWSInputException` - Malformed token
- `IOException` - Token parsing error

## Integration with CXF

### JAX-RS Endpoint

```java
JAXRSServerFactoryBean factory = new JAXRSServerFactoryBean();
factory.setServiceBean(myResource);
factory.getInInterceptors().add(keycloakLoginInterceptor);
Server server = factory.create();
```

### Guice Integration

When using `judo-runtime-core-guice-keycloak`, the interceptor is automatically registered:

```java
Injector injector = Guice.createInjector(
    new JudoKeycloakModule(JudoKeycloakModuleConfiguration.builder()
        .keycloakServerUrl("http://keycloak:8080/auth")
        .keycloakAdminUser("admin")
        .keycloakAdminPassword("admin")
        .build())
);

KeycloakLoginInterceptor interceptor = injector.getInstance(KeycloakLoginInterceptor.class);
```

## Required Dependencies

This module requires:

- `judo-runtime-core-security` - Core security interfaces
- `judo-runtime-core-security-keycloak` - Keycloak connector (for `OpenIdConfigurationProvider`)
- `jose4j` - signature and claims of the token
- `cxf-core` - Apache CXF interceptor framework

## Security Considerations

1. **Token Validation**: All tokens are validated against Keycloak public keys
2. **SSL**: Certificates are checked with the trust store of the JVM. Use `https` for the server URL outside of a private network
3. **Logging**: Username is added to MDC for audit logging
4. **Tokens** are never logged, at no level

## Troubleshooting

### Token Validation Failures

The reason is logged at INFO level, without data of the token. `error codes of jose4j` are the constants of `org.jose4j.jwt.consumer.ErrorCodes`, for example 12 for a wrong issuer.

### Missing Realm

If the actor type doesn't have a `@realm` annotation, authentication is skipped (anonymous access).

### Clock Skew

Token expiration is strict. Ensure server clocks are synchronized with Keycloak.

## Related Modules

- `judo-runtime-core-security` - Core security interfaces
- `judo-runtime-core-security-keycloak` - Keycloak connector
- `judo-runtime-core-guice-keycloak` - Guice bindings
- `judo-runtime-core-jaxrs-cxf` - CXF JAX-RS integration
