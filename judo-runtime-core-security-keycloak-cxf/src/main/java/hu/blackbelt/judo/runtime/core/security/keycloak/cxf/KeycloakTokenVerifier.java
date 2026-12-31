package hu.blackbelt.judo.runtime.core.security.keycloak.cxf;

/*-
 * #%L
 * JUDO Services Keycloak Security for CXF
 * %%
 * Copyright (C) 2018 - 2023 BlackBelt Technology
 * %%
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License 2.0 which is available at
 * http://www.eclipse.org/legal/epl-2.0.
 *
 * This Source Code may also be made available under the following Secondary
 * Licenses when the conditions for such availability set forth in the Eclipse
 * Public License, v. 2.0 are satisfied: GNU General Public License, version 2
 * with the GNU Classpath Exception which is
 * available at https://www.gnu.org/software/classpath/license.html.
 *
 * SPDX-License-Identifier: EPL-2.0 OR GPL-2.0 WITH Classpath-exception-2.0
 * #L%
 */

import com.fasterxml.jackson.databind.ObjectMapper;
import org.jose4j.http.Get;
import org.jose4j.http.SimpleGet;
import org.jose4j.jwa.AlgorithmConstraints;
import org.jose4j.jwk.HttpsJwks;
import org.jose4j.jws.AlgorithmIdentifiers;
import org.jose4j.jwt.consumer.ErrorCodeValidator;
import org.jose4j.jwt.consumer.ErrorCodes;
import org.jose4j.jwt.consumer.InvalidJwtException;
import org.jose4j.jwt.consumer.JwtConsumer;
import org.jose4j.jwt.consumer.JwtConsumerBuilder;
import org.jose4j.keys.resolvers.HttpsJwksVerificationKeyResolver;
import org.jose4j.keys.resolvers.VerificationKeyResolver;
import org.jose4j.lang.UnresolvableKeyException;

import java.io.IOException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Checks the access tokens of one Keycloak realm.
 * <p>
 * Accepted are only tokens that are signed with a current RSA signing key of the realm and have the issuer of the
 * realm, a subject, the type <code>Bearer</code> and an expiration time in the future. The audience is not checked.
 */
class KeycloakTokenVerifier {

    private static final String TOKEN_TYPE = "Bearer";

    /** Unknown keys cause at most one request in this time, otherwise forged tokens could overload Keycloak. */
    private static final long MIN_MILLIS_BETWEEN_KEY_REQUESTS = 10_000;

    /** How long the known keys are used before Keycloak is asked again, if it does not answer. */
    private static final long RETAIN_KEYS_ON_ERROR_SECONDS = 60;

    private static final int CONNECT_TIMEOUT_MILLIS = 5_000;
    private static final int READ_TIMEOUT_MILLIS = 10_000;
    private static final int MAX_RESPONSE_BYTES = 1024 * 1024;

    private static final Set<Integer> TIME_ERRORS = Set.of(ErrorCodes.EXPIRED, ErrorCodes.NOT_YET_VALID);

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private final JwtConsumer jwtConsumer;

    private KeycloakTokenVerifier(final String issuer, final String keysUrl, final SimpleGet http) {
        final HttpsJwks keys = new HttpsJwks(keysUrl);
        keys.setSimpleHttpGet(http);
        keys.setRefreshReprieveThreshold(MIN_MILLIS_BETWEEN_KEY_REQUESTS);
        keys.setRetainCacheOnErrorDuration(RETAIN_KEYS_ON_ERROR_SECONDS);

        jwtConsumer = new JwtConsumerBuilder()
                .setVerificationKeyResolver(requireKeyId(new HttpsJwksVerificationKeyResolver(keys)))
                .setJwsAlgorithmConstraints(AlgorithmConstraints.ConstraintType.PERMIT,
                        AlgorithmIdentifiers.RSA_USING_SHA256, AlgorithmIdentifiers.RSA_USING_SHA384, AlgorithmIdentifiers.RSA_USING_SHA512)
                // encrypted tokens are not used
                .setJweAlgorithmConstraints(AlgorithmConstraints.ALLOW_ONLY_NONE)
                .setExpectedIssuer(issuer)
                .setRequireSubject()
                .setRequireExpirationTime()
                .setSkipDefaultAudienceValidation()
                .registerValidator((ErrorCodeValidator) context -> TOKEN_TYPE.equalsIgnoreCase(context.getJwtClaims().getStringClaimValue("typ"))
                        ? null
                        : new ErrorCodeValidator.Error(ErrorCodes.TYPE_INVALID, "Not a " + TOKEN_TYPE + " token"))
                .build();
    }

    /**
     * Reads the issuer and the address of the keys from Keycloak.
     *
     * @throws IOException if Keycloak does not answer or the realm does not exist
     */
    static KeycloakTokenVerifier ofRealm(final String serverUrl, final String realm) throws IOException {
        final Get http = new Get();
        http.setConnectTimeout(CONNECT_TIMEOUT_MILLIS);
        http.setReadTimeout(READ_TIMEOUT_MILLIS);
        http.setRetries(1);
        http.setResponseBodySizeLimit(MAX_RESPONSE_BYTES);

        final String url = serverUrl.replaceAll("/+$", "") + "/realms/"
                + URLEncoder.encode(realm, StandardCharsets.UTF_8).replace("+", "%20") + "/.well-known/openid-configuration";
        // not OpenIdConfigurationProvider: that one replaces the address of the server with the public one
        final Map<?, ?> configuration = OBJECT_MAPPER.readValue(http.get(url).getBody(), Map.class);
        return new KeycloakTokenVerifier(required(configuration, "issuer", url), required(configuration, "jwks_uri", url), http);
    }

    /**
     * @return claims of the token
     * @throws InvalidTokenException if the token is not accepted
     */
    @SuppressWarnings("unchecked")
    Map<String, Object> verify(final String token) throws InvalidTokenException {
        try {
            return OBJECT_MAPPER.readValue(jwtConsumer.process(token).getJwtClaims().getRawJson(), Map.class);
        } catch (InvalidJwtException ex) {
            throw new InvalidTokenException(ex);
        } catch (IOException ex) {
            throw new IllegalStateException("Claims of the token are not readable");
        }
    }

    private static VerificationKeyResolver requireKeyId(final VerificationKeyResolver resolver) {
        return (jws, nestingContext) -> {
            if (jws.getKeyIdHeaderValue() == null) {
                throw new UnresolvableKeyException("The token does not name its key");
            }
            return resolver.resolveKey(jws, nestingContext);
        };
    }

    private static String required(final Map<?, ?> configuration, final String name, final String url) throws IOException {
        final Object value = configuration.get(name);
        if (!(value instanceof String) || ((String) value).isBlank()) {
            throw new IOException("No " + name + " in " + url);
        }
        return (String) value;
    }

    /**
     * The token is refused. The message and the cause of the original exception contain the token, so they are not kept.
     */
    static class InvalidTokenException extends Exception {

        private final boolean outsideValidity;
        private final boolean keysUnavailable;

        private InvalidTokenException(final InvalidJwtException ex) {
            this(ex, keyRequestError(ex));
        }

        private InvalidTokenException(final InvalidJwtException ex, final IOException keyRequestError) {
            super(keyRequestError != null
                    ? "Keys of the realm are not available: " + keyRequestError
                    : "Token refused, error codes of jose4j: " + ex.getErrorDetails().stream()
                            .map(error -> String.valueOf(error.getErrorCode())).collect(Collectors.joining(", ")));
            keysUnavailable = keyRequestError != null;
            outsideValidity = !ex.getErrorDetails().isEmpty()
                    && ex.getErrorDetails().stream().allMatch(error -> TIME_ERRORS.contains(error.getErrorCode()));
        }

        /** The token is correct otherwise, but it has expired or is not valid yet. */
        boolean isOutsideValidity() {
            return outsideValidity;
        }

        /** The token could not be checked, because Keycloak did not return the keys of the realm. */
        boolean isKeysUnavailable() {
            return keysUnavailable;
        }

        private static IOException keyRequestError(final Throwable ex) {
            for (Throwable t = ex; t != null; t = t.getCause()) {
                if (t instanceof IOException) {
                    return (IOException) t;
                }
            }
            return null;
        }
    }
}
