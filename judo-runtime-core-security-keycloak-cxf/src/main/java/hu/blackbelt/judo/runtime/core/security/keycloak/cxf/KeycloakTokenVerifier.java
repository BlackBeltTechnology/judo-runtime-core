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
import org.jose4j.jwa.AlgorithmConstraints;
import org.jose4j.jws.AlgorithmIdentifiers;
import org.jose4j.jwt.consumer.ErrorCodeValidator;
import org.jose4j.jwt.consumer.ErrorCodes;
import org.jose4j.jwt.consumer.InvalidJwtException;
import org.jose4j.jwt.consumer.JwtConsumer;
import org.jose4j.jwt.consumer.JwtConsumerBuilder;

import java.io.IOException;
import java.util.Map;
import java.util.Set;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

/**
 * Checks the access tokens of one Keycloak realm.
 * <p>
 * Accepted are only tokens that are signed with a current RSA signing key of the realm and have the issuer of the
 * realm, a subject, the type <code>Bearer</code> and an expiration time in the future. The audience is not checked.
 */
class KeycloakTokenVerifier {

    private static final String TOKEN_TYPE = "Bearer";

    private static final Set<Integer> TIME_ERRORS = Set.of(ErrorCodes.EXPIRED, ErrorCodes.NOT_YET_VALID);

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private final JwtConsumer jwtConsumer;

    /** Does not connect to Keycloak yet. */
    KeycloakTokenVerifier(final String serverUrl, final String realm) {
        this(serverUrl, realm, System::nanoTime);
    }

    KeycloakTokenVerifier(final String serverUrl, final String realm, final LongSupplier nanoTime) {
        final RealmKeys keys = new RealmKeys(serverUrl, realm, nanoTime);
        jwtConsumer = new JwtConsumerBuilder()
                .setVerificationKeyResolver(keys)
                .setJwsAlgorithmConstraints(AlgorithmConstraints.ConstraintType.PERMIT,
                        AlgorithmIdentifiers.RSA_USING_SHA256, AlgorithmIdentifiers.RSA_USING_SHA384, AlgorithmIdentifiers.RSA_USING_SHA512)
                // encrypted tokens are not used
                .setJweAlgorithmConstraints(AlgorithmConstraints.ALLOW_ONLY_NONE)
                .setRequireSubject()
                .setRequireExpirationTime()
                .setSkipDefaultAudienceValidation()
                // the claims are checked after the signature, so the issuer is known here
                .registerValidator((ErrorCodeValidator) context -> keys.getIssuer() != null && keys.getIssuer().equals(context.getJwtClaims().getIssuer())
                        ? null
                        : new ErrorCodeValidator.Error(ErrorCodes.ISSUER_INVALID, "Not the issuer of the realm"))
                .registerValidator((ErrorCodeValidator) context -> TOKEN_TYPE.equalsIgnoreCase(context.getJwtClaims().getStringClaimValue("typ"))
                        ? null
                        : new ErrorCodeValidator.Error(ErrorCodes.TYPE_INVALID, "Not a " + TOKEN_TYPE + " token"))
                .build();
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

    /**
     * The token is refused. The message and the cause of the original exception contain the token, so they are not kept.
     */
    static class InvalidTokenException extends Exception {

        private final boolean outsideValidity;

        private InvalidTokenException(final InvalidJwtException ex) {
            super(reason(ex));
            outsideValidity = !ex.getErrorDetails().isEmpty()
                    && ex.getErrorDetails().stream().allMatch(error -> TIME_ERRORS.contains(error.getErrorCode()));
        }

        /** The token is correct otherwise, but it has expired or is not valid yet. */
        boolean isOutsideValidity() {
            return outsideValidity;
        }

        private static String reason(final InvalidJwtException ex) {
            for (Throwable t = ex; t != null; t = t.getCause()) {
                if (t instanceof RealmKeys.KeyProblem) {
                    return t.getMessage();
                }
            }
            return "Token refused, error codes of jose4j: " + ex.getErrorDetails().stream()
                    .map(error -> String.valueOf(error.getErrorCode())).collect(Collectors.joining(", "));
        }
    }
}
