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
import lombok.extern.slf4j.Slf4j;
import org.jose4j.http.Get;
import org.jose4j.jwk.JsonWebKey;
import org.jose4j.jwk.JsonWebKeySet;
import org.jose4j.jwk.VerificationJwkSelector;
import org.jose4j.jws.JsonWebSignature;
import org.jose4j.jwx.JsonWebStructure;
import org.jose4j.keys.resolvers.VerificationKeyResolver;
import org.jose4j.lang.JoseException;
import org.jose4j.lang.UnresolvableKeyException;

import java.io.IOException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.security.Key;
import java.security.interfaces.RSAKey;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;

/**
 * Issuer and signing keys of one Keycloak realm, read when the first token arrives.
 * <p>
 * Anybody can send tokens with unknown keys, so these must neither overload Keycloak nor occupy the threads of the
 * server: only one request runs at a time, the next one has to wait also after a failed request, and known keys are
 * returned without waiting for a request of another thread.
 */
@Slf4j
class RealmKeys implements VerificationKeyResolver {

    static final long MIN_SECONDS_BETWEEN_REQUESTS = 10;

    /** As long as no key is known, nobody can log in. */
    static final long MIN_SECONDS_BETWEEN_FIRST_REQUESTS = 1;

    /** A key that was removed from the realm is accepted at most this long, if Keycloak is available. */
    static final long MAX_AGE_SECONDS = 300;

    /** How long a token with an unknown key waits for the request of another thread. */
    private static final long MAX_WAIT_SECONDS = 1;

    private static final int CONNECT_TIMEOUT_MILLIS = 2_000;
    private static final int READ_TIMEOUT_MILLIS = 5_000;
    private static final int MAX_RESPONSE_BYTES = 1024 * 1024;

    /** Lower limit of jose4j. */
    private static final int MIN_RSA_KEY_BITS = 2048;

    private final String configurationUrl;
    private final LongSupplier nanoTime;
    private final Get http = new Get();
    private final ReentrantLock requestLock = new ReentrantLock();

    private volatile String issuer;
    private volatile String keysUrl;
    private volatile List<JsonWebKey> keys;
    private volatile long keysReadAt;
    private volatile Long lastRequestAt;

    RealmKeys(final String serverUrl, final String realm, final LongSupplier nanoTime) {
        // not OpenIdConfigurationProvider: that one replaces the address of the server with the public one
        this.configurationUrl = serverUrl.replaceAll("/+$", "") + "/realms/"
                + URLEncoder.encode(realm, StandardCharsets.UTF_8).replace("+", "%20") + "/.well-known/openid-configuration";
        this.nanoTime = nanoTime;
        http.setConnectTimeout(CONNECT_TIMEOUT_MILLIS);
        http.setReadTimeout(READ_TIMEOUT_MILLIS);
        http.setRetries(0);
        http.setResponseBodySizeLimit(MAX_RESPONSE_BYTES);
    }

    /** Known after the first successful {@link #resolveKey}. */
    String getIssuer() {
        return issuer;
    }

    @Override
    public Key resolveKey(final JsonWebSignature jws, final List<JsonWebStructure> nestingContext) throws UnresolvableKeyException {
        if (jws.getKeyIdHeaderValue() == null) {
            throw new KeyProblem("The token does not name its key");
        }
        Key key = find(jws);
        if (key == null || secondsSince(keysReadAt) >= MAX_AGE_SECONDS) {
            request(jws, key != null);
            key = find(jws);
        }
        if (key == null) {
            throw new KeyProblem(keys == null ? "The keys of the realm are not available" : "The key of the token is not a signing key of the realm");
        }
        if (key instanceof RSAKey && ((RSAKey) key).getModulus().bitLength() < MIN_RSA_KEY_BITS) {
            throw new KeyProblem("The signing key of the realm is shorter than " + MIN_RSA_KEY_BITS + " bits");
        }
        return key;
    }

    private Key find(final JsonWebSignature jws) throws UnresolvableKeyException {
        final List<JsonWebKey> currentKeys = keys;
        if (currentKeys == null) {
            return null;
        }
        try {
            final JsonWebKey key = new VerificationJwkSelector().select(jws, currentKeys);
            return key != null ? key.getKey() : null;
        } catch (JoseException ex) {
            throw new KeyProblem("The key of the token cannot be selected");
        }
    }

    private void request(final JsonWebSignature jws, final boolean keyKnown) throws UnresolvableKeyException {
        if (!isRequestAllowed() || !lock(keyKnown)) {
            return;
        }
        try {
            // another thread may have read them in the meantime
            if (isRequestAllowed() && (keyKnown || find(jws) == null)) {
                read();
            }
        } finally {
            requestLock.unlock();
        }
    }

    private boolean isRequestAllowed() {
        final Long last = lastRequestAt;
        return last == null || secondsSince(last) >= (keys != null ? MIN_SECONDS_BETWEEN_REQUESTS : MIN_SECONDS_BETWEEN_FIRST_REQUESTS);
    }

    private boolean lock(final boolean keyKnown) {
        try {
            return keyKnown
                    ? requestLock.tryLock()
                    : requestLock.tryLock(keys != null ? MAX_WAIT_SECONDS * 1000 : CONNECT_TIMEOUT_MILLIS + READ_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private void read() {
        try {
            if (keysUrl == null) {
                final Map<?, ?> configuration = new ObjectMapper().readValue(http.get(configurationUrl).getBody(), Map.class);
                issuer = required(configuration, "issuer");
                keysUrl = required(configuration, "jwks_uri");
            }
            keys = List.copyOf(new JsonWebKeySet(http.get(keysUrl).getBody()).getJsonWebKeys());
            keysReadAt = nanoTime.getAsLong();
        } catch (IOException | JoseException | RuntimeException ex) {
            log.error("Could not read the keys of the realm from {}: {}", keysUrl != null ? keysUrl : configurationUrl, ex.toString());
        } finally {
            lastRequestAt = nanoTime.getAsLong();
        }
    }

    private String required(final Map<?, ?> configuration, final String name) throws IOException {
        final Object value = configuration.get(name);
        if (!(value instanceof String) || ((String) value).isBlank()) {
            throw new IOException("No " + name + " in the configuration of the realm");
        }
        return (String) value;
    }

    private long secondsSince(final long time) {
        return TimeUnit.NANOSECONDS.toSeconds(nanoTime.getAsLong() - time);
    }

    /** Its message never contains data of the token. */
    static class KeyProblem extends UnresolvableKeyException {

        private KeyProblem(final String message) {
            super(message);
        }
    }
}
