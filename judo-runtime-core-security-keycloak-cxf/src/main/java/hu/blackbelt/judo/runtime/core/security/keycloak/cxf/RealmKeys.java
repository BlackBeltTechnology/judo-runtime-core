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
import org.jose4j.jwk.JsonWebKey;
import org.jose4j.jwk.JsonWebKeySet;
import org.jose4j.jwk.PublicJsonWebKey;
import org.jose4j.jwk.Use;
import org.jose4j.jwk.VerificationJwkSelector;
import org.jose4j.jws.JsonWebSignature;
import org.jose4j.jwx.JsonWebStructure;
import org.jose4j.keys.resolvers.VerificationKeyResolver;
import org.jose4j.lang.JoseException;
import org.jose4j.lang.UnresolvableKeyException;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.Key;
import java.security.interfaces.RSAPublicKey;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

/**
 * Issuer and signing keys of one Keycloak realm, read when the first token arrives.
 * <p>
 * Anybody can send tokens with unknown keys, so these must neither overload Keycloak nor occupy the threads of the
 * server:
 * <ul>
 *     <li>only one request runs at a time, and it is given up after a fixed time,</li>
 *     <li>the next one has to wait, also after a failure,</li>
 *     <li>only a few tokens wait for the request of another thread, the others are refused at once,</li>
 *     <li>tokens with a known key never wait for another thread.</li>
 * </ul>
 */
@Slf4j
class RealmKeys implements VerificationKeyResolver {

    static final long MIN_SECONDS_BETWEEN_REQUESTS = 10;

    /** As long as no key is known, nobody can log in. */
    static final long MIN_SECONDS_BETWEEN_FIRST_REQUESTS = 1;

    /** A key that was removed from the realm is accepted at most this long, if Keycloak is available. */
    static final long MAX_AGE_SECONDS = 300;

    static final int MAX_WAITING_THREADS = 5;

    /** For issuer and keys together, however slowly the answer arrives. */
    private static final long REQUEST_TIMEOUT_MILLIS = 5_000;

    /** How long a token with an unknown key waits for the request of another thread, if other keys are known. */
    private static final long MAX_WAIT_MILLIS = 1_000;

    /** Lower limit of jose4j. */
    private static final int MIN_RSA_KEY_BITS = 2048;

    private static final HttpClient HTTP = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .followRedirects(HttpClient.Redirect.NEVER)
            .connectTimeout(Duration.ofMillis(REQUEST_TIMEOUT_MILLIS))
            .build();

    private final String configurationUrl;
    private final LongSupplier nanoTime;
    private final ReentrantLock requestLock = new ReentrantLock();
    private final Semaphore waitingThreads = new Semaphore(MAX_WAITING_THREADS);

    private volatile Realm realm;
    private volatile Long lastRequestAt;

    RealmKeys(final String serverUrl, final String realmName, final LongSupplier nanoTime) {
        // not OpenIdConfigurationProvider: that one replaces the address of the server with the public one
        this.configurationUrl = serverUrl.replaceAll("/+$", "") + "/realms/"
                + URLEncoder.encode(realmName, StandardCharsets.UTF_8).replace("+", "%20") + "/.well-known/openid-configuration";
        this.nanoTime = nanoTime;
    }

    boolean isIssuer(final String issuer) {
        final Realm current = realm;
        return current != null && current.issuer.equals(issuer);
    }

    @Override
    public Key resolveKey(final JsonWebSignature jws, final List<JsonWebStructure> nestingContext) throws UnresolvableKeyException {
        if (jws.getKeyIdHeaderValue() == null) {
            throw new KeyProblem("The token does not name its key");
        }
        Key key = find(jws);
        if (key == null || secondsSince(realm.readAt) >= MAX_AGE_SECONDS) {
            request(jws, key != null);
            key = find(jws);
        }
        if (key == null) {
            throw new KeyProblem(realm == null ? "The keys of the realm are not available" : "The key of the token is not a signing key of the realm");
        }
        if (((RSAPublicKey) key).getModulus().bitLength() < MIN_RSA_KEY_BITS) {
            throw new KeyProblem("The signing key of the realm is shorter than " + MIN_RSA_KEY_BITS + " bits");
        }
        return key;
    }

    private Key find(final JsonWebSignature jws) throws UnresolvableKeyException {
        final Realm current = realm;
        if (current == null) {
            return null;
        }
        try {
            final JsonWebKey key = new VerificationJwkSelector().select(jws, current.keys);
            return key != null ? key.getKey() : null;
        } catch (JoseException ex) {
            throw new KeyProblem("The key of the token cannot be selected");
        }
    }

    private void request(final JsonWebSignature jws, final boolean keyKnown) throws UnresolvableKeyException {
        if (!isRequestAllowed() || !(requestLock.tryLock() || !keyKnown && waitForLock())) {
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
        return last == null || secondsSince(last) >= (realm != null ? MIN_SECONDS_BETWEEN_REQUESTS : MIN_SECONDS_BETWEEN_FIRST_REQUESTS);
    }

    private boolean waitForLock() {
        if (!waitingThreads.tryAcquire()) {
            return false;
        }
        try {
            return requestLock.tryLock(realm != null ? MAX_WAIT_MILLIS : REQUEST_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return false;
        } finally {
            waitingThreads.release();
        }
    }

    private void read() {
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(REQUEST_TIMEOUT_MILLIS);
        String url = configurationUrl;
        try {
            final Map<?, ?> configuration = new ObjectMapper().readValue(get(url, deadline), Map.class);
            final String issuer = required(configuration, "issuer");
            url = required(configuration, "jwks_uri");
            final List<JsonWebKey> keys = new JsonWebKeySet(get(url, deadline)).getJsonWebKeys().stream()
                    .filter(RealmKeys::isSigningKey)
                    .collect(Collectors.toUnmodifiableList());
            if (keys.isEmpty()) {
                throw new IOException("No RSA signing key in the answer");
            }
            realm = new Realm(issuer, keys, nanoTime.getAsLong());
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        } catch (IOException | JoseException | RuntimeException ex) {
            log.error("Could not read the keys of the realm from {}: {}", url, ex.toString());
        } finally {
            lastRequestAt = nanoTime.getAsLong();
        }
    }

    private static String get(final String url, final long deadline) throws IOException, InterruptedException {
        final CompletableFuture<HttpResponse<String>> answer = HTTP.sendAsync(
                HttpRequest.newBuilder(URI.create(url)).header("Accept", "application/json").build(),
                HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        try {
            final HttpResponse<String> response = answer.get(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
            if (response.statusCode() != 200) {
                throw new IOException("Status " + response.statusCode());
            }
            return response.body();
        } catch (TimeoutException ex) {
            throw new IOException("No complete answer in " + REQUEST_TIMEOUT_MILLIS + " ms");
        } catch (ExecutionException ex) {
            throw new IOException(String.valueOf(ex.getCause()));
        } finally {
            // closes the connection if the answer is not complete
            answer.cancel(true);
        }
    }

    private static boolean isSigningKey(final JsonWebKey key) {
        return key instanceof PublicJsonWebKey && key.getKey() instanceof RSAPublicKey
                && (key.getUse() == null || Use.SIGNATURE.equals(key.getUse()));
    }

    private static String required(final Map<?, ?> configuration, final String name) throws IOException {
        final Object value = configuration.get(name);
        if (!(value instanceof String) || ((String) value).isBlank()) {
            throw new IOException("No " + name + " in the configuration of the realm");
        }
        return (String) value;
    }

    private long secondsSince(final long time) {
        return TimeUnit.NANOSECONDS.toSeconds(nanoTime.getAsLong() - time);
    }

    private static final class Realm {

        private final String issuer;
        private final List<JsonWebKey> keys;
        private final long readAt;

        private Realm(final String issuer, final List<JsonWebKey> keys, final long readAt) {
            this.issuer = issuer;
            this.keys = keys;
            this.readAt = readAt;
        }
    }

    /** Its message never contains data of the token. */
    static class KeyProblem extends UnresolvableKeyException {

        private KeyProblem(final String message) {
            super(message);
        }
    }
}
