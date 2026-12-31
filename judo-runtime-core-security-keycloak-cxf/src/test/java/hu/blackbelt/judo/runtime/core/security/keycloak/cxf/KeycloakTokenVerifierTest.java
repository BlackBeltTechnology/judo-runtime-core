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

import hu.blackbelt.judo.runtime.core.security.keycloak.cxf.KeycloakTokenVerifier.InvalidTokenException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static hu.blackbelt.judo.runtime.core.security.keycloak.cxf.TestRealm.base64;
import static hu.blackbelt.judo.runtime.core.security.keycloak.cxf.TestRealm.claims;
import static hu.blackbelt.judo.runtime.core.security.keycloak.cxf.TestRealm.content;
import static hu.blackbelt.judo.runtime.core.security.keycloak.cxf.TestRealm.json;
import static hu.blackbelt.judo.runtime.core.security.keycloak.cxf.TestRealm.jwk;
import static hu.blackbelt.judo.runtime.core.security.keycloak.cxf.TestRealm.rsa;
import static hu.blackbelt.judo.runtime.core.security.keycloak.cxf.TestRealm.sign;
import static hu.blackbelt.judo.runtime.core.security.keycloak.cxf.TestRealm.token;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JNG-6564: the login token is checked without the Keycloak libraries.
 */
class KeycloakTokenVerifierTest {

    private static final long NOW = System.currentTimeMillis() / 1000;

    private final AtomicLong seconds = new AtomicLong(1000);

    private TestRealm realm;
    private KeycloakTokenVerifier verifier;

    @BeforeEach
    void start() throws Exception {
        realm = new TestRealm();
        verifier = verifier("r");
    }

    private KeycloakTokenVerifier verifier(final String realmName) {
        return new KeycloakTokenVerifier(realm.serverUrl() + "/", realmName, () -> TimeUnit.SECONDS.toNanos(seconds.get()));
    }

    @AfterEach
    void stop() {
        realm.close();
    }

    @Test
    void accepted() {
        assertAll(
                accepted("valid", realm.token()),
                accepted("nbf 0", realm.token("nbf", 0)),
                accepted("issued in the future", realm.token("iat", NOW + 120)),
                accepted("other audience", realm.token("aud", List.of("account"))),
                accepted("RS384", token("RS384", "SHA384withRSA", "k1", realm.signingKey.getPrivate(), claims())),
                accepted("RS512", token("RS512", "SHA512withRSA", "k1", realm.signingKey.getPrivate(), claims())));
    }

    @Test
    void claimsOfToken() throws Exception {
        final Map<String, Object> claims = claims("number", 1, "list", List.of("a"));
        final Map<String, Object> result = verifier.verify(token("RS256", "SHA256withRSA", "k1", realm.signingKey.getPrivate(), claims));

        assertEquals(new String(json(claims), StandardCharsets.UTF_8), new String(json(result), StandardCharsets.UTF_8));
        assertEquals(Integer.class, result.get("number").getClass());
    }

    @Test
    void outsideValidity() {
        assertAll(
                refused("expired", true, realm.token("exp", NOW - 60)),
                refused("expired 1 second ago", true, realm.token("exp", NOW - 1)),
                refused("exp 0", true, realm.token("exp", 0)),
                refused("not valid yet", true, realm.token("nbf", NOW + 120)));
    }

    @Test
    void wrongClaims() {
        assertAll(
                refused("no expiration", false, realm.token("exp", null)),
                refused("other issuer", false, realm.token("iss", TestRealm.ISSUER + "x")),
                refused("issuer is the address the application uses", false, realm.token("iss", realm.serverUrl() + "/realms/r")),
                refused("no issuer", false, realm.token("iss", null)),
                refused("no subject", false, realm.token("sub", null)),
                refused("ID token", false, realm.token("typ", "ID")),
                refused("refresh token", false, realm.token("typ", "Refresh")),
                refused("no type", false, realm.token("typ", null)),
                refused("type is not a text", false, realm.token("typ", List.of("Bearer"))),
                refused("expired token of another issuer", false, realm.token("exp", NOW - 60, "iss", "x")));
    }

    @Test
    void forged() throws Exception {
        final KeyPair other = rsa();
        final KeyPair encryption = rsa();
        realm.addKey("e1", encryption, "enc", "RSA-OAEP");
        final KeyPairGenerator ec = KeyPairGenerator.getInstance("EC");
        ec.initialize(256);
        final String[] valid = realm.token().split("\\.");
        final String hmacContent = content("HS256", "k1", claims());
        final Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(realm.signingKey.getPublic().getEncoded(), "HmacSHA256"));
        final Map<String, Object> otherKey = jwk("zz", other, "sig", "RS256");
        final String keyInHeader = sign(content(Map.of("alg", "RS256", "kid", "zz", "jwk", otherKey), claims()), "SHA256withRSA", other.getPrivate());
        final String knownKidKeyInHeader = sign(content(Map.of("alg", "RS256", "kid", "k1", "jwk", otherKey), claims()), "SHA256withRSA", other.getPrivate());
        final Map<String, Object> nested = Map.of("alg", "RS256", "kid", "k1", "cty", "JWT");
        final String nestedUnsigned = sign(base64(json(nested)) + "." + base64((content("none", null, claims()) + ".").getBytes(StandardCharsets.UTF_8)), "SHA256withRSA", realm.signingKey.getPrivate());
        final String critical = sign(content(Map.of("alg", "RS256", "kid", "k1", "crit", List.of("x"), "x", 1), claims()), "SHA256withRSA", realm.signingKey.getPrivate());

        assertAll(
                refused("alg none", false, content("none", null, claims()) + "."),
                refused("alg none with kid", false, content("none", "k1", claims()) + "."),
                refused("HMAC with the public key", false, hmacContent + "." + base64(mac.doFinal(hmacContent.getBytes(StandardCharsets.UTF_8)))),
                refused("other key, known kid", false, token("RS256", "SHA256withRSA", "k1", other.getPrivate(), claims())),
                refused("other key, unknown kid", false, token("RS256", "SHA256withRSA", "zz", other.getPrivate(), claims())),
                refused("right key, no kid", false, token("RS256", "SHA256withRSA", null, realm.signingKey.getPrivate(), claims())),
                refused("key in the header", false, keyInHeader),
                refused("key in the header, known kid", false, knownKidKeyInHeader),
                refused("signed envelope, unsigned token inside", false, nestedUnsigned),
                refused("unknown critical header", false, critical),
                refused("encryption key", false, token("RS256", "SHA256withRSA", "e1", encryption.getPrivate(), claims())),
                refused("elliptic curve", false, token("ES256", "SHA256withECDSAinP1363Format", "k1", ec.generateKeyPair().getPrivate(), claims())),
                refused("changed after signing", false, valid[0] + "." + base64(json(claims("preferred_username", "root"))) + "." + valid[2]),
                refused("expired and changed", false, valid[0] + "." + base64(json(claims("exp", NOW - 60))) + "." + valid[2]),
                refused("no signature", false, valid[0] + "." + valid[1] + "."),
                refused("encrypted", false, base64("{\"alg\":\"dir\",\"enc\":\"A128CBC-HS256\",\"zip\":\"DEF\"}".getBytes(StandardCharsets.UTF_8)) + "..AAAA.AAAA.AAAA"),
                refused("garbage", false, "a.b.c"),
                refused("empty", false, ""));
    }

    @Test
    void shortKey() {
        final KeyPair shortKey = rsa(1024);
        realm.addKey("s1", shortKey, "sig", "RS256");
        final InvalidTokenException ex = assertThrows(InvalidTokenException.class,
                () -> verifier.verify(token("RS256", "SHA256withRSA", "s1", shortKey.getPrivate(), claims())));
        assertTrue(ex.getMessage().contains("shorter than 2048 bits"), ex.getMessage());
    }

    @Test
    void newSigningKey() throws Exception {
        verifier.verify(realm.token());
        final KeyPair next = rsa();
        realm.addKey("k2", next, "sig", "RS256");
        final String token = token("RS256", "SHA256withRSA", "k2", next.getPrivate(), claims());

        assertThrows(InvalidTokenException.class, () -> verifier.verify(token), "keys were read just now");
        seconds.addAndGet(RealmKeys.MIN_SECONDS_BETWEEN_REQUESTS);
        assertEquals("admin", verifier.verify(token).get("preferred_username"));
        assertEquals("admin", verifier.verify(realm.token()).get("preferred_username"));
    }

    @Test
    void removedSigningKey() throws Exception {
        verifier.verify(realm.token());
        realm.removeKeys();
        realm.addKey("k2", rsa(), "sig", "RS256");
        seconds.addAndGet(RealmKeys.MAX_AGE_SECONDS - 1);
        verifier.verify(realm.token());
        seconds.addAndGet(1);
        assertThrows(InvalidTokenException.class, () -> verifier.verify(realm.token()));
    }

    @Test
    void unknownKeysDoNotOverloadKeycloak() throws Exception {
        verifier.verify(realm.token());
        for (final boolean available : new boolean[]{true, false}) {
            realm.available = available;
            seconds.addAndGet(RealmKeys.MIN_SECONDS_BETWEEN_REQUESTS);
            realm.requests.set(0);

            assertEquals(50, countRefused(parallel(50, this::unknownKey)));
            assertEquals(1, realm.requests.get(), "Keycloak available: " + available);
        }
    }

    @Test
    void slowKeycloakDoesNotBlock() throws Exception {
        verifier.verify(realm.token());
        realm.delayMillis = 4_000;
        realm.requests.set(0);
        seconds.addAndGet(RealmKeys.MAX_AGE_SECONDS);

        final long start = System.nanoTime();
        final Future<List<Object>> forged = Executors.newSingleThreadExecutor().submit(() -> parallel(50, this::unknownKey));
        while (realm.requests.get() == 0) {
            Thread.sleep(10);
        }
        final long known = System.nanoTime();
        assertEquals("admin", verifier.verify(realm.token()).get("preferred_username"));
        assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - known) < 1_000, "known key had to wait");

        assertEquals(50, countRefused(forged.get()));
        assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) < 8_000, "requests ran one after the other");
        assertEquals(1, realm.requests.get());
    }

    @Test
    void keycloakNotAvailableAtFirst() throws Exception {
        realm.available = false;
        final InvalidTokenException ex = assertThrows(InvalidTokenException.class, () -> verifier.verify(realm.token()));
        assertEquals("The keys of the realm are not available", ex.getMessage());

        realm.available = true;
        seconds.addAndGet(RealmKeys.MIN_SECONDS_BETWEEN_FIRST_REQUESTS);
        assertEquals("admin", verifier.verify(realm.token()).get("preferred_username"));
    }

    @Test
    void knownKeysAreKeptWhileKeycloakIsNotAvailable() throws Exception {
        verifier.verify(realm.token());
        realm.available = false;
        realm.requests.set(0);
        for (int hour = 1; hour <= 3; hour++) {
            seconds.addAndGet(3600);
            assertEquals("admin", verifier.verify(realm.token()).get("preferred_username"));
            assertEquals(hour, realm.requests.get(), "Keycloak was asked");
        }
    }

    @Test
    void uselessAnswerDoesNotRemoveKeys() throws Exception {
        verifier.verify(realm.token());
        for (final String answer : List.of("{\"keys\":[]}", "{\"keys\":[null]}", "{\"keys\":[{\"kid\":\"k1\",\"kty\":\"RSA\"}]}", "{}", "[1]", "<html/>")) {
            realm.keysAnswer = answer;
            realm.requests.set(0);
            seconds.addAndGet(RealmKeys.MAX_AGE_SECONDS);
            assertEquals("admin", verifier.verify(realm.token()).get("preferred_username"), answer);
            assertEquals(1, realm.requests.get(), answer);
        }
    }

    @Test
    void fewThreadsWaitForTheFirstKeys() throws Exception {
        realm.delayMillis = 3_000;
        final long start = System.nanoTime();
        final AtomicLong slow = new AtomicLong();
        parallel(50, () -> {
            final long begin = System.nanoTime();
            final Object result = unknownKey();
            if (System.nanoTime() - begin > TimeUnit.SECONDS.toNanos(1)) {
                slow.incrementAndGet();
            }
            return result;
        });
        // the thread that reads the keys, and the ones that wait for it
        assertEquals(1 + RealmKeys.MAX_WAITING_THREADS, slow.get());
        assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) < 8_000);
    }

    @Test
    void slowlyArrivingAnswerIsGivenUp() throws Exception {
        verifier.verify(realm.token());
        realm.dripping = true;
        seconds.addAndGet(RealmKeys.MAX_AGE_SECONDS);
        final long start = System.nanoTime();
        assertEquals("admin", verifier.verify(realm.token()).get("preferred_username"));
        final long millis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        assertTrue(millis > 4_000 && millis < 7_000, millis + " ms");
    }

    @Test
    void changedIssuer() throws Exception {
        verifier.verify(realm.token());
        realm.issuer = "https://new.example.com/auth/realms/r";
        seconds.addAndGet(RealmKeys.MAX_AGE_SECONDS);
        assertThrows(InvalidTokenException.class, () -> verifier.verify(realm.token()));
        assertEquals("admin", verifier.verify(realm.token("iss", realm.issuer)).get("preferred_username"));
    }

    @Test
    void unknownRealm() {
        assertThrows(InvalidTokenException.class, () -> verifier("other").verify(realm.token()));
    }

    private Object unknownKey() {
        try {
            return verifier.verify(token("RS256", "SHA256withRSA", "unknown", realm.signingKey.getPrivate(), claims()));
        } catch (InvalidTokenException ex) {
            return ex;
        }
    }

    private static long countRefused(final List<Object> results) {
        return results.stream().filter(result -> result instanceof InvalidTokenException).count();
    }

    private static List<Object> parallel(final int count, final Callable<Object> call) throws Exception {
        final ExecutorService threads = Executors.newFixedThreadPool(count);
        try {
            final List<Object> results = new ArrayList<>();
            for (final Future<Object> future : threads.invokeAll(IntStream.range(0, count).mapToObj(i -> call).collect(Collectors.toList()))) {
                results.add(future.get());
            }
            return results;
        } finally {
            threads.shutdownNow();
        }
    }

    private Executable accepted(final String name, final String token) {
        return () -> assertEquals("admin", verifier.verify(token).get("preferred_username"), name);
    }

    private Executable refused(final String name, final boolean outsideValidity, final String token) {
        return () -> {
            final InvalidTokenException ex = assertThrows(InvalidTokenException.class, () -> verifier.verify(token), name);
            assertEquals(outsideValidity, ex.isOutsideValidity(), name);
            assertEquals(null, ex.getCause(), name);
            for (final String part : token.split("\\.")) {
                assertTrue(part.length() < 10 || !ex.toString().contains(part), name + ": token in the message");
            }
        };
    }
}
