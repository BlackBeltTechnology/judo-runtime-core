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
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.util.List;
import java.util.Map;

import static hu.blackbelt.judo.runtime.core.security.keycloak.cxf.TestRealm.base64;
import static hu.blackbelt.judo.runtime.core.security.keycloak.cxf.TestRealm.claims;
import static hu.blackbelt.judo.runtime.core.security.keycloak.cxf.TestRealm.content;
import static hu.blackbelt.judo.runtime.core.security.keycloak.cxf.TestRealm.json;
import static hu.blackbelt.judo.runtime.core.security.keycloak.cxf.TestRealm.rsa;
import static hu.blackbelt.judo.runtime.core.security.keycloak.cxf.TestRealm.token;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JNG-6564: the login token is checked without the Keycloak libraries.
 */
class KeycloakTokenVerifierTest {

    private static final long NOW = System.currentTimeMillis() / 1000;

    private TestRealm realm;
    private KeycloakTokenVerifier verifier;

    @BeforeEach
    void start() throws Exception {
        realm = new TestRealm();
        verifier = KeycloakTokenVerifier.ofRealm(realm.serverUrl() + "/", "r");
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
        final String jwkHeader = "{\"alg\":\"RS256\",\"kid\":\"zz\",\"jku\":\"" + realm.serverUrl() + "/realms/r/protocol/openid-connect/certs\",\"jwk\":{\"kty\":\"RSA\"}}";

        assertAll(
                refused("alg none", false, content("none", null, claims()) + "."),
                refused("alg none with kid", false, content("none", "k1", claims()) + "."),
                refused("HMAC with the public key", false, hmacContent + "." + base64(mac.doFinal(hmacContent.getBytes(StandardCharsets.UTF_8)))),
                refused("other key, known kid", false, token("RS256", "SHA256withRSA", "k1", other.getPrivate(), claims())),
                refused("other key, unknown kid", false, token("RS256", "SHA256withRSA", "zz", other.getPrivate(), claims())),
                refused("right key, no kid", false, token("RS256", "SHA256withRSA", null, realm.signingKey.getPrivate(), claims())),
                refused("key in the header", false, base64(jwkHeader.getBytes(StandardCharsets.UTF_8)) + "." + valid[1] + "." + valid[2]),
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
    void newSigningKey() throws Exception {
        verifier.verify(realm.token());
        realm.removeKeys();
        final KeyPair next = rsa();
        realm.addKey("k2", next, "sig", "RS256");
        final String token = token("RS256", "SHA256withRSA", "k2", next.getPrivate(), claims());

        assertThrows(InvalidTokenException.class, () -> verifier.verify(token), "keys were read less than 10 seconds ago");
        Thread.sleep(10_500);

        assertEquals("admin", verifier.verify(token).get("preferred_username"));
        assertThrows(InvalidTokenException.class, () -> verifier.verify(realm.token()), "old key");
    }

    @Test
    void unknownKeysDoNotOverloadKeycloak() throws Exception {
        verifier.verify(realm.token());
        for (int i = 0; i < 100; i++) {
            final String token = token("RS256", "SHA256withRSA", "unknown" + i, realm.signingKey.getPrivate(), claims());
            assertThrows(InvalidTokenException.class, () -> verifier.verify(token));
        }
        assertEquals(1, realm.keyRequests.get());
    }

    @Test
    void keycloakNotAvailable() throws Exception {
        realm.available = false;
        assertThrows(IOException.class, () -> KeycloakTokenVerifier.ofRealm(realm.serverUrl(), "r"));
        assertTrue(assertThrows(InvalidTokenException.class, () -> verifier.verify(realm.token())).isKeysUnavailable());

        realm.available = true;
        assertEquals("admin", verifier.verify(realm.token()).get("preferred_username"));

        realm.available = false;
        assertEquals("admin", verifier.verify(realm.token()).get("preferred_username"), "known keys are kept");
    }

    @Test
    void unknownRealm() {
        assertThrows(IOException.class, () -> KeycloakTokenVerifier.ofRealm(realm.serverUrl(), "other"));
    }

    private Executable accepted(final String name, final String token) {
        return () -> assertEquals("admin", verifier.verify(token).get("preferred_username"), name);
    }

    private Executable refused(final String name, final boolean outsideValidity, final String token) {
        return () -> {
            final InvalidTokenException ex = assertThrows(InvalidTokenException.class, () -> verifier.verify(token), name);
            assertEquals(outsideValidity, ex.isOutsideValidity(), name);
            assertFalse(ex.isKeysUnavailable(), name);
            assertEquals(null, ex.getCause(), name);
            for (final String part : token.split("\\.")) {
                assertTrue(part.length() < 10 || !ex.toString().contains(part), name + ": token in the message");
            }
        };
    }
}
