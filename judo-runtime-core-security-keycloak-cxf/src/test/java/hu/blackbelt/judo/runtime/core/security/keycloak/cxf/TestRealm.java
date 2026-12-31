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
import com.fasterxml.jackson.databind.util.RawValue;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PrivateKey;
import java.security.Signature;
import java.security.interfaces.RSAPublicKey;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/** Stands in for the realm <code>r</code> of a Keycloak server. Tokens are built without jose4j. */
class TestRealm implements AutoCloseable {

    /** Address of the server as Keycloak knows it, different from the one the application uses. */
    static final String ISSUER = "https://public.example.com/auth/realms/r";

    final KeyPair signingKey = rsa();
    /** Each time the keys are read, the configuration is read first. */
    final AtomicInteger requests = new AtomicInteger();
    volatile boolean available = true;
    volatile long delayMillis;
    volatile boolean dripping;
    volatile String issuer = ISSUER;
    volatile String keysAnswer;

    private final List<Map<String, Object>> keys = new CopyOnWriteArrayList<>();
    private final HttpServer server;
    private final ExecutorService threads = Executors.newCachedThreadPool();

    TestRealm() throws IOException {
        addKey("k1", signingKey, "sig", "RS256");
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/auth/realms/r/.well-known/openid-configuration", exchange -> {
            requests.incrementAndGet();
            answer(exchange, Map.of(
                "issuer", issuer, "jwks_uri", serverUrl() + "/realms/r/protocol/openid-connect/certs"));
        });
        server.createContext("/auth/realms/r/protocol/openid-connect/certs", exchange -> {
            answer(exchange, keysAnswer != null ? new RawValue(keysAnswer) : Map.of("keys", new ArrayList<>(keys)));
        });
        server.createContext("/auth/realms/other", exchange -> {
            answer(exchange, Map.of("error", "Realm does not exist"));
        });
        server.setExecutor(threads);
        server.start();
    }

    String serverUrl() {
        return "http://127.0.0.1:" + server.getAddress().getPort() + "/auth";
    }

    void addKey(final String kid, final KeyPair pair, final String use, final String algorithm) {
        keys.add(jwk(kid, pair, use, algorithm));
    }

    static Map<String, Object> jwk(final String kid, final KeyPair pair, final String use, final String algorithm) {
        final RSAPublicKey key = (RSAPublicKey) pair.getPublic();
        return Map.of("kid", kid, "kty", "RSA", "use", use, "alg", algorithm,
                "n", base64(key.getModulus()), "e", base64(key.getPublicExponent()));
    }

    void removeKeys() {
        keys.clear();
    }

    /** Claims of a valid token. A value of null removes the claim. */
    static Map<String, Object> claims(final Object... changes) {
        final long now = System.currentTimeMillis() / 1000;
        final Map<String, Object> claims = new LinkedHashMap<>(Map.of(
                "exp", now + 300, "iat", now - 100, "jti", "1", "iss", ISSUER, "sub", "u", "typ", "Bearer",
                "azp", "test-Actor", "preferred_username", "admin"));
        for (int i = 0; i < changes.length; i += 2) {
            if (changes[i + 1] == null) {
                claims.remove((String) changes[i]);
            } else {
                claims.put((String) changes[i], changes[i + 1]);
            }
        }
        return claims;
    }

    String token(final Object... changes) {
        return token("RS256", "SHA256withRSA", "k1", signingKey.getPrivate(), claims(changes));
    }

    static String token(final String algorithm, final String javaAlgorithm, final String kid, final PrivateKey key, final Map<String, Object> claims) {
        return sign(content(algorithm, kid, claims), javaAlgorithm, key);
    }

    static String sign(final String content, final String javaAlgorithm, final PrivateKey key) {
        try {
            final Signature signature = Signature.getInstance(javaAlgorithm);
            signature.initSign(key);
            signature.update(content.getBytes(StandardCharsets.UTF_8));
            return content + "." + base64(signature.sign());
        } catch (GeneralSecurityException ex) {
            throw new IllegalStateException(ex);
        }
    }

    static String content(final String algorithm, final String kid, final Map<String, Object> claims) {
        final Map<String, Object> header = new LinkedHashMap<>(Map.of("alg", algorithm, "typ", "JWT"));
        if (kid != null) {
            header.put("kid", kid);
        }
        return content(header, claims);
    }

    static String content(final Map<String, Object> header, final Map<String, Object> claims) {
        return base64(json(header)) + "." + base64(json(claims));
    }

    static KeyPair rsa() {
        return rsa(2048);
    }

    static KeyPair rsa(final int bits) {
        try {
            final KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
            generator.initialize(bits);
            return generator.generateKeyPair();
        } catch (GeneralSecurityException ex) {
            throw new IllegalStateException(ex);
        }
    }

    static byte[] json(final Object value) {
        try {
            return new ObjectMapper().writeValueAsBytes(value);
        } catch (IOException ex) {
            throw new IllegalStateException(ex);
        }
    }

    static String base64(final byte[] bytes) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    private static String base64(final BigInteger number) {
        final byte[] bytes = number.toByteArray();
        return base64(bytes[0] == 0 ? Arrays.copyOfRange(bytes, 1, bytes.length) : bytes);
    }

    private void answer(final HttpExchange exchange, final Object value) throws IOException {
        final byte[] body = json(value);
        if (delayMillis > 0) {
            try {
                Thread.sleep(delayMillis);
            } catch (InterruptedException ex) {
                return;
            }
        }
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(available ? 200 : 503, body.length);
        for (int i = 0; dripping && i < body.length - 1; i++) {
            exchange.getResponseBody().write(body, i, 1);
            exchange.getResponseBody().flush();
            try {
                Thread.sleep(200);
            } catch (InterruptedException ex) {
                return;
            }
        }
        exchange.getResponseBody().write(body, dripping ? body.length - 1 : 0, dripping ? 1 : body.length);
        exchange.close();
    }

    @Override
    public void close() {
        threads.shutdownNow();
        server.stop(0);
    }
}
