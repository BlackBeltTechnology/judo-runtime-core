package hu.blackbelt.judo.runtime.core.keycloak.admin;

/*-
 * #%L
 * JUDO Runtime Core :: Keycloak admin client
 * %%
 * Copyright (C) 2018 - 2027 BlackBelt Technology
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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;

/**
 * Client of the Keycloak Admin REST API for applications that manage Keycloak themselves.
 *
 * <p>Data are maps in the form of the
 * <a href="https://www.keycloak.org/docs-api/latest/rest-api/index.html">Admin REST API</a>, so settings this class
 * does not know are kept. {@link KeycloakRealm} has methods for the frequent tasks, the general methods of both
 * classes reach everything else. Paths are relative to {@code <server>/admin/}, the values of their {@code {name}}
 * places are encoded: {@code admin.get("realms/{realm}/users/{id}", realm, id)}. Never join a value into a path.
 *
 * <p>One instance can be shared by threads and should be kept: it logs in at the first call, and again when the login
 * expires.
 */
public final class KeycloakAdmin implements AutoCloseable {

    private static final TypeReference<LinkedHashMap<String, Object>> OBJECT = new TypeReference<>() { };
    private static final TypeReference<List<Map<String, Object>>> OBJECTS = new TypeReference<>() { };
    private static final int UNAUTHORIZED = 401;
    private static final int MAX_REASON_LENGTH = 300;
    // A token is not used in its last seconds, it could expire on the way
    private static final long TOKEN_RESERVE_SECONDS = 10;

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final ReentrantLock loginLock = new ReentrantLock();
    private final HttpClient httpClient;
    private final String serverUrl;
    private final Duration timeout;
    private final URI tokenUri;
    private final String loginForm;
    private volatile Token token;

    private record Token(String value, long expiresAtNanos) {
        boolean usable() {
            return expiresAtNanos - System.nanoTime() > 0;
        }
    }

    private KeycloakAdmin(Builder builder) {
        serverUrl = builder.serverUrl.replaceAll("/+$", "");
        URI uri = URI.create(serverUrl);
        if (uri.getHost() == null || !"http".equalsIgnoreCase(uri.getScheme()) && !"https".equalsIgnoreCase(uri.getScheme())
                || uri.getQuery() != null || uri.getFragment() != null) {
            throw new IllegalArgumentException("Address of Keycloak has to be an http or https address");
        }
        timeout = builder.timeout;
        tokenUri = URI.create(serverUrl + Path.of("/realms/{realm}/protocol/openid-connect/token", builder.realm));
        loginForm = loginForm(builder);
        // Without following redirects, because the token would be sent to the new address too
        httpClient = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .followRedirects(HttpClient.Redirect.NEVER)
                .connectTimeout(builder.timeout)
                .build();
    }

    public static Builder builder() {
        return new Builder();
    }

    private static String loginForm(Builder builder) {
        Map<String, String> form = new LinkedHashMap<>();
        form.put("client_id", builder.clientId);
        if (builder.clientSecret != null) {
            form.put("client_secret", builder.clientSecret);
        }
        if (builder.username != null) {
            form.put("grant_type", "password");
            form.put("username", builder.username);
            form.put("password", Objects.requireNonNull(builder.password, "password"));
        } else {
            Objects.requireNonNull(builder.clientSecret, "username and password, or clientSecret is required");
            form.put("grant_type", "client_credentials");
        }
        return form.entrySet().stream()
                .map(e -> e.getKey() + "=" + Path.encode(e.getValue()))
                .collect(Collectors.joining("&"));
    }

    /**
     * Calls of one realm. The realm does not have to exist.
     */
    public KeycloakRealm realm(String name) {
        return new KeycloakRealm(this, name);
    }

    /**
     * Create a realm. {@code realm} is the name, a new realm is disabled unless {@code enabled} is true.
     */
    public KeycloakRealm createRealm(Map<String, ?> realm) {
        KeycloakRealm created = realm(String.valueOf(realm.get("realm")));
        post(realm, "realms");
        return created;
    }

    /**
     * Read one object.
     *
     * @throws KeycloakAdminException with status 404 if it does not exist
     */
    public Map<String, Object> get(String path, Object... values) {
        return read("GET " + path, call("GET", null, path, values), OBJECT);
    }

    /**
     * Read a list. Keycloak returns at most 100 users unless the path has a {@code max} parameter.
     */
    public List<Map<String, Object>> list(String path, Object... values) {
        return read("GET " + path, call("GET", null, path, values), OBJECTS);
    }

    /**
     * Create an object or start an action.
     *
     * @param body data, or null
     * @return id of the created object, or null if Keycloak does not return one
     */
    public String post(Object body, String path, Object... values) {
        return call("POST", body, path, values).headers().firstValue("Location")
                .map(location -> Path.decode(location.substring(location.lastIndexOf('/') + 1)))
                .orElse(null);
    }

    public void put(Object body, String path, Object... values) {
        call("PUT", body, path, values);
    }

    public void delete(String path, Object... values) {
        call("DELETE", null, path, values);
    }

    /**
     * Stops running calls.
     */
    @Override
    public void close() {
        httpClient.shutdownNow();
    }

    private HttpResponse<String> call(String method, Object body, String path, Object... values) {
        // The path without the values: names and emails do not belong in the log
        String name = method + " " + path;
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(serverUrl + "/admin/" + Path.of(path, values)))
                .header("Accept", "application/json")
                .method(method, body == null ? BodyPublishers.noBody() : BodyPublishers.ofString(write(name, body)));
        if (body != null) {
            request.header("Content-Type", "application/json");
        }
        // One time limit for everything the call needs: waiting for the login of another thread, login, repeating
        long deadline = System.nanoTime() + timeout.toNanos();
        Token used = login(null, deadline);
        HttpResponse<String> response =
                send(name, request.setHeader("Authorization", "Bearer " + used.value()), deadline);
        if (response.statusCode() == UNAUTHORIZED) {
            // Keycloak was restarted or the session was closed. The call was refused, so it can be repeated.
            used = login(used, deadline);
            response = send(name, request.setHeader("Authorization", "Bearer " + used.value()), deadline);
        }
        return checked(name, response);
    }

    private Token login(Token refused, long deadline) {
        Token current = token;
        if (current != null && current != refused && current.usable()) {
            return current;
        }
        String name = "Login of the administrator";
        try {
            if (!loginLock.tryLock(deadline - System.nanoTime(), TimeUnit.NANOSECONDS)) {
                throw noAnswerInTime(name);
            }
        } catch (InterruptedException e) {
            throw interrupted(name, e);
        }
        try {
            current = token;
            if (current == null || current == refused || !current.usable()) {
                long now = System.nanoTime();
                HttpResponse<String> response = checked(name, send(name, HttpRequest.newBuilder(tokenUri)
                        .header("Accept", "application/json")
                        .header("Content-Type", "application/x-www-form-urlencoded")
                        .POST(BodyPublishers.ofString(loginForm)), deadline));
                Map<String, Object> answer = read(name, response, OBJECT);
                if (!(answer.get("access_token") instanceof String value)
                        || !(answer.get("expires_in") instanceof Number seconds)) {
                    throw new KeycloakAdminException(name + ": answer contains no token", response.statusCode());
                }
                current = new Token(value,
                        now + TimeUnit.SECONDS.toNanos(Math.max(0, seconds.longValue() - TOKEN_RESERVE_SECONDS)));
                token = current;
            }
            return current;
        } finally {
            loginLock.unlock();
        }
    }

    // HttpRequest.timeout ends when the headers arrive, a body that stops half way would block for ever.
    // Not sendAsync: it needs the common thread pool, which can be full (JNG-6570).
    private HttpResponse<String> send(String name, HttpRequest.Builder request, long deadline) {
        long remaining = deadline - System.nanoTime();
        if (remaining <= 0) {
            throw noAnswerInTime(name);
        }
        FutureTask<HttpResponse<String>> task =
                new FutureTask<>(() -> httpClient.send(request.build(), BodyHandlers.ofString()));
        Thread.ofVirtual().name("keycloak-admin").start(task);
        try {
            return task.get(remaining, TimeUnit.NANOSECONDS);
        } catch (ExecutionException e) {
            throw new KeycloakAdminException(name + ": no answer from Keycloak", e.getCause());
        } catch (TimeoutException e) {
            throw noAnswerInTime(name);
        } catch (InterruptedException e) {
            throw interrupted(name, e);
        } finally {
            task.cancel(true);
        }
    }

    private KeycloakAdminException noAnswerInTime(String name) {
        return new KeycloakAdminException(name + ": no answer from Keycloak in " + timeout, 0);
    }

    private static KeycloakAdminException interrupted(String name, InterruptedException e) {
        Thread.currentThread().interrupt();
        return new KeycloakAdminException(name + ": interrupted", e);
    }

    private HttpResponse<String> checked(String name, HttpResponse<String> response) {
        int status = response.statusCode();
        if (status < 200 || status >= 300) {
            throw new KeycloakAdminException(name + ": " + status + reason(response.body()), status);
        }
        return response;
    }

    private String reason(String body) {
        try {
            JsonNode answer = objectMapper.readTree(body);
            for (String field : List.of("errorMessage", "error_description", "error")) {
                String text = answer.path(field).asText("");
                if (!text.isEmpty()) {
                    // Name of the invalid field, for example "username: error-invalid-length"
                    text = answer.path("field").isTextual() ? answer.path("field").asText() + ": " + text : text;
                    return " " + text.substring(0, Math.min(text.length(), MAX_REASON_LENGTH));
                }
            }
        } catch (JsonProcessingException e) {
            // Page of a proxy, the status says enough
        }
        return "";
    }

    private String write(String name, Object body) {
        try {
            return objectMapper.writeValueAsString(body);
        } catch (JsonProcessingException e) {
            // The original exception contains keys of the data
            throw new IllegalArgumentException(name + ": data cannot be written as JSON");
        }
    }

    private <T> T read(String name, HttpResponse<String> response, TypeReference<T> type) {
        T result;
        try {
            result = objectMapper.readValue(response.body(), type);
        } catch (JsonProcessingException e) {
            // The original message quotes the answer
            throw new KeycloakAdminException(name + ": answer is not in the expected form", response.statusCode());
        }
        if (result == null) {
            throw new KeycloakAdminException(name + ": answer is empty", response.statusCode());
        }
        return result;
    }

    /**
     * Log in with {@code username} and {@code password}, or with {@code clientId} and {@code clientSecret} as a
     * service account.
     */
    public static final class Builder {

        private String serverUrl;
        private String realm = "master";
        private String clientId = "admin-cli";
        private String clientSecret;
        private String username;
        private String password;
        private Duration timeout = Duration.ofSeconds(30);

        private Builder() {
        }

        /** Address of Keycloak, including {@code /auth} if the server uses it. */
        public Builder serverUrl(String serverUrl) {
            this.serverUrl = serverUrl;
            return this;
        }

        /** Realm of the administrator, by default {@code master}. */
        public Builder realm(String realm) {
            this.realm = realm;
            return this;
        }

        /** By default {@code admin-cli}. */
        public Builder clientId(String clientId) {
            this.clientId = clientId;
            return this;
        }

        public Builder clientSecret(String clientSecret) {
            this.clientSecret = clientSecret;
            return this;
        }

        public Builder username(String username) {
            this.username = username;
            return this;
        }

        public Builder password(String password) {
            this.password = password;
            return this;
        }

        /** Time limit of a call including the login, by default 30 seconds. The {@code change} methods make two calls. */
        public Builder timeout(Duration timeout) {
            this.timeout = timeout;
            return this;
        }

        public KeycloakAdmin build() {
            Objects.requireNonNull(serverUrl, "serverUrl");
            Objects.requireNonNull(realm, "realm");
            Objects.requireNonNull(clientId, "clientId");
            if (timeout.toMillis() <= 0) {
                throw new IllegalArgumentException("timeout has to be positive");
            }
            return new KeycloakAdmin(this);
        }
    }
}
