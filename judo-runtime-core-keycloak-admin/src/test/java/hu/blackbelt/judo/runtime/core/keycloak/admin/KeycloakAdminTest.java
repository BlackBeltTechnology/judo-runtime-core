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

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Login, addresses and errors, with a server that gives prepared answers. The calls themselves are tested with a real
 * Keycloak in {@link KeycloakRealmTest}.
 */
@Timeout(30)
class KeycloakAdminTest {

    private static final String SECRET = "s3cret&=+ű";

    private record Answer(int status, String body) { }

    private final List<String> logins = new CopyOnWriteArrayList<>();
    private final List<String> calls = new CopyOnWriteArrayList<>();
    private final List<Answer> answers = new CopyOnWriteArrayList<>();
    private final CountDownLatch end = new CountDownLatch(1);
    private volatile int expiresIn = 60;
    private volatile Answer loginAnswer;
    private volatile boolean stopInBody;
    private HttpServer server;
    private KeycloakAdmin admin;

    @BeforeEach
    void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.createContext("/", exchange -> {
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            Answer answer;
            if (exchange.getRequestURI().getPath().endsWith("/token")) {
                logins.add(body);
                answer = loginAnswer != null ? loginAnswer : new Answer(200,
                        "{\"access_token\":\"T" + logins.size() + "\",\"expires_in\":" + expiresIn + "}");
            } else {
                calls.add(exchange.getRequestMethod() + " " + exchange.getRequestURI().toASCIIString() + " "
                        + exchange.getRequestHeaders().getFirst("Authorization") + " " + body);
                answer = answers.isEmpty() ? new Answer(200, "{}") : answers.remove(0);
            }
            if (answer.status() == 302) {
                exchange.getResponseHeaders().add("Location", "/elsewhere");
            }
            byte[] bytes = answer.body().getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(answer.status(), stopInBody ? bytes.length + 1 : bytes.length == 0 ? -1 : bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.getResponseBody().flush();
            if (stopInBody) {
                try {
                    end.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            exchange.close();
        });
        server.start();
        admin = builder().build();
    }

    private KeycloakAdmin.Builder builder() {
        return KeycloakAdmin.builder()
                .serverUrl("http://127.0.0.1:" + server.getAddress().getPort() + "/auth/")
                .username("admin").password(SECRET).timeout(Duration.ofSeconds(5));
    }

    @AfterEach
    void stop() {
        end.countDown();
        admin.close();
        server.stop(0);
    }

    @Test
    void logsInOnceForManyCallsAndThreads() {
        IntStream.range(0, 20).parallel().forEach(i -> admin.get("serverinfo"));

        assertEquals(1, logins.size());
        assertEquals("client_id=admin-cli&grant_type=password&username=admin&password=s3cret%26%3D%2B%C5%B1",
                logins.get(0));
        assertEquals(20, calls.stream().filter("GET /auth/admin/serverinfo Bearer T1 "::equals).count());
    }

    @Test
    void logsInAgainBeforeTheTokenExpires() {
        expiresIn = 10;
        admin.get("serverinfo");
        admin.get("serverinfo");

        assertEquals(2, logins.size());
        assertTrue(calls.get(1).contains("Bearer T2"));
    }

    @Test
    void repeatsACallWithANewLoginWhenTheTokenIsRefused() {
        answers.add(new Answer(401, ""));
        admin.put(Map.of("a", 1), "realms/{realm}", "x");

        assertEquals(List.of("PUT /auth/admin/realms/x Bearer T1 {\"a\":1}", "PUT /auth/admin/realms/x Bearer T2 {\"a\":1}"),
                calls);
    }

    @Test
    void repeatsARefusedCallOnlyOnce() {
        answers.addAll(List.of(new Answer(401, ""), new Answer(401, "")));

        assertEquals(401, assertThrows(KeycloakAdminException.class, () -> admin.get("serverinfo")).getStatus());
        assertEquals(2, calls.size());
    }

    @Test
    void logsInAsServiceAccount() {
        try (KeycloakAdmin service = builder().username(null).password(null).realm("own realm").clientId("app")
                .clientSecret(SECRET).build()) {
            service.get("serverinfo");
        }
        assertEquals("client_id=app&client_secret=s3cret%26%3D%2B%C5%B1&grant_type=client_credentials", logins.get(0));
    }

    @Test
    void valuesCannotChangeTheAddress() {
        admin.realm("a/../master").delete("users/{id}", "1?x=y#z;%2e/..\\é &");

        assertEquals("DELETE /auth/admin/realms/a%2F..%2Fmaster/users/1%3Fx%3Dy%23z%3B%252e%2F..%5C%C3%A9%20%26 Bearer T1 ",
                calls.get(0));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", ".", ".."})
    void refusesValuesThatAreResolvedAsAPath(String value) {
        assertThrows(IllegalArgumentException.class, () -> admin.realm("x").deleteUser(value));
        assertThrows(IllegalArgumentException.class, () -> admin.realm(value).delete());
        assertEquals(List.of(), calls);
    }

    @Test
    void refusesMissingAndAdditionalValues() {
        assertThrows(IllegalArgumentException.class, () -> admin.get("users/{id}"));
        assertThrows(IllegalArgumentException.class, () -> admin.get("users/{id}", (Object) null));
        assertThrows(IllegalArgumentException.class, () -> admin.get("users", "1"));
    }

    @Test
    void errorHasTheReasonButNoDataOfTheCall() {
        answers.add(new Answer(409, "{\"errorMessage\":\"User exists with same username\"}"));
        KeycloakAdminException e = assertThrows(KeycloakAdminException.class,
                () -> admin.realm("x").setPassword("user-id", SECRET, false));

        assertEquals(409, e.getStatus());
        assertEquals("PUT realms/{realm}/users/{id}/reset-password: 409 User exists with same username", e.getMessage());
    }

    @Test
    void errorNamesTheInvalidField() {
        answers.add(new Answer(400, "{\"field\":\"username\",\"errorMessage\":\"error-invalid-length\",\"params\":[3]}"));

        assertEquals("POST realms/{realm}/users: 400 username: error-invalid-length", assertThrows(
                KeycloakAdminException.class, () -> admin.realm("x").createUser(Map.of("username", "a"))).getMessage());
    }

    @Test
    void refusedLoginIsReportedWithoutThePassword() {
        loginAnswer = new Answer(401, "{\"error\":\"invalid_grant\",\"error_description\":\"Invalid user credentials\"}");
        KeycloakAdminException e = assertThrows(KeycloakAdminException.class, () -> admin.get("serverinfo"));

        assertEquals("Login of the administrator: 401 Invalid user credentials", e.getMessage());
        assertEquals(1, logins.size());
        assertEquals(List.of(), calls);
    }

    @Test
    void unexpectedAnswersDoNotReachTheLog() {
        loginAnswer = new Answer(200, "{\"access_token\":\"LEAK\", broken");
        StringWriter trace = new StringWriter();
        assertThrows(KeycloakAdminException.class, () -> admin.get("serverinfo"))
                .printStackTrace(new PrintWriter(trace));
        assertFalse(trace.toString().contains("LEAK"), trace::toString);

        loginAnswer = new Answer(200, "{\"access_token\":\"LEAK\"}");
        assertFalse(assertThrows(KeycloakAdminException.class, () -> admin.get("serverinfo")).getMessage().contains("LEAK"));
        loginAnswer = null;
        for (String body : List.of("", "null", "<html>LEAK</html>", "[1]")) {
            answers.add(new Answer(200, body));
            assertFalse(assertThrows(KeycloakAdminException.class, () -> admin.get("serverinfo")).getMessage()
                    .contains("LEAK"));
        }
    }

    @Test
    void dataThatCannotBeWrittenDoNotReachTheLog() {
        StringWriter trace = new StringWriter();
        assertThrows(IllegalArgumentException.class, () -> admin.post(Map.of("LEAK", new Object()), "realms"))
                .printStackTrace(new PrintWriter(trace));

        assertFalse(trace.toString().contains("LEAK"), trace::toString);
    }

    @Test
    void doesNotSendTheTokenToARedirectTarget() {
        answers.add(new Answer(302, "<html>moved</html>"));

        assertEquals(302, assertThrows(KeycloakAdminException.class, () -> admin.get("serverinfo")).getStatus());
        assertEquals(1, calls.size());
    }

    @Test
    void anAnswerThatStopsHalfWayEndsAtTheTimeLimit() {
        try (KeycloakAdmin impatient = builder().timeout(Duration.ofSeconds(1)).build()) {
            impatient.get("serverinfo");
            stopInBody = true;
            KeycloakAdminException e = assertThrows(KeycloakAdminException.class, () -> impatient.get("serverinfo"));

            assertEquals(0, e.getStatus());
            assertEquals("GET serverinfo: no answer from Keycloak in PT1S", e.getMessage());
        }
    }

    @Test
    void threadsDoNotWaitForEachOtherWhenTheLoginDoesNotAnswer() {
        stopInBody = true;
        try (KeycloakAdmin impatient = builder().timeout(Duration.ofSeconds(1)).build();
             ExecutorService threads = Executors.newFixedThreadPool(8)) {
            long start = System.nanoTime();
            List<Future<Map<String, Object>>> results =
                    IntStream.range(0, 8).mapToObj(i -> threads.submit(() -> impatient.get("serverinfo"))).toList();

            for (Future<?> result : results) {
                assertInstanceOf(KeycloakAdminException.class,
                        assertThrows(ExecutionException.class, result::get).getCause());
            }
            long millis = Duration.ofNanos(System.nanoTime() - start).toMillis();
            assertTrue(millis < 3000, () -> "8 calls with a limit of 1 second took " + millis + " ms");
        }
    }

    @Test
    void closeStopsRunningCalls() throws Exception {
        admin.get("serverinfo");
        stopInBody = true;
        try (ExecutorService thread = Executors.newSingleThreadExecutor()) {
            Future<Map<String, Object>> running = thread.submit(() -> admin.get("serverinfo"));
            while (calls.size() < 2) {
                Thread.sleep(10);
            }
            admin.close();
            assertInstanceOf(KeycloakAdminException.class,
                    assertThrows(ExecutionException.class, () -> running.get(3, TimeUnit.SECONDS)).getCause());
        }
    }

    @Test
    void reportsAServerThatIsNotRunning() {
        server.stop(0);
        KeycloakAdminException e = assertThrows(KeycloakAdminException.class, () -> admin.get("serverinfo"));

        assertEquals(0, e.getStatus());
        assertEquals("Login of the administrator: no answer from Keycloak", e.getMessage());
    }

    @Test
    void interruptedThreadStaysInterrupted() {
        Thread.currentThread().interrupt();
        assertThrows(KeycloakAdminException.class, () -> admin.get("serverinfo"));
        assertTrue(Thread.interrupted());
    }

    @Test
    void createdObjectWithoutAddressHasNoId() {
        assertNull(admin.post(null, "realms/{realm}/clear-user-cache", "x"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"keycloak:8080", "ftp://keycloak", "/auth", "http://keycloak?x=y"})
    void refusesAnInvalidAddress(String url) {
        assertThrows(IllegalArgumentException.class, () -> builder().serverUrl(url).build());
    }

    @Test
    void refusesIncompleteLoginData() {
        assertThrows(NullPointerException.class, () -> builder().password(null).build());
        assertThrows(NullPointerException.class, () -> builder().username(null).build());
    }
}
