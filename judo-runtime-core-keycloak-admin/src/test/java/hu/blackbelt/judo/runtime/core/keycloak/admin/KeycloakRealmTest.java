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

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Every task RackInspect and ubives do in Keycloak, with the real server.
 */
class KeycloakRealmTest {

    @Nested
    class Keycloak23 extends Calls {
        Keycloak23() {
            super("23.0.7");
        }
    }

    @Nested
    class Keycloak26 extends Calls {
        Keycloak26() {
            super("26.0.8");
        }
    }

    @TestInstance(TestInstance.Lifecycle.PER_CLASS)
    abstract static class Calls {

        private final GenericContainer<?> server;
        private KeycloakAdmin admin;
        private KeycloakRealm realm;

        Calls(String version) {
            server = new GenericContainer<>("quay.io/keycloak/keycloak:" + version)
                    .withEnv("KEYCLOAK_ADMIN", "admin").withEnv("KEYCLOAK_ADMIN_PASSWORD", "admin")
                    .withCommand("start-dev").withExposedPorts(8080)
                    .waitingFor(Wait.forHttp("/realms/master").forPort(8080))
                    .withStartupTimeout(Duration.ofMinutes(3));
        }

        private String url() {
            return "http://" + server.getHost() + ":" + server.getMappedPort(8080);
        }

        @BeforeAll
        void start() throws InterruptedException {
            server.start();
            admin = KeycloakAdmin.builder().serverUrl(url()).username("admin").password("admin").build();
            // Keycloak 23 answers before it has created the administrator
            long end = System.nanoTime() + Duration.ofMinutes(1).toNanos();
            while (!administratorExists() && System.nanoTime() < end) {
                Thread.sleep(200);
            }
        }

        private boolean administratorExists() {
            try {
                admin.list("realms");
                return true;
            } catch (KeycloakAdminException e) {
                if (e.getStatus() == 401) {
                    return false;
                }
                throw e;
            }
        }

        @AfterAll
        void stop() {
            if (admin != null) {
                admin.close();
            }
            server.stop();
        }

        @BeforeEach
        void createRealm() {
            realm = admin.createRealm(Map.of("realm", "test", "enabled", true));
        }

        @AfterEach
        void deleteRealm() {
            if (realm.find().isPresent()) {
                realm.delete();
            }
        }

        private String createUser(String name) {
            return realm.createUser(Map.of("username", name, "email", name + "@ceg.hu", "enabled", true,
                    "firstName", "Teszt", "lastName", "Elek"));
        }

        private boolean canLogIn(String user, String password) {
            try (KeycloakAdmin login = KeycloakAdmin.builder().serverUrl(url()).realm("test").username(user)
                    .password(password).build()) {
                login.realm("test").list("users");
                return true;
            } catch (KeycloakAdminException e) {
                if (e.getStatus() != 401 && e.getStatus() != 403) {
                    throw e;
                }
                // 403: logged in, but is not an administrator
                return e.getStatus() == 403;
            }
        }

        @Test
        void realm() {
            realm.change(r -> {
                r.put("loginTheme", "keycloak");
                r.put("passwordPolicy", "length(8)");
                r.put("offlineSessionMaxLifespanEnabled", true);
                r.put("smtpServer", Map.of("host", "smtp.ceg.hu", "auth", "true", "user", "u", "password", "secret"));
            });
            realm.change(r -> r.put("resetPasswordAllowed", true));

            Map<String, Object> changed = realm.find().orElseThrow();
            assertEquals("length(8)", changed.get("passwordPolicy"));
            assertEquals(true, changed.get("offlineSessionMaxLifespanEnabled"));
            assertEquals(true, changed.get("resetPasswordAllowed"));
            assertEquals("smtp.ceg.hu", ((Map<?, ?>) changed.get("smtpServer")).get("host"));

            assertEquals(409, assertThrows(KeycloakAdminException.class,
                    () -> admin.createRealm(Map.of("realm", "test"))).getStatus());
            realm.delete();
            assertTrue(realm.find().isEmpty());
        }

        @Test
        void findsOnlyExactNamesAndEmails() {
            createUser("kiss.anna");

            assertTrue(realm.findUserByName("anna").isEmpty());
            assertTrue(realm.findUserByName("kiss.%").isEmpty());
            assertTrue(realm.findUserByName("*").isEmpty());
            assertEquals("kiss.anna", realm.findUserByName("Kiss.Anna").orElseThrow().get("username"));
            assertEquals(List.of(), realm.findUsersByEmail("anna@ceg.hu"));
            assertEquals(1, realm.findUsersByEmail("Kiss.Anna@ceg.hu").size());
        }

        @Test
        void changesOnlyWhatTheCallerChanges() {
            String id = createUser("kiss.anna");
            realm.changeUser(id, u -> {
                u.put("email", "uj@ceg.hu");
                u.put("emailVerified", true);
                u.put("requiredActions", List.of("UPDATE_PASSWORD"));
            });

            Map<String, Object> user = realm.findUser(id).orElseThrow();
            assertEquals("uj@ceg.hu", user.get("email"));
            assertEquals(true, user.get("emailVerified"));
            assertEquals("Teszt", user.get("firstName"));
            assertEquals(true, user.get("enabled"));
            assertEquals(List.of("UPDATE_PASSWORD"), user.get("requiredActions"));
        }

        @Test
        void refusesAnExistingUser() {
            createUser("kiss.anna");
            KeycloakAdminException e = assertThrows(KeycloakAdminException.class, () -> createUser("kiss.anna"));

            assertEquals(409, e.getStatus());
            assertTrue(e.getMessage().startsWith("POST realms/{realm}/users: 409 User exists"), e::getMessage);
        }

        @Test
        void passwordAndCredentials() {
            String id = createUser("kiss.anna");
            assertEquals(List.of(), realm.getCredentials(id));
            assertFalse(canLogIn("kiss.anna", "jelszó 1&="));

            realm.setPassword(id, "jelszó 1&=", false);
            assertEquals(List.of("password"), realm.getCredentials(id).stream().map(c -> c.get("type")).toList());
            assertTrue(canLogIn("kiss.anna", "jelszó 1&="));

            realm.setPassword(id, "másik", true);
            assertEquals(List.of("UPDATE_PASSWORD"), realm.findUser(id).orElseThrow().get("requiredActions"));
        }

        @Test
        void logsOutUser() {
            String id = createUser("kiss.anna");
            realm.setPassword(id, "jelszó", false);
            assertTrue(canLogIn("kiss.anna", "jelszó"));
            assertEquals(1, realm.list("users/{id}/sessions", id).size());

            realm.logoutUser(id);
            assertEquals(List.of(), realm.list("users/{id}/sessions", id));
        }

        @Test
        void deletesUser() {
            String id = createUser("kiss.anna");
            realm.deleteUser(id);

            assertTrue(realm.findUser(id).isEmpty());
            assertEquals(404, assertThrows(KeycloakAdminException.class, () -> realm.deleteUser(id)).getStatus());
        }

        @Test
        void sendsActionsEmail() {
            String id = createUser("kiss.anna");
            realm.createClient(Map.of("clientId", "app", "redirectUris", List.of("https://app.ceg.hu/*")));

            // The address is checked before sending
            KeycloakAdminException refused = assertThrows(KeycloakAdminException.class, () -> realm.sendActionsEmail(id,
                    List.of("UPDATE_PASSWORD"), "app", "https://evil.example/x?a=b&c=d", Duration.ofHours(1)));
            assertEquals(400, refused.getStatus());
            assertTrue(refused.getMessage().contains("Invalid redirect uri"), refused::getMessage);

            // No mail server is set, so the allowed address gets as far as sending
            KeycloakAdminException sending = assertThrows(KeycloakAdminException.class, () -> realm.sendActionsEmail(id,
                    List.of("UPDATE_PASSWORD"), "app", "https://app.ceg.hu/x?a=b&c=d", Duration.ofHours(1)));
            assertEquals(500, sending.getStatus());
            assertEquals(500, assertThrows(KeycloakAdminException.class,
                    () -> realm.sendActionsEmail(id, List.of("UPDATE_PASSWORD"), null, null, null)).getStatus());
        }

        @Test
        void idOfACreatedObjectCanBeUsedInFurtherCalls() {
            String name = realm.post(Map.of("name", "fő + 100%"), "roles");

            assertEquals("fő + 100%", name);
            assertEquals(name, realm.get("roles/{role}", name).get("name"));
        }

        @Test
        void reviewerAccountsWithTheGeneralCalls() {
            allowUnmanagedAttributes();
            String id = realm.createUser(Map.of("username", "reviewer", "attributes", Map.of("app-reviewer", List.of("true"))));
            realm.createUser(Map.of("username", "former", "attributes", Map.of("app-reviewer", List.of("false"))));

            assertEquals(List.of(id), realm.list("users?q={query}&max=-1", "app-reviewer:true").stream()
                    .map(u -> u.get("id")).toList());
            realm.delete("attack-detection/brute-force/users/{id}", id);
            assertEquals(List.of(), realm.list("users/{id}/consents", id));
            assertEquals(404, assertThrows(KeycloakAdminException.class,
                    () -> realm.delete("users/{id}/consents/{client}", id, "account")).getStatus());
        }

        // Since Keycloak 24 other attributes are dropped without an error
        private void allowUnmanagedAttributes() {
            Map<String, Object> profile = realm.get("users/profile");
            profile.put("unmanagedAttributePolicy", "ENABLED");
            try {
                realm.put(profile, "users/profile");
            } catch (KeycloakAdminException e) {
                // Keycloak 23 does not know the setting and keeps every attribute
                assertTrue(e.getMessage().contains("unmanagedAttributePolicy"), e::getMessage);
            }
        }

        @Test
        void clients() {
            String id = realm.createClient(Map.of("clientId", "https://app.ceg.hu/a b", "redirectUris", List.of("*")));
            realm.changeClient(id, c -> c.put("redirectUris", List.of("https://app.ceg.hu/*")));

            Map<String, Object> client = realm.findClient("https://app.ceg.hu/a b").orElseThrow();
            assertEquals(id, client.get("id"));
            assertEquals(List.of("https://app.ceg.hu/*"), client.get("redirectUris"));
            assertTrue(realm.findClient("https://app.ceg.hu/a").isEmpty());
        }

        @Test
        void loginFlowsWithTheGeneralCalls() {
            String flow = "webauthn browser";
            assertNotNull(realm.post(Map.of("alias", flow, "providerId", "basic-flow", "topLevel", true, "builtIn", false),
                    "authentication/flows"));
            assertNotNull(realm.post(Map.of("provider", "auth-cookie"),
                    "authentication/flows/{alias}/executions/execution", flow));
            realm.post(Map.of("alias", "own forms", "type", "basic-flow", "provider", "registration-page-form"),
                    "authentication/flows/{alias}/executions/flow", flow);

            Map<String, Object> cookie = realm.list("authentication/flows/{alias}/executions", flow).get(0);
            cookie.put("requirement", "ALTERNATIVE");
            realm.put(cookie, "authentication/flows/{alias}/executions", flow);
            List<Map<String, Object>> executions = realm.list("authentication/flows/{alias}/executions", flow);
            assertEquals(2, executions.size());
            assertEquals("ALTERNATIVE", executions.get(0).get("requirement"));

            String action = "webauthn-register-passwordless";
            Map<String, Object> passwordless = realm.get("authentication/required-actions/{alias}", action);
            passwordless.put("defaultAction", true);
            realm.put(passwordless, "authentication/required-actions/{alias}", action);
            assertEquals(true, realm.get("authentication/required-actions/{alias}", action).get("defaultAction"));

            realm.change(r -> r.put("browserFlow", flow));
            assertEquals(flow, realm.get("").get("browserFlow"));
        }

        @Test
        void serviceAccountOfAClient() {
            String id = realm.createClient(Map.of("clientId", "service", "secret", "titok", "publicClient", false,
                    "serviceAccountsEnabled", true));
            Map<String, Object> account = realm.get("clients/{id}/service-account-user", id);
            String management = (String) realm.findClient("realm-management").orElseThrow().get("id");
            Map<String, Object> role = realm.get("clients/{id}/roles/{role}", management, "manage-users");
            realm.post(List.of(role), "users/{id}/role-mappings/clients/{client}", account.get("id"), management);

            try (KeycloakAdmin service = KeycloakAdmin.builder().serverUrl(url()).realm("test").clientId("service")
                    .clientSecret("titok").build()) {
                assertNotNull(service.realm("test").createUser(Map.of("username", "created")));
                assertEquals(403, assertThrows(KeycloakAdminException.class,
                        () -> service.realm("test").delete()).getStatus());
            }
        }
    }
}
