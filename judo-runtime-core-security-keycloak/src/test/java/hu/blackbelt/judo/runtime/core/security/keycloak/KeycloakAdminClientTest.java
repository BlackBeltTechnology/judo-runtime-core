package hu.blackbelt.judo.runtime.core.security.keycloak;

/*-
 * #%L
 * JUDO Services Keycloak Security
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
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import hu.blackbelt.judo.meta.asm.runtime.AsmModel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * JNG-6561: a user must not be mixed up with another one whose name contains the searched name.
 */
class KeycloakAdminClientTest {

    /** Keycloak returns the users in the order of their names. */
    private List<String> users = Arrays.asList("a.kovacs", "bela+judo@example.com", "kovacs", "kovacs.anna");

    /** Older servers do not know the parameter. */
    private boolean exactSupported = true;

    private HttpServer server;
    private KeycloakAdminClient client;

    @BeforeEach
    void start() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/auth/realms/master/protocol/openid-connect/token", e -> answer(e, Map.of("access_token", "t")));
        server.createContext("/auth/admin/realms/r/users", e -> answer(e, find(e.getRequestURI().getRawQuery())));
        server.start();
        client = KeycloakAdminClient.builder()
                .keycloakConnector(KeycloakConnector.builder()
                        .asmModel(AsmModel.buildAsmModel().build())
                        .objectMapper(new ObjectMapper())
                        .serverUrl("http://127.0.0.1:" + server.getAddress().getPort() + "/auth")
                        .adminUser("admin")
                        .adminPassword("admin")
                        .build())
                .build();
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    @Test
    void nameContainedInAnotherOne() {
        assertEquals(Optional.of("kovacs"), find1("kovacs"));
    }

    @Test
    void unknownName() {
        assertEquals(Optional.empty(), find1("kovacs.ann"));
    }

    @Test
    void serverWithoutExactSearch() {
        exactSupported = false;
        assertEquals(Optional.of("kovacs"), find1("kovacs"));
        assertEquals(Optional.empty(), find1("kovacs.ann"));
    }

    @Test
    void upperCase() {
        assertEquals(Optional.of("kovacs.anna"), find1("Kovacs.Anna"));
    }

    @Test
    void specialCharacters() {
        assertEquals(Optional.of("bela+judo@example.com"), find1("bela+judo@example.com"));
    }

    private Optional<Object> find1(final String username) {
        return client.getUserOfRealm("r", username).map(user -> user.get("username"));
    }

    private List<Map<String, Object>> find(final String query) {
        final Map<String, String> parameters = Stream.of(query.split("&")).map(p -> p.split("=", 2))
                .collect(Collectors.toMap(p -> p[0], p -> URLDecoder.decode(p[1], StandardCharsets.UTF_8)));
        final String name = parameters.get("username").toLowerCase();
        final boolean exact = exactSupported && "true".equals(parameters.get("exact"));
        return users.stream()
                .filter(user -> exact ? user.equals(name) : user.contains(name))
                .map(user -> Map.<String, Object>of("id", "id-" + user, "username", user))
                .collect(Collectors.toList());
    }

    private static void answer(final HttpExchange exchange, final Object value) throws IOException {
        final byte[] body = new ObjectMapper().writeValueAsBytes(value);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(200, body.length);
        exchange.getResponseBody().write(body);
        exchange.close();
    }
}
