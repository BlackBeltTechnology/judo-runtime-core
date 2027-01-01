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

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Calls of one realm, see {@link KeycloakAdmin}. Paths of the general methods are relative to the realm:
 * {@code realm.list("authentication/flows/{alias}/executions", alias)}.
 *
 * <p>The {@code change} methods read the object, let the caller modify it and send the whole object back, because
 * Keycloak may clear what is left out. Two changes of the same object at the same time overwrite each other.
 */
public final class KeycloakRealm {

    private static final int NOT_FOUND = 404;

    private final KeycloakAdmin admin;
    private final String name;

    KeycloakRealm(KeycloakAdmin admin, String name) {
        this.admin = admin;
        this.name = Objects.requireNonNull(name, "realm");
    }

    public String getName() {
        return name;
    }

    // Realm

    public Optional<Map<String, Object>> find() {
        return existing(() -> get(""));
    }

    public void change(Consumer<Map<String, Object>> change) {
        change("", change);
    }

    public void delete() {
        delete("");
    }

    // Users

    /**
     * User with exactly this name. Case does not matter, Keycloak stores names in lower case.
     */
    public Optional<Map<String, Object>> findUserByName(String username) {
        // Without exact=true Keycloak returns every user whose name contains the text
        return list("users?username={username}&exact=true", username).stream()
                .filter(user -> username.equalsIgnoreCase(String.valueOf(user.get("username"))))
                .findFirst();
    }

    /**
     * Users with exactly this email. Case does not matter. More than one only if the realm allows the same email for
     * several users.
     */
    public List<Map<String, Object>> findUsersByEmail(String email) {
        return list("users?email={email}&exact=true&max=-1", email).stream()
                .filter(user -> email.equalsIgnoreCase(String.valueOf(user.get("email"))))
                .toList();
    }

    public Optional<Map<String, Object>> findUser(String id) {
        return existing(() -> get("users/{id}", id));
    }

    /**
     * @return id of the user
     */
    public String createUser(Map<String, ?> user) {
        return post(user, "users");
    }

    public void changeUser(String id, Consumer<Map<String, Object>> change) {
        change("users/{id}", change, id);
    }

    public void deleteUser(String id) {
        delete("users/{id}", id);
    }

    /**
     * @param temporary the user has to change it at the next login
     */
    public void setPassword(String id, String password, boolean temporary) {
        put(Map.of("type", "password", "value", password, "temporary", temporary), "users/{id}/reset-password", id);
    }

    /**
     * Credentials of a user without their secrets, for example to see if there is one with {@code type=password}.
     */
    public List<Map<String, Object>> getCredentials(String id) {
        return list("users/{id}/credentials", id);
    }

    /**
     * Close all sessions of a user.
     */
    public void logoutUser(String id) {
        post(null, "users/{id}/logout", id);
    }

    /**
     * Send an email with a link to required actions, for example {@code UPDATE_PASSWORD}.
     *
     * @param clientId    client the user continues to, or null
     * @param redirectUri address the user continues to, or null. It has to be allowed for the client.
     * @param lifespan    validity of the link, or null for the setting of the realm
     */
    public void sendActionsEmail(String id, List<String> actions, String clientId, String redirectUri,
                                 Duration lifespan) {
        StringBuilder path = new StringBuilder("users/{id}/execute-actions-email");
        List<Object> values = new ArrayList<>(List.of(id));
        addParameter(path, values, "client_id", clientId);
        addParameter(path, values, "redirect_uri", redirectUri);
        addParameter(path, values, "lifespan", lifespan == null ? null : lifespan.toSeconds());
        put(actions, path.toString(), values.toArray());
    }

    // Clients

    /**
     * @param clientId name of the client, not its internal id
     */
    public Optional<Map<String, Object>> findClient(String clientId) {
        return list("clients?clientId={clientId}", clientId).stream()
                .filter(client -> clientId.equals(client.get("clientId")))
                .findFirst();
    }

    /**
     * @return internal id of the client
     */
    public String createClient(Map<String, ?> client) {
        return post(client, "clients");
    }

    /**
     * @param id internal id of the client
     */
    public void changeClient(String id, Consumer<Map<String, Object>> change) {
        change("clients/{id}", change, id);
    }

    // General calls

    /** See {@link KeycloakAdmin#get(String, Object...)}. */
    public Map<String, Object> get(String path, Object... values) {
        return admin.get(full(path), full(values));
    }

    /** See {@link KeycloakAdmin#list(String, Object...)}. */
    public List<Map<String, Object>> list(String path, Object... values) {
        return admin.list(full(path), full(values));
    }

    /** See {@link KeycloakAdmin#post(Object, String, Object...)}. */
    public String post(Object body, String path, Object... values) {
        return admin.post(body, full(path), full(values));
    }

    public void put(Object body, String path, Object... values) {
        admin.put(body, full(path), full(values));
    }

    public void delete(String path, Object... values) {
        admin.delete(full(path), full(values));
    }

    private void change(String path, Consumer<Map<String, Object>> change, Object... values) {
        Map<String, Object> current = get(path, values);
        change.accept(current);
        put(current, path, values);
    }

    private static <T> Optional<T> existing(Supplier<T> call) {
        try {
            return Optional.of(call.get());
        } catch (KeycloakAdminException e) {
            if (e.getStatus() == NOT_FOUND) {
                return Optional.empty();
            }
            throw e;
        }
    }

    private static String full(String path) {
        return path.isEmpty() ? "realms/{realm}" : "realms/{realm}/" + path;
    }

    private Object[] full(Object... values) {
        Object[] result = new Object[values.length + 1];
        result[0] = name;
        System.arraycopy(values, 0, result, 1, values.length);
        return result;
    }

    private static void addParameter(StringBuilder path, List<Object> values, String parameter, Object value) {
        if (value != null) {
            path.append(values.size() == 1 ? '?' : '&').append(parameter).append("={").append(parameter).append('}');
            values.add(value);
        }
    }
}
