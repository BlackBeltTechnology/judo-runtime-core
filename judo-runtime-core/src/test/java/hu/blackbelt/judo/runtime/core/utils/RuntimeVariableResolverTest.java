package hu.blackbelt.judo.runtime.core.utils;

/*-
 * #%L
 * JUDO Runtime Core :: Parent
 * %%
 * Copyright (C) 2018 - 2022 BlackBelt Technology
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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * JNG-6064: settings are found by the names they have on Karaf.
 */
class RuntimeVariableResolverTest {

    @TempDir
    Path directory;

    @Test
    void environmentVariable() {
        final RuntimeVariableResolver resolver = resolver(null, Map.of("JUDO_PLATFORM_RDBMS_DB_HOST", "db", "JUDO_PLATFORM_S3_ACCESS_KEY", "key",
                "JUDO_PLATFORM_MAIL_SMTP_ALLOW8BITMIME", "true", "RDBMS_DB_USER", "no prefix"));

        assertEquals("db", resolver.getVariableAsString("rdbmsDbHost", "localhost"));
        assertEquals("key", resolver.getVariableAsString("s3AccessKey", null));
        assertEquals(true, resolver.getVariableAsBoolean("mailSmtpAllow8bitmime", false));
        assertNull(resolver.getVariableAsString("rdbmsDbUser", null));
    }

    @Test
    void propertiesWithAndWithoutPrefix() {
        final RuntimeVariableResolver resolver = resolver(null, Map.of(), "rdbmsDbHost", "short", "judo.platform.rdbms.db.port", "1", "user.name", "somebody");

        assertEquals("short", resolver.getVariableAsString("rdbmsDbHost", null));
        assertEquals(1, resolver.getVariableAsInteger("rdbmsDbPort", null));
        assertNull(resolver.getVariableAsString("userName", null), "a property of the JVM is not a setting");
    }

    @Test
    void laterSourcesOverrideEarlierOnes() throws IOException {
        final Path file = Files.writeString(directory.resolve("judo.properties"), """
                # comment
                rdbmsDbHost = file
                rdbmsDbUser = file
                rdbmsDbName = Árvíztűrő
                """);
        final Map<String, String> environment = Map.of("JUDO_PLATFORM_RDBMS_DB_HOST", "environment", "JUDO_PLATFORM_RDBMS_DB_USER", "environment");

        final RuntimeVariableResolver resolver = resolver(file, environment, "rdbmsDbHost", "system");

        assertEquals("system", resolver.getVariableAsString("rdbmsDbHost", null));
        assertEquals("environment", resolver.getVariableAsString("rdbmsDbUser", null));
        assertEquals("Árvíztűrő", resolver.getVariableAsString("rdbmsDbName", null));
    }

    @Test
    void emptyTextIsAValueAsOnKaraf() {
        assertEquals("", resolver(null, Map.of("JUDO_PLATFORM_KEYCLOAK_CLIENT_SECRET", "")).getVariableAsString("keycloakClientSecret", "default"));
    }

    @Test
    void numbersAndBooleans() {
        final RuntimeVariableResolver resolver = resolver(null, Map.of("JUDO_PLATFORM_PORT", " 5432 ", "JUDO_PLATFORM_BIG", "3000000000", "JUDO_PLATFORM_ON", "TRUE"));

        assertEquals(5432, resolver.getVariableAsInteger("port", 1));
        assertEquals(3000000000L, resolver.getVariableAsLong("big", 1L));
        assertEquals(true, resolver.getVariableAsBoolean("on", false));
        assertEquals(false, resolver.getVariableAsBoolean("off", false));
    }

    @Test
    void wrongValueNamesTheVariable() {
        final RuntimeVariableResolver resolver = resolver(null, Map.of("JUDO_PLATFORM_RDBMS_DB_PORT", "abc", "JUDO_PLATFORM_ENABLED", "yes"));

        assertEquals("environment variable JUDO_PLATFORM_RDBMS_DB_PORT has to be a whole number, but it is 'abc'",
                assertThrows(IllegalArgumentException.class, () -> resolver.getVariableAsInteger("rdbmsDbPort", 1)).getMessage());
        assertEquals("environment variable JUDO_PLATFORM_ENABLED has to be true or false, but it is 'yes'",
                assertThrows(IllegalArgumentException.class, () -> resolver.getVariableAsBoolean("enabled", true)).getMessage());
    }

    @Test
    void missingFileIsAnError() {
        assertThrows(UncheckedIOException.class, () -> resolver(directory.resolve("missing.properties"), Map.of()));
    }

    @Test
    void ownPrefix() {
        final RuntimeVariableResolver resolver = RuntimeVariableResolver.builder().prefix("MY_APP_").environment(Map.of("MY_APP_PORT", "1")).systemProperties(new Properties()).build();

        assertEquals(1, resolver.getVariableAsInteger("port", 2));
        assertThrows(IllegalArgumentException.class, () -> RuntimeVariableResolver.builder().prefix("").build());
    }

    private static RuntimeVariableResolver resolver(final Path file, final Map<String, String> environment, final String... systemProperties) {
        final Properties properties = new Properties();
        for (int i = 0; i < systemProperties.length; i += 2) {
            properties.setProperty(systemProperties[i], systemProperties[i + 1]);
        }
        return RuntimeVariableResolver.builder().propertiesFile(file).environment(environment).systemProperties(properties).build();
    }
}
