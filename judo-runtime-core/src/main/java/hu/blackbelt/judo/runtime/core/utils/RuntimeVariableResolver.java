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

import lombok.Builder;

import java.io.IOException;
import java.io.Reader;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Settings of the platform from a properties file, environment variables and system properties, by the names they have on
 * Karaf (osgi-configuration-mapper). A later source overrides an earlier one:
 * <ol>
 *     <li>properties file: {@code rdbmsDbHost = localhost}</li>
 *     <li>environment variable: {@code JUDO_PLATFORM_RDBMS_DB_HOST=localhost}</li>
 *     <li>system property: {@code -DrdbmsDbHost=localhost}</li>
 * </ol>
 * The file and the system properties also accept {@code judo.platform.rdbms.db.host}, which wins over the short name.
 */
public class RuntimeVariableResolver {

    public static final String DEFAULT_PREFIX = "JUDO_PLATFORM_";

    private final Map<String, Variable> variables = new HashMap<>();

    private record Variable(String source, String name, String value) {
    }

    /**
     * @param prefix           prefix of the environment variables, {@link #DEFAULT_PREFIX} if null
     * @param propertiesFile   optional; must exist if it is given
     * @param environment      the environment of the process if null
     * @param systemProperties the properties of the JVM if null
     */
    @Builder
    private RuntimeVariableResolver(final String prefix, final Path propertiesFile, final Map<String, String> environment, final Properties systemProperties) {
        final String environmentPrefix = Objects.requireNonNullElse(prefix, DEFAULT_PREFIX);
        if (environmentPrefix.isBlank()) {
            throw new IllegalArgumentException("Every environment variable would be a setting without a prefix");
        }
        if (propertiesFile != null) {
            addProperties(propertiesFile.toString(), load(propertiesFile), environmentPrefix);
        }
        Objects.requireNonNullElseGet(environment, System::getenv).forEach((name, value) -> {
            if (name.startsWith(environmentPrefix)) {
                add("environment variable", name, camelCase(name.substring(environmentPrefix.length()), "_"), value);
            }
        });
        addProperties("system property", Objects.requireNonNullElseGet(systemProperties, System::getProperties), environmentPrefix);
    }

    public String getVariableAsString(final String name, final String defaultValue) {
        return get(name, defaultValue, "a text", Function.identity());
    }

    public Boolean getVariableAsBoolean(final String name, final Boolean defaultValue) {
        return get(name, defaultValue, "true or false", value -> switch (value.trim().toLowerCase(Locale.ROOT)) {
            case "true" -> true;
            case "false" -> false;
            default -> throw new IllegalArgumentException();
        });
    }

    public Integer getVariableAsInteger(final String name, final Integer defaultValue) {
        return get(name, defaultValue, "a whole number", value -> Integer.valueOf(value.trim()));
    }

    public Long getVariableAsLong(final String name, final Long defaultValue) {
        return get(name, defaultValue, "a whole number", value -> Long.valueOf(value.trim()));
    }

    private <T> T get(final String name, final T defaultValue, final String expected, final Function<String, T> converter) {
        final Variable variable = variables.get(name);
        if (variable == null) {
            return defaultValue;
        }
        try {
            return converter.apply(variable.value());
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(String.format("%s %s has to be %s, but it is '%s'",
                    variable.source(), variable.name(), expected, variable.value()), e);
        }
    }

    private void addProperties(final String source, final Properties properties, final String environmentPrefix) {
        final String prefix = environmentPrefix.toLowerCase(Locale.ROOT).replace('_', '.');
        for (String name : properties.stringPropertyNames()) {
            if (!name.startsWith(prefix)) {
                add(source, name, name, properties.getProperty(name));
            }
        }
        for (String name : properties.stringPropertyNames()) {
            if (name.startsWith(prefix)) {
                add(source, name, camelCase(name.substring(prefix.length()), "\\."), properties.getProperty(name));
            }
        }
    }

    private void add(final String source, final String originalName, final String name, final String value) {
        variables.put(name, new Variable(source, originalName, value));
    }

    private static Properties load(final Path file) {
        final Properties properties = new Properties();
        try (Reader reader = Files.newBufferedReader(file)) {
            properties.load(reader);
        } catch (IOException e) {
            throw new UncheckedIOException("Could not read the settings from " + file, e);
        }
        return properties;
    }

    /** RDBMS_DB_HOST or rdbms.db.host to rdbmsDbHost. */
    private static String camelCase(final String name, final String separator) {
        final String joined = Arrays.stream(name.toLowerCase(Locale.ROOT).split(separator))
                .filter(word -> !word.isEmpty())
                .map(word -> word.substring(0, 1).toUpperCase(Locale.ROOT) + word.substring(1))
                .collect(Collectors.joining());
        return joined.isEmpty() ? joined : joined.substring(0, 1).toLowerCase(Locale.ROOT) + joined.substring(1);
    }
}
