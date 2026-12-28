package hu.blackbelt.judo.runtime.core.guice.postgresql;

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

import hu.blackbelt.judo.runtime.core.dao.rdbms.postgresql.PostgresqlDialect;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;

import java.time.Duration;
import java.time.ZoneId;

import static org.junit.jupiter.api.Assertions.*;

class PostgresqlDialectTimeZoneTest {

    private static final PostgreSQLContainer<?> CONTAINER = new PostgreSQLContainer<>("postgres:16-alpine")
            .withStartupTimeout(Duration.ofMinutes(3));
    private static final PGSimpleDataSource DATA_SOURCE = new PGSimpleDataSource();

    @BeforeAll
    static void start() {
        CONTAINER.start();
        DATA_SOURCE.setUrl(CONTAINER.getJdbcUrl());
        DATA_SOURCE.setUser(CONTAINER.getUsername());
        DATA_SOURCE.setPassword(CONTAINER.getPassword());
    }

    @AfterAll
    static void stop() {
        CONTAINER.stop();
    }

    @ParameterizedTest
    @ValueSource(strings = { "UTC", "Europe/Budapest", "America/New_York", "Asia/Kolkata", "Australia/Lord_Howe", "+02:00", "-03:30" })
    void zoneWithTheRulesOfJavaIsAccepted(final String zoneId) {
        assertDoesNotThrow(() -> new PostgresqlDialect().prepareTimeZone(DATA_SOURCE, ZoneId.of(zoneId)));
    }

    /** PostgreSQL ignores the daylight saving time of these, so the results would be wrong in summer. */
    @ParameterizedTest
    @ValueSource(strings = { "CET", "EET", "MET", "WET" })
    void abbreviationWithoutDaylightSavingTimeIsRefused(final String zoneId) {
        final IllegalStateException ex = assertThrows(IllegalStateException.class,
                () -> new PostgresqlDialect().prepareTimeZone(DATA_SOURCE, ZoneId.of(zoneId)));
        assertTrue(ex.getMessage().contains(zoneId + " is different in PostgreSQL"), ex.getMessage());
    }
}
