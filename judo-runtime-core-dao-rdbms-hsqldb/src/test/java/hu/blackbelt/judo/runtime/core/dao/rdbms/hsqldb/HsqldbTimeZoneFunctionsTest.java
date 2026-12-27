package hu.blackbelt.judo.runtime.core.dao.rdbms.hsqldb;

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

import org.hsqldb.jdbc.JDBCDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.zone.ZoneOffsetTransition;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class HsqldbTimeZoneFunctionsTest {

    private static final DateTimeFormatter SQL = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss.SSS");
    private static final ZoneId BUDAPEST = ZoneId.of("Europe/Budapest");

    private JDBCDataSource dataSource;

    @BeforeEach
    void setUp() {
        dataSource = new JDBCDataSource();
        dataSource.setUrl("jdbc:hsqldb:mem:" + UUID.randomUUID());
        dataSource.setUser("sa");
    }

    @ParameterizedTest
    @CsvSource({
            "2026-07-15 22:30:00.000, 2026-07-16 00:30:00.000",
            "2026-01-15 22:30:00.000, 2026-01-15 23:30:00.000",
            // spring: 02:00 - 03:00 is skipped
            "2026-03-29 00:59:59.999, 2026-03-29 01:59:59.999",
            "2026-03-29 01:00:00.000, 2026-03-29 03:00:00.000",
            // autumn: 02:00 - 03:00 is repeated
            "2026-10-25 00:30:00.000, 2026-10-25 02:30:00.000",
            "2026-10-25 01:30:00.000, 2026-10-25 02:30:00.000",
    })
    void utcToLocal(String utc, String local) throws SQLException {
        HsqldbTimeZoneFunctions functions = HsqldbTimeZoneFunctions.of(BUDAPEST);
        functions.install(dataSource);
        assertEquals(local, call(functions.getUtcToLocalName(), utc));
    }

    @ParameterizedTest
    @CsvSource({
            "2026-07-16 00:30:00.000, 2026-07-15 22:30:00.000",
            // skipped: moved by an hour
            "2026-03-29 02:30:00.000, 2026-03-29 01:30:00.000",
            // repeated: the second one, like in PostgreSQL
            "2026-10-25 02:30:00.000, 2026-10-25 01:30:00.000",
    })
    void localToUtc(String local, String utc) throws SQLException {
        HsqldbTimeZoneFunctions functions = HsqldbTimeZoneFunctions.of(BUDAPEST);
        functions.install(dataSource);
        assertEquals(utc, call(functions.getLocalToUtcName(), local));
    }

    @Test
    void nullStaysNull() throws SQLException {
        HsqldbTimeZoneFunctions functions = HsqldbTimeZoneFunctions.of(BUDAPEST);
        functions.install(dataSource);
        assertNull(call(functions.getUtcToLocalName(), null));
        assertNull(call(functions.getLocalToUtcName(), null));
    }

    @Test
    void installCanBeRepeatedAndZonesCanCoexist() throws SQLException {
        HsqldbTimeZoneFunctions budapest = HsqldbTimeZoneFunctions.of(BUDAPEST);
        HsqldbTimeZoneFunctions kolkata = HsqldbTimeZoneFunctions.of(ZoneId.of("Asia/Kolkata"));
        budapest.install(dataSource);
        budapest.install(dataSource);
        kolkata.install(dataSource);
        assertNotEquals(budapest.getUtcToLocalName(), kolkata.getUtcToLocalName());
        assertEquals("2026-07-15 14:00:00.000", call(budapest.getUtcToLocalName(), "2026-07-15 12:00:00.000"));
        assertEquals("2026-07-15 17:30:00.000", call(kolkata.getUtcToLocalName(), "2026-07-15 12:00:00.000"));
    }

    /** Around every clock change, both directions have to give the same result as Java. */
    @Test
    void everyZoneIsTheSameAsInJava() throws SQLException {
        final List<String> failures = new ArrayList<>();
        int checked = 0;
        try (Connection connection = dataSource.getConnection()) {
            final Set<String> ids = new LinkedHashSet<>(ZoneId.getAvailableZoneIds());
            ids.add("+02:00");
            ids.add("GMT-03:30");
            for (String id : ids) {
                final ZoneId zone = ZoneId.of(id);
                final HsqldbTimeZoneFunctions functions = HsqldbTimeZoneFunctions.of(zone);
                functions.install(dataSource);

                final List<LocalDateTime> values = new ArrayList<>(List.of(LocalDateTime.of(1850, 1, 1, 0, 0), LocalDateTime.of(2026, 7, 15, 12, 0)));
                ZoneOffsetTransition transition = zone.getRules().nextTransition(LocalDateTime.of(1860, 1, 1, 0, 0).toInstant(ZoneOffset.UTC));
                while (transition != null && transition.getDateTimeBefore().getYear() < 2060) {
                    for (LocalDateTime around : List.of(LocalDateTime.ofInstant(transition.getInstant(), ZoneOffset.UTC),
                            transition.getDateTimeBefore(), transition.getDateTimeAfter())) {
                        values.addAll(List.of(around.minusSeconds(1), around, around.plusMinutes(30)));
                    }
                    transition = zone.getRules().nextTransition(transition.getInstant());
                }
                try (PreparedStatement statement = connection.prepareStatement("SELECT TO_CHAR(" + functions.getUtcToLocalName()
                        + "(CAST(? AS TIMESTAMP)), 'YYYY-MM-DD HH24:MI:SS'), TO_CHAR(" + functions.getLocalToUtcName()
                        + "(CAST(? AS TIMESTAMP)), 'YYYY-MM-DD HH24:MI:SS') FROM (VALUES(0))")) {
                    for (LocalDateTime value : values) {
                        final String text = SQL.format(value);
                        statement.setString(1, text);
                        statement.setString(2, text);
                        final String local = SQL.format(value.atOffset(ZoneOffset.UTC).atZoneSameInstant(zone)).substring(0, 19);
                        final String utc = SQL.format(value.atZone(zone).withLaterOffsetAtOverlap().withZoneSameInstant(ZoneOffset.UTC)).substring(0, 19);
                        try (ResultSet resultSet = statement.executeQuery()) {
                            resultSet.next();
                            checked += 2;
                            if (!local.equals(resultSet.getString(1)) || !utc.equals(resultSet.getString(2))) {
                                failures.add(id + " " + text + " local " + resultSet.getString(1) + " expected " + local
                                        + ", utc " + resultSet.getString(2) + " expected " + utc);
                            }
                        }
                    }
                }
            }
        }
        assertEquals(List.of(), failures.subList(0, Math.min(10, failures.size())), failures.size() + " of " + checked);
    }

    private String call(String function, String timestamp) throws SQLException {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT SUBSTRING(CAST(" + function + "(CAST(? AS TIMESTAMP)) AS VARCHAR(30)), 1, 23) FROM (VALUES(0))")) {
            statement.setString(1, timestamp);
            try (ResultSet resultSet = statement.executeQuery()) {
                resultSet.next();
                return resultSet.getString(1);
            }
        }
    }
}
