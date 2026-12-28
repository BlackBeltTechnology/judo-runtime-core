package hu.blackbelt.judo.runtime.core.dao.rdbms.postgresql;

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

import hu.blackbelt.judo.runtime.core.PlatformTimeZone;
import hu.blackbelt.judo.runtime.core.dao.rdbms.Dialect;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;

public class PostgresqlDialect implements Dialect {
    @Override
    public String getName() {
        return "postgresql";
    }

    @Override
    public String getDualTable() {
        return null;
    }

    /**
     * Checks that the database knows the zone and has the same rules as Java. PostgreSQL has its own time zone data, an unknown
     * zone would fail every query that uses it. {@code CET}, {@code EET}, {@code MET} and {@code WET} are abbreviations without
     * daylight saving time in PostgreSQL, so their summer results would be an hour off.
     */
    @Override
    public void prepareTimeZone(final DataSource dataSource, final ZoneId zoneId) {
        if (PlatformTimeZone.isUtc(zoneId)) {
            return;
        }
        try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
            for (LocalDateTime utc : List.of(LocalDateTime.of(2020, 1, 15, 12, 0), LocalDateTime.of(2020, 7, 15, 12, 0))) {
                try (ResultSet resultSet = statement.executeQuery("SELECT CAST('" + utc + "' AS TIMESTAMP) AT TIME ZONE 'UTC' AT TIME ZONE "
                        + zoneLiteral(zoneId))) {
                    resultSet.next();
                    final LocalDateTime local = resultSet.getObject(1, LocalDateTime.class);
                    final LocalDateTime expected = utc.atOffset(ZoneOffset.UTC).atZoneSameInstant(zoneId).toLocalDateTime();
                    if (!expected.equals(local)) {
                        throw new IllegalStateException("The time zone " + zoneId + " is different in PostgreSQL: " + utc + " UTC is "
                                + local + " instead of " + expected + ". Use the name of a region, for example Europe/Budapest.");
                    }
                }
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("PostgreSQL cannot use the time zone: " + zoneId, ex);
        }
    }

    /**
     * SQL literal of a zone, for {@code AT TIME ZONE}. A fixed offset has to be an interval: as a text its sign is reversed.
     *
     * @param zoneId zone
     * @return SQL literal
     */
    public static String zoneLiteral(final ZoneId zoneId) {
        if (!zoneId.getRules().isFixedOffset()) {
            return "'" + zoneId.getId().replace("'", "''") + "'";
        }
        final ZoneOffset offset = zoneId.getRules().getOffset(Instant.EPOCH);
        return "INTERVAL '" + offset.getTotalSeconds() + " seconds'";
    }
}
