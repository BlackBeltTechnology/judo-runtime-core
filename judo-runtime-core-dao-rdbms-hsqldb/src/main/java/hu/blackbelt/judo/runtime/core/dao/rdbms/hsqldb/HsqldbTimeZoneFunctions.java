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

import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.zone.ZoneOffsetTransition;
import java.time.zone.ZoneRules;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.zip.CRC32;

/**
 * SQL functions that convert timestamps between UTC and a time zone.
 * <p>
 * HSQLDB cannot use the name of a zone, so the functions contain all the clock changes of the zone, generated from the rules
 * of Java. The name contains a checksum of the content: a function never has to be replaced, not even when the rules of the
 * zone change.
 */
@Slf4j
public final class HsqldbTimeZoneFunctions {

    private static final LocalDateTime LAST_TRANSITION = LocalDateTime.of(2200, 1, 1, 0, 0);
    private static final DateTimeFormatter TIMESTAMP = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss");

    private static final Map<ZoneId, HsqldbTimeZoneFunctions> CACHE = new ConcurrentHashMap<>();

    private final String utcToLocalBody;
    private final String localToUtcBody;

    @Getter
    private final String utcToLocalName;
    @Getter
    private final String localToUtcName;

    private HsqldbTimeZoneFunctions(final ZoneId zoneId) {
        final ZoneRules rules = zoneId.getRules();
        final List<Step> toLocal = new ArrayList<>();
        final List<Step> toUtc = new ArrayList<>();

        ZoneOffsetTransition transition = rules.nextTransition(LocalDateTime.of(1800, 1, 1, 0, 0).toInstant(ZoneOffset.UTC));
        final int firstOffset = (transition == null ? rules.getOffset(Instant.EPOCH) : transition.getOffsetBefore()).getTotalSeconds();
        while (transition != null && transition.getDateTimeBefore().isBefore(LAST_TRANSITION)) {
            final int offset = transition.getOffsetAfter().getTotalSeconds();
            toLocal.add(new Step(LocalDateTime.ofInstant(transition.getInstant(), ZoneOffset.UTC), offset));
            // skipped local times belong to the offset before, repeated ones to the offset after the change
            toUtc.add(new Step(transition.getDateTimeAfter(), -offset));
            transition = rules.nextTransition(transition.getInstant());
        }

        utcToLocalBody = body(toLocal, firstOffset);
        localToUtcBody = body(toUtc, -firstOffset);

        final String zone = zoneId.getId().toUpperCase(Locale.ROOT).replace("+", "_PLUS_").replace("-", "_MINUS_").replaceAll("[^A-Z0-9]+", "_");
        final CRC32 checksum = new CRC32();
        checksum.update((zoneId.getId() + utcToLocalBody + localToUtcBody).getBytes(StandardCharsets.UTF_8));
        final String suffix = String.format("%s_%08X", zone, checksum.getValue());
        utcToLocalName = "JUDO_UTC_TO_LOCAL_" + suffix;
        localToUtcName = "JUDO_LOCAL_TO_UTC_" + suffix;
    }

    public static HsqldbTimeZoneFunctions of(final ZoneId zoneId) {
        return CACHE.computeIfAbsent(zoneId, HsqldbTimeZoneFunctions::new);
    }

    /**
     * Create the missing functions. HSQLDB commits the open transaction when a function is created, so an own connection is
     * used, and it must not be called while the same thread has an open transaction.
     *
     * @param dataSource data source
     */
    public void install(final DataSource dataSource) {
        try (Connection connection = dataSource.getConnection()) {
            install(connection, utcToLocalName, utcToLocalBody);
            install(connection, localToUtcName, localToUtcBody);
        } catch (SQLException ex) {
            throw new IllegalStateException("Unable to create time zone functions: " + utcToLocalName + ", " + localToUtcName, ex);
        }
    }

    private static void install(final Connection connection, final String name, final String body) throws SQLException {
        if (exists(connection, name)) {
            return;
        }
        try (Statement statement = connection.createStatement()) {
            statement.execute("CREATE FUNCTION " + name + "(T TIMESTAMP) RETURNS TIMESTAMP LANGUAGE SQL DETERMINISTIC CONTAINS SQL RETURN " + body);
            log.info("Time zone function created: {}", name);
        } catch (SQLException ex) {
            // another node could create it in the meantime
            if (!exists(connection, name)) {
                throw ex;
            }
        }
    }

    private static boolean exists(final Connection connection, final String name) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT COUNT(*) FROM INFORMATION_SCHEMA.ROUTINES WHERE ROUTINE_NAME = ? AND ROUTINE_SCHEMA = CURRENT_SCHEMA")) {
            statement.setString(1, name);
            try (ResultSet resultSet = statement.executeQuery()) {
                return resultSet.next() && resultSet.getInt(1) > 0;
            }
        }
    }

    private static String body(final List<Step> steps, final int firstSeconds) {
        return "TIMESTAMPADD(SQL_TSI_SECOND, " + search(steps, 0, steps.size(), firstSeconds) + ", T)";
    }

    /** Binary search: the seconds of the last step that is not after T. */
    private static String search(final List<Step> steps, final int from, final int to, final int secondsBefore) {
        if (from == to) {
            return String.valueOf(secondsBefore);
        }
        final int middle = (from + to) / 2;
        final Step step = steps.get(middle);
        return "CASE WHEN T < TIMESTAMP '" + TIMESTAMP.format(step.start) + "' THEN "
                + search(steps, from, middle, secondsBefore)
                + " ELSE " + search(steps, middle + 1, to, step.seconds) + " END";
    }

    private static final class Step {
        private final LocalDateTime start;
        private final int seconds;

        private Step(final LocalDateTime start, final int seconds) {
            this.start = start;
            this.seconds = seconds;
        }
    }
}
