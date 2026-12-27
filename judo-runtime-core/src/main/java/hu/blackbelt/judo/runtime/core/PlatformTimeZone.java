package hu.blackbelt.judo.runtime.core;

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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;

/**
 * Time zone in which expressions read the parts of a timestamp. Stored timestamps are always in UTC.
 * <p>
 * It is the configured platform zone, or the default zone of the JVM if no platform zone is configured.
 */
public final class PlatformTimeZone {

    private static final Logger log = LoggerFactory.getLogger(PlatformTimeZone.class);

    private PlatformTimeZone() {
    }

    /**
     * @param configured configured zone, for example {@code Europe/Budapest}; can be null or empty
     * @return the configured zone, or the default zone of the JVM
     */
    public static ZoneId resolve(final String configured) {
        if (configured == null || configured.isBlank()) {
            return ZoneId.systemDefault();
        }
        try {
            return ZoneId.of(configured.trim());
        } catch (DateTimeException ex) {
            throw new IllegalArgumentException("Invalid platform time zone: " + configured, ex);
        }
    }

    /**
     * Log the zone and where it comes from. All nodes of a cluster need the same zone.
     *
     * @param configured configured zone, see {@link #resolve(String)}
     */
    public static void logResolved(final String configured) {
        final ZoneId zoneId = resolve(configured);
        if (configured != null && !configured.isBlank()) {
            log.info("Time zone of expressions: {} (configured platform time zone)", zoneId);
            return;
        }
        log.info("Time zone of expressions: {} (default of the JVM, platform time zone is not configured)", zoneId);

        // Java does not refuse an unknown TZ, it uses GMT
        final String tz = System.getenv("TZ");
        if (isUnknownTz(tz, zoneId)) {
            log.warn("Unknown time zone in TZ environment variable, GMT is used: {}", tz);
        }
    }

    /**
     * GMT itself does not mean that TZ is unknown, {@code -Duser.timezone=GMT} can override a valid TZ.
     */
    static boolean isUnknownTz(final String tz, final ZoneId jvmZone) {
        if (tz == null || tz.isBlank() || tz.contains("GMT") || !"GMT".equals(jvmZone.getId())) {
            return false;
        }
        try {
            ZoneId.of(tz.startsWith(":") ? tz.substring(1) : tz);
            return false;
        } catch (DateTimeException ex) {
            return true;
        }
    }

    /**
     * @param zoneId zone
     * @return true if local time in the zone is always the same as UTC, so there is nothing to convert
     */
    public static boolean isUtc(final ZoneId zoneId) {
        return zoneId.getRules().isFixedOffset() && ZoneOffset.UTC.equals(zoneId.getRules().getOffset(Instant.EPOCH));
    }
}
