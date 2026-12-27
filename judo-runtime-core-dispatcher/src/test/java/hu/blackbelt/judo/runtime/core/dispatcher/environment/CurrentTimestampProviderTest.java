package hu.blackbelt.judo.runtime.core.dispatcher.environment;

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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.TimeZone;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * Stored timestamps are UTC by convention, so the current timestamp must not depend on the platform or JVM time zone.
 * See change: JNG-6429.
 */
class CurrentTimestampProviderTest {

    private static final ZoneId TOKYO = ZoneId.of("Asia/Tokyo");

    private TimeZone original;

    @BeforeEach
    void setUp() {
        original = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone(TOKYO));
    }

    @AfterEach
    void tearDown() {
        TimeZone.setDefault(original);
    }

    @Test
    void ignoresJvmTimeZone() {
        assertCurrentUtc(new CurrentTimestampProvider());
    }

    @Test
    void ignoresConfiguredTimeZone() {
        assertCurrentUtc(new CurrentTimestampProvider(TOKYO));
        assertCurrentUtc(CurrentTimestampProvider.builder().zoneId(TOKYO).build());
    }

    /**
     * PostgreSQL rounds nanoseconds up to microseconds and browsers cut them to milliseconds.
     */
    @Test
    void truncatesToMilliseconds() {
        assertEquals(LocalDateTime.parse("2026-11-17T12:46:20.999"),
                new CurrentTimestampProvider().get(Instant.parse("2026-11-17T12:46:20.999999999Z")));
    }

    private static void assertCurrentUtc(CurrentTimestampProvider provider) {
        LocalDateTime before = LocalDateTime.now(ZoneOffset.UTC).truncatedTo(ChronoUnit.MILLIS);
        LocalDateTime actual = provider.get();
        LocalDateTime after = LocalDateTime.now(ZoneOffset.UTC);

        assertFalse(actual.isBefore(before) || actual.isAfter(after), actual + " is not between " + before + " and " + after);
    }
}
