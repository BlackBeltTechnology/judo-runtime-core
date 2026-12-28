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

import hu.blackbelt.judo.dispatcher.api.Context;
import hu.blackbelt.judo.runtime.core.DataTypeManager;
import hu.blackbelt.judo.runtime.core.dispatcher.context.ThreadContext;
import hu.blackbelt.mapper.impl.DefaultCoercer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.temporal.ChronoUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Current date, time and timestamp of a request are derived from the same instant. See change: JNG-6429.
 */
class RequestInstantTest {

    private static final ZoneId BUDAPEST = ZoneId.of("Europe/Budapest");

    private Context context;
    private DefaultVariableResolver resolver;

    @BeforeEach
    void setUp() {
        DataTypeManager dataTypeManager = new DataTypeManager(new DefaultCoercer());
        context = new ThreadContext(dataTypeManager);
        resolver = new DefaultVariableResolver(dataTypeManager, context);
        resolver.registerSupplier("SYSTEM", "current_timestamp", new CurrentTimestampProvider(), false);
        resolver.registerSupplier("SYSTEM", "current_date", new CurrentDateProvider(BUDAPEST), false);
        resolver.registerSupplier("SYSTEM", "current_time", new CurrentTimeProvider(BUDAPEST), false);
    }

    @AfterEach
    void tearDown() {
        RequestInstant.close();
        context.removeAll();
    }

    @Test
    void variablesShareTheInstantOfTheRequest() {
        RequestInstant.open(Instant.parse("2026-07-15T22:30:00.123456Z"));

        assertEquals(LocalDateTime.parse("2026-07-15T22:30:00.123"), timestamp());
        assertEquals(LocalDate.parse("2026-07-16"), resolver.resolve(LocalDate.class, "SYSTEM", "current_date"));
        assertEquals(LocalTime.parse("00:30:00.123"), resolver.resolve(LocalTime.class, "SYSTEM", "current_time"));
    }

    @Test
    void timeStandsStillDuringTheRequestOnly() throws InterruptedException {
        assertTrue(RequestInstant.open());
        LocalDateTime first = timestamp();
        Thread.sleep(5);
        assertEquals(first, timestamp());

        RequestInstant.close();
        assertTrue(timestamp().isAfter(first));
    }

    @Test
    void nestedCallKeepsTheInstantOfTheOutermostOne() {
        assertTrue(RequestInstant.open());
        LocalDateTime first = timestamp();

        assertFalse(RequestInstant.open());
        assertEquals(first, timestamp());
    }

    /**
     * Child threads inherit the context by reference: workers of a pool must not get the time of each other's requests.
     */
    @Test
    void requestInstantIsNotSharedWithChildThreads() throws InterruptedException {
        context.put("key", "value");
        RequestInstant.open(Instant.parse("2026-07-15T22:30:00Z"));
        LocalDateTime[] seen = new LocalDateTime[1];
        boolean[] owner = new boolean[1];

        Thread worker = new Thread(() -> {
            seen[0] = timestamp();
            owner[0] = RequestInstant.open();
            RequestInstant.close();
        });
        worker.start();
        worker.join();

        assertTrue(seen[0].isAfter(LocalDateTime.parse("2026-07-15T22:30:00")));
        assertTrue(owner[0]);
        assertEquals(LocalDateTime.parse("2026-07-15T22:30:00"), timestamp());
    }

    @Test
    void clearingTheContextKeepsTheInstant() {
        RequestInstant.open(Instant.parse("2026-07-15T22:30:00Z"));
        context.removeAll();
        assertEquals(LocalDateTime.parse("2026-07-15T22:30:00"), timestamp());
    }

    @Test
    void withoutRequestTheClockIsUsed() {
        LocalDateTime before = LocalDateTime.now(java.time.ZoneOffset.UTC).truncatedTo(ChronoUnit.MILLIS);
        assertFalse(timestamp().isBefore(before));
    }

    @Test
    void nullOfTheSupplierIsKept() {
        resolver.registerSupplier("TEST", "nothing", new InstantSupplier<LocalDateTime>() {
            @Override
            public LocalDateTime get(final Instant instant) {
                return null;
            }

            @Override
            public LocalDateTime get() {
                return LocalDateTime.MIN;
            }
        }, false);
        RequestInstant.open(Instant.parse("2026-07-15T22:30:00Z"));
        assertNull(resolver.resolve(LocalDateTime.class, "TEST", "nothing"));
    }

    private LocalDateTime timestamp() {
        return resolver.resolve(LocalDateTime.class, "SYSTEM", "current_timestamp");
    }
}
