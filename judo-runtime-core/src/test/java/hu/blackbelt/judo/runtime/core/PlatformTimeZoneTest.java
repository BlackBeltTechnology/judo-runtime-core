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

import org.junit.jupiter.api.Test;

import java.time.ZoneId;

import static org.junit.jupiter.api.Assertions.*;

class PlatformTimeZoneTest {

    @Test
    void configuredZoneIsUsed() {
        assertEquals(ZoneId.of("Asia/Kolkata"), PlatformTimeZone.resolve(" Asia/Kolkata "));
    }

    @Test
    void zoneOfTheJvmIsUsedWithoutConfiguration() {
        assertEquals(ZoneId.systemDefault(), PlatformTimeZone.resolve(null));
        assertEquals(ZoneId.systemDefault(), PlatformTimeZone.resolve(""));
        assertEquals(ZoneId.systemDefault(), PlatformTimeZone.resolve("  "));
    }

    @Test
    void invalidZoneIsRefusedWithItsName() {
        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> PlatformTimeZone.resolve("Europe/Budapst"));
        assertTrue(ex.getMessage().contains("Europe/Budapst"));
    }

    @Test
    void onlyZonesWithoutOffsetAreUtc() {
        assertTrue(PlatformTimeZone.isUtc(ZoneId.of("UTC")));
        assertTrue(PlatformTimeZone.isUtc(ZoneId.of("Z")));
        assertTrue(PlatformTimeZone.isUtc(ZoneId.of("Etc/GMT")));
        assertFalse(PlatformTimeZone.isUtc(ZoneId.of("Europe/London")));
        assertFalse(PlatformTimeZone.isUtc(ZoneId.of("+02:00")));
    }

    @Test
    void onlyTzThatJavaCannotUseIsUnknown() {
        final ZoneId gmt = ZoneId.of("GMT");
        assertTrue(PlatformTimeZone.isUnknownTz("Europe/Budapst", gmt));
        // -Duser.timezone=GMT is stronger than a valid TZ
        assertFalse(PlatformTimeZone.isUnknownTz("Europe/Budapest", gmt));
        assertFalse(PlatformTimeZone.isUnknownTz(":Europe/Budapest", gmt));
        assertFalse(PlatformTimeZone.isUnknownTz("Etc/GMT", gmt));
        assertFalse(PlatformTimeZone.isUnknownTz(null, gmt));
        assertFalse(PlatformTimeZone.isUnknownTz("Europe/Budapst", ZoneId.of("Europe/Budapest")));
    }
}
