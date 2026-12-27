package hu.blackbelt.judo.runtime.core.security.keycloak.guice;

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

import com.google.inject.Guice;
import com.google.inject.Injector;
import hu.blackbelt.judo.runtime.core.guice.JudoDefaultModule;
import hu.blackbelt.judo.runtime.core.guice.JudoModelLoader;
import hu.blackbelt.judo.runtime.core.guice.dao.rdbms.hsqldb.JudoHsqldbModule;
import hu.blackbelt.judo.runtime.core.security.keycloak.KeycloakRealmSynchronizer;
import hu.blackbelt.judo.runtime.core.security.keycloak.KeycloakUserManager;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

/**
 * JNG-6487: the settings of {@link JudoKeycloakModule} reach the realm synchronizer.
 */
class KeycloakRealmSynchronizerSettingsTest {

    @Test
    void settingsAreUsed() throws Exception {
        final AtomicReference<KeycloakUserManager> ready = new AtomicReference<>();
        final Injector injector = Guice.createInjector(
                JudoDefaultModule.builder().judoModelLoader(JudoModelLoader.empty()).build(),
                JudoHsqldbModule.builder().build(),
                JudoKeycloakModule.builder()
                        .keycloakRealmSynchronizerSupportLoginByEmail(false)
                        .keycloakRealmSynchronizerClientAccessTypeForHuman("PUBLIC")
                        .keycloakRealmSynchronizerClientAccessTypeForSystem("CONFIDENTIAL")
                        .keycloakRealmSynchronizerCorsAllowOrigin("http://a.example, http://b.example")
                        .keycloakRealmSynchronizerAsyncServiceCall(false)
                        .keycloakRealmSynchronizerRetryMaxAttempts(3)
                        .keycloakRealmSynchronizerRetryExponentialBackoff(false)
                        .keycloakRealmSynchronizerRetryWaitDuration(5L)
                        .keycloakIdentityManagerIsReady(ready::set)
                        .build());
        final KeycloakRealmSynchronizer synchronizer = injector.getInstance(KeycloakRealmSynchronizer.class);

        assertEquals(false, value(synchronizer, "supportLoginByEmail"));
        assertEquals(KeycloakRealmSynchronizer.AccessType.PUBLIC, value(synchronizer, "humanDefaultSystemAccessType"));
        assertEquals(KeycloakRealmSynchronizer.AccessType.CONFIDENTIAL, value(synchronizer, "systemDefaultAccessType"));
        assertEquals(List.of("http://a.example", "http://b.example"), value(synchronizer, "corsAllowOrigin"));
        assertEquals(false, value(synchronizer, "asyncServiceCall"));
        assertEquals(3, value(synchronizer, "retryMaxAttempts"));
        assertEquals(false, value(synchronizer, "retryExponentialBackoff"));
        assertEquals(5L, value(synchronizer, "retryWaitDuration"));
        assertSame(injector.getInstance(KeycloakUserManager.class), ready.get());
    }

    private static Object value(final KeycloakRealmSynchronizer synchronizer, final String name) throws Exception {
        final Field field = KeycloakRealmSynchronizer.class.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(synchronizer);
    }
}
