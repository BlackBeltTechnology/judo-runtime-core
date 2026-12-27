package hu.blackbelt.judo.runtime.core.jetty.guice;

/*-
 * #%L
 * JUDO Runtime Core :: Guice Jetty
 * %%
 * Copyright (C) 2018 - 2026 BlackBelt Technology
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

import com.google.inject.CreationException;
import com.google.inject.Guice;
import org.junit.jupiter.api.Test;

import java.net.BindException;
import java.net.ServerSocket;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JNG-6487: a web server that cannot start fails the start of the application and leaves no thread behind.
 */
class JettyContainerStartFailureTest {

    @Test
    void usedPortFailsTheInjector() throws Exception {
        final Set<Thread> before = jettyThreads();
        try (ServerSocket used = new ServerSocket(0)) {
            final CreationException exception = assertThrows(CreationException.class, () ->
                    Guice.createInjector(JudoJettyModule.builder().jettyServerPort(used.getLocalPort()).build()));

            boolean bindFailure = false;
            for (Throwable t = exception.getCause(); t != null; t = t.getCause()) {
                bindFailure |= t instanceof BindException;
            }
            assertTrue(bindFailure, "the cause is the used port");
        }
        final Set<Thread> after = jettyThreads();
        after.removeAll(before);
        assertEquals(Set.of(), after, "live non-daemon threads keep the process running");
    }

    private static Set<Thread> jettyThreads() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(t -> t.isAlive() && !t.isDaemon() && t.getName().startsWith("qtp"))
                .collect(Collectors.toSet());
    }
}
