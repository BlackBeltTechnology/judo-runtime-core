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

import com.google.inject.Guice;
import org.eclipse.jetty.util.thread.QueuedThreadPool;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.net.ServerSocket;

import static org.junit.jupiter.api.Assertions.assertEquals;

class JettyContainerSettingsTest {

    private JettyContainer container;

    @AfterEach
    void stop() {
        container.stop();
    }

    @Test
    void settingsReachTheThreadPool() throws Exception {
        container = start(JudoJettyModule.builder().maxThreads(37).minThreads(9).idleTimeout(45));

        final QueuedThreadPool pool = threadPool();
        assertEquals(37, pool.getMaxThreads());
        assertEquals(9, pool.getMinThreads());
        assertEquals(45_000, pool.getIdleTimeout(), "the setting is in seconds, Jetty takes milliseconds");
    }

    @Test
    void defaultIdleTimeoutIsTwoMinutes() throws Exception {
        container = start(JudoJettyModule.builder());

        assertEquals(120_000, threadPool().getIdleTimeout());
    }

    private static JettyContainer start(JudoJettyModule.JudoJettyModuleBuilder module) throws Exception {
        final int port;
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        return Guice.createInjector(module.jettyServerPort(port).build()).getInstance(JettyContainer.class);
    }

    private QueuedThreadPool threadPool() {
        return (QueuedThreadPool) container.getServletContextHandler().getServer().getThreadPool();
    }
}
