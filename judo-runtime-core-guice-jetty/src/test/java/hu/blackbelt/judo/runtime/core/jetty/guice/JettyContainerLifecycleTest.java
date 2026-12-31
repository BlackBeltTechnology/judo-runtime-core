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
import org.eclipse.jetty.ee10.servlet.ServletHolder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.net.ConnectException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JettyContainerLifecycleTest {

    private final CountDownLatch requestArrived = new CountDownLatch(1);
    private final CountDownLatch interrupted = new CountDownLatch(1);

    private int port;
    private JettyContainer container;

    @BeforeEach
    void freePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
    }

    @AfterEach
    void stop() {
        container.stop();
    }

    @Test
    void startsWithTheInjectorByDefault() {
        container = create(JudoJettyModule.builder());

        assertTrue(container.isRunning());
    }

    @Test
    void withoutAutoStartThePortIsClosedUntilStart() throws Exception {
        container = create(JudoJettyModule.builder().autoStart(false));
        addServlet(0);

        assertFalse(container.isRunning());
        assertThrows(ConnectException.class, this::get);

        container.start();

        assertEquals("done", get().body());
    }

    @Test
    void stopWaitsForTheRunningRequest() throws Exception {
        container = create(JudoJettyModule.builder().autoStart(false).stopTimeout(20));
        addServlet(1_500);
        container.start();

        final CompletableFuture<HttpResponse<String>> running = getAsync();
        assertTrue(requestArrived.await(5, TimeUnit.SECONDS));
        assertFalse(running.isDone(), "the request is running when the server is stopped");
        container.stop();

        assertEquals("done", running.get(5, TimeUnit.SECONDS).body());
        assertEquals(1, interrupted.getCount(), "the request is not interrupted");
        assertThrows(ConnectException.class, this::get);
    }

    @Test
    void stopInterruptsARequestThatTakesLongerThanTheTimeout() throws Exception {
        container = create(JudoJettyModule.builder().autoStart(false).stopTimeout(1));
        addServlet(60_000);
        container.start();

        getAsync();
        assertTrue(requestArrived.await(5, TimeUnit.SECONDS));
        final long begin = System.nanoTime();
        container.stop();

        assertTrue(interrupted.await(5, TimeUnit.SECONDS));
        assertTrue(TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - begin) < 20, "does not wait for the end of the request");
    }

    private JettyContainer create(JudoJettyModule.JudoJettyModuleBuilder module) {
        return Guice.createInjector(module.jettyServerPort(port).build()).getInstance(JettyContainer.class);
    }

    private void addServlet(long millis) {
        container.getServletContextHandler().addServlet(new ServletHolder(new HttpServlet() {
            @Override
            protected void doGet(HttpServletRequest request, HttpServletResponse response) throws IOException {
                requestArrived.countDown();
                try {
                    Thread.sleep(millis);
                } catch (InterruptedException e) {
                    interrupted.countDown();
                    return;
                }
                response.getWriter().write("done");
            }
        }), "/*");
    }

    private HttpResponse<String> get() throws Exception {
        return HttpClient.newHttpClient().send(request(), HttpResponse.BodyHandlers.ofString());
    }

    private CompletableFuture<HttpResponse<String>> getAsync() {
        return HttpClient.newHttpClient().sendAsync(request(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpRequest request() {
        return HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/")).build();
    }
}
