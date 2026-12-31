package hu.blackbelt.judo.runtime.core.guice;

/*-
 * #%L
 * JUDO Runtime Core :: Guice CXF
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

import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.multibindings.Multibinder;
import hu.blackbelt.judo.runtime.core.guice.dao.rdbms.hsqldb.JudoHsqldbModule;
import hu.blackbelt.judo.runtime.core.jaxrs.cxf.server.guice.JudoCxfModule;
import hu.blackbelt.judo.runtime.core.jaxrs.cxf.server.guice.providers.CxfJaxrsServerProvider;
import hu.blackbelt.judo.runtime.core.jetty.guice.JettyContainer;
import hu.blackbelt.judo.runtime.core.jetty.guice.JudoJettyModule;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import jakarta.ws.rs.ApplicationPath;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.core.Application;
import jakarta.ws.rs.core.Response;
import java.net.ConnectException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.LocalDateTime;
import java.util.Set;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * JNG-6487: the JAX-RS providers of {@link JudoCxfModule} are configured and registered, checked over HTTP.
 */
class JudoCxfModuleProvidersTest {

    private static final String ORIGIN = "http://frontend.example";

    private Injector injector;
    private String uri;

    public static class Value {
        public String text = "a";
        public String missing = null;
        public LocalDateTime timestamp = LocalDateTime.of(2026, 1, 2, 3, 4, 5);
    }

    @Path("/")
    public static class Resource {
        @GET
        @Path("value")
        @Produces("application/json")
        public Value value() {
            return new Value();
        }

        @GET
        @Path("fail")
        @Produces("application/json")
        public Value fail() {
            throw new IllegalStateException("internal detail");
        }

        @GET
        @Path("conflict")
        @Produces("application/json")
        public Value conflict() {
            throw new WebApplicationException(Response.status(409).entity("own answer").build());
        }
    }

    @ApplicationPath("test")
    public static class TestApplication extends Application {
        @Override
        public Set<Object> getSingletons() {
            return Set.of(new Resource());
        }
    }

    private void start(final JudoCxfModule cxfModule) throws Exception {
        start(cxfModule, true);
    }

    private void start(final JudoCxfModule cxfModule, final boolean autoStart) throws Exception {
        final int port;
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        injector = Guice.createInjector(
                JudoDefaultModule.builder().judoModelLoader(JudoModelLoader.empty()).build(),
                JudoHsqldbModule.builder().build(),
                JudoJettyModule.builder().jettyServerPort(port).autoStart(autoStart).build(),
                cxfModule,
                new AbstractModule() {
                    @Override
                    protected void configure() {
                        Multibinder.newSetBinder(binder(), Application.class).addBinding().toInstance(new TestApplication());
                    }
                });
        uri = "http://localhost:" + port + "/api/test/";
    }

    @AfterEach
    void stop() {
        if (injector != null) {
            injector.getInstance(CxfJaxrsServerProvider.ServerHolder.class).getServers().values().forEach(s -> s.destroy());
            injector.getInstance(JettyContainer.class).stop();
        }
    }

    private HttpResponse<String> call(final String method, final String path, final String... headers) throws Exception {
        final HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(uri + path))
                .method(method, HttpRequest.BodyPublishers.noBody());
        if (headers.length > 0) {
            request.headers(headers);
        }
        return HttpClient.newHttpClient().send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private static String header(final HttpResponse<String> response, final String name) {
        return response.headers().firstValue(name).orElse(null);
    }

    @Test
    void applicationsAnswerWhenThePortIsOpenedLast() throws Exception {
        start(JudoCxfModule.builder().build(), false);
        assertThrows(ConnectException.class, () -> call("GET", "value"));

        injector.getInstance(JettyContainer.class).start();

        assertThat(call("GET", "value").statusCode(), equalTo(200));
    }

    @Test
    void jsonUsesTheJudoObjectMapper() throws Exception {
        start(JudoCxfModule.builder().build());
        final String body = call("GET", "value").body();
        assertThat("null values are left out", body, not(containsString("missing")));
        assertThat(body, containsString("\"timestamp\":\"2026-01-02T03:04:05"));
    }

    @Test
    void runtimeExceptionIsMappedWithoutInternalDetailsByDefault() throws Exception {
        start(JudoCxfModule.builder().build());
        final HttpResponse<String> response = call("GET", "fail");
        assertThat(response.statusCode(), equalTo(500));
        assertThat(response.body(), containsString("INTERNAL_SERVER_ERROR"));
        assertThat(response.body(), not(containsString("internal detail")));
    }

    @Test
    void runtimeExceptionDetailsAreReturnedWhenEnabled() throws Exception {
        start(JudoCxfModule.builder().cxfReturnRuntimeExceptions(true).build());
        assertThat(call("GET", "fail").body(), containsString("internal detail"));
    }

    @Test
    void httpErrorOfTheApplicationIsKept() throws Exception {
        start(JudoCxfModule.builder().build());

        final HttpResponse<String> response = call("GET", "conflict");

        assertThat(response.statusCode(), equalTo(409));
        assertThat(response.body(), equalTo("own answer"));
        assertThat(call("GET", "unknown").statusCode(), equalTo(404));
    }

    @Test
    void corsDefaultsAllowEveryOriginWithCredentials() throws Exception {
        start(JudoCxfModule.builder().build());
        final HttpResponse<String> response = call("GET", "value", "Origin", ORIGIN);
        assertThat(header(response, "Access-Control-Allow-Origin"), equalTo(ORIGIN));
        assertThat(header(response, "Access-Control-Allow-Credentials"), equalTo("true"));
        assertThat(header(response, "Access-Control-Expose-Headers"), containsString("X-Judo-Count"));
    }

    @Test
    void corsDefaultsAllowTheHeadersOfTheJudoFrontend() throws Exception {
        start(JudoCxfModule.builder().build());
        final String headers = "authorization,content-type,x-judo-signedidentifier,x-judo-countrecords,x-judo-mask,"
                + "x-judo-requestparameters,x-judo-markselectedrangeitems";
        final HttpResponse<String> response = call("OPTIONS", "value", "Origin", ORIGIN,
                "Access-Control-Request-Method", "GET", "Access-Control-Request-Headers", headers);
        assertThat(header(response, "Access-Control-Allow-Origin"), equalTo(ORIGIN));
    }

    @Test
    void corsAllowsOnlyTheConfiguredOrigins() throws Exception {
        start(JudoCxfModule.builder().corsAllowOrigin(ORIGIN + ", http://other.example").build());
        assertThat(header(call("GET", "value", "Origin", ORIGIN), "Access-Control-Allow-Origin"), equalTo(ORIGIN));
        assertThat(header(call("GET", "value", "Origin", "http://evil.example"), "Access-Control-Allow-Origin"), equalTo(null));
    }
}
