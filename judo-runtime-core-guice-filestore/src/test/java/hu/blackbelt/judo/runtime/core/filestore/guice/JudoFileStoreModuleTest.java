package hu.blackbelt.judo.runtime.core.filestore.guice;

/*-
 * #%L
 * JUDO Runtime Core :: Guice :: File store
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

import com.google.inject.AbstractModule;
import com.google.inject.ConfigurationException;
import com.google.inject.Guice;
import com.google.inject.Injector;
import hu.blackbelt.judo.runtime.core.filestore.guice.JudoFileStoreModule.JudoFileStoreModuleConfiguration;
import hu.blackbelt.judo.runtime.core.guice.dao.rdbms.hsqldb.HsqldbDataSourceProvider;
import hu.blackbelt.judo.runtime.core.jetty.guice.JettyContainer;
import hu.blackbelt.judo.runtime.core.jetty.guice.JudoJettyModule;
import hu.blackbelt.osgi.filestore.api.FileStoreService;
import hu.blackbelt.osgi.filestore.security.api.DownloadClaim;
import hu.blackbelt.osgi.filestore.security.api.Token;
import hu.blackbelt.osgi.filestore.security.api.TokenIssuer;
import hu.blackbelt.osgi.filestore.security.api.UploadClaim;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;

import javax.sql.DataSource;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.util.Base64;
import java.util.Locale;
import java.util.Random;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Uploads and downloads over HTTP. The test resources contain a broken {@code liquibase/changelog.xml}, which must not be used. */
class JudoFileStoreModuleTest {

    private static final String SECRET = Base64.getEncoder().encodeToString("s".repeat(128).getBytes(StandardCharsets.UTF_8));
    private static final String TOKEN = "X-Token";

    @TempDir
    private Path directory;

    private final HttpClient client = HttpClient.newHttpClient();
    private JettyContainer server;
    private int port;

    @AfterEach
    void stop() {
        if (server != null) {
            server.stop();
        }
    }

    @Test
    void filesystem() throws Exception {
        uploadsAndDownloadsAlsoAfterARestart(FileStoreType.FILESYSTEM, null);
    }

    @Test
    void hsqldb() throws Exception {
        final DataSource database = new HsqldbDataSourceProvider().get();
        uploadsAndDownloadsAlsoAfterARestart(FileStoreType.RDBMS, database);
        assertChangeSetOfKaraf(database);
    }

    /** In Turkish the capital letter of i is not I. */
    @Test
    void nameOfTheTableDoesNotDependOnTheLanguage() throws Exception {
        final Locale before = Locale.getDefault();
        Locale.setDefault(Locale.forLanguageTag("tr"));
        try {
            hsqldb();
        } finally {
            Locale.setDefault(before);
        }
    }

    @Test
    void postgresql() throws Exception {
        try (PostgreSQLContainer<?> container = new PostgreSQLContainer<>("postgres:latest")) {
            container.start();
            final PGSimpleDataSource database = new PGSimpleDataSource();
            database.setUrl(container.getJdbcUrl());
            database.setUser(container.getUsername());
            database.setPassword(container.getPassword());
            uploadsAndDownloadsAlsoAfterARestart(FileStoreType.RDBMS, database);
            assertChangeSetOfKaraf(database);
        }
    }

    private void uploadsAndDownloadsAlsoAfterARestart(final FileStoreType type, final DataSource database) throws Exception {
        final byte[] content = new byte[300_000];
        new Random(1).nextBytes(content);

        final Injector injector = start(configuration(type).build(), database);
        final HttpResponse<String> uploaded = upload(uploadToken(injector, null), "photo.png", "image/png", content);
        assertEquals(200, uploaded.statusCode(), uploaded.body());
        assertTrue(uploaded.body().contains("\"url\":\"northwindstore:"), uploaded.body());
        final String id = field(uploaded.body(), "id");
        final String token = field(uploaded.body(), "token");
        assertContent(content, download(token, ""));

        server.stop();
        final FileStoreService files = start(configuration(type).build(), database).getInstance(FileStoreService.class);

        final HttpResponse<byte[]> downloaded = download(token, "?id=" + id);
        assertContent(content, downloaded);
        assertEquals("image/png", downloaded.headers().firstValue("Content-Type").orElse(null));
        assertEquals("attachment; filename=\"photo.png\"", downloaded.headers().firstValue("Content-Disposition").orElse(null));
        try (InputStream stream = files.getAccessUrl(id).openStream()) {
            assertArrayEquals(content, stream.readAllBytes());
        }
    }

    private static void assertContent(final byte[] expected, final HttpResponse<byte[]> response) {
        assertEquals(200, response.statusCode(), () -> new String(response.body(), StandardCharsets.UTF_8));
        assertArrayEquals(expected, response.body());
    }

    /** With another name or path Karaf would try to create the table again in the same database. */
    private static void assertChangeSetOfKaraf(final DataSource database) throws Exception {
        try (Connection connection = database.getConnection();
             ResultSet result = connection.createStatement().executeQuery("SELECT ID, AUTHOR, FILENAME FROM DATABASECHANGELOG")) {
            assertTrue(result.next());
            assertEquals("rdbms-filesystem-table judo liquibase/changelog.xml", result.getString(1) + " " + result.getString(2) + " " + result.getString(3));
            assertFalse(result.next());
        }
        try (Connection connection = database.getConnection();
             ResultSet result = connection.createStatement().executeQuery("SELECT COUNT(*) FROM STORE_NORTHWIND")) {
            assertTrue(result.next());
            assertEquals(1, result.getInt(1));
        }
    }

    @Test
    void requestsWithoutAValidTokenAreRefused() throws Exception {
        final Injector injector = start(configuration(FileStoreType.FILESYSTEM).build(), null);
        final byte[] content = {1, 2, 3};
        final String token = field(upload(uploadToken(injector, null), "a.txt", "text/plain", content).body(), "token");

        for (String missing : new String[]{null, "", " "}) {
            final HttpResponse<String> refused = upload(missing, "a.txt", "text/plain", content);
            assertEquals(403, refused.statusCode(), "token '" + missing + "': " + refused.body());
            assertEquals(403, download(missing, "").statusCode());
        }
        assertEquals(403, download(token, "?id=another").statusCode());

        final Injector other = Guice.createInjector(new JudoFileStoreModule(JudoFileStoreModuleConfiguration.builder().name("northwind")
                .tokenSecret(Base64.getEncoder().encodeToString("x".repeat(128).getBytes(StandardCharsets.UTF_8))).build()));
        assertFalse(isSuccessful(upload(uploadToken(other, null), "a.txt", "text/plain", content).statusCode()));
        final String foreign = other.getInstance(TokenIssuer.class).createDownloadToken(Token.<DownloadClaim>builder().jwtClaim(DownloadClaim.FILE_ID, "1").build());
        assertEquals(403, download(foreign, "").statusCode());
    }

    @Test
    void limitsOfTheServerAndOfTheTokenAreEnforced() throws Exception {
        final Injector injector = start(configuration(FileStoreType.FILESYSTEM).uploadMaxSize(2000).build(), null);

        assertEquals(400, upload(uploadToken(injector, null), "a.bin", "application/octet-stream", new byte[5000]).statusCode());
        final HttpResponse<String> tooLargeForTheAttribute = upload(uploadToken(injector, 10L), "a.bin", "application/octet-stream", new byte[500]);
        assertTrue(tooLargeForTheAttribute.body().contains("error"), tooLargeForTheAttribute.body());
        assertFalse(tooLargeForTheAttribute.body().contains("token"), tooLargeForTheAttribute.body());
    }

    /** As on Karaf: the operations that create upload tokens work, but nothing receives the files. */
    @Test
    void withoutATypeThereAreOnlyTokens() throws Exception {
        final Injector injector = start(configuration(null).build(), null);

        assertFalse(uploadToken(injector, null).isEmpty());
        assertThrows(ConfigurationException.class, () -> injector.getInstance(FileStoreService.class));
        assertFalse(isSuccessful(upload(uploadToken(injector, null), "a.txt", "text/plain", new byte[1]).statusCode()));
        assertEquals(404, download(null, "").statusCode());
    }

    private JudoFileStoreModuleConfiguration.JudoFileStoreModuleConfigurationBuilder configuration(final FileStoreType type) {
        return JudoFileStoreModuleConfiguration.builder().name("northwind").type(type).directory(directory.toString()).tokenSecret(SECRET);
    }

    private Injector start(final JudoFileStoreModuleConfiguration configuration, final DataSource database) throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        final Injector injector = Guice.createInjector(JudoJettyModule.builder().jettyServerPort(port).autoStart(false).build(), new JudoFileStoreModule(configuration), new AbstractModule() {
            @Override
            protected void configure() {
                if (database != null) {
                    bind(DataSource.class).toInstance(database);
                }
            }
        });
        server = injector.getInstance(JettyContainer.class);
        server.start();
        return injector;
    }

    private static String uploadToken(final Injector injector, final Long maxFileSize) {
        return injector.getInstance(TokenIssuer.class).createUploadToken(Token.<UploadClaim>builder().jwtClaim(UploadClaim.MAX_FILE_SIZE, maxFileSize)
                .jwtClaim(UploadClaim.CONTEXT, "{\"attribute\":\"northwind.Product#picture\"}").build());
    }

    private HttpResponse<String> upload(final String token, final String name, final String type, final byte[] content) throws Exception {
        final ByteArrayOutputStream body = new ByteArrayOutputStream();
        body.write(("--limit\r\nContent-Disposition: form-data; name=\"file\"; filename=\"" + name + "\"\r\nContent-Type: " + type + "\r\n\r\n").getBytes(StandardCharsets.UTF_8));
        body.write(content);
        body.write("\r\n--limit--\r\n".getBytes(StandardCharsets.UTF_8));
        final HttpRequest.Builder request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/northwind/upload"))
                .header("Content-Type", "multipart/form-data; boundary=limit").POST(HttpRequest.BodyPublishers.ofByteArray(body.toByteArray()));
        return client.send((token != null ? request.header(TOKEN, token) : request).build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<byte[]> download(final String token, final String query) throws Exception {
        final HttpRequest.Builder request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/northwind/download" + query));
        return client.send((token != null ? request.header(TOKEN, token) : request).build(), HttpResponse.BodyHandlers.ofByteArray());
    }

    private static boolean isSuccessful(final int status) {
        return status >= 200 && status < 300;
    }

    private static String field(final String json, final String name) {
        final Matcher matcher = Pattern.compile("\"" + name + "\":\"([^\"]+)\"").matcher(json);
        assertTrue(matcher.find(), json);
        return matcher.group(1);
    }
}
