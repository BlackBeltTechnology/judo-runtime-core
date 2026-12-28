package hu.blackbelt.judo.runtime.core.guice.hsqldb;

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

import com.google.inject.CreationException;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.ProvisionException;
import hu.blackbelt.judo.runtime.core.guice.JudoDefaultModule;
import hu.blackbelt.judo.runtime.core.guice.JudoModelLoader;
import hu.blackbelt.judo.runtime.core.guice.dao.rdbms.hsqldb.JudoHsqldbModule;
import org.hsqldb.server.Server;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;
import java.io.File;
import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JNG-6505: the settings of the embedded HSQLDB server are used.
 */
class HsqldbServerSettingsTest {

    @TempDir
    File directory;

    private final List<Server> servers = new ArrayList<>();

    @AfterEach
    void stopServers() {
        servers.forEach(Server::shutdown);
    }

    @Test
    void settingsAreUsedAndTheDataIsThereAfterARestart() throws Exception {
        final int port = freePort();
        final Injector first = start(port, "shop");
        final Server server = first.getInstance(Server.class);
        assertEquals(port, server.getPort());
        assertEquals("shop", server.getDatabaseName(0, true));
        jdbc(first).execute("create table customer (name varchar(20))");
        jdbc(first).update("insert into customer values ('Alice')");
        server.shutdown();

        assertEquals("Alice", jdbc(start(port, "shop")).queryForObject("select name from customer", String.class));
        assertTrue(new File(directory, "shop.db.script").exists());
    }

    /** Otherwise the application would work with the database of the other one, which can have the same name. */
    @Test
    void occupiedPortStopsTheStart() throws Exception {
        final int port = freePort();
        start(port, "judo");

        final RuntimeException e = assertThrows(RuntimeException.class, () -> start(port, "judo"));

        assertTrue(e instanceof CreationException || e instanceof ProvisionException);
        assertTrue(e.getMessage().contains(String.valueOf(port)), e.getMessage());
    }

    private Injector start(final int port, final String name) throws Exception {
        final Injector injector = Guice.createInjector(
                JudoDefaultModule.builder().judoModelLoader(JudoModelLoader.empty()).build(),
                JudoHsqldbModule.builder().runServer(true).port(port).databaseName(name).databasePath(new File(directory, name + ".db")).build());
        servers.add(injector.getInstance(Server.class));
        return injector;
    }

    private static JdbcTemplate jdbc(final Injector injector) {
        return new JdbcTemplate(injector.getInstance(DataSource.class));
    }

    private static int freePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
