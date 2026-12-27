package hu.blackbelt.judo.runtime.core.guice.postgresql;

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

import hu.blackbelt.judo.meta.liquibase.runtime.LiquibaseModel;
import hu.blackbelt.judo.runtime.core.dao.rdbms.liquibase.SimpleLiquibaseExecutor;
import hu.blackbelt.judo.runtime.core.dao.rdbms.postgresql.PostgresqlRdbmsInit;
import hu.blackbelt.judo.runtime.core.guice.JudoModelLoader;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * JNG-6487: a PostgreSQL database can be used by the Karaf and by the Guice runtime. Both run
 * {@code liquibase/create-min-max.sql}, and Liquibase compares the checksum stored in the database.
 */
class PostgresqlRdbmsInitTest {

    /** Stored by the Karaf runtime (judo-services-persistence-postgresql) in every existing database. */
    private static final String KARAF_CHECKSUM = "8:242dbadeb99f43d95208e9dd1c3ac5a3";
    /** Stored by the versions of this module before JNG-6487. */
    private static final String EARLIER_CHECKSUM = "8:0dec8f2a27da602d9df7b4b96dfcc0f8";

    private static final String CHECKSUM = "select md5sum from databasechangelog where id = 'raw' and filename = 'liquibase/create-min-max.sql'";
    private static final String MIN = "select min(v)::text from (values ('00000000-0000-0000-0000-000000000002'::uuid), "
            + "('00000000-0000-0000-0000-000000000001'::uuid)) t(v)";

    private static PostgreSQLContainer<?> container;

    private final SimpleLiquibaseExecutor executor = new SimpleLiquibaseExecutor();
    private PGSimpleDataSource dataSource;
    private LiquibaseModel model;

    @BeforeAll
    @SuppressWarnings("resource")
    static void startDatabase() {
        container = new PostgreSQLContainer<>("postgres:16-alpine");
        container.start();
    }

    @AfterAll
    static void stopDatabase() {
        container.stop();
    }

    @BeforeEach
    void init() throws Exception {
        dataSource = new PGSimpleDataSource();
        dataSource.setUrl(container.getJdbcUrl());
        dataSource.setUser(container.getUsername());
        dataSource.setPassword(container.getPassword());
        execute("drop schema public cascade", "create schema public");
        model = JudoModelLoader.empty().getLiquibaseModel();
    }

    private void start() {
        PostgresqlRdbmsInit.builder().liquibaseExecutor(executor).liquibaseModel(model).build().execute(dataSource);
    }

    private void execute(final String... statements) throws SQLException {
        try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
            for (String sql : statements) {
                statement.execute(sql);
            }
        }
    }

    private String query(final String sql) throws SQLException {
        try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement();
             ResultSet result = statement.executeQuery(sql)) {
            result.next();
            return result.getString(1);
        }
    }

    @Test
    void newDatabaseCanBeUsedByKaraf() throws Exception {
        start();
        assertEquals(KARAF_CHECKSUM, query(CHECKSUM));
        assertEquals("00000000-0000-0000-0000-000000000001", query(MIN));
    }

    @Test
    void databaseOfKarafCanBeUsed() throws Exception {
        start();
        execute("delete from databasechangelog where id <> 'raw'");
        start();
        assertEquals(KARAF_CHECKSUM, query(CHECKSUM));
        assertEquals("the functions are kept: 00000000-0000-0000-0000-000000000001", "the functions are kept: " + query(MIN));
    }

    @Test
    void databaseOfAnEarlierVersionCanBeUsed() throws Exception {
        start();
        execute("delete from databasechangelog where id <> 'raw'",
                "update databasechangelog set md5sum = '" + EARLIER_CHECKSUM + "' where id = 'raw'");
        start();
        assertEquals(KARAF_CHECKSUM, query(CHECKSUM));
        assertEquals("00000000-0000-0000-0000-000000000001", query(MIN));
    }

    @Test
    void droppedDatabaseCanBeCreatedAgain() throws Exception {
        start();
        // Liquibase drops the tables, the functions stay
        executor.dropDatabase(dataSource, model);
        start();
        assertEquals("00000000-0000-0000-0000-000000000001", query(MIN));
    }
}
