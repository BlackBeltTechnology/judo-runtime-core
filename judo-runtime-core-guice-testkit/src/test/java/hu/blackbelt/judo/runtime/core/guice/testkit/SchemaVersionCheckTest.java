package hu.blackbelt.judo.runtime.core.guice.testkit;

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
import com.google.inject.Module;
import com.google.inject.CreationException;
import hu.blackbelt.judo.dispatcher.api.Sequence;
import hu.blackbelt.judo.meta.liquibase.databaseChangeLog;
import hu.blackbelt.judo.meta.rdbms.RdbmsIdentifierField;
import hu.blackbelt.judo.meta.rdbms.RdbmsModel;
import hu.blackbelt.judo.meta.rdbms.RdbmsTable;
import hu.blackbelt.judo.meta.rdbms.runtime.RdbmsModelStreamProvider;
import hu.blackbelt.judo.rdbms.schema.modelstore.ModelStoreRepository;
import hu.blackbelt.judo.rdbms.schema.modelstore.ModelVersion;
import hu.blackbelt.judo.rdbms.schema.modelstore.VersionFactory;
import hu.blackbelt.judo.runtime.core.dao.rdbms.RdbmsInit;
import hu.blackbelt.judo.runtime.core.dao.rdbms.RdbmsParameterMapper;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.mappers.MapperFactory;
import hu.blackbelt.judo.runtime.core.guice.JudoDefaultModule;
import hu.blackbelt.judo.runtime.core.guice.JudoModelLoader;
import hu.blackbelt.judo.runtime.core.guice.dao.rdbms.hsqldb.JudoHsqldbModule;
import hu.blackbelt.judo.runtime.core.guice.dao.rdbms.postgresql.JudoPostgresqlModule;
import org.eclipse.emf.ecore.xmi.XMIResource;
import org.hsqldb.jdbc.JDBCPool;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.containers.PostgreSQLContainer;

import javax.sql.DataSource;
import java.util.UUID;

import static hu.blackbelt.judo.meta.liquibase.util.builder.LiquibaseBuilders.newChangeSetBuilder;
import static hu.blackbelt.judo.meta.liquibase.util.builder.LiquibaseBuilders.newColumnBuilder;
import static hu.blackbelt.judo.meta.liquibase.util.builder.LiquibaseBuilders.newCreateTableBuilder;
import static hu.blackbelt.judo.meta.rdbms.util.builder.RdbmsBuilders.newRdbmsIdentifierFieldBuilder;
import static hu.blackbelt.judo.meta.rdbms.util.builder.RdbmsBuilders.newRdbmsModelBuilder;
import static hu.blackbelt.judo.meta.rdbms.util.builder.RdbmsBuilders.newRdbmsTableBuilder;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;

/**
 * Starts applications of different versions on the same database, with the default {@code RdbmsInit} of the modules.
 */
class SchemaVersionCheckTest {

    abstract static class Rules {

        DataSource dataSource;

        @BeforeEach
        void emptyDatabase() {
            dataSource = newDatabase();
        }

        abstract DataSource newDatabase();

        abstract Module databaseModule();

        @Test
        void emptyDatabaseGetsTheSchemaAndTheVersion() {
            start("1.0.0", "CUSTOMER");

            assertThat(exists("CUSTOMER"), equalTo(true));
            assertThat(storedVersion(), equalTo("1.0.0"));
        }

        @Test
        void modelWithoutUsableVersionIsCheckedToo() {
            final String version = "$MODEL_VERSION_PLACEHOLDER$"; // every JSL model has it
            start(version, "CUSTOMER");
            assertThat(storedVersion(), equalTo("0.0.0"));

            start(version, "CUSTOMER");

            assertThrows(CreationException.class, () -> start(version, "CUSTOMER", "INVOICE"));
            assertThat(exists("INVOICE"), equalTo(false));
        }

        @Test
        void sameModelStartsAgain() {
            start("1.0.0", "CUSTOMER");
            start("1.0.1", "CUSTOMER");

            assertThat("the version of the last schema change", storedVersion(), equalTo("1.0.0"));
        }

        @Test
        void otherModelDoesNotStartAndLeavesTheSchemaUnchanged() {
            start("1.0.0", "CUSTOMER");

            final CreationException e = assertThrows(CreationException.class, () -> start("1.1.0", "CUSTOMER", "INVOICE"));

            assertThat(e.getMessage(), containsString("Create table operation: INVOICE"));
            assertThat(exists("INVOICE"), equalTo(false));
            assertThat(storedVersion(), equalTo("1.0.0"));
        }

        /** The migration changes the schema with its own changelog, so the changelog of the model must not run after it. */
        @Test
        void startsAfterAMigration() {
            start("1.0.0", "CUSTOMER");
            new JdbcTemplate(dataSource).execute("create table INVOICE (id varchar(36))");
            store(application("1.1.0", "CUSTOMER", "INVOICE").getRdbmsModel(), "1.1.0");

            start("1.1.0", "CUSTOMER", "INVOICE");

            assertThat(storedVersion(), equalTo("1.1.0"));
        }

        @Test
        void databaseWithoutVersionGetsTheVersion() {
            start("1.0.0", "CUSTOMER");
            jdbc().update("delete from JUDO_MODEL_VERSIONS");

            start("1.0.1", "CUSTOMER");

            assertThat(storedVersion(), equalTo("1.0.1"));
        }

        @Test
        void withoutTheCheckTheSchemaIsChanged() {
            start("1.0.0", "CUSTOMER");

            start(true, "1.1.0", "CUSTOMER", "INVOICE");

            assertThat(exists("INVOICE"), equalTo(true));
        }

        void start(final String version, final String... tables) {
            start(false, version, tables);
        }

        void start(final boolean ignoreVersionCheck, final String version, final String... tables) {
            Guice.createInjector(databaseModule(), JudoDefaultModule.builder()
                    .judoModelLoader(application(version, tables))
                    .rdbmsIgnoreVersionCheck(ignoreVersionCheck)
                    .build()).getInstance(RdbmsInit.class);
        }

        boolean exists(final String table) {
            return jdbc().queryForObject("select count(*) from information_schema.tables where upper(table_name) = ?", Integer.class, table) > 0;
        }

        JdbcTemplate jdbc() {
            return new JdbcTemplate(dataSource);
        }

        String storedVersion() {
            return new ModelStoreRepository(dataSource, "JUDO_MODEL_VERSIONS").getLatestVersion(MODEL).orElseThrow().toString();
        }

        private void store(final hu.blackbelt.judo.meta.rdbms.runtime.RdbmsModel model, final String version) {
            new ModelStoreRepository(dataSource, "JUDO_MODEL_VERSIONS").addVersion(ModelVersion.buildVersion()
                    .modelName(MODEL)
                    .version(VersionFactory.createVersion(version))
                    .addEntry(ModelVersion.ModelEntry.buildEntry()
                            .modelType("rdbms")
                            .data(RdbmsModelStreamProvider.getStreamsFromRdbmsModel(model))
                            .build())
                    .build());
        }
    }

    @Nested
    class Hsqldb extends Rules {
        @Override
        DataSource newDatabase() {
            final JDBCPool pool = new JDBCPool();
            pool.setURL("jdbc:hsqldb:mem:" + UUID.randomUUID());
            return pool;
        }

        @Override
        Module databaseModule() {
            return JudoHsqldbModule.builder().dataSource(dataSource)
                    .mapperFactory(mock(MapperFactory.class)).rdbmsParameterMapper(mock(RdbmsParameterMapper.class)).sequence(mock(Sequence.class))
                    .build();
        }
    }

    @Nested
    class Postgresql extends Rules {
        @Override
        DataSource newDatabase() {
            final String name = "db" + UUID.randomUUID().toString().replace("-", "");
            new JdbcTemplate(postgresql(POSTGRESQL.getDatabaseName())).execute("create database " + name);
            return postgresql(name);
        }

        private DataSource postgresql(final String databaseName) {
            if (!POSTGRESQL.isRunning()) {
                POSTGRESQL.start();
            }
            final PGSimpleDataSource source = new PGSimpleDataSource();
            source.setServerNames(new String[]{POSTGRESQL.getHost()});
            source.setPortNumbers(new int[]{POSTGRESQL.getFirstMappedPort()});
            source.setDatabaseName(databaseName);
            source.setUser(POSTGRESQL.getUsername());
            source.setPassword(POSTGRESQL.getPassword());
            return source;
        }

        @Override
        Module databaseModule() {
            return JudoPostgresqlModule.builder().dataSource(dataSource)
                    .mapperFactory(mock(MapperFactory.class)).rdbmsParameterMapper(mock(RdbmsParameterMapper.class)).sequence(mock(Sequence.class))
                    .build();
        }
    }

    private static final String MODEL = "judo";

    private static final PostgreSQLContainer<?> POSTGRESQL = new PostgreSQLContainer<>("postgres:16-alpine");

    @AfterAll
    static void stopPostgresql() {
        POSTGRESQL.stop();
    }

    /** The models of an application with the given tables. */
    private static JudoModelLoader application(final String version, final String... tables) {
        final JudoModelLoader models;
        try {
            models = JudoModelLoader.empty();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
        final XMIResource resource = (XMIResource) models.getRdbmsModel().getResource();
        final RdbmsModel content = newRdbmsModelBuilder().withName(MODEL).withVersion(version).build();
        resource.getContents().add(content);
        final databaseChangeLog changeLog = (databaseChangeLog) models.getLiquibaseModel().getResource().getContents().get(0);
        for (String name : tables) {
            final RdbmsIdentifierField id = newRdbmsIdentifierFieldBuilder().withName("id").withSqlName("id").withUuid(name + ".id")
                    .withRdbmsTypeName("VARCHAR").withSize(36).withMandatory(true).build();
            final RdbmsTable table = newRdbmsTableBuilder().withName(name).withSqlName(name).withUuid(name).withFullName(name)
                    .withFields(id).withPrimaryKey(id).build();
            content.getRdbmsTables().add(table);
            resource.setID(table, name);
            resource.setID(id, name + ".id");
            changeLog.getChangeSet().add(newChangeSetBuilder().withId("create-table-" + name).withAuthor("test")
                    .withCreateTable(newCreateTableBuilder().withTableName(name)
                            .withColumn(newColumnBuilder().withName("id").withType("VARCHAR(36)").build())
                            .build())
                    .build());
        }
        return models;
    }
}
