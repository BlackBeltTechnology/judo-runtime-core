package hu.blackbelt.judo.runtime.core.guice.dao.rdbms;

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
import hu.blackbelt.judo.meta.liquibase.runtime.LiquibaseModelStreamProvider;
import hu.blackbelt.judo.meta.rdbms.runtime.CheckRdbmsModelCompatibility;
import hu.blackbelt.judo.meta.rdbms.runtime.RdbmsModel;
import hu.blackbelt.judo.meta.rdbms.runtime.RdbmsModelStreamProvider;
import hu.blackbelt.judo.meta.rdbmsDataTypes.support.RdbmsDataTypesModelResourceSupport;
import hu.blackbelt.judo.meta.rdbmsNameMapping.support.RdbmsNameMappingModelResourceSupport;
import hu.blackbelt.judo.meta.rdbmsRules.support.RdbmsTableMappingRulesModelResourceSupport;
import hu.blackbelt.judo.rdbms.schema.modelstore.ModelStoreRepository;
import hu.blackbelt.judo.rdbms.schema.modelstore.ModelVersion;
import hu.blackbelt.judo.rdbms.schema.modelstore.VersionFactory;
import hu.blackbelt.judo.runtime.core.dao.rdbms.Dialect;
import hu.blackbelt.judo.runtime.core.dao.rdbms.liquibase.SimpleLiquibaseExecutor;
import liquibase.Liquibase;
import liquibase.database.Database;
import liquibase.database.DatabaseFactory;
import liquibase.database.jvm.JdbcConnection;
import liquibase.exception.LiquibaseException;
import liquibase.resource.ClassLoaderResourceAccessor;
import lombok.NonNull;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.osgi.framework.Version;

import javax.sql.DataSource;
import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Optional;

/**
 * Creates the schema of the application only once and stores its model in {@code JUDO_MODEL_VERSIONS}. Later starts compare
 * the stored model with the model of the application and fail if they differ. Same table and same rules as on Karaf
 * ({@code LiquibaseModelDataSourcePrehook}) and in {@code judo-rdbms-schema-cli}, which migrates the schema.
 */
@Slf4j
@RequiredArgsConstructor
public class VersionedLiquibaseExecutor extends SimpleLiquibaseExecutor {

    private static final String VERSION_TABLE = "JUDO_MODEL_VERSIONS";
    private static final String RDBMS = "rdbms";
    private static final String LIQUIBASE = "liquibase";
    private static final String UNKNOWN_VERSION = "0.0.0";

    @NonNull
    private final RdbmsModel rdbmsModel;

    @NonNull
    private final Dialect dialect;

    @Override
    public void createDatabase(final DataSource dataSource, final LiquibaseModel liquibaseModel) {
        final Optional<String> version = applicationVersion();
        if (version.isEmpty() || !liquibaseModel.isValid()) {
            super.createDatabase(dataSource, liquibaseModel);
            return;
        }

        final Version versionToStore = versionToStore(version.get());
        createVersionTable(dataSource);
        final ModelStoreRepository versions = new ModelStoreRepository(dataSource, VERSION_TABLE);
        final Optional<ModelVersion> stored = versions.getLatestModelVersion(liquibaseModel.getName());
        if (stored.isPresent()) {
            // after a migration the changelog in the database is not the one of the model: it must not run again
            checkIdentical(stored.get(), version.get());
        } else {
            super.createDatabase(dataSource, liquibaseModel);
            versions.addVersion(ModelVersion.buildVersion()
                    .modelName(liquibaseModel.getName())
                    .version(versionToStore)
                    .addEntry(ModelVersion.ModelEntry.buildEntry().modelType(RDBMS)
                            .data(RdbmsModelStreamProvider.getStreamsFromRdbmsModel(rdbmsModel)).build())
                    .addEntry(ModelVersion.ModelEntry.buildEntry().modelType(LIQUIBASE)
                            .data(LiquibaseModelStreamProvider.getStreamFromLiquibaseModel(liquibaseModel)).build())
                    .build());
            log.info("Changelog of {} {} executed, version stored", liquibaseModel.getName(), version.get());
        }
    }

    /** Empty if there is no database model, for example with {@code JudoModelLoader.empty()}. */
    private Optional<String> applicationVersion() {
        return rdbmsModel.getResource().getContents().stream()
                .filter(hu.blackbelt.judo.meta.rdbms.RdbmsModel.class::isInstance)
                .map(model -> ((hu.blackbelt.judo.meta.rdbms.RdbmsModel) model).getVersion())
                .map(version -> version != null ? version : rdbmsModel.getVersion())
                .findFirst();
    }

    /** A model that was built without a version still has the placeholder, for example every JSL model. The check compares the content only. */
    private static Version versionToStore(final String version) {
        try {
            return VersionFactory.createVersion(version);
        } catch (IllegalArgumentException e) {
            log.warn("The model has no usable version ({}), {} is stored", version, UNKNOWN_VERSION);
            return VersionFactory.createVersion(UNKNOWN_VERSION);
        }
    }

    private void createVersionTable(final DataSource dataSource) {
        try (Connection connection = dataSource.getConnection()) {
            final Database database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(connection));
            @SuppressWarnings("resource")
            final Liquibase liquibase = new Liquibase("liquibase/" + dialect.getName() + "-model-store-changelog.xml",
                    new ClassLoaderResourceAccessor(ModelStoreRepository.class.getClassLoader()), database);
            liquibase.setChangeLogParameter("table-name", VERSION_TABLE);
            liquibase.update((String) null);
        } catch (SQLException | LiquibaseException e) {
            throw new IllegalStateException("Could not create the table " + VERSION_TABLE, e);
        }
    }

    private void checkIdentical(final ModelVersion stored, final String version) {
        final StringBuilder report = new StringBuilder();
        final boolean identical;
        try {
            final RdbmsModel storedModel = RdbmsModel.buildRdbmsModel().build();
            RdbmsNameMappingModelResourceSupport.registerRdbmsNameMappingMetamodel(storedModel.getResourceSet());
            RdbmsDataTypesModelResourceSupport.registerRdbmsDataTypesMetamodel(storedModel.getResourceSet());
            RdbmsTableMappingRulesModelResourceSupport.registerRdbmsTableMappingRulesMetamodel(storedModel.getResourceSet());
            // not validated: it was valid when it was stored, rules of a later version must not prevent the start
            storedModel.loadResource(RdbmsModel.LoadArguments.rdbmsLoadArgumentsBuilder()
                    .validateModel(false)
                    .inputStream(stored.getEntryByModelType(RDBMS).getData()));
            identical = CheckRdbmsModelCompatibility.isRdbmsModelIdentical(storedModel, rdbmsModel, dialect.getName(), report, true);
        } catch (IOException | SQLException | RdbmsModel.RdbmsValidationException e) {
            throw new IllegalStateException("Could not compare the database schema with the model of the application", e);
        }
        if (!identical) {
            throw new IllegalStateException(String.format("The schema of the database (%s %s) does not fit the application (%s)."
                            + " It was not changed. Migrate the database first, for example with judo-rdbms-schema-cli.%n%s",
                    stored.getModelName(), stored.getVersion(), version, report));
        }
        log.info("Database schema of {} {} fits the application {}", stored.getModelName(), stored.getVersion(), version);
    }
}
