package hu.blackbelt.judo.runtime.core.dao.rdbms.postgresql;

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
import hu.blackbelt.judo.runtime.core.dao.rdbms.RdbmsInit;
import hu.blackbelt.judo.runtime.core.dao.rdbms.liquibase.SimpleLiquibaseExecutor;
import lombok.Builder;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

@Slf4j
public class PostgresqlRdbmsInit implements RdbmsInit {
    private static final String MIN_MAX_CHECKSUM = "8:242dbadeb99f43d95208e9dd1c3ac5a3";
    private static final String EARLIER_MIN_MAX_CHECKSUM = "8:0dec8f2a27da602d9df7b4b96dfcc0f8";

    private final SimpleLiquibaseExecutor liquibaseExecutor;

    private final LiquibaseModel liquibaseModel;

    @Builder
    public PostgresqlRdbmsInit(@NonNull SimpleLiquibaseExecutor liquibaseExecutor, @NonNull LiquibaseModel liquibaseModel) {
        this.liquibaseExecutor = liquibaseExecutor;
        this.liquibaseModel = liquibaseModel;
    }

    public void execute(DataSource dataSource) {
        correctEarlierChecksum(dataSource);
        liquibaseExecutor.executeInitiLiquibase(PostgresqlRdbmsInit.class.getClassLoader(), "liquibase/postgresql-init-changelog.xml", dataSource);
        liquibaseExecutor.createDatabase(dataSource, liquibaseModel);
    }

    /**
     * Until JNG-6487 this module had its own version of {@code create-min-max.sql}. Databases created with it store
     * another checksum, although the functions are the same. Liquibase would refuse to start on them.
     */
    private static void correctEarlierChecksum(DataSource dataSource) {
        try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
            try (ResultSet table = statement.executeQuery("select to_regclass('databasechangelog') is not null")) {
                if (!table.next() || !table.getBoolean(1)) {
                    return;
                }
            }
            int corrected = statement.executeUpdate("update databasechangelog set md5sum = '" + MIN_MAX_CHECKSUM + "'"
                    + " where filename = 'liquibase/create-min-max.sql' and md5sum = '" + EARLIER_MIN_MAX_CHECKSUM + "'");
            if (!connection.getAutoCommit()) {
                connection.commit();
            }
            if (corrected > 0) {
                log.info("Checksum of liquibase/create-min-max.sql corrected");
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Could not check the changelog of the database", e);
        }
    }
}
