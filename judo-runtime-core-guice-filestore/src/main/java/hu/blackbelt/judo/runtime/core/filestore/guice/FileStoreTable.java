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

import hu.blackbelt.osgi.filestore.rdbms.RdbmsFileStoreService;
import liquibase.Contexts;
import liquibase.LabelExpression;
import liquibase.Liquibase;
import liquibase.database.Database;
import liquibase.database.DatabaseFactory;
import liquibase.database.jvm.JdbcConnection;
import liquibase.exception.LiquibaseException;
import liquibase.resource.ClassLoaderResourceAccessor;

import javax.sql.DataSource;
import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Locale;

/**
 * Creates the table of the files with the change log of {@code filestore-rdbms}. Name of the change log and parameters
 * are those of Karaf: Liquibase finds the same change set, so both can use one database.
 */
final class FileStoreTable {

    private static final String CHANGE_LOG = "liquibase/changelog.xml";

    private FileStoreTable() {
    }

    static void createIfMissing(final DataSource dataSource, final String table) {
        // only from the jar of the file store: other jars can contain a change log of the same name
        final URL jar = RdbmsFileStoreService.class.getProtectionDomain().getCodeSource().getLocation();
        try (URLClassLoader loader = new URLClassLoader(new URL[]{jar}, null); Connection connection = dataSource.getConnection()) {
            final Database database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(connection));
            final Liquibase liquibase = new Liquibase(CHANGE_LOG, new ClassLoaderResourceAccessor(loader), database);
            liquibase.setChangeLogParameter("table-name", table.toUpperCase(Locale.ROOT));
            liquibase.update(new Contexts(), new LabelExpression());
        } catch (IOException | SQLException | LiquibaseException e) {
            throw new IllegalStateException("Could not create the table of the file store " + table, e);
        }
    }
}
