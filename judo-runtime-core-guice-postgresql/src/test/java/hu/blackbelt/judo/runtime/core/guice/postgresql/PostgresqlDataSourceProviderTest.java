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

import com.google.inject.Guice;
import com.google.inject.ProvisionException;
import com.zaxxer.hikari.HikariDataSource;
import hu.blackbelt.judo.dispatcher.api.Sequence;
import hu.blackbelt.judo.runtime.core.dao.rdbms.RdbmsInit;
import hu.blackbelt.judo.runtime.core.dao.rdbms.RdbmsParameterMapper;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.mappers.MapperFactory;
import hu.blackbelt.judo.runtime.core.guice.dao.rdbms.postgresql.JudoPostgresqlModule;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;

/**
 * Needs no database: the pool opens its first connection on demand.
 */
class PostgresqlDataSourceProviderTest {

    @Test
    void poolSizeIsUsed() {
        assertThat(pool(JudoPostgresqlModule.builder()).getMaximumPoolSize(), equalTo(10));
        assertThat(pool(JudoPostgresqlModule.builder().poolSize(25)).getMaximumPoolSize(), equalTo(25));
    }

    @Test
    void poolSettingsAreUsed() {
        final HikariDataSource pool = pool(JudoPostgresqlModule.builder().poolSize(25).poolSettings(Map.of(
                "connectionTimeout", "5000",
                "minimumIdle", "2",
                "poolName", "orders",
                "leakDetectionThreshold", "60000")));

        assertThat(pool.getMaximumPoolSize(), equalTo(25));
        assertThat(pool.getConnectionTimeout(), equalTo(5000L));
        assertThat(pool.getMinimumIdle(), equalTo(2));
        assertThat(pool.getPoolName(), equalTo("orders"));
        assertThat(pool.getLeakDetectionThreshold(), equalTo(60000L));
    }

    @Test
    void maximumPoolSizeInTheSettingsOverridesPoolSize() {
        assertThat(pool(JudoPostgresqlModule.builder().poolSettings(Map.of("maximumPoolSize", "3"))).getMaximumPoolSize(), equalTo(3));
    }

    @Test
    void unknownPoolSettingIsRejected() {
        final ProvisionException e = assertThrows(ProvisionException.class,
                () -> pool(JudoPostgresqlModule.builder().poolSettings(Map.of("maxPoolSize", "3"))));

        assertThat(e.getMessage(), containsString("maxPoolSize"));
    }

    private static HikariDataSource pool(final JudoPostgresqlModule.JudoPostgresqlModuleBuilder module) {
        final JudoPostgresqlModule onlyTheDataSource = module
                .mapperFactory(mock(MapperFactory.class))
                .rdbmsParameterMapper(mock(RdbmsParameterMapper.class))
                .sequence(mock(Sequence.class))
                .rdbmsInit(mock(RdbmsInit.class))
                .build();
        return (HikariDataSource) Guice.createInjector(onlyTheDataSource).getInstance(DataSource.class);
    }
}
