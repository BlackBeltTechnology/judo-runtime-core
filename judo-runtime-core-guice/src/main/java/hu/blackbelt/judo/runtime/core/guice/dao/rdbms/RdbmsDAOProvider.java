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

import com.google.inject.Inject;
import com.google.inject.Provider;
import hu.blackbelt.judo.dao.api.DAO;
import hu.blackbelt.judo.dao.api.IdentifierProvider;
import hu.blackbelt.judo.dispatcher.api.Context;
import hu.blackbelt.judo.meta.asm.runtime.AsmModel;
import hu.blackbelt.judo.runtime.core.MetricsCollector;
import hu.blackbelt.judo.runtime.core.dao.core.collectors.InstanceCollector;
import hu.blackbelt.judo.runtime.core.dao.rdbms.RdbmsDAOImpl;
import hu.blackbelt.judo.runtime.core.dao.rdbms.RdbmsInit;
import hu.blackbelt.judo.runtime.core.dao.rdbms.executors.ModifyStatementExecutor;
import hu.blackbelt.judo.runtime.core.dao.rdbms.executors.SelectStatementExecutor;
import hu.blackbelt.judo.runtime.core.guice.JudoConfigurationQualifiers;
import hu.blackbelt.judo.runtime.core.query.QueryFactory;
import hu.blackbelt.judo.runtime.core.security.UserManagedWrappedDao;
import hu.blackbelt.judo.runtime.core.security.UserManager;

import javax.annotation.Nullable;
import javax.sql.DataSource;

@SuppressWarnings("rawtypes")
public class RdbmsDAOProvider implements Provider<DAO> {

    // Force execute liquibase database creation
    @SuppressWarnings("unused")
    @Inject
    private RdbmsInit init;

    @Inject
    private AsmModel asmModel;

    @Inject
    private DataSource dataSource;

    @Inject
    private IdentifierProvider identifierProvider;

    @Inject
    private Context context;

    @Inject
    private MetricsCollector metricsCollector;

    @Inject
    private InstanceCollector instanceCollector;

    @Inject
    private ModifyStatementExecutor modifyStatementExecutor;

    @Inject
    private SelectStatementExecutor selectStatementExecutor;

    @Inject
    private QueryFactory queryFactory;

    @Inject(optional = true)
    @JudoConfigurationQualifiers.RdbmsDaoOptimisticLockEnabled
    @Nullable
    private Boolean optimisticLockEnabled = true;

    /** Bound by the module of the identity provider, for example JudoKeycloakModule. */
    @Inject(optional = true)
    @Nullable
    private UserManager userManager;

    @Override
    @SuppressWarnings("unchecked")
    public DAO get() {
        RdbmsDAOImpl.RdbmsDAOImplBuilder builder =  RdbmsDAOImpl.builder()
                .dataSource(dataSource)
                .context(context)
                .asmModel(asmModel)
                .identifierProvider(identifierProvider)
                .instanceCollector(instanceCollector)
                .metricsCollector(metricsCollector)
                .optimisticLockEnabled(optimisticLockEnabled)
                .selectStatementExecutor(selectStatementExecutor)
                .modifyStatementExecutor(modifyStatementExecutor)
                .queryFactory(queryFactory)
                ;

        final DAO dao = builder.build();
        if (userManager == null) {
            return dao;
        }
        // changes of users go to the identity provider too, as on Karaf
        return UserManagedWrappedDao.builder()
                .delegatee(dao)
                .userManager(userManager)
                .context(context)
                .identifierProvider(identifierProvider)
                .build();
    }
}
