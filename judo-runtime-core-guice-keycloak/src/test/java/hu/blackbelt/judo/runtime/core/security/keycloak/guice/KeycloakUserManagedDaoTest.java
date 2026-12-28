package hu.blackbelt.judo.runtime.core.security.keycloak.guice;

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
import com.google.inject.util.Modules;
import hu.blackbelt.judo.dao.api.DAO;
import hu.blackbelt.judo.runtime.core.dao.rdbms.RdbmsDAOImpl;
import hu.blackbelt.judo.runtime.core.guice.JudoDefaultModule;
import hu.blackbelt.judo.runtime.core.guice.JudoModelLoader;
import hu.blackbelt.judo.runtime.core.guice.dao.rdbms.hsqldb.JudoHsqldbModule;
import hu.blackbelt.judo.runtime.core.security.UserManagedWrappedDao;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;

/**
 * JNG-6504: with Keycloak the DAO passes the changes of users on, unless the user manager is disabled.
 */
class KeycloakUserManagedDaoTest {

    @Test
    void enabledByDefault() throws Exception {
        assertInstanceOf(UserManagedWrappedDao.class, dao(JudoKeycloakModule.builder().build()));
    }

    @Test
    void disabled() throws Exception {
        assertInstanceOf(RdbmsDAOImpl.class, dao(JudoKeycloakModule.builder().keycloakUserManagerEnabled(false).build()));
    }

    @Test
    void withoutKeycloak() throws Exception {
        assertInstanceOf(RdbmsDAOImpl.class, dao(Modules.EMPTY_MODULE));
    }

    private static DAO dao(final Module securityModule) throws Exception {
        return Guice.createInjector(
                JudoDefaultModule.builder().judoModelLoader(JudoModelLoader.empty()).build(),
                JudoHsqldbModule.builder().build(),
                securityModule).getInstance(DAO.class);
    }
}
