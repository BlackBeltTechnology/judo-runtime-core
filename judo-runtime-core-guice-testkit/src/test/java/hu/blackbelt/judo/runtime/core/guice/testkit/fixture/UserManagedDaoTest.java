package hu.blackbelt.judo.runtime.core.guice.testkit.fixture;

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

import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Module;
import com.google.inject.util.Modules;
import hu.blackbelt.judo.dao.api.DAO;
import hu.blackbelt.judo.dao.api.IdentifierProvider;
import hu.blackbelt.judo.dao.api.Payload;
import hu.blackbelt.judo.dispatcher.api.Context;
import hu.blackbelt.judo.meta.asm.runtime.AsmModel;
import hu.blackbelt.judo.meta.asm.runtime.AsmUtils;
import hu.blackbelt.judo.runtime.core.dao.rdbms.hsqldb.HsqldbDialect;
import hu.blackbelt.judo.runtime.core.guice.JudoDefaultModule;
import hu.blackbelt.judo.runtime.core.guice.JudoModelLoader;
import hu.blackbelt.judo.runtime.core.guice.dao.rdbms.hsqldb.JudoHsqldbModule;
import hu.blackbelt.judo.runtime.core.security.UserManager;
import org.eclipse.emf.ecore.EClass;
import org.eclipse.emf.ecore.EcoreFactory;
import org.hsqldb.jdbc.JDBCPool;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.io.File;
import java.io.Serializable;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JNG-6504: the DAO of the injector passes the changes of users on to the bound {@link UserManager}, as on Karaf.
 */
@SuppressWarnings({"unchecked", "rawtypes"})
class UserManagedDaoTest {

    private static final EClass ACTOR = EcoreFactory.eINSTANCE.createEClass();

    @TempDir
    File directory;

    private final UserManager<String> userManager = mock(UserManager.class);
    private Injector injector;
    private DAO dao;
    private EClass user;

    @Test
    void changesOfUsersReachTheUserManager() throws Exception {
        start(new AbstractModule() {
            @Override
            protected void configure() {
                bind(UserManager.class).toInstance(userManager);
            }
        });

        final Serializable id = create("alice");
        verify(userManager).createUser(ACTOR, Map.of("username", "alice"));

        final Payload loaded = dao.getByIdentifier(user, id).orElseThrow();
        dao.update(user, loaded, null);
        verify(userManager).updateUser(ACTOR, "alice", Map.of("username", "alice"));

        dao.delete(user, id);
        verify(userManager).deleteUser(ACTOR, "alice");
    }

    @Test
    void otherObjectsDoNotReachTheUserManager() throws Exception {
        start(new AbstractModule() {
            @Override
            protected void configure() {
                bind(UserManager.class).toInstance(userManager);
            }
        });
        when(userManager.getManagedActorOfPrincipal(user)).thenReturn(Optional.empty());

        dao.delete(user, create("speedy express"));

        verify(userManager, never()).createUser(any(), any());
        verify(userManager, never()).deleteUser(any(), any());
    }

    @Test
    void validationThatIsRolledBackDoesNotReachTheUserManager() throws Exception {
        start(new AbstractModule() {
            @Override
            protected void configure() {
                bind(UserManager.class).toInstance(userManager);
            }
        });
        final Context context = injector.getInstance(Context.class);
        context.put("ROLLBACK", true);
        try {
            create("alice");
        } finally {
            context.removeAll();
        }

        verify(userManager, never()).createUser(any(), any());
    }

    @Test
    void daoWorksWithoutUserManager() throws Exception {
        start(Modules.EMPTY_MODULE);

        final Serializable id = create("alice");

        assertEquals("alice", dao.getByIdentifier(user, id).orElseThrow().getAs(String.class, "companyName"));
        dao.delete(user, id);
        assertTrue(dao.getByIdentifier(user, id).isEmpty());
    }

    private void start(final Module userManagerModule) throws Exception {
        final NorthwindModelSet set = NorthwindModelSet.shared();
        set.writeDirectory(directory, false);
        final JDBCPool dataSource = new JDBCPool();
        dataSource.setURL("jdbc:hsqldb:mem:" + UUID.randomUUID());
        injector = Guice.createInjector(
                JudoHsqldbModule.builder().dataSource(dataSource).build(),
                JudoDefaultModule.builder().judoModelLoader(JudoModelLoader.loadFromDirectory(set.name, directory, new HsqldbDialect(), false))
                        .rdbmsIgnoreVersionCheck(true).build(),
                userManagerModule);
        dao = injector.getInstance(DAO.class);
        // any mapped transfer object can be the principal of an actor
        user = new AsmUtils(injector.getInstance(AsmModel.class).getResourceSet()).all(EClass.class)
                .filter(type -> type.getName().equals("ShipperInfo")).findAny().orElseThrow();
        when(userManager.getManagedActorOfPrincipal(user)).thenReturn(Optional.of(ACTOR));
        when(userManager.getPrincipalAttributeMapping(user)).thenReturn(Map.of("username", "companyName"));
        when(userManager.getUsername(eq(user), any())).thenAnswer(call -> Optional.ofNullable(((Map<String, Object>) call.getArgument(1)).get("companyName")));
    }

    private Serializable create(final String name) {
        final IdentifierProvider identifier = injector.getInstance(IdentifierProvider.class);
        final Payload created = new TransactionTemplate(injector.getInstance(PlatformTransactionManager.class))
                .execute(status -> dao.create(user, Payload.map("companyName", name), null));
        return (Serializable) created.get(identifier.getName());
    }
}
