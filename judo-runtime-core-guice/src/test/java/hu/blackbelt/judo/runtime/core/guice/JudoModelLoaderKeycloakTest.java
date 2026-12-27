package hu.blackbelt.judo.runtime.core.guice;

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
import hu.blackbelt.judo.meta.asm.runtime.AsmUtils;
import hu.blackbelt.judo.meta.keycloak.AttributeBinding;
import hu.blackbelt.judo.meta.keycloak.Realm;
import hu.blackbelt.judo.meta.keycloak.runtime.KeycloakModel;
import hu.blackbelt.judo.meta.keycloak.runtime.KeycloakUtils;
import hu.blackbelt.judo.runtime.core.dao.rdbms.hsqldb.HsqldbDialect;
import hu.blackbelt.judo.runtime.core.guice.dao.rdbms.TransformationTraceServiceProvider;
import hu.blackbelt.judo.tatami.core.TransformationTraceService;
import org.eclipse.emf.ecore.EAttribute;
import org.eclipse.emf.ecore.EClass;
import org.eclipse.emf.ecore.EObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.util.List;
import java.util.stream.Collectors;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/**
 * JNG-6487: a prebuilt model set is loaded with its Keycloak model, and the Keycloak trace is available to the login
 * interceptor through the {@link TransformationTraceService}.
 */
class JudoModelLoaderKeycloakTest {

    @TempDir
    File directory;

    private JudoModelLoader load(final boolean loadKeycloak) throws Exception {
        NorthwindModelSet.shared().writeDirectory(directory, false);
        return JudoModelLoader.loadFromDirectory(NorthwindModelSet.shared().name, directory, new HsqldbDialect(), false, loadKeycloak);
    }

    private static TransformationTraceService traceService(final JudoModelLoader loader) {
        final TransformationTraceServiceProvider provider = new TransformationTraceServiceProvider();
        Guice.createInjector(binder -> binder.bind(JudoModelLoader.class).toInstance(loader)).injectMembers(provider);
        return provider.get();
    }

    @Test
    void keycloakModelIsLoaded() throws Exception {
        final JudoModelLoader loader = load(true);
        final List<Realm> realms = new KeycloakUtils(loader.getKeycloakModel().getResourceSet()).all(Realm.class).collect(Collectors.toList());
        assertThat(realms, not(empty()));
        assertThat(loader.getAsm2keycloak(), notNullValue());
    }

    @Test
    void actorAttributesAreResolvedToKeycloakAttributes() throws Exception {
        final JudoModelLoader loader = load(true);
        final TransformationTraceService service = traceService(loader);
        final List<EAttribute> claims = new AsmUtils(loader.getAsmModel().getResourceSet()).all(EClass.class)
                .filter(c -> AsmUtils.getExtensionAnnotationValue(c, "realm", false).isPresent())
                .flatMap(c -> c.getEAllAttributes().stream())
                .collect(Collectors.toList());
        assertThat(claims, not(empty()));
        for (EAttribute claim : claims) {
            final List<EObject> targets = service.getDescendantOfInstanceByModelType(loader.getAsmModel().getName(), KeycloakModel.class, claim);
            assertThat(claim.getName(), targets, not(empty()));
            assertThat(targets.get(0), instanceOf(AttributeBinding.class));
        }
    }

    @Test
    void keycloakIsNotRequired() throws Exception {
        final JudoModelLoader loader = load(false);
        assertThat(loader.getAsm2keycloak(), nullValue());
        assertThat(traceService(loader), notNullValue());
    }
}
