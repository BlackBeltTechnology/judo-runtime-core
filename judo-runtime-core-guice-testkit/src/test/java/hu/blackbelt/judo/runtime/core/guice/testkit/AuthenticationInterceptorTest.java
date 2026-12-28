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
import com.google.inject.Injector;
import hu.blackbelt.judo.dispatcher.api.Dispatcher;
import hu.blackbelt.judo.dispatcher.api.JudoPrincipal;
import hu.blackbelt.judo.meta.asm.runtime.AsmModel;
import hu.blackbelt.judo.meta.asm.runtime.AsmUtils;
import hu.blackbelt.judo.meta.psm.runtime.PsmModel;
import hu.blackbelt.judo.runtime.core.accessmanager.api.AccessManager;
import hu.blackbelt.judo.runtime.core.accessmanager.api.AuthenticationInterceptor;
import hu.blackbelt.judo.runtime.core.accessmanager.api.AuthenticationInterceptorProvider;
import hu.blackbelt.judo.runtime.core.accessmanager.api.SignedIdentifier;
import hu.blackbelt.judo.runtime.core.dispatcher.security.ActorResolver;
import hu.blackbelt.judo.runtime.core.exception.AccessDeniedException;
import hu.blackbelt.judo.runtime.core.exception.AuthenticationRequiredException;
import hu.blackbelt.judo.runtime.core.guice.JudoDefaultModule;
import hu.blackbelt.judo.runtime.core.guice.JudoModelLoader;
import hu.blackbelt.judo.runtime.core.guice.dao.rdbms.hsqldb.JudoHsqldbModule;
import hu.blackbelt.judo.dao.api.ValidationResult;
import org.eclipse.emf.ecore.EOperation;
import org.eclipse.emf.ecore.EReference;
import org.eclipse.emf.ecore.EcoreFactory;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static hu.blackbelt.judo.meta.psm.data.util.builder.DataBuilders.newOperationBodyBuilder;
import static hu.blackbelt.judo.meta.psm.namespace.util.builder.NamespaceBuilders.newModelBuilder;
import static hu.blackbelt.judo.meta.psm.service.util.builder.ServiceBuilders.newUnboundOperationBuilder;
import static hu.blackbelt.judo.meta.psm.service.util.builder.ServiceBuilders.newUnmappedTransferObjectTypeBuilder;
import static hu.blackbelt.judo.tatami.psm2asm.etl.Psm2Asm.Psm2AsmParameter.psm2AsmParameter;
import static hu.blackbelt.judo.tatami.psm2asm.etl.Psm2Asm.executePsm2AsmTransformation;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * JNG-6507: authentication interceptors of the application get both callbacks, and can reject a call.
 */
class AuthenticationInterceptorTest {

    private static final String ACTOR = "Model.Actor";

    private final List<String> calls = new ArrayList<>();
    private Injector injector;
    private EOperation operation;

    @BeforeEach
    void init() throws Exception {
        final AsmModel asmModel = asmModel();
        operation = new AsmUtils(asmModel.getResourceSet()).all(EOperation.class).filter(o -> o.getName().equals("run")).findFirst().orElseThrow();
        AsmUtils.addExtensionAnnotation(operation, "exposedBy", ACTOR);
        final JudoModelLoader empty = JudoModelLoader.empty();
        injector = Guice.createInjector(
                JudoHsqldbModule.builder().build(),
                JudoDefaultModule.builder().judoModelLoader(JudoModelLoader.builder()
                        .asmModel(asmModel)
                        .rdbmsModel(empty.getRdbmsModel())
                        .measureModel(empty.getMeasureModel())
                        .expressionModel(empty.getExpressionModel())
                        .liquibaseModel(empty.getLiquibaseModel())
                        .asm2rdbms(empty.getAsm2rdbms())
                        .build()).build());
    }

    @Test
    void getsBothCallbacks() {
        register(new Recorder());

        call(ACTOR);

        assertEquals(List.of("authenticate Alice", "success Alice"), calls);
    }

    @Test
    void canRejectAnAuthorizedCall() {
        register(new Recorder() {
            @Override
            public void success(final EOperation operation, final SignedIdentifier signedIdentifier, final Map<String, Object> exchange, final String claim,
                                final String realm, final String client, final Map<String, Object> attributes) {
                throw new AccessDeniedException(ValidationResult.builder().code("BLOCKED").level(ValidationResult.Level.ERROR).build());
            }
        });

        assertThrows(AccessDeniedException.class, () -> call(ACTOR));
    }

    @Test
    void successIsNotCalledIfTheAccessManagerRejectsTheCall() {
        register(new Recorder());

        assertThrows(AccessDeniedException.class, () -> call("Model.Other"));
        assertThrows(AuthenticationRequiredException.class, () -> injector.getInstance(AccessManager.class).authorizeOperation(operation, null, new HashMap<>()));

        assertEquals(List.of("authenticate Alice"), calls);
    }

    /** JNG-6509 */
    @Test
    void successIsNotCalledIfThePermissionIsMissing() {
        register(new Recorder());
        AsmUtils.addExtensionAnnotationDetails(operation, "behaviour", Map.of("type", "updateInstance"));
        final EReference producer = EcoreFactory.eINSTANCE.createEReference();
        producer.setName("orders");
        producer.setEType(operation.getEContainingClass());
        operation.getEContainingClass().getEStructuralFeatures().add(producer);
        AsmUtils.addExtensionAnnotation(producer, "exposedBy", ACTOR);
        AsmUtils.addExtensionAnnotationDetails(producer, "permissions", Map.of("update", "false"));
        final SignedIdentifier identifier = SignedIdentifier.builder().identifier("1").producedBy(producer).build();

        assertThrows(AccessDeniedException.class, () -> call(ACTOR, identifier));
        assertEquals(List.of("authenticate Alice"), calls);

        calls.clear();
        AsmUtils.getExtensionAnnotationByName(producer, "permissions", false).orElseThrow().getDetails().put("update", "true");
        call(ACTOR, identifier);
        assertEquals(List.of("authenticate Alice", "success Alice"), calls);
    }

    private void register(final AuthenticationInterceptor interceptor) {
        injector.getInstance(AuthenticationInterceptorProvider.class).getAuthenticationInterceptors().add(interceptor);
    }

    /** What the dispatcher does before an exposed operation. */
    private void call(final String client) {
        call(client, null);
    }

    private void call(final String client, final SignedIdentifier signedIdentifier) {
        final Map<String, Object> exchange = new HashMap<>(Map.of(
                Dispatcher.PRINCIPAL_KEY, JudoPrincipal.builder().name("Alice").realm("realm").client(client).attributes(Map.of()).build(),
                "__operationFullyQualifiedName", AsmUtils.getOperationFQName(operation)));
        injector.getInstance(ActorResolver.class).authenticateActor(exchange);
        injector.getInstance(AccessManager.class).authorizeOperation(operation, signedIdentifier, exchange);
    }

    private class Recorder implements AuthenticationInterceptor {

        @Override
        public String getName() {
            return "recorder";
        }

        @Override
        public void authenticate(final String operationFullyQualifiedName, final Map<String, Object> exchange, final String claim, final String realm,
                                 final String client, final Map<String, Object> attributes) {
            calls.add("authenticate " + claim);
        }

        @Override
        public void success(final EOperation operation, final SignedIdentifier signedIdentifier, final Map<String, Object> exchange, final String claim,
                            final String realm, final String client, final Map<String, Object> attributes) {
            calls.add("success " + claim);
        }
    }

    private static AsmModel asmModel() throws Exception {
        final PsmModel psmModel = PsmModel.buildPsmModel().build();
        psmModel.addContent(newModelBuilder().withName("Model")
                .withElements(newUnmappedTransferObjectTypeBuilder().withName("Service")
                        .withOperations(newUnboundOperationBuilder().withName("run")
                                .withImplementation(newOperationBodyBuilder().withCustomImplementation(true).withStateful(true).build())
                                .build())
                        .build())
                .build());
        final AsmModel asmModel = AsmModel.buildAsmModel().build();
        executePsm2AsmTransformation(psm2AsmParameter().psmModel(psmModel).asmModel(asmModel));
        return asmModel;
    }
}
