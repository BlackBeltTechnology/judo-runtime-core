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
import hu.blackbelt.judo.dao.api.Payload;
import hu.blackbelt.judo.dispatcher.api.Dispatcher;
import hu.blackbelt.judo.meta.asm.runtime.AsmModel;
import hu.blackbelt.judo.meta.asm.runtime.AsmUtils;
import hu.blackbelt.judo.meta.psm.data.EntityType;
import hu.blackbelt.judo.meta.psm.data.OperationBody;
import hu.blackbelt.judo.meta.psm.runtime.PsmModel;
import hu.blackbelt.judo.meta.psm.service.MappedTransferObjectType;
import hu.blackbelt.judo.runtime.core.dispatcher.DispatcherFunctionProvider;
import hu.blackbelt.judo.runtime.core.dispatcher.DispatcherFunctionRegistry;
import hu.blackbelt.judo.runtime.core.dispatcher.OperationCallInterceptor;
import hu.blackbelt.judo.runtime.core.dispatcher.OperationCallInterceptorProvider;
import hu.blackbelt.judo.runtime.core.guice.JudoDefaultModule;
import hu.blackbelt.judo.runtime.core.guice.JudoModelLoader;
import hu.blackbelt.judo.runtime.core.guice.dao.rdbms.hsqldb.JudoHsqldbModule;
import org.eclipse.emf.ecore.EOperation;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.TreeMap;
import java.util.function.Function;

import static hu.blackbelt.judo.meta.psm.data.util.builder.DataBuilders.newBoundOperationBuilder;
import static hu.blackbelt.judo.meta.psm.data.util.builder.DataBuilders.newEntityTypeBuilder;
import static hu.blackbelt.judo.meta.psm.data.util.builder.DataBuilders.newOperationBodyBuilder;
import static hu.blackbelt.judo.meta.psm.namespace.util.builder.NamespaceBuilders.newModelBuilder;
import static hu.blackbelt.judo.meta.psm.service.util.builder.ServiceBuilders.newMappedTransferObjectTypeBuilder;
import static hu.blackbelt.judo.meta.psm.service.util.builder.ServiceBuilders.newUnboundOperationBuilder;
import static hu.blackbelt.judo.meta.psm.service.util.builder.ServiceBuilders.newUnmappedTransferObjectTypeBuilder;
import static hu.blackbelt.judo.tatami.psm2asm.etl.Psm2Asm.Psm2AsmParameter.psm2AsmParameter;
import static hu.blackbelt.judo.tatami.psm2asm.etl.Psm2Asm.executePsm2AsmTransformation;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * JNG-6054: operations and interceptors can be added and removed while the application runs.
 */
class OperationRegistryTest {

    private final List<String> calls = new ArrayList<>();
    private Injector injector;
    private DispatcherFunctionRegistry registry;

    @BeforeEach
    void init() throws Exception {
        final JudoModelLoader empty = JudoModelLoader.empty();
        injector = Guice.createInjector(
                JudoHsqldbModule.builder().build(),
                JudoDefaultModule.builder().judoModelLoader(JudoModelLoader.builder()
                        .asmModel(asmModel())
                        .rdbmsModel(empty.getRdbmsModel())
                        .measureModel(empty.getMeasureModel())
                        .expressionModel(empty.getExpressionModel())
                        .liquibaseModel(empty.getLiquibaseModel())
                        .asm2rdbms(empty.getAsm2rdbms())
                        .build()).build());
        registry = (DispatcherFunctionRegistry) injector.getInstance(DispatcherFunctionProvider.class);
    }

    @Test
    void operationsOfTheModelWithoutFunctionAreMissing() {
        assertEquals(List.of("Model.Order#script", "Model.Service#script"), names(registry.getMissingScripts()));
        assertEquals(List.of("Model.Order#custom", "Model.Service#custom"), names(registry.getMissingSdkOperations()));

        final Function<Payload, Payload> function = payload -> payload;
        registry.register("Model.Order#script", function, true);
        registry.register("Model.Order#custom", function, false);
        registry.register("Model.Service#script", function, true);
        registry.register("Model.Service#custom", function, false);
        assertEquals(List.of(), names(registry.getMissingScripts()));
        assertEquals(List.of(), names(registry.getMissingSdkOperations()));

        registry.unregister("Model.Service#custom", function, false);
        assertEquals(List.of("Model.Service#custom"), names(registry.getMissingSdkOperations()));
    }

    @Test
    void dispatcherUsesTheRegisteredFunctionFromTheNextCall() {
        assertThrows(RuntimeException.class, () -> call("custom"));

        final Function<Payload, Payload> custom = record("custom");
        registry.register("Model.Service#custom", custom, false);
        registry.register("Model.Service#script", record("script"), true);
        call("custom");
        call("script");
        assertEquals(List.of("custom", "script"), calls);

        registry.unregister("Model.Service#custom", custom, false);
        assertThrows(RuntimeException.class, () -> call("custom"));
    }

    @Test
    void secondFunctionOfAnOperationIsRejected() {
        registry.register("Model.Service#custom", record("first"), false);

        final IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> registry.register("Model.Service#custom", record("second"), false));

        assertEquals("Operation already registered: Model.Service#custom", e.getMessage());
        registry.unregister("Model.Service#custom", record("second"), false);
        call("custom");
        assertEquals(List.of("first"), calls);
    }

    @Test
    void unknownOperationIsRejected() {
        assertEquals("Operation not found: Model.Service#unknown",
                assertThrows(IllegalArgumentException.class, () -> registry.register("Model.Service#unknown", record(""), false)).getMessage());
    }

    /** The interceptors of a running call are read while the application adds or removes one. */
    @Test
    void interceptorsCanBeAddedAndRemovedWhileTheyAreRead() {
        final OperationCallInterceptorProvider provider = injector.getInstance(OperationCallInterceptorProvider.class);
        final Collection<OperationCallInterceptor> interceptors = provider.getCallOperationInterceptors();
        final OperationCallInterceptor first = () -> "first";
        final OperationCallInterceptor second = () -> "second";
        interceptors.add(first);

        for (OperationCallInterceptor ignored : interceptors) {
            interceptors.add(second);
        }
        assertEquals(List.of(first, second), provider.getInterceptorsForOperation(null, null));

        interceptors.remove(first);
        assertEquals(List.of(second), provider.getInterceptorsForOperation(null, null));
    }

    private Function<Payload, Payload> record(final String name) {
        return payload -> {
            calls.add(name);
            return Payload.empty();
        };
    }

    private void call(final String operation) {
        injector.getInstance(Dispatcher.class).callOperation("Model.Service#" + operation, new TreeMap<>());
    }

    private static List<String> names(final List<EOperation> operations) {
        return operations.stream().map(AsmUtils::getOperationFQName).sorted().toList();
    }

    private static AsmModel asmModel() throws Exception {
        final EntityType entity = newEntityTypeBuilder().withName("Order").build();
        final MappedTransferObjectType order = newMappedTransferObjectTypeBuilder().withName("OrderTO").withEntityType(entity).build();
        entity.setDefaultRepresentation(order);
        entity.getOperations().addAll(List.of(
                newBoundOperationBuilder().withName("script").withInstanceRepresentation(order).withImplementation(script()).build(),
                newBoundOperationBuilder().withName("custom").withInstanceRepresentation(order).withImplementation(custom()).build(),
                newBoundOperationBuilder().withName("open").withInstanceRepresentation(order).withAbstract_(true).build()));
        entity.setAbstract(true);
        final PsmModel psmModel = PsmModel.buildPsmModel().build();
        psmModel.addContent(newModelBuilder().withName("Model")
                .withElements(entity, order, newUnmappedTransferObjectTypeBuilder().withName("Service")
                        .withOperations(newUnboundOperationBuilder().withName("script").withImplementation(script()).build(),
                                newUnboundOperationBuilder().withName("custom").withImplementation(custom()).build())
                        .build())
                .build());
        final AsmModel asmModel = AsmModel.buildAsmModel().build();
        executePsm2AsmTransformation(psm2AsmParameter().psmModel(psmModel).asmModel(asmModel));
        return asmModel;
    }

    private static OperationBody script() {
        return newOperationBodyBuilder().withBody("// script").withStateful(true).build();
    }

    private static OperationBody custom() {
        return newOperationBodyBuilder().withCustomImplementation(true).withStateful(true).build();
    }
}
