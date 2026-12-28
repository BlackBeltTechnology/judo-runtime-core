package hu.blackbelt.judo.runtime.core.dispatcher;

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

import hu.blackbelt.judo.dao.api.Payload;
import hu.blackbelt.judo.meta.asm.runtime.AsmModel;
import hu.blackbelt.judo.meta.asm.runtime.AsmUtils;
import lombok.Getter;
import lombok.NonNull;
import org.eclipse.emf.ecore.EOperation;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.stream.Stream;

/**
 * Functions of the operations of a model. They can be registered and unregistered while the application runs, and the
 * dispatcher uses them from the next call.
 */
public class DispatcherFunctionRegistry implements DispatcherFunctionProvider {

    @Getter
    private final Map<EOperation, Function<Payload, Payload>> sdkFunctions = new ConcurrentHashMap<>();

    @Getter
    private final Map<EOperation, Function<Payload, Payload>> scriptFunctions = new ConcurrentHashMap<>();

    private final AsmUtils asmUtils;

    public DispatcherFunctionRegistry(@NonNull final AsmModel asmModel) {
        asmUtils = new AsmUtils(asmModel.getResourceSet());
    }

    /**
     * @param operationName fully qualified name, for example {@code Model.Service#run}
     * @param script        true for the function of a script, false for a custom implementation
     * @throws IllegalArgumentException if the model does not have the operation
     * @throws IllegalStateException    if the operation already has a function of the same kind
     */
    public void register(final String operationName, @NonNull final Function<Payload, Payload> function, final boolean script) {
        if (functions(script).putIfAbsent(resolve(operationName), function) != null) {
            throw new IllegalStateException("Operation already registered: " + operationName);
        }
    }

    /** Does nothing if the operation has another function, or none. */
    public void unregister(final String operationName, @NonNull final Function<Payload, Payload> function, final boolean script) {
        functions(script).remove(resolve(operationName), function);
    }

    @Override
    public List<EOperation> getMissingScripts() {
        return withoutFunction(scriptFunctions)
                .filter(operation -> !AsmUtils.annotatedAsTrue(operation, "customImplementation"))
                .filter(operation -> AsmUtils.isEntityType(operation.getEContainingClass()) || !AsmUtils.isBound(operation))
                .toList();
    }

    @Override
    public List<EOperation> getMissingSdkOperations() {
        return withoutFunction(sdkFunctions)
                .filter(operation -> AsmUtils.annotatedAsTrue(operation, "customImplementation"))
                .filter(this::isImplementedInSdk)
                .toList();
    }

    private Stream<EOperation> withoutFunction(final Map<EOperation, Function<Payload, Payload>> functions) {
        return asmUtils.all(EOperation.class)
                .filter(operation -> !functions.containsKey(operation))
                .filter(operation -> AsmUtils.getBehaviour(operation).isEmpty())
                .filter(operation -> !AsmUtils.annotatedAsTrue(operation, "abstract"));
    }

    private Map<EOperation, Function<Payload, Payload>> functions(final boolean script) {
        return script ? scriptFunctions : sdkFunctions;
    }

    private EOperation resolve(final String operationName) {
        return asmUtils.resolveOperation(operationName)
                .orElseThrow(() -> new IllegalArgumentException("Operation not found: " + operationName));
    }

    /**
     * A bound operation is declared by the entity type and by its transfer objects. The function belongs to the default
     * transfer object, or to the transfer object if it is an instance operation of that.
     */
    private boolean isImplementedInSdk(final EOperation operation) {
        if (!AsmUtils.isBound(operation)) {
            return true;
        }
        return AsmUtils.isEntityType(operation.getEContainingClass())
                ? asmUtils.getInstanceRepresentation(operation).filter(asmUtils::isDefaultTransferObject).isPresent()
                : asmUtils.isInstanceOperation(operation);
    }
}
