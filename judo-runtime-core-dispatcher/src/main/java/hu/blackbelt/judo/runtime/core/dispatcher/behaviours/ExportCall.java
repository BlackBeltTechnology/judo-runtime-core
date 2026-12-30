package hu.blackbelt.judo.runtime.core.dispatcher.behaviours;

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

import hu.blackbelt.judo.dao.api.DAO;
import hu.blackbelt.judo.dao.api.Payload;
import hu.blackbelt.judo.dispatcher.api.Context;
import hu.blackbelt.judo.dispatcher.api.Dispatcher;
import hu.blackbelt.judo.dispatcher.api.JudoPrincipal;
import hu.blackbelt.judo.meta.asm.runtime.AsmUtils;
import hu.blackbelt.judo.runtime.core.dispatcher.CallInterceptorUtil;
import hu.blackbelt.judo.runtime.core.dispatcher.DefaultDispatcher;
import hu.blackbelt.judo.runtime.core.dispatcher.Export;
import lombok.Builder;
import lombok.Getter;
import lombok.NonNull;
import lombok.Setter;
import org.eclipse.emf.ecore.*;

import java.io.IOException;
import java.io.Serializable;
import java.util.*;
import java.util.stream.Collectors;

import static com.google.common.base.Preconditions.checkArgument;

public class ExportCall extends AlwaysRollbackTransactionalBehaviourCall {

    final ServiceContext serviceContext;

    final Export exporter;

    private final QueryCustomizerParameterProcessor queryCustomizerParameterProcessor;

    public ExportCall(Context context, ServiceContext serviceContext, final Export exporter) {
        super(context, serviceContext.getTransactionManager(), serviceContext.getInterceptorProvider(), serviceContext.getAsmModel());
        this.serviceContext = serviceContext;
        this.exporter = exporter;
        queryCustomizerParameterProcessor = new QueryCustomizerParameterProcessor(
                serviceContext.getAsmUtils(),
                serviceContext.isCaseInsensitiveLike(),
                serviceContext.getIdentifierProvider(),
                serviceContext.getCoercer());
    }

    @Override
    public boolean isSuitableForOperation(EOperation operation) {
        return AsmUtils.getBehaviour(operation).filter(o -> o == AsmUtils.OperationBehaviour.EXPORT).isPresent();
    }

    @SuppressWarnings("unchecked")
    @Override
    public Object callInRollbackTransaction(final Map<String, Object> exchange, final EOperation operation) {

        CallInterceptorUtil<ExportCallPayload, Object> callInterceptorUtil = new CallInterceptorUtil<>(
                ExportCallPayload.class, Object.class, asmModel, operation, interceptorProvider
        );

        final boolean bound = AsmUtils.isBound(operation);
        Locale locale = Objects.requireNonNullElseGet(
                context.getAs(Locale.class, DefaultDispatcher.LOCALE_KEY), () -> Locale.getDefault());

        final EReference owner = (EReference) serviceContext.getAsmUtils().getOwnerOfOperationWithDefaultBehaviour(operation)
                .orElseThrow(() -> new IllegalArgumentException("Invalid model"));

        final Optional<Map<String, Object>> queryCustomizerParameter = operation.getEParameters().stream().map(ENamedElement::getName)
                .findFirst()
                .map(inputParameter -> (Map<String, Object>) exchange.get(inputParameter));

        final DAO.QueryCustomizer queryCustomizer =
                queryCustomizerParameterProcessor.build(
                        queryCustomizerParameter.orElse(null),
                        owner.getEReferenceType(),
                        exchange);

        ExportCallPayload inputParameter = callInterceptorUtil.preCallInterceptors(ExportCallPayload.builder()
                        .instance(Payload.asPayload(exchange))
                        .owner(owner)
                        .queryCustomizer(queryCustomizer)
                        .build());

        List<Payload> operationResultPayload = null;
        Map<String, Object> result = new HashMap<>();

        if (callInterceptorUtil.shouldCallOriginal()) {
            if (AsmUtils.annotatedAsTrue(inputParameter.getOwner(), "access")
                    && inputParameter.getOwner().isDerived()
                    && serviceContext.getAsmUtils().isMappedTransferObjectType(inputParameter.getOwner().getEContainingClass())) {
                checkArgument(!bound, "Operation must be unbound");

                final Map<String, Object> actor;
                if (exchange.containsKey(Dispatcher.ACTOR_KEY)) {
                    actor = (Map<String, Object>) exchange.get(Dispatcher.ACTOR_KEY);
                } else if (exchange.get(Dispatcher.PRINCIPAL_KEY) instanceof JudoPrincipal) {
                    actor = serviceContext.getActorResolver().authenticateByPrincipal((JudoPrincipal) exchange.get(Dispatcher.PRINCIPAL_KEY))
                            .orElseThrow(() -> new IllegalArgumentException("Unknown actor"));
                } else {
                    throw new IllegalStateException("Unknown or unsupported actor");
                }

                final Serializable id = (Serializable) actor.get(serviceContext.getIdentifierProvider().getName());

                operationResultPayload = serviceContext.getDao().searchNavigationResultAt(id, owner, queryCustomizer);

            } else if (AsmUtils.annotatedAsTrue(owner, "access") || !serviceContext.getAsmUtils().isMappedTransferObjectType(owner.getEContainingClass())) {
                checkArgument(!bound, "Operation must be unbound");
                final List<Payload> resultList;
                if (AsmUtils.annotatedAsTrue(owner, "access") && !owner.isDerived()) {
                    operationResultPayload = serviceContext.getDao().search(owner.getEReferenceType(), queryCustomizer);
                } else {
                    operationResultPayload = serviceContext.getDao().searchReferencedInstancesOf(owner, owner.getEReferenceType(), queryCustomizer);
                }
            } else {
                checkArgument(bound, "Operation must be bound");

                final Optional<Optional<Object>> resultInThis = Optional.ofNullable(exchange.get(Dispatcher.INSTANCE_KEY_OF_BOUND_OPERATION))
                        .filter(_this -> _this instanceof Payload && ((Payload) _this).containsKey(owner.getName()))
                        .map(_this -> Optional.ofNullable(((Payload) _this).get(owner.getName())));

                if (resultInThis.isPresent()) {
                    operationResultPayload = asList(resultInThis.get().orElse(null));
                } else {
                    operationResultPayload = serviceContext.getDao().searchNavigationResultAt((Serializable) exchange.get(serviceContext.getIdentifierProvider().getName()), owner, queryCustomizer);
                }
            }
            if (operationResultPayload != null) {
                try {

                    Object resultStream = exporter.exportToInputStream(null,
                            operationResultPayload,
                            exportedAttributes(owner.getEReferenceType(), queryCustomizer.getMask()),
                            null,
                            asmModel,
                            serviceContext.getAsmUtils().getClassifierFQName(owner.getEReferenceType()),
                            locale);

                    result.put("locale", locale.toString());
                    result.put("stream", resultStream);
                    result.put("name", UUID.randomUUID().toString());
                    result.put("extension", "xlsx");
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            }
        }

        if (inputParameter.getRecordCount() > -1) {
            exchange.put(DefaultDispatcher.RECORD_COUNT_KEY, inputParameter.getRecordCount());
        }
        return callInterceptorUtil.postCallInterceptors(inputParameter, result);
    }

    /** The relation can be part of the bound instance already: a collection, a single record or nothing. */
    @SuppressWarnings("unchecked")
    static List<Payload> asList(final Object relation) {
        if (relation == null) {
            return List.of();
        }
        return relation instanceof Collection ? List.copyOf((Collection<Payload>) relation) : List.of((Payload) relation);
    }

    /** Without a mask all attributes of the type, except those that are generated for the default value of another one. */
    static List<String> exportedAttributes(final EClass type, final Map<String, Object> mask) {
        if (mask != null) {
            return List.copyOf(mask.keySet());
        }
        final Set<String> defaults = type.getEAllAttributes().stream()
                .flatMap(attribute -> AsmUtils.getExtensionAnnotationValue(attribute, "default", false).stream())
                .collect(Collectors.toSet());
        return type.getEAllAttributes().stream().map(ENamedElement::getName).filter(name -> !defaults.contains(name)).toList();
    }

    @Builder
    @Getter
    public static class ExportCallPayload {
        @NonNull
        EReference owner;

        @NonNull
        Payload instance;

        DAO.QueryCustomizer queryCustomizer;

        @Setter
        @Builder.Default
        long recordCount = -1L;

    }

}
