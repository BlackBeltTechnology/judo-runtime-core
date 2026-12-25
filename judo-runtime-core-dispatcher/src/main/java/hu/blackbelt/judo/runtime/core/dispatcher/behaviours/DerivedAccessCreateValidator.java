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
import hu.blackbelt.judo.dao.api.ValidationResult;
import hu.blackbelt.judo.dispatcher.api.Dispatcher;
import hu.blackbelt.judo.dispatcher.api.JudoPrincipal;
import hu.blackbelt.judo.meta.asm.runtime.AsmUtils;
import hu.blackbelt.judo.runtime.core.exception.ValidationException;
import hu.blackbelt.judo.runtime.core.validator.Validator;
import lombok.NonNull;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.emf.ecore.EReference;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.DefaultTransactionDefinition;

import java.io.Serializable;
import java.util.Collection;
import java.util.Collections;
import java.util.Map;

/**
 * Checks that an instance created through a derived access is listed by the getter expression of that access.
 * Must be called in the transaction of the create. A rejection marks that transaction rollback-only, even if it was
 * started by the caller, so the new instance is not saved when the caller catches the exception and commits.
 */
@Slf4j
@RequiredArgsConstructor
class DerivedAccessCreateValidator {

    @NonNull
    private final ServiceContext serviceContext;

    /**
     * @param owner    reference that the instance is created through, ignored unless it is a derived access
     * @param created  created instance
     * @param exchange exchange of the create operation, holding the actor or principal
     * @throws ValidationException if the getter of the access does not return the created instance
     */
    void validate(final EReference owner, final Payload created, final Map<String, Object> exchange) {
        if (!AsmUtils.annotatedAsTrue(owner, "access") || !owner.isDerived()) {
            return;
        }

        final String identifierName = serviceContext.getIdentifierProvider().getName();
        final Serializable id = created != null ? (Serializable) created.get(identifierName) : null;
        if (id == null) {
            throw new IllegalStateException("Missing identifier of instance created through " + AsmUtils.getReferenceFQName(owner));
        }

        final DAO.QueryCustomizer queryCustomizer = DAO.QueryCustomizer.builder()
                .withoutFeatures(true)
                .instanceIds(Collections.singletonList(id))
                .build();

        final Collection<Payload> accessible;
        if (serviceContext.getAsmUtils().isMappedTransferObjectType(owner.getEContainingClass())) {
            accessible = serviceContext.getDao().searchNavigationResultAt(getActorId(exchange), owner, queryCustomizer);
        } else {
            accessible = serviceContext.getDao().searchReferencedInstancesOf(owner, owner.getEReferenceType(), queryCustomizer);
        }

        if (accessible.isEmpty()) {
            log.info("Create rejected, new instance is not returned by getter of access {}", AsmUtils.getReferenceFQName(owner));
            markTransactionRollbackOnly();
            throw new ValidationException("Created instance is not accepted by getter of access",
                    Collections.singleton(ValidationResult.builder()
                            .code(Validator.ERROR_NOT_ACCEPTED_BY_RANGE)
                            .level(ValidationResult.Level.ERROR)
                            .build()));
        }
    }

    /**
     * Joins the running transaction: rollback of a participant marks the whole transaction rollback-only.
     */
    private void markTransactionRollbackOnly() {
        final PlatformTransactionManager transactionManager = serviceContext.getTransactionManager();
        if (transactionManager != null) {
            transactionManager.rollback(transactionManager.getTransaction(new DefaultTransactionDefinition()));
        }
    }

    @SuppressWarnings("unchecked")
    private Serializable getActorId(final Map<String, Object> exchange) {
        final Map<String, Object> actor;
        if (exchange.containsKey(Dispatcher.ACTOR_KEY)) {
            actor = (Map<String, Object>) exchange.get(Dispatcher.ACTOR_KEY);
        } else if (exchange.get(Dispatcher.PRINCIPAL_KEY) instanceof JudoPrincipal) {
            actor = serviceContext.getActorResolver().authenticateByPrincipal((JudoPrincipal) exchange.get(Dispatcher.PRINCIPAL_KEY))
                    .orElseThrow(() -> new IllegalArgumentException("Unknown actor"));
        } else {
            throw new IllegalStateException("Unknown or unsupported actor");
        }
        return (Serializable) actor.get(serviceContext.getIdentifierProvider().getName());
    }
}
