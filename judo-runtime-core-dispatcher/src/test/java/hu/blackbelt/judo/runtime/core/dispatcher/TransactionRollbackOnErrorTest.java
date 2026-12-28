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
import hu.blackbelt.judo.meta.asm.runtime.AsmUtils;
import hu.blackbelt.judo.runtime.core.dispatcher.behaviours.TransactionalBehaviourCall;
import org.eclipse.emf.ecore.EAnnotation;
import org.eclipse.emf.ecore.EOperation;
import org.eclipse.emf.ecore.EcoreFactory;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionStatus;

import java.util.Map;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * JNG-6503: the changes of an operation that ends with an {@link Error}, for example a missing class, are not committed.
 */
class TransactionRollbackOnErrorTest {

    private final PlatformTransactionManager transactionManager = mock(PlatformTransactionManager.class);
    private final TransactionStatus transaction = mock(TransactionStatus.class);
    private final EOperation operation = EcoreFactory.eINSTANCE.createEOperation();

    @BeforeEach
    void init() {
        final EAnnotation stateful = EcoreFactory.eINSTANCE.createEAnnotation();
        stateful.setSource(AsmUtils.getAnnotationUri("stateful"));
        stateful.getDetails().put("value", "true");
        operation.getEAnnotations().add(stateful);
        when(transactionManager.getTransaction(any())).thenReturn(transaction);
        when(transaction.isNewTransaction()).thenReturn(true);
    }

    @Test
    void customOperation() {
        final Error error = new NoClassDefFoundError("missing");
        final TransactionalOperationCall call = new TransactionalOperationCall(transactionManager, payload -> {
            throw error;
        }, operation);

        assertSame(error, assertThrows(Error.class, () -> call.apply(Payload.empty())));

        verify(transactionManager).rollback(transaction);
        verify(transactionManager, never()).commit(any());
    }

    @Test
    void successfulCustomOperationIsCommitted() {
        new TransactionalOperationCall(transactionManager, payload -> payload, operation).apply(Payload.empty());

        verify(transactionManager).commit(transaction);
        verify(transactionManager, never()).rollback(any());
    }

    @Test
    void behaviour() {
        final Error error = new StackOverflowError();
        final TransactionalBehaviourCall call = new TransactionalBehaviourCall(null, transactionManager, null, null) {
            @Override
            public Object callInTransaction(final Map<String, Object> exchange, final EOperation operation) {
                throw error;
            }

            @Override
            public boolean isSuitableForOperation(final EOperation operation) {
                return true;
            }
        };

        assertSame(error, assertThrows(Error.class, () -> call.call(new TreeMap<>(), operation)));

        verify(transactionManager).rollback(transaction);
        verify(transactionManager, never()).commit(any());
    }
}
