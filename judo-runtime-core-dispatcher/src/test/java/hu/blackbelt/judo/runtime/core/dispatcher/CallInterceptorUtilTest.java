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

import org.eclipse.emf.ecore.EOperation;
import org.junit.jupiter.api.Test;

import java.util.Collection;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * JNG-6508: several interceptors of one operation work on the result of each other.
 */
class CallInterceptorUtilTest {

    private final BlockingQueue<String> calls = new LinkedBlockingQueue<>();

    @Test
    void everyInterceptorGetsTheValueOfThePreviousOne() {
        final CallInterceptorUtil<String, String> util = util(new TestInterceptor("A", v -> v + "A"), new TestInterceptor("B", v -> v + "B"));

        assertEquals("inputAB", util.preCallInterceptors("input"));
        assertEquals("resultAB", util.postCallInterceptors("input", "result"));
        assertEquals(List.of("A pre input", "B pre inputA", "A post input result", "B post input resultA"), List.copyOf(calls));
    }

    /** Many applications have a logger for every operation that returns what it gets. */
    @Test
    void interceptorWithoutChangeKeepsTheChangeOfTheOthers() {
        final TestInterceptor change = new TestInterceptor("change", v -> "changed");
        final TestInterceptor logger = new TestInterceptor("logger", v -> v);

        for (CallInterceptorUtil<String, String> util : List.of(util(change, logger), util(logger, change))) {
            assertEquals("changed", util.preCallInterceptors("input"));
            assertEquals("changed", util.postCallInterceptors("input", null), "the result of an interceptor that replaces the call");
        }
    }

    @Test
    void asyncInterceptorGetsBothCallsAndDoesNotChangeTheValue() throws Exception {
        final TestInterceptor async = new TestInterceptor("async", v -> "ignored") {
            @Override
            public boolean async() {
                return true;
            }
        };
        final CallInterceptorUtil<String, String> util = util(new TestInterceptor("A", v -> v + "A"), async);

        assertEquals("inputA", util.preCallInterceptors("input"));
        assertEquals("A pre input", next());
        assertEquals("async pre inputA", next());

        assertEquals("resultA", util.postCallInterceptors("input", "result"));
        assertEquals("A post input result", next());
        assertEquals("async post input resultA", next());
        assertNull(calls.poll(100, TimeUnit.MILLISECONDS));
    }

    @Test
    void wrongTypeIsRejected() {
        final CallInterceptorUtil<String, String> util = util(new TestInterceptor("wrong", v -> 1), new TestInterceptor("logger", v -> v));

        assertThrows(IllegalArgumentException.class, () -> util.preCallInterceptors("input"));
        assertThrows(IllegalArgumentException.class, () -> util.postCallInterceptors("input", "result"));
    }

    private String next() throws InterruptedException {
        return calls.poll(10, TimeUnit.SECONDS);
    }

    private static CallInterceptorUtil<String, String> util(final OperationCallInterceptor... interceptors) {
        return new CallInterceptorUtil<>(String.class, String.class, null, null, new OperationCallInterceptorProvider() {
            @Override
            public Collection<OperationCallInterceptor> getCallOperationInterceptors() {
                return List.of(interceptors);
            }
        });
    }

    private class TestInterceptor implements OperationCallInterceptor {

        private final String name;
        private final UnaryOperator<Object> change;

        private TestInterceptor(final String name, final UnaryOperator<Object> change) {
            this.name = name;
            this.change = change;
        }

        @Override
        public String getName() {
            return name;
        }

        @Override
        public Object preCall(final EOperation operation, final Object parameterPayload) {
            calls.add(name + " pre " + parameterPayload);
            return change.apply(parameterPayload);
        }

        @Override
        public Object postCall(final EOperation operation, final Object parameterPayload, final Object returnPayload) {
            calls.add(name + " post " + parameterPayload + " " + returnPayload);
            return change.apply(returnPayload);
        }
    }
}
