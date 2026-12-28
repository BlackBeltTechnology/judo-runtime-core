package hu.blackbelt.judo.runtime.core.guice.dispatcher;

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

import com.google.common.util.concurrent.Uninterruptibles;
import com.google.inject.Inject;
import hu.blackbelt.judo.dispatcher.api.Context;
import hu.blackbelt.judo.dispatcher.api.Dispatcher;
import hu.blackbelt.judo.meta.asm.runtime.AsmModel;
import hu.blackbelt.judo.meta.asm.runtime.AsmUtils;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.emf.ecore.EOperation;

import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

/**
 * Runs the initializer operations of the model, with the rules of {@code InitScriptExecutor} on Karaf: every unbound
 * operation without parameters that is annotated as {@code initializer} runs on every start, and a failed one does not
 * keep the others from running.
 * <p>
 * Nothing calls it automatically: call {@link #execute()} once the operations of the application are registered, and
 * before requests are served.
 */
@Slf4j
public class InitializerScriptExecutor {

    private static final String INITIALIZER_ANNOTATION_NAME = "initializer";

    private final AsmModel asmModel;
    private final Dispatcher dispatcher;
    private final Context context;

    @Inject
    public InitializerScriptExecutor(final AsmModel asmModel, final Dispatcher dispatcher, final Context context) {
        this.asmModel = asmModel;
        this.dispatcher = dispatcher;
        this.context = context;
    }

    /**
     * Runs the initializers one after the other and returns when all of them have finished.
     *
     * @throws IllegalStateException if at least one of them failed; the message names all of them, the first exception is the cause, the others are suppressed exceptions
     */
    public void execute() {
        // Own thread: the dispatcher leaves values in the context, and threads that are started later would share them.
        final AtomicBoolean cancelled = new AtomicBoolean();
        final FutureTask<Void> task = new FutureTask<>(() -> executeAll(cancelled), null);
        final Thread thread = new Thread(null, task, "judo-initializer", 0, false);
        thread.setContextClassLoader(Thread.currentThread().getContextClassLoader());
        thread.start();
        try {
            task.get();
        } catch (InterruptedException e) {
            // the running initializer ends before the caller continues, the others do not start
            cancelled.set(true);
            thread.interrupt();
            Uninterruptibles.joinUninterruptibly(thread);
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while the initializer scripts were running", e);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof IllegalStateException) {
                throw (IllegalStateException) e.getCause();
            }
            throw new IllegalStateException("Could not run the initializer scripts", e.getCause());
        }
    }

    private void executeAll(final AtomicBoolean cancelled) {
        final List<String> failed = new ArrayList<>();
        final List<Throwable> causes = new ArrayList<>();
        for (String name : initializers()) {
            if (cancelled.get()) {
                return;
            }
            try {
                dispatcher.callOperation(name, new TreeMap<>());
                log.info("Initializer script {} completed successfully", name);
            } catch (Throwable e) {
                failed.add(name);
                causes.add(e);
                log.error("Initializer script {} failed", name, e);
            } finally {
                context.removeAll();
            }
        }
        if (!failed.isEmpty()) {
            final IllegalStateException exception = new IllegalStateException("Initializer scripts failed: " + String.join(", ", failed), causes.get(0));
            causes.stream().skip(1).forEach(exception::addSuppressed);
            throw exception;
        }
    }

    private List<String> initializers() {
        return new AsmUtils(asmModel.getResourceSet()).all(EOperation.class)
                .filter(operation -> AsmUtils.isUnbound(operation) && operation.getEParameters().isEmpty()
                        && AsmUtils.annotatedAsTrue(operation, INITIALIZER_ANNOTATION_NAME))
                .map(AsmUtils::getOperationFQName)
                .collect(Collectors.toList());
    }
}
