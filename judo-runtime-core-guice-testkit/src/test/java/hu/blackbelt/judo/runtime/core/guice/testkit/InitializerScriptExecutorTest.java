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
import hu.blackbelt.judo.dispatcher.api.Context;
import hu.blackbelt.judo.runtime.core.dispatcher.DefaultDispatcher;
import hu.blackbelt.judo.meta.asm.runtime.AsmModel;
import hu.blackbelt.judo.meta.asm.runtime.AsmUtils;
import hu.blackbelt.judo.meta.psm.runtime.PsmModel;
import hu.blackbelt.judo.meta.psm.service.UnboundOperation;
import hu.blackbelt.judo.runtime.core.dispatcher.DispatcherFunctionProvider;
import hu.blackbelt.judo.runtime.core.guice.JudoDefaultModule;
import hu.blackbelt.judo.runtime.core.guice.JudoModelLoader;
import hu.blackbelt.judo.runtime.core.guice.dispatcher.InitializerScriptExecutor;
import hu.blackbelt.judo.runtime.core.guice.dao.rdbms.hsqldb.JudoHsqldbModule;
import org.eclipse.emf.ecore.EOperation;
import org.hsqldb.jdbc.JDBCPool;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Function;

import static hu.blackbelt.judo.meta.psm.namespace.util.builder.NamespaceBuilders.newModelBuilder;
import static hu.blackbelt.judo.meta.psm.data.util.builder.DataBuilders.newOperationBodyBuilder;
import static hu.blackbelt.judo.meta.psm.service.util.builder.ServiceBuilders.newUnboundOperationBuilder;
import static hu.blackbelt.judo.meta.psm.service.util.builder.ServiceBuilders.newUnmappedTransferObjectTypeBuilder;
import static hu.blackbelt.judo.tatami.psm2asm.etl.Psm2Asm.Psm2AsmParameter.psm2AsmParameter;
import static hu.blackbelt.judo.tatami.psm2asm.etl.Psm2Asm.executePsm2AsmTransformation;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.arrayWithSize;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * JNG-6059: the initializer operations of a model run on start, through the real dispatcher and with real transactions.
 */
class InitializerScriptExecutorTest {

    private JdbcTemplate jdbc;
    private Injector injector;
    private final Map<EOperation, Function<Payload, Payload>> functions = new HashMap<>();

    @BeforeEach
    void init() throws Exception {
        final JudoModelLoader empty = JudoModelLoader.empty();
        final JudoModelLoader models = JudoModelLoader.builder()
                .asmModel(asmModel())
                .rdbmsModel(empty.getRdbmsModel())
                .measureModel(empty.getMeasureModel())
                .expressionModel(empty.getExpressionModel())
                .liquibaseModel(empty.getLiquibaseModel())
                .asm2rdbms(empty.getAsm2rdbms())
                .build();
        final JDBCPool dataSource = new JDBCPool();
        dataSource.setURL("jdbc:hsqldb:mem:" + UUID.randomUUID());
        jdbc = new JdbcTemplate(dataSource);
        jdbc.execute("create table done (name varchar(20))");
        injector = Guice.createInjector(
                JudoHsqldbModule.builder().dataSource(dataSource).build(),
                JudoDefaultModule.builder().judoModelLoader(models)
                        .dispatcherFunctionProvider(new DispatcherFunctionProvider() {
                            @Override
                            public Map<EOperation, Function<Payload, Payload>> getSdkFunctions() {
                                return functions;
                            }

                            @Override
                            public Map<EOperation, Function<Payload, Payload>> getScriptFunctions() {
                                return Map.of();
                            }
                        }).build());
        for (String name : List.of("first", "second", "third", "manual")) {
            implement(name, () -> insert(name));
        }
    }

    @Test
    void runsOnlyTheInitializersInTheOrderOfTheModel() {
        execute();
        assertThat(done(), contains("first", "second", "third"));
    }

    @Test
    void runsOnEveryStart() {
        execute();
        execute();
        assertThat(done(), contains("first", "second", "third", "first", "second", "third"));
    }

    @Test
    void failedInitializersAreRolledBackAndReportedAndTheOthersRun() {
        implement("first", () -> {
            insert("first");
            throw new IllegalArgumentException("no first");
        });
        implement("second", () -> {
            throw new NoClassDefFoundError("no second");
        });

        final IllegalStateException e = assertThrows(IllegalStateException.class, this::execute);

        assertThat(done(), contains("third"));
        assertThat(e.getMessage(), containsString("first"));
        assertThat(e.getMessage(), containsString("second"));
        assertThat(e.getMessage(), not(containsString("third")));
        assertThat(e.getCause(), notNullValue());
        assertThat(e.getSuppressed(), arrayWithSize(1));
    }

    @Test
    void initializerWithoutImplementationFailsTheStart() {
        functions.keySet().removeIf(operation -> operation.getName().equals("second"));

        final IllegalStateException e = assertThrows(IllegalStateException.class, this::execute);

        assertThat(e.getMessage(), containsString("second"));
        assertThat(done(), contains("first", "third"));
    }

    @Test
    void interruptedCallerWaitsForTheRunningInitializerAndTheOthersDoNotStart() {
        final Thread caller = Thread.currentThread();
        implement("first", () -> {
            caller.interrupt();
            LockSupport.parkNanos(TimeUnit.SECONDS.toNanos(10)); // ends when the executor passes the interruption on
            Thread.interrupted();
            insert("first");
        });

        assertThrows(IllegalStateException.class, this::execute);

        assertThat("the interruption is kept for the caller", Thread.interrupted(), equalTo(true));
        assertThat(done(), contains("first"));
    }

    @Test
    void contextIsNotSharedWithTheCallerOrTheOtherInitializers() {
        final Context context = injector.getInstance(Context.class);
        final String[] seenBySecond = {"not called"};
        final Object[] callerValue = new Object[1];
        implement("first", () -> {
            callerValue[0] = context.get("caller");
            context.put("left", "behind");
        });
        implement("second", () -> seenBySecond[0] = (String) context.get("left"));
        context.put("caller", "value");
        try {
            execute();

            assertThat(callerValue[0], nullValue());
            assertThat(seenBySecond[0], nullValue());
            assertThat(context.get("caller"), equalTo("value"));
            assertThat(context.get("left"), nullValue());
            assertThat("the thread of a web server would get it", inNewThread(() -> context.get(DefaultDispatcher.LOCALE_KEY)), nullValue());
        } finally {
            context.removeAll();
        }
    }

    private void execute() {
        injector.getInstance(InitializerScriptExecutor.class).execute();
    }

    private void implement(final String operationName, final Runnable body) {
        final AsmModel asmModel = injector.getInstance(AsmModel.class);
        new AsmUtils(asmModel.getResourceSet()).all(EOperation.class)
                .filter(operation -> operation.getName().equals(operationName))
                .forEach(operation -> functions.put(operation, payload -> {
                    body.run();
                    return Payload.empty();
                }));
    }

    private void insert(final String name) {
        jdbc.update("insert into done values (?)", name);
    }

    private List<String> done() {
        return jdbc.queryForList("select name from done", String.class);
    }

    private static Object inNewThread(final java.util.function.Supplier<Object> supplier) {
        return CompletableFuture.supplyAsync(supplier, command -> new Thread(command).start()).join();
    }

    private static AsmModel asmModel() throws Exception {
        final PsmModel psmModel = PsmModel.buildPsmModel().build();
        psmModel.addContent(newModelBuilder().withName("Model")
                .withElements(newUnmappedTransferObjectTypeBuilder().withName("Start")
                        .withOperations(operation("first", true), operation("manual", false), operation("second", true), operation("third", true))
                        .build())
                .build());
        final AsmModel asmModel = AsmModel.buildAsmModel().build();
        executePsm2AsmTransformation(psm2AsmParameter().psmModel(psmModel).asmModel(asmModel));
        return asmModel;
    }

    private static UnboundOperation operation(final String name, final boolean initializer) {
        return newUnboundOperationBuilder().withName(name).withInitializer(initializer)
                .withImplementation(newOperationBodyBuilder().withCustomImplementation(true).withStateful(true).build())
                .build();
    }
}
