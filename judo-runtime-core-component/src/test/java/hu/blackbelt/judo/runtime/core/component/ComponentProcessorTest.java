package hu.blackbelt.judo.runtime.core.component;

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
import com.google.inject.Module;
import hu.blackbelt.judo.runtime.core.component.processor.ComponentProcessor;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.tools.Diagnostic;
import javax.tools.DiagnosticCollector;
import javax.tools.JavaCompiler;
import javax.tools.JavaFileObject;
import javax.tools.StandardJavaFileManager;
import javax.tools.ToolProvider;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JNG-6510: classes with OSGi annotations are compiled with the processor and run without OSGi.
 */
public class ComponentProcessorTest {

    public static final List<String> EVENTS = new ArrayList<>();
    private static final String EVENTS_ADD = ComponentProcessorTest.class.getName() + ".EVENTS.add(\"%s\");";

    public static Runnable registration;

    /** The generated components of the examples use and provide these. */
    public interface First extends Supplier<Object> {
    }

    public interface Second extends Supplier<Object> {
    }

    public static final class Client {
    }

    @TempDir
    Path directory;

    private final Map<String, Map<String, Object>> configurations = new HashMap<>();
    private final List<Path> sources = new ArrayList<>();
    private ApplicationModule application;

    @BeforeEach
    void init() {
        EVENTS.clear();
    }

    @Test
    void usedComponentsStartFirstAndStopLast() throws Exception {
        source("A", "@Component", "implements First", "@Reference Second second;" + event("A") + "public Object get() { return second; }");
        source("B", "@Component", "implements Second", event("B") + "public Object get() { return this; }");

        final Injector injector = start();
        assertSame(injector.getInstance(Second.class), injector.getInstance(First.class).get());
        application.stop();
        assertEquals(List.of("start B", "start A", "stop A", "stop B"), EVENTS);
    }

    /** With static references Karaf never starts such components. */
    @Test
    void componentsMayNeedEachOther() throws Exception {
        source("A", "@Component", "implements First", "private Second second; @Reference public void setSecond(Second s) { second = s; }" + event("A") + "public Object get() { return second; }");
        source("B", "@Component", "implements Second", "@Reference private First first;" + event("B") + "public Object get() { return first; }");

        final Injector injector = start();
        assertSame(injector.getInstance(First.class), injector.getInstance(First.class).<Second>get() instanceof Second second ? second.get() : null);
        assertEquals(List.of("start B", "start A"), EVENTS);
    }

    @Test
    void optionalReference() throws Exception {
        final String optional = "@Reference(cardinality = ReferenceCardinality.OPTIONAL, policy = ReferencePolicy.DYNAMIC, policyOption = ReferencePolicyOption.GREEDY) volatile Second second;";
        source("A", "@Component", "implements First", optional + "public Object get() { return second; }");
        assertEquals(null, start().getInstance(First.class).get());

        source("B", "@Component", "implements Second", "public Object get() { return this; }");
        assertTrue(start().getInstance(First.class).get() instanceof Second);

        source("C", "@Component", "implements Second", "public Object get() { return this; }");
        final IllegalStateException e = assertThrows(IllegalStateException.class, this::start);
        assertEquals("Components with missing services: 1\n  shop.A needs " + Second.class.getName() + ", but there are several: [shop.B, shop.C]", e.getMessage());
    }

    @Test
    void everyMissingServiceIsReportedBeforeTheStart() throws Exception {
        source("A", "@Component(service = {})", "implements First", "@Reference Second second;" + event("A") + "public Object get() { return null; }");
        source("B", "@Component(service = {})", "implements Second", "@Reference First first;" + event("B") + "public Object get() { return null; }");

        final IllegalStateException e = assertThrows(IllegalStateException.class, this::start);
        assertEquals("Components with missing services: 2\n  shop.A needs " + Second.class.getName() + "\n  shop.B needs " + First.class.getName(), e.getMessage());
        assertTrue(EVENTS.isEmpty());
    }

    @Test
    void failingComponentStopsTheOthers() throws Exception {
        source("A", "@Component", "implements First", event("A") + "public Object get() { return null; }");
        source("B", "@Component", "", "@Reference First first; @Activate void begin() throws Exception { throw new Exception(\"no luck\"); }");

        final IllegalStateException e = assertThrows(IllegalStateException.class, this::start);
        assertEquals("Component shop.B cannot start", e.getMessage());
        assertEquals("no luck", e.getCause().getMessage());
        assertEquals(List.of("start A", "stop A"), EVENTS);
    }

    @Test
    void propertiesOfAllServicesOfAType() throws Exception {
        source("A", "@Component(name = \"red\", property = {\"judo.model.name=shop\", \"size:Integer=3\", \"tags=x\", \"tags=y=z\", \"numbers:Long=1\", \"numbers:Long=2\"})",
                "implements First", "public Object get() { return null; }");
        source("B", "@Component", "implements First", "public Object get() { return null; }");

        start();
        final Map<String, Object> red = application.getAll(First.class).get(0).properties();
        assertEquals(List.of("red", "shop.B"), application.getAll(First.class).stream().map(service -> service.properties().get("component.name")).sorted().toList());
        assertEquals(3, red.get("size"));
        assertEquals("[x, y=z]", Arrays.toString((String[]) red.get("tags")));
        assertEquals("[1, 2]", Arrays.toString((long[]) red.get("numbers")));
    }

    @Test
    void configuration() throws Exception {
        source("A", "@Component(configurationPid = \"colors\", configurationPolicy = ConfigurationPolicy.REQUIRE)", "implements First",
                "@interface Config { String base_url() default \"none\"; int retries() default 5; String[] admins() default {}; boolean enabled(); }"
                        + "Object seen; @Activate void begin(Config c, java.util.Map<String, Object> all, org.osgi.service.component.ComponentContext context) {"
                        + "seen = c.base_url() + ' ' + c.retries() + ' ' + java.util.List.of(c.admins()) + ' ' + c.enabled() + ' ' + all.get(\"color\") + ' ' + context.getProperties().get(\"service.pid\"); }"
                        + "public Object get() { return seen; }");
        start();
        assertTrue(application.getAll(First.class).isEmpty());

        configurations.put("colors", Map.of("color", "red", "retries", "7", "admins", "x"));
        assertEquals("none 7 [x] false red colors", start().getInstance(First.class).get());

        configurations.put("colors", Map.of("retries", "many"));
        final IllegalStateException e = assertThrows(IllegalStateException.class, this::start);
        assertEquals("Component shop.A cannot start", e.getMessage());
        assertEquals("Property retries has to be of type int, but it is 'many'", e.getCause().getMessage());
    }

    @Test
    void missingConfigurationIsNamedIfItsServiceIsNeeded() throws Exception {
        source("A", "@Component(configurationPolicy = ConfigurationPolicy.REQUIRE)", "implements First", "public Object get() { return null; }");
        source("B", "@Component", "", "@Reference First first;");

        final IllegalStateException e = assertThrows(IllegalStateException.class, this::start);
        assertTrue(e.getMessage().endsWith("(shop.A has no configuration shop.A)"), e.getMessage());

        source("C", CLIENT + "@Component(configurationPolicy = ConfigurationPolicy.REQUIRE)", "", "");
        source("D", "@Component", "", "@Reference Client client;");
        final IllegalStateException registered = assertThrows(IllegalStateException.class, this::start);
        assertTrue(registered.getMessage().contains("(shop.C has no configuration shop.C)"), registered.getMessage());
    }

    @Test
    void filterMayOnlySelectTheModel() throws Exception {
        source("A", "@Component", "implements First", "public Object get() { return null; }");
        source("B", "@Component", "", "@Reference(target = \"(&(judo.model.name=shop)(type=composite))\") First first;");
        start();

        source("C", "@Component", "", "@Reference(target = \"(judo.model.name=other)\") First first;");
        final IllegalStateException e = assertThrows(IllegalStateException.class, this::start);
        assertEquals("The application has another model: (judo.model.name=other) for " + First.class.getName() + " in shop.C", e.getMessage());
    }

    /** As the real and the stub client of ParkHere. The configuration can change a property. */
    @Test
    void filterSelectsAComponentByItsProperties() throws Exception {
        source("A", "@Component(property = \"profile=real\")", "implements First", "public Object get() { return \"A\"; }");
        source("B", "@Component(property = \"profile=other\")", "implements First", "public Object get() { return \"B\"; }");
        source("C", "@Component", "implements Second", "@Reference(target = \"(profile=real)\") First real; @Reference(target = \"(profile=stub)\") First stub;"
                + "@Reference(target = \"(profile=none)\", cardinality = ReferenceCardinality.OPTIONAL) First none; public Object get() { return real.get() + \"\" + stub.get() + none; }");
        configurations.put("shop.B", Map.of("profile", "stub"));
        assertEquals("ABnull", start().getInstance(Second.class).get());
    }

    @Test
    void filterHasToSelectOneComponent() throws Exception {
        source("A", "@Component(property = \"color=red\")", "implements First", "public Object get() { return null; }");
        source("B", "@Component(property = \"color=red\")", "implements First", "public Object get() { return null; }");
        source("C", "@Component", "", "@Reference(target = \"(color=red)\") First red; @Reference(target = \"(color=blue)\") First blue;"
                + "@Reference(target = \"(color=red)\", cardinality = ReferenceCardinality.OPTIONAL) First some;");
        final String all = "[shop.A, shop.B]";
        final String first = "\n  shop.C needs " + First.class.getName() + " with ";
        assertEquals("Components with missing services: 3" + first + "(color=blue), selected of " + all + ": []" + first + "(color=red), selected of " + all + ": " + all
                + first + "(color=red), selected of " + all + ": " + all, assertThrows(IllegalStateException.class, this::start).getMessage());
    }

    /** A negation is true for each attribute that nobody compares. */
    @Test
    void filterWithAnotherAttributeIsAnErrorInANegationToo() throws Exception {
        source("A", "@Component(property = \"color=red\")", "implements First", "public Object get() { return null; }");
        source("B", "@Component", "", "@Reference(target = \"(&(judo.model.name=shop)(!(color=red)))\") First first;");
        final IllegalStateException e = assertThrows(IllegalStateException.class, this::start);
        assertTrue(e.getMessage().endsWith("(!(color=red))), selected of [shop.A]: []"), e.getMessage());
    }

    /** Karaf calls methods with these names without an annotation, also those of a base class. Other methods with the name are not meant. */
    @Test
    void lifecycleMethodsWithoutAnnotation() throws Exception {
        source("Base", "", "", "protected void deactivate() { " + EVENTS_ADD.formatted("stop") + " }");
        source("A", "@Component", "extends Base implements First", "void activate(java.util.Map<String, Object> all) { " + EVENTS_ADD.formatted("start") + " } void activate(String user) { } public Object get() { return null; }");

        start();
        application.stop();
        assertEquals(List.of("start", "stop"), EVENTS);
    }

    /** The names are One, Two and a. */
    @Test
    void referencesAreConnectedInTheOrderOfTheirNames() throws Exception {
        source("A", "@Component", "implements First, Second", "public Object get() { return null; }");
        source("B", "@Component", "", "@Reference void setTwo(First f) throws java.io.IOException { " + EVENTS_ADD.formatted("two") + " } @Reference void bindOne(Second s) { " + EVENTS_ADD.formatted("one") + " }"
                + "@Reference(name = \"a\") void three(First f) { " + EVENTS_ADD.formatted("a") + " }");
        start();
        assertEquals(List.of("one", "two", "a"), EVENTS);
    }

    @Test
    void exceptionsOfApplicationCodeNameTheComponent() throws Exception {
        source("A", "@Component", "implements First", "@Reference void bind(Second s) throws java.io.IOException { throw new java.io.IOException(\"closed\"); } public Object get() { return null; }");
        source("B", "@Component", "implements Second", "public B() throws java.io.IOException { } public Object get() { return null; }");
        final IllegalStateException e = assertThrows(IllegalStateException.class, this::start);
        assertEquals("Component shop.A cannot be connected: closed", e.getMessage() + ": " + e.getCause().getMessage());
    }

    @Test
    void errorOfOneStopDoesNotKeepTheOthersRunning() throws Exception {
        source("A", "@Component", "implements First", event("A") + "public Object get() { return null; }");
        source("B", "@Component", "implements Second", "@Reference First first; @Deactivate void end() { throw new AssertionError(); } public Object get() { return null; }");
        source("C", "@Component", "", "@Reference Second second; @Activate void begin() throws Exception { throw new Exception(\"no luck\"); }");
        assertEquals("Component shop.C cannot start", assertThrows(IllegalStateException.class, this::start).getMessage());
        assertEquals(List.of("start A", "stop A"), EVENTS);
    }

    @Test
    void defaultValuesOfTheLifecycleMethods() throws Exception {
        source("A", "@Component(property = \"component.name=wrong\")", "implements First", "@interface Start { String x() default \"start\"; int[] none() default {}; String _secret() default \"s\"; }"
                + "@interface Change { String x() default \"change\"; String y() default \"change\"; } @interface Stop { String x() default \"stop\"; }"
                + "@Deactivate void end(Stop s) { } @Modified void change(Change c) { } @Activate void begin(Start s, java.util.Map<String, Object> all) { seen = all.get(\".hidden\"); } Object seen;"
                + "public Object get() { return seen; }");
        configurations.put("shop.A", Map.of(".hidden", "password"));

        assertEquals("password", start().getInstance(First.class).get());
        final Map<String, Object> visible = application.getAll(First.class).get(0).properties();
        assertEquals("shop.A stop change", visible.get("component.name") + " " + visible.get("x") + " " + visible.get("y"));
        assertEquals(0, ((int[]) visible.get("none")).length);
        assertFalse(visible.containsKey(".hidden"));
    }

    @Test
    void nestedClassHasItsOwnGeneratedName() throws Exception {
        source("A", "", "", "@Component public static class B implements First { public Object get() { return null; } }");
        source("A_B", "@Component", "implements Second", "public Object get() { return null; }");
        start();
        assertEquals("shop.A$B", application.getAll(First.class).get(0).properties().get("component.name"));
    }

    /** Each error is at the element that causes it, and all are reported together. */
    @Test
    void whatNeedsKarafDoesNotCompile() throws Exception {
        source("A", "@Component(factory = \"f\")", "", "");
        source("B", "@Component", "", "@Reference java.util.List<First> all;");
        source("C", "@Component", "", "@Reference(cardinality = ReferenceCardinality.MULTIPLE) void add(First first) { }");
        source("D", "@Component", "", "@Activate void begin(org.osgi.framework.BundleContext context) { }");
        source("E", "@Component(property = \"size:Integer=many\")", "", "");
        source("F", "@Component", "", "@Reference void add(First first, java.util.Map<String, Object> properties) { }");
        source("G", "@Component", "", "@Reference(service = First.class) private org.osgi.framework.ServiceReference<First> first;");
        source("H", "@Component", "", "@Reference(bind = \"use\") First first; void use(First f) { }");
        source("I", "@Component", "", "@interface Config { Class<?> type() default Object.class; } @Activate void begin(Config c) { }");
        source("J", "@Component", "", "void activate(org.osgi.framework.BundleContext context) { }");

        final List<String> errors = compile().stream().map(error -> Path.of(error.getSource().toUri()).getFileName() + " " + error.getMessage(null)).sorted().toList();
        assertEquals(List.of("A.java Not supported without Karaf: factory of @Component",
                "B.java Not supported without Karaf: @Reference of type java.util.List",
                "C.java Not supported without Karaf: cardinality MULTIPLE of @Reference",
                "D.java Not supported without Karaf: Parameter org.osgi.framework.BundleContext of @Activate",
                "E.java Not supported without Karaf: Property of type Integer with the value many",
                "F.java Not supported without Karaf: @Reference of a method that does not have exactly one parameter",
                "G.java Not supported without Karaf: @Reference of type org.osgi.framework.ServiceReference for the service " + First.class.getCanonicalName(),
                "H.java Not supported without Karaf: bind of @Reference",
                "I.java Not supported without Karaf: type java.lang.Class<?> in a property type",
                "J.java Not supported without Karaf: Parameter org.osgi.framework.BundleContext of @Activate"), errors);
    }

    @Test
    void jarThatIsOnlyBuiltForKaraf() throws Exception {
        Files.createDirectories(directory.resolve("META-INF"));
        Files.writeString(directory.resolve("META-INF/MANIFEST.MF"), "Manifest-Version: 1.0\nService-Component: OSGI-INF/a.xml\n");
        final ApplicationModule module = new ApplicationModule("shop", Map.of());
        final URLClassLoader loader = new URLClassLoader(new URL[]{directory.toUri().toURL()}, null);

        final IllegalStateException e = assertThrows(IllegalStateException.class, () -> module.scan(loader, manifest -> true));
        assertTrue(e.getMessage().startsWith("Jars that are only built for Karaf, without Judo-Guice-Modules: 1\n"), e.getMessage());
    }

    /** As the activators of the messages: a service of the platform registers them, others use them. */
    @Test
    void componentRegistersADeclaredService() throws Exception {
        source("A", "@Component", "implements Second", "@Reference First first;" + event("A") + "public Object get() { return first.get() + \" \" + first.equals(first) + first.hashCode() % 1 + first; }");
        source("B", capability("@org.osgi.annotation.bundle.Capabilities(@org.osgi.annotation.bundle.Capability(%s))") + "@Component", "",
                event("B").replace("begin() {", "begin() { " + ComponentProcessorTest.class.getName() + ".registration.run();"));
        assertEquals(List.of(), compile());
        registration = () -> application.register(First.class, () -> "message");
        final Injector injector = Guice.createInjector(application);
        assertEquals(First.class.getName() + " is used before shop.B registers it", assertThrows(IllegalStateException.class, () -> injector.getInstance(First.class).get()).getMessage());
        application.start(injector);
        assertEquals("message true0" + First.class.getName() + " of shop.B", injector.getInstance(Second.class).get());
        assertEquals(List.of("start B", "start A"), EVENTS);
        application.stop();
        assertEquals(List.of("start B", "start A", "stop A", "stop B"), EVENTS);
    }

    @Test
    void declaredServiceThatIsNotRegistered() throws Exception {
        source("A", "@Component", "", "@Reference First first;");
        source("B", capability("@org.osgi.annotation.bundle.Capability(%s)") + "@Component", "", "");
        final IllegalStateException e = assertThrows(IllegalStateException.class, this::start);
        assertEquals("Component shop.B did not register " + First.class.getName() + ", which it declares with @Capability", e.getMessage());
    }

    @Test
    void severalComponentsRegisterTheSameService() throws Exception {
        source("A", "@Component", "", "@Reference First first;");
        source("B", capability("@org.osgi.annotation.bundle.Capability(%s)") + "@Component", "", "");
        source("C", capability("@org.osgi.annotation.bundle.Capability(%s)") + "@Component", "", "");
        assertEquals("Services that several components register: 1\n  " + First.class.getName() + ": [shop.B, shop.C]", assertThrows(IllegalStateException.class, this::start).getMessage());
    }

    /** Nobody uses the first one, a component provides the second one, the third name does not exist. */
    @Test
    void declaredServiceWithoutInfluence() throws Exception {
        source("A", capability("@org.osgi.annotation.bundle.Capability(%s)") + "@Component", "", "");
        source("B", capability("@org.osgi.annotation.bundle.Capability(%s)").replace("First", "Second") + "@Component", "implements Second", "public Object get() { return 1; }");
        source("C", "@Component", "", "@Reference Second second;");
        source("D", "@org.osgi.annotation.bundle.Capability(namespace = \"osgi.service\", attribute = \"objectClass=shop.Unknown\") @Component", "", "");
        assertEquals(1, start().getInstance(Second.class).get());
        application.register(First.class, () -> null);
    }

    /** As the Keycloak client of RackInspect. A class cannot have a stand-in, so A and C are connected after B is active. */
    @Test
    void componentRegistersAClassByItsBundleContext() throws Exception {
        source("A", "@Component", "implements First", "@Reference Client client;" + event("A") + "public Object get() { return client; }");
        source("B", CLIENT + "@Component", "", registers("registerService(Client.class, new Client(), context.getProperties()).unregister();")
                + "@Deactivate void end() { " + EVENTS_ADD.formatted("stop B") + " }");
        source("C", "@Component", "implements Second", "@Reference void setClient(Client c) { " + EVENTS_ADD.formatted("connect C") + " } @Reference First first;" + event("C") + "public Object get() { return first.get(); }");
        final Injector injector = start();
        assertTrue(injector.getInstance(Client.class) != null);
        assertSame(injector.getInstance(Client.class), injector.getInstance(Second.class).get());
        application.stop();
        assertEquals(List.of("start B", "start A", "connect C", "start C", "stop C", "stop A", "stop B"), EVENTS);
    }

    /** A and C need each other, and C calls A when it is activated. */
    @Test
    void componentWithARegisteredClassInACycle() throws Exception {
        source("A", "@Component", "implements First", "@Reference Client client; @Reference Second second;" + event("A") + "public Object get() { return client.getClass().getSimpleName(); }");
        source("B", CLIENT + "@Component", "", registers("registerService(Client.class, new Client(), null);"));
        source("C", "@Component", "implements Second", "@Reference First first; Object seen; @Activate void begin() { seen = first.get(); } public Object get() { return seen; }");
        assertEquals("Client", start().getInstance(Second.class).get());
        assertEquals(List.of("start B", "start A"), EVENTS);
    }

    @Test
    void componentRegistersAServiceInAnotherThread() throws Exception {
        source("A", "@Component", "implements Second", "@Reference First first;" + event("A") + "public Object get() { return first.get(); }");
        source("B", capability("@org.osgi.annotation.bundle.Capability(%s)") + "@Component", "",
                registers("getClass(); final org.osgi.framework.BundleContext bundle = context.getBundleContext(); new Thread(() -> " + ComponentProcessorTest.class.getName()
                        + ".later(() -> bundle.registerService(new String[]{First.class.getName(), \"shop.Undeclared\"}, (First) () -> \"late\", null))).start();"));
        assertEquals("late", start().getInstance(Second.class).get());
        assertEquals(List.of("start B", "registered", "start A"), EVENTS);
    }

    /** Called in another thread: the service comes when the start is already waiting for it. */
    public static void later(final Runnable register) {
        final Thread main = Thread.getAllStackTraces().keySet().stream().filter(thread -> thread.getName().equals("main")).findFirst().orElseThrow();
        while (main.getState() != Thread.State.TIMED_WAITING) {
            Thread.onSpinWait();
        }
        EVENTS.add("registered");
        register.run();
    }

    @Test
    void registeredServiceDoesNotCome() throws Exception {
        source("A", "@Component", "", "@Reference Client client;" + event("A"));
        source("B", CLIENT + "@Component", "", registers("hashCode();"));
        assertEquals(List.of(), compile());
        application.registrationTimeout = Duration.ofMillis(1);
        final Injector injector = Guice.createInjector(application);
        assertEquals("Component shop.B did not register " + Client.class.getName() + ", which it declares with @Capability",
                assertThrows(IllegalStateException.class, () -> application.start(injector)).getMessage());
        assertEquals(List.of("start B"), EVENTS);
    }

    @Test
    void otherMethodsOfTheContextNeedKaraf() throws Exception {
        source("A", "@Component", "", registers("getBundles();"));
        assertEquals("BundleContext.getBundles is not available without Karaf, called by shop.A", assertThrows(IllegalStateException.class, this::start).getCause().getMessage());
    }

    private static final String CLIENT = capability("@org.osgi.annotation.bundle.Capability(%s)").replace("First", "Client");

    private static String registers(final String call) {
        return "@Activate void begin(org.osgi.service.component.ComponentContext context) { " + EVENTS_ADD.formatted("start B") + " context.getBundleContext()." + call + " }";
    }

    private static String capability(final String annotation) {
        return annotation.formatted("namespace = \"osgi.service\", attribute = {\"objectClass:List<String>='" + First.class.getCanonicalName() + "'\"}, effective = \"active\"").replace("'", "\\\"") + " ";
    }

    private static String event(final String name) {
        final String add = ComponentProcessorTest.class.getName() + ".EVENTS.add(\"%s " + name + "\");";
        return "@Activate void begin() { " + add.formatted("start") + " } @Deactivate void end() { " + add.formatted("stop") + " }";
    }

    private void source(final String name, final String component, final String implement, final String body) throws Exception {
        final Path file = Files.createDirectories(directory.resolve("source")).resolve(name + ".java");
        Files.writeString(file, "package shop; import org.osgi.service.component.annotations.*; import " + ComponentProcessorTest.class.getName() + ".*;\n"
                + component + "\npublic class " + name + " " + implement + " { " + body + " }");
        sources.add(file);
    }

    private List<Diagnostic<? extends JavaFileObject>> compile() throws Exception {
        final Path classes = Files.createTempDirectory(directory, "classes");
        final JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        final DiagnosticCollector<JavaFileObject> diagnostics = new DiagnosticCollector<>();
        try (StandardJavaFileManager files = compiler.getStandardFileManager(null, null, null)) {
            final JavaCompiler.CompilationTask task = compiler.getTask(null, files, diagnostics,
                    List.of("-d", classes.toString(), "-cp", System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")), "-Ajudo.component.module=shop.ShopModule"),
                    null, files.getJavaFileObjectsFromPaths(sources));
            task.setProcessors(List.of(new ComponentProcessor()));
            task.call();
        }
        Files.createDirectories(classes.resolve("META-INF"));
        Files.writeString(classes.resolve("META-INF/MANIFEST.MF"), "Manifest-Version: 1.0\nJudo-Guice-Modules: shop.ShopModule\nService-Component: OSGI-INF/unused.xml\n");
        application = new ApplicationModule("shop", configurations);
        final List<Diagnostic<? extends JavaFileObject>> errors = diagnostics.getDiagnostics().stream().filter(d -> d.getKind() == Diagnostic.Kind.ERROR).toList();
        if (errors.isEmpty()) {
            application.scan(new URLClassLoader(new URL[]{classes.toUri().toURL()}, getClass().getClassLoader()), manifest -> manifest.getPath().startsWith(classes.toString()));
        }
        return errors;
    }

    private Injector start() throws Exception {
        assertEquals(List.of(), compile());
        final Injector injector = Guice.createInjector((Module) application);
        application.start(injector);
        return injector;
    }
}
