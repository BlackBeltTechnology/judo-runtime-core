package hu.blackbelt.judo.runtime.core.component.bridge;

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

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.osgi.framework.ServiceReference;
import org.osgi.framework.ServiceRegistration;
import org.osgi.service.component.ComponentContext;

import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Dictionary;
import java.util.HashMap;
import java.util.Hashtable;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JNG-6054: components of an application run without OSGi, from their descriptors.
 */
class ComponentBridgeTest {

    private static final List<String> EVENTS = new ArrayList<>();

    @TempDir
    Path directory;

    private final Map<String, String> descriptors = new LinkedHashMap<>();
    private final ServiceRegistry registry = new ServiceRegistry();
    private final Map<String, Map<String, Object>> configurations = new HashMap<>();
    private ComponentBridge bridge;

    @BeforeEach
    void init() {
        EVENTS.clear();
    }

    public interface Greeter {
        String greet();
    }

    public static class Base implements Greeter {

        String name;
        Greeter greeter;
        Greeter field;

        protected void activate(final Map<String, Object> properties) {
            name = (String) properties.get("component.name");
            EVENTS.add("start " + name + (greeter == null && field == null ? "" : " with " + (field == null ? greeter : field).greet()));
        }

        protected void deactivate() {
            EVENTS.add("stop " + name);
        }

        void bind(final Greeter service, final Map<String, Object> properties) {
            greeter = service;
            EVENTS.add("bind " + properties.get("component.name"));
        }

        void unbind(final ServiceReference<Greeter> reference) {
            EVENTS.add("unbind " + reference.getProperty("component.name"));
        }

        @Override
        public String greet() {
            return name;
        }
    }

    public static class Failing extends Base {
        @Override
        protected void activate(final Map<String, Object> properties) {
            throw new IllegalArgumentException("no luck");
        }
    }

    /** Like the generated components of operations. */
    public static class Publisher {

        private ServiceRegistration<?> registration;

        public void activate(final ComponentContext context) {
            final Dictionary<String, Object> properties = new Hashtable<>();
            properties.put("operation.name", context.getProperties().get("operation"));
            final Supplier<String> function = () -> "result";
            registration = context.getBundleContext().registerService(Supplier.class.getName(), function, properties);
        }

        public void deactivate() {
            registration.unregister();
            assertThrows(IllegalStateException.class, registration::unregister);
            EVENTS.add("unregistered");
        }
    }

    public static class Configured {

        public enum Mode { FAST, SAFE }

        public @interface Config {
            String base_url();
            int retries();
            boolean enabled();
            long timeout();
            Mode mode();
            String[] admins();
            double factor__x();
            int[] ports();
            String server$_$name();
        }

        void activate(final ComponentContext context, final Config config) {
            EVENTS.add(String.join(" ", config.base_url(), "" + config.retries(), "" + config.enabled(), "" + config.timeout(), "" + config.mode(),
                    List.of(config.admins()).toString(), "" + config.factor__x(),
                    Arrays.toString(config.ports()), config.server$_$name(), (String) context.getProperties().get("service.pid")));
        }
    }

    /** Its property would be "ranking", not "value". */
    public static class SingleElement {

        public @interface Ranking {
            int value();
        }

        void activate(final Ranking ranking) {
            EVENTS.add("start " + ranking.value());
        }

        void activate(final String unrelated) {
            EVENTS.add(unrelated);
        }
    }

    public static class Unsupported {
        public void activate(final ComponentContext context) {
            context.getBundleContext().getServiceReference("anything");
        }
    }

    @Test
    void componentsStartAfterTheirServicesAndStopInReverseOrder() throws Exception {
        component("a", Base.class, reference("greeter", "field='field' target='(component.name=b)'"));
        component("b", Base.class, provide() + reference("greeter", "bind='bind' unbind='unbind' target='(component.name=c)'"));
        component("c", Base.class, provide());

        start();
        bridge.stop();

        assertEquals(List.of("start c", "bind c", "start b with c", "start a with b", "stop a", "stop b", "unbind c", "stop c"), EVENTS);
        assertTrue(registry.find(Greeter.class.getName(), null).isEmpty());
    }

    @Test
    void serviceOfThePlatformIsSelectedByTheFilter() throws Exception {
        final Greeter other = () -> "other";
        final Greeter mine = () -> "mine";
        registry.register(Greeter.class, other, Map.of("judo.model.name", "other", "service.ranking", 10));
        registry.register(Greeter.class, mine, Map.of("judo.model.name", "mine"));
        component("a", Base.class, reference("greeter", "field='field' target='(judo.model.name=mine)'"));
        component("b", Base.class, reference("greeter", "field='field'"));

        start();

        assertEquals(List.of("start a with mine", "start b with other"), EVENTS);
    }

    @Test
    void componentWaitsForTheServiceWithTheHighestRanking() throws Exception {
        registry.register(Greeter.class, () -> "platform", Map.of());
        component("a", Base.class, reference("greeter", "field='field' policy-option='greedy'"));
        component("b", Base.class, provide() + "<property name='service.ranking' type='Integer' value='5'/>");

        start();

        assertEquals(List.of("start b", "start a with b"), EVENTS);
    }

    @Test
    void optionalReferenceStaysEmpty() throws Exception {
        component("a", Base.class, reference("greeter", "field='field' cardinality='0..1'"));

        start();

        assertEquals(List.of("start a"), EVENTS);
    }

    @Test
    void onlyTheCausesOfMissingServicesAreReported() throws Exception {
        component("ok", Base.class, provide());
        component("a", Base.class, reference("greeter", "field='field' target='(component.name=b)'"));
        component("b", Base.class, provide() + reference("greeter", "field='field' target='(judo.model.name=missing)'"));

        final IllegalStateException e = assertThrows(IllegalStateException.class, this::start);

        assertEquals("2 components cannot start, because services are missing:\n  b needs " + Greeter.class.getName() + " (judo.model.name=missing)", e.getMessage());
        assertEquals(List.of("start ok", "stop ok"), EVENTS);
    }

    @Test
    void failingComponentStopsTheOthers() throws Exception {
        component("a", Base.class, provide());
        component("failing", Failing.class, reference("greeter", "bind='bind' unbind='unbind'"));

        final IllegalStateException e = assertThrows(IllegalStateException.class, this::start);

        assertEquals("Component failing cannot be started", e.getMessage());
        assertEquals("no luck", e.getCause().getCause().getMessage());
        assertEquals(List.of("start a", "bind a", "unbind a", "stop a"), EVENTS);
    }

    @Test
    void dynamicReferenceOfACycleIsSetAfterTheStart() throws Exception {
        component("a", Base.class, provide() + reference("greeter", "bind='bind' unbind='unbind' target='(component.name=b)'"));
        component("b", Base.class, provide() + reference("greeter", "bind='bind' unbind='unbind' cardinality='0..1' policy='dynamic' target='(component.name=a)'"));

        start();
        assertEquals(List.of("start b", "bind b", "start a with b", "bind a"), EVENTS);

        EVENTS.clear();
        bridge.stop();
        assertEquals(List.of("unbind a", "stop a", "unbind b", "stop b"), EVENTS);
    }

    /** Karaf starts the component again. Without a message it would work without the service. */
    @Test
    void staticReferenceOfACycleIsAnError() throws Exception {
        component("a", Base.class, provide() + reference("greeter", "field='field' target='(component.name=b)'"));
        component("b", Base.class, provide() + reference("greeter", "field='field' cardinality='0..1' policy-option='greedy' target='(component.name=a)'"));

        final IllegalStateException e = assertThrows(IllegalStateException.class, this::start);

        assertTrue(e.getMessage().endsWith("\n  b: " + Greeter.class.getName() + " (component.name=a)"), e.getMessage());
        assertEquals(List.of("start b", "start a with b", "stop a", "stop b"), EVENTS);
    }

    @Test
    void dynamicReferenceFollowsTheServicesAtRuntime() throws Exception {
        component("a", Base.class, reference("greeter", "bind='bind' unbind='unbind' cardinality='0..1' policy='dynamic' policy-option='greedy'"));
        component("reluctant", Base.class, reference("greeter", "bind='bind' cardinality='0..1' policy='dynamic'"));
        start();
        EVENTS.clear();

        final ServiceRegistry.Service first = registry.register(Greeter.class, () -> "1", Map.of("component.name", "first"));
        assertEquals(List.of("bind first", "bind first"), EVENTS);
        EVENTS.clear();
        registry.register(Greeter.class, () -> "2", Map.of("component.name", "second", "service.ranking", 1));
        assertEquals(List.of("bind second", "unbind first"), EVENTS);
        EVENTS.clear();
        registry.unregister(first);
        assertEquals(List.of("bind second"), EVENTS, "of the reluctant one");
    }

    @Test
    void componentPublishesServicesItself() throws Exception {
        final List<String> operations = new ArrayList<>();
        registry.addListener(new ServiceRegistry.Listener() {
            @Override
            public void added(final ServiceRegistry.Service service) {
                operations.add("+" + service.getProperties().get("operation.name") + " " + ((Supplier<?>) service.getInstance()).get());
            }

            @Override
            public void removed(final ServiceRegistry.Service service) {
                operations.add("-" + service.getProperties().get("operation.name"));
            }
        });
        component("a", Publisher.class, "<property name='operation' value='Model.Service#run'/>");

        start();
        bridge.stop();

        assertEquals(List.of("+Model.Service#run result", "-Model.Service#run"), operations);
        assertEquals(List.of("unregistered"), EVENTS);
    }

    @Test
    void unsupportedOsgiCallNamesTheMethodAndTheComponent() throws Exception {
        component("a", Unsupported.class, "");

        final IllegalStateException e = assertThrows(IllegalStateException.class, this::start);

        assertEquals("The component bridge does not support BundleContext.getServiceReference, called by a", e.getCause().getCause().getMessage());
    }

    @Test
    void everyComponentThatCannotRunIsReportedBeforeTheStart() throws Exception {
        component("ok", Base.class, "");
        descriptor("a", "<scr:component xmlns:scr='http://www.osgi.org/xmlns/scr/v1.3.0' name='a' factory='x'>" + implementation(Base.class) + "</scr:component>");
        descriptor("b", "<scr:component xmlns:scr='http://www.osgi.org/xmlns/scr/v1.3.0' name='b' configuration-pid='one two'>"
                + implementation(Base.class) + "</scr:component>");
        component("c", Base.class, reference("greeter", "bind='bind' cardinality='0..n'"));
        component("d", Base.class, reference("greeter", "bind='missing'"));
        component("e", Base.class, "<properties entry='e.properties'/>");
        component("f", Base.class, reference("greeter", "field='field' new-feature='1'"));
        component("g", Base.class, "<service scope='prototype'><provide interface='" + Greeter.class.getName() + "'/></service>");
        descriptor("h", "<scr:component xmlns:scr='http://www.osgi.org/xmlns/scr/v1.5.0' name='h'>" + implementation(Base.class) + "</scr:component>");
        descriptor("i", "<scr:component xmlns:scr='http://www.osgi.org/xmlns/scr/v1.3.0' name='i'><implementation class='missing.Type'/></scr:component>");

        component("j", SingleElement.class, "");

        final String message = assertThrows(IllegalStateException.class, this::start).getMessage();

        assertTrue(message.startsWith("10 components cannot run without Karaf:"), message);
        for (String text : List.of("factory of <component>", "several configurations: one two", "cardinality=\"0..n\" of <reference>",
                "Base.missing with parameters that the component bridge supports in component d", "<properties>", "new-feature of <reference>",
                "scope=\"prototype\" of <service>", "scr/v1.5.0", "missing.Type in component i",
                "SingleElement.activate with parameters that the component bridge supports")) {
            assertTrue(message.contains(text), text + " in " + message);
        }
        assertEquals(List.of(), EVENTS);
    }

    /** Many components do not name their configuration, and use it only if it is there. */
    @Test
    void configurationByTheNameOfTheComponentOverridesTheDescriptor() throws Exception {
        configurations.put("a", Map.of("operation", "configured"));
        final List<Object> operations = new ArrayList<>();
        registry.addListener(new ServiceRegistry.Listener() {
            @Override
            public void added(final ServiceRegistry.Service service) {
                operations.add(service.getProperties().get("operation.name"));
            }

            @Override
            public void removed(final ServiceRegistry.Service service) {
            }
        });
        for (String name : List.of("a", "b")) {
            component(name, Publisher.class, "<property name='operation' value='default'/>");
        }

        start();

        assertEquals(List.of("configured", "default"), operations);
    }

    /** Applications choose their scheduler this way. */
    @Test
    void componentWithoutItsRequiredConfigurationDoesNotStart() throws Exception {
        configurations.put("jobConfig", Map.of("scheduler.expression", "0 0 1 * * ?"));
        configured("job", "require", "jobConfig", Base.class, provide());
        configured("other", "require", "otherConfig", Base.class, provide());
        configured("ignoring", "ignore", "jobConfig", Base.class, provide());

        start();

        assertEquals(List.of("start job", "start ignoring"), EVENTS);
        assertEquals("job", greet("(scheduler.expression=*)"));
        assertEquals("job", greet("(service.pid=jobConfig)"));
        assertTrue(registry.find(Greeter.class.getName(), "(&(component.name=ignoring)(service.pid=*))").isEmpty());
    }

    @Test
    void missingConfigurationIsNamedIfItsServiceIsNeeded() throws Exception {
        configured("other", "require", "otherConfig", Base.class, provide());
        component("a", Base.class, reference("greeter", "field='field' target='(service.pid=otherConfig)'"));

        final IllegalStateException e = assertThrows(IllegalStateException.class, this::start);

        assertTrue(e.getMessage().endsWith("a needs " + Greeter.class.getName() + " (service.pid=otherConfig) (other has no configuration otherConfig)"), e.getMessage());
    }

    @Test
    void configurationOverridesTheFilterOfAReference() throws Exception {
        registry.register(Greeter.class, () -> "first", Map.of("name", "first"));
        registry.register(Greeter.class, () -> "second", Map.of("name", "second"));
        configurations.put("a", Map.of("greeter.target", "(name=second)"));
        component("a", Base.class, reference("greeter", "field='field' target='(name=first)'"));

        start();

        assertEquals(List.of("start a with second"), EVENTS);
    }

    @Test
    void typedConfiguration() throws Exception {
        configurations.put("a", Map.of("base.url", "http://a", "retries", "3", "enabled", "true", "timeout", 5, "mode", "SAFE",
                "admins", List.of("x", "y"), "factor_x", "1.5", "ports", new int[]{1, 2}, "server-name", "s"));
        configurations.put("b", Map.of("retries", "many"));
        component("a", Configured.class, "<property name='retries' type='Integer' value='1'/><property name='base.url' value='default'/>");
        component("c", Configured.class, "<property name='retries' type='Integer' value='1'/><property name='base.url' value='default'/><property name='admins' value='z'/>");

        start();
        assertEquals(List.of("http://a 3 true 5 SAFE [x, y] 1.5 [1, 2] s a", "default 1 false 0 null [z] 0.0 [] null null"), EVENTS);

        bridge.stop();
        component("b", Configured.class, "");
        final IllegalStateException e = assertThrows(IllegalStateException.class, this::start);
        assertEquals("Property retries has to be of type int, but it is 'many'", e.getCause().getMessage());
    }

    /** Generated components of operations that have a script instead of a Java implementation. */
    @Test
    void optionalComponentWithoutItsServiceIsLeftOut() throws Exception {
        component("a", Base.class, "<property name='operation.name' value='x'/>" + reference("greeter", "field='field' target='(component.name=nobody)'"));
        component("b", Base.class, "<property name='operation.name' value='y'/>" + provide() + reference("greeter", "field='field' target='(component.name=c)'"));
        component("c", Base.class, provide());

        start(properties -> properties.containsKey("operation.name"));

        assertEquals(List.of("start c", "start b with c"), EVENTS);
    }

    /** The descriptor of the publisher does not name the service that it registers when it starts. */
    @Test
    void optionalComponentIsNotLeftOutBeforeAllOthersHaveStarted() throws Exception {
        component("a", Base.class, "<property name='operation.name' value='x'/>" + provide()
                + "<reference name='published' interface='" + Supplier.class.getName() + "'/>");
        component("b", Publisher.class, "<property name='operation' value='y'/>" + reference("greeter", "cardinality='0..1'"));

        start(properties -> properties.containsKey("operation.name"));

        assertEquals("a", greet("(component.name=a)"));
    }

    @Test
    void componentThatNeedsALeftOutComponentIsAnError() throws Exception {
        component("a", Base.class, "<property name='operation.name' value='x'/>" + provide() + reference("greeter", "field='field' target='(component.name=nobody)'"));
        component("b", Base.class, reference("greeter", "field='field' target='(component.name=a)'"));

        final IllegalStateException e = assertThrows(IllegalStateException.class, () -> start(properties -> properties.containsKey("operation.name")));

        assertTrue(e.getMessage().endsWith("\n  b needs " + Greeter.class.getName() + " (component.name=a)"), e.getMessage());
    }

    @Test
    void propertyNamesOfTypes() {
        assertEquals(List.of("scheduler.expression", "a_b", "int", "a$b", "simple"),
                Stream.of("scheduler_expression", "a__b", "$int", "a$$b", "simple").map(PropertyType::propertyName).toList());
    }

    private String greet(final String filter) {
        return ((Greeter) registry.find(Greeter.class.getName(), filter).orElseThrow().getInstance()).greet();
    }

    @Test
    void onlyTheSelectedJarsAreRead() throws Exception {
        component("a", Base.class, "");
        write();
        bridge = new ComponentBridge(registry, Map.of());
        try (URLClassLoader loader = new URLClassLoader(new URL[]{directory.toUri().toURL()}, getClass().getClassLoader())) {
            assertEquals(0, bridge.scan(loader, manifest -> false));
        }
    }

    @Test
    void registryRejectsAnInstanceOfAnotherType() {
        assertThrows(IllegalArgumentException.class, () -> registry.register(List.of(Greeter.class.getName()), "text", Map.of()));
        final ServiceRegistry.Service service = registry.register(Greeter.class, () -> null, Map.of());
        assertNull(service.getProperties().get("missing"));
        assertTrue(registry.unregister(service));
        assertFalse(registry.unregister(service));
    }

    private void component(final String name, final Class<?> type, final String content) {
        descriptor(name, "<scr:component xmlns:scr='http://www.osgi.org/xmlns/scr/v1.3.0' name='" + name + "' immediate='true'"
                + (type == Publisher.class || type == Base.class || type == Failing.class ? " activate='activate' deactivate='deactivate'>" : ">")
                + implementation(type) + content + "</scr:component>");
    }

    private void configured(final String name, final String policy, final String pid, final Class<?> type, final String content) {
        descriptor(name, "<scr:component xmlns:scr='http://www.osgi.org/xmlns/scr/v1.3.0' name='" + name + "' configuration-policy='" + policy
                + "' configuration-pid='" + pid + "' modified='activate' activate='activate'>" + implementation(type) + content + "</scr:component>");
    }

    private void descriptor(final String name, final String xml) {
        descriptors.put("OSGI-INF/" + name + ".xml", xml);
    }

    private static String implementation(final Class<?> type) {
        return "<implementation class='" + type.getName() + "'/>";
    }

    private static String provide() {
        return "<service><provide interface='" + Greeter.class.getName() + "'/></service>";
    }

    private static String reference(final String name, final String attributes) {
        return "<reference name='" + name + "' interface='" + Greeter.class.getName() + "' " + attributes + "/>";
    }

    private void write() throws IOException {
        Files.createDirectories(directory.resolve("META-INF"));
        Files.createDirectories(directory.resolve("OSGI-INF"));
        Files.writeString(directory.resolve("META-INF/MANIFEST.MF"), "Manifest-Version: 1.0\nService-Component: " + String.join(",\n ", descriptors.keySet()) + "\n");
        for (Map.Entry<String, String> descriptor : descriptors.entrySet()) {
            Files.writeString(directory.resolve(descriptor.getKey()), descriptor.getValue());
        }
    }

    private void start() throws IOException {
        start(properties -> false);
    }

    private void start(final Predicate<Map<String, Object>> optional) throws IOException {
        write();
        final URLClassLoader loader = new URLClassLoader(new URL[]{directory.toUri().toURL()}, getClass().getClassLoader());
        bridge = new ComponentBridge(registry, configurations);
        bridge.scan(loader, manifest -> manifest.getPath().startsWith(directory.toString()));
        bridge.start(optional);
    }
}
