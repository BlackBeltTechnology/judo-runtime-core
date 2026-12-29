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

import hu.blackbelt.judo.runtime.core.component.bridge.ComponentDescriptor.Reference;
import hu.blackbelt.judo.runtime.core.component.bridge.ServiceRegistry.Service;
import org.osgi.framework.Constants;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Hashtable;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Predicate;
import java.util.jar.Manifest;
import java.util.stream.Collectors;

/**
 * Runs the Declarative Services components of an application without OSGi, from the descriptors that Karaf uses too.
 * <p>
 * The classpath does not change while the application runs, so there is one start for all components: a reference that
 * cannot be resolved then is an error. Karaf waits for the service without a message.
 */
public final class ComponentBridge {

    private static final Logger log = LoggerFactory.getLogger(ComponentBridge.class);

    private static final String MANIFEST = "META-INF/MANIFEST.MF";

    private final ServiceRegistry registry;
    private final List<Component> components = new ArrayList<>();
    private final List<Component> started = new CopyOnWriteArrayList<>();
    private final Map<String, Map<String, Object>> configurations;
    private final Set<String> usedConfigurations = new HashSet<>();
    private final List<ComponentDescriptor> withoutConfiguration = new ArrayList<>();

    /**
     * @param registry       contains the services of the platform that the components use
     * @param configurations properties by configuration name (PID): on Karaf the files {@code etc/<name>.cfg}. The name is the
     *                       {@code configurationPid} of the component, or the name of the component.
     */
    public ComponentBridge(final ServiceRegistry registry, final Map<String, Map<String, Object>> configurations) {
        this.registry = registry;
        this.configurations = Map.copyOf(configurations);
        registry.addListener(new ServiceRegistry.Listener() {
            @Override
            public void added(final Service service) {
                started.forEach(component -> component.serviceAdded(service));
            }

            @Override
            public void removed(final Service service) {
                started.forEach(component -> component.serviceRemoved(service));
            }
        });
    }

    /**
     * Reads the descriptors that the {@code Service-Component} header of the jars names. A component that requires a
     * configuration and does not have one is left out, as on Karaf: applications choose between components this way.
     *
     * @param manifests selects the jars by the URL of their manifest
     * @return number of components that will start
     * @throws IllegalStateException if a component cannot run in the bridge; the message lists all of them
     */
    public int scan(final ClassLoader loader, final Predicate<URL> manifests) throws IOException {
        final List<Component> found = new ArrayList<>();
        final List<RuntimeException> problems = new ArrayList<>();
        for (URL manifest : new LinkedHashSet<>(Collections.list(loader.getResources(MANIFEST)))) {
            if (manifests.test(manifest)) {
                for (URL descriptor : descriptors(manifest)) {
                    try {
                        final ComponentDescriptor read = configure(ComponentDescriptor.read(descriptor));
                        if (read != null) {
                            found.add(new Component(read, loader, registry));
                        }
                    } catch (RuntimeException e) {
                        problems.add(e);
                    }
                }
            }
        }
        if (!problems.isEmpty()) {
            final IllegalStateException exception = new IllegalStateException(problems.size() + " components cannot run without Karaf:"
                    + String.join("", problems.stream().map(problem -> "\n  " + problem.getMessage()).toList()));
            problems.forEach(exception::addSuppressed);
            throw exception;
        }
        components.addAll(found);
        return found.size();
    }

    private ComponentDescriptor configure(final ComponentDescriptor descriptor) {
        final String pid = descriptor.configurationPid();
        if (pid == null) {
            return descriptor;
        }
        final Map<String, Object> configuration = configurations.get(pid);
        if (configuration != null) {
            usedConfigurations.add(pid);
            final Map<String, Object> properties = new HashMap<>(configuration);
            properties.put(Constants.SERVICE_PID, pid);
            return descriptor.with(properties);
        }
        if (descriptor.configurationRequired()) {
            withoutConfiguration.add(descriptor);
            log.info("Component {} does not start: it has no configuration {}", descriptor.name(), pid);
            return null;
        }
        return descriptor;
    }

    private static List<URL> descriptors(final URL manifest) throws IOException {
        final String header;
        try (InputStream in = manifest.openStream()) {
            header = new Manifest(in).getMainAttributes().getValue("Service-Component");
        }
        final List<URL> descriptors = new ArrayList<>();
        if (header != null && !header.isBlank()) {
            final String root = manifest.toString().substring(0, manifest.toString().length() - MANIFEST.length());
            for (String path : header.split(",")) {
                if (path.contains("*")) {
                    throw new IllegalStateException("The component bridge does not support the pattern " + path.trim() + " in " + manifest);
                }
                descriptors.add(new URL(root + path.trim()));
            }
        }
        return descriptors;
    }

    /**
     * Starts all components, each one after the components that can provide its services. If one fails, the others are
     * stopped again.
     *
     * @throws IllegalStateException if a component fails or a mandatory reference cannot be resolved
     */
    public void start() {
        start(properties -> false);
    }

    /**
     * As {@link #start()}, but some components may stay out if a service they need is missing. Karaf leaves out every such
     * component without a message.
     *
     * @param optional selects these components by the properties in their descriptor
     */
    public void start(final Predicate<Map<String, Object>> optional) {
        final long begin = System.nanoTime();
        configurations.keySet().stream().filter(pid -> !usedConfigurations.contains(pid)).sorted()
                .forEach(pid -> log.warn("No component uses the configuration {}", pid));
        final Map<Component, Set<Component>> open = providersByComponent();
        try {
            while (!open.isEmpty()) {
                boolean progress = false;
                for (Component component : List.copyOf(open.keySet())) {
                    open.get(component).retainAll(open.keySet());
                    if (open.get(component).isEmpty() && missing(component).isEmpty()) {
                        start(component, open);
                        progress = true;
                    }
                }
                if (progress) {
                    continue;
                }
                // a component can register services that its descriptor does not name, so leaving one out is the last resort
                final boolean startable = open.keySet().stream().anyMatch(component -> missing(component).isEmpty());
                if (startable || !leaveOut(open, optional)) {
                    start(nextOfCycle(open), open);
                }
            }
            checkOutdated();
        } catch (RuntimeException | Error e) {
            stop();
            throw e;
        }
        log.info("{} components started in {} ms", started.size(), (System.nanoTime() - begin) / 1_000_000);
    }

    /** @return true if there was a component that is optional and can never start */
    private boolean leaveOut(final Map<Component, Set<Component>> open, final Predicate<Map<String, Object>> optional) {
        final List<Component> hopeless = open.keySet().stream()
                .filter(component -> optional.test(component.getDescriptor().properties()))
                .filter(component -> missing(component).stream().anyMatch(reference -> !isExpected(reference, component, open))).toList();
        hopeless.forEach(component -> log.debug("Component {} is left out, it needs {}", component.getName(),
                missing(component).stream().map(Reference::type).toList()));
        return open.keySet().removeAll(hopeless);
    }

    /** One of the components that have not started yet can provide the service. */
    private static boolean isExpected(final Reference reference, final Component component, final Map<Component, Set<Component>> open) {
        return open.keySet().stream().anyMatch(provider -> provider != component
                && provider.getDescriptor().interfaces().contains(reference.type()) && canProvide(provider, reference));
    }

    /** Stops the components in the reverse order of the start. */
    public void stop() {
        for (int i = started.size() - 1; i >= 0; i--) {
            started.get(i).stop();
        }
        started.clear();
    }

    /** Which components can provide a service for a component, by the descriptors. */
    private Map<Component, Set<Component>> providersByComponent() {
        final Map<String, List<Component>> byInterface = new LinkedHashMap<>();
        components.forEach(component -> component.getDescriptor().interfaces()
                .forEach(type -> byInterface.computeIfAbsent(type, t -> new ArrayList<>()).add(component)));
        final Map<Component, Set<Component>> providers = new LinkedHashMap<>();
        for (Component component : components) {
            final Set<Component> needed = new LinkedHashSet<>();
            component.getDescriptor().references().forEach(reference -> byInterface.getOrDefault(reference.type(), List.of()).stream()
                    .filter(provider -> provider != component && canProvide(provider, reference)).forEach(needed::add));
            providers.put(component, needed);
        }
        return providers;
    }

    private static boolean canProvide(final Component provider, final Reference reference) {
        return canProvide(provider.getDescriptor(), reference);
    }

    private static boolean canProvide(final ComponentDescriptor provider, final Reference reference) {
        final Hashtable<String, Object> properties = new Hashtable<>(provider.properties());
        properties.put("component.name", provider.name());
        return reference.target() == null || ServiceRegistry.parse(reference.target()).match(properties);
    }

    private void start(final Component component, final Map<Component, Set<Component>> open) {
        component.start(started.size());
        started.add(component);
        open.remove(component);
    }

    /** Every component waits for another one. One without missing services has to start before its optional services are there. */
    private Component nextOfCycle(final Map<Component, Set<Component>> open) {
        final List<Component> possible = open.keySet().stream().filter(component -> missing(component).isEmpty()).toList();
        if (possible.isEmpty()) {
            throw unresolved(open);
        }
        final Component next = possible.stream().filter(component -> waitsOnlyForDynamic(component, open)).findFirst().orElse(possible.get(0));
        log.debug("Component {} starts before the components it waits for: {}", next.getName(), open.get(next).stream().map(Component::getName).toList());
        return next;
    }

    /** Then the service can be set after the start. */
    private static boolean waitsOnlyForDynamic(final Component component, final Map<Component, Set<Component>> open) {
        return component.getDescriptor().references().stream().filter(reference -> !reference.dynamic())
                .noneMatch(reference -> open.get(component).stream()
                        .anyMatch(provider -> provider.getDescriptor().interfaces().contains(reference.type()) && canProvide(provider, reference)));
    }

    private List<Reference> missing(final Component component) {
        return component.getDescriptor().references().stream()
                .filter(reference -> !reference.optional() && registry.find(reference.type(), reference.target()).isEmpty()).toList();
    }

    /** Lists the references that nothing can provide. The other components only wait for these. */
    private IllegalStateException unresolved(final Map<Component, Set<Component>> open) {
        final List<String> causes = new ArrayList<>();
        final List<String> all = new ArrayList<>();
        for (Component component : open.keySet()) {
            for (Reference reference : missing(component)) {
                final String line = "\n  " + component.getName() + " needs " + reference.type() + (reference.target() == null ? "" : " " + reference.target())
                        + withoutConfiguration.stream().filter(provider -> provider.interfaces().contains(reference.type())
                                && canProvide(provider.with(Map.of(Constants.SERVICE_PID, provider.configurationPid())), reference))
                        .map(provider -> " (" + provider.name() + " has no configuration " + provider.configurationPid() + ")").collect(Collectors.joining());
                all.add(line);
                if (!isExpected(reference, component, open)) {
                    causes.add(line);
                }
            }
        }
        return new IllegalStateException(open.size() + " components cannot start, because services are missing:"
                + String.join("", causes.isEmpty() ? all : causes));
    }

    private void checkOutdated() {
        final List<String> problems = new ArrayList<>();
        started.forEach(component -> component.outdatedReferences().forEach(reference ->
                problems.add("\n  " + component.getName() + ": " + reference.type() + (reference.target() == null ? "" : " " + reference.target()))));
        if (!problems.isEmpty()) {
            throw new IllegalStateException("Services appeared after the components that use them had started. Karaf would start these components"
                    + " again, the component bridge cannot:" + String.join("", problems));
        }
    }
}
