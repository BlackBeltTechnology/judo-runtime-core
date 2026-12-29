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
import org.osgi.framework.BundleContext;
import org.osgi.framework.ServiceReference;
import org.osgi.service.component.ComponentConstants;
import org.osgi.service.component.ComponentContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.AccessibleObject;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.ListIterator;
import java.util.Map;
import java.util.Optional;
import java.util.function.Predicate;

/**
 * One component: its instance, the services it uses and the services it publishes.
 */
final class Component {

    private static final Logger log = LoggerFactory.getLogger(Component.class);

    private static final class Binding {

        private final Reference reference;
        private Method bind;
        private Method unbind;
        private Field field;
        private Service service;

        private Binding(final Reference reference) {
            this.reference = reference;
        }
    }

    private final ComponentDescriptor descriptor;
    private final ServiceRegistry registry;
    private final List<Binding> bindings;
    private final List<Service> ownServices = Collections.synchronizedList(new ArrayList<>());
    private final Constructor<?> constructor;
    private final Method activate;
    private final Method deactivate;

    private Map<String, Object> properties;
    private ComponentContext context;
    private Object instance;
    private Service published;

    /** Finds the class and every member, so that the start fails before the first component runs. */
    Component(final ComponentDescriptor descriptor, final ClassLoader loader, final ServiceRegistry registry) {
        this.descriptor = descriptor;
        this.registry = registry;
        this.bindings = descriptor.references().stream().map(Binding::new).toList();
        try {
            final Class<?> type = Class.forName(descriptor.implementation(), false, loader);
            constructor = accessible(type.getDeclaredConstructor());
            activate = lifecycleMethod(type, descriptor.activate(), "activate");
            deactivate = lifecycleMethod(type, descriptor.deactivate(), "deactivate");
            for (Binding binding : bindings) {
                final Reference reference = binding.reference;
                final Class<?> service = Class.forName(reference.type(), false, loader);
                binding.bind = reference.bind() == null ? null : bindMethod(type, reference.bind(), service);
                binding.unbind = reference.unbind() == null ? null : bindMethod(type, reference.unbind(), service);
                binding.field = reference.field() == null ? null : field(type, reference.field(), service);
            }
        } catch (ReflectiveOperationException | LinkageError e) {
            throw new IllegalStateException(e + " in component " + descriptor.name(), e);
        }
    }

    String getName() {
        return descriptor.name();
    }

    ComponentDescriptor getDescriptor() {
        return descriptor;
    }

    synchronized void start(final long id) {
        properties = new HashMap<>(descriptor.properties());
        properties.put(ComponentConstants.COMPONENT_NAME, descriptor.name());
        properties.put(ComponentConstants.COMPONENT_ID, id);
        context = OsgiApi.componentContext(descriptor.name(), properties, registry, ownServices::add);
        try {
            instance = constructor.newInstance();
            for (Binding binding : bindings) {
                find(binding).ifPresent(service -> bind(binding, service));
            }
            call(activate, null);
            if (!descriptor.interfaces().isEmpty()) {
                final Map<String, Object> serviceProperties = new HashMap<>(properties);
                serviceProperties.keySet().removeIf(name -> name.startsWith("."));
                published = registry.register(descriptor.interfaces(), instance, serviceProperties);
            }
        } catch (InvocationTargetException e) {
            release();
            throw new IllegalStateException("Component " + descriptor.name() + " cannot be created", e.getCause());
        } catch (ReflectiveOperationException | RuntimeException e) {
            release();
            throw new IllegalStateException("Component " + descriptor.name() + " cannot be started", e);
        }
    }

    synchronized void stop() {
        if (instance == null) {
            return;
        }
        if (published != null) {
            registry.unregister(published);
            published = null;
        }
        try {
            call(deactivate, null);
        } catch (RuntimeException e) {
            log.warn("Component {} failed to stop", descriptor.name(), e);
        }
        release();
    }

    private void release() {
        for (ListIterator<Binding> i = bindings.listIterator(bindings.size()); i.hasPrevious(); ) {
            unbind(i.previous());
        }
        List.copyOf(ownServices).forEach(registry::unregister);
        ownServices.clear();
        instance = null;
    }

    /** Sets a better service in the dynamic references. Not greedy references keep the service that they have. */
    synchronized void serviceAdded(final Service added) {
        if (instance == null) {
            return;
        }
        for (Binding binding : bindings) {
            if (binding.reference.dynamic() && (binding.service == null || binding.reference.greedy())
                    && added.getInterfaces().contains(binding.reference.type())) {
                find(binding).filter(best -> best != binding.service).ifPresent(best -> replace(binding, best));
            }
        }
    }

    synchronized void serviceRemoved(final Service removed) {
        if (instance == null) {
            return;
        }
        for (Binding binding : bindings) {
            if (binding.service == removed) {
                if (binding.reference.dynamic()) {
                    replace(binding, find(binding).orElse(null));
                } else {
                    log.warn("Component {} still uses the removed service {}", descriptor.name(), removed);
                }
            }
        }
    }

    /** References that Karaf would set again by a second activation of the component. */
    synchronized List<Reference> outdatedReferences() {
        return bindings.stream().filter(binding -> !binding.reference.dynamic() && binding.reference.greedy())
                .filter(binding -> find(binding).orElse(null) != binding.service)
                .map(binding -> binding.reference).toList();
    }

    private Optional<Service> find(final Binding binding) {
        return registry.find(binding.reference.type(), binding.reference.target());
    }

    /** The new service is set before the old one is taken away, as the specification requires. */
    private void replace(final Binding binding, final Service service) {
        final Service old = binding.service;
        if (service == null) {
            unbind(binding);
            return;
        }
        bind(binding, service);
        if (old != null) {
            callUnbind(binding, old);
        }
    }

    private void bind(final Binding binding, final Service service) {
        try {
            if (binding.field != null) {
                binding.field.set(instance, service.getInstance());
            }
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(e);
        }
        binding.service = service;
        call(binding.bind, service);
    }

    private void unbind(final Binding binding) {
        if (binding.service == null) {
            return;
        }
        final Service old = binding.service;
        binding.service = null;
        callUnbind(binding, old);
        try {
            if (binding.field != null && binding.reference.dynamic() && binding.field.get(instance) == old.getInstance()) {
                binding.field.set(instance, null);
            }
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(e);
        }
    }

    private void callUnbind(final Binding binding, final Service service) {
        try {
            call(binding.unbind, service);
        } catch (RuntimeException e) {
            log.warn("Component {} failed to release {}", descriptor.name(), service, e);
        }
    }

    private void call(final Method method, final Service service) {
        if (method == null) {
            return;
        }
        final Object[] arguments = Arrays.stream(method.getParameterTypes()).map(type -> argument(type, service)).toArray();
        try {
            method.invoke(instance, arguments);
        } catch (InvocationTargetException e) {
            throw new IllegalStateException(method.getName() + " of component " + descriptor.name() + " failed", e.getCause());
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(e);
        }
    }

    private Object argument(final Class<?> type, final Service service) {
        if (type == Map.class) {
            return service == null ? Collections.unmodifiableMap(properties) : service.getProperties();
        }
        if (service != null) {
            return type == ServiceReference.class ? OsgiApi.reference(descriptor.name(), service) : service.getInstance();
        }
        if (type.isAnnotation()) {
            return PropertyType.create(type, properties);
        }
        return type == BundleContext.class ? context.getBundleContext() : context;
    }

    private static Method lifecycleMethod(final Class<?> type, final String declared, final String defaultName) throws NoSuchMethodException {
        final List<Class<?>> supported = List.of(ComponentContext.class, BundleContext.class, Map.class);
        final Method method = method(type, declared == null ? defaultName : declared, parameters -> Arrays.stream(parameters)
                .allMatch(parameter -> supported.contains(parameter) || PropertyType.isSupported(parameter)));
        final boolean typed = declared == null && method == null
                && method(type, defaultName, parameters -> Arrays.stream(parameters).anyMatch(Class::isAnnotation)) != null;
        if (method == null && declared != null || typed) {
            throw new NoSuchMethodException(type.getName() + "." + (declared == null ? defaultName : declared) + " with parameters that the component bridge supports");
        }
        return method;
    }

    private static Method bindMethod(final Class<?> type, final String name, final Class<?> service) throws NoSuchMethodException {
        final Predicate<Class<?>[]> supported = parameters -> parameters.length > 0 && Arrays.stream(parameters)
                .allMatch(parameter -> parameter == ServiceReference.class || parameter == Map.class || parameter.isAssignableFrom(service));
        Method method = method(type, name, supported.and(parameters -> List.of(parameters).contains(service)));
        if (method == null) {
            method = method(type, name, supported);
        }
        if (method == null) {
            throw new NoSuchMethodException(type.getName() + "." + name + " with parameters that the component bridge supports");
        }
        return method;
    }

    private static Method method(final Class<?> type, final String name, final Predicate<Class<?>[]> parameters) {
        for (Class<?> t = type; t != null; t = t.getSuperclass()) {
            for (Method method : t.getDeclaredMethods()) {
                if (method.getName().equals(name) && !method.isBridge() && parameters.test(method.getParameterTypes())) {
                    return accessible(method);
                }
            }
        }
        return null;
    }

    private static Field field(final Class<?> type, final String name, final Class<?> service) throws NoSuchFieldException {
        for (Class<?> t = type; t != null; t = t.getSuperclass()) {
            for (Field field : t.getDeclaredFields()) {
                if (field.getName().equals(name) && field.getType().isAssignableFrom(service)
                        && !Modifier.isFinal(field.getModifiers()) && !Modifier.isStatic(field.getModifiers())) {
                    return accessible(field);
                }
            }
        }
        throw new NoSuchFieldException(type.getName() + "." + name + " that can hold a " + service.getName());
    }

    private static <T extends AccessibleObject> T accessible(final T member) {
        member.setAccessible(true);
        return member;
    }
}
