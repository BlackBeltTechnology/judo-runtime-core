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

import org.osgi.framework.Constants;
import org.osgi.framework.Filter;
import org.osgi.framework.FrameworkUtil;
import org.osgi.framework.InvalidSyntaxException;

import java.util.Collection;
import java.util.Collections;
import java.util.Hashtable;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Services by interface name and properties: the ones of the platform, and the ones that components publish.
 */
public final class ServiceRegistry {

    /** What the platform does with the services of the application, for example with the functions of operations. */
    public interface Listener {

        void added(Service service);

        void removed(Service service);
    }

    public static final class Service {

        private final Set<String> interfaces;
        private final Map<String, Object> properties;
        private final Hashtable<String, Object> filterProperties;
        private final Object instance;

        private Service(final Set<String> interfaces, final Map<String, Object> properties, final Object instance) {
            this.interfaces = Collections.unmodifiableSet(interfaces);
            this.properties = Collections.unmodifiableMap(properties);
            this.filterProperties = new Hashtable<>(properties);
            this.instance = instance;
        }

        public Set<String> getInterfaces() {
            return interfaces;
        }

        /** The names are not case-sensitive. */
        public Map<String, Object> getProperties() {
            return properties;
        }

        public Object getInstance() {
            return instance;
        }

        public boolean matches(final String filter) {
            return filter == null || parse(filter).match(filterProperties);
        }

        private int ranking() {
            return properties.get(Constants.SERVICE_RANKING) instanceof Integer ranking ? ranking : 0;
        }

        @Override
        public String toString() {
            return interfaces + " " + instance.getClass().getName();
        }
    }

    private static final Map<String, Filter> FILTERS = new ConcurrentHashMap<>();

    private final Map<String, List<Service>> services = new ConcurrentHashMap<>();
    private final List<Listener> listeners = new CopyOnWriteArrayList<>();
    private final AtomicLong nextId = new AtomicLong(1);

    /** The listener also gets the services that are already registered. */
    public void addListener(final Listener listener) {
        services.values().stream().flatMap(List::stream).distinct().sorted((a, b) -> Long.compare(id(a), id(b))).forEach(listener::added);
        listeners.add(listener);
    }

    public <T> Service register(final Class<T> type, final T instance, final Map<String, Object> properties) {
        return register(List.of(type.getName()), instance, properties);
    }

    /**
     * @throws IllegalArgumentException if the instance does not have one of the types
     */
    public Service register(final Collection<String> interfaces, final Object instance, final Map<String, Object> properties) {
        final Set<String> types = new LinkedHashSet<>();
        collectTypes(instance.getClass(), types);
        for (String type : interfaces) {
            if (!types.contains(type)) {
                throw new IllegalArgumentException(instance.getClass().getName() + " is not a " + type);
            }
        }
        final Map<String, Object> all = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        all.putAll(properties);
        all.put(Constants.OBJECTCLASS, interfaces.toArray(String[]::new));
        all.put(Constants.SERVICE_ID, nextId.getAndIncrement());
        final Service service = new Service(new LinkedHashSet<>(interfaces), all, instance);
        service.interfaces.forEach(type -> services.computeIfAbsent(type, t -> new CopyOnWriteArrayList<>()).add(service));
        listeners.forEach(listener -> listener.added(service));
        return service;
    }

    /** @return false if the service is not registered any more */
    public boolean unregister(final Service service) {
        boolean removed = false;
        for (String type : service.interfaces) {
            removed |= services.getOrDefault(type, List.of()).remove(service);
        }
        if (removed) {
            listeners.forEach(listener -> listener.removed(service));
        }
        return removed;
    }

    /** The service with the highest ranking; the one that was registered first if there are several. */
    public Optional<Service> find(final String type, final String filter) {
        Service best = null;
        for (Service service : services.getOrDefault(type, List.of())) {
            if (service.matches(filter) && (best == null || service.ranking() > best.ranking())) {
                best = service;
            }
        }
        return Optional.ofNullable(best);
    }

    static Filter parse(final String filter) {
        return FILTERS.computeIfAbsent(filter, text -> {
            try {
                return FrameworkUtil.createFilter(text);
            } catch (InvalidSyntaxException e) {
                throw new IllegalArgumentException("Invalid filter " + text, e);
            }
        });
    }

    private static long id(final Service service) {
        return (Long) service.properties.get(Constants.SERVICE_ID);
    }

    private static void collectTypes(final Class<?> type, final Set<String> types) {
        if (type != null && types.add(type.getName())) {
            collectTypes(type.getSuperclass(), types);
            for (Class<?> i : type.getInterfaces()) {
                collectTypes(i, types);
            }
        }
    }
}
