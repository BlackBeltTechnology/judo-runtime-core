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

import org.w3c.dom.Attr;
import org.w3c.dom.Element;
import org.w3c.dom.NamedNodeMap;
import org.w3c.dom.Node;
import org.xml.sax.SAXException;

import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.parsers.ParserConfigurationException;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.URL;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Declarative Services descriptor of one component. Everything that the bridge does not support is an error, also what
 * it does not know: a feature that is ignored would make the component behave differently than on Karaf.
 *
 * @param configurationPid      name of the configuration, null if the component ignores configurations
 * @param configurationRequired without a configuration the component does not start
 * @param activate   null if the descriptor does not name the method; then a method "activate" is used if there is one
 * @param deactivate null if the descriptor does not name the method; then a method "deactivate" is used if there is one
 */
record ComponentDescriptor(URL source, String name, String implementation, String configurationPid, boolean configurationRequired, String activate, String deactivate, Map<String, Object> properties,
                           List<String> interfaces, List<Reference> references) {

    /**
     * @param target  filter, or null
     * @param dynamic a service that appears after the activation is set in the running component
     * @param greedy  only for static references: Karaf activates the component again if a service appears
     */
    record Reference(String name, String type, String target, boolean optional, boolean dynamic, boolean greedy, String bind, String unbind, String field) {
    }

    /** Without influence, because configurations and service properties do not change while the application runs. */
    private static final Set<String> NO_INFLUENCE = Set.of("immediate", "modified", "updated", "field-option");

    static ComponentDescriptor read(final URL source) {
        final Element root;
        try (InputStream in = source.openStream()) {
            final DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
            factory.setNamespaceAware(true);
            factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
            root = factory.newDocumentBuilder().parse(in).getDocumentElement();
        } catch (IOException e) {
            throw new UncheckedIOException("Could not read " + source, e);
        } catch (SAXException | ParserConfigurationException e) {
            throw new IllegalStateException("Invalid component descriptor " + source, e);
        }
        final String namespace = root.getNamespaceURI() == null ? "" : root.getNamespaceURI();
        if (!root.getLocalName().equals("component") || !namespace.matches("http://www\\.osgi\\.org/xmlns/scr/v1\\.[0-4]\\.0")) {
            throw unsupported(source, "<" + root.getLocalName() + "> of " + namespace);
        }
        final Attributes attributes = new Attributes(source, root);
        attributes.only("enabled", "true");
        final String policy = attributes.oneOf("configuration-policy", "optional", "require", "ignore");
        final String pid = attributes.get("configuration-pid", "$").trim();
        if (pid.contains(" ")) {
            throw unsupported(source, "several configurations: " + pid);
        }
        final String activate = attributes.get("activate", null);
        final String deactivate = attributes.get("deactivate", null);
        final String declaredName = attributes.get("name", null);
        attributes.end();

        String implementation = null;
        final Map<String, Object> properties = new HashMap<>();
        final List<String> interfaces = new ArrayList<>();
        final List<Reference> references = new ArrayList<>();
        for (Element element : children(root)) {
            switch (element.getLocalName()) {
                case "implementation" -> implementation = new Attributes(source, element).single("class");
                case "property" -> property(source, element, properties);
                case "service" -> {
                    final Attributes service = new Attributes(source, element);
                    service.only("scope", "singleton");
                    service.only("servicefactory", "false");
                    service.end();
                    children(element).forEach(provide -> interfaces.add(new Attributes(source, provide).single("interface")));
                }
                case "reference" -> references.add(reference(source, element));
                default -> throw unsupported(source, "<" + element.getLocalName() + ">");
            }
        }
        if (implementation == null) {
            throw new IllegalStateException("No implementation class in " + source);
        }
        final String name = declaredName == null ? implementation : declaredName;
        return new ComponentDescriptor(source, name, implementation, policy.equals("ignore") ? null : pid.equals("$") ? name : pid, policy.equals("require"),
                activate, deactivate, properties, interfaces, references).with(Map.of());
    }

    /** The configuration overrides the properties of the descriptor. A property "reference.target" overrides the filter of the reference. */
    ComponentDescriptor with(final Map<String, Object> configuration) {
        final Map<String, Object> all = new HashMap<>(properties);
        all.putAll(configuration);
        final List<Reference> effective = references.stream().map(r -> r.name() != null && all.get(r.name() + ".target") instanceof String filter
                ? new Reference(r.name(), r.type(), filter, r.optional(), r.dynamic(), r.greedy(), r.bind(), r.unbind(), r.field()) : r).toList();
        return new ComponentDescriptor(source, name, implementation, configurationPid, configurationRequired, activate, deactivate,
                Map.copyOf(all), List.copyOf(interfaces), effective);
    }

    private static Reference reference(final URL source, final Element element) {
        final Attributes attributes = new Attributes(source, element);
        attributes.only("scope", "bundle");
        attributes.only("field-collection-type", "service");
        final String type = attributes.get("interface", null);
        final Reference reference = new Reference(attributes.get("name", type), type, attributes.get("target", null),
                attributes.oneOf("cardinality", "1..1", "0..1").equals("0..1"),
                attributes.oneOf("policy", "static", "dynamic").equals("dynamic"),
                attributes.oneOf("policy-option", "reluctant", "greedy").equals("greedy"),
                attributes.get("bind", null), attributes.get("unbind", null), attributes.get("field", null));
        attributes.end();
        return reference;
    }

    private static void property(final URL source, final Element element, final Map<String, Object> properties) {
        final Attributes attributes = new Attributes(source, element);
        final String name = attributes.get("name", null);
        final String type = attributes.get("type", "String");
        final String value = attributes.get("value", null);
        attributes.end();
        if (value == null && !type.equals("String")) {
            throw unsupported(source, "list of " + type + " in property " + name);
        }
        properties.put(name, value == null
                ? element.getTextContent().lines().map(String::trim).filter(line -> !line.isEmpty()).toArray(String[]::new)
                : switch (type) {
                    case "String" -> value;
                    case "Boolean" -> Boolean.valueOf(value);
                    case "Integer" -> Integer.valueOf(value);
                    case "Long" -> Long.valueOf(value);
                    case "Short" -> Short.valueOf(value);
                    case "Byte" -> Byte.valueOf(value);
                    case "Double" -> Double.valueOf(value);
                    case "Float" -> Float.valueOf(value);
                    default -> throw unsupported(source, "type " + type + " of property " + name);
                });
    }

    private static List<Element> children(final Element element) {
        final List<Element> children = new ArrayList<>();
        for (Node node = element.getFirstChild(); node != null; node = node.getNextSibling()) {
            if (node instanceof Element child) {
                children.add(child);
            }
        }
        return children;
    }

    private static IllegalStateException unsupported(final URL source, final String what) {
        return new IllegalStateException("The component bridge does not support " + what + " in " + source);
    }

    /** Every attribute has to be read, or to be known as one without influence. */
    private static final class Attributes {

        private final URL source;
        private final Element element;
        private final Map<String, String> open = new HashMap<>();

        private Attributes(final URL source, final Element element) {
            this.source = source;
            this.element = element;
            final NamedNodeMap attributes = element.getAttributes();
            for (int i = 0; i < attributes.getLength(); i++) {
                final Attr attribute = (Attr) attributes.item(i);
                if (attribute.getNamespaceURI() == null && !NO_INFLUENCE.contains(attribute.getName())) {
                    open.put(attribute.getName(), attribute.getValue());
                }
            }
        }

        private String get(final String name, final String defaultValue) {
            final String value = open.remove(name);
            return value == null ? defaultValue : value;
        }

        /** The first value is the default. */
        private String oneOf(final String name, final String... supported) {
            final String value = get(name, supported[0]);
            if (!List.of(supported).contains(value)) {
                throw unsupported(source, name + "=\"" + value + "\" of <" + element.getLocalName() + ">");
            }
            return value;
        }

        private void only(final String name, final String... supported) {
            oneOf(name, supported);
        }

        private String single(final String name) {
            final String value = get(name, null);
            end();
            return value;
        }

        private void end() {
            if (!open.isEmpty()) {
                throw unsupported(source, open.keySet().stream().sorted().findFirst().orElseThrow() + " of <" + element.getLocalName() + ">");
            }
        }
    }
}
