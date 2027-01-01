package hu.blackbelt.judo.runtime.core.component.processor;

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

import hu.blackbelt.judo.runtime.core.component.PropertyType;

import javax.annotation.processing.AbstractProcessor;
import javax.annotation.processing.RoundEnvironment;
import javax.annotation.processing.SupportedAnnotationTypes;
import javax.annotation.processing.SupportedOptions;
import javax.lang.model.SourceVersion;
import javax.lang.model.element.AnnotationMirror;
import javax.lang.model.element.AnnotationValue;
import javax.lang.model.element.Element;
import javax.lang.model.element.ElementKind;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.Modifier;
import javax.lang.model.element.TypeElement;
import javax.lang.model.element.VariableElement;
import javax.lang.model.type.ArrayType;
import javax.lang.model.type.DeclaredType;
import javax.lang.model.type.TypeKind;
import javax.lang.model.type.TypeMirror;
import javax.lang.model.util.ElementFilter;
import javax.lang.model.util.Types;
import javax.tools.Diagnostic;
import java.io.IOException;
import java.io.Writer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Generates plain Java code from the OSGi annotations {@code @Component}, {@code @Reference}, {@code @Activate} and
 * {@code @Deactivate}: one {@code ApplicationComponent} for each component, in its package, and one
 * {@code ComponentModule} for the jar, with the name of the option {@value #MODULE}.
 * <p>
 * A service that a component registers itself when it is activated has to be declared with {@code @Capability}, as OSGi
 * demands it too.
 * <p>
 * What does not work without Karaf is an error of the compiler. Everything that only controls when a service appears or
 * disappears has no influence: policy, policyOption, immediate, unbind, updated, {@code @Modified}.
 */
@SupportedAnnotationTypes(ComponentProcessor.ANNOTATIONS + "Component")
@SupportedOptions(ComponentProcessor.MODULE)
public final class ComponentProcessor extends AbstractProcessor {

    static final String MODULE = "judo.component.module";
    static final String ANNOTATIONS = "org.osgi.service.component.annotations.";
    private static final String RUNTIME = "hu.blackbelt.judo.runtime.core.component.";
    private static final String BUNDLE = "org.osgi.annotation.bundle.";
    private static final Pattern OBJECT_CLASS = Pattern.compile("objectClass(?::List(?:<String>)?)?=\"?([^\"]*)\"?");
    private static final Set<String> COMPONENT_WITHOUT_INFLUENCE = Set.of("immediate", "xmlns");
    private static final Set<String> REFERENCE_WITHOUT_INFLUENCE = Set.of("name", "policy", "policyOption", "unbind", "updated", "fieldOption");

    /** The component is wrong. The others are still checked. */
    private static final class Unsupported extends RuntimeException {

        private final transient Element element;

        private Unsupported(final Element element, final String message) {
            super(message);
            this.element = element;
        }
    }

    private boolean generated;

    @Override
    public SourceVersion getSupportedSourceVersion() {
        return SourceVersion.latestSupported();
    }

    @Override
    public boolean process(final Set<? extends TypeElement> annotations, final RoundEnvironment round) {
        if (annotations.isEmpty()) {
            return false;
        }
        final String module = processingEnv.getOptions().get(MODULE);
        if (module == null || generated) {
            error(null, module == null ? "The option -A" + MODULE + "=<class to generate> is missing" : "Components in generated sources are not supported");
            return false;
        }
        generated = true;
        final List<String> components = new ArrayList<>();
        for (Element element : round.getElementsAnnotatedWith(annotations.iterator().next())) {
            try {
                components.add(component((TypeElement) element));
            } catch (Unsupported e) {
                error(e.element, e.getMessage());
            }
        }
        write(module, "import java.util.List;\n\n/** The components of this jar. */\npublic final class " + simple(module) + " extends " + RUNTIME + "ComponentModule {\n\n"
                + "    @Override\n    protected List<" + RUNTIME + "ApplicationComponent<?>> components() {\n        return List.of("
                + components.stream().sorted().map(name -> "\n                new " + name + "()").collect(Collectors.joining(",")) + ");\n    }\n}\n", null);
        return false;
    }

    private String component(final TypeElement type) {
        final Map<String, AnnotationValue> component = values(annotation(type, "Component"));
        final String implementation = type.getQualifiedName().toString();
        final StringBuilder declaration = new StringBuilder();
        final StringBuilder connect = new StringBuilder();
        String pid = null;
        String policy = "OPTIONAL";
        final Map<String, List<Object>> properties = new LinkedHashMap<>();
        final StringBuilder lifecycle = new StringBuilder();
        // a later default value replaces an earlier one, in this order
        lifecycle(type, "Activate", properties).ifPresent(lifecycle::append);
        ElementFilter.methodsIn(type.getEnclosedElements()).stream().filter(method -> annotation(method, "Modified") != null)
                .flatMap(method -> method.getParameters().stream()).forEach(parameter -> defaults(parameter, properties));
        lifecycle(type, "Deactivate", properties).ifPresent(lifecycle::append);
        for (ExecutableElement constructor : ElementFilter.constructorsIn(type.getEnclosedElements())) {
            if (annotation(constructor, "Activate") != null) {
                throw new Unsupported(constructor, "@Activate of a constructor");
            }
        }
        String name = processingEnv.getElementUtils().getBinaryName(type).toString();
        Collection<TypeMirror> services = type.getInterfaces().stream().map(TypeMirror.class::cast).toList();
        for (Map.Entry<String, AnnotationValue> attribute : component.entrySet()) {
            final Object value = attribute.getValue().getValue();
            switch (attribute.getKey()) {
                case "name" -> name = (String) value;
                case "service" -> services = list(value).stream().map(TypeMirror.class::cast).toList();
                case "configurationPolicy" -> policy = value.toString();
                case "configurationPid" -> pid = single(type, "configurationPid", value);
                case "property" -> properties(type, list(value), properties);
                default -> {
                    if (!COMPONENT_WITHOUT_INFLUENCE.contains(attribute.getKey())) {
                        throw new Unsupported(type, attribute.getKey() + " of @Component");
                    }
                }
            }
        }
        for (AnnotationMirror other : type.getAnnotationMirrors()) {
            if (other.getAnnotationType().asElement().getAnnotationMirrors().stream().anyMatch(meta -> meta.getAnnotationType().toString().equals(ANNOTATIONS + "ComponentPropertyType"))) {
                throw new Unsupported(type, other + " as a property type");
            }
        }
        properties.forEach((property, value) -> declaration.append("        property(").append(literal(property)).append(", ").append(value(value)).append(");\n"));
        if (!policy.equals("IGNORE")) {
            declaration.append("        configuration(").append(literal(pid == null || pid.equals("$") ? name : pid)).append(", ").append(policy.equals("REQUIRE")).append(");\n");
        }
        services.forEach(service -> declaration.append("        provides(").append(erased(service)).append(".class);\n"));
        registered(type).forEach(service -> declaration.append("        registers(").append(service).append(".class);\n"));
        type.getEnclosedElements().stream().filter(member -> annotation(member, "Reference") != null).sorted(Comparator.comparing(ComponentProcessor::referenceName))
                .forEach(member -> reference(type, member, declaration, connect));
        final String generatedName = processingEnv.getElementUtils().getBinaryName(type) + "_Component";
        write(generatedName, "/** Generated from the OSGi annotations of {@link " + implementation + "}. */\n@SuppressWarnings({\"unchecked\", \"rawtypes\", \"deprecation\"})\n"
                + "public final class " + simple(generatedName) + " extends " + RUNTIME + "ApplicationComponent<" + implementation + "> {\n\n"
                + "    public " + simple(generatedName) + "() {\n        super(" + literal(name) + ");\n" + declaration + "    }\n\n"
                + "    @Override\n    protected " + implementation + " create() throws Exception {\n        return new " + implementation + "();\n    }\n"
                + (connect.isEmpty() ? "" : "\n    @Override\n    protected void connect(final " + implementation + " component, final Services services) throws Exception {\n" + connect + "    }\n")
                + lifecycle.toString().replace("$TYPE$", implementation) + "}\n", type);
        return generatedName;
    }

    /** The annotated method, or as on Karaf the method that has the name of the event, also if a base class declares it. */
    private Optional<String> lifecycle(final TypeElement type, final String annotation, final Map<String, List<Object>> properties) {
        final String event = annotation.toLowerCase(Locale.ROOT);
        List<ExecutableElement> methods = ElementFilter.methodsIn(type.getEnclosedElements()).stream().filter(method -> annotation(method, annotation) != null).toList();
        if (methods.isEmpty()) {
            methods = ElementFilter.methodsIn(processingEnv.getElementUtils().getAllMembers(type)).stream()
                    .filter(method -> method.getSimpleName().contentEquals(event) && method.getParameters().stream().allMatch(this::isLifecycleParameter)).toList();
        }
        if (methods.size() > 1) {
            throw new Unsupported(methods.get(1), "several methods for @" + annotation);
        }
        return methods.stream().findFirst().map(method -> lifecycle(method, event, properties));
    }

    private boolean isLifecycleParameter(final VariableElement parameter) {
        final String type = erased(parameter.asType());
        return isAnnotationType(parameter) || type.startsWith("org.osgi.") || type.equals("java.util.Map") || type.equals("int") || type.equals("java.lang.Integer");
    }

    private boolean isAnnotationType(final VariableElement parameter) {
        final Element type = processingEnv.getTypeUtils().asElement(parameter.asType());
        return type != null && type.getKind() == ElementKind.ANNOTATION_TYPE;
    }

    private String lifecycle(final ExecutableElement method, final String event, final Map<String, List<Object>> properties) {
        visible(method);
        final List<String> arguments = new ArrayList<>();
        for (VariableElement parameter : method.getParameters()) {
            final String type = erased(parameter.asType());
            if (isAnnotationType(parameter)) {
                defaults(parameter, properties);
                arguments.add("properties(" + type + ".class)");
            } else if (type.equals("java.util.Map")) {
                arguments.add("(java.util.Map) properties()");
            } else if (type.equals("org.osgi.service.component.ComponentContext")) {
                arguments.add("context()");
            } else {
                throw new Unsupported(parameter, "Parameter " + type + " of @" + Character.toUpperCase(event.charAt(0)) + event.substring(1));
            }
        }
        return "\n    @Override\n    protected void " + event + "(final $TYPE$ component) throws Exception {\n        component." + method.getSimpleName()
                + "(" + String.join(", ", arguments) + ");\n    }\n";
    }

    /** The default values of an annotation type are properties of the component. */
    private void defaults(final VariableElement parameter, final Map<String, List<Object>> properties) {
        if (!isAnnotationType(parameter)) {
            return;
        }
        final Element type = processingEnv.getTypeUtils().asElement(parameter.asType());
        for (Element member : type.getEnclosedElements()) {
            if (member.getSimpleName().contentEquals("PREFIX_") || member.getSimpleName().contentEquals("value")) {
                throw new Unsupported(member, member.getSimpleName() + " of a property type");
            }
        }
        for (ExecutableElement method : ElementFilter.methodsIn(type.getEnclosedElements())) {
            final TypeMirror element = element(method.getReturnType());
            if (element.getKind() == TypeKind.CHAR || !element.getKind().isPrimitive() && !isText(element)) {
                throw new Unsupported(method, "type " + element + " in a property type");
            }
            if (method.getDefaultValue() != null) {
                final Object value = method.getDefaultValue().getValue();
                final List<Object> values = new ArrayList<>(list(value).stream()
                        .map(v -> v instanceof VariableElement constant ? constant.getSimpleName().toString() : v).toList());
                if (value instanceof List<?>) {
                    values.add(0, element);
                }
                properties.put(PropertyType.propertyName(method.getSimpleName().toString()), values);
            }
        }
    }

    private static TypeMirror element(final TypeMirror type) {
        return type instanceof ArrayType array ? array.getComponentType() : type;
    }

    /** The value of an enum is its name. */
    private boolean isText(final TypeMirror type) {
        final Element element = processingEnv.getTypeUtils().asElement(type);
        return element != null && (element.getKind() == ElementKind.ENUM || ((TypeElement) element).getQualifiedName().contentEquals("java.lang.String"));
    }

    /** {@code name=value} or {@code name:Type=value}. A name that is repeated is a list. */
    private void properties(final TypeElement type, final List<Object> declared, final Map<String, List<Object>> properties) {
        final Map<String, List<Object>> own = new LinkedHashMap<>();
        for (Object text : declared) {
            final int equals = text.toString().indexOf('=');
            if (equals < 1) {
                throw new Unsupported(type, "Invalid property " + text);
            }
            final String[] key = text.toString().substring(0, equals).split(":", 2);
            own.computeIfAbsent(key[0].trim(), k -> new ArrayList<>()).add(convert(type, key.length == 1 ? "String" : key[1].trim(), text.toString().substring(equals + 1)));
        }
        properties.putAll(own);
    }

    private static Object convert(final TypeElement type, final String name, final String value) {
        try {
            return switch (name) {
                case "String" -> value;
                case "Boolean" -> Boolean.valueOf(value);
                case "Integer" -> Integer.valueOf(value);
                case "Long" -> Long.valueOf(value);
                case "Double" -> Double.valueOf(value);
                case "Float" -> Float.valueOf(value);
                case "Short" -> Short.valueOf(value);
                case "Byte" -> Byte.valueOf(value);
                default -> throw new Unsupported(type, "Property of type " + name);
            };
        } catch (NumberFormatException e) {
            throw new Unsupported(type, "Property of type " + name + " with the value " + value);
        }
    }

    /** Several values are a String[] or an array of a primitive type, as on Karaf. */
    private String value(final List<Object> values) {
        if (values.get(0) instanceof TypeMirror type) {
            return array(isText(type) ? "String" : type.toString(), values.subList(1, values.size()));
        }
        if (values.size() == 1) {
            return literal(values.get(0));
        }
        final Object first = values.get(0);
        return array(first instanceof String ? "String"
                : processingEnv.getTypeUtils().unboxedType(processingEnv.getElementUtils().getTypeElement(first.getClass().getName()).asType()).toString(), values);
    }

    private String array(final String type, final List<Object> elements) {
        return "new " + type + "[]{" + elements.stream().map(this::literal).collect(Collectors.joining(", ")) + "}";
    }

    /** Karaf connects the references in the order of their names. */
    private static String referenceName(final Element member) {
        final AnnotationValue name = values(annotation(member, "Reference")).get("name");
        final String own = member.getSimpleName().toString();
        return name != null ? name.getValue().toString() : member instanceof ExecutableElement ? own.replaceFirst("^(bind|set|add)(?=.)", "") : own;
    }

    private void reference(final TypeElement type, final Element member, final StringBuilder declaration, final StringBuilder connect) {
        final Map<String, AnnotationValue> reference = values(annotation(member, "Reference"));
        final TypeMirror declared;
        if (member instanceof ExecutableElement method) {
            visible(method);
            if (method.getParameters().size() != 1) {
                throw new Unsupported(member, "@Reference of a method that does not have exactly one parameter");
            }
            declared = method.getParameters().get(0).asType();
        } else {
            if (member.getModifiers().contains(Modifier.FINAL) || member.getModifiers().contains(Modifier.STATIC)) {
                throw new Unsupported(member, "@Reference of a final or static field");
            }
            declared = member.asType();
        }
        final Types types = processingEnv.getTypeUtils();
        TypeMirror selected = declared;
        String filter = null;
        boolean optional = false;
        for (Map.Entry<String, AnnotationValue> attribute : reference.entrySet()) {
            final Object value = attribute.getValue().getValue();
            switch (attribute.getKey()) {
                case "service" -> selected = (TypeMirror) value;
                case "target" -> filter = value.toString().isEmpty() ? null : value.toString();
                case "cardinality" -> {
                    if (!Set.of("OPTIONAL", "MANDATORY").contains(value.toString())) {
                        throw new Unsupported(member, "cardinality " + value + " of @Reference");
                    }
                    optional = value.toString().equals("OPTIONAL");
                }
                default -> {
                    if (!REFERENCE_WITHOUT_INFLUENCE.contains(attribute.getKey())) {
                        throw new Unsupported(member, attribute.getKey() + " of @Reference");
                    }
                }
            }
        }
        if (declared.getKind() == TypeKind.ERROR) {
            throw new Unsupported(null, "Unknown type " + declared + " of " + type.getQualifiedName() + "." + member.getSimpleName());
        }
        final String service = erased(selected);
        if (!types.isAssignable(types.erasure(selected), types.erasure(declared))) {
            throw new Unsupported(member, "@Reference of type " + erased(declared) + " for the service " + service);
        }
        if (declared.getKind() != TypeKind.DECLARED || service.startsWith("java.util.") && !service.startsWith("java.util.function.") || service.startsWith("org.osgi.framework.Service")
                || service.equals("org.osgi.service.component.ComponentServiceObjects")) {
            throw new Unsupported(member, "@Reference of type " + service);
        }
        declaration.append("        ").append(optional ? "mayUse(" : "uses(").append(service).append(".class, ").append(filter == null ? "null" : literal(filter)).append(");\n");
        final String key = service + ".class" + (filter == null ? "" : ", " + literal(filter));
        final String get = "services.get(" + key + ")";
        final String set = member instanceof ExecutableElement ? "component." + member.getSimpleName() + "(" + get + ")"
                : member.getModifiers().contains(Modifier.PRIVATE) ? "set(component, " + type.getQualifiedName() + ".class, " + literal(member.getSimpleName().toString()) + ", " + get + ")"
                : "component." + member.getSimpleName() + " = " + get;
        connect.append(optional ? "        if (services.has(" + key + ")) {\n            " + set + ";\n        }\n" : "        " + set + ";\n");
    }

    /**
     * {@code @Capability(namespace = "osgi.service", attribute = "objectClass=...")} says which services the component
     * registers itself. The annotation is only documentation for the resolver of OSGi, so an unknown name is no error.
     */
    private List<String> registered(final TypeElement type) {
        return type.getAnnotationMirrors().stream().flatMap(annotation -> switch (annotation.getAnnotationType().toString()) {
            case BUNDLE + "Capability" -> Stream.of(annotation);
            case BUNDLE + "Capabilities" -> elements(annotation, "value").map(AnnotationMirror.class::cast);
            default -> Stream.empty();
        }).filter(capability -> elements(capability, "namespace").anyMatch("osgi.service"::equals))
                .flatMap(capability -> elements(capability, "attribute")).map(attribute -> OBJECT_CLASS.matcher(attribute.toString())).filter(Matcher::matches)
                .flatMap(names -> Stream.of(names.group(1).trim().split("\\s*,\\s*")))
                .map(name -> processingEnv.getElementUtils().getTypeElement(name.replace('$', '.')))
                .filter(Objects::nonNull).map(service -> erased(service.asType())).distinct().toList();
    }

    /** Empty if the attribute is not set. */
    private static Stream<Object> elements(final AnnotationMirror annotation, final String attribute) {
        final AnnotationValue value = values(annotation).get(attribute);
        return value == null ? Stream.empty() : list(value.getValue()).stream();
    }

    private static void visible(final ExecutableElement method) {
        if (method.getModifiers().contains(Modifier.PRIVATE)) {
            throw new Unsupported(method, "private method " + method.getSimpleName());
        }
    }

    private static String single(final Element element, final String attribute, final Object value) {
        final List<Object> values = list(value);
        if (values.size() > 1) {
            throw new Unsupported(element, "several values of " + attribute);
        }
        return values.isEmpty() ? null : values.get(0).toString();
    }

    private static List<Object> list(final Object value) {
        return value instanceof List<?> list ? list.stream().map(v -> ((AnnotationValue) v).getValue()).toList() : List.of(value);
    }

    private static AnnotationMirror annotation(final Element element, final String name) {
        return element.getAnnotationMirrors().stream()
                .filter(annotation -> ((TypeElement) annotation.getAnnotationType().asElement()).getQualifiedName().contentEquals(ANNOTATIONS + name)).findFirst().orElse(null);
    }

    /** Only the attributes that are written in the source. */
    private static Map<String, AnnotationValue> values(final AnnotationMirror annotation) {
        final Map<String, AnnotationValue> values = new LinkedHashMap<>();
        annotation.getElementValues().forEach((method, value) -> values.put(method.getSimpleName().toString(), value));
        return values;
    }

    private String erased(final TypeMirror type) {
        final TypeMirror erased = processingEnv.getTypeUtils().erasure(type);
        return erased instanceof DeclaredType declared ? ((TypeElement) declared.asElement()).getQualifiedName().toString() : erased.toString();
    }

    private String literal(final Object value) {
        return processingEnv.getElementUtils().getConstantExpression(value);
    }

    private static String simple(final String name) {
        return name.substring(name.lastIndexOf('.') + 1);
    }

    private void write(final String name, final String content, final Element source) {
        final String header = name.contains(".") ? "package " + name.substring(0, name.lastIndexOf('.')) + ";\n\n" : "";
        try (Writer writer = (source == null ? processingEnv.getFiler().createSourceFile(name) : processingEnv.getFiler().createSourceFile(name, source)).openWriter()) {
            writer.write(header + content);
        } catch (IOException e) {
            error(source, "Cannot write " + name + ": " + e.getMessage());
        }
    }

    private void error(final Element element, final String message) {
        processingEnv.getMessager().printMessage(Diagnostic.Kind.ERROR, element == null ? message : "Not supported without Karaf: " + message, element);
    }
}
