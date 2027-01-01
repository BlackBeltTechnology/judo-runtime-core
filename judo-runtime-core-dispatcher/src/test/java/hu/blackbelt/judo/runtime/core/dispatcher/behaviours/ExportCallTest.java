package hu.blackbelt.judo.runtime.core.dispatcher.behaviours;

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

import hu.blackbelt.judo.dao.api.Payload;
import hu.blackbelt.judo.meta.asm.runtime.AsmUtils;
import org.eclipse.emf.ecore.EAnnotation;
import org.eclipse.emf.ecore.EAttribute;
import org.eclipse.emf.ecore.EClass;
import org.eclipse.emf.ecore.EcoreFactory;
import org.eclipse.emf.ecore.EcorePackage;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** JNG-6549 */
class ExportCallTest {

    private static EAttribute attribute(final String name) {
        final EAttribute attribute = EcoreFactory.eINSTANCE.createEAttribute();
        attribute.setName(name);
        attribute.setEType(EcorePackage.Literals.ESTRING);
        return attribute;
    }

    @Test
    void withoutMaskAllAttributesAreExported() {
        final EClass base = EcoreFactory.eINSTANCE.createEClass();
        base.getEStructuralFeatures().add(attribute("id"));
        final EClass order = EcoreFactory.eINSTANCE.createEClass();
        order.getESuperTypes().add(base);
        order.getEStructuralFeatures().addAll(List.of(attribute("_state_default_shop_Order"), attribute("state"), attribute("comment")));
        final EAnnotation withDefault = EcoreFactory.eINSTANCE.createEAnnotation();
        withDefault.setSource(AsmUtils.getAnnotationUri("default"));
        withDefault.getDetails().put("value", "_state_default_shop_Order");
        order.getEStructuralFeature("state").getEAnnotations().add(withDefault);

        assertEquals(List.of("id", "state", "comment"), ExportCall.exportedAttributes(order, null));
    }

    @Test
    void maskNamesTheAttributesAndTheirOrder() {
        final Map<String, Object> mask = new LinkedHashMap<>();
        mask.put("comment", true);
        mask.put("state", true);

        assertEquals(List.of("comment", "state"), ExportCall.exportedAttributes(EcoreFactory.eINSTANCE.createEClass(), mask));
    }

    @Test
    void relationOfTheBoundInstanceCanBeACollection() {
        final Payload item = Payload.map("name", "a");

        assertEquals(List.of(item), ExportCall.asList(Set.of(item)));
        assertEquals(List.of(item), ExportCall.asList(item));
        assertEquals(List.of(), ExportCall.asList(null));
    }
}
