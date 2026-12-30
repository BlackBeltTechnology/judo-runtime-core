package hu.blackbelt.judo.runtime.core.dao.rdbms.query.utils;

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

import com.google.common.collect.Iterators;
import hu.blackbelt.judo.meta.query.FeatureWithNode;
import hu.blackbelt.judo.meta.query.Join;
import hu.blackbelt.judo.meta.query.Node;
import hu.blackbelt.judo.meta.query.Select;
import hu.blackbelt.judo.meta.query.SubSelect;
import org.eclipse.emf.ecore.EObject;

import java.util.Iterator;
import java.util.Objects;
import java.util.stream.Stream;

/**
 * Finds subselects that start from all records of a type but use their container ({@code self}) in a filter or in an
 * ordering, i.e. {@code M::Ball!filter(b | b.color == self.color)}. The container is not on the navigation path of such a
 * subselect, so it has to be joined separately.
 */
public class ContainerReferenceUtil {

    private ContainerReferenceUtil() {
    }

    public static boolean usesContainerWithoutNavigation(final SubSelect query) {
        final Node container = query.getContainer();
        return container != null &&
                query.getBase() instanceof Select &&
                !Objects.equals(query.getBase(), container) &&
                Stream.concat(query.getFilters().stream(), query.getOrderBys().stream())
                        .anyMatch(n -> refersTo(n, container));
    }

    private static boolean refersTo(final EObject root, final Node container) {
        final Iterator<EObject> it = Iterators.concat(Iterators.singletonIterator(root), root.eAllContents());
        while (it.hasNext()) {
            final EObject o = it.next();
            if (o instanceof FeatureWithNode && startsFrom(((FeatureWithNode) o).getNode(), container) ||
                    o instanceof SubSelect && startsFrom(((SubSelect) o).getBase(), container)) {
                return true;
            }
        }
        return false;
    }

    private static boolean startsFrom(final Node node, final Node container) {
        Node current = node;
        while (current instanceof Join && !Objects.equals(current, container)) {
            current = ((Join) current).getPartner();
        }
        return Objects.equals(current, container);
    }
}
