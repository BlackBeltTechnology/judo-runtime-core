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
import hu.blackbelt.judo.meta.query.OrderBy;
import hu.blackbelt.judo.meta.query.Select;
import hu.blackbelt.judo.meta.query.SubSelect;
import hu.blackbelt.judo.meta.query.SubSelectJoin;
import org.eclipse.emf.ecore.EObject;

import java.util.Collection;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Finds subselects that start from all records of a type but use an outer record ({@code self}) in a filter or in an
 * ordering, i.e. {@code M::Ball!filter(b | b.color == self.color)}. The outer record (owner) is not on the navigation path
 * of such a subselect, so it has to be joined separately.
 */
public class ContainerReferenceUtil {

    private ContainerReferenceUtil() {
    }

    /**
     * Get the outer record that has to be joined to a subselect. It is used by a filter or by an ordering of a subselect that
     * starts from all records of a type, or by the aggregated expression of any subselect, i.e.
     * {@code self.favourites!sum(b | b.size * self.level)}.
     *
     * @param query subselect
     * @return node of the outer record, empty if it is available without a separate join
     * @throws UnsupportedOperationException if more than one outer record is used
     */
    public static Optional<Node> getReferencedOwner(final SubSelect query) {
        final Set<Node> outerNodes = getOuterNodes(query);
        final Stream<? extends EObject> filtersAndOrderings = startsFromAllRecords(query, outerNodes) ||
                usesOtherOuterRecordInNavigation(query) ? getFiltersAndOrderings(query) : Stream.empty();
        final Stream<? extends EObject> aggregatedFeatures = query.getSelect().isAggregated()
                ? query.getSelect().getFeatures().stream()
                : Stream.empty();

        final Set<Node> owners = Stream.concat(filtersAndOrderings, aggregatedFeatures)
                .flatMap(n -> getReferencedNodes(n, outerNodes).stream())
                .collect(Collectors.toCollection(LinkedHashSet::new));
        if (owners.size() > 1) {
            throw new UnsupportedOperationException("Expression of " + query.getSelect().getType().getName() +
                    " records uses more than one outer record (" +
                    owners.stream().map(o -> o.getType().getName()).collect(Collectors.joining(", ")) + ")");
        }
        return owners.stream().findAny();
    }

    /**
     * Check that an aggregation navigates from an outer record but its filters or orderings use another one, i.e. the aggregation
     * of {@code M::User!filter(u | u.balls!filter(b | b.color == self.color)!count() > 0)} navigates from {@code u} and uses
     * {@code self}.
     */
    public static boolean usesOtherOuterRecordInNavigation(final SubSelect query) {
        final Set<Node> outerNodes = getOuterNodes(query);
        return query.getSelect().isAggregated() && !query.getNavigationJoins().isEmpty() && !startsFromAllRecords(query, outerNodes) &&
                getFiltersAndOrderings(query)
                        .flatMap(n -> getReferencedNodes(n, outerNodes).stream())
                        .anyMatch(n -> !Objects.equals(n, query.getBase()));
    }

    private static Stream<? extends EObject> getFiltersAndOrderings(final SubSelect query) {
        return Stream.concat(
                Stream.concat(query.getFilters().stream(), query.getOrderBys().stream()),
                query.getNavigationJoins().stream().flatMap(j -> Stream.concat(j.getFilters().stream(), j.getOrderBys().stream())));
    }

    /**
     * Check that the container of a subselect is used although the subselect starts from all records of a type.
     */
    public static boolean usesContainerWithoutNavigation(final SubSelect query) {
        return query.getContainer() != null &&
                getReferencedOwner(query).filter(o -> Objects.equals(o, query.getContainer())).isPresent();
    }

    /**
     * Check that an object selector on the navigation path uses the container of a subselect that starts from all records
     * of a type, i.e. {@code M::Ball!filter(b | b.color == self.color)!any()}.
     */
    public static boolean usesContainerInObjectSelector(final SubSelect query) {
        return query.getContainer() != null &&
                query.getBase() instanceof Select &&
                !Objects.equals(query.getBase(), query.getContainer()) &&
                query.getNavigationJoins().stream()
                        .filter(j -> j instanceof SubSelectJoin)
                        .anyMatch(j -> getReferencedOwner(((SubSelectJoin) j).getSubSelect())
                                .filter(o -> Objects.equals(o, query.getContainer()))
                                .isPresent());
    }

    /**
     * Check that a subselect uses its container anywhere in its navigation.
     */
    public static boolean usesContainer(final SubSelect query) {
        final Node container = query.getContainer();
        return container != null && (Stream.of(query.getFilters(), query.getOrderBys(), query.getJoins())
                        .flatMap(Collection::stream)
                        .anyMatch(n -> !getReferencedNodes((EObject) n, Set.of(container)).isEmpty()) ||
                usesContainerInOrdering(query));
    }

    /**
     * Check that the ordering of a subselect uses its container, so records can have a different order for each container.
     */
    public static boolean usesContainerInOrdering(final SubSelect query) {
        final Node container = query.getContainer();
        return container != null &&
                Stream.concat(query.getOrderBys().stream(), query.getNavigationJoins().stream().flatMap(j -> j.getOrderBys().stream()))
                        .anyMatch(o -> !getReferencedNodes(o, Set.of(container)).isEmpty());
    }

    /**
     * Check that a subselect navigates from all records of a type, i.e. {@code M::Box!filter(x | x.color == 'RED').balls}. The
     * first record of such a navigation is not an outer record, and the filters of the subselect belong to that first record.
     */
    public static boolean navigatesFromAllRecords(final SubSelect query) {
        return !query.getNavigationJoins().isEmpty() && startsFromAllRecords(query, getOuterNodes(query));
    }

    /**
     * Get the record that an aggregation of a filter or of an ordering belongs to. An aggregation that starts from the outer record
     * of the query ({@code self}) belongs to that record, not to the listed one, i.e.
     * {@code M::Ball!filter(b | self.favourites!count() > 0)}.
     *
     * @param aggregation aggregation used by the filter or by the ordering
     * @param joinedOwner outer record joined to the query, null if there is none
     */
    public static Node getAggregationPartner(final SubSelect aggregation, final Node joinedOwner) {
        return joinedOwner != null && Objects.equals(aggregation.getBase(), joinedOwner)
                ? joinedOwner
                : aggregation.getContainer();
    }

    private static boolean startsFromAllRecords(final SubSelect query, final Set<Node> outerNodes) {
        return query.getBase() instanceof Select && !outerNodes.contains(query.getBase());
    }

    /**
     * Get the records of the enclosing queries, the closest one is the first.
     */
    public static Set<Node> getOuterNodes(final SubSelect query) {
        final Set<Node> nodes = new LinkedHashSet<>();
        EObject current = query.eContainer();
        while (current != null) {
            if (current instanceof Node && !(current instanceof SubSelect)) {
                nodes.add((Node) current);
            }
            current = current.eContainer();
        }
        return nodes;
    }

    private static Collection<Node> getReferencedNodes(final EObject root, final Set<Node> candidates) {
        final Set<Node> found = new LinkedHashSet<>();
        if (root instanceof OrderBy && ((OrderBy) root).getFeature() != null) {
            // feature of an ordering is not contained by the ordering
            ((OrderBy) root).getFeature().getNodes().forEach(n -> addStart(n, candidates, found));
        }
        final Iterator<EObject> it = Iterators.concat(Iterators.singletonIterator(root), root.eAllContents());
        while (it.hasNext()) {
            final EObject o = it.next();
            if (o instanceof FeatureWithNode) {
                addStart(((FeatureWithNode) o).getNode(), candidates, found);
            } else if (o instanceof SubSelect) {
                addStart(((SubSelect) o).getBase(), candidates, found);
            }
        }
        return found;
    }

    private static void addStart(final Node node, final Set<Node> candidates, final Set<Node> found) {
        Node current = node;
        while (current instanceof Join && !candidates.contains(current)) {
            current = ((Join) current).getPartner();
        }
        if (current != null && candidates.contains(current)) {
            found.add(current);
        }
    }
}
