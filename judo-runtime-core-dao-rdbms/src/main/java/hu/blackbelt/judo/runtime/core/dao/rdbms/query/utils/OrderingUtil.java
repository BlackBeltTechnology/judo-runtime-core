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

import hu.blackbelt.judo.meta.query.Function;
import hu.blackbelt.judo.meta.query.Node;
import hu.blackbelt.judo.meta.query.OrderBy;
import hu.blackbelt.judo.meta.query.ParameterType;
import hu.blackbelt.judo.meta.query.SubSelect;
import hu.blackbelt.judo.meta.query.SubSelectFeature;
import org.eclipse.emf.ecore.EObject;

import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.Objects;

import static com.google.common.base.Preconditions.checkArgument;

public class OrderingUtil {

    private OrderingUtil() {
    }

    /**
     * Get the aggregations used by a sort key, either as the key itself ({@code sort(u | u.balls!count())}) or in a calculation
     * ({@code sort(u | u.balls!count() * -1)}). They have to be joined to the query that is sorted.
     */
    public static Collection<SubSelect> getAggregations(final OrderBy orderBy) {
        final Collection<SubSelect> aggregations = new LinkedHashSet<>();
        addAggregations(orderBy.getFeature(), aggregations);
        return aggregations;
    }

    /**
     * Check that a node belongs to a nested query of a filter or of a sort key, i.e.
     * {@code filter(u | u.balls!exists(b | b.color == 'RED'))}. Such a node is joined by the nested query, joining it to the listed
     * records too would repeat them.
     */
    public static boolean isInNestedQuery(final Node filterOrOrderBy, final Node node) {
        boolean nested = false;
        EObject current = node;
        while (current != null && !Objects.equals(current, filterOrOrderBy)) {
            nested = nested || current instanceof SubSelect;
            current = current.eContainer();
        }
        return current != null && nested;
    }

    private static void addAggregations(final ParameterType feature, final Collection<SubSelect> aggregations) {
        if (feature instanceof SubSelectFeature) {
            final SubSelect subSelect = ((SubSelectFeature) feature).getSubSelect();
            checkArgument(subSelect.getSelect().isAggregated(), "SubSelect feature must be aggregated");
            aggregations.add(subSelect);
        } else if (feature instanceof Function) {
            ((Function) feature).getParameters().forEach(p -> addAggregations(p.getParameterValue(), aggregations));
        }
    }
}
