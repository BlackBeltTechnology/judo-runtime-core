package hu.blackbelt.judo.runtime.core.dao.rdbms.query.model;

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

import hu.blackbelt.judo.dao.api.DAO;
import hu.blackbelt.judo.meta.asm.runtime.AsmUtils;
import hu.blackbelt.judo.meta.query.*;
import hu.blackbelt.judo.runtime.core.dao.rdbms.executors.StatementExecutor;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.RdbmsBuilder;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.RdbmsBuilderContext;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.model.join.*;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.processor.FilterJoinProcessorParameters;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.processor.JoinProcessParameters;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.utils.ContainerReferenceUtil;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.utils.OrderingUtil;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.utils.RdbmsAliasUtil;
import lombok.Builder;
import lombok.Getter;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.emf.common.util.BasicEList;
import org.eclipse.emf.common.util.EList;
import org.eclipse.emf.ecore.EAttribute;
import org.eclipse.emf.ecore.EClass;
import org.eclipse.emf.ecore.util.EcoreUtil;

import java.util.*;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static hu.blackbelt.judo.runtime.core.dao.rdbms.query.utils.RdbmsAliasUtil.AGGREGATE_PREFIX;
import static hu.blackbelt.judo.runtime.core.dao.rdbms.query.utils.RdbmsAliasUtil.getParentIdColumnAlias;

@Slf4j
public class RdbmsResultSet extends RdbmsField {

    private SubSelect query;

    private final boolean count;
    // map of ancestors (the holder of an attribute) of a given source
    private final Map<Node, List<EClass>> ancestors = new HashMap<>();

    private final Map<Node, List<EClass>> descendants = new HashMap<>();

    private final String baseTableName;
    private final Collection<RdbmsField> columns = new ArrayList<>();
    private List<RdbmsJoin> joins = new ArrayList<>();
    private List<RdbmsField> conditions = new ArrayList<>();
    private final List<RdbmsOrderBy> orderBys = new ArrayList<>();

    private final Map<OrderBy, RdbmsField> orderByFeatures = new LinkedHashMap<>();

    private final boolean group;
    private final boolean skipParents;

    private final List<Join> processedNodesForJoins = new ArrayList<>();

    private final RdbmsBuilder rdbmsBuilder;

    private static final String OWNER_PREFIX = "self_";

    private static final String OUTER_PREFIX = "outer_";

    /**
     * Records of the enclosing queries that are joined again by a correlated query, because outer joins start from them. HSQLDB
     * evaluates outer joins of an EXISTS condition incorrectly if they refer to a joined table of the enclosing query.
     */
    private final Set<Node> outerRecords = new LinkedHashSet<>();

    /** Outer record ({@code self}) that is used by a filter but is not on the navigation path, null if there is none. */
    private final Node owner;

    /** Owner is selected by the parent IDs of the statement, otherwise by the row of the enclosing query. */
    private final boolean ownerSelectedByParentIds;

    /** Aggregation starts from the owner, the owner is selected by the parent ID of the navigation. */
    private final boolean ownerSelectedByNavigation;

    /** Rendered in a condition of the enclosing query, belongs to the row that it starts from. */
    private final boolean correlated;

    /** Alias of the owner in the enclosing query, available after conversion to SQL. */
    @Getter
    private String enclosingOwnerAlias;

    @Getter
    private final Set<String> joinConditionTableAliases = new HashSet<>();

    @Builder
    private RdbmsResultSet(
            @NonNull final SubSelect query,
            final RdbmsBuilderContext builderContext,
            final boolean filterByInstances,
            final DAO.Seek seek,
            final boolean withoutFeatures,
            final Map<String, Object> mask,
            final boolean skipParents,
            final boolean count,
            final boolean correlated) {
        this.correlated = correlated;
        this.query = query;
        this.skipParents = skipParents;
        this.count = count;
        this.rdbmsBuilder = (RdbmsBuilder) builderContext.getRdbmsBuilder();

        if (log.isTraceEnabled()) {
            log.trace("Query:              " + query.toString());
            log.trace("Filter by instance: " + filterByInstances);
            log.trace("Without features:   " + withoutFeatures);
            log.trace("Mask:               " + (mask == null ? "" : withoutFeatures));
            log.trace("Skip parents:       " + skipParents);
            log.trace("Builder context:    " + builderContext.toString());
        }
        RdbmsBuilderContext resultSetBuilderContext = builderContext.toBuilder()
                .ancestors(ancestors)
                .descendants(descendants)
                .build();

        owner = ContainerReferenceUtil.getReferencedOwner(query).orElse(null);
        ownerSelectedByParentIds = owner != null &&
                Objects.equals(builderContext.getParentIdFilterQuery(), query) &&
                Objects.equals(owner, query.getContainer());
        ownerSelectedByNavigation = owner != null &&
                Objects.equals(owner, query.getBase()) &&
                !query.getNavigationJoins().isEmpty();

        final EClass type = query.getSelect().getType();
        baseTableName = type != null ? rdbmsBuilder.getTableName(type) : null;
        addColumnFeatures(resultSetBuilderContext, mask, withoutFeatures);

        rdbmsBuilder.addAncestorJoins(joins, query.getSelect(), resultSetBuilderContext);
        addAggregatedFeatures(resultSetBuilderContext, withoutFeatures);

        if (filterByInstances) {
            addFilterByInstancesConditions();
        }

        if (owner != null) {
            addOwnerJoin();
        }

        if (!withoutFeatures || query.getSelect().isAggregated()) {
            addSubSelectJoins(builderContext, withoutFeatures);
        }

        if (query.getSelect().isAggregated() && !query.getNavigationJoins().isEmpty()) {
            group = isGrouped();
        } else {
            group = false;
        }

        if (!query.getNavigationJoins().isEmpty()) {
            addNavigationJoins(builderContext, withoutFeatures);
        } else {
            addOrderByFeatures(resultSetBuilderContext, withoutFeatures);
        }

        for (OrderBy orderBy : query.getSelect().getOrderBys()) {
            final List<RdbmsField> orderByFields = getOrderByFields(resultSetBuilderContext, orderBy);
            if (!orderByFields.isEmpty()) {
                orderByFeatures.put(orderBy, orderByFields.get(0));
            }
            orderBys.addAll(getRdbmsOrderBy(resultSetBuilderContext, orderBy));
        }

        addFilterJoins(resultSetBuilderContext);

        if (query.getLimit() != null && seek != null && seek.getLastItem() != null && baseTableName != null) {
            addSeekBaseTableOrderByConditions(seek);
        }

        if (query.getLimit() != null && seek != null && seek.getLastItem() != null) {
            addSeekOrderByConditions(seek);
        }

        if (seek != null) {
            orderBys.add(RdbmsOrderBy.builder()
                    .rdbmsField(RdbmsColumn.builder()
                            .columnName(StatementExecutor.ID_COLUMN_NAME)
                            .target(query.getSelect().getMainTarget())
                            .partnerTable(query.getSelect())
                            .build())
                    .descending(seek.isReverse())
                    .build());
        }

        rdbmsBuilder.addAncestorJoins(joins, query.getSelect(), resultSetBuilderContext);
        if (owner != null) {
            addOwnerAncestorJoins();
        }
        RdbmsBuilder.exposeOuterAncestors(ancestors, query, builderContext);
        if (correlated) {
            addOuterRecordJoins();
        }
    }

    private void addOuterRecordJoins() {
        final Set<Node> outerNodes = ContainerReferenceUtil.getOuterNodes(query);
        joins.stream()
                .filter(j -> j.isOuter() && !Objects.equals(owner, j.getPartnerTable()) && outerNodes.contains(j.getPartnerTable()))
                .forEach(j -> outerRecords.add(j.getPartnerTable()));

        final List<RdbmsJoin> outerRecordJoins = new ArrayList<>();
        for (Node node : outerRecords) {
            final String alias = getOuterPrefix() + node.getAlias();
            outerRecordJoins.add(RdbmsTableJoin.builder()
                    .tableName(rdbmsBuilder.getTableName(node.getType()))
                    .columnName(StatementExecutor.ID_COLUMN_NAME)
                    .alias(alias)
                    .build());
            for (EClass ancestor : ancestors.getOrDefault(node, Collections.emptyList())) {
                outerRecordJoins.add(RdbmsTableJoin.builder()
                        .tableName(rdbmsBuilder.getTableName(ancestor))
                        .columnName(StatementExecutor.ID_COLUMN_NAME)
                        .partnerTable(node)
                        .partnerColumnName(StatementExecutor.ID_COLUMN_NAME)
                        .alias(alias + rdbmsBuilder.getAncestorPostfix(ancestor))
                        .outer(true)
                        .build());
            }
        }
        joins.addAll(0, outerRecordJoins);
    }

    private String getOuterPrefix() {
        // nested queries can use the same record, each of them needs its own alias
        return OUTER_PREFIX + query.getAlias() + "_";
    }

    /**
     * Result set refers to a row of the enclosing query, it must be joined as LATERAL.
     */
    public boolean isLateral() {
        return owner != null && !ownerSelectedByParentIds && !ownerSelectedByNavigation;
    }

    private String getOwnerPrefix() {
        // nested lateral queries can use the same owner, each of them needs its own alias
        return owner != null && !ownerSelectedByParentIds ? OWNER_PREFIX + query.getAlias() + "_" : "";
    }

    private void addOwnerJoin() {
        final RdbmsTableJoin.RdbmsTableJoinBuilder<?, ?> join = RdbmsTableJoin.builder()
                .tableName(rdbmsBuilder.getTableName(owner.getType()))
                .columnName(StatementExecutor.ID_COLUMN_NAME)
                .alias(getOwnerPrefix() + owner.getAlias());
        if (ownerSelectedByParentIds) {
            join.onCondition(RdbmsFunction.builder()
                    .pattern("{0} IN (:" + RdbmsAliasUtil.getParentIdsKey(query.getSelect()) + ")")
                    .parameter(RdbmsColumn.builder()
                            .partnerTable(owner)
                            .columnName(StatementExecutor.ID_COLUMN_NAME)
                            .build())
                    .build());
        }
        joins.add(join.build());

        if (ownerSelectedByParentIds && !skipParents && query.getNavigationJoins().isEmpty() && !query.getSelect().isAggregated()) {
            // parent ID is used to move result records under their container records
            columns.add(RdbmsColumn.builder()
                    .partnerTable(owner)
                    .columnName(StatementExecutor.ID_COLUMN_NAME)
                    .alias(getParentIdColumnAlias(owner))
                    .build());
        }
    }

    private void addOwnerAncestorJoins() {
        for (EClass ancestor : ancestors.getOrDefault(owner, Collections.emptyList())) {
            final String ancestorAlias = getOwnerPrefix() + owner.getAlias() + rdbmsBuilder.getAncestorPostfix(ancestor);
            if (joins.stream().noneMatch(j -> Objects.equals(j.getAlias(), ancestorAlias))) {
                joins.add(RdbmsTableJoin.builder()
                        .tableName(rdbmsBuilder.getTableName(ancestor))
                        .columnName(StatementExecutor.ID_COLUMN_NAME)
                        .partnerTable(owner)
                        .partnerColumnName(StatementExecutor.ID_COLUMN_NAME)
                        .alias(ancestorAlias)
                        .outer(true)
                        .build());
            }
        }
    }

    private void addColumnFeatures(RdbmsBuilderContext resultSetBuilderContext, final Map<String, Object> mask, boolean withoutFeatures) {
        final Map<Target, Collection<String>> targetMask = mask != null
                ? getTargetMask(query.getSelect().getMainTarget(), mask, new HashMap<>())
                : Collections.emptyMap();

        final List<Feature> features = query.getSelect().getFeatures().stream()
                .filter(
                        f -> !f.getTargetMappings().isEmpty() &&
                                (!withoutFeatures &&
                                        isFeatureIncludedByMask(f, mask, targetMask) ||
                                        query.getSelect().isAggregated() ||
                                        isFeatureId(f) ||
                                        isFeatureType(f)
                                )
                ).collect(Collectors.toList());

        for (Feature feature : features) {
            List<RdbmsField> featureFields = rdbmsBuilder.mapFeatureToRdbms(feature,
                            resultSetBuilderContext.toBuilder().parentIdFilterQuery(query).build())
                    .collect(Collectors.toList());
            columns.addAll(featureFields);
        }
    }

    private void addFilterByInstancesConditions() {
        conditions.add(RdbmsFunction.builder()
                .pattern("{0} IN ({1})")
                .parameters(Arrays.asList(
                        RdbmsColumn.builder()
                                .partnerTable(query.getSelect())
                                .columnName(StatementExecutor.ID_COLUMN_NAME)
                                .build(),
                        RdbmsParameter.builder()
                                .parameterName(RdbmsAliasUtil.getInstanceIdsKey(query.getSelect()))
                                .build()
                )).build());
    }

    private void addSubSelectJoins(RdbmsBuilderContext resultSetBuilderContext, final boolean withoutFeatures) {
        final Collection<SubSelect> subSelects = Stream.concat(
                query.getSelect().getSubSelects().stream(),
                query.getSelect().getAllJoins().stream().flatMap(j -> j.getSubSelects().stream())
        ).collect(Collectors.toList());

        Predicate<SubSelect> isStaticQueryWhichReturnsPrimitive = q -> q.getContainer() == null ||
                (q.getNavigationJoins()
                .stream()
                .noneMatch(navigatioJoin -> navigatioJoin.getBase().getAlias().equals(q.getContainer().getAlias()) ||
                        navigatioJoin.getBase().getType().equals(q.getContainer().getType())) &&
                q.getTransferRelation() == null);

        joins.addAll(subSelects.stream()
                .filter(s -> s.getSelect().isAggregated())
//                 TODO: https://blackbelt.atlassian.net/browse/JNG-6045
//                  add required elements to features during query model building OR inject derived related into joins here
//                .filter(s ->
//                        query.getSelect().getFeatures().stream().anyMatch(f ->
//                                f.getNodes().stream().anyMatch(n ->
//                                        Objects.equals(n, s.getSelect()) || s.getSelect().getJoins().contains(n))))
                .map(s -> RdbmsQueryJoin.builder()
                        .resultSet(
                                RdbmsResultSet.builder()
                                        .query(s)
                                        .builderContext(resultSetBuilderContext)
                                        .withoutFeatures(withoutFeatures)
                                        .build())
                        .outer(true)
                        .columnName(RdbmsAliasUtil.getOptionalParentIdColumnAlias(s.getContainer()))
                        .partnerTable(s.getNavigationJoins().isEmpty() ||
                                ContainerReferenceUtil.navigatesFromAllRecords(s) ||
                                isStaticQueryWhichReturnsPrimitive.test(s) ? null : s.getContainer())
                        .partnerColumnName(s.getNavigationJoins().isEmpty() ||
                                ContainerReferenceUtil.navigatesFromAllRecords(s) ||
                                isStaticQueryWhichReturnsPrimitive.test(s)  ? null : StatementExecutor.ID_COLUMN_NAME)
                        .alias(s.getAlias())
                        .build())
                .collect(Collectors.toList()));
    }

    private void addAggregatedFeatures(RdbmsBuilderContext resultSetBuilderContext, final boolean withoutFeatures) {
        List<Join> joinsToProcess = query.getSelect().getAllJoins().stream()
                .filter(j -> !withoutFeatures ||
                        query.getSelect().isAggregated() &&
                                !processedNodesForJoins.contains(j))
                .collect(Collectors.toList());

        for (Join join : joinsToProcess) {
            joins.addAll(rdbmsBuilder.processJoin(
                    JoinProcessParameters.builder()
                            .join(join)
                            .builderContext(resultSetBuilderContext)
                            .withoutFeatures(withoutFeatures)
                            .build()
            ));
            processedNodesForJoins.add(join);
        }
    }

    private void addNavigationJoins(RdbmsBuilderContext builderContext, final boolean withoutFeatures) {
        final boolean parentIdSelected = query.getContainer() != null &&
                (group || !query.getSelect().isAggregated()) &&
                !skipParents && !query.getSelect().isSingleColumnedSelect();
        if (parentIdSelected) {
            // add parent ID to result set that will be used to move result records under their container records
            columns.add(RdbmsColumn.builder()
                    .partnerTablePrefix(AGGREGATE_PREFIX)
                    .partnerTable(query)
                    .columnName(getParentIdColumnAlias(query.getContainer()))
                    .alias(getParentIdColumnAlias(query.getContainer()))
                    .build());
        }

        final RdbmsNavigationJoin navigationJoin =
                RdbmsNavigationJoin.builder()
                        .builderContext(builderContext)
                        .query(query)
                        .withoutFeatures(withoutFeatures)
                        .parentIdSelected(parentIdSelected)
                        .build();
        orderBys.addAll(navigationJoin.getExposedOrderBys());

        joins.add(navigationJoin);

        if (owner != null && (ContainerReferenceUtil.navigatesFromAllRecords(query) ||
                ContainerReferenceUtil.usesOtherOuterRecordInNavigation(query))) {
            conditions.add(RdbmsFunction.builder()
                    .pattern("{0} = {1}")
                    .parameter(RdbmsColumn.builder()
                            .partnerTablePrefix(AGGREGATE_PREFIX)
                            .partnerTable(query)
                            .columnName(getParentIdColumnAlias(owner))
                            .build())
                    .parameter(RdbmsColumn.builder()
                            .partnerTable(owner)
                            .columnName(StatementExecutor.ID_COLUMN_NAME)
                            .build())
                    .build());
        }
    }

    private void addFilterJoins(RdbmsBuilderContext resultSetBuilderContext) {
        final boolean addJoinOfFilterFeature = owner != null ||
                (query.getBase() != null &&
                        !(query.getBase() instanceof Select &&
                                !(query.getContainer() instanceof SubSelectJoin) &&
                                query.getBase().getFeatures().isEmpty() &&
                                query.getSelect().isAggregated())) ||
                        (query.getPartner() == null &&
                                query.eContainer() == null);

        // filters before a navigation are evaluated by the navigation
        final List<Filter> filters = ContainerReferenceUtil.navigatesFromAllRecords(query) ? Collections.emptyList() : query.getFilters();
        for (Filter filter : filters) {
            rdbmsBuilder.addFilterJoinsAndConditions(
                    FilterJoinProcessorParameters.builder()
                            .joins(joins)
                            .conditions(conditions)
                            .processedNodesForJoins(processedNodesForJoins)
                            .query(query)
                            .filter(filter)
                            .partnerTable(query.getPartner() != null
                                    ? query
                                    : query.getSelect())
                            .partnerTablePrefix(query.getPartner() != null
                                    ? AGGREGATE_PREFIX
                                    : "")
                            .addJoinsOfFilterFeature(addJoinOfFilterFeature)
                            .build(), resultSetBuilderContext);
        }

        for (Filter filter : query.getSelect().getFilters()) {
            rdbmsBuilder.addFilterJoinsAndConditions(
                    FilterJoinProcessorParameters.builder()
                            .joins(joins)
                            .conditions(conditions)
                            .processedNodesForJoins(processedNodesForJoins)
                            .query(query)
                            .filter(filter)
                            .partnerTable(query.getSelect())
                            .addJoinsOfFilterFeature(true)
                            .build(), resultSetBuilderContext);
        }
    }

    private boolean isGrouped() {
        Node n = query.getContainer();
        final EList<Node> nodes = new BasicEList<>();
        while (n != null) {
            nodes.add(n);
            if (n instanceof SubSelectJoin) {
                nodes.add(((SubSelectJoin) n).getSubSelect().getBase());
            }
            n = (Node) n.eContainer();
        }
        return query.getNavigationJoins().get(0).getPartner() != null &&
                nodes.contains(query.getNavigationJoins().get(0).getPartner());
    }

    private void addOrderByFeatures(RdbmsBuilderContext resultSetBuilderContext, final boolean withoutFeatures) {
        for (OrderBy orderBy : query.getOrderBys()) {
            if (joins.stream().noneMatch(j -> Objects.equals(orderBy.getAlias(), j.getAlias()))) {
                joins.add(RdbmsTableJoin.builder()
                        .tableName(rdbmsBuilder.getTableName(orderBy.getType()))
                        .columnName(StatementExecutor.ID_COLUMN_NAME)
                        .partnerTable(query.getSelect())
                        .partnerColumnName(StatementExecutor.ID_COLUMN_NAME)
                        .alias(orderBy.getAlias())
                        .build());
            }

            List<Join> orderByJoins = orderBy.getFeature().getNodes().stream()
                    .filter(n -> n instanceof Join).map(n -> (Join) n)
                    .filter(n -> !Objects.equals(n, query) &&
                            !Objects.equals(n, query.getSelect()) &&
                            !query.getSelect().getAllJoins().contains(n) &&
                            !OrderingUtil.isInNestedQuery(orderBy, n))
                    .collect(Collectors.toList());

            for (Join join : orderByJoins) {
                joins.addAll(rdbmsBuilder.processJoin(
                        JoinProcessParameters.builder()
                                .builderContext(resultSetBuilderContext)
                                .join(join)
                                .withoutFeatures(withoutFeatures)
                                .build()
                ));
                processedNodesForJoins.add(join);
            }

            for (SubSelect aggregation : OrderingUtil.getAggregations(orderBy)) {
                if (joins.stream().noneMatch(j -> Objects.equals(aggregation.getAlias(), j.getAlias()))) {
                    final boolean navigated = !aggregation.getNavigationJoins().isEmpty();
                    joins.add(RdbmsQueryJoin.builder()
                            .resultSet(RdbmsResultSet.builder()
                                    .query(aggregation)
                                    .builderContext(resultSetBuilderContext)
                                    .withoutFeatures(withoutFeatures)
                                    .build())
                            .outer(true)
                            .columnName(RdbmsAliasUtil.getOptionalParentIdColumnAlias(aggregation.getContainer()))
                            .partnerTable(navigated ? ContainerReferenceUtil.getAggregationPartner(aggregation) : null)
                            .partnerColumnName(navigated ? StatementExecutor.ID_COLUMN_NAME : null)
                            .alias(aggregation.getAlias())
                            .build());
                }
            }

            final List<RdbmsField> orderByFields = getOrderByFields(resultSetBuilderContext, orderBy);
            if (!orderByFields.isEmpty()) {
                orderByFeatures.put(orderBy, orderByFields.get(0));
            }
            final List<RdbmsOrderBy> newOrderBys =getRdbmsOrderBy(resultSetBuilderContext, orderBy);
            columns.addAll(newOrderBys.stream().map(o -> o.getRdbmsField()).collect(Collectors.toList()));
            orderBys.addAll(newOrderBys);
            rdbmsBuilder.insertAncestorJoins(joins, orderBy, resultSetBuilderContext);
        }
    }

    private void addSeekBaseTableOrderByConditions(DAO.Seek seek) {
        if (seek == null) {
            return;
        }
        orderByFeatures.entrySet().stream()
                .findFirst().ifPresent(orderBy -> {
                    final Object value = getLastItemValue(rdbmsBuilder,
                            query.getSelect().getMainTarget().getType(),
                            seek,
                            orderBy.getKey());

                    if (value != null) {
                        conditions.add(RdbmsFunction.builder()
                                .pattern(orderBy.getKey().isDescending() ? "{0} <= {1}" : "({0} >= {1} OR {0} IS NULL)")
                                .parameter(orderBy.getValue())
                                .parameter(RdbmsNamedParameter.builder()
                                        .parameter(rdbmsBuilder.getParameterMapper().createParameter(value, null))
                                        .index(rdbmsBuilder.getConstantCounter().getAndIncrement())
                                        .build())
                                .build());
                    } else if (!orderBy.getKey().isDescending()) {
                        conditions.add(RdbmsFunction.builder()
                                .pattern("{0} IS NULL")
                                .parameter(orderBy.getValue())
                                .build());
                    }
                });
    }

    private void addSeekOrderByConditions(DAO.Seek seek) {
        if (seek == null) {
            return;
        }
        final Object lastId = rdbmsBuilder.getCoercer()
                .coerce(seek.getLastItem().get(rdbmsBuilder.getIdentifierProvider().getName()),
                        rdbmsBuilder.getIdentifierProvider().getType());
        checkArgument(lastId != null, "Missing identifier from last item");

        final Collection<RdbmsField> conditionOrFragments = new ArrayList<>();
        for (int index = 0; index <= orderByFeatures.size(); index++) {
            final Collection<RdbmsField> conditionAndFragments = new ArrayList<>();

            final Iterator<Map.Entry<OrderBy, RdbmsField>> nestedIt = orderByFeatures.entrySet().iterator();
            for (int i = 0; i < index; i++) {
                final Map.Entry<OrderBy, RdbmsField> nestedItem = nestedIt.next();
                final Object value = getLastItemValue(rdbmsBuilder,
                        query.getSelect().getMainTarget().getType(),
                        seek,
                        nestedItem.getKey());

                if (value != null) {
                    conditionAndFragments.add(RdbmsFunction.builder()
                            .pattern("{0} = {1}")
                            .parameter(nestedItem.getValue())
                            .parameter(RdbmsNamedParameter.builder()
                                    .parameter(rdbmsBuilder
                                            .getParameterMapper()
                                            .createParameter(value, null))
                                    .index(rdbmsBuilder
                                            .getConstantCounter()
                                            .getAndIncrement())
                                    .build())
                            .build());
                } else {
                    conditionAndFragments.add(RdbmsFunction.builder()
                            .pattern("{0} IS NULL")
                            .parameter(nestedItem.getValue())
                            .build());
                }
            }

            if (nestedIt.hasNext()) {
                final Map.Entry<OrderBy, RdbmsField> nestedItem = nestedIt.next();
                final Object value = getLastItemValue(rdbmsBuilder,
                        query.getSelect().getMainTarget().getType(),
                        seek,
                        nestedItem.getKey());

                if (value != null) {
                    conditionAndFragments.add(RdbmsFunction.builder()
                            .pattern(nestedItem.getKey().isDescending() ? "{0} < {1}" : "({0} > {1} OR {0} IS NULL)")
                            .parameter(nestedItem.getValue())
                            .parameter(RdbmsNamedParameter.builder()
                                    .parameter(rdbmsBuilder
                                            .getParameterMapper()
                                            .createParameter(value, null))
                                    .index(rdbmsBuilder
                                            .getConstantCounter()
                                            .getAndIncrement())
                                    .build())
                            .build());
                } else if (nestedItem.getKey().isDescending()) {
                    conditionAndFragments.add(RdbmsFunction.builder()
                            .pattern("{0} IS NOT NULL")
                            .parameter(nestedItem.getValue())
                            .build());
                }
            } else {
                conditionAndFragments.add(RdbmsFunction.builder()
                        .pattern("{0} " + (seek.isReverse() ? " < " : " > ") + "{1}")
                        .parameter(RdbmsColumn.builder()
                                .columnName(StatementExecutor.ID_COLUMN_NAME)
                                .partnerTable(query.getSelect())
                                .build())
                        .parameter(RdbmsNamedParameter.builder()
                                .parameter(rdbmsBuilder
                                        .getParameterMapper()
                                        .createParameter(lastId, null))
                                .index(rdbmsBuilder
                                        .getConstantCounter()
                                        .getAndIncrement())
                                .build())
                        .build());
            }

            if (!conditionAndFragments.isEmpty()) {
                conditionOrFragments.add(RdbmsFunction.builder()
                        .pattern(IntStream.range(0, conditionAndFragments.size())
                                .mapToObj(i -> "{" + i + "}").collect(Collectors.joining(" AND ")))
                        .parameters(conditionAndFragments)
                        .build());
            }
        }

        conditions.add(RdbmsFunction.builder()
                .pattern(IntStream.range(0, conditionOrFragments.size())
                        .mapToObj(i -> "{" + i + "}").collect(Collectors.joining(" OR ")))
                .parameters(conditionOrFragments)
                .build());

    }

    private List<RdbmsField> getOrderByFields(RdbmsBuilderContext resultSetBuilderContext, OrderBy orderBy) {
        final List<RdbmsField> orderByFields = rdbmsBuilder
                .mapFeatureToRdbms(orderBy.getFeature(), resultSetBuilderContext)
                .collect(Collectors.toList());
        return orderByFields;
    }

    private List<RdbmsOrderBy> getRdbmsOrderBy(RdbmsBuilderContext resultSetBuilderContext, OrderBy orderBy) {
        final List<RdbmsOrderBy> newOrderBys = getOrderByFields(resultSetBuilderContext, orderBy).stream()
                .map(o -> RdbmsOrderBy.builder()
                        .rdbmsField(o)
                        .descending(orderBy.isDescending())
                        .build())
                .collect(Collectors.toList());
        return newOrderBys;
    }

    private Map<Target, Collection<String>> getTargetMask(
            final Target target,
            final Map<String, Object> mask,
            final Map<Target, Collection<String>> result) {
        result.put(target, mask.entrySet().stream()
                .filter(e -> target.getType().getEAllAttributes().stream()
                        .anyMatch(a -> Objects.equals(a.getName(), e.getKey())))
                .map(e -> e.getKey())
                .collect(Collectors.toList()));

        Collection<ReferencedTarget> referencedTargets =
        mask.entrySet().stream()
                .filter(e -> target.getType().getEAllReferences().stream()
                        .anyMatch(r -> Objects.equals(r.getName(), e.getKey())))
                .map(e -> target.getReferencedTargets().stream()
                        .filter(rt -> Objects.equals(rt.getReference().getName(), e.getKey()))
                        .findAny().orElse(null))
                .filter(rt -> rt != null && !result.containsKey(rt.getTarget()))
                .collect(Collectors.toList());

        for (ReferencedTarget rt : referencedTargets) {
            @SuppressWarnings("unchecked")
            final Map<String, Object> _mask = (Map<String, Object>) mask.get(rt.getReference().getName());
            result.putAll(getTargetMask(rt.getTarget(), _mask, result));
        }
        return result;
    }

    private Object getLastItemValue(
            final RdbmsBuilder rdbmsBuilder,
            final EClass type,
            final DAO.Seek seek,
            final OrderBy orderBy) {
        AsmUtils asmUtils = new AsmUtils(rdbmsBuilder.getAsmModel().getResourceSet());
        if (!orderBy.getFeature().getTargetMappings().isEmpty()) {
            return seek.getLastItem()
                    .get(orderBy.getFeature().getTargetMappings().get(0).getTargetAttribute().getName());
        } else if (orderBy.getFeature().getTargetMappings().isEmpty() &&
                orderBy.getFeature() instanceof Attribute) {
            final EAttribute entityAttribute = ((Attribute) orderBy.getFeature()).getSourceAttribute();
            final EAttribute transferAttribute = type.getEAllAttributes().stream()
                    .filter(a -> Objects.equals(entityAttribute,
                            asmUtils.getMappedAttribute(a).orElse(null)))
                    .findAny()
                    .orElseThrow(() -> new IllegalArgumentException("Unable to find order by attribute of last item"));
            return seek.getLastItem().get(transferAttribute.getName());
        } else {
            throw new IllegalArgumentException("Unable to find order by attribute to last item");
        }
    }


    @Override
    public String toSql(SqlConverterContext converterContext) {
        final String prefix = converterContext.getPrefix();
        final Map<Node, String> prefixes = converterContext.getPrefixes();

        final Map<Node, String> newPrefixes = new HashMap<>();
        newPrefixes.putAll(prefixes);
        newPrefixes.put(query.getSelect(), prefix);
        newPrefixes.putAll(query.getSelect().getAllJoins().stream()
                .collect(Collectors.toMap(join -> join, join -> prefix)));
        // nested queries of sort keys refer to the listed record
        query.getOrderBys().forEach(o -> newPrefixes.put(o, prefix));
        if (owner != null) {
            newPrefixes.put(owner, prefix + getOwnerPrefix());
        }

        outerRecords.forEach(n -> newPrefixes.put(n, prefix + getOuterPrefix()));

        SqlConverterContext resultContext = converterContext.toBuilder()
                .prefixes(newPrefixes)
                .build();

        final Collection<String> allConditions = Stream
                .concat(
                        joins.stream().flatMap(j -> j.conditionToSql(resultContext).stream()),
                        conditions.stream().map(c -> c.toSql(resultContext.toBuilder()
                                .includeAlias(false)
                                .build()))
                )
                .collect(Collectors.toList());
        outerRecords.forEach(n -> allConditions.add(prefix + getOuterPrefix() + n.getAlias() + "." + StatementExecutor.ID_COLUMN_NAME +
                " = " + prefixes.getOrDefault(n, prefix) + n.getAlias() + "." + StatementExecutor.ID_COLUMN_NAME));
        if (isLateral()) {
            enclosingOwnerAlias = prefixes.getOrDefault(owner, prefix) + owner.getAlias();
            allConditions.add(prefix + getOwnerPrefix() + owner.getAlias() + "." + StatementExecutor.ID_COLUMN_NAME +
                    " = " + enclosingOwnerAlias + "." + StatementExecutor.ID_COLUMN_NAME);
        }

        if (ownerSelectedByNavigation) {
            allConditions.add(prefix + getOwnerPrefix() + owner.getAlias() + "." + StatementExecutor.ID_COLUMN_NAME +
                    " = " + getNavigationParentId(prefix));
        }
        if (correlated && !query.getSelect().isAggregated() && !query.getNavigationJoins().isEmpty() &&
                prefixes.containsKey(query.getBase())) {
            allConditions.add(getNavigationParentId(prefix) +
                    " = " + prefixes.get(query.getBase()) + query.getBase().getAlias() + "." + StatementExecutor.ID_COLUMN_NAME);
        }

        final List<String> orderByAttributes = orderBys.stream()
                .map(o -> o.toSql(resultContext))
                .collect(Collectors.toList());

        boolean multiplePaths = false;
        boolean foundManyCardinality = query.getBase() != null &&
                query.getBase().getFeatures().isEmpty();
        for (final Join j : query.getNavigationJoins()) {
            if (!foundManyCardinality &&
                    j instanceof ReferencedJoin &&
                    ((ReferencedJoin) j).getReference() != null &&
                    ((ReferencedJoin) j).getReference().isMany()) {
                foundManyCardinality = true;
            } else if (foundManyCardinality &&
                    (j instanceof ReferencedJoin ||
                            j instanceof ContainerJoin)) {
                multiplePaths = true;
            }
        }
        // a navigation from all records returns a record once, and its sort key is not a selected column (not allowed with DISTINCT)
        final boolean sortedNavigationFromAllRecords = ContainerReferenceUtil.navigatesFromAllRecords(query) &&
                query.getNavigationJoins().stream().anyMatch(j -> !j.getOrderBys().isEmpty());
        final boolean addDistinct = query.getLimit() != null && multiplePaths && skipParents && !sortedNavigationFromAllRecords;

        final String sql = getSelect(addDistinct, resultContext) +
                getBaseTableName(prefix, rdbmsBuilder.getDialect().getDualTable()) +
                getJoin(resultContext) +
                getWhere(allConditions) +
                getGroupBy(prefix) +
                getOrderBy(orderByAttributes) +
                getLimit() +
                getOffset();
        return sql;
    }

    private String getNavigationParentId(final String prefix) {
        return prefix + AGGREGATE_PREFIX + query.getAlias() + "." + getParentIdColumnAlias(query.getContainer());
    }

    private String getSelect(boolean addDistinct, SqlConverterContext converterContext) {
        if (count) {
            return "SELECT COUNT (1) ";
        }
        String columns = this.columns.stream()
                .map(c -> c.toSql(converterContext.toBuilder().includeAlias(true).build()))
                .sorted() // sorting serves debugging purposes only
                .collect(Collectors.joining(", "));
        return "SELECT " + (addDistinct ? "DISTINCT " : "") + columns;
    }

    private  String getBaseTableName(String prefix, String dual) {
        if (baseTableName != null) {
            return "\nFROM " + baseTableName + " AS " + prefix + query.getSelect().getAlias();
        }
        if (dual != null && joins.isEmpty()) {
            return "\n FROM " + dual;
        }
        return "";
    }

    private String getJoin(SqlConverterContext converterContext) {
        fixStaticJoins();
        final RdbmsJoin firstJoin = !joins.isEmpty() ? joins.get(0) : null;
        Map<RdbmsJoin, String> joinMap = joins.stream()
                .collect(Collectors.toMap(
                        j -> j,
                        j -> j.toSql(converterContext, baseTableName == null && Objects.equals(j, firstJoin))));

        return joins.stream()
                    .sorted(new RdbmsJoinComparator(joins))
                    .map(j -> {
                               joinConditionTableAliases.addAll(j.getJoinConditionTableAliases());
                               return joinMap.get(j);
                           })
                    .collect(Collectors.joining());
    }

    private void fixStaticJoins() {
        List<RdbmsJoin> staticJoins =
                joins.stream()
                        .filter(j -> query.getSelect() != null && j.getPartnerTable() != null &&
                                !Objects.equals(query.getSelect(), j.getPartnerTable()) &&
                                !Objects.equals(owner, j.getPartnerTable()) &&
                                !outerRecords.contains(j.getPartnerTable()) &&
                                // current join is not a partner table to any other join in this scope
                                joins.stream().noneMatch(jj -> j.getPartnerTable() != null &&
                                        jj.getAlias().equals(j.getPartnerTable().getAlias())))
                     .collect(Collectors.toList());

        for (RdbmsJoin staticJoin : staticJoins) {
            List<RdbmsJoin> dependantJoins = joins.stream().filter(j -> j.getPartnerTable() != null &&
                            j.getPartnerTable().getAlias().equals(staticJoin.getAlias()))
                    .collect(Collectors.toList());
            if (!dependantJoins.isEmpty()) {
                for (RdbmsJoin dependantJoin : dependantJoins) {
                    dependantJoin.setPartnerTable(query.getSelect());
                    dependantJoin.setPartnerColumnName(null);
                    dependantJoin.setOuter(true);
                }
                joins.remove(staticJoin);
            }
        }
    }

    private boolean isFeatureIncludedByMask(
            Feature f,
            Map<String, Object> mask,
            Map<Target, Collection<String>> targetMask) {
        return (mask == null &&
                f.getTargetMappings().stream()
                        .noneMatch(tm -> tm.getTargetAttribute() != null &&
                                AsmUtils.annotatedAsTrue(tm.getTargetAttribute(), "parameterized")) ||
                f.getTargetMappings().stream()
                        .anyMatch(tm -> tm.getTarget() == null ||
                        query.getSelect().getOrderBys().stream()
                                .anyMatch(o -> Objects.equals(o.getFeature(), f)) ||
                                query.getOrderBys().stream().anyMatch(o -> Objects.equals(o.getFeature(), f)) ||
                                targetMask.containsKey(tm.getTarget()) &&
                                        (tm.getTargetAttribute() == null ||
                                                targetMask.get(tm.getTarget()).contains(tm.getTargetAttribute().getName()))
                )
        );
    }

    private boolean isFeatureId(Feature f) {
        return f instanceof IdAttribute && EcoreUtil.equals(((IdAttribute) f).getNode(), query.getSelect());
    }

    private boolean isFeatureType(Feature f) {
        return f instanceof TypeAttribute && EcoreUtil.equals(((TypeAttribute) f).getNode(), query.getSelect());
    }

    private static String getWhere(Collection<String> allConditions) {
        if (!allConditions.isEmpty()) {
            return "\nWHERE (" + String.join(") AND (", allConditions) + ")";
        }
        return "";
    }

    private String getGroupBy(String prefix) {
        if (group) {
            return "\nGROUP BY " + prefix + AGGREGATE_PREFIX + query.getAlias() + "." +
                    getParentIdColumnAlias(query.getContainer());
        }
        return "";
    }

    private String getOrderBy(List<String> orderByAttributes) {
        // a count has a single row, databases reject sort keys that are not aggregated
        if (!count && !group && !query.getSelect().isAggregated() && !orderByAttributes.isEmpty()) {
            return "\nORDER BY " + String.join(", ", orderByAttributes);
        }
        return "";
    }

    private String getLimit() {
        if (query.getLimit() != null && query.getLimit() > 0) {
            return "\nLIMIT " + query.getLimit();
        }
        return "";
    }

    private String getOffset() {
        if (query.getLimit() != null && query.getLimit() > 0 && query.getOffset() != null && query.getOffset() > 0) {
            return "\nOFFSET " + query.getOffset();
        }
        return "";
    }

}
