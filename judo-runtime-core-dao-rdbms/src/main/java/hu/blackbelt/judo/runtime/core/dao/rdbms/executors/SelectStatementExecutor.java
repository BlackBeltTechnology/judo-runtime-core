package hu.blackbelt.judo.runtime.core.dao.rdbms.executors;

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

import java.io.Serializable;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneOffset;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import com.google.common.collect.Lists;
import hu.blackbelt.judo.dao.api.DAO;
import hu.blackbelt.judo.dao.api.IdentifierProvider;
import hu.blackbelt.judo.dao.api.Payload;
import hu.blackbelt.judo.dispatcher.api.FileType;
import hu.blackbelt.judo.meta.asm.runtime.AsmModel;
import hu.blackbelt.judo.meta.asm.runtime.AsmUtils;
import hu.blackbelt.judo.meta.expression.AttributeSelector;
import hu.blackbelt.judo.meta.expression.LogicalExpression;
import hu.blackbelt.judo.meta.expression.TypeName;
import hu.blackbelt.judo.meta.expression.builder.jql.CreateExpressionArguments;
import hu.blackbelt.judo.meta.expression.builder.jql.JqlExpressionBuilder;
import hu.blackbelt.judo.meta.expression.builder.jql.JqlExpressionBuildingContext;
import hu.blackbelt.judo.meta.expression.constant.BooleanConstant;
import hu.blackbelt.judo.meta.expression.constant.CustomData;
import hu.blackbelt.judo.meta.expression.constant.DateConstant;
import hu.blackbelt.judo.meta.expression.constant.DecimalConstant;
import hu.blackbelt.judo.meta.expression.constant.Instance;
import hu.blackbelt.judo.meta.expression.constant.IntegerConstant;
import hu.blackbelt.judo.meta.expression.constant.Literal;
import hu.blackbelt.judo.meta.expression.constant.MeasuredDecimal;
import hu.blackbelt.judo.meta.expression.constant.StringConstant;
import hu.blackbelt.judo.meta.expression.constant.TimeConstant;
import hu.blackbelt.judo.meta.expression.constant.TimestampConstant;
import hu.blackbelt.judo.meta.expression.logical.DateComparison;
import hu.blackbelt.judo.meta.expression.logical.DecimalComparison;
import hu.blackbelt.judo.meta.expression.logical.EnumerationComparison;
import hu.blackbelt.judo.meta.expression.logical.IntegerComparison;
import hu.blackbelt.judo.meta.expression.logical.KleeneExpression;
import hu.blackbelt.judo.meta.expression.logical.Like;
import hu.blackbelt.judo.meta.expression.logical.Matches;
import hu.blackbelt.judo.meta.expression.logical.NegationExpression;
import hu.blackbelt.judo.meta.expression.logical.StringComparison;
import hu.blackbelt.judo.meta.expression.logical.TimeComparison;
import hu.blackbelt.judo.meta.expression.logical.TimestampComparison;
import hu.blackbelt.judo.meta.expression.logical.UndefinedComparison;
import hu.blackbelt.judo.meta.expression.numeric.DecimalOppositeExpression;
import hu.blackbelt.judo.meta.expression.numeric.IntegerOppositeExpression;
import hu.blackbelt.judo.meta.expression.object.ObjectVariableReference;
import hu.blackbelt.judo.meta.expression.support.ExpressionModelResourceSupport;
import hu.blackbelt.judo.meta.jql.jqldsl.JqlExpression;
import hu.blackbelt.judo.meta.jql.runtime.JqlParser;
import hu.blackbelt.judo.meta.measure.Measure;
import hu.blackbelt.judo.meta.measure.Unit;
import hu.blackbelt.judo.meta.query.Attribute;
import hu.blackbelt.judo.meta.query.Feature;
import hu.blackbelt.judo.meta.query.FeatureTargetMapping;
import hu.blackbelt.judo.meta.query.Filter;
import hu.blackbelt.judo.meta.query.Function;
import hu.blackbelt.judo.meta.query.Node;
import hu.blackbelt.judo.meta.query.ReferencedJoin;
import hu.blackbelt.judo.meta.query.ReferencedTarget;
import hu.blackbelt.judo.meta.query.Select;
import hu.blackbelt.judo.meta.query.SubSelect;
import hu.blackbelt.judo.meta.query.SubSelectFeature;
import hu.blackbelt.judo.meta.query.SubSelectJoin;
import hu.blackbelt.judo.meta.query.Target;
import hu.blackbelt.judo.meta.rdbms.runtime.RdbmsModel;
import hu.blackbelt.judo.runtime.core.DataTypeManager;
import hu.blackbelt.judo.runtime.core.MetricsCancelToken;
import hu.blackbelt.judo.runtime.core.MetricsCollector;
import hu.blackbelt.judo.runtime.core.dao.rdbms.RdbmsParameterMapper;
import hu.blackbelt.judo.runtime.core.dao.rdbms.RdbmsResolver;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.RdbmsBuilder;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.RdbmsBuilderContext;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.model.RdbmsResultSet;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.model.SqlConverterContext;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.translators.AttributeSelectorTranslator;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.translators.BooleanConstantTranslator;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.translators.CustomDataTranslator;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.translators.DateComparisonTranslator;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.translators.DateConstantTranslator;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.translators.DecimalComparisonTranslator;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.translators.DecimalConstantTranslator;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.translators.DecimalOppositeTranslator;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.translators.EnumerationComparisonTranslator;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.translators.InstanceTranslator;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.translators.IntegerComparisonTranslator;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.translators.IntegerConstantTranslator;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.translators.IntegerOppositeTranslator;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.translators.KleeneTranslator;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.translators.LikeTranslator;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.translators.LiteralTranslator;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.translators.MatchesTranslator;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.translators.MeasuredDecimalConstantTranslator;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.translators.NegationTranslator;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.translators.ObjectVariableReferenceTranslator;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.translators.StringComparisonTranslator;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.translators.StringConstantTranslator;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.translators.TimeComparisonTranslator;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.translators.TimeConstantTranslator;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.translators.TimestampComparisonTranslator;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.translators.TimestampConstantTranslator;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.translators.Translator;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.translators.UndefinedComparisonTranslator;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.utils.ContainerReferenceUtil;
import hu.blackbelt.judo.runtime.core.dao.rdbms.query.utils.RdbmsAliasUtil;
import hu.blackbelt.judo.tatami.asm2query.Context;
import hu.blackbelt.judo.runtime.core.query.QueryFactory;
import hu.blackbelt.judo.tatami.core.TransformationTraceService;
import lombok.Builder;
import lombok.Getter;
import lombok.NonNull;
import lombok.ToString;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.tuple.Pair;
import org.eclipse.emf.common.util.URI;
import org.eclipse.emf.ecore.EAttribute;
import org.eclipse.emf.ecore.EClass;
import org.eclipse.emf.ecore.EClassifier;
import org.eclipse.emf.ecore.EDataType;
import org.eclipse.emf.ecore.EEnum;
import org.eclipse.emf.ecore.ENamedElement;
import org.eclipse.emf.ecore.EObject;
import org.eclipse.emf.ecore.EReference;
import org.eclipse.emf.ecore.util.EcoreUtil;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;

import static com.google.common.base.Preconditions.checkArgument;
import static hu.blackbelt.judo.meta.expression.constant.util.builder.ConstantBuilders.newInstanceBuilder;
import static hu.blackbelt.judo.meta.query.util.builder.QueryBuilders.newFilterBuilder;
import static hu.blackbelt.judo.meta.query.util.builder.QueryBuilders.newOrderByBuilder;
import static hu.blackbelt.judo.meta.query.util.builder.QueryBuilders.newSubSelectBuilder;

@Slf4j
public class SelectStatementExecutor extends StatementExecutor {

    private static final RowMapper<Map<String, Object>> ROW_MAPPER = new LocalDateTimeColumnMapRowMapper();

    private static final String METRICS_SELECT_PREPARE = "select-prepare";
    private static final String METRICS_SELECT_PROCESSING = "select-processing";
    private static final String METRICS_SELECT_QUERY = "select-query";

    private static final String METRICS_COUNT_PREPARE = "count-prepare";
    private static final String METRICS_COUNT_QUERY = "count-query";
    private static final String TRANSFEROBJECT_TYPE_KEY = "__transferObjectType";

    private final Translator translator = new Translator();
    private final MetricsCollector metricsCollector;
    @Getter
    private final RdbmsBuilder rdbmsBuilder;
    private final QueryFactory queryFactory;
    private final DataTypeManager dataTypeManager;
    private final int chunkSize;
    private final AsmUtils asmUtils;
    private final int maximumRecursionCount;

    @Builder
    public SelectStatementExecutor(@NonNull final AsmModel asmModel,
                                   @NonNull final RdbmsModel rdbmsModel,
                                   @NonNull final TransformationTraceService transformationTraceService,
                                   @NonNull final QueryFactory queryFactory,
                                   @NonNull final RdbmsParameterMapper rdbmsParameterMapper,
                                   @NonNull final RdbmsResolver rdbmsResolver,
                                   @NonNull final DataTypeManager dataTypeManager,
                                   @NonNull final IdentifierProvider identifierProvider,
                                   @NonNull final RdbmsBuilder rdbmsBuilder,
                                   @NonNull final MetricsCollector metricsCollector,
                                   @NonNull final Integer chunkSize,
                                   @NonNull final Integer maximumRecursionCount) {

        super(asmModel, rdbmsModel, transformationTraceService, rdbmsParameterMapper, rdbmsResolver, dataTypeManager.getCoercer(),
                identifierProvider);
        this.queryFactory = queryFactory;
        this.dataTypeManager = dataTypeManager;
        this.metricsCollector = metricsCollector;
        this.chunkSize = chunkSize;
        this.maximumRecursionCount = maximumRecursionCount;

        asmUtils = new AsmUtils(asmModel.getResourceSet());

        this.rdbmsBuilder = rdbmsBuilder;
        translator.getTranslators().put(MeasuredDecimal.class, MeasuredDecimalConstantTranslator.builder().build());
        translator.getTranslators().put(AttributeSelector.class, AttributeSelectorTranslator.builder().translator(translator).asmUtils(asmUtils).asmModelAdapter(queryFactory.getModelAdapter()).queryFactory(queryFactory).build());
        translator.getTranslators().put(BooleanConstant.class, BooleanConstantTranslator.builder().build());
        translator.getTranslators().put(CustomData.class, CustomDataTranslator.builder().build());
        translator.getTranslators().put(DateComparison.class, DateComparisonTranslator.builder().translator(translator).build());
        translator.getTranslators().put(DateConstant.class, DateConstantTranslator.builder().build());
        translator.getTranslators().put(DecimalComparison.class, DecimalComparisonTranslator.builder().translator(translator).build());
        translator.getTranslators().put(DecimalConstant.class, DecimalConstantTranslator.builder().build());
        translator.getTranslators().put(EnumerationComparison.class, EnumerationComparisonTranslator.builder().translator(translator).build());
        translator.getTranslators().put(Instance.class, InstanceTranslator.builder().asmUtils(asmUtils).build());
        translator.getTranslators().put(IntegerComparison.class, IntegerComparisonTranslator.builder().translator(translator).build());
        translator.getTranslators().put(IntegerConstant.class, IntegerConstantTranslator.builder().build());
        translator.getTranslators().put(KleeneExpression.class, KleeneTranslator.builder().translator(translator).build());
        translator.getTranslators().put(Literal.class, LiteralTranslator.builder().build());
        translator.getTranslators().put(Matches.class, MatchesTranslator.builder().translator(translator).build());
        translator.getTranslators().put(Like.class, LikeTranslator.builder().translator(translator).build());
        translator.getTranslators().put(NegationExpression.class, NegationTranslator.builder().translator(translator).build());
        translator.getTranslators().put(ObjectVariableReference.class, ObjectVariableReferenceTranslator.builder().translator(translator).build());
        translator.getTranslators().put(StringComparison.class, StringComparisonTranslator.builder().translator(translator).build());
        translator.getTranslators().put(StringConstant.class, StringConstantTranslator.builder().build());
        translator.getTranslators().put(TimestampComparison.class, TimestampComparisonTranslator.builder().translator(translator).build());
        translator.getTranslators().put(TimestampConstant.class, TimestampConstantTranslator.builder().build());
        translator.getTranslators().put(TimeComparison.class, TimeComparisonTranslator.builder().translator(translator).build());
        translator.getTranslators().put(TimeConstant.class, TimeConstantTranslator.builder().build());
        translator.getTranslators().put(UndefinedComparison.class, UndefinedComparisonTranslator.builder().translator(translator).build());
        translator.getTranslators().put(IntegerOppositeExpression.class, IntegerOppositeTranslator.builder().translator(translator).build());
        translator.getTranslators().put(DecimalOppositeExpression.class, DecimalOppositeTranslator.builder().translator(translator).build());
    }

    public Optional<Payload> selectMetadata(final NamedParameterJdbcTemplate jdbcTemplate, final EClass mappedTransferObjectType, final Serializable id) {
        EClass entityType;
        final MapSqlParameterSource parameters = new MapSqlParameterSource();

        try (MetricsCancelToken ignored = metricsCollector.start(METRICS_SELECT_PREPARE)) {
            entityType = asmUtils.getMappedEntityType(mappedTransferObjectType)
                    .orElseThrow(() -> new IllegalStateException("Invalid mapped transfer object type"));

            parameters.addValue("id",
                    getCoercer().coerce(id, rdbmsBuilder.getParameterMapper().getIdClassName()),
                    rdbmsBuilder.getParameterMapper().getIdSqlType());
        }

        final Collection<Map<String, Object>> results;
        try (MetricsCancelToken ignored = metricsCollector.start(METRICS_SELECT_QUERY)) {
            results = jdbcTemplate.query("SELECT " + StatementExecutor.ID_COLUMN_NAME + ", " +
                    StatementExecutor.ENTITY_TYPE_COLUMN_NAME + ", " +
                    StatementExecutor.ENTITY_VERSION_COLUMN_NAME + ", " +
                    StatementExecutor.ENTITY_CREATE_USERNAME_COLUMN_NAME + ", " +
                    StatementExecutor.ENTITY_CREATE_USER_ID_COLUMN_NAME + ", " +
                    StatementExecutor.ENTITY_CREATE_TIMESTAMP_COLUMN_NAME + ", " +
                    StatementExecutor.ENTITY_UPDATE_USERNAME_COLUMN_NAME + ", " +
                    StatementExecutor.ENTITY_UPDATE_USER_ID_COLUMN_NAME + ", " +
                    StatementExecutor.ENTITY_UPDATE_TIMESTAMP_COLUMN_NAME +
                    "\nFROM " + rdbmsBuilder.getTableName(entityType) +
                    "\nWHERE " + StatementExecutor.ID_COLUMN_NAME + " = :id", parameters, ROW_MAPPER);
        }

        if (!results.isEmpty()) {
            try (MetricsCancelToken ignored = metricsCollector.start(METRICS_SELECT_PROCESSING)) {
                final Map<String, Object> record = results.iterator().next();

                final java.util.function.Function<String, Object> extract = key -> record.entrySet().stream()
                        .filter(e -> key.equalsIgnoreCase(e.getKey()) && e.getValue() != null)
                        .map(Map.Entry::getValue)
                        .findAny()
                        .orElse(null);

                final Object idInRecord = extract.apply(StatementExecutor.ID_COLUMN_NAME);
                final Object entityTypeInRecord = extract.apply(StatementExecutor.ENTITY_TYPE_COLUMN_NAME);
                final Object entityVersionInRecord = extract.apply(StatementExecutor.ENTITY_VERSION_COLUMN_NAME);
                final Object entityCreateUsernameInRecord = extract.apply(StatementExecutor.ENTITY_CREATE_USERNAME_COLUMN_NAME);
                final Object entityCreateUserIdInRecord = extract.apply(StatementExecutor.ENTITY_CREATE_USER_ID_COLUMN_NAME);
                final Object entityCreateTimestampInRecord = extract.apply(StatementExecutor.ENTITY_CREATE_TIMESTAMP_COLUMN_NAME);
                final Object entityUpdateUsernameInRecord = extract.apply(StatementExecutor.ENTITY_UPDATE_USERNAME_COLUMN_NAME);
                final Object entityUpdateUserIdInRecord = extract.apply(StatementExecutor.ENTITY_UPDATE_USER_ID_COLUMN_NAME);
                final Object entityUpdateTimestampInRecord = extract.apply(StatementExecutor.ENTITY_UPDATE_TIMESTAMP_COLUMN_NAME);

                return Optional.of(Payload.map(
                        getIdentifierProvider().getName(), getCoercer().coerce(idInRecord, getIdentifierProvider().getType()),
                        StatementExecutor.ENTITY_TYPE_MAP_KEY, getCoercer().coerce(entityTypeInRecord, String.class),
                        StatementExecutor.ENTITY_VERSION_MAP_KEY, getCoercer().coerce(entityVersionInRecord, Integer.class),
                        StatementExecutor.ENTITY_CREATE_USERNAME_MAP_KEY, getCoercer().coerce(entityCreateUsernameInRecord, String.class),
                        StatementExecutor.ENTITY_CREATE_USER_ID_MAP_KEY, getCoercer().coerce(entityCreateUserIdInRecord, getIdentifierProvider().getType()),
                        StatementExecutor.ENTITY_CREATE_TIMESTAMP_MAP_KEY, getCoercer().coerce(entityCreateTimestampInRecord, LocalDateTime.class),
                        StatementExecutor.ENTITY_UPDATE_USERNAME_MAP_KEY, getCoercer().coerce(entityUpdateUsernameInRecord, String.class),
                        StatementExecutor.ENTITY_UPDATE_USER_ID_MAP_KEY, getCoercer().coerce(entityUpdateUserIdInRecord, getIdentifierProvider().getType()),
                        StatementExecutor.ENTITY_UPDATE_TIMESTAMP_MAP_KEY, getCoercer().coerce(entityUpdateTimestampInRecord, LocalDateTime.class)
                ));
            }
        } else {
            return Optional.empty();
        }
    }


    /**
     * Execute a logical query on a given JDBC template and return result set.
     *
     * @param jdbcTemplate             JDBC template
     * @param mappedTransferObjectType transfer object type of results
     * @param ids                      instance IDs
     * @param queryCustomizer          query customizer
     * @return result set (list of records) that can has embedded result sets
     */
    public Collection<Payload> executeSelect(final NamedParameterJdbcTemplate jdbcTemplate,
                                             final EClass mappedTransferObjectType,
                                             Collection<Serializable> ids,
                                             final DAO.QueryCustomizer queryCustomizer) {
        try (MetricsCancelToken ignored = metricsCollector.start(METRICS_SELECT_PREPARE);
             RdbmsBuilder.ConstantFieldsScope constantFields = rdbmsBuilder.openConstantFields()) {
            final Select _select = queryFactory.getQuery(mappedTransferObjectType)
                    .orElseThrow(() -> new IllegalArgumentException("Could not determinate query for mapped transfer object type: " +
                            AsmUtils.getClassifierFQName(mappedTransferObjectType)));

            final Select select;
            if (queryCustomizer != null &&
                    (queryCustomizer.getFilter() != null ||
                        queryCustomizer.getOrderByList() != null &&
                        !queryCustomizer.getOrderByList().isEmpty() ||
                        queryCustomizer.getSeek() != null)) {
                select = clone(_select);
            } else {
                select = _select;
            }
            final SubSelect query = newSubSelectBuilder()
                    .withSelect(select)
                    .withAlias("")
                    .build();

            applyQueryCustomizer(query, queryCustomizer, false);
            if (queryCustomizer != null &&
                    queryCustomizer.getInstanceIds() != null &&
                    ids != null) {
                ids.addAll(queryCustomizer.getInstanceIds());
            } else if (queryCustomizer != null &&
                    queryCustomizer.getInstanceIds() != null &&
                    ids == null) {
                ids = queryCustomizer.getInstanceIds();
            }

            final Map<Target, Map<Serializable, Payload>> result =
                    runQuery(jdbcTemplate, query,false, ids, null, Collections.emptyList(),
                            queryCustomizer != null ? queryCustomizer.getSeek() : null,
                            queryCustomizer != null && queryCustomizer.isWithoutFeatures(),
                            queryCustomizer != null ? queryCustomizer.getMask() : null,
                            queryCustomizer != null ? queryCustomizer.getParameters() : null, true, new Stack<>()).getResultSet();

            final Collection<Payload> ret = result.get(select.getMainTarget()).values();
            if (queryCustomizer != null &&
                    (queryCustomizer.getOrderByList() != null &&
                            !queryCustomizer.getOrderByList().isEmpty() ||
                            queryCustomizer.getSeek() != null)) {
                final List<Payload> list = new ArrayList<>(ret);
                if (queryCustomizer.getSeek() != null && queryCustomizer.getSeek().isReverse()) {
                    Collections.reverse(list);
                }
                return list;
            } else {
                return new HashSet<>(ret);
            }
        }
    }

    /**
     * Execute a logical query on a given JDBC template and return the number of records.
     *
     * @param jdbcTemplate             JDBC template
     * @param mappedTransferObjectType transfer object type of results
     * @param ids                      instance IDs
     * @param queryCustomizer          query customizer
     * @return number of records that can has embedded result sets
     */
    public long countSelect(final NamedParameterJdbcTemplate jdbcTemplate,
                            final EClass mappedTransferObjectType,
                            Collection<Serializable> ids,
                            final DAO.QueryCustomizer queryCustomizer) {
        try (MetricsCancelToken ignored = metricsCollector.start(METRICS_COUNT_PREPARE);
             RdbmsBuilder.ConstantFieldsScope constantFields = rdbmsBuilder.openConstantFields()) {
            final Select _select = queryFactory.getQuery(mappedTransferObjectType)
                    .orElseThrow(() -> new IllegalArgumentException("Could not determinate query for mapped transfer object type: " +
                            AsmUtils.getClassifierFQName(mappedTransferObjectType)));

            final Select select;
            if (queryCustomizer != null && queryCustomizer.getFilter() != null) {
                select = clone(_select);
            } else {
                select = _select;
            }
            final SubSelect query = newSubSelectBuilder()
                    .withSelect(select)
                    .withAlias("")
                    .build();

            applyQueryCustomizer(query, queryCustomizer, true);
            if (queryCustomizer != null &&
                    queryCustomizer.getInstanceIds() != null &&
                    ids != null) {
                ids.addAll(queryCustomizer.getInstanceIds());
            } else if (queryCustomizer != null && queryCustomizer.getInstanceIds() != null && ids == null) {
                ids = queryCustomizer.getInstanceIds();
            }
            return countQuery(jdbcTemplate, query, ids, Collections.emptyList(),
                    queryCustomizer != null ? queryCustomizer.getParameters() : null);
        }
    }

    public Payload executeSelect(final NamedParameterJdbcTemplate jdbcTemplate,
                                 final EAttribute attribute,
                                 final Map<String, Object> parameters) {
        try (MetricsCancelToken ignored = metricsCollector.start(METRICS_SELECT_PREPARE);
             RdbmsBuilder.ConstantFieldsScope constantFields = rdbmsBuilder.openConstantFields()) {
            final SubSelect subSelect = queryFactory.getDataQuery(attribute)
                    .orElseThrow(() -> new IllegalStateException("Query for static data not prepared yet"));

            final Map<Target, Map<Serializable, Payload>> results =
                    runQuery(jdbcTemplate, subSelect, false,null, null, Collections.emptyList(), null,
                            false, Collections.singletonMap(attribute.getName(), true), parameters, true, new Stack<>()).getResultSet();

            final Collection<Payload> resultSet = results.get(subSelect.getSelect().getMainTarget()).values();
            checkArgument(resultSet.size() == 1, "Invalid result set");

            final Payload result = resultSet.iterator().next();
            return Payload.asPayload(Collections.singletonMap(attribute.getName(), result.get(attribute.getName())));
        }
    }

    /**
     * Execute a logical query on a given JDBC template and return result set.
     *
     * @param jdbcTemplate    JDBC template
     * @param reference       reference that is used by navigation from parents to get results
     * @param ids             instance IDs (if reference is not set) or parent IDs (if reference is set)
     * @param queryCustomizer query customizer
     * @return result set (list of records) that can has embedded result sets
     */
    public Collection<Payload> executeSelect(final NamedParameterJdbcTemplate jdbcTemplate,
                                             final EReference reference,
                                             final Collection<Serializable> ids,
                                             final DAO.QueryCustomizer queryCustomizer) {
        try (MetricsCancelToken ignored = metricsCollector.start(METRICS_SELECT_PREPARE);
             RdbmsBuilder.ConstantFieldsScope constantFields = rdbmsBuilder.openConstantFields()) {
            final EClass referenceHolder = reference.getEContainingClass();

            final SubSelect _query;
            if (!AsmUtils.isEntityType(referenceHolder) && !asmUtils.isMappedTransferObjectType(referenceHolder)) {
                _query = queryFactory.getNavigation(reference).orElseThrow(
                        () -> new IllegalArgumentException("Navigation not found for reference: " +
                                AsmUtils.getReferenceFQName(reference)));
            } else {
                final Select base = queryFactory.getQuery(reference.getEContainingClass())
                        .orElseThrow(() -> new IllegalArgumentException("Could not get query for: " +
                                AsmUtils.getReferenceFQName(reference)));

                final Optional<SubSelect> subSelect = base.getSubSelects().stream()
                        .filter(s -> s.getTransferRelation() != null && Objects.equals(s.getTransferRelation(), reference))
                        .findAny();

                checkArgument(subSelect.isPresent(), "Subselect must be prepared by query factory");
                _query = subSelect.get();
            }

            final SubSelect query;
            if (queryCustomizer != null &&
                    (queryCustomizer.getFilter() != null ||
                        queryCustomizer.getOrderByList() != null &&
                        !queryCustomizer.getOrderByList().isEmpty() ||
                        queryCustomizer.getSeek() != null)) {
                if (_query.eContainer() != null) {
                    Node _container = (Node) clone(_query.eContainer());
                    query = _container.getSubSelects().stream()
                            .filter(ss -> Objects.equals(ss.getAlias(), _query.getAlias()))
                            .findAny()
                            .orElseThrow(() -> new IllegalStateException("SubSelect not cloned correctly"));
                } else {
                    query = clone(_query);
                }
                final Select select = clone(_query.getSelect());
                query.setSelect(select);
            } else {
                query = _query;
            }

            applyQueryCustomizer(query, queryCustomizer, false);

            Collection<Serializable> instanceIds;
            final Collection<Serializable> parentIds;
            final boolean useIdsAsParents = !(query.getNavigationJoins().isEmpty() && !queryFactory.isStaticReference(reference)) ||
                    ContainerReferenceUtil.usesContainerWithoutNavigation(query);

            if (useIdsAsParents) {
                instanceIds = null;
                parentIds = isOwnerRequired(query, ids) ? ids : null;
            } else {
                instanceIds = ids;
                parentIds = Collections.emptySet();
            }
            if (queryCustomizer != null && queryCustomizer.getInstanceIds() != null && instanceIds != null) {
                instanceIds.addAll(queryCustomizer.getInstanceIds());
            } else if (queryCustomizer != null && queryCustomizer.getInstanceIds() != null && instanceIds == null) {
                instanceIds = queryCustomizer.getInstanceIds();
            }

            final Map<Target, Map<Serializable, Payload>> subQueryResults =
                    runQuery(jdbcTemplate, query, false, instanceIds, parentIds,
                            Collections.singletonList(reference),
                            queryCustomizer != null ? queryCustomizer.getSeek() : null,
                            queryCustomizer != null && queryCustomizer.isWithoutFeatures(),
                            queryCustomizer != null ? queryCustomizer.getMask() : null,
                            queryCustomizer != null ? queryCustomizer.getParameters() : null, true, new Stack<>())
                            .getResultSet();

            final Target subQueryTarget = query.getSelect().getMainTarget();

            final Collection<Payload> results = queryFactory.isOrdered(reference) ||
                    queryCustomizer != null &&
                            (queryCustomizer.getOrderByList() != null &&
                                    !queryCustomizer.getOrderByList().isEmpty() ||
                                    queryCustomizer.getSeek() != null) ? new ArrayList<>() : new HashSet<>();

            final String subParentKey = RdbmsAliasUtil.getParentIdColumnAlias(query.getContainer());
            for (Payload subQueryRecord : subQueryResults.get(subQueryTarget).values()) {
                if (subParentKey != null) {
                    if (log.isTraceEnabled() && !subQueryRecord.containsKey(subParentKey)) { // container record of subquery record found
                        log.trace("Unknown parent ID ({})", subParentKey);
                    }
                    subQueryRecord.remove(subParentKey); // remove parent key from subquery record because it will be added as nested list
                }
                results.add(subQueryRecord);
            }

            if (queryCustomizer != null &&
                    queryCustomizer.getSeek() != null &&
                    queryCustomizer.getSeek().isReverse()) {
                if (results instanceof List) {
                    Collections.reverse((List) results);
                }
            }
            return results;
        }
    }

    /**
     * Execute a logical query on a given JDBC template and return number of records.
     *
     * @param jdbcTemplate    JDBC template
     * @param reference       reference that is used by navigation from parents to get results
     * @param ids             instance IDs (if reference is not set) or parent IDs (if reference is set)
     * @param queryCustomizer query customizer
     * @return number of records that can has embedded result sets
     */
    public long countSelect(final NamedParameterJdbcTemplate jdbcTemplate,
                            final EReference reference,
                            final Collection<Serializable> ids,
                            final DAO.QueryCustomizer queryCustomizer) {
        try (MetricsCancelToken ignored = metricsCollector.start(METRICS_COUNT_PREPARE);
             RdbmsBuilder.ConstantFieldsScope constantFields = rdbmsBuilder.openConstantFields()) {
            final EClass referenceHolder = reference.getEContainingClass();

            final SubSelect _query;
            if (!AsmUtils.isEntityType(referenceHolder) && !asmUtils.isMappedTransferObjectType(referenceHolder)) {
                _query = queryFactory.getNavigation(reference)
                        .orElseThrow(() -> new IllegalArgumentException("Navigation not found for reference: " +
                                AsmUtils.getReferenceFQName(reference)));
            } else {
                final Select base = queryFactory.getQuery(reference.getEContainingClass())
                        .orElseThrow(() -> new IllegalArgumentException("Could not get query for: " +
                                AsmUtils.getReferenceFQName(reference)));

                final Optional<SubSelect> subSelect = base.getSubSelects().stream()
                        .filter(s -> s.getTransferRelation() != null &&
                                Objects.equals(s.getTransferRelation(), reference))
                        .findAny();

                checkArgument(subSelect.isPresent(), "Subselect must be prepared by query factory");
                _query = subSelect.get();
            }

            final SubSelect query;
            if (queryCustomizer != null) {
                if (_query.eContainer() != null) {
                    Node _container = (Node) clone(_query.eContainer());
                    query = _container.getSubSelects().stream()
                            .filter(ss -> Objects.equals(ss.getAlias(), _query.getAlias()))
                            .findAny()
                            .orElseThrow(() -> new IllegalStateException("SubSelect not cloned correctly"));
                } else {
                    query = clone(_query);
                }
                final Select select = clone(_query.getSelect());
                query.setSelect(select);
            } else {
                query = _query;
            }

            applyQueryCustomizer(query, queryCustomizer, true);

            Collection<Serializable> instanceIds;
            final Collection<Serializable> parentIds;
            final boolean useIdsAsParents = !(query.getNavigationJoins().isEmpty() && !queryFactory.isStaticReference(reference)) ||
                    ContainerReferenceUtil.usesContainerWithoutNavigation(query);
            if (useIdsAsParents) {
                instanceIds = null;
                parentIds = isOwnerRequired(query, ids) ? ids : null;
            } else {
                instanceIds = ids;
                parentIds = Collections.emptySet();
            }
            if (queryCustomizer != null &&
                    queryCustomizer.getInstanceIds() != null &&
                    instanceIds != null) {
                instanceIds.addAll(queryCustomizer.getInstanceIds());
            } else if (queryCustomizer != null &&
                    queryCustomizer.getInstanceIds() != null &&
                    instanceIds == null) {
                instanceIds = queryCustomizer.getInstanceIds();
            }
            return countQuery(jdbcTemplate, query, instanceIds, parentIds,
                    queryCustomizer != null ? queryCustomizer.getParameters() : null);
        }
    }

    /**
     * A reference can be queried without an owner. If it navigates from all records and does not use its owner (self) then the
     * result is the same for every owner.
     */
    private static boolean isOwnerRequired(final SubSelect query, final Collection<Serializable> ids) {
        final boolean ownerKnown = ids != null && ids.stream().anyMatch(Objects::nonNull);
        return ownerKnown || !ContainerReferenceUtil.navigatesFromAllRecords(query) || ContainerReferenceUtil.usesContainer(query);
    }

    private void applyQueryCustomizer(final SubSelect query,
                                      final DAO.QueryCustomizer queryCustomizer,
                                      boolean applyFilterOnly) {
        final EClass mainTarget = query.getSelect().getMainTarget().getType();

        if (queryCustomizer != null && queryCustomizer.getFilter() != null) {
            final Filter filter = createFilter(mainTarget, query.getSelect(), queryCustomizer.getFilter());
            query.getSelect().getFilters().add(filter);
        }
        if (!applyFilterOnly) {
            final boolean reverse = queryCustomizer != null && queryCustomizer.getSeek() != null && queryCustomizer.getSeek().isReverse();
            if (queryCustomizer != null &&
                    queryCustomizer.getOrderByList() != null &&
                    !queryCustomizer.getOrderByList().isEmpty()) {

                final Map<EAttribute, Feature> mainFeatures = query.getSelect().getFeatures().stream()
                        .filter(f -> (f instanceof Attribute ||
                                f instanceof Function ||
                                f instanceof SubSelectFeature) &&
                                f.getTargetMappings().stream()
                                        .anyMatch(tm -> Objects.equals(tm.getTarget(), query.getSelect().getMainTarget())))
                        .collect(Collectors.toMap(f -> f.getTargetMappings().stream()
                                .filter(tm -> Objects.equals(tm.getTarget(), query.getSelect().getMainTarget()))
                                .findAny().get().getTargetAttribute(), f -> f));

                query.getNavigationJoins().forEach(j -> j.getOrderBys().clear());
                query.getSelect().getOrderBys().clear();
                query.getOrderBys().clear();
                query.getSelect().getOrderBys().addAll(queryCustomizer.getOrderByList().stream()
                        .map(o -> newOrderByBuilder()
                                .withFeature(mainFeatures.get(o.getAttribute()))
                                .withDescending(reverse != o.isDescending())
                                .build())
                        .collect(Collectors.toList()));
            }
            if (queryCustomizer != null && queryCustomizer.getSeek() != null) {
                query.setLimit(queryCustomizer.getSeek().getLimit());
                if (queryCustomizer.getSeek().getOffset() > 0) {
                    query.setOffset(queryCustomizer.getSeek().getOffset());
                }
            }
        }
    }

    private <T extends EObject> T clone(final T original) {
        final EcoreUtil.Copier copier = new EcoreUtil.Copier(true, true);

        synchronized (original.eResource()) {
            final T result = (T) copier.copy(original);
            copier.copyReferences();
            return result;
        }
    }

    private Filter createFilter(final EClass type, final Node node, final String filterExpressionString) {
        // TODO - use request ID in URI
        final ExpressionModelResourceSupport expressionModelResourceSupport = ExpressionModelResourceSupport.expressionModelResourceSupportBuilder()
                .uri(URI.createURI("expression:filter-" + UUID.randomUUID()))
                .build();
        final JqlExpressionBuilder<EClassifier, EDataType, EEnum, EClass, EAttribute, EReference, EClass, EAttribute, EReference, EClassifier, Measure, Unit> jqlExpressionBuilder =
                new JqlExpressionBuilder<>(queryFactory.getModelAdapter(), expressionModelResourceSupport.getResource());
        final TypeName typeName = jqlExpressionBuilder
                .buildTypeName(type)
                .orElseThrow(() -> new IllegalStateException("Invalid type name"));

        @SuppressWarnings("rawtypes") final JqlExpressionBuildingContext context = new JqlExpressionBuildingContext();
        final Instance _this = newInstanceBuilder()
                .withName("this")
                .withElementName(typeName)
                .build();
        context.pushVariable(_this);

        JqlExpression filterExpressionJql;
        synchronized (this) {
            filterExpressionJql = new JqlParser().parseString(filterExpressionString);
        }
        final LogicalExpression filterExpression = (LogicalExpression)
                jqlExpressionBuilder.createExpression(CreateExpressionArguments.<EClass, EClass, EClassifier>builder()
                                                                               .withJqlExpression(filterExpressionJql)
                                                                               .withContext(context)
                                                                               .build());

        final LogicalExpression translatedFilterExpression = (LogicalExpression) translator.apply(filterExpression);

        if (log.isDebugEnabled()) {
            log.debug("Translated transfer object filter to entity filter:\n    {}\n => {}", filterExpression, translatedFilterExpression);
        }

        final Feature filter = queryFactory.dataExpressionToFeature(translatedFilterExpression, Context.builder()
                .createdQueryObjects(new ArrayList<>())
                .node(node)
                .sourceCounter(queryFactory.getNextSourceIndex())
                .targetCounter(queryFactory.getNextTargetIndex())
                .variables(Collections.singletonMap("self", node))
                .build(), null, null);
        return newFilterBuilder()
                .withAlias("_f" + node.getAlias())
                .withFeature(filter)
                .build();
    }

    @Builder
    @Getter
    private static class QueryResult {
        Map<Target, Map<Serializable, Payload>> resultSet;
        Integer count;
    }

    /**
     * Run logical subquery and return result set.
     * <p>
     * Result set is a map of which key is the target definition and value is map of records. Names may be different
     * from ASM model in result set because most of the RDBMS implementations are case-insensitive, the problem is
     * handled by this method.
     *
     * @param jdbcTemplate    JDBC template
     * @param query           logical (sub)query
     * @param instanceIds     instance IDs to select
     * @param parentIds       set of parent IDs that the subquery records are embedded in (as list items)
     * @param referenceChain  list of references
     * @param withoutFeatures load data without features (i.e. for validating requests)
     * @param mask            mask containing features to get
     * @param queryParameters query parameters
     * @param skipParents     skip parent IDs from result
     * @return result set
     */
    private QueryResult runQuery(
            final NamedParameterJdbcTemplate jdbcTemplate,
            final SubSelect query,
            final boolean count,
            final Collection<Serializable> instanceIds,
            final Collection<Serializable> parentIds,
            final List<EReference> referenceChain,
            final DAO.Seek seek,
            final boolean withoutFeatures,
            final Map<String, Object> mask,
            final Map<String, Object> queryParameters,
            final boolean skipParents,
            final Stack<SubSelect> subSelectStack
    ) {

        // get JDBC result set and process the records
        if (log.isDebugEnabled()) {
            log.debug("Running query: {}", referenceChain.stream()
                    .map(r -> r.getName())
                    .collect(Collectors.joining(".")));
        }
        if (log.isTraceEnabled()) {
            log.trace(" - logical query:\n{}", query.getSelect());
        }
        if (log.isDebugEnabled()) {
            log.debug("Instance IDs: {}", instanceIds);
            log.debug("Parent IDs: {}", parentIds);
        }


        final RdbmsResultSet resultSetHandler = RdbmsResultSet.builder()
                .query(query)
                .builderContext(RdbmsBuilderContext.builder()
                        .parentIdFilterQuery(parentIds != null ? query : null)
                        .rdbmsBuilder(rdbmsBuilder)
                        .queryParameters(queryParameters)
                        .build())
                .count(count)
                .filterByInstances(instanceIds != null)
                .seek(seek)
                .withoutFeatures(withoutFeatures)
                .mask(mask)
                .skipParents(skipParents)
                .build();

        final List<Chunk> chunks = new ArrayList<>();
        if (parentIds != null) {
            final List<List<Serializable>> _parentIds = parentIds.isEmpty() ?
                    Collections.singletonList(Collections.emptyList()) :
                    Lists.partition(new ArrayList<>(parentIds), chunkSize);
            for (List<Serializable> p : _parentIds) {
                if (instanceIds != null) {
                    final List<List<Serializable>> _instanceIds = instanceIds.isEmpty() ?
                            Collections.singletonList(Collections.emptyList()) :
                            Lists.partition(new ArrayList<>(instanceIds), chunkSize);
                    chunks.addAll(_instanceIds.stream()
                            .map(i -> Chunk.<Serializable>builder().parentIds(p).instanceIds(i).build())
                            .toList());
                } else {
                    chunks.add(Chunk.<Serializable>builder().parentIds(p).build());
                }
            }
        } else if (instanceIds != null) {
            final List<List<Serializable>> _instanceIds = instanceIds.isEmpty() ?
                    Collections.singletonList(Collections.emptyList()) :
                    Lists.partition(new ArrayList<>(instanceIds), chunkSize);
            chunks.addAll(_instanceIds.stream().map(i -> Chunk.<Serializable>builder().instanceIds(i).build()).toList());
        } else {
            chunks.add(Chunk.<Serializable>builder().build());
        }

        // the map that will store results
        final Map<Target, Map<Serializable, Payload>> results = query.getSelect().getTargets().stream()
                .collect(Collectors.toMap(target -> target, target -> new LinkedHashMap<>()));
        AtomicLong recordNumber = new AtomicLong(0);
        final SelectStatementExecutorQueryMetaCache metaCache = count ? null : new SelectStatementExecutorQueryMetaCache(query, mask, referenceChain);

        for (SelectStatementExecutor.Chunk chunk : chunks) {
            if (log.isDebugEnabled()) {
                log.debug("Running chunk: {}", chunk);
            }
            final MapSqlParameterSource sqlParameters = new MapSqlParameterSource();
            if (chunk.parentIds != null) {
                sqlParameters.addValue(RdbmsAliasUtil.getParentIdsKey(query.getSelect()),
                        chunk.parentIds.stream()
                                .map(id -> getCoercer().coerce(id, getRdbmsParameterMapper().getIdClassName()))
                                .collect(Collectors.toList()));
            }
            if (chunk.instanceIds != null) {
                sqlParameters.addValue(RdbmsAliasUtil.getInstanceIdsKey(query.getSelect()),
                        chunk.instanceIds.stream()
                                .map(id -> getCoercer().coerce(id, getRdbmsParameterMapper().getIdClassName()))
                                .collect(Collectors.toList()));
            }


            final String sql = resultSetHandler.toSql(
                    SqlConverterContext.builder()
                            .coercer(getCoercer())
                            .sqlParameters(sqlParameters)
                            .prefixes(Collections.emptyMap())
                            .build()
            );
            if (log.isDebugEnabled()) {
                log.debug("SQL:\n--------------------------------------------------------------------------------\n{}", sql);
                log.debug("Parameters: {}", sqlParameters.getValues());
            }
            if (count) {
                try (MetricsCancelToken ct = metricsCollector.start(METRICS_COUNT_QUERY)) {
                    recordNumber.addAndGet(jdbcTemplate.queryForObject(sql, sqlParameters, Integer.class));
                }
            } else {
                List<Map<String, Object>> resultSet = new ArrayList<>();
                try (MetricsCancelToken ct = metricsCollector.start(METRICS_SELECT_QUERY)) {
                    resultSet = jdbcTemplate.query(sql, sqlParameters, ROW_MAPPER);
                }
                try (MetricsCancelToken ct = metricsCollector.start(METRICS_SELECT_PROCESSING)) {
                    mapResults(results, query, resultSet, chunk, metaCache, withoutFeatures);
                }
            }
        }

        // once, after the last chunk: records of different chunks can refer to the same record
        if (!count && !withoutFeatures) {
            try (MetricsCancelToken ct = metricsCollector.start(METRICS_SELECT_PROCESSING)) {
                runSubQueries(jdbcTemplate, query, metaCache, results, mask, queryParameters, subSelectStack);
            }
        }

        return QueryResult.builder()
                .count(recordNumber.intValue())
                .resultSet(results).build();
    }

    private void mapResults(final Map<Target, Map<Serializable, Payload>> results,
                            final SubSelect query,
                            final List<Map<String, Object>> resultSet,
                            final SelectStatementExecutor.Chunk chunk,
                            final SelectStatementExecutorQueryMetaCache metaCache,
                            final boolean withoutFeatures) {
        // key used to identify parent instance in subselects
        final String parentKey = RdbmsAliasUtil.getParentIdColumnAlias(query.getContainer());

        for (Map<String, Object> record : resultSet) {

            if (log.isDebugEnabled()) {
                log.debug("Processing record:\n{}", record);
            }

            // map containing records by target (extracted from current JDBC record)
            final Map<Target, Payload> recordsByTarget = new HashMap<>();
            // IDs of current JDBC record by targets
            final Map<Target, Serializable> idsByTarget = new HashMap<>();
            // Unset (NULL) target references in database
            final List<Target> nullTargets = new ArrayList<>();

            for (Target target : query.getSelect().getTargets()) {
                recordsByTarget.put(target, Payload.asPayload(new ConcurrentHashMap<>()));
            }
            if (chunk.parentIds != null && parentKey != null) {
                recordsByTarget.get(query.getSelect().getMainTarget()).put(parentKey, new HashSet<>());
            }

            for (Map.Entry<String, Object> field : record.entrySet()) {
                if (log.isTraceEnabled()) {
                    log.trace("  - key: {}", field.getKey());
                    log.trace("  - value: {} ({})", field.getValue(),
                            field.getValue() != null ? field.getValue().getClass().getName() : "-");
                }
                final Optional<Node> idSource = metaCache.getSources(field.getKey());
                final Optional<Node> metaField = metaCache.getMetaField(field.getKey());
                final Optional<String> metaFieldName = metaCache.getMetaFieldName(field.getKey());

                if (idSource.isPresent()) {
                    if (log.isTraceEnabled()) {
                        log.trace("    - id source: {}", idSource.get().getAlias());
                    }

                    final List<Target> foundTargets = metaCache.getIdFieldTargets(field.getKey())
                            .orElseThrow();

                    if (!foundTargets.isEmpty()) {
                        for (Target target : foundTargets) {
                            if (log.isTraceEnabled()) {
                                log.trace("    - id target: {}", target);
                            }
                            final Serializable id = getCoercer().coerce(field.getValue(), getIdentifierProvider().getType());
                            recordsByTarget.get(target).put(getIdentifierProvider().getName(), id);

                            idsByTarget.put(target, id);
                            if (id == null) {
                                nullTargets.add(target);
                            }
                        }
                    } else {
                        if (log.isTraceEnabled()) {
                            log.trace("    - no target of ID, source alias: {}, column: {}",
                                    idSource.get().getAlias(),
                                    field.getKey());
                        }
                    }
                } else if (metaField.isPresent()) {
                    if (log.isTraceEnabled()) {
                        log.trace("    - meta source: {}", metaField.get().getAlias());
                    }

                    final List<Target> foundTargets = metaCache.getMetaFieldTargets(field.getKey()).orElseThrow();

                    if (!foundTargets.isEmpty()) {
                        for (Target target : foundTargets) {
                            if (log.isTraceEnabled()) {
                                log.trace("    - meta target: {}", target);
                            }

                            final Object value;
                            if (ENTITY_CREATE_TIMESTAMP_MAP_KEY.equals(metaFieldName.get()) ||
                                    ENTITY_UPDATE_TIMESTAMP_MAP_KEY.equals(metaFieldName.get())) {
                                value = getCoercer().coerce(field.getValue(), LocalDateTime.class);
                            } else if (ENTITY_CREATE_USER_ID_MAP_KEY.equals(metaFieldName.get()) ||
                                    ENTITY_UPDATE_USER_ID_MAP_KEY.equals(metaFieldName.get())) {
                                value = getCoercer().coerce(field.getValue(), getIdentifierProvider().getType());
                            } else {
                                value = field.getValue();
                            }

                            recordsByTarget.get(target).put(metaFieldName.get(), value);
                        }
                    } else {
                        if (log.isTraceEnabled()) {
                            log.trace("    - no target of type, source alias: {}, column: {}",
                                    metaField.get().getAlias(),metaFieldName.get());
                        }
                    }
                } else if (chunk.parentIds != null && parentKey != null && parentKey.equalsIgnoreCase(field.getKey())) {
                    final Serializable id = getCoercer().coerce(field.getValue(), getIdentifierProvider().getType());
                    if (log.isTraceEnabled()) {
                        log.trace("    - parent key: {}", parentKey);
                    }
                    recordsByTarget.get(query.getSelect().getMainTarget()).getAs(Collection.class, parentKey).add(id);
                } else {
                    final Set<Target> foundTargets = new HashSet<>();
                    for (Target target : query.getSelect().getTargets()) {
                        if (log.isTraceEnabled()) {
                            log.trace("   - target: {}", target);
                        }
                        Optional<FeatureTargetMapping> featureTargetMapping = metaCache.getFeatureTargetMapping(field.getKey());
                        if (featureTargetMapping.isPresent()) { // attribute found in the current target

                            Object convertedValue = getFieldValue(field, featureTargetMapping.get());
                            if (log.isTraceEnabled()) {
                                log.trace("    - converted value: {}", convertedValue);
                            }
                            recordsByTarget.get(featureTargetMapping.get().getTarget())
                                    .put(featureTargetMapping.get().getTargetAttribute().getName(), convertedValue);
                            foundTargets.add(featureTargetMapping.get().getTarget());
                        }
                    }
                    if (log.isDebugEnabled() && foundTargets.isEmpty()) {
                        log.debug("No target found for {}, value: {}", field.getKey(), field.getValue());
                    }
                }
            }

            // replace payload with null if ID of target is NULL
            for (Target target : nullTargets) {
                recordsByTarget.put(target, null);
            }

            // a joined record can come again in several rows: keep the first payload, because the earlier rows refer to it
            // and its lists are filled by subqueries later
            idsByTarget.forEach((target, id) -> {
                if (id != null && !Objects.equals(query.getSelect().getMainTarget(), target)) {
                    final Payload earlier = results.get(target).get(id);
                    if (earlier != null) {
                        recordsByTarget.put(target, earlier);
                    }
                }
            });

            for (Target target : query.getSelect().getTargets().stream()
                    .filter(target -> recordsByTarget.get(target) != null).toList()) {
                if (log.isTraceEnabled()) {
                    log.trace("  - setting containments of {}", target);
                }

                if (!withoutFeatures) {
                    // set containments that are selected in single (joined) query
                    for (ReferencedTarget c : metaCache.getSingleContainmentReferenceTargets(target)) {
                        if (log.isTraceEnabled()) {
                            log.trace("    - add: {} AS {}", c.getTarget(), c.getReference().getName());
                        }
                        if (!Objects.equals(query.getSelect().getMainTarget(), c.getTarget())) {
                            final Map<String, Object> containment = recordsByTarget.get(c.getTarget());
                            recordsByTarget.get(target).put(c.getReference().getName(), containment);
                        } else {
                            recordsByTarget.get(target).put(c.getReference().getName(), null);
                        }
                    }

                    // set containments that will be selected in separate query (multiple relationship or aggregation) to empty list
                    metaCache.getMultipleContainmentReferenceTargets(target).forEach(c ->
                            recordsByTarget.get(target).put(c.getReference().getName(),
                                    queryFactory.isOrdered(c.getReference()) ? new ArrayList<>() : new HashSet<>()));
                }

                // set all results of targets in result
                if (idsByTarget.containsKey(target) && idsByTarget.get(target) != null) {
                    final Serializable targetID = idsByTarget.get(target);

                    if (parentKey != null &&
                            results.get(target).containsKey(targetID) &&
                            results.get(target).get(targetID).get(parentKey) != null) {
                        if (log.isDebugEnabled()) {
                            log.debug("Record already added, add new parentId only");
                        }
                        final Collection<Serializable> currentParentIds = results.get(target).get(targetID).getAs(Collection.class, parentKey);
                        if (log.isTraceEnabled()) {
                            log.trace("Current  parent IDs: {}", currentParentIds);
                        }
                        final Collection<Serializable> newParentIds = recordsByTarget.get(target).getAs(Collection.class, parentKey);
                        if (log.isTraceEnabled()) {
                            log.trace("New parent IDs: {}", newParentIds);
                        }
                        currentParentIds.addAll(newParentIds);
                    } else {
                        results.get(target).put(idsByTarget.get(target), recordsByTarget.get(target));
                    }
                } else if (idsByTarget.isEmpty() && Objects.equals(query.getSelect().getMainTarget(), target)) {
                    final Serializable tmpId = getCoercer().coerce(UUID.randomUUID(), getRdbmsParameterMapper().getIdClassName());
                    results.get(target).put(tmpId, recordsByTarget.get(target));
                }
            }

            if (log.isTraceEnabled()) {
                log.trace("Records by target:\n{}", recordsByTarget);
            }
        }
    }

    private void runSubQueries(final NamedParameterJdbcTemplate jdbcTemplate,
                               final SubSelect query,
                               final SelectStatementExecutorQueryMetaCache metaCache,
                               final Map<Target, Map<Serializable, Payload>> results,
                               final Map<String, Object> mask,
                               final Map<String, Object> queryParameters,
                               final Stack<SubSelect> subSelectStack) {
        for (Pair<List<EReference>, List<SubSelect>> e : metaCache.getSingleEmbeddedReferences()) {
            for (SubSelect subSelect : e.getValue()) {
                long cnt = subSelectStack.stream().filter(s -> s == subSelect).count();
                if (cnt < maximumRecursionCount) {
                    subSelectStack.push(subSelect);
                    try {
                        runSubQuery(jdbcTemplate, query, subSelect, e.getKey(), results,
                                mask != null ? (Map<String, Object>) mask.get(subSelect.getTransferRelation().getName()) : null,
                                queryParameters, subSelectStack);
                    } finally {
                        subSelectStack.pop();
                    }
                }
            }
        }

        if (log.isTraceEnabled()) {
            log.trace("Query results:\n{}", results);
        }
    }

    private Object getFieldValue(Map.Entry<String, Object> field, FeatureTargetMapping featureTargetMapping) {
        final Feature feature = (Feature) featureTargetMapping.eContainer();

        if (log.isTraceEnabled()) {
            log.trace("    - attribute: {}", feature);
        }
        final EAttribute attribute = featureTargetMapping.getTargetAttribute();
        final Optional<String> customTypeName =
                AsmUtils.getExtensionAnnotationCustomValue(attribute,
                        "constraints",
                        "customType",
                        false);

        final Object convertedValue;
        if (field.getValue() != null) {
            final String className;
            Object value = field.getValue();
            if (customTypeName.isPresent()) {
                if (log.isDebugEnabled()) {
                    log.debug("Using custom type: {}", customTypeName.get());
                }
                final Optional<EDataType> dataType = asmUtils.resolve(customTypeName.get())
                        .filter(type -> type instanceof EDataType)
                        .map(type -> (EDataType) type);
                checkArgument(dataType.isPresent(), "Unknown data type: " +
                        customTypeName.get());
                className = dataTypeManager.getCustomTypeName(dataType.get()).
                        orElse(null);
                checkArgument(className != null, "Unregistered custom type: " +
                        dataType.get().getInstanceClassName());
            } else if (attribute.getEAttributeType() instanceof EEnum) {
                className = Integer.class.getName();
            } else if (AsmUtils.isByteArray(attribute.getEAttributeType())) {
                className = FileType.class.getName();
            } else {
                className = attribute.getEAttributeType().getInstanceClassName();
            }

            // converters of custom types are registered for the JDBC type
            if (customTypeName.isPresent() && value instanceof LocalDateTime) {
                value = Timestamp.valueOf((LocalDateTime) value);
            }

            // jdbc adds unnecessary offset from client
            if (AsmUtils.isTimestamp(attribute.getEAttributeType()) && value instanceof Timestamp) {
                LocalDateTime localDateTime = ((Timestamp) value).toLocalDateTime();
                if (OffsetDateTime.class.getName().equals(className)) {
                    value = OffsetDateTime.of(localDateTime, ZoneOffset.UTC);
                } else if (LocalDateTime.class.getName().equals(className)) {
                    value = localDateTime;
                }
            } else if (AsmUtils.isTime(attribute.getEAttributeType()) && value instanceof Time) {
                long millis = ((Time) value).getTime() % 1000;
                if (millis < 0) {
                    millis = 1000 - Math.abs(millis);
                }
                LocalTime localTime = ((Time) value).toLocalTime().withNano((int) (millis * 1_000_000));
                if (OffsetTime.class.getName().equals(className)) {
                    value = OffsetTime.of(localTime, ZoneOffset.UTC);
                } else if (LocalTime.class.getName().equals(className)) {
                    value = localTime;
                }
            }

            convertedValue = getCoercer().coerce(value, className);
        } else {
            convertedValue = null;
        }
        return convertedValue;
    }

    /**
     * Return the given query's record count.
     * <p>
     *
     * @param jdbcTemplate    JDBC template
     * @param query           logical (sub)query
     * @param instanceIds     instance IDs to select
     * @param parentIds       set of parent IDs that the subquery records are embedded in (as list items)
     * @param queryParameters query parameters
     * @return result set
     */
    private long countQuery(
            final NamedParameterJdbcTemplate jdbcTemplate,
            final SubSelect query,
            final Collection<Serializable> instanceIds,
            final Collection<Serializable> parentIds,
            final Map<String, Object> queryParameters) {

        return runQuery(jdbcTemplate,
                query,
                true,
                instanceIds,
                parentIds,
                Collections.emptyList(),
                null,
                false,
                new HashMap<>(),
                queryParameters,
                true, new Stack<>()).getCount();
    }

    private void runSubQuery(final NamedParameterJdbcTemplate jdbcTemplate,
                             final SubSelect query,
                             final SubSelect subSelect,
                             final List<EReference> referenceChain,
                             final Map<Target, Map<Serializable, Payload>> results,
                             final Map<String, Object> mask,
                             final Map<String, Object> queryParameters,
                             final Stack<SubSelect> subSelectStack) {
        checkArgument(subSelect.getTransferRelation() != null,
                "SubSelect must have transfer relation");

        final List<EReference> newReferenceChain = new ArrayList<>();
        newReferenceChain.addAll(referenceChain);
        newReferenceChain.add(subSelect.getTransferRelation());

        if (log.isTraceEnabled()) {
            log.trace("Preparing subselect: {} joining {}", subSelect.getTransferRelation().getName(),
                    subSelect.getNavigationJoins().stream().map(j ->
                            (j instanceof ReferencedJoin)
                                    ? ((ReferencedJoin) j).getReference().getName()
                                    : "?").collect(Collectors.joining(", ")));
        }
        Optional<Target> subTarget = query.getSelect().getTargets().stream()
                .filter(t -> Objects.equals(t.getNode(), subSelect.getContainer()))
                .findAny();
        if (subTarget.isPresent()) {
            final Set<Serializable> ids = results.get(subTarget.get()).keySet();
            if (!ids.isEmpty()) {
                if (ids.size() == 1 ||
                        (Objects.equals(subSelect.getBase(), query.getSelect()) ||
                                query.getSelect().getAllJoins().contains(subSelect.getBase())) &&
                                subSelect.getLimit() == null &&
                                !ContainerReferenceUtil.usesContainerInOrdering(subSelect)) {
                    executeSubQuery(jdbcTemplate, query, subSelect, newReferenceChain, results, ids, mask, queryParameters, subSelectStack);
                } else {
                    for (Serializable id : ids) {
                        executeSubQuery(jdbcTemplate, query, subSelect, newReferenceChain, results, Collections.singleton(id), mask, queryParameters, subSelectStack);
                    }
                }
            }
        } else {
            throw new UnsupportedOperationException("Not supported yet");
        }
    }

    @SuppressWarnings({ "unchecked", "rawtypes" })
    private void executeSubQuery(final NamedParameterJdbcTemplate jdbcTemplate,
                                 final SubSelect query,
                                 final SubSelect subSelect,
                                 final List<EReference> newReferenceChain,
                                 final Map<Target, Map<Serializable, Payload>> results,
                                 final Collection<Serializable> ids,
                                 final Map<String, Object> mask,
                                 final Map<String, Object> queryParameters,
                                 final Stack<SubSelect> subSelectStack) {
        if (log.isTraceEnabled()) {
            log.trace("  IDs: {}", ids);
        }

        // map storing subquery results, it will be filled by recursive call
        final Map<Target, Map<Serializable, Payload>> subQueryResults =
                 runQuery(jdbcTemplate, subSelect, false, null, ids, newReferenceChain, null, false, mask, queryParameters, false, subSelectStack)
                        .getResultSet();

        if (log.isDebugEnabled()) {
            log.debug("Processing subquery results: {}", newReferenceChain.stream()
                    .map(ENamedElement::getName)
                    .collect(Collectors.joining(".")));
        }

        final Target subQueryTarget = subSelect.getSelect().getMainTarget();
        final String subParentKey = RdbmsAliasUtil.getParentIdColumnAlias(subSelect.getContainer());
        // result of an object selector has no owner, unless its filter uses the owner (self)
        final boolean ownerUnknown = subSelect.getPartner() instanceof SubSelectJoin &&
                !ContainerReferenceUtil.usesContainerInObjectSelector(subSelect);
        if (log.isTraceEnabled()) {
            log.trace("  - subquery target: {}", subQueryTarget);
            log.trace("  - parent key: {}", subParentKey);
        }

        for (Payload subQueryRecord : subQueryResults.get(subQueryTarget).values()) {
            final Collection<Serializable> parentIds = (Collection<Serializable>) subQueryRecord.get(subParentKey);
            if (log.isTraceEnabled()) {
                log.trace("    - parent IDs: {}", parentIds);
            }

            checkArgument(parentIds != null, "Unknown parent ID");
            final Collection<Payload> containers = new ArrayList<>();
            if (parentIds.isEmpty()) {
                checkArgument(ids.size() == 1, "Parent IDs must be single");
                final Serializable id = ids.iterator().next();
                if (log.isTraceEnabled()) {
                    log.trace("      - (parent) ID: {}", id);
                }
                final Target target = query.getSelect().getMainTarget();
                if (log.isTraceEnabled()) {
                    log.trace("        - target: {}", target);
                }
                checkArgument(results.containsKey(target), "No target found in results");

                final Map<Serializable, Payload> targetResult = results.get(target);
                if (targetResult.containsKey(id)) {
                    containers.add(targetResult.get(id));
                } else {
                    if (ownerUnknown) {
                        if (log.isDebugEnabled()) {
                            log.debug("No (parent) ID found in container but object selector used, adding all targets");
                        }
                        containers.addAll(targetResult.values());
                    } else {
                        if (log.isDebugEnabled()) {
                            log.debug("No (parent) ID found in container result");
                        }
                    }
                }
            } else {
                for (Serializable parentId : parentIds) {
                    if (log.isTraceEnabled()) {
                        log.trace("      - parent ID: {}", parentId);
                    }
                    for (Target target : query.getSelect().getTargets()) {
                        if (log.isTraceEnabled()) {
                            log.trace("        - target: {}", target);
                        }
                        checkArgument(results.containsKey(target), "No target found in results");

                        final Map<Serializable, Payload> targetResult = results.get(target);
                        String classifierFQName = AsmUtils.getClassifierFQName(target.getType());
                        if (targetResult.containsKey(parentId)) {
                            Payload payload = targetResult.get(parentId);
                            payload.putIfAbsent(TRANSFEROBJECT_TYPE_KEY, classifierFQName);
                            containers.add(payload);
                        } else {
                            if (ownerUnknown) {
                                if (log.isDebugEnabled()) {
                                    log.debug("No parent ID found in container but object selector used, adding all targets");
                                }
                                Collection<Payload> payloads = targetResult.values();
                                for (Payload payload : payloads) {
                                    payload.putIfAbsent(TRANSFEROBJECT_TYPE_KEY, classifierFQName);
                                }
                                containers.addAll(payloads);
                            } else {
                                if (log.isDebugEnabled()) {
                                    log.debug("No parent ID found in container result");
                                }
                            }
                        }
                    }
                }
            }
            for (Payload container : containers) {
                EReference transferRelation = subSelect.getTransferRelation();

                final Object containment = container.get(transferRelation.getName());
                final boolean initialized = containment != null; // initialized if containment key already present and value is not null
                final boolean many = transferRelation.isMany();

                if (initialized && many) {
                    ((Collection) containment).add(subQueryRecord);
                } else if (!initialized && !many) {
                    container.put(transferRelation.getName(), subQueryRecord);
                } else {
                    String referenceFQName = AsmUtils.getReferenceFQName(transferRelation);
                    if (initialized) { // && !many
                        log.debug("Single containment is already set: {}", referenceFQName);
                        final Object containmentId = ((Payload) containment).get(getIdentifierProvider().getName());
                        final Object subQueryRecordId = subQueryRecord.get(getIdentifierProvider().getName());
                        if (!Objects.equals(containmentId, subQueryRecordId)) {
                            log.warn("Single containment is already set with different ID: {} != {}", containmentId, subQueryRecordId);
                        }
                    } else { // !initialized && many
                        // Check if container's TransferObjectType contains the transferRelation in meta level
                        if (!container.containsKey(TRANSFEROBJECT_TYPE_KEY)
                            || (asmUtils.resolve(container.getAs(String.class, TRANSFEROBJECT_TYPE_KEY)).orElse(null) instanceof EClass transferEClass
                                && transferEClass.getEAllReferences().stream().anyMatch(r -> AsmUtils.getReferenceFQName(r).equals(referenceFQName)))) {
                            throw new IllegalStateException("List is not initialized: " + referenceFQName);
                        }
                    }
                }

                container.remove(TRANSFEROBJECT_TYPE_KEY);
            }

            subQueryRecord.remove(subParentKey); // remove parent key from subquery record because it will be added as nested list
        }
    }

    @Builder
    @ToString
    private static class Chunk {

        Collection<Serializable> parentIds;

        Collection<Serializable> instanceIds;
    }
}
