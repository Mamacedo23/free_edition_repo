"""Documentos GraphQL tal como los envía la UI de Query History (Apollo, con __typename),
capturados del workspace el 2026-12-17. Son endpoints internos y pueden cambiar sin aviso."""

HISTORY_STATEMENT_BY_ID = '''query HistoryStatementById($id: ID!, $queryStartTimeMs: Long) @component(name: "DBSQLX.QueryHistory") {
  lakehouseSqlQuery(id: $id, queryStartTimeMs: $queryStartTimeMs) {
    ...HistoryStatement
    __typename
  }
}

fragment HistoryStatement on LakehouseSqlQuery {
  id
  status
  queryText
  queryStartTimeMs
  queryEndTimeMs
  lastUpdatedAtMs
  queryDurationClass
  user {
    id
    name
    displayName
    __typename
  }
  executedAsUser {
    id
    name
    displayName
    __typename
  }
  sparkUiUrl
  endpointId
  workspaceId
  errorMessage
  lookupKey
  isFinal
  metrics {
    ...HistoryStatementMetrics
    __typename
  }
  channelUsed {
    name
    dbsqlVersion
    __typename
  }
  internalQuerySource {
    ...HistoryStatementQuerySource
    __typename
  }
  statementType
  canSubscribeToLiveQuery
  plansState
  queryMetadata {
    queryParameters {
      ...HistoryStatementQueryParameters
      __typename
    }
    isStreaming
    hasAiOperators
    writeDataset
    usagePolicyMetadata {
      effectiveUsagePolicyId
      usagePolicyId
      effectiveMaxSlots
      isExecutionEffectiveUsagePolicyLimited
      effectiveServerlessComputeId
      rateLimitTag
      sessionGroupId
      autoscalerMaxSlots
      estimatedSlotsUsed
      lastUpdatedTimeMs
      __typename
    }
    triggeredPipelineInfo {
      triggeredPipelineId
      triggeredUpdateId
      __typename
    }
    maxInsightTaskDurationMs
    insightTaskDurations {
      insightHash
      taskDurationMs
      __typename
    }
    costControlMetadata {
      effectiveServerlessComputeId
      effectiveCostControlTShirtSize
      __typename
    }
    __typename
  }
  canManageEndpoint
  isCancelable
  cacheQueryId
  queryTags {
    key
    value
    __typename
  }
  __typename
}

fragment HistoryStatementMetrics on LakehouseQueryMetrics {
  reydenDriverMetrics {
    name
    count
    sum
    __typename
  }
  streamingSourceMetrics {
    sourceId
    metrics {
      name
      value
      unit
      __typename
    }
    __typename
  }
  totalTimeMs
  readBytes
  rowsProducedCount
  compilationTimeMs
  executionTimeMs
  queuedProvisioningTimeMs
  queuedOverloadTimeMs
  readRemoteBytes
  writeRemoteBytes
  readCacheBytes
  spillToDiskBytes
  taskTotalTimeMs
  readFilesCount
  totalFilesCount
  readPartitionsCount
  totalPartitionsCount
  photonTotalTimeMs
  rowsReadCount
  resultFetchTimeMs
  networkSentBytes
  resultFromCache
  prunedBytes
  prunedFilesCount
  provisioningQueueStartTimestamp
  overloadingQueueStartTimestamp
  queryCompilationStartTimestamp
  planningTimeMs
  queryExecutionTimeMs
  metadataTimeMs
  bytesReadFromCachePercentage
  planningPhases {
    phase
    durationMs
    __typename
  }
  writeRemoteFiles
  writeRemoteRows
  taskTimeOverTimeRange {
    entries {
      taskCompletedTimeMs
      __typename
    }
    interval
    __typename
  }
  projectedRemainingWallclockTimeMs
  projectedRemainingTaskTotalTimeMs
  queueEndTimeMs
  taskProgress {
    plannedTaskCount
    activeTaskCount
    completedTaskCount
    completedPartitionCount
    pendingTaskCount
    failedTaskCount
    __typename
  }
  __typename
}

fragment HistoryStatementQuerySource on LakehouseSqlQuerySource {
  parentStatementId
  driverInfo {
    driverName
    versionNumber
    simbaBrandingVendor
    biToolEntry
    __typename
  }
  clientCallContext {
    lineNumber
    __typename
  }
  scheduledBy
  sourceQueryId
  dashboardId
  alertId
  alertV2Id
  jobId
  runId
  notebookId
  commandId
  commandRunId
  runnableCommandId
  isDatabricksSqlExecApi
  entryPoint
  dashboardV3Id
  genieSpaceId
  pipelineId
  pipelineUpdateId
  dbsqlSessionId
  datasetIds
  appId
  __typename
}

fragment HistoryStatementQueryParameters on LakehouseQueryParameters {
  namedParameters {
    namedQueryParametersEntries {
      name
      value {
        exprs {
          ...HistoryStatementExpressionNode
          __typename
        }
        __typename
      }
      __typename
    }
    __typename
  }
  posParameters {
    posQueryParameters {
      exprs {
        ...HistoryStatementExpressionNode
        __typename
      }
      __typename
    }
    __typename
  }
  isTruncated
  __typename
}

fragment HistoryStatementExpressionNode on LakehouseExpressionNode {
  id
  tag
  dataType {
    typeName
    typeDdl
    redactedTypeDdl
    __typename
  }
  literal {
    ...HistoryStatementLiteral
    __typename
  }
  seqExpression {
    children
    __typename
  }
  function {
    functionName
    arguments
    __typename
  }
  alias {
    expr
    name
    metadata
    __typename
  }
  sortOrder {
    child
    direction
    nullOrdering
    __typename
  }
  lambdaFunction {
    function
    arguments {
      nameParts
      __typename
    }
    __typename
  }
  window {
    windowFunction
    partitionSpec
    orderSpec
    __typename
  }
  unresolvedExtractValue {
    child
    extraction
    __typename
  }
  updateFields {
    structExpression
    fieldName
    valueExpression
    __typename
  }
  unresolvedNamedLambdaVariable {
    nameParts
    __typename
  }
  namedArgumentExpression {
    key
    value
    __typename
  }
  __typename
}

fragment HistoryStatementLiteral on LakehouseLiteral {
  dataType {
    typeName
    typeDdl
    redactedTypeDdl
    __typename
  }
  intValue
  longValue
  doubleValue
  floatValue
  byteValue
  shortValue
  stringValue
  booleanValue
  decimalValue {
    value
    precision
    scale
    __typename
  }
  binaryValue
  timestampValue
  timestampNtzValue
  dateValue
  calendarIntervalValue {
    months
    days
    microseconds
    __typename
  }
  dayTimeIntervalValue
  yearMonthIntervalValue
  __typename
}'''

HISTORY_STATEMENT_PLAN_METADATA = '''query HistoryStatementPlanMetadata($metadataInput: SqlgatewayHistoryListQueryPlanMetadatasInput!) @component(name: "DBSQLX.QueryHistory") {
  sqlgatewayHistoryListQueryPlanMetadatas(input: $metadataInput) {
    apiError {
      code
      message
      helpUrl
      traceId
      __typename
    }
    hasNextPage
    nextPageToken
    queryPlanMetadatas {
      ...QueryPlanMetadata
      __typename
    }
    __typename
  }
}

fragment QueryPlanMetadata on SqlgatewayHistoryQueryPlanMetaData {
  id
  queryId
  queryStartTimeMs
  durationMs
  metrics {
    ...QueryPlanMetadataMetrics
    __typename
  }
  queryTextAndError {
    queryText
    errorMessage
    __typename
  }
  callStack {
    callStackEntries {
      frameType
      procedureIdentifier
      lineNumber
      procedureCallId
      __typename
    }
    __typename
  }
  statusId
  __typename
}

fragment QueryPlanMetadataMetrics on SqlgatewayHistoryQueryPlanMetrics {
  readBytes
  rowsReadCount
  totalTimeMs
  microbatchDurationBreakdown {
    triggerExecutionMs
    addBatchMs
    getBatchMs
    latestOffsetMs
    queryPlanningMs
    commitOffsetsMs
    walCommitMs
    commitBatchMs
    __typename
  }
  streamingBacklogMetrics {
    sourceName
    backlogBytes
    backlogFiles
    backlogSeconds
    __typename
  }
  streamingLatencyMetrics {
    sourceQueuingLatency {
      p0
      p50
      p90
      p95
      p99
      __typename
    }
    processingLatency {
      p0
      p50
      p90
      p95
      p99
      __typename
    }
    endToEndLatency {
      p0
      p50
      p90
      p95
      p99
      __typename
    }
    __typename
  }
  __typename
}'''

HISTORY_STATEMENT_PLAN_BY_ID = '''query HistoryStatementPlanById($input: SqlgatewayHistoryGetQueryPlanInput!, $includeExpressionChildren: Boolean = false) @component(name: "DBSQLX.QueryHistory") {
  sqlgatewayHistoryGetQueryPlan(input: $input) {
    apiError {
      code
      message
      helpUrl
      traceId
      __typename
    }
    plans {
      ...ExecutionGraph
      __typename
    }
    __typename
  }
}

fragment ExecutionGraph on SqlgatewayHistoryExecutionGraph {
  edges {
    ...Edge
    __typename
  }
  errorMessage
  executionId
  parentExecutionId
  missingReason
  qualifiers
  nodes {
    ...Node
    __typename
  }
  photonExplain {
    ...PhotonExplain
    __typename
  }
  source
  sparkUiUrl
  stageData {
    ...StageData
    __typename
  }
  timeCompletedMs
  timeSubmittedMs
  __typename
}

fragment Edge on SqlgatewayHistoryExecutionGraphEdge {
  fromId
  toId
  __typename
}

fragment Node on SqlgatewayHistoryExecutionGraphNode {
  collapsed
  expressions {
    ...GraphExpression
    children @include(if: $includeExpressionChildren) {
      sql
      tag
      children {
        sql
        tag
        __typename
      }
      __typename
    }
    __typename
  }
  externalDataSourceData {
    ...NodeExternalDataSource
    __typename
  }
  hidden
  id
  keyMetrics {
    ...KeyMetrics
    __typename
  }
  metaData {
    ...NodeMetadata
    __typename
  }
  metrics {
    ...NodeMetrics
    __typename
  }
  name
  stageLinks
  subgraphParent
  tag
  insightIds
  operatorIds @include(if: $includeExpressionChildren)
  matchKey @includeSafex(name: "databricks.fe.queryInsights.keepNodeSelectionOnRefresh", defaultValue: false, testDefault: true)
  __typename
}

fragment KeyMetrics on SqlgatewayHistoryExecutionGraphKeyMetrics {
  durationMs
  peakMemoryBytes
  rowsNum
  __typename
}

fragment GraphExpression on SqlgatewayHistoryExecutionGraphExpression {
  errorMessage
  sql
  tag
  insightIds
  __typename
}

fragment NodeMetrics on SqlgatewayHistoryExecutionGraphMetric {
  hidden
  key
  label
  maxValue
  medValue
  metricType
  minValue
  value
  insightTypes
  __typename
}

fragment NodeMetadata on SqlgatewayHistoryExecutionGraphMeta {
  hidden
  key
  label
  value
  values
  insightIds
  metaValues {
    value
    insightIds
    __typename
  }
  __typename
}

fragment NodeExternalDataSource on SqlgatewayHistoryExternalDataSourceData {
  externalSqlQueryText
  externalSqlQueryTextIsTruncated
  externalSqlQueryUntruncatedTextLength
  __typename
}

fragment StageData on SqlgatewayHistoryStageData {
  attemptId
  completionTime
  description
  details
  diskBytesSpilled
  endTimeMs
  executorRunTimeMs
  failureReason
  firstTaskLaunchedTime
  keyMetrics {
    ...KeyMetrics
    __typename
  }
  lostTaskTimeMs
  name
  numActiveTasks
  numCompleteTasks
  numCompletedIndices
  numFailedTasks
  numKilledTasks
  numTasks
  remoteBytesRead
  schedulingPool
  stageId
  startTimeMs
  status
  submissionTime
  wastedTimeMs
  __typename
}

fragment PhotonExplain on SqlgatewayHistoryPhotonExplainGraphNode {
  category
  exprId
  params {
    paramName
    paramValue
    __typename
  }
  reason
  sparkPlanId
  __typename
}'''

HISTORY_STATEMENT_INSIGHTS = '''query HistoryStatementInsights($input: SqlgatewayHistoryListInsightsInternalInput!) @component(name: "DBSQLX.QueryHistory") {
  sqlgatewayHistoryListInsightsInternal(input: $input) {
    res {
      ...HistoryStatementInsight
      __typename
    }
    configs {
      ...HistoryStatementInsightConfig
      __typename
    }
    hasPageToken
    nextPageToken
    apiError {
      code
      message
      helpUrl
      traceId
      errorDetails {
        ... on ErrorDetailErrorInfo {
          reason
          domain
          metadata
          __typename
        }
        ... on ErrorDetailRequestInfo {
          requestId
          servingData
          __typename
        }
        __typename
      }
      __typename
    }
    __typename
  }
}

fragment HistoryStatementInsight on SqlgatewayHistoryInsightWithConfig {
  body
  bodyUntruncated
  recommendation
  simplifiedRecommendation
  docUrl
  typeName
  visibility
  insightHash
  insight {
    id
    type {
      ...HistoryStatementInsightType
      __typename
    }
    context {
      tableContext {
        tableName
        __typename
      }
      tableKeysContext {
        tableName
        keys
        tableLayout
        __typename
      }
      tableStatsContext {
        tableName
        statsType
        statsStatus
        __typename
      }
      photonExplanationContext {
        reason
        operatorName
        expressionName
        message
        __typename
      }
      taskSkewContext {
        operatorName
        operatorDetail
        __typename
      }
      concurrentWriteContext {
        tableName
        operationName
        __typename
      }
      explodingJoinContext {
        joinCondition
        joinType
        __typename
      }
      selectiveJoinContext {
        joinCondition
        joinType
        __typename
      }
      incrementalizationContext {
        isIncremental
        issues {
          description
          __typename
        }
        __typename
      }
      autoLiquidClusteringContext {
        tableName
        recommendation
        tableLayout
        __typename
      }
      ioThrottlingContext {
        tableName
        __typename
      }
      wideProjectionContext {
        tableName
        __typename
      }
      spatialColumnParsingContext {
        tableName
        columnName
        columnType
        encoding
        targetType
        srid
        recommendation
        __typename
      }
      metricViewMaterializationMatchContext {
        matchedViews {
          metricViewIdentifier
          materializationDetails {
            name
            lastRefreshTime
            __typename
          }
          __typename
        }
        __typename
      }
      __typename
    }
    creationTimeMs
    mutable {
      updateTimeMs
      taskDurationMs
      __typename
    }
    __typename
  }
  __typename
}

fragment HistoryStatementInsightType on SqlgatewayHistoryInsightTypeVersion {
  insightEnum
  version
  __typename
}

fragment HistoryStatementInsightConfig on SqlgatewayHistoryInsightConfig {
  type {
    ...HistoryStatementInsightType
    __typename
  }
  visibility
  insightCategory
  defaultRecommendation
  __typename
}'''
