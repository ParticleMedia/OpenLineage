/*
/* Copyright 2018-2025 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/
package io.openlineage.hive.hooks;

import io.openlineage.client.OpenLineage;
import io.openlineage.client.OpenLineage.ColumnLineageDatasetFacet;
import io.openlineage.client.OpenLineage.ColumnLineageDatasetFacetBuilder;
import io.openlineage.client.OpenLineage.ColumnLineageDatasetFacetFieldsAdditional;
import io.openlineage.client.OpenLineage.ColumnLineageDatasetFacetFieldsBuilder;
import io.openlineage.client.OpenLineage.DatasetFacetsBuilder;
import io.openlineage.client.OpenLineage.InputDataset;
import io.openlineage.client.OpenLineage.InputField;
import io.openlineage.client.OpenLineage.InputFieldBuilder;
import io.openlineage.client.OpenLineage.InputFieldTransformations;
import io.openlineage.client.OpenLineage.InputFieldTransformationsBuilder;
import io.openlineage.client.OpenLineage.OutputDataset;
import io.openlineage.client.OpenLineage.RunBuilder;
import io.openlineage.client.OpenLineage.RunEvent;
import io.openlineage.client.OpenLineage.SchemaDatasetFacet;
import io.openlineage.client.OpenLineage.SchemaDatasetFacetFields;
import io.openlineage.client.OpenLineage.SymlinksDatasetFacet;
import io.openlineage.client.OpenLineage.SymlinksDatasetFacetIdentifiers;
import io.openlineage.client.utils.DatasetIdentifier;
import io.openlineage.hive.api.OpenLineageContext;
import io.openlineage.hive.client.EventEmitter;
import io.openlineage.hive.client.HiveOpenLineageConfigParser;
import io.openlineage.hive.client.Versions;
import io.openlineage.hive.facets.HivePartitionSubset;
import io.openlineage.hive.facets.HivePropertiesFacet;
import io.openlineage.hive.facets.HivePropertiesFacetBuilder;
import io.openlineage.hive.facets.HiveQueryInfoFacet;
import io.openlineage.hive.facets.HiveSessionInfoFacet;
import io.openlineage.hive.parsing.ColumnLineageCollector;
import io.openlineage.hive.parsing.Parsing;
import io.openlineage.hive.parsing.QueryExpr;
import io.openlineage.hive.util.HiveUtils;
import io.openlineage.hive.util.NetworkUtils;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.ql.hooks.Entity;
import org.apache.hadoop.hive.ql.hooks.HookContext;
import org.apache.hadoop.hive.ql.metadata.Partition;
import org.apache.hadoop.hive.ql.metadata.Table;
import org.apache.hadoop.hive.ql.parse.QB;
import org.apache.hadoop.hive.ql.parse.SemanticAnalyzer;
import org.apache.hive.common.util.HiveVersionInfo;

@Slf4j
public class Faceting {

  public static void sanitizeEntity(Configuration conf, Entity entity) {
    // In some cases (e.g. CTAS) some metadata (e.g. the table location and column schemas)
    // isn't readily available in the read/write entities provided by the hook. So we run an
    // explicit call to the Hive Metastore to retrieve the values.
    if (entity.getTable().getSd().getCols().isEmpty()) {
      entity.setT(
          HiveUtils.getTable(
              conf, entity.getTable().getDbName(), entity.getTable().getTableName()));
    }
  }

  /** A table a query touched, with the partitions of it that Hive reported (none = not stated). */
  private static final class TableAccess {
    final Table table;
    final Map<String, Map<String, String>> partitions = new TreeMap<>();

    TableAccess(Table table) {
      this.table = table;
    }
  }

  /**
   * Groups read or write entities by table, in first-seen order. Hive reports a partitioned table
   * as one entity per partition (after pruning, for reads), which used to become one identical
   * dataset each; here they become one dataset that carries the partition names.
   */
  private static Map<String, TableAccess> groupByTable(
      Configuration conf, Collection<? extends Entity> entities) {
    Map<String, TableAccess> byTable = new LinkedHashMap<>();
    for (Entity entity : entities) {
      Entity.Type entityType = entity.getType();
      if ((entityType != Entity.Type.TABLE && entityType != Entity.Type.PARTITION)
          || entity.isDummy()) {
        continue;
      }
      sanitizeEntity(conf, entity);
      Table table = entity.getTable();
      TableAccess access =
          byTable.computeIfAbsent(table.getFullyQualifiedName(), k -> new TableAccess(table));
      if (entityType == Entity.Type.PARTITION) {
        addPartition(access, entity);
      }
    }
    return byTable;
  }

  private static void addPartition(TableAccess access, Entity entity) {
    try {
      Partition partition = entity.getPartition();
      if (partition == null) {
        return;
      }
      String name = partition.getName();
      if (name != null && !name.isEmpty()) {
        access.partitions.put(name, new LinkedHashMap<>(partition.getSpec()));
      }
    } catch (RuntimeException e) {
      // Partition metadata is an extra; the dataset is still reported at table level.
      log.debug("Could not read the partition of entity {}", entity, e);
    }
  }

  public static List<InputDataset> getInputDatasets(OpenLineageContext olContext) {
    List<InputDataset> inputs = new ArrayList<>();
    Configuration conf = olContext.getHookContext().getConf();
    OpenLineage ol = olContext.getOpenLineage();
    for (TableAccess access : groupByTable(conf, olContext.getReadEntities()).values()) {
      Table table = access.table;
      DatasetIdentifier di = HiveUtils.getDatasetIdentifierFromTable(table);
      SchemaDatasetFacet schemaFacet = getSchemaDatasetFacet(ol, table);
      SymlinksDatasetFacet symlinksDatasetFacet = getSymlinkFacets(ol, di);
      OpenLineage.InputDatasetBuilder builder =
          ol.newInputDatasetBuilder()
              .namespace(getDatasetNamespace(olContext))
              .name(di.getName())
              .facets(
                  ol.newDatasetFacetsBuilder()
                      .schema(schemaFacet)
                      .symlinks(symlinksDatasetFacet)
                      .build());
      if (!access.partitions.isEmpty()) {
        builder.inputFacets(
            ol.newInputDatasetInputFacetsBuilder()
                .put(
                    HivePartitionSubset.FACET_KEY, new HivePartitionSubset.Input(access.partitions))
                .build());
      }
      inputs.add(builder.build());
    }
    return inputs;
  }

  private static String getDatasetNamespace(OpenLineageContext olContext) {
    Configuration conf = olContext.getHookContext().getConf();
    if (conf.get("hive.metastore.uris") != null) {
      return conf.get("hive.metastore.uris").split(",")[0].replaceFirst(".*://", "hive://");
    }
    if (conf.get("hive.server2.thrift.bind.host") != null) {
      return String.format(
          "hive://%s:%s",
          conf.get("hive.server2.thrift.bind.host"), conf.get("hive.metastore.port"));
    }

    return String.format(
        "hive://%s:%s",
        NetworkUtils.LOCAL_IP_ADDRESS.getHostName(), conf.get("hive.metastore.port"));
  }

  public static List<OutputDataset> getOutputDatasets(
      OpenLineageContext olContext, List<InputDataset> inputDatasets) {
    HookContext hookContext = olContext.getHookContext();
    QB queryBlock = analyzeQueryForColumnLineage(hookContext);

    boolean datasetLineageEnabled =
        hookContext
            .getConf()
            .getBoolean(HiveOpenLineageConfigParser.DATASET_LINEAGE_ENABLED_KEY, true);

    List<OutputDataset> outputs = new ArrayList<>();
    OpenLineage ol = olContext.getOpenLineage();
    for (TableAccess access :
        groupByTable(hookContext.getConf(), olContext.getWriteEntities()).values()) {
      Table outputTable = access.table;
      DatasetIdentifier di = HiveUtils.getDatasetIdentifierFromTable(outputTable);
      SchemaDatasetFacet schemaFacet = getSchemaDatasetFacet(ol, outputTable);
      SymlinksDatasetFacet symlinksFacet = getSymlinkFacets(ol, di);
      DatasetFacetsBuilder datasetFacetsBuilder =
          ol.newDatasetFacetsBuilder().schema(schemaFacet).symlinks(symlinksFacet);
      tryGetColumnLineageFacet(ol, queryBlock, outputTable, datasetLineageEnabled, inputDatasets)
          .ifPresent(datasetFacetsBuilder::columnLineage);
      OpenLineage.OutputDatasetBuilder builder =
          ol.newOutputDatasetBuilder()
              .namespace(getDatasetNamespace(olContext))
              .name(di.getName())
              .facets(datasetFacetsBuilder.build());
      if (!access.partitions.isEmpty()) {
        builder.outputFacets(
            ol.newOutputDatasetOutputFacetsBuilder()
                .put(
                    HivePartitionSubset.FACET_KEY,
                    new HivePartitionSubset.Output(access.partitions))
                .build());
      }
      outputs.add(builder.build());
    }
    return outputs;
  }

  /**
   * Re-analyzes the query to obtain the {@link QB} that column-level lineage is derived from.
   *
   * <p>Column-level lineage is best effort. If the query cannot be analyzed, {@code null} is
   * returned so that the event is still emitted with its input and output datasets.
   */
  private static QB analyzeQueryForColumnLineage(HookContext hookContext) {
    try {
      SemanticAnalyzer semanticAnalyzer =
          HiveUtils.analyzeQuery(
              hookContext.getConf(),
              hookContext.getQueryState(),
              hookContext.getQueryPlan().getQueryString());
      return semanticAnalyzer.getQB();
    } catch (Exception | StackOverflowError e) {
      log.warn(
          "Could not analyze the query for column-level lineage; emitting the event without it", e);
      return null;
    }
  }

  /**
   * Builds the column-level lineage facet of an output table, or returns an empty {@link Optional}
   * when there is none or when it cannot be computed.
   *
   * <p>The column-level lineage parser does not support every query shape. A parsing failure must
   * not cost the event its output dataset, so the failure is logged and the dataset is emitted
   * without the column lineage facet.
   */
  static Optional<ColumnLineageDatasetFacet> tryGetColumnLineageFacet(
      OpenLineage ol,
      QB queryBlock,
      Table outputTable,
      boolean datasetLineageEnabled,
      List<InputDataset> inputDatasets) {
    if (queryBlock == null) {
      return Optional.empty();
    }
    try {
      QueryExpr query = Parsing.buildQueryTree(queryBlock, outputTable.getFullyQualifiedName());
      OutputCLL outputCLL = ColumnLineageCollector.collectCLL(query, outputTable);
      ColumnLineageDatasetFacet columnsFacet =
          getColumnFacets(ol, datasetLineageEnabled, inputDatasets, outputCLL);
      if (columnsFacet.getFields().getAdditionalProperties().isEmpty()) {
        return Optional.empty();
      }
      return Optional.of(columnsFacet);
    } catch (Exception | StackOverflowError e) {
      log.warn(
          "Could not compute column-level lineage for the output table; "
              + "emitting the dataset without it",
          e);
      return Optional.empty();
    }
  }

  public static InputDataset getInputDataset(Table table, List<InputDataset> inputDatasets) {
    for (InputDataset inputDataset : inputDatasets) {
      if (inputDataset.getName().equals(table.getFullyQualifiedName())) {
        return inputDataset;
      }
    }
    throw new IllegalArgumentException("Input dataset not found");
  }

  public static ColumnLineageDatasetFacet getColumnFacets(
      OpenLineage ol,
      boolean datasetLineageEnabled,
      List<InputDataset> inputDatasets,
      OutputCLL outputCLL) {
    OpenLineage.ColumnLineageDatasetFacetFields cllFields =
        getColumnInputFields(ol, datasetLineageEnabled, inputDatasets, outputCLL);
    ColumnLineageDatasetFacetBuilder columnLineageFacetBuilder =
        ol.newColumnLineageDatasetFacetBuilder();
    columnLineageFacetBuilder.fields(cllFields);
    if (datasetLineageEnabled) {
      columnLineageFacetBuilder.dataset(
          getInputFields(inputDatasets, outputCLL, outputCLL.getDatasetDependencies()));
    } else {
      columnLineageFacetBuilder.dataset(Collections.emptyList());
    }
    return columnLineageFacetBuilder.build();
  }

  public static OpenLineage.ColumnLineageDatasetFacetFields getColumnInputFields(
      OpenLineage ol,
      boolean datasetLineageEnabled,
      List<InputDataset> inputDatasets,
      OutputCLL outputCLL) {
    ColumnLineageDatasetFacetFieldsBuilder inputFieldsFacetBuilder =
        ol.newColumnLineageDatasetFacetFieldsBuilder();
    List<InputField> datasetDependencies;
    if (datasetLineageEnabled) {
      datasetDependencies = Collections.emptyList();
    } else {
      datasetDependencies =
          getInputFields(inputDatasets, outputCLL, outputCLL.getDatasetDependencies());
    }
    for (String outputColumn : outputCLL.getColumns()) {
      List<InputField> olInputFields =
          getInputFields(
              inputDatasets, outputCLL, outputCLL.getColumnDependencies().get(outputColumn));
      olInputFields.addAll(datasetDependencies);
      ColumnLineageDatasetFacetFieldsAdditional value =
          ol.newColumnLineageDatasetFacetFieldsAdditionalBuilder()
              .inputFields(olInputFields)
              .build();
      if (!value.getInputFields().isEmpty()) {
        inputFieldsFacetBuilder.put(outputColumn, value);
      }
    }
    return inputFieldsFacetBuilder.build();
  }

  public static List<InputField> getInputFields(
      List<InputDataset> inputDatasets,
      OutputCLL outputCLL,
      Map<String, Set<TransformationInfo>> inputs) {
    List<InputField> olInputFields = new ArrayList<>();
    for (Map.Entry<String, Set<TransformationInfo>> input : inputs.entrySet()) {
      int lastDotIndex = input.getKey().lastIndexOf('.');
      String inputTableFQN = input.getKey().substring(0, lastDotIndex);
      String inputColumn = input.getKey().substring(lastDotIndex + 1);
      Table inputTable = outputCLL.getInputTables().get(inputTableFQN);
      InputDataset inputDataset = getInputDataset(inputTable, inputDatasets);
      InputFieldBuilder olFieldBuilder =
          new InputFieldBuilder()
              .namespace(inputDataset.getNamespace())
              .name(inputDataset.getName())
              .field(inputColumn);
      List<InputFieldTransformations> olTransformations = new ArrayList<>();
      for (TransformationInfo transformation : input.getValue()) {
        InputFieldTransformationsBuilder olTransformationBuilder =
            getInputFieldTransformationsBuilder(transformation);
        olTransformations.add(olTransformationBuilder.build());
      }
      olFieldBuilder.transformations(olTransformations);
      olInputFields.add(olFieldBuilder.build());
    }
    return olInputFields;
  }

  public static InputFieldTransformationsBuilder getInputFieldTransformationsBuilder(
      TransformationInfo transformation) {
    InputFieldTransformationsBuilder olTransformationBuilder =
        new InputFieldTransformationsBuilder();
    olTransformationBuilder.type(transformation.getType().name());
    olTransformationBuilder.description(transformation.getDescription());
    olTransformationBuilder.subtype(transformation.getSubType().name());
    olTransformationBuilder.masking(transformation.getMasking());
    return olTransformationBuilder;
  }

  public static SymlinksDatasetFacet getSymlinkFacets(OpenLineage ol, DatasetIdentifier di) {
    if (!di.getSymlinks().isEmpty()) {
      List<SymlinksDatasetFacetIdentifiers> symlinks =
          di.getSymlinks().stream()
              .map(
                  symlink ->
                      ol.newSymlinksDatasetFacetIdentifiersBuilder()
                          .name(symlink.getName())
                          .namespace(symlink.getNamespace())
                          .type(symlink.getType().toString())
                          .build())
              .collect(Collectors.toList());
      return ol.newSymlinksDatasetFacet(symlinks);
    }
    return null;
  }

  public static SchemaDatasetFacet getSchemaDatasetFacet(OpenLineage ol, Table table) {
    List<FieldSchema> columns = table.getCols();
    SchemaDatasetFacet schemaFacet = null;
    if (columns != null && !columns.isEmpty()) {
      List<SchemaDatasetFacetFields> fields = new ArrayList<>();
      for (FieldSchema column : columns) {
        fields.add(
            ol.newSchemaDatasetFacetFieldsBuilder()
                .name(column.getName())
                .type(column.getType())
                .description(column.getComment())
                .build());
      }
      schemaFacet = ol.newSchemaDatasetFacet(fields);
    }
    return schemaFacet;
  }

  private static OpenLineage.ProcessingEngineRunFacet getProcessingEngineFacet(
      OpenLineageContext olContext) {
    return olContext
        .getOpenLineage()
        .newProcessingEngineRunFacetBuilder()
        .name("hive")
        .version(HiveVersionInfo.getVersion())
        .openlineageAdapterVersion(Versions.getVersion())
        .build();
  }

  private static HivePropertiesFacet getHivePropertiesFacet(OpenLineageContext olContext) {
    return new HivePropertiesFacetBuilder(olContext.getHookContext().getConf()).build();
  }

  private static HiveQueryInfoFacet getHiveQueryInfoFacet(OpenLineageContext olContext) {
    HookContext hookContext = olContext.getHookContext();
    return new HiveQueryInfoFacet()
        .setQueryId(hookContext.getQueryState().getQueryId())
        .setOperationName(hookContext.getOperationName());
  }

  private static HiveSessionInfoFacet getHiveSessionInfoFacet(OpenLineageContext olContext) {
    HookContext hookContext = olContext.getHookContext();
    HiveSessionInfoFacet result =
        new HiveSessionInfoFacet()
            .setUsername(
                Optional.ofNullable(hookContext.getUserName()) // for HiveServer2
                    .filter(userName -> !userName.isEmpty() && !userName.equals("anonymous"))
                    .orElse(hookContext.getUgi().getShortUserName())) // for HiveCli
            .setClientIp(hookContext.getIpAddress())
            .setSessionId(hookContext.getSessionId());

    // populated by hive.server2.session.hook, as HookContext dones't have such information
    long creationTimestamp = hookContext.getConf().getLong("hive.session.creationTimestamp", 0);
    if (creationTimestamp > 0) {
      result.setCreationTime(
          ZonedDateTime.ofInstant(Instant.ofEpochMilli(creationTimestamp), ZoneOffset.UTC));
    }

    return result;
  }

  public static RunEvent getRunEvent(EventEmitter emitter, OpenLineageContext olContext) {
    OpenLineage ol = olContext.getOpenLineage();
    OpenLineage.RunFacetsBuilder runFacetsBuilder =
        ol.newRunFacetsBuilder()
            .processing_engine(getProcessingEngineFacet(olContext))
            .put("hive_query", getHiveQueryInfoFacet(olContext))
            .put("hive_session", getHiveSessionInfoFacet(olContext))
            .put("hive_properties", getHivePropertiesFacet(olContext));

    // Add parent facet if configured
    getParentRunFacet(olContext).ifPresent(runFacetsBuilder::parent);

    RunBuilder runBuilder =
        ol.newRunBuilder().runId(emitter.getRunId()).facets(runFacetsBuilder.build());

    List<InputDataset> inputDatasets = getInputDatasets(olContext);
    List<OutputDataset> outputDatasets = getOutputDatasets(olContext, inputDatasets);
    String jobName = generateJobName(emitter.getJobName(), inputDatasets, outputDatasets);
    return ol.newRunEventBuilder()
        .eventType(olContext.getEventType())
        .eventTime(olContext.getEventTime())
        .run(runBuilder.build())
        .job(
            ol.newJobBuilder()
                .namespace(emitter.getJobNamespace())
                .name(jobName)
                // TODO: Add job facets
                .facets(
                    ol.newJobFacetsBuilder()
                        .sql(getSQLJobFacet(olContext))
                        .jobType(getJobTypeFacet(olContext))
                        .build())
                .build())
        .inputs(inputDatasets)
        .outputs(outputDatasets)
        .build();
  }

  private static OpenLineage.SQLJobFacet getSQLJobFacet(OpenLineageContext olContext) {
    return olContext
        .getOpenLineage()
        .newSQLJobFacetBuilder()
        .query(olContext.getHookContext().getQueryPlan().getQueryString())
        .dialect("hive")
        .build();
  }

  private static OpenLineage.JobTypeJobFacet getJobTypeFacet(OpenLineageContext olContext) {
    return olContext
        .getOpenLineage()
        .newJobTypeJobFacetBuilder()
        .jobType("QUERY")
        .processingType("BATCH")
        .integration("HIVE")
        .build();
  }

  private static String generateJobName(
      String jobName, List<InputDataset> inputDatasets, List<OutputDataset> outputDatasets) {
    return String.format("%s.%s", jobName.toLowerCase(), outputDatasets.get(0).getName());
  }

  private static Optional<OpenLineage.ParentRunFacet> getParentRunFacet(
      OpenLineageContext olContext) {
    Configuration conf = olContext.getHookContext().getConf();

    String parentRunId = conf.get("openlineage.parentRunId");
    if (parentRunId == null) {
      parentRunId = System.getenv("OPENLINEAGE_PARENT_RUN_ID");
    }

    String parentJobName = conf.get("openlineage.parentJobName");
    if (parentJobName == null) {
      parentJobName = System.getenv("OPENLINEAGE_PARENT_JOB_NAME");
    }

    String parentJobNamespace = conf.get("openlineage.parentJobNamespace");
    if (parentJobNamespace == null) {
      parentJobNamespace = System.getenv("OPENLINEAGE_PARENT_JOB_NAMESPACE");
    }

    if (parentRunId == null || parentJobName == null || parentJobNamespace == null) {
      return Optional.empty();
    }

    try {
      UUID parentRunUuid = UUID.fromString(parentRunId);
      return Optional.of(
          olContext
              .getOpenLineage()
              .newParentRunFacetBuilder()
              .run(
                  olContext
                      .getOpenLineage()
                      .newParentRunFacetRunBuilder()
                      .runId(parentRunUuid)
                      .build())
              .job(
                  olContext
                      .getOpenLineage()
                      .newParentRunFacetJobBuilder()
                      .name(parentJobName)
                      .namespace(parentJobNamespace)
                      .build())
              .build());
    } catch (IllegalArgumentException e) {
      log.warn("Invalid parent run ID format: {}", parentRunId, e);
      return Optional.empty();
    }
  }
}
