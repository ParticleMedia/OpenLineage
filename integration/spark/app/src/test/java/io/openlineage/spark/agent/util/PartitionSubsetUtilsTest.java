/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import io.openlineage.client.OpenLineage;
import io.openlineage.client.OpenLineageClientUtils;
import io.openlineage.spark.agent.Versions;
import io.openlineage.spark.agent.lifecycle.plan.HiveTableRelationVisitor;
import io.openlineage.spark.agent.lifecycle.plan.InsertIntoHadoopFsRelationVisitor;
import io.openlineage.spark.agent.lifecycle.plan.InsertIntoHiveTableVisitor;
import io.openlineage.spark.api.DatasetFactory;
import io.openlineage.spark.api.OpenLineageContext;
import java.io.File;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.apache.commons.io.FileUtils;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.catalog.HiveTableRelation;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.execution.datasources.InsertIntoHadoopFsRelationCommand;
import org.apache.spark.sql.execution.datasources.LogicalRelation;
import org.apache.spark.sql.hive.execution.InsertIntoHiveTable;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Runs real queries against a local Hive-enabled session and checks what the plans the listener
 * sees state about partitions: file-source and Hive serde tables, pruned reads and static writes.
 */
class PartitionSubsetUtilsTest {

  private static SparkSession spark;
  private static File baseDir;
  private static final OpenLineageContext context = mock(OpenLineageContext.class);

  @BeforeAll
  static void beforeAll() throws Exception {
    baseDir = Files.createTempDirectory("ol-partition-subset").toFile();
    spark =
        SparkSession.builder()
            .master("local[1]")
            .appName("partition-subset")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.sql.warehouse.dir", new File(baseDir, "warehouse").getAbsolutePath())
            .config(
                "spark.hadoop.javax.jdo.option.ConnectionURL",
                "jdbc:derby:memory:" + UUID.randomUUID() + ";create=true")
            .config("spark.hadoop.datanucleus.schema.autoCreateAll", "true")
            .config("spark.hadoop.hive.metastore.schema.verification", "false")
            .config("spark.hadoop.hive.exec.dynamic.partition.mode", "nonstrict")
            .config("spark.extraListeners", "io.openlineage.spark.agent.OpenLineageSparkListener")
            .config("spark.openlineage.transport.type", "file")
            .config("spark.openlineage.transport.location", eventsFile().getAbsolutePath())
            .config("spark.openlineage.namespace", "partition-subset")
            .enableHiveSupport()
            .getOrCreate();

    when(context.getOpenLineage()).thenReturn(new OpenLineage(Versions.OPEN_LINEAGE_PRODUCER_URI));
    when(context.getSparkSession()).thenReturn(Optional.of(spark));

    spark.sql("CREATE TABLE src_ds (a INT, pdate STRING) USING parquet PARTITIONED BY (pdate)");
    spark.sql("CREATE TABLE dst_ds (a INT, pdate STRING) USING parquet PARTITIONED BY (pdate)");
    spark.sql(
        "CREATE TABLE dst_hourly (a INT, pdate STRING, phour STRING) USING parquet "
            + "PARTITIONED BY (pdate, phour)");
    spark.sql("CREATE TABLE src_hive (a INT) PARTITIONED BY (pdate STRING) STORED AS TEXTFILE");
    spark.sql("CREATE TABLE dst_hive (a INT) PARTITIONED BY (pdate STRING) STORED AS TEXTFILE");
    spark.sql("CREATE TABLE plain (a INT) USING parquet");
    spark.sql(
        "CREATE TABLE src_hive_parquet (a INT) PARTITIONED BY (pdate STRING) STORED AS PARQUET");
    spark.sql(
        "CREATE TABLE dst_hive_parquet (a INT) PARTITIONED BY (pdate STRING) STORED AS PARQUET");
    for (String day : Arrays.asList("2026-11-17", "2026-11-18", "2026-11-19")) {
      spark.sql("INSERT INTO src_ds PARTITION (pdate='" + day + "') VALUES (1)");
      spark.sql("INSERT INTO src_hive PARTITION (pdate='" + day + "') VALUES (1)");
      spark.sql("INSERT INTO src_hive_parquet PARTITION (pdate='" + day + "') VALUES (1)");
    }
    spark.sql("INSERT INTO plain VALUES (1)");
  }

  @AfterAll
  static void afterAll() throws Exception {
    if (spark != null) {
      spark.stop();
    }
    FileUtils.deleteQuietly(baseDir);
  }

  private static File eventsFile() {
    return new File(baseDir, "events.jsonl");
  }

  private static LogicalPlan optimized(String sql) {
    return spark.sql(sql).queryExecution().optimizedPlan();
  }

  /** The command an INSERT resolves to, without running it. */
  private static LogicalPlan analyzed(String sql) throws Exception {
    return spark.sessionState().analyzer().execute(spark.sessionState().sqlParser().parsePlan(sql));
  }

  private static <T> T find(LogicalPlan plan, Class<T> type) {
    List<LogicalPlan> nodes = new ArrayList<>();
    collect(plan, nodes);
    return nodes.stream()
        .filter(type::isInstance)
        .map(type::cast)
        .findFirst()
        .orElseThrow(() -> new AssertionError("no " + type.getSimpleName() + " in\n" + plan));
  }

  private static void collect(LogicalPlan plan, List<LogicalPlan> out) {
    out.add(plan);
    ScalaConversionUtils.<LogicalPlan>fromSeq(plan.children()).forEach(c -> collect(c, out));
  }

  private static Map<String, String> spec(String... keyValues) {
    Map<String, String> spec = new LinkedHashMap<>();
    for (int i = 0; i < keyValues.length; i += 2) {
      spec.put(keyValues[i], keyValues[i + 1]);
    }
    return spec;
  }

  /** Partition directories named by a subset facet, i.e. its locations below the dataset name. */
  private static List<String> partitionsOf(JsonNode dataset, String facets, String condition) {
    JsonNode subset = dataset.path(facets).path("subset");
    assertThat(subset.path(condition).path("type").asText())
        .as("%s of %s", facets, dataset.path(facets))
        .isEqualTo("location");
    String prefix = dataset.path("name").asText() + "/";
    List<String> partitions = new ArrayList<>();
    for (JsonNode location : subset.path(condition).path("locations")) {
      assertThat(location.asText()).startsWith(prefix);
      partitions.add(location.asText().substring(prefix.length()));
    }
    assertThat(subset.path("partitionCount").asInt()).isGreaterThanOrEqualTo(partitions.size());
    return partitions;
  }

  private static List<String> readPartitions(Object inputDataset) {
    return partitionsOf(json(inputDataset), "inputFacets", "inputCondition");
  }

  private static List<String> writtenPartitions(Object outputDataset) {
    return partitionsOf(json(outputDataset), "outputFacets", "outputCondition");
  }

  /**
   * The directory a partly dynamic insert states: one location, marked as a prefix, and no count
   * since the plan does not say how many partitions end up under it.
   */
  private static String writtenPrefix(Object outputDataset) {
    JsonNode dataset =
        outputDataset instanceof JsonNode ? (JsonNode) outputDataset : json(outputDataset);
    JsonNode subset = dataset.path("outputFacets").path("subset");
    assertThat(subset.path("partitionPrefix").asBoolean())
        .as("subset of %s", dataset.path("outputFacets"))
        .isTrue();
    assertThat(subset.has("partitionCount")).isFalse();
    JsonNode locations = subset.path("outputCondition").path("locations");
    assertThat(locations.size()).isEqualTo(1);
    String prefix = dataset.path("name").asText() + "/";
    assertThat(locations.get(0).asText()).startsWith(prefix);
    return locations.get(0).asText().substring(prefix.length());
  }

  private static JsonNode json(Object dataset) {
    return OpenLineageClientUtils.newObjectMapper().valueToTree(dataset);
  }

  @Test
  void fileSourceScan_statesThePartitionsItWasPrunedTo() {
    LogicalRelation one =
        find(optimized("SELECT a FROM src_ds WHERE pdate = '2026-11-18'"), LogicalRelation.class);
    assertThat(PartitionSubsetUtils.prunedPartitions(one))
        .containsExactly(spec("pdate", "2026-11-18"));

    LogicalRelation two =
        find(
            optimized("SELECT a FROM src_ds WHERE pdate IN ('2026-11-19', '2026-11-17')"),
            LogicalRelation.class);
    assertThat(PartitionSubsetUtils.prunedPartitions(two))
        .containsExactly(spec("pdate", "2026-11-17"), spec("pdate", "2026-11-19"));
  }

  @Test
  void unprunedOrUnpartitionedScan_statesNothing() {
    assertThat(
            PartitionSubsetUtils.prunedPartitions(
                find(optimized("SELECT a FROM src_ds"), LogicalRelation.class)))
        .isEmpty();
    assertThat(
            PartitionSubsetUtils.prunedPartitions(
                find(optimized("SELECT a FROM src_ds WHERE a = 1"), LogicalRelation.class)))
        .isEmpty();
    assertThat(
            PartitionSubsetUtils.prunedPartitions(
                find(optimized("SELECT a FROM plain"), LogicalRelation.class)))
        .isEmpty();
  }

  @Test
  void hiveSerdeScan_statesThePartitionsItWasPrunedTo() {
    HiveTableRelation relation =
        find(
            optimized("SELECT a FROM src_hive WHERE pdate = '2026-11-18'"),
            HiveTableRelation.class);
    assertThat(PartitionSubsetUtils.prunedPartitions(relation))
        .containsExactly(spec("pdate", "2026-11-18"));

    List<OpenLineage.InputDataset> inputs =
        new HiveTableRelationVisitor<>(context, DatasetFactory.input(context)).apply(relation);
    assertThat(readPartitions(inputs.get(0))).containsExactly("pdate=2026-11-18");
    assertThat(
            json(inputs.get(0)).path("inputFacets").path("subset").path("partitionCount").asInt())
        .isEqualTo(1);

    HiveTableRelation whole = find(optimized("SELECT a FROM src_hive"), HiveTableRelation.class);
    List<OpenLineage.InputDataset> unpruned =
        new HiveTableRelationVisitor<>(context, DatasetFactory.input(context)).apply(whole);
    assertThat(json(unpruned.get(0)).path("inputFacets").has("subset")).isFalse();
  }

  @Test
  void staticInsertIntoFileSourceTable_statesItsPartition() throws Exception {
    InsertIntoHadoopFsRelationCommand command =
        find(
            analyzed(
                "INSERT OVERWRITE TABLE dst_ds PARTITION (pdate='2026-11-19') "
                    + "SELECT a FROM src_ds WHERE pdate = '2026-11-18'"),
            InsertIntoHadoopFsRelationCommand.class);

    List<OpenLineage.OutputDataset> outputs =
        new InsertIntoHadoopFsRelationVisitor(context).apply(command);

    assertThat(writtenPartitions(outputs.get(0))).containsExactly("pdate=2026-11-19");
  }

  @Test
  void dynamicInsert_statesNothing_partlyDynamicStatesItsStaticPrefix() throws Exception {
    InsertIntoHadoopFsRelationCommand dynamic =
        find(
            analyzed("INSERT OVERWRITE TABLE dst_ds PARTITION (pdate) SELECT a, pdate FROM src_ds"),
            InsertIntoHadoopFsRelationCommand.class);
    assertThat(
            json(new InsertIntoHadoopFsRelationVisitor(context).apply(dynamic).get(0))
                .path("outputFacets")
                .has("subset"))
        .isFalse();

    InsertIntoHadoopFsRelationCommand mixed =
        find(
            analyzed(
                "INSERT OVERWRITE TABLE dst_hourly PARTITION (pdate='2026-11-19', phour) "
                    + "SELECT a, '05' FROM src_ds"),
            InsertIntoHadoopFsRelationCommand.class);
    assertThat(writtenPrefix(new InsertIntoHadoopFsRelationVisitor(context).apply(mixed).get(0)))
        .isEqualTo("pdate=2026-11-19");

    InsertIntoHadoopFsRelationCommand full =
        find(
            analyzed(
                "INSERT OVERWRITE TABLE dst_hourly PARTITION (pdate='2026-11-19', phour='05') "
                    + "SELECT a FROM src_ds"),
            InsertIntoHadoopFsRelationCommand.class);
    assertThat(writtenPartitions(new InsertIntoHadoopFsRelationVisitor(context).apply(full).get(0)))
        .containsExactly("pdate=2026-11-19/phour=05");
  }

  @Test
  void staticInsertIntoHiveSerdeTable_statesItsPartition() throws Exception {
    InsertIntoHiveTable command =
        find(
            analyzed(
                "INSERT OVERWRITE TABLE dst_hive PARTITION (pdate='2026-11-19') "
                    + "SELECT a FROM src_hive WHERE pdate = '2026-11-18'"),
            InsertIntoHiveTable.class);

    List<OpenLineage.OutputDataset> outputs =
        new InsertIntoHiveTableVisitor(context).apply(command);

    assertThat(writtenPartitions(outputs.get(0))).containsExactly("pdate=2026-11-19");

    InsertIntoHiveTable dynamic =
        find(
            analyzed(
                "INSERT OVERWRITE TABLE dst_hive PARTITION (pdate) SELECT a, pdate FROM src_hive"),
            InsertIntoHiveTable.class);
    assertThat(
            json(new InsertIntoHiveTableVisitor(context).apply(dynamic).get(0))
                .path("outputFacets")
                .has("subset"))
        .isFalse();
  }

  /**
   * Parquet tables created through Hive DDL are what most warehouses hold. Spark converts their
   * scans to file-source relations, so they take the same path as {@code USING parquet} tables.
   */
  @Test
  void convertedHiveParquetScan_statesThePartitionsItWasPrunedTo() {
    LogicalRelation relation =
        find(
            optimized("SELECT a FROM src_hive_parquet WHERE pdate = '2026-11-18'"),
            LogicalRelation.class);
    assertThat(PartitionSubsetUtils.prunedPartitions(relation))
        .containsExactly(spec("pdate", "2026-11-18"));
  }

  /**
   * The whole way: the listener's own event for an INSERT ... SELECT names both partitions. This is
   * the check that matters, because facets are rebuilt when the event is assembled and a shape the
   * client cannot carry is silently dropped there.
   */
  @Test
  void listenerEvent_namesThePartitionReadAndThePartitionWritten() throws Exception {
    spark.sql(
        "INSERT OVERWRITE TABLE dst_hive_parquet PARTITION (pdate='2026-11-19') "
            + "SELECT a FROM src_hive_parquet WHERE pdate = '2026-11-18'");

    JsonNode event = awaitCompleteEventWriting("dst_hive_parquet");

    JsonNode output = event.path("outputs").get(0);
    // the dataset itself is still the table, not the partition directory
    assertThat(output.path("name").asText()).endsWith("dst_hive_parquet");
    assertThat(partitionsOf(output, "outputFacets", "outputCondition"))
        .containsExactly("pdate=2026-11-19");

    JsonNode input = null;
    for (JsonNode candidate : event.path("inputs")) {
      if (candidate.path("name").asText().endsWith("src_hive_parquet")) {
        input = candidate;
      }
    }
    assertThat(input).as("input src_hive_parquet in %s", event.path("inputs")).isNotNull();
    assertThat(partitionsOf(input, "inputFacets", "inputCondition"))
        .containsExactly("pdate=2026-11-18");
  }

  /** A partly dynamic insert through the listener: the static column, marked as a prefix. */
  @Test
  void listenerEvent_statesTheStaticPrefixOfAPartlyDynamicInsert() throws Exception {
    spark.sql(
        "INSERT OVERWRITE TABLE dst_hourly PARTITION (pdate='2026-11-20', phour) "
            + "SELECT a, '05' FROM src_ds");

    JsonNode output = awaitCompleteEventWriting("dst_hourly").path("outputs").get(0);

    assertThat(output.path("name").asText()).endsWith("dst_hourly");
    assertThat(writtenPrefix(output)).isEqualTo("pdate=2026-11-20");
  }

  /** A read of more partitions than the cap, through the listener, as the event carries it. */
  @Test
  void listenerEvent_statesRangeAndCountOfALongRead() throws Exception {
    int total = PartitionSubsetUtils.MAX_PARTITIONS + 5;
    spark.sql("CREATE TABLE src_many (a INT, p STRING) USING parquet PARTITIONED BY (p)");
    spark.sql("CREATE TABLE dst_many (a INT) USING parquet");
    spark.sql(
        "INSERT INTO src_many SELECT CAST(id AS INT), lpad(CAST(id AS STRING), 4, '0') "
            + "FROM range("
            + total
            + ")");
    spark.sql("INSERT OVERWRITE TABLE dst_many SELECT a FROM src_many WHERE p >= '0000'");

    JsonNode event = awaitCompleteEventWriting("dst_many");
    JsonNode subset = null;
    for (JsonNode candidate : event.path("inputs")) {
      if (candidate.path("name").asText().endsWith("src_many")) {
        subset = candidate.path("inputFacets").path("subset");
      }
    }
    assertThat(subset).as("input src_many in %s", event.path("inputs")).isNotNull();
    assertThat(subset.path("partitionCount").asInt()).isEqualTo(total);
    assertThat(subset.path("partitionRange").path("from").asText()).isEqualTo("p=0000");
    assertThat(subset.path("partitionRange").path("to").asText())
        .isEqualTo(String.format("p=%04d", total - 1));
    JsonNode locations = subset.path("inputCondition").path("locations");
    assertThat(locations.size()).isEqualTo(PartitionSubsetUtils.MAX_PARTITIONS);
    assertThat(locations.get(0).asText()).endsWith("p=0005");
  }

  private static JsonNode awaitCompleteEventWriting(String table) throws Exception {
    long deadline = System.currentTimeMillis() + 60_000;
    while (System.currentTimeMillis() < deadline) {
      if (eventsFile().exists()) {
        List<String> lines = Files.readAllLines(eventsFile().toPath());
        for (int i = lines.size() - 1; i >= 0; i--) {
          if (lines.get(i).trim().isEmpty()) {
            continue;
          }
          JsonNode event = OpenLineageClientUtils.newObjectMapper().readTree(lines.get(i));
          if ("COMPLETE".equals(event.path("eventType").asText())
              && event.path("outputs").size() > 0
              && event.path("outputs").get(0).path("name").asText().endsWith(table)
              && event.path("inputs").size() > 0) {
            return event;
          }
        }
      }
      Thread.sleep(250);
    }
    throw new AssertionError("no COMPLETE event writing " + table + " in " + eventsFile());
  }

  @Test
  void longListsKeepTheLatestPartitions() {
    int total = PartitionSubsetUtils.MAX_PARTITIONS + 30;
    List<Map<String, String>> many = new ArrayList<>();
    // newest first, to show the result does not depend on the order partitions arrive in
    for (int i = total - 1; i >= 0; i--) {
      many.add(spec("pdate", String.format("p%04d", i)));
    }
    List<String> locations = PartitionSubsetUtils.locations("warehouse/events", many);
    assertThat(locations).hasSize(PartitionSubsetUtils.MAX_PARTITIONS);
    assertThat(locations.get(0)).isEqualTo("warehouse/events/pdate=p0030");
    assertThat(locations.get(locations.size() - 1))
        .isEqualTo(String.format("warehouse/events/pdate=p%04d", total - 1));
    assertThat(PartitionSubsetUtils.range(many))
        .hasValueSatisfying(
            range -> {
              assertThat(range.get("from")).isEqualTo("pdate=p0000");
              assertThat(range.get("to")).isEqualTo(String.format("pdate=p%04d", total - 1));
            });
    assertThat(PartitionSubsetUtils.range(many.subList(0, PartitionSubsetUtils.MAX_PARTITIONS)))
        .isEmpty();
    assertThat(PartitionSubsetUtils.staticPartition(Collections.emptyList(), spec())).isEmpty();
  }

  @Test
  void staticPartitionKeepsOnlyTheLeadingStaticColumns() {
    List<String> columns = java.util.Arrays.asList("pdate", "phour", "type");
    assertThat(
            PartitionSubsetUtils.staticPartition(
                columns, spec("pdate", "2026-11-19", "phour", "05", "type", "a")))
        .hasValueSatisfying(p -> assertThat(p).hasSize(3));
    assertThat(
            PartitionSubsetUtils.staticPartition(columns, spec("PDATE", "2026-11-19", "type", "a")))
        .hasValueSatisfying(
            p -> assertThat(p).containsExactly(Assertions.entry("pdate", "2026-11-19")));
    assertThat(PartitionSubsetUtils.staticPartition(columns, spec("phour", "05"))).isEmpty();
    assertThat(PartitionSubsetUtils.staticPartition(columns, spec())).isEmpty();
  }
}
