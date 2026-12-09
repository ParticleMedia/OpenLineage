/*
/* Copyright 2018-2025 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/
package io.openlineage.hive.hooks;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import io.openlineage.client.OpenLineage;
import io.openlineage.client.OpenLineage.InputDataset;
import io.openlineage.client.OpenLineage.OutputDataset;
import io.openlineage.client.OpenLineageClientUtils;
import io.openlineage.hive.InMemoryHiveTestBase;
import io.openlineage.hive.api.OpenLineageContext;
import io.openlineage.hive.client.HiveOpenLineageConfig;
import io.openlineage.hive.client.Versions;
import io.openlineage.hive.facets.HivePartitionSubset;
import java.time.ZonedDateTime;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hadoop.hive.ql.hooks.HookContext;
import org.apache.hadoop.hive.ql.hooks.ReadEntity;
import org.apache.hadoop.hive.ql.hooks.WriteEntity;
import org.apache.hadoop.hive.ql.metadata.Hive;
import org.apache.hadoop.hive.ql.metadata.Partition;
import org.apache.hadoop.hive.ql.metadata.Table;
import org.junit.jupiter.api.Test;

/**
 * Hive hands the hook one entity per partition a query read (after pruning) or wrote. Those must
 * end up as one dataset per table that names the partitions, not as one identical dataset each.
 */
class PartitionSubsetFacetTest extends InMemoryHiveTestBase {

  private final OpenLineage ol = new OpenLineage(Versions.OPEN_LINEAGE_PRODUCER_URI);

  private static Table table(String name) throws Exception {
    return Hive.get(hiveConf).getTable("default", name);
  }

  private static Partition partition(Table table, String pdate) throws Exception {
    Map<String, String> spec = new LinkedHashMap<>();
    spec.put("pdate", pdate);
    return new Partition(table, spec, null);
  }

  private OpenLineageContext context(Set<ReadEntity> reads, Set<WriteEntity> writes) {
    HookContext hookContext = mock(HookContext.class);
    when(hookContext.getConf()).thenReturn(hiveConf);
    return OpenLineageContext.builder()
        .openLineage(ol)
        .openLineageConfig(mock(HiveOpenLineageConfig.class))
        .hookContext(hookContext)
        .readEntities(reads)
        .writeEntities(writes)
        .eventTime(ZonedDateTime.now())
        .eventType(OpenLineage.RunEvent.EventType.COMPLETE)
        .build();
  }

  private static JsonNode json(Object dataset) {
    return OpenLineageClientUtils.newObjectMapper().valueToTree(dataset);
  }

  @Test
  void prunedPartitionsBecomeOneInputWithASubsetFacet() throws Exception {
    createPartitionedTable("events", "pdate;string", "a;int");
    createTable("dim", "id;int");
    Table events = table("events");

    Set<ReadEntity> reads = new LinkedHashSet<>();
    reads.add(new ReadEntity(events));
    reads.add(new ReadEntity(partition(events, "2026-11-19")));
    reads.add(new ReadEntity(partition(events, "2026-11-18")));
    reads.add(new ReadEntity(table("dim")));

    List<InputDataset> inputs = Faceting.getInputDatasets(context(reads, Collections.emptySet()));

    assertThat(inputs)
        .extracting(InputDataset::getName)
        .containsExactly("default.events", "default.dim");

    JsonNode subset = json(inputs.get(0)).path("inputFacets").path(HivePartitionSubset.FACET_KEY);
    assertThat(subset.path("inputCondition").path("type").asText()).isEqualTo("partition");
    assertThat(subset.path("partitionCount").asInt()).isEqualTo(2);
    JsonNode partitions = subset.path("inputCondition").path("partitions");
    assertThat(partitions).hasSize(2);
    assertThat(partitions.get(0).path("identifier").asText()).isEqualTo("pdate=2026-11-18");
    assertThat(partitions.get(0).path("dimensions").path("pdate").asText()).isEqualTo("2026-11-18");
    assertThat(partitions.get(1).path("identifier").asText()).isEqualTo("pdate=2026-11-19");
    assertThat(subset.path("_producer").asText()).isNotEmpty();

    // An unpartitioned table states nothing: no facet, rather than an empty one.
    assertThat(json(inputs.get(1)).path("inputFacets").has(HivePartitionSubset.FACET_KEY))
        .isFalse();
  }

  @Test
  void writtenPartitionIsNamedOnTheOutput() throws Exception {
    createPartitionedTable("daily", "pdate;string", "a;int");
    Table daily = table("daily");

    Set<WriteEntity> writes = new LinkedHashSet<>();
    writes.add(
        new WriteEntity(partition(daily, "2026-11-19"), WriteEntity.WriteType.INSERT_OVERWRITE));

    List<OutputDataset> outputs =
        Faceting.getOutputDatasets(
            context(Collections.emptySet(), writes), Collections.emptyList());

    assertThat(outputs).extracting(OutputDataset::getName).containsExactly("default.daily");
    JsonNode subset = json(outputs.get(0)).path("outputFacets").path(HivePartitionSubset.FACET_KEY);
    assertThat(subset.path("outputCondition").path("type").asText()).isEqualTo("partition");
    assertThat(subset.path("outputCondition").path("partitions").get(0).path("identifier").asText())
        .isEqualTo("pdate=2026-11-19");
    assertThat(subset.path("partitionCount").asInt()).isEqualTo(1);
  }

  @Test
  void tableLevelWriteStatesNoPartition() throws Exception {
    createPartitionedTable("daily", "pdate;string", "a;int");

    Set<WriteEntity> writes = new LinkedHashSet<>();
    writes.add(new WriteEntity(table("daily"), WriteEntity.WriteType.INSERT));

    List<OutputDataset> outputs =
        Faceting.getOutputDatasets(
            context(Collections.emptySet(), writes), Collections.emptyList());

    assertThat(outputs).hasSize(1);
    assertThat(json(outputs.get(0)).path("outputFacets").has(HivePartitionSubset.FACET_KEY))
        .isFalse();
  }

  @Test
  void longPartitionListsAreCappedButCounted() throws Exception {
    createPartitionedTable("events", "pdate;string", "a;int");
    Table events = table("events");

    Set<ReadEntity> reads = new LinkedHashSet<>();
    int total = HivePartitionSubset.MAX_PARTITIONS + 50;
    for (int i = 0; i < total; i++) {
      reads.add(new ReadEntity(partition(events, String.format("p%04d", i))));
    }

    List<InputDataset> inputs = Faceting.getInputDatasets(context(reads, Collections.emptySet()));

    assertThat(inputs).hasSize(1);
    JsonNode subset = json(inputs.get(0)).path("inputFacets").path(HivePartitionSubset.FACET_KEY);
    assertThat(subset.path("inputCondition").path("partitions"))
        .hasSize(HivePartitionSubset.MAX_PARTITIONS);
    assertThat(subset.path("partitionCount").asInt()).isEqualTo(total);
    // the latest by name are the ones listed, and the range bounds the whole read
    JsonNode listed = subset.path("inputCondition").path("partitions");
    assertThat(listed.get(0).path("identifier").asText()).isEqualTo("pdate=p0050");
    assertThat(listed.get(HivePartitionSubset.MAX_PARTITIONS - 1).path("identifier").asText())
        .isEqualTo("pdate=p0249");
    assertThat(subset.path("partitionRange").path("from").asText()).isEqualTo("pdate=p0000");
    assertThat(subset.path("partitionRange").path("to").asText()).isEqualTo("pdate=p0249");
  }

  @Test
  void aListWithinTheCapCarriesNoRange() throws Exception {
    createPartitionedTable("events", "pdate;string", "a;int");
    Table events = table("events");

    Set<ReadEntity> reads = new LinkedHashSet<>();
    for (int i = 0; i < HivePartitionSubset.MAX_PARTITIONS; i++) {
      reads.add(new ReadEntity(partition(events, String.format("p%04d", i))));
    }

    List<InputDataset> inputs = Faceting.getInputDatasets(context(reads, Collections.emptySet()));

    JsonNode subset = json(inputs.get(0)).path("inputFacets").path(HivePartitionSubset.FACET_KEY);
    assertThat(subset.path("inputCondition").path("partitions"))
        .hasSize(HivePartitionSubset.MAX_PARTITIONS);
    assertThat(subset.has("partitionRange")).isFalse();
  }
}
