/*
/* Copyright 2018-2025 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/
package io.openlineage.hive.facets;

import com.fasterxml.jackson.annotation.JsonProperty;
import io.openlineage.client.OpenLineage;
import io.openlineage.hive.client.Versions;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import lombok.Getter;

/**
 * Partitions of a table that one query read or wrote, in the shape of the OpenLineage subset facets
 * (BaseSubsetDatasetFacet, spec 1.38+) with a {@code partition} condition:
 *
 * <pre>
 * "subset": { "inputCondition": { "type": "partition", "partitions": [
 *     { "identifier": "pdate=2026-11-18", "dimensions": { "pdate": "2026-11-18" } } ] },
 *   "partitionCount": 1 }
 * </pre>
 *
 * The client this hook is built against predates those facets, so they are emitted as custom facets
 * under the standard key. {@code partitionCount} is an extra field: the list is capped at {@link
 * #MAX_PARTITIONS} so that a query scanning years of partitions cannot bloat the event, and the
 * count still says how many there were.
 */
public final class HivePartitionSubset {

  public static final String FACET_KEY = "subset";
  public static final int MAX_PARTITIONS = 200;

  private HivePartitionSubset() {}

  /**
   * @param partitions partition name (e.g. {@code pdate=2026-11-18/phour=05}) to its column values,
   *     in the order to emit them
   */
  static Map<String, Object> condition(Map<String, Map<String, String>> partitions) {
    List<Map<String, Object>> items = new ArrayList<>();
    for (Map.Entry<String, Map<String, String>> partition : partitions.entrySet()) {
      if (items.size() >= MAX_PARTITIONS) {
        break;
      }
      Map<String, Object> item = new LinkedHashMap<>();
      item.put("identifier", partition.getKey());
      item.put("dimensions", partition.getValue());
      items.add(item);
    }
    Map<String, Object> condition = new LinkedHashMap<>();
    condition.put("type", "partition");
    condition.put("partitions", items);
    return condition;
  }

  /** Subset facet of an input dataset: the partitions the query read. */
  @Getter
  public static class Input extends OpenLineage.DefaultInputDatasetFacet {
    @JsonProperty("inputCondition")
    private final Map<String, Object> inputCondition;

    @JsonProperty("partitionCount")
    private final int partitionCount;

    public Input(Map<String, Map<String, String>> partitions) {
      super(Versions.OPEN_LINEAGE_PRODUCER_URI);
      this.inputCondition = condition(partitions);
      this.partitionCount = partitions.size();
    }
  }

  /** Subset facet of an output dataset: the partitions the query wrote. */
  @Getter
  public static class Output extends OpenLineage.DefaultOutputDatasetFacet {
    @JsonProperty("outputCondition")
    private final Map<String, Object> outputCondition;

    @JsonProperty("partitionCount")
    private final int partitionCount;

    public Output(Map<String, Map<String, String>> partitions) {
      super(Versions.OPEN_LINEAGE_PRODUCER_URI);
      this.outputCondition = condition(partitions);
      this.partitionCount = partitions.size();
    }
  }
}
