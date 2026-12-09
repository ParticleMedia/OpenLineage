/*
/* Copyright 2018-2025 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/
package io.openlineage.hive.facets;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.openlineage.client.OpenLineage;
import io.openlineage.hive.client.Versions;
import java.util.ArrayList;
import java.util.Collections;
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
 * #MAX_PARTITIONS} (the latest by name) so that a query scanning years of partitions cannot bloat
 * the event, and the count still says how many there were. A capped list also carries {@code
 * partitionRange} with the first and last partition by name.
 */
public final class HivePartitionSubset {

  public static final String FACET_KEY = "subset";
  public static final int MAX_PARTITIONS = 200;

  private HivePartitionSubset() {}

  /**
   * The partitions to list, sorted by name. Above {@link #MAX_PARTITIONS} only the last ones are
   * kept: partition names order by their values, so for the usual date and hour keys those are the
   * most recent partitions. Same rule as the Spark agent.
   *
   * @param partitions partition name (e.g. {@code pdate=2026-11-18/phour=05}) to its column values
   */
  static Map<String, Object> condition(Map<String, Map<String, String>> partitions) {
    List<String> names = new ArrayList<>(partitions.keySet());
    Collections.sort(names);
    int from = Math.max(0, names.size() - MAX_PARTITIONS);
    List<Map<String, Object>> items = new ArrayList<>(names.size() - from);
    for (String name : names.subList(from, names.size())) {
      Map<String, Object> item = new LinkedHashMap<>();
      item.put("identifier", name);
      item.put("dimensions", partitions.get(name));
      items.add(item);
    }
    Map<String, Object> condition = new LinkedHashMap<>();
    condition.put("type", "partition");
    condition.put("partitions", items);
    return condition;
  }

  /**
   * First and last partition by name ({@code from}, {@code to}), stated only when the list is
   * capped; null otherwise. It bounds the partitions; it does not say every one in between was
   * touched.
   */
  static Map<String, String> range(Map<String, Map<String, String>> partitions) {
    if (partitions.size() <= MAX_PARTITIONS) {
      return null;
    }
    Map<String, String> range = new LinkedHashMap<>();
    range.put("from", Collections.min(partitions.keySet()));
    range.put("to", Collections.max(partitions.keySet()));
    return range;
  }

  /** Subset facet of an input dataset: the partitions the query read. */
  @Getter
  public static class Input extends OpenLineage.DefaultInputDatasetFacet {
    @JsonProperty("inputCondition")
    private final Map<String, Object> inputCondition;

    @JsonProperty("partitionCount")
    private final int partitionCount;

    @JsonProperty("partitionRange")
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private final Map<String, String> partitionRange;

    public Input(Map<String, Map<String, String>> partitions) {
      super(Versions.OPEN_LINEAGE_PRODUCER_URI);
      this.inputCondition = condition(partitions);
      this.partitionCount = partitions.size();
      this.partitionRange = range(partitions);
    }
  }

  /** Subset facet of an output dataset: the partitions the query wrote. */
  @Getter
  public static class Output extends OpenLineage.DefaultOutputDatasetFacet {
    @JsonProperty("outputCondition")
    private final Map<String, Object> outputCondition;

    @JsonProperty("partitionCount")
    private final int partitionCount;

    @JsonProperty("partitionRange")
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private final Map<String, String> partitionRange;

    public Output(Map<String, Map<String, String>> partitions) {
      super(Versions.OPEN_LINEAGE_PRODUCER_URI);
      this.outputCondition = condition(partitions);
      this.partitionCount = partitions.size();
      this.partitionRange = range(partitions);
    }
  }
}
