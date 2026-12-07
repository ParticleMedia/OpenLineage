/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent.util;

import static io.openlineage.spark.agent.util.FacetUtils.isFacetDisabled;

import io.openlineage.client.OpenLineage;
import io.openlineage.client.dataset.DatasetCompositeFacetsBuilder;
import io.openlineage.spark.api.OpenLineageContext;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.catalyst.catalog.CatalogTable;
import org.apache.spark.sql.catalyst.catalog.CatalogTablePartition;
import org.apache.spark.sql.catalyst.catalog.ExternalCatalogUtils;
import org.apache.spark.sql.catalyst.catalog.HiveTableRelation;
import org.apache.spark.sql.catalyst.expressions.Attribute;
import org.apache.spark.sql.execution.datasources.FileIndex;
import org.apache.spark.sql.execution.datasources.HadoopFsRelation;
import org.apache.spark.sql.execution.datasources.InMemoryFileIndex;
import org.apache.spark.sql.execution.datasources.LogicalRelation;
import scala.Option;

/**
 * Says which partitions of a catalog table a query read or wrote, when the optimized plan states
 * it. Catalog tables are reported by their table location, so without this the partition is lost.
 *
 * <p>Emitted as the {@code subset} dataset facet with a {@code location} condition
 * (BaseSubsetDatasetFacet): the dataset name followed by the partition directory, e.g. {@code
 * warehouse/events/pdate=2026-11-18}. That is the form the client's dataset reducer already
 * produces for path-based datasets, and the only one the generated client can carry on an input
 * (its typed facet holds a location condition; a partition condition is dropped when the event's
 * facets are merged).
 *
 * <p>Only what the plan states is reported:
 *
 * <ul>
 *   <li>reads: the partitions left after partition pruning. A scan of a whole table, or pruning
 *       that Spark resolves only at run time (dynamic partition pruning, tables whose partitions
 *       are not tracked in the catalog), states nothing;
 *   <li>writes: the static values of an {@code INSERT ... PARTITION}. When every column is static
 *       that is the partition written. When only the leading columns are, it is the directory the
 *       written partitions are under, marked with {@link #PARTITION_PREFIX}. A fully dynamic insert
 *       states nothing.
 * </ul>
 *
 * <p>Disable with {@code spark.openlineage.facets.subset.disabled=true}.
 */
@Slf4j
public final class PartitionSubsetUtils {

  public static final String FACET_KEY = "subset";

  /**
   * Partitions listed per dataset, the latest by name; {@link #PARTITION_COUNT} still carries the
   * real number.
   */
  public static final int MAX_PARTITIONS = 200;

  /** Extra field on the facet: how many partitions there were before the list was capped. */
  public static final String PARTITION_COUNT = "partitionCount";

  /**
   * Extra field on the facet when the list is capped: {@code from} and {@code to}, the first and
   * last partition by name.
   */
  public static final String PARTITION_RANGE = "partitionRange";

  /**
   * Extra field on an output facet, {@code true} when the location is not a whole partition but the
   * static leading columns of a partly dynamic insert: partitions under it were written, which ones
   * is only known at run time.
   */
  public static final String PARTITION_PREFIX = "partitionPrefix";

  private PartitionSubsetUtils() {}

  /** Adds the partitions a scan of a file-source catalog table was pruned to, if any. */
  public static void addPrunedPartitions(
      OpenLineageContext context,
      DatasetCompositeFacetsBuilder facets,
      String datasetName,
      LogicalRelation relation) {
    addInput(context, facets, datasetName, prunedPartitions(relation));
  }

  /** Adds the partitions a scan of a Hive serde table was pruned to, if any. */
  public static void addPrunedPartitions(
      OpenLineageContext context,
      DatasetCompositeFacetsBuilder facets,
      String datasetName,
      HiveTableRelation relation) {
    addInput(context, facets, datasetName, prunedPartitions(relation));
  }

  /**
   * Adds what an insert's {@code PARTITION} clause states: the partition written when every column
   * has a static value, or the prefix the written partitions share when only the leading ones do.
   *
   * @param datasetName name of the output dataset the facet is attached to
   * @param partitionColumns the table's partition columns, in order
   * @param staticValues the values given in the {@code PARTITION} clause
   */
  public static void addStaticPartition(
      OpenLineageContext context,
      DatasetCompositeFacetsBuilder facets,
      String datasetName,
      List<String> partitionColumns,
      Map<String, String> staticValues) {
    if (datasetName == null || isFacetDisabled(context, FACET_KEY)) {
      return;
    }
    staticPartition(partitionColumns, staticValues)
        .ifPresent(
            partition -> {
              OpenLineage ol = context.getOpenLineage();
              OpenLineage.OutputSubsetOutputDatasetFacetBuilder subset =
                  ol.newOutputSubsetOutputDatasetFacetBuilder()
                      .outputCondition(
                          ol.newLocationSubsetCondition(
                              locations(datasetName, Collections.singletonList(partition))));
              if (partition.size() == partitionColumns.size()) {
                subset.put(PARTITION_COUNT, 1);
              } else {
                // how many partitions lie under the prefix is not stated by the plan
                subset.put(PARTITION_PREFIX, true);
              }
              facets.getOutputFacets().put(FACET_KEY, subset.build());
            });
  }

  private static void addInput(
      OpenLineageContext context,
      DatasetCompositeFacetsBuilder facets,
      String datasetName,
      List<Map<String, String>> partitions) {
    if (partitions.isEmpty() || datasetName == null || isFacetDisabled(context, FACET_KEY)) {
      return;
    }
    OpenLineage ol = context.getOpenLineage();
    // Attached by key rather than through the builder's subset(...) setter: the client's dataset
    // reducer rebuilds input facets from a fixed list of typed fields plus the keyed ones, and a
    // facet set through the setter is lost there.
    OpenLineage.InputSubsetInputDatasetFacetBuilder subset =
        ol.newInputSubsetInputDatasetFacetBuilder()
            .inputCondition(ol.newLocationSubsetCondition(locations(datasetName, partitions)))
            .put(PARTITION_COUNT, partitions.size());
    range(partitions).ifPresent(range -> subset.put(PARTITION_RANGE, range));
    facets.getInputFacets().put(FACET_KEY, subset.build());
  }

  /**
   * First and last partition by name, stated only when the list is capped. It bounds the read; it
   * does not say every partition in between was read.
   */
  static Optional<Map<String, String>> range(List<Map<String, String>> partitions) {
    if (partitions.size() <= MAX_PARTITIONS) {
      return Optional.empty();
    }
    List<String> identifiers = new ArrayList<>(partitions.size());
    for (Map<String, String> spec : partitions) {
      identifiers.add(identifier(spec));
    }
    Map<String, String> range = new LinkedHashMap<>();
    range.put("from", Collections.min(identifiers));
    range.put("to", Collections.max(identifiers));
    return Optional.of(range);
  }

  /**
   * {@code <dataset name>/<partition directory>}, sorted by name. Above {@link #MAX_PARTITIONS}
   * only the last ones are kept: partition names order by their values, so for the usual date and
   * hour keys those are the most recent partitions.
   */
  static List<String> locations(String datasetName, List<Map<String, String>> partitions) {
    String base = datasetName.endsWith("/") ? datasetName : datasetName + "/";
    List<String> identifiers = new ArrayList<>(partitions.size());
    for (Map<String, String> spec : partitions) {
      identifiers.add(identifier(spec));
    }
    Collections.sort(identifiers);
    int from = Math.max(0, identifiers.size() - MAX_PARTITIONS);
    List<String> locations = new ArrayList<>(identifiers.size() - from);
    for (String identifier : identifiers.subList(from, identifiers.size())) {
      locations.add(base + identifier);
    }
    return locations;
  }

  /**
   * Partitions a file-source scan was pruned to. {@code PruneFileSourcePartitions} replaces the
   * catalog file index of a partition-filtered scan with an in-memory index rooted at the selected
   * partition directories; an index still rooted at the table means nothing was pruned at planning
   * time.
   */
  static List<Map<String, String>> prunedPartitions(LogicalRelation relation) {
    try {
      if (!(relation.relation() instanceof HadoopFsRelation)
          || !relation.catalogTable().isDefined()) {
        return Collections.emptyList();
      }
      HadoopFsRelation fsRelation = (HadoopFsRelation) relation.relation();
      CatalogTable table = relation.catalogTable().get();
      FileIndex index = fsRelation.location();
      if (fsRelation.partitionSchema().isEmpty() || !(index instanceof InMemoryFileIndex)) {
        return Collections.emptyList();
      }
      String tableRoot = stripSlash(new Path(table.location()).toUri().getPath());
      Map<String, Map<String, String>> byName = new TreeMap<>();
      for (Path root : ScalaConversionUtils.<Path>fromSeq(index.rootPaths())) {
        String path = stripSlash(root.toUri().getPath());
        if (!path.startsWith(tableRoot + "/")) {
          continue;
        }
        Map<String, String> spec = parsePartitionPath(path.substring(tableRoot.length() + 1));
        if (!spec.isEmpty()) {
          byName.put(identifier(spec), spec);
        }
      }
      return new ArrayList<>(byName.values());
    } catch (RuntimeException | LinkageError e) {
      log.debug("Could not read pruned partitions of {}", relation, e);
      return Collections.emptyList();
    }
  }

  /** Partitions {@code PruneHiveTablePartitions} left on a Hive serde scan (Spark 3.0+). */
  static List<Map<String, String>> prunedPartitions(HiveTableRelation relation) {
    try {
      Option<scala.collection.Seq<CatalogTablePartition>> pruned =
          (Option<scala.collection.Seq<CatalogTablePartition>>)
              (Option<?>) relation.prunedPartitions();
      if (pruned == null || !pruned.isDefined()) {
        return Collections.emptyList();
      }
      List<String> columns =
          ScalaConversionUtils.<String>fromSeq(relation.tableMeta().partitionColumnNames());
      Map<String, Map<String, String>> byName = new TreeMap<>();
      for (CatalogTablePartition partition : ScalaConversionUtils.fromSeq(pruned.get())) {
        Map<String, String> values = ScalaConversionUtils.<String, String>fromMap(partition.spec());
        Map<String, String> spec = new LinkedHashMap<>();
        for (String column : columns) {
          if (values.containsKey(column)) {
            spec.put(column, values.get(column));
          }
        }
        if (!spec.isEmpty()) {
          byName.put(identifier(spec), spec);
        }
      }
      return new ArrayList<>(byName.values());
    } catch (RuntimeException | LinkageError e) {
      // prunedPartitions does not exist before Spark 3.0
      log.debug("Could not read pruned partitions of {}", relation, e);
      return Collections.emptyList();
    }
  }

  /** Partition column names of an insert target, from the command's partition attributes. */
  public static List<String> names(scala.collection.Seq<Attribute> partitionColumns) {
    List<String> names = new ArrayList<>();
    for (Attribute attribute : ScalaConversionUtils.fromSeq(partitionColumns)) {
      names.add(attribute.name());
    }
    return names;
  }

  /**
   * The leading partition columns that have a static value, in table order; empty when the first
   * column is dynamic. Static columns precede dynamic ones in an insert, so the result is the whole
   * partition when it has every column and a directory prefix of the partitions otherwise.
   */
  static Optional<Map<String, String>> staticPartition(
      List<String> partitionColumns, Map<String, String> staticValues) {
    if (partitionColumns == null || partitionColumns.isEmpty() || staticValues == null) {
      return Optional.empty();
    }
    Map<String, String> spec = new LinkedHashMap<>();
    for (String column : partitionColumns) {
      String value = lookup(staticValues, column);
      if (value == null) {
        // dynamic from here on: the partitions written are only known at run time
        break;
      }
      spec.put(column, value);
    }
    return spec.isEmpty() ? Optional.empty() : Optional.of(spec);
  }

  private static String lookup(Map<String, String> values, String column) {
    if (values.containsKey(column)) {
      return values.get(column);
    }
    for (Map.Entry<String, String> entry : values.entrySet()) {
      if (entry.getKey().equalsIgnoreCase(column)) {
        return entry.getValue();
      }
    }
    return null;
  }

  /** {@code pdate=2026-11-18/phour=05} to its column values, in path order. */
  static Map<String, String> parsePartitionPath(String relativePath) {
    Map<String, String> spec = new LinkedHashMap<>();
    for (String segment : relativePath.split("/")) {
      int eq = segment.indexOf('=');
      if (eq <= 0) {
        return Collections.emptyMap();
      }
      spec.put(
          ExternalCatalogUtils.unescapePathName(segment.substring(0, eq)),
          ExternalCatalogUtils.unescapePathName(segment.substring(eq + 1)));
    }
    return spec;
  }

  static String identifier(Map<String, String> spec) {
    StringBuilder sb = new StringBuilder();
    for (Map.Entry<String, String> entry : spec.entrySet()) {
      if (sb.length() > 0) {
        sb.append('/');
      }
      sb.append(entry.getKey()).append('=').append(entry.getValue());
    }
    return sb.toString();
  }

  private static String stripSlash(String path) {
    String p = path;
    while (p.length() > 1 && p.endsWith("/")) {
      p = p.substring(0, p.length() - 1);
    }
    return p;
  }
}
