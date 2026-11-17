/*
/* Copyright 2018-2025 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/
package io.openlineage.hive.hooks;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.openlineage.client.OpenLineage;
import io.openlineage.client.OpenLineage.ColumnLineageDatasetFacet;
import io.openlineage.client.OpenLineage.InputDataset;
import io.openlineage.hive.InMemoryHiveTestBase;
import io.openlineage.hive.client.Versions;
import io.openlineage.hive.util.HiveUtils;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;
import org.apache.hadoop.hive.ql.metadata.Table;
import org.apache.hadoop.hive.ql.parse.QB;
import org.apache.thrift.TException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Column-level lineage is best effort: when it cannot be computed for a query, the output dataset
 * must still be emitted, only without the column lineage facet.
 */
class FacetingColumnLineageTest extends InMemoryHiveTestBase {

  private static final String OUTPUT_TABLE = "default.xxx";

  private final OpenLineage ol = new OpenLineage(Versions.OPEN_LINEAGE_PRODUCER_URI);

  private static Table outputTable(String... fields) {
    Table table = mock(Table.class);
    when(table.getFullyQualifiedName()).thenReturn(OUTPUT_TABLE);
    when(table.getCols()).thenReturn(getTableColumns(fields));
    return table;
  }

  private List<InputDataset> inputDatasets(String name) {
    return Collections.singletonList(
        ol.newInputDatasetBuilder().namespace("namespace").name(name).build());
  }

  private static QB queryBlock(String queryString) {
    return HiveUtils.analyzeQuery(hiveConf, queryState, queryString).getQB();
  }

  @Test
  void supportedQueryYieldsColumnLineageFacet() throws TException {
    createTable("t1", "a;int", "b;string");
    QB qb = queryBlock("CREATE TABLE xxx AS SELECT a, b FROM t1");

    Optional<ColumnLineageDatasetFacet> facet =
        Faceting.tryGetColumnLineageFacet(
            ol, qb, outputTable("a;int", "b;string"), true, inputDatasets("default.t1"));

    assertThat(facet).isPresent();
    assertThat(facet.get().getFields().getAdditionalProperties()).containsOnlyKeys("a", "b");
  }

  /**
   * The column lineage parser signals unsupported query shapes with different unchecked exceptions.
   * None of them may escape, otherwise the whole event is lost.
   */
  @ParameterizedTest
  @MethodSource("parserFailures")
  void parserFailureYieldsNoFacet(RuntimeException parserFailure) {
    QB failingQueryBlock = mock(QB.class);
    when(failingQueryBlock.getId()).thenThrow(parserFailure);

    Optional<ColumnLineageDatasetFacet> facet =
        Faceting.tryGetColumnLineageFacet(
            ol, failingQueryBlock, outputTable("a;int"), true, Collections.emptyList());

    assertThat(facet).isEmpty();
  }

  static Stream<RuntimeException> parserFailures() {
    return Stream.of(
        new IndexOutOfBoundsException("Index -1 out of bounds for length 1"),
        new IllegalArgumentException("The query doesn't have any clause name."),
        new NullPointerException(),
        new IllegalStateException("Unsupported expression"));
  }

  @Test
  void inputDatasetMismatchYieldsNoFacet() throws TException {
    createTable("t1", "a;int", "b;string");
    QB qb = queryBlock("CREATE TABLE xxx AS SELECT a, b FROM t1");

    Optional<ColumnLineageDatasetFacet> facet =
        Faceting.tryGetColumnLineageFacet(
            ol, qb, outputTable("a;int", "b;string"), true, inputDatasets("default.other"));

    assertThat(facet).isEmpty();
  }

  @Test
  void missingQueryBlockYieldsNoFacet() {
    Optional<ColumnLineageDatasetFacet> facet =
        Faceting.tryGetColumnLineageFacet(
            ol, null, outputTable("a;int"), true, Collections.emptyList());

    assertThat(facet).isEmpty();
  }
}
