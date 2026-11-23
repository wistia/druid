/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.druid.query.aggregation.histogram.sql;

import com.google.common.collect.ImmutableList;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.query.Druids;
import org.apache.druid.query.aggregation.FilteredAggregatorFactory;
import org.apache.druid.query.aggregation.histogram.FixedBucketsHistogram;
import org.apache.druid.query.aggregation.histogram.FixedBucketsHistogramAggregatorFactory;
import org.apache.druid.query.aggregation.histogram.MaxPostAggregator;
import org.apache.druid.query.aggregation.histogram.MinPostAggregator;
import org.apache.druid.query.aggregation.histogram.QuantilePostAggregator;
import org.apache.druid.query.aggregation.histogram.sql.FixedBucketsHistogramQuantileSqlAggregatorTest.FixedBucketsHistogramComponentSupplier;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.expression.TestExprMacroTable;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.query.spec.MultipleIntervalSegmentSpec;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.virtual.ExpressionVirtualColumn;
import org.apache.druid.sql.calcite.BaseCalciteQueryTest;
import org.apache.druid.sql.calcite.SqlTestFrameworkConfig;
import org.apache.druid.sql.calcite.filtration.Filtration;
import org.apache.druid.sql.calcite.util.CalciteTests;
import org.junit.jupiter.api.Test;

import java.util.Collections;

/**
 * Tests for FIXED_BUCKETS_HISTOGRAM and the FIXED_BUCKETS_HISTOGRAM_* post-aggregation functions.
 */
@SqlTestFrameworkConfig.ComponentSupplier(FixedBucketsHistogramComponentSupplier.class)
public class FixedBucketsHistogramSqlFunctionsTest extends BaseCalciteQueryTest
{
  @Test
  public void testHistogramPostAggs()
  {
    testQuery(
        "SELECT\n"
        + "  FIXED_BUCKETS_HISTOGRAM_QUANTILE(FIXED_BUCKETS_HISTOGRAM(m1, 20, 0, 10), 0.5),\n"
        + "  FIXED_BUCKETS_HISTOGRAM_QUANTILE(FIXED_BUCKETS_HISTOGRAM(m1, 20, 0, 10), 0.98),\n"
        + "  FIXED_BUCKETS_HISTOGRAM_MIN(FIXED_BUCKETS_HISTOGRAM(m1, 20, 0, 10)),\n"
        + "  FIXED_BUCKETS_HISTOGRAM_MAX(FIXED_BUCKETS_HISTOGRAM(m1, 20, 0, 10)),\n"
        + "  FIXED_BUCKETS_HISTOGRAM_MAX(FIXED_BUCKETS_HISTOGRAM(m1 * 2, 10, 0, 10, 'clip')),\n"
        + "  FIXED_BUCKETS_HISTOGRAM_QUANTILE(FIXED_BUCKETS_HISTOGRAM(m1, 20, 0, 10), 0.5) + 1,\n"
        + "  FIXED_BUCKETS_HISTOGRAM_QUANTILE(FIXED_BUCKETS_HISTOGRAM(m1, 20, 0, 10) FILTER(WHERE dim1 = 'abc'), 0.5)\n"
        + "FROM foo",
        Collections.singletonList(
            Druids.newTimeseriesQueryBuilder()
                  .dataSource(CalciteTests.DATASOURCE1)
                  .intervals(new MultipleIntervalSegmentSpec(ImmutableList.of(Filtration.eternity())))
                  .granularity(Granularities.ALL)
                  .virtualColumns(
                      new ExpressionVirtualColumn(
                          "v0",
                          "(\"m1\" * 2)",
                          ColumnType.FLOAT,
                          TestExprMacroTable.INSTANCE
                      )
                  )
                  .aggregators(ImmutableList.of(
                      histogram("a0", "m1", 20, 0, 10, FixedBucketsHistogram.OutlierHandlingMode.IGNORE),
                      histogram("a1", "v0", 10, 0, 10, FixedBucketsHistogram.OutlierHandlingMode.CLIP),
                      new FilteredAggregatorFactory(
                          histogram("a2", "m1", 20, 0, 10, FixedBucketsHistogram.OutlierHandlingMode.IGNORE),
                          equality("dim1", "abc", ColumnType.STRING)
                      )
                  ))
                  .postAggregators(
                      new QuantilePostAggregator("p0", "a0", 0.5f),
                      new QuantilePostAggregator("p1", "a0", 0.98f),
                      new MinPostAggregator("p2", "a0"),
                      new MaxPostAggregator("p3", "a0"),
                      new MaxPostAggregator("p4", "a1"),
                      new QuantilePostAggregator("p5", "a0", 0.5f),
                      expressionPostAgg("p6", "(\"p5\" + 1)", ColumnType.DOUBLE),
                      new QuantilePostAggregator("p7", "a2", 0.5f)
                  )
                  .context(QUERY_CONTEXT_DEFAULT)
                  .build()
        ),
        ImmutableList.of(
            new Object[]{3.5, 6.440000057220459, 1.0, 6.0, 10.0, 4.5, 6.25}
        )
    );
  }

  @Test
  public void testHistogramOnComplexColumn()
  {
    cannotVectorize();

    testQuery(
        "SELECT\n"
        + "  FIXED_BUCKETS_HISTOGRAM_QUANTILE(FIXED_BUCKETS_HISTOGRAM(fbhist_m1, 20, 0, 10), 0.5),\n"
        + "  FIXED_BUCKETS_HISTOGRAM_MIN(FIXED_BUCKETS_HISTOGRAM(fbhist_m1, 20, 0, 10)),\n"
        + "  FIXED_BUCKETS_HISTOGRAM_MAX(FIXED_BUCKETS_HISTOGRAM(fbhist_m1, 20, 0, 10))\n"
        + "FROM foo",
        Collections.singletonList(
            Druids.newTimeseriesQueryBuilder()
                  .dataSource(CalciteTests.DATASOURCE1)
                  .intervals(new MultipleIntervalSegmentSpec(ImmutableList.of(Filtration.eternity())))
                  .granularity(Granularities.ALL)
                  .aggregators(ImmutableList.of(
                      histogram("a0", "fbhist_m1", 20, 0, 10, FixedBucketsHistogram.OutlierHandlingMode.IGNORE)
                  ))
                  .postAggregators(
                      new QuantilePostAggregator("p0", "a0", 0.5f),
                      new MinPostAggregator("p1", "a0"),
                      new MaxPostAggregator("p2", "a0")
                  )
                  .context(QUERY_CONTEXT_DEFAULT)
                  .build()
        ),
        ImmutableList.of(
            new Object[]{3.5, 1.0, 6.0}
        )
    );
  }

  @Test
  public void testHistogramObject()
  {
    final FixedBucketsHistogram expected = new FixedBucketsHistogram(
        0,
        10,
        10,
        FixedBucketsHistogram.OutlierHandlingMode.OVERFLOW
    );
    for (int i = 1; i <= 6; i++) {
      expected.add(i);
    }

    testQuery(
        "SELECT FIXED_BUCKETS_HISTOGRAM(m1, 10, 0, 10, 'overflow') FROM foo",
        Collections.singletonList(
            Druids.newTimeseriesQueryBuilder()
                  .dataSource(CalciteTests.DATASOURCE1)
                  .intervals(new MultipleIntervalSegmentSpec(ImmutableList.of(Filtration.eternity())))
                  .granularity(Granularities.ALL)
                  .aggregators(ImmutableList.of(
                      histogram("a0", "m1", 10, 0, 10, FixedBucketsHistogram.OutlierHandlingMode.OVERFLOW)
                  ))
                  .context(QUERY_CONTEXT_DEFAULT)
                  .build()
        ),
        ImmutableList.of(
            new Object[]{"\"" + expected.toBase64() + "\""}
        )
    );
  }

  @Test
  public void testHistogramPostAggsOnSubquery()
  {
    testQuery(
        "SELECT FIXED_BUCKETS_HISTOGRAM_QUANTILE(h, 0.5), FIXED_BUCKETS_HISTOGRAM_MAX(h)\n"
        + "FROM (SELECT FIXED_BUCKETS_HISTOGRAM(m1, 20, 0, 10) AS h FROM foo)",
        Collections.singletonList(
            Druids.newTimeseriesQueryBuilder()
                  .dataSource(CalciteTests.DATASOURCE1)
                  .intervals(new MultipleIntervalSegmentSpec(ImmutableList.of(Filtration.eternity())))
                  .granularity(Granularities.ALL)
                  .aggregators(ImmutableList.of(
                      histogram("a0", "m1", 20, 0, 10, FixedBucketsHistogram.OutlierHandlingMode.IGNORE)
                  ))
                  .postAggregators(
                      new QuantilePostAggregator("p0", "a0", 0.5f),
                      new MaxPostAggregator("p1", "a0")
                  )
                  .context(QUERY_CONTEXT_DEFAULT)
                  .build()
        ),
        ImmutableList.of(
            new Object[]{3.5, 6.0}
        )
    );
  }

  @Test
  public void testHistogramPostAggsGroupBy()
  {
    testQuery(
        "SELECT dim2, FIXED_BUCKETS_HISTOGRAM_QUANTILE(FIXED_BUCKETS_HISTOGRAM(m1, 20, 0, 10), 0.5)\n"
        + "FROM foo GROUP BY dim2",
        Collections.singletonList(
            GroupByQuery.builder()
                        .setDataSource(CalciteTests.DATASOURCE1)
                        .setInterval(new MultipleIntervalSegmentSpec(ImmutableList.of(Filtration.eternity())))
                        .setGranularity(Granularities.ALL)
                        .setDimensions(new DefaultDimensionSpec("dim2", "d0"))
                        .setAggregatorSpecs(
                            histogram("a0", "m1", 20, 0, 10, FixedBucketsHistogram.OutlierHandlingMode.IGNORE)
                        )
                        .setPostAggregatorSpecs(new QuantilePostAggregator("p0", "a0", 0.5f))
                        .setContext(QUERY_CONTEXT_DEFAULT)
                        .build()
        ),
        ImmutableList.of(
            new Object[]{null, 2.5},
            new Object[]{"", 3.25},
            new Object[]{"a", 1.5},
            new Object[]{"abc", 5.25}
        )
    );
  }

  @Test
  public void testPostAggOnNonHistogram()
  {
    assertQueryIsUnplannable(
        "SELECT FIXED_BUCKETS_HISTOGRAM_QUANTILE(SUM(m1), 0.5) FROM foo",
        "FIXED_BUCKETS_HISTOGRAM_QUANTILE can only be used on a COMPLEX<fixedBucketsHistogram> aggregate"
    );
  }

  @Test
  public void testPostAggWithoutAggregation()
  {
    assertQueryIsUnplannable(
        "SELECT FIXED_BUCKETS_HISTOGRAM_MAX(fbhist_m1) FROM foo",
        "FIXED_BUCKETS_HISTOGRAM_MAX can only be used on a COMPLEX<fixedBucketsHistogram> aggregate"
    );
  }

  @Test
  public void testHistogramWithNonLiteralArguments()
  {
    testQueryThrows(
        "SELECT FIXED_BUCKETS_HISTOGRAM(m1, cnt, 0, 10) FROM foo",
        invalidSqlContains("must be a literal")
    );
  }

  private static FixedBucketsHistogramAggregatorFactory histogram(
      final String name,
      final String fieldName,
      final int numBuckets,
      final double lowerLimit,
      final double upperLimit,
      final FixedBucketsHistogram.OutlierHandlingMode outlierHandlingMode
  )
  {
    return new FixedBucketsHistogramAggregatorFactory(
        name,
        fieldName,
        numBuckets,
        lowerLimit,
        upperLimit,
        outlierHandlingMode,
        true
    );
  }
}
