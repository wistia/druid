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

import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlOperator;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.query.aggregation.PostAggregator;
import org.apache.druid.query.aggregation.histogram.FixedBucketsHistogramAggregator;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.sql.calcite.expression.DruidExpression;
import org.apache.druid.sql.calcite.expression.PostAggregatorVisitor;
import org.apache.druid.sql.calcite.expression.SqlOperatorConversion;
import org.apache.druid.sql.calcite.planner.PlannerContext;

import javax.annotation.Nullable;
import java.util.List;

/**
 * Base class for SQL functions that compute a value from a {@code COMPLEX<fixedBucketsHistogram>}, such as the output
 * of {@code FIXED_BUCKETS_HISTOGRAM}. These can only be planned as post-aggregators, and the histogram operand must
 * refer to an aggregated or grouped column, since the histogram post-aggregators read their input by field name.
 */
public abstract class FixedBucketsHistogramBaseOperatorConversion implements SqlOperatorConversion
{
  private static final String INPUT_REQUIREMENT = StringUtils.format(
      "can only be used on a %s aggregate, such as FIXED_BUCKETS_HISTOGRAM",
      FixedBucketsHistogramAggregator.TYPE.asTypeString()
  );

  private final SqlOperator operator;

  protected FixedBucketsHistogramBaseOperatorConversion(final SqlOperator operator)
  {
    this.operator = operator;
  }

  @Override
  public SqlOperator calciteOperator()
  {
    return operator;
  }

  @Nullable
  @Override
  public DruidExpression toDruidExpression(
      final PlannerContext plannerContext,
      final RowSignature rowSignature,
      final RexNode rexNode
  )
  {
    if (plannerContext.getPlanningError() == null) {
      // Don't replace a more specific error from toPostAggregator, such as a wrong input type.
      plannerContext.setPlanningError("%s %s.", operator.getName(), INPUT_REQUIREMENT);
    }
    return null;
  }

  @Nullable
  @Override
  public PostAggregator toPostAggregator(
      final PlannerContext plannerContext,
      final RowSignature rowSignature,
      final RexNode rexNode,
      final PostAggregatorVisitor postAggregatorVisitor
  )
  {
    final List<RexNode> operands = ((RexCall) rexNode).getOperands();
    final RexNode histogramOperand = operands.get(0);

    if (!histogramOperand.isA(SqlKind.INPUT_REF)) {
      return null;
    }

    final String fieldName = rowSignature.getColumnName(((RexInputRef) histogramOperand).getIndex());
    final ColumnType fieldType = rowSignature.getColumnType(fieldName).orElse(null);
    if (!FixedBucketsHistogramAggregator.TYPE.equals(fieldType)) {
      plannerContext.setPlanningError(
          "%s %s, got [%s].",
          operator.getName(),
          INPUT_REQUIREMENT,
          fieldType == null ? "unknown" : fieldType.asTypeString()
      );
      return null;
    }

    return makePostAgg(
        postAggregatorVisitor.getOutputNamePrefix() + postAggregatorVisitor.getAndIncrementCounter(),
        fieldName,
        operands
    );
  }

  /**
   * Creates the post-aggregator, or returns null if the call cannot be planned.
   *
   * @param name      output name of the post-aggregator
   * @param fieldName name of the column holding the histogram
   * @param operands  all operands of the call, including the histogram operand
   */
  @Nullable
  protected abstract PostAggregator makePostAgg(String name, String fieldName, List<RexNode> operands);
}
