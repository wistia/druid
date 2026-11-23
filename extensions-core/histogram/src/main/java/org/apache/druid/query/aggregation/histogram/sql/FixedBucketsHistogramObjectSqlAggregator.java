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
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlAggFunction;
import org.apache.calcite.sql.SqlFunctionCategory;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.druid.query.aggregation.histogram.FixedBucketsHistogram;
import org.apache.druid.query.aggregation.histogram.FixedBucketsHistogramAggregator;
import org.apache.druid.query.aggregation.histogram.FixedBucketsHistogramAggregatorFactory;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.sql.calcite.aggregation.Aggregation;
import org.apache.druid.sql.calcite.aggregation.Aggregations;
import org.apache.druid.sql.calcite.aggregation.SqlAggregator;
import org.apache.druid.sql.calcite.expression.DruidExpression;
import org.apache.druid.sql.calcite.expression.OperandType;
import org.apache.druid.sql.calcite.expression.OperatorConversions;
import org.apache.druid.sql.calcite.planner.Calcites;
import org.apache.druid.sql.calcite.planner.PlannerContext;
import org.apache.druid.sql.calcite.rel.InputAccessor;
import org.apache.druid.sql.calcite.rel.VirtualColumnRegistry;

import javax.annotation.Nullable;
import java.util.List;

/**
 * SQL aggregator for {@code FIXED_BUCKETS_HISTOGRAM(column, numBuckets, lowerLimit, upperLimit[, outlierHandlingMode])},
 * which builds a {@link FixedBucketsHistogram} and returns it as a {@code COMPLEX<fixedBucketsHistogram>} value. The
 * histogram can be passed to the {@code FIXED_BUCKETS_HISTOGRAM_*} post-aggregation functions, returned as-is, or
 * stored with INSERT or REPLACE.
 */
public class FixedBucketsHistogramObjectSqlAggregator implements SqlAggregator
{
  private static final String NAME = "FIXED_BUCKETS_HISTOGRAM";
  private static final SqlAggFunction FUNCTION_INSTANCE =
      OperatorConversions.aggregatorBuilder(NAME)
                         .operandNames("column", "numBuckets", "lowerLimit", "upperLimit", "outlierHandlingMode")
                         .operandTypes(
                             OperandType.numeric()
                                        .orComplex(FixedBucketsHistogramAggregator.TYPE)
                                        .coerceStrings()
                                        .nullable(),
                             OperandType.of(SqlTypeFamily.EXACT_NUMERIC),
                             OperandType.of(SqlTypeFamily.NUMERIC),
                             OperandType.of(SqlTypeFamily.NUMERIC),
                             OperandType.of(SqlTypeFamily.STRING)
                         )
                         .returnTypeInference(
                             Calcites.complexReturnTypeWithNullability(FixedBucketsHistogramAggregator.TYPE, false)
                         )
                         .requiredOperandCount(4)
                         .literalOperands(1, 2, 3, 4)
                         .functionCategory(SqlFunctionCategory.NUMERIC)
                         .build();

  @Override
  public SqlAggFunction calciteFunction()
  {
    return FUNCTION_INSTANCE;
  }

  @Nullable
  @Override
  public Aggregation toDruidAggregation(
      final PlannerContext plannerContext,
      final VirtualColumnRegistry virtualColumnRegistry,
      final String name,
      final AggregateCall aggregateCall,
      final InputAccessor inputAccessor,
      final List<Aggregation> existingAggregations,
      final boolean finalizeAggregations
  )
  {
    final DruidExpression input = Aggregations.toDruidExpressionForNumericAggregator(
        plannerContext,
        inputAccessor.getInputRowSignature(),
        inputAccessor.getField(aggregateCall.getArgList().get(0))
    );
    if (input == null) {
      return null;
    }

    final List<Integer> argList = aggregateCall.getArgList();
    final Number numBuckets = getNumericLiteral(inputAccessor, argList.get(1));
    final Number lowerLimit = getNumericLiteral(inputAccessor, argList.get(2));
    final Number upperLimit = getNumericLiteral(inputAccessor, argList.get(3));
    if (numBuckets == null || lowerLimit == null || upperLimit == null) {
      // Arguments must be literals in order to plan.
      return null;
    }

    final FixedBucketsHistogram.OutlierHandlingMode outlierHandlingMode;
    if (argList.size() >= 5) {
      final RexNode outlierHandlingModeArg = inputAccessor.getField(argList.get(4));
      if (!outlierHandlingModeArg.isA(SqlKind.LITERAL)) {
        return null;
      }
      outlierHandlingMode = FixedBucketsHistogram.OutlierHandlingMode.fromString(
          RexLiteral.stringValue(outlierHandlingModeArg)
      );
    } else {
      outlierHandlingMode = FixedBucketsHistogram.OutlierHandlingMode.IGNORE;
    }

    final String fieldName;
    if (input.isDirectColumnAccess()) {
      fieldName = input.getDirectColumn();
    } else {
      fieldName = virtualColumnRegistry.getOrCreateVirtualColumnForExpression(input, ColumnType.FLOAT);
    }

    // finalizeAsBase64Binary = true keeps the finalized value a FixedBucketsHistogram, which matches the
    // COMPLEX<fixedBucketsHistogram> SQL return type of this function.
    return Aggregation.create(
        ImmutableList.of(
            new FixedBucketsHistogramAggregatorFactory(
                name,
                fieldName,
                numBuckets.intValue(),
                lowerLimit.doubleValue(),
                upperLimit.doubleValue(),
                outlierHandlingMode,
                true
            )
        ),
        null
    );
  }

  @Nullable
  private static Number getNumericLiteral(final InputAccessor inputAccessor, final int fieldNumber)
  {
    final RexNode arg = inputAccessor.getField(fieldNumber);
    if (!arg.isA(SqlKind.LITERAL)) {
      return null;
    }
    return (Number) RexLiteral.value(arg);
  }
}
