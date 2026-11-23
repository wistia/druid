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

import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlFunction;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.druid.query.aggregation.PostAggregator;
import org.apache.druid.query.aggregation.histogram.QuantilePostAggregator;
import org.apache.druid.sql.calcite.expression.OperatorConversions;

import javax.annotation.Nullable;
import java.util.List;

/**
 * {@code FIXED_BUCKETS_HISTOGRAM_QUANTILE(histogram, probability)}: approximate quantile from a fixed buckets histogram.
 */
public class FixedBucketsHistogramQuantileOperatorConversion extends FixedBucketsHistogramBaseOperatorConversion
{
  private static final String FUNCTION_NAME = "FIXED_BUCKETS_HISTOGRAM_QUANTILE";
  private static final SqlFunction SQL_FUNCTION = OperatorConversions
      .operatorBuilder(FUNCTION_NAME)
      .operandNames("histogram", "probability")
      .operandTypes(SqlTypeFamily.ANY, SqlTypeFamily.NUMERIC)
      .literalOperands(1)
      .returnTypeNonNull(SqlTypeName.DOUBLE)
      .build();

  public FixedBucketsHistogramQuantileOperatorConversion()
  {
    super(SQL_FUNCTION);
  }

  @Nullable
  @Override
  protected PostAggregator makePostAgg(final String name, final String fieldName, final List<RexNode> operands)
  {
    final RexNode probabilityArg = operands.get(1);
    if (!probabilityArg.isA(SqlKind.LITERAL)) {
      return null;
    }
    final float probability = ((Number) RexLiteral.value(probabilityArg)).floatValue();
    return new QuantilePostAggregator(name, fieldName, probability);
  }
}
