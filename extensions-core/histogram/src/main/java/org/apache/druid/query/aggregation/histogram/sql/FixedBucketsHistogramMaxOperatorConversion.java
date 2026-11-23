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

import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlFunction;
import org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.druid.query.aggregation.PostAggregator;
import org.apache.druid.query.aggregation.histogram.MaxPostAggregator;
import org.apache.druid.sql.calcite.expression.OperatorConversions;

import java.util.List;

/**
 * {@code FIXED_BUCKETS_HISTOGRAM_MAX(histogram)}: maximum value added to a fixed buckets histogram, ignoring
 * outliers unless the histogram uses the {@code clip} outlier handling mode.
 */
public class FixedBucketsHistogramMaxOperatorConversion extends FixedBucketsHistogramBaseOperatorConversion
{
  private static final String FUNCTION_NAME = "FIXED_BUCKETS_HISTOGRAM_MAX";
  private static final SqlFunction SQL_FUNCTION = OperatorConversions
      .operatorBuilder(FUNCTION_NAME)
      .operandNames("histogram")
      .operandTypes(SqlTypeFamily.ANY)
      .returnTypeNonNull(SqlTypeName.DOUBLE)
      .build();

  public FixedBucketsHistogramMaxOperatorConversion()
  {
    super(SQL_FUNCTION);
  }

  @Override
  protected PostAggregator makePostAgg(final String name, final String fieldName, final List<RexNode> operands)
  {
    return new MaxPostAggregator(name, fieldName);
  }
}
