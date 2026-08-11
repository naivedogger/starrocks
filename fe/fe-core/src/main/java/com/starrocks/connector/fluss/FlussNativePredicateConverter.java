// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package com.starrocks.connector.fluss;

import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.thrift.TFlussLiteral;
import com.starrocks.thrift.TFlussLiteralType;
import com.starrocks.thrift.TFlussPredicate;
import com.starrocks.thrift.TFlussPredicateType;
import org.apache.fluss.predicate.And;
import org.apache.fluss.predicate.CompoundPredicate;
import org.apache.fluss.predicate.Equal;
import org.apache.fluss.predicate.GreaterOrEqual;
import org.apache.fluss.predicate.GreaterThan;
import org.apache.fluss.predicate.In;
import org.apache.fluss.predicate.IsNotNull;
import org.apache.fluss.predicate.IsNull;
import org.apache.fluss.predicate.LeafFunction;
import org.apache.fluss.predicate.LeafPredicate;
import org.apache.fluss.predicate.LessOrEqual;
import org.apache.fluss.predicate.LessThan;
import org.apache.fluss.predicate.NotEqual;
import org.apache.fluss.predicate.NotIn;
import org.apache.fluss.predicate.Or;
import org.apache.fluss.predicate.Predicate;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.Decimal;
import org.apache.fluss.row.TimestampLtz;
import org.apache.fluss.row.TimestampNtz;
import org.apache.fluss.types.BigIntType;
import org.apache.fluss.types.BinaryType;
import org.apache.fluss.types.BooleanType;
import org.apache.fluss.types.CharType;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DateType;
import org.apache.fluss.types.DecimalType;
import org.apache.fluss.types.DoubleType;
import org.apache.fluss.types.FloatType;
import org.apache.fluss.types.IntType;
import org.apache.fluss.types.LocalZonedTimestampType;
import org.apache.fluss.types.RowType;
import org.apache.fluss.types.SmallIntType;
import org.apache.fluss.types.StringType;
import org.apache.fluss.types.TimestampType;
import org.apache.fluss.types.TinyIntType;

import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;

/**
 * Converts the exact predicate subset shared by StarRocks and the native
 * fluss-rust UnionRead kernel.
 *
 * <p>Unsupported expressions are intentionally omitted. StarRocks retains
 * the original scan conjuncts as residual filters, so partial conversion is
 * only allowed for AND and is never allowed for OR.
 */
public final class FlussNativePredicateConverter {
    private final FlussPredicateConverter flussPredicateConverter;

    public FlussNativePredicateConverter(RowType rowType, ZoneId sessionZoneId) {
        this.flussPredicateConverter = new FlussPredicateConverter(rowType, sessionZoneId);
    }

    public TFlussPredicate convert(ScalarOperator operator) {
        return toThrift(flussPredicateConverter.convert(operator));
    }

    private TFlussPredicate toThrift(Predicate predicate) {
        if (predicate instanceof CompoundPredicate) {
            return compoundToThrift((CompoundPredicate) predicate);
        }
        if (predicate instanceof LeafPredicate) {
            return leafToThrift((LeafPredicate) predicate);
        }
        return null;
    }

    private TFlussPredicate compoundToThrift(CompoundPredicate predicate) {
        boolean isAnd = predicate.function() instanceof And;
        if (!isAnd && !(predicate.function() instanceof Or)) {
            return null;
        }

        List<TFlussPredicate> children = new ArrayList<>(predicate.children().size());
        for (Predicate child : predicate.children()) {
            TFlussPredicate thriftChild = toThrift(child);
            if (thriftChild == null) {
                if (!isAnd) {
                    return null;
                }
                continue;
            }
            children.add(thriftChild);
        }
        if (children.isEmpty()) {
            return null;
        }
        if (children.size() == 1) {
            return children.get(0);
        }
        return new TFlussPredicate()
                .setPredicate_type(isAnd ? TFlussPredicateType.AND : TFlussPredicateType.OR)
                .setChildren(children);
    }

    private TFlussPredicate leafToThrift(LeafPredicate predicate) {
        TFlussPredicateType predicateType = predicateType(predicate.function());
        if (predicateType == null || !isSupportedType(predicate.type())) {
            return null;
        }

        TFlussPredicate result = new TFlussPredicate()
                .setPredicate_type(predicateType)
                .setColumn_name(predicate.fieldName());
        if (predicateType == TFlussPredicateType.IS_NULL ||
                predicateType == TFlussPredicateType.IS_NOT_NULL) {
            return result;
        }
        if (predicate.literals() == null) {
            return null;
        }
        if (predicateType == TFlussPredicateType.IN ||
                predicateType == TFlussPredicateType.NOT_IN) {
            List<TFlussLiteral> literals = new ArrayList<>(predicate.literals().size());
            for (Object literal : predicate.literals()) {
                TFlussLiteral thriftLiteral = literalToThrift(literal, predicate.type());
                if (thriftLiteral == null) {
                    return null;
                }
                literals.add(thriftLiteral);
            }
            return result.setLiterals(literals);
        }
        if (predicate.literals().size() != 1) {
            return null;
        }
        TFlussLiteral literal = literalToThrift(predicate.literals().get(0), predicate.type());
        return literal == null ? null : result.setLiteral(literal);
    }

    private TFlussPredicateType predicateType(LeafFunction function) {
        if (function instanceof Equal) {
            return TFlussPredicateType.EQUAL;
        }
        if (function instanceof NotEqual) {
            return TFlussPredicateType.NOT_EQUAL;
        }
        if (function instanceof LessThan) {
            return TFlussPredicateType.LESS_THAN;
        }
        if (function instanceof LessOrEqual) {
            return TFlussPredicateType.LESS_OR_EQUAL;
        }
        if (function instanceof GreaterThan) {
            return TFlussPredicateType.GREATER_THAN;
        }
        if (function instanceof GreaterOrEqual) {
            return TFlussPredicateType.GREATER_OR_EQUAL;
        }
        if (function instanceof IsNull) {
            return TFlussPredicateType.IS_NULL;
        }
        if (function instanceof IsNotNull) {
            return TFlussPredicateType.IS_NOT_NULL;
        }
        if (function instanceof In) {
            return TFlussPredicateType.IN;
        }
        if (function instanceof NotIn) {
            return TFlussPredicateType.NOT_IN;
        }
        return null;
    }

    private boolean isSupportedType(DataType dataType) {
        return dataType instanceof BooleanType ||
                dataType instanceof TinyIntType ||
                dataType instanceof SmallIntType ||
                dataType instanceof IntType ||
                dataType instanceof BigIntType ||
                dataType instanceof FloatType ||
                dataType instanceof DoubleType ||
                dataType instanceof DecimalType ||
                dataType instanceof StringType ||
                dataType instanceof CharType ||
                dataType instanceof BinaryType ||
                dataType instanceof DateType ||
                dataType instanceof TimestampType ||
                dataType instanceof LocalZonedTimestampType;
    }

    private TFlussLiteral literalToThrift(Object literal, DataType dataType) {
        if (literal == null) {
            return null;
        }
        if (literal instanceof Boolean) {
            return new TFlussLiteral()
                    .setLiteral_type(TFlussLiteralType.BOOLEAN)
                    .setBool_value((Boolean) literal);
        }
        if (literal instanceof Integer) {
            if (dataType instanceof DateType) {
                return new TFlussLiteral()
                        .setLiteral_type(TFlussLiteralType.DATE)
                        .setDate_value((Integer) literal);
            }
            return new TFlussLiteral()
                    .setLiteral_type(TFlussLiteralType.INTEGER)
                    .setInteger_value(((Integer) literal).longValue());
        }
        if (literal instanceof Byte) {
            return new TFlussLiteral()
                    .setLiteral_type(TFlussLiteralType.INTEGER)
                    .setInteger_value(((Byte) literal).longValue());
        }
        if (literal instanceof Short) {
            return new TFlussLiteral()
                    .setLiteral_type(TFlussLiteralType.INTEGER)
                    .setInteger_value(((Short) literal).longValue());
        }
        if (literal instanceof Long) {
            return new TFlussLiteral()
                    .setLiteral_type(TFlussLiteralType.INTEGER)
                    .setInteger_value((Long) literal);
        }
        if (literal instanceof Double) {
            return new TFlussLiteral()
                    .setLiteral_type(TFlussLiteralType.FLOATING)
                    .setFloating_value((Double) literal);
        }
        if (literal instanceof Float) {
            return new TFlussLiteral()
                    .setLiteral_type(TFlussLiteralType.FLOATING)
                    .setFloating_value(((Float) literal).doubleValue());
        }
        if (literal instanceof Decimal) {
            return new TFlussLiteral()
                    .setLiteral_type(TFlussLiteralType.DECIMAL)
                    .setDecimal_value(((Decimal) literal).toBigDecimal().toPlainString());
        }
        if (literal instanceof BinaryString) {
            return new TFlussLiteral()
                    .setLiteral_type(TFlussLiteralType.STRING)
                    .setString_value(literal.toString());
        }
        if (literal instanceof byte[]) {
            return new TFlussLiteral()
                    .setLiteral_type(TFlussLiteralType.BINARY)
                    .setBinary_value((byte[]) literal);
        }
        if (literal instanceof TimestampNtz) {
            return new TFlussLiteral()
                    .setLiteral_type(TFlussLiteralType.TIMESTAMP_NTZ)
                    .setTimestamp_micros(((TimestampNtz) literal).toEpochMicros());
        }
        if (literal instanceof TimestampLtz) {
            return new TFlussLiteral()
                    .setLiteral_type(TFlussLiteralType.TIMESTAMP_LTZ)
                    .setTimestamp_micros(((TimestampLtz) literal).toEpochMicros());
        }
        return null;
    }
}
