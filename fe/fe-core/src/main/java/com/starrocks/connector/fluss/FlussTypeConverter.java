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

import com.google.common.collect.Lists;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.type.ArrayType;
import com.starrocks.type.BooleanType;
import com.starrocks.type.CharType;
import com.starrocks.type.DateType;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.MapType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.StructField;
import com.starrocks.type.StructType;
import com.starrocks.type.Type;
import com.starrocks.type.VarbinaryType;
import com.starrocks.type.VarcharType;
import org.apache.fluss.types.DataField;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypeRoot;

import java.util.List;

public class FlussTypeConverter {
    private FlussTypeConverter() {
    }

    public static Type toStarRocksType(DataType dataType) {
        DataTypeRoot root = dataType.getTypeRoot();
        switch (root) {
            case BOOLEAN:
                return BooleanType.BOOLEAN;
            case TINYINT:
                return IntegerType.TINYINT;
            case SMALLINT:
                return IntegerType.SMALLINT;
            case INTEGER:
                return IntegerType.INT;
            case BIGINT:
                return IntegerType.BIGINT;
            case FLOAT:
                return FloatType.FLOAT;
            case DOUBLE:
                return FloatType.DOUBLE;
            case CHAR:
                return new CharType(((org.apache.fluss.types.CharType) dataType).getLength());
            case STRING:
                return VarcharType.VARCHAR;
            case BINARY:
            case BYTES:
                return VarbinaryType.VARBINARY;
            case DECIMAL:
                org.apache.fluss.types.DecimalType decimalType = (org.apache.fluss.types.DecimalType) dataType;
                PrimitiveType primitiveType = PrimitiveType.getDecimalPrimitiveType(decimalType.getPrecision());
                return new com.starrocks.type.DecimalType(
                        primitiveType, decimalType.getPrecision(), decimalType.getScale());
            case DATE:
                return DateType.DATE;
            case TIME_WITHOUT_TIME_ZONE:
                return DateType.TIME;
            case TIMESTAMP_WITHOUT_TIME_ZONE:
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return DateType.DATETIME;
            case ARRAY:
                return new ArrayType(toStarRocksType(((org.apache.fluss.types.ArrayType) dataType).getElementType()));
            case MAP:
                org.apache.fluss.types.MapType mapType = (org.apache.fluss.types.MapType) dataType;
                return new MapType(toStarRocksType(mapType.getKeyType()), toStarRocksType(mapType.getValueType()));
            case ROW:
                org.apache.fluss.types.RowType rowType = (org.apache.fluss.types.RowType) dataType;
                List<StructField> fields = Lists.newArrayListWithCapacity(rowType.getFieldCount());
                for (DataField field : rowType.getFields()) {
                    fields.add(new StructField(field.getName(), toStarRocksType(field.getType())));
                }
                return new StructType(fields, true);
            default:
                throw new StarRocksConnectorException("Unsupported Fluss type: %s", dataType.asSummaryString());
        }
    }
}
