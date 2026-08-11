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

#include "connector/hive/scanner/fluss_native_utils.h"

#include <gtest/gtest.h>

namespace starrocks {
namespace {

fluss::TableInfo testing_table_info() {
    fluss::TableInfo table_info;
    table_info.schema = fluss::Schema::NewBuilder()
                                .AddColumn("tiny_id", fluss::DataType::TinyInt())
                                .AddColumn("id", fluss::DataType::Int())
                                .AddColumn("name", fluss::DataType::String())
                                .AddColumn("score", fluss::DataType::Float())
                                .AddColumn("amount", fluss::DataType::Decimal(10, 2))
                                .AddColumn("event_time", fluss::DataType::Timestamp())
                                .Build();
    return table_info;
}

TFlussLiteral floating_literal(double value) {
    TFlussLiteral literal;
    literal.__set_literal_type(TFlussLiteralType::FLOATING);
    literal.__set_floating_value(value);
    return literal;
}

TFlussLiteral decimal_literal(std::string value) {
    TFlussLiteral literal;
    literal.__set_literal_type(TFlussLiteralType::DECIMAL);
    literal.__set_decimal_value(std::move(value));
    return literal;
}

TFlussLiteral integer_literal(int64_t value) {
    TFlussLiteral literal;
    literal.__set_literal_type(TFlussLiteralType::INTEGER);
    literal.__set_integer_value(value);
    return literal;
}

TEST(FlussNativeUtilsTest, ConvertsTypedPredicate) {
    TFlussPredicate predicate;
    predicate.__set_predicate_type(TFlussPredicateType::AND);

    TFlussPredicate tiny_id;
    tiny_id.__set_predicate_type(TFlussPredicateType::EQUAL);
    tiny_id.__set_column_name("tiny_id");
    tiny_id.__set_literal(integer_literal(7));

    TFlussPredicate name;
    name.__set_predicate_type(TFlussPredicateType::IS_NOT_NULL);
    name.__set_column_name("name");
    predicate.__set_children({tiny_id, name});

    fluss::LakePredicate converted;
    ASSERT_OK(convert_fluss_native_predicate(predicate, testing_table_info(), &converted));
    ASSERT_EQ(fluss::LakePredicateType::And, converted.type);
    ASSERT_EQ(2, converted.children.size());
    EXPECT_EQ(fluss::LakePredicateType::Equal, converted.children[0].type);
    EXPECT_EQ("tiny_id", converted.children[0].column_name);
    EXPECT_EQ(fluss::LakeLiteralType::Int32, converted.children[0].literal.type);
    EXPECT_EQ(7, converted.children[0].literal.integer_value);
    EXPECT_EQ(fluss::LakePredicateType::IsNotNull, converted.children[1].type);
    EXPECT_EQ("name", converted.children[1].column_name);
}

TEST(FlussNativeUtilsTest, ConvertsInFloatAndDecimalPredicates) {
    TFlussPredicate predicate;
    predicate.__set_predicate_type(TFlussPredicateType::AND);

    TFlussPredicate ids;
    ids.__set_predicate_type(TFlussPredicateType::IN);
    ids.__set_column_name("id");
    ids.__set_literals({integer_literal(1), integer_literal(2)});

    TFlussPredicate score;
    score.__set_predicate_type(TFlussPredicateType::GREATER_THAN);
    score.__set_column_name("score");
    score.__set_literal(floating_literal(1.5));

    TFlussPredicate amount;
    amount.__set_predicate_type(TFlussPredicateType::EQUAL);
    amount.__set_column_name("amount");
    amount.__set_literal(decimal_literal("12.34"));

    predicate.__set_children({ids, score, amount});

    fluss::LakePredicate converted;
    ASSERT_OK(convert_fluss_native_predicate(predicate, testing_table_info(), &converted));
    ASSERT_EQ(3, converted.children.size());
    ASSERT_EQ(2, converted.children[0].literals.size());
    EXPECT_EQ(fluss::LakeLiteralType::Int32, converted.children[0].literals[0].type);
    EXPECT_EQ(fluss::LakeLiteralType::Float32, converted.children[1].literal.type);
    EXPECT_FLOAT_EQ(1.5, converted.children[1].literal.floating_value);
    EXPECT_EQ(fluss::LakeLiteralType::Decimal, converted.children[2].literal.type);
    EXPECT_EQ("12.34", converted.children[2].literal.string_value);
}

TEST(FlussNativeUtilsTest, RejectsInvalidPredicate) {
    TFlussPredicate predicate;
    predicate.__set_predicate_type(TFlussPredicateType::EQUAL);
    predicate.__set_column_name("missing");
    predicate.__set_literal(integer_literal(1));

    fluss::LakePredicate converted;
    Status status = convert_fluss_native_predicate(predicate, testing_table_info(), &converted);
    ASSERT_TRUE(status.is_invalid_argument());
    EXPECT_NE(std::string::npos, status.message().find("unknown column"));
}

TEST(FlussNativeUtilsTest, MapsTypedUnionReadErrors) {
    fluss::Result data_unavailable;
    data_unavailable.error_code = fluss::ErrorCode::LAKE_DATA_UNAVAILABLE;
    data_unavailable.error_message = "snapshot expired";
    Status unavailable_status = fluss_result_to_status(data_unavailable, "Read split");
    ASSERT_EQ(TStatusCode::REMOTE_FILE_NOT_FOUND, unavailable_status.code());
    EXPECT_EQ(0, unavailable_status.message().find("FLUSS_DATA_UNAVAILABLE:"));

    fluss::Result incompatible_split;
    incompatible_split.error_code = fluss::ErrorCode::LAKE_INCOMPATIBLE_SPLIT_VERSION;
    incompatible_split.error_message = "reader is too old";
    EXPECT_TRUE(fluss_result_to_status(incompatible_split, "Open split").is_invalid_argument());

    fluss::Result connection_error;
    connection_error.error_code = fluss::ErrorCode::LAKE_CONNECTION_ERROR;
    connection_error.error_message = "coordinator unavailable";
    EXPECT_EQ(TStatusCode::NETWORK_ERROR, fluss_result_to_status(connection_error, "Plan scan").code());
}

TEST(FlussNativeUtilsTest, BuildsDocumentedClientConfiguration) {
    std::map<std::string, std::string> options = {
            {"bootstrap.servers", "fluss-1:9123,fluss-2:9123"},
            {"client.connect-timeout", "3 s"},
            {"client.security.protocol", "SASL"},
            {"client.security.sasl.mechanism", "PLAIN"},
            {"client.security.sasl.username", "native-user"},
            {"client.security.sasl.password", "native-password"},
            {"client.scanner.remote-log.prefetch-num", "8"},
            {"client.remote-file.download-thread-num", "5"},
            {"client.scanner.remote-log.read-concurrency", "6"},
            {"client.scanner.log.max-poll-records", "700"},
            {"client.scanner.log.fetch.max-bytes", "32mb"},
            {"client.scanner.log.fetch.min-bytes", "4 kb"},
            {"client.scanner.log.fetch.wait-max-time", "750ms"},
            {"client.scanner.log.fetch.max-bytes-for-bucket", "2mb"},
    };

    fluss::Configuration configuration;
    ASSERT_OK(build_fluss_configuration(options, &configuration));
    EXPECT_EQ("fluss-1:9123,fluss-2:9123", configuration.bootstrap_servers);
    EXPECT_EQ(3000, configuration.connect_timeout_ms);
    EXPECT_EQ("SASL", configuration.security_protocol);
    EXPECT_EQ("PLAIN", configuration.security_sasl_mechanism);
    EXPECT_EQ("native-user", configuration.security_sasl_username);
    EXPECT_EQ("native-password", configuration.security_sasl_password);
    EXPECT_EQ(8, configuration.scanner_remote_log_prefetch_num);
    EXPECT_EQ(5, configuration.remote_file_download_thread_num);
    EXPECT_EQ(6, configuration.scanner_remote_log_read_concurrency);
    EXPECT_EQ(700, configuration.scanner_log_max_poll_records);
    EXPECT_EQ(32 * 1024 * 1024, configuration.scanner_log_fetch_max_bytes);
    EXPECT_EQ(4 * 1024, configuration.scanner_log_fetch_min_bytes);
    EXPECT_EQ(750, configuration.scanner_log_fetch_wait_max_time_ms);
    EXPECT_EQ(2 * 1024 * 1024, configuration.scanner_log_fetch_max_bytes_for_bucket);
}

TEST(FlussNativeUtilsTest, SupportsLegacyNativeSecurityOptionAliases) {
    std::map<std::string, std::string> options = {
            {"bootstrap.servers", "localhost:9123"},       {"security.protocol", "sasl"},
            {"security.sasl.mechanism", "plain"},          {"security.sasl.username", "legacy-user"},
            {"security.sasl.password", "legacy-password"},
    };

    fluss::Configuration configuration;
    ASSERT_OK(build_fluss_configuration(options, &configuration));
    EXPECT_EQ("sasl", configuration.security_protocol);
    EXPECT_EQ("legacy-user", configuration.security_sasl_username);
    EXPECT_EQ("legacy-password", configuration.security_sasl_password);
}

TEST(FlussNativeUtilsTest, RejectsInvalidClientConfiguration) {
    std::map<std::string, std::string> invalid_memory = {
            {"bootstrap.servers", "localhost:9123"},
            {"client.scanner.log.fetch.max-bytes", "1024"},
    };
    fluss::Configuration configuration;
    Status status = build_fluss_configuration(invalid_memory, &configuration);
    ASSERT_TRUE(status.is_invalid_argument());
    EXPECT_NE(std::string::npos, status.message().find("unsupported unit"));

    std::map<std::string, std::string> invalid_prefetch = {
            {"bootstrap.servers", "localhost:9123"},
            {"client.scanner.remote-log.prefetch-num", "0"},
    };
    status = build_fluss_configuration(invalid_prefetch, &configuration);
    ASSERT_TRUE(status.is_invalid_argument());
    EXPECT_NE(std::string::npos, status.message().find("must be > 0"));

    std::map<std::string, std::string> invalid_sasl = {
            {"bootstrap.servers", "localhost:9123"},
            {"client.security.protocol", "SASL"},
            {"client.security.sasl.username", "user"},
    };
    status = build_fluss_configuration(invalid_sasl, &configuration);
    ASSERT_TRUE(status.is_invalid_argument());
    EXPECT_NE(std::string::npos, status.message().find("password is required"));
}

TEST(FlussNativeUtilsTest, SeparatesCredentialsFromOpaqueSplitOptions) {
    std::map<std::string, std::string> options = {
            {"bootstrap.servers", "localhost:9123"},
            {"table.datalake.paimon.warehouse", "s3://bucket/warehouse"},
            {"table.datalake.paimon.s3.access-key-id", "access"},
            {"table.datalake.paimon.s3.secret-key", "secret"},
    };
    std::unordered_map<std::string, std::string> lake_properties;
    fluss::LakeReadOptions read_options;
    collect_fluss_lake_options(options, &lake_properties, &read_options);

    EXPECT_EQ(3, lake_properties.size());
    EXPECT_EQ(2, read_options.credentials.size());
    EXPECT_EQ("access", read_options.credentials.at("table.datalake.paimon.s3.access-key-id"));
    EXPECT_EQ("secret", read_options.credentials.at("table.datalake.paimon.s3.secret-key"));
}

} // namespace
} // namespace starrocks
