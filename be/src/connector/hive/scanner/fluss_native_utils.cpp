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

#include <algorithm>
#include <cctype>
#include <charconv>
#include <initializer_list>
#include <limits>
#include <string_view>

namespace starrocks {
namespace {

const std::string* find_option(const std::map<std::string, std::string>& options,
                               std::initializer_list<std::string_view> keys) {
    for (std::string_view key : keys) {
        auto iterator = options.find(std::string(key));
        if (iterator != options.end()) {
            return &iterator->second;
        }
    }
    return nullptr;
}

std::string_view trim(std::string_view value) {
    while (!value.empty() && std::isspace(static_cast<unsigned char>(value.front()))) {
        value.remove_prefix(1);
    }
    while (!value.empty() && std::isspace(static_cast<unsigned char>(value.back()))) {
        value.remove_suffix(1);
    }
    return value;
}

std::string lowercase(std::string_view value) {
    std::string result(value);
    std::transform(result.begin(), result.end(), result.begin(),
                   [](unsigned char character) { return static_cast<char>(std::tolower(character)); });
    return result;
}

Status parse_unsigned_integer(std::string_view value, std::string_view key, uint64_t* result) {
    value = trim(value);
    if (value.empty()) {
        return Status::InvalidArgument("Fluss runtime option " + std::string(key) + " must not be empty");
    }

    uint64_t parsed = 0;
    const std::from_chars_result parse_result = std::from_chars(value.data(), value.data() + value.size(), parsed);
    if (parse_result.ec != std::errc() || parse_result.ptr != value.data() + value.size()) {
        return Status::InvalidArgument("Fluss runtime option " + std::string(key) + " must be a non-negative integer");
    }
    *result = parsed;
    return Status::OK();
}

Status parse_size_t_option(const std::map<std::string, std::string>& options,
                           std::initializer_list<std::string_view> keys, std::string_view canonical_key,
                           bool require_positive, size_t* result) {
    const std::string* value = find_option(options, keys);
    if (value == nullptr) {
        return Status::OK();
    }

    uint64_t parsed = 0;
    RETURN_IF_ERROR(parse_unsigned_integer(*value, canonical_key, &parsed));
    if (parsed > std::numeric_limits<size_t>::max()) {
        return Status::InvalidArgument("Fluss runtime option " + std::string(canonical_key) +
                                       " exceeds the native size_t range");
    }
    if (require_positive && parsed == 0) {
        return Status::InvalidArgument("Fluss runtime option " + std::string(canonical_key) + " must be > 0");
    }
    *result = static_cast<size_t>(parsed);
    return Status::OK();
}

Status parse_scaled_value(std::string_view value, std::string_view key,
                          const std::map<std::string, uint64_t>& multipliers, uint64_t* result) {
    value = trim(value);
    size_t number_end = 0;
    while (number_end < value.size() && value[number_end] >= '0' && value[number_end] <= '9') {
        ++number_end;
    }
    if (number_end == 0) {
        return Status::InvalidArgument("Fluss runtime option " + std::string(key) +
                                       " must start with a non-negative integer");
    }

    uint64_t parsed = 0;
    RETURN_IF_ERROR(parse_unsigned_integer(value.substr(0, number_end), key, &parsed));
    const std::string unit = lowercase(trim(value.substr(number_end)));
    auto multiplier = multipliers.find(unit);
    if (multiplier == multipliers.end()) {
        return Status::InvalidArgument("Fluss runtime option " + std::string(key) + " has unsupported unit '" + unit +
                                       "'");
    }
    if (parsed > std::numeric_limits<uint64_t>::max() / multiplier->second) {
        return Status::InvalidArgument("Fluss runtime option " + std::string(key) + " overflows uint64");
    }
    *result = parsed * multiplier->second;
    return Status::OK();
}

Status parse_memory_size(std::string_view value, std::string_view key, int32_t* result) {
    static const std::map<std::string, uint64_t> MEMORY_MULTIPLIERS = {
            {"b", 1},
            {"bytes", 1},
            {"k", 1024},
            {"kb", 1024},
            {"kibibytes", 1024},
            {"m", 1024 * 1024},
            {"mb", 1024 * 1024},
            {"mebibytes", 1024 * 1024},
            {"g", 1024ULL * 1024 * 1024},
            {"gb", 1024ULL * 1024 * 1024},
            {"gibibytes", 1024ULL * 1024 * 1024},
            {"t", 1024ULL * 1024 * 1024 * 1024},
            {"tb", 1024ULL * 1024 * 1024 * 1024},
            {"tebibytes", 1024ULL * 1024 * 1024 * 1024},
    };

    uint64_t bytes = 0;
    RETURN_IF_ERROR(parse_scaled_value(value, key, MEMORY_MULTIPLIERS, &bytes));
    if (bytes == 0 || bytes > std::numeric_limits<int32_t>::max()) {
        return Status::InvalidArgument("Fluss runtime option " + std::string(key) +
                                       " must be within the positive int32 byte range");
    }
    *result = static_cast<int32_t>(bytes);
    return Status::OK();
}

Status parse_memory_option(const std::map<std::string, std::string>& options, std::string_view key, int32_t* result) {
    const std::string* value = find_option(options, {key});
    return value == nullptr ? Status::OK() : parse_memory_size(*value, key, result);
}

Status parse_duration_ms(std::string_view value, std::string_view key, uint64_t* result) {
    static const std::map<std::string, uint64_t> MILLISECOND_MULTIPLIERS = {
            {"d", 24ULL * 60 * 60 * 1000},
            {"day", 24ULL * 60 * 60 * 1000},
            {"days", 24ULL * 60 * 60 * 1000},
            {"h", 60ULL * 60 * 1000},
            {"hour", 60ULL * 60 * 1000},
            {"hours", 60ULL * 60 * 1000},
            {"m", 60ULL * 1000},
            {"min", 60ULL * 1000},
            {"minute", 60ULL * 1000},
            {"minutes", 60ULL * 1000},
            {"s", 1000},
            {"sec", 1000},
            {"secs", 1000},
            {"second", 1000},
            {"seconds", 1000},
            {"ms", 1},
            {"milli", 1},
            {"millis", 1},
            {"millisecond", 1},
            {"milliseconds", 1},
    };
    static const std::map<std::string, uint64_t> SUB_MILLISECOND_DIVISORS = {
            {"µs", 1000},
            {"micro", 1000},
            {"micros", 1000},
            {"microsecond", 1000},
            {"microseconds", 1000},
            {"ns", 1000 * 1000},
            {"nano", 1000 * 1000},
            {"nanos", 1000 * 1000},
            {"nanosecond", 1000 * 1000},
            {"nanoseconds", 1000 * 1000},
    };

    value = trim(value);
    size_t number_end = 0;
    while (number_end < value.size() && value[number_end] >= '0' && value[number_end] <= '9') {
        ++number_end;
    }
    if (number_end == 0) {
        return Status::InvalidArgument("Fluss runtime option " + std::string(key) +
                                       " must start with a non-negative integer");
    }

    uint64_t parsed = 0;
    RETURN_IF_ERROR(parse_unsigned_integer(value.substr(0, number_end), key, &parsed));
    const std::string unit = lowercase(trim(value.substr(number_end)));
    auto multiplier = MILLISECOND_MULTIPLIERS.find(unit);
    if (multiplier != MILLISECOND_MULTIPLIERS.end()) {
        if (parsed > std::numeric_limits<uint64_t>::max() / multiplier->second) {
            return Status::InvalidArgument("Fluss runtime option " + std::string(key) + " overflows milliseconds");
        }
        *result = parsed * multiplier->second;
        return Status::OK();
    }
    auto divisor = SUB_MILLISECOND_DIVISORS.find(unit);
    if (divisor != SUB_MILLISECOND_DIVISORS.end()) {
        *result = parsed / divisor->second;
        return Status::OK();
    }
    return Status::InvalidArgument("Fluss runtime option " + std::string(key) + " has unsupported unit '" + unit + "'");
}

Status parse_duration_option(const std::map<std::string, std::string>& options, std::string_view key,
                             uint64_t* result) {
    const std::string* value = find_option(options, {key});
    return value == nullptr ? Status::OK() : parse_duration_ms(*value, key, result);
}

bool equals_ignore_case(std::string_view left, std::string_view right) {
    return lowercase(left) == lowercase(right);
}

bool is_sensitive_option(std::string key) {
    std::transform(key.begin(), key.end(), key.begin(),
                   [](unsigned char value) { return static_cast<char>(std::tolower(value)); });
    return key.find("secret") != std::string::npos || key.find("password") != std::string::npos ||
           key.find("passwd") != std::string::npos || key.find("access-key") != std::string::npos ||
           key.find("access_key") != std::string::npos || key.find("private-key") != std::string::npos ||
           key.find("private_key") != std::string::npos || key.find("token") != std::string::npos ||
           key.find("credential") != std::string::npos;
}

const fluss::DataType* find_column_type(const fluss::TableInfo& table_info, const std::string& column_name) {
    auto iterator = std::find_if(table_info.schema.columns.begin(), table_info.schema.columns.end(),
                                 [&column_name](const fluss::Column& column) { return column.name == column_name; });
    return iterator == table_info.schema.columns.end() ? nullptr : &iterator->data_type;
}

Status convert_literal(const TFlussLiteral& literal, const fluss::DataType& data_type, fluss::LakeLiteral* result) {
    if (!literal.__isset.literal_type) {
        return Status::InvalidArgument("Native Fluss predicate literal has no type");
    }
    switch (literal.literal_type) {
    case TFlussLiteralType::BOOLEAN:
        if (!literal.__isset.bool_value || data_type.id() != fluss::TypeId::Boolean) {
            return Status::InvalidArgument("Native Fluss BOOLEAN literal is incompatible with its column");
        }
        *result = fluss::LakeLiteral::Boolean(literal.bool_value);
        return Status::OK();
    case TFlussLiteralType::INTEGER:
        if (!literal.__isset.integer_value) {
            return Status::InvalidArgument("Native Fluss INTEGER literal has no value");
        }
        if (data_type.id() == fluss::TypeId::TinyInt || data_type.id() == fluss::TypeId::SmallInt ||
            data_type.id() == fluss::TypeId::Int) {
            if (literal.integer_value < std::numeric_limits<int32_t>::min() ||
                literal.integer_value > std::numeric_limits<int32_t>::max()) {
                return Status::InvalidArgument("Native Fluss INTEGER literal exceeds int32 range");
            }
            *result = fluss::LakeLiteral::Int32(static_cast<int32_t>(literal.integer_value));
            return Status::OK();
        }
        if (data_type.id() == fluss::TypeId::BigInt) {
            *result = fluss::LakeLiteral::Int64(literal.integer_value);
            return Status::OK();
        }
        return Status::InvalidArgument("Native Fluss INTEGER literal is incompatible with its column");
    case TFlussLiteralType::FLOATING:
        if (!literal.__isset.floating_value) {
            return Status::InvalidArgument("Native Fluss FLOATING literal has no value");
        }
        if (data_type.id() == fluss::TypeId::Float) {
            *result = fluss::LakeLiteral::Float32(static_cast<float>(literal.floating_value));
            return Status::OK();
        }
        if (data_type.id() != fluss::TypeId::Double) {
            return Status::InvalidArgument("Native Fluss FLOATING literal is incompatible with its column");
        }
        *result = fluss::LakeLiteral::Float64(literal.floating_value);
        return Status::OK();
    case TFlussLiteralType::STRING:
        if (!literal.__isset.string_value ||
            (data_type.id() != fluss::TypeId::String && data_type.id() != fluss::TypeId::Char)) {
            return Status::InvalidArgument("Native Fluss STRING literal is incompatible with its column");
        }
        *result = fluss::LakeLiteral::String(literal.string_value);
        return Status::OK();
    case TFlussLiteralType::BINARY:
        if (!literal.__isset.binary_value ||
            (data_type.id() != fluss::TypeId::Binary && data_type.id() != fluss::TypeId::Bytes)) {
            return Status::InvalidArgument("Native Fluss BINARY literal is incompatible with its column");
        }
        *result = fluss::LakeLiteral::Binary(
                std::vector<uint8_t>(literal.binary_value.begin(), literal.binary_value.end()));
        return Status::OK();
    case TFlussLiteralType::DATE:
        if (!literal.__isset.date_value || data_type.id() != fluss::TypeId::Date) {
            return Status::InvalidArgument("Native Fluss DATE literal is incompatible with its column");
        }
        *result = fluss::LakeLiteral::Date(literal.date_value);
        return Status::OK();
    case TFlussLiteralType::TIMESTAMP_NTZ:
        if (!literal.__isset.timestamp_micros || data_type.id() != fluss::TypeId::Timestamp) {
            return Status::InvalidArgument("Native Fluss TIMESTAMP_NTZ literal is incompatible with its column");
        }
        *result = fluss::LakeLiteral::Timestamp(literal.timestamp_micros);
        return Status::OK();
    case TFlussLiteralType::TIMESTAMP_LTZ:
        if (!literal.__isset.timestamp_micros || data_type.id() != fluss::TypeId::TimestampLtz) {
            return Status::InvalidArgument("Native Fluss TIMESTAMP_LTZ literal is incompatible with its column");
        }
        *result = fluss::LakeLiteral::Timestamp(literal.timestamp_micros);
        return Status::OK();
    case TFlussLiteralType::DECIMAL:
        if (!literal.__isset.decimal_value || data_type.id() != fluss::TypeId::Decimal) {
            return Status::InvalidArgument("Native Fluss DECIMAL literal is incompatible with its column");
        }
        *result = fluss::LakeLiteral::Decimal(literal.decimal_value);
        return Status::OK();
    }
    return Status::InvalidArgument("Unknown native Fluss predicate literal type");
}

Status convert_predicate(const TFlussPredicate& predicate, const fluss::TableInfo& table_info, size_t depth,
                         size_t* node_count, fluss::LakePredicate* result) {
    if (depth > 64) {
        return Status::InvalidArgument("Native Fluss predicate nesting exceeds 64 levels");
    }
    if (++(*node_count) > 10000) {
        return Status::InvalidArgument("Native Fluss predicate node count exceeds 10000");
    }
    if (!predicate.__isset.predicate_type) {
        return Status::InvalidArgument("Native Fluss predicate has no type");
    }

    result->type = static_cast<fluss::LakePredicateType>(predicate.predicate_type);
    switch (predicate.predicate_type) {
    case TFlussPredicateType::ALWAYS_TRUE:
    case TFlussPredicateType::ALWAYS_FALSE:
        return Status::OK();
    case TFlussPredicateType::EQUAL:
    case TFlussPredicateType::NOT_EQUAL:
    case TFlussPredicateType::LESS_THAN:
    case TFlussPredicateType::LESS_OR_EQUAL:
    case TFlussPredicateType::GREATER_THAN:
    case TFlussPredicateType::GREATER_OR_EQUAL: {
        if (!predicate.__isset.column_name || predicate.column_name.empty() || !predicate.__isset.literal) {
            return Status::InvalidArgument("Native Fluss comparison predicate is incomplete");
        }
        const fluss::DataType* data_type = find_column_type(table_info, predicate.column_name);
        if (data_type == nullptr) {
            return Status::InvalidArgument("Native Fluss predicate references unknown column " + predicate.column_name);
        }
        result->column_name = predicate.column_name;
        return convert_literal(predicate.literal, *data_type, &result->literal);
    }
    case TFlussPredicateType::IS_NULL:
    case TFlussPredicateType::IS_NOT_NULL:
        if (!predicate.__isset.column_name || find_column_type(table_info, predicate.column_name) == nullptr) {
            return Status::InvalidArgument("Native Fluss null predicate references an unknown column");
        }
        result->column_name = predicate.column_name;
        return Status::OK();
    case TFlussPredicateType::IN:
    case TFlussPredicateType::NOT_IN: {
        if (!predicate.__isset.column_name || predicate.column_name.empty() || !predicate.__isset.literals) {
            return Status::InvalidArgument("Native Fluss IN predicate is incomplete");
        }
        const fluss::DataType* data_type = find_column_type(table_info, predicate.column_name);
        if (data_type == nullptr) {
            return Status::InvalidArgument("Native Fluss predicate references unknown column " + predicate.column_name);
        }
        result->column_name = predicate.column_name;
        result->literals.reserve(predicate.literals.size());
        for (const TFlussLiteral& literal : predicate.literals) {
            fluss::LakeLiteral converted;
            RETURN_IF_ERROR(convert_literal(literal, *data_type, &converted));
            result->literals.emplace_back(std::move(converted));
        }
        return Status::OK();
    }
    case TFlussPredicateType::AND:
    case TFlussPredicateType::OR:
        if (!predicate.__isset.children || predicate.children.empty()) {
            return Status::InvalidArgument("Native Fluss compound predicate has no children");
        }
        result->children.reserve(predicate.children.size());
        for (const TFlussPredicate& child : predicate.children) {
            fluss::LakePredicate converted;
            RETURN_IF_ERROR(convert_predicate(child, table_info, depth + 1, node_count, &converted));
            result->children.emplace_back(std::move(converted));
        }
        return Status::OK();
    case TFlussPredicateType::NOT:
        if (!predicate.__isset.children || predicate.children.size() != 1) {
            return Status::InvalidArgument("Native Fluss NOT predicate must have exactly one child");
        }
        result->children.emplace_back();
        return convert_predicate(predicate.children.front(), table_info, depth + 1, node_count,
                                 &result->children.front());
    }
    return Status::InvalidArgument("Unknown native Fluss predicate type");
}

} // namespace

Status fluss_result_to_status(const fluss::Result& result, std::string_view operation) {
    if (result.Ok()) {
        return Status::OK();
    }
    std::string message = std::string(operation) + " failed with Fluss error " + std::to_string(result.error_code) +
                          ": " + result.error_message;
    switch (result.error_code) {
    case fluss::ErrorCode::LAKE_INVALID_REQUEST:
    case fluss::ErrorCode::LAKE_INVALID_SPLIT:
    case fluss::ErrorCode::LAKE_UNSUPPORTED_SPLIT_VERSION:
    case fluss::ErrorCode::LAKE_SCHEMA_INCOMPATIBLE:
    case fluss::ErrorCode::LAKE_INCOMPATIBLE_SPLIT_VERSION:
        return Status::InvalidArgument(message);
    case fluss::ErrorCode::LAKE_NOT_READABLE:
    case fluss::ErrorCode::LAKE_UNSUPPORTED_MERGE_ENGINE:
        return Status::NotSupported(message);
    case fluss::ErrorCode::LAKE_DATA_UNAVAILABLE:
        // StarRocks already rebuilds external-table plans for this typed status.
        // The FE retry path must discard the failed attempt and invoke UnionRead
        // planning again rather than retrying the same encoded split.
        return Status::RemoteFileNotFound("FLUSS_DATA_UNAVAILABLE: " + message);
    case fluss::ErrorCode::LAKE_CONNECTION_ERROR:
        return Status(TStatusCode::NETWORK_ERROR, message);
    default:
        return Status::InternalError(message);
    }
}

Status build_fluss_configuration(const std::map<std::string, std::string>& options, fluss::Configuration* config) {
    const std::string* bootstrap_servers = find_option(options, {"bootstrap.servers"});
    config->bootstrap_servers = bootstrap_servers == nullptr ? "" : *bootstrap_servers;
    if (config->bootstrap_servers.empty()) {
        return Status::InvalidArgument("Fluss runtime option bootstrap.servers is required");
    }

    if (const std::string* value = find_option(options, {"client.security.protocol", "security.protocol"})) {
        config->security_protocol = *value;
    }
    if (const std::string* value =
                find_option(options, {"client.security.sasl.mechanism", "security.sasl.mechanism"})) {
        config->security_sasl_mechanism = *value;
    }
    if (const std::string* value = find_option(options, {"client.security.sasl.username", "security.sasl.username"})) {
        config->security_sasl_username = *value;
    }
    if (const std::string* value = find_option(options, {"client.security.sasl.password", "security.sasl.password"})) {
        config->security_sasl_password = *value;
    }

    RETURN_IF_ERROR(parse_duration_option(options, "client.connect-timeout", &config->connect_timeout_ms));
    RETURN_IF_ERROR(parse_size_t_option(options, {"client.scanner.remote-log.prefetch-num"},
                                        "client.scanner.remote-log.prefetch-num", true,
                                        &config->scanner_remote_log_prefetch_num));
    RETURN_IF_ERROR(parse_size_t_option(options, {"client.remote-file.download-thread-num"},
                                        "client.remote-file.download-thread-num", true,
                                        &config->remote_file_download_thread_num));
    RETURN_IF_ERROR(parse_size_t_option(options, {"client.scanner.remote-log.read-concurrency"},
                                        "client.scanner.remote-log.read-concurrency", true,
                                        &config->scanner_remote_log_read_concurrency));
    RETURN_IF_ERROR(parse_size_t_option(options, {"client.scanner.log.max-poll-records"},
                                        "client.scanner.log.max-poll-records", false,
                                        &config->scanner_log_max_poll_records));
    RETURN_IF_ERROR(
            parse_memory_option(options, "client.scanner.log.fetch.max-bytes", &config->scanner_log_fetch_max_bytes));
    RETURN_IF_ERROR(
            parse_memory_option(options, "client.scanner.log.fetch.min-bytes", &config->scanner_log_fetch_min_bytes));
    RETURN_IF_ERROR(parse_memory_option(options, "client.scanner.log.fetch.max-bytes-for-bucket",
                                        &config->scanner_log_fetch_max_bytes_for_bucket));

    uint64_t fetch_wait_ms = config->scanner_log_fetch_wait_max_time_ms;
    RETURN_IF_ERROR(parse_duration_option(options, "client.scanner.log.fetch.wait-max-time", &fetch_wait_ms));
    if (fetch_wait_ms > std::numeric_limits<int32_t>::max()) {
        return Status::InvalidArgument(
                "Fluss runtime option client.scanner.log.fetch.wait-max-time exceeds the int32 millisecond range");
    }
    config->scanner_log_fetch_wait_max_time_ms = static_cast<int32_t>(fetch_wait_ms);

    if (config->scanner_log_fetch_max_bytes < config->scanner_log_fetch_min_bytes) {
        return Status::InvalidArgument(
                "Fluss runtime option client.scanner.log.fetch.max-bytes must be >= "
                "client.scanner.log.fetch.min-bytes");
    }
    if (config->scanner_log_fetch_max_bytes_for_bucket > config->scanner_log_fetch_max_bytes) {
        return Status::InvalidArgument(
                "Fluss runtime option client.scanner.log.fetch.max-bytes-for-bucket must be <= "
                "client.scanner.log.fetch.max-bytes");
    }
    if (equals_ignore_case(config->security_protocol, "sasl")) {
        if (!equals_ignore_case(config->security_sasl_mechanism, "plain")) {
            return Status::InvalidArgument("Fluss runtime option client.security.sasl.mechanism only supports PLAIN");
        }
        if (config->security_sasl_username.empty()) {
            return Status::InvalidArgument("Fluss runtime option client.security.sasl.username is required for SASL");
        }
        if (config->security_sasl_password.empty()) {
            return Status::InvalidArgument("Fluss runtime option client.security.sasl.password is required for SASL");
        }
    }
    return Status::OK();
}

void collect_fluss_lake_options(const std::map<std::string, std::string>& options,
                                std::unordered_map<std::string, std::string>* lake_properties,
                                fluss::LakeReadOptions* read_options) {
    for (const auto& [key, value] : options) {
        if (key.rfind("table.datalake.", 0) != 0) {
            continue;
        }
        lake_properties->emplace(key, value);
        if (is_sensitive_option(key)) {
            read_options->credentials.emplace(key, value);
        }
    }
}

Status convert_fluss_native_predicate(const TFlussPredicate& predicate, const fluss::TableInfo& table_info,
                                      fluss::LakePredicate* result) {
    size_t node_count = 0;
    return convert_predicate(predicate, table_info, 0, &node_count, result);
}

} // namespace starrocks
