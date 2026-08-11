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

#pragma once

#include <fluss.hpp>

#include <map>
#include <string>
#include <string_view>
#include <unordered_map>

#include "base/status.h"
#include "gen_cpp/PlanNodes_types.h"

namespace starrocks {

Status fluss_result_to_status(const fluss::Result& result, std::string_view operation);

Status build_fluss_configuration(const std::map<std::string, std::string>& options, fluss::Configuration* config);

void collect_fluss_lake_options(const std::map<std::string, std::string>& options,
                                std::unordered_map<std::string, std::string>* lake_properties,
                                fluss::LakeReadOptions* read_options);

Status convert_fluss_native_predicate(const TFlussPredicate& predicate, const fluss::TableInfo& table_info,
                                      fluss::LakePredicate* result);

} // namespace starrocks
