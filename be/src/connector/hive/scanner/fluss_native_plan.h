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

#include "base/status.h"
#include "gen_cpp/PlanNodes_types.h"

namespace starrocks {

// Freezes one query-wide Fluss UnionRead boundary and returns opaque logical
// splits. The caller distributes each returned split as an independent
// StarRocks scan range.
Status plan_fluss_union_read(const TFlussNativePlanRequest& request, TFlussNativePlanResult* result);

} // namespace starrocks
