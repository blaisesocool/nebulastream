/*
    Licensed under the Apache License, Version 2.0 (the "License");
    you may not use this file except in compliance with the License.
    You may obtain a copy of the License at

        https://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing, software
    distributed under the License is distributed on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    See the License for the specific language governing permissions and
    limitations under the License.
*/

#pragma once

#include <cstdint>
#include <utility>
#include <vector>

namespace NES::SPath
{
struct Edge
{
    uint32_t src;
    uint32_t dst;
    uint8_t label;
    uint64_t ts;
};

using Matches = std::vector<std::pair<uint32_t, uint32_t>>;

/// Takes ownership of one complete window. No graph state survives this call.
Matches recompute(std::vector<Edge> edges);
}
