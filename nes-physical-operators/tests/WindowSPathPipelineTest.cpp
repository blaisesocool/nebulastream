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

#include "WindowSPathTestPipeline.hpp"

#include <algorithm>
#include <cstdint>
#include <string>
#include <tuple>
#include <vector>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>

namespace NES::SPath
{
using namespace TestPipeline;

namespace
{
using Row = std::tuple<uint64_t, uint64_t, uint32_t, uint32_t>;

struct Batch
{
    std::vector<Edge> edges;
    uint64_t watermark;
    std::vector<Row> expected;
};
}

// GoogleTest runs every TEST_P below twice: interpreted, then compiled.
class WindowSPathPipelineTest : public Testing::BaseUnitTest, public testing::WithParamInterface<bool>
{
public:
    static void SetUpTestSuite() { Logger::setupLogging("WindowSPathPipelineTest.log", LogLevel::LOG_WARNING); }

    void check(uint64_t size, uint64_t slide, const std::vector<Batch>& batches)
    {
        TestContext context;
        auto stage = createStage(size, slide, GetParam());
        stage.start(context);

        uint64_t sequence = 0;
        for (const auto& batch : batches)
        {
            SCOPED_TRACE("Watermark " + std::to_string(batch.watermark));
            auto input = context.allocateTupleBuffer();
            input.setSequenceNumber(SequenceNumber(++sequence));
            input.setChunkNumber(INITIAL<ChunkNumber>);
            input.setLastChunk(true);
            input.setOriginId(INITIAL<OriginId>);
            input.setWatermark(Timestamp(batch.watermark));
            Testing::TestTupleBuffer inputRows(inputSchema());
            auto rows = inputRows.open(input, context.buffers.get());
            for (const auto& edge : batch.edges)
            {
                rows.append(edge.src, edge.dst, edge.label, edge.ts);
            }
            stage.execute(input, context);

            std::vector<Row> actual;
            auto emitted = context.output.wlock();
            for (auto& buffer : *emitted)
            {
                Testing::TestTupleBuffer outputRows(outputSchema());
                auto output = outputRows.open(buffer);
                for (size_t row = 0; row < output.getNumberOfTuples(); ++row)
                {
                    actual.emplace_back(
                        output[row]["WINDOW_START"].as<uint64_t>(),
                        output[row]["WINDOW_END"].as<uint64_t>(),
                        output[row]["SRC"].as<uint32_t>(),
                        output[row]["DST"].as<uint32_t>());
                }
            }
            emitted->clear();
            auto expected = batch.expected;
            std::sort(actual.begin(), actual.end());
            std::sort(expected.begin(), expected.end());
            EXPECT_EQ(actual, expected);
        }
        stage.stop(context);
    }
};

TEST_P(WindowSPathPipelineTest, TumblingDoesNotBridgeBoundaries)
{
    check(
        10,
        10,
        {
            {{{1, 2, 'a', 1}}, 5, {}},
            {{{2, 3, 'c', 9}, {4, 5, 'a', 9}}, 10, {}},
            // Watermarks strictly past the end trigger the window. TS 10 belongs to the next one.
            {{{5, 6, 'c', 10}, {2, 7, 'c', 10}}, 11, {{0, 10, 1, 3}}},
            {{}, Timestamp::INFINITE_VALUE, {}},
        });
}

TEST_P(WindowSPathPipelineTest, OverlapRepeatsFullResultsThenExpires)
{
    check(
        10,
        5,
        {
            {{{1, 2, 'a', 5}, {2, 3, 'b', 6}, {3, 4, 'c', 7}}, 11, {{0, 10, 1, 4}}},
            {{{3, 8, 'c', 11}}, 16, {{5, 15, 1, 4}, {5, 15, 1, 8}}},
            {{}, 21, {}},
        });
}

TEST_P(WindowSPathPipelineTest, OneWatermarkClosesMultipleWindows)
{
    check(
        10,
        10,
        {
            {{{1, 2, 'a', 1}, {2, 3, 'c', 2}, {2, 4, 'c', 11}, {1, 2, 'a', 21}, {2, 3, 'c', 22}}, 31, {{0, 10, 1, 3}, {20, 30, 1, 3}}},
            {{}, Timestamp::INFINITE_VALUE, {}},
        });
}

TEST_P(WindowSPathPipelineTest, ReverseArrivalCycleDuplicatesAndTwoSources)
{
    check(
        10,
        10,
        {
            {{{3, 4, 'c', 1},
              {3, 4, 'c', 2},
              {3, 3, 'b', 3},
              {2, 3, 'b', 4},
              {1, 2, 'a', 5},
              {8, 2, 'a', 6},
              {1, 2, 'a', 7},
              {9, 2, 'x', 8}},
             11,
             {{0, 10, 1, 4}, {0, 10, 8, 4}}},
        });
}

TEST_P(WindowSPathPipelineTest, CombinesSlicesAtEpochMilliseconds)
{
    constexpr uint64_t base = 1700000000000;
    check(
        10,
        5,
        {
            {{{9, 2, 'a', base + 1}}, base + 4, {}},
            {{{2, 3, 'b', base + 5}, {3, 4, 'b', base + 6}, {4, 5, 'c', base + 6}}, Timestamp::INFINITE_VALUE, {{base, base + 10, 9, 5}}},
        });
}

TEST_P(WindowSPathPipelineTest, OneWindowSpansSeveralOutputBuffers)
{
    Batch batch{{}, Timestamp::INFINITE_VALUE, {}};
    for (uint32_t i = 1; i <= 20; ++i)
    {
        batch.edges.push_back({i, 0, 'a', 1});
        batch.edges.push_back({0, 20 + i, 'c', 2});
        for (uint32_t j = 1; j <= 20; ++j)
        {
            batch.expected.emplace_back(0, 10, i, 20 + j);
        }
    }
    check(10, 10, {batch});
}

INSTANTIATE_TEST_SUITE_P(
    Modes,
    WindowSPathPipelineTest,
    testing::Values(false, true),
    [](const testing::TestParamInfo<bool>& info) { return info.param ? "Compiled" : "Interpreted"; });
}
