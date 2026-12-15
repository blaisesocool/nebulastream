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
#include <map>
#include <random>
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

// GoogleTest runs every TEST_P below twice: interpreted, then compiled.
class WindowSPathPipelineTest : public Testing::BaseUnitTest, public testing::WithParamInterface<bool>
{
public:
    static void SetUpTestSuite() { Logger::setupLogging("WindowSPathPipelineTest.log", LogLevel::LOG_WARNING); }

    void check(uint64_t size, uint64_t slide, const std::vector<Batch>& batches, PathObserver observer = {}, PathDFA dfa = {})
    {
        TestContext context;
        auto stage = createStage(size, slide, GetParam(), std::move(observer), std::move(dfa));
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
        EXPECT_EQ(context.buffers->getNumOfUnpooledBuffers(), 0);
    }
};

#ifdef NES_NATIVE_SPATH
using NativeSPathPipelineTest = WindowSPathPipelineTest;
    #define SPATH_CASE(name) TEST_P(NativeSPathPipelineTest, name)
#else
    #define SPATH_CASE(name) TEST_P(WindowSPathPipelineTest, name)
#endif

SPATH_CASE(TumblingDoesNotBridgeBoundaries)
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

SPATH_CASE(OverlapRepeatsFullResultsThenExpires)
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

SPATH_CASE(OneWatermarkClosesMultipleWindows)
{
    check(
        10,
        10,
        {
            {{{1, 2, 'a', 1}, {2, 3, 'c', 2}, {2, 4, 'c', 11}, {1, 2, 'a', 21}, {2, 3, 'c', 22}}, 31, {{0, 10, 1, 3}, {20, 30, 1, 3}}},
            {{}, Timestamp::INFINITE_VALUE, {}},
        });
}

SPATH_CASE(ReverseArrivalCycleDuplicatesAndTwoSources)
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

SPATH_CASE(CombinesSlicesAtEpochMilliseconds)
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

SPATH_CASE(OneWindowSpansSeveralOutputBuffers)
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

SPATH_CASE(UnorderedTiesTimestampZeroAndSelfPair)
{
    check(
        20,
        10,
        {{{{0, 7, 'c', 13}, {7, 0, 'a', 13}, {7, 0, 'a', 0}, {0, 0, 'b', 0}, {0, 7, 'c', 0}}, 21, {{0, 20, 7, 7}}},
         {{}, Timestamp::INFINITE_VALUE, {{10, 30, 7, 7}}}});
}

SPATH_CASE(RandomWindowsAgreeWithIndependentClosure)
{
    // Independent ab*c oracle. Boolean transitive closure over b edges
    // followed by a join with the a and c endpoints. Includes duplicates,
    // cycles, ties and timestamps arriving out of order.
    constexpr uint32_t n = 9;
    std::mt19937 rng(4381);
    std::vector<Batch> batches;
    for (uint64_t t = 0; t < 2000; t += 100)
    {
        auto& batch = batches.emplace_back();
        bool a[n][n]{}, b[n][n]{}, c[n][n]{};
        for (uint32_t i = 0; i < n; ++i)
        {
            b[i][i] = true;
        }
        for (uint32_t i = 0; i < 72; ++i)
        {
            const auto u = static_cast<uint32_t>(rng() % n);
            const auto v = static_cast<uint32_t>(rng() % n);
            const auto label = static_cast<uint8_t>("abcx"[rng() % 4]);
            batch.edges.push_back({u, v, label, t + rng() % 40});
            if (label == 'a')
            {
                a[u][v] = true;
            }
            if (label == 'b')
            {
                b[u][v] = true;
            }
            if (label == 'c')
            {
                c[u][v] = true;
            }
        }
        for (uint32_t k = 0; k < n; ++k)
        {
            for (uint32_t i = 0; i < n; ++i)
            {
                for (uint32_t j = 0; j < n; ++j)
                {
                    b[i][j] = b[i][j] || (b[i][k] && b[k][j]);
                }
            }
        }
        for (uint32_t i = 0; i < n; ++i)
        {
            for (uint32_t j = 0; j < n; ++j)
            {
                bool match = false;
                for (uint32_t x = 0; x < n; ++x)
                {
                    for (uint32_t y = 0; y < n; ++y)
                    {
                        match = match || (a[i][x] && b[x][y] && c[y][j]);
                    }
                }
                if (match)
                {
                    batch.expected.emplace_back(t, t + 50, i, j);
                }
            }
        }
        batch.watermark = t + 51;
    }
    check(50, 50, batches);
}

#ifdef NES_NATIVE_SPATH
SPATH_CASE(DisorderAtPageBoundaryDoesNotCorruptFollowingWindow)
{
    // Both pages are internally ordered. Only the boundary goes backwards.
    // The following sorted window must use a fresh cursor and fresh indexes.
    constexpr uint32_t high = UINT32_MAX;
    std::vector<Batch> batches(3);
    for (uint64_t t = 10; t < 138; ++t)
    {
        batches[0].edges.push_back({high, 0, 'a', t});
    }
    batches[1] = {{{high, 0, 'a', 1}, {0, high, 'c', 160}}, 201, {{0, 200, high, high}}};
    batches[2] = {{{1, 0, 'a', 201}, {0, 1, 'c', 202}}, 401, {{200, 400, 1, 1}}};
    std::vector<PathWindowStats> windows;
    std::vector<uint64_t> scores;
    PathObserver observer{
        [&](uint64_t, const PathNode& n)
        {
            if (n.state == 2)
            {
                scores.push_back(n.time);
            }
        },
        [&](const PathWindowStats& value) { windows.push_back(value); }};
    check(200, 200, batches, observer);
    ASSERT_EQ(windows.size(), 2);
    EXPECT_TRUE(windows[0].sortedFallback);
    EXPECT_FALSE(windows[1].sortedFallback);
    EXPECT_EQ(scores, (std::vector<uint64_t>{137, 201}));
    EXPECT_LT(windows[1].scratchBytes, windows[0].scratchBytes);
}

SPATH_CASE(SharedSlicesKeepDuplicateVersionsIndependent)
{
    std::vector<uint64_t> scores;
    PathObserver observer;
    observer.node = [&](uint64_t, const PathNode& n)
    {
        if (n.state == 2)
        {
            scores.push_back(n.time);
        }
    };
    check(
        10,
        5,
        {{{{1, 2, 'a', 5}, {2, 3, 'c', 8}, {1, 2, 'a', 11}, {2, 3, 'c', 12}}, 21, {{0, 10, 1, 3}, {5, 15, 1, 3}, {10, 20, 1, 3}}}},
        observer);
    EXPECT_EQ(scores, (std::vector<uint64_t>{5, 11, 11}));
}

SPATH_CASE(MembershipChainsCanExceedTheBucketCount)
{
    // Only 96 edges yield 2,400 nodes. This stresses collision links,
    // reverse-list head changes and many page-directory reallocations.
    Batch batch{{}, 201, {}};
    for (uint32_t i = 0; i < 48; ++i)
    {
        batch.edges.push_back({i, 100, 'a', i});
        batch.edges.push_back({100, i + 200, 'c', i + 48});
        for (uint32_t j = 0; j < 48; ++j)
        {
            batch.expected.emplace_back(0, 200, i, 200 + j);
        }
    }
    PathWindowStats stats{};
    check(200, 200, {batch}, {{}, [&](const PathWindowStats& value) { stats = value; }});
    EXPECT_EQ(stats.nodes, 2400);
    EXPECT_EQ(stats.peakQueue, 1);
}

SPATH_CASE(ImprovesParentAndPropagatesToExistingDescendants)
{
    std::vector<PathNode> nodes(1);
    PathWindowStats stats{};
    PathObserver observer{
        [&](uint64_t id, const PathNode& n)
        {
            EXPECT_EQ(id, nodes.size());
            nodes.push_back(n);
        },
        [&](const PathWindowStats& value) { stats = value; }};
    check(
        100,
        100,
        {{{{4, 5, 'c', 30},
           {1, 2, 'a', 0},
           {2, 4, 'b', 10},
           {1, 3, 'a', 12},
           {3, 4, 'b', 35},
           {1, 3, 'a', 40},
           {1, 3, 'a', 40},
           {8, 3, 'a', 42}},
          101,
          {{0, 100, 1, 5}, {0, 100, 8, 5}}}},
        observer);
    ASSERT_TRUE(stats.sortedFallback);
    EXPECT_EQ(stats.nodes, 9);
    // At 35, vertices 4 and 5 improve from 0 to 12. At 40, vertices 3,
    // 4 and 5 improve again. The tied duplicate must change nothing.
    EXPECT_EQ(stats.improvements, 5);
    EXPECT_GT(stats.scratchBytes, 0);
    EXPECT_GT(stats.scratchPages, 0);
    std::map<std::pair<uint32_t, uint32_t>, uint64_t> last;
    for (uint64_t id = 1; id < nodes.size(); ++id)
    {
        const auto& n = nodes[id];
        auto& previous = last[{n.vertex, n.state}];
        EXPECT_EQ(n.nextInReverseIndex, previous);
        previous = id;
        if (n.state == 0)
        {
            EXPECT_EQ(n.parent, 0);
            EXPECT_EQ(n.root, n.vertex);
            continue;
        }
        ASSERT_GT(n.parent, 0);
        ASSERT_LT(n.parent, nodes.size());
        const auto& parent = nodes[n.parent];
        EXPECT_EQ(n.root, parent.root);
        EXPECT_EQ(n.time, std::min(n.edgeTime, parent.time));
        if (n.vertex == 4)
        {
            EXPECT_EQ(parent.vertex, 3);
            EXPECT_EQ(n.time, 35);
        }
        if (n.vertex == 5)
        {
            EXPECT_EQ(n.time, 30);
        }
    }
}

SPATH_CASE(ExpansionHeapAndNodesCrossPages)
{
    std::vector<Batch> batches(4);
    for (uint32_t i = 0; i < 160; ++i)
    {
        batches[i / 80].edges.push_back({2, i + 10, 'b', i});
        batches[2 + i / 80].edges.push_back({i + 10, 500, 'c', i + 160});
    }
    batches.back().edges.push_back({1, 2, 'a', 400});
    batches.back().watermark = 501;
    batches.back().expected.emplace_back(0, 500, 1, 500);
    PathWindowStats stats{};
    check(500, 500, batches, {{}, [&](const PathWindowStats& value) { stats = value; }});
    EXPECT_EQ(stats.peakQueue, 160);
    EXPECT_EQ(stats.nodes, 163);
    EXPECT_FALSE(stats.sortedFallback);
}

SPATH_CASE(DifferentDfaWithRepeatedLabel)
{
    check(10, 10, {{{{2, 3, 'x', 1}, {1, 2, 'x', 2}}, 11, {{0, 10, 1, 3}}}}, {}, {3, 2, {{0, 'x', 1}, {1, 'x', 2}}});
}
#endif

std::string engineName(const testing::TestParamInfo<bool>& info)
{
    return info.param ? "Compiled" : "Interpreted";
}
#ifdef NES_NATIVE_SPATH
INSTANTIATE_TEST_SUITE_P(Modes, NativeSPathPipelineTest, testing::Values(false, true), engineName);
#else
INSTANTIATE_TEST_SUITE_P(Modes, WindowSPathPipelineTest, testing::Values(false, true), engineName);
#endif
#undef SPATH_CASE
}
}
