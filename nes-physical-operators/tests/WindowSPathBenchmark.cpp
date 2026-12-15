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

#include <array>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string_view>
#include <vector>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp>
#include <sys/resource.h>

namespace NES::SPath
{
namespace
{
using namespace TestPipeline;
using Clock = std::chrono::steady_clock;
constexpr uint64_t batchSize = 128;
constexpr uint64_t warmupWindows = 4;
constexpr uint64_t maxWindow = 65536;

struct Sample
{
    uint64_t end;
    uint64_t pairs;
    int64_t ingestNs;
    int64_t closeNs;
};

uint64_t number(std::string_view text)
{
    uint64_t value = 0;
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
    if (error != std::errc{} || end != text.data() + text.size() || value == 0)
    {
        throw std::invalid_argument("Expected a positive integer");
    }
    return value;
}

// A fresh component every eight edges. Two sources share a chain to
// two destinations. A cycle and a distractor leave four accepted pairs.
void fill(Testing::TestTupleBufferView& rows, uint64_t offset)
{
    constexpr std::array<Edge, 8> component{
        {{0, 2, 'a', 0}, {1, 2, 'a', 0}, {2, 3, 'b', 0}, {3, 3, 'b', 0}, {3, 4, 'b', 0}, {4, 5, 'c', 0}, {4, 6, 'c', 0}, {7, 4, 'x', 0}}};
    for (uint64_t i = offset; i < offset + batchSize; ++i)
    {
        const auto base = static_cast<uint32_t>(i - i % component.size());
        const auto& edge = component[i % component.size()];
        rows.append(base + edge.src, base + edge.dst, edge.label, 2 * i + 1);
    }
}

// Eight sources, a complete directed b graph on eight vertices, eight
// destinations and six rounds of newer a edges. 64 pairs per 128 inputs.
void fillDense(Testing::TestTupleBufferView& rows, uint64_t offset)
{
    static_assert(batchSize == 128);
    const auto base = static_cast<uint32_t>(offset);
    for (uint32_t i = 0; i < batchSize; ++i)
    {
        const uint64_t time = 2 * (offset + i) + 1;
        if (i < 8 || i >= 80)
        {
            rows.append(base + i % 8, base + 8 + i % 8, uint8_t{'a'}, time);
        }
        else if (i < 72)
        {
            rows.append(base + 8 + (i - 8) / 8, base + 8 + i % 8, uint8_t{'b'}, time);
        }
        else
        {
            rows.append(base + 8 + i % 8, base + 16 + i % 8, uint8_t{'c'}, time);
        }
    }
}

void benchmark(uint64_t window, uint64_t slide, uint64_t measuredEdges, const char* path)
{
    if (window > maxWindow || slide > window || window % batchSize || slide % batchSize || measuredEdges % slide
        || measuredEdges > 10000000)
    {
        throw std::invalid_argument(
            "Use window and slide multiples of 128, slide <= window <= 65536, and a multiple of slide <= 10000000 edges");
    }

    TestContext context;
    const auto generate = std::getenv("NES_SPATH_DENSE") ? fillDense : fill;
    PathObserver observer;
#ifdef NES_NATIVE_SPATH
    PathWindowStats stats{};
    const auto* diagnostics = std::getenv("NES_SPATH_STATS");
    if (diagnostics)
    {
        observer.window = [&](const PathWindowStats& value) { stats = value; };
    }
#endif
    auto stage = createStage(2 * window, 2 * slide, true, std::move(observer));
    const auto startedAt = Clock::now();
    stage.start(context);
    const auto startNs = std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - startedAt).count();
    Testing::TestTupleBuffer inputRows(inputSchema());
    Testing::TestTupleBuffer outputRows(outputSchema());
    std::vector<Sample> samples;
    samples.reserve(measuredEdges / slide);
    uint64_t sequence = 0;
    uint64_t offset = 0;
    auto execute = [&](TupleBuffer& buffer, uint64_t watermark)
    {
        buffer.setSequenceNumber(SequenceNumber(++sequence));
        buffer.setChunkNumber(INITIAL<ChunkNumber>);
        buffer.setLastChunk(true);
        buffer.setOriginId(INITIAL<OriginId>);
        buffer.setWatermark(Timestamp(watermark));
        const auto started = Clock::now();
        stage.execute(buffer, context);
        return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - started).count();
    };

    for (uint64_t n = 0; n < warmupWindows + measuredEdges / slide; ++n)
    {
        const auto end = window + n * slide;
        int64_t ingestNs = 0;
        while (offset < end)
        {
            auto input = context.allocateTupleBuffer();
            auto rows = inputRows.open(input, context.buffers.get());
            generate(rows, offset);
            offset += batchSize;
            // Events have odd timestamps. A watermark equal to the even
            // window end does not yet trigger a window in NebulaStream.
            ingestNs += execute(input, 2 * offset);
            auto emitted = context.output.wlock();
            for (const auto& buffer : *emitted)
            {
                if (buffer.getNumberOfTuples() != 0)
                {
                    throw std::runtime_error("Window emitted before its closing watermark");
                }
            }
            emitted->clear();
        }

        // Close exactly one window, with no incoming edges in the timed call.
        auto trigger = context.allocateTupleBuffer();
        trigger.setNumberOfTuples(0);
        const auto closeNs = execute(trigger, 2 * end + 1);
        uint64_t pairs = 0;
        auto emitted = context.output.wlock();
        for (auto& buffer : *emitted)
        {
            const auto count = buffer.getNumberOfTuples();
            if (count > 0)
            {
                auto view = outputRows.open(buffer);
                auto row = view[0];
                if (row["WINDOW_START"].as<uint64_t>() != 2 * (end - window) || row["WINDOW_END"].as<uint64_t>() != 2 * end)
                {
                    throw std::runtime_error("Unexpected output window");
                }
            }
            pairs += count;
        }
        emitted->clear();
        if (pairs != window / 2)
        {
            throw std::runtime_error("Unexpected number of S-PATH pairs");
        }
        if (n >= warmupWindows)
        {
            samples.push_back({2 * end, pairs, ingestNs, closeNs});
        }
    }

    // One process per trial. This high-water mark includes the runtime and JIT.
    rusage usage{};
    if (getrusage(RUSAGE_SELF, &usage) != 0)
    {
        throw std::runtime_error("Could not read peak RSS");
    }
    stage.stop(context);
    std::ofstream out;
    out.exceptions(std::ios::failbit | std::ios::badbit);
    out.open(path);
    out << "build,window_edges,slide_edges,window_end_ms,pairs,ingest_ns,close_ns,peak_rss_kib\n";
    for (const auto& sample : samples)
    {
        out << SPATH_BUILD_TYPE << ',' << window << ',' << slide << ',' << sample.end << ',' << sample.pairs << ',' << sample.ingestNs
            << ',' << sample.closeNs << ',' << usage.ru_maxrss << '\n';
    }
    out.close();
    if (std::getenv("NES_SPATH_REPORT_START"))
    {
        std::cout << "stage_start_ns=" << startNs << '\n';
    }
#ifdef NES_NATIVE_SPATH
    // Sample one separate steady-state window. Do not mix instrumented times
    // into the primary sweep. Startup includes pipeline setup and compilation.
    if (diagnostics)
    {
        std::ofstream details;
        details.exceptions(std::ios::failbit | std::ios::badbit);
        details.open(diagnostics);
        details
            << "window_edges,slide_edges,start_ns,nodes,improvements,peak_queue,index_probes,scratch_bytes,scratch_pages,sorted_fallback\n"
            << window << ',' << slide << ',' << startNs << ',' << stats.nodes << ',' << stats.improvements << ',' << stats.peakQueue << ','
            << stats.indexProbes << ',' << stats.scratchBytes << ',' << stats.scratchPages << ',' << stats.sortedFallback << '\n';
    }
#endif
}
}
}

int main(int argc, char** argv)
{
    using namespace NES;
    if (argc != 5)
    {
        std::cerr << "Usage: WindowSPathBenchmark WINDOW_EDGES SLIDE_EDGES MEASURED_EDGES OUTPUT.csv\n";
        return 2;
    }
    try
    {
        Logger::setupLogging("WindowSPathBenchmark.log", LogLevel::LOG_WARNING);
        SPath::benchmark(SPath::number(argv[1]), SPath::number(argv[2]), SPath::number(argv[3]), argv[4]);
    }
    catch (const std::exception& e)
    {
        std::cerr << e.what() << '\n';
        return 1;
    }
    return 0;
}
