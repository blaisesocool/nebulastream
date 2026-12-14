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

#include <WindowSPathPhysicalOperator.hpp>

#include <utility>
#include <vector>
#include <DataTypes/VarVal.hpp>
#include <Interface/Record.hpp>
#include <Interface/TimestampRef.hpp>
#include <SliceStore/Slice.hpp>
#include <ErrorHandling.hpp>
#include <ExecutionContext.hpp>
#include <PipelineExecutionContext.hpp>
#include <function.hpp>
#include <val_arith.hpp>
#include <val_bool.hpp>

namespace NES::SPath
{
namespace
{
struct EdgeSlice final : Slice
{
    using Slice::Slice;
    std::vector<Edge> edges;
};

WindowSPathHandler& state(OperatorHandler* handler)
{
    return *static_cast<WindowSPathHandler*>(handler);
}
}

WindowSPathHandler::WindowSPathHandler(uint64_t size, uint64_t slide) : store(size, slide, SliceCacheConfiguration{false, 0})
{
    if (size == 0 || slide == 0 || slide > size)
    {
        throw WindowingError("S-PATH requires 0 < slide <= window size");
    }
}

void WindowSPathHandler::start(PipelineExecutionContext& context)
{
    if (context.getNumberOfWorkerThreads() != 1)
    {
        throw WindowingError("The S-PATH baseline requires a single worker");
    }
    inputWatermark = Timestamp{0};
    outputWatermark = Timestamp{0};
}

void WindowSPathHandler::stop(QueryTerminationType, PipelineExecutionContext&)
{
    ready = {};
    matches.clear();
    store.deleteState();
}

void WindowSPathHandler::lift(Edge edge)
{
    const Timestamp timestamp{edge.ts};
    if (timestamp < inputWatermark || edge.ts >= Timestamp::INFINITE_VALUE)
    {
        throw WindowingError("Invalid or late S-PATH edge at timestamp {}", timestamp);
    }
    auto slices = store.getSlicesOrCreate(
        timestamp,
        [](SliceStart start, SliceEnd end) { return std::vector<std::shared_ptr<Slice>>{std::make_shared<EdgeSlice>(start, end)}; });
    static_cast<EdgeSlice&>(*slices.front()).edges.push_back(edge);
}

void WindowSPathHandler::advance(Timestamp watermark)
{
    if (watermark.getRawValue() == Timestamp::INVALID_VALUE || watermark < inputWatermark)
    {
        throw WindowingError("S-PATH requires valid, nondecreasing watermarks");
    }
    inputWatermark = watermark;
    ready = store.getTriggerableWindowSlices(watermark);
    if (ready.outputWatermark)
    {
        outputWatermark = ready.outputWatermark->first;
    }
}

bool WindowSPathHandler::nextWindow()
{
    matches.clear();
    if (ready.windowsToSlices.empty())
    {
        store.garbageCollectSlicesAndWindows(inputWatermark);
        return false;
    }

    auto window = ready.windowsToSlices.extract(ready.windowsToSlices.begin());
    windowStart = window.key().windowInfo.windowStart.getRawValue();
    windowEnd = window.key().windowInfo.windowEnd.getRawValue();

    // Like MEDIAN, combine raw inputs and do all the work at lower time.
    // Copy, since a later sliding window may still need the same slice.
    std::vector<Edge> edges;
    for (const auto& slice : window.mapped())
    {
        const auto& input = static_cast<const EdgeSlice&>(*slice).edges;
        edges.insert(edges.end(), input.begin(), input.end());
    }
    matches = recompute(std::move(edges));
    return true;
}

WindowSPathPhysicalOperator::WindowSPathPhysicalOperator(OperatorHandlerId handlerId) : handlerId(handlerId)
{
}

void WindowSPathPhysicalOperator::setup(ExecutionContext& context, CompilationContext& compilation) const
{
    setupChild(context, compilation);
    nautilus::invoke(
        +[](OperatorHandler* handler, PipelineExecutionContext* pipeline) { handler->start(*pipeline); },
        context.getGlobalOperatorHandler(handlerId),
        context.pipelineContext);
}

void WindowSPathPhysicalOperator::execute(ExecutionContext& context, Record& record) const
{
    nautilus::invoke(
        +[](OperatorHandler* handler, uint32_t s, uint32_t d, uint8_t l, uint64_t t) { state(handler).lift({s, d, l, t}); },
        context.getGlobalOperatorHandler(handlerId),
        record.read(src).getRawValueAs<nautilus::val<uint32_t>>(),
        record.read(dst).getRawValueAs<nautilus::val<uint32_t>>(),
        record.read(label).getRawValueAs<nautilus::val<uint8_t>>(),
        record.read(ts).getRawValueAs<nautilus::val<uint64_t>>());
}

void WindowSPathPhysicalOperator::close(ExecutionContext& context, RecordBuffer& buffer) const
{
    // One buffer can close zero, one or several windows. A watermark-only
    // buffer (including the final infinite watermark) follows the same path.
    const auto handler = context.getGlobalOperatorHandler(handlerId);
    const auto watermark = nautilus::invoke(
        +[](OperatorHandler* base, Timestamp timestamp)
        {
            state(base).advance(timestamp);
            return state(base).outputWatermark.getRawValue();
        },
        handler,
        context.watermarkTs);
    context.watermarkTs = nautilus::val<Timestamp>{watermark};
    while (nautilus::invoke(+[](OperatorHandler* base) { return state(base).nextWindow(); }, handler))
    {
        const auto first = nautilus::invoke(+[](OperatorHandler* base) { return state(base).windowStart; }, handler);
        const auto last = nautilus::invoke(+[](OperatorHandler* base) { return state(base).windowEnd; }, handler);
        const auto count = nautilus::invoke(+[](OperatorHandler* base) { return state(base).matches.size(); }, handler);
        for (nautilus::val<uint64_t> i = 0; i < count; ++i)
        {
            Record output;
            output.write(start, VarVal(first));
            output.write(end, VarVal(last));
            output.write(
                src,
                VarVal(nautilus::invoke(+[](OperatorHandler* base, uint64_t n) { return state(base).matches.at(n).first; }, handler, i)));
            output.write(
                dst,
                VarVal(nautilus::invoke(+[](OperatorHandler* base, uint64_t n) { return state(base).matches.at(n).second; }, handler, i)));
            executeChild(context, output);
        }
    }
    closeChild(context, buffer);
}

void WindowSPathPhysicalOperator::terminate(ExecutionContext& context) const
{
    terminateChild(context);
    nautilus::invoke(
        +[](OperatorHandler* handler, PipelineExecutionContext* pipeline) { handler->stop(QueryTerminationType::Graceful, *pipeline); },
        context.getGlobalOperatorHandler(handlerId),
        context.pipelineContext);
}

std::optional<PhysicalOperator> WindowSPathPhysicalOperator::getChild() const
{
    return child;
}

void WindowSPathPhysicalOperator::setChild(PhysicalOperator next)
{
    child = std::move(next);
}
}
