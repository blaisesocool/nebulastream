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
#include <memory>
#include <optional>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
#include <SliceStore/DefaultTimeBasedSliceStore.hpp>
#include <AdaSPath.hpp>
#include <PhysicalOperator.hpp>

namespace NES::SPath
{
/// Single ordered input and one worker. Only the raw slices are shared
/// between overlapping windows.
class WindowSPathHandler final : public OperatorHandler
{
public:
    WindowSPathHandler(uint64_t size, uint64_t slide);
    void start(PipelineExecutionContext& context) override;
    void stop(QueryTerminationType type, PipelineExecutionContext& context) override;

    void lift(Edge edge);
    void advance(Timestamp watermark);
    bool nextWindow();

    uint64_t windowStart = 0;
    uint64_t windowEnd = 0;
    Matches matches;
    Timestamp outputWatermark{0};

private:
    DefaultTimeBasedSliceStore store;
    TriggerableWindows ready;
    Timestamp inputWatermark{0};
};

class WindowSPathPhysicalOperator final : public PhysicalOperatorConcept
{
public:
    explicit WindowSPathPhysicalOperator(OperatorHandlerId handlerId);
    void setup(ExecutionContext& context, CompilationContext& compilation) const override;
    void execute(ExecutionContext& context, Record& record) const override;
    void close(ExecutionContext& context, RecordBuffer& buffer) const override;
    void terminate(ExecutionContext& context) const override;
    std::optional<PhysicalOperator> getChild() const override;
    void setChild(PhysicalOperator next) override;

private:
    OperatorHandlerId handlerId;
    std::optional<PhysicalOperator> child;
    const QualifiedIdentifier src = QualifiedIdentifier::tryParse("SRC").value();
    const QualifiedIdentifier dst = QualifiedIdentifier::tryParse("DST").value();
    const QualifiedIdentifier label = QualifiedIdentifier::tryParse("LABEL").value();
    const QualifiedIdentifier ts = QualifiedIdentifier::tryParse("TS").value();
    const QualifiedIdentifier start = QualifiedIdentifier::tryParse("WINDOW_START").value();
    const QualifiedIdentifier end = QualifiedIdentifier::tryParse("WINDOW_END").value();
};
}
