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

#include <WindowSPathPhysicalOperator.hpp>

#include <chrono>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/NESStrongType.hpp>
#include <Interface/BufferRef/LowerSchemaProvider.hpp>
#include <Pipelines/CompiledExecutablePipelineStage.hpp>
#include <Runtime/Allocator/NesDefaultMemoryAllocator.hpp>
#include <Runtime/BufferManager.hpp>
#include <Schema/Schema.hpp>
#include <folly/Synchronized.h>
#include <EmitOperatorHandler.hpp>
#include <EmitPhysicalOperator.hpp>
#include <Pipeline.hpp>
#include <PipelineExecutionContext.hpp>
#include <ScanPhysicalOperator.hpp>
#include <TestTupleBuffer.hpp>
#include <options.hpp>

namespace NES::SPath::TestPipeline
{
using TestSchema = Testing::TestSchema;
constexpr uint32_t BUFFER_SIZE = 4096;

inline UnqualifiedUnboundField field(const std::string& name, DataType::Type type)
{
    return {Identifier::parse(name), DataType{type, DataType::NULLABLE::NOT_NULLABLE}};
}

inline TestSchema inputSchema()
{
    return {
        field("SRC", DataType::Type::UINT32),
        field("DST", DataType::Type::UINT32),
        field("LABEL", DataType::Type::UINT8),
        field("TS", DataType::Type::UINT64)};
}

inline TestSchema outputSchema()
{
    return {
        field("WINDOW_START", DataType::Type::UINT64),
        field("WINDOW_END", DataType::Type::UINT64),
        field("SRC", DataType::Type::UINT32),
        field("DST", DataType::Type::UINT32)};
}

// This small test context replaces a running server. It supplies buffers and
// collects the REAL output buffers produced by NebulaStream's Emit operator.
struct TestContext final : PipelineExecutionContext
{
    std::shared_ptr<BufferManager> buffers = BufferManager::create(
        10 * 128 * BUFFER_SIZE, 0.9, BufferAlignment{64}, BUFFER_SIZE, std::make_shared<NesDefaultMemoryAllocator>());
    folly::Synchronized<std::vector<TupleBuffer>> output;
    std::unordered_map<OperatorHandlerId, std::shared_ptr<OperatorHandler>> handlers;

    bool emitBuffer(const TupleBuffer& buffer, ContinuationPolicy) override
    {
        output.wlock()->push_back(buffer);
        return true;
    }

    TupleBuffer allocateTupleBuffer() override { return buffers->getBufferBlocking(); }

    WorkerThreadId getWorkerThreadId() const override { return INITIAL<WorkerThreadId>; }

    uint64_t getNumberOfWorkerThreads() const override { return 1; }

    std::shared_ptr<AbstractBufferProvider> getBufferManager() const override { return buffers; }

    PipelineId getPipelineId() const override { return PipelineId(1); }

    std::unordered_map<OperatorHandlerId, std::shared_ptr<OperatorHandler>>& getOperatorHandlers() override { return handlers; }

    void setOperatorHandlers(std::unordered_map<OperatorHandlerId, std::shared_ptr<OperatorHandler>>& value) override { handlers = value; }

    void repeatTask(const TupleBuffer&, std::chrono::milliseconds) override { throw std::logic_error("Unexpected repeated task"); }
};

inline CompiledExecutablePipelineStage createStage(uint64_t size, uint64_t slide, bool compiled)
{
    const OperatorHandlerId pathId(1);
    const OperatorHandlerId emitId(2);

    // Build the real engine pipeline. No SQL syntax is needed for this test.
    auto inputLayout = LowerSchemaProvider::lowerSchema(BUFFER_SIZE, inputSchema(), MemoryLayoutType::ROW_LAYOUT);
    auto outputLayout = LowerSchemaProvider::lowerSchema(BUFFER_SIZE, outputSchema(), MemoryLayoutType::ROW_LAYOUT);
    std::vector<QualifiedIdentifier> inputFields;
    for (const auto& item : inputSchema())
    {
        inputFields.push_back(item.getFullyQualifiedName());
    }
    ScanPhysicalOperator scan(inputLayout, inputFields);
    WindowSPathPhysicalOperator spath(pathId);
    spath.setChild(PhysicalOperator(EmitPhysicalOperator(emitId, outputLayout)));
    scan.setChild(PhysicalOperator(spath));

    std::unordered_map<OperatorHandlerId, std::shared_ptr<OperatorHandler>> handlers;
    handlers[pathId] = std::make_shared<WindowSPathHandler>(size, slide);
    handlers[emitId] = std::make_shared<EmitOperatorHandler>();
    nautilus::engine::Options options;
    options.setOption("engine.Compilation", compiled);
    options.setOption("engine.backend", std::string("mlir"));
    return CompiledExecutablePipelineStage(std::make_shared<Pipeline>(PhysicalOperator(scan)), handlers, options);
}
}
