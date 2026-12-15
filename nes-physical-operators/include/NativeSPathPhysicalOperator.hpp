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
#include <functional>
#include <memory>
#include <optional>
#include <vector>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
#include <PhysicalOperator.hpp>

namespace NES::SPath
{
/// State zero is initial. One non-initial accepting state gives one node per output pair.
struct PathDFA
{
    struct Transition
    {
        uint32_t from;
        uint8_t label;
        uint32_t to;
    };

    uint32_t states = 3;
    uint32_t accepting = 2;
    std::vector<Transition> transitions{{0, 'a', 1}, {1, 'b', 1}, {1, 'c', 2}};
};

/// Window-local IDs start at 1. Zero is the end of a chain or a missing parent.
struct PathNode
{
    uint64_t time;
    uint64_t edgeTime;
    uint64_t parent;
    uint64_t nextInReverseIndex;
    // Hash collisions are independent of the exact (vertex,state) chain.
    uint64_t productCollision;
    uint64_t memberCollision;
    uint32_t root;
    uint32_t vertex;
    uint32_t state;
};

struct PathWindowStats
{
    uint64_t start, end, edges, nodes, improvements, peakQueue;
    uint64_t scratchBytes, scratchPages;
    uint64_t indexProbes;
    bool sortedFallback;
};

struct PathObserver
{
    /// Optional diagnostics, run only after replay. The callback must copy any node it retains.
    std::function<void(uint64_t, const PathNode&)> node;
    std::function<void(const PathWindowStats&)> window;
};

class NativeSPathHandler final : public OperatorHandler
{
public:
    NativeSPathHandler(uint64_t size, uint64_t slide, PathObserver observer = {});
    ~NativeSPathHandler() override;
    void start(PipelineExecutionContext& context) override;
    void stop(QueryTerminationType type, PipelineExecutionContext& context) override;

private:
    friend class NativeSPathPhysicalOperator;
    struct State;
    std::unique_ptr<State> state;
};

class NativeSPathPhysicalOperator final : public PhysicalOperatorConcept
{
public:
    explicit NativeSPathPhysicalOperator(OperatorHandlerId handlerId, PathDFA dfa = {});
    void setup(ExecutionContext& context, CompilationContext& compilation) const override;
    void open(ExecutionContext& context, RecordBuffer& buffer) const override;
    void execute(ExecutionContext& context, Record& record) const override;
    void close(ExecutionContext& context, RecordBuffer& buffer) const override;
    void terminate(ExecutionContext& context) const override;
    std::optional<PhysicalOperator> getChild() const override;
    void setChild(PhysicalOperator next) override;

private:
    OperatorHandlerId handlerId;
    PathDFA dfa;
    std::optional<PhysicalOperator> child;
    const QualifiedIdentifier src = QualifiedIdentifier::tryParse("SRC").value();
    const QualifiedIdentifier dst = QualifiedIdentifier::tryParse("DST").value();
    const QualifiedIdentifier label = QualifiedIdentifier::tryParse("LABEL").value();
    const QualifiedIdentifier ts = QualifiedIdentifier::tryParse("TS").value();
    const QualifiedIdentifier start = QualifiedIdentifier::tryParse("WINDOW_START").value();
    const QualifiedIdentifier end = QualifiedIdentifier::tryParse("WINDOW_END").value();
};
}
