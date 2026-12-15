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

#include <NativeSPathPhysicalOperator.hpp>

#include <algorithm>
#include <bit>
#include <limits>
#include <set>
#include <utility>
#include <DataTypes/DataTypesUtil.hpp>
#include <DataTypes/VarVal.hpp>
#include <Interface/PagedVector/PagedVector.hpp>
#include <Interface/TimestampRef.hpp>
#include <SliceStore/DefaultTimeBasedSliceStore.hpp>
#include <ErrorHandling.hpp>
#include <ExecutionContext.hpp>
#include <OperatorState.hpp>
#include <PipelineExecutionContext.hpp>
#include <function.hpp>
#include <region.hpp>
#include <select.hpp>
#include <static.hpp>
#include <val_arith.hpp>
#include <val_bool.hpp>
#include <val_ptr.hpp>

namespace NES::SPath
{
namespace
{
using nautilus::val;
using U64 = val<uint64_t>;
using U32 = val<uint32_t>;
constexpr uint32_t noState = std::numeric_limits<uint32_t>::max();
constexpr uint64_t blockSize = 128;

TupleBuffer allocate(AbstractBufferProvider& provider, uint64_t bytes)
{
    auto buffer = provider.getUnpooledBuffer(bytes);
    if (!buffer)
    {
        throw BufferAllocationFailure("Native S-PATH could not obtain {} bytes", bytes);
    }
    return std::move(*buffer);
}

struct Input
{
    uint64_t time;
    uint32_t src, dst;
    uint8_t label;
};

/// The edge lives in an immutable input block (or the sorted fallback).
/// Only this window's links and the newest occurrence of a duplicate change.
struct Arc
{
    Input* edge;
    uint64_t next;
    uint64_t sourceCollision;
    uint64_t duplicateCollision;
};

struct Pending
{
    uint64_t time, id;
};

template <typename T>
struct Block
{
    T* rows;
    uint64_t count;
    bool ordered = true;
};

/// One NES PagedVector tuple is a block of fixed-width records. Only the small
/// address directory lives outside the buffer manager. The vector owns all
/// pages. Appending never invalidates record addresses, even on directory growth.
template <typename T>
struct Blocks
{
    static constexpr uint64_t bytes = sizeof(T) * blockSize + 16;
    TupleBuffer backing;
    std::vector<Block<T>> directory;

    Block<T>* grow(AbstractBufferProvider& provider)
    {
        if (directory.empty())
        {
            backing = allocate(provider, PagedVector::getMainBufferSize());
            PagedVector::init(backing, bytes, sizeof(T) * blockSize, false);
        }
        auto pages = PagedVector::load(backing);
        pages.appendPageIfFull(&provider);
        auto page = backing.loadChildBuffer(pages.getPageChildIndex(pages.getNumberOfPages() - 1));
        auto* rows = reinterpret_cast<T*>(pages.getRecordAddress(page, 0));
        page.setNumberOfTuples(1);
        pages.incrementNumberOfRecords();
        directory.push_back({rows, 0});
        return directory.data();
    }

    uint64_t reserved() const { return directory.empty() ? 0 : PagedVector::getMainBufferSize() + directory.size() * bytes; }
};

struct RawSlice final : Slice
{
    using Slice::Slice;
    Blocks<Input> input;
};

struct Writable
{
    uint64_t first, last;
    Block<Input>* block;
};

struct InputCursor final : OperatorState
{
    explicit InputCursor(val<OperatorHandler*> handler) : handler(handler) { }

    val<OperatorHandler*> handler;
    U64 first = 0;
    U64 last = 0;
    val<Block<Input>*> block = nullptr;
};

/// Plain pointers and scalars are loaded directly by generated code. Their
/// owners are pinned in Scratch and the input slice store through the final output scan.
struct Window
{
    uint64_t start, end, size, blockCount;
    Block<Input>* input;
    Arc* arcs;
    uint64_t* buckets;
    uint64_t bucketCount;
    bool ordered;
    Input* mergeBuffer;
    Blocks<PathNode>* nodes;
    Blocks<Pending>* queue;
};

struct Scratch
{
    TupleBuffer graph, buckets, unsorted, temporary;
    Block<Input> sortedBlock{};
    Blocks<PathNode> nodes;
    Blocks<Pending> queue;
    std::vector<Block<Input>> input;
    Window window{};

    // E is the rounded-up edge count. Two tables of E buckets for graph edges and two of 2E for product
    // nodes. A chain may grow beyond the estimate without rehashing.
    static constexpr uint64_t tables = 6;

    void prepare(AbstractBufferProvider& provider)
    {
        if (window.size > std::numeric_limits<uint32_t>::max() / sizeof(Arc))
        {
            throw BufferAllocationFailure("Native S-PATH graph too large for {} edges", window.size);
        }
        window.bucketCount = std::bit_ceil(std::max<uint64_t>(window.size, 8));
        const auto slots = tables * window.bucketCount;
        if (slots > std::numeric_limits<uint32_t>::max() / sizeof(uint64_t))
        {
            throw BufferAllocationFailure("Native S-PATH index too large for {} edges", window.size);
        }
        buckets = allocate(provider, slots * sizeof(uint64_t));
        window.buckets = buckets.getAvailableMemoryArea<uint64_t>().data();
        std::fill_n(window.buckets, slots, uint64_t{0});
        graph = allocate(provider, window.size * sizeof(Arc));
        window.arcs = graph.getAvailableMemoryArea<Arc>().data();
        window.nodes = &nodes;
        window.queue = &queue;
    }

    Block<Input>* sortSpace(AbstractBufferProvider& provider)
    {
        unsorted = allocate(provider, window.size * sizeof(Input));
        temporary = allocate(provider, window.size * sizeof(Input));
        window.mergeBuffer = temporary.getAvailableMemoryArea<Input>().data();
        sortedBlock = {unsorted.getAvailableMemoryArea<Input>().data(), window.size};
        return &sortedBlock;
    }

    void report(const PathObserver& observer, uint64_t count, uint64_t improvements, uint64_t peak, uint64_t probes)
    {
        if (observer.node)
        {
            for (uint64_t i = 0; i < count; ++i)
            {
                observer.node(i + 1, nodes.directory[i / blockSize].rows[i % blockSize]);
            }
        }
        if (observer.window)
        {
            const auto bytes = nodes.reserved() + queue.reserved() + tables * window.bucketCount * sizeof(uint64_t)
                + window.size * (sizeof(Arc) + (window.ordered ? 0 : 2 * sizeof(Input)));
            observer.window(
                {window.start,
                 window.end,
                 window.size,
                 count,
                 improvements,
                 peak,
                 bytes,
                 nodes.directory.size() + queue.directory.size(),
                 probes,
                 !window.ordered});
        }
    }
};
}

struct NativeSPathHandler::State
{
    State(uint64_t size, uint64_t slide, PathObserver observer)
        : store(size, slide, SliceCacheConfiguration{false, 0}), observer(std::move(observer))
    {
    }

    DefaultTimeBasedSliceStore store;
    PathObserver observer;
    TriggerableWindows ready;
    Timestamp watermark{0}, outputWatermark{0};
    std::unique_ptr<Scratch> scratch;
    Writable writable{};

    Writable* reserve(AbstractBufferProvider& provider, uint64_t time)
    {
        const Timestamp stamp{time};
        if (stamp < watermark || time >= Timestamp::INFINITE_VALUE)
        {
            throw WindowingError("Invalid or late S-PATH edge at timestamp {}", time);
        }
        auto slices = store.getSlicesOrCreate(
            stamp,
            [](SliceStart first, SliceEnd last) { return std::vector<std::shared_ptr<Slice>>{std::make_shared<RawSlice>(first, last)}; });
        auto& slice = static_cast<RawSlice&>(*slices.front());
        auto& input = slice.input;
        if (input.directory.empty() || input.directory.back().count == blockSize)
        {
            input.grow(provider);
        }
        writable
            = {std::max(slice.getSliceStart().getRawValue(), watermark.getRawValue()),
               std::min<uint64_t>(slice.getSliceEnd().getRawValue(), Timestamp::INFINITE_VALUE),
               &input.directory.back()};
        return &writable;
    }

    uint64_t advance(Timestamp value)
    {
        if (value.getRawValue() == Timestamp::INVALID_VALUE || value < watermark)
        {
            throw WindowingError("S-PATH requires valid, nondecreasing watermarks");
        }
        watermark = value;
        ready = store.getTriggerableWindowSlices(value);
        if (ready.outputWatermark)
        {
            outputWatermark = ready.outputWatermark->first;
        }
        return outputWatermark.getRawValue();
    }

    Window* next(AbstractBufferProvider& provider)
    {
        if (ready.windowsToSlices.empty())
        {
            writable = {};
            store.garbageCollectSlicesAndWindows(watermark);
            return nullptr;
        }

        auto selected = ready.windowsToSlices.extract(ready.windowsToSlices.begin());
        scratch = std::make_unique<Scratch>();
        auto& work = *scratch;
        auto& view = work.window;
        view.start = selected.key().windowInfo.windowStart.getRawValue();
        view.end = selected.key().windowInfo.windowEnd.getRawValue();
        view.ordered = true;
        uint64_t previous = 0;
        for (const auto& slice : selected.mapped())
        {
            for (auto block : static_cast<const RawSlice&>(*slice).input.directory)
            {
                if (block.count == 0)
                {
                    continue;
                }
                // O(number of blocks), even for an overlapping window. The
                // traced writer has already checked order inside each block.
                view.ordered = view.ordered && block.ordered && block.rows[0].time >= previous;
                previous = block.rows[block.count - 1].time;
                work.input.push_back(block);
                view.size += block.count;
            }
        }
        view.input = work.input.data();
        view.blockCount = work.input.size();
        work.prepare(provider);
        return &view;
    }
};

NativeSPathHandler::NativeSPathHandler(uint64_t size, uint64_t slide, PathObserver observer)
{
    if (!size || !slide || slide > size)
    {
        throw WindowingError("S-PATH requires 0 < slide <= window size");
    }
    state = std::make_unique<State>(size, slide, std::move(observer));
}

NativeSPathHandler::~NativeSPathHandler() = default;

void NativeSPathHandler::start(PipelineExecutionContext& context)
{
    if (context.getNumberOfWorkerThreads() != 1)
    {
        throw WindowingError("Native S-PATH requires a single worker");
    }
    state->watermark = state->outputWatermark = Timestamp{0};
}

void NativeSPathHandler::stop(QueryTerminationType, PipelineExecutionContext&)
{
    state->writable = {};
    state->scratch.reset();
    state->ready = {};
    state->store.deleteState();
}

namespace
{
/// Traced fixed-width access. The only runtime call here is for a new page.
template <typename T>
struct Rows
{
    val<Blocks<T>*> owner;
    val<AbstractBufferProvider*> provider;
    val<Block<T>*> directory = nullptr;
    U64 capacity = 0;

    void ensure(U64 index)
    {
        if (index == capacity)
        {
            directory = nautilus::invoke(
                +[](Blocks<T>* blocks, AbstractBufferProvider* buffers) { return blocks->grow(*buffers); }, owner, provider);
            capacity += blockSize;
        }
    }

    val<T*> at(U64 index)
    {
        auto block = directory + (index / blockSize);
        val<T*> base = block.get(&Block<T>::rows);
        return base + (index % blockSize);
    }
};

/// A fixed-width chained hash map over a shared NES bucket array. The ID
/// lives in the bucket or the preceding record's collision link. A miss
/// returns the zero slot, without allocating an empty map entry. Slot pointers
/// remain valid across PagedVector growth because old pages never move.
struct IdMap
{
    val<uint64_t*> buckets;
    U64 mask;
    U64 probes = 0;

    static U64 hash(U64 key)
    {
        key = (key ^ (key >> 30)) * U64{0xbf58476d1ce4e5b9ULL};
        key = (key ^ (key >> 27)) * U64{0x94d049bb133111ebULL};
        return key ^ (key >> 31);
    }

    template <typename Lookup, typename Matches>
    val<uint64_t*> slot(U64 key, const Lookup& lookup, const Matches& matches, size_t linkOffset)
    {
        ++probes;
        auto link = buckets + (hash(key) & mask);
        nautilus::region(
            "SPath.index",
            [&]
            {
                while (U64(*link) != 0)
                {
                    auto record = lookup(U64(*link));
                    if (matches(record))
                    {
                        break;
                    }
                    link = getMemberWithOffset<uint64_t>(record, linkOffset);
                }
            });
        return link;
    }
};

void copyInput(val<Input*> dst, val<Input*> src)
{
    dst.get(&Input::time) = U64(src.get(&Input::time));
    dst.get(&Input::src) = U32(src.get(&Input::src));
    dst.get(&Input::dst) = U32(src.get(&Input::dst));
    dst.get(&Input::label) = val<uint8_t>(src.get(&Input::label));
}

/// Stable bottom-up merge, only used for disorder within or between slices.
val<Input*> stableSort(val<Input*> rows, val<Input*> out, U64 size)
{
    for (U64 width = 1; width < size; width *= 2)
    {
        for (U64 first = 0; first < size; first += width * 2)
        {
            U64 mid = nautilus::select(first + width < size, first + width, size);
            U64 last = nautilus::select(mid + width < size, mid + width, size);
            U64 left = first;
            U64 right = mid;
            for (U64 k = first; k < last; ++k)
            {
                val<bool> takeLeft = right == last;
                if (right < last)
                {
                    if (left < mid)
                    {
                        takeLeft = U64((rows + left).get(&Input::time)) <= U64((rows + right).get(&Input::time));
                    }
                }
                const U64 selected = nautilus::select(takeLeft, left, right);
                copyInput(out + k, rows + selected);
                left += nautilus::select(takeLeft, U64{1}, U64{0});
                right += nautilus::select(takeLeft, U64{0}, U64{1});
            }
        }
        auto old = rows;
        rows = out;
        out = old;
    }
    return rows;
}

void gather(val<Window*> window, val<Input*> replay)
{
    U64 next = 0;
    val<Block<Input>*> input = window.get(&Window::input);
    U64 blocks = window.get(&Window::blockCount);
    for (U64 i = 0; i < blocks; ++i)
    {
        auto block = input + i;
        val<Input*> rows = block.get(&Block<Input>::rows);
        U64 count = block.get(&Block<Input>::count);
        for (U64 j = 0; j < count; ++j)
        {
            copyInput(replay + next, rows + j);
            ++next;
        }
    }
}

struct MaxHeap
{
    Rows<Pending> rows;
    U64 size = 0;
    U64 peak = 0;

    void put(U64 index, U64 id, U64 time)
    {
        auto item = rows.at(index);
        item.get(&Pending::id) = id;
        item.get(&Pending::time) = time;
    }

    void push(U64 id, U64 time)
    {
        rows.ensure(size);
        U64 pos = size;
        ++size;
        peak = nautilus::select(size > peak, size, peak);
        while (pos > 0)
        {
            U64 parent = (pos - 1) / 2;
            auto item = rows.at(parent);
            U64 priority = item.get(&Pending::time);
            if (priority >= time)
            {
                break;
            }
            put(pos, item.get(&Pending::id), priority);
            pos = parent;
        }
        put(pos, id, time);
    }

    void pop()
    {
        --size;
        auto last = rows.at(size);
        U64 id = last.get(&Pending::id);
        U64 time = last.get(&Pending::time);
        U64 pos = 0;
        while (pos * 2 + 1 < size)
        {
            U64 child = pos * 2 + 1;
            if (child + 1 < size)
            {
                if (U64(rows.at(child + 1).get(&Pending::time)) > U64(rows.at(child).get(&Pending::time)))
                {
                    ++child;
                }
            }
            auto item = rows.at(child);
            U64 priority = item.get(&Pending::time);
            if (priority <= time)
            {
                break;
            }
            put(pos, item.get(&Pending::id), priority);
            pos = child;
        }
        put(pos, id, time);
    }
};

U64 pairKey(U32 first, U32 second)
{
    return (static_cast<U64>(first) << 32) | static_cast<U64>(second);
}

/// A shared node store represents all trees. (root,vertex,state) identifies a
/// node. (vertex,state) heads a list of the trees containing that product node.
struct Forest
{
    const PathDFA& dfa;
    val<Arc*> arcs;
    IdMap adjacency;
    IdMap duplicates;
    IdMap reverse;
    IdMap members;
    Rows<PathNode> nodes;
    MaxHeap queue;
    U64 count = 0;
    U64 edgeCount = 0;
    U64 improvements = 0;

    Forest(const PathDFA& dfa, val<Window*> window, val<AbstractBufferProvider*> provider, val<uint64_t*> base, U64 slots)
        : dfa(dfa)
        , arcs(window.get(&Window::arcs))
        , adjacency{base, slots - 1}
        , duplicates{base + slots, slots - 1}
        , reverse{base + slots * 2, slots * 2 - 1}
        , members{base + slots * 4, slots * 2 - 1}
        , nodes{window.get(&Window::nodes), provider}
        , queue{{window.get(&Window::queue), provider}}
    {
    }

    val<uint64_t*> sourceSlot(U32 src)
    {
        return adjacency.slot(
            static_cast<U64>(src),
            [&](U64 id) { return arcs + (id - 1); },
            [&](val<Arc*> arc)
            {
                val<Input*> row = arc.get(&Arc::edge);
                return U32(row.get(&Input::src)) == src;
            },
            offsetof(Arc, sourceCollision));
    }

    val<uint64_t*> edgeSlot(U32 src, U32 dst, val<uint8_t> label)
    {
        return duplicates.slot(
            pairKey(src, dst) ^ (static_cast<U64>(label) * U64{0x9e3779b97f4a7c15ULL}),
            [&](U64 id) { return arcs + (id - 1); },
            [&](val<Arc*> arc)
            {
                val<Input*> row = arc.get(&Arc::edge);
                return (U32(row.get(&Input::src)) == src) && (U32(row.get(&Input::dst)) == dst)
                    && (val<uint8_t>(row.get(&Input::label)) == label);
            },
            offsetof(Arc, duplicateCollision));
    }

    val<uint64_t*> productSlot(U32 vertex, U32 state)
    {
        return reverse.slot(
            pairKey(vertex, state),
            [&](U64 id) { return nodes.at(id - 1); },
            [&](val<PathNode*> n) { return (U32(n.get(&PathNode::vertex)) == vertex) && (U32(n.get(&PathNode::state)) == state); },
            offsetof(PathNode, productCollision));
    }

    val<uint64_t*> memberSlot(U32 root, U32 vertex, U32 state)
    {
        return members.slot(
            pairKey(vertex, state) ^ (static_cast<U64>(root) * U64{0x9e3779b97f4a7c15ULL}),
            [&](U64 id) { return nodes.at(id - 1); },
            [&](val<PathNode*> n)
            {
                return (U32(n.get(&PathNode::root)) == root) && (U32(n.get(&PathNode::vertex)) == vertex)
                    && (U32(n.get(&PathNode::state)) == state);
            },
            offsetof(PathNode, memberCollision));
    }

    U32 transition(U32 state, val<uint8_t> label)
    {
        U32 dest = noState;
        for (const auto& t : nautilus::static_iterable(dfa.transitions))
        {
            dest = nautilus::select((state == t.from) && (label == t.label), U32{t.to}, dest);
        }
        return dest;
    }

    U64 append(U32 root, U32 vertex, U32 state, U64 parent, U64 time, U64 edgeTime)
    {
        auto head = productSlot(vertex, state);
        U64 old = *head;
        U64 collision = 0;
        if (old != 0)
        {
            // The new head takes the old head's position in the hash chain.
            collision = nodes.at(old - 1).get(&PathNode::productCollision);
        }
        nodes.ensure(count);
        auto node = nodes.at(count);
        node.get(&PathNode::root) = root;
        node.get(&PathNode::vertex) = vertex;
        node.get(&PathNode::state) = state;
        node.get(&PathNode::parent) = parent;
        node.get(&PathNode::time) = time;
        node.get(&PathNode::edgeTime) = edgeTime;
        node.get(&PathNode::nextInReverseIndex) = old;
        node.get(&PathNode::productCollision) = collision;
        node.get(&PathNode::memberCollision) = U64{0};
        ++count;
        *head = count;
        return count;
    }

    void relax(U64 parentId, val<Input*> arc, U32 state)
    {
        auto parent = nodes.at(parentId - 1);
        U32 root = parent.get(&PathNode::root);
        U32 dst = arc.get(&Input::dst);
        U64 edgeTime = arc.get(&Input::time);
        U64 inherited = parent.get(&PathNode::time);
        U64 time = nautilus::select(inherited < edgeTime, inherited, edgeTime);
        auto slot = memberSlot(root, dst, state);
        U64 id = *slot;
        val<bool> changed = false;
        if (id == 0)
        {
            id = append(root, dst, state, parentId, time, edgeTime);
            *slot = id;
            changed = true;
        }
        else
        {
            auto node = nodes.at(id - 1);
            if (time > U64(node.get(&PathNode::time)))
            {
                node.get(&PathNode::parent) = parentId;
                node.get(&PathNode::time) = time;
                node.get(&PathNode::edgeTime) = edgeTime;
                ++improvements;
                changed = true;
            }
        }
        // A terminal DFA node still belongs in the forest and in the output.
        // It has no successors and never needs to enter the heap.
        val<bool> outgoing = false;
        for (const auto& t : nautilus::static_iterable(dfa.transitions))
        {
            outgoing = outgoing || (state == t.from);
        }
        if (changed && outgoing)
        {
            nautilus::region("SPath.push", [&] { queue.push(id, time); });
        }
    }

    void expand()
    {
        while (queue.size > 0)
        {
            auto top = queue.rows.at(0);
            U64 id = top.get(&Pending::id);
            U64 priority = top.get(&Pending::time);
            nautilus::region("SPath.pop", [&] { queue.pop(); });
            auto node = nodes.at(id - 1);
            if (priority == U64(node.get(&PathNode::time)))
            {
                U32 vertex = node.get(&PathNode::vertex);
                U32 state = node.get(&PathNode::state);
                U64 link = *sourceSlot(vertex);
                while (link != 0)
                {
                    auto arc = arcs + (link - 1);
                    val<Input*> row = arc.get(&Arc::edge);
                    U32 dest = transition(state, row.get(&Input::label));
                    if (dest != noState)
                    {
                        nautilus::region("SPath.propagate", [&] { relax(id, row, dest); });
                    }
                    link = arc.get(&Arc::next);
                }
            }
        }
    }

    void insert(val<Input*> edge)
    {
        U32 src = edge.get(&Input::src);
        U32 dst = edge.get(&Input::dst);
        val<uint8_t> label = edge.get(&Input::label);

        // These comparisons unroll when the query is traced. For ab*c each
        // label selects exactly one source state. Other DFAs can reuse labels.
        U32 first = noState;
        U32 stop = 0;
        for (const auto& t : nautilus::static_iterable(dfa.transitions))
        {
            first = nautilus::select((label == t.label) && (first > t.from), U32{t.from}, first);
            stop = nautilus::select((label == t.label) && (stop <= t.from), U32{t.from + 1}, stop);
        }
        if (first == noState)
        {
            return;
        }

        auto seen = edgeSlot(src, dst, label);
        U64 existing = *seen;
        if (existing == 0)
        {
            auto head = sourceSlot(src);
            U64 old = *head;
            U64 collision = 0;
            if (old != 0)
            {
                collision = (arcs + (old - 1)).get(&Arc::sourceCollision);
            }
            auto arc = arcs + edgeCount;
            arc.get(&Arc::edge) = edge;
            arc.get(&Arc::next) = old;
            arc.get(&Arc::sourceCollision) = collision;
            arc.get(&Arc::duplicateCollision) = U64{0};
            ++edgeCount;
            *head = edgeCount;
            *seen = edgeCount;
        }
        else
        {
            // Redirect this window's adjacency entry, never mutate an input
            // that a later sliding window will also read.
            (arcs + (existing - 1)).get(&Arc::edge) = edge;
        }
        if (first == 0)
        {
            auto root = memberSlot(src, src, 0);
            if (U64(*root) == 0)
            {
                *root = append(src, src, 0, 0, Timestamp::INFINITE_VALUE, Timestamp::INFINITE_VALUE);
            }
        }
        for (U32 state = first; state < stop; ++state)
        {
            U32 dest = transition(state, label);
            if (dest != noState)
            {
                U64 id = *productSlot(src, state);
                while (id != 0)
                {
                    U64 next = nodes.at(id - 1).get(&PathNode::nextInReverseIndex);
                    nautilus::region("SPath.relax", [&] { relax(id, edge, dest); });
                    nautilus::region("SPath.expand", [&] { expand(); });
                    id = next;
                }
            }
        }
    }
};
}

NativeSPathPhysicalOperator::NativeSPathPhysicalOperator(OperatorHandlerId handlerId, PathDFA query)
    : handlerId(handlerId), dfa(std::move(query))
{
    if (!dfa.accepting || dfa.accepting >= dfa.states)
    {
        throw WindowingError("Expected one non-initial accepting S-PATH state");
    }
    std::set<std::pair<uint32_t, uint8_t>> seen;
    for (auto t : dfa.transitions)
    {
        if (t.from >= dfa.states || t.to >= dfa.states || !seen.emplace(t.from, t.label).second)
        {
            throw WindowingError("Invalid or ambiguous S-PATH transition");
        }
    }
}

void NativeSPathPhysicalOperator::setup(ExecutionContext& context, CompilationContext& compilation) const
{
    setupChild(context, compilation);
    nautilus::invoke(
        +[](OperatorHandler* handler, PipelineExecutionContext* pipeline) { handler->start(*pipeline); },
        context.getGlobalOperatorHandler(handlerId),
        context.pipelineContext);
}

void NativeSPathPhysicalOperator::open(ExecutionContext& context, RecordBuffer& buffer) const
{
    context.setLocalOperatorState(id, std::make_unique<InputCursor>(context.getGlobalOperatorHandler(handlerId)));
    openChild(context, buffer);
}

void NativeSPathPhysicalOperator::execute(ExecutionContext& context, Record& record) const
{
    auto& cursor = *static_cast<InputCursor*>(context.getLocalState(id));
    U64 time = record.read(ts).getRawValueAs<U64>();
    // The local cursor never survives a watermark advance. Its lower bound
    // includes the previous watermark, even partway through an existing slice.
    if (time < cursor.first || time >= cursor.last)
    {
        auto range = nautilus::invoke(
            +[](OperatorHandler* handler, AbstractBufferProvider* buffers, uint64_t stamp)
            { return static_cast<NativeSPathHandler*>(handler)->state->reserve(*buffers, stamp); },
            cursor.handler,
            context.pipelineMemoryProvider.bufferProvider,
            time);
        cursor.first = range.get(&Writable::first);
        cursor.last = range.get(&Writable::last);
        cursor.block = range.get(&Writable::block);
    }
    val<Input*> rows = cursor.block.get(&Block<Input>::rows);
    U64 pos = cursor.block.get(&Block<Input>::count);
    auto row = rows + pos;
    if (pos != 0)
    {
        if (time < U64((rows + (pos - 1)).get(&Input::time)))
        {
            cursor.block.get(&Block<Input>::ordered) = val<bool>{false};
        }
    }
    row.get(&Input::time) = time;
    row.get(&Input::src) = record.read(src).getRawValueAs<U32>();
    row.get(&Input::dst) = record.read(dst).getRawValueAs<U32>();
    row.get(&Input::label) = record.read(label).getRawValueAs<val<uint8_t>>();
    cursor.block.get(&Block<Input>::count) = pos + 1;
    if (pos + 1 == blockSize)
    {
        cursor.last = U64{0};
    }
}

void NativeSPathPhysicalOperator::close(ExecutionContext& context, RecordBuffer& buffer) const
{
    auto handler = context.getGlobalOperatorHandler(handlerId);
    auto provider = context.pipelineMemoryProvider.bufferProvider;
    U64 watermark = nautilus::invoke(
        +[](OperatorHandler* base, Timestamp stamp) { return static_cast<NativeSPathHandler*>(base)->state->advance(stamp); },
        handler,
        context.watermarkTs);
    context.watermarkTs = val<Timestamp>{watermark};
    auto nextWindow = [&]()
    {
        return nautilus::invoke(
            +[](OperatorHandler* base, AbstractBufferProvider* buffers)
            { return static_cast<NativeSPathHandler*>(base)->state->next(*buffers); },
            handler,
            provider);
    };
    for (auto window = nextWindow(); window != nullptr; window = nextWindow())
    {
        U64 size = window.get(&Window::size);
        val<Block<Input>*> input = window.get(&Window::input);
        U64 blocks = window.get(&Window::blockCount);
        if (!val<bool>(window.get(&Window::ordered)))
        {
            auto sorted = nautilus::invoke(
                +[](OperatorHandler* base, AbstractBufferProvider* buffers)
                { return static_cast<NativeSPathHandler*>(base)->state->scratch->sortSpace(*buffers); },
                handler,
                provider);
            val<Input*> rows = sorted.get(&Block<Input>::rows);
            val<Input*> temp = window.get(&Window::mergeBuffer);
            nautilus::region("SPath.gather", [&] { gather(window, rows); });
            nautilus::region("SPath.sort", [&] { sorted.get(&Block<Input>::rows) = stableSort(rows, temp, size); });
            input = sorted;
            blocks = U64{1};
        }
        Forest forest(dfa, window, provider, window.get(&Window::buckets), window.get(&Window::bucketCount));
        for (U64 i = 0; i < blocks; ++i)
        {
            auto block = input + i;
            val<Input*> rows = block.get(&Block<Input>::rows);
            U64 length = block.get(&Block<Input>::count);
            for (U64 j = 0; j < length; ++j)
            {
                auto row = rows + j;
                nautilus::region("SPath.insert", [&] { forest.insert(row); });
            }
        }
        U64 first = window.get(&Window::start);
        U64 last = window.get(&Window::end);
        for (U64 i = 0; i < forest.count; ++i)
        {
            auto node = forest.nodes.at(i);
            if (U32(node.get(&PathNode::state)) == dfa.accepting)
            {
                Record output;
                output.write(start, VarVal(first));
                output.write(end, VarVal(last));
                output.write(src, VarVal(U32(node.get(&PathNode::root))));
                output.write(dst, VarVal(U32(node.get(&PathNode::vertex))));
                executeChild(context, output);
            }
        }
        nautilus::invoke(
            +[](OperatorHandler* base, uint64_t count, uint64_t changes, uint64_t peak, uint64_t probes)
            {
                auto& state = *static_cast<NativeSPathHandler*>(base)->state;
                auto work = std::move(state.scratch);
                work->report(state.observer, count, changes, peak, probes);
            },
            handler,
            forest.count,
            forest.improvements,
            forest.queue.peak,
            forest.reverse.probes + forest.adjacency.probes + forest.members.probes + forest.duplicates.probes);
    }
    closeChild(context, buffer);
}

void NativeSPathPhysicalOperator::terminate(ExecutionContext& context) const
{
    terminateChild(context);
    nautilus::invoke(
        +[](OperatorHandler* handler, PipelineExecutionContext* pipeline) { handler->stop(QueryTerminationType::Graceful, *pipeline); },
        context.getGlobalOperatorHandler(handlerId),
        context.pipelineContext);
}

std::optional<PhysicalOperator> NativeSPathPhysicalOperator::getChild() const
{
    return child;
}

void NativeSPathPhysicalOperator::setChild(PhysicalOperator next)
{
    child = std::move(next);
}
}
