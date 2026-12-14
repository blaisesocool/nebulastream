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

#include <AdaSPath.hpp>

#include <algorithm>
#include <stdexcept>

// Keep ADA's macros and global types out of the engine headers.
#include <S-PATH.h>

namespace NES::SPath
{
Matches recompute(std::vector<Edge> edges)
{
    // ADA stores times as unsigned int and uses MAX_INT for the root.
    // Rank the distinct times so that even epoch milliseconds preserve
    // ordering and ties. Only reachability is returned.
    std::stable_sort(edges.begin(), edges.end(), [](const Edge& a, const Edge& b) { return a.ts < b.ts; });

    constexpr int query = 5; // ab*c
    FiniteStateAutomaton automaton(query, {'a', 'b', 'c'});
    streaming_graph graph(automaton.getInitialTransitionLabels());
    Sink sink;
    S_PATH matcher(automaton, graph, sink);

    long long id = 0;
    unsigned int time = 0;
    uint64_t previous = 0;
    for (const auto& edge : edges)
    {
        if (time == 0 || edge.ts != previous)
        {
            if (time == MAX_INT)
            {
                throw std::overflow_error("Too many distinct timestamps for ADA S-PATH");
            }
            ++time;
            previous = edge.ts;
        }
        // As in ADA, make the edge visible to graph expansion before insertion.
        // NebulaStream already selected this window, so nothing expires here.
        graph.insert_edge(++id, edge.src, edge.dst, edge.label, time, MAX_INT);
        matcher.insert_edge(edge.src, edge.dst, edge.label, time);
    }

    // Sink exports occurrences only to files. ADA's public forest has one
    // node per (destination, state) in each source tree. Query 5 has one
    // accepting state, so each accepted pair occurs exactly once.
    Matches matches;
    const auto finalState = static_cast<unsigned int>(*automaton.finalStates.begin());
    for (const auto& [key, tree] : matcher.forests)
    {
        if (const auto it = tree->node_map.find(finalState); it != tree->node_map.end())
        {
            for (const auto& [dst, node] : it->second->index)
            {
                matches.emplace_back(tree->root->node_ID, dst);
            }
        }
    }
    if (matches.size() != static_cast<size_t>(sink.getResultSetSize()))
    {
        throw std::logic_error("ADA forest and sink disagree on the number of matching pairs");
    }
    return matches;
}
}
