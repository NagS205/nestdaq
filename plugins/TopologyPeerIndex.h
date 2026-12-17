#pragma once

#include <algorithm>
#include <string>
#include <vector>

namespace nestdaq::topology {

// Several independent services can share a single bind socket. Pair each
// connect endpoint with the same ordinal in the sorted list of bind peers.
inline int pairedIndex(const std::vector<std::string>& neighbors,
                       std::vector<std::string>::const_iterator self,
                       const std::string& servicePrefix, const std::string& channelSuffix)
{
    if (self == neighbors.end()) {
        return -1;
    }
    return static_cast<int>(std::count_if(neighbors.begin(), self, [&](const auto& key) {
        return key.compare(0, servicePrefix.size(), servicePrefix) == 0 &&
               key.size() >= channelSuffix.size() &&
               key.compare(key.size() - channelSuffix.size(), channelSuffix.size(), channelSuffix) == 0;
    }));
}

} // namespace nestdaq::topology
