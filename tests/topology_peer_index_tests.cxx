#include <catch2/catch_test_macros.hpp>
#include "plugins/TopologyPeerIndex.h"

TEST_CASE("Single-socket pairing ranks each upstream service and channel independently")
{
    const std::string suffix = ":channel:out";
    std::vector<std::string> peers{"daq:TrgBuilder:TrgBuilder-0:channel:online-all"};
    const std::vector<std::string> services{"EB-drs4", "EB-gtr-l", "EB-gtr-r", "EB-hbd"};
    for (const auto& service : services) {
        for (int i = 0; i < 9; ++i) {
            peers.push_back("daq:" + service + ":" + service + "-" + std::to_string(i) + suffix);
        }
    }
    peers.push_back("daq:EB-hbd:EB-hbd-0:channel:monitor");
    std::sort(peers.begin(), peers.end());
    for (const auto& service : services) {
        const auto prefix = "daq:" + service + ":";
        for (int i = 0; i < 9; ++i) {
            const auto key = prefix + service + "-" + std::to_string(i) + suffix;
            const auto self = std::find(peers.begin(), peers.end(), key);
            REQUIRE(nestdaq::topology::pairedIndex(peers, self, prefix, suffix) == i);
        }
    }
    REQUIRE(nestdaq::topology::pairedIndex(peers, peers.end(), "daq:EB-hbd:", suffix) == -1);
}
