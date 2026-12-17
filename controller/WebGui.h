#ifndef WebGui_h
#define WebGui_h
#include "controller/ControllerBridge.h"

#include <functional>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <list>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

// #include <boost/json.hpp> boost.json with gcc8 has a bug
#include <boost/property_tree/ptree.hpp>

namespace sw::redis {
class Redis;
}

struct InstanceState {
    std::string state;
    std::string date;
};

struct ServiceState {
    std::map<std::string, InstanceState> instances;
    std::vector<int> counts;
    std::string date;
};

class WebGui {
public:
    using ProcessDataFunc    = std::function<void (unsigned int, const boost::property_tree::ptree&)>;
    explicit WebGui(const std::string& controllerHelper) {
        InitializeFunctionList();
        fControllerBridge = std::make_unique<ControllerBridge>([this](unsigned int id, const std::string& msg) { Send(id, msg); }, controllerHelper);
        fCommandThread = std::thread([this] { ProcessCommands(); });
    }
    WebGui(const WebGui &) = delete;
    WebGui& operator=(const WebGui &) = delete;
    ~WebGui() {
        fControllerBridge.reset();
        {
            std::lock_guard<std::mutex> lock{fCommandMutex};
            fCommandStopping = true;
            ++fCommandEpoch;
            fCommands.clear();
        }
        fCommandChanged.notify_one();
        fCommandThread.join();
        Send(0, "Disconnected.");
    }

    // add function to the list for ProcessData
    void AddFunction(const std::string& command, ProcessDataFunc f) {
        fFuncList.emplace(command, f);
    }
    void AddFunction(const std::unordered_map<std::string, ProcessDataFunc>& table) {
        fFuncList.insert(table.cbegin(), table.cend());
    }

    bool ConnectToRedis(std::string_view redisUri,
                        std::string_view commandChanenlName,
                        std::string_view separator);

    // read/write operation on redis and send the value to the web client
    void CopyLatestRunNumber(unsigned int connid);

    const std::string& GetChannelPrefix() const {
        return fChannelName;
    }
    const std::string& GetSeparator() const {
        return fSeparator;
    }
    std::shared_ptr<sw::redis::Redis> GetRedisClient() {
        return fClient;
    }

    void InitializeFunctionList();
    void ProcessData(unsigned int connid, const std::string& arg);

    // send message to the web client/clients
    void Send(unsigned int connid, const std::string& arg) {
        fSend(connid, arg);
    }

    // Send the list of the client's connection id
    void SendWebSocketIdList(const std::vector<std::pair<unsigned int, std::string>> &v);

    void SetPollIntervalMS(uint64_t t) {
        fPollIntervalMS = t;
    }
    void SetPostRunCommand(std::string_view value) {
        fPostRunCommand = value.data();
    }
    void SetPostStopCommand(std::string_view value) {
        fPostStopCommand = value.data();
    }
    void SetPreRunCommand(std::string_view value) {
        fPreRunCommand = value.data();
    }
    void SetPreStopCommand(std::string_view value) {
        fPreStopCommand = value.data();
    }
    void SetSendFunction(std::function<void (unsigned int, const std::string&)> f) {
        fSend = f;
    }
    void SetTerminateFunction(std::function<void (void)> f) {
        fTerminate = f;
    }

    // terminate this webgui daq controller
    void Terminate() {
        fTerminate();
    }

private:
    // increment operation on redis and send the result to the web client
    void IncrementRunNumber(unsigned int connid);
    void PollState();
    void ProcessExpiredKey(std::string_view key);
    // read operation on redis (and send the returned value to the web client)
    void ReadCommandChannel(unsigned int connid);
    void ReadLatestRunNumber(unsigned int connid);
    void ReadRunNumber(unsigned int connid);
    void RedisGet(unsigned int connid, const boost::property_tree::ptree &arg);
    void RedisIncr(unsigned int connid, const boost::property_tree::ptree &arg);
    // send command via redis pub/sub channels
    void RedisPublishDaqCommand(unsigned int connid, const boost::property_tree::ptree& arg);
    void QueueCommand(unsigned int connid, const boost::property_tree::ptree& arg);
    void CancelCommands();
    void ProcessCommands();
    void CheckCommand();
    void PublishCommand(const std::string& message);
    void RedisSet(unsigned int connid, const boost::property_tree::ptree& arg);
    void ExecuteScript(unsigned int connid, const boost::property_tree::ptree& arg);
    void WriteLog(unsigned int connid, const boost::property_tree::ptree& arg);
    void SendStateSummary(const std::map<std::string, ServiceState> &summaryTable);
    void SubscribeToRedisPubSub();
    void Wait(const std::unordered_set<std::string> &services, const std::unordered_set<std::string> &instances, const std::vector<std::string> &waitStateTargets);
    void Wait(const std::vector<std::string> &keys, const std::vector<std::string> &waitStateTargets);

    struct PendingCommand {
        unsigned int connid;
        boost::property_tree::ptree argument;
        uint64_t epoch;
    };
    std::mutex fCommandMutex;
    std::condition_variable fCommandChanged;
    std::deque<PendingCommand> fCommands;
    uint64_t fCommandEpoch{0};
    uint64_t fExecutingEpoch{0}; // Used only by the command worker.
    bool fCommandStopping{false};
    std::thread fCommandThread;
    std::unique_ptr<ControllerBridge> fControllerBridge;
    std::mutex fMutex;
    std::unordered_map<std::string, ProcessDataFunc> fFuncList;

    std::function<void (unsigned int, const std::string&)> fSend;
    std::function<void (void)> fTerminate;

    std::string fPreRunCommand;
    std::string fPostRunCommand;
    std::string fPreStopCommand;
    std::string fPostStopCommand;

    // for redis client
    std::string fSeparator;
    std::string fChannelName;
    std::shared_ptr<sw::redis::Redis> fClient;

    std::string fRedisKeyEventChannelName;
    std::thread fRedisPubSubListenThread;
    std::thread fStatePollThread;
    uint64_t fPollIntervalMS{0};

    bool fRecreateTS;
};

#endif
