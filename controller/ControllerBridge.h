#ifndef E16_CONTROLLER_BRIDGE_H
#define E16_CONTROLLER_BRIDGE_H

#include <boost/process.hpp>
#include <boost/property_tree/json_parser.hpp>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <functional>
#include <mutex>
#include <sstream>
#include <thread>

// Isolate readout and short job admission from the state-transition wait worker.
// The helper reads Redis/TrgText directly. No intermediate files are produced.
class ControllerBridge {
public:
    using Tree = boost::property_tree::ptree;
    using Send = std::function<void(unsigned int, const std::string&)>;
    ControllerBridge(Send send, std::string helper) : send_(std::move(send)), helper_(std::move(helper)), worker_([this] { work(); }) {}
    ~ControllerBridge() {
        { std::lock_guard<std::mutex> lock(mutex_); stopping_ = true; jobs_.clear(); }
        changed_.notify_one();
        worker_.join();
    }
    void queue(unsigned int id, Tree request) {
        std::lock_guard<std::mutex> lock(mutex_);
        const bool view = request.get<std::string>("action", "") == "view";
        if (view) {
            for (const auto& job : jobs_)
                if (job.first == id && job.second.get<std::string>("action", "") == "view") return;
        }
        if (jobs_.size() >= 32) {
            send_(id, "{\"type\":\"controller-result\",\"ok\":false,\"error\":\"Controller queue is full\"}");
            return;
        }
        if (request.get<std::string>("action", "") == "stop") jobs_.emplace_front(id, std::move(request));
        else jobs_.emplace_back(id, std::move(request));
        changed_.notify_one();
    }
private:
    std::string invoke(const Tree& request) {
        std::ostringstream json;
        boost::property_tree::write_json(json, request, false);
        const auto bytes = json.str();
        if (bytes.size() > 16384) throw std::runtime_error("Controller request too large");
        std::string hex;
        for (unsigned char c : bytes) { hex += "0123456789abcdef"[c >> 4]; hex += "0123456789abcdef"[c & 15]; }
        boost::process::ipstream output;
        boost::process::child child("/usr/bin/python3", helper_, hex,
                                   boost::process::std_in < boost::process::null,
                                   boost::process::std_out > output);
        std::string reply;
        bool tooLarge = false;
        std::thread reader([&] {
            char buffer[4096];
            while (output.read(buffer, sizeof(buffer)) || output.gcount()) {
                if (reply.size() + static_cast<size_t>(output.gcount()) <= 1024 * 1024)
                    reply.append(buffer, static_cast<size_t>(output.gcount()));
                else tooLarge = true;
            }
        });
        const bool finished = child.wait_for(std::chrono::seconds(8));
        if (!finished) { child.terminate(); child.wait(); }
        reader.join();
        if (!finished || child.exit_code() != 0 || tooLarge || reply.empty())
            throw std::runtime_error("Controller helper failed or timed out; inspect controller-boot.log");
        return reply;
    }
    void work() {
        while (true) {
            std::pair<unsigned int, Tree> job;
            {
                std::unique_lock<std::mutex> lock(mutex_);
                changed_.wait(lock, [this] { return stopping_ || !jobs_.empty(); });
                if (stopping_) return;
                job = std::move(jobs_.front()); jobs_.pop_front();
            }
            try { send_(job.first, invoke(job.second)); }
            catch (const std::exception& e) {
                Tree response;
                response.put("type", "controller-result");
                response.put("ok", false);
                response.put("request", job.second.get<std::string>("request", ""));
                response.put("error", e.what());
                std::ostringstream text;
                boost::property_tree::write_json(text, response, false);
                send_(job.first, text.str());
            }
        }
    }
    Send send_;
    std::string helper_;
    std::mutex mutex_;
    std::condition_variable changed_;
    std::deque<std::pair<unsigned int, Tree>> jobs_;
    bool stopping_{false};
    std::thread worker_;
};
#endif
