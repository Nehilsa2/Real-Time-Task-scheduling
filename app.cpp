#include <iostream>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <queue>
#include <chrono>
#include <string>
#include <atomic>
#include<vector>

constexpr int PRIO_LED = 1;
constexpr int PRIO_COUNTER = 2;
constexpr int PRIO_LOGGER = 3;


struct SensorData
{
    std::string source;
    int value;
};

std::mutex print_mutex;
std::mutex queue_mutex;
std::condition_variable queue_cv;
std::queue<std::pair<std::string,int>> data_queue; 
std::atomic<bool> running{true};
std::atomic<int> highest_priority_requested{0};
std::chrono::steady_clock::time_point start_time;

//count ms since start
long long timestamp_ms() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(steady_clock::now() - start_time).count();
}

//log the event details
void log_event(int priority,const std::string &task,const std::string &msg){
    std::lock_guard<std::mutex>lk(print_mutex);
    std::cout << "[" << timestamp_ms() << " ms]"
              << "[P" << priority << "]"
              << "[" << task << "] "
              << msg << std::endl;

}

inline void check_preempt(int my_prio) {
    // if a higher-priority task has requested the CPU, yield briefly
    while (highest_priority_requested.load() > my_prio && running.load()) {
        std::this_thread::yield();
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}


void led_task() {
    const int my_prio = PRIO_LED;
    while (running.load()) {
        check_preempt(my_prio);
        log_event(my_prio, "LED", "ON");
        std::this_thread::sleep_for(std::chrono::milliseconds(300));

        check_preempt(my_prio);
        log_event(my_prio, "LED", "OFF");
        std::this_thread::sleep_for(std::chrono::milliseconds(700)); 
    }
}

void counter_task() {
    const int my_prio = PRIO_COUNTER;
    int value = 0;
    while (running.load()) {
        check_preempt(my_prio);
        value++;
        {
            std::lock_guard<std::mutex> qlk(queue_mutex);
            data_queue.push({"Counter", value});
        }
        queue_cv.notify_one(); // wake logger
        log_event(my_prio, "Counter", "Produced value " + std::to_string(value));
        std::this_thread::sleep_for(std::chrono::milliseconds(150)); 
    }
}

void logger_task() {
    const int my_prio = PRIO_LOGGER;
    while (running.load()) {
        std::unique_lock<std::mutex> qlk(queue_mutex);
        // wait until queue has data or we are stopping
        queue_cv.wait(qlk, [] { return !data_queue.empty() || !running.load(); });

        // pull everything into a local buffer quickly (minimize lock hold)
        std::vector<std::pair<std::string,int>> local_items;
        while (!data_queue.empty()) {
            local_items.push_back(data_queue.front());
            data_queue.pop();
        }
        qlk.unlock();

        if (local_items.empty()) continue;

        // indicate high priority processing requested
        highest_priority_requested.store(my_prio);

        for (auto &it : local_items) {
            log_event(my_prio, "Logger", "Processing value " + std::to_string(it.second) +
                                        " from " + it.first);
            // simulate processing time
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }

        // done processing -> clear request
        highest_priority_requested.store(0);
    }
}

int main() {
    // set time origin
    start_time = std::chrono::steady_clock::now();

    // start threads
    std::thread t_led(led_task);
    std::thread t_counter(counter_task);
    std::thread t_logger(logger_task);

    // run simulation for 8 seconds
    std::this_thread::sleep_for(std::chrono::seconds(8));
    running.store(false);
    queue_cv.notify_all(); // wake logger if waiting

    // join threads
    t_led.join();
    t_counter.join();
    t_logger.join();

    log_event(0, "Main", "Simulation ended");
    return 0;
}