int main(){
    std::thread t_led(led_task);
    std::thread t_counter(counter_task);
    std:: thread t_logger(logger_task);

    //run simulation for 6 seconds
    std::this_thread::sleep_for (std::chrono::seconds(6));

    running=false;

    queue_cv.notify_all();

    t_led.join();
    t_counter.join();
    t_logger.join();

    return 0;
}