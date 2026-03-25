#include <iostream>
#include <thread>
#include <queue>
#include <mutex>
#include <chrono>
#include <atomic>
#include <new>

// --- Corrected Mutex Queue (Returns bool to match SPSC interface) ---
template <typename T>
class MutexQueue {
    std::queue<T> q;
    std::mutex mtx;
    const size_t max_size = 65536; // Give it a limit so it's a fair fight
public:
    bool push(const T& val) {
        std::lock_guard<std::mutex> lock(mtx);
        if (q.size() >= max_size) return false; 
        q.push(val);
        return true;
    }
    bool pop(T& val) {
        std::lock_guard<std::mutex> lock(mtx);
        if (q.empty()) return false;
        val = q.front();
        q.pop();
        return true;
    }
};

// --- Your SPSC Queue (Fixed Syntax) ---
template<typename T>
class SPSCQueue {
private:
#ifdef __cpp_lib_hardware_interference_size
    static constexpr size_t CacheLineSize = std::hardware_destructive_interference_size;
#else
    static constexpr size_t CacheLineSize = 64; 
#endif

    const size_t capacity;
    T* const buffer;

    alignas(CacheLineSize) std::atomic<size_t> head{0};
    alignas(CacheLineSize) std::atomic<size_t> tail{0};

public:
    explicit SPSCQueue(size_t size) : capacity(size + 1), buffer(new T[size + 1]) {}
    ~SPSCQueue() { delete[] buffer; }

    bool push(const T& item) {
        const size_t current_tail = tail.load(std::memory_order_relaxed);
        const size_t next_tail = (current_tail + 1) % capacity;
        if (next_tail == head.load(std::memory_order_acquire)) return false;

        buffer[current_tail] = item; 
        tail.store(next_tail, std::memory_order_release);
        return true;
    }

    bool pop(T& item) {
        size_t current_head = head.load(std::memory_order_relaxed);
        if (current_head == tail.load(std::memory_order_acquire)) return false;

        item = buffer[current_head];
        head.store((current_head + 1) % capacity, std::memory_order_release);
        return true; // Added missing return!
    }
};

// --- The Benchmark ---
template <typename QueueType>
void run_benchmark(const std::string& name, QueueType& q, int count) {
    auto start = std::chrono::high_resolution_clock::now();

    std::thread producer([&]() {
        for (int i = 0; i < count; ++i) {
            // Spin until push succeeds
            while (!q.push(i)) { /* busy wait */ }
        }
    });

    std::thread consumer([&]() {
        int val;
        for (int i = 0; i < count; ++i) {
            // Spin until pop succeeds
            while (!q.pop(val)) { /* busy wait */ }
        }
    });

    producer.join();
    consumer.join();

    auto end = std::chrono::high_resolution_clock::now();
    std::chrono::duration<double> diff = end - start;
    std::cout << name << " throughput: " << (count / diff.count() / 1e6) << " million ops/sec\n";
}

int main() {
    const int num_elements = 10'000'000;
    
    MutexQueue<int> m_q;
    run_benchmark("Mutex Queue", m_q, num_elements);

    SPSCQueue<int> s_q(65536);
    run_benchmark("SPSC Queue", s_q, num_elements);

    return 0;
}