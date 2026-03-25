#include <vector>
#include <atomic>
//For std::hardware_destructive_interference_size for C++ 17
//Problem -> Cache lines have 64 bytes in them, If the head and the tail of the queue are on the same cache line, then the producer and consumer threads will be contending for the same cache line, even though they are operating on different variables 
//Conflict -> When the Producer updates the Tail, it marks the entire cache line as dirty, this invalidates the cache line for the Consumer threads. So when the consumer wants to read from the head, they must get the value from the ram instead of the cache, which is much slower. This is called false sharing and it can significantly degrade performance in concurrent programs.
//Solution -> This library uses padding to ensure that the head and tail are on different cache lines, this eliminates false sharing and allows the producer and consumer threads to operate independently without contention.
#include <new>
//Has Smart Pointers, which we will use to manage the memory of our queue
//Has std::align  which we will use to ensure that our memory is properly aligned for the types we are storing in our queue
//Smart pointers are preferred over raw pointers for automatic clean up
//Raw Pointers are used for pre-allocation and continous memory management, which is crucial for the performance of our lock-free queue. We will use raw pointers to manage the memory of our queue, but we will wrap them in smart pointers to ensure that they are properly cleaned up when the queue is destroyed. This way we can have the performance benefits of raw pointers while still ensuring that we don't have memory leaks.
#include <memory> 

template<typename T>
class SPSCQueue {
private:

//Allows for checking if the cache line size is defined in the current C++ standard, if it is not defined, we will use a default value of 64 bytes, which is the most common cache line size on modern CPUs. This ensures that our queue is properly aligned for optimal performance, even if the C++ standard does not provide a way to check the cache line size. By using this approach, we can ensure that our lock-free queue is optimized for performance regardless of the C++ standard being used.
#ifdef __cpp_lib_hardware_interference_size
    static constexpr size_t CacheLineSize = std::hardware_destructive_interference_size;

#else
    static constexpr size_t CacheLineSize = 64; // Fallback to 64 bytes if not defined
#endif


    const size_t capacity;

    //Pointer itself is const (can't be changed to point to a different location but the T value can be changed)
    //Const Pointer
    //The pointer to the buffer will never change, so the complier can make more optimizations 
    T* const buffer;

    //Head is 8 Bytes
    //This prevents the False Sharing issue where the producer and consumer threads are contending for the same cache line, even though they are operating on different variables. By aligning the head and tail to different cache lines, we can eliminate false sharing and allow the producer and consumer threads to operate independently without contention.
    //alignas tells the complier to start this variable on a address with a multiple of 64 (CachineLineSize) 
    
    //ie. head could have a memory address of 0 and tail could have a memory address of 64, this way when the producer updates the tail, it marks the cache line at address 64 as dirty, but the consumer can still read from the head at address 0 without any contention. This is crucial for the performance of our lock-free queue, as it allows the producer and consumer threads to operate independently without contention.
    alignas(CacheLineSize) std::atomic<size_t> head{0};

    //Tail is 8 Bytes
    alignas(CacheLineSize) std::atomic<size_t> tail{0};

    

public:
    //Everything on the right hand side is the member initialization list which is used to initialize the member variables of the class. The member initialization list is more efficient than assigning values to the member variables in the constructor body, as it allows for direct initialization of the member variables rather than default construction followed by assignment. In this case, we are initializing the capacity and buffer member variables using the member initialization list, which ensures that they are properly initialized before any other code in the constructor body is executed. This is especially important for the buffer, as it is a raw pointer that needs to be allocated with the correct size and alignment for optimal performance.
    explicit SPSCQueue(size_t size): capacity (size + 1), //The +1 allows use to tell if the queue is empty of full. If the size is 10 and the theres 10 elements in the list, head = tail and dont know if its full or empty. We sack 1 "empty" element to ensure we don't need a count variable to handle this sitatuon 
    //Count variable would take up memory and the threads would need to update the variable, leading to thread contention and more cpu instructions 
    
    
    //This is rlly our Queue, theres size + 1 space here, we need to initalize the variables in the buffer in the member list as this is the only way to set values for a const as we can't do this in the constructor because then, we would modifying 
    buffer (new T[capacity]) {}

    ~SPSCQueue (){
        delete[] buffer;
    }


    bool push(const T& item){
        //Single Producer is the only one adding to the tail, this value won't be stale, we know where the tail is 
        //CPU Pipelines = Fetch, Decode, Execute and Writeback. For strong atomic like the default seq_cst, the CPU Stalls and ensures that all other cores agree on the statement of its thread's memory. By using memory_order_relaxed, its like speeding on the highway, no cops, just go,go,go
        //CPU writes to Memory Buffer, Memory buffer flushes to RAM at some point, other CPU cores read from RAM and update their cache, but with relaxed memory order, we don't care about the order of these operations, we just want to ensure that the producer and consumer threads can operate independently without contention. This allows for much higher performance in our lock-free queue, as it eliminates the need for expensive memory fences and allows the producer and consumer threads to operate at their own pace without waiting for each other.
        //Relaxed says, move to ram whenever, we don't care about the order of operations, 
        const size_t current_tail = tail.load(std::memory_order_relaxed);
    
        //Mod turns a linear address space into a circular one 
        //ie (1 + 1) % 5 = 2, but (4+ 1) % 5 = 0  

        //IN HPC situations, we make the capacity a power of 2, which allows for Bitwise AND 
        const size_t next_tail = (current_tail + 1) % capacity;
    
        //If the queue is full 
        //memory_order_acquire means we slow down and wait to get the most up to date value for this variable 
        if (next_tail  == head.load(std::memory_order_acquire)) {
            return false; // Queue is full
        }

        buffer[current_tail] = item; //The currentTail is index which is empty 

        //Release means anything above can't be moved below this line, this ensures that the item is fully written to the buffer before we update the tail, which is crucial for the correctness of our lock-free queue. By using memory_order_release, we ensure that all previous writes (the item being added to the buffer) are visible to other threads (the consumer thread) before we update the tail, which allows the consumer thread to see the new item when it reads from the buffer. This is essential for the correct operation of our lock-free queue, as it ensures that the producer and consumer threads can operate independently without contention while still maintaining the integrity of the data in the queue.

        //store-release and load-acquire work in pairs and must be done on the same atomic variable 
        tail.store(next_tail, std::memory_order_release);

        return true;
    };

    //We don't return the value in SPSC Queue, we pass in a reference to a variable that we want to store the value
    // If we return by value (a large object), the complier can't do Return Value Optimization (RVO) so the cpu has to copy the data twice
    //We also do an exception safety check, in our case, we provide a landing pad for the head. If the result = buffer[h] line fails, the head index hasn't changed so the data is find in the queue
    bool pop(T& item) {
        size_t current_head  = head.load(std::memory_order_relaxed);

        if (current_head == tail.load(std::memory_order_acquire)) {
            return false; // Queue is empty
        }

        item = buffer[current_head];
        
        head.store((current_head + 1) % capacity, std::memory_order_release); //Move the head forward, this is the landing pad for the head, if the result = buffer[h] line fails, the head index hasn't changed so the data is find in the queue
        
        return true;

    }
};