#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <stdatomic.h>
#include <pthread.h>
#include <time.h>

#ifndef CACHELINE_SIZE
#define CACHELINE_SIZE 64 //to avoid false sharing
#endif


#define QUEUE_CAPACITY (1 << 16)
#define NUM_MESSAGES   (1 << 24)
#define PRODUCER_WORK  20
#define CONSUMER_WORK  20

/*
Message Payload: what each packet is really consist of
*/
typedef struct {
    uint64_t value;
} message_t;

/*
Circular buffer storage
(lock-free to avoid usage of mutexe)
*/
typedef struct {
    message_t buffer[QUEUE_CAPACITY]; //actual memory to store

    _Alignas(CACHELINE_SIZE) atomic_size_t tail; //made atomic as shared between the two threads, and aligned to cache line to avoid cache bouncing
    _Alignas(CACHELINE_SIZE) size_t head; //actually no need to align head
    /*
    one important note that only tail is made atomic to prevent load and wrie reordering as this may cause the producer to write in the same place of another data
    no need for this for head as when consumer reads head if instructions were ordered no actual issue will happen as the consumer will try again in the next cycle if the buffer was empty
    
    */
} spsc_queue_t;

static spsc_queue_t queue;


static inline int queue_push(spsc_queue_t* q, message_t msg) {
    size_t head = q->head;
    size_t next = (head + 1) & (QUEUE_CAPACITY - 1); //this is equivalent to mod but faster

    size_t tail = atomic_load_explicit(&q->tail, memory_order_acquire); //to read the latets version of tail
    if (next == tail)
        return 0; //no empty slots

    q->buffer[head] = msg;
    q->head = next;
    return 1;
}

static inline int queue_pop(spsc_queue_t* q, message_t* out) {
    size_t tail = atomic_load_explicit(&q->tail, memory_order_relaxed);
    if (tail == q->head)
        return 0; // empty

    *out = q->buffer[tail];
    atomic_store_explicit(&q->tail,(tail + 1) & (QUEUE_CAPACITY - 1),memory_order_release);

    return 1;
}

//some fake work load
static inline uint64_t do_work(uint64_t x, int iters) {
    for (int i = 0; i < iters; i++) {
        x = x * 1664525u + 1013904223u;
    }
    return x;
}

//time measurement
static double now_sec() {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec + ts.tv_nsec * 1e-9;
}

// consumer thread:
static volatile uint64_t global_sink = 0;

void* consumer_thread(void* arg) {
    (void)arg;

    message_t msg;
    uint64_t local_sum = 0;

    size_t received = 0;
    while (received < NUM_MESSAGES) {
        if (queue_pop(&queue, &msg)) {
            uint64_t v = do_work(msg.value, CONSUMER_WORK);
            local_sum += v;
            received++;
        }
    }

    global_sink = local_sum; // prevent optimization
    return NULL;
}

// =====================
// Main benchmark
// =====================
int main() {
    printf("SPSC Benchmark (C)\n");
    printf("Messages: %d\n", NUM_MESSAGES);
    printf("Queue size: %d\n", QUEUE_CAPACITY);

    atomic_init(&queue.tail, 0);
    queue.head = 0;

    pthread_t consumer;
    pthread_create(&consumer, NULL, consumer_thread, NULL);

    // warmup
    for (int i = 0; i < 100000; i++) {
        do_work(i, 5);
    }

    double start = now_sec();

    // producer loop
    for (size_t i = 0; i < NUM_MESSAGES; i++) {
        message_t msg;
        msg.value = do_work(i, PRODUCER_WORK);

        while (!queue_push(&queue, msg)) {
            // busy wait (high perf)
        }
    }

    pthread_join(consumer, NULL); //wait for consumer till finishing

    double end = now_sec();

    double elapsed = end - start;
    double throughput = NUM_MESSAGES / elapsed;

    printf("Time: %.3f sec\n", elapsed);
    printf("Throughput: %.0f msgs/sec\n\n\n", throughput);

    // this is dummy but to avoid the compiler from removing the fake work
    printf("Sink: %llu\n", (unsigned long long)global_sink);

    return 0;
}