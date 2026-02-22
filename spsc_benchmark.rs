use std::sync::Arc; //gives shared ownership of the buffer
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::Instant;
use std::hint::{black_box, spin_loop};

const QUEUE_CAPACITY: usize = 1 << 16;
const MASK: usize = QUEUE_CAPACITY - 1;
const NUM_MESSAGES: usize = 1 << 24;
const PRODUCER_WORK: usize = 20;
const CONSUMER_WORK: usize = 20;

#[derive(Copy, Clone)] //to allow copy instead of move when passing or returning from function
struct Message {
    value: u64,
}

#[repr(align(64))] //this is to force head and tail to be on different cache lines to avoid false sharing
struct CachePadded<T>(T);

struct SpscBuffer {
    slots: Box<[Message]>, //heap allocated array
    head: CachePadded<AtomicUsize>,
    tail: CachePadded<AtomicUsize>,
}

pub struct Producer {
    buffer: Arc<SpscBuffer>,
    head_index: usize,
    tail_cache: usize, //locally cached tail value to avoid unnecessary atomic loads
}

pub struct Consumer {
    buffer: Arc<SpscBuffer>,
    tail_index: usize,
    head_cache: usize,
}

//both producer and consumer must be sharing the buffer thru arc

impl Producer {
    #[inline(always)]
    fn push(&mut self, msg: Message) {
        let next = (self.head_index + 1) & MASK;
        if next == self.tail_cache {
            while next == {
                self.tail_cache = self.buffer.tail.0.load(Ordering::Acquire);
                self.tail_cache
            } {
                spin_loop();
            }
        }

        unsafe {
            let ptr = self.buffer.slots.as_ptr() as *mut Message;
            ptr.add(self.head_index).write(msg);
        }

        self.buffer.head.0.store(next, Ordering::Release);
        self.head_index = next;
    }
}

impl Consumer {
    #[inline(always)]
    fn pop(&mut self) -> Message {
        if self.tail_index == self.head_cache {
            while self.tail_index == {
                self.head_cache = self.buffer.head.0.load(Ordering::Acquire);
                self.head_cache
            } {
                spin_loop();
            }
        }

        let msg = unsafe {
            let ptr = self.buffer.slots.as_ptr();
            ptr.add(self.tail_index).read()
        };

        let next = (self.tail_index + 1) & MASK;
        self.buffer.tail.0.store(next, Ordering::Release);
        self.tail_index = next;
        msg
    }
}

fn make_spsc(capacity: usize) -> (Producer, Consumer) {
    let buffer = Arc::new(SpscBuffer {
        slots: vec![Message { value: 0 }; capacity].into_boxed_slice(),
        head: CachePadded(AtomicUsize::new(0)),
        tail: CachePadded(AtomicUsize::new(0)),
    });

    let producer = Producer {
        buffer: Arc::clone(&buffer),
        head_index: 0,
        tail_cache: 0,
    };

    let consumer = Consumer {
        buffer,
        tail_index: 0,
        head_cache: 0,
    };

    (producer, consumer)
}

fn do_work(mut x: u64, iters: usize) -> u64 {
    for _ in 0..iters {
        x = x.wrapping_mul(1664525).wrapping_add(1013904223);
    }
    black_box(x)
}

fn main() {
    println!("SPSC Benchmark (C)");
    println!("Messages: {}", NUM_MESSAGES);
    println!("Queue size: {}", QUEUE_CAPACITY);

    let (mut producer, mut consumer) = make_spsc(QUEUE_CAPACITY);

    for i in 0..100_000 {
        black_box(do_work(i as u64, 5));
    }

    let start = Instant::now();

    let consumer_handle = thread::spawn(move || {
        let mut local_sum: u64 = 0;
        for _ in 0..NUM_MESSAGES {
            let msg = consumer.pop();
            local_sum = local_sum.wrapping_add(do_work(msg.value, CONSUMER_WORK));
        }
        local_sum
    });

    for i in 0..NUM_MESSAGES {
        let val = do_work(i as u64, PRODUCER_WORK);
        producer.push(Message { value: val });
    }

    let consumer_sum = consumer_handle.join().unwrap();
    let elapsed = start.elapsed().as_secs_f64();
    let throughput = NUM_MESSAGES as f64 / elapsed;

    println!("Time: {:.3} sec", elapsed);
    println!("Throughput: {:.0} msgs/sec\n\n", throughput);
    println!("Sink: {}", consumer_sum);
}