use chronos_mq::reorder::{Completion, ReorderBuffer};
use chronos_mq::storage::{LogOffset, PartitionId};
use criterion::{black_box, Criterion};
use std::collections::BTreeMap;

const WINDOW: usize = 1024;
const BATCHES: u64 = 200;

fn ev(seq: u64, gen: u64, c: Completion) -> chronos_mq::reorder::CompletionEvent {
    chronos_mq::reorder::CompletionEvent {
        sequence: seq,
        generation: gen,
        completion: c,
        producer: None,
        resp: None,
    }
}
fn completion(seq: u64) -> Completion {
    Completion {
        partition: PartitionId((seq % 4) as u32),
        visible_end: LogOffset(seq + 1),
    }
}

fn ring_in_order(c: &mut Criterion) {
    c.bench_function("ring_in_order", |b| {
        b.iter(|| {
            let mut buffer = ReorderBuffer::new(WINDOW, 0).unwrap();
            for batch in 0..BATCHES {
                let start = batch * WINDOW as u64;
                for seq in start..start + WINDOW as u64 {
                    let admission = buffer.try_admit(seq).unwrap();
                    buffer
                        .complete(ev(seq, admission.generation, completion(seq)))
                        .unwrap();
                    black_box(buffer.retire_next());
                }
            }
            black_box(buffer.outstanding());
        })
    });
}

fn btree_in_order(c: &mut Criterion) {
    c.bench_function("btree_in_order", |b| {
        b.iter(|| {
            let mut map: BTreeMap<u64, Completion> = BTreeMap::new();
            let mut next_retire = 0u64;
            for batch in 0..BATCHES {
                let start = batch * WINDOW as u64;
                for seq in start..start + WINDOW as u64 {
                    map.insert(seq, completion(seq));
                    while let Some((&first, _)) = map.first_key_value() {
                        if first != next_retire {
                            break;
                        }
                        let (_, done) = map.pop_first().unwrap();
                        black_box(done);
                        next_retire += 1;
                    }
                }
            }
            black_box(map.len());
        })
    });
}

fn ring_reverse_window(c: &mut Criterion) {
    c.bench_function("ring_reverse_window", |b| {
        b.iter(|| {
            let mut buffer = ReorderBuffer::new(WINDOW, 0).unwrap();
            for batch in 0..BATCHES {
                let start = batch * WINDOW as u64;
                let mut generations = Vec::with_capacity(WINDOW);
                for seq in start..start + WINDOW as u64 {
                    generations.push(buffer.try_admit(seq).unwrap().generation);
                }
                for offset in (0..WINDOW as u64).rev() {
                    let seq = start + offset;
                    buffer
                        .complete(ev(seq, generations[offset as usize], completion(seq)))
                        .unwrap();
                }
                for _ in 0..WINDOW {
                    black_box(buffer.retire_next());
                }
            }
            black_box(buffer.outstanding());
        })
    });
}

fn btree_reverse_window(c: &mut Criterion) {
    c.bench_function("btree_reverse_window", |b| {
        b.iter(|| {
            let mut map: BTreeMap<u64, Completion> = BTreeMap::new();
            let mut next_retire = 0u64;
            for batch in 0..BATCHES {
                let start = batch * WINDOW as u64;
                for offset in (0..WINDOW as u64).rev() {
                    map.insert(start + offset, completion(start + offset));
                }
                while let Some((&first, _)) = map.first_key_value() {
                    if first != next_retire {
                        break;
                    }
                    let (_, done) = map.pop_first().unwrap();
                    black_box(done);
                    next_retire += 1;
                }
            }
            black_box(map.len());
        })
    });
}

fn main() {
    let mut criterion = Criterion::default()
        .sample_size(10)
        .warm_up_time(std::time::Duration::from_secs(1))
        .measurement_time(std::time::Duration::from_secs(3));
    ring_in_order(&mut criterion);
    btree_in_order(&mut criterion);
    ring_reverse_window(&mut criterion);
    btree_reverse_window(&mut criterion);
}
