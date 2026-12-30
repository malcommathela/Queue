use chronos_mq::reorder::{Completion, ReorderBuffer, ReorderError};
use chronos_mq::storage::{LogOffset, PartitionId};
use std::sync::{Arc, Mutex};

fn ev(seq: u64, gen: u64, c: Completion) -> chronos_mq::reorder::CompletionEvent {
    chronos_mq::reorder::CompletionEvent {
        sequence: seq,
        generation: gen,
        completion: c,
        producer: None,
        resp: None,
    }
}
fn completion(partition: u32, end: u64) -> Completion {
    Completion {
        partition: PartitionId(partition),
        visible_end: LogOffset(end),
    }
}

#[test]
fn in_order_completion_retires_contiguously() {
    let mut buffer = ReorderBuffer::new(4, 0).unwrap();
    for seq in 0..4 {
        let admission = buffer.try_admit(seq).unwrap();
        assert_eq!(admission.generation, seq / 4);
        buffer
            .complete(ev(
                seq,
                admission.generation,
                completion(seq as u32, seq + 1),
            ))
            .unwrap();
        let retired = buffer.retire_next().unwrap();
        assert_eq!(retired.sequence, seq);
        assert_eq!(retired.completion.visible_end, LogOffset(seq + 1));
    }
    assert_eq!(buffer.outstanding(), 0);
    assert_eq!(buffer.next_to_retire(), 4);
    buffer.finish().unwrap();
}

#[test]
fn out_of_order_completion_retires_only_contiguous_prefix() {
    let mut buffer = ReorderBuffer::new(8, 10).unwrap();
    let mut generations = Vec::new();
    for seq in 10..14 {
        generations.push(buffer.try_admit(seq).unwrap().generation);
    }
    buffer
        .complete(ev(12, generations[2], completion(2, 3)))
        .unwrap();
    buffer
        .complete(ev(13, generations[3], completion(3, 4)))
        .unwrap();
    assert!(buffer.retire_next().is_none());
    buffer
        .complete(ev(11, generations[1], completion(1, 2)))
        .unwrap();
    assert!(
        buffer.retire_next().is_none(),
        "gap at 10 must block retirement"
    );
    buffer
        .complete(ev(10, generations[0], completion(0, 1)))
        .unwrap();
    let retired: Vec<u64> = std::iter::from_fn(|| buffer.retire_next())
        .map(|r| r.sequence)
        .collect();
    assert_eq!(retired, vec![10, 11, 12, 13]);
    buffer.finish().unwrap();
}

#[test]
fn duplicate_and_stale_completions_rejected() {
    let mut buffer = ReorderBuffer::new(4, 0).unwrap();
    let gen = buffer.try_admit(0).unwrap().generation;
    buffer.complete(ev(0, gen, completion(0, 1))).unwrap();
    assert!(matches!(
        buffer.complete(ev(0, gen, completion(0, 1))),
        Err(ReorderError::DuplicateCompletion { .. })
    ));
    assert_eq!(buffer.retire_next().unwrap().sequence, 0);
    assert!(
        matches!(
            buffer.complete(ev(0, gen, completion(0, 1))),
            Err(ReorderError::StaleCompletion { .. })
        ),
        "retired sequence is stale"
    );
    let gen4 = buffer.try_admit(1).unwrap().generation;
    let _ = gen4;
    buffer.try_admit(2).unwrap();
    buffer.try_admit(3).unwrap();
    let gen4 = buffer.try_admit(4).unwrap().generation;
    assert_eq!(gen4, 1, "slot for sequence 0 is reused with generation 1");
    assert!(
        matches!(
            buffer.complete(ev(4, 0, completion(0, 9))),
            Err(ReorderError::GenerationMismatch {
                found_generation: 0,
                ..
            })
        ),
        "stale generation from previous slot occupant must be rejected"
    );
    buffer.complete(ev(4, gen4, completion(0, 9))).unwrap();
}

#[test]
fn admission_gap_duplicate_and_window_boundaries() {
    let mut buffer = ReorderBuffer::new(3, 5).unwrap();
    assert!(matches!(
        buffer.try_admit(6),
        Err(ReorderError::AdmissionGap {
            sequence: 6,
            expected: 5
        })
    ));
    buffer.try_admit(5).unwrap();
    assert!(matches!(
        buffer.try_admit(5),
        Err(ReorderError::DuplicateAdmission { .. })
    ));
    buffer.try_admit(6).unwrap();
    buffer.try_admit(7).unwrap();
    assert!(matches!(
        buffer.try_admit(8),
        Err(ReorderError::WindowFull {
            sequence: 8,
            base_sequence: 5
        })
    ));
    assert_eq!(buffer.outstanding(), 3);
    let gen5 = 5 / 3;
    buffer.complete(ev(5, gen5, completion(0, 1))).unwrap();
    assert_eq!(buffer.retire_next().unwrap().sequence, 5);
    buffer.try_admit(8).unwrap();
    assert_eq!(buffer.outstanding(), 3);
}

#[test]
fn long_running_gap_blocks_and_window_recovers() {
    let mut buffer = ReorderBuffer::new(4, 0).unwrap();
    let mut gens = Vec::new();
    for seq in 0..4 {
        gens.push(buffer.try_admit(seq).unwrap().generation);
    }
    for seq in (1..4).rev() {
        buffer
            .complete(ev(seq, gens[seq as usize], completion(0, seq + 1)))
            .unwrap();
    }
    assert!(matches!(
        buffer.try_admit(4),
        Err(ReorderError::WindowFull { .. })
    ));
    assert!(buffer.retire_next().is_none());
    buffer.complete(ev(0, gens[0], completion(0, 1))).unwrap();
    let retired: Vec<u64> = std::iter::from_fn(|| buffer.retire_next())
        .map(|r| r.sequence)
        .collect();
    assert_eq!(retired, vec![0, 1, 2, 3]);
    buffer.try_admit(4).unwrap();
    assert!(buffer.finish().is_err(), "outstanding admissions remain");
}

#[test]
fn sequence_exhaustion_at_u64_max() {
    let start = u64::MAX - 1;
    let mut buffer = ReorderBuffer::new(4, start).unwrap();
    let g1 = buffer.try_admit(u64::MAX - 1).unwrap().generation;
    let g2 = buffer.try_admit(u64::MAX).unwrap().generation;
    assert!(matches!(
        buffer.try_admit(0),
        Err(ReorderError::SequenceExhausted)
    ));
    buffer
        .complete(ev(u64::MAX - 1, g1, completion(0, 1)))
        .unwrap();
    buffer.complete(ev(u64::MAX, g2, completion(0, 2))).unwrap();
    assert_eq!(buffer.retire_next().unwrap().sequence, u64::MAX - 1);
    assert_eq!(buffer.retire_next().unwrap().sequence, u64::MAX);
    assert!(buffer.is_exhausted());
    buffer.finish().unwrap();
}

#[test]
fn zero_capacity_rejected() {
    assert!(matches!(
        ReorderBuffer::new(0, 0),
        Err(ReorderError::InvalidCapacity)
    ));
}

#[test]
fn concurrent_completion_publication() {
    let buffer = Arc::new(Mutex::new(ReorderBuffer::new(64, 0).unwrap()));
    let mut generations = Vec::new();
    {
        let mut guard = buffer.lock().unwrap();
        for seq in 0..64 {
            generations.push(guard.try_admit(seq).unwrap().generation);
        }
    }
    let mut handles = Vec::new();
    for chunk in 0..4u64 {
        let shared = buffer.clone();
        let gens = generations.clone();
        handles.push(std::thread::spawn(move || {
            for seq in (chunk * 16)..((chunk + 1) * 16) {
                shared
                    .lock()
                    .unwrap()
                    .complete(ev(seq, gens[seq as usize], completion(0, seq + 1)))
                    .unwrap();
            }
        }));
    }
    for handle in handles {
        handle.join().unwrap();
    }
    let mut guard = buffer.lock().unwrap();
    let retired: Vec<u64> = std::iter::from_fn(|| guard.retire_next())
        .map(|r| r.sequence)
        .collect();
    assert_eq!(retired, (0..64).collect::<Vec<u64>>());
    guard.finish().unwrap();
}

#[test]
fn completion_for_never_admitted_sequence_is_stale() {
    let mut buffer = ReorderBuffer::new(4, 100).unwrap();
    assert!(matches!(
        buffer.complete(ev(100, 25, completion(0, 1))),
        Err(ReorderError::StaleCompletion { .. })
    ));
    assert!(matches!(
        buffer.complete(ev(999, 0, completion(0, 1))),
        Err(ReorderError::StaleCompletion { .. })
    ));
}
