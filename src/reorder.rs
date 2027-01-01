use crate::storage::{LogOffset, PartitionId};
use std::fmt;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Completion {
    pub partition: PartitionId,
    pub visible_end: LogOffset,
}

#[derive(Debug)]
pub struct CompletionEvent {
    pub sequence: u64,
    pub generation: u64,
    pub completion: Completion,
    /// Producer identity carried alongside (v2 dedup); not part of the
    /// slot state — the coordinator pairs it with the retired sequence.
    pub producer: Option<(u16, u64)>,
    pub resp: Option<tokio::sync::oneshot::Sender<crate::commit::IngressAck>>,
    pub payload: Option<(Vec<u8>, Vec<u8>)>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Admission {
    pub generation: u64,
}

#[derive(Debug)]
pub struct Retired {
    pub sequence: u64,
    pub completion: Completion,
    pub producer: Option<(u16, u64)>,
    pub resp: Option<tokio::sync::oneshot::Sender<crate::commit::IngressAck>>,
    pub payload: Option<(Vec<u8>, Vec<u8>)>,
    /// Set by replication when the state machine reports this produce as
    /// already applied (duplicate). Coordinator acks use it to return
    /// ACK_DUPLICATE instead of ACK_COMMITTED after failover, when the
    /// local ingress dedup store was seeded behind the replicated log.
    pub duplicate: bool,
}

#[derive(Debug)]
pub enum ReorderError {
    InvalidCapacity,
    WindowFull {
        sequence: u64,
        base_sequence: u64,
    },
    DuplicateAdmission {
        sequence: u64,
        expected: u64,
    },
    AdmissionGap {
        sequence: u64,
        expected: u64,
    },
    DuplicateCompletion {
        sequence: u64,
    },
    StaleCompletion {
        sequence: u64,
    },
    GenerationMismatch {
        sequence: u64,
        expected_generation: u64,
        found_generation: u64,
    },
    SequenceMismatch {
        sequence: u64,
        slot_sequence: u64,
    },
    SequenceExhausted,
    MissingCompletions {
        next_to_retire: u64,
        outstanding: usize,
    },
}

impl fmt::Display for ReorderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidCapacity => write!(f, "reorder capacity must be non-zero"),
            Self::WindowFull { sequence, base_sequence } => {
                write!(f, "sequence {sequence} outside outstanding window starting at {base_sequence}")
            }
            Self::DuplicateAdmission { sequence, expected } => {
                write!(f, "duplicate admission of sequence {sequence}, expected {expected}")
            }
            Self::AdmissionGap { sequence, expected } => {
                write!(f, "admission of sequence {sequence} skips expected sequence {expected}")
            }
            Self::DuplicateCompletion { sequence } => write!(f, "duplicate completion for sequence {sequence}"),
            Self::StaleCompletion { sequence } => write!(f, "stale completion for sequence {sequence}"),
            Self::GenerationMismatch { sequence, expected_generation, found_generation } => write!(
                f,
                "generation mismatch for sequence {sequence}: slot holds {expected_generation}, completion carried {found_generation}"
            ),
            Self::SequenceMismatch { sequence, slot_sequence } => {
                write!(f, "sequence {sequence} does not match slot sequence {slot_sequence}")
            }
            Self::SequenceExhausted => write!(f, "producer sequence space exhausted"),
            Self::MissingCompletions { next_to_retire, outstanding } => {
                write!(f, "{outstanding} completions missing, next to retire is {next_to_retire}")
            }
        }
    }
}

impl std::error::Error for ReorderError {}

#[derive(Debug)]
enum SlotState {
    Empty,
    Pending,
    Completed(CompletionEvent),
}

#[derive(Debug)]
struct Slot {
    sequence: u64,
    generation: u64,
    state: SlotState,
}

impl Slot {
    fn empty() -> Self {
        Self {
            sequence: 0,
            generation: 0,
            state: SlotState::Empty,
        }
    }
}

pub struct ReorderBuffer {
    slots: Vec<Slot>,
    capacity: usize,
    base_sequence: u64,
    next_admission: Option<u64>,
    outstanding: usize,
    exhausted: bool,
}

impl ReorderBuffer {
    pub fn new(capacity: usize, start_sequence: u64) -> Result<Self, ReorderError> {
        if capacity == 0 {
            return Err(ReorderError::InvalidCapacity);
        }
        Ok(Self {
            slots: (0..capacity).map(|_| Slot::empty()).collect(),
            capacity,
            base_sequence: start_sequence,
            next_admission: None,
            outstanding: 0,
            exhausted: false,
        })
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn outstanding(&self) -> usize {
        self.outstanding
    }

    pub fn next_to_retire(&self) -> u64 {
        self.base_sequence
    }

    pub fn is_exhausted(&self) -> bool {
        self.exhausted
    }

    fn slot_index(&self, sequence: u64) -> usize {
        (sequence % self.capacity as u64) as usize
    }

    pub fn try_admit(&mut self, sequence: u64) -> Result<Admission, ReorderError> {
        if self.exhausted {
            return Err(ReorderError::SequenceExhausted);
        }
        let expected = self.next_admission.unwrap_or(self.base_sequence);
        if sequence < expected {
            return Err(ReorderError::DuplicateAdmission { sequence, expected });
        }
        if sequence > expected {
            return Err(ReorderError::AdmissionGap { sequence, expected });
        }
        if sequence - self.base_sequence >= self.capacity as u64 {
            return Err(ReorderError::WindowFull {
                sequence,
                base_sequence: self.base_sequence,
            });
        }
        let index = self.slot_index(sequence);
        if !matches!(self.slots[index].state, SlotState::Empty) {
            return Err(ReorderError::WindowFull {
                sequence,
                base_sequence: self.base_sequence,
            });
        }
        let generation = sequence / self.capacity as u64;
        self.slots[index] = Slot {
            sequence,
            generation,
            state: SlotState::Pending,
        };
        self.outstanding += 1;
        if sequence == u64::MAX {
            self.exhausted = true;
            self.next_admission = None;
        } else {
            self.next_admission = Some(sequence + 1);
        }
        Ok(Admission { generation })
    }

    pub fn complete(&mut self, event: CompletionEvent) -> Result<(), ReorderError> {
        let sequence = event.sequence;
        let generation = event.generation;
        let index = self.slot_index(sequence);
        let slot = &mut self.slots[index];
        match slot.state {
            SlotState::Empty => Err(ReorderError::StaleCompletion { sequence }),
            SlotState::Completed(_) => Err(ReorderError::DuplicateCompletion { sequence }),
            SlotState::Pending => {
                if slot.sequence != sequence {
                    return Err(ReorderError::SequenceMismatch {
                        sequence,
                        slot_sequence: slot.sequence,
                    });
                }
                if slot.generation != generation {
                    return Err(ReorderError::GenerationMismatch {
                        sequence,
                        expected_generation: slot.generation,
                        found_generation: generation,
                    });
                }
                slot.state = SlotState::Completed(event);
                Ok(())
            }
        }
    }

    pub fn retire_next(&mut self) -> Option<Retired> {
        let sequence = self.base_sequence;
        let index = self.slot_index(sequence);
        let slot = &mut self.slots[index];
        if slot.sequence != sequence {
            return None;
        }
        if !matches!(slot.state, SlotState::Completed(_)) {
            return None;
        }
        let SlotState::Completed(event) = std::mem::replace(&mut slot.state, SlotState::Empty)
        else {
            unreachable!("checked Completed above");
        };
        self.outstanding = self.outstanding.saturating_sub(1);
        if sequence == u64::MAX {
            self.exhausted = true;
        } else {
            self.base_sequence = sequence + 1;
        }
        Some(Retired {
            sequence,
            completion: event.completion,
            producer: event.producer,
            resp: event.resp,
            payload: event.payload,
            duplicate: false,
        })
    }

    pub fn finish(&self) -> Result<(), ReorderError> {
        if self.outstanding == 0 {
            Ok(())
        } else {
            Err(ReorderError::MissingCompletions {
                next_to_retire: self.base_sequence,
                outstanding: self.outstanding,
            })
        }
    }
}
