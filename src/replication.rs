use crate::storage::{crc32, StorageError};
use std::path::{Path, PathBuf};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct LogId {
    pub term: u64,
    pub index: u64,
}

pub fn is_up_to_date(candidate: LogId, voter: LogId) -> bool {
    candidate.term > voter.term || (candidate.term == voter.term && candidate.index >= voter.index)
}

pub fn votes_needed(total_voters: u64) -> u64 {
    total_voters / 2 + 1
}

pub fn has_majority(granted: u64, total_voters: u64) -> bool {
    total_voters > 0 && granted >= votes_needed(total_voters)
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct VoteState {
    pub current_term: u64,
    pub voted_for: Option<u64>,
}

impl VoteState {
    pub fn consider_vote(
        &self,
        term: u64,
        candidate_id: u64,
        candidate_last: LogId,
        own_last: LogId,
    ) -> (Self, bool) {
        if term < self.current_term {
            return (*self, false);
        }
        let mut next = *self;
        if term > self.current_term {
            next.current_term = term;
            next.voted_for = None;
        }
        let eligible = is_up_to_date(candidate_last, own_last);
        let available = next.voted_for.is_none() || next.voted_for == Some(candidate_id);
        if eligible && available {
            next.voted_for = Some(candidate_id);
            (next, true)
        } else {
            (next, false)
        }
    }
}

pub fn check_append(follower_terms: &[u64], prev_index: u64, prev_term: u64) -> Result<(), u64> {
    if prev_index == 0 {
        return Ok(());
    }
    let len = follower_terms.len() as u64;
    if prev_index > len {
        return Err(len);
    }
    let actual = follower_terms[(prev_index - 1) as usize];
    if actual != prev_term {
        let mut hint = prev_index;
        while hint > 1 && follower_terms[(hint - 2) as usize] == actual {
            hint -= 1;
        }
        return Err(hint - 1);
    }
    Ok(())
}

pub fn reconcile_append(
    follower_terms: &[u64],
    leader_term: u64,
    current_term: u64,
    prev_index: u64,
    prev_term: u64,
    new_terms: &[u64],
) -> Result<Vec<u64>, u64> {
    if leader_term < current_term {
        return Err(follower_terms.len() as u64);
    }
    check_append(follower_terms, prev_index, prev_term)?;
    // Raft log-matching: keep prefix through prev_index, keep existing
    // entries whose terms match the incoming batch (empty heartbeat or
    // delayed matching append must not truncate a valid suffix).
    // Truncate only at the first conflicting term, then append rest.
    let mut out: Vec<u64> = follower_terms[..prev_index as usize].to_vec();
    let mut diverged = false;
    for (i, term) in new_terms.iter().enumerate() {
        let pos = prev_index as usize + i;
        if pos < follower_terms.len() && follower_terms[pos] == *term {
            out.push(*term);
            continue;
        }
        out.extend_from_slice(&new_terms[i..]);
        diverged = true;
        break;
    }
    if !diverged {
        // Batch fully matched (or empty): preserve any suffix beyond it.
        let covered = prev_index as usize + new_terms.len();
        if covered < follower_terms.len() {
            out.extend_from_slice(&follower_terms[covered..]);
        }
    }
    Ok(out)
}

pub const VOTE_STATE_FILE: &str = "vote-state.meta";
const VOTE_STATE_VERSION: u8 = 1;
const VOTE_STATE_BYTES: usize = 1 + 8 + 1 + 8 + 4;

fn encode_vote_state(state: &VoteState) -> [u8; VOTE_STATE_BYTES] {
    let mut out = [0u8; VOTE_STATE_BYTES];
    out[0] = VOTE_STATE_VERSION;
    out[1..9].copy_from_slice(&state.current_term.to_be_bytes());
    match state.voted_for {
        None => {
            out[9] = 0;
        }
        Some(voter) => {
            out[9] = 1;
            out[10..18].copy_from_slice(&voter.to_be_bytes());
        }
    }
    let crc = crc32(&out[..18]);
    out[18..22].copy_from_slice(&crc.to_be_bytes());
    out
}

fn decode_vote_state(bytes: &[u8], path: &Path) -> Result<VoteState, StorageError> {
    if bytes.len() != VOTE_STATE_BYTES {
        return Err(StorageError::Corruption {
            path: path.to_path_buf(),
            byte_offset: 0,
            reason: "vote state has invalid length",
        });
    }
    if bytes[0] != VOTE_STATE_VERSION {
        return Err(StorageError::UnsupportedVersion {
            path: path.to_path_buf(),
            byte_offset: 0,
            found: bytes[0],
        });
    }
    let stored_crc = u32::from_be_bytes(bytes[18..22].try_into().unwrap());
    if crc32(&bytes[..18]) != stored_crc {
        return Err(StorageError::Corruption {
            path: path.to_path_buf(),
            byte_offset: 0,
            reason: "vote state crc32 mismatch",
        });
    }
    let voted_for = match bytes[9] {
        0 => None,
        1 => Some(u64::from_be_bytes(bytes[10..18].try_into().unwrap())),
        _ => {
            return Err(StorageError::Corruption {
                path: path.to_path_buf(),
                byte_offset: 9,
                reason: "vote state voted_for flag invalid",
            })
        }
    };
    Ok(VoteState {
        current_term: u64::from_be_bytes(bytes[1..9].try_into().unwrap()),
        voted_for,
    })
}

pub async fn load_vote_state(dir: &Path) -> Result<VoteState, StorageError> {
    let path = dir.join(VOTE_STATE_FILE);
    match tokio::fs::read(&path).await {
        Ok(bytes) => decode_vote_state(&bytes, &path),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(VoteState::default()),
        Err(e) => Err(e.into()),
    }
}

pub async fn persist_vote_state(dir: &Path, state: &VoteState) -> Result<(), StorageError> {
    tokio::fs::create_dir_all(dir).await?;
    let bytes = encode_vote_state(state);
    static VOTE_TMP_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let tmp_path = dir.join(format!(
        "vote-state.meta.tmp-{}-{}",
        std::process::id(),
        VOTE_TMP_COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    ));
    {
        use tokio::io::AsyncWriteExt;
        let mut file = tokio::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp_path)
            .await?;
        file.write_all(&bytes).await?;
        file.sync_all().await?;
    }
    tokio::fs::rename(&tmp_path, dir.join(VOTE_STATE_FILE)).await?;
    crate::storage::sync_parent_dir(dir).await?;
    Ok(())
}

pub fn vote_state_path(dir: &Path) -> PathBuf {
    dir.join(VOTE_STATE_FILE)
}
