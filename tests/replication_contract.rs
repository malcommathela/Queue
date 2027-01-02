use qune::replication::{
    check_append, has_majority, is_up_to_date, load_vote_state, persist_vote_state,
    reconcile_append, votes_needed, LogId, VoteState,
};
use qune::storage::StorageError;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_dir(name: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let root = std::env::temp_dir().join(format!(
        "qune-replication-{name}-{}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    root
}

fn id(term: u64, index: u64) -> LogId {
    LogId { term, index }
}

#[test]
fn up_to_date_comparison_follows_term_then_index() {
    assert!(is_up_to_date(id(3, 1), id(2, 99)));
    assert!(!is_up_to_date(id(2, 99), id(3, 1)));
    assert!(is_up_to_date(id(2, 10), id(2, 9)));
    assert!(is_up_to_date(id(2, 9), id(2, 9)));
    assert!(!is_up_to_date(id(2, 8), id(2, 9)));
}

#[test]
fn majority_arithmetic() {
    assert_eq!(votes_needed(1), 1);
    assert_eq!(votes_needed(2), 2);
    assert_eq!(votes_needed(3), 2);
    assert_eq!(votes_needed(4), 3);
    assert_eq!(votes_needed(5), 3);
    assert!(has_majority(2, 3));
    assert!(!has_majority(1, 3));
    assert!(!has_majority(2, 4));
    assert!(!has_majority(0, 0));
}

#[test]
fn voter_grants_once_per_term_and_adopts_higher_terms() {
    let voter = VoteState::default();
    let own = id(3, 5);
    let (voter, granted) = voter.consider_vote(3, 7, id(3, 5), own);
    assert!(granted);
    assert_eq!(voter.current_term, 3);
    assert_eq!(voter.voted_for, Some(7));
    let (voter, granted) = voter.consider_vote(3, 8, id(3, 6), own);
    assert!(!granted);
    assert_eq!(voter.voted_for, Some(7));
    let (_, granted) = voter.consider_vote(2, 9, id(3, 99), own);
    assert!(!granted);
    let (voter, granted) = voter.consider_vote(4, 8, id(3, 4), own);
    assert!(!granted, "stale log candidate must not win");
    assert_eq!(voter.current_term, 4);
    assert_eq!(voter.voted_for, None);
    let (_, granted) = voter.consider_vote(4, 9, id(4, 1), own);
    assert!(granted);
}

#[test]
fn competing_candidates_only_up_to_date_candidate_gets_vote() {
    let voter = VoteState::default();
    let own = id(5, 10);
    let (voter, granted) = voter.consider_vote(5, 1, id(5, 9), own);
    assert!(!granted);
    let (_, granted) = voter.consider_vote(5, 2, id(5, 10), own);
    assert!(granted);
}

#[test]
fn append_check_reports_conflict_hint() {
    let log = [1u64, 1, 2, 2, 3];
    assert!(check_append(&log, 0, 0).is_ok());
    assert!(check_append(&log, 5, 3).is_ok());
    assert_eq!(check_append(&log, 6, 3), Err(5));
    assert_eq!(check_append(&log, 4, 9), Err(2));
    assert_eq!(check_append(&log, 3, 1), Err(2));
}

#[test]
fn reconcile_truncates_divergent_tail_and_rejects_stale_term() {
    let follower = [1u64, 1, 2, 4, 4];
    let out = reconcile_append(&follower, 5, 5, 3, 2, &[5, 5]).unwrap();
    assert_eq!(out, vec![1, 1, 2, 5, 5]);
    let stale = reconcile_append(&follower, 3, 5, 3, 2, &[3]);
    assert!(stale.is_err());
    let conflict = reconcile_append(&follower, 5, 5, 4, 9, &[5]);
    assert_eq!(conflict, Err(3));
    let extended = reconcile_append(&follower, 5, 5, 5, 4, &[5]).unwrap();
    assert_eq!(extended, vec![1, 1, 2, 4, 4, 5]);
}

#[test]
fn reconcile_preserves_matching_suffix_on_empty_and_prefix_appends() {
    let follower = [1u64, 1, 2, 2, 3];
    let out = reconcile_append(&follower, 5, 5, 3, 2, &[]).unwrap();
    assert_eq!(out, vec![1, 1, 2, 2, 3]);
    let out = reconcile_append(&follower, 5, 5, 3, 2, &[2, 3]).unwrap();
    assert_eq!(out, vec![1, 1, 2, 2, 3]);
    let out = reconcile_append(&follower, 5, 5, 3, 2, &[2, 9]).unwrap();
    assert_eq!(out, vec![1, 1, 2, 2, 9]);
    let out = reconcile_append(&follower, 5, 5, 1, 1, &[1]).unwrap();
    assert_eq!(out, vec![1, 1, 2, 2, 3]);
    let out = reconcile_append(&follower, 5, 5, 5, 3, &[4, 4]).unwrap();
    assert_eq!(out, vec![1, 1, 2, 2, 3, 4, 4]);
}

#[tokio::test]
async fn vote_state_persists_and_corruption_fails_closed() {
    let dir = temp_dir("vote-state");
    assert_eq!(load_vote_state(&dir).await.unwrap(), VoteState::default());
    let state = VoteState {
        current_term: 7,
        voted_for: Some(3),
    };
    persist_vote_state(&dir, &state).await.unwrap();
    assert_eq!(load_vote_state(&dir).await.unwrap(), state);
    let path = dir.join("vote-state.meta");
    let mut bytes = tokio::fs::read(&path).await.unwrap();
    bytes[3] ^= 0xFF;
    tokio::fs::write(&path, &bytes).await.unwrap();
    let err = load_vote_state(&dir).await.unwrap_err();
    assert!(matches!(err, StorageError::Corruption { .. }));
    let _ = std::fs::remove_dir_all(&dir);
}
