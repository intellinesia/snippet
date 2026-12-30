use super::tests::{columns, group_in, open, post};
use crate::coordination::Store;
use std::sync::Barrier;

fn race(mark: bool) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snippet.db");
    let poster = Store::open(&path).unwrap();
    let group = group_in(&poster, &["a", "b"]);
    let reader = Store::open(&path).unwrap();
    let mode: String = reader
        .with_connection(|c| c.query_row("PRAGMA journal_mode", [], |r| r.get(0)))
        .unwrap();
    assert_eq!(mode, "wal");
    for n in 1..=100 {
        post(&poster, &group, ("agent", "a"), &format!("seed {n}"));
    }
    if mark {
        open(&reader, &group, "b", 1, 100);
    }
    let gate = Barrier::new(2);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            gate.wait();
            for n in 1..=100 {
                let (_, sequence) = post(&poster, &group, ("agent", "a"), &format!("racing {n}"));
                assert_eq!(sequence, 100 + n);
            }
        });
        gate.wait();
        for n in 1..=100 {
            if mark {
                let moved = reader
                    .mark_group_read_through("b", &group, n, false)
                    .unwrap();
                assert!(moved.moved);
                assert_eq!(moved.marked, 1);
            } else {
                open(&reader, &group, "b", 1, n);
            }
        }
    });
    drop(reader);
    drop(poster);
    let db = Store::open(&path).unwrap();
    let read = if mark { 100 } else { 0 };
    assert_eq!(columns(&db, &group, "b"), (Some(read), Some(100)));
    let unread = db.group_unread("b", &Default::default()).unwrap();
    assert_eq!(unread.len(), 1);
    assert_eq!(
        (unread[0].posts, unread[0].opened, unread[0].newest_sequence),
        if mark { (100, 0, 200) } else { (200, 100, 200) }
    );
}

#[test]
fn paging_and_marking_while_posts_land_misses_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snippet.db");
    let poster = Store::open(&path).unwrap();
    let group = group_in(&poster, &["a", "b"]);
    let reader = Store::open(&path).unwrap();
    let mut read = Vec::new();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            for n in 1..=100 {
                post(&poster, &group, ("agent", "a"), &format!("racing {n}"));
            }
        });
        while read.len() < 100 {
            let page = reader.group_unread_page("b", &group, 0, 7, 10_000).unwrap();
            let Some(last) = page.posts.last().map(|e| e.sequence) else {
                std::thread::yield_now();
                continue;
            };
            open(&reader, &group, "b", page.after + 1, last);
            let mark = reader
                .mark_group_read_through("b", &group, last, false)
                .unwrap();
            assert_eq!((mark.marked, mark.skipped), (page.posts.len(), 0));
            read.extend(page.posts.iter().map(|e| e.sequence));
        }
    });
    assert_eq!(read, (1..=100).collect::<Vec<_>>());
}

#[test]
fn posts_and_note_group_opened_survive_wal_write_pressure() {
    race(false);
}

#[test]
fn posts_and_forward_read_marks_survive_wal_write_pressure() {
    race(true);
}
