//! What every store of jobs must do. The same checks run on memory, on the scripts against the fake, and on a Redis.

use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, SystemTime},
};

use pravel::BoxFuture;

use crate::{
    backend::{AddOutcome, Claim, End, Ending, Lapsed, NewJob, QueueBackend},
    queue::{Backoff, JobCounts},
};

/// The lock of the attempts in these checks.
pub(crate) const LOCK: Duration = Duration::from_millis(400);

/// Moves the time of a store.
pub(crate) trait TestClock {
    /// Lets `time` pass.
    fn advance(&self, time: Duration) -> BoxFuture<'_, ()>;
}

/// A store with its clock, and a queue that no other check uses.
pub(crate) struct Case<'a> {
    pub(crate) store: &'a dyn QueueBackend,
    pub(crate) clock: &'a dyn TestClock,
    pub(crate) queue: String,
}

/// Returns the next number for a call of `take`.
pub(crate) fn call() -> u64 {
    static LAST: AtomicU64 = AtomicU64::new(0);
    LAST.fetch_add(1, Ordering::SeqCst) + 1
}

/// Returns a job with the defaults of `JobOptions`.
pub(crate) fn job(id: &str) -> NewJob {
    NewJob {
        id: id.to_owned(),
        data: format!("\"{id}\""),
        attempts: 1,
        backoff: Backoff::None,
        priority: 0,
        delay: Duration::ZERO,
        keep: Duration::from_secs(3600),
    }
}

/// Returns the end of an attempt that failed with attempts left.
fn retry(after: Duration) -> End {
    End::Retry {
        after,
        error: "no".to_owned(),
    }
}

impl Case<'_> {
    /// Adds a job. Returns whether it is new.
    pub(crate) async fn add(&self, job: NewJob) -> bool {
        self.store.add(&self.queue, job).await.unwrap().is_new
    }

    /// Takes up to `count` jobs as worker `w`, whose tokens are `prefix` and a number from 0.
    pub(crate) async fn take(&self, count: usize, prefix: &str) -> Vec<Claim> {
        let tokens = (0..count).map(|n| format!("{prefix}{n}")).collect();
        let taken = self
            .store
            .take(&self.queue, "w", Vec::new(), call(), tokens, LOCK);
        taken.await.unwrap().jobs
    }

    /// Takes up to `count` jobs and returns their ids.
    pub(crate) async fn ids(&self, count: usize, prefix: &str) -> Vec<String> {
        let jobs = self.take(count, prefix).await.into_iter();
        jobs.map(|job| job.id).collect()
    }

    /// Ends an attempt.
    pub(crate) async fn finish(&self, id: &str, token: &str, end: End) -> bool {
        let done = self.store.finish(&self.queue, id, token, end, LOCK);
        done.await.unwrap()
    }

    /// Ends attempts, each an id with its token, and takes up to `count` jobs in the same step. Returns what was ended,
    /// and the ids of the jobs.
    pub(crate) async fn end_and_take(
        &self,
        ends: &[(&str, &str, End)],
        count: usize,
        prefix: &str,
    ) -> (Vec<bool>, Vec<String>) {
        let ends = ends.iter().map(|(id, token, end)| Ending {
            id: (*id).to_owned(),
            token: (*token).to_owned(),
            end: end.clone(),
        });
        let tokens = (0..count).map(|n| format!("{prefix}{n}")).collect();
        let taken = self
            .store
            .take(&self.queue, "w", ends.collect(), call(), tokens, LOCK);
        let taken = taken.await.unwrap();
        let ids = taken.jobs.into_iter().map(|job| job.id);
        (taken.ended, ids.collect())
    }

    /// Looks for lapsed jobs, of which one stall is allowed. Returns id and whether it failed.
    pub(crate) async fn recover(&self) -> Vec<(String, bool)> {
        let lapsed = self.store.recover(&self.queue, 1).await.unwrap();
        let pair = |Lapsed { id, failed }| (id, failed);
        lapsed.into_iter().map(pair).collect()
    }

    /// Returns the numbers of waiting, delayed, active and failed jobs.
    pub(crate) async fn counts(&self) -> [u64; 4] {
        let JobCounts {
            waiting,
            delayed,
            active,
            failed,
            ..
        } = self.store.counts(&self.queue).await.unwrap();
        [waiting, delayed, active, failed]
    }

    /// QU-2: an id is taken in every state of its job, and free after removal and after `keep_completed`.
    async fn ids_are_unique(&self) {
        let keep = Duration::from_millis(300);
        let first = || NewJob { keep, ..job("a") };
        assert!(self.add(first()).await);
        assert!(
            !self
                .add(NewJob {
                    priority: 9,
                    ..first()
                })
                .await,
            "waiting"
        );
        let claim = self.take(1, "t").await.remove(0);
        assert_eq!((claim.data.as_str(), claim.attempt), ("\"a\"", 1));
        assert!(!self.add(first()).await, "active");
        assert!(self.finish("a", "t0", End::Completed).await);
        assert_eq!(self.counts().await, [0; 4]);
        assert!(!self.add(first()).await, "completed");
        self.clock.advance(keep).await;
        assert!(self.add(first()).await, "after keep_completed");
        assert!(self.store.remove(&self.queue, "a").await.unwrap());
        assert!(!self.store.remove(&self.queue, "a").await.unwrap());
        assert!(self.add(first()).await, "after remove");
        self.take(1, "u").await;
        assert!(
            !self.store.remove(&self.queue, "a").await.unwrap(),
            "active"
        );
        let error = "bad".to_owned();
        assert!(self.finish("a", "u0", End::Failed { error }).await);
        self.clock.advance(keep * 2).await;
        assert!(!self.add(first()).await, "a failed job keeps its id");
        assert!(self.store.remove(&self.queue, "a").await.unwrap());
        // QU-14: with zero, the id is free at once.
        let keep = Duration::ZERO;
        assert!(self.add(NewJob { keep, ..job("b") }).await);
        self.take(1, "v").await;
        assert!(self.finish("b", "v0", End::Completed).await);
        assert!(self.add(job("b")).await);
    }

    /// QU-4: priority first, then the order of adding, which a repeated and a delayed job keep.
    async fn jobs_run_in_order(&self) {
        let delay = Duration::from_millis(200);
        self.add(NewJob {
            delay,
            ..job("early")
        })
        .await;
        for (id, priority) in [
            ("low", 255),
            ("b", 1),
            ("c", 1),
            ("first", 0),
            ("low2", 255),
        ] {
            self.add(NewJob {
                priority,
                ..job(id)
            })
            .await;
        }
        assert_eq!(self.ids(2, "a").await, ["first", "b"]);
        assert!(self.finish("b", "a1", retry(Duration::ZERO)).await);
        self.clock.advance(delay).await;
        assert_eq!(self.ids(9, "b").await, ["early", "b", "c", "low", "low2"]);
    }

    /// QU-5: a delayed job is not taken early, and an idle worker learns when it is due.
    async fn delays_are_kept(&self) {
        let delay = Duration::from_millis(500);
        self.add(NewJob { delay, ..job("a") }).await;
        assert_eq!(self.counts().await, [0, 1, 0, 0]);
        self.wait_is_woken("a delayed job").await;
        let taken = |token: &str| {
            self.store.take(
                &self.queue,
                "w",
                Vec::new(),
                call(),
                vec![token.to_owned()],
                LOCK,
            )
        };
        let early = taken("t").await.unwrap();
        assert!(early.jobs.is_empty());
        let due = early.next_due.unwrap();
        assert!(due <= delay && due > Duration::ZERO, "{due:?}");
        self.clock.advance(due).await;
        let late = taken("u").await.unwrap();
        assert_eq!((late.jobs.len(), late.next_due), (1, None));
    }

    /// Asserts that a worker that waits is woken long before its limit.
    async fn wait_is_woken(&self, why: &str) {
        let queues = [self.queue.clone()];
        let begin = tokio::time::Instant::now();
        let limit = Duration::from_secs(60);
        self.store.wait(&queues, limit).await.unwrap();
        assert!(begin.elapsed() < limit / 2, "{why}");
    }

    /// QU-8 and the markers: only as many as asked for are taken, and what is left wakes another worker.
    async fn what_is_left_wakes_another(&self) {
        for id in ["a", "b", "c"] {
            self.add(job(id)).await;
        }
        self.wait_is_woken("a new job").await;
        assert_eq!(self.ids(2, "t").await, ["a", "b"]);
        self.wait_is_woken("a job is left").await;
        assert_eq!(self.ids(2, "u").await, ["c"]);
        let queues = [self.queue.clone()];
        let short = Duration::from_millis(20);
        self.store.wait(&queues, short).await.unwrap();
        for end in [End::Release, retry(Duration::ZERO), retry(LOCK)] {
            assert!(self.finish("c", "u0", end).await);
            self.wait_is_woken("a job that came back").await;
            self.clock.advance(LOCK).await;
            assert_eq!(self.ids(1, "u").await, ["c"]);
        }
        // A worker without a free slot leaves the next delayed job to the others.
        let delay = Duration::from_secs(5);
        self.add(NewJob {
            delay,
            ..job("later")
        })
        .await;
        self.add(job("now")).await;
        assert_eq!(self.ids(1, "x").await, ["now"]);
        self.wait_is_woken("a full worker").await;
    }

    /// QU-11 and QU-13: a job that failed for good is listed with its payload, error and time, and runs again on demand.
    async fn failed_jobs_are_kept(&self) {
        for id in ["a", "b"] {
            self.add(NewJob {
                attempts: 2,
                ..job(id)
            })
            .await;
            let claim = self.take(1, id).await.remove(0);
            let error = format!("bad `{id}` \"é\"\\n");
            assert!(self.finish(id, &claim.token, End::Failed { error }).await);
            self.clock.advance(Duration::from_millis(50)).await;
        }
        let failed = self.store.failed(&self.queue, 10).await.unwrap();
        let shown: Vec<_> = failed.iter().map(|job| (&*job.id, &*job.error)).collect();
        assert_eq!(
            shown,
            [("b", "bad `b` \"é\"\\n"), ("a", "bad `a` \"é\"\\n")]
        );
        assert_eq!((&failed[0].data, failed[0].attempts), (&"b".into(), 1));
        assert!(failed[0].failed_at > failed[1].failed_at);
        assert!(failed[1].failed_at > SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000));
        assert_eq!(self.store.failed(&self.queue, 1).await.unwrap().len(), 1);
        assert!(self.store.failed(&self.queue, 0).await.unwrap().is_empty());
        assert!(self.store.retry(&self.queue, "a").await.unwrap());
        assert!(!self.store.retry(&self.queue, "a").await.unwrap());
        assert!(!self.store.retry(&self.queue, "nobody").await.unwrap());
        assert_eq!(self.counts().await, [1, 0, 0, 1]);
        let again = self.take(1, "t").await.remove(0);
        assert_eq!((again.attempt, again.attempts), (1, 2));
        assert_eq!(again.data, "\"a\"");
    }

    /// QU-12: a job waits for its pause, and the attempts are counted.
    async fn attempts_are_counted(&self) {
        let backoff = Backoff::Exponential(Duration::from_millis(200));
        let new = NewJob {
            attempts: 3,
            backoff,
            ..job("a")
        };
        self.add(new).await;
        let first = self.take(1, "t").await.remove(0);
        assert_eq!(
            (first.attempt, first.attempts, first.backoff),
            (1, 3, backoff)
        );
        let after = backoff.after(first.attempt);
        assert!(self.finish("a", "t0", retry(after)).await);
        assert_eq!(self.counts().await, [0, 1, 0, 0]);
        assert!(self.take(1, "u").await.is_empty());
        self.clock.advance(after).await;
        let second = self.take(1, "v").await.remove(0);
        assert_eq!((second.attempt, second.created), (2, first.created));
    }

    /// QU-15: a lapsed job returns to its place without an attempt used, and fails after too many stalls. A renewed
    /// one stays.
    async fn lapsed_jobs_come_back(&self) {
        self.add(job("a")).await;
        self.add(job("b")).await;
        assert_eq!(self.ids(1, "t").await, ["a"]);
        self.clock.advance(LOCK / 2).await;
        assert!(self.recover().await.is_empty());
        let held = vec![
            ("a".to_owned(), "t0".to_owned()),
            ("a".to_owned(), "x".to_owned()),
        ];
        let renewed = self
            .store
            .renew(&self.queue, "w", held, LOCK)
            .await
            .unwrap();
        assert_eq!(renewed, [true, false]);
        self.clock.advance(LOCK / 2).await;
        assert!(self.recover().await.is_empty(), "the lock was renewed");
        self.clock.advance(LOCK / 2).await;
        assert_eq!(self.recover().await, [("a".to_owned(), false)]);
        self.wait_is_woken("a lapsed job").await;
        let again = self.take(1, "u").await.remove(0);
        assert_eq!((again.id.as_str(), again.attempt), ("a", 1));
        self.clock.advance(LOCK).await;
        assert_eq!(self.recover().await, [("a".to_owned(), true)]);
        let failed = self.store.failed(&self.queue, 1).await.unwrap().remove(0);
        assert_eq!(failed.error, "the worker stopped responding 2 times");
        assert_eq!(failed.data, "a");
        assert_eq!(self.counts().await, [1, 0, 0, 1]);
        // `retry` forgets the stalls.
        assert!(self.store.retry(&self.queue, "a").await.unwrap());
        assert_eq!(self.ids(1, "v").await, ["a"]);
        self.clock.advance(LOCK).await;
        assert_eq!(self.recover().await, [("a".to_owned(), false)]);
    }

    /// QU-15: more lapsed jobs than one call handles are all found.
    async fn many_lapsed_jobs_come_back(&self) {
        for number in 0..130 {
            self.add(job(&number.to_string())).await;
        }
        assert_eq!(self.take(130, "t").await.len(), 130);
        self.clock.advance(LOCK).await;
        assert_eq!(self.recover().await.len(), 100);
        assert_eq!(self.recover().await.len(), 30);
        assert_eq!(self.counts().await, [130, 0, 0, 0]);
    }

    /// QU-16: whoever lost the job changes nothing, whatever it says.
    async fn a_late_worker_changes_nothing(&self) {
        self.add(job("a")).await;
        self.take(1, "old").await;
        self.clock.advance(LOCK).await;
        self.recover().await;
        let ends = || {
            let error = "late".to_owned();
            let failed = End::Failed { error };
            [End::Completed, End::Release, failed, retry(LOCK)]
        };
        for end in ends() {
            assert!(!self.finish("a", "old0", end).await, "while it waits");
        }
        assert_eq!(self.ids(1, "new").await, ["a"]);
        for end in ends() {
            assert!(!self.finish("a", "old0", end).await, "while another has it");
        }
        assert_eq!(self.counts().await, [0, 0, 1, 0]);
        assert!(self.finish("a", "new0", End::Completed).await);
        assert!(!self.finish("a", "new0", End::Completed).await, "twice");
        assert!(!self.finish("nobody", "new0", End::Completed).await);
        assert_eq!(self.counts().await, [0; 4]);
    }

    /// QU-15b and QU-16: the ends come first, so a job that waits again at once can be taken by the same step. An end that
    /// comes late changes nothing, and the step takes all the same.
    async fn ends_come_before_the_next_jobs(&self) {
        for id in ["a", "b", "c", "d", "e", "f"] {
            self.add(NewJob {
                attempts: 2,
                ..job(id)
            })
            .await;
        }
        assert_eq!(self.ids(4, "t").await, ["a", "b", "c", "d"]);
        let error = "bad".to_owned();
        let ends = [
            ("a", "t0", End::Completed),
            ("b", "t1", retry(Duration::ZERO)),
            ("c", "t2", End::Failed { error }),
            ("d", "t3", retry(LOCK)),
            ("nobody", "t9", End::Completed),
        ];
        let (ended, ids) = self.end_and_take(&ends, 2, "u").await;
        assert_eq!(ended, [true, true, true, true, false]);
        assert_eq!(ids, ["b", "e"]);
        assert_eq!(self.counts().await, [1, 1, 2, 1]);
        let ends = [
            ("b", "t1", End::Completed),
            ("e", "u1", End::Completed),
            ("a", "t0", End::Release),
        ];
        let (ended, ids) = self.end_and_take(&ends, 1, "v").await;
        assert_eq!(ended, [false, true, false]);
        assert_eq!(ids, ["f"]);
        assert_eq!(self.counts().await, [0, 1, 2, 1]);
        let (ended, ids) = self
            .end_and_take(&[("b", "u0", End::Completed)], 1, "w")
            .await;
        assert_eq!((ended, ids), (vec![true], Vec::new()));
    }

    /// QU-20: a job that is given back is as if it had never been taken.
    async fn a_released_job_is_untouched(&self) {
        self.add(job("a")).await;
        self.add(job("b")).await;
        for round in 0..3 {
            let token = format!("r{round}-");
            assert_eq!(self.take(1, &token).await[0].attempt, 1);
            assert!(self.finish("a", &format!("{token}0"), End::Release).await);
        }
        assert_eq!(self.ids(2, "t").await, ["a", "b"]);
        self.clock.advance(LOCK).await;
        let lapsed = [("a".to_owned(), false), ("b".to_owned(), false)];
        assert_eq!(self.recover().await, lapsed, "no stall was counted");
    }

    /// QU-10: a process counts as a worker for 30 seconds after `take` and `renew`.
    pub(crate) async fn workers_are_counted(&self) {
        let new = self.store.add(&self.queue, job("a")).await.unwrap();
        let expected = AddOutcome {
            is_new: true,
            workers: 0,
        };
        assert_eq!(new, expected);
        for worker in ["one", "two"] {
            let taken = self.store.take(
                &self.queue,
                worker,
                Vec::new(),
                call(),
                vec!["t".to_owned()],
                LOCK,
            );
            taken.await.unwrap();
        }
        assert_eq!(
            self.store.add(&self.queue, job("b")).await.unwrap().workers,
            2
        );
        self.clock.advance(Duration::from_secs(20)).await;
        let renewed = self.store.renew(&self.queue, "one", Vec::new(), LOCK);
        renewed.await.unwrap();
        self.clock.advance(Duration::from_secs(10)).await;
        assert_eq!(self.store.counts(&self.queue).await.unwrap().workers, 1);
        self.clock.advance(Duration::from_secs(20)).await;
        assert_eq!(self.store.counts(&self.queue).await.unwrap().workers, 0);
    }
}

/// Runs every check, each on a queue of its own whose name starts with `name`.
pub(crate) async fn contract(store: &dyn QueueBackend, clock: &dyn TestClock, name: &str) {
    let case = |part: &str| Case {
        store,
        clock,
        queue: format!("{name}-{part}"),
    };
    case("ids").ids_are_unique().await;
    case("order").jobs_run_in_order().await;
    case("delays").delays_are_kept().await;
    case("left").what_is_left_wakes_another().await;
    case("failed").failed_jobs_are_kept().await;
    case("attempts").attempts_are_counted().await;
    case("lapsed").lapsed_jobs_come_back().await;
    case("many").many_lapsed_jobs_come_back().await;
    case("late").a_late_worker_changes_nothing().await;
    case("joint").ends_come_before_the_next_jobs().await;
    case("released").a_released_job_is_untouched().await;
}
