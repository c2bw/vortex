//! Steps of merges and sorts that several threads share, as those run outside the runtime.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{LazyLock, Mutex, PoisonError};

use rustler::Atom;

use crate::{atoms, request};

const THREADS: usize = 8;
/// Entries of a hash table from which starting threads takes less time than adding them.
pub const WORK: usize = 16_384;

static CPUS: LazyLock<usize> =
    LazyLock::new(|| std::thread::available_parallelism().map_or(4, usize::from));

/// The threads that help callers of `each` at the moment.
static HELPERS: AtomicUsize = AtomicUsize::new(0);

/// A place among some helpers, given back when dropped.
struct Place<'a>(&'a AtomicUsize);

impl<'a> Place<'a> {
    fn take(helpers: &'a AtomicUsize, most: usize) -> Option<Self> {
        helpers
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |helpers| {
                (helpers < most).then_some(helpers + 1)
            })
            .ok()
            .map(|_| Self(helpers))
    }
}

impl Drop for Place<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// How many threads to use for adding this many entries to hash tables.
pub fn threads(work: usize) -> usize {
    if work < WORK { 1 } else { THREADS.min(*CPUS) }
}

/// Runs `step` for each item on up to `threads` threads, of which this is one. Returns the results
/// in the order of the items, or one of the errors, after which no further item is started.
///
/// All callers together have fewer helpers than one may have threads, so that many of them at once
/// do not start many threads each: they then work alone, as each has a scheduler. Nobody waits for
/// a helper to become free.
pub fn each<T: Send, R: Send>(
    threads: usize,
    items: Vec<T>,
    step: impl Fn(T) -> Result<R, Atom> + Sync,
) -> Result<Vec<R>, Atom> {
    let most = request::workers().max(THREADS.min(*CPUS)) - 1;
    each_with(&HELPERS, most, threads, items, step)
}

fn each_with<T: Send, R: Send>(
    helpers: &AtomicUsize,
    most: usize,
    threads: usize,
    items: Vec<T>,
    step: impl Fn(T) -> Result<R, Atom> + Sync,
) -> Result<Vec<R>, Atom> {
    let places: Vec<_> = (1..threads.min(items.len()))
        .map_while(|_| Place::take(helpers, most))
        .collect();
    if places.is_empty() {
        return items.into_iter().map(step).collect();
    }
    let left = Mutex::new(items.into_iter().enumerate());
    let run = || {
        let mut done = Vec::new();
        loop {
            let next = left.lock().unwrap_or_else(PoisonError::into_inner).next();
            let Some((place, item)) = next else {
                return Ok(done);
            };
            match step(item) {
                Ok(result) => done.push((place, result)),
                Err(error) => {
                    let mut left = left.lock().unwrap_or_else(PoisonError::into_inner);
                    left.by_ref().for_each(drop);
                    return Err(error);
                }
            }
        }
    };
    let mut done = std::thread::scope(|scope| {
        // Without a thread for each helper, the others do more.
        let run = &run;
        let helpers: Vec<_> = places
            .into_iter()
            .map_while(|place| {
                let help = move || {
                    let _place = place;
                    run()
                };
                std::thread::Builder::new().spawn_scoped(scope, help).ok()
            })
            .collect();
        let mut done = run();
        for helper in helpers {
            let more = helper.join().unwrap_or_else(|_| Err(atoms::internal()));
            done = done.and_then(|mut done| {
                done.extend(more?);
                Ok(done)
            });
        }
        done
    })?;
    done.sort_unstable_by_key(|(place, _)| *place);
    Ok(done.into_iter().map(|(_, result)| result).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn results_keep_the_order_of_the_items() {
        for threads in [1, 3, 8] {
            for count in [0, 1, 5, 1_000] {
                let doubled = each(threads, (0..count).collect(), |item: usize| Ok(item * 2));
                assert!(
                    doubled.is_ok_and(|all| all == (0..count).map(|i| i * 2).collect::<Vec<_>>())
                );
            }
        }
    }

    #[test]
    fn callers_share_the_helpers_and_go_on_without_one() {
        let (helpers, others, peak) = (
            AtomicUsize::new(0),
            AtomicUsize::new(0),
            AtomicUsize::new(0),
        );
        for most in [0, 3] {
            std::thread::scope(|scope| {
                for _ in 0..16 {
                    scope.spawn(|| {
                        let caller = std::thread::current().id();
                        let done = each_with(&helpers, most, 8, (0..64).collect(), |item: u64| {
                            let helps = std::thread::current().id() != caller;
                            if helps {
                                let busy = others.fetch_add(1, Ordering::AcqRel) + 1;
                                peak.fetch_max(busy, Ordering::AcqRel);
                            }
                            std::thread::sleep(std::time::Duration::from_micros(100));
                            if helps {
                                others.fetch_sub(1, Ordering::AcqRel);
                            }
                            Ok(item)
                        });
                        assert!(done.is_ok_and(|all| all == (0..64).collect::<Vec<_>>()));
                    });
                }
            });
            assert!(peak.load(Ordering::Acquire) <= most);
            assert_eq!(helpers.load(Ordering::Acquire), 0);
        }
    }
}
