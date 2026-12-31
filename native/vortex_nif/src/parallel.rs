//! Steps of a merge that several threads share, as merges run outside the runtime.

use std::sync::{Mutex, PoisonError};

use rustler::Atom;

use crate::atoms;

const THREADS: usize = 8;
/// Entries of a hash table from which starting threads takes less time than adding them.
pub const WORK: usize = 16_384;

/// How many threads to use for adding this many entries to hash tables.
pub fn threads(work: usize) -> usize {
    if work < WORK {
        return 1;
    }
    let cpus = std::thread::available_parallelism().map_or(4, usize::from);
    cpus.min(THREADS)
}

/// Runs `step` for each item on some threads, of which this is one. Returns the results in the
/// order of the items, or one of the errors, after which no further item is started.
pub fn each<T: Send, R: Send>(
    threads: usize,
    items: Vec<T>,
    step: impl Fn(T) -> Result<R, Atom> + Sync,
) -> Result<Vec<R>, Atom> {
    if threads.min(items.len()) <= 1 {
        return items.into_iter().map(step).collect();
    }
    let helpers = threads.min(items.len()) - 1;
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
        let helpers: Vec<_> = (0..helpers)
            .map_while(|_| std::thread::Builder::new().spawn_scoped(scope, run).ok())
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
}
