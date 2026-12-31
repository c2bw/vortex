//! Short-lived threads that share one step of a native call.

use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread::Builder;

use rustler::Atom;

use crate::atoms;
use crate::request::Watch;

/// Threads that help the callers of all crews at the moment.
static HELPERS: AtomicUsize = AtomicUsize::new(0);

/// A place among `HELPERS`, given back when dropped.
struct Place;

impl Place {
    fn take(limit: usize) -> Option<Self> {
        HELPERS
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |helpers| {
                (helpers < limit).then_some(helpers + 1)
            })
            .ok()
            .map(|_| Self)
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        HELPERS.fetch_sub(1, Ordering::AcqRel);
    }
}

/// How many threads may share the work of a call, and when it has to end.
pub struct Crew<'a> {
    threads: usize,
    watch: Option<&'a Watch>,
}

impl<'a> Crew<'a> {
    pub fn new(threads: usize, watch: &'a Watch) -> Self {
        Self {
            threads: threads.max(1),
            watch: Some(watch),
        }
    }

    /// Only the calling thread, which nothing interrupts.
    pub fn alone() -> Self {
        Self {
            threads: 1,
            watch: None,
        }
    }

    pub fn threads(&self) -> usize {
        self.threads
    }

    pub fn check(&self) -> Result<(), Atom> {
        self.watch.map_or(Ok(()), Watch::check)
    }

    /// Calls `work` with each of `items`, which the caller and its helpers take one by one.
    ///
    /// All crews together have fewer helpers than one may have threads, so that many callers at
    /// once do not start many threads each: they then work alone, as each has a scheduler.
    pub fn each<T: Send>(
        &self,
        items: Vec<T>,
        work: impl Fn(T) -> Result<(), Atom> + Sync,
    ) -> Result<(), Atom> {
        let helpers = self.threads.min(items.len()).saturating_sub(1);
        let queue = Mutex::new(items.into_iter());
        let next = || queue.lock().ok().and_then(|mut items| items.next());
        let run = || {
            while let Some(item) = next() {
                self.check()?;
                work(item)?;
            }
            Ok(())
        };
        std::thread::scope(|scope| {
            // Without a place, or if the system has no thread left, the others do the work.
            let helpers: Vec<_> = (0..helpers)
                .map_while(|_| Place::take(self.threads - 1))
                .map_while(|place| {
                    let help = || {
                        let _place = place;
                        run()
                    };
                    Builder::new().spawn_scoped(scope, help).ok()
                })
                .collect();
            let mut result = run();
            for helper in helpers {
                result = result.and(helper.join().unwrap_or_else(|_| Err(atoms::internal())));
            }
            result
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_item_is_worked_on_once() {
        let watch = Watch::new(None);
        for (threads, count) in [(1, 5), (4, 0), (4, 1), (4, 1000)] {
            let mut done = vec![0; count];
            let items = done.iter_mut().collect();
            Crew::new(threads, &watch)
                .each(items, |item| {
                    *item += 1;
                    Ok(())
                })
                .unwrap();
            assert!(done.iter().all(|&times| times == 1));
        }
    }
}
