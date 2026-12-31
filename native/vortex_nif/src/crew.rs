//! The threads that share the steps of a sort, within a limit for all sorts and until a deadline.

use std::sync::atomic::{AtomicUsize, Ordering};

use rustler::Atom;

use crate::parallel;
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
        let places: Vec<_> = (1..self.threads.min(items.len()))
            .map_while(|_| Place::take(self.threads - 1))
            .collect();
        parallel::each(places.len() + 1, items, |item| {
            self.check()?;
            work(item)
        })
        .map(drop)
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
