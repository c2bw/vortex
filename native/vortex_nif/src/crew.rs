//! The threads that share the steps of a sort until a deadline.

use rustler::Atom;

use crate::parallel;
use crate::request::Watch;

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

    /// Calls `work` with each of `items`, which the caller and its helpers take one by one. See
    /// `parallel::each` for how many helpers there are.
    pub fn each<T: Send>(
        &self,
        items: Vec<T>,
        work: impl Fn(T) -> Result<(), Atom> + Sync,
    ) -> Result<(), Atom> {
        parallel::each(self.threads, items, |item| {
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
