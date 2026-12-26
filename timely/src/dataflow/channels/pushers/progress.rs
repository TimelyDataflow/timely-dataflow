//! A wrapper that allows containers to be sent by validating capabilities.

use std::rc::Rc;
use std::cell::RefCell;

use crate::progress::{ChangeBatch, Timestamp};
use crate::dataflow::channels::Message;
use crate::dataflow::operators::CapabilityTrait;
use crate::communication::Push;
use crate::Container;

/// A wrapper that allows containers to be sent by validating capabilities.
#[derive(Debug)]
pub struct Progress<T, P> {
    pushee: P,
    internal: Rc<RefCell<ChangeBatch<T>>>,
    port: usize,
}

impl<T: Timestamp, P> Progress<T, P> {
    /// Ships a container using a provided capability.
    ///
    /// On return, the container may hold undefined contents and should be cleared before it is reused.
    #[inline] pub fn give<C: Container, CT: CapabilityTrait<T>>(&mut self, capability: &CT, container: &mut C) where P: Push<Message<T, C>> {
        debug_assert!(self.valid(capability), "Attempted to open output session with invalid capability");
        if !container.is_empty() { Message::push_at(container, capability.stamp(), &mut self.pushee); }
    }
    /// Activates a `Progress` into a `ProgressSession` which will flush when dropped.
    pub fn activate<'a, C>(&'a mut self) -> ProgressSession<'a, T, C, P> where P: Push<Message<T, C>> {
        ProgressSession {
            borrow: self,
            marker: std::marker::PhantomData,
        }
    }
    /// Determines if the capability is valid for this output.
    pub fn valid<CT: CapabilityTrait<T>>(&self, capability: &CT) -> bool {
        capability.valid_for_output(&self.internal, self.port)
    }

    /// The index of the output port.
    #[inline]
    pub fn output_index(&self) -> usize { self.port }
}

impl<T, P> Progress<T, P> where T : Ord+Clone+'static {
    /// Allocates a new `Progress` from a pushee and capability validation information.
    pub fn new(pushee: P, internal: Rc<RefCell<ChangeBatch<T>>>, port: usize) -> Self {
        Self { pushee, internal, port }
    }
}

/// A session that provides access to a `Progress` but will flush when dropped.
///
/// The type of the container `C` must be known, as long as the flushing action requires a specific `Push` implementation.
pub struct ProgressSession<'a, T: Timestamp, C, P: Push<Message<T, C>>> {
    borrow: &'a mut Progress<T, P>,
    marker: std::marker::PhantomData<C>,
}

impl<'a, T: Timestamp, C, P: Push<Message<T, C>>> std::ops::Deref for ProgressSession<'a, T, C, P> {
    type Target = Progress<T, P>;
    fn deref(&self) -> &Self::Target { self.borrow }
}

impl<'a, T: Timestamp, C, P: Push<Message<T, C>>> std::ops::DerefMut for ProgressSession<'a, T, C, P> {
    fn deref_mut(&mut self) -> &mut Self::Target { self.borrow }
}

impl<'a, T: Timestamp, C, P: Push<Message<T, C>>> Drop for ProgressSession<'a, T, C, P> {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            self.borrow.pushee.done();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::rc::Rc;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use timely_container::CapacityContainerBuilder;

    use super::Progress;
    use crate::communication::Push;
    use crate::dataflow::channels::Message;
    use crate::dataflow::channels::pushers::Exchange;
    use crate::dataflow::channels::pushers::exchange::DrainContainerDistributor;
    use crate::dataflow::operators::CapabilityTrait;
    use crate::progress::{ChangeBatch, Stamp};

    struct TestCap;
    impl CapabilityTrait<u64> for TestCap {
        fn stamp(&self) -> Stamp<u64> { Stamp::from_elem(0u64) }
        fn valid_for_output(&self, _: &Rc<RefCell<ChangeBatch<u64>>>, _: usize) -> bool { true }
    }

    #[test]
    fn progress_session_drop_flushes_normally() {
        struct CountingPusher {
            messages: usize,
            dones: usize,
        }
        impl Push<Message<u64, Vec<u64>>> for CountingPusher {
            fn push(&mut self, element: &mut Option<Message<u64, Vec<u64>>>) {
                if element.take().is_some() {
                    self.messages += 1;
                } else {
                    self.dones += 1;
                }
            }
        }

        let internal = Rc::new(RefCell::new(ChangeBatch::new()));
        let mut progress = Progress::new(CountingPusher { messages: 0, dones: 0 }, internal, 0);
        {
            let mut session = progress.activate::<Vec<u64>>();
            let mut batch = vec![1u64, 2, 3];
            session.give(&TestCap, &mut batch);
        }
        assert_eq!(progress.pushee.messages, 1);
        assert_eq!(progress.pushee.dones, 1);
    }

    #[test]
    fn progress_session_drop_does_not_double_panic_while_unwinding() {
        struct PoisonedPusher {
            pushes: Arc<AtomicUsize>,
        }
        impl Push<Message<u64, Vec<u64>>> for PoisonedPusher {
            fn push(&mut self, element: &mut Option<Message<u64, Vec<u64>>>) {
                if element.is_some() {
                    self.pushes.fetch_add(1, Ordering::SeqCst);
                    panic!("MergeQueue poisoned.");
                }
            }
        }

        let pushes = Arc::new(AtomicUsize::new(0));
        let push_count = Arc::clone(&pushes);
        let result = catch_unwind(AssertUnwindSafe(move || {
            let distributor = DrainContainerDistributor::<CapacityContainerBuilder<Vec<u64>>, _>::new(
                |x: &u64| *x % 2,
                2,
            );
            let exchange = Exchange::new(
                vec![
                    PoisonedPusher { pushes: Arc::clone(&push_count) },
                    PoisonedPusher { pushes: Arc::clone(&push_count) },
                ],
                distributor,
            );
            let internal = Rc::new(RefCell::new(ChangeBatch::new()));
            let mut progress = Progress::new(exchange, internal, 0);
            {
                let mut session = progress.activate::<Vec<u64>>();
                // Fills destination 0's container and panics while destination 1
                // still has staged records that `ProgressSession::drop` would flush.
                let mut batch: Vec<u64> = (0..1024).collect();
                session.give(&TestCap, &mut batch);
            }
        }));
        assert!(result.is_err());
        assert_eq!(pushes.load(Ordering::SeqCst), 1);
    }
}
