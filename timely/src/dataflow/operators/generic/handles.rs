//! Handles to an operator's input and output streams.
//!
//! These handles are used by the generic operator interfaces to allow user closures to interact as
//! the operator would with its input and output streams.

use std::rc::Rc;
use std::cell::{OnceCell, RefCell};
use std::collections::VecDeque;

use crate::progress::Timestamp;
use crate::progress::ChangeBatch;
use crate::progress::operate::PortConnectivity;
use crate::dataflow::channels::pullers::Counter as PullCounter;
use crate::dataflow::channels::Message;
use crate::communication::Pull;
use crate::{Container, ContainerBuilder, Accountable};
use crate::container::{CapacityContainerBuilder, PushInto};

use crate::dataflow::operators::InputCapability;
use crate::dataflow::operators::capability::CapabilityTrait;

/// Handle to an operator's input stream.
pub struct InputHandleCore<T: Timestamp, C, P: Pull<Message<T, C>>> {
    pull_counter: PullCounter<T, C, P>,
    internal: Rc<RefCell<Vec<Rc<RefCell<ChangeBatch<T>>>>>>,
    /// Timestamp summaries from this input to each output.
    ///
    /// Each timestamp received through this input may only produce output timestamps
    /// greater or equal to the input timestamp subjected to at least one of these summaries.
    summaries: Rc<OnceCell<PortConnectivity<T::Summary>>>,
    /// Staged capabilities and containers.
    staging: VecDeque<(InputCapability<T>, C)>,
    staged: Vec<C>,
}

impl<T: Timestamp, C: Accountable, P: Pull<Message<T, C>>> InputHandleCore<T, C, P> {
    /// Reads the next input buffer (at some timestamp `t`) and a corresponding capability for `t`.
    /// The stamp of the input buffer can be retrieved by invoking `.stamp()` on the capability, and
    /// for totally ordered timestamps its least time by `.least()`.
    /// Returns `None` when there's no more data available.
    #[inline]
    fn next(&mut self) -> Option<(InputCapability<T>, &mut C)> {
        let internal = &self.internal;
        let summaries = &self.summaries;
        self.pull_counter.next_guarded().map(|(guard, bundle)| {
            (InputCapability::new(Rc::clone(internal), Rc::clone(summaries), guard), &mut bundle.data)
        })
    }
    /// Iterates through pairs of capability and container.
    ///
    /// The `for_each_stamp` method is equivalent, but groups containers by stamp and is preferred,
    /// in that it often leads to grouping work by stamp, including the creation of output sessions.
    pub fn for_each<F>(&mut self, mut logic: F) where F: FnMut(InputCapability<T>, &mut C) {
        while let Some((cap, data)) = self.next() { logic(cap, data); }
    }
    /// Iterates through distinct stamps, each with a capability and the containers received under it.
    ///
    /// Containers are grouped by the stamp of their message, the set of timestamps under which
    /// it travels; the capability covers exactly that stamp.
    pub fn for_each_stamp<F>(&mut self, mut logic: F) where F: FnMut(InputCapability<T>, std::slice::IterMut::<C>), C: Default {
        while let Some((cap, data)) = self.next() {
            let data = std::mem::take(data);
            self.staging.push_back((cap, data));
        }
        self.staging.make_contiguous().sort_unstable_by(|x,y| x.0.stamp().cmp(y.0.stamp()));

        while let Some((cap, data)) = self.staging.pop_front() {
            self.staged.push(data);
            let more = self.staging.iter().take_while(|(c,_)| c.stamp() == cap.stamp()).count();
            self.staged.extend(self.staging.drain(..more).map(|(_,d)| d));
            logic(cap, self.staged.iter_mut());
            // Could return these back to the input ..
            self.staged.clear();
        }
    }
    /// Iterates through distinct stamps; renamed to [`for_each_stamp`](Self::for_each_stamp).
    #[deprecated(note = "renamed to `for_each_stamp`: containers are grouped by stamp, not by a time")]
    pub fn for_each_time<F>(&mut self, logic: F) where F: FnMut(InputCapability<T>, std::slice::IterMut::<C>), C: Default {
        self.for_each_stamp(logic)
    }
}

/// Constructs an input handle.
/// Declared separately so that it can be kept private when `InputHandle` is re-exported.
pub fn new_input_handle<T: Timestamp, C: Accountable, P: Pull<Message<T, C>>>(
    pull_counter: PullCounter<T, C, P>,
    internal: Rc<RefCell<Vec<Rc<RefCell<ChangeBatch<T>>>>>>,
    summaries: Rc<OnceCell<PortConnectivity<T::Summary>>>,
) -> InputHandleCore<T, C, P> {
    InputHandleCore {
        pull_counter,
        internal,
        summaries,
        staging: Default::default(),
        staged: Default::default(),
    }
}

/// An owning pair of output pusher and container builder.
pub struct OutputBuilder<T: Timestamp, CB: ContainerBuilder> {
    output: crate::dataflow::channels::pushers::Output<T, CB::Container>,
    builder: CB,
}

impl<T: Timestamp, CB: ContainerBuilder> OutputBuilder<T, CB> {
    /// Constructs an output builder from an output and a default container builder.
    pub fn from(output: crate::dataflow::channels::pushers::Output<T, CB::Container>) -> Self {
        Self { output, builder: CB::default() }
    }
    /// An activated output buffer for building containers.
    pub fn activate<'a>(&'a mut self) -> OutputBuilderSession<'a, T, CB> {
        OutputBuilderSession {
            session: self.output.activate(),
            builder: &mut self.builder,
        }
    }
}

/// A wrapper around a live output session, with a container builder to buffer.
pub struct OutputBuilderSession<'a, T: Timestamp, CB: ContainerBuilder> {
    session: crate::dataflow::channels::pushers::OutputSession<'a, T, CB::Container>,
    builder: &'a mut CB,
}

impl<'a, T: Timestamp, CB: ContainerBuilder> OutputBuilderSession<'a, T, CB> {
    /// The index of the output port wrapped by this session.
    #[inline]
    pub fn output_index(&self) -> usize { self.session.output_index()}

    /// A container-building session associated with a capability.
    ///
    /// This method is the prefered way of sending records that must be accumulated into a container,
    /// as it avoid the recurring overhead of capability validation.
    pub fn session_with_builder<'b, CT: CapabilityTrait<T>>(&'b mut self, capability: &'b CT) -> Session<'a, 'b, T, CB, CT> where 'a: 'b {
        debug_assert!(self.session.valid(capability));
        Session {
            buffer: self,
            capability,
        }
    }
}

impl<'a, T: Timestamp, C: Container> OutputBuilderSession<'a, T, CapacityContainerBuilder<C>> {
    /// A container-building session associated with a capability.
    ///
    /// This method is the prefered way of sending records that must be accumulated into a container,
    /// as it avoid the recurring overhead of capability validation.
    pub fn session<'b, CT: CapabilityTrait<T>>(&'b mut self, capability: &'b CT) -> Session<'a, 'b, T, CapacityContainerBuilder<C>, CT> where 'a: 'b {
        debug_assert!(self.session.valid(capability));
        Session {
            buffer: self,
            capability,
        }
    }
}

/// An active output building session, which accepts items and builds containers.
pub struct Session<'a: 'b, 'b, T: Timestamp, CB: ContainerBuilder, CT: CapabilityTrait<T>> {
    buffer: &'b mut OutputBuilderSession<'a, T, CB>,
    capability: &'b CT,
}

impl<'a: 'b, 'b, T: Timestamp, CB: ContainerBuilder, CT: CapabilityTrait<T>> Session<'a, 'b, T, CB, CT> {

    /// Provides access to the underlying container builder.
    pub fn builder(&mut self) -> &mut CB { &mut self.buffer.builder }

    /// Provides one record at the time specified by the `Session`.
    #[inline] pub fn give<D>(&mut self, data: D) where CB: PushInto<D> {
        self.buffer.builder.push_into(data);
        self.extract_and_send();
    }
    /// Provides an iterator of records at the time specified by the `Session`.
    #[inline] pub fn give_iterator<I>(&mut self, iter: I) where I: Iterator, CB: PushInto<I::Item> {
        for item in iter { self.buffer.builder.push_into(item); }
        self.extract_and_send();
    }
    /// Provide a container at the time specified by the [Session].
    #[inline] pub fn give_container(&mut self, container: &mut CB::Container) {
        self.buffer.session.give(&self.capability, container);
    }
    /// Provide multiple containers at the time specifid by the [Session].
    #[inline] pub fn give_containers<'c>(&mut self, containers: impl Iterator<Item = &'c mut CB::Container>) {
        for container in containers { self.buffer.session.give(&self.capability, container); }
    }

    /// Extracts built containers and sends them.
    pub fn extract_and_send(&mut self) {
        while let Some(container) = self.buffer.builder.extract() {
            self.buffer.session.give(&self.capability, container);
        }
    }
    /// Finalizes containers and sends them.
    pub fn flush(&mut self) {
        while let Some(container) = self.buffer.builder.finish() {
            self.buffer.session.give(&self.capability, container);
        }
    }
}

impl<'a: 'b, 'b, T: Timestamp, CB: ContainerBuilder, CT: CapabilityTrait<T>> Drop for Session<'a, 'b, T, CB, CT> {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            self.flush();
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

    use super::OutputBuilderSession;
    use crate::communication::Push;
    use crate::dataflow::channels::Message;
    use crate::dataflow::channels::pushers::{Counter, Output, Tee};
    use crate::dataflow::operators::CapabilityTrait;
    use crate::progress::{ChangeBatch, Stamp};

    struct TestCap;
    impl CapabilityTrait<u64> for TestCap {
        fn stamp(&self) -> Stamp<u64> { Stamp::from_elem(0u64) }
        fn valid_for_output(&self, _: &Rc<RefCell<ChangeBatch<u64>>>, _: usize) -> bool { true }
    }

    #[test]
    fn session_drop_flushes_staged_items_normally() {
        struct CollectPusher {
            items: Rc<RefCell<Vec<u64>>>,
        }
        impl Push<Message<u64, Vec<u64>>> for CollectPusher {
            fn push(&mut self, element: &mut Option<Message<u64, Vec<u64>>>) {
                if let Some(msg) = element.take() {
                    self.items.borrow_mut().extend(msg.data);
                }
            }
        }

        let items = Rc::new(RefCell::new(Vec::new()));
        let (tee, helper) = Tee::<u64, Vec<u64>>::new();
        helper.add_pusher(CollectPusher { items: Rc::clone(&items) });
        let internal = Rc::new(RefCell::new(ChangeBatch::new()));
        let mut output = Output::new(Counter::new(tee), internal, 0);
        let mut builder = CapacityContainerBuilder::<Vec<u64>>::default();
        {
            let mut wrapper = OutputBuilderSession {
                session: output.activate(),
                builder: &mut builder,
            };
            let mut session = wrapper.session(&TestCap);
            session.give(1u64);
            session.give(2u64);
        }
        assert_eq!(&*items.borrow(), &[1, 2]);
    }

    #[test]
    fn session_drop_does_not_double_panic_while_unwinding() {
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
            let (tee, helper) = Tee::<u64, Vec<u64>>::new();
            helper.add_pusher(PoisonedPusher { pushes: push_count });
            let internal = Rc::new(RefCell::new(ChangeBatch::new()));
            let mut output = Output::new(Counter::new(tee), internal, 0);
            let mut builder = CapacityContainerBuilder::<Vec<u64>>::default();
            let mut wrapper = OutputBuilderSession {
                session: output.activate(),
                builder: &mut builder,
            };
            let mut session = wrapper.session(&TestCap);
            session.give(42u64);
            panic!("operator unwinding with staged output");
        }));
        assert!(result.is_err());
        assert_eq!(pushes.load(Ordering::SeqCst), 0);
    }
}
