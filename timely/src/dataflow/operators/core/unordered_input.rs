//! Create new `Stream`s connected to external inputs.

use std::rc::Rc;
use std::cell::RefCell;

use crate::ContainerBuilder;
use crate::scheduling::{Schedule, ActivateOnDrop};

use crate::progress::{Operate, operate::SharedProgress, Timestamp};
use crate::progress::Source;
use crate::progress::ChangeBatch;
use crate::progress::operate::Connectivity;
use crate::dataflow::channels::pushers::{Counter, Output, Tee};
use crate::dataflow::operators::generic::{OutputBuilder, OutputBuilderSession};
use crate::dataflow::operators::{ActivateCapability, Capability};
use crate::dataflow::{Scope, Stream};

use crate::scheduling::Activations;

/// Create a new `Stream` and `Handle` through which to supply input.
pub trait UnorderedInput<'scope, T: Timestamp> {
    /// Create a new capability-based [Stream] and [UnorderedHandle] through which to supply input. This
    /// input supports multiple open epochs (timestamps) at the same time.
    ///
    /// The `new_unordered_input_core` method returns `((HandleCore, Capability), Stream)` where the `Stream` can be used
    /// immediately for timely dataflow construction, `HandleCore` and `Capability` are later used to introduce
    /// data into the timely dataflow computation.
    ///
    /// The `Capability` returned is for the default value of the timestamp type in use. The
    /// capability can be dropped to inform the system that the input has advanced beyond the
    /// capability's timestamp. To retain the ability to send, a new capability at a later timestamp
    /// should be obtained first, via the `delayed` function for `Capability`.
    ///
    /// To communicate the end-of-input drop all available capabilities.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::{Arc, Mutex};
    ///
    /// use timely::*;
    /// use timely::dataflow::operators::{capture::Extract, Capture};
    /// use timely::dataflow::operators::core::{UnorderedInput};
    ///
    /// // get send and recv endpoints, wrap send to share
    /// let (send, recv) = ::std::sync::mpsc::channel();
    /// let send = Arc::new(Mutex::new(send));
    ///
    /// timely::execute(Config::thread(), move |worker| {
    ///
    ///     // this is only to validate the output.
    ///     let send = send.lock().unwrap().clone();
    ///
    ///     // create and capture the unordered input.
    ///     let (mut input, mut cap) = worker.dataflow::<usize,_,_>(|scope| {
    ///         let (input, stream) = scope.new_unordered_input();
    ///         stream
    ///             .container::<Vec<_>>()
    ///             .capture_into(send);
    ///         input
    ///     });
    ///
    ///     // feed values 0..10 at times 0..10.
    ///     for round in 0..10 {
    ///         input.activate().session(&cap).give(round);
    ///         cap = cap.delayed(&(round + 1));
    ///         worker.step();
    ///     }
    /// }).unwrap();
    ///
    /// let extract = recv.extract();
    /// for i in 0..10 {
    ///     assert_eq!(extract[i], (i, vec![i]));
    /// }
    /// ```
    fn new_unordered_input<CB: ContainerBuilder>(&self) -> ((UnorderedHandle<T, CB>, ActivateCapability<T>), Stream<'scope, T, CB::Container>);
}

impl<'scope, T: Timestamp> UnorderedInput<'scope, T> for Scope<'scope, T> {
    fn new_unordered_input<CB: ContainerBuilder>(&self) -> ((UnorderedHandle<T, CB>, ActivateCapability<T>), Stream<'scope, T, CB::Container>) {

        let (output, registrar) = Tee::<T, CB::Container>::new();
        let internal = Rc::new(RefCell::new(ChangeBatch::new()));
        let cap = Capability::new(T::minimum(), Rc::clone(&internal));
        // Discard the +1 left here when we created `cap`.
        // `schedule()` drains this buffer for exchange with other workers, and
        // we only want to communicate changes to the initial capability.
        // `initialize()` installs the baseline of `+peers` without broadcasting it.
        internal.borrow_mut().clear();
        let counter = Counter::new(output);
        let produced = Rc::clone(counter.produced());
        let counter = Output::new(counter, Rc::clone(&internal), 0);
        let peers = self.peers();

        let slot = self.reserve_operator();
        let index = slot.index();
        let address = slot.addr();

        let cap = ActivateCapability::new(cap, Rc::clone(&address), self.activations());

        let helper = UnorderedHandle::new(counter, Rc::clone(&address), self.activations());

        slot.install(Box::new(UnorderedOperator {
            name: "UnorderedInput".to_owned(),
            address,
            shared_progress: Rc::new(RefCell::new(SharedProgress::new(0, 1))),
            internal,
            produced,
            peers,
        }));

        ((helper, cap), Stream::new(Source::new(index, 0), registrar, *self))
    }
}

struct UnorderedOperator<T:Timestamp> {
    name: String,
    address: Rc<[usize]>,
    shared_progress: Rc<RefCell<SharedProgress<T>>>,
    internal:   Rc<RefCell<ChangeBatch<T>>>,
    produced:   Rc<RefCell<ChangeBatch<T>>>,
    peers:     usize,
}

impl<T:Timestamp> Schedule for UnorderedOperator<T> {
    fn name(&self) -> &str { &self.name }
    fn path(&self) -> &[usize] { &self.address[..] }
    fn schedule(&mut self) -> bool {
        let shared_progress = &mut *self.shared_progress.borrow_mut();
        self.internal.borrow_mut().drain_into(&mut shared_progress.internals[0]);
        self.produced.borrow_mut().drain_into(&mut shared_progress.produceds[0]);
        false
    }
}

use crate::progress::operate::FrontierInterest;
impl<T:Timestamp> Operate<T> for UnorderedOperator<T> {
    fn inputs(&self) -> usize { 0 }
    fn outputs(&self) -> usize { 1 }

    fn initialize(self: Box<Self>) -> (Connectivity<<T as Timestamp>::Summary>, Rc<RefCell<SharedProgress<T>>>, Box<dyn Schedule>) {
        // Account for one capability at the minimum per worker.
        // Each worker installs this count directly in its progress tracker.
        self.shared_progress.borrow_mut().internals[0].update(T::minimum(), self.peers as i64);
        (Vec::new(), Rc::clone(&self.shared_progress), self)
    }

    fn notify_me(&self) -> &[FrontierInterest] { &[] }
}

/// A handle to an input [Stream], used to introduce data to a timely dataflow computation.
pub struct UnorderedHandle<T: Timestamp, CB: ContainerBuilder> {
    output: OutputBuilder<T, CB>,
    address: Rc<[usize]>,
    activations: Rc<RefCell<Activations>>,
}

impl<T: Timestamp, CB: ContainerBuilder> UnorderedHandle<T, CB> {
    fn new(output: Output<T, CB::Container>, address: Rc<[usize]>, activations: Rc<RefCell<Activations>>) -> Self {
        Self {
            output: OutputBuilder::from(output),
            address,
            activations,
        }
    }

    /// Allocates a new automatically flushing session based on the supplied capability.
    #[inline]
    pub fn activate(&mut self) -> ActivateOnDrop<OutputBuilderSession<'_, T, CB>> {
        ActivateOnDrop::new(self.output.activate(), Rc::clone(&self.address), Rc::clone(&self.activations))
    }
}
