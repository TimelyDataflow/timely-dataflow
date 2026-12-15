use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::{Arc, Barrier};

use timely::dataflow::channels::pact::Exchange;
use timely::dataflow::operators::{vec::UnorderedInput, Operator};
use timely::worker::ProgressMode;

#[test]
fn unordered_initialization_eager() {
    check_initial_frontier(ProgressMode::Eager);
}

#[test]
fn unordered_initialization_demand() {
    check_initial_frontier(ProgressMode::Demand);
}

// Worker 0 downgrades during construction. Worker 1 can still send at time 0
// after worker 0 has observed its first frontier.
fn check_initial_frontier(mode: ProgressMode) {
    let mut config = timely::Config::process(2);
    config.worker = config.worker.progress_mode(mode);
    let barrier = Arc::new(Barrier::new(2));
    let guards = timely::execute(config, move |worker| {
        let index = worker.index();
        let id = worker.next_dataflow_index();
        let frontier = Rc::new(Cell::new(None));
        let received = Rc::new(RefCell::new(Vec::new()));
        let (mut input, mut cap) = worker.dataflow::<u64, _, _>(|scope| {
            let ((input, mut cap), stream) = scope.new_unordered_input::<u64>();
            if index == 0 {
                cap.downgrade(&10);
            }

            let frontier = Rc::clone(&frontier);
            let received = Rc::clone(&received);
            stream.sink(
                Exchange::new(|_: &u64| 0),
                "Observe",
                move |(records, times)| {
                    frontier.set(times.frontier().first().copied());
                    records.for_each(|stamp, data| {
                        received
                            .borrow_mut()
                            .extend(data.iter().map(|&x| (stamp.least().copied(), x)));
                    });
                },
            );
            (input, cap)
        });

        worker.step();
        let before = frontier.get();
        barrier.wait();
        if index == 1 {
            input.activate().session(&cap).give(42);
            cap.downgrade(&10);
        }

        // Give both workers turns to send, consume, and exchange progress.
        // Bound the test even if the frontier gets stuck.
        for _ in 0..8 {
            worker.step();
            barrier.wait();
        }
        let after = frontier.get();
        worker.drop_dataflow(id);
        (index, before, received.take(), after)
    })
    .unwrap();

    for result in guards.join() {
        let (index, before, received, after) = result.unwrap();
        if index == 0 {
            assert_eq!(received, vec![(Some(0), 42)]);
        }
        assert_eq!(before, Some(0), "worker {index}");
        assert_eq!(after, Some(10), "worker {index}");
    }
}
