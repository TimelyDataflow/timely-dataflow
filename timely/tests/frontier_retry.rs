//! A nested region retries progress even if no capability reaches a scope output.
use std::cell::{Cell, RefCell};
use std::rc::Rc;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::generic::builder_rc::OperatorBuilder;
use timely::dataflow::operators::{Enter, Input, Leave};
use timely::logging::{StartStop, TimelyEvent, TimelyEventBuilder, TimelyProgressEventBuilder};
use timely::progress::operate::FrontierInterest::Never;
use timely::worker::Worker;

fn settle(worker: &mut Worker) {
    for _ in 0..64 {
        worker.step();
    }
    assert!(worker.activations().borrow().empty_for().is_none());
}

#[test]
fn demand_retries_a_deferred_decrement_in_a_passive_region() {
    for export in [false, true] {
        timely::execute_directly(move |worker| {
            let sched = Rc::new(Cell::new(0));
            let packets = Rc::new(Cell::new(0));
            let region_id = Rc::new(Cell::new(usize::MAX));
            let (starts, id) = (Rc::clone(&sched), Rc::clone(&region_id));
            worker
                .log_register()
                .unwrap()
                .insert::<TimelyEventBuilder, _>("timely", move |_, data| {
                    for (_, e) in data.iter().flat_map(|d| d.iter()) {
                        match e {
                            TimelyEvent::Operates(o) if o.name == "Inner" => id.set(o.id),
                            TimelyEvent::Schedule(s)
                                if s.id == id.get() && s.start_stop == StartStop::Start =>
                            {
                                starts.set(starts.get() + 1)
                            }
                            _ => {}
                        }
                    }
                });
            let sends = Rc::clone(&packets);
            worker
                .log_register()
                .unwrap()
                .insert::<TimelyProgressEventBuilder<u64>, _>(
                    "timely/progress/u64",
                    move |_, data| {
                        for (_, e) in data.iter().flat_map(|d| d.iter()) {
                            if e.identifier == region_id.get()
                                && e.is_send
                                && e.internal.contains(&(1, 0, 50, -1))
                            {
                                sends.set(sends.get() + 1);
                            }
                        }
                    },
                );
            let held = Rc::new(RefCell::new(None));
            let slot = Rc::clone(&held);
            let (mut input, wake) = worker.dataflow::<u64, _, _>(|outer| {
                let (input, stream) = outer.new_input::<Vec<u64>>();
                let wake = outer.region(|middle| {
                    let stream = stream.enter(middle);
                    middle.region_named("Inner", |r| {
                        let mut op = OperatorBuilder::new("Passive".into(), r);
                        let mut data = op.new_input(stream.enter(r), Pipeline);
                        op.set_notify_for(0, Never);
                        let (_, output) = op.new_output::<Vec<u64>>();
                        if export {
                            output.leave(middle).leave(outer);
                        }
                        let wake = r.activator_for(op.operator_info().address);
                        op.build(move |mut caps| {
                            slot.replace(Some(caps.pop().unwrap().delayed(&50)));
                            move |_| data.for_each(|_, _| unreachable!())
                        });
                        wake
                    })
                });
                (input, wake)
            });
            input.advance_to(1);
            settle(worker);
            worker.log_register().unwrap().flush();
            sched.set(0);
            // Holding the future capability alone supplies no reason to enter.
            for i in 2..=10 {
                input.advance_to(i);
                settle(worker);
            }
            worker.log_register().unwrap().flush();
            assert_eq!(sched.get(), 0);
            drop(held.take().unwrap());
            wake.activate();
            settle(worker);
            worker.log_register().unwrap().flush();
            assert_eq!(packets.get(), 0);
            // At equality the input still shadows the decrement.
            input.advance_to(50);
            settle(worker);
            worker.log_register().unwrap().flush();
            assert_eq!(packets.get(), 0);
            // Passing 50 must suffice to send, even without an output.
            input.advance_to(51);
            settle(worker);
            worker.log_register().unwrap().flush();
            assert_eq!(packets.get(), 1);
            // Once the decrement is sent the region can sleep again.
            sched.set(0);
            input.advance_to(52);
            settle(worker);
            worker.log_register().unwrap().flush();
            assert_eq!(sched.get(), 0);
            drop(input);
            settle(worker);
        });
    }
}
