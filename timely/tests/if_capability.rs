//! Frontier interest depends on the work and capabilities on this worker.
use std::{cell::Cell, rc::Rc};
use timely::container::CapacityContainerBuilder;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::core::UnorderedInput;
use timely::dataflow::operators::generic::builder_rc::OperatorBuilder;
use timely::dataflow::operators::{Enter, Input, Leave, Probe};
use timely::logging::TimelyProgressEventBuilder;
use timely::progress::operate::FrontierInterest::{Always, IfCapability, Never};
use timely::worker::{ProgressMode, Worker};

fn settle(worker: &mut Worker) {
    for _ in 0..64 {
        worker.step();
    }
    assert!(worker.activations().borrow().empty_for().is_none());
}

#[test]
fn change_interest_while_running() {
    timely::execute_directly(|worker| {
        let calls = Rc::new(Cell::new(0));
        let seen = Rc::clone(&calls);
        let (mut a, mut b) = worker.dataflow::<u64, _, _>(|root| {
            let (a, records) = root.new_input::<Vec<u64>>();
            let (b, ticks) = root.new_input::<Vec<u64>>();
            root.region(|inner| {
                let mut op = OperatorBuilder::new("Switch inputs".into(), inner);
                let mut data = op.new_input(records.enter(inner), Pipeline);
                op.new_input(ticks.enter(inner), Pipeline);
                op.set_notify_for(0, Never);
                op.set_notify_for(1, Never);
                // Drop one capability before either input selects IfCapability.
                op.new_output::<Vec<u64>>();
                op.new_output::<Vec<u64>>();
                op.build_with_interest(move |mut caps| {
                    let mut held = caps.pop();
                    move |frontiers, interests| {
                        seen.set(seen.get() + 1);
                        data.for_each(|_, _| {
                            // B advanced while we were asleep.
                            assert_eq!(frontiers[1].frontier().first(), Some(&2));
                            assert_eq!(interests.get(1), Never);
                            interests.set(1, IfCapability);
                        });
                        if !frontiers[1].less_equal(&3) && held.take().is_some() {
                            assert_eq!(interests.get(1), IfCapability);
                            interests.set(0, Always);
                        }
                        if !frontiers[0].less_equal(&5) {
                            interests.set(0, Never);
                        }
                        false
                    }
                });
            });
            (a, b)
        });
        settle(worker);
        calls.set(0);
        b.advance_to(2);
        settle(worker);
        assert_eq!(calls.take(), 0);
        a.send(1);
        a.advance_to(1);
        settle(worker);
        assert!(calls.take() > 0, "data enables B");
        for (input, time, expected) in [
            (0, 2, 0),
            (1, 3, 1),
            (1, 4, 1),
            (1, 5, 0),
            (0, 5, 1),
            (0, 6, 1),
            (0, 7, 0),
        ] {
            if input == 0 {
                a.advance_to(time);
            } else {
                b.advance_to(time);
            }
            settle(worker);
            assert_eq!(calls.take(), expected, "input {input} at {time}");
        }
        drop((a, b));
        settle(worker);
        assert!(!worker.step());
    });
}

#[test]
fn retained_capability_before_progress_exchange() {
    for mode in [ProgressMode::Demand, ProgressMode::Eager] {
        let mut config = timely::Config::thread();
        config.worker = config.worker.progress_mode(mode);
        for result in timely::execute(config, move |worker| {
            let published = Rc::new(Cell::new(false));
            let id = Rc::new(Cell::new(usize::MAX));
            let (log, logged_id) = (Rc::clone(&published), Rc::clone(&id));
            worker
                .log_register()
                .unwrap()
                .insert::<TimelyProgressEventBuilder<u64>, _>(
                    "timely/progress/u64",
                    move |_, data| {
                        for (_, e) in data.iter().flatten() {
                            if e.is_send && e.internal.contains(&(logged_id.get(), 0, 5, 1)) {
                                log.set(true);
                            }
                        }
                    },
                );
            let calls = Rc::new(Cell::new(0));
            let seen = Rc::clone(&calls);
            let ((mut a, mut cap), mut b, probe) = worker.dataflow::<u64, _, _>(|scope| {
                let (a, records) =
                    scope.new_unordered_input::<CapacityContainerBuilder<Vec<u64>>>();
                // B moves independently, without flushing A's local progress.
                let (b, clock) = scope.region(|inner| {
                    let (b, clock) = inner.new_input::<Vec<u64>>();
                    (b, clock.leave(scope))
                });
                let (probe, clock) = clock.probe();
                let mut op = OperatorBuilder::new("Wait for B".into(), scope);
                let mut data = op.new_input(records, Pipeline);
                let mut ticks = op.new_input(clock, Pipeline);
                op.set_notify_for(0, Never);
                op.set_notify_for(1, IfCapability);
                let _ = op.new_output::<Vec<u64>>();
                id.set(op.index());
                op.build(move |_| {
                    let mut pending = None;
                    move |f| {
                        seen.set(seen.get() + 1);
                        data.for_each(|input, _| pending = Some(input.delayed(&5, 0)));
                        ticks.for_each(|_, _| unreachable!());
                        if !f[1].less_equal(&5) {
                            pending.take();
                        }
                    }
                });
                (a, b, probe)
            });
            cap = cap.delayed(&1);
            b.advance_to(1);
            settle(worker);
            calls.set(0);
            a.activate().session(&cap.delayed(&2)).give(1);
            settle(worker);
            assert!(calls.take() > 0);
            b.advance_to(6);
            settle(worker);
            worker.log_register().unwrap().flush();
            assert_eq!(probe.with_frontier(|f| f.to_vec()), [6]);
            assert_eq!(published.get(), mode == ProgressMode::Eager);
            assert_eq!(calls.take(), 1, "a local hold is sufficient");
            b.advance_to(7);
            settle(worker);
            assert_eq!(calls.take(), 0, "the hold has been dropped");
            drop((a, b, cap));
            settle(worker);
            assert!(!worker.step());
        })
        .unwrap()
        .join()
        {
            result.unwrap();
        }
    }
}

#[test]
fn input_capability_can_outlive_the_callback() {
    timely::execute_directly(|worker| {
        let calls = Rc::new(Cell::new(0));
        let seen = Rc::clone(&calls);
        let (mut input, mut clock) = worker.dataflow::<u64, _, _>(|root| {
            let (input, records) = root.new_input::<Vec<u64>>();
            let (clock, ticks) = root.new_input::<Vec<u64>>();
            root.region(|inner| {
                let mut op = OperatorBuilder::new("Hold input".into(), inner);
                let mut data = op.new_input(records.enter(inner), Pipeline);
                op.new_input(ticks.enter(inner), Pipeline);
                op.set_notify_for(0, Never);
                op.set_notify_for(1, IfCapability);
                op.build(move |_| {
                    let mut held = None;
                    move |f| {
                        seen.set(seen.get() + 1);
                        data.for_each(|cap, _| held = Some(cap));
                        if !f[1].less_equal(&5) {
                            held.take();
                        }
                    }
                });
            });
            (input, clock)
        });
        clock.advance_to(1);
        input.send(1);
        input.advance_to(1);
        settle(worker);
        calls.set(0);
        clock.advance_to(6);
        settle(worker);
        assert_eq!(calls.take(), 1);
        clock.advance_to(7);
        settle(worker);
        assert_eq!(calls.take(), 0);
        drop((input, clock));
        settle(worker);
        assert!(!worker.step());
    });
}

// Both workers see one global clock. Only worker zero holds capabilities.
// There are no outputs at either region boundary.
#[test]
fn only_the_worker_with_capabilities_needs_a_turn() {
    use std::time::{Duration, Instant};
    for mode in [ProgressMode::Demand, ProgressMode::Eager] {
        let mut config = timely::Config::process(2);
        config.worker = config.worker.progress_mode(mode);
        let results = timely::execute(config, |worker| {
            let wants = worker.index() == 0;
            let visits = Rc::new(Cell::new(0usize));
            let seen = Rc::clone(&visits);
            let (mut clock, probe) = worker.dataflow::<u64, _, _>(|root| {
                let (clock, stream) = root.new_input::<Vec<u64>>();
                let (probe, stream) = stream.probe();
                root.region(|outer| {
                    let stream = stream.enter(outer);
                    outer.region(|inner| {
                        let mut op = OperatorBuilder::new("Local hold".into(), inner);
                        op.new_input(stream.enter(inner), Pipeline);
                        op.set_notify_for(0, IfCapability);
                        op.new_output::<Vec<u64>>();
                        op.new_output::<Vec<u64>>();
                        op.build(move |mut caps| {
                            let mut held = wants.then(|| caps.pop().unwrap().delayed(&5));
                            let mut second = held.clone();
                            move |f| {
                                if !f[0].less_equal(&2) {
                                    seen.set(seen.get() + 1);
                                    held.take();
                                }
                                if !f[0].less_equal(&5) {
                                    second.take();
                                }
                            }
                        });
                    });
                });
                (clock, probe)
            });
            let deadline = Instant::now() + Duration::from_secs(10);
            let mut observations = Vec::new();
            for time in [1, 3, 6, 7] {
                clock.advance_to(time);
                while probe.less_than(&time) && Instant::now() < deadline {
                    worker.step();
                }
                for _ in 0..32 {
                    worker.step();
                }
                observations.push((!probe.less_than(&time), visits.take()));
            }
            drop(clock);
            observations
        })
        .unwrap()
        .join();
        let observations = results.into_iter().map(Result::unwrap).collect::<Vec<_>>();
        assert_eq!(
            observations[0],
            [(true, 0), (true, 1), (true, 1), (true, 0)]
        );
        assert_eq!(observations[1], [(true, 0); 4]);
    }
}
