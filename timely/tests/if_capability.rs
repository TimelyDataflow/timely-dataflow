//! An `IfCapability` operator is scheduled by frontier changes after which its input no longer supports a capability it holds.

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;

use timely::dataflow::{Scope, Stream};
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::Capability;
use timely::dataflow::operators::generic::builder_rc::OperatorBuilder;
use timely::dataflow::operators::generic::OutputBuilder;
use timely::dataflow::operators::{Concat, Enter, Input, Leave, Probe};
use timely::logging::{StartStop, TimelyEvent, TimelyEventBuilder};
use timely::progress::Antichain;
use timely::progress::operate::FrontierInterest;
use timely::scheduling::Activator;

/// Each operator's name, its capability, and an activator to wake it.
type Held = Rc<RefCell<Vec<(String, Rc<RefCell<Option<Capability<u64>>>>, Activator)>>>;

/// Builds an operator named `name` that holds a capability at `hold` and declares `interest`.
///
/// Its summary from input to output advances times by `step`.
/// Unless it declares `Never`, it drops its capability once its input frontier passes `hold`.
/// With no `hold`, it drops its initial capability.
fn holder<'scope>(scope: Scope<'scope, u64>, stream: Stream<'scope, u64, Vec<u64>>, name: &str, hold: Option<u64>, interest: FrontierInterest, step: u64, held: &Held) -> Stream<'scope, u64, Vec<u64>> {
    let mut builder = OperatorBuilder::new(name.to_owned(), scope);
    let activator = scope.activator_for(builder.operator_info().address);
    let (output, output_stream) = builder.new_output::<Vec<u64>>();
    let mut input = builder.new_input_connection(stream, Pipeline, [(0, Antichain::from_elem(step))]);
    let mut output = OutputBuilder::from(output);
    builder.set_notify_for(0, interest);
    let held = Rc::clone(held);
    let name = name.to_owned();
    builder.build(move |mut caps| {
        let cap = Rc::new(RefCell::new(hold.map(|hold| caps.pop().unwrap().delayed(&hold))));
        held.borrow_mut().push((name, Rc::clone(&cap), activator));
        move |frontiers| {
            let mut output = output.activate();
            input.for_each(|time, data| { output.session(&time).give_container(data); });
            if let Some(hold) = hold {
                if interest != FrontierInterest::Never && !frontiers[0].less_equal(&hold) { cap.borrow_mut().take(); }
            }
        }
    });
    output_stream
}

/// Where the operator "Hold" sits, and what shares its scope.
#[derive(Clone, Copy)]
enum Shape {
    /// In the dataflow's root scope.
    Root,
    /// Alone in a region.
    Region,
    /// In a region, behind an operator whose summary advances times by one.
    Delayed,
    /// In a region, beside "Lag", which holds a capability at 0; both feed one region output.
    Sibling,
}

/// Runs Hold, holding a capability at `hold` and declaring `interest`, while the input frontier moves through `moves`.
///
/// Progress settles after each move.
/// Returns whether Hold still held its capability after each move, and how often Hold and the region were scheduled.
fn run(shape: Shape, interest: FrontierInterest, hold: u64, moves: Vec<u64>) -> (Vec<bool>, usize, usize) {
    timely::execute_directly(move |worker| {
        let names: Rc<RefCell<HashMap<usize, String>>> = Default::default();
        let starts: Rc<RefCell<HashMap<usize, usize>>> = Default::default();
        let (names2, starts2) = (Rc::clone(&names), Rc::clone(&starts));
        worker.log_register().unwrap().insert::<TimelyEventBuilder, _>("timely", move |_time, data| {
            for (_, event) in data.iter().flat_map(|d| d.iter()) {
                match event {
                    TimelyEvent::Operates(o) => { names2.borrow_mut().insert(o.id, o.name.clone()); }
                    TimelyEvent::Schedule(s) if s.start_stop == StartStop::Start => { *starts2.borrow_mut().entry(s.id).or_default() += 1; }
                    _ => {}
                }
            }
        });

        let held: Held = Default::default();
        let (mut input, probe) = worker.dataflow::<u64, _, _>(|scope| {
            let (input, stream) = scope.new_input::<Vec<u64>>();
            let (probe, stream) = stream.probe();
            let held = &held;
            match shape {
                Shape::Root => { holder(scope, stream, "Hold", Some(hold), interest, 0, held); }
                Shape::Region => scope.region(|inner| {
                    holder(inner, stream.enter(inner), "Hold", Some(hold), interest, 0, held).leave(scope);
                }),
                Shape::Delayed => scope.region(|inner| {
                    let delayed = holder(inner, stream.enter(inner), "Delay", None, FrontierInterest::Never, 1, held);
                    holder(inner, delayed, "Hold", Some(hold), interest, 0, held).leave(scope);
                }),
                Shape::Sibling => scope.region(|inner| {
                    let entered = stream.enter(inner);
                    let hold = holder(inner, entered.clone(), "Hold", Some(hold), interest, 0, held);
                    let lag = holder(inner, entered, "Lag", Some(0), FrontierInterest::Never, 0, held);
                    hold.concat(lag).leave(scope);
                }),
            }
            (input, probe)
        });

        let holding = |all: &Held| all.borrow().iter().any(|(name, cap, _)| name == "Hold" && cap.borrow().is_some());
        let mut history = Vec::new();
        for time in moves {
            input.advance_to(time);
            while probe.less_than(&time) { worker.step(); }
            // Let lazily sent progress land, so that it cannot schedule the region by accident.
            for _ in 0 .. 10 { worker.step(); }
            history.push(holding(&held));
        }
        let count = |name: &str| names.borrow().iter().filter(|(_, n)| *n == name).map(|(id, _)| starts.borrow().get(id).copied().unwrap_or(0)).sum::<usize>();
        let (hold_schedules, region_schedules) = (count("Hold"), count("Region"));

        for (_, cap, activator) in held.borrow_mut().drain(..) { cap.borrow_mut().take(); activator.activate(); }
        drop(input);
        while worker.step() { }
        worker.log_register().unwrap().remove("timely");
        (history, hold_schedules, region_schedules)
    })
}

#[test]
fn capability_ahead_sleeps() {
    // Hold's capability stays ahead of the frontier, so frontier moves need not schedule it.
    let moves: Vec<u64> = (1 ..= 100).collect();
    for shape in [Shape::Root, Shape::Region] {
        let (_, hold, region) = run(shape, FrontierInterest::IfCapability, 101, moves.clone());
        assert!(hold < 10, "Hold was scheduled {hold} times");
        assert!(region < 10, "the region was scheduled {region} times");
    }
}

#[test]
fn quiet_region_with_capability_ahead_sleeps() {
    // A region whose operators are `Never` is itself `IfCapability`, and sleeps while its capability is ahead.
    let moves: Vec<u64> = (1 ..= 100).collect();
    let (_, _, region) = run(Shape::Region, FrontierInterest::Never, 101, moves);
    assert!(region < 10, "the region was scheduled {region} times");
}

#[test]
fn passed_capability_wakes() {
    // Hold declares `Never` so that it keeps its capability at 0, which the frontier passes immediately.
    // The region, `IfCapability` by default, is scheduled by every move.
    let moves: Vec<u64> = (1 ..= 100).collect();
    let (_, _, region) = run(Shape::Region, FrontierInterest::Never, 0, moves);
    assert!(region >= 100, "the region was scheduled {region} times");
}

#[test]
fn wakes_when_frontier_passes_capability() {
    for shape in [Shape::Root, Shape::Region, Shape::Sibling] {
        let (history, _, _) = run(shape, FrontierInterest::IfCapability, 5, vec![3, 5, 10]);
        assert_eq!(history, vec![true, true, false]);
    }
}

#[test]
fn projects_frontier_through_summaries() {
    // Hold's input frontier is the region's input frontier plus one, so it passes 5 when the region's input reaches 5.
    let (history, _, _) = run(Shape::Delayed, FrontierInterest::IfCapability, 5, vec![3, 4, 5]);
    assert_eq!(history, vec![true, true, false]);
}

#[test]
fn wakes_on_own_capability_in_region_ahead_of_peers() {
    // Worker 0 holds a capability at 5 in a region; worker 1 holds one at 0 until released.
    // The region reports 0, which hides worker 0's capability at 5 from the region's parent.
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    let release = Arc::new(AtomicBool::new(false));
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let results = timely::execute(timely::Config::process(2), move |worker| {
        let (release, barrier) = (Arc::clone(&release), Arc::clone(&barrier));
        let index = worker.index();
        let activator = Rc::new(RefCell::new(None));
        let held: Rc<RefCell<Option<Capability<u64>>>> = Default::default();
        let (activator2, held2) = (Rc::clone(&activator), Rc::clone(&held));
        let (mut input, input_probe, probe) = worker.dataflow::<u64, _, _>(|scope| {
            let (input, stream) = scope.new_input::<Vec<u64>>();
            let (input_probe, stream) = stream.probe();
            let output_stream = scope.region(|inner| {
                let mut builder = OperatorBuilder::new("Hold".to_owned(), inner);
                *activator2.borrow_mut() = Some(inner.activator_for(builder.operator_info().address));
                let mut input_handle = builder.new_input(stream.enter(inner), Pipeline);
                let (output, output_stream) = builder.new_output::<Vec<u64>>();
                let mut output = OutputBuilder::from(output);
                builder.set_notify_for(0, FrontierInterest::IfCapability);
                let release = Arc::clone(&release);
                builder.build(move |mut capabilities| {
                    *held2.borrow_mut() = capabilities.pop();
                    move |frontiers| {
                        let mut output = output.activate();
                        input_handle.for_each(|time, data| { output.session(&time).give_container(data); });
                        let mut capability = held2.borrow_mut();
                        if let Some(cap) = capability.as_mut() {
                            if *cap.time() == 0 && (index == 0 || release.load(Ordering::SeqCst)) { cap.downgrade(&5); }
                        }
                        if capability.as_ref().is_some_and(|cap| *cap.time() == 5 && !frontiers[0].less_equal(&5)) {
                            *capability = None;
                        }
                    }
                });
                output_stream.leave(scope)
            });
            let (probe, _) = output_stream.probe();
            (input, input_probe, probe)
        });

        input.advance_to(3);
        while input_probe.less_than(&3) { worker.step(); }
        // Let every progress message from the first move land on both workers.
        for _ in 0 .. 3 {
            for _ in 0 .. 10 { worker.step(); }
            barrier.wait();
        }
        input.advance_to(10);
        while input_probe.less_than(&10) { worker.step(); }
        for _ in 0 .. 10 { worker.step(); }
        let released_while_peer_behind = held.borrow().is_none();

        if index == 1 { release.store(true, Ordering::SeqCst); }
        held.borrow_mut().take();
        activator.borrow().as_ref().unwrap().activate();
        input.close();
        while probe.less_than(&10) { worker.step(); }
        (index, released_while_peer_behind)
    }).unwrap().join();

    for result in results {
        let (index, released) = result.unwrap();
        if index == 0 { assert!(released, "worker 0 slept through the frontier passing its capability"); }
    }
}
