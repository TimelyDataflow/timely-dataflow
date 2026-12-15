# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.33.0](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.32.0...timely-v0.33.0) - 2026-12-15

### Other

- Account for unordered input capability changes during construction ([#841](https://github.com/TimelyDataflow/timely-dataflow/pull/841))
- Log each operator's frontier interest with its summary ([#836](https://github.com/TimelyDataflow/timely-dataflow/pull/836))
- inspect and inspect_stamped do not observe frontiers ([#834](https://github.com/TimelyDataflow/timely-dataflow/pull/834))

## [0.32.0](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.31.0...timely-v0.32.0) - 2026-11-04

This release changes how messages are stamped, and it removes the notificator and the operators that read a time off a capability.
Idle workers poll before they park, and progress tracking does less work on hot paths.

### Breaking changes

- **Message stamps are sets of times.** A message's stamp is now a multiset of timestamps instead of one time.
  Singleton stamps behave as before.
  An empty stamp makes no progress claims. ([#813](https://github.com/TimelyDataflow/timely-dataflow/pull/813))
- **`InputCapability::time()` is now `least()`.** It exists only for `TotalOrder` and returns `Option<&T>`.
  It returns `None` when no capabilities stamped the message.
  `retain(port)` is now `retain_least(port)`, and the `Deref` to `T` is gone.
  Partially ordered times should use `stamp()` and `retain_stamp()`. ([#817](https://github.com/TimelyDataflow/timely-dataflow/pull/817))
- **The notificator is removed.** `Notificator`, `FrontierNotificator`, `unary_notify`, and `binary_notify` are gone.
  To wait for a time, hold capabilities in a map keyed by time, and check them against the input frontiers. ([#819](https://github.com/TimelyDataflow/timely-dataflow/pull/819))
- **Operators that read a time off the capability are removed.** This covers `delay`, `delay_batch`, `delay_total`, `count`, `accumulate`, `aggregate`, `state_machine`, `branch`, `branch_when`, and `reclock`.
  It also covers the flow-controlled `iterator_source` and `ResultStream`.
  For the container-generic form, use `ok_err` in `core`. ([#818](https://github.com/TimelyDataflow/timely-dataflow/pull/818))
- **Stamp deserialization requires `T: Ord`.** Deserialization sorts the elements, because the bytes need not come from a valid `Stamp`.
  The bound applies to `Stamp`, `Event`, `Message`'s `Bytesable` impl, and `EventReader`'s `EventIterator` impl. ([#823](https://github.com/TimelyDataflow/timely-dataflow/pull/823))
- **`SharedProgress` has a new field, `pushed`.** Code that builds it with a struct literal must set the field. ([#832](https://github.com/TimelyDataflow/timely-dataflow/pull/832))

### Added

- `CapabilitySet` can serve as a session capability.
  `InputCapability::stamp()` and `retain_stamp()` expose the full stamp. ([#813](https://github.com/TimelyDataflow/timely-dataflow/pull/813))
- `timely::scheduling::current` reports the identifier of the operator scheduled on this thread.
  A host can call `current::enter` to charge outside work to an operator. ([#831](https://github.com/TimelyDataflow/timely-dataflow/pull/831))
- `WorkerConfig::idle_spin`, set with `--idle-spin MICROS`, sets how long an idle worker polls before it parks.
  The default is 10 µs. ([#816](https://github.com/TimelyDataflow/timely-dataflow/pull/816))

### Fixed

- Counting pushers track a dirty bit explicitly.
  This fixes a missed flush reported in #824. ([#825](https://github.com/TimelyDataflow/timely-dataflow/pull/825))
- Feedback edges drop messages with empty stamps.
  Those messages could circulate a loop without progress tracking seeing them. ([#823](https://github.com/TimelyDataflow/timely-dataflow/pull/823))

### Performance

- Workers poll before they park, signal peers less often, and serialize broadcasts once. ([#816](https://github.com/TimelyDataflow/timely-dataflow/pull/816))
- Records that enter or leave a nested scope schedule their recipients in the same pass that moves them.
  This means fewer progress batches and less latency. ([#832](https://github.com/TimelyDataflow/timely-dataflow/pull/832))
- Frontier updates skip a rebuild when a positive count cannot change the frontier.
  In one instrumented Differential BFS run, this avoided 9,808 of 71,806 rebuilds. ([#829](https://github.com/TimelyDataflow/timely-dataflow/pull/829))
- Lazy progress reporting skips count scans it does not need. ([#830](https://github.com/TimelyDataflow/timely-dataflow/pull/830))

## [0.31.0](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.30.0...timely-v0.31.0) - 2026-07-14

This release continues excising monomorphization sprawl from the progress subsystem: `PortConnectivity`'s map becomes a sorted `Vec`, removing the last `BTreeMap` and `HashMap` from progress tracking (9.1% fewer LLVM lines on the `bfs` example), alongside clone and allocation trimming on hot paths.

### Breaking changes

- **`PortConnectivity` splits into a builder and a frozen reader**, and `Operate::initialize` now returns the frozen form. This type is largely internal; the surface change is below. ([#802](https://github.com/TimelyDataflow/timely-dataflow/pull/802), [#804](https://github.com/TimelyDataflow/timely-dataflow/pull/804))

| 0.30 | 0.31 |
| --- | --- |
| `PortConnectivity::insert(i, e) -> bool` | `PortConnectivityBuilder::insert(i, e)` (no return) |
| `PortConnectivity::insert_ref(i, &e) -> bool` | removed; build an `Antichain` and use `add_port` |
| `PortConnectivity::add_port` (panics on duplicate port) | `PortConnectivityBuilder::add_port` (merges duplicate) |
| `tree: BTreeMap<usize, Antichain>` field | gone; construct via `PortConnectivityBuilder::freeze()` |
| `impl FromIterator for PortConnectivity` | `impl FromIterator for PortConnectivityBuilder` |
| `get`, `iter_ports` | unchanged, on the frozen `PortConnectivity` |
| — | `impl IntoIterator for PortConnectivity` (new, consuming) |

### Other

- Removed all `BTreeMap` and `HashMap` from the progress subsystem: `is_acyclic` uses dense per-location in-degree counts, and `summarize_outputs` iterates semi-naively over binary-sized sorted runs. `bfs` example: 254,560 → 231,310 LLVM lines. ([#802](https://github.com/TimelyDataflow/timely-dataflow/pull/802))
- Move rather than clone summaries in `Tracker::allocate_from` and `Subgraph::initialize`. ([#804](https://github.com/TimelyDataflow/timely-dataflow/pull/804))
- Removed several clones on progress hot paths: `Capability::drop`, `FrontierNotificator` delivery, capture, `Progcaster::recv`, `builder_raw`. ([#805](https://github.com/TimelyDataflow/timely-dataflow/pull/805))
- `builder_rc` trims the frontier/consumed/internal/produced bookkeeping vector capacities at build. ([#806](https://github.com/TimelyDataflow/timely-dataflow/pull/806))

## [0.30.0](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.29.0...timely-v0.30.0) - 2026-05-28

This release adds opt-in spill-to-disk support for the zero-copy network allocator, makes `Bytes` `Sync` (a soundness fix), and continues trimming compile-time monomorphization sprawl.

### Breaking changes

- **`Bytes` is now `Sync`, and byte buffers must be `Send`.** `timely_bytes::arc::Bytes` now implements `Sync` in addition to `Send`. To make both impls sound, `BytesMut::from` now requires its payload to be `Send`. This is a breaking change to `timely_communication`: `BytesRefill::logic` now produces `Box<dyn DerefMut<Target=[u8]> + Send>` rather than `Box<dyn DerefMut<Target=[u8]>>`. Custom refills whose buffer type wraps a raw pointer (e.g. `NonNull`) must assert `unsafe impl Send` on that type. ([#800](https://github.com/TimelyDataflow/timely-dataflow/pull/800))
- **`ToStreamBuilder`** exposes the item type via the `Item` associated type instead of a trait-level generic, and the container builder moves to a method-level generic. This enables method-call syntax: `(0..3).to_stream_with_builder::<_, CapacityContainerBuilder<_>>(scope)` instead of the UFCS form `ToStreamBuilder::<CapacityContainerBuilder<_>>::to_stream_with_builder(0..3, scope)`. ([#792](https://github.com/TimelyDataflow/timely-dataflow/pull/792))

### Added

- **Spill-to-disk for the zero-copy allocator (`timely_communication`).** A new `allocator::zero_copy::spill` module lets a `MergeQueue` shed resident bytes under memory pressure. It composes three pluggable traits: `SpillPolicy` (whether and how to reshape a queue on each `extend`), `BytesSpill` (where spilled bytes go — file, object store, mock, …), and `BytesFetch` (reads them back). The shipped `threshold::Threshold` policy spills the middle of a queue once resident bytes exceed configurable threshold/reserve/budget knobs. It is opt-in via the `spill` hook on the communication configuration and defaults to `None`, so existing deployments are unaffected. See the `spill_stress` and `spill_compare` examples. ([#789](https://github.com/TimelyDataflow/timely-dataflow/pull/789), [#791](https://github.com/TimelyDataflow/timely-dataflow/pull/791))
- `logging::Registry::names` iterates the names of the currently bound loggers. ([#795](https://github.com/TimelyDataflow/timely-dataflow/pull/795))

### Other

- Updated the `columnar` dependency to 0.13.
- Hoisted the per-update rebuild check out of `MutableAntichain::update_iter` into a `requires_rebuild` helper generic only over the timestamp, reducing monomorphization sprawl (~1600 fewer LLVM lines on the `event_driven` example). ([#797](https://github.com/TimelyDataflow/timely-dataflow/pull/797))

## [0.29.0](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.28.1...timely-v0.29.0) - 2026-04-13

The theme in this release is simplifying specialization by removing monomorphization sprawl.
The `Scope` trait that used to have numerous implementors is now a concrete type that only varies with lifetime and timestamp.
Operator closures are boxed by default.
These resulted in a ~25% reduction in LLVM lines in Materialize.

Some forms of specialization have vanished; reach out if you relied on them.
Also, check out the `Scope::scoped_raw` method for more flexibility in assembling scopes.

### Scope is now a lightweight, Copy handle

`Scope` has been substantially simplified. It is now a concrete `Copy` type rather than a trait:

```rust
pub struct Scope<'scope, T: Timestamp> {
    subgraph: &'scope RefCell<SubgraphBuilder<T>>,
    worker:   &'scope Worker,
}
```

Previously, `Scope` was a trait (implemented by `Child`) and code was generic over `G: Scope`.
Now `Scope` is a concrete type parameterized by a lifetime and its timestamp, previously hidden in the `G: Scope` implementation, and now code uses `Scope<'scope, T>` directly.

- **`Scope` is a concrete type, not a trait.** The `Child` type is gone. Where you previously had a generic parameter `G: Scope` or `G: Scope<Timestamp = T>`, you now use `Scope<'scope, T>` directly. This means replacing a type-level generic with a lifetime and a concrete timestamp type — you may need to introduce `'scope` and `T: Timestamp` where they weren't needed before, and remove `G` from your generic parameter lists.
- **`Scope` implements `Copy`.** It is passed by value to dataflow closures and operator constructors. The `FnOnce(&Scope<T>)` pattern becomes `FnOnce(Scope<T>)`.
- **`AsWorker` and `Scheduler` traits are removed.** Their methods are now inherent on `Worker`. Access the worker from a scope via `scope.worker()`.
- **All `Scope` methods take `&self`, not `&mut self`.** Extension traits that took `&mut self` on `Scope` (e.g., `Input`, `Feedback`, `UnorderedInput`) now take `&self`.

#### Migration guide

| Before (0.28) | After (0.29) |
|---|---|
| `G: Scope` or `G: Scope<Timestamp = T>` | `Scope<'scope, T>` |
| `Child<'scope, _, T>` | `Scope<'scope, T>` |
| `AsWorker::logging(&scope)` | `scope.worker().logging()` |
| `use timely::scheduling::Scheduler;` | *(remove — methods are inherent on `Worker`)* |
| `FnOnce(&mut Scope<T>)` | `FnOnce(Scope<T>)` |
| `scope: &Scope<'scope, T>` in free functions | `scope: Scope<'scope, T>` |

### Other

- Box operator logic by default ([#786](https://github.com/TimelyDataflow/timely-dataflow/pull/786))
- Remove `Allocate` trait; replace with `Allocator`. ([#778](https://github.com/TimelyDataflow/timely-dataflow/pull/778))
- Checks for WASM compatibility ([#777](https://github.com/TimelyDataflow/timely-dataflow/pull/777))

## [0.28.1](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.28.0...timely-v0.28.1) - 2026-04-03

### Other

- Arc based event iterator ([#772](https://github.com/TimelyDataflow/timely-dataflow/pull/772))

## [0.28.0](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.27.0...timely-v0.28.0) - 2026-03-25

### Added

- Per-input frontier interest via `FrontierInterest` enum (`Always`, `IfCapability`, `Never`), enabling lazy scheduling where operators only wake on frontier changes when they hold capabilities. Replaces `set_notify(bool)` with `set_notify_for(input, FrontierInterest)`. ([#754](https://github.com/TimelyDataflow/timely-dataflow/pull/754))
- New `event_driven.rs` example demonstrating lazy scheduling within regions ([#754](https://github.com/TimelyDataflow/timely-dataflow/pull/754))
- Logging chapter in the mdbook with detailed documentation of `TimelyEvent` variants, operator/channel mapping, scope boundary conventions, and reachability logging ([#766](https://github.com/TimelyDataflow/timely-dataflow/pull/766), [#767](https://github.com/TimelyDataflow/timely-dataflow/pull/767), [#768](https://github.com/TimelyDataflow/timely-dataflow/pull/768))
- Documentation on execution idioms: stepping, running to completion, and event-driven patterns ([#770](https://github.com/TimelyDataflow/timely-dataflow/pull/770))

### Changed

- **Breaking:** `Operate` is now a builder trait. `get_internal_summary` is renamed to `initialize` and consumes `self`, returning `(Connectivity, SharedProgress, Box<dyn Schedule>)`. Custom operators must be updated. ([#756](https://github.com/TimelyDataflow/timely-dataflow/pull/756))
- **Breaking:** `MutableAntichain::new_bottom` renamed to `from_elem` ([#758](https://github.com/TimelyDataflow/timely-dataflow/pull/758))
- **Breaking:** `BytesMut::try_regenerate` now returns `Option<bool>` instead of panicking on type mismatch ([#759](https://github.com/TimelyDataflow/timely-dataflow/pull/759))
- **Breaking:** `vec::Partition` trait signature simplified; type parameters `D2` and `F` moved from the trait to the method ([#759](https://github.com/TimelyDataflow/timely-dataflow/pull/759))
- Default progress mode changed from `Eager` to `Demand` for more efficient progress tracking ([#758](https://github.com/TimelyDataflow/timely-dataflow/pull/758))
- Progress tracking `Tracker` internals converted to columnar representation for better cache locality ([#762](https://github.com/TimelyDataflow/timely-dataflow/pull/762))
- Updated to columnar 0.12 ([#769](https://github.com/TimelyDataflow/timely-dataflow/pull/769))

### Removed

- **Breaking:** `Operate::set_external_summary` removed; operators are no longer scheduled during dataflow construction. Probe initialization corrected to not require this. ([#592](https://github.com/TimelyDataflow/timely-dataflow/pull/592))
- **Breaking:** `Input::epoch()` removed; use `Input::time()` instead ([#758](https://github.com/TimelyDataflow/timely-dataflow/pull/758))

### Fixed

- Extensive mdbook documentation fixes: broken links, outdated API signatures, untested examples converted to compile-checked blocks ([#760](https://github.com/TimelyDataflow/timely-dataflow/pull/760))

## [0.27.0](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.26.1...timely-v0.27.0) - 2026-03-03

### Other

- Return input stream ([#747](https://github.com/TimelyDataflow/timely-dataflow/pull/747))
- MRSV 1.86 ([#748](https://github.com/TimelyDataflow/timely-dataflow/pull/748))
- Avoid allocations when sorting ([#751](https://github.com/TimelyDataflow/timely-dataflow/pull/751))
- Assert if a second pusher is added without upgrading ([#750](https://github.com/TimelyDataflow/timely-dataflow/pull/750))
- Reorganize types and traits to deprioritize `Vec` streams ([#746](https://github.com/TimelyDataflow/timely-dataflow/pull/746))
- Replace seeded rand datagen with hash functions ([#745](https://github.com/TimelyDataflow/timely-dataflow/pull/745))
- `Tee` implementation without `Clone` requirement ([#744](https://github.com/TimelyDataflow/timely-dataflow/pull/744))
- Bump oldest Rust version from 1.79 to 1.85 ([#743](https://github.com/TimelyDataflow/timely-dataflow/pull/743))
- Delay/retain input capabilities for specific outputs ([#738](https://github.com/TimelyDataflow/timely-dataflow/pull/738))

### Streams are not backed by vectors by default

Timely streams are now container-oriented by default, rather than vector-oriented.
Timely has historically had the `Stream` type mean "A stream that transports vectors of items".
This was a helpful opinion early days when the goal was to make the first programs easy to type.
Since, we've learned that vectors and Rust ownership can be a performance anti-pattern:
exchanging owned data and e.g. deallocation obligations among workers is effectively an allocator microbenchmark.

Instead, we've renamed `Stream` to `StreamVec` and moved the associated operators to a `operators::vec` module.
The previous `StreamCore` that works with general containers has been promoted to `Stream`, and is the recommended type.
Many/most of the timely operators work over arbitrary containers, and are defined on the new `Stream`.
The `Stream::container<C>()` method has proven useful for "hinting" at the container type you intend.

### Streams are not Clone by default

Timely streams are now non-clone by default.
Streams do implement clone when their containers can be cloned.
This allows the use of non-clone containers, and for users to ensure (by not advertising `Clone`) that their streams are not unintentionally cloned.
A low-friction migration is to require `Clone` for transmitted types, and call `.clone()` on the stream when you would use it.
Idiomatically, most operations now take a `Stream` rather than a `&Stream`, and we've found that adopting this migration helps as well.
There is a low cost to cloning a stream that you only use once: one additional virtual call will occur for each container shipped along it.

## [0.26.0](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.25.1...timely-v0.26.0) - 2026-02-03

### Other

- Streaming columnar.rs example ([#732](https://github.com/TimelyDataflow/timely-dataflow/pull/732))
- Correct _notify docs ([#731](https://github.com/TimelyDataflow/timely-dataflow/pull/731))
- Remove InputSession ([#729](https://github.com/TimelyDataflow/timely-dataflow/pull/729))
- Remove push counter's give ([#723](https://github.com/TimelyDataflow/timely-dataflow/pull/723))

## [0.25.1](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.25.0...timely-v0.25.1) - 2025-10-28

This release fixes an issue with corrupted progress traffic when using the push counter's `give` function.
In Timely, we use it within the replay and probe operators, but downstream crates might use it in more
places. Do not use version v0.25.0.

- Record progress updates for direct container sends ([#721](https://github.com/TimelyDataflow/timely-dataflow/pull/721))

## [0.25.0](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.24.0...timely-v0.25.0) - 2025-10-23

The timely operator architecture has changed a bit, for the better but with footguns for migration.
Timely operators used to fuse sessions opened with the same capabilities, allowing one to treat session creation as low cost.
This behavior has been stopped, and the data sent into one session will be formed into one container.
Sessions will supply and use their own container builder, and the recommended fix is to consolidate output you want to send by session.

The change comes because the embedded container builder is at odds with folks who want to bring their own containers.
The refactoring de-embeds the container builder, surfacing it to "user code" but at the expense of being unable to chain across sessions.

To make it easier to bundle work by sessions, input handles provide a new `for_each_time` method that provide input collections grouped by time.
This allows many operators to draw down these groups by time, perform the work and create one session to transmit the results.
This should be strictly better than not doing it, and relying on timely to fuse sessions, as it ensures all work that can be fused is fused.

### Other

- Remove constraints from container builders ([#712](https://github.com/TimelyDataflow/timely-dataflow/pull/712))
- Update various dependencies ([#719](https://github.com/TimelyDataflow/timely-dataflow/pull/719))
- Provide access for wrapped builder ([#717](https://github.com/TimelyDataflow/timely-dataflow/pull/717))
- Pivot container builders above capability checking ([#715](https://github.com/TimelyDataflow/timely-dataflow/pull/715))
- Add and use `InputSession` ([#716](https://github.com/TimelyDataflow/timely-dataflow/pull/716))
- Remove Container argument from Counter ([#714](https://github.com/TimelyDataflow/timely-dataflow/pull/714))
- Remove Hash from Timestamp ([#713](https://github.com/TimelyDataflow/timely-dataflow/pull/713))
- Remove IterContainer ([#707](https://github.com/TimelyDataflow/timely-dataflow/pull/707))
- Replace ExchangeCore with DistributePact ([#711](https://github.com/TimelyDataflow/timely-dataflow/pull/711))
- Create pact for Distributors ([#709](https://github.com/TimelyDataflow/timely-dataflow/pull/709))

## [0.24.0](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.23.0...timely-v0.24.0) - 2025-08-28

This version of Timely has some exciting new features.

* The `Distributor` trait offers a generalization of the `Exchange` type. It allows users to define custom distribution
  strategies for routing data across workers. The `Exchange` type requires a row-by-row distribution and uses
  container builders to form batches of data, which limits its flexibility. The `Distributor` trait, on the other hand,
  allows users to define their own behavior for distributing data, and does not need to work row-by-row.
  It only needs to uphold progress tracking requirements, which are that the amount of records on the input
  matches those on the output.
* We split the `Container` trait into multiple traits. The `Accountable` trait indicates the number of records
  in a container for progress tracking and is the only required trait for a container.
  The `iter` and `drain` functions are part of the new `IterContainer` and `DrainContainer` traits.
  We do not require all containers to provide all of these traits, and it is mostly high-level operators that require
  a container to implement them. We alos removed the `clear` function from containers as it
  is not well-defined in all cases, for example for immutable data.
* The `Map` trait offers a `flat_map_builder` function to accumulate flatmap logic.

### Other

- Introduce builder for flatmap operators ([#704](https://github.com/TimelyDataflow/timely-dataflow/pull/704))
- Container rework ([#697](https://github.com/TimelyDataflow/timely-dataflow/pull/697))
- Distributor trait ([#700](https://github.com/TimelyDataflow/timely-dataflow/pull/700))

## [0.23.0](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.22.0...timely-v0.23.0) - 2025-08-28

### Other

- Remove some quadratic behavior from propagate_all
- Remove T, C parameters from LogPuller/Pusher

## [0.22.0](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.21.5...timely-v0.22.0) - 2025-08-15

### Other

- Merge pull request #687 from antiguru/exchange_new
- Manually implement
- use length prefixed encoding to reliably receive events
- eliminate moving in and out of sessions
- replace custom enum with Result
- use less unreachable statements
- emit data with the same capability they came in with
- process input in sorted time order
- lazily create and then reuse output sessions
- Deflake tests by avoiding port conflict
- Remove GuardedProgressEvent
- Remove GuardedMessageEvent
- Update timely/src/dataflow/operators/capability.rs
- Avoid capability validity scan with explicit index
- Downgrade capability validity test to debug_assert

## [0.21.5](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.21.4...timely-v0.21.5) - 2025-08-05

### Other

- Update to columnar 0.10 and make flush public
- Upgrade to columnar 0.9
# Changelog

All notable changes to this project will be documented in this file.

## [0.21.4](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.21.3...timely-v0.21.4) - 2025-07-06

### Other

- Update for Columnar 0.7
- Disable notifications for some operators

## [0.21.3](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.21.2...timely-v0.21.3) - 2025-06-24

### Other

- Improve doc
- Always assert
- Guard against data loss
- Rename to relax
- Also flush session buffer
- Flush container builders in exchange

## [0.21.2](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.21.1...timely-v0.21.2) - 2025-06-24

### Other

- Merge pull request #671 from antiguru/log_channel_typ
- Log channel container type

## [0.21.1](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.21.0...timely-v0.21.1) - 2025-06-17

### Other

- Fix nightly compile warnings ([#670](https://github.com/TimelyDataflow/timely-dataflow/pull/670))
- Avoid compile warnings on nightly ([#669](https://github.com/TimelyDataflow/timely-dataflow/pull/669))
- Derive Copy

## [0.21.0](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.20.0...timely-v0.21.0) - 2025-05-09

### Other

- Remove crossbeam uses
- Tidy various logging uses
- Make std::time::Instant optional
- Merge pull request #662 from frankmcsherry/further_cleanup
- Switch to finish_non_exhaustive()
- Merge branch 'master' into docs

## [0.20.0](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.19.0...timely-v0.20.0) - 2025-03-28

### Other

- Update timely/src/progress/operate.rs
- Add scaling test
- Switch builder API to port-identified iterators
- Adjust reachability logic to be more linear
- Swap PortConnectivity implementation from Vec to BTreeMap
- Support optional path summaries for disconnected ports
- Make PortConnectivity API more explicit
- Make PortConnectivity a struct, with sufficient methods
- Introduce Connectivity and PortConnectivity type aliases
- Add clippy lints ([#659](https://github.com/TimelyDataflow/timely-dataflow/pull/659))
- Add miri test ([#655](https://github.com/TimelyDataflow/timely-dataflow/pull/655))

## [0.19.0](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.18.1...timely-v0.19.0) - 2025-02-28

### Other

- Use `dep` syntax with `getopts` ([#591](https://github.com/TimelyDataflow/timely-dataflow/pull/591))
- Make Buffer::push_into private ([#649](https://github.com/TimelyDataflow/timely-dataflow/pull/649))
- Remove columnation and flatcontainer deps ([#647](https://github.com/TimelyDataflow/timely-dataflow/pull/647))

## [0.18.1](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.18.0...timely-v0.18.1) - 2025-02-12

### Other

- Update columnar to 0.3, make workspace dependency ([#639](https://github.com/TimelyDataflow/timely-dataflow/pull/639))

## [0.18.0](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.17.1...timely-v0.18.0) - 2025-02-12

### Other

- Update columnar to 0.3, and columnar example ([#635](https://github.com/TimelyDataflow/timely-dataflow/pull/635))
- Convert Write::write to Write::write_all ([#636](https://github.com/TimelyDataflow/timely-dataflow/pull/636))
- Introduce foundation for broadcast channel ([#633](https://github.com/TimelyDataflow/timely-dataflow/pull/633))

## [0.17.1](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.17.0...timely-v0.17.1) - 2025-01-24

### Other

- Derive ord/eq traits for Product's columnar variant ([#630](https://github.com/TimelyDataflow/timely-dataflow/pull/630))

## [0.17.0](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.16.1...timely-v0.17.0) - 2025-01-23

### Other

- Move opinions about reachability logging into TrackerLogger ([#629](https://github.com/TimelyDataflow/timely-dataflow/pull/629))
- Align `Bytesable` messages to `u64` ([#614](https://github.com/TimelyDataflow/timely-dataflow/pull/614))
- Flatten reachability logging, log identifier ([#628](https://github.com/TimelyDataflow/timely-dataflow/pull/628))
- Log operator summaries using clever approach ([#626](https://github.com/TimelyDataflow/timely-dataflow/pull/626))
- Allow event iterators to surface owned data ([#627](https://github.com/TimelyDataflow/timely-dataflow/pull/627))
- Typed logging ([#624](https://github.com/TimelyDataflow/timely-dataflow/pull/624))

## [0.16.1](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.16.0...timely-v0.16.1) - 2025-01-16

### Other

- Avoid allocation in progcaster ([#622](https://github.com/TimelyDataflow/timely-dataflow/pull/622))
- Log action can distinguish data from flush ([#619](https://github.com/TimelyDataflow/timely-dataflow/pull/619))
- give_container for arbitrary container builders ([#621](https://github.com/TimelyDataflow/timely-dataflow/pull/621))
- Add an is_empty check before retrieving elapsed time. ([#620](https://github.com/TimelyDataflow/timely-dataflow/pull/620))
- Correct documentation for execute_from_args ([#617](https://github.com/TimelyDataflow/timely-dataflow/pull/617))

## [0.16.0](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.15.1...timely-v0.16.0) - 2025-01-09

### Other

- Define loggers in terms of container builders ([#615](https://github.com/TimelyDataflow/timely-dataflow/pull/615))
- Remove SizableContainer requirement from partition ([#612](https://github.com/TimelyDataflow/timely-dataflow/pull/612))

## [0.15.1](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.15.0...timely-v0.15.1) - 2024-12-18

### Other

- Remove worker identifier from logging ([#533](https://github.com/TimelyDataflow/timely-dataflow/pull/533))
- add `.partition()` for `StreamCore` (#610)
- Update columnar ([#611](https://github.com/TimelyDataflow/timely-dataflow/pull/611))
- Introduce columnar and derive extensively ([#608](https://github.com/TimelyDataflow/timely-dataflow/pull/608))

## [0.15.0](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.14.1...timely-v0.15.0) - 2024-12-05

### Other

- Prefer byteorder in place of bincode ([#607](https://github.com/TimelyDataflow/timely-dataflow/pull/607))
- Use help from columnar 0.1.1 ([#606](https://github.com/TimelyDataflow/timely-dataflow/pull/606))
- Reorganize `Container` traits ([#605](https://github.com/TimelyDataflow/timely-dataflow/pull/605))
- Robustify potential Bytes alignment
- Correct bincode call to use and update reader
- Demonstrate `columnar` stuff ([#586](https://github.com/TimelyDataflow/timely-dataflow/pull/586))
- Allow containers to specify their own serialization ([#604](https://github.com/TimelyDataflow/timely-dataflow/pull/604))
- Remove Container: Clone + 'static ([#540](https://github.com/TimelyDataflow/timely-dataflow/pull/540))
- Apply various Clippy recommendations ([#603](https://github.com/TimelyDataflow/timely-dataflow/pull/603))
- Several improvements around `Bytesable` and `Message`. ([#601](https://github.com/TimelyDataflow/timely-dataflow/pull/601))

## [0.14.1](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.14.0...timely-v0.14.1) - 2024-11-12

### Added

The type `timely::Message` is now publicly re-exported.

### Other

- Public Message type ([#599](https://github.com/TimelyDataflow/timely-dataflow/pull/599))

## [0.14.0](https://github.com/TimelyDataflow/timely-dataflow/compare/timely-v0.13.0...timely-v0.14.0) - 2024-11-11

### Added

The trait `communication::Bytesable`, for types that must be serialized into or from a `Bytes`, and stands in for "timely appropriate serialization".
The trait `communication::Exchangeable`, a composite trait bringing together the requirements on a type for it to be sent along a general purpose communication channel.

### Removed

The communication `Message` and `RefOrMut` types have been removed.
The `RefOrMut` type wrapped either a `&T` or a `&mut T`, but with the removal of `abomonation` it is always a `&mut T`.
The `Message` type was used to indicate the serialization / deserialization behavior, and these opinions (e.g. "use `bincode`") have been migrated to the core `timely` crate.

### Other

- Move opinions about encoding from `communication` to `timely`. ([#597](https://github.com/TimelyDataflow/timely-dataflow/pull/597))
- Rust updates, better doc testing ([#598](https://github.com/TimelyDataflow/timely-dataflow/pull/598))
- Simplify communication `Message` type ([#596](https://github.com/TimelyDataflow/timely-dataflow/pull/596))

## 0.13.0 - 2024-10-29

Changelog bankruptcy declared.

## 0.12.0

The `Timestamp` trait has a new method `minimim()` that replaces Timely's use of `Default::default()` for default capabilities. The most pressing reason for this is the use of signed integers for timestamps, where Timely would effectively prevent the use of negative numbers by providing the default value of zero for capabilities. This should not have reduced any functionality, but might provide surprising output for programs that use integer timestamps and do not first advance timestamps (the tidy `0` will be replaced with `_::min_value()`).

### Added

Timely configuration can now be done with the `worker::Config` type, which supports user-defined configuration options.
The `get` and `set` methods allow binding arbitrary strings to arbitrary types `T: Send + Sync + 'static`.
For example, differential dataflow uses this mechanism to configure its background compaction rates.

### Removed

Removed all deprecated methods and traits.

Timely no longer responds to the `DEFAULT_PROGRESS_MODE` environment variable. Instead, it uses the newly added `worker::Config`.

Removed the `sort` crate, whose sorting methods are interesting but not currently a core part of timely dataflow.

### Changed

The default progress mode changed from "eager" to "demand driven", which causes progress updates to be accumulated for longer before transmission. The eager default had the potential to produce catastrophically large volumes of progress update messages, for the benefit of a reduced critical path latency. The demand-driven default removes the potential for catastrophic failure at the expense of an increase minimal latency. This should give a better default experience as one scales up the to large numbers of workers.

## 0.11.0

Reduce the amount of log flushing, and increase the batching of log messages.

## 0.10.0

### Added

A `Worker` now has a `step_or_park(Option<Duration>)` method, which instructs the worker to take a step and gives it permission to park the worker thread for at most the supplied timeout if there is no work to perform. A value of `None` implies no timeout (unboundedly parked) whereas a value of `Some(0)` should return immediately. The communication layers are implemented to awaken workers if they receive new communications, and workers should hand out copies of their `Thread` if they want other threads to wake them for other reasons (e.g. queues from threads external to timely).

Communication `WorkerGuards` expose their underlying join handles to allow the main thread or others to unpark worker threads that may be parked (for example, after pushing new data into a queue shared with the worker).

## 0.9.0

### Added

The `OperatorInfo` struct now contains the full address of the operator as a `Vec<usize>`.

### Changed

The `source` operator requires a closure that accepts an `OperatorInfo` struct in addition to its initial capability. This brings it to parity with the other closure-based operators, and is required to provide address information to the operator.

The address associated with each operator, a `[usize]` used to start with the identifier of the worker hosting the operator, followed by the dataflow identifier and the path down the dataflow to the operator. The worker identifier has been removed.

The `Worker` and the `Subgraph` operator no longer schedules all of their child dataflows and scopes by default. Instead, they track "active" children and schedule only those. Operators become active by receiving a message, a progress update, or by explicit activation. Some operators, source as `source`, have no inputs and will require explicit activation to run more than once. Operators that yield before completing all of their work (good for you!) should explicitly re-activate themselves to ensure they are re-scheduled even if they receive no further messages or progress updates. Documentation examples for the `source` method demonstrate this.

The `dataflow_using` method has been generalized to support arbitrary dataflow names, loggers, and additional resources the dataflow should keep alive. Its name has been changed to `dataflow_core`.

You can now construct `feedback` operators with a `Default::default()` path summary, which has the ability to not increment timestamps. Instead of panicking, Timely's reachability module will inform you if a non-incrementing cycle is detected, at which point you should probably double check your code. It is not 100% known what the system will do in this case (e.g., the progress tracker may enter a non-terminating loop; this is on you, not us ;)).

## 0.8.0

This release made several breaking modifications to the types associated with scopes, and in particular the generic parameters for the `Child<'a, G: ScopeParent, T: Timestamp>` type. Where previously the `T` parameter would be the *new coordinate* to add to `G`'s timestamp, it is now the *new timestamp* including `G`'s timestamp as well. This was done to support a broader class of timestamps to be used, beyond always requiring product combinations with new timestamps.

Beneficial fallouts include our ability to remove `RootTimestamp`, as dataflows can now be timestamped by `usize` or other primitive timestamps. Yay!

### Added

- The communication crate now has a `bincode` feature flag which should swing serialization over to use serde's `Serialize` trait. While it seems to work the ergonomics are likely in flux, as the choice is crate-wide and doesn't allow you to pick and choose a la carte.

- Timestamps may now implement a new `Refines` trait which allows one to describe one timestamp as a refinement of another. This is mainly used to describe which timestamps may be used for subscopes of an outer scope. The trait describes how to move between the timestamps (informally: "adding a zero" and "removing the inner coordinate") and how to summarize path summaries for the refining timestamp as those of the refined timestamp.

### Changed

- Many logging events have been rationalized. Operators and Channels should all have a worker-unique identifier that can be used to connect their metadata with events involving them. Previously this was a bit of a shambles.

- The `Scope` method `scoped` now allows new scopes with non-`Product` timestamps. Instead, the new timestamp must implement `Refines<_>` of the parent timestamp. This is the case for `Product` timestamps, but each timestamp also refines itself (allowing logical regions w/o changing the timestamp), and other timestamp combinators (e.g. Lexicographic) can be used.

- Root dataflow timestamps no longer need to be `Product<RootTimestamp,_>`. Instead, the `_` can be used as the timestamp.

- The `loop_variable` operator now takes a timestamp summary for the timestamp of its scope, not just the timestamp extending its parent scope. The old behavior can be recovered with `Product::new(Default::default(), summary)`, but the change allows cycles in more general scopes and seemed worth it. The operator also no longer takes a `limit`, and if you need to impose a limit other than the summary returning `None` you should use the `branch_when` operator.

### Removed

- The `RootTimestamp` and `RootSummary` types have been excised. Where you previously used `Product<RootTimestamp,T>` you can now use `Product<(),T>`, or even better just `T`. The requirement of a worker's `dataflow()` method is that the timestamp type implement `Refines<()>`, which .. ideally would be true for all timestamps but we can't have a blanket implementation until specialization lands (I believe).

- Several race conditions were "removed" from the communication library. These mostly involved rapid construction of dataflows (data received before a channel was constructed would be dropped) and clean shutdown (a timely computation could drop and fail to ack clean shutdown messages).

## 0.7.0

### Added
- You can now construct your own vector of allocator builders and supply them directly to `timely::execute::execute_from`. Previously one was restricted to whatever a `Configuration` could provide for you. This should allow more pleasant construction of custom allocators, or custom construction of existing allocators.
- Each timely worker now has a log registry, `worker.log_registry()`, from which you can register and acquire typed loggers for named log streams. This supports user-level logging, as well as user-configurable timely logging. Timely logging is under the name `"timely"`.

### Changed
- The `Root` type has been renamed `Worker` and is found in the `::worker` module. The methods of the `ScopeParent` trait are now in the `::worker::AsWorker` trait.
- The communication `Allocate` trait's main method `allocate` now takes a worker-unique identifier to use for the channel. The allocator may or may not use the information (most often for logging), but they are allowed to be incorrect if one allocates two channels with the same identifier.
- A `CapabilityRef<T>` now supports `retain_for(usize)` which indicates a specific output port the capability should be retain for use with. The `retain()` method still exists for now and is equivalent to `retain(0)`. This change also comes with the *inability* to use an arbitrary `Capability<T>` with any output; using a capability bound to the wrong output will result in a run-time error.
- The `unary` and `binary` operators now provide `data` as a `RefOrMut`, which does not implement `DerefMut`. More information on how to port methods can be found [here](https://github.com/TimelyDataflow/timely-dataflow/pull/135#issuecomment-418355284).


### Removed
- The deprecated `Unary` and `Binary` operator extension traits have been removed in favor of the `Operator` trait that supports both of them, as well as their `_notify` variants.
