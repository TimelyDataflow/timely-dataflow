//! Network initialization.

use std::sync::Arc;
use crate::networking::create_sockets;
use super::tcp::{send_loop, recv_loop};
use crate::allocator::ProcessBuilder;
use super::allocator::{TcpBuilder, new_vector};
use super::stream::Stream;

/// Join handles for send and receive threads.
///
/// On drop, the guard joins with each of the threads to ensure that they complete
/// cleanly and send all necessary data.
pub struct CommsGuard {
    send_guards: Vec<::std::thread::JoinHandle<()>>,
    recv_guards: Vec<::std::thread::JoinHandle<()>>,
}

impl Drop for CommsGuard {
    fn drop(&mut self) {
        let mut first_panic: Option<&'static str> = None;
        for handle in self.send_guards.drain(..) {
            if handle.join().is_err() && first_panic.is_none() {
                first_panic = Some("Send thread panic");
            }
        }
        // println!("SEND THREADS JOINED");
        for handle in self.recv_guards.drain(..) {
            if handle.join().is_err() && first_panic.is_none() {
                first_panic = Some("Recv thread panic");
            }
        }
        // println!("RECV THREADS JOINED");
        if let Some(msg) = first_panic {
            if !::std::thread::panicking() {
                panic!("{}", msg);
            }
        }
    }
}

use crate::logging::CommunicationSetup;

/// Initializes network connections.
///
/// `process_allocators` is a vector of pre-built intra-process allocator builders, one per local
/// worker thread, that will be wrapped by the TCP layer for cross-process communication. Callers
/// (typically `Config::try_build`) construct this vector by calling
/// `Process::new_vector(...).into_iter().map(ProcessBuilder::Process).collect()` (or the
/// `ProcessBinary` variant for the zero-copy flavor).
pub fn initialize_networking(
    process_allocators: Vec<ProcessBuilder>,
    addresses: Vec<String>,
    my_index: usize,
    threads: usize,
    noisy: bool,
    hooks: crate::Hooks,
)
-> ::std::io::Result<(Vec<TcpBuilder>, CommsGuard)>
{
    let sockets = create_sockets(addresses, my_index, noisy)?;
    initialize_networking_from_sockets(process_allocators, sockets, my_index, threads, hooks)
}

/// Initialize send and recv threads from sockets.
///
/// This method is available for users who have already connected sockets and simply wish to construct
/// a vector of process-local allocators connected to instantiated send and recv threads.
///
/// It is important that the `sockets` argument contain sockets for each remote process, in order, and
/// with position `my_index` set to `None`.
pub fn initialize_networking_from_sockets<S: Stream + 'static>(
    process_allocators: Vec<ProcessBuilder>,
    mut sockets: Vec<Option<S>>,
    my_index: usize,
    threads: usize,
    hooks: crate::Hooks,
)
-> ::std::io::Result<(Vec<TcpBuilder>, CommsGuard)>
{
    // Sockets are expected to be blocking,
    for socket in sockets.iter_mut().flatten() {
        socket.set_nonblocking(false).expect("failed to set socket to blocking");
    }

    let processes = sockets.len();

    let (builders, promises, futures) = new_vector(process_allocators, my_index, processes, hooks.refill.clone(), hooks.spill.clone());

    let mut promises_iter = promises.into_iter();
    let mut futures_iter = futures.into_iter();

    let mut send_guards = Vec::with_capacity(sockets.len());
    let mut recv_guards = Vec::with_capacity(sockets.len());

    // for each process, if a stream exists (i.e. not local) ...
    for (index, stream) in sockets.into_iter().enumerate().filter_map(|(i, s)| s.map(|s| (i, s))) {
        let remote_recv = promises_iter.next().unwrap();

        {
            let log_sender = Arc::clone(&hooks.log_fn);
            let stream = stream.try_clone()?;
            let spill = hooks.spill.clone();
            let join_guard =
            ::std::thread::Builder::new()
                .name(format!("timely:send-{}", index))
                .spawn(move || {

                    let logger = log_sender(CommunicationSetup {
                        process: my_index,
                        sender: true,
                        remote: Some(index),
                    });

                    send_loop(stream, remote_recv, my_index, index, spill, logger);
                })?;

            send_guards.push(join_guard);
        }

        let remote_send = futures_iter.next().unwrap();

        {
            // let remote_sends = remote_sends.clone();
            let log_sender = Arc::clone(&hooks.log_fn);
            let stream = stream.try_clone()?;
            let refill = hooks.refill.clone();
            let join_guard =
            ::std::thread::Builder::new()
                .name(format!("timely:recv-{}", index))
                .spawn(move || {
                    let logger = log_sender(CommunicationSetup {
                        process: my_index,
                        sender: false,
                        remote: Some(index),
                    });
                    recv_loop(stream, remote_send, threads * my_index, my_index, index, refill, logger);
                })?;

            recv_guards.push(join_guard);
        }
    }

    Ok((builders, CommsGuard { send_guards, recv_guards }))
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::CommsGuard;

    #[test]
    fn comms_guard_joins_all_threads_before_repanicking() {
        let recv_finished = Arc::new(AtomicBool::new(false));
        let recv_flag = Arc::clone(&recv_finished);
        let guard = CommsGuard {
            send_guards: vec![std::thread::spawn(|| panic!("send failed"))],
            recv_guards: vec![std::thread::spawn(move || {
                std::thread::sleep(std::time::Duration::from_millis(20));
                recv_flag.store(true, Ordering::SeqCst);
            })],
        };
        let result = catch_unwind(AssertUnwindSafe(move || drop(guard)));
        assert!(result.is_err());
        assert!(recv_finished.load(Ordering::SeqCst));
    }

    #[test]
    fn comms_guard_drop_does_not_double_panic_while_unwinding() {
        let recv_finished = Arc::new(AtomicBool::new(false));
        let recv_flag = Arc::clone(&recv_finished);
        let result = catch_unwind(AssertUnwindSafe(move || {
            let _guard = CommsGuard {
                send_guards: vec![std::thread::spawn(|| panic!("send failed"))],
                recv_guards: vec![std::thread::spawn(move || {
                    recv_flag.store(true, Ordering::SeqCst);
                })],
            };
            panic!("caller unwinding");
        }));
        assert!(result.is_err());
        assert!(recv_finished.load(Ordering::SeqCst));
    }
}
