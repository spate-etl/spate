//! Running work for each item of a list as tasks, a bounded number at once.

use super::logged;
use std::future::Future;
use std::num::NonZeroUsize;
use std::panic::resume_unwind;
use tokio::task::JoinSet;

/// Run `work` for each of `items` as its own task, at most `cap` at once,
/// and return the outputs in the order of `items`.
///
/// A task that ends starts the next item. The first error to arrive returns
/// at once, and every task still running is aborted. Dropping the returned
/// future aborts them too. A panic in a task is logged at `ERROR` with
/// `name`, as [`spawn`](super::spawn) logs one.
///
/// # Errors
///
/// The first error a task returns, in the order the tasks end.
///
/// # Panics
///
/// When called outside a tokio runtime, as [`tokio::spawn`] does, and with
/// the panic of any task.
///
/// # Examples
///
/// ```
/// use std::num::NonZeroUsize;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let cap = NonZeroUsize::new(2).unwrap();
/// let doubled = spate_core::task::try_at_once("double", cap, [1, 2, 3], |n| async move {
///     Ok::<_, String>(n * 2)
/// })
/// .await;
/// assert_eq!(doubled, Ok(vec![2, 4, 6]));
/// # }
/// ```
pub async fn try_at_once<I, T, E, F, Fut>(
    name: &'static str,
    cap: NonZeroUsize,
    items: I,
    mut work: F,
) -> Result<Vec<T>, E>
where
    I: IntoIterator,
    F: FnMut(I::Item) -> Fut,
    Fut: Future<Output = Result<T, E>> + Send + 'static,
    T: Send + 'static,
    E: Send + 'static,
{
    let mut items = items.into_iter().enumerate();
    let mut outputs: Vec<Option<T>> = Vec::new();
    let mut running = JoinSet::new();
    loop {
        while running.len() < cap.get() {
            let Some((at, item)) = items.next() else {
                break;
            };
            outputs.push(None);
            let task = logged(name, work(item));
            #[expect(
                clippy::disallowed_methods,
                reason = "the set drops with the returned future, which aborts each task still running"
            )]
            running.spawn(async move { (at, task.await) });
        }
        let Some(ended) = running.join_next().await else {
            break;
        };
        match ended {
            Ok((at, Ok(output))) => outputs[at] = Some(output),
            Ok((_, Err(err))) => return Err(err),
            Err(err) => match err.try_into_panic() {
                Ok(payload) => resume_unwind(payload),
                // Only the runtime shutting down aborts a task here.
                Err(_) => panic!("a task of `{name}` was aborted while its caller waited on it"),
            },
        }
    }
    Ok(outputs
        .into_iter()
        .map(|output| output.expect("every task ended with an output"))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::super::spawn;
    use super::super::tests::{DEADLINE, drop_signal, error_lines, paused, signalled};
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::sync::{Semaphore, mpsc};

    fn cap(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).unwrap()
    }

    /// No more than `cap` items run at once, and an item that ends starts the
    /// next, so every item runs.
    #[test]
    fn at_most_cap_items_run_at_once() {
        paused(async {
            let gate = Arc::new(Semaphore::new(0));
            let (running, peak) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
            let call = {
                let (gate, running, peak) = (gate.clone(), running.clone(), peak.clone());
                spawn(
                    "caller",
                    try_at_once("gated", cap(2), 0..5, move |n| {
                        let (gate, running, peak) = (gate.clone(), running.clone(), peak.clone());
                        async move {
                            let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                            peak.fetch_max(now, Ordering::SeqCst);
                            gate.acquire().await.unwrap().forget();
                            running.fetch_sub(1, Ordering::SeqCst);
                            Ok::<_, ()>(n)
                        }
                    }),
                )
            };
            for _ in 0..5 {
                tokio::task::yield_now().await;
                gate.add_permits(1);
            }
            let outputs = tokio::time::timeout(DEADLINE, call).await.unwrap().unwrap();
            assert_eq!(outputs, Ok(vec![0, 1, 2, 3, 4]));
            assert_eq!(peak.load(Ordering::SeqCst), 2);
        });
    }

    /// Outputs come back in the order of the items, whatever order the tasks
    /// end in.
    #[test]
    fn outputs_keep_the_order_of_items() {
        paused(async {
            let call = try_at_once("reversed", cap(4), 0..4u64, |n| async move {
                tokio::time::sleep(Duration::from_millis(10 - n)).await;
                Ok::<_, ()>(n)
            });
            let outputs = tokio::time::timeout(DEADLINE, call).await.unwrap();
            assert_eq!(outputs, Ok(vec![0, 1, 2, 3]));
        });
    }

    /// The first error returns while another task still runs, and that task
    /// is aborted.
    #[test]
    fn the_first_error_ends_the_rest() {
        paused(async {
            let (guard, dropped) = drop_signal();
            let mut guard = Some(guard);
            let call = try_at_once("failing", cap(2), [false, true], move |fails| {
                let guard = guard.take();
                async move {
                    if fails {
                        return Err("refused");
                    }
                    let _guard = guard;
                    std::future::pending::<()>().await;
                    Ok(())
                }
            });
            let outcome = tokio::time::timeout(DEADLINE, call).await.unwrap();
            assert_eq!(outcome, Err("refused"));
            signalled(dropped).await;
        });
    }

    /// Dropping the call, as a bound around it does, aborts every task it
    /// started.
    #[test]
    fn dropping_the_call_ends_every_task() {
        paused(async {
            let (first, first_dropped) = drop_signal();
            let (second, second_dropped) = drop_signal();
            let mut guards = vec![first, second];
            let (started, mut starts) = mpsc::unbounded_channel();
            let call = spawn(
                "caller",
                try_at_once("silent", cap(2), 0..2, move |_| {
                    let (guard, started) = (guards.pop(), started.clone());
                    async move {
                        let _guard = guard;
                        started.send(()).unwrap();
                        std::future::pending::<()>().await;
                        Ok::<(), ()>(())
                    }
                }),
            );
            for _ in 0..2 {
                tokio::time::timeout(DEADLINE, starts.recv()).await.unwrap();
            }
            drop(call);
            signalled(first_dropped).await;
            signalled(second_dropped).await;
        });
    }

    async fn boom() -> Result<(), ()> {
        panic!("at once boom")
    }

    /// A panic in a task reaches the caller, and is logged with the name the
    /// call gives its tasks.
    #[test]
    fn a_panic_in_work_reaches_the_caller_and_names_the_task() {
        let (joined, errors) = error_lines(|| {
            paused(async {
                let call = spawn("caller", try_at_once("at-once", cap(1), [()], |()| boom()));
                tokio::time::timeout(DEADLINE, call).await.unwrap()
            })
        });
        let err = joined.unwrap_err();
        assert!(err.is_panic());
        assert_eq!(super::super::panic_text(&*err.into_panic()), "at once boom");
        assert_eq!(
            errors,
            vec![
                r#"ERROR spate_core::task: background task panicked task="at-once" panic="at once boom""#
                    .to_owned(),
                r#"ERROR spate_core::task: background task panicked task="caller" panic="at once boom""#
                    .to_owned(),
            ]
        );
    }
}
