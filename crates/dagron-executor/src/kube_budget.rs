//! A client-side budget for the executor's calls to the Kubernetes API.
//!
//! `DAGRON_KUBE_QPS` is the steady rate, in requests a second, and
//! `DAGRON_KUBE_BURST` how many may go at once after a quiet spell (twice the
//! rate, rounded up, when unset). A token bucket: it starts full, refills at
//! the rate, and a request that finds it empty waits for its token, in the
//! order the requests came. Unset, or `0`, there is no budget, as before.
//!
//! The bucket sits in the client's own service stack, under the buffer every
//! clone of the client shares, so it holds the executor's every request: a
//! pod's create and delete, its Secret, its log, the pod watch's list and
//! each of its reconnects. A watch or a log that streams is one request,
//! however long it streams. The bucket is under the client's buffer, so it
//! sees the request at the head of the queue alone: a wait counted is the
//! time the budget held the queue, and the requests behind it waited it too.
//! Waits are counted on `/metrics`
//! (`scheduler_kube_api_budget_waits_total`, and the seconds waited in
//! `scheduler_kube_api_budget_wait_seconds_total`) once the engine hands the
//! executor its metrics.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::Duration;

use dagron_core::metrics::Metrics;
use tokio::time::{Instant, Sleep};
use tower::{Layer, Service};

/// Requests a second the executor may make of the API server.
pub const ENV_QPS: &str = "DAGRON_KUBE_QPS";
/// Requests it may make at once after a quiet spell.
pub const ENV_BURST: &str = "DAGRON_KUBE_BURST";

/// The least rate a budget may be: one request in 1,000 seconds. Below it, a
/// wait for one token would be longer than a wait could be written.
pub const MIN_QPS: f64 = 0.001;

/// The longest one wait for a token is slept at a time; the bucket is looked
/// at again after it.
const MAX_SLEEP: Duration = Duration::from_secs(3600);

/// How late past its due time a token may be taken and still be the wait of
/// the request that began it. A request that waits is polled again when its
/// token is due; one taken later than this was taken by a request that came
/// after the waiter was dropped (see [`Budget::poll_ready`]).
const ABANDONED_AFTER: Duration = Duration::from_secs(1);

/// The budget: `qps` a second, `burst` at once.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Rate {
    pub qps: f64,
    pub burst: u32,
}

/// Read `DAGRON_KUBE_QPS` and `DAGRON_KUBE_BURST`: `None` for no budget. A
/// value that is not one is an error at start, not a budget nobody chose.
pub fn parse(qps: &str, burst: &str) -> Result<Option<Rate>, String> {
    let (qps, burst) = (qps.trim(), burst.trim());
    let rate: f64 = if qps.is_empty() {
        0.0
    } else {
        qps.parse()
            .map_err(|_| format!("{ENV_QPS} must be a number of requests a second, got '{qps}'"))?
    };
    if !rate.is_finite() || rate < 0.0 {
        return Err(format!(
            "{ENV_QPS} must be a number of requests a second, got '{qps}'"
        ));
    }
    if rate > 0.0 && rate < MIN_QPS {
        return Err(format!(
            "{ENV_QPS} is {qps}: a budget is {MIN_QPS} requests a second or more, or 0 for none"
        ));
    }
    if rate == 0.0 {
        if !burst.is_empty() {
            return Err(format!(
                "{ENV_BURST} is set but {ENV_QPS} is not: a burst is of a rate, so set the rate too"
            ));
        }
        return Ok(None);
    }
    let burst = if burst.is_empty() {
        (rate * 2.0).ceil().clamp(1.0, f64::from(u32::MAX)) as u32
    } else {
        burst
            .parse::<u32>()
            .ok()
            .filter(|b| *b >= 1)
            .ok_or_else(|| {
                format!("{ENV_BURST} must be a whole number of requests, 1 or more, got '{burst}'")
            })?
    };
    Ok(Some(Rate { qps: rate, burst }))
}

/// Where a wait is counted: the engine's metrics, once it has handed them to
/// the executor ([`crate::kube_executor::KubeExecutor::with_metrics`]).
pub type Counted = Arc<OnceLock<Arc<Metrics>>>;

/// The [`Layer`] that puts a [`Budget`] in front of a service.
#[derive(Clone)]
pub struct BudgetLayer {
    rate: Rate,
    counted: Counted,
}

impl BudgetLayer {
    pub fn new(rate: Rate, counted: Counted) -> Self {
        Self { rate, counted }
    }
}

impl<S> Layer<S> for BudgetLayer {
    type Service = Budget<S>;

    fn layer(&self, inner: S) -> Budget<S> {
        Budget {
            inner,
            rate: self.rate,
            tokens: f64::from(self.rate.burst),
            refilled: Instant::now(),
            granted: false,
            waiting_since: None,
            due: None,
            sleep: None,
            counted: Arc::clone(&self.counted),
        }
    }
}

/// A service that is ready only once it has a token for the next request.
pub struct Budget<S> {
    inner: S,
    rate: Rate,
    tokens: f64,
    refilled: Instant,
    /// A token is taken for the next `call`.
    granted: bool,
    /// When the next request began to wait for its token, and when that
    /// token was last due.
    waiting_since: Option<Instant>,
    due: Option<Instant>,
    sleep: Option<Pin<Box<Sleep>>>,
    counted: Counted,
}

impl<S> Budget<S> {
    fn refill(&mut self, now: Instant) {
        let earned = now.saturating_duration_since(self.refilled).as_secs_f64() * self.rate.qps;
        self.tokens = (self.tokens + earned).min(f64::from(self.rate.burst));
        self.refilled = now;
    }
}

impl<S, Req> Service<Req> for Budget<S>
where
    S: Service<Req>,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        while !self.granted {
            let now = Instant::now();
            self.refill(now);
            // The tolerance keeps float rounding from leaving a request a
            // hair short of its token after sleeping exactly long enough.
            if self.tokens >= 1.0 - 1e-9 {
                self.tokens = (self.tokens - 1.0).max(0.0);
                self.granted = true;
                self.sleep = None;
                // The buffer drops a request whose caller went while it
                // waited, and says nothing of it here: its start is left to
                // the next request. A waiter is polled again when its token
                // falls due, so a token taken well after that was not its,
                // and no wait is counted. A next request that comes sooner
                // is counted at most one token's time, which is the longest
                // a token takes.
                let due = self.due.take();
                if let Some(since) = self.waiting_since.take() {
                    let abandoned = due.is_some_and(|d| now > d + ABANDONED_AFTER);
                    if let (false, Some(metrics)) = (abandoned, self.counted.get()) {
                        let most = Duration::try_from_secs_f64(1.0 / self.rate.qps)
                            .unwrap_or(MAX_SLEEP)
                            .min(MAX_SLEEP);
                        metrics.observe_kube_api_budget_wait(
                            now.saturating_duration_since(since).min(most),
                        );
                    }
                }
                break;
            }
            self.waiting_since.get_or_insert(now);
            let wait = Duration::try_from_secs_f64((1.0 - self.tokens) / self.rate.qps)
                .unwrap_or(MAX_SLEEP)
                .min(MAX_SLEEP);
            let at = now + wait;
            self.due = Some(at);
            let sleep = self
                .sleep
                .get_or_insert_with(|| Box::pin(tokio::time::sleep_until(at)));
            sleep.as_mut().reset(at);
            if sleep.as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }
        }
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: Req) -> Self::Future {
        self.granted = false;
        self.inner.call(req)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::convert::Infallible;
    use std::future::{poll_fn, ready, Ready};

    #[test]
    fn unset_or_zero_is_no_budget_and_a_bad_value_is_an_error() {
        assert_eq!(parse("", ""), Ok(None));
        assert_eq!(parse("0", ""), Ok(None));
        assert_eq!(
            parse(" 20 ", ""),
            Ok(Some(Rate {
                qps: 20.0,
                burst: 40
            }))
        );
        assert_eq!(parse("0.5", ""), Ok(Some(Rate { qps: 0.5, burst: 1 })));
        assert_eq!(parse("5", "7"), Ok(Some(Rate { qps: 5.0, burst: 7 })));
        assert_eq!(
            parse("0.001", ""),
            Ok(Some(Rate {
                qps: 0.001,
                burst: 1
            }))
        );
        for (qps, burst) in [
            ("fast", ""),
            ("-1", ""),
            ("inf", ""),
            ("NaN", ""),
            ("1e-300", ""),
            ("0.0009", ""),
            ("5", "0"),
            ("5", "1.5"),
            ("", "10"),
        ] {
            assert!(parse(qps, burst).is_err(), "{qps:?} {burst:?}");
        }
    }

    /// A service that is always ready and answers at once.
    struct Echo;
    impl Service<u32> for Echo {
        type Response = u32;
        type Error = Infallible;
        type Future = Ready<Result<u32, Infallible>>;
        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
            Poll::Ready(Ok(()))
        }
        fn call(&mut self, req: u32) -> Self::Future {
            ready(Ok(req))
        }
    }

    async fn send(svc: &mut Budget<Echo>, n: u32) {
        poll_fn(|cx| svc.poll_ready(cx)).await.unwrap();
        assert_eq!(svc.call(n).await.unwrap(), n);
    }

    #[tokio::test(start_paused = true)]
    async fn a_burst_goes_at_once_and_the_rest_at_the_rate() {
        let metrics = Arc::new(Metrics::new());
        let counted: Counted = Arc::new(OnceLock::new());
        counted.set(Arc::clone(&metrics)).unwrap();
        let mut svc = BudgetLayer::new(
            Rate {
                qps: 10.0,
                burst: 2,
            },
            counted,
        )
        .layer(Echo);
        let start = Instant::now();
        let mut at = Vec::new();
        for n in 0..5 {
            send(&mut svc, n).await;
            at.push(start.elapsed().as_millis());
        }
        assert_eq!(
            at,
            [0, 0, 100, 200, 300],
            "two at once, then one each 100 ms"
        );
        let (waits, waited) = metrics.kube_api_budget_waits();
        assert_eq!(waits, 3);
        assert!((waited - 0.3).abs() < 1e-3, "{waited}");
    }

    /// A waiter the buffer drops (its caller gone) leaves its start behind,
    /// which the service cannot see; the next is counted at most one token's
    /// time, not the idle spell between them.
    #[tokio::test(start_paused = true)]
    async fn a_dropped_waiter_does_not_charge_the_next_its_idle_time() {
        let metrics = Arc::new(Metrics::new());
        let counted: Counted = Arc::new(OnceLock::new());
        counted.set(Arc::clone(&metrics)).unwrap();
        let mut svc = BudgetLayer::new(
            Rate {
                qps: 10.0,
                burst: 1,
            },
            counted,
        )
        .layer(Echo);
        send(&mut svc, 0).await;
        // Begins to wait, then is dropped without a call.
        let waker = futures_util::task::noop_waker();
        let mut cx = Context::from_waker(&waker);
        assert!(svc.poll_ready(&mut cx).is_pending());
        tokio::time::advance(Duration::from_secs(10)).await;
        send(&mut svc, 1).await;
        assert_eq!(metrics.kube_api_budget_waits(), (0, 0.0));
    }

    /// The same through tower's own buffer, which kube's client puts in
    /// front of the budget: a caller that goes while its request waits
    /// leaves no wait to the next, and a request that waits is counted.
    #[tokio::test(start_paused = true)]
    async fn through_the_buffer_a_gone_caller_leaves_no_wait_and_a_waiter_counts() {
        use tower::buffer::Buffer;
        use tower::ServiceExt;
        let metrics = Arc::new(Metrics::new());
        let counted: Counted = Arc::new(OnceLock::new());
        counted.set(Arc::clone(&metrics)).unwrap();
        let rate = Rate {
            qps: 10.0,
            burst: 1,
        };
        let svc = Buffer::new(BudgetLayer::new(rate, counted).layer(Echo), 8);
        assert_eq!(
            svc.clone().oneshot(0).await.unwrap(),
            0,
            "the burst's token"
        );
        let gone = tokio::spawn(svc.clone().oneshot(1));
        tokio::time::sleep(Duration::from_millis(10)).await;
        gone.abort();
        let _ = gone.await;
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(svc.clone().oneshot(2).await.unwrap(), 2);
        assert_eq!(
            metrics.kube_api_budget_waits(),
            (0, 0.0),
            "the gone caller's wait"
        );
        // One that does wait, behind the token just taken, is counted.
        let start = Instant::now();
        assert_eq!(svc.clone().oneshot(3).await.unwrap(), 3);
        assert_eq!(start.elapsed().as_millis(), 100);
        let (waits, waited) = metrics.kube_api_budget_waits();
        assert_eq!(waits, 1);
        assert!((waited - 0.1).abs() < 1e-3, "{waited}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_quiet_spell_refills_the_burst_and_no_more() {
        let mut svc = BudgetLayer::new(
            Rate {
                qps: 10.0,
                burst: 3,
            },
            Arc::new(OnceLock::new()),
        )
        .layer(Echo);
        for n in 0..3 {
            send(&mut svc, n).await;
        }
        tokio::time::advance(Duration::from_secs(60)).await;
        let start = Instant::now();
        for n in 0..4 {
            send(&mut svc, n).await;
        }
        assert_eq!(
            start.elapsed().as_millis(),
            100,
            "three at once, the fourth a token later"
        );
    }
}
