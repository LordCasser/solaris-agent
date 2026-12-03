//! 持久记录使用的 UTC 时间戳、绝对期限与可注入的唤醒。
//!
//! 时间来源是本 crate 唯一的时刻出处:默认装在系统时钟上,宿主与测试可以用
//! [`use_clock`] 换上自己的时钟,因此持久时间戳、`deadlineAt` 判断与超时
//! 唤醒都落在同一个可确定的时刻上,不必等真实时间流过。时钟是普通
//! 数据(两个回调),不要求使用方实现某个接口;唤醒句柄随时可撤销,已撤销的
//! 句柄不再触发。

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard};
use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};

/// 一个时间来源:当前时刻与"如何装一次唤醒"。
pub struct Clock {
    now: Arc<dyn Fn() -> i64 + Send + Sync>,
    arm: Arc<
        dyn Fn(Duration, Box<dyn FnOnce() + Send>) -> Box<dyn Fn() + Send + Sync> + Send + Sync,
    >,
}

/// 一次已装上的唤醒;[`Timer::cancel`] 在触发前撤销它。
pub struct Timer {
    cancel: Box<dyn Fn() + Send + Sync>,
}

type Wake = Box<dyn FnOnce() + Send>;
type Cancel = Box<dyn Fn() + Send + Sync>;

impl Clock {
    /// 系统时钟:真实墙钟,唤醒由 tokio 定时器在运行时里触发。
    pub fn system() -> Self {
        Self {
            now: Arc::new(|| Utc::now().timestamp_millis()),
            arm: Arc::new(|delay, wake| {
                // 睡到点再触发:调用方不需要驱动循环,句柄只记是否已撤销。
                let cancelled = Arc::new(AtomicBool::new(false));
                let watched = Arc::clone(&cancelled);
                tokio::spawn(async move {
                    tokio::time::sleep(delay).await;
                    if !watched.load(Ordering::SeqCst) {
                        wake();
                    }
                });
                Box::new(move || cancelled.store(true, Ordering::SeqCst)) as Cancel
            }),
        }
    }

    /// 由宿主或测试注入一个时间来源:两个纯回调即可。
    pub fn new(
        now: impl Fn() -> i64 + Send + Sync + 'static,
        arm: impl Fn(Duration, Wake) -> Cancel + Send + Sync + 'static,
    ) -> Self {
        Self {
            now: Arc::new(now),
            arm: Arc::new(arm),
        }
    }

    /// 当前时刻的 epoch 毫秒。
    pub fn now_ms(&self) -> i64 {
        (self.now)()
    }

    /// 把 `delay` 后的唤醒交给本时钟,返回可撤销的句柄。
    pub(crate) fn call_later(
        &self,
        delay: Duration,
        wake: impl FnOnce() + Send + 'static,
    ) -> Timer {
        Timer {
            cancel: (self.arm)(delay, Box::new(wake) as Wake),
        }
    }
}

impl Timer {
    /// 撤销这次唤醒;已触发或已撤销时是空操作。
    pub fn cancel(&self) {
        (self.cancel)();
    }
}

static CLOCK: LazyLock<Mutex<Arc<Clock>>> = LazyLock::new(|| Mutex::new(Arc::new(Clock::system())));

/// 换装当前时钟,返回被替换掉的那一个;调用方据此复原。
///
/// 时钟是进程级的单一时刻来源:宿主在装配前装好,测试串行安装并在结束时复原。
pub fn use_clock(clock: Arc<Clock>) -> Arc<Clock> {
    std::mem::replace(&mut *slot(), clock)
}

/// 把 `delay` 后的唤醒交给当前时钟。
pub(crate) fn call_later(delay: Duration, wake: impl FnOnce() + Send + 'static) -> Timer {
    current().call_later(delay, wake)
}

fn current() -> Arc<Clock> {
    slot().clone()
}

fn slot() -> MutexGuard<'static, Arc<Clock>> {
    CLOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// 返回当前 UTC 时间的 ISO-8601 文本(`Z` 结尾,毫秒精度)。
pub(crate) fn now() -> String {
    iso_at(current().now_ms())
}

/// 返回当前时钟的 UTC epoch 毫秒。
pub(crate) fn now_ms() -> i64 {
    current().now_ms()
}

/// 一个持久时刻的 epoch 毫秒;无法解析时没有值。
pub(crate) fn epoch_ms(instant: &str) -> Option<i64> {
    Some(parse(instant)?.timestamp_millis())
}

/// epoch 毫秒对应的持久时刻。
pub(crate) fn iso_at(milliseconds: i64) -> String {
    Utc.timestamp_millis_opt(milliseconds)
        .single()
        .map(|instant| stamp(&instant))
        .unwrap_or_default()
}

/// 从现在起 `ms` 毫秒后的绝对期限(与 [`now`] 同形)。
pub(crate) fn deadline_after(ms: u64) -> String {
    iso_at(current().now_ms() + ms as i64)
}

/// 可选期限是否已到:未声明即未到期;无法解析的持久值按已到期(停发优于无限等待)。
pub(crate) fn expired(deadline: Option<&str>) -> bool {
    deadline.is_some_and(|deadline| remaining(deadline).is_zero())
}

/// 距当前时钟的该时点还有多久;已到或无法解析为 0(有界等待立即按期限结算)。
pub(crate) fn remaining(instant: &str) -> Duration {
    Duration::from_millis(
        (epoch_ms(instant).unwrap_or_default() - current().now_ms()).max(0) as u64,
    )
}

fn parse(text: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(text)
        .ok()
        .map(|instant| instant.with_timezone(&Utc))
}

fn stamp(instant: &DateTime<Utc>) -> String {
    instant.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, LazyLock, Mutex, MutexGuard};
    use std::time::Duration;

    use chrono::{DateTime, Utc};

    use super::{
        Clock, Timer, call_later, deadline_after, epoch_ms, expired, iso_at, now, remaining,
        use_clock,
    };

    /// 换装时钟会影响同模块其他用例读到的时刻,因此安装动作串行进行。
    static INSTALL: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

    fn serial() -> MutexGuard<'static, ()> {
        INSTALL
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn fake_unused() -> bool {
        false
    }

    fn millis(text: &str) -> i64 {
        DateTime::parse_from_rfc3339(text)
            .unwrap()
            .with_timezone(&Utc)
            .timestamp_millis()
    }

    /// 一条固定时刻的时间戳:持久文本与 epoch 毫秒互相还原。
    #[test]
    fn timestamps_round_trip_through_epoch_milliseconds() {
        let instant = iso_at(1_767_261_600_000);
        assert_eq!(instant, "2026-01-01T10:00:00.000Z");
        assert_eq!(epoch_ms(&instant), Some(1_767_261_600_000));
        assert_eq!(epoch_ms("not-a-time"), None);
    }

    #[test]
    fn deadline_after_is_a_later_iso8601_instant() {
        let _serial = serial();
        let deadline = deadline_after(5_000);
        assert!(deadline.ends_with('Z'), "{deadline}");
        assert!(!expired(Some(&deadline)));
        assert!(expired(Some(now()).as_deref()));
    }

    #[test]
    fn unparsable_deadlines_are_treated_as_expired() {
        assert!(!expired(None));
        assert!(expired(Some("not-a-time")));
        assert_eq!(remaining("not-a-time").as_millis(), 0);
    }

    /// 一个注入的时间来源同时决定时间戳、期限判断与唤醒及其撤销。
    #[test]
    fn an_injected_clock_answers_timestamps_wakes_and_cancellation() {
        let _serial = serial();
        let current = Arc::new(Mutex::new(millis("2026-01-01T10:00:00.000Z")));
        let armed: Arc<Mutex<Option<(i64, Box<dyn FnOnce() + Send>)>>> = Arc::new(Mutex::new(None));
        let cancelled = Arc::new(AtomicBool::new(false));
        let (reads, slot, flag) = (
            Arc::clone(&current),
            Arc::clone(&armed),
            Arc::clone(&cancelled),
        );
        let reads_two = Arc::clone(&current);
        let previous = use_clock(Arc::new(Clock::new(
            move || *reads.lock().unwrap(),
            move |delay, wake| {
                *slot.lock().unwrap() =
                    Some((*reads_two.lock().unwrap() + delay.as_millis() as i64, wake));
                let cancelled = Arc::clone(&flag);
                Box::new(move || cancelled.store(true, Ordering::SeqCst))
            },
        )));
        assert_eq!(now(), "2026-01-01T10:00:00.000Z");
        assert_eq!(deadline_after(60_000), "2026-01-01T10:01:00.000Z");
        assert_eq!(remaining("2026-01-01T11:00:00.000Z").as_secs(), 3_600);
        let timer: Timer = call_later(Duration::from_secs(3_600), || {});
        assert_eq!(
            armed.lock().unwrap().as_ref().unwrap().0,
            millis("2026-01-01T11:00:00.000Z")
        );
        *current.lock().unwrap() = millis("2026-01-01T11:00:00.000Z");
        assert!(
            expired(Some("2026-01-01T11:00:00.000Z")),
            "期限判断读同一个时间来源"
        );
        timer.cancel();
        assert!(
            cancelled.load(Ordering::SeqCst),
            "句柄撤销的就是注入时钟给的那个标志"
        );
        use_clock(previous);
        // 复原后回到系统时钟:未来期限不再到期,now() 也不再是那个固定时刻。
        assert!(!expired(Some(&deadline_after(60_000))));
        assert_ne!(now(), "2026-01-01T10:00:00.000Z");
        assert!(!fake_unused());
    }
}
