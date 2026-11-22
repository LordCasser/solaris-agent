//! 已接纳提交的公开句柄:等待终态、协作取消与驱动任务结算。

use serde_json::Value;
use tokio::sync::watch;

/// 驱动任务登记状态:无任务(重放输入)/在跑/已结算。
const NO_TASK: u8 = 0;
const DRIVING: u8 = 1;
const SETTLED_TASK: u8 = 2;

/// 一次已接纳业务输入的句柄;同一 requestId 的重复提交返回同一句柄。
#[derive(Debug)]
pub struct Submission {
    pub request_id: String,
    terminal: watch::Sender<Option<Value>>,
    cancel: watch::Sender<bool>,
    driving: watch::Sender<u8>,
}

impl Submission {
    pub(crate) fn new(request_id: String) -> Self {
        Self {
            request_id,
            terminal: watch::channel(None).0,
            cancel: watch::channel(false).0,
            driving: watch::channel(NO_TASK).0,
        }
    }

    /// 等待终态并返回其投影;后续调用返回最新已发布的结果。
    pub async fn wait(&self) -> Value {
        let mut terminal = self.terminal.subscribe();
        loop {
            if let Some(view) = terminal.borrow().clone() {
                return view;
            }
            if terminal.changed().await.is_err() {
                return Value::Null;
            }
        }
    }

    /// 显式续行重新打开 blocked 检查点:清掉已发布的 blocked 投影,同一句柄再次等待终态。
    ///
    /// 只在当前投影仍是 blocked 时清;真实终态不是检查点,不得被续行抹掉。
    pub(crate) fn reopen(&self) {
        self.terminal.send_if_modified(|slot| {
            let blocked = slot
                .as_ref()
                .is_some_and(|current| current["status"] == "blocked");
            if blocked {
                *slot = None;
            }
            blocked
        });
    }

    /// 发布终态投影;第一次结果不被覆盖,blocked 检查点可被后续终态替换。
    pub(crate) fn finish(&self, view: Value) {
        self.terminal.send_if_modified(|slot| {
            let replace = slot
                .as_ref()
                .is_none_or(|current| current["status"] == "blocked");
            if replace {
                *slot = Some(view);
            }
            replace
        });
    }

    /// 请求协作取消:在途等待点收到信号后停止消费,收尾受已收尾守卫约束。
    pub(crate) fn cancel(&self) {
        self.cancel.send_replace(true);
    }

    /// 此刻是否已收到协作取消信号。
    pub(crate) fn is_cancelled(&self) -> bool {
        *self.cancel.borrow()
    }

    /// 等待取消信号;已取消时立即返回。
    pub(crate) async fn cancelled(&self) {
        let mut cancel = self.cancel.subscribe();
        while !*cancel.borrow_and_update() {
            if cancel.changed().await.is_err() {
                return;
            }
        }
    }

    /// 登记驱动任务;必须在 spawn 之前调用,join 永不漏等已结算的任务。
    pub(crate) fn attach(&self) {
        self.driving.send_replace(DRIVING);
    }

    /// 驱动任务结算后的通知。
    pub(crate) fn settle(&self) {
        self.driving.send_replace(SETTLED_TASK);
    }

    /// 等待驱动任务结算;没有驱动任务(重放/已收尾输入)时立即返回。
    pub(crate) async fn join(&self) {
        let mut driving = self.driving.subscribe();
        while *driving.borrow_and_update() == DRIVING {
            if driving.changed().await.is_err() {
                return;
            }
        }
    }

    /// 此刻是否仍有驱动任务在跑。
    ///
    /// 停稳等待据此区分"这次提交还有工作要等"与"只剩已提交事实":取消与关闭
    /// 之后句柄仍在 `state.submissions` 里(重试取消要沿用同一个句柄),所以
    /// 句柄的存在不说明有任务。
    pub(crate) fn is_driving(&self) -> bool {
        *self.driving.borrow() == DRIVING
    }
}
