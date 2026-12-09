//! 独立于磁盘读取、控制存储扫描和大事件投递的发布租约续保线程。
use super::*;
use std::{
    sync::mpsc::{RecvTimeoutError, SyncSender, sync_channel},
    thread::{self, JoinHandle},
    time::Duration,
};

/// 关闭有界停止通道并等待本次续租请求结束；租约的撤销由所有者执行。
pub(crate) struct PublisherRenewal {
    /// 析构时断开发送端，唤醒等待续租的线程。
    stop: Option<SyncSender<()>>,
    /// 唯一一个在途续租线程。
    worker: Option<JoinHandle<()>>,
}

/// 非正常退出时先使共享令牌失效，再关闭分片准入。
struct OnLoss<F: FnOnce()> {
    /// 同一发布会话的所有使用者共享的令牌。
    token: PublisherToken,
    /// 正常关闭时取走回调，错误和线程栈展开时执行。
    callback: Option<F>,
}
impl<F: FnOnce()> Drop for OnLoss<F> {
    fn drop(&mut self) {
        if let Some(callback) = self.callback.take() {
            self.token.invalidated.store(true, Ordering::Release);
            callback()
        }
    }
}

impl PublisherLease {
    /// 在磁盘或接收端长期占用发布线程时继续核对写权并续租。
    pub(crate) fn start_renewal(
        &self,
        ttl: u64,
        on_loss: impl FnOnce() + Send + 'static,
    ) -> io::Result<PublisherRenewal> {
        if ttl == 0 || Duration::from_secs(ttl) / 3 != self.renewal_interval {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "续租期限与租约不符",
            ));
        }
        self.verify()?;
        let client = self.client.clone();
        let token = self.token();
        let interval = self.renewal_interval;
        let (stop, rx) = sync_channel(1);
        let worker = thread::Builder::new()
            .name("publisher-lease".into())
            .spawn(move || {
                let mut guard = OnLoss {
                    token,
                    callback: Some(on_loss),
                };
                loop {
                    match rx.recv_timeout(interval) {
                        Ok(()) | Err(RecvTimeoutError::Disconnected) => {
                            drop(guard.callback.take());
                            break;
                        }
                        Err(RecvTimeoutError::Timeout) => {
                            if let Err(e) = renew_current(&client, &guard.token) {
                                eprintln!("发布租约续保失败：{e}");
                                break;
                            }
                        }
                    }
                }
            })?;
        Ok(PublisherRenewal {
            stop: Some(stop),
            worker: Some(worker),
        })
    }
}
impl Drop for PublisherRenewal {
    fn drop(&mut self) {
        drop(self.stop.take());
        if let Some(worker) = self.worker.take()
            && worker.join().is_err()
        {
            eprintln!("发布续租线程异常退出")
        }
    }
}
