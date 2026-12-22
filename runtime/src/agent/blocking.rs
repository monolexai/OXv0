use std::{future::Future,sync::{Arc,atomic::{AtomicUsize,Ordering}}};
use tokio::sync::Notify;

#[derive(Default)]
pub(crate) struct Scope {running:AtomicUsize,changed:Notify}
tokio::task_local! {static CURRENT:Arc<Scope>;}
pub(crate) struct Guard(Arc<Scope>);
impl Drop for Guard {
    fn drop(&mut self){self.0.running.fetch_sub(1,Ordering::AcqRel);self.0.changed.notify_waiters();}
}
pub(crate) fn track()->Option<Guard>{
    CURRENT.try_with(|scope|{
        scope.running.fetch_add(1,Ordering::AcqRel);Guard(scope.clone())
    }).ok()
}
pub(crate) async fn within<T>(scope:Arc<Scope>,work:impl Future<Output=T>)->T {
    CURRENT.scope(scope,work).await
}
impl Scope {
    pub async fn drained(&self){
        loop {
            let changed=self.changed.notified();tokio::pin!(changed);
            changed.as_mut().enable();
            if self.running.load(Ordering::Acquire)==0{return;}
            changed.await;
        }
    }
}

