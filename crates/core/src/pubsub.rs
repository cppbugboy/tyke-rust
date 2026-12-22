//! 发布/订阅表：`topic -> 订阅者(async_uuid)`，并记录订阅者归属的连接。
//!
//! 与 C++ `pubsub::PubSub`、Go `core.PubSub` 的契约一致：
//!
//! - 订阅者身份是**字符串**（`async_uuid`），不是连接号——一个连接可以代表
//!   多个订阅者（例如一个进程内多个监听者共用一条连接）；
//! - 每个订阅声明归属连接（`owner`），连接断开时可以整批回收；
//! - **投递失败即退订**：`send_to_client` 返回 false（连接已死）时，这一条订阅
//!   立刻摘除——这是 C++/Go 都在用的"懒清理"兜底，避免依赖断开回调。
//!
//! 本实现只支持**精确 topic**（不含通配符）。C++/Go 也没有通配符语义，
//! 需要通配时由业务层展开成多条精确订阅。

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, RwLock};

use tyke_common::ClientId;

/// 进程级订阅的 owner（不对应任何连接，`UnsubscribeAll` 永远不会清掉它）。
///
/// 对应 C++ 的 `kNoOwner` / Go 的 `SubscriberNoOwner`。
pub const NO_OWNER: ClientId = ClientId(0);

/// 订阅者标识（与协议元数据里的 `async_uuid` 同一个值）。
pub type SubscriberId = String;

#[derive(Default)]
struct Inner {
    /// topic → 订阅者集合
    topics: HashMap<String, BTreeSet<SubscriberId>>,
    /// 订阅者 → 归属连接
    owners: HashMap<SubscriberId, ClientId>,
    /// 已被标记为"短命控制连接"的 owner（见 [`PubSub::mark_owner_closed`]）。
    control_owners: HashSet<ClientId>,
}

/// 线程安全的发布/订阅表（可跨线程共享）。
#[derive(Clone, Default)]
pub struct PubSub {
    inner: Arc<RwLock<Inner>>,
}

impl std::fmt::Debug for PubSub {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (topics, subs) = match self.inner.read() {
            Ok(inner) => (inner.topics.len(), inner.owners.len()),
            Err(_) => (0, 0),
        };
        f.debug_struct("PubSub")
            .field("topics", &topics)
            .field("subscribers", &subs)
            .finish()
    }
}

impl PubSub {
    pub fn new() -> Self {
        Self::default()
    }

    /// 把 `owner` 标记为"短命控制连接"：它断开时，名下订阅**转成进程级**
    /// （owner 改为 [`NO_OWNER`]）而不是删除。
    ///
    /// ## 为什么需要它
    ///
    /// IPC 上的订阅请求几乎总是走短命连接（发一条、读完 ACK 即关），而真正收
    /// 事件的地址是请求里的 listener `async_uuid`。若按连接回收，订阅会在 ACK
    /// 之后立刻被清掉——表现为"订阅成功、发布成功、永远收不到事件"。
    ///
    /// 与 C++ `PubSub::MarkOwnerClosed` / Go `PubSub.MarkOwnerClosed` 同语义：
    /// 必须在 `Subscribe` **之前**调用（否则这条订阅的 owner 已写入，仍会被
    /// 当作普通连接处理）。传 [`NO_OWNER`] 是空操作。
    pub fn mark_owner_closed(&self, owner: ClientId) {
        if owner == NO_OWNER {
            return;
        }
        let Ok(mut inner) = self.inner.write() else {
            return;
        };
        inner.control_owners.insert(owner);
    }

    /// 订阅。`owner` 必须是订阅者归属的连接（连接断开时可整批回收）。
    ///
    /// 返回 `false` 表示 topic 或订阅者为空（与 C++/Go 一致：空值直接忽略）。
    pub fn subscribe(&self, topic: &str, subscriber: &str, owner: ClientId) -> bool {
        if topic.is_empty() || subscriber.is_empty() {
            return false;
        }
        let Ok(mut inner) = self.inner.write() else {
            return false;
        };
        inner
            .topics
            .entry(topic.to_owned())
            .or_default()
            .insert(subscriber.to_owned());
        inner.owners.insert(subscriber.to_owned(), owner);
        true
    }

    /// 退订。返回该订阅此前是否存在。
    pub fn unsubscribe(&self, topic: &str, subscriber: &str) -> bool {
        let Ok(mut inner) = self.inner.write() else {
            return false;
        };
        let mut topic_became_empty = false;
        let existed = match inner.topics.get_mut(topic) {
            Some(set) => {
                let removed = set.remove(subscriber);
                topic_became_empty = removed && set.is_empty();
                removed
            }
            None => false,
        };
        if topic_became_empty {
            // 摘掉空 topic，避免 topic 名字无界增长（也让 stats() 更直观）
            inner.topics.remove(topic);
        }
        if existed {
            // 只有不再订阅任何 topic 时才清 owner（一个订阅者可能订多个 topic）
            let still_subscribed = inner.topics.values().any(|set| set.contains(subscriber));
            if !still_subscribed {
                inner.owners.remove(subscriber);
            }
        }
        existed
    }

    /// 连接断开时整批回收该连接的订阅（等价于 C++ 的 `UnsubscribeAll(owner)`）。
    ///
    /// 若该 owner 被 [`PubSub::mark_owner_closed`] 标记过（短命控制连接），
    /// **不删除**它名下的订阅，而是转成进程级订阅（owner 改为 [`NO_OWNER`]），
    /// 返回 0。进程级订阅永远不会被本方法回收；失效的订阅由发布路径的
    /// "投递失败 → 退订"懒清理兜底。
    ///
    /// 返回被摘除的订阅数。
    pub fn unsubscribe_owner(&self, owner: ClientId) -> usize {
        if owner == NO_OWNER {
            return 0; // 否则会把所有进程级订阅一次性清掉
        }
        let Ok(mut inner) = self.inner.write() else {
            return 0;
        };
        if inner.control_owners.remove(&owner) {
            for o in inner.owners.values_mut() {
                if *o == owner {
                    *o = NO_OWNER;
                }
            }
            return 0;
        }
        let dead: Vec<SubscriberId> = inner
            .owners
            .iter()
            .filter(|(_, o)| **o == owner)
            .map(|(id, _)| id.clone())
            .collect();
        let mut removed = 0;
        for id in &dead {
            for set in inner.topics.values_mut() {
                if set.remove(id) {
                    removed += 1;
                }
            }
            inner.owners.remove(id);
        }
        removed
    }

    /// 某个 topic 的订阅者快照（含其归属连接）。
    pub fn subscribers(&self, topic: &str) -> Vec<(SubscriberId, ClientId)> {
        let Ok(inner) = self.inner.read() else {
            return Vec::new();
        };
        let Some(set) = inner.topics.get(topic) else {
            return Vec::new();
        };
        set.iter()
            .map(|id| {
                let owner = inner.owners.get(id).copied().unwrap_or(ClientId(0));
                (id.clone(), owner)
            })
            .collect()
    }

    /// 当前 topic 数与订阅者数（诊断/指标用）。
    pub fn stats(&self) -> (usize, usize) {
        match self.inner.read() {
            Ok(inner) => (inner.topics.len(), inner.owners.len()),
            Err(_) => (0, 0),
        }
    }

    /// 是否有人订阅该 topic。
    pub fn has_subscribers(&self, topic: &str) -> bool {
        self.inner
            .read()
            .map(|inner| {
                inner
                    .topics
                    .get(topic)
                    .map(|s| !s.is_empty())
                    .unwrap_or(false)
            })
            .unwrap_or(false)
    }

    /// 调试用：topic → 订阅者数的扁平视图。
    pub fn topic_sizes(&self) -> BTreeMap<String, usize> {
        let Ok(inner) = self.inner.read() else {
            return BTreeMap::new();
        };
        inner
            .topics
            .iter()
            .filter(|(_, set)| !set.is_empty())
            .map(|(topic, set)| (topic.clone(), set.len()))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subscribe_and_publish_lookup() {
        let ps = PubSub::new();
        assert!(ps.subscribe("/demo/orders", "sub-a", ClientId(1)));
        assert!(ps.subscribe("/demo/orders", "sub-b", ClientId(2)));
        assert_eq!(ps.subscribers("/demo/orders").len(), 2);
        assert!(ps.has_subscribers("/demo/orders"));
        assert_eq!(ps.stats().0, 1);
        assert_eq!(ps.stats().1, 2);
    }

    #[test]
    fn empty_topic_or_subscriber_is_ignored() {
        let ps = PubSub::new();
        assert!(!ps.subscribe("", "a", ClientId(1)));
        assert!(!ps.subscribe("/t", "", ClientId(1)));
        assert_eq!(ps.stats(), (0, 0));
    }

    #[test]
    fn unsubscribe_removes_only_that_subscriber() {
        let ps = PubSub::new();
        ps.subscribe("/t", "a", ClientId(1));
        ps.subscribe("/t", "b", ClientId(2));
        assert!(ps.unsubscribe("/t", "a"));
        assert!(!ps.unsubscribe("/t", "a"), "重复退订应返回 false");
        let left = ps.subscribers("/t");
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].0, "b");
    }

    #[test]
    fn one_subscriber_can_hold_multiple_topics() {
        let ps = PubSub::new();
        ps.subscribe("/t1", "a", ClientId(7));
        ps.subscribe("/t2", "a", ClientId(7));
        // 退掉一个 topic 后 owner 仍保留（因为还订着别的）
        assert!(ps.unsubscribe("/t1", "a"));
        assert_eq!(ps.stats().1, 1);
        assert_eq!(ps.subscribers("/t2")[0].1, ClientId(7));
    }

    #[test]
    fn owner_disconnect_purges_all_its_subscriptions() {
        let ps = PubSub::new();
        ps.subscribe("/t1", "a", ClientId(5));
        ps.subscribe("/t2", "a", ClientId(5));
        ps.subscribe("/t2", "b", ClientId(6));
        assert_eq!(ps.unsubscribe_owner(ClientId(5)), 2);
        assert_eq!(ps.stats().1, 1);
        assert_eq!(ps.subscribers("/t2").len(), 1);
        assert_eq!(ps.subscribers("/t2")[0].0, "b");
    }

    #[test]
    fn topic_sizes_reports_non_empty_topics() {
        let ps = PubSub::new();
        ps.subscribe("/a", "s", ClientId(1));
        ps.subscribe("/b", "s", ClientId(1));
        ps.unsubscribe("/b", "s");
        let sizes = ps.topic_sizes();
        assert_eq!(sizes.get("/a"), Some(&1));
        assert_eq!(sizes.get("/b"), None, "空 topic 不应出现在视图里");
    }

    #[test]
    fn control_connection_close_promotes_subscriptions_to_process_level() {
        let ps = PubSub::new();
        // 短命控制连接：标记 → 订阅 → ACK 后连接关闭
        ps.mark_owner_closed(ClientId(7));
        ps.subscribe("/t", "listener-a", ClientId(7));

        assert_eq!(ps.unsubscribe_owner(ClientId(7)), 0, "控制连接不得删订阅");
        assert!(
            ps.has_subscribers("/t"),
            "订阅必须保留（否则 subscribe 成功却收不到事件）"
        );
        assert_eq!(ps.subscribers("/t")[0], ("listener-a".to_owned(), NO_OWNER));

        // 进程级订阅不会被任何 UnsubscribeAll 清掉
        assert_eq!(ps.unsubscribe_owner(NO_OWNER), 0);
        assert!(ps.has_subscribers("/t"));
    }

    #[test]
    fn long_lived_connection_subscriptions_still_follow_the_connection() {
        let ps = PubSub::new();
        ps.subscribe("/t", "listener-b", ClientId(9));
        assert_eq!(ps.unsubscribe_owner(ClientId(9)), 1);
        assert!(!ps.has_subscribers("/t"), "未被标记的连接按连接回收");
    }

    #[test]
    fn mark_owner_closed_after_subscribe_still_promotes() {
        // 标记发生在订阅之后（例如同一连接订阅多次、后续请求才标记）：
        // 断开时仍然按控制连接处理。
        let ps = PubSub::new();
        ps.subscribe("/t", "listener-c", ClientId(3));
        ps.mark_owner_closed(ClientId(3));
        assert_eq!(ps.unsubscribe_owner(ClientId(3)), 0);
        assert_eq!(ps.subscribers("/t")[0].1, NO_OWNER);
    }
}
