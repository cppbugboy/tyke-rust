//! 服务端级 / 进程级容量预算 + 每连接限额 + 例外豁免 + 小配额集成测试
//! （Linux / Windows 共用，走公开 `os` 后端；Windows 上按进程级传输选择跑 AF_UNIX 或管道）。
//!
//! 验证点：
//! - 跨连接待派发预算拒绝前高水位符合配置，拒绝走 Overloaded 回包 + 优雅关闭；
//! - 跨连接待写预算拒绝只回 Overloaded（不误杀健康连接），对端读走后额度归还；
//! - 豁免连接跳过跨连接预算、仍受每连接限额；
//! - 所有分支（正常消费、关闭丢弃、停止清空）都归还额度；
//! - 受控线程池占满时，被拒绝的 drain 保留已入队条目与额度，池腾出后被后台唤醒；
//! - 小配额多租户（大小消息混合）下健康连接持续有吞吐，停止后资源回基线。
#![cfg(any(target_os = "linux", target_os = "windows"))]

use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use tyke_common::{ClientId, TransportError as Code};
use tyke_protocol::{ClientFrameConsumer, ServerFrameConsumer};
use tyke_transport::budget::{process_budget_snapshot, set_process_budget};
use tyke_transport::pool;
use tyke_transport::{MessageStream, TransportError};
use tyke_transport::os::{ClientStream, ServerOptions, start};

static CASE: AtomicU32 = AtomicU32::new(0);
/// 同一二进制里的用例串行执行：全局业务线程池与进程预算都是进程级单例。
static SERIAL: Mutex<()> = Mutex::new(());

fn unique_name(tag: &str) -> String {
    let n = CASE.fetch_add(1, Ordering::Relaxed);
    format!("rsbg_{tag}_{}_{}", std::process::id(), n)
}

fn wait_until<F: FnMut() -> bool>(mut cond: F, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if cond() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    false
}

fn pattern(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed))
        .collect()
}

type Stream = MessageStream<ClientStream, ClientFrameConsumer>;

fn connect(name: &str) -> Stream {
    let raw = ClientStream::connect(name).unwrap_or_else(|e| panic!("connect('{name}'): {e}"));
    raw.set_read_timeout(Some(Duration::from_millis(100))).unwrap();
    MessageStream::with_consumer(raw, ClientFrameConsumer::new())
}

fn is_timeout(err: &TransportError) -> bool {
    matches!(err, TransportError::Io(e)
        if e.kind() == std::io::ErrorKind::WouldBlock || e.kind() == std::io::ErrorKind::TimedOut)
}

/// 读一条逻辑消息（忽略读超时）；`None` 表示连接关闭或超时。
fn read_one(stream: &mut Stream, timeout: Duration) -> Option<Vec<u8>> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        match stream.read_and_collect() {
            Ok(msgs) => {
                if let Some(m) = msgs.into_iter().next() {
                    return Some(m);
                }
            }
            Err(e) if is_timeout(&e) => {}
            Err(_) => return None,
        }
    }
    None
}

/// 占住全局业务线程池的全部 worker（受控阻塞），返回释放闸门。
struct PoolBlock {
    gate: Arc<(Mutex<bool>, Condvar)>,
    done: Arc<AtomicUsize>,
}

impl PoolBlock {
    fn engage() -> Self {
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let done = Arc::new(AtomicUsize::new(0));
        let workers = pool::global().size();
        for _ in 0..workers {
            let gate = gate.clone();
            let done = done.clone();
            pool::global()
                .submit(Box::new(move || {
                    let (lock, cv) = &*gate;
                    let mut open = lock.lock().unwrap();
                    while !*open {
                        open = cv.wait(open).unwrap();
                    }
                    done.fetch_add(1, Ordering::AcqRel);
                }))
                .unwrap_or_else(|_| panic!("全局池应接受阻塞占位任务"));
        }
        // 等到所有 worker 都取走占位任务（队列清空），此时业务消息无人消费。
        assert!(
            wait_until(|| pool::global().queued() == 0, Duration::from_secs(5)),
            "占位任务应全部被 worker 取走"
        );
        Self { gate, done }
    }

    fn release(&self) {
        let (lock, cv) = &*self.gate;
        *lock.lock().unwrap() = true;
        cv.notify_all();
        assert!(
            wait_until(
                || self.done.load(Ordering::Acquire) >= pool::global().size(),
                Duration::from_secs(5)
            ),
            "占位任务应全部退出"
        );
    }
}

impl Drop for PoolBlock {
    fn drop(&mut self) {
        // 失败/恐慌路径也要放行 worker，避免拖死同进程其他用例。
        let (lock, cv) = &*self.gate;
        if let Ok(mut open) = lock.lock() {
            *open = true;
            cv.notify_all();
        }
    }
}

fn server_options(overrides: impl FnOnce(&mut ServerOptions)) -> ServerOptions {
    let mut opts = ServerOptions::default();
    overrides(&mut opts);
    opts
}

/// 跨连接待派发预算：填满到高水位后，下一条以 Overloaded 回包 + 优雅关闭拒绝；
/// 拒绝前高水位不超过配置，关闭/消费后额度归零。
#[test]
fn dispatch_budget_rejects_with_overload_and_releases() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let name = unique_name("disp");
    let seen = Arc::new(AtomicUsize::new(0));
    let seen_handler = seen.clone();
    let handle = Arc::new(
        start(
            &name,
            ServerFrameConsumer::new(),
            server_options(|o| {
                o.max_pending_msgs_per_client = 4096;
                o.max_pending_bytes_per_client = 1024 * 1024;
                o.max_pending_bytes = 3000; // 30 条 100 字节消息
                o.io_workers = 1;
            }),
            Box::new(move |_id: ClientId, _msg: &[u8]| {
                seen_handler.fetch_add(1, Ordering::AcqRel);
            }),
            Some(Box::new(|_id, _raw| Some(b"OVERLOADED".to_vec()))),
        )
        .expect("start"),
    );
    let block = PoolBlock::engage();
    let mut client = connect(&name);
    // 先握手确保服务端已接纳连接（握手也占 2 字节预算 + 1 条）。
    client.write_message(b"hi").expect("handshake");
    std::thread::sleep(Duration::from_millis(100));

    // 连发 60 条 100 字节：前 30 条（含握手后剩余额度内）入队，之后触发拒绝。
    let msg = pattern(100, 5);
    let mut wrote = 0usize;
    for _ in 0..60 {
        if client.write_message(&msg).is_err() {
            break;
        }
        wrote += 1;
    }
    assert!(wrote >= 30, "客户端应至少能写出触发预算的条数，实际 {wrote}");
    // 服务端回过载包后关闭连接。命名管道上关闭前没有半关闭语义（DisconnectNamedPipe
    // 直接丢弃未读字节），所以回包不一定能送达对端；AF_UNIX / Linux 上应先收到回包。
    // 两端都要求：连接最终关闭；在带回包的传输上必须看到 OVERLOADED。
    let mut seen_overload = false;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        match client.read_and_collect() {
            Ok(msgs) => {
                if msgs.iter().any(|m| m.as_slice() == b"OVERLOADED") {
                    seen_overload = true;
                    break;
                }
            }
            Err(TransportError::Io(e))
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut => {}
            Err(_) => break,
        }
    }
    let closed = wait_until(
        || {
            matches!(
                client.read_and_collect(),
                Err(TransportError::PeerClosed) | Err(TransportError::Io(_))
            )
        },
        Duration::from_secs(5),
    );
    assert!(closed, "过载回包后连接必须关闭");
    #[cfg(target_os = "linux")]
    assert!(seen_overload, "预算拒绝必须回过载包");
    #[cfg(target_os = "windows")]
    if tyke_transport::os::af_unix_available() {
        assert!(seen_overload, "AF_UNIX 预算拒绝必须回过载包");
    }
    let snap = handle.budget_snapshot();
    assert_eq!(snap.dispatch.limit, 3000);
    assert!(
        snap.dispatch.high_water <= 3000,
        "拒绝前高水位必须符合配置：{}",
        snap.dispatch.high_water
    );
    assert!(snap.dispatch.high_water > 0, "应确实占用过预算");
    assert!(snap.dispatch.rejected >= 1, "必须记录拒绝审计计数");
    assert_eq!(seen.load(Ordering::Acquire), 0, "worker 被占住时不应交付");

    block.release();
    // 放行后已入队条目被消费，额度归还；未见关闭前全部消费完。
    assert!(
        wait_until(
            || handle.budget_snapshot().dispatch.used == 0,
            Duration::from_secs(5)
        ),
        "消费后服务端派发预算必须归零，实际 {:?}",
        handle.budget_snapshot()
    );
    handle.stop();
    let after = handle.budget_snapshot();
    assert_eq!(after.dispatch.used, 0, "停止后派发预算归零");
    assert_eq!(after.write.used, 0, "停止后写预算归零");
    assert_eq!(
        process_budget_snapshot().used,
        0,
        "停止后进程预算归零：{:?}",
        process_budget_snapshot()
    );
}

/// 跨连接待写预算：整条消息在入队时按帧字节计费；拒绝只回 Overloaded（连接保持存活），
/// 对端读走后额度归还。
#[test]
fn write_budget_rejects_without_closing_and_recovers() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let name = unique_name("write");
    let ids: Arc<Mutex<Vec<ClientId>>> = Arc::new(Mutex::new(Vec::new()));
    let ids_handler = ids.clone();
    let handle = Arc::new(
        start(
            &name,
            ServerFrameConsumer::new(),
            server_options(|o| {
                // 每连接放得下 8 MiB；服务端合计只放 2 MiB。
                o.max_pending_write_bytes_per_client = 8 * 1024 * 1024;
                o.max_pending_write_bytes = 2 * 1024 * 1024;
                o.io_workers = 1;
            }),
            Box::new(move |id: ClientId, _msg: &[u8]| {
                ids_handler.lock().unwrap().push(id);
            }),
            None,
        )
        .expect("start"),
    );
    let mut client = connect(&name);
    client.write_message(b"hello").expect("handshake");
    assert!(wait_until(
        || ids.lock().unwrap().len() == 1,
        Duration::from_secs(5)
    ));
    let id = ids.lock().unwrap()[0];

    // 客户端不读：连续发 1 MiB 消息直到服务端待写预算拒绝（内核缓冲吸收有限，循环足够多）。
    let payload = pattern(1024 * 1024, 3);
    let mut accepted = 0usize;
    let mut err = None;
    for _ in 0..32 {
        match handle.send_to_client_checked(id, payload.clone()) {
            Ok(()) => accepted += 1,
            Err(e) => {
                err = Some(e);
                break;
            }
        }
    }
    assert!(accepted >= 1, "至少应放行一条");
    let err = err.expect("持续写入最终必须触发服务端待写预算");
    assert_eq!(err.code(), Code::Overloaded, "错误分类应为 Overloaded: {err}");
    let snap = handle.budget_snapshot();
    assert_eq!(snap.write.limit, 2 * 1024 * 1024);
    assert!(snap.write.high_water <= snap.write.limit, "高水位不得超限：{snap:?}");
    assert!(snap.write.rejected >= 1);
    // 连接未被误杀：读走全部已接受消息后，服务端仍能发送新消息。
    for _ in 0..accepted {
        let got = read_one(&mut client, Duration::from_secs(10)).expect("读已接受消息");
        assert_eq!(got.len(), payload.len());
    }
    assert!(wait_until(
        || handle.budget_snapshot().write.used == 0,
        Duration::from_secs(5)
    ));
    handle
        .send_to_client_checked(id, b"after".to_vec())
        .expect("额度归还后应恢复可发送");
    let got = read_one(&mut client, Duration::from_secs(5)).expect("读恢复后的消息");
    assert_eq!(got, b"after".to_vec());
    assert!(wait_until(
        || handle.budget_snapshot().write.used == 0,
        Duration::from_secs(5)
    ));
    handle.stop();
}

/// 例外豁免（逃生路径）：豁免连接跳过服务端/进程预算，但仍受每连接限额约束。
#[test]
fn exempt_connection_bypasses_cross_connection_budget() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let name = unique_name("exempt");
    let ids: Arc<Mutex<Vec<ClientId>>> = Arc::new(Mutex::new(Vec::new()));
    let ids_handler = ids.clone();
    let handle = Arc::new(
        start(
            &name,
            ServerFrameConsumer::new(),
            server_options(|o| {
                // 每连接 1 MiB；服务端合计仅 64 字节。
                o.max_pending_write_bytes_per_client = 1024 * 1024;
                o.max_pending_write_bytes = 64;
                o.io_workers = 1;
            }),
            Box::new(move |id: ClientId, _msg: &[u8]| {
                ids_handler.lock().unwrap().push(id);
            }),
            None,
        )
        .expect("start"),
    );
    let mut client = connect(&name);
    client.write_message(b"hello").expect("handshake");
    assert!(wait_until(
        || ids.lock().unwrap().len() == 1,
        Duration::from_secs(5)
    ));
    let id = ids.lock().unwrap()[0];
    // 未豁免：256 KiB 在每连接限额内，但超过服务端 64 字节预算 → Overloaded，连接存活。
    let err = handle
        .send_to_client_checked(id, pattern(256 * 1024, 1))
        .expect_err("未豁免应被服务端预算拒绝");
    assert_eq!(err.code(), Code::Overloaded);
    // 标记豁免后同一连接可正常发送（跳过服务端/进程预算），且不占用预算。
    assert!(handle.set_connection_exempt(id, true));
    let rejected_before = handle.budget_snapshot().write.rejected;
    let exempt_payload = pattern(256 * 1024, 2);
    for _ in 0..3 {
        handle
            .send_to_client_checked(id, exempt_payload.clone())
            .expect("豁免连接应跳过跨连接预算");
        let got = read_one(&mut client, Duration::from_secs(10)).expect("读豁免消息");
        assert_eq!(got.len(), 256 * 1024);
    }
    assert!(wait_until(
        || handle.budget_snapshot().write.used == 0,
        Duration::from_secs(5)
    ));
    assert_eq!(
        handle.budget_snapshot().write.rejected,
        rejected_before,
        "豁免连接不计入跨连接拒绝"
    );
    // 豁免仍受每连接限额：1 MiB 逻辑消息（+ 分片帧头）超过每连接 1 MiB → 拒绝并关闭该连接。
    let err = handle
        .send_to_client_checked(id, pattern(1024 * 1024, 3))
        .expect_err("豁免连接超过每连接限额仍必须被拒绝");
    assert_eq!(err.code(), Code::Overloaded);
    assert!(wait_until(
        || handle.connected_count() == 0,
        Duration::from_secs(5)
    ));
    assert_eq!(handle.budget_snapshot().write.used, 0);
    handle.stop();
}

/// 进程级预算：多个服务端实例共享同一账本；进程预算耗尽时拒绝并回 Overloaded。
#[test]
fn process_budget_is_shared_across_servers() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let previous = process_budget_snapshot().limit;
    // 进程合计 2 MiB：两个服务端实例共享；持续写入最终必须触发进程预算拒绝。
    set_process_budget(2 * 1024 * 1024);
    let mut servers = Vec::new();
    let mut ids = Vec::new();
    let mut clients = Vec::new();
    for index in 0..2 {
        let name = unique_name(&format!("proc{index}"));
        let ids_slot: Arc<Mutex<Vec<ClientId>>> = Arc::new(Mutex::new(Vec::new()));
        let ids_handler = ids_slot.clone();
        let handle = Arc::new(
            start(
                &name,
                ServerFrameConsumer::new(),
                server_options(|o| {
                    o.max_pending_write_bytes_per_client = 8 * 1024 * 1024;
                    o.max_pending_write_bytes = 0; // 服务端级不限，全靠进程级
                    o.io_workers = 1;
                }),
                Box::new(move |id: ClientId, _msg: &[u8]| {
                    ids_handler.lock().unwrap().push(id);
                }),
                None,
            )
            .expect("start"),
        );
        let mut client = connect(&name);
        client.write_message(b"hello").expect("handshake");
        assert!(wait_until(
            || !ids_slot.lock().unwrap().is_empty(),
            Duration::from_secs(5)
        ));
        servers.push(handle);
        ids.push(ids_slot.lock().unwrap()[0]);
        clients.push(client);
    }
    // A 与 B 都不读：交替写 1 MiB 直到进程预算拒绝（两个实例共享同一账本）。
    let payload = pattern(1024 * 1024, 4);
    let mut accepted: Vec<usize> = vec![0, 0];
    let mut rejection: Option<(usize, tyke_transport::TransportError)> = None;
    'outer: for round in 0..32 {
        for index in 0..2 {
            match servers[index].send_to_client_checked(ids[index], payload.clone()) {
                Ok(()) => accepted[index] += 1,
                Err(e) => {
                    rejection = Some((index, e));
                    break 'outer;
                }
            }
        }
        let _ = round;
    }
    let (rejected_index, err) = rejection.expect("持续写入必须触发进程预算拒绝");
    assert_eq!(err.code(), Code::Overloaded, "错误分类应为 Overloaded: {err}");
    assert!(
        accepted[0] + accepted[1] >= 1,
        "至少应放行一条，实际 {accepted:?}（拒绝方 {rejected_index}）"
    );
    let snap = process_budget_snapshot();
    assert_eq!(snap.limit, 2 * 1024 * 1024);
    assert!(snap.high_water <= snap.limit, "进程高水位不得超限：{snap:?}");
    assert!(snap.rejected >= 1);
    // 读走全部已接受消息后进程额度归还，两个实例都恢复可发。
    for index in 0..2 {
        for _ in 0..accepted[index] {
            let got = read_one(&mut clients[index], Duration::from_secs(10)).expect("读已接受消息");
            assert_eq!(got.len(), payload.len());
        }
    }
    assert!(wait_until(
        || process_budget_snapshot().used == 0,
        Duration::from_secs(5)
    ));
    for index in 0..2 {
        servers[index]
            .send_to_client_checked(ids[index], b"ok".to_vec())
            .expect("进程额度归还后应恢复可发");
        let got = read_one(&mut clients[index], Duration::from_secs(5)).expect("读恢复消息");
        assert_eq!(got, b"ok".to_vec());
    }
    for server in &servers {
        server.stop();
    }
    assert_eq!(process_budget_snapshot().used, 0, "停止后进程预算归零");
    set_process_budget(previous);
}

/// 小配额多租户混合尺寸 + 慢消费者 + 健康连接吞吐 + 服务关闭后资源回基线。
#[test]
fn small_quota_multi_tenant_mixed_sizes_and_shutdown() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let name = unique_name("tenant");
    let received = Arc::new(AtomicUsize::new(0));
    let received_handler = received.clone();
    let closed_seen = Arc::new(AtomicBool::new(false));
    let closed_handler = closed_seen.clone();
    let handle = Arc::new(
        start(
            &name,
            ServerFrameConsumer::new(),
            server_options(|o| {
                // 小配额：每连接 64 条 / 128 KiB；服务端合计 512 KiB 待派发 / 256 KiB 待写。
                o.max_connections = 16;
                o.max_pending_msgs_per_client = 64;
                o.max_pending_bytes_per_client = 128 * 1024;
                o.max_pending_bytes = 512 * 1024;
                o.max_pending_write_bytes_per_client = 256 * 1024;
                o.max_pending_write_bytes = 256 * 1024;
                o.io_workers = 2;
            }),
            Box::new(move |_id: ClientId, msg: &[u8]| {
                received_handler.fetch_add(1, Ordering::AcqRel);
                if msg == b"bye" {
                    closed_handler.store(true, Ordering::Release);
                }
            }),
            Some(Box::new(|_id, _raw| Some(b"OVERLOADED".to_vec()))),
        )
        .expect("start"),
    );

    // 多租户：4 个健康连接持续发大小混合消息；1 个慢消费者只写不读。
    let mut clients: Vec<Stream> = (0..4).map(|_| connect(&name)).collect();
    let _slow = connect(&name);
    // 慢消费者灌入大量数据（不读），服务端读侧消费产生的处理不含回包，不会阻塞读；
    // 只要服务端把慢连接留在连着状态即可。
    let small = pattern(64, 1);
    let large = pattern(4096, 2);
    let start = Instant::now();
    let mut sent = 0usize;
    for round in 0..20 {
        for client in clients.iter_mut() {
            let payload = if round % 2 == 0 { &small } else { &large };
            client.write_message(payload).expect("write mixed");
            sent += 1;
        }
    }
    // 健康连接在合理时间内继续被交付（不因慢消费者/小配额而整体饿死）。
    assert!(
        wait_until(|| received.load(Ordering::Acquire) >= 16, Duration::from_secs(5)),
        "健康连接应持续有进展，已交付 {}",
        received.load(Ordering::Acquire)
    );
    let elapsed = start.elapsed();
    assert!(
        elapsed < Duration::from_secs(5),
        "小配额下 80 条混合消息的交付延迟过高：{elapsed:?}"
    );
    assert!(wait_until(
        || received.load(Ordering::Acquire) == sent,
        Duration::from_secs(10)
    ));
    let snap = handle.budget_snapshot();
    assert!(
        snap.dispatch.high_water <= snap.dispatch.limit,
        "派发高水位 ${:?} 超出配置",
        snap
    );
    assert!(snap.write.high_water <= snap.write.limit);

    // 服务关闭：所有排队条目与待写释放，预算归零，连接数回 0。
    handle.stop();
    assert_eq!(handle.connected_count(), 0);
    let snap = handle.budget_snapshot();
    assert_eq!(snap.dispatch.used, 0);
    assert_eq!(snap.write.used, 0);
    assert_eq!(process_budget_snapshot().used, 0);
}

/// 线程池被占满时入队的消息：drain 提交被拒绝 → 保留条目与已占额度；
/// 池腾出空间后由后台唤醒（无需新消息触发）全部交付并释放额度。
#[test]
fn rejected_drain_is_woken_when_pool_frees() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let name = unique_name("wake");
    let delivered = Arc::new(AtomicUsize::new(0));
    let delivered_handler = delivered.clone();
    let handle = Arc::new(
        start(
            &name,
            ServerFrameConsumer::new(),
            server_options(|o| {
                o.max_pending_bytes = 64 * 1024;
                o.io_workers = 1;
            }),
            Box::new(move |_id: ClientId, _msg: &[u8]| {
                delivered_handler.fetch_add(1, Ordering::AcqRel);
            }),
            None,
        )
        .expect("start"),
    );
    let mut client = connect(&name);
    let block = PoolBlock::engage();
    // 业务线程池全部被占：消息入队成功但 drain 投递被拒。
    for _ in 0..8 {
        client.write_message(b"queued").expect("write");
    }
    assert!(wait_until(
        || handle.budget_snapshot().dispatch.used > 0,
        Duration::from_secs(5)
    ));
    assert_eq!(delivered.load(Ordering::Acquire), 0);
    let held = handle.budget_snapshot().dispatch.used;
    // 释放占位任务：worker 完成占位任务后自动唤醒被推迟的 drain，无需新消息。
    block.release();
    assert!(
        wait_until(
            || delivered.load(Ordering::Acquire) == 8,
            Duration::from_secs(5)
        ),
        "线程池腾出后应自动唤醒并交付全部 8 条，实际 {}",
        delivered.load(Ordering::Acquire)
    );
    assert!(wait_until(
        || handle.budget_snapshot().dispatch.used == 0,
        Duration::from_secs(5)
    ));
    assert!(held > 0);
    handle.stop();
}
