//! tyke-rust 依赖冒烟程序。
//!
//! 目的不是跑功能，而是**证明 vendor 出来的依赖树在当前平台上完整可用**：
//! JSON（协议元数据）、Linux epoll/eventfd/抽象命名空间/SO_PEERCRED、
//! Windows IOCP / 命名管道 / Winsock / CancelIoEx 的符号与结构体都能解析、链接、调用。
//!
//! 每段都带 `#[cfg]`：在哪个平台 vendor 就验证哪一段；
//! 未被选中的依赖仍需存在于 vendor（由脚本第 3 步检查）。

fn main() {
    json_roundtrip();
    #[cfg(unix)]
    unix_probe();
    #[cfg(windows)]
    windows_probe();
    println!("ALL OK");
}

/// 协议元数据：`{"module":..,"timeout":u64,...}` + 未知键透传。
fn json_roundtrip() {
    // 注意用 r#""#（str）而不是 br#""#：raw **byte** string 不允许非 ASCII 字节。
    let raw = r#"{"module":"demo","msg_uuid":"u-1","timeout":5000,
                   "content_type":"text","x-custom":{"a":1,"b":true},"unicode":"中文<&>"}"#;
    let v: serde_json::Value = serde_json::from_str(raw).expect("解析元数据");
    assert_eq!(v["timeout"].as_u64(), Some(5000), "timeout 必须是 u64");
    // 未知键必须原样保留（三语言契约：不认识的 header 不能丢）
    assert_eq!(v["x-custom"]["a"].as_i64(), Some(1));
    assert_eq!(v["unicode"].as_str(), Some("中文<&>"));

    let out = serde_json::to_string(&v).expect("编码元数据");
    println!("[json] value = {out}");
    // 顺带暴露一个跨语言差异（不影响语义，但影响字节比较）：
    // Go 的 encoding/json 会把 <>& 转成 \u003c 等；nlohmann 与 serde_json 不转。
    assert!(out.contains("中文<&>"), "serde_json 默认不做 HTML 转义");
    println!("[json] roundtrip OK（u64 / 未知键保留 / 无 HTML 转义）");
}

#[cfg(unix)]
fn unix_probe() {
    const VALUE: u64 = 1; // eventfd 的 8 字节计数
    unsafe {
        // 1) epoll + eventfd：这就是 Linux 侧事件循环的唤醒机制
        let ep = libc::epoll_create1(libc::EPOLL_CLOEXEC);
        assert!(ep >= 0, "epoll_create1 失败");
        let ev = libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC);
        assert!(ev >= 0, "eventfd 失败");

        let mut reg = libc::epoll_event { events: libc::EPOLLIN as u32, u64: ev as u64 };
        assert_eq!(libc::epoll_ctl(ep, libc::EPOLL_CTL_ADD, ev, &mut reg), 0, "epoll_ctl ADD 失败");

        let n = libc::write(ev, &VALUE as *const u64 as *const libc::c_void, 8);
        assert_eq!(n, 8, "写 eventfd 失败");

        let mut events = [libc::epoll_event { events: 0, u64: 0 }; 4];
        let got = libc::epoll_wait(ep, events.as_mut_ptr(), events.len() as i32, 100);
        assert!(got >= 1, "epoll_wait 应拿到 eventfd 的可读事件");
        println!("[unix] epoll_create1/epoll_ctl/epoll_wait + eventfd OK (n={got})");

        // 2) AF_UNIX 抽象命名空间（Linux 侧的 @tyke_<name>）
        let sock = libc::socket(libc::AF_UNIX, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0);
        assert!(sock >= 0, "socket(AF_UNIX) 失败");
        let name = format!("tyke_rust_probe_{}", std::process::id());
        let mut addr: libc::sockaddr_un = std::mem::zeroed();
        addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
        for (i, b) in name.as_bytes().iter().enumerate() {
            addr.sun_path[i + 1] = *b as libc::c_char; // [0] 留 NUL = 抽象命名空间
        }
        let len = (std::mem::size_of::<libc::sa_family_t>() + 1 + name.len()) as libc::socklen_t;
        assert_eq!(
            libc::bind(sock, &addr as *const libc::sockaddr_un as *const libc::sockaddr, len),
            0,
            "抽象命名空间 bind 失败"
        );
        libc::close(sock);

        // 3) SO_PEERCRED（对端身份回调要用）
        let cred: libc::ucred = libc::ucred { pid: 0, uid: 0, gid: 0 };
        let _ = (cred.pid, libc::SO_PEERCRED);

        libc::close(ep);
        libc::close(ev);
        println!("[unix] 抽象命名空间 bind + ucred/SO_PEERCRED OK");
    }
}

/// 只取函数位点，验证符号与 feature 存在（不真正创建对象）。
#[cfg(windows)]
#[inline(never)]
fn touch<T>(_t: T) {}

#[cfg(windows)]
fn windows_probe() {
    use windows_sys::Win32::Foundation::{CloseHandle, INVALID_HANDLE_VALUE};
    use windows_sys::Win32::System::IO::{CreateIoCompletionPort, GetQueuedCompletionStatus, OVERLAPPED};

    unsafe {
        // 1) IOCP = Windows 侧事件循环本体：创建 + 零超时取包
        let iocp = CreateIoCompletionPort(INVALID_HANDLE_VALUE, std::ptr::null_mut(), 0, 1);
        assert!(!iocp.is_null() && iocp != INVALID_HANDLE_VALUE, "CreateIoCompletionPort 失败");

        let mut bytes = 0u32;
        let mut key = 0usize;
        let mut ov: *mut OVERLAPPED = std::ptr::null_mut();
        let ok = GetQueuedCompletionStatus(iocp, &mut bytes, &mut key, &mut ov, 0);
        assert_eq!(ok, 0, "空队列应当超时（返回 0），而不是失败");
        println!("[windows] IOCP 创建 + GetQueuedCompletionStatus 超时语义 OK");
        CloseHandle(iocp);

        // 2) 符号存在性：命名管道 / 文件读写 / 取消 / AF_UNIX
        use windows_sys::Win32::System::Pipes::{CreateNamedPipeW, DisconnectNamedPipe};
        use windows_sys::Win32::Storage::FileSystem::{ReadFile, WriteFile};
        use windows_sys::Win32::System::IO::CancelIoEx;
        use windows_sys::Win32::Networking::WinSock::{closesocket, WSARecv, WSASend, WSASocketW};
        touch(CreateNamedPipeW);
        touch(DisconnectNamedPipe);
        touch(ReadFile);
        touch(WriteFile);
        touch(CancelIoEx);
        touch(WSASocketW);
        touch(WSARecv);
        touch(WSASend);
        touch(closesocket);
        println!("[windows] 命名管道 / 文件 / CancelIoEx / Winsock 符号全部可用");
    }
}
