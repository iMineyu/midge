//! 独立运行的本地 Mock 服务端命令行入口，用于手工跑吞吐压测。

use std::io::Write;
use std::net::SocketAddr;
use std::time::Duration;

use midge_bench_server::BenchServerHandle;

fn main() -> std::io::Result<()> {
    let tcp_addr: SocketAddr = std::env::var("BENCH_TCP_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:19001".to_string())
        .parse()
        .expect("BENCH_TCP_ADDR 地址非法");
    let udp_addr: SocketAddr = std::env::var("BENCH_UDP_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:19002".to_string())
        .parse()
        .expect("BENCH_UDP_ADDR 地址非法");
    let http_addr: SocketAddr = std::env::var("BENCH_HTTP_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:19003".to_string())
        .parse()
        .expect("BENCH_HTTP_ADDR 地址非法");

    let srv = BenchServerHandle::start_on(tcp_addr, udp_addr, http_addr)?;
    let _ = writeln!(
        std::io::stdout(),
        "midge-bench-server 已启动: tcp={} udp={} http={}",
        srv.tcp_addr,
        srv.udp_addr,
        srv.http_addr
    );

    // 独立 Mock 服务端主进程，按秒轮询存活。
    loop {
        #[allow(clippy::disallowed_methods)]
        std::thread::sleep(Duration::from_secs(1));
    }
}
