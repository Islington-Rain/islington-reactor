# 实机验证与压测结果（islington-reactor）

- 日期：2026-12-27
- 环境：Ubuntu 26.04.1 LTS，Linux 7.0.0-38-generic x86_64，AMD Ryzen 9 8945HX，8 vCPU（VMware 客户机）
- 工具链：g++ / gcc 15.2.0，cmake 3.31.6，GNU Make 4.4.1
- 构建：`cmake -S . -B build -DCMAKE_BUILD_TYPE=Release && cmake --build build -j8`，`-Wall -Wextra -Wpedantic` **零警告**

## 1. 单元测试与质量检查

| 检查 | 结果 |
|---|---|
| `ctest`（`test_buffer`、`test_eventloop`） | 2/2 通过 |
| ASan + UBSan（`ASAN_OPTIONS=detect_leaks=1`） | 通过，无泄漏、无未定义行为 |
| TSan（`-fsanitize=thread`） | 通过，无 data race |

首次在 g++ 15 实机构建时暴露并修复两处问题：

1. `tests/test_buffer.cpp` 的 `testGrowAndCompact` 断言相位错误：循环内每 3 次 `retrieve(4)` 会移除开头 4 字节，剩余字节流的 `"0123456789"` 相位已偏移，原断言仍按 `i % 10` 比较，产生 21 处误报。改为累积 `discarded` 后按 `(i + discarded) % 10` 断言，长度检查改为 `2000*10 - discarded`。**Buffer 实现本身无缺陷**，修正后的断言反而能真正检出 compact 后的数据错位。
2. `include/reactor/Log.h` 的 `%06ld` 有 `snprintf` 截断告警：微秒值实际落在 `[0, 999999]`，改用 `%06d` + `static_cast<int>`；`src/EpollPoller.cpp` 的枚举/非枚举混用改为显式 `static_cast<uint32_t>(EPOLLET)`。修复后全量重编译零警告。

## 2. echo_server 吞吐（4 IO 线程，64 B 请求，3 s，2 压测线程）

`echo_bench` 用 `poll` 驱动多连接，每连接保持 1 个在途请求（ping-pong），报告客户端观测的 RTT 分位。

| 并发连接 | LT req/s | LT MiB/s | LT p99 us | ET req/s | ET MiB/s | ET p99 us |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 2,689 | 0.16 | 866.65 | 2,543 | 0.16 | 853.47 |
| 16 | 34,011 | 2.08 | 1,126.70 | 32,451 | 1.98 | 1,071.17 |
| 64 | 52,062 | 3.18 | 1,826.37 | 52,291 | 3.19 | 1,749.50 |
| 256 | **56,487** | 3.45 | 5,336.98 | 52,859 | 3.23 | 5,615.51 |

全部 `errors=0`。LT 与 ET 在中低并发接近；256 连接下 LT 反超 ET 约 6.9%——ET 要求应用层读至 `EAGAIN`，在这个「每连接一个在途请求」的负载下没有体现出减少 `epoll_wait` 调用的优势。这是对比两种模式时可讲的观察点。

完整原始报告由 `./benchmarks/run_benchmarks.sh` 生成到 `benchmarks/results/<timestamp>.md`（已加入 `.gitignore`），本文件是其中一次运行的整理版。

## 3. http_server keep-alive 压测（4 IO 线程，128 长连接，5 s）

- 27,680 请求，`errors=0`，**5,459 req/s**
- 延迟：avg 722 us / p50 637 us / p99 2,124 us / p99.9 3,193 us
- 服务端 `/stats` 为 `requests=27683`，与客户端计数（含 3 次 curl 冒烟）一致，无丢请求

压测客户端用 Python 编写并受 GIL 与串行收发限制，该数字**不代表服务端上限**；服务端能力以第 2 节的 C++ 压测客户端为准。

## 4. 复现命令

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release && cmake --build build -j8
(cd build && ctest --output-on-failure)
BUILD_DIR=$PWD/build ./benchmarks/run_benchmarks.sh
```
