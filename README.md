# service-mesh-http-request-body-replay-validator

验证请求体重放、压缩和流式重试。

## 概述

针对代理重试场景：原请求体是流式且被压缩，第一次尝试消费了 body，
重试发出空内容，而另一个代理又重复解压。本项目提供两个纯计算模块，
用于推演每一次重试实际会发出的 body 内容、副作用和恢复动作。

**本库不建立任何真实网络连接。** 没有 socket、没有 upstream、没有
HTTP 服务器——所有输入（Content-Length、Transfer-Encoding、压缩方式、
已读字节、attempt、取消、代理转换链）都是内存中的参数，输出是计算出的
重放计划。body 字节以 `Buffer` 形式在内存中读写，压缩链通过 `node:zlib`
同步 API 在缓冲区上演算。

## 模块

- `src/body-state-machine.js` — body 状态机：
  `pristine → streaming → consumed`，以及取消后的 `aborted`。
  跟踪已读字节、chunked 未知长度（需 `end()` 收尾）、以及重放缓存；
  超过 `maxCacheBytes` 的大请求不缓存，缓存随读入溢出即驱逐。
- `src/body-replayer.js` — 重放器：按 attempt 计算
  `{ action, body, headers, sideEffects, recovery }`。
  - `send-original`：原始流未被消费，直接转发（转换链作用于流）。
  - `replay-buffer`：重放缓存字节；chunked 被剥离并改写 Content-Length；
    部分流式重放标记 `TRUNCATED_BODY`。
  - `empty-replay`：body 已被消费且不可缓存（大请求/缓存溢出），
    重试只能发出空内容，标记 `EMPTY_REPLAY` + `TRUNCATED_BODY`，
    恢复动作 `buffer-body-before-retry` / `disable-retry` / `fail-request`。
  - `skip`：请求已取消，恢复动作 `propagate-abort`。

## 副作用与恢复动作

- `EMPTY_REPLAY` / `TRUNCATED_BODY`：重试发出空体或截断体。
- `DUPLICATE_SIDE_EFFECT`：上游已收到过 body 字节，重放导致副作用重复。
- `DOUBLE_DECOMPRESSION`：转换链演进后缓存已是解码字节，另一代理再次解压。
- `MULTIPART_BOUNDARY_REWRITE`：对 multipart 体施加转换会破坏 boundary，
  必须按原始字节重放（`replay-raw-bytes`）。
- `CANCELLED`：body 已中止，跳过重试。

## 测试

```sh
node --test
```

覆盖流式 body（部分读取、chunked、缓存溢出）、压缩链（gzip、brotli
堆叠、重复解压）、multipart 字节一致性、大请求不可缓存以及取消传播。
