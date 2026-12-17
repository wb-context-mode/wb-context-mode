# wb-context-mode v1.1 重构汇报（一页）

**结论**：WorkBuddy 的 `wb-context` 连接器实测可用；`server.mjs` 从 **875 行减到 437 行（-50.1%）**，修掉 7 个有实测反例的 bug，`wb_read` 中位耗时 **19.73 ms → 0.31 ms（约 63×）**；工具 schema 与 v1.0 完全兼容。同一套属性测试：旧版 **3/11 通过**，新版 **11/11 通过**。

## 前后对比

| 指标 | v1.0（改前） | v1.1（改后） | 变化 |
|---|---|---|---|
| `server.mjs` 行数 | 875 | **437** | **-50.1%** |
| 原有自检 `test-mcp.mjs` | 29/29 | **29/29** | 不回退 |
| 属性测试 `test-props.mjs`（11 条） | 3/11 | **11/11** | 8 条 bug 都有旧版失败反例 |
| `wb_read` 尾部窗口（中位，14 次） | 19.73 ms | **0.31 ms** | **约 63.6×** |
| `wb_read` 中段窗口（中位） | 18.73 ms | **0.32 ms** | **约 58.5×** |
| 8 万行 `wb_execute` 整次调用（含入库） | 785.6 ms | 748.0 ms | 持平略快 |
| 回包大小（80,000 行 / 6.55 MB 输出） | 2046 字符 | 2046 字符 | 压缩率不变（约 99.97%） |
| FTS 搜索（中位） | 0.71 ms | 0.74 ms | 持平 |
| `wb_batch` 12 条（整次调用） | 1274.3 ms | 1276.9 ms | 持平 |

## 改了什么

| 旧版 bug（有实测反例） | 修复 | 属性测试 |
|---|---|---|
| WorkBuddy 子进程 PATH 无 bash，`shell` 直接 `spawn ENOENT`，回包却仍称“已入索引” | 自动回退 `cmd.exe` + gb18030 解码；未执行 / 无输出时不再谎报 | P11、P7 |
| LIKE 回退把多词当整串匹配：`"ab XYZ_TARGET"` 返回 0 命中，违背“空格 = AND” | 每个词各自 `LIKE … ESCAPE` 再用 AND 组合（`% _ \` 字面化） | P3、P4 |
| `wb_batch` 对空 code 跳过但不计数（5 条输入只报“4 条完成”） | 跳过计为失败 | P6 |
| `wb_purge(scope="workspce")` 拼写错误却静默删掉整个 workspace | scope 白名单校验，报错且零删除 | P9 |
| HTML 实体二次解码：`&amp;lt;b&amp;gt;` → `<b>` | 单趟实体解码 → `&lt;b&gt;` | P5 |
| `wb_index` 溢出时计数口径混乱、fetch 行数统计不一致 | 溢出改布尔标记、`toLines` 为唯一行数来源 | P8 |
| `wb_read` 每次把整个 session 解析出来再切片 | 按 `(session_id, stream, line_start)` 索引区间只读覆盖窗口的块 | P1、P2 + benchmark |

另做结构压缩（合并 execute / batch 执行路径、工具 schema 表驱动）达成代码减半；9 个工具名、入参与返回格式不变。

## 怎么验证的

- **连接器实测**（WorkBuddy MCP 通道真实调用，非本地脚本模拟）：`wb_doctor` 报 v1.1.0；关闭旧常驻进程后 WorkBuddy 自动重启并加载新版；`wb_execute(language="shell", "echo connector-shell-ok-中文")` 经 cmd 回退 `exit=0` 且中文正常；旧反例 `"ab XYZ_TARGET"` 由 0 命中变为命中；产生的测试 session 已 `wb_purge` 清零。
- `node test-mcp.mjs` → 29/29 PASS；`node test-props.mjs` → 11/11 PASS（对旧版备份运行同一套 → 3/11，8 条失败）。
- `node bench.mjs out.json` → `bench-before.json` / `bench-after.json`（Node 24.24，80,000 行 / 6.55 MB）。

## 还没解决

- **无 hook 的边界不变**：WorkBuddy 没有外围 hook，本版是 Code Mode 约定——只有 agent 主动调用 `wb_*` 才拦截；内置 Bash / Read 的原生输出仍直进上下文。
- shell 回退到 `cmd.exe` 后是 **cmd 语法**（POSIX 语法仍需 Git Bash 在 PATH 里）；`wb_fetch` 用 Node 原生 fetch 不走系统代理，被墙时用 `wb_execute(shell)` + curl 再 `wb_index`。
- 孤立 UTF-16 代理项经 UTF-8 管道会变成 `U+FFFD`（正常文本不触发；属性测试生成器已改按码点取字符）。

---
复现：`node test-mcp.mjs && node test-props.mjs && node bench.mjs out.json`；旧版对照：`node test-props.mjs <旧版 server 路径>`。MIT。
