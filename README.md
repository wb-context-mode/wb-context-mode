# wb-context-mode — WorkBuddy 版 Context Mode

本地、零外部依赖的 MCP server：**把工具输出挡在上下文窗口之外**。
在本地子进程跑代码 / 抓网页 / 索引文件，全文写入本地 SQLite FTS5（trigram）索引，
只把「首尾若干行 + 统计 + session id」放回给 agent，之后按需检索，大幅减少上下文占用。

灵感来自 [mksglu/context-mode](https://github.com/mksglu/context-mode)，这里是一个面向 WorkBuddy 的自包含实现（单文件、无 npm 依赖）。

## 文件

| 文件 | 说明 |
|---|---|
| `server.mjs` | MCP server 本体（stdio / newline JSON-RPC），零 npm 依赖，用 Node 内置 `node:sqlite`（v1.1，437 行） |
| `test-mcp.mjs` | 端到端自检脚本（模拟 MCP 客户端调完 9 个工具，29 项断言） |
| `test-props.mjs` | 属性测试（确定性种子，11 条不变量；可传 server 路径做新旧对比） |
| `bench.mjs` | 基准脚本（8 万行 / ~7 MB 输出；`bench-before.json` / `bench-after.json`） |
| `REPORT.md` | v1.1 重构一页汇报（前后对比 / 修复清单 / 验证方式 / 遗留） |
| `README.md` | 本文件 |

**运行要求**：Node ≥ 22.5（需要内置 `node:sqlite`；实测 Node 24.24 / SQLite 3.54.1 / FTS5 trigram）。
`language: "shell"`：优先用 `WBCTX_SHELL` / PATH 里的 `bash`；Windows 上找不到 bash 时**自动回退 `cmd.exe`**（按 gb18030 解码输出，此时用 cmd 语法；POSIX 语法仍需 Git Bash）。`language: "python"` 需要 PATH 里有 python。
数据落在 `~/.workbuddy/wb-context/context.db`（可用 `WBCTX_DB` 环境变量覆盖），按 workspace 分区，workspace 取 `CODEBUDDY_PROJECT_DIR` / `CLAUDE_PROJECT_DIR` / cwd。

## 接入（任何 MCP 客户端）

把下面的条目合并进 MCP 配置（WorkBuddy 是 `~/.workbuddy/mcp.json`，其他客户端类似）：

```json
{
  "mcpServers": {
    "wb-context": {
      "command": "node",
      "args": ["/绝对路径/wb-context-mode/server.mjs"]
    }
  }
}
```

WorkBuddy 用户注意：**新 MCP 不会自动激活** —— 到连接器管理页右上角的「自定义连接器」入口，对 `wb-context` 点 **Trust** 后才会加载。
可与原版 `context-mode` 并存（工具名不冲突：`ctx_*` vs `wb_*`）。

自检：`node test-mcp.mjs`（29 项功能断言）+ `node test-props.mjs`（11 条属性/不变量）；或在客户端里直接调 `wb_doctor`。

性能（`bench.mjs`，80,000 行 / 6.55 MB 输出，Node 24.24）：`wb_read` 中位耗时 19.73 ms → **0.31 ms（≈63×）**（v1.1 改为按 `(session_id, stream, line_start)` 索引区间只读覆盖窗口的块）；全文入库 ~0.75 s、FTS 搜索 ~0.7 ms 持平；回包大小不变。

## 9 个工具

| 工具 | 作用 |
|---|---|
| `wb_execute` | 在子进程跑 javascript / python / shell，stdout/stderr 全文入索引，只回首尾若干行 + 行数/字节统计 + session id |
| `wb_batch` | 顺序跑最多 20 条命令，每条一行摘要（exit code、行数/字节、首行、失败时 stderr 头几行） |
| `wb_fetch` | 抓 http(s) URL，HTML 自动提取正文文本入索引，只回状态码/标题/头部行 |
| `wb_search` | FTS5 trigram 全文检索（中英文子串均可，词长 <3 回退 LIKE），回命中片段 + session_id + 行号 |
| `wb_read` | 按行号区间读某个 session 的输出（stdout / stderr / content），带行号，超字符预算会提示下一段 offset |
| `wb_index` | 把显式给定的文件/目录索引进 FTS5（跳过二进制 / 超限文件 / node_modules 等），每文件一个 session |
| `wb_stats` | 当前 workspace 的 session 数、已索引字节/行数、db 大小、调用计数 |
| `wb_purge` | 清理：`workspace`（默认）/ `session` / `older`（older_than_days）/ `all`，可 `vacuum: true` |
| `wb_doctor` | 自检：node/sqlite 版本、FTS5 trigram、bash/python 探测、db 路径、workspace |

## 典型用法

1. 大输出命令：`wb_execute({language:"shell", code:"..."})` 或跑日志分析脚本 → 回包只有几十行；
2. 找细节：`wb_search({query:"关键词"})` → 命中片段+行号；`wb_read({session_id:"ses_…", offset:行号, limit:100})` 看上下文；
3. 先索引后检索：`wb_index({paths:["/path/to/logs"]})` → `wb_search`，不用把大文件读进上下文。

## 边界

- 原版 context-mode 靠各 agent 的 **hook 机制**自动拦截工具输出；WorkBuddy 没有这类外围 hook，所以本版是
  **Code Mode 约定**：agent 主动改用 `wb_*` 工具才生效，客户端内置的 Bash / Read / Grep 原生输出仍会直进上下文。
- `wb_fetch` 用 Node 原生 fetch，不读系统代理环境变量；被墙/超时时会提示改用 `wb_execute(shell)` + curl 再 `wb_index`。
- 单行入索引截断 2000 字符，每流最多捕获 8 MB，单次回包上限 12000 字符。
- 无遥测、无额外网络请求（除 `wb_fetch` 抓你给的 URL）、不读未在参数中给出的路径。

## License

MIT — 见 [LICENSE](LICENSE)。
