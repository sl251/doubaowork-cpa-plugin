# Doubao Work · CLIProxyAPI 原生插件

这是一个独立维护的开源插件（当前版本 **`0.3.0`**），**不是豆包或字节跳动官方产品**。插件 ID 与 Provider 均为 `doubaowork`，通过 C ABI 原生加载进 **CLIProxyAPI (CPA) `v8.1.11`** 进程，由宿主负责认证、路由、HTTP 传输与协议转换；不含独立服务、浏览器自动化或服务端工具执行器。

本项目基于 [bfSan/doubaowork-cpa-plugin](https://github.com/bfSan/doubaowork-cpa-plugin) 维护，并遵循上游 MIT 协议与来源致谢，详见 [LICENSE](LICENSE) 与 [NOTICE.md](NOTICE.md)。

> **使用风险声明**：仅供个人学习与自用。请仅使用本人合法拥有的豆包账号并遵守豆包服务条款；上游风控、限流或封号风险由使用者自行承担。切勿将未受保护的共享实例暴露给不信任的调用方或公网。

> **互斥提示**：与 `omc-doubaowork-oauth` 提供同一渠道，**不能**在同一 CPA 进程中同时加载。

---

## 5 分钟快速上手（Linux）

### 运行前提

- **操作系统**：仅保证 **Linux amd64，glibc ≥ 2.35**（如 Ubuntu 22.04+/24.04、Debian 12+；不支持 Alpine/musl）。Release 与 CI 仅发布 Linux `.so`。Windows 用户可用 WSL2，Windows / macOS 也可用 Linux amd64 Docker 容器（状态目录依赖 POSIX 权限校验，不提供原生 Windows `.dll`）。
- **宿主版本**：**CLIProxyAPI 必须严格匹配 `v8.1.11`**。插件在初始化时严格校验 `ABIVersion`，并依赖 `host.http.do_stream`、`host_callback_id=""` 等 `v8.1.11` 生命周期行为；升级 CPA 前请等待对应 Release 或按对应宿主版本重新编译。若之前装过 `omc-doubaowork-oauth`，请先移除。
- **网络 / IP 环境**：豆包对非中国大陆机房 IP 容易触发 `710022004` 风控验证。强烈建议使用中国大陆常规宽带或云主机出口；插件不会自动绕过或代发人机验证请求。

### Step 1：下载与校验

从 [GitHub Releases](https://github.com/sl251/doubaowork-cpa-plugin/releases) 下载 `doubaowork_0.3.0_linux_amd64.zip` 与同名 `.zip.sha256` 到同一目录，校验完整性：

```sh
sha256sum -c doubaowork_0.3.0_linux_amd64.zip.sha256
```

### Step 2：安装插件

解压并将 `doubaowork.so` 复制到 CPA 的 `plugins/` 目录（压缩包内为安全打包默认 `0600`，安装后按需设为 `0644` 以便运行用户读取；确认无 `omc-doubaowork-oauth` 共存）：

```sh
unzip -q doubaowork_0.3.0_linux_amd64.zip -d doubaowork-dist
(cd doubaowork-dist && sha256sum -c SHA256SUMS)
mkdir -p /path/to/cpa/plugins
cp doubaowork-dist/doubaowork.so /path/to/cpa/plugins/doubaowork.so
chmod 0644 /path/to/cpa/plugins/doubaowork.so
```

### Step 3：最小配置

按 CPA v8 的层级合并到 `config.yaml`。把所有路径替换为本机绝对路径，用两个不同的随机 ASCII 密钥替换 `REPLACE_WITH_…` 占位符。以运行 CPA 的用户创建私有 `state_dir` 并设为 `0700`，不要与其他 CPA 实例共用。`routing` 与 `requests.streaming.bootstrap-retries` 作用于**整个 CPA 实例**，若实例还跑其他渠道请留意影响。

```yaml
config-version: 8
server:
  host: "127.0.0.1"
  port: 8317
  discovery:
    enabled: false

access:
  api-keys:
    - "REPLACE_WITH_RANDOM_CLIENT_KEY"

management:
  allow-remote: false
  secret-key: "REPLACE_WITH_RANDOM_ADMIN_KEY"

oauth:
  auth-dir: "/path/to/cpa/auths"

routing:
  session-affinity: true
  session-affinity-ttl: "6h"
  session-affinity-subagents: false
  session-affinity-rebind-on: "never"
  retry:
    request-retry: 0
    max-retry-credentials: 1
    max-retry-interval: 0

requests:
  streaming:
    bootstrap-retries: 0

plugins:
  enabled: true
  dir: "/path/to/cpa/plugins"
  configs:
    doubaowork:
      enabled: true
      native_tools: true
      native_cursor_reuse: true
      auto_delete_conversations: true
      persist_conversations: false
      max_concurrency: 1
      queue_timeout_sec: 90
      max_prompt_kib: 1024
      # 必须填写当前用户拥有、权限 0700 的绝对路径，勿与其它实例共用
      state_dir: "/absolute/path/to/doubaowork-state"
```

```sh
install -d -m 0700 /path/to/cpa/auths /absolute/path/to/doubaowork-state
chmod 0600 /path/to/cpa/config.yaml
```

### Step 4：启动与扫码登录

1. 默认只监听本机。启动 CPA（例如 `./cli-proxy-api --config /path/to/cpa/config.yaml --no-browser`）。
2. 浏览器打开管理面板插件页：`http://127.0.0.1:8317/v0/resource/plugins/doubaowork/panel`（或从 CPA 插件菜单进入）。
3. 输入 `management.secret-key` 连接面板后，点击 **扫码登录**：
   - 从面板打开时，管理密钥通过 URL `#mkey=` hash 片段传入内存并立即从地址栏清除（不进 query、不进日志、不落 `localStorage`）。
   - 直接打开 `/v0/resource/plugins/doubaowork/login` 时，也可在页面密码框手动输入管理密钥后点击「使用管理密钥」。
   - 二维码约每 60 秒自动刷新，整次流程限时 5 分钟。
4. 用**自己的**手机「豆包」App 扫码并在手机端确认登录。
5. 登录成功后切回面板标签页（允许浏览器弹窗后会自动刷新，也可点「同步面板」），看到账号状态为 `已加载 (ready)` 即完成。

请确保 `state_dir` 和 CPA 的 `auths/` 目录权限均为 `0700`，凭证文件权限为 `0600`，分享截图前遮住所有密钥与二维码。

### Step 5：客户端接入

- **Base URL**：`http://<你的CPA地址>:<端口>/v1`
- **API Key**：使用 `config.yaml` 中 `access.api-keys` 里的客户端密钥（**切勿**把 `management.secret-key` 给客户端）。
- **可用模型**：以 `GET /v1/models` 实际返回为准（不同账号权限可能不同）。模型 ID 示例：`deepseek-v4.1-flash`、`kimi-k3.2-flash`、`doubao-seed-2.2-preview`。
- **会话标识**：每个聊天请使用**独立且固定**的 `X-Session-Id` 或 `prompt_cache_key`，多轮工具调用保持同一标识，不要跨用户共享。客户端未传递时，CPA 会退回按消息前缀推断亲和账号，相同首句可能发生错配。

---

## 常见状态与错误码

| HTTP / 状态 | 含义与处理建议 |
| --- | --- |
| `403 captcha_required` / `403 verification_required` | 上游返回 `710022004` 或账号进入受限状态。插件 fail-closed 立即停止该账号请求，**不自动切号、不后台探测恢复**。请到豆包官方客户端/网页人工处理限制后，回到面板重新扫码登录。 |
| `401` | 登录已失效，需重新扫码授权。 |
| `429` | 额度耗尽、触发上游限流或临时冷却；按响应 `message` 区分，等待冷却结束后再试。 |
| `503` | 账号并发排队超时（默认返回 `Retry-After: 2`）、待回传工具流达到上限、模型目录不可用或上游传输异常。 |
| `409` | 工具结果未确认、调用 ID 重复或不匹配当前暂停流，或纯文本模式历史不一致。**不要盲目重发有副作用的工具调用**，先核实结果后再开新一轮。 |
| `499` | 客户端主动取消，或在排队准入前已取消请求。 |

---

## 官方 App / 网页侧栏可见性与清理

- 默认开启 `auto_delete_conversations: true`，但受 `cleanup_delay_sec`（默认 `7200` 秒 / 2 小时）延迟清理影响，**2 小时内在官方 App 或网页侧栏可能看到这些 API 会话**。
- 当发生工具反馈失败、会话取消等异常分支时，fail-closed 策略可能放弃自动删除，对应会话会留在官方侧栏，需手动清理。
- 请勿在官方端手动删除仍在进行中的会话，否则可能导致后续续聊失效或触发历史重放。
- 传入 `store: true` 的会话会被永久取消自动清理资格。

---

## 原生工具通道（`0.3.0`，`native_tools: true`）

显式开启 `native_tools: true` 后，插件通过纯 HTTPS 原生协议（`runtime_type=2`、`agents_md` 与 `localConnectors[].mcpToolsList`）对接 Agent 客户端，无需独立 MCP 进程或桌面客户端：

- **三协议兼容**：支持 `/v1/responses`、`/v1/chat/completions` 与 `/v1/messages`，兼容 `store:false`、无自定义会话 Header、`system`/`developer` 指令及标准 JSON Schema 工具。
- **跨请求持久双流**：依赖 CPA `v8.1.11` `host.http.do_stream` 在“吐出 `tool_call` → 客户端执行 → 回传 `tool_result`”期间保持上游 `/chat/completion` 与 `/alice/office/tool_local/chunk_stream` 不断连，并支持 `FETCH_STREAM` 异步续流。
- **会话清理**：默认开启 `auto_delete_conversations`。已确认创建且无需保留的会话在轮末或游标淘汰时进入延迟清理台账；关闭开关会暂停入队和执行并保留已有记录。
- **边界防护**：自动发现或创建占位连接器（默认 `CPA Tool Bridge`），拒绝豆包自带的 `Bash`/`Read` 等非声明工具与高风险系统命令。
- **工具参数**：按 UTF-8 字节计数。已完成调用的历史参数须为语法合法的 JSON 对象（允许重复键），随消息和工具目录一起计入 `max_prompt_kib`；模型新调用单组参数上限 512 KiB，拒绝重复键、超过 48 层嵌套和缺失必填字段。

### 多账号与原生续聊

在新目录运行 `python3 -I scripts/relay_config.py "$D" 2 --native-tools` 可生成原生 Agent 配置；省略 `--native-tools` 则生成纯文本 Work 配置。

- 每个聊天生成唯一随机 `X-Session-Id`（网关不转发自定义头时可逐轮传相同且唯一的 `prompt_cache_key`；插件也识别 `session_id` / `sessionId`）。续聊只向上游发送新问题、当前指令和工具定义。
- 缺少显式标识、前缀不匹配、游标丢失/过期或跨号时，新用户轮用客户端提供的已完成历史在 `agents_md` 重建上下文。工具结果只能恢复与调用方、账号、模型和会话匹配的现有暂停流；跨号、进程重启或流已过期时返回 409，不自动新建会话。已提交的调用 ID 在去重期内（15 分钟，最多 8192 项）返回 409；同时最多保留 64 个待回传调用，超限返回 503。
- 保留 `session-affinity-rebind-on: "never"` 与 `request-retry: 0`，避免因限额/验证/拒绝触发跨号重绑或重复建聊。
- `native_cursor_reuse` 默认 `false`；开启后显式会话即使传 `store:false` 或开启自动删除也能续接。原生游标闲置 6 小时过期，全局最多 2048 条，重启时按账号恢复最近游标；暂停中的工具流不能跨进程恢复。若上游在确认或输出前明确拒绝旧会话，插件会用请求携带的历史新建会话重放一次。

### 原生状态与受限恢复

私有 `state_dir`（默认 `.doubaowork-state`，`0700`）中的 `native_cursors.json` 和 `pending_cleanup.json` 均以 `0600` 原子写入，仅保存标识、摘要、位置、时间和清理权限，不保存对话正文或凭据。游标变更每 5 秒合并写入，正常关停时再同步一次。请勿共用状态目录；非持久模式不可沿用已有加密会话库的目录。

| CPA 插件配置 | 默认 | 范围 | 用途 |
| --- | ---: | --- | --- |
| `max_prompt_kib` | `224` | 1–2048 | 规范化输入（含工具定义）的 UTF-8 KiB 上限；原生工具模式推荐设为 `1024` |
| `max_concurrency` | `1` | 1–10 | 每账号最大并发聊天数（保持 1 可降低风控概率） |
| `queue_timeout_sec` | `30` | 1–300 | 单账号排队上限秒数；原生工具模式可设为 `90` |
| `cleanup_delay_sec` | `7200` | 60–86400 | 从最后活动起算的闲置清理秒数 |
| `cleanup_max_tracked` | `32` | 1–4096 | 每账号待清理软上限，超出部分中最老且闲置满 600 秒的会话可提前清理 |
| `cleanup_batch_size` | `5` | 1–20 | 每次扫描每账号最多删除的会话数 |
| `cleanup_interval_sec` | `300` | 60–3600 | 首次及后续清理扫描等待秒数 |
| `native_cursor_max_per_account` | `64` | 1–512 | 每账号最近使用的游标上限 |
| `verification_cooldown_sec` | `300` | 60–3600 | 旧配置兼容项；不再触发后台自动验证 |

清理前会重新检查账号、活跃游标与工具流。所有账号串行删除，相邻调用至少间隔 1 秒。只读模式不执行远端删除。

账号进入 `verification_required` 后停止后续请求，**不再定时探测**，也不因 Passport 身份查询成功或额度刷新自动恢复。限制状态按本地账号摘要写入策略日志（只读或写入失败时仅在进程内生效）。推理错误通过 CPA 的 request-scoped 终止语义保留 HTTP 状态及原因，不自动切换凭据。

---

## 进阶配置与运维

### 常用配置项参考

```yaml
plugins:
  enabled: true
  dir: "/path/to/cpa/plugins"
  configs:
    doubaowork:
      enabled: true
      max_concurrency: 1
      queue_timeout_sec: 30
      max_prompt_kib: 224          # 插件默认 224；native_tools 模式推荐 1024
      state_dir: /var/lib/cpa/doubaowork
      persist_conversations: false # 仅在明确启用纯文本 Work 本地加密续接时设为 true
      native_tools: false
      native_cursor_reuse: false   # 仅适用于 native_tools
      auto_delete_conversations: true
      bridge_connector_name: CPA Tool Bridge
      bridge_connector_id: ""
      tool_turn_timeout_sec: 180
      read_only: false
      client_version: "2.38.4"
      public_base_url: ""          # 可选反向代理前缀，默认同源相对路径
      exclude_models: []
```

- **`read_only: true`**：禁止推理、扫码、导入、禁用、刷新凭证、后台写入、签到和设置写入；仍允许查询目录与额度快照。
- **面板与鉴权**：面板 `/v0/resource/plugins/doubaowork/panel` 与登录页 `/v0/resource/plugins/doubaowork/login` 为静态页面，不含账号数据；面板操作使用 `/v0/management/plugins/doubaowork/`，登录使用 `/v8/management/oauth/`（兼容旧版管理路径），均由宿主鉴权。
- **签到与活动**：`auto`（自动签到）默认**关闭**，沿用上海时间计划。签到/活动查询通过纯 HTTP 调用官方接口，存在一定风控风险，请仅在本人明确同意且服务条款允许时启用；结果不明确时先「检查活动」回查，当日不会重复提交。
- **凭证与元数据**：兼容 OMC 格式 `type=doubaowork`；`updated_at` 写入为 UTC RFC3339 字符串并兼容读取旧 Unix 秒。同 UID 重新扫码登录时会保留原有 `disabled` 状态、自定义元数据，以及新记录缺失时的 `user_agent`、`sec_ch_ua` 与未过期的 `s_v_web_id`。批量导入最多 40 条 / 2 MiB，重复 UID 自动跳过且不采纳导入文件中的代理或路由覆盖。
- **目录与额度**：模型目录缓存 5 分钟；短时传输失败最多保留旧目录 24 小时，拒绝授权或空目录不做回落。额度按订阅、活动与企业窗口分项展示，未返回的值不是零。

### 纯文本 Work 客户端（`native_tools: false`）

**跨重启续聊仅通过合成上游验证，未以真实账号验收。** 首轮 `store:true` 表示同意创建可能在侧栏显示的会话。该模式保留原账号、模型和思考档位，不支持工具，也不自动删除会话。

```sh
umask 077
CPA=/absolute/path/to/cli-proxy-api
D="$HOME/cpa-work-private"  # 必须是全新目录
python3 -I scripts/relay_config.py "$D" 2
install -m 600 doubaowork.so "$D/plugins/doubaowork.so"
(cd "$D" && "$CPA" --config "$D/config.yaml" --local-model --no-browser)
```

另开终端检查模型与会话：

```sh
D="$HOME/cpa-work-private"
python3 -I scripts/client.py "$D/client-1.key"
python3 -I scripts/client.py "$D/client-1.key" --create-work-chat doubao-auto
```

- 每个调用方使用独立的 `client-N.key`，不要共享 `admin.key`。跨机需通过受控 TLS 入口，仅放行 `GET /v1/models` 和必要的推理 POST 路径，拒绝 `/v0/*` 与 `/v8/management/*`。
- 请求合同：首轮仅一条 `user`、显式 `store:true`、带随机 `X-Session-Id`；不支持系统指令、工具、图像、结构化输出或不支持的采样参数（返回 400）。错误历史/截短/重复首轮/跨身份续聊返回 409，不重建不分叉。
- `persist_conversations: true` 时在私有 `0700` `state_dir` 下创建 `work-sessions.initialized` 与 `work-sessions/`（AES-256-GCM 密文与密钥，权限 `0600`），仅保存摘要与游标，不保存正文或凭据，闲置 7 天失效；目录损坏或权限异常时拒绝加载，不自动降级。

### 可选：独立的方舟模型 API（非 Work 权益）

如需由客户端全量传递上下文与原生函数调用，可单独通过 CPA `openai-compatibility` 接入火山方舟 API（需自行开通计费，不会自动启用，也不是 Work 失败回退）：

```sh
umask 077
A="$HOME/cpa-ark-private"
python3 -I scripts/relay_config.py "$A" 2 --ark-model "$MODEL_ID"
unset ARK_API_KEY
(cd "$A" && "$CPA" --config "$A/config.yaml" --local-model --no-browser)
```

---

## 从源码构建与发版

环境要求：Linux amd64、Go 1.27.1+（CGO）、GCC、binutils、Python 3.11+（Node 22+ 用于前端测试，打包时也需要）。

```sh
git clone https://github.com/sl251/doubaowork-cpa-plugin.git
cd doubaowork-cpa-plugin
export CGO_ENABLED=1

# 直接编译动态库
mkdir -p build
go build -trimpath -buildmode=c-shared -o build/doubaowork.so ./doubaowork
nm -D build/doubaowork.so | grep cliproxy_plugin_init

# 运行检查与测试（低内存机器可加 -p 1）
go mod verify
go vet ./...
go test -count=1 -race -p 1 ./...
node tests/panel.mjs

# 打包发布归档（要求干净 git 工作树）
python3 -I scripts/package.py
```

`scripts/package.py` 会按白名单生成 `dist/<commit前12位>/doubaowork_<版本>_linux_amd64.zip`、外置 `.zip.sha256` 与 `catalog.json`，包含库文件、资源、`LICENSE`、`NOTICE.md`、第三方许可与 `SHA256SUMS`。版本唯一来源是 `doubaowork/assets/omc.json` 的 `plugin_version`。

### 离线宿主集成测试

测试脚本仅使用临时密钥、合成凭证与本地回环 HTTPS 桩，严禁传入真实凭据或生产配置：

```sh
python3 -I tests/host.py /path/to/cpa /path/to/doubaowork.so
python3 -I tests/fail_closed_host.py /path/to/cpa /path/to/doubaowork.so
python3 -I tests/affinity_host.py /path/to/cpa /path/to/doubaowork.so
python3 -I tests/native_tools.py /path/to/cpa /path/to/doubaowork.so
```

### CI 与发版约定

仓库通过 [`.github/workflows/release.yml`](.github/workflows/release.yml) 在 `ubuntu-22.04`（glibc 2.35 基线）执行构建、测试、打包并校验 `doubaowork.so` 最大 `GLIBC_` 符号版本不超过 `GLIBC_2.35`。推送与 `doubaowork/assets/omc.json` 中 `plugin_version` 匹配的 tag（例如 `v0.3.0`）时，会自动发布 GitHub Release 并附上 `.zip`、`.zip.sha256` 和 `catalog.json`。

---

## 进阶部署、隔离与回退

1. **隔离验证**：先在独立临时目录运行离线宿主测试并核对哈希。真机验证只用 0600 凭证副本，不挂载生产目录；出现重登录、人工验证或异常扣费即停。
2. **切换**：停机备份旧库、原配置与本渠道凭证并校验哈希；移除旧插件（如 `omc-doubaowork-oauth`）后放入新 `doubaowork.so`，确认同一进程仅加载一个实现，启动后复核监听、账号、模型列表与其它插件。
3. **回退**：停机移出新库，恢复已校验的旧库与原配置并确认权限后重启；切勿盲目还原整个 `auths/` 目录或删除签到台账。
