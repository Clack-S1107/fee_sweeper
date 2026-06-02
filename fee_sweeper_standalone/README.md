## 你问的 3 个概念（用人话解释）

### 1) 什么是“进程锁”？
可以理解为“门口挂一把唯一的钥匙”。

- 你启动脚本时，它会去抢占一个锁文件（比如 `/tmp/fee_sweeper.lock`）。
- **抢到了**：说明当前没有别的同类脚本在跑，它就继续执行。
- **抢不到**：说明已经有一个实例在跑（或上次异常残留锁），它就直接退出，避免两个人同时动同一笔钱。

### 2) 什么是“防重入”？
“重入”就是同一个任务在**上一次还没结束**时，又被触发跑了一次（例如 cron 每分钟触发，但某次链上确认慢，跑了 2 分钟）。

防重入就是：不允许并行执行两次同一个扫账逻辑，否则可能出现：
- 两个实例都判断“余额>阈值”，各转一笔，导致转多了；
- 或者互相影响确认/重试逻辑，造成重复转账。

进程锁就是最常见的防重入手段之一。

### 3) 支持 `--once` 方便 cron 是什么意思？
cron 是 Linux 上最常见的“定时器”，例如每分钟执行一次某个命令。

- `--once`：脚本只执行一轮（查余额→必要时转账→确认→退出），**适合被 cron 每分钟拉起**。
- 不加 `--once`：脚本常驻运行，内部自己 `sleep/ticker` 每分钟跑一次，**适合 systemd 运行**。

两种方式选一种就行。

---

## 私钥输入方式（你提的“启动时命令行输入”）

推荐优先用参数 `-prompt-privkey`，它会在启动时提示输入私钥，并且**不回显**（适合你在终端里手动启动服务时使用）：

```bash
go run . -config ./fee_sweeper.cfg -prompt-privkey
```

也支持 `--once` 组合（cron 模式一般不适合交互输入）：

```bash
go run . -config ./fee_sweeper.cfg -once -prompt-privkey
```

如果你没有提供 `FEE_SWEEPER_PRIVKEY/_FILE`，也没有在配置里写 `fee_privkey/fee_privkey_file`，程序也会自动提示输入一次私钥。

> 为了安全：当私钥来自交互输入/STDIN（例如 `echo "prkey" | ...`）时，程序会**强制要求**配置里填写 `fee_account`，并校验“私钥推导公钥 == fee_account”，不一致就退出。

> 注意：如果你要用 systemd/容器后台常驻，通常**没有交互终端**，这时应该用环境变量或只读挂载 keypair 文件，而不是 prompt。

---

## 这个目录是什么
`fee_sweeper_standalone/` 是一个**完全独立的小项目**，不依赖 solbot 代码。

你只需要看这一个目录，就能理解“扫账”的全部逻辑组成。

### 文件组成
- `main.go`：全部逻辑（锁/查余额/计算转账额/发交易/确认/重试/告警）
- `go.mod`：依赖声明（只依赖 `github.com/gagliardetto/solana-go`）
- `fee_sweeper.cfg.example`：示例配置

---

## 新功能：触发后先换成 USDC 再转账 + 钉钉通知

当满足触发条件时，不再直接转 SOL，而是：
- 用 Jupiter 把本轮要处理的 SOL 按市场价 swap 成 USDC（ExactIn）
- 再把 USDC 转到目标钱包（目标钱包的 USDC ATA）
- 两步都成功后，向 `dingtalk_webhook_url` 发送一条文本消息（只支持 access_token 的 webhook，不做 secret 加签）

相关配置字段：
- `usdc_mint` / `jupiter_quote_url` / `jupiter_swap_url` / `slippage_bps`
- `dingtalk_webhook_url` / `notify_on_error`

---

## 在独立机器上能不能运行？
可以，但分两种情况：

### 情况 A：机器能访问互联网（最常见）
能成功运行。步骤：

1) 安装 Go（版本 >= go.mod 里声明的版本即可）
2) 拷贝整个 `fee_sweeper_standalone/` 目录到那台机器
3) 写一份 `fee_sweeper.cfg`（可从 example 复制改地址）
4) 提供私钥（推荐环境变量，不写进 cfg）：
   - `FEE_SWEEPER_PRIVKEY`（base58），或
   - `FEE_SWEEPER_PRIVKEY_FILE`（solana-keygen keypair JSON 文件）
5) 编译运行：

```bash
cd fee_sweeper_standalone
cp fee_sweeper.cfg.example fee_sweeper.cfg

# 一次性（cron 模式）
FEE_SWEEPER_PRIVKEY="..." go run . -config ./fee_sweeper.cfg -once

# 或者常驻（自己每 1m 跑一次）
FEE_SWEEPER_PRIVKEY="..." go run . -config ./fee_sweeper.cfg
```

### 情况 B：机器不能访问互联网（离线环境）
离线就无法自动下载依赖，需要你在一台有网机器上做 vendor：

```bash
cd fee_sweeper_standalone
go mod vendor
```

然后把 `vendor/` 一起拷到离线机器上再编译。

