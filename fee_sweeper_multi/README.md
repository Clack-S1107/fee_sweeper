## fee_sweeper_multi

一个进程管理多个热钱包：定时检查每个 `fee_account` 的 SOL 余额；当满足触发条件时，把本次应转出的 SOL 通过 Jupiter 按市价 swap 成 USDC，然后把 USDC 转到安全钱包。

### 为什么不建议起 12~13 个进程？

- **统一限流**：Jupiter/RPC/通知都有 QPS 限制，一个进程更好做并发控制。
- **运维简单**：一个二进制、一个配置文件、一个日志文件。
- **补偿更可靠**：同一进程里更容易做“swap 成功但 transfer 失败”的补偿转账。

---

## 配置文件

示例见 `fee_sweeper_multi.cfg.example`。

### 全局字段（对所有账号生效）

- **rpc_urls**：Solana RPC 列表（建议 2~3 个，程序会轮询使用）。
- **usdc_mint**：USDC mint（主网默认 `EPjF...`）。
- **jupiter_quote_url / jupiter_swap_url**：Jupiter API（推荐 `https://api.jup.ag/swap/v1/...`）。
- **jupiter_api_key**：Jupiter `x-api-key`；也可用环境变量 `FEE_SWEEPER_JUPITER_API_KEY` 覆盖（推荐）。
- **slippage_bps**：滑点（基点），例如 50 = 0.5%。

- **interval**：常驻模式每轮间隔，例如 `1m`/`10m`/`1h`。
- **workers**：并发处理账号的 worker 数，12~13 个账号一般 2~4 就够。
- **lock_file**：进程锁文件，防止同机重复运行。
- **confirm_timeout**：等待交易 finalized 的超时。
- **max_retries / retry_backoff**：swap/transfer 的重试次数与退避。

- **alert_webhook_url / alert_timeout**：可选的“通用告警 webhook”（HTTP POST JSON）；只用 Lark/DingTalk 的话可留空。
- **dingtalk_webhook_url / lark_webhook_url**：通知通道二选一，优先使用 `lark_webhook_url`。

### accounts[]：每个热钱包一份配置

每个元素至少需要：

- **name**：账号名称（日志展示用，建议唯一）。
- **fee_account**：热钱包公钥（base58）。
- **fee_privkey_file**：热钱包私钥文件路径（base58 文本），建议权限 `600`。
- **destination**：安全钱包公钥（base58）。
- **allowed_destinations**：白名单（至少包含 destination）。
- **trigger_sol / target_sol / fee_buffer_sol / min_transfer_sol / max_per_run_sol**：余额控制策略参数（单位 SOL）。

---

## 私钥管理（强烈建议）

### 方案 A：私钥文件（推荐）

每个账号一个文件，文件内容是一行 base58 私钥（与你之前使用 `solana.PrivateKeyFromBase58` 一致）。

在 Ubuntu 上建议：

```bash
sudo mkdir -p /home/ubuntu/keys
sudo chown ubuntu:ubuntu /home/ubuntu/keys
chmod 700 /home/ubuntu/keys

# 写入私钥（注意不要把私钥留在 shell history）
umask 077
printf '%s\n' 'YOUR_BASE58_PRIVATE_KEY' > /home/ubuntu/keys/fee-01.priv.base58
chmod 600 /home/ubuntu/keys/fee-01.priv.base58
```

优点：systemd/nohup 下更稳；不会因为 stdin/echo 暴露私钥。

### 方案 B：环境变量（不推荐长期，容易泄露）

- `FEE_SWEEPER_JUPITER_API_KEY`：Jupiter API key（推荐用环境变量）
- 私钥不建议放环境变量；如果一定要放，建议只在 systemd 的受限 environment 文件里配置，并限制权限。

---

## 运行方式

### 常驻模式

```bash
./fee_sweeper_multi -config ./fee_sweeper_multi.cfg
```

### 单次模式（适合 cron）

```bash
./fee_sweeper_multi -config ./fee_sweeper_multi.cfg -once
```

---

## 编译（Mac 交叉编译到 Ubuntu x86_64）

```bash
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -o fee_sweeper_multi .
```

