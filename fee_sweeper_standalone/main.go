package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/gagliardetto/solana-go"
	associatedtokenaccount "github.com/gagliardetto/solana-go/programs/associated-token-account"
	"github.com/gagliardetto/solana-go/programs/system"
	"github.com/gagliardetto/solana-go/programs/token"
	"github.com/gagliardetto/solana-go/rpc"
	"golang.org/x/term"
)

// 这个目录是一个“独立小项目”，不依赖 solbot 的 common 包。
// 目标：定时查询 fee_account SOL 余额，超过阈值就转出到钱包 B，把余额压回 target 附近。

type Config struct {
	// RPC
	RpcURLs []string `json:"rpc_urls"`

	// Display name (for notifications)
	Name string `json:"name"`

	// Accounts / keys
	FeeAccount     string   `json:"fee_account"` // 可选：用于校验私钥是否匹配
	FeePrivKey     string   `json:"fee_privkey"` // base58（建议用环境变量覆盖）
	FeePrivKeyFile string   `json:"fee_privkey_file"`
	Destination    string   `json:"destination"`
	AllowedDests   []string `json:"allowed_destinations"`

	// Strategy (SOL)
	TriggerSOL     float64 `json:"trigger_sol"`
	TargetSOL      float64 `json:"target_sol"`
	FeeBufferSOL   float64 `json:"fee_buffer_sol"`
	MinTransferSOL float64 `json:"min_transfer_sol"`
	MaxPerRunSOL   float64 `json:"max_per_run_sol"`

	// Swap to USDC (Jupiter)
	USDCTokenMint   string `json:"usdc_mint"`
	JupiterQuoteURL string `json:"jupiter_quote_url"`
	JupiterSwapURL  string `json:"jupiter_swap_url"`
	JupiterAPIKey   string `json:"jupiter_api_key"`
	SlippageBps     int    `json:"slippage_bps"`

	// Runtime
	Interval       string `json:"interval"` // e.g. "1m"
	LockFile       string `json:"lock_file"`
	ConfirmTimeout string `json:"confirm_timeout"` // e.g. "75s"
	MaxRetries     int    `json:"max_retries"`
	RetryBackoff   string `json:"retry_backoff"` // e.g. "2s"

	// Alert
	AlertWebhookURL string `json:"alert_webhook_url"`
	AlertTimeout    string `json:"alert_timeout"` // e.g. "3s"

	// DingTalk notification (success + optional error)
	DingTalkWebhookURL string `json:"dingtalk_webhook_url"`
	NotifyOnError      bool   `json:"notify_on_error"`

	// Lark notification (text bot webhook)
	LarkWebhookURL string `json:"lark_webhook_url"`
}

type Runtime struct {
	Interval       time.Duration
	ConfirmTimeout time.Duration
	RetryBackoff   time.Duration
	AlertTimeout   time.Duration
}

func main() {
	var (
		cfgPath       = flag.String("config", "./fee_sweeper.cfg", "config file path (json)")
		once          = flag.Bool("once", false, "run once then exit (for cron)")
		promptPrivKey = flag.Bool("prompt-privkey", false, "prompt fee private key from terminal (no echo). Overrides env/config")
	)
	flag.Parse()

	cfg, rt, err := loadConfig(*cfgPath)
	if err != nil {
		fatal("invalid config", err)
	}

	lockFd, err := acquireLock(cfg.LockFile)
	if err != nil {
		fatal("failed to acquire lock (already running?)", err)
	}
	defer func() { _ = lockFd.Close() }()

	feePriv, feePub, err := loadFeeKey(cfg, *promptPrivKey)
	if err != nil {
		fatal("failed to load fee private key", err)
	}

	destPub := solana.MustPublicKeyFromBase58(cfg.Destination)
	if feePub.Equals(destPub) {
		fatal("destination equals fee_account (refuse to run)", errors.New("destination==fee_account"))
	}

	allowed := buildAllowedDestSet(destPub, cfg.AllowedDests)
	if !allowed[destPub.String()] {
		fatal("destination not in whitelist", errors.New("destination not allowed"))
	}

	rpcs := newRPCPool(cfg.RpcURLs)
	// 这个 httpClient 用于 Jupiter + DingTalk（外部网络请求通常 > 3s，不能复用 alert_timeout）
	httpClient := &http.Client{Timeout: 20 * time.Second}

	runOnce := func() {
		ctx, cancel := context.WithTimeout(context.Background(), rt.ConfirmTimeout+15*time.Second)
		defer cancel()

		s := &Sweeper{
			Cfg:        cfg,
			Rt:         rt,
			FeePriv:    feePriv,
			FeePub:     feePub,
			DestPub:    destPub,
			Allowed:    allowed,
			RPCs:       rpcs,
			HTTPClient: httpClient,
		}
		s.RunOnce(ctx)
	}

	if *once {
		runOnce()
		return
	}

	// 常驻模式：立即跑一次 + 每 interval 跑一次
	runOnce()
	ticker := time.NewTicker(rt.Interval)
	defer ticker.Stop()
	for range ticker.C {
		runOnce()
	}
}

type Sweeper struct {
	Cfg Config
	Rt  Runtime

	FeePriv solana.PrivateKey
	FeePub  solana.PublicKey
	DestPub solana.PublicKey

	Allowed map[string]bool
	RPCs    *RPCPool

	HTTPClient *http.Client
}

func (s *Sweeper) RunOnce(ctx context.Context) {
	start := time.Now()

	balance, err := s.getBalanceLamports(ctx)
	if err != nil {
		s.alert("error", "GetBalance failed", map[string]any{"error": err.Error()})
		s.notifyError("GetBalance failed", err, map[string]any{})
		return
	}

	trigger := solToLamports(s.Cfg.TriggerSOL)
	target := solToLamports(s.Cfg.TargetSOL)
	feeBuf := solToLamports(s.Cfg.FeeBufferSOL)
	minTx := solToLamports(s.Cfg.MinTransferSOL)
	maxRun := solToLamports(s.Cfg.MaxPerRunSOL)

	if balance <= trigger {
		// 如果历史上 swap 成功但 USDC 转账失败，会在这里尝试把现有 USDC 余额转走，避免“卡死在 fee 钱包”。
		_ = s.maybeTransferAllUSDC(ctx)
		info("no-op (below trigger)", map[string]any{
			"balance_SOL": lamportsToSOL(balance),
			"trigger_SOL": s.Cfg.TriggerSOL,
			"elapsed_ms":  time.Since(start).Milliseconds(),
		})
		return
	}

	available := int64(balance) - int64(target) - int64(feeBuf)
	if available <= 0 {
		info("no-op (available <= 0 after reserve)", map[string]any{
			"balance_SOL":    lamportsToSOL(balance),
			"target_SOL":     s.Cfg.TargetSOL,
			"fee_buffer_SOL": s.Cfg.FeeBufferSOL,
			"elapsed_ms":     time.Since(start).Milliseconds(),
		})
		return
	}

	solToConvert := uint64(available)
	if solToConvert > maxRun {
		solToConvert = maxRun
	}
	if solToConvert < minTx {
		info("skip (below min transfer)", map[string]any{
			"balance_SOL":    lamportsToSOL(balance),
			"transfer_SOL":   lamportsToSOL(solToConvert),
			"min_transfer":   s.Cfg.MinTransferSOL,
			"elapsed_ms":     time.Since(start).Milliseconds(),
			"fee_account":    s.FeePub.String(),
			"destination":    s.DestPub.String(),
			"confirmTimeout": s.Rt.ConfirmTimeout.String(),
		})
		return
	}

	if !s.Allowed[s.DestPub.String()] {
		s.alert("error", "destination not allowed (whitelist)", map[string]any{"destination": s.DestPub.String()})
		return
	}

	info("sweeping", map[string]any{
		"fee_account":     s.FeePub.String(),
		"destination":     s.DestPub.String(),
		"balance_SOL":     lamportsToSOL(balance),
		"transfer_SOL":    lamportsToSOL(solToConvert),
		"trigger_SOL":     s.Cfg.TriggerSOL,
		"target_SOL":      s.Cfg.TargetSOL,
		"fee_buffer_SOL":  s.Cfg.FeeBufferSOL,
		"max_per_run_SOL": s.Cfg.MaxPerRunSOL,
	})

	swapSig, transferSig, usdcRaw, usdcDecimals, err := s.swapSOLToUSDCAndTransfer(ctx, solToConvert)
	if err != nil {
		fields := map[string]any{
			"error":        err.Error(),
			"swap_sig":     swapSig.String(),
			"transfer_sig": transferSig.String(),
		}
		s.alert("error", "sweep failed", fields)
		return
	}

	info("sweep success", map[string]any{
		"swap_sig":          swapSig.String(),
		"transfer_sig":      transferSig.String(),
		"usdc_received_raw": usdcRaw,
		"usdc_decimals":     usdcDecimals,
		"elapsed_ms":        time.Since(start).Milliseconds(),
	})
}

func (s *Sweeper) getBalanceLamports(ctx context.Context) (uint64, error) {
	c := s.RPCs.Next()
	out, err := c.GetBalance(ctx, s.FeePub, rpc.CommitmentFinalized)
	if err != nil {
		return 0, err
	}
	return out.Value, nil
}

const (
	solMintMainnet = "So11111111111111111111111111111111111111112"
)

type jupiterSwapResponse struct {
	SwapTransaction string `json:"swapTransaction"`
}

var jupiterProgramID = solana.MustPublicKeyFromBase58("JUP6LkbZbjS1jKKwapdHNy74zcZ3tLUZoi5QNyVTaV4")

func validateSingleSigner(tx *solana.Transaction, expected solana.PublicKey) error {
	if !tx.Message.IsSigner(expected) {
		return errors.New("tx does not require expected signer")
	}
	signers := 0
	for _, k := range tx.Message.AccountKeys {
		if tx.Message.IsSigner(k) {
			signers++
			if !k.Equals(expected) {
				return fmt.Errorf("tx requires unexpected signer: %s", k.String())
			}
		}
	}
	if signers != 1 {
		return fmt.Errorf("unexpected signer count=%d", signers)
	}
	return nil
}

func (s *Sweeper) validateJupiterSwapTx(tx *solana.Transaction, expectedDestinationTokenAccount solana.PublicKey) error {
	// 1) 交易必须要求 feePub 作为 signer，且不能要求任何其它 signer（否则会诱导你签名未知账户）。
	if err := validateSingleSigner(tx, s.FeePub); err != nil {
		return fmt.Errorf("swap tx signer validation failed: %w", err)
	}

	// 2) 必须包含我们指定的 destinationTokenAccount（防止 swap 输出被改到别的 token account）。
	foundDest := false
	for _, k := range tx.Message.AccountKeys {
		if k.Equals(expectedDestinationTokenAccount) {
			foundDest = true
			break
		}
	}
	if !foundDest {
		return fmt.Errorf("swap tx missing expected destinationTokenAccount: %s", expectedDestinationTokenAccount.String())
	}

	// 3) 至少包含 Jupiter program 的指令（基本 sanity check）。
	hasJup := false
	for _, ci := range tx.Message.Instructions {
		prog := tx.Message.AccountKeys[ci.ProgramIDIndex]
		if prog.Equals(jupiterProgramID) {
			hasJup = true
			break
		}
	}
	if !hasJup {
		return errors.New("swap tx does not contain jupiter instruction")
	}
	return nil
}

func (s *Sweeper) validateUSDCTransferTx(tx *solana.Transaction, usdcMint, fromATA, toATA solana.PublicKey, amount uint64, decimals uint8) error {
	if err := validateSingleSigner(tx, s.FeePub); err != nil {
		return fmt.Errorf("transfer tx signer validation failed: %w", err)
	}

	// 必须包含 destination ATA
	foundTo := false
	for _, k := range tx.Message.AccountKeys {
		if k.Equals(toATA) {
			foundTo = true
			break
		}
	}
	if !foundTo {
		return fmt.Errorf("transfer tx missing destination ATA: %s", toATA.String())
	}

	// 至少包含一个 SPL Token Program 的 TransferChecked 指令，并且 accounts/mint/authority 匹配
	// TransferChecked accounts（按 SPL Token 规范）通常是:
	// 0 source, 1 mint, 2 destination, 3 authority, (optional multisig signers...)
	for _, ci := range tx.Message.Instructions {
		prog := tx.Message.AccountKeys[ci.ProgramIDIndex]
		if !prog.Equals(token.ProgramID) {
			continue
		}
		if len(ci.Accounts) < 4 {
			continue
		}
		src := tx.Message.AccountKeys[ci.Accounts[0]]
		mint := tx.Message.AccountKeys[ci.Accounts[1]]
		dst := tx.Message.AccountKeys[ci.Accounts[2]]
		auth := tx.Message.AccountKeys[ci.Accounts[3]]
		if !src.Equals(fromATA) || !dst.Equals(toATA) || !mint.Equals(usdcMint) || !auth.Equals(s.FeePub) {
			continue
		}
		// data 里还编码了 amount/decimals，但这里我们只做账户级别校验即可；
		// amount/decimals 是我们本地构建的参数，最关键风险来自“转到谁/谁授权”被改。
		return nil
	}
	return errors.New("transfer tx missing expected token transferChecked instruction")
}

func (s *Sweeper) swapSOLToUSDCAndTransfer(ctx context.Context, solLamports uint64) (swapSig solana.Signature, transferSig solana.Signature, usdcReceivedRaw uint64, usdcDecimals uint8, err error) {
	usdcMint := solana.MustPublicKeyFromBase58(s.Cfg.USDCTokenMint)

	feeUsdcATA, _, _ := solana.FindAssociatedTokenAddress(s.FeePub, usdcMint)
	preUsdc, preDec, _, _ := s.getTokenAccountBalance(ctx, feeUsdcATA)

	// 为了能校验 swap 的输出账户，先确保 fee 的 USDC ATA 存在。
	missingFeeATA, err := s.isAccountMissing(ctx, feeUsdcATA)
	if err != nil {
		return solana.Signature{}, solana.Signature{}, 0, 0, err
	}
	if missingFeeATA {
		tx, sig, err := s.buildAndSignTx(ctx, []solana.Instruction{
			associatedtokenaccount.NewCreateInstruction(s.FeePub, s.FeePub, usdcMint).Build(),
		})
		if err != nil {
			return solana.Signature{}, solana.Signature{}, 0, 0, err
		}
		if err := s.sendAndConfirmTx(ctx, tx, sig); err != nil {
			return sig, solana.Signature{}, 0, 0, err
		}
	}

	var swapErr error
	for attempt := 0; attempt <= s.Cfg.MaxRetries; attempt++ {
		if attempt > 0 {
			s.sleepBackoff(ctx, attempt)
		}
		// Quote
		quoteObj, err := s.jupiterQuote(ctx, solLamports)
		if err != nil {
			swapErr = err
			continue
		}

		// Swap (SOL -> USDC), output goes to fee wallet's USDC ATA by default
		swapTxB64, err := s.jupiterSwapTx(ctx, quoteObj, feeUsdcATA)
		if err != nil {
			swapErr = err
			continue
		}

		swapTx, err := solana.TransactionFromBase64(swapTxB64)
		if err != nil {
			swapErr = fmt.Errorf("decode jupiter swap tx: %w", err)
			continue
		}

		// 签名前校验：避免拿到的交易要求未知 signer 或输出到未知 token account
		if err := s.validateJupiterSwapTx(swapTx, feeUsdcATA); err != nil {
			swapErr = err
			continue
		}

		if _, err := swapTx.Sign(func(pk solana.PublicKey) *solana.PrivateKey {
			if pk.Equals(s.FeePub) {
				return &s.FeePriv
			}
			return nil
		}); err != nil {
			swapErr = fmt.Errorf("sign jupiter swap tx: %w", err)
			continue
		}
		swapSig = swapTx.Signatures[0]

		if err := s.sendAndConfirmTx(ctx, swapTx, swapSig); err != nil {
			swapErr = err
			continue
		}
		swapErr = nil
		break
	}
	if swapErr != nil {
		s.notifySwapFailure(solLamports, swapSig, swapErr)
		return swapSig, solana.Signature{}, 0, 0, swapErr
	}

	postUsdc, postDec, postExists, err := s.getTokenAccountBalance(ctx, feeUsdcATA)
	if err != nil {
		return swapSig, solana.Signature{}, 0, 0, err
	}
	if !postExists {
		return swapSig, solana.Signature{}, 0, 0, errors.New("usdc ATA still missing after swap")
	}
	usdcDecimals = postDec
	if usdcDecimals == 0 {
		usdcDecimals = preDec
	}
	if usdcDecimals == 0 {
		usdcDecimals = 6 // USDC 默认 decimals=6
	}
	if postUsdc < preUsdc {
		return swapSig, solana.Signature{}, 0, usdcDecimals, fmt.Errorf("unexpected usdc balance decreased (pre=%d post=%d)", preUsdc, postUsdc)
	}
	usdcReceivedRaw = postUsdc - preUsdc
	if usdcReceivedRaw == 0 {
		s.notifySwapFailure(solLamports, swapSig, errors.New("swap produced 0 USDC (check slippage/route)"))
		return swapSig, solana.Signature{}, 0, usdcDecimals, errors.New("swap produced 0 USDC (check slippage/route)")
	}
	solPrice := effectiveSOLPriceUSDC(solLamports, usdcReceivedRaw, usdcDecimals)
	s.notifySwapSuccess(solLamports, usdcReceivedRaw, usdcDecimals, solPrice, swapSig)

	var transferErr error
	for attempt := 0; attempt <= s.Cfg.MaxRetries; attempt++ {
		if attempt > 0 {
			s.sleepBackoff(ctx, attempt)
		}
		transferSig, transferErr = s.transferUSDCToDestination(ctx, "transfer usdc (sweep)", usdcMint, usdcReceivedRaw, usdcDecimals)
		if transferErr == nil {
			break
		}
	}
	if transferErr != nil {
		return swapSig, transferSig, usdcReceivedRaw, usdcDecimals, transferErr
	}
	return swapSig, transferSig, usdcReceivedRaw, usdcDecimals, nil
}

func (s *Sweeper) jupiterQuote(ctx context.Context, inAmountLamports uint64) (any, error) {
	u, err := url.Parse(s.Cfg.JupiterQuoteURL)
	if err != nil {
		return nil, err
	}
	q := u.Query()
	q.Set("inputMint", solMintMainnet)
	q.Set("outputMint", s.Cfg.USDCTokenMint)
	q.Set("amount", strconv.FormatUint(inAmountLamports, 10))
	q.Set("slippageBps", strconv.Itoa(s.Cfg.SlippageBps))
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, "GET", u.String(), nil)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(s.Cfg.JupiterAPIKey) != "" {
		req.Header.Set("x-api-key", s.Cfg.JupiterAPIKey)
	}

	resp, err := s.HTTPClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("jupiter quote status=%d body=%s", resp.StatusCode, string(body))
	}

	var obj any
	if err := json.Unmarshal(body, &obj); err != nil {
		return nil, fmt.Errorf("decode jupiter quote: %w", err)
	}
	return obj, nil
}

func (s *Sweeper) jupiterSwapTx(ctx context.Context, quoteObj any, destinationTokenAccount solana.PublicKey) (string, error) {
	reqBody := map[string]any{
		"quoteResponse":    quoteObj,
		"userPublicKey":    s.FeePub.String(),
		"wrapAndUnwrapSol": true,
		// 强制 swap 输出进 fee 的 USDC ATA，便于校验与差值计算
		"destinationTokenAccount": destinationTokenAccount.String(),
	}
	b, _ := json.Marshal(reqBody)

	req, err := http.NewRequestWithContext(ctx, "POST", s.Cfg.JupiterSwapURL, bytes.NewReader(b))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	if strings.TrimSpace(s.Cfg.JupiterAPIKey) != "" {
		req.Header.Set("x-api-key", s.Cfg.JupiterAPIKey)
	}

	resp, err := s.HTTPClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("jupiter swap status=%d body=%s", resp.StatusCode, string(body))
	}

	var out jupiterSwapResponse
	if err := json.Unmarshal(body, &out); err != nil {
		return "", fmt.Errorf("decode jupiter swap response: %w", err)
	}
	if strings.TrimSpace(out.SwapTransaction) == "" {
		return "", errors.New("jupiter swap response missing swapTransaction")
	}
	return out.SwapTransaction, nil
}

func (s *Sweeper) sendAndConfirmTx(ctx context.Context, tx *solana.Transaction, sig solana.Signature) error {
	c := s.RPCs.Next()
	_, err := c.SendTransactionWithOpts(ctx, tx, rpc.TransactionOpts{
		SkipPreflight:       false,
		PreflightCommitment: rpc.CommitmentProcessed,
	})
	if err != nil {
		return err
	}
	if err := s.waitFinalized(ctx, sig); err != nil {
		// 降低“确认超时但其实已上链”的误报概率
		st, stErr := s.getSigStatus(ctx, sig)
		if stErr == nil && st != nil && st.ConfirmationStatus == rpc.ConfirmationStatusFinalized && st.Err == nil {
			return nil
		}
		return err
	}
	return nil
}

func (s *Sweeper) sleepBackoff(ctx context.Context, attempt int) {
	sleep := s.Rt.RetryBackoff * time.Duration(1<<(attempt-1))
	if sleep > 30*time.Second {
		sleep = 30 * time.Second
	}
	select {
	case <-ctx.Done():
	case <-time.After(sleep):
	}
}

func (s *Sweeper) maybeTransferAllUSDC(ctx context.Context) bool {
	usdcMint := solana.MustPublicKeyFromBase58(s.Cfg.USDCTokenMint)
	feeUsdcATA, _, _ := solana.FindAssociatedTokenAddress(s.FeePub, usdcMint)
	amt, dec, exists, err := s.getTokenAccountBalance(ctx, feeUsdcATA)
	if err != nil || !exists || amt == 0 {
		return false
	}
	sig, err := s.transferUSDCToDestination(ctx, "transfer usdc (existing)", usdcMint, amt, dec)
	if err != nil {
		s.alert("error", "transfer existing usdc failed", map[string]any{
			"error":    err.Error(),
			"usdc_raw": amt,
		})
		return false
	}
	info("transferred existing usdc", map[string]any{
		"transfer_sig": sig.String(),
		"usdc_raw":     amt,
		"usdc_dec":     dec,
	})
	return true
}

func (s *Sweeper) transferUSDCToDestination(ctx context.Context, event string, usdcMint solana.PublicKey, amount uint64, decimals uint8) (solana.Signature, error) {
	if amount == 0 {
		err := errors.New("transfer amount is 0")
		s.notifyTransferFailure(event, usdcMint, amount, decimals, solana.Signature{}, err)
		return solana.Signature{}, err
	}
	feeUsdcATA, _, _ := solana.FindAssociatedTokenAddress(s.FeePub, usdcMint)
	destUsdcATA, _, _ := solana.FindAssociatedTokenAddress(s.DestPub, usdcMint)

	needCreateDestATA, err := s.isAccountMissing(ctx, destUsdcATA)
	if err != nil {
		return solana.Signature{}, err
	}

	instrs := make([]solana.Instruction, 0, 2)
	if needCreateDestATA {
		instrs = append(instrs, associatedtokenaccount.NewCreateInstruction(s.FeePub, s.DestPub, usdcMint).Build())
	}
	instrs = append(instrs, token.NewTransferCheckedInstruction(
		amount,
		decimals,
		feeUsdcATA,
		usdcMint,
		destUsdcATA,
		s.FeePub,
		nil,
	).Build())

	tx, sig, err := s.buildAndSignTx(ctx, instrs)
	if err != nil {
		s.notifyTransferFailure(event, usdcMint, amount, decimals, sig, err)
		return solana.Signature{}, err
	}
	if err := s.validateUSDCTransferTx(tx, usdcMint, feeUsdcATA, destUsdcATA, amount, decimals); err != nil {
		s.notifyTransferFailure(event, usdcMint, amount, decimals, sig, err)
		return sig, err
	}
	if err := s.sendAndConfirmTx(ctx, tx, sig); err != nil {
		s.notifyTransferFailure(event, usdcMint, amount, decimals, sig, err)
		return sig, err
	}
	s.notifyTransferSuccess(event, usdcMint, amount, decimals, sig)
	return sig, nil
}

func (s *Sweeper) buildAndSignTx(ctx context.Context, instrs []solana.Instruction) (*solana.Transaction, solana.Signature, error) {
	c := s.RPCs.Next()
	latest, err := c.GetLatestBlockhash(ctx, rpc.CommitmentFinalized)
	if err != nil {
		return nil, solana.Signature{}, err
	}

	tx, err := solana.NewTransaction(
		instrs,
		latest.Value.Blockhash,
		solana.TransactionPayer(s.FeePub),
	)
	if err != nil {
		return nil, solana.Signature{}, err
	}

	if _, err := tx.Sign(func(pk solana.PublicKey) *solana.PrivateKey {
		if pk.Equals(s.FeePub) {
			return &s.FeePriv
		}
		return nil
	}); err != nil {
		return nil, solana.Signature{}, err
	}
	return tx, tx.Signatures[0], nil
}

func (s *Sweeper) isAccountMissing(ctx context.Context, pk solana.PublicKey) (bool, error) {
	c := s.RPCs.Next()
	out, err := c.GetAccountInfo(ctx, pk)
	if err != nil {
		if errors.Is(err, rpc.ErrNotFound) {
			return true, nil
		}
		return false, err
	}
	return out == nil || out.Value == nil, nil
}

func (s *Sweeper) getTokenAccountBalance(ctx context.Context, tokenAccount solana.PublicKey) (amount uint64, decimals uint8, exists bool, err error) {
	c := s.RPCs.Next()
	out, err := c.GetTokenAccountBalance(ctx, tokenAccount, rpc.CommitmentFinalized)
	if err != nil {
		// NotFound is common when ATA doesn't exist yet.
		if errors.Is(err, rpc.ErrNotFound) {
			return 0, 0, false, nil
		}
		return 0, 0, false, err
	}
	if out == nil || out.Value == nil {
		return 0, 0, false, nil
	}
	v := out.Value
	amt, err := strconv.ParseUint(v.Amount, 10, 64)
	if err != nil {
		return 0, 0, true, err
	}
	return amt, v.Decimals, true, nil
}

func (s *Sweeper) notifyTransferSuccess(event string, usdcMint solana.PublicKey, usdcRaw uint64, usdcDecimals uint8, transferSig solana.Signature) {
	if strings.TrimSpace(s.Cfg.DingTalkWebhookURL) == "" && strings.TrimSpace(s.Cfg.LarkWebhookURL) == "" {
		return
	}
	solBal, solBalOK := s.getFeeSOLBalanceForNotify()
	lines := []string{
		notifyTimeUTC8Now(),
		"transfer success.",
		fmt.Sprintf("usdc_out:%s", formatTokenAmount(usdcRaw, usdcDecimals)),
	}
	if n := strings.TrimSpace(s.Cfg.Name); n != "" {
		lines = append(lines, fmt.Sprintf("name:%s", n))
	}
	if solBalOK {
		lines = append(lines, fmt.Sprintf("sol_balance:%s", formatFloat(solBal, 2)))
	}
	lines = append(lines,
		fmt.Sprintf("fee_account:%s", s.FeePub.String()),
		fmt.Sprintf("destination:%s", s.DestPub.String()),
	)
	lines = append(lines,
		fmt.Sprintf("signature:%s", transferSig.String()),
	)
	msg := strings.Join(lines, "\n")
	if err := s.sendNotifyText(context.Background(), msg); err != nil {
		errorLog("notify send failed", map[string]any{"error": err.Error()})
	}
}

func (s *Sweeper) notifyTransferFailure(event string, usdcMint solana.PublicKey, usdcRaw uint64, usdcDecimals uint8, transferSig solana.Signature, err error) {
	if strings.TrimSpace(s.Cfg.DingTalkWebhookURL) == "" && strings.TrimSpace(s.Cfg.LarkWebhookURL) == "" {
		return
	}
	solBal, solBalOK := s.getFeeSOLBalanceForNotify()
	lines := []string{
		notifyTimeUTC8Now(),
		"transfer failed.",
		fmt.Sprintf("usdc_out:%s", formatTokenAmount(usdcRaw, usdcDecimals)),
	}
	if n := strings.TrimSpace(s.Cfg.Name); n != "" {
		lines = append(lines, fmt.Sprintf("name:%s", n))
	}
	if solBalOK {
		lines = append(lines, fmt.Sprintf("sol_balance:%s", formatFloat(solBal, 2)))
	}
	lines = append(lines,
		fmt.Sprintf("fee_account:%s", s.FeePub.String()),
		fmt.Sprintf("destination:%s", s.DestPub.String()),
	)
	lines = append(lines,
		fmt.Sprintf("signature:%s", transferSig.String()),
		fmt.Sprintf("error:%v", err),
	)
	msg := strings.Join(lines, "\n")
	if derr := s.sendNotifyText(context.Background(), msg); derr != nil {
		errorLog("notify send failed", map[string]any{"error": derr.Error()})
	}
}

func (s *Sweeper) notifySwapSuccess(solLamports uint64, usdcRaw uint64, usdcDecimals uint8, solPrice float64, swapSig solana.Signature) {
	if strings.TrimSpace(s.Cfg.DingTalkWebhookURL) == "" && strings.TrimSpace(s.Cfg.LarkWebhookURL) == "" {
		return
	}
	solBal, solBalOK := s.getFeeSOLBalanceForNotify()
	lines := []string{
		notifyTimeUTC8Now(),
		"swap success.",
		fmt.Sprintf("sol_price:%s", formatFloat(solPrice, 2)),
		fmt.Sprintf("sol_in:%s", formatTokenAmount(solLamports, 9)),
		fmt.Sprintf("usdc_out:%s", formatTokenAmount(usdcRaw, usdcDecimals)),
	}
	if n := strings.TrimSpace(s.Cfg.Name); n != "" {
		lines = append(lines, fmt.Sprintf("name:%s", n))
	}
	if solBalOK {
		lines = append(lines, fmt.Sprintf("sol_balance:%s", formatFloat(solBal, 2)))
	}
	lines = append(lines,
		fmt.Sprintf("fee_account:%s", s.FeePub.String()),
		fmt.Sprintf("signature:%s", swapSig.String()),
	)
	msg := strings.Join(lines, "\n")

	if err := s.sendNotifyText(context.Background(), msg); err != nil {
		errorLog("notify send failed", map[string]any{"error": err.Error()})
	}
}

func (s *Sweeper) notifySwapFailure(solLamports uint64, swapSig solana.Signature, err error) {
	if strings.TrimSpace(s.Cfg.DingTalkWebhookURL) == "" && strings.TrimSpace(s.Cfg.LarkWebhookURL) == "" {
		return
	}
	lines := []string{
		notifyTimeUTC8Now(),
		"swap failed.",
		fmt.Sprintf("sol_in:%s", formatTokenAmount(solLamports, 9)),
		fmt.Sprintf("fee_account:%s", s.FeePub.String()),
		fmt.Sprintf("signature:%s", swapSig.String()),
		fmt.Sprintf("error:%v", err),
	}
	if n := strings.TrimSpace(s.Cfg.Name); n != "" {
		// keep "name" with other numeric-ish context, before addresses/signature
		lines = append([]string{lines[0], lines[1], lines[2], fmt.Sprintf("name:%s", n)}, lines[3:]...)
	}
	msg := strings.Join(lines, "\n")
	if derr := s.sendNotifyText(context.Background(), msg); derr != nil {
		errorLog("notify send failed", map[string]any{"error": derr.Error()})
	}
}

func (s *Sweeper) getFeeSOLBalanceForNotify() (solBal float64, ok bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	lamports, err := s.getBalanceLamports(ctx)
	if err != nil {
		return 0, false
	}
	return lamportsToSOL(lamports), true
}

func effectiveSOLPriceUSDC(solLamports uint64, usdcRaw uint64, usdcDecimals uint8) float64 {
	if solLamports == 0 {
		return 0
	}
	sol := float64(solLamports) / 1e9
	usd := float64(usdcRaw) / math.Pow10(int(usdcDecimals))
	return usd / sol
}

func formatFloat(v float64, decimals int) string {
	if decimals < 0 {
		decimals = 0
	}
	return strconv.FormatFloat(v, 'f', decimals, 64)
}

func formatOptional(key string, v float64, ok bool) string {
	if !ok {
		return ""
	}
	return fmt.Sprintf("%s=%s", key, formatFloat(v, 2))
}

func formatOptionalKVColon(key string, v float64, ok bool) string {
	if !ok {
		return ""
	}
	return fmt.Sprintf("%s:%s", key, formatFloat(v, 2))
}

func formatOptionalString(key, v string) string {
	if strings.TrimSpace(v) == "" {
		return ""
	}
	return fmt.Sprintf("%s:%s", key, v)
}

func notifyTimeUTC8Now() string {
	loc := time.FixedZone("UTC+8", 8*3600)
	return time.Now().In(loc).Format("2006-01-02 15:04:05")
}

func (s *Sweeper) notifyError(event string, err error, fields map[string]any) {
	if strings.TrimSpace(s.Cfg.DingTalkWebhookURL) == "" && strings.TrimSpace(s.Cfg.LarkWebhookURL) == "" {
		return
	}
	lines := []string{
		notifyTimeUTC8Now(),
		"error.",
		fmt.Sprintf("event:%s", event),
		fmt.Sprintf("fee_account:%s", s.FeePub.String()),
		fmt.Sprintf("destination:%s", s.DestPub.String()),
		fmt.Sprintf("error:%v", err),
	}
	if n := strings.TrimSpace(s.Cfg.Name); n != "" {
		lines = append(lines[:2], append([]string{fmt.Sprintf("name:%s", n)}, lines[2:]...)...)
	}
	// 附加少量关键字段
	if v, ok := fields["swap_sig"]; ok {
		lines = append(lines, fmt.Sprintf("swap_sig:%v", v))
	}
	if v, ok := fields["transfer_sig"]; ok {
		lines = append(lines, fmt.Sprintf("transfer_sig:%v", v))
	}
	msg := strings.Join(lines, "\n")
	if derr := s.sendNotifyText(context.Background(), msg); derr != nil {
		errorLog("notify send failed", map[string]any{"error": derr.Error()})
	}
}

type dingTalkTextMessage struct {
	MsgType string              `json:"msgtype"`
	Text    dingTalkTextContent `json:"text"`
}

type dingTalkTextContent struct {
	Content string `json:"content"`
}

func (s *Sweeper) sendDingTalkText(ctx context.Context, content string) error {
	// Deprecated: use sendNotifyText; keep for backwards compatibility of call sites if any remain.
	return s.sendNotifyText(ctx, content)
}

func (s *Sweeper) notifyProviderAndURL() (provider string, webhookURL string) {
	if u := strings.TrimSpace(s.Cfg.LarkWebhookURL); u != "" {
		return "lark", u
	}
	if u := strings.TrimSpace(s.Cfg.DingTalkWebhookURL); u != "" {
		return "dingtalk", u
	}
	return "", ""
}

func (s *Sweeper) sendNotifyText(ctx context.Context, content string) error {
	provider, webhookURL := s.notifyProviderAndURL()
	if webhookURL == "" {
		return nil
	}
	switch provider {
	case "lark":
		type larkTextContent struct {
			Text string `json:"text"`
		}
		type larkTextMessage struct {
			MsgType string          `json:"msg_type"`
			Content larkTextContent `json:"content"`
		}
		payload := larkTextMessage{
			MsgType: "text",
			Content: larkTextContent{Text: content},
		}
		b, _ := json.Marshal(payload)
		req, err := http.NewRequestWithContext(ctx, "POST", webhookURL, bytes.NewReader(b))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := s.HTTPClient.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("lark status=%d body=%s", resp.StatusCode, string(body))
		}
		// Lark often returns HTTP 200 with code/statuscode fields.
		type larkResp struct {
			StatusCode    int    `json:"StatusCode"`
			StatusMessage string `json:"StatusMessage"`
			Code          int    `json:"code"`
			Msg           string `json:"msg"`
		}
		var lr larkResp
		if err := json.Unmarshal(body, &lr); err == nil {
			if lr.StatusCode != 0 {
				return fmt.Errorf("lark StatusCode=%d StatusMessage=%s", lr.StatusCode, lr.StatusMessage)
			}
			if lr.Code != 0 {
				return fmt.Errorf("lark code=%d msg=%s", lr.Code, lr.Msg)
			}
		}
		return nil
	default: // dingtalk
		payload := dingTalkTextMessage{
			MsgType: "text",
			Text:    dingTalkTextContent{Content: content},
		}
		b, _ := json.Marshal(payload)
		req, err := http.NewRequestWithContext(ctx, "POST", webhookURL, bytes.NewReader(b))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := s.HTTPClient.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("dingtalk status=%d body=%s", resp.StatusCode, string(body))
		}

		// 钉钉机器人经常返回 HTTP 200，但 body 里有 errcode/errmsg（例如关键词不匹配也会这样）。
		type dtResp struct {
			ErrCode int    `json:"errcode"`
			ErrMsg  string `json:"errmsg"`
		}
		var dr dtResp
		if err := json.Unmarshal(body, &dr); err == nil {
			if dr.ErrCode != 0 {
				return fmt.Errorf("dingtalk errcode=%d errmsg=%s", dr.ErrCode, dr.ErrMsg)
			}
		}
		return nil
	}
}

func (s *Sweeper) sendAndConfirmWithRetry(ctx context.Context, amount uint64) (solana.Signature, error) {
	backoff := s.Rt.RetryBackoff
	var lastErr error

	for attempt := 0; attempt <= s.Cfg.MaxRetries; attempt++ {
		if attempt > 0 {
			sleep := backoff * time.Duration(1<<(attempt-1))
			if sleep > 30*time.Second {
				sleep = 30 * time.Second
			}
			select {
			case <-ctx.Done():
				return solana.Signature{}, ctx.Err()
			case <-time.After(sleep):
			}
		}

		sig, err := s.sendOnce(ctx, amount)
		if err != nil {
			lastErr = err
			continue
		}

		if err := s.waitFinalized(ctx, sig); err != nil {
			lastErr = err
			// 避免重复发导致多笔转账：确认失败/超时时先查状态
			if st, stErr := s.getSigStatus(ctx, sig); stErr == nil && st != nil && st.ConfirmationStatus == rpc.ConfirmationStatusFinalized {
				return sig, nil
			}
			continue
		}

		return sig, nil
	}

	if lastErr == nil {
		lastErr = errors.New("unknown error")
	}
	return solana.Signature{}, fmt.Errorf("exhausted retries: %w", lastErr)
}

func (s *Sweeper) sendOnce(ctx context.Context, amount uint64) (solana.Signature, error) {
	c := s.RPCs.Next()
	latest, err := c.GetLatestBlockhash(ctx, rpc.CommitmentFinalized)
	if err != nil {
		return solana.Signature{}, err
	}

	ix := system.NewTransferInstruction(amount, s.FeePub, s.DestPub).Build()
	tx, err := solana.NewTransaction(
		[]solana.Instruction{ix},
		latest.Value.Blockhash,
		solana.TransactionPayer(s.FeePub),
	)
	if err != nil {
		return solana.Signature{}, err
	}

	_, err = tx.Sign(func(pk solana.PublicKey) *solana.PrivateKey {
		if pk.Equals(s.FeePub) {
			return &s.FeePriv
		}
		return nil
	})
	if err != nil {
		return solana.Signature{}, err
	}

	sig := tx.Signatures[0]
	_, err = c.SendTransactionWithOpts(ctx, tx, rpc.TransactionOpts{
		SkipPreflight:       false,
		PreflightCommitment: rpc.CommitmentProcessed,
	})
	if err != nil {
		return solana.Signature{}, err
	}
	return sig, nil
}

func (s *Sweeper) waitFinalized(ctx context.Context, sig solana.Signature) error {
	deadline := time.Now().Add(s.Rt.ConfirmTimeout)
	poll := 800 * time.Millisecond

	for {
		if time.Now().After(deadline) {
			return fmt.Errorf("confirm timeout: %s", sig.String())
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(poll):
		}

		st, err := s.getSigStatus(ctx, sig)
		if err != nil {
			continue
		}
		if st == nil {
			continue
		}
		if st.Err != nil {
			return fmt.Errorf("tx failed: %s err=%v", sig.String(), st.Err)
		}
		if st.ConfirmationStatus == rpc.ConfirmationStatusFinalized {
			return nil
		}
	}
}

func (s *Sweeper) getSigStatus(ctx context.Context, sig solana.Signature) (*rpc.SignatureStatusesResult, error) {
	c := s.RPCs.Next()
	out, err := c.GetSignatureStatuses(ctx, true, sig)
	if err != nil {
		return nil, err
	}
	if len(out.Value) == 0 || out.Value[0] == nil {
		return nil, nil
	}
	return out.Value[0], nil
}

func (s *Sweeper) alert(level, message string, extra map[string]any) {
	// 日志行本身会输出 ts/level，这里不要重复塞进字段里；但 webhook payload 仍保留 ts/level。
	logFields := map[string]any{
		"message":     message,
		"fee_account": s.FeePub.String(),
		"destination": s.DestPub.String(),
		"trace_id":    shortTraceID(message),
	}
	for k, v := range extra {
		logFields[k] = v
	}
	if level == "error" {
		errorLog("alert", logFields)
	} else {
		info("alert", logFields)
	}

	if strings.TrimSpace(s.Cfg.AlertWebhookURL) == "" {
		return
	}
	payload := map[string]any{
		"ts":    time.Now().UTC().Format(time.RFC3339Nano),
		"level": level,
	}
	for k, v := range logFields {
		payload[k] = v
	}
	body, _ := json.Marshal(payload)
	req, err := http.NewRequest("POST", s.Cfg.AlertWebhookURL, bytes.NewReader(body))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	alertClient := &http.Client{Timeout: s.Rt.AlertTimeout}
	resp, err := alertClient.Do(req)
	if err != nil {
		return
	}
	// alert webhook 用独立 timeout，避免被 Jupiter/DingTalk 的大超时拖累
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
}

// ---------------- helpers ----------------

type RPCPool struct {
	clients []*rpc.Client
	idx     int
}

func newRPCPool(urls []string) *RPCPool {
	cs := make([]*rpc.Client, 0, len(urls))
	for _, u := range urls {
		cs = append(cs, rpc.New(u))
	}
	return &RPCPool{clients: cs}
}

func (p *RPCPool) Next() *rpc.Client {
	if len(p.clients) == 1 {
		return p.clients[0]
	}
	p.idx = (p.idx + 1) % len(p.clients)
	return p.clients[p.idx]
}

func loadConfig(path string) (Config, Runtime, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return Config{}, Runtime{}, err
	}
	var cfg Config
	if err := json.Unmarshal(b, &cfg); err != nil {
		return Config{}, Runtime{}, err
	}

	applyDefaults(&cfg)
	if err := validateConfig(cfg); err != nil {
		return Config{}, Runtime{}, err
	}

	rt, err := parseRuntime(cfg)
	if err != nil {
		return Config{}, Runtime{}, err
	}
	return cfg, rt, nil
}

func applyDefaults(cfg *Config) {
	if cfg.TriggerSOL == 0 {
		cfg.TriggerSOL = 60
	}
	if cfg.TargetSOL == 0 {
		cfg.TargetSOL = 10
	}
	if cfg.FeeBufferSOL == 0 {
		cfg.FeeBufferSOL = 0.2
	}
	if cfg.MinTransferSOL == 0 {
		cfg.MinTransferSOL = 0.5
	}
	if cfg.MaxPerRunSOL == 0 {
		cfg.MaxPerRunSOL = 200
	}

	// Jupiter / USDC defaults (mainnet)
	if strings.TrimSpace(cfg.USDCTokenMint) == "" {
		cfg.USDCTokenMint = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
	}
	if strings.TrimSpace(cfg.JupiterQuoteURL) == "" {
		cfg.JupiterQuoteURL = "https://api.jup.ag/swap/v1/quote"
	}
	if strings.TrimSpace(cfg.JupiterSwapURL) == "" {
		cfg.JupiterSwapURL = "https://api.jup.ag/swap/v1/swap"
	}
	if cfg.SlippageBps == 0 {
		cfg.SlippageBps = 50
	}

	if cfg.Interval == "" {
		cfg.Interval = "1m"
	}
	if cfg.LockFile == "" {
		cfg.LockFile = "/tmp/fee_sweeper.lock"
	}
	if cfg.ConfirmTimeout == "" {
		cfg.ConfirmTimeout = "75s"
	}
	if cfg.MaxRetries == 0 {
		cfg.MaxRetries = 3
	}
	if cfg.RetryBackoff == "" {
		cfg.RetryBackoff = "2s"
	}
	if cfg.AlertTimeout == "" {
		cfg.AlertTimeout = "3s"
	}

	// env 覆盖敏感信息
	if v := strings.TrimSpace(os.Getenv("FEE_SWEEPER_PRIVKEY")); v != "" {
		cfg.FeePrivKey = v
	}
	if v := strings.TrimSpace(os.Getenv("FEE_SWEEPER_PRIVKEY_FILE")); v != "" {
		cfg.FeePrivKeyFile = v
	}
	if v := strings.TrimSpace(os.Getenv("FEE_SWEEPER_JUPITER_API_KEY")); v != "" {
		cfg.JupiterAPIKey = v
	}
}

func validateConfig(cfg Config) error {
	if len(cfg.RpcURLs) == 0 {
		return errors.New("rpc_urls is required")
	}
	if strings.TrimSpace(cfg.Destination) == "" {
		return errors.New("destination is required")
	}
	if cfg.TriggerSOL <= cfg.TargetSOL {
		return errors.New("trigger_sol must be > target_sol")
	}
	if cfg.MaxPerRunSOL <= 0 {
		return errors.New("max_per_run_sol must be > 0")
	}
	if cfg.FeeBufferSOL < 0 || cfg.MinTransferSOL < 0 {
		return errors.New("fee_buffer_sol/min_transfer_sol must be >= 0")
	}

	// Jupiter/USDC validation
	if _, err := solana.PublicKeyFromBase58(cfg.USDCTokenMint); err != nil {
		return fmt.Errorf("invalid usdc_mint: %w", err)
	}
	if _, err := url.ParseRequestURI(cfg.JupiterQuoteURL); err != nil {
		return fmt.Errorf("invalid jupiter_quote_url: %w", err)
	}
	if _, err := url.ParseRequestURI(cfg.JupiterSwapURL); err != nil {
		return fmt.Errorf("invalid jupiter_swap_url: %w", err)
	}
	if strings.TrimSpace(cfg.JupiterAPIKey) != "" && strings.ContainsAny(cfg.JupiterAPIKey, " \t\r\n") {
		return errors.New("invalid jupiter_api_key (contains whitespace)")
	}
	if cfg.SlippageBps < 1 || cfg.SlippageBps > 5000 {
		return errors.New("slippage_bps must be in [1, 5000]")
	}
	if cfg.DingTalkWebhookURL != "" {
		if _, err := url.ParseRequestURI(cfg.DingTalkWebhookURL); err != nil {
			return fmt.Errorf("invalid dingtalk_webhook_url: %w", err)
		}
	}
	if cfg.LarkWebhookURL != "" {
		if _, err := url.ParseRequestURI(cfg.LarkWebhookURL); err != nil {
			return fmt.Errorf("invalid lark_webhook_url: %w", err)
		}
	}

	if cfg.FeeAccount != "" {
		if _, err := solana.PublicKeyFromBase58(cfg.FeeAccount); err != nil {
			return fmt.Errorf("invalid fee_account: %w", err)
		}
	}
	if _, err := solana.PublicKeyFromBase58(cfg.Destination); err != nil {
		return fmt.Errorf("invalid destination: %w", err)
	}
	for _, d := range cfg.AllowedDests {
		if _, err := solana.PublicKeyFromBase58(d); err != nil {
			return fmt.Errorf("invalid allowed destination %q: %w", d, err)
		}
	}
	return nil
}

func parseRuntime(cfg Config) (Runtime, error) {
	interval, err := time.ParseDuration(cfg.Interval)
	if err != nil {
		return Runtime{}, fmt.Errorf("invalid interval: %w", err)
	}
	confirm, err := time.ParseDuration(cfg.ConfirmTimeout)
	if err != nil {
		return Runtime{}, fmt.Errorf("invalid confirm_timeout: %w", err)
	}
	backoff, err := time.ParseDuration(cfg.RetryBackoff)
	if err != nil {
		return Runtime{}, fmt.Errorf("invalid retry_backoff: %w", err)
	}
	alertTO, err := time.ParseDuration(cfg.AlertTimeout)
	if err != nil {
		return Runtime{}, fmt.Errorf("invalid alert_timeout: %w", err)
	}
	return Runtime{
		Interval:       interval,
		ConfirmTimeout: confirm,
		RetryBackoff:   backoff,
		AlertTimeout:   alertTO,
	}, nil
}

func acquireLock(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, err
	}
	_ = f.Truncate(0)
	_, _ = f.Seek(0, 0)
	_, _ = f.WriteString(fmt.Sprintf("pid=%d started=%s\n", os.Getpid(), time.Now().Format(time.RFC3339Nano)))
	return f, nil
}

func loadFeeKey(cfg Config, prompt bool) (solana.PrivateKey, solana.PublicKey, error) {
	var pk solana.PrivateKey
	var err error

	if prompt {
		entered, perr := promptPrivateKey()
		if perr != nil {
			return solana.PrivateKey{}, solana.PublicKey{}, perr
		}
		pk, err = solana.PrivateKeyFromBase58(strings.TrimSpace(entered))
		if err != nil {
			return solana.PrivateKey{}, solana.PublicKey{}, err
		}
		pub := pk.PublicKey()
		// 公钥校验：交互输入私钥时强制要求配置里提供 fee_account，避免拿错私钥
		if strings.TrimSpace(cfg.FeeAccount) == "" {
			return solana.PrivateKey{}, solana.PublicKey{}, errors.New("fee_account is required when prompting private key (for safety check)")
		}
		want := solana.MustPublicKeyFromBase58(cfg.FeeAccount)
		if !want.Equals(pub) {
			return solana.PrivateKey{}, solana.PublicKey{}, fmt.Errorf("fee_account does not match private key (fee_account=%s priv_pub=%s)", want, pub)
		}
		return pk, pub, nil
	}

	if cfg.FeePrivKeyFile != "" {
		pk, err = loadKeypairFile(cfg.FeePrivKeyFile)
	} else {
		if strings.TrimSpace(cfg.FeePrivKey) == "" {
			// 用户没提供 env/config/file，就退回到交互输入（更符合“启动时输入”的心智）
			entered, perr := promptPrivateKey()
			if perr != nil {
				return solana.PrivateKey{}, solana.PublicKey{}, perr
			}
			cfg.FeePrivKey = entered
			// 公钥校验：从 stdin/终端输入私钥时强制要求 fee_account，避免拿错私钥
			if strings.TrimSpace(cfg.FeeAccount) == "" {
				return solana.PrivateKey{}, solana.PublicKey{}, errors.New("fee_account is required when reading private key from stdin (for safety check)")
			}
		}
		pk, err = solana.PrivateKeyFromBase58(strings.TrimSpace(cfg.FeePrivKey))
	}
	if err != nil {
		return solana.PrivateKey{}, solana.PublicKey{}, err
	}
	pub := pk.PublicKey()
	// 如果配置提供了 fee_account，就做一致性校验（强烈建议始终填写）
	if strings.TrimSpace(cfg.FeeAccount) != "" {
		want := solana.MustPublicKeyFromBase58(cfg.FeeAccount)
		if !want.Equals(pub) {
			return solana.PrivateKey{}, solana.PublicKey{}, fmt.Errorf("fee_account does not match private key (fee_account=%s priv_pub=%s)", want, pub)
		}
	}
	return pk, pub, nil
}

func promptPrivateKey() (string, error) {
	// 尽量不回显；若不是终端环境，则退化为普通读取（会回显）
	fmt.Fprint(os.Stderr, "Enter fee account private key (base58): ")
	if term.IsTerminal(int(os.Stdin.Fd())) {
		b, err := term.ReadPassword(int(os.Stdin.Fd()))
		fmt.Fprintln(os.Stderr)
		if err != nil {
			return "", err
		}
		v := strings.TrimSpace(string(b))
		if v == "" {
			return "", errors.New("empty private key")
		}
		return v, nil
	}
	// fallback：stdin 非 tty（例如被管道/重定向）
	var line string
	_, err := fmt.Fscanln(os.Stdin, &line)
	// 非交互输入时也输出换行，避免 prompt 与后续 JSON 日志粘在同一行（nohup 合并 stdout/stderr 时尤为常见）
	fmt.Fprintln(os.Stderr)
	if err != nil {
		return "", err
	}
	line = strings.TrimSpace(line)
	if line == "" {
		return "", errors.New("empty private key")
	}
	return line, nil
}

func loadKeypairFile(path string) (solana.PrivateKey, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return solana.PrivateKey{}, err
	}
	var ints []int
	if err := json.Unmarshal(b, &ints); err != nil {
		return solana.PrivateKey{}, fmt.Errorf("invalid keypair json: %w", err)
	}
	if len(ints) != 64 {
		return solana.PrivateKey{}, fmt.Errorf("unexpected keypair length=%d (want 64)", len(ints))
	}
	raw := make([]byte, 64)
	for i := range ints {
		if ints[i] < 0 || ints[i] > 255 {
			return solana.PrivateKey{}, fmt.Errorf("invalid byte at %d: %d", i, ints[i])
		}
		raw[i] = byte(ints[i])
	}
	return solana.PrivateKey(raw), nil
}

func buildAllowedDestSet(destination solana.PublicKey, allowed []string) map[string]bool {
	m := map[string]bool{destination.String(): true}
	for _, a := range allowed {
		m[solana.MustPublicKeyFromBase58(a).String()] = true
	}
	return m
}

func solToLamports(sol float64) uint64 {
	if sol <= 0 {
		return 0
	}
	x := math.Floor(sol*float64(solana.LAMPORTS_PER_SOL) + 1e-9)
	if x < 0 {
		return 0
	}
	if x > float64(^uint64(0)) {
		return ^uint64(0)
	}
	return uint64(x)
}

func lamportsToSOL(lamports uint64) float64 {
	return float64(lamports) / float64(solana.LAMPORTS_PER_SOL)
}

func formatTokenAmount(raw uint64, decimals uint8) string {
	if decimals == 0 {
		return strconv.FormatUint(raw, 10)
	}
	pow := uint64(1)
	for i := uint8(0); i < decimals; i++ {
		pow *= 10
	}
	intPart := raw / pow
	fracPart := raw % pow
	if fracPart == 0 {
		return strconv.FormatUint(intPart, 10)
	}
	frac := strconv.FormatUint(fracPart, 10)
	// left pad
	for uint8(len(frac)) < decimals {
		frac = "0" + frac
	}
	// trim right zeros for readability
	frac = strings.TrimRight(frac, "0")
	return strconv.FormatUint(intPart, 10) + "." + frac
}

func shortTraceID(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:6])
}

func info(msg string, fields map[string]any) {
	logLine("info", msg, fields)
}

func errorLog(msg string, fields map[string]any) {
	logLine("error", msg, fields)
}

func logLine(level, event string, fields map[string]any) {
	// 输出顺序固定：时间 → 事件 → 细节（key=value...）
	ts := time.Now().UTC().Format(time.RFC3339Nano)
	var b strings.Builder
	b.WriteString(ts)
	b.WriteString(" [")
	b.WriteString(level)
	b.WriteString("] ")
	b.WriteString(event)

	// 优先输出的 key（更符合“先看关键信息”的阅读习惯）
	priority := []string{
		"message",
		"fee_account",
		"destination",
		"signature",
		"balance_SOL",
		"transfer_SOL",
		"trigger_SOL",
		"target_SOL",
		"fee_buffer_SOL",
		"max_per_run_SOL",
		"min_transfer",
		"elapsed_ms",
		"error",
		"trace_id",
	}

	seen := make(map[string]struct{}, len(fields))
	for _, k := range priority {
		if v, ok := fields[k]; ok {
			b.WriteByte(' ')
			b.WriteString(k)
			b.WriteByte('=')
			b.WriteString(formatValue(v))
			seen[k] = struct{}{}
		}
	}

	// 其它字段按字母序输出，保持稳定
	rest := make([]string, 0, len(fields))
	for k := range fields {
		if _, ok := seen[k]; ok {
			continue
		}
		rest = append(rest, k)
	}
	sort.Strings(rest)
	for _, k := range rest {
		b.WriteByte(' ')
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(formatValue(fields[k]))
	}

	fmt.Println(b.String())
}

func formatValue(v any) string {
	switch x := v.(type) {
	case string:
		// 避免空格/引号导致难读：带空格或特殊字符就加引号并转义
		if x == "" {
			return `""`
		}
		needQuote := strings.ContainsAny(x, " \t\r\n\"")
		if !needQuote {
			return x
		}
		b, _ := json.Marshal(x)
		return string(b)
	default:
		return fmt.Sprintf("%v", v)
	}
}

func fatal(msg string, err error) {
	errorLog(msg, map[string]any{"error": err.Error()})
	os.Exit(1)
}
