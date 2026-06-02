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
	"sync"
	"syscall"
	"time"

	"github.com/gagliardetto/solana-go"
	associatedtokenaccount "github.com/gagliardetto/solana-go/programs/associated-token-account"
	"github.com/gagliardetto/solana-go/programs/token"
	"github.com/gagliardetto/solana-go/rpc"
)

const solMintMainnet = "So11111111111111111111111111111111111111112"

type Config struct {
	// RPC
	RpcURLs []string `json:"rpc_urls"`

	// Jupiter / USDC (global)
	USDCTokenMint   string `json:"usdc_mint"`
	JupiterQuoteURL string `json:"jupiter_quote_url"`
	JupiterSwapURL  string `json:"jupiter_swap_url"`
	JupiterAPIKey   string `json:"jupiter_api_key"`
	SlippageBps     int    `json:"slippage_bps"`

	// Runtime (global)
	Interval       string `json:"interval"`
	LockFile       string `json:"lock_file"`
	ConfirmTimeout string `json:"confirm_timeout"`
	MaxRetries     int    `json:"max_retries"`
	RetryBackoff   string `json:"retry_backoff"`
	Workers        int    `json:"workers"`

	// Alert (optional)
	AlertWebhookURL string `json:"alert_webhook_url"`
	AlertTimeout    string `json:"alert_timeout"`

	// Notify (one of them)
	DingTalkWebhookURL string `json:"dingtalk_webhook_url"`
	LarkWebhookURL     string `json:"lark_webhook_url"`

	// Accounts
	Accounts []AccountConfig `json:"accounts"`
}

type AccountConfig struct {
	Name string `json:"name"`

	// Keys
	FeeAccount     string `json:"fee_account"` // required (also used for pubkey check)
	FeePrivKeyFile string `json:"fee_privkey_file"`
	FeePrivKeyEnv  string `json:"fee_privkey_env"` // optional: env var name storing base58 privkey

	// Destination
	Destination  string   `json:"destination"`
	AllowedDests []string `json:"allowed_destinations"`

	// Strategy (SOL)
	TriggerSOL     float64 `json:"trigger_sol"`
	TargetSOL      float64 `json:"target_sol"`
	FeeBufferSOL   float64 `json:"fee_buffer_sol"`
	MinTransferSOL float64 `json:"min_transfer_sol"`
	MaxPerRunSOL   float64 `json:"max_per_run_sol"`
}

type Runtime struct {
	Interval       time.Duration
	ConfirmTimeout time.Duration
	RetryBackoff   time.Duration
	AlertTimeout   time.Duration
}

type Service struct {
	Cfg Config
	Rt  Runtime

	RPCs       *RPCPool
	HTTPClient *http.Client

	usdcMint solana.PublicKey

	inFlight sync.Map // feePub.String() -> struct{}
}

type Sweeper struct {
	Svc *Service

	Acct AccountConfig
	Name string

	FeePriv solana.PrivateKey
	FeePub  solana.PublicKey
	DestPub solana.PublicKey
	Allowed map[string]bool
}

func main() {
	var (
		cfgPath = flag.String("config", "./fee_sweeper_multi.cfg", "config file path (json)")
		once    = flag.Bool("once", false, "run once then exit (for cron)")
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

	rpcs := newRPCPool(cfg.RpcURLs)
	httpClient := &http.Client{Timeout: 20 * time.Second}

	usdcMint := solana.MustPublicKeyFromBase58(cfg.USDCTokenMint)
	svc := &Service{
		Cfg:        cfg,
		Rt:         rt,
		RPCs:       rpcs,
		HTTPClient: httpClient,
		usdcMint:   usdcMint,
	}

	runOnce := func() {
		ctx, cancel := context.WithTimeout(context.Background(), rt.ConfirmTimeout+15*time.Second)
		defer cancel()
		svc.RunOnce(ctx)
	}

	if *once {
		runOnce()
		return
	}

	runOnce()
	ticker := time.NewTicker(rt.Interval)
	defer ticker.Stop()
	for range ticker.C {
		runOnce()
	}
}

func (s *Service) RunOnce(ctx context.Context) {
	workers := s.Cfg.Workers
	if workers <= 0 {
		workers = 2
	}

	jobs := make(chan AccountConfig)
	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for acct := range jobs {
				s.runAccount(ctx, acct)
			}
		}()
	}

	for _, acct := range s.Cfg.Accounts {
		jobs <- acct
	}
	close(jobs)
	wg.Wait()
}

func (s *Service) runAccount(parent context.Context, acct AccountConfig) {
	start := time.Now()
	name := strings.TrimSpace(acct.Name)
	if name == "" {
		name = acct.FeeAccount
	}

	feePub := solana.MustPublicKeyFromBase58(acct.FeeAccount)
	key := feePub.String()
	if _, loaded := s.inFlight.LoadOrStore(key, struct{}{}); loaded {
		info("skip (in flight)", map[string]any{"name": name, "fee_account": key})
		return
	}
	defer s.inFlight.Delete(key)

	feePriv, err := loadFeeKeyForAccount(acct)
	if err != nil {
		s.alert("error", "load fee key failed", map[string]any{"name": name, "fee_account": key, "error": err.Error()})
		s.notifyError(name, "load fee key failed", err, map[string]any{"fee_account": key})
		return
	}
	if !feePriv.PublicKey().Equals(feePub) {
		err := errors.New("private key does not match fee_account")
		s.alert("error", "load fee key failed", map[string]any{"name": name, "fee_account": key, "error": err.Error()})
		s.notifyError(name, "load fee key failed", err, map[string]any{"fee_account": key})
		return
	}

	destPub := solana.MustPublicKeyFromBase58(acct.Destination)
	if feePub.Equals(destPub) {
		err := errors.New("destination==fee_account")
		s.alert("error", "invalid destination", map[string]any{"name": name, "fee_account": key, "destination": destPub.String(), "error": err.Error()})
		s.notifyError(name, "invalid destination", err, map[string]any{"fee_account": key, "destination": destPub.String()})
		return
	}

	allowed := buildAllowedDestSet(destPub, acct.AllowedDests)
	if !allowed[destPub.String()] {
		err := errors.New("destination not allowed")
		s.alert("error", "destination not in whitelist", map[string]any{"name": name, "fee_account": key, "destination": destPub.String(), "error": err.Error()})
		s.notifyError(name, "destination not in whitelist", err, map[string]any{"fee_account": key, "destination": destPub.String()})
		return
	}

	sw := &Sweeper{
		Svc:     s,
		Acct:    acct,
		Name:    name,
		FeePriv: feePriv,
		FeePub:  feePub,
		DestPub: destPub,
		Allowed: allowed,
	}

	sw.RunOnce(parent)

	info("account done", map[string]any{
		"name":        name,
		"fee_account": feePub.String(),
		"elapsed_ms":  time.Since(start).Milliseconds(),
	})
}

func (sw *Sweeper) RunOnce(ctx context.Context) {
	start := time.Now()

	balance, err := sw.getBalanceLamports(ctx)
	if err != nil {
		sw.Svc.alert("error", "GetBalance failed", map[string]any{"name": sw.Name, "fee_account": sw.FeePub.String(), "error": err.Error()})
		sw.Svc.notifyError(sw.Name, "GetBalance failed", err, map[string]any{"fee_account": sw.FeePub.String()})
		return
	}

	trigger := solToLamports(sw.Acct.TriggerSOL)
	target := solToLamports(sw.Acct.TargetSOL)
	feeBuf := solToLamports(sw.Acct.FeeBufferSOL)
	minTx := solToLamports(sw.Acct.MinTransferSOL)
	maxRun := solToLamports(sw.Acct.MaxPerRunSOL)

	if balance <= trigger {
		_ = sw.maybeTransferAllUSDC(ctx)
		info("no-op (below trigger)", map[string]any{
			"name":        sw.Name,
			"fee_account": sw.FeePub.String(),
			"balance_SOL": lamportsToSOL(balance),
			"trigger_SOL": sw.Acct.TriggerSOL,
			"elapsed_ms":  time.Since(start).Milliseconds(),
		})
		return
	}

	available := int64(balance) - int64(target) - int64(feeBuf)
	if available <= 0 {
		info("no-op (available <= 0 after reserve)", map[string]any{
			"name":           sw.Name,
			"fee_account":    sw.FeePub.String(),
			"balance_SOL":    lamportsToSOL(balance),
			"target_SOL":     sw.Acct.TargetSOL,
			"fee_buffer_SOL": sw.Acct.FeeBufferSOL,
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
			"name":         sw.Name,
			"fee_account":  sw.FeePub.String(),
			"destination":  sw.DestPub.String(),
			"balance_SOL":  lamportsToSOL(balance),
			"transfer_SOL": lamportsToSOL(solToConvert),
			"min_transfer": sw.Acct.MinTransferSOL,
			"elapsed_ms":   time.Since(start).Milliseconds(),
		})
		return
	}

	info("sweeping", map[string]any{
		"name":            sw.Name,
		"fee_account":     sw.FeePub.String(),
		"destination":     sw.DestPub.String(),
		"balance_SOL":     lamportsToSOL(balance),
		"transfer_SOL":    lamportsToSOL(solToConvert),
		"trigger_SOL":     sw.Acct.TriggerSOL,
		"target_SOL":      sw.Acct.TargetSOL,
		"fee_buffer_SOL":  sw.Acct.FeeBufferSOL,
		"max_per_run_SOL": sw.Acct.MaxPerRunSOL,
	})

	swapSig, transferSig, usdcRaw, usdcDec, err := sw.swapSOLToUSDCAndTransfer(ctx, solToConvert)
	if err != nil {
		fields := map[string]any{
			"name":         sw.Name,
			"fee_account":  sw.FeePub.String(),
			"destination":  sw.DestPub.String(),
			"error":        err.Error(),
			"swap_sig":     swapSig.String(),
			"transfer_sig": transferSig.String(),
		}
		sw.Svc.alert("error", "sweep failed", fields)
		return
	}

	info("sweep success", map[string]any{
		"name":              sw.Name,
		"fee_account":       sw.FeePub.String(),
		"destination":       sw.DestPub.String(),
		"swap_sig":          swapSig.String(),
		"transfer_sig":      transferSig.String(),
		"usdc_received_raw": usdcRaw,
		"usdc_decimals":     usdcDec,
		"elapsed_ms":        time.Since(start).Milliseconds(),
	})
}

// ---------------- swap & transfer ----------------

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

func (sw *Sweeper) validateJupiterSwapTx(tx *solana.Transaction, expectedDestinationTokenAccount solana.PublicKey) error {
	if err := validateSingleSigner(tx, sw.FeePub); err != nil {
		return fmt.Errorf("swap tx signer validation failed: %w", err)
	}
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

func (sw *Sweeper) validateUSDCTransferTx(tx *solana.Transaction, usdcMint, fromATA, toATA solana.PublicKey) error {
	if err := validateSingleSigner(tx, sw.FeePub); err != nil {
		return fmt.Errorf("transfer tx signer validation failed: %w", err)
	}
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
		if src.Equals(fromATA) && dst.Equals(toATA) && mint.Equals(usdcMint) && auth.Equals(sw.FeePub) {
			return nil
		}
	}
	return errors.New("transfer tx missing expected token transferChecked instruction")
}

func (sw *Sweeper) swapSOLToUSDCAndTransfer(ctx context.Context, solLamports uint64) (swapSig solana.Signature, transferSig solana.Signature, usdcReceivedRaw uint64, usdcDecimals uint8, err error) {
	usdcMint := sw.Svc.usdcMint

	feeUsdcATA, _, _ := solana.FindAssociatedTokenAddress(sw.FeePub, usdcMint)
	preUsdc, preDec, _, _ := sw.getTokenAccountBalance(ctx, feeUsdcATA)

	// ensure fee USDC ATA exists so we can force destinationTokenAccount
	missingFeeATA, err := sw.isAccountMissing(ctx, feeUsdcATA)
	if err != nil {
		return solana.Signature{}, solana.Signature{}, 0, 0, err
	}
	if missingFeeATA {
		tx, sig, err := sw.buildAndSignTx(ctx, []solana.Instruction{
			associatedtokenaccount.NewCreateInstruction(sw.FeePub, sw.FeePub, usdcMint).Build(),
		})
		if err != nil {
			return solana.Signature{}, solana.Signature{}, 0, 0, err
		}
		if err := sw.sendAndConfirmTx(ctx, tx, sig); err != nil {
			return sig, solana.Signature{}, 0, 0, err
		}
	}

	var swapErr error
	for attempt := 0; attempt <= sw.Svc.Cfg.MaxRetries; attempt++ {
		if attempt > 0 {
			sw.sleepBackoff(ctx, attempt)
		}
		quoteObj, err := sw.jupiterQuote(ctx, solLamports)
		if err != nil {
			swapErr = err
			continue
		}
		swapTxB64, err := sw.jupiterSwapTx(ctx, quoteObj, feeUsdcATA)
		if err != nil {
			swapErr = err
			continue
		}
		swapTx, err := solana.TransactionFromBase64(swapTxB64)
		if err != nil {
			swapErr = fmt.Errorf("decode jupiter swap tx: %w", err)
			continue
		}
		if err := sw.validateJupiterSwapTx(swapTx, feeUsdcATA); err != nil {
			swapErr = err
			continue
		}
		if _, err := swapTx.Sign(func(pk solana.PublicKey) *solana.PrivateKey {
			if pk.Equals(sw.FeePub) {
				return &sw.FeePriv
			}
			return nil
		}); err != nil {
			swapErr = fmt.Errorf("sign jupiter swap tx: %w", err)
			continue
		}
		swapSig = swapTx.Signatures[0]
		if err := sw.sendAndConfirmTx(ctx, swapTx, swapSig); err != nil {
			swapErr = err
			continue
		}
		swapErr = nil
		break
	}
	if swapErr != nil {
		sw.notifySwapFailure(solLamports, swapSig, swapErr)
		return swapSig, solana.Signature{}, 0, 0, swapErr
	}

	postUsdc, postDec, postExists, err := sw.getTokenAccountBalance(ctx, feeUsdcATA)
	if err != nil {
		sw.notifySwapFailure(solLamports, swapSig, err)
		return swapSig, solana.Signature{}, 0, 0, err
	}
	if !postExists {
		err := errors.New("usdc ATA still missing after swap")
		sw.notifySwapFailure(solLamports, swapSig, err)
		return swapSig, solana.Signature{}, 0, 0, err
	}

	usdcDecimals = postDec
	if usdcDecimals == 0 {
		usdcDecimals = preDec
	}
	if usdcDecimals == 0 {
		usdcDecimals = 6
	}
	if postUsdc < preUsdc {
		err := fmt.Errorf("unexpected usdc balance decreased (pre=%d post=%d)", preUsdc, postUsdc)
		sw.notifySwapFailure(solLamports, swapSig, err)
		return swapSig, solana.Signature{}, 0, usdcDecimals, err
	}

	usdcReceivedRaw = postUsdc - preUsdc
	if usdcReceivedRaw == 0 {
		err := errors.New("swap produced 0 USDC (check slippage/route)")
		sw.notifySwapFailure(solLamports, swapSig, err)
		return swapSig, solana.Signature{}, 0, usdcDecimals, err
	}

	solPrice := effectiveSOLPriceUSDC(solLamports, usdcReceivedRaw, usdcDecimals)
	sw.notifySwapSuccess(solLamports, usdcReceivedRaw, usdcDecimals, solPrice, swapSig)

	var transferErr error
	for attempt := 0; attempt <= sw.Svc.Cfg.MaxRetries; attempt++ {
		if attempt > 0 {
			sw.sleepBackoff(ctx, attempt)
		}
		transferSig, transferErr = sw.transferUSDCToDestination(ctx, "transfer usdc (sweep)", usdcMint, usdcReceivedRaw, usdcDecimals)
		if transferErr == nil {
			break
		}
	}
	if transferErr != nil {
		return swapSig, transferSig, usdcReceivedRaw, usdcDecimals, transferErr
	}
	return swapSig, transferSig, usdcReceivedRaw, usdcDecimals, nil
}

func (sw *Sweeper) jupiterQuote(ctx context.Context, inAmountLamports uint64) (any, error) {
	u, err := url.Parse(sw.Svc.Cfg.JupiterQuoteURL)
	if err != nil {
		return nil, err
	}
	q := u.Query()
	q.Set("inputMint", solMintMainnet)
	q.Set("outputMint", sw.Svc.Cfg.USDCTokenMint)
	q.Set("amount", strconv.FormatUint(inAmountLamports, 10))
	q.Set("slippageBps", strconv.Itoa(sw.Svc.Cfg.SlippageBps))
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, "GET", u.String(), nil)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(sw.Svc.Cfg.JupiterAPIKey) != "" {
		req.Header.Set("x-api-key", sw.Svc.Cfg.JupiterAPIKey)
	}

	resp, err := sw.Svc.HTTPClient.Do(req)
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

func (sw *Sweeper) jupiterSwapTx(ctx context.Context, quoteObj any, destinationTokenAccount solana.PublicKey) (string, error) {
	reqBody := map[string]any{
		"quoteResponse":           quoteObj,
		"userPublicKey":           sw.FeePub.String(),
		"wrapAndUnwrapSol":        true,
		"destinationTokenAccount": destinationTokenAccount.String(),
	}
	b, _ := json.Marshal(reqBody)

	req, err := http.NewRequestWithContext(ctx, "POST", sw.Svc.Cfg.JupiterSwapURL, bytes.NewReader(b))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	if strings.TrimSpace(sw.Svc.Cfg.JupiterAPIKey) != "" {
		req.Header.Set("x-api-key", sw.Svc.Cfg.JupiterAPIKey)
	}

	resp, err := sw.Svc.HTTPClient.Do(req)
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

func (sw *Sweeper) transferUSDCToDestination(ctx context.Context, event string, usdcMint solana.PublicKey, amount uint64, decimals uint8) (solana.Signature, error) {
	if amount == 0 {
		err := errors.New("transfer amount is 0")
		sw.notifyTransferFailure(event, usdcMint, amount, decimals, solana.Signature{}, err)
		return solana.Signature{}, err
	}

	feeUsdcATA, _, _ := solana.FindAssociatedTokenAddress(sw.FeePub, usdcMint)
	destUsdcATA, _, _ := solana.FindAssociatedTokenAddress(sw.DestPub, usdcMint)

	needCreateDestATA, err := sw.isAccountMissing(ctx, destUsdcATA)
	if err != nil {
		sw.notifyTransferFailure(event, usdcMint, amount, decimals, solana.Signature{}, err)
		return solana.Signature{}, err
	}

	instrs := make([]solana.Instruction, 0, 2)
	if needCreateDestATA {
		instrs = append(instrs, associatedtokenaccount.NewCreateInstruction(sw.FeePub, sw.DestPub, usdcMint).Build())
	}
	instrs = append(instrs, token.NewTransferCheckedInstruction(
		amount,
		decimals,
		feeUsdcATA,
		usdcMint,
		destUsdcATA,
		sw.FeePub,
		nil,
	).Build())

	tx, sig, err := sw.buildAndSignTx(ctx, instrs)
	if err != nil {
		sw.notifyTransferFailure(event, usdcMint, amount, decimals, sig, err)
		return solana.Signature{}, err
	}
	if err := sw.validateUSDCTransferTx(tx, usdcMint, feeUsdcATA, destUsdcATA); err != nil {
		sw.notifyTransferFailure(event, usdcMint, amount, decimals, sig, err)
		return sig, err
	}
	if err := sw.sendAndConfirmTx(ctx, tx, sig); err != nil {
		sw.notifyTransferFailure(event, usdcMint, amount, decimals, sig, err)
		return sig, err
	}
	sw.notifyTransferSuccess(event, usdcMint, amount, decimals, sig)
	return sig, nil
}

func (sw *Sweeper) maybeTransferAllUSDC(ctx context.Context) bool {
	usdcMint := sw.Svc.usdcMint
	feeUsdcATA, _, _ := solana.FindAssociatedTokenAddress(sw.FeePub, usdcMint)
	amt, dec, exists, err := sw.getTokenAccountBalance(ctx, feeUsdcATA)
	if err != nil || !exists || amt == 0 {
		return false
	}
	sig, err := sw.transferUSDCToDestination(ctx, "transfer usdc (existing)", usdcMint, amt, dec)
	if err != nil {
		sw.Svc.alert("error", "transfer existing usdc failed", map[string]any{
			"name":        sw.Name,
			"fee_account": sw.FeePub.String(),
			"destination": sw.DestPub.String(),
			"error":       err.Error(),
			"usdc_raw":    amt,
		})
		return false
	}
	info("transferred existing usdc", map[string]any{
		"name":         sw.Name,
		"fee_account":  sw.FeePub.String(),
		"transfer_sig": sig.String(),
		"usdc_raw":     amt,
		"usdc_dec":     dec,
	})
	return true
}

// ---------------- notify ----------------

func (sw *Sweeper) notifySwapSuccess(solLamports uint64, usdcRaw uint64, usdcDecimals uint8, solPrice float64, swapSig solana.Signature) {
	if strings.TrimSpace(sw.Svc.Cfg.DingTalkWebhookURL) == "" && strings.TrimSpace(sw.Svc.Cfg.LarkWebhookURL) == "" {
		return
	}
	solBal, solBalOK := sw.getFeeSOLBalanceForNotify()
	lines := []string{
		notifyTimeUTC8Now(),
		"swap success.",
		fmt.Sprintf("sol_price:%s", formatFloat(solPrice, 2)),
		fmt.Sprintf("sol_in:%s", formatTokenAmount(solLamports, 9)),
		fmt.Sprintf("usdc_out:%s", formatTokenAmount(usdcRaw, usdcDecimals)),
	}
	if solBalOK {
		lines = append(lines, fmt.Sprintf("sol_balance:%s", formatFloat(solBal, 2)))
	}
	lines = append(lines,
		fmt.Sprintf("fee_account:%s", sw.FeePub.String()),
		fmt.Sprintf("signature:%s", swapSig.String()),
	)
	msg := strings.Join(lines, "\n")
	if err := sw.Svc.sendNotifyText(context.Background(), msg); err != nil {
		errorLog("notify send failed", map[string]any{"name": sw.Name, "error": err.Error()})
	}
}

func (sw *Sweeper) notifySwapFailure(solLamports uint64, swapSig solana.Signature, err error) {
	if strings.TrimSpace(sw.Svc.Cfg.DingTalkWebhookURL) == "" && strings.TrimSpace(sw.Svc.Cfg.LarkWebhookURL) == "" {
		return
	}
	msg := strings.Join([]string{
		notifyTimeUTC8Now(),
		"swap failed.",
		fmt.Sprintf("sol_in:%s", formatTokenAmount(solLamports, 9)),
		fmt.Sprintf("fee_account:%s", sw.FeePub.String()),
		fmt.Sprintf("signature:%s", swapSig.String()),
		fmt.Sprintf("error:%v", err),
	}, "\n")
	if derr := sw.Svc.sendNotifyText(context.Background(), msg); derr != nil {
		errorLog("notify send failed", map[string]any{"name": sw.Name, "error": derr.Error()})
	}
}

func (sw *Sweeper) notifyTransferSuccess(event string, usdcMint solana.PublicKey, usdcRaw uint64, usdcDecimals uint8, transferSig solana.Signature) {
	if strings.TrimSpace(sw.Svc.Cfg.DingTalkWebhookURL) == "" && strings.TrimSpace(sw.Svc.Cfg.LarkWebhookURL) == "" {
		return
	}
	solBal, solBalOK := sw.getFeeSOLBalanceForNotify()
	lines := []string{
		notifyTimeUTC8Now(),
		"transfer success.",
		fmt.Sprintf("usdc_out:%s", formatTokenAmount(usdcRaw, usdcDecimals)),
	}
	if solBalOK {
		lines = append(lines, fmt.Sprintf("sol_balance:%s", formatFloat(solBal, 2)))
	}
	lines = append(lines,
		fmt.Sprintf("fee_account:%s", sw.FeePub.String()),
		fmt.Sprintf("destination:%s", sw.DestPub.String()),
		fmt.Sprintf("signature:%s", transferSig.String()),
	)
	msg := strings.Join(lines, "\n")
	if err := sw.Svc.sendNotifyText(context.Background(), msg); err != nil {
		errorLog("notify send failed", map[string]any{"name": sw.Name, "error": err.Error()})
	}
}

func (sw *Sweeper) notifyTransferFailure(event string, usdcMint solana.PublicKey, usdcRaw uint64, usdcDecimals uint8, transferSig solana.Signature, err error) {
	if strings.TrimSpace(sw.Svc.Cfg.DingTalkWebhookURL) == "" && strings.TrimSpace(sw.Svc.Cfg.LarkWebhookURL) == "" {
		return
	}
	solBal, solBalOK := sw.getFeeSOLBalanceForNotify()
	lines := []string{
		notifyTimeUTC8Now(),
		"transfer failed.",
		fmt.Sprintf("usdc_out:%s", formatTokenAmount(usdcRaw, usdcDecimals)),
	}
	if solBalOK {
		lines = append(lines, fmt.Sprintf("sol_balance:%s", formatFloat(solBal, 2)))
	}
	lines = append(lines,
		fmt.Sprintf("fee_account:%s", sw.FeePub.String()),
		fmt.Sprintf("destination:%s", sw.DestPub.String()),
		fmt.Sprintf("signature:%s", transferSig.String()),
		fmt.Sprintf("error:%v", err),
	)
	msg := strings.Join(lines, "\n")
	if derr := sw.Svc.sendNotifyText(context.Background(), msg); derr != nil {
		errorLog("notify send failed", map[string]any{"name": sw.Name, "error": derr.Error()})
	}
}

// ---------------- rpc helpers ----------------

func (sw *Sweeper) getBalanceLamports(ctx context.Context) (uint64, error) {
	c := sw.Svc.RPCs.Next()
	out, err := c.GetBalance(ctx, sw.FeePub, rpc.CommitmentFinalized)
	if err != nil {
		return 0, err
	}
	return out.Value, nil
}

func (sw *Sweeper) isAccountMissing(ctx context.Context, pk solana.PublicKey) (bool, error) {
	c := sw.Svc.RPCs.Next()
	out, err := c.GetAccountInfo(ctx, pk)
	if err != nil {
		if errors.Is(err, rpc.ErrNotFound) {
			return true, nil
		}
		return false, err
	}
	return out == nil || out.Value == nil, nil
}

func (sw *Sweeper) getTokenAccountBalance(ctx context.Context, tokenAccount solana.PublicKey) (amount uint64, decimals uint8, exists bool, err error) {
	c := sw.Svc.RPCs.Next()
	out, err := c.GetTokenAccountBalance(ctx, tokenAccount, rpc.CommitmentFinalized)
	if err != nil {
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

func (sw *Sweeper) buildAndSignTx(ctx context.Context, instrs []solana.Instruction) (*solana.Transaction, solana.Signature, error) {
	c := sw.Svc.RPCs.Next()
	latest, err := c.GetLatestBlockhash(ctx, rpc.CommitmentFinalized)
	if err != nil {
		return nil, solana.Signature{}, err
	}
	tx, err := solana.NewTransaction(instrs, latest.Value.Blockhash, solana.TransactionPayer(sw.FeePub))
	if err != nil {
		return nil, solana.Signature{}, err
	}
	if _, err := tx.Sign(func(pk solana.PublicKey) *solana.PrivateKey {
		if pk.Equals(sw.FeePub) {
			return &sw.FeePriv
		}
		return nil
	}); err != nil {
		return nil, solana.Signature{}, err
	}
	return tx, tx.Signatures[0], nil
}

func (sw *Sweeper) sendAndConfirmTx(ctx context.Context, tx *solana.Transaction, sig solana.Signature) error {
	c := sw.Svc.RPCs.Next()
	_, err := c.SendTransactionWithOpts(ctx, tx, rpc.TransactionOpts{
		SkipPreflight:       false,
		PreflightCommitment: rpc.CommitmentProcessed,
	})
	if err != nil {
		return err
	}
	if err := sw.waitFinalized(ctx, sig); err != nil {
		st, stErr := sw.getSigStatus(ctx, sig)
		if stErr == nil && st != nil && st.ConfirmationStatus == rpc.ConfirmationStatusFinalized && st.Err == nil {
			return nil
		}
		return err
	}
	return nil
}

func (sw *Sweeper) waitFinalized(ctx context.Context, sig solana.Signature) error {
	deadline := time.Now().Add(sw.Svc.Rt.ConfirmTimeout)
	for {
		if time.Now().After(deadline) {
			return fmt.Errorf("confirm timeout: %s", sig.String())
		}
		st, err := sw.getSigStatus(ctx, sig)
		if err != nil {
			return err
		}
		if st == nil {
			time.Sleep(800 * time.Millisecond)
			continue
		}
		if st.Err != nil {
			return fmt.Errorf("tx failed: %s err=%v", sig.String(), st.Err)
		}
		if st.ConfirmationStatus == rpc.ConfirmationStatusFinalized {
			return nil
		}
		time.Sleep(800 * time.Millisecond)
	}
}

func (sw *Sweeper) getSigStatus(ctx context.Context, sig solana.Signature) (*rpc.SignatureStatusesResult, error) {
	c := sw.Svc.RPCs.Next()
	out, err := c.GetSignatureStatuses(ctx, true, sig)
	if err != nil {
		return nil, err
	}
	if len(out.Value) == 0 || out.Value[0] == nil {
		return nil, nil
	}
	return out.Value[0], nil
}

func (sw *Sweeper) sleepBackoff(ctx context.Context, attempt int) {
	sleep := sw.Svc.Rt.RetryBackoff * time.Duration(1<<(attempt-1))
	if sleep > 30*time.Second {
		sleep = 30 * time.Second
	}
	select {
	case <-ctx.Done():
	case <-time.After(sleep):
	}
}

func (sw *Sweeper) getFeeSOLBalanceForNotify() (solBal float64, ok bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	lamports, err := sw.getBalanceLamports(ctx)
	if err != nil {
		return 0, false
	}
	return lamportsToSOL(lamports), true
}

// ---------------- notify transport ----------------

type dingTalkTextMessage struct {
	MsgType string              `json:"msgtype"`
	Text    dingTalkTextContent `json:"text"`
}

type dingTalkTextContent struct {
	Content string `json:"content"`
}

func (s *Service) notifyProviderAndURL() (provider string, webhookURL string) {
	if u := strings.TrimSpace(s.Cfg.LarkWebhookURL); u != "" {
		return "lark", u
	}
	if u := strings.TrimSpace(s.Cfg.DingTalkWebhookURL); u != "" {
		return "dingtalk", u
	}
	return "", ""
}

func (s *Service) sendNotifyText(ctx context.Context, content string) error {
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

func (s *Service) notifyError(name, event string, err error, fields map[string]any) {
	if strings.TrimSpace(s.Cfg.DingTalkWebhookURL) == "" && strings.TrimSpace(s.Cfg.LarkWebhookURL) == "" {
		return
	}
	lines := []string{
		notifyTimeUTC8Now(),
		"error.",
		fmt.Sprintf("name:%s", name),
		fmt.Sprintf("event:%s", event),
		fmt.Sprintf("error:%v", err),
	}
	for _, k := range sortedKeys(fields) {
		lines = append(lines, fmt.Sprintf("%s:%v", k, fields[k]))
	}
	msg := strings.Join(lines, "\n")
	if derr := s.sendNotifyText(context.Background(), msg); derr != nil {
		errorLog("notify send failed", map[string]any{"name": name, "error": derr.Error()})
	}
}

// ---------------- alerts & logging ----------------

func (s *Service) alert(level, message string, extra map[string]any) {
	logFields := map[string]any{
		"message":  message,
		"trace_id": shortTraceID(message),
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
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
}

func info(event string, fields map[string]any) { logLine("info", event, fields) }
func errorLog(event string, fields map[string]any) {
	logLine("error", event, fields)
}

func logLine(level, event string, fields map[string]any) {
	ts := time.Now().UTC().Format(time.RFC3339Nano)
	var b strings.Builder
	b.WriteString(ts)
	b.WriteString(" [")
	b.WriteString(level)
	b.WriteString("] ")
	b.WriteString(event)

	if len(fields) == 0 {
		fmt.Println(b.String())
		return
	}

	priority := []string{"name", "fee_account", "destination", "error", "swap_sig", "transfer_sig", "message", "trace_id"}
	seen := map[string]bool{}
	for _, k := range priority {
		if v, ok := fields[k]; ok {
			b.WriteString(" ")
			b.WriteString(k)
			b.WriteString("=")
			b.WriteString(fmt.Sprint(v))
			seen[k] = true
		}
	}

	keys := make([]string, 0, len(fields))
	for k := range fields {
		if !seen[k] {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	for _, k := range keys {
		b.WriteString(" ")
		b.WriteString(k)
		b.WriteString("=")
		b.WriteString(fmt.Sprint(fields[k]))
	}
	fmt.Println(b.String())
}

func sortedKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func shortTraceID(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:])[:12]
}

// ---------------- config & key loading ----------------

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
		cfg.LockFile = "/tmp/fee_sweeper_multi.lock"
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
	if cfg.Workers == 0 {
		cfg.Workers = 3
	}
	if cfg.AlertTimeout == "" {
		cfg.AlertTimeout = "3s"
	}

	// env override (sensitive)
	if v := strings.TrimSpace(os.Getenv("FEE_SWEEPER_JUPITER_API_KEY")); v != "" {
		cfg.JupiterAPIKey = v
	}
}

func validateConfig(cfg Config) error {
	if len(cfg.RpcURLs) == 0 {
		return errors.New("rpc_urls is required")
	}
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
	if len(cfg.Accounts) == 0 {
		return errors.New("accounts is required")
	}
	for i, a := range cfg.Accounts {
		if strings.TrimSpace(a.FeeAccount) == "" {
			return fmt.Errorf("accounts[%d].fee_account is required", i)
		}
		if _, err := solana.PublicKeyFromBase58(a.FeeAccount); err != nil {
			return fmt.Errorf("accounts[%d].fee_account invalid: %w", i, err)
		}
		if strings.TrimSpace(a.FeePrivKeyFile) == "" && strings.TrimSpace(a.FeePrivKeyEnv) == "" {
			return fmt.Errorf("accounts[%d] requires fee_privkey_file or fee_privkey_env", i)
		}
		if strings.TrimSpace(a.Destination) == "" {
			return fmt.Errorf("accounts[%d].destination is required", i)
		}
		if _, err := solana.PublicKeyFromBase58(a.Destination); err != nil {
			return fmt.Errorf("accounts[%d].destination invalid: %w", i, err)
		}
		for _, d := range a.AllowedDests {
			if _, err := solana.PublicKeyFromBase58(d); err != nil {
				return fmt.Errorf("accounts[%d].allowed_destinations invalid %q: %w", i, d, err)
			}
		}
		if a.TriggerSOL <= a.TargetSOL {
			return fmt.Errorf("accounts[%d]: trigger_sol must be > target_sol", i)
		}
		if a.MaxPerRunSOL <= 0 {
			return fmt.Errorf("accounts[%d]: max_per_run_sol must be > 0", i)
		}
		if a.FeeBufferSOL < 0 || a.MinTransferSOL < 0 {
			return fmt.Errorf("accounts[%d]: fee_buffer_sol/min_transfer_sol must be >= 0", i)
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

func loadFeeKeyForAccount(acct AccountConfig) (solana.PrivateKey, error) {
	if env := strings.TrimSpace(acct.FeePrivKeyEnv); env != "" {
		v := strings.TrimSpace(os.Getenv(env))
		if v == "" {
			return solana.PrivateKey{}, fmt.Errorf("env var %s is empty", env)
		}
		return solana.PrivateKeyFromBase58(v)
	}
	b, err := os.ReadFile(strings.TrimSpace(acct.FeePrivKeyFile))
	if err != nil {
		return solana.PrivateKey{}, err
	}
	return solana.PrivateKeyFromBase58(strings.TrimSpace(string(b)))
}

func buildAllowedDestSet(dest solana.PublicKey, extra []string) map[string]bool {
	m := map[string]bool{dest.String(): true}
	for _, d := range extra {
		d = strings.TrimSpace(d)
		if d == "" {
			continue
		}
		m[d] = true
	}
	return m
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

func fatal(msg string, err error) {
	errorLog("fatal", map[string]any{"message": msg, "error": err.Error()})
	os.Exit(1)
}

// ---------------- formatting helpers ----------------

func solToLamports(sol float64) uint64 {
	if sol <= 0 {
		return 0
	}
	return uint64(math.Round(sol * 1e9))
}

func lamportsToSOL(lamports uint64) float64 {
	return float64(lamports) / 1e9
}

func formatTokenAmount(raw uint64, decimals uint8) string {
	if decimals == 0 {
		return strconv.FormatUint(raw, 10)
	}
	p := math.Pow10(int(decimals))
	v := float64(raw) / p
	// decimals could be 6 (USDC) or 9 (SOL); keep trimmed output
	return strconv.FormatFloat(v, 'f', int(decimals), 64)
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

func notifyTimeUTC8Now() string {
	loc := time.FixedZone("UTC+8", 8*3600)
	return time.Now().In(loc).Format("2006-01-02 15:04:05")
}

// ---------------- rpc pool ----------------

type RPCPool struct {
	clients []*rpc.Client
	idx     int
	mu      sync.Mutex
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
	p.mu.Lock()
	defer p.mu.Unlock()
	p.idx = (p.idx + 1) % len(p.clients)
	return p.clients[p.idx]
}
