package e2e

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres"
	"github.com/jackc/pgx/v5"
	"github.com/stellar/go-stellar-sdk/clients/rpcclient"
	"github.com/stellar/go-stellar-sdk/keypair"
	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/strkey"
	"github.com/stellar/go-stellar-sdk/txnbuild"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/config"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/horizon"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

// TestSmoke runs the built binary the way a deployment does, against a local
// Quickstart node and an empty Postgres, and follows one real contract event
// from a signed transaction to a stored row. It then stops the process with
// SIGTERM and expects a clean exit.
//
// The Plimsoll contracts are not deployed to a fresh network, so a Stellar
// Asset Contract stands in as the event source. Its events are not ones the
// decoder tracks, so they prove the path up to raw_events; decoding is covered
// by the unit tests and the weekly testnet run.
func TestSmoke(t *testing.T) {
	startNetwork(t)
	cfg := standaloneConfig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 9*time.Minute)
	defer cancel()

	rpc := rpcclient.NewClient(cfg.RPCURL, &http.Client{Timeout: 30 * time.Second})
	defer rpc.Close()
	hz := horizon.NewClient(cfg.HorizonURL)
	waitFor(t, "horizon", 6*time.Minute, func() error {
		n, err := hz.LatestLedger(ctx)
		if err == nil && n == 0 {
			err = io.ErrNoProgress
		}
		return err
	})
	waitFor(t, "soroban rpc", 4*time.Minute, func() error {
		_, err := rpc.GetLatestLedger(ctx)
		return err
	})

	issuer := fundedAccount(ctx, t, cfg)
	invoker := &soroban.Invoker{RPC: rpc, Signer: issuer, Passphrase: cfg.NetworkPassphrase}
	contract := deployAssetContract(ctx, t, rpc, issuer, cfg.NetworkPassphrase)
	start, err := rpc.GetLatestLedger(ctx)
	if err != nil {
		t.Fatal(err)
	}

	dbURL := startPostgres(t)
	base, proc := startIndexer(t, map[string]string{
		"NETWORK":              "standalone",
		"DATABASE_URL":         dbURL,
		"COVERAGE_LEDGER_ID":   contract,
		"REPORTER_REGISTRY_ID": randomContract(t),
		"START_LEDGER":         fmt.Sprint(start.Sequence),
		"INGEST_INTERVAL":      "1s",
		"METRICS_ENABLED":      "true",
		"GO_ENV":               "production",
	})

	var health struct {
		Status   string `json:"status"`
		Ingested uint32 `json:"ingested_to_ledger"`
	}
	waitFor(t, "indexer", 90*time.Second, func() error {
		if err := proc.exited(); err != nil {
			t.Fatalf("indexer stopped during start-up: %v", err)
		}
		return getJSON(base+"/healthz", &health)
	})
	if health.Status != "ok" {
		t.Fatalf("health = %+v", health)
	}

	// Mint to a contract address, which needs no trustline.
	to, err := soroban.AddressVal(randomContract(t))
	if err != nil {
		t.Fatal(err)
	}
	amount, err := soroban.I128Val(big.NewInt(1_0000000))
	if err != nil {
		t.Fatal(err)
	}
	minted, err := invoker.Invoke(ctx, contract, "mint", []xdr.ScVal{to, amount})
	if err != nil {
		t.Fatalf("mint: %v", err)
	}

	conn, err := pgx.Connect(ctx, dbURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	waitFor(t, "the mint event in raw_events", time.Minute, func() error {
		var ledger int64
		err := conn.QueryRow(ctx, `SELECT ledger FROM raw_events WHERE tx_hash = $1 AND contract = $2`,
			minted.TxHash, contract).Scan(&ledger)
		if err == nil && uint32(ledger) != minted.Ledger {
			t.Fatalf("event stored at ledger %d, transaction closed in %d", ledger, minted.Ledger)
		}
		return err
	})
	waitFor(t, "the scan to pass the mint", time.Minute, func() error {
		if err := getJSON(base+"/healthz", &health); err != nil {
			return err
		}
		if health.Ingested < minted.Ledger {
			return fmt.Errorf("ingested to %d, want %d", health.Ingested, minted.Ledger)
		}
		return nil
	})

	var network struct {
		Passphrase string `json:"network_passphrase"`
		LedgerID   string `json:"coverage_ledger_id"`
	}
	if err := getJSON(base+"/v1/network", &network); err != nil {
		t.Fatal(err)
	}
	if network.Passphrase != cfg.NetworkPassphrase || network.LedgerID != contract {
		t.Errorf("/v1/network = %+v", network)
	}
	var assets struct {
		Assets []json.RawMessage `json:"assets"`
	}
	if err := getJSON(base+"/v1/assets", &assets); err != nil {
		t.Fatal(err)
	}
	if len(assets.Assets) != 0 {
		t.Errorf("listed %d assets on a network with no Plimsoll contracts", len(assets.Assets))
	}
	resp, err := http.Get(base + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	for _, metric := range []string{"plimsoll_rpc_last_seen_ledger{", "plimsoll_ingested_ledger "} {
		if !bytes.Contains(body, []byte(metric)) {
			t.Errorf("/metrics has no %s", metric)
		}
	}

	if err := proc.stop(40 * time.Second); err != nil {
		t.Fatalf("stop on SIGTERM: %v", err)
	}
}

// indexer is a running indexer process. Its output is printed if the test
// fails.
type indexer struct {
	cmd  *exec.Cmd
	done chan struct{}
	err  error
}

func (p *indexer) exited() error {
	select {
	case <-p.done:
		if p.err == nil {
			return fmt.Errorf("exited with status 0")
		}
		return p.err
	default:
		return nil
	}
}

func (p *indexer) stop(timeout time.Duration) error {
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		return err
	}
	select {
	case <-p.done:
		return p.err
	case <-time.After(timeout):
		return fmt.Errorf("still running %s later", timeout)
	}
}

// syncBuffer collects output that os/exec writes from another goroutine.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// startIndexer builds cmd/plimsoll-indexer and runs it with only env set, so
// nothing from the developer's shell can change the result.
func startIndexer(t *testing.T, env map[string]string) (string, *indexer) {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "plimsoll-indexer")
	build := exec.Command("go", "build", "-o", bin, "./cmd/plimsoll-indexer")
	build.Dir = filepath.Join("..", "..")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}

	port := freePort(t)
	var output syncBuffer
	cmd := exec.Command(bin)
	cmd.Dir = t.TempDir()
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME"), "PORT=" + fmt.Sprint(port)}
	for k, v := range env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	cmd.Stdout, cmd.Stderr = &output, &output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	p := &indexer{cmd: cmd, done: make(chan struct{})}
	go func() {
		p.err = cmd.Wait()
		close(p.done)
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		<-p.done
		if t.Failed() {
			t.Logf("indexer output:\n%s", output.String())
		}
	})
	return fmt.Sprintf("http://127.0.0.1:%d", port), p
}

func startPostgres(t *testing.T) string {
	t.Helper()
	port := freePort(t)
	dir := t.TempDir()
	pg := embeddedpostgres.NewDatabase(embeddedpostgres.DefaultConfig().
		Port(uint32(port)).
		RuntimePath(filepath.Join(dir, "runtime")).
		DataPath(filepath.Join(dir, "data")).
		StartTimeout(time.Minute).
		Logger(io.Discard))
	if err := pg.Start(); err != nil {
		t.Fatalf("start postgres: %v", err)
	}
	t.Cleanup(func() { _ = pg.Stop() })
	return fmt.Sprintf("postgres://postgres:postgres@localhost:%d/postgres?sslmode=disable", port)
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func randomContract(t *testing.T) string {
	t.Helper()
	raw := make([]byte, 32)
	_, _ = rand.Read(raw)
	id, err := strkey.Encode(strkey.VersionByteContract, raw)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func getJSON(url string, out any) error {
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: status %d: %s", url, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return json.Unmarshal(body, out)
}

// fundedAccount asks the local network's friendbot for a new account.
// Friendbot comes up after Horizon does, so it is retried.
func fundedAccount(ctx context.Context, t *testing.T, cfg config.Config) *keypair.Full {
	t.Helper()
	kp, err := keypair.Random()
	if err != nil {
		t.Fatal(err)
	}
	hz := horizon.NewClient(cfg.HorizonURL)
	waitFor(t, "friendbot", 3*time.Minute, func() error {
		resp, err := http.Get(cfg.HorizonURL + "/friendbot?addr=" + url.QueryEscape(kp.Address()))
		if err != nil {
			return err
		}
		resp.Body.Close()
		// A retry of a request that did land is refused, so the account
		// itself is what says whether it worked.
		_, err = hz.NativeBalance(ctx, kp.Address())
		return err
	})
	return kp
}

// deployAssetContract deploys the Stellar Asset Contract of SMOKE:<issuer> and
// returns its address.
func deployAssetContract(ctx context.Context, t *testing.T, rpc *rpcclient.Client, issuer *keypair.Full, passphrase string) string {
	t.Helper()
	asset, err := txnbuild.CreditAsset{Code: "SMOKE", Issuer: issuer.Address()}.ToXDR()
	if err != nil {
		t.Fatal(err)
	}
	id, err := asset.ContractID(passphrase)
	if err != nil {
		t.Fatal(err)
	}
	contract, err := strkey.Encode(strkey.VersionByteContract, id[:])
	if err != nil {
		t.Fatal(err)
	}

	op := &txnbuild.InvokeHostFunction{
		SourceAccount: issuer.Address(),
		HostFunction: xdr.HostFunction{
			Type: xdr.HostFunctionTypeHostFunctionTypeCreateContract,
			CreateContract: &xdr.CreateContractArgs{
				ContractIdPreimage: xdr.ContractIdPreimage{
					Type:      xdr.ContractIdPreimageTypeContractIdPreimageFromAsset,
					FromAsset: &asset,
				},
				Executable: xdr.ContractExecutable{Type: xdr.ContractExecutableTypeContractExecutableStellarAsset},
			},
		},
	}
	account, err := rpc.LoadAccount(ctx, issuer.Address())
	if err != nil {
		t.Fatalf("load issuer: %v", err)
	}
	seq, err := account.GetSequenceNumber()
	if err != nil {
		t.Fatal(err)
	}
	build := func(fee int64) *txnbuild.Transaction {
		tx, err := txnbuild.NewTransaction(txnbuild.TransactionParams{
			SourceAccount:        &txnbuild.SimpleAccount{AccountID: issuer.Address(), Sequence: seq},
			IncrementSequenceNum: true,
			Operations:           []txnbuild.Operation{op},
			BaseFee:              fee,
			Preconditions:        txnbuild.Preconditions{TimeBounds: txnbuild.NewTimeout(120)},
		})
		if err != nil {
			t.Fatal(err)
		}
		return tx
	}

	b64, err := build(txnbuild.MinBaseFee).Base64()
	if err != nil {
		t.Fatal(err)
	}
	sim, err := rpc.SimulateTransaction(ctx, protocol.SimulateTransactionRequest{Transaction: b64})
	if err != nil || sim.Error != "" {
		t.Fatalf("simulate asset contract deploy: %v %s", err, sim.Error)
	}
	var data xdr.SorobanTransactionData
	if err := xdr.SafeUnmarshalBase64(sim.TransactionDataXDR, &data); err != nil {
		t.Fatal(err)
	}
	op.Ext = xdr.TransactionExt{V: 1, SorobanData: &data}
	tx, err := build(txnbuild.MinBaseFee+sim.MinResourceFee).Sign(passphrase, issuer)
	if err != nil {
		t.Fatal(err)
	}
	if b64, err = tx.Base64(); err != nil {
		t.Fatal(err)
	}
	sent, err := rpc.SendTransaction(ctx, protocol.SendTransactionRequest{Transaction: b64})
	if err != nil || sent.Status == "ERROR" {
		t.Fatalf("send asset contract deploy: %v %+v", err, sent)
	}
	waitFor(t, "asset contract deploy", time.Minute, func() error {
		res, err := rpc.GetTransaction(ctx, protocol.GetTransactionRequest{Hash: sent.Hash})
		if err != nil {
			return err
		}
		if res.Status == protocol.TransactionStatusFailed {
			t.Fatalf("asset contract deploy failed: %s", res.ResultXDR)
		}
		if res.Status != protocol.TransactionStatusSuccess {
			return fmt.Errorf("transaction is %s", res.Status)
		}
		return nil
	})
	return contract
}
