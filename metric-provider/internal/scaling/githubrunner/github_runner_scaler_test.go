package githubrunner

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/kedacore/keda/v2/pkg/scalers"
	"github.com/kedacore/keda/v2/pkg/scalers/scalersconfig"
)

func TestGitHubAppScalerHTTPConnectionLifecycle(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	privateKey := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})

	newScaler := func(t *testing.T, serverURL string, timeout time.Duration) scalers.Scaler {
		t.Helper()
		scaler, err := NewGitHubRunnerScaler(&scalersconfig.ScalerConfig{
			GlobalHTTPTimeout: timeout,
			TriggerMetadata: map[string]string{
				"githubApiURL": serverURL, "owner": "Finni-Health", "repos": "finni", "runnerScope": "repo",
				"applicationID": "123", "installationID": "456",
			},
			AuthParams: map[string]string{"appKey": string(privateKey)},
		})
		if err != nil {
			t.Fatal(err)
		}
		return scaler
	}

	writeToken := func(w http.ResponseWriter) {
		_ = json.NewEncoder(w).Encode(map[string]string{
			"token":      "test-installation-token",
			"expires_at": time.Now().Add(time.Hour).UTC().Format(time.RFC3339),
		})
	}
	const tokenPath = "/app/installations/456/access_tokens"

	t.Run("closes the idle GitHub App connection after collecting metrics", func(t *testing.T) {
		idle := make(chan string, 8)
		closed := make(chan string, 8)
		metricConnection := make(chan string, 1)
		server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == tokenPath {
				writeToken(w)
				return
			}
			if r.URL.Query().Get("status") == "pending" {
				metricConnection <- r.RemoteAddr
			}
			_, _ = w.Write([]byte(`{"workflow_runs":[]}`))
		}))
		server.Config.ConnState = func(conn net.Conn, state http.ConnState) {
			switch state {
			case http.StateIdle:
				idle <- conn.RemoteAddr().String()
			case http.StateClosed:
				closed <- conn.RemoteAddr().String()
			}
		}
		server.Start()
		defer server.Close()

		scaler := newScaler(t, server.URL, time.Second)
		if _, _, err := scaler.GetMetricsAndActivity(t.Context(), "test"); err != nil {
			t.Fatal(err)
		}

		var address string
		select {
		case address = <-metricConnection:
		default:
			t.Fatal("did not receive the pending-workflow request")
		}
		waitForConnection := func(events <-chan string, state string) {
			t.Helper()
			timeout := time.NewTimer(time.Second)
			defer timeout.Stop()
			for {
				select {
				case observed := <-events:
					if observed == address {
						return
					}
				case <-timeout.C:
					t.Fatalf("GitHub connection did not become %s", state)
				}
			}
		}
		waitForConnection(idle, "idle")
		if err := scaler.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		waitForConnection(closed, "closed")
	})

	t.Run("times out a stalled GitHub App API request", func(t *testing.T) {
		started := make(chan struct{}, 1)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == tokenPath {
				writeToken(w)
				return
			}
			started <- struct{}{}
			<-r.Context().Done()
		}))
		defer server.Close()

		scaler := newScaler(t, server.URL, 250*time.Millisecond)
		defer scaler.Close(t.Context())
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		_, _, err := scaler.GetMetricsAndActivity(ctx, "test")
		if !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
			t.Fatalf("expected GitHub client's own timeout before the poll deadline, got %v (poll: %v)", err, ctx.Err())
		}
		select {
		case <-started:
		default:
			t.Fatal("did not receive the request that should time out")
		}
	})
}
