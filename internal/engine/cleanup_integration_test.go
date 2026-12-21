package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
)

// TestEngineLiveCleanupIntegration runs Engine.cleanupBatch against real
// branches and protection rules on a disposable repository. It proves that
// protected staging refs are retained without a failed-delete WARN and that
// unprotected refs are still deleted.
func TestEngineLiveCleanupIntegration(t *testing.T) {
	if os.Getenv("SHUNT_FORGE_INTEGRATION") != "1" || os.Getenv("SHUNT_FORGE_LIVE_WRITE") != "1" {
		t.Skip("set SHUNT_FORGE_INTEGRATION=1 and SHUNT_FORGE_LIVE_WRITE=1 against a disposable repo to run live write integration tests")
	}
	instance := liveCleanupEnv(t, "SHUNT_FORGE_INSTANCE")
	token := liveCleanupEnv(t, "SHUNT_FORGE_TOKEN")
	owner := liveCleanupEnv(t, "SHUNT_FORGE_OWNER")
	repo := liveCleanupEnv(t, "SHUNT_FORGE_REPO")
	base := envOrDefaultCleanup("SHUNT_FORGE_BASE", "main")
	botUser := envOrDefaultCleanup("SHUNT_FORGE_BOT_USER", "merge-queue")

	ctx := context.Background()
	fc := forge.New(instance, token)
	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)
	protectedBranch := "mq/" + base + "/staging-it-" + suffix
	unprotectedBranch := "it-cleanup-" + suffix

	ruleName := "mq/" + base + "/staging*"
	if _, err := fc.EnsureStagingBranchProtection(ctx, owner, repo, base, botUser); err != nil {
		t.Fatalf("EnsureStagingBranchProtection: %v", err)
	}
	createdBranches := []string{}
	t.Cleanup(func() {
		// Remove the protection rule first so every created test branch is unprotected and deletable.
		liveCleanupQuietDelete(instance+"/api/v1/repos/"+owner+"/"+repo+"/branch_protections/"+url.PathEscape(ruleName), token)
		for _, b := range createdBranches {
			_ = fc.DeleteBranch(context.Background(), owner, repo, b)
		}
	})

	liveCleanupBranchCreate(t, instance, token, owner, repo, protectedBranch, base)
	createdBranches = append(createdBranches, protectedBranch)
	liveCleanupBranchCreate(t, instance, token, owner, repo, unprotectedBranch, base)
	createdBranches = append(createdBranches, unprotectedBranch)

	t.Run("protected staging ref is retained without WARN", func(t *testing.T) {
		bp, err := fc.ProtectedBranch(ctx, owner, repo, protectedBranch)
		if err != nil || bp.RuleName == "" {
			t.Fatalf("precondition: staging branch must be protected, got rule=%q err=%v", bp.RuleName, err)
		}
		var logBuf bytes.Buffer
		e := New(Config{Owner: owner, Repo: repo, Base: base, StatusCtx: "merge-queue", StagingBranch: "mq/" + base + "/staging"}, fc, nil)
		e.logger = slog.New(slog.NewTextHandler(&logBuf, nil))
		a := &activeBatch{prs: []forge.PullRequest{{Number: 1}}, stagingBranch: protectedBranch, stagingSHA: "sha"}
		e.active = []*activeBatch{a}

		e.cleanupBatch(ctx, a)

		if len(e.active) != 0 {
			t.Fatalf("active batches = %d, want 0", len(e.active))
		}
		if s := logBuf.String(); strings.Contains(s, "failed to delete staging branch") {
			t.Fatalf("cleanup logged failed branch deletion on protected ref: %s", s)
		}
		if s := logBuf.String(); strings.Contains(s, "skipping staging branch deletion without protection state") {
			t.Fatalf("cleanup could not read protection state: %s", s)
		}
		if code := liveCleanupHTTP(t, http.MethodGet, instance+"/api/v1/repos/"+owner+"/"+repo+"/branches/"+url.PathEscape(protectedBranch), token, nil); code != http.StatusOK {
			t.Fatalf("protected staging branch GET status = %d, want 200 (retained)", code)
		}
	})

	t.Run("unprotected staging ref is deleted", func(t *testing.T) {
		bp, err := fc.ProtectedBranch(ctx, owner, repo, unprotectedBranch)
		if err != nil {
			t.Fatalf("ProtectedBranch(%s): %v", unprotectedBranch, err)
		}
		if bp.RuleName != "" {
			t.Fatalf("precondition: cleanup branch %s must not be protected, matched rule %q", unprotectedBranch, bp.RuleName)
		}
		var logBuf bytes.Buffer
		e := New(Config{Owner: owner, Repo: repo, Base: base, StatusCtx: "merge-queue", StagingBranch: "mq/" + base + "/staging"}, fc, nil)
		e.logger = slog.New(slog.NewTextHandler(&logBuf, nil))
		a := &activeBatch{prs: []forge.PullRequest{{Number: 1}}, stagingBranch: unprotectedBranch, stagingSHA: "sha"}
		e.active = []*activeBatch{a}

		e.cleanupBatch(ctx, a)

		if len(e.active) != 0 {
			t.Fatalf("active batches = %d, want 0", len(e.active))
		}
		if code := liveCleanupHTTP(t, http.MethodGet, instance+"/api/v1/repos/"+owner+"/"+repo+"/branches/"+url.PathEscape(unprotectedBranch), token, nil); code != http.StatusNotFound {
			t.Fatalf("unprotected staging branch GET status = %d, want 404 (deleted)", code)
		}
	})
}

func liveCleanupEnv(t *testing.T, name string) string {
	t.Helper()
	v := os.Getenv(name)
	if v == "" {
		t.Fatalf("%s is required when SHUNT_FORGE_INTEGRATION=1", name)
	}
	return v
}

func envOrDefaultCleanup(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

func liveCleanupBranchCreate(t *testing.T, instance, token, owner, repo, branch, base string) {
	t.Helper()
	body := map[string]string{"new_branch_name": branch, "old_branch_name": base}
	code := liveCleanupHTTP(t, http.MethodPost, instance+"/api/v1/repos/"+owner+"/"+repo+"/branches", token, body)
	if code != http.StatusCreated && code != http.StatusOK {
		t.Fatalf("create branch %s returned %d, want 201", branch, code)
	}
}

func liveCleanupQuietDelete(rawURL, token string) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, rawURL, nil)
	if err != nil {
		return
	}
	req.Header.Set("Authorization", "token "+token)
	resp, err := (&http.Client{Timeout: 20 * time.Second}).Do(req)
	if err != nil {
		return
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
}

func liveCleanupHTTP(t *testing.T, method, rawURL, token string, body any) int {
	t.Helper()
	var rdr io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		rdr = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, rawURL, rdr)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Authorization", "token "+token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, rawURL, err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
}
