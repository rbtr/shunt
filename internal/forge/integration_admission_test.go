package forge

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"
)

// TestForgeAdmissionIntegration exercises the admission-gate client calls
// against a real forge on a disposable repository. Unlike mock-driven tests, it
// catches endpoint mismatches (such as a 404 branch protection path parsed as a
// branch name) and response-shape differences on real releases.
func TestForgeAdmissionIntegration(t *testing.T) {
	if os.Getenv("SHUNT_FORGE_INTEGRATION") != "1" || os.Getenv("SHUNT_FORGE_LIVE_WRITE") != "1" {
		t.Skip("set SHUNT_FORGE_INTEGRATION=1 and SHUNT_FORGE_LIVE_WRITE=1 against a disposable repo to run live write integration tests")
	}
	cfg := requireForgeIntegrationConfig(t)
	client := New(cfg.instance, cfg.token)
	ctx := context.Background()
	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)

	t.Run("ProtectedBranch returns rule, review and status check fields", func(t *testing.T) {
		rule := "it-bp-" + suffix
		statusContexts := []string{"ci / unit (pull_request)", "ci / lint (pull_request)", "merge-queue"}
		body := map[string]any{
			"rule_name":                 rule,
			"enable_status_check":       true,
			"status_check_contexts":     statusContexts,
			"required_approvals":        2,
			"block_on_rejected_reviews": true,
		}
		if err := client.do(ctx, http.MethodPost, fmt.Sprintf("/repos/%s/branch_protections", repoPath(cfg.owner, cfg.repo)), body, nil); err != nil {
			t.Fatalf("create branch protection rule: %v", err)
		}
		t.Cleanup(func() {
			p := fmt.Sprintf("/repos/%s/branch_protections/%s", repoPath(cfg.owner, cfg.repo), url.PathEscape(rule))
			if err := client.do(ctx, http.MethodDelete, p, nil, nil); err != nil {
				t.Errorf("cleanup branch protection rule %s: %v", rule, err)
			}
		})

		p, err := client.ProtectedBranch(ctx, cfg.owner, cfg.repo, rule)
		if err != nil {
			t.Fatalf("ProtectedBranch(%s): %v", rule, err)
		}
		if p.RuleName != rule {
			t.Fatalf("ProtectedBranch RuleName = %q, want %q (zero value means rule was not read)", p.RuleName, rule)
		}
		if p.RequiredApprovals != 2 || !p.BlockOnRejectedReviews {
			t.Fatalf("review policy = approvals:%d reject:%v, want approvals:2 reject:true", p.RequiredApprovals, p.BlockOnRejectedReviews)
		}
		if !p.EnableStatusCheck || !slices.Equal(p.StatusCheckContexts, statusContexts) {
			t.Fatalf("status check fields = enabled:%v contexts:%v, want enabled contexts %v", p.EnableStatusCheck, p.StatusCheckContexts, statusContexts)
		}

		absent, err := client.ProtectedBranch(ctx, cfg.owner, cfg.repo, "it-absent-"+suffix)
		if err != nil {
			t.Fatalf("ProtectedBranch(absent): %v", err)
		}
		if absent.RuleName != "" || absent.RequiredApprovals != 0 {
			t.Fatalf("unprotected branch returned a rule: %+v", absent)
		}
	})

	t.Run("CommitStatuses returns latest status per context", func(t *testing.T) {
		var br struct {
			Commit struct {
				ID string `json:"id"`
			} `json:"commit"`
		}
		bp := fmt.Sprintf("/repos/%s/branches/%s", repoPath(cfg.owner, cfg.repo), url.PathEscape(cfg.base))
		if err := client.do(ctx, http.MethodGet, bp, nil, &br); err != nil {
			t.Fatalf("read base branch %s: %v", cfg.base, err)
		}
		if br.Commit.ID == "" {
			t.Fatalf("branch %s has empty commit id", cfg.base)
		}
		ctxA := "it-live/unit-" + suffix
		ctxB := "it-live/other-" + suffix
		if err := client.SetCommitStatus(ctx, cfg.owner, cfg.repo, br.Commit.ID, ctxA, "failure", "first attempt failed", ""); err != nil {
			t.Fatalf("post first status: %v", err)
		}
		if err := client.SetCommitStatus(ctx, cfg.owner, cfg.repo, br.Commit.ID, ctxA, "success", "rerun succeeded", ""); err != nil {
			t.Fatalf("post second status: %v", err)
		}
		if err := client.SetCommitStatus(ctx, cfg.owner, cfg.repo, br.Commit.ID, ctxB, "pending", "other context", ""); err != nil {
			t.Fatalf("post other context status: %v", err)
		}

		statuses, err := client.CommitStatuses(ctx, cfg.owner, cfg.repo, br.Commit.ID)
		if err != nil {
			t.Fatalf("CommitStatuses: %v", err)
		}
		byCtx := map[string][]string{}
		for _, s := range statuses {
			byCtx[s.Context] = append(byCtx[s.Context], s.Status)
		}
		if got := byCtx[ctxA]; len(got) != 1 || got[0] != "success" {
			t.Fatalf("statuses for %s = %v, want single latest success", ctxA, got)
		}
		if got := byCtx[ctxB]; len(got) != 1 || got[0] != "pending" {
			t.Fatalf("statuses for %s = %v, want single pending", ctxB, got)
		}
	})
}
