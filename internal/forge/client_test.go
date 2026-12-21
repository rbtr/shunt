package forge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestScheduleAutomergeSendsQueuedMergeRequest(t *testing.T) {
	var got map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v1/repos/o/r/pulls/7/merge" {
			t.Fatalf("unexpected %s %s", r.Method, r.URL.String())
		}
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Fatalf("decode body: %v", err)
		}
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()

	c := New(srv.URL, "token")
	result, err := c.ScheduleAutomerge(context.Background(), "o", "r", 7, "rebase", "abc123")
	if err != nil {
		t.Fatalf("ScheduleAutomerge: %v", err)
	}
	if !result.Eligible {
		t.Fatalf("expected eligible result")
	}
	if got["Do"] != "rebase" || got["head_commit_id"] != "abc123" || got["merge_when_checks_succeed"] != true {
		t.Fatalf("request body = %#v", got)
	}
}

func TestScheduleAutomergeTreatsAlreadyScheduledAsSuccess(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "pull request is already scheduled to auto merge when checks succeed", http.StatusConflict)
	}))
	defer srv.Close()

	c := New(srv.URL, "token")
	result, err := c.ScheduleAutomerge(context.Background(), "o", "r", 7, "rebase", "abc123")
	if err != nil {
		t.Fatalf("ScheduleAutomerge: %v", err)
	}
	if !result.Eligible {
		t.Fatalf("expected eligible result for already-scheduled PR")
	}
}

func TestCancelAutomergeReportsWhetherScheduleExisted(t *testing.T) {
	for _, tc := range []struct {
		name      string
		status    int
		cancelled bool
	}{
		{name: "cancelled", status: http.StatusNoContent, cancelled: true},
		{name: "missing", status: http.StatusNotFound, cancelled: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodDelete || r.URL.Path != "/api/v1/repos/o/r/pulls/7/merge" {
					t.Fatalf("unexpected %s %s", r.Method, r.URL.String())
				}
				w.WriteHeader(tc.status)
			}))
			defer srv.Close()

			c := New(srv.URL, "token")
			cancelled, err := c.CancelAutomerge(context.Background(), "o", "r", 7)
			if err != nil {
				t.Fatalf("CancelAutomerge: %v", err)
			}
			if cancelled != tc.cancelled {
				t.Fatalf("cancelled = %v, want %v", cancelled, tc.cancelled)
			}
		})
	}
}

func TestListReviewsParsesReviewFlags(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/repos/o/r/pulls/7/reviews" {
			t.Fatalf("unexpected %s %s", r.Method, r.URL.String())
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `[{"state":"APPROVED","official":true,"dismissed":false,"stale":true},{"state":"REQUEST_CHANGES","official":true},{"state":"COMMENT","official":false}]`)
	}))
	defer srv.Close()

	c := New(srv.URL, "token")
	reviews, err := c.ListReviews(context.Background(), "o", "r", 7)
	if err != nil {
		t.Fatalf("ListReviews: %v", err)
	}
	if len(reviews) != 3 {
		t.Fatalf("reviews = %d, want 3", len(reviews))
	}
	if reviews[0] != (Review{State: "APPROVED", Official: true, Stale: true}) {
		t.Fatalf("review[0] = %+v", reviews[0])
	}
	if reviews[1] != (Review{State: "REQUEST_CHANGES", Official: true}) {
		t.Fatalf("review[1] = %+v", reviews[1])
	}
}

func TestProtectedBranchMatchesFirstRuleFromListAndFailsClosed(t *testing.T) {
	rules := `[
		{"rule_name":"Main","required_approvals":2,"block_on_rejected_reviews":true,"ignore_stale_approvals":true},
		{"rule_name":"release/*","required_approvals":0},
		{"rule_name":"release/team/*","required_approvals":3}
	]`
	mode := "ok"
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.URL.Path != "/api/v1/repos/o/r/branch_protections" {
			t.Errorf("unexpected path %s", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		if r.URL.RawQuery != "" {
			t.Errorf("unexpected query %q: list endpoint is unpaginated", r.URL.RawQuery)
		}
		w.Header().Set("Content-Type", "application/json")
		if mode == "error" {
			w.WriteHeader(http.StatusForbidden)
			fmt.Fprint(w, `{"message":"forbidden"}`)
			return
		}
		fmt.Fprint(w, rules)
	}))
	defer srv.Close()

	c := New(srv.URL, "token")
	// Plain rule names match case-insensitively.
	p, err := c.ProtectedBranch(context.Background(), "o", "r", "main")
	if err != nil {
		t.Fatalf("ProtectedBranch: %v", err)
	}
	if p.RuleName != "Main" || p.RequiredApprovals != 2 || !p.IgnoreStaleApprovals {
		t.Fatalf("protection = %+v, want plain Main rule via EqualFold", p)
	}

	// 'release/*' does not cross '/': release/team/1.2 must match release/team/*,
	// not the earlier release/* rule.
	p, err = c.ProtectedBranch(context.Background(), "o", "r", "release/team/1.2")
	if err != nil {
		t.Fatalf("ProtectedBranch (nested glob): %v", err)
	}
	if p.RuleName != "release/team/*" || p.RequiredApprovals != 3 {
		t.Fatalf("nested protection = %+v, want release/team/* rule", p)
	}

	// A 403 listing error must fail closed, never read as an unprotected branch.
	mode = "error"
	if _, err := c.ProtectedBranch(context.Background(), "o", "r", "main"); err == nil {
		t.Fatalf("ProtectedBranch (403) returned nil error, want fail-closed error")
	}
}

func TestProtectedBranchNoMatchSingleRequestAndUnsupportedGlobFailsClosed(t *testing.T) {
	calls := 0
	body := "[]"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, body)
	}))
	defer srv.Close()

	var rows []string
	for i := 0; i < 60; i++ {
		rows = append(rows, fmt.Sprintf(`{"rule_name":"other-%d","required_approvals":1}`, i))
	}
	body = "[" + strings.Join(rows, ",") + "]"
	p, err := New(srv.URL, "token").ProtectedBranch(context.Background(), "o", "r", "main")
	if err != nil {
		t.Fatalf("ProtectedBranch (60 non-matching rules): %v", err)
	}
	if calls != 1 {
		t.Fatalf("requests = %d, want exactly 1 (list endpoint is unpaginated)", calls)
	}
	if p.RuleName != "" || p.RequiredApprovals != 0 {
		t.Fatalf("protection (no match) = %+v, want zero value", p)
	}

	body = `[{"rule_name":"main-[0-9]","required_approvals":1}]`
	if _, err := New(srv.URL, "token").ProtectedBranch(context.Background(), "o", "r", "main-1"); err == nil {
		t.Fatalf("character-class rule returned nil error, want fail-closed error")
	}

	body = `[{"rule_name":"release/**","required_approvals":1}]`
	if _, err := New(srv.URL, "token").ProtectedBranch(context.Background(), "o", "r", "release/team/1.2"); err == nil {
		t.Fatalf("'**' super-glob rule returned nil error, want fail-closed error")
	}
}

func TestCommitStatusesPaginatesAndPicksLatestPerContext(t *testing.T) {
	base := time.Date(2026, 7, 17, 10, 0, 0, 0, time.UTC)
	var pages []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/repos/o/r/commits/abc123/statuses" {
			t.Errorf("unexpected path %s", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		pages = append(pages, r.URL.Query().Get("page"))
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("page") == "1" {
			rows := make([]string, 0, 50)
			rows = append(rows, fmt.Sprintf(`{"id":11,"context":"ci / unit","status":"failure","created_at":%q}`, base.Add(time.Minute).Format(time.RFC3339)))
			for i := 0; i < 49; i++ {
				rows = append(rows, fmt.Sprintf(`{"id":%d,"context":"other-%d","status":"success","created_at":%q}`, 20+i, i, base.Format(time.RFC3339)))
			}
			fmt.Fprintf(w, `[%s]`, strings.Join(rows, ","))
			return
		}
		// Higher index wins even if its created_at timestamp is earlier.
		fmt.Fprintf(w, `[{"id":12,"context":"ci / unit","status":"success","created_at":%q}]`, base.Format(time.RFC3339))
	}))
	defer srv.Close()

	c := New(srv.URL, "token")
	statuses, err := c.CommitStatuses(context.Background(), "o", "r", "abc123")
	if err != nil {
		t.Fatalf("CommitStatuses: %v", err)
	}
	if strings.Join(pages, ",") != "1,2" {
		t.Fatalf("pages fetched = %v, want [1 2]", pages)
	}
	if len(statuses) != 50 {
		t.Fatalf("len(statuses) = %d, want 50 distinct contexts", len(statuses))
	}
	for _, s := range statuses {
		if s.Context == "ci / unit" && s.Status != "success" {
			t.Fatalf("ci / unit status = %+v, want highest-index success", s)
		}
	}
}

func TestMatchGlob(t *testing.T) {
	cases := []struct {
		pattern, s string
		want       bool
	}{
		{"ci / unit", "ci / unit", true},
		{"ci / unit", "ci / unit extra", false},
		{"checks / pre-commit *", "checks / pre-commit (pull_request)", true},
		{"checks / pre-commit *", "checks / c4 (pull_request)", false},
		{"*", "checks / c4 (pull_request)", true},
		{"release/*", "release/1.2/notes", true},
		{"ci/*/unit*", "ci/amd64/unit/matrix", true},
		{"a?c", "abc", true},
		{"?", "é", true},
		{"??", "é", false},
		{"a*b*c", "aXbYc", true},
		{"a*b*c", "abcX", false},
	}
	for _, tc := range cases {
		if got := MatchGlob(tc.pattern, tc.s); got != tc.want {
			t.Errorf("MatchGlob(%q, %q) = %v, want %v", tc.pattern, tc.s, got, tc.want)
		}
	}
}

func TestAutomergeStatePaginatesTimeline(t *testing.T) {
	scheduledAt := time.Date(2026, 7, 17, 10, 0, 0, 0, time.UTC)
	cancelledAt := scheduledAt.Add(time.Minute)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/repos/o/r/issues/7/timeline" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		if got := r.URL.Query().Get("limit"); got != "50" {
			t.Fatalf("limit = %q, want 50", got)
		}
		switch r.URL.Query().Get("page") {
		case "1":
			comments := make([]timelineComment, issuePageLimit)
			comments[0] = timelineComment{ID: 1, Type: "pull_scheduled_merge", CreatedAt: scheduledAt}
			if err := json.NewEncoder(w).Encode(comments); err != nil {
				t.Fatal(err)
			}
		case "2":
			if err := json.NewEncoder(w).Encode([]timelineComment{{
				ID:        51,
				Type:      "pull_cancel_scheduled_merge",
				CreatedAt: cancelledAt,
			}}); err != nil {
				t.Fatal(err)
			}
		case "3":
			if err := json.NewEncoder(w).Encode([]timelineComment{}); err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatalf("unexpected page %q", r.URL.Query().Get("page"))
		}
	}))
	defer srv.Close()

	c := New(srv.URL, "token")
	state, err := c.AutomergeState(context.Background(), "o", "r", 7)
	if err != nil {
		t.Fatalf("AutomergeState: %v", err)
	}
	if state.Scheduled || !state.UpdatedAt.Equal(cancelledAt) {
		t.Fatalf("state = %#v, want latest cancellation", state)
	}
}

// Forgejo filters a timeline page after paging, so page 1 of a long timeline can hold
// fewer than limit entries while the schedule sits on page 2 (zeta-reticuli/platform#1195:
// 49 entries on page 1, its pull_scheduled_merge on page 2).
func TestAutomergeStateReadsPastShortTimelinePage(t *testing.T) {
	scheduledAt := time.Date(2026, 12, 20, 19, 25, 0, 0, time.UTC)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var comments []timelineComment
		switch r.URL.Query().Get("page") {
		case "1":
			comments = make([]timelineComment, issuePageLimit-1)
			for i := range comments {
				comments[i] = timelineComment{ID: int64(i + 1), Type: "comment"}
			}
		case "2":
			comments = []timelineComment{{ID: 62, Type: "pull_scheduled_merge", CreatedAt: scheduledAt}}
		case "3":
			comments = []timelineComment{}
		default:
			t.Fatalf("unexpected page %q", r.URL.Query().Get("page"))
		}
		if err := json.NewEncoder(w).Encode(comments); err != nil {
			t.Fatal(err)
		}
	}))
	defer srv.Close()

	state, err := New(srv.URL, "token").AutomergeState(context.Background(), "o", "r", 7)
	if err != nil {
		t.Fatalf("AutomergeState: %v", err)
	}
	if !state.Scheduled || !state.UpdatedAt.Equal(scheduledAt) {
		t.Fatalf("state = %#v, want the schedule on page 2", state)
	}
}

func TestLatestCommitStatusPaginates(t *testing.T) {
	wantTime := time.Date(2026, 7, 17, 10, 0, 0, 0, time.UTC)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/repos/o/r/commits/abc123/statuses" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		switch r.URL.Query().Get("page") {
		case "1":
			statuses := make([]CommitStatus, issuePageLimit)
			for i := range statuses {
				statuses[i] = CommitStatus{ID: int64(i + 1), Context: "other"}
			}
			if err := json.NewEncoder(w).Encode(statuses); err != nil {
				t.Fatal(err)
			}
		case "2":
			if err := json.NewEncoder(w).Encode([]CommitStatus{{
				ID:          51,
				Status:      "error",
				Description: "merge queue: PR rejected",
				Context:     "merge-queue",
				CreatedAt:   wantTime,
			}}); err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatalf("unexpected page %q", r.URL.Query().Get("page"))
		}
	}))
	defer srv.Close()

	c := New(srv.URL, "token")
	status, ok, err := c.LatestCommitStatus(context.Background(), "o", "r", "abc123", "merge-queue")
	if err != nil {
		t.Fatalf("LatestCommitStatus: %v", err)
	}
	if !ok || status.Status != "error" || !status.CreatedAt.Equal(wantTime) {
		t.Fatalf("status = %#v, ok = %v", status, ok)
	}
}

func TestReadFileUsesRawEndpointAndRef(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("method = %s, want GET", r.Method)
		}
		if r.URL.Path != "/api/v1/repos/o/r/raw/.shunt.yml" {
			t.Errorf("path = %s, want /api/v1/repos/o/r/raw/.shunt.yml", r.URL.Path)
		}
		if got := r.URL.Query().Get("ref"); got != "main" {
			t.Errorf("ref = %q, want main", got)
		}
		_, _ = w.Write([]byte("max_batch: 3\n"))
	}))
	defer srv.Close()

	c := New(srv.URL, "token")
	got, err := c.ReadFile(context.Background(), "o", "r", "main", ".shunt.yml")
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if string(got) != "max_batch: 3\n" {
		t.Fatalf("ReadFile = %q", got)
	}
}

func TestReadFileReturnsErrNotFound(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	defer srv.Close()

	c := New(srv.URL, "token")
	_, err := c.ReadFile(context.Background(), "o", "r", "main", ".shunt.yml")
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("ReadFile error = %v, want ErrNotFound", err)
	}
}

func TestUpsertCommentCreatesWhenMarkerIsMissing(t *testing.T) {
	var posted map[string]string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/repos/o/r/issues/7/comments":
			if got := r.URL.Query().Get("limit"); got != "50" {
				t.Errorf("limit = %q, want 50", got)
			}
			_, _ = w.Write([]byte(`[]`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/repos/o/r/issues/7/comments":
			if err := json.NewDecoder(r.Body).Decode(&posted); err != nil {
				t.Errorf("decode body: %v", err)
			}
			w.WriteHeader(http.StatusCreated)
		default:
			t.Fatalf("unexpected %s %s", r.Method, r.URL.String())
		}
	}))
	defer srv.Close()

	c := New(srv.URL, "token")
	if err := c.UpsertComment(context.Background(), "o", "r", 7, "<!-- marker -->", "mq-bot", "<!-- marker -->\nbody"); err != nil {
		t.Fatalf("UpsertComment: %v", err)
	}
	if got := posted["body"]; got != "<!-- marker -->\nbody" {
		t.Fatalf("posted body = %q", got)
	}
}

func TestUpsertCommentEditsExistingBotComment(t *testing.T) {
	var patched map[string]string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/repos/o/r/issues/7/comments":
			_, _ = w.Write([]byte(`[{"id":42,"body":"<!-- marker --> old","user":{"username":"mq-bot"}}]`))
		case r.Method == http.MethodPatch && r.URL.Path == "/api/v1/repos/o/r/issues/comments/42":
			if err := json.NewDecoder(r.Body).Decode(&patched); err != nil {
				t.Errorf("decode body: %v", err)
			}
			w.WriteHeader(http.StatusOK)
		default:
			t.Fatalf("unexpected %s %s", r.Method, r.URL.String())
		}
	}))
	defer srv.Close()

	c := New(srv.URL, "token")
	if err := c.UpsertComment(context.Background(), "o", "r", 7, "<!-- marker -->", "mq-bot", "<!-- marker --> new"); err != nil {
		t.Fatalf("UpsertComment: %v", err)
	}
	if got := patched["body"]; got != "<!-- marker --> new" {
		t.Fatalf("patched body = %q", got)
	}
}

func TestUpsertCommentDoesNotEditAnotherUsersMarker(t *testing.T) {
	var sawPatch bool
	var posted map[string]string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/repos/o/r/issues/7/comments":
			_, _ = w.Write([]byte(`[{"id":42,"body":"<!-- marker --> old","user":{"username":"someone-else"}}]`))
		case r.Method == http.MethodPatch && strings.Contains(r.URL.Path, "/issues/comments/42"):
			sawPatch = true
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/repos/o/r/issues/7/comments":
			if err := json.NewDecoder(r.Body).Decode(&posted); err != nil {
				t.Errorf("decode body: %v", err)
			}
			w.WriteHeader(http.StatusCreated)
		default:
			t.Fatalf("unexpected %s %s", r.Method, r.URL.String())
		}
	}))
	defer srv.Close()

	c := New(srv.URL, "token")
	if err := c.UpsertComment(context.Background(), "o", "r", 7, "<!-- marker -->", "mq-bot", "<!-- marker --> new"); err != nil {
		t.Fatalf("UpsertComment: %v", err)
	}
	if sawPatch {
		t.Fatal("UpsertComment patched another user's marker comment")
	}
	if got := posted["body"]; got != "<!-- marker --> new" {
		t.Fatalf("posted body = %q", got)
	}
}

func TestUpsertCommentFindsMarkerOnLaterPage(t *testing.T) {
	var patched map[string]string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/repos/o/r/issues/7/comments":
			switch r.URL.Query().Get("page") {
			case "1":
				comments := make([]IssueComment, issuePageLimit)
				for i := range comments {
					comments[i].ID = int64(i + 1)
					comments[i].Body = "unrelated"
				}
				if err := json.NewEncoder(w).Encode(comments); err != nil {
					t.Fatal(err)
				}
			case "2":
				_, _ = w.Write([]byte(`[{"id":99,"body":"<!-- marker --> old","user":{"username":"mq-bot"}}]`))
			default:
				t.Fatalf("unexpected page %q", r.URL.Query().Get("page"))
			}
		case r.Method == http.MethodPatch && r.URL.Path == "/api/v1/repos/o/r/issues/comments/99":
			if err := json.NewDecoder(r.Body).Decode(&patched); err != nil {
				t.Fatalf("decode body: %v", err)
			}
			w.WriteHeader(http.StatusOK)
		default:
			t.Fatalf("unexpected %s %s", r.Method, r.URL.String())
		}
	}))
	defer srv.Close()

	c := New(srv.URL, "token")
	if err := c.UpsertComment(context.Background(), "o", "r", 7, "<!-- marker -->", "mq-bot", "<!-- marker --> new"); err != nil {
		t.Fatalf("UpsertComment: %v", err)
	}
	if got := patched["body"]; got != "<!-- marker --> new" {
		t.Fatalf("patched body = %q", got)
	}
}

func TestRunStatusAggregatesNewestMatchingTaskRun(t *testing.T) {
	payload := tasksResponse{WorkflowRuns: []workflowTask{
		{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 8, WorkflowID: "ci.yaml", Status: "running"},
		{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 8, WorkflowID: "ci.yaml", Status: "success"},
		{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 8, WorkflowID: "ci.yaml", Status: "success"},
		{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 7, WorkflowID: "ci.yaml", Status: "success"},
	}}
	c := newRunStatusTestClient(t, payload)

	status, err := c.RunStatus(context.Background(), "o", "r", "sha", "mq/main/staging")
	if err != nil {
		t.Fatal(err)
	}
	if status != "running" {
		t.Fatalf("RunStatus = %q, want running", status)
	}
}

func TestRunStatusFailsIfAnyNewestMatchingTaskFails(t *testing.T) {
	payload := tasksResponse{WorkflowRuns: []workflowTask{
		{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 8, WorkflowID: "ci.yaml", Status: "running"},
		{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 8, WorkflowID: "ci.yaml", Status: "failure"},
		{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 7, WorkflowID: "ci.yaml", Status: "success"},
	}}
	c := newRunStatusTestClient(t, payload)

	status, err := c.RunStatus(context.Background(), "o", "r", "sha", "mq/main/staging")
	if err != nil {
		t.Fatal(err)
	}
	if status != "failure" {
		t.Fatalf("RunStatus = %q, want failure", status)
	}
}

func TestRunStatusSucceedsWhenNewestMatchingTasksAreTerminalGreen(t *testing.T) {
	payload := tasksResponse{WorkflowRuns: []workflowTask{
		{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 8, WorkflowID: "ci.yaml", Status: "skipped"},
		{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 8, WorkflowID: "ci.yaml", Status: "success"},
		{HeadSHA: "other", HeadBranch: "mq/main/staging", RunNumber: 9, WorkflowID: "ci.yaml", Status: "running"},
	}}
	c := newRunStatusTestClient(t, payload)

	status, err := c.RunStatus(context.Background(), "o", "r", "sha", "mq/main/staging")
	if err != nil {
		t.Fatal(err)
	}
	if status != "success" {
		t.Fatalf("RunStatus = %q, want success", status)
	}
}

func TestRunStatusUsesRunAggregateBeforeMaterializedTaskRows(t *testing.T) {
	c := newRunStatusDualEndpointClient(t,
		runsResponse{WorkflowRuns: []workflowRun{
			{CommitSHA: "sha", PrettyRef: "mq/main/staging", IndexInRepo: 8, WorkflowID: "ci.yaml", Status: "running"},
		}},
		tasksResponse{WorkflowRuns: []workflowTask{
			{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 8, WorkflowID: "ci.yaml", Status: "success"},
			{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 8, WorkflowID: "ci.yaml", Status: "success"},
		}},
	)

	status, err := c.RunStatus(context.Background(), "o", "r", "sha", "mq/main/staging")
	if err != nil {
		t.Fatal(err)
	}
	if status != "running" {
		t.Fatalf("RunStatus = %q, want running", status)
	}
}

func TestRunStatusWaitsWhenRunEndpointHasNoMatchingRun(t *testing.T) {
	c := newRunStatusDualEndpointClient(t,
		runsResponse{WorkflowRuns: []workflowRun{
			{CommitSHA: "other", PrettyRef: "mq/main/staging", IndexInRepo: 9, WorkflowID: "ci.yaml", Status: "success"},
		}},
		tasksResponse{WorkflowRuns: []workflowTask{
			{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 8, WorkflowID: "ci.yaml", Status: "success"},
		}},
	)

	status, err := c.RunStatus(context.Background(), "o", "r", "sha", "mq/main/staging")
	if err != nil {
		t.Fatal(err)
	}
	if status != "" {
		t.Fatalf("RunStatus = %q, want wait/unknown", status)
	}
}

func TestRunStatusReadsPaginatedRuns(t *testing.T) {
	firstPage := make([]workflowRun, runPageLimit)
	for i := range firstPage {
		firstPage[i] = workflowRun{CommitSHA: "other", PrettyRef: "mq/main/staging", IndexInRepo: i + 1, WorkflowID: "ci.yaml", Status: "success"}
	}
	c := newRunStatusPagedDualEndpointClient(t,
		[]runsResponse{
			{WorkflowRuns: firstPage},
			{WorkflowRuns: []workflowRun{
				{CommitSHA: "sha", PrettyRef: "mq/main/staging", IndexInRepo: runPageLimit + 1, WorkflowID: "ci.yaml", Status: "running"},
			}},
		},
		tasksResponse{WorkflowRuns: []workflowTask{
			{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 8, WorkflowID: "ci.yaml", Status: "success"},
		}},
	)

	status, err := c.RunStatus(context.Background(), "o", "r", "sha", "mq/main/staging")
	if err != nil {
		t.Fatal(err)
	}
	if status != "running" {
		t.Fatalf("RunStatus = %q, want running from paginated run", status)
	}
}

func TestRunStatusReadsPaginatedTasks(t *testing.T) {
	firstPage := make([]workflowTask, taskPageLimit)
	for i := range firstPage {
		firstPage[i] = workflowTask{HeadSHA: "other", HeadBranch: "mq/main/staging", RunNumber: 9, WorkflowID: "ci.yaml", Status: "success"}
	}
	c := newRunStatusPagedTestClient(t,
		tasksResponse{WorkflowRuns: firstPage},
		tasksResponse{WorkflowRuns: []workflowTask{
			{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 8, WorkflowID: "ci.yaml", Status: "success"},
		}},
	)

	status, err := c.RunStatus(context.Background(), "o", "r", "sha", "mq/main/staging")
	if err != nil {
		t.Fatal(err)
	}
	if status != "success" {
		t.Fatalf("RunStatus = %q, want success", status)
	}
}

func TestRunTargetURLReturnsNewestMatchingHTMLURL(t *testing.T) {
	payload := tasksResponse{WorkflowRuns: []workflowTask{
		{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 8, WorkflowID: "ci.yaml", Status: "success", HTMLURL: "https://forge/o/r/actions/runs/8"},
		{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 7, WorkflowID: "ci.yaml", Status: "success", HTMLURL: "https://forge/o/r/actions/runs/7"},
		{HeadSHA: "other", HeadBranch: "mq/main/staging", RunNumber: 9, WorkflowID: "ci.yaml", Status: "success", HTMLURL: "https://forge/o/r/actions/runs/9"},
	}}
	c := newRunStatusTestClient(t, payload)

	u, err := c.RunTargetURL(context.Background(), "o", "r", "sha", "mq/main/staging")
	if err != nil {
		t.Fatal(err)
	}
	if u != "https://forge/o/r/actions/runs/8" {
		t.Fatalf("RunTargetURL = %q, want newest matching run URL", u)
	}
}

func TestRunTargetURLUsesRunAggregateURL(t *testing.T) {
	c := newRunStatusDualEndpointClient(t,
		runsResponse{WorkflowRuns: []workflowRun{
			{CommitSHA: "sha", PrettyRef: "mq/main/staging", IndexInRepo: 8, WorkflowID: "ci.yaml", Status: "success", HTMLURL: "https://forge/o/r/actions/runs/8"},
		}},
		tasksResponse{WorkflowRuns: []workflowTask{
			{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 8, WorkflowID: "ci.yaml", Status: "success", HTMLURL: "https://forge/o/r/actions/tasks/8"},
		}},
	)

	u, err := c.RunTargetURL(context.Background(), "o", "r", "sha", "mq/main/staging")
	if err != nil {
		t.Fatal(err)
	}
	if u != "https://forge/o/r/actions/runs/8" {
		t.Fatalf("RunTargetURL = %q, want run aggregate URL", u)
	}
}

func TestRunTargetURLFallsBackToTargetURL(t *testing.T) {
	payload := tasksResponse{WorkflowRuns: []workflowTask{
		{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 8, WorkflowID: "ci.yaml", Status: "success", TargetURL: "https://forge/o/r/actions/runs/8"},
	}}
	c := newRunStatusTestClient(t, payload)

	u, err := c.RunTargetURL(context.Background(), "o", "r", "sha", "mq/main/staging")
	if err != nil {
		t.Fatal(err)
	}
	if u != "https://forge/o/r/actions/runs/8" {
		t.Fatalf("RunTargetURL = %q, want target URL", u)
	}
}

func newRunStatusTestClient(t *testing.T, payload tasksResponse) *Client {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/repos/o/r/actions/runs" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.URL.Path != "/api/v1/repos/o/r/actions/tasks" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		if err := json.NewEncoder(w).Encode(payload); err != nil {
			t.Fatal(err)
		}
	}))
	t.Cleanup(srv.Close)
	return New(srv.URL, "token")
}

func newRunStatusDualEndpointClient(t *testing.T, runs runsResponse, tasks tasksResponse) *Client {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/repos/o/r/actions/runs":
			if err := json.NewEncoder(w).Encode(runs); err != nil {
				t.Fatal(err)
			}
		case "/api/v1/repos/o/r/actions/tasks":
			if err := json.NewEncoder(w).Encode(tasks); err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
	}))
	t.Cleanup(srv.Close)
	return New(srv.URL, "token")
}

func newRunStatusPagedDualEndpointClient(t *testing.T, runs []runsResponse, tasks tasksResponse) *Client {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/repos/o/r/actions/runs":
			page := r.URL.Query().Get("page")
			if page == "" {
				page = "1"
			}
			pageNum, err := strconv.Atoi(page)
			if err != nil {
				t.Fatalf("invalid page %q", page)
			}
			idx := pageNum - 1
			if idx < 0 || idx >= len(runs) {
				if err := json.NewEncoder(w).Encode(runsResponse{}); err != nil {
					t.Fatal(err)
				}
				return
			}
			if err := json.NewEncoder(w).Encode(runs[idx]); err != nil {
				t.Fatal(err)
			}
		case "/api/v1/repos/o/r/actions/tasks":
			if err := json.NewEncoder(w).Encode(tasks); err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
	}))
	t.Cleanup(srv.Close)
	return New(srv.URL, "token")
}

func newRunStatusPagedTestClient(t *testing.T, pages ...tasksResponse) *Client {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/repos/o/r/actions/runs" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.URL.Path != "/api/v1/repos/o/r/actions/tasks" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		page := r.URL.Query().Get("page")
		index := 0
		if page == "2" {
			index = 1
		}
		if index >= len(pages) {
			t.Fatalf("unexpected page %s", page)
		}
		if err := json.NewEncoder(w).Encode(pages[index]); err != nil {
			t.Fatal(err)
		}
	}))
	t.Cleanup(srv.Close)
	return New(srv.URL, "token")
}

func TestRunStatusAsksForTheCommitsRunsOnly(t *testing.T) {
	requests := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/repos/o/r/actions/runs" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		requests++
		if got := r.URL.Query().Get("head_sha"); got != "sha" {
			t.Fatalf("head_sha = %q, want sha", got)
		}
		_ = json.NewEncoder(w).Encode(runsResponse{WorkflowRuns: []workflowRun{
			{CommitSHA: "sha", PrettyRef: "mq/main/staging", IndexInRepo: 8, WorkflowID: "ci.yaml", Status: "success"},
			{CommitSHA: "sha", PrettyRef: "mq/main/staging", IndexInRepo: 7, WorkflowID: "ci.yaml", Status: "failure"},
		}})
	}))
	t.Cleanup(srv.Close)
	c := New(srv.URL, "token")

	status, err := c.RunStatus(context.Background(), "o", "r", "sha", "mq/main/staging")
	if err != nil {
		t.Fatal(err)
	}
	if status != "success" || requests != 1 {
		t.Fatalf("RunStatus = %q after %d requests, want success after 1", status, requests)
	}
}

func TestRunStatusWalksAllRunsWhenTheForgeIgnoresTheFilter(t *testing.T) {
	var pages []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		pages = append(pages, r.URL.RawQuery)
		runs := []workflowRun{{CommitSHA: "other", PrettyRef: "mq/main/staging", IndexInRepo: 9, Status: "running"}}
		if r.URL.Query().Get("page") == "1" {
			runs = append(runs, workflowRun{CommitSHA: "sha", PrettyRef: "mq/main/staging", IndexInRepo: 8, Status: "success"})
		}
		_ = json.NewEncoder(w).Encode(runsResponse{WorkflowRuns: runs})
	}))
	t.Cleanup(srv.Close)
	c := New(srv.URL, "token")

	status, err := c.RunStatus(context.Background(), "o", "r", "sha", "mq/main/staging")
	if err != nil {
		t.Fatal(err)
	}
	if status != "success" || len(pages) != 2 {
		t.Fatalf("RunStatus = %q after requests %v, want success after the filtered try and one page", status, pages)
	}
}
