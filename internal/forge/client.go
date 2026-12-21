// Package forge is a minimal Forgejo (Gitea-compatible) API client covering
// exactly what the merge queue needs: discovering auto-merge PRs, driving the
// required status check, merging, and reading gate-CI results.
package forge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strings"
	"time"
)

var (
	ErrNotFound    = errors.New("forge: not found")
	ErrUnavailable = errors.New("forge: unavailable")
	ErrRateLimited = errors.New("forge: rate limited")
)

// UnavailableError reports that the client is temporarily quieting requests
// after an outage or rate-limit response.
type UnavailableError struct {
	Cause   error
	RetryAt time.Time
}

func (e *UnavailableError) Error() string {
	if e.RetryAt.IsZero() {
		return ErrUnavailable.Error()
	}
	return fmt.Sprintf("%s until %s", ErrUnavailable, e.RetryAt.Format(time.RFC3339Nano))
}

func (e *UnavailableError) Unwrap() []error {
	if e.Cause == nil {
		return []error{ErrUnavailable}
	}
	return []error{ErrUnavailable, e.Cause}
}

// Config controls process-wide request limiting and per-client resilience.
type Config struct {
	RatePerSecond float64
	RateBurst     int
	RetryInitial  time.Duration
	RetryMax      time.Duration
	RetryAttempts int
	OutageInitial time.Duration
	OutageMax     time.Duration
}

// DefaultConfig returns the forge client runtime defaults.
func DefaultConfig() Config {
	return Config{
		RatePerSecond: 2,
		RateBurst:     4,
		RetryInitial:  250 * time.Millisecond,
		RetryMax:      2 * time.Second,
		RetryAttempts: 3,
		OutageInitial: 15 * time.Second,
		OutageMax:     5 * time.Minute,
	}
}

// Validate reports whether c has usable resilience settings.
func (c Config) Validate() error {
	if c.RatePerSecond <= 0 || math.IsNaN(c.RatePerSecond) || math.IsInf(c.RatePerSecond, 0) {
		return errors.New("forge rate per second must be positive")
	}
	if c.RateBurst < 1 {
		return errors.New("forge rate burst must be at least one")
	}
	if c.RetryInitial <= 0 || c.RetryMax <= 0 || c.RetryInitial > c.RetryMax {
		return errors.New("forge retry durations must be positive and ordered")
	}
	if c.RetryAttempts < 0 {
		return errors.New("forge retry attempts must not be negative")
	}
	if c.OutageInitial <= 0 || c.OutageMax <= 0 || c.OutageInitial > c.OutageMax {
		return errors.New("forge outage durations must be positive and ordered")
	}
	return nil
}

type Client struct {
	apiBase      string
	instanceBase string
	token        string
	http         *http.Client
	cfg          Config
	limiter      *tokenBucket
	outage       outageCircuit
}

func New(instanceURL, token string) *Client {
	return newClient(instanceURL, token, DefaultConfig())
}

// NewWithConfig creates a client with cfg.
func NewWithConfig(instanceURL, token string, cfg Config) (*Client, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return newClient(instanceURL, token, cfg), nil
}

func newClient(instanceURL, token string, cfg Config) *Client {
	instanceBase := strings.TrimRight(instanceURL, "/")
	return &Client{
		apiBase:      instanceBase + "/api/v1",
		instanceBase: instanceBase,
		token:        token,
		http:         &http.Client{Timeout: 30 * time.Second},
		cfg:          cfg,
		limiter:      sharedLimiter(cfg),
		outage: outageCircuit{
			backoff: cfg.OutageInitial,
		},
	}
}

type PullRequest struct {
	Number int    `json:"number"`
	Title  string `json:"title"`
	State  string `json:"state"`
	Merged bool   `json:"merged"`
	Head   struct {
		Sha string `json:"sha"`
		Ref string `json:"ref"`
	} `json:"head"`
	Base struct {
		Ref string `json:"ref"`
	} `json:"base"`
}

type IssueComment struct {
	ID   int64  `json:"id"`
	Body string `json:"body"`
	User struct {
		UserName  string `json:"username"`
		Login     string `json:"login"`
		LoginName string `json:"login_name"`
	} `json:"user"`
}

type AutomergeState struct {
	Scheduled bool
	UpdatedAt time.Time
}

// Review is the subset of a pull-request review that shunt's admission gate
// needs. Official is computed by Forgejo (reviewer in the approvals whitelist
// or with write access when no rule exists); Stale marks a review made before
// the head commit changed; Dismissed means an admin dismissed it.
type Review struct {
	State     string `json:"state"` // APPROVED | REQUEST_CHANGES | REQUEST_REVIEW | COMMENT | PENDING
	Official  bool   `json:"official"`
	Dismissed bool   `json:"dismissed"`
	Stale     bool   `json:"stale"`
}

// ScheduleAutomergeResult captures the outcome of a ScheduleAutomerge attempt.
type ScheduleAutomergeResult struct {
	// Eligible is true when Forgejo accepted the schedule request.
	// false means Forgejo rejected it (e.g., missing approvals, conflicts).
	Eligible bool
}

type CommitStatus struct {
	ID          int64     `json:"id"`
	Status      string    `json:"status"`
	Description string    `json:"description"`
	Context     string    `json:"context"`
	CreatedAt   time.Time `json:"created_at"`
}

type timelineComment struct {
	ID        int64     `json:"id"`
	Type      string    `json:"type"`
	CreatedAt time.Time `json:"created_at"`
}

type workflowTask struct {
	HeadSHA    string `json:"head_sha"`
	HeadBranch string `json:"head_branch"`
	RunNumber  int    `json:"run_number"`
	WorkflowID string `json:"workflow_id"`
	Status     string `json:"status"`
	Event      string `json:"event"`
	HTMLURL    string `json:"html_url"`
	TargetURL  string `json:"target_url"`
}

type tasksResponse struct {
	WorkflowRuns []workflowTask `json:"workflow_runs"`
}

type workflowRun struct {
	CommitSHA   string `json:"commit_sha"`
	PrettyRef   string `json:"prettyref"`
	IndexInRepo int    `json:"index_in_repo"`
	WorkflowID  string `json:"workflow_id"`
	Status      string `json:"status"`
	HTMLURL     string `json:"html_url"`
}

type runsResponse struct {
	WorkflowRuns []workflowRun `json:"workflow_runs"`
}

const taskPageLimit = 100
const runPageLimit = 50
const issuePageLimit = 50

func (c *Client) do(ctx context.Context, method, path string, body, out any) error {
	data, _, err := c.request(ctx, method, path, body)
	if err != nil {
		return err
	}
	if out != nil && len(data) > 0 {
		return json.Unmarshal(data, out)
	}
	return nil
}

func (c *Client) doRaw(ctx context.Context, method, path string, body any) ([]byte, error) {
	data, status, err := c.request(ctx, method, path, body)
	if status == http.StatusNotFound {
		return nil, fmt.Errorf("%w: %s %s", ErrNotFound, method, path)
	}
	if err != nil {
		return nil, err
	}
	return data, nil
}

// ListOpenPRs returns open PRs, optionally filtered to those targeting base.
func (c *Client) ListOpenPRs(ctx context.Context, owner, repo, base string) ([]PullRequest, error) {
	// Every page: a repository with more open pull requests than one page holds
	// would otherwise leave the rest unseen, scheduled or not. Forgejo filters the
	// pull list in its query, before paging, so a short page is the last one.
	var prs []PullRequest
	for page := 1; ; page++ {
		var batch []PullRequest
		path := fmt.Sprintf("/repos/%s/pulls?state=open&limit=%d&page=%d", repoPath(owner, repo), issuePageLimit, page)
		if err := c.do(ctx, http.MethodGet, path, nil, &batch); err != nil {
			return nil, err
		}
		prs = append(prs, batch...)
		if len(batch) < issuePageLimit {
			break
		}
	}
	if base == "" {
		return prs, nil
	}
	var out []PullRequest
	for _, p := range prs {
		if p.Base.Ref == base {
			out = append(out, p)
		}
	}
	return out, nil
}

// GetPR fetches a single pull request.
func (c *Client) GetPR(ctx context.Context, owner, repo string, index int) (PullRequest, error) {
	var pr PullRequest
	err := c.do(ctx, http.MethodGet, fmt.Sprintf("/repos/%s/pulls/%d", repoPath(owner, repo), index), nil, &pr)
	return pr, err
}

func (c *Client) ReadFile(ctx context.Context, owner, repo, ref, path string) ([]byte, error) {
	u := fmt.Sprintf("/repos/%s/raw/%s", repoPath(owner, repo), url.PathEscape(path))
	if ref != "" {
		u += "?ref=" + url.QueryEscape(ref)
	}
	return c.doRaw(ctx, http.MethodGet, u, nil)
}

// AutomergeState returns the latest scheduled-auto-merge transition recorded in
// the PR timeline. Forgejo does not expose the live state on the PR object.
func (c *Client) AutomergeState(ctx context.Context, owner, repo string, index int) (AutomergeState, error) {
	var latest timelineComment
	for page := 1; ; page++ {
		var comments []timelineComment
		path := fmt.Sprintf("/repos/%s/issues/%d/timeline?limit=%d&page=%d", repoPath(owner, repo), index, issuePageLimit, page)
		if err := c.do(ctx, http.MethodGet, path, nil, &comments); err != nil {
			return AutomergeState{}, err
		}
		for _, comment := range comments {
			if comment.Type != "pull_scheduled_merge" && comment.Type != "pull_cancel_scheduled_merge" {
				continue
			}
			if later(comment.ID, comment.CreatedAt, latest.ID, latest.CreatedAt) {
				latest = comment
			}
		}
		// Forgejo drops entries the caller may not see (and those it cannot load) from a
		// timeline page after paging, so a short page is not the last one: only an empty
		// page ends the timeline.
		if len(comments) == 0 {
			break
		}
	}
	return AutomergeState{
		Scheduled: latest.Type == "pull_scheduled_merge",
		UpdatedAt: latest.CreatedAt,
	}, nil
}

func (c *Client) AutomergeScheduled(ctx context.Context, owner, repo string, index int) (bool, error) {
	state, err := c.AutomergeState(ctx, owner, repo, index)
	return state.Scheduled, err
}

func (c *Client) LatestCommitStatus(ctx context.Context, owner, repo, sha, statusContext string) (CommitStatus, bool, error) {
	for page := 1; ; page++ {
		var statuses []CommitStatus
		path := fmt.Sprintf(
			"/repos/%s/commits/%s/statuses?limit=%d&page=%d",
			repoPath(owner, repo),
			url.PathEscape(sha),
			issuePageLimit,
			page,
		)
		if err := c.do(ctx, http.MethodGet, path, nil, &statuses); err != nil {
			return CommitStatus{}, false, err
		}
		var latest CommitStatus
		for _, status := range statuses {
			if status.Context != statusContext {
				continue
			}
			if latest.ID == 0 || later(status.ID, status.CreatedAt, latest.ID, latest.CreatedAt) {
				latest = status
			}
		}
		if latest.ID != 0 {
			return latest, true, nil
		}
		if len(statuses) < issuePageLimit {
			break
		}
	}
	return CommitStatus{}, false, nil
}

// CommitStatuses returns the latest commit status per context on sha. It reads
// the status list with explicit pages and picks the newest status per context
// client-side: the combined status endpoint slices to a default page of 30
// without a defined order, which can hide a required check on busy commits.
func (c *Client) CommitStatuses(ctx context.Context, owner, repo, sha string) ([]CommitStatus, error) {
	byContext := map[string]CommitStatus{}
	for page := 1; ; page++ {
		var statuses []CommitStatus
		path := fmt.Sprintf(
			"/repos/%s/commits/%s/statuses?limit=%d&page=%d",
			repoPath(owner, repo),
			url.PathEscape(sha),
			issuePageLimit,
			page,
		)
		if err := c.do(ctx, http.MethodGet, path, nil, &statuses); err != nil {
			return nil, err
		}
		for _, status := range statuses {
			cur, ok := byContext[status.Context]
			newer := status.ID > cur.ID
			if !ok || status.ID == 0 || cur.ID == 0 {
				newer = later(status.ID, status.CreatedAt, cur.ID, cur.CreatedAt)
			}
			if !ok || newer {
				byContext[status.Context] = status
			}
		}
		if len(statuses) < issuePageLimit {
			break
		}
	}
	out := make([]CommitStatus, 0, len(byContext))
	for _, s := range byContext {
		out = append(out, s)
	}
	return out, nil
}

// RunStatus returns the aggregate gate workflow status for (sha, branch), or ""
// if no run exists yet. Prefer Forgejo's run-level status because dependent task
// rows are materialized lazily in multi-job workflows.
func (c *Client) RunStatus(ctx context.Context, owner, repo, sha, branch string) (string, error) {
	runs, err := c.listActionRuns(ctx, owner, repo, sha)
	if err == nil {
		if run := latestMatchingRun(runs, sha, branch); run != nil {
			if run.Status != "" {
				return run.Status, nil
			}
		}
		return "", nil
	} else if !strings.Contains(err.Error(), "http 404") {
		return "", err
	}

	tasks, err := c.listActionTasks(ctx, owner, repo)
	if err != nil {
		return "", err
	}

	var runNumber int
	var workflowID string
	for _, task := range tasks {
		if task.HeadSHA == sha && (branch == "" || task.HeadBranch == branch) {
			if task.RunNumber > runNumber {
				runNumber = task.RunNumber
				workflowID = task.WorkflowID
			}
		}
	}
	if runNumber == 0 {
		return "", nil
	}

	sawTerminal := false
	pendingStatus := ""
	for _, task := range tasks {
		if task.HeadSHA != sha || (branch != "" && task.HeadBranch != branch) {
			continue
		}
		if task.RunNumber != runNumber || task.WorkflowID != workflowID {
			continue
		}
		switch task.Status {
		case "failure", "cancelled", "error":
			return task.Status, nil
		case "success", "skipped":
			sawTerminal = true
		default:
			if pendingStatus == "" {
				pendingStatus = task.Status
			}
		}
	}
	if pendingStatus != "" {
		return pendingStatus, nil
	}
	if sawTerminal {
		return "success", nil
	}
	return "", nil
}

// RunTargetURL returns a browser/debug URL for the newest matching staging run
// when Forgejo/Gitea exposes one. Not every version includes this in the task
// payload, so an empty URL is a valid "not available" result.
func (c *Client) RunTargetURL(ctx context.Context, owner, repo, sha, branch string) (string, error) {
	runs, err := c.listActionRuns(ctx, owner, repo, sha)
	if err == nil {
		if run := latestMatchingRun(runs, sha, branch); run != nil {
			if run.HTMLURL != "" {
				return run.HTMLURL, nil
			}
		}
	} else if !strings.Contains(err.Error(), "http 404") {
		return "", err
	}

	tasks, err := c.listActionTasks(ctx, owner, repo)
	if err != nil {
		return "", err
	}
	runNumber, workflowID := latestRun(tasks, sha, branch)
	if runNumber == 0 {
		return "", nil
	}
	for _, task := range tasks {
		if task.HeadSHA != sha || (branch != "" && task.HeadBranch != branch) {
			continue
		}
		if task.RunNumber != runNumber || task.WorkflowID != workflowID {
			continue
		}
		if task.HTMLURL != "" {
			return task.HTMLURL, nil
		}
		if task.TargetURL != "" {
			return task.TargetURL, nil
		}
	}
	return "", nil
}

func latestMatchingRun(runs []workflowRun, sha, branch string) *workflowRun {
	var out *workflowRun
	for i := range runs {
		run := &runs[i]
		if run.CommitSHA != sha || (branch != "" && run.PrettyRef != branch) {
			continue
		}
		if out == nil || run.IndexInRepo > out.IndexInRepo {
			out = run
		}
	}
	return out
}

func latestRun(tasks []workflowTask, sha, branch string) (int, string) {
	var runNumber int
	var workflowID string
	for _, task := range tasks {
		if task.HeadSHA == sha && (branch == "" || task.HeadBranch == branch) {
			if task.RunNumber > runNumber {
				runNumber = task.RunNumber
				workflowID = task.WorkflowID
			}
		}
	}
	return runNumber, workflowID
}

func (c *Client) listActionRuns(ctx context.Context, owner, repo, sha string) ([]workflowRun, error) {
	// Forgejo filters runs by commit (head_sha). Ask for the commit's runs first: walking
	// every run in a busy repository costs one request per 50 runs on every poll. A forge
	// that ignores the filter returns other commits' runs; then walk them all as before.
	if sha != "" {
		var rr runsResponse
		if err := c.do(ctx, http.MethodGet, fmt.Sprintf("/repos/%s/actions/runs?head_sha=%s&limit=%d", repoPath(owner, repo), url.QueryEscape(sha), runPageLimit), nil, &rr); err != nil {
			return nil, err
		}
		filtered := len(rr.WorkflowRuns) < runPageLimit
		for _, run := range rr.WorkflowRuns {
			if run.CommitSHA != sha {
				filtered = false
				break
			}
		}
		if filtered {
			return rr.WorkflowRuns, nil
		}
	}
	var out []workflowRun
	for page := 1; ; page++ {
		var rr runsResponse
		if err := c.do(ctx, http.MethodGet, fmt.Sprintf("/repos/%s/actions/runs?limit=%d&page=%d", repoPath(owner, repo), runPageLimit, page), nil, &rr); err != nil {
			return nil, err
		}
		out = append(out, rr.WorkflowRuns...)
		if len(rr.WorkflowRuns) < runPageLimit {
			return out, nil
		}
	}
}

func (c *Client) listActionTasks(ctx context.Context, owner, repo string) ([]workflowTask, error) {
	var out []workflowTask
	for page := 1; ; page++ {
		var tr tasksResponse
		if err := c.do(ctx, http.MethodGet, fmt.Sprintf("/repos/%s/actions/tasks?limit=%d&page=%d", repoPath(owner, repo), taskPageLimit, page), nil, &tr); err != nil {
			return nil, err
		}
		out = append(out, tr.WorkflowRuns...)
		if len(tr.WorkflowRuns) < taskPageLimit {
			return out, nil
		}
	}
}

func (c *Client) SetCommitStatus(ctx context.Context, owner, repo, sha, statusContext, state, desc, targetURL string) error {
	return c.do(ctx, http.MethodPost, fmt.Sprintf("/repos/%s/statuses/%s", repoPath(owner, repo), url.PathEscape(sha)), map[string]string{
		"state": state, "context": statusContext, "description": desc, "target_url": targetURL,
	}, nil)
}

func (c *Client) ScheduleAutomerge(ctx context.Context, owner, repo string, index int, style, headSHA string) (ScheduleAutomergeResult, error) {
	_, _, err := c.request(ctx, http.MethodPost,
		fmt.Sprintf("/repos/%s/pulls/%d/merge", repoPath(owner, repo), index),
		map[string]any{
			"Do":                        style,
			"head_commit_id":            headSHA,
			"merge_when_checks_succeed": true,
		})
	if err != nil {
		var statusErr *httpStatusError
		if errors.As(err, &statusErr) && statusErr.status == http.StatusConflict &&
			strings.Contains(strings.ToLower(string(statusErr.body)), "already scheduled") {
			// Already scheduled — the user clicked "merge when checks succeed".
			// This is a valid eligibility signal.
			return ScheduleAutomergeResult{Eligible: true}, nil
		}
		// Other errors (422, network, auth) — pass through.
		return ScheduleAutomergeResult{Eligible: false}, err
	}
	// 201 Created — schedule accepted.
	return ScheduleAutomergeResult{Eligible: true}, nil
}

// ListReviews returns the reviews posted on a pull request, newest first.
func (c *Client) ListReviews(ctx context.Context, owner, repo string, index int) ([]Review, error) {
	var reviews []Review
	if err := c.do(ctx, http.MethodGet, fmt.Sprintf("/repos/%s/pulls/%d/reviews", repoPath(owner, repo), index), nil, &reviews); err != nil {
		return nil, err
	}
	return reviews, nil
}

// ProtectedBranch returns the first branch-protection rule matching branch, or
// (zero-value, nil) when the branch has no protection rule (not blocked).
// Forgejo's list endpoint returns every rule in merge-gate priority order and
// ignores page/limit, so one request suffices. The path
// /branches/{branch}/protection is parsed as branch "{branch}/protection" and
// 404s, which would silently disable the admission gate. A list or rule-match
// error is returned rather than treated as an unprotected branch.
func (c *Client) ProtectedBranch(ctx context.Context, owner, repo, branch string) (BranchProtection, error) {
	var rules []BranchProtection
	path := fmt.Sprintf("/repos/%s/branch_protections", repoPath(owner, repo))
	if err := c.do(ctx, http.MethodGet, path, nil, &rules); err != nil {
		return BranchProtection{}, err
	}
	for _, p := range rules {
		ok, err := matchBranchRule(p.RuleName, branch)
		if err != nil {
			return BranchProtection{}, err
		}
		if ok {
			return p, nil
		}
	}
	return BranchProtection{}, nil
}

// matchBranchRule mirrors Forgejo's ProtectedBranch.Match for plain names
// (case-insensitive) and '*'/'?' glob rules ('/' is a separator, so neither '*'
// nor '?' crosses it). Character classes, alternation, and escapes fail closed
// via an error rather than risking selection of the wrong protection rule.
func matchBranchRule(pattern, branch string) (bool, error) {
	if strings.ContainsAny(pattern, `*?\[]{}`) {
		if strings.ContainsAny(pattern, `\[]{}`) || strings.Contains(pattern, "**") {
			return false, fmt.Errorf("unsupported special syntax in branch-protection rule %q", pattern)
		}
		return matchRuneGlob(pattern, branch, '/'), nil
	}
	return strings.EqualFold(pattern, branch), nil
}

// MatchGlob matches a status-context glob pattern: '*' matches any run of
// characters including '/' and '?' matches one character (any rune).
func MatchGlob(pattern, s string) bool {
	return matchRuneGlob(pattern, s, 0)
}

// matchRuneGlob matches an iterative '*'/'?' pattern over runes. When sep is
// non-zero neither '*' nor '?' may consume it.
func matchRuneGlob(pattern, s string, sep rune) bool {
	p := []rune(pattern)
	str := []rune(s)
	star := -1
	starMatch := 0
	i, j := 0, 0
	for j < len(str) {
		if i < len(p) {
			if p[i] == '?' && (sep == 0 || str[j] != sep) {
				i++
				j++
				continue
			}
			if p[i] != '*' && p[i] == str[j] {
				i++
				j++
				continue
			}
		}
		if i < len(p) && p[i] == '*' {
			star = i
			starMatch = j
			i++
			continue
		}
		if star != -1 && starMatch < len(str) && (sep == 0 || str[starMatch] != sep) {
			starMatch++
			j = starMatch
			i = star + 1
			continue
		}
		return false
	}
	for i < len(p) && p[i] == '*' {
		i++
	}
	return i == len(p)
}

// CancelAutomerge reports whether a live scheduled merge was removed.
func (c *Client) CancelAutomerge(ctx context.Context, owner, repo string, index int) (bool, error) {
	_, err := c.doRaw(ctx, http.MethodDelete, fmt.Sprintf("/repos/%s/pulls/%d/merge", repoPath(owner, repo), index), nil)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

// DeleteBranch removes the named branch from the repository.
// A 404 response is treated as success (branch already deleted).
func (c *Client) DeleteBranch(ctx context.Context, owner, repo, branch string) error {
	_, err := c.doRaw(ctx, http.MethodDelete,
		fmt.Sprintf("/repos/%s/branches/%s", repoPath(owner, repo), url.PathEscape(branch)), nil)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	return err
}

func (c *Client) Comment(ctx context.Context, owner, repo string, index int, body string) error {
	return c.do(ctx, http.MethodPost, fmt.Sprintf("/repos/%s/issues/%d/comments", repoPath(owner, repo), index), map[string]string{"body": body}, nil)
}

func (c *Client) UpsertComment(ctx context.Context, owner, repo string, index int, marker, botUser, body string) error {
	comments, err := c.listIssueComments(ctx, owner, repo, index)
	if err != nil {
		return err
	}
	var existing IssueComment
	for _, comment := range comments {
		if !strings.Contains(comment.Body, marker) {
			continue
		}
		if botUser != "" && !commentByUser(comment, botUser) {
			continue
		}
		if comment.ID > existing.ID {
			existing = comment
		}
	}
	if existing.ID == 0 {
		return c.Comment(ctx, owner, repo, index, body)
	}
	if existing.Body == body {
		return nil
	}
	return c.do(ctx, http.MethodPatch, fmt.Sprintf("/repos/%s/issues/comments/%d", repoPath(owner, repo), existing.ID), map[string]string{"body": body}, nil)
}

func (c *Client) listIssueComments(ctx context.Context, owner, repo string, index int) ([]IssueComment, error) {
	var out []IssueComment
	for page := 1; ; page++ {
		var comments []IssueComment
		path := fmt.Sprintf("/repos/%s/issues/%d/comments?limit=%d&page=%d", repoPath(owner, repo), index, issuePageLimit, page)
		if err := c.do(ctx, http.MethodGet, path, nil, &comments); err != nil {
			return nil, err
		}
		out = append(out, comments...)
		if len(comments) < issuePageLimit {
			return out, nil
		}
	}
}

func repoPath(owner, repo string) string {
	return url.PathEscape(owner) + "/" + url.PathEscape(repo)
}

func commentByUser(comment IssueComment, botUser string) bool {
	return comment.User.UserName == botUser || comment.User.Login == botUser || comment.User.LoginName == botUser
}

func later(id int64, createdAt time.Time, otherID int64, otherCreatedAt time.Time) bool {
	return createdAt.After(otherCreatedAt) || (createdAt.Equal(otherCreatedAt) && id > otherID)
}

// API is the interface that *Client implements.
// Both the standard *Client and alternative implementations satisfy this.
type API interface {
	ListOpenPRs(ctx context.Context, owner, repo, base string) ([]PullRequest, error)
	GetPR(ctx context.Context, owner, repo string, index int) (PullRequest, error)
	AutomergeScheduled(ctx context.Context, owner, repo string, index int) (bool, error)
	AutomergeState(ctx context.Context, owner, repo string, index int) (AutomergeState, error)
	LatestCommitStatus(ctx context.Context, owner, repo, sha, statusContext string) (CommitStatus, bool, error)
	RunStatus(ctx context.Context, owner, repo, sha, branch string) (string, error)
	RunTargetURL(ctx context.Context, owner, repo, sha, branch string) (string, error)
	SetCommitStatus(ctx context.Context, owner, repo, sha, statusContext, state, desc, targetURL string) error
	ScheduleAutomerge(ctx context.Context, owner, repo string, index int, style, headSHA string) (ScheduleAutomergeResult, error)
	CancelAutomerge(ctx context.Context, owner, repo string, index int) (bool, error)
	DeleteBranch(ctx context.Context, owner, repo, branch string) error
	Comment(ctx context.Context, owner, repo string, index int, body string) error
	UpsertComment(ctx context.Context, owner, repo string, index int, marker, botUser, body string) error
	ReadFile(ctx context.Context, owner, repo, ref, path string) ([]byte, error)
}
