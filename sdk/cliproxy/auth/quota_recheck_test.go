package auth

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

// quotaRecheckLimitError mimics a provider quota rejection such as Anthropic's
// unified 5h limit: HTTP 429 with a reset hint, optionally credential-scoped.
type quotaRecheckLimitError struct {
	retryAfter       time.Duration
	credentialScoped bool
}

func (e quotaRecheckLimitError) Error() string              { return "rate_limit_error: usage limit reached" }
func (e quotaRecheckLimitError) StatusCode() int            { return http.StatusTooManyRequests }
func (e quotaRecheckLimitError) RetryAfter() *time.Duration { return &e.retryAfter }
func (e quotaRecheckLimitError) IsCredentialScoped() bool   { return e.credentialScoped }

// quotaRecheckExecutor answers each upstream call with fail(call) when it
// returns an error, and with a completed response otherwise.
type quotaRecheckExecutor struct {
	id   string
	fail func(call int) error

	mu        sync.Mutex
	calls     int
	lastModel string
}

func (e *quotaRecheckExecutor) Identifier() string { return e.id }

func (e *quotaRecheckExecutor) next(model string) error {
	e.mu.Lock()
	e.calls++
	call := e.calls
	e.lastModel = model
	e.mu.Unlock()
	if e.fail != nil {
		return e.fail(call)
	}
	return nil
}

func (e *quotaRecheckExecutor) callCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.calls
}

func (e *quotaRecheckExecutor) lastCallModel() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.lastModel
}

func (e *quotaRecheckExecutor) Execute(_ context.Context, _ *Auth, req cliproxyexecutor.Request, _ cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	if err := e.next(req.Model); err != nil {
		return cliproxyexecutor.Response{}, err
	}
	return cliproxyexecutor.Response{Payload: []byte(`{"id":"resp_ok","status":"completed"}`)}, nil
}

func (e *quotaRecheckExecutor) ExecuteStream(_ context.Context, _ *Auth, req cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
	if err := e.next(req.Model); err != nil {
		return nil, err
	}
	ch := make(chan cliproxyexecutor.StreamChunk, 1)
	ch <- cliproxyexecutor.StreamChunk{Payload: []byte(`data: {"type":"response.completed","response":{"status":"completed"}}` + "\n\n")}
	close(ch)
	return &cliproxyexecutor.StreamResult{Chunks: ch}, nil
}

func (e *quotaRecheckExecutor) Refresh(_ context.Context, auth *Auth) (*Auth, error) {
	return auth, nil
}

func (e *quotaRecheckExecutor) CountTokens(context.Context, *Auth, cliproxyexecutor.Request, cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	return cliproxyexecutor.Response{}, errors.New("not implemented")
}

func (e *quotaRecheckExecutor) HttpRequest(context.Context, *Auth, *http.Request) (*http.Response, error) {
	return nil, errors.New("not implemented")
}

func withQuotaRecheckInterval(t *testing.T, seconds int) {
	t.Helper()
	withQuotaCooldownEnabled(t)
	SetQuotaRecheckIntervalSeconds(seconds)
	t.Cleanup(func() { SetQuotaRecheckIntervalSeconds(defaultQuotaRecheckIntervalSeconds) })
}

func newQuotaRecheckManager(t *testing.T, provider, model string, exec *quotaRecheckExecutor) (*Manager, string) {
	t.Helper()
	m := NewManager(nil, &RoundRobinSelector{}, nil)
	m.SetRetryConfig(0, 0, 0)
	m.RegisterExecutor(exec)
	authID := "quota-recheck-" + uuid.NewString()
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(authID, provider, []*registry.ModelInfo{{ID: model, Type: provider}})
	t.Cleanup(func() { reg.UnregisterClient(authID) })
	if _, errRegister := m.Register(WithSkipPersist(context.Background()), &Auth{ID: authID, Provider: provider, Status: StatusActive}); errRegister != nil {
		t.Fatalf("Register() error = %v", errRegister)
	}
	return m, authID
}

// failFirst answers the first upstream call with err and later calls with success.
func failFirst(err error) func(int) error {
	return func(call int) error {
		if call == 1 {
			return err
		}
		return nil
	}
}

func requireQuotaRecheckBlocked(t *testing.T, m *Manager, provider, model string) {
	t.Helper()
	ctx := WithSkipPersist(context.Background())
	if picked, _, errPick := m.pickNext(ctx, provider, model, cliproxyexecutor.Options{}, nil); errPick == nil {
		t.Fatalf("pickNext(%q) = %v, want cooldown error", model, picked)
	}
}

func requireQuotaRecheckServes(t *testing.T, m *Manager, provider, model, authID string) {
	t.Helper()
	ctx := WithSkipPersist(context.Background())
	picked, _, errPick := m.pickNext(ctx, provider, model, cliproxyexecutor.Options{}, nil)
	if errPick != nil || picked == nil || picked.ID != authID {
		t.Fatalf("pickNext(%q) = (%v, %v), want %q", model, picked, errPick, authID)
	}
	if _, errExec := m.Execute(ctx, []string{provider}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{}); errExec != nil {
		t.Fatalf("Execute(%q) after recheck error = %v, want success", model, errExec)
	}
}

func TestQuotaRecheck_EarlyResetReleasesCooldown(t *testing.T) {
	for _, tc := range []struct {
		name             string
		credentialScoped bool
	}{
		{name: "credential-scoped", credentialScoped: true},
		{name: "model-scoped", credentialScoped: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withQuotaRecheckInterval(t, defaultQuotaRecheckIntervalSeconds)
			const provider, model = "claude", "claude-quota-recheck"
			exec := &quotaRecheckExecutor{id: provider, fail: failFirst(quotaRecheckLimitError{retryAfter: 2 * time.Hour, credentialScoped: tc.credentialScoped})}
			m, authID := newQuotaRecheckManager(t, provider, model, exec)
			ctx := WithSkipPersist(context.Background())

			if _, errExec := m.Execute(ctx, []string{provider}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{}); errExec == nil {
				t.Fatal("first Execute() error = nil, want upstream 429")
			}
			cooled, _ := m.GetByID(authID)
			if tc.credentialScoped {
				if cooled.Quota.Reason != "credential_quota" || !cooled.Quota.NextRecoverAt.After(time.Now().Add(time.Hour)) {
					t.Fatalf("precondition: want credential_quota cooldown ~2h, got %+v", cooled.Quota)
				}
			} else {
				state := cooled.ModelStates[model]
				if state == nil || cooled.Quota.Reason == "credential_quota" || state.Quota.Reason != "quota" || !state.Quota.NextRecoverAt.After(time.Now().Add(time.Hour)) {
					t.Fatalf("precondition: want model-scoped quota cooldown ~2h, got auth=%+v state=%+v", cooled.Quota, state)
				}
			}

			// The quota came back upstream, but the core answers locally.
			requireQuotaRecheckBlocked(t, m, provider, model)
			if _, errExec := m.Execute(ctx, []string{provider}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{}); errExec == nil {
				t.Fatal("Execute() while cooling error = nil, want local cooldown error")
			}
			if got := exec.callCount(); got != 1 {
				t.Fatalf("upstream calls while cooling = %d, want 1 (answered locally)", got)
			}

			m.recheckQuotaCooldowns(ctx)

			if got := exec.callCount(); got != 2 {
				t.Fatalf("upstream calls after one recheck round = %d, want 2 (one probe)", got)
			}
			if got := exec.lastCallModel(); got != model {
				t.Fatalf("probe model = %q, want the cooled model %q", got, model)
			}
			requireQuotaRecheckServes(t, m, provider, model, authID)
		})
	}
}

func TestQuotaRecheck_StillLimitedKeepsCooling(t *testing.T) {
	withQuotaRecheckInterval(t, defaultQuotaRecheckIntervalSeconds)
	const provider, model = "claude", "claude-quota-recheck"
	exec := &quotaRecheckExecutor{id: provider, fail: func(int) error {
		return quotaRecheckLimitError{retryAfter: 2 * time.Hour, credentialScoped: true}
	}}
	m, authID := newQuotaRecheckManager(t, provider, model, exec)
	ctx := WithSkipPersist(context.Background())

	if _, errExec := m.Execute(ctx, []string{provider}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{}); errExec == nil {
		t.Fatal("first Execute() error = nil, want upstream 429")
	}
	before, _ := m.GetByID(authID)
	if before.Quota.Reason != "credential_quota" {
		t.Fatalf("precondition: want credential_quota cooldown, got %+v", before.Quota)
	}

	m.recheckQuotaCooldowns(ctx)

	if got := exec.callCount(); got != 2 {
		t.Fatalf("upstream calls after one recheck round = %d, want 2 (one probe)", got)
	}
	after, _ := m.GetByID(authID)
	if after.Quota.Reason != "credential_quota" || !after.Quota.Exceeded || after.Quota.NextRecoverAt.Before(before.Quota.NextRecoverAt) {
		t.Fatalf("probe answered 429 must keep the credential cooling until the new reset: before=%+v after=%+v", before.Quota, after.Quota)
	}
	requireQuotaRecheckBlocked(t, m, provider, model)
}

func TestQuotaRecheck_DisabledSendsNoProbe(t *testing.T) {
	for _, tc := range []struct {
		name    string
		disable func(t *testing.T)
	}{
		{name: "interval zero", disable: func(*testing.T) { SetQuotaRecheckIntervalSeconds(0) }},
		{name: "interval negative", disable: func(*testing.T) { SetQuotaRecheckIntervalSeconds(-1) }},
		{name: "cooling disabled globally", disable: func(*testing.T) { SetQuotaCooldownDisabled(true) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withQuotaRecheckInterval(t, defaultQuotaRecheckIntervalSeconds)
			const provider, model = "claude", "claude-quota-recheck"
			exec := &quotaRecheckExecutor{id: provider, fail: failFirst(quotaRecheckLimitError{retryAfter: 2 * time.Hour, credentialScoped: true})}
			m, _ := newQuotaRecheckManager(t, provider, model, exec)
			ctx := WithSkipPersist(context.Background())
			if _, errExec := m.Execute(ctx, []string{provider}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{}); errExec == nil {
				t.Fatal("first Execute() error = nil, want upstream 429")
			}
			requireQuotaRecheckBlocked(t, m, provider, model)

			tc.disable(t)
			m.recheckQuotaCooldowns(ctx)

			if got := exec.callCount(); got != 1 {
				t.Fatalf("upstream calls = %d, want 1 (no probe when the recheck is off)", got)
			}
		})
	}
}

func TestQuotaRecheck_SkipsShortAndNonQuotaCooldowns(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "credential quota with 5 minutes left", err: quotaRecheckLimitError{retryAfter: 5 * time.Minute, credentialScoped: true}},
		{name: "model quota with 5 minutes left", err: quotaRecheckLimitError{retryAfter: 5 * time.Minute}},
		{name: "403 cooldown", err: &Error{Code: "permission_error", Message: "forbidden", HTTPStatus: http.StatusForbidden}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withQuotaRecheckInterval(t, defaultQuotaRecheckIntervalSeconds)
			const provider, model = "claude", "claude-quota-recheck"
			exec := &quotaRecheckExecutor{id: provider, fail: failFirst(tc.err)}
			m, _ := newQuotaRecheckManager(t, provider, model, exec)
			ctx := WithSkipPersist(context.Background())
			if _, errExec := m.Execute(ctx, []string{provider}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{}); errExec == nil {
				t.Fatal("first Execute() error = nil, want upstream error")
			}
			requireQuotaRecheckBlocked(t, m, provider, model)

			m.recheckQuotaCooldowns(ctx)

			if got := exec.callCount(); got != 1 {
				t.Fatalf("upstream calls = %d, want 1 (no probe)", got)
			}
			requireQuotaRecheckBlocked(t, m, provider, model)
		})
	}
}

type explicitRecheckLimit struct{ quotaRecheckLimitError }

func (explicitRecheckLimit) IsQuotaExhausted() bool          { return true }
func (explicitRecheckLimit) QuotaLimitWindowMinutes() int64  { return 10080 }
func (explicitRecheckLimit) QuotaResetAfter() *time.Duration { return nil }

func TestQuotaRecheckPreservesExplicitExhaustion(t *testing.T) {
	withQuotaRecheckInterval(t, defaultQuotaRecheckIntervalSeconds)
	const provider, model = "claude", "plan-recheck-model"
	exec := &quotaRecheckExecutor{id: provider, fail: func(call int) error {
		return explicitRecheckLimit{quotaRecheckLimitError{retryAfter: time.Duration(call) * time.Hour, credentialScoped: true}}
	}}
	m, id := newQuotaRecheckManager(t, provider, model, exec)
	ctx := WithSkipPersist(context.Background())
	if _, err := m.Execute(ctx, []string{provider}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{}); err == nil {
		t.Fatal("expected initial quota rejection")
	}
	before, _ := m.GetByID(id)
	if !before.Quota.Exhausted {
		t.Fatal("initial 429 lost explicit exhaustion")
	}
	m.recheckQuotaCooldowns(ctx)
	after, _ := m.GetByID(id)
	if exec.callCount() != 2 || !after.Quota.NextRecoverAt.After(before.Quota.NextRecoverAt) {
		t.Fatal("recheck did not exercise the later deadline")
	}
	if !after.Quota.Exhausted || after.Quota.LimitWindowMinutes != 10080 {
		t.Fatalf("recheck lost quota evidence: %+v", after.Quota)
	}
}
