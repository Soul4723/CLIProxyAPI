package auth

import (
	"context"
	"net/http"
	"strconv"
	"testing"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

func TestMarkResult_PlanFirstKeepsExplicitShortQuotaReset(t *testing.T) {
	withQuotaCooldownEnabled(t)

	const model = "opus-lean"
	manager := NewManager(nil, &RoundRobinSelector{}, nil)
	manager.SetConfig(&internalconfig.Config{Routing: internalconfig.RoutingConfig{PlanFirstModels: []string{model}}})
	registryRef := registry.GetGlobalRegistry()
	registryRef.RegisterClient("plan-short-reset", "claude", []*registry.ModelInfo{{ID: model}})
	t.Cleanup(func() { registryRef.UnregisterClient("plan-short-reset") })
	if _, errRegister := manager.Register(WithSkipPersist(context.Background()), &Auth{ID: "plan-short-reset", Provider: "claude", Status: StatusActive, Attributes: map[string]string{"auth_kind": AuthKindOAuth}}); errRegister != nil {
		t.Fatalf("Register() error = %v", errRegister)
	}

	retryAfter := 3 * time.Second
	started := time.Now()
	manager.MarkResult(context.Background(), Result{
		AuthID: "plan-short-reset", Provider: "claude", Model: model, RouteModel: model,
		QuotaResetAfter: &retryAfter, QuotaExhausted: true, QuotaLimitWindowMinutes: 60,
		Error: &Error{HTTPStatus: http.StatusTooManyRequests, Message: "quota exhausted"},
	})

	updated, ok := manager.GetByID("plan-short-reset")
	if !ok || updated == nil || updated.ModelStates[model] == nil {
		t.Fatal("expected plan credential model cooldown")
	}
	deadline := updated.ModelStates[model].Quota.NextRecoverAt
	if deadline.Before(started.Add(retryAfter)) || deadline.After(started.Add(retryAfter+time.Second)) {
		t.Fatalf("explicit quota reset deadline = %v, want approximately %v; minimum floor must not extend plan-first evidence", deadline, started.Add(retryAfter))
	}
}

func TestMarkResult_PlanFirstDoesNotLowerUnconfirmed429Cooldown(t *testing.T) {
	withQuotaCooldownEnabled(t)
	const model = "opus-lean-transient"
	manager := NewManager(nil, &RoundRobinSelector{}, nil)
	manager.SetConfig(&internalconfig.Config{Routing: internalconfig.RoutingConfig{PlanFirstModels: []string{model}}})
	registryRef := registry.GetGlobalRegistry()
	registryRef.RegisterClient("plan-transient", "claude", []*registry.ModelInfo{{ID: model}})
	t.Cleanup(func() { registryRef.UnregisterClient("plan-transient") })
	if _, errRegister := manager.Register(WithSkipPersist(context.Background()), &Auth{ID: "plan-transient", Provider: "claude", Status: StatusActive, Attributes: map[string]string{"auth_kind": AuthKindOAuth}}); errRegister != nil {
		t.Fatalf("Register() error = %v", errRegister)
	}

	retryAfter := 3 * time.Second
	manager.MarkResult(context.Background(), Result{
		AuthID: "plan-transient", Provider: "claude", Model: model, RouteModel: model,
		RetryAfter: &retryAfter,
		Error:      &Error{HTTPStatus: http.StatusTooManyRequests, Message: "temporary rate limit"},
	})
	updated, ok := manager.GetByID("plan-transient")
	if !ok || updated == nil || updated.ModelStates[model] == nil {
		t.Fatal("expected model cooldown")
	}
	if got := time.Until(updated.ModelStates[model].Quota.NextRecoverAt); got < minQuotaCooldownFloor-time.Second {
		t.Fatalf("unconfirmed 429 recovery = %v, want at least the existing floor %v", got, minQuotaCooldownFloor)
	}
}

func TestPlanFirstTierCandidates(t *testing.T) {
	const model = "opus-heavy"
	now := time.Now()
	plan := &Auth{ID: "plan", Attributes: map[string]string{"auth_kind": AuthKindOAuth}}
	paid := &Auth{ID: "paid", Attributes: map[string]string{"auth_kind": AuthKindAPIKey}}
	manager := NewManager(nil, &RoundRobinSelector{}, nil)
	cfg := &internalconfig.Config{Routing: internalconfig.RoutingConfig{PlanFirstModels: []string{model}}}
	planExpired := plan.Clone()
	planExpired.ModelStates = map[string]*ModelState{model: {
		Unavailable: true, Status: StatusError, NextRetryAfter: now.Add(time.Minute),
		Quota: QuotaState{Exceeded: true, Exhausted: true, NextRecoverAt: now.Add(time.Minute), LimitWindowMinutes: 60},
	}}
	planTransient := plan.Clone()
	planTransient.ModelStates = map[string]*ModelState{model: {
		Unavailable: true, Status: StatusError, NextRetryAfter: now.Add(time.Minute),
		Quota: QuotaState{Exceeded: true, NextRecoverAt: now.Add(time.Minute)},
	}}
	planRecovered := plan.Clone()
	planRecovered.ModelStates = map[string]*ModelState{model: {
		Unavailable: true, Status: StatusError, NextRetryAfter: now.Add(-time.Minute),
		Quota: QuotaState{Exceeded: true, Exhausted: true, NextRecoverAt: now.Add(-time.Minute), LimitWindowMinutes: 60},
	}}
	planKey := &Auth{ID: "plan-key", Attributes: map[string]string{"auth_kind": AuthKindAPIKey, "compat_name": "subscription"}}
	unknown := &Auth{ID: "unknown", Attributes: map[string]string{"auth_kind": "unknown"}}

	for _, tc := range []struct {
		name       string
		cfg        *internalconfig.Config
		selector   Selector
		candidates []*Auth
		want       string
	}{
		{name: "open plan outranks paid", cfg: cfg, candidates: []*Auth{paid, plan}, want: "plan"},
		{name: "transient failure does not enable paid", cfg: cfg, candidates: []*Auth{paid, planTransient}, want: "plan"},
		{name: "explicit quota exhaustion enables paid", cfg: cfg, candidates: []*Auth{paid, planExpired}, want: "paid"},
		{name: "reset restores plan priority", cfg: cfg, candidates: []*Auth{paid, planRecovered}, want: "plan"},
		{name: "no eligible plans cannot enable paid", cfg: cfg, candidates: []*Auth{paid, unknown}},
		{name: "configured compatibility group is a plan", cfg: &internalconfig.Config{Routing: internalconfig.RoutingConfig{PlanFirstModels: []string{model}, PlanKeyProviders: []string{"subscription"}}}, candidates: []*Auth{paid, planKey}, want: "plan-key"},
		{name: "zero-weight plan cannot enable paid", cfg: cfg, selector: &WeightedRoundRobinSelector{}, candidates: []*Auth{planWithWeight(plan, "0"), paid}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := manager
			if tc.selector != nil {
				m = NewManager(nil, tc.selector, nil)
			}
			got := m.planFirstTierCandidates(context.Background(), tc.cfg, model, cliproxyexecutor.Options{}, tc.candidates, now)
			if tc.want == "" {
				if len(got) != 0 {
					t.Fatalf("tier candidates = %v, want none", authIDs(got))
				}
				return
			}
			if len(got) != 1 || got[0].ID != tc.want {
				t.Fatalf("tier candidates = %v, want [%s]", authIDs(got), tc.want)
			}
		})
	}
}

func planWithWeight(auth *Auth, weight string) *Auth {
	copyAuth := auth.Clone()
	copyAuth.Attributes["weight"] = weight
	return copyAuth
}

func authIDs(auths []*Auth) []string {
	ids := make([]string, 0, len(auths))
	for _, auth := range auths {
		if auth != nil {
			ids = append(ids, auth.ID)
		}
	}
	return ids
}

func TestMixedPlanFirstRoutingPrefersPlans(t *testing.T) {
	const model = "opus-heavy"
	manager := NewManager(nil, &RoundRobinSelector{}, nil)
	manager.SetRetryConfig(0, 0, 0)
	manager.SetConfig(&internalconfig.Config{Routing: internalconfig.RoutingConfig{
		PlanFirstModels: []string{model},
	}})
	manager.RegisterExecutor(&quotaRecheckExecutor{id: "plan-provider"})
	manager.RegisterExecutor(&quotaRecheckExecutor{id: "paid-provider"})

	registryRef := registry.GetGlobalRegistry()
	t.Cleanup(func() {
		registryRef.UnregisterClient("a-plan")
		registryRef.UnregisterClient("z-paid")
	})
	for _, entry := range []struct {
		id, provider, kind, priority string
	}{
		{id: "a-plan", provider: "plan-provider", kind: AuthKindOAuth},
		{id: "z-paid", provider: "paid-provider", kind: AuthKindAPIKey, priority: "100"},
	} {
		registryRef.RegisterClient(entry.id, entry.provider, []*registry.ModelInfo{{ID: model, Type: entry.provider}})
		auth := &Auth{ID: entry.id, Provider: entry.provider, Status: StatusActive, Attributes: map[string]string{"auth_kind": entry.kind}}
		if entry.priority != "" {
			auth.Attributes["priority"] = entry.priority
		}
		if _, errRegister := manager.Register(WithSkipPersist(context.Background()), auth); errRegister != nil {
			t.Fatalf("Register(%q) error = %v", entry.id, errRegister)
		}
	}

	picked, _, _, errPick := manager.pickNextMixed(context.Background(), []string{"plan-provider", "paid-provider"}, model, cliproxyexecutor.Options{}, nil)
	if errPick != nil {
		t.Fatalf("pickNextMixed() error = %v", errPick)
	}
	if picked == nil || picked.ID != "a-plan" {
		t.Fatalf("pickNextMixed() auth = %v, want the plan credential a-plan ahead of the higher-priority paid credential", picked)
	}

	_, _, _, errPinned := manager.pickNextMixed(context.Background(), []string{"plan-provider", "paid-provider"}, model, cliproxyexecutor.Options{Metadata: map[string]any{cliproxyexecutor.PinnedAuthMetadataKey: "z-paid"}}, nil)
	if errPinned == nil {
		t.Fatal("pinned paid request succeeded while an eligible plan credential remained")
	}
}

// Session affinity may switch credentials, unlike an explicit request lock.
func TestPlanFirstSessionReturnsToPlanAfterReset(t *testing.T) {
	withQuotaCooldownEnabled(t)
	const model = "session-heavy"
	ctx := WithSkipPersist(context.Background())
	affinity := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{Fallback: &RoundRobinSelector{}, TTL: time.Hour})
	defer affinity.Stop()
	m := NewManager(nil, affinity, nil)
	m.SetConfig(&internalconfig.Config{Routing: internalconfig.RoutingConfig{PlanFirstModels: []string{model}}})
	m.RegisterExecutor(schedulerTestExecutor{provider: "claude"})
	reg := registry.GetGlobalRegistry()
	for _, kind := range []string{AuthKindOAuth, AuthKindAPIKey} {
		a := &Auth{ID: "session-" + kind, Provider: "claude", Status: StatusActive, Attributes: map[string]string{AttributeAuthKind: kind}}
		if _, err := m.Register(ctx, a); err != nil {
			t.Fatal(err)
		}
		reg.RegisterClient(a.ID, a.Provider, []*registry.ModelInfo{{ID: model}})
		t.Cleanup(func() { reg.UnregisterClient(a.ID) })
	}
	opts := cliproxyexecutor.Options{Metadata: map[string]any{cliproxyexecutor.DerivedSessionIDMetadataKey: "same-session"}}
	pick := func(want string) {
		t.Helper()
		got, _, err := m.pickNext(ctx, "claude", model, opts, nil)
		if err != nil || got == nil || got.AuthKind() != want {
			t.Fatalf("session selection = %v, %v, want %s", got, err, want)
		}
	}
	pick(AuthKindOAuth)
	reset := time.Hour
	m.MarkResult(ctx, Result{AuthID: "session-" + AuthKindOAuth, Provider: "claude", Model: model,
		Error: &Error{HTTPStatus: http.StatusTooManyRequests}, QuotaExhausted: true, RetryAfter: &reset})
	pick(AuthKindAPIKey)
	expireSessionAffinityPriorityModelCooldown(t, m, "session-"+AuthKindOAuth, model)
	pick(AuthKindOAuth)
}

func TestPlanFirstRestoreCannotSelectAPaidAccountWhilePlanAvailable(t *testing.T) {
	for _, mixed := range []bool{false, true} {
		t.Run(map[bool]string{false: "single", true: "mixed"}[mixed], func(t *testing.T) {
			const model = "claude-sonnet-4-5"
			now := time.Now()
			plugin := &fakeAdvisorAndRestorerPlugin{
				store: newFakePersistedBindingStore(), restorerEnabled: true,
				lookupHook: func(context.Context, pluginapi.SessionBindingRestoreLookupRequest) (pluginapi.SessionBindingRestoreLookupResponse, bool, error) {
					return pluginapi.SessionBindingRestoreLookupResponse{Handled: true, AuthID: "restored-paid", LastActiveAt: now.Add(-time.Minute), ExpiresAt: now.Add(time.Minute)}, true, nil
				},
			}
			m, _ := newRestoreTestManager(t, time.Hour, SessionAffinityRebindOnAny, time.Now, now, plugin)
			m.SetConfig(&internalconfig.Config{Routing: internalconfig.RoutingConfig{PlanFirstModels: []string{model}}})
			ctx := WithSkipPersist(context.Background())
			for id, kind := range map[string]string{"restored-paid": AuthKindAPIKey, "current-plan": AuthKindOAuth} {
				auth := newRestoreTestAuth(id)
				auth.Attributes = map[string]string{AttributeAuthKind: kind}
				if _, err := m.Register(ctx, auth); err != nil {
					t.Fatal(err)
				}
				registerTestAdvisorModel(t, id, "claude", model)
			}
			opts := newExplicitSessionOpts("plan-first-restore")
			var got *Auth
			var err error
			if mixed {
				got, _, _, err = m.pickNextMixed(ctx, []string{"claude"}, model, opts, nil)
			} else {
				got, _, err = m.pickNext(ctx, "claude", model, opts, nil)
			}
			if _, _, calls, _, _, _ := plugin.stats(); calls == 0 {
				t.Fatal("restore lookup was not exercised")
			}
			if err != nil || got == nil || got.ID != "current-plan" {
				t.Fatalf("restored selection = %v, %v, want current-plan", got, err)
			}
		})
	}
}

func TestPlanFirstRestoredClaudeQuota(t *testing.T) {
	now := time.Unix(1800000000, 0)
	deadline := now.Add(2 * time.Hour)
	plan := func(id string, unauthorized bool) *Auth {
		a := &Auth{ID: id, Provider: "claude", Status: StatusActive, Attributes: map[string]string{AttributeAuthKind: AuthKindOAuth}}
		next := deadline.Add(30 * time.Second)
		lastError := &Error{HTTPStatus: 429}
		if unauthorized {
			lastError = &Error{HTTPStatus: 401, Code: "unauthorized"}
		}
		record := CooldownStateRecord{Provider: "claude", AuthID: id, Reason: "credential_quota", Status: "cooling", UpdatedAt: now.Add(-time.Minute), NextRetryAfter: next, LastError: lastError,
			Quota: QuotaState{Exceeded: true, Reason: "credential_quota", NextRecoverAt: next},
			CooldownSignals: map[string]string{
				"Anthropic-Ratelimit-Unified-Status":    "rejected",
				"Anthropic-Ratelimit-Unified-5h-Status": "allowed",
				"Anthropic-Ratelimit-Unified-7d-Status": "rejected",
				"Anthropic-Ratelimit-Unified-7d-Reset":  strconv.FormatInt(deadline.Unix(), 10),
			}}
		if !restoreCredentialCooldown(a, record, now, false, false, false) {
			t.Fatal("missing restored credential cooldown")
		}
		return a
	}
	manager := NewManager(nil, &RoundRobinSelector{}, nil)
	cfg := &internalconfig.Config{Routing: internalconfig.RoutingConfig{PlanFirstModels: []string{"opus-heavy"}}}
	paid := &Auth{ID: "paid", Provider: "claude", Status: StatusActive, Attributes: map[string]string{AttributeAuthKind: AuthKindAPIKey}}
	t.Run("a later retry deadline cannot extend paid fallback", func(t *testing.T) {
		for _, delay := range []time.Duration{30 * time.Second, 31 * time.Second, 15 * time.Minute} {
			a := plan("confirmed", false)
			a.Quota.Exhausted = true
			a.Quota.NextRecoverAt = deadline.Add(delay)
			a.NextRetryAfter = a.Quota.NextRecoverAt
			for _, at := range []time.Time{deadline.Add(-time.Nanosecond), deadline, deadline.Add(time.Nanosecond)} {
				got := manager.planFirstTierCandidates(context.Background(), cfg, "opus-heavy", cliproxyexecutor.Options{}, []*Auth{a, paid}, at)
				if (len(got) == 1 && got[0] == paid) != at.Before(deadline) {
					t.Errorf("at %v from reset with %v grace got %v", at.Sub(deadline), delay, authIDs(got))
				}
			}
		}
	})
	for _, tc := range []struct {
		name     string
		change   func(*Auth)
		at       time.Time
		wantPaid bool
	}{
		{"active earlier rejection survives a later sign-in error", nil, now, true},
		{"just before reset", nil, deadline.Add(-time.Nanosecond), true},
		{"at reset", nil, deadline, false},
		{"after reset", nil, deadline.Add(time.Nanosecond), false},
		{"sign-in error alone", func(a *Auth) { a.Quota.cooldownSignals = nil }, now, false},
		{"generic limit", func(a *Auth) { a.Quota.cooldownSignals = map[string]string{"Retry-After": "7200"} }, now, false},
		{"unrelated window", func(a *Auth) { a.Quota.cooldownSignals["Anthropic-Ratelimit-Unified-7d-Status"] = "allowed" }, now, false},
		{"wrong reset", func(a *Auth) {
			a.Quota.cooldownSignals["Anthropic-Ratelimit-Unified-7d-Reset"] = strconv.FormatInt(now.Add(time.Hour).Unix(), 10)
		}, now, false},
		{"released", func(a *Auth) { a.Quota.Exceeded = false }, now, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b := plan("first", false), plan("second", true)
			if tc.change != nil {
				tc.change(b)
			}
			got := manager.planFirstTierCandidates(context.Background(), cfg, "opus-heavy", cliproxyexecutor.Options{}, []*Auth{a, b, paid}, tc.at)
			if (len(got) == 1 && got[0] == paid) != tc.wantPaid {
				t.Fatalf("got %v, want paid %v", authIDs(got), tc.wantPaid)
			}
		})
	}
}

func TestClaudePlanResetFormats(t *testing.T) {
	now := time.Unix(1800000000, 0).UTC()
	reset := now.Add(time.Hour)
	for _, stamp := range []string{reset.Format(http.TimeFormat), reset.Format(time.RFC3339), strconv.FormatInt(reset.Unix(), 10) + ".0"} {
		q := QuotaState{Exceeded: true, Reason: "credential_quota", Exhausted: true, NextRecoverAt: reset.Add(30 * time.Second),
			cooldownSignals: map[string]string{"Anthropic-Ratelimit-Unified-5h-Status": "rejected", "Anthropic-Ratelimit-Unified-5h-Reset": stamp}}
		if !claudePlanExhausted(q, now) || claudePlanExhausted(q, reset) {
			t.Errorf("failed to honor the provider boundary for %s", stamp)
		}
	}
	q := QuotaState{Exceeded: true, Reason: "credential_quota", Exhausted: true, NextRecoverAt: reset.Add(30 * time.Second),
		cooldownSignals: map[string]string{"Anthropic-Ratelimit-Unified-Status": "rejected", "Anthropic-Ratelimit-Unified-Reset": reset.Format(time.RFC3339)}}
	if !claudePlanExhausted(q, now) || claudePlanExhausted(q, reset) {
		t.Error("expected confirmed shared rejection only until the unified reset")
	}
	q.cooldownSignals["Anthropic-Ratelimit-Unified-Representative-Claim"] = "overage"
	if claudePlanExhausted(q, now) {
		t.Error("overage claim must not open a paid route")
	}
}
