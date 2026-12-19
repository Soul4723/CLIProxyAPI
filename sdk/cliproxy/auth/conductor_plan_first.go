package auth

import (
	"context"
	"strings"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/thinking"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/util"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

func isPlanFirstModel(cfg *internalconfig.Config, model string) bool {
	if cfg == nil || len(cfg.Routing.PlanFirstModels) == 0 {
		return false
	}
	parsed := thinking.ParseSuffix(strings.TrimSpace(model))
	if parsed.ModelName != "" {
		model = parsed.ModelName
	}
	for _, configured := range cfg.Routing.PlanFirstModels {
		if strings.EqualFold(strings.TrimSpace(configured), strings.TrimSpace(model)) {
			return true
		}
	}
	return false
}

func planFirstHomeModeError() error {
	return &Error{Code: "auth_unavailable", Message: "plan-first model routing is unavailable in CLIProxyAPIHome mode"}
}

// Consider the entire eligible pool before pins, affinity, and retries narrow it.
// A failed attempt is not evidence that a subscription is out of quota.
func (m *Manager) planFirstTierCandidates(ctx context.Context, cfg *internalconfig.Config, routeModel string, opts cliproxyexecutor.Options, candidates []*Auth, now time.Time) []*Auth {
	var plans, paid []*Auth
	weighted := selectorRequiresPositiveWeight(m.selector)
	for _, candidate := range candidates {
		if candidate == nil {
			continue
		}
		if weighted && authWeight(candidate) <= 0 {
			continue
		}
		switch planFirstCredentialTier(cfg, candidate) {
		case "plan":
			plans = append(plans, candidate)
		case "paid":
			paid = append(paid, candidate)
		}
	}
	if len(plans) == 0 || len(paid) == 0 {
		return plans
	}
	exhaustedPlans := 0
	for _, plan := range plans {
		candidate, _ := m.quotaCandidate(ctx, cfg, plan, routeModel, opts)
		_, _, exhausted, skipped := candidateQuotaBlock(candidate, now)
		if skipped {
			continue
		}
		if plan.Provider == "claude" && plan.Quota.Reason == "credential_quota" {
			// A later sign-in failure is independent of an already confirmed
			// rejection. Never bill during the grace period after the reset.
			exhausted = claudePlanExhausted(plan.Quota, now)
		}
		if !exhausted {
			return plans
		}
		exhaustedPlans++
	}
	if exhaustedPlans == 0 {
		return plans
	}
	return paid
}

// Older verification probes retained Claude's rejection headers but dropped
// the exhaustion flag. Accept only an explicit shared window tied to this
// credential cooldown, never passive usage, overage, or a generic retry hint.
func claudePlanExhausted(q QuotaState, now time.Time) bool {
	if !q.Exceeded || !q.NextRecoverAt.After(now) || len(q.cooldownSignals) == 0 {
		return false
	}
	const prefix = "Anthropic-Ratelimit-Unified-"
	unified := strings.EqualFold(q.cooldownSignals[prefix+"Status"], "rejected")
	if !q.Exhausted && !unified {
		return false
	}
	var sharedWindow bool
	for _, window := range []string{"7d", "5h"} {
		if !strings.EqualFold(q.cooldownSignals[claudeUnifiedWindowHeader(window, "Status")], "rejected") {
			continue
		}
		sharedWindow = true
		reset, ok := util.ParseClaudeReset(q.cooldownSignals[claudeUnifiedWindowHeader(window, "Reset")])
		if !ok || !reset.After(now) || reset.After(q.NextRecoverAt) {
			continue
		}
		// Require the matching stored deadline for legacy records. The Claude
		// parser adds up to 30s grace. Retry-After never extends paid access.
		if q.Exhausted || q.NextRecoverAt.Unix()-reset.Unix() <= 30 {
			return true
		}
	}
	// A confirmed shared rejection can omit the individual windows.
	// Never substitute a later unified deadline for an expired explicit one.
	if !q.Exhausted || sharedWindow || !unified {
		return false
	}
	claim := strings.ToLower(q.cooldownSignals[prefix+"Representative-Claim"])
	if claim != "" && claim != "seven_day" && claim != "five_hour" {
		return false
	}
	reset, ok := util.ParseClaudeReset(q.cooldownSignals[prefix+"Reset"])
	return ok && reset.After(now) && !reset.After(q.NextRecoverAt)
}

func planFirstCredentialTier(cfg *internalconfig.Config, candidate *Auth) string {
	if candidate == nil {
		return ""
	}
	switch candidate.AuthKind() {
	case AuthKindOAuth:
		return "plan"
	case AuthKindAPIKey:
		compatName := ""
		if candidate.Attributes != nil {
			compatName = strings.TrimSpace(candidate.Attributes["compat_name"])
		}
		if compatName != "" && cfg != nil {
			for _, name := range cfg.Routing.PlanKeyProviders {
				if strings.EqualFold(strings.TrimSpace(name), compatName) {
					return "plan"
				}
			}
		}
		return "paid"
	default:
		return ""
	}
}

func filterAuthsToIDs(auths, keep []*Auth) []*Auth {
	if len(auths) == 0 {
		return auths
	}
	ids := make(map[string]struct{}, len(keep))
	for _, auth := range keep {
		if auth != nil {
			ids[auth.ID] = struct{}{}
		}
	}
	filtered := make([]*Auth, 0, len(auths))
	for _, auth := range auths {
		if auth == nil {
			continue
		}
		if _, ok := ids[auth.ID]; ok {
			filtered = append(filtered, auth)
		}
	}
	return filtered
}
