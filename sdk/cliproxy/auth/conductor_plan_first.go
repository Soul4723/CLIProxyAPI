package auth

import (
	"context"
	"strconv"
	"strings"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/thinking"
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
		if reset := claudePlanRejectionReset(plan); !reset.IsZero() {
			// A later sign-in failure is independent of an already confirmed
			// rejection. Never bill during the grace period after the reset.
			exhausted = reset.After(now)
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
func claudePlanRejectionReset(plan *Auth) time.Time {
	q := plan.Quota
	if plan.Provider != "claude" || !q.Exceeded || q.Reason != "credential_quota" || q.cooldownSignals == nil {
		return time.Time{}
	}
	const prefix = "Anthropic-Ratelimit-Unified-"
	if !strings.EqualFold(q.cooldownSignals[prefix+"Status"], "rejected") {
		return time.Time{}
	}
	for _, window := range []string{"7d", "5h"} {
		if !strings.EqualFold(q.cooldownSignals[claudeUnifiedWindowHeader(window, "Status")], "rejected") {
			continue
		}
		seconds, err := strconv.ParseInt(q.cooldownSignals[claudeUnifiedWindowHeader(window, "Reset")], 10, 64)
		if err != nil || seconds <= 0 {
			continue
		}
		reset := time.Unix(seconds, 0)
		// The Claude parser adds up to 30 seconds of grace before the
		// cooldown is recorded. Bucket both deadlines to whole seconds.
		if grace := q.NextRecoverAt.Unix() - seconds; grace >= 0 && grace <= 30 {
			return reset
		}
	}
	return time.Time{}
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
