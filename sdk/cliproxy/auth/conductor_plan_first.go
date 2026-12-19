package auth

import (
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

func planFirstTierCandidates(m *Manager, cfg *internalconfig.Config, routeModel string, candidates []*Auth, now time.Time) []*Auth {
	var plans, paid []*Auth
	for _, candidate := range candidates {
		if candidate == nil {
			continue
		}
		if selectorRequiresPositiveWeight(m.selector) && authWeight(candidate) <= 0 {
			continue
		}
		switch planFirstCredentialTier(cfg, candidate) {
		case "plan":
			plans = append(plans, candidate)
		case "paid":
			paid = append(paid, candidate)
		}
	}
	if len(plans) == 0 {
		return nil
	}
	for _, plan := range plans {
		candidate := planFirstQuotaCandidate(m, cfg, plan, routeModel)
		_, _, exhausted, skipped := candidateQuotaBlock(candidate, now)
		if !exhausted || skipped {
			return plans
		}
	}
	if len(paid) == 0 {
		return plans
	}
	return paid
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

func planFirstQuotaCandidate(m *Manager, cfg *internalconfig.Config, auth *Auth, routeModel string) usageLimitCandidate {
	baseSelection := m.selectionModelForAuth(auth, routeModel)
	effectiveSelection := antigravityCheckModelForRequest(nil, auth, routeModel, baseSelection, cliproxyexecutor.Options{}, cfg)
	candidate := usageLimitCandidate{auth: auth, selectionModel: effectiveSelection}
	if !sameCanonicalModelKey(effectiveSelection, baseSelection) {
		candidate.stateModels = []string{effectiveSelection}
		return candidate
	}
	upstreamModels, pooled, _, _ := m.executionModelCandidatesWithAliasRotation(auth, routeModel, false)
	for _, upstreamModel := range upstreamModels {
		candidate.stateModels = append(candidate.stateModels, m.stateModelForExecution(auth, routeModel, upstreamModel, pooled))
	}
	return candidate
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
