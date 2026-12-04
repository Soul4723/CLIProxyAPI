package auth

import (
	"context"
	"net/http"
	"sort"
	"sync/atomic"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	log "github.com/sirupsen/logrus"
)

const (
	// defaultQuotaRecheckIntervalSeconds matches the config default for
	// routing.cooldown.quota-recheck-interval-seconds.
	defaultQuotaRecheckIntervalSeconds = 900
	// quotaRecheckMinRemaining skips cooldowns that end soon anyway.
	quotaRecheckMinRemaining = 10 * time.Minute
	// quotaRecheckProbeTimeout bounds one background probe so a stalled
	// upstream cannot hold up the sequential recheck round. Like the management
	// APICall timeout, this is a deliberate exception to the no-timeout rule in
	// AGENTS.md: the probe is a one-word ping, never a client stream.
	quotaRecheckProbeTimeout = 60 * time.Second
	// quotaRecheckPollInterval is how often the loop re-reads the configured
	// interval, so config reloads take effect without a restart.
	quotaRecheckPollInterval = 30 * time.Second
)

var quotaRecheckIntervalSeconds atomic.Int64

func init() {
	quotaRecheckIntervalSeconds.Store(defaultQuotaRecheckIntervalSeconds)
}

// SetQuotaRecheckIntervalSeconds configures how often long quota cooldowns are
// rechecked with an account-pinned probe. 0 or negative turns the recheck off.
func SetQuotaRecheckIntervalSeconds(seconds int) {
	quotaRecheckIntervalSeconds.Store(int64(seconds))
}

// quotaRecheckInterval returns the active recheck interval, or 0 when the
// recheck is off (interval <= 0 or cooling disabled globally).
func quotaRecheckInterval() time.Duration {
	if quotaCooldownDisabled.Load() {
		return 0
	}
	seconds := quotaRecheckIntervalSeconds.Load()
	if seconds <= 0 {
		return 0
	}
	return time.Duration(seconds) * time.Second
}

// StartQuotaRecheck launches a background loop that periodically probes
// credentials held in a long quota cooldown, so a quota that came back before
// the announced reset (early reset, plan change, wrong reset time) is noticed.
// Only one loop is kept alive; starting a new one cancels the previous run.
// The loop stops when parent is canceled.
func (m *Manager) StartQuotaRecheck(parent context.Context) {
	if m == nil {
		return
	}
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancel(parent)
	m.mu.Lock()
	cancelPrev := m.quotaRecheckCancel
	m.quotaRecheckCancel = cancel
	m.mu.Unlock()
	if cancelPrev != nil {
		cancelPrev()
	}
	go m.runQuotaRecheckLoop(ctx)
}

func (m *Manager) runQuotaRecheckLoop(ctx context.Context) {
	ticker := time.NewTicker(quotaRecheckPollInterval)
	defer ticker.Stop()
	// Wall-clock time (Round(0) drops the monotonic reading) so a round is not
	// postponed by time the machine spent suspended.
	lastRound := time.Now().Round(0)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		interval := quotaRecheckInterval()
		if interval <= 0 || time.Now().Round(0).Sub(lastRound) < interval {
			continue
		}
		m.recheckQuotaCooldowns(ctx)
		// Measured from the end of the round so no credential is probed twice
		// within one interval, however long the round took.
		lastRound = time.Now().Round(0)
	}
}

type quotaRecheckTarget struct {
	model      string
	credential bool
}

// recheckQuotaCooldowns runs one recheck round: at most one probe per
// credential, one probe at a time, with no manager lock held while probing.
func (m *Manager) recheckQuotaCooldowns(ctx context.Context) {
	if m == nil || quotaRecheckInterval() <= 0 {
		return
	}
	cfg, _ := m.runtimeConfig.Load().(*internalconfig.Config)
	now := time.Now()
	var ids []string
	m.mu.RLock()
	for id, auth := range m.auths {
		if _, ok := quotaRecheckTargetFor(auth, cfg, now); ok {
			ids = append(ids, id)
		}
	}
	m.mu.RUnlock()
	sort.Strings(ids)

	for _, id := range ids {
		if ctx.Err() != nil || quotaRecheckInterval() <= 0 {
			return
		}
		// Re-read: an earlier probe, client traffic or a reload may have
		// changed this credential since the scan.
		auth, ok := m.GetByID(id)
		if !ok {
			continue
		}
		target, ok := quotaRecheckTargetFor(auth, cfg, time.Now())
		if !ok {
			continue
		}
		m.probeQuotaRecheckTarget(ctx, auth, target)
	}
}

func (m *Manager) probeQuotaRecheckTarget(ctx context.Context, auth *Auth, target quotaRecheckTarget) {
	probeCtx, cancel := context.WithTimeout(ctx, quotaRecheckProbeTimeout)
	_, errVerify := m.VerifyInference(probeCtx, auth.ID, target.model)
	cancel()

	scope := "model"
	if target.credential {
		scope = "credential"
	}
	entry := log.WithFields(log.Fields{
		"auth_index": auth.EnsureIndex(),
		"provider":   auth.Provider,
		"model":      target.model,
		"scope":      scope,
	})
	switch {
	case errVerify == nil:
		entry.Info("quota recheck: quota is back, cooldown released")
	case statusCodeFromError(errVerify) == http.StatusTooManyRequests:
		entry.Info("quota recheck: still limited, cooldown kept")
	default:
		entry.WithError(errVerify).Info("quota recheck: probe error, cooldown kept")
	}
}

// quotaRecheckTargetFor reports whether auth holds a quota cooldown worth an
// early probe and what to probe. It only reads auth.
func quotaRecheckTargetFor(auth *Auth, cfg *internalconfig.Config, now time.Time) (quotaRecheckTarget, bool) {
	if auth == nil || auth.Disabled || auth.Status == StatusDisabled || auth.RequiresSignIn {
		return quotaRecheckTarget{}, false
	}
	if quotaCooldownDisabledForAuthWithConfig(auth, cfg) {
		return quotaRecheckTarget{}, false
	}
	if auth.Quota.Exceeded && auth.Quota.Reason == "credential_quota" && auth.Quota.NextRecoverAt.After(now) {
		if auth.Quota.NextRecoverAt.Sub(now) <= quotaRecheckMinRemaining {
			return quotaRecheckTarget{}, false
		}
		return quotaRecheckTarget{model: quotaRecheckCredentialModel(auth, now), credential: true}, true
	}
	for _, key := range sortedModelStateKeys(auth) {
		if isQuotaRecheckModelState(auth.ModelStates[key], now) {
			return quotaRecheckTarget{model: key}, true
		}
	}
	return quotaRecheckTarget{}, false
}

// quotaRecheckCredentialModel picks a model the credential quota cooled, so the
// probe hits a model the credential serves. Models with their own independent
// cooldown beneath the credential quota are avoided. "" lets VerifyInference
// pick a model.
func quotaRecheckCredentialModel(auth *Auth, now time.Time) string {
	for _, key := range sortedModelStateKeys(auth) {
		state := auth.ModelStates[key]
		if state == nil || state.Status == StatusDisabled || !state.Quota.Exceeded {
			continue
		}
		if state.Quota.Reason != "quota" && state.Quota.Reason != "credential_quota" {
			continue
		}
		if state.credentialQuotaShadow != nil && isModelStateActiveCooldown(state.credentialQuotaShadow, now) {
			continue
		}
		return key
	}
	return ""
}

// isQuotaRecheckModelState reports a model-scoped quota cooldown (last error a
// 429 quota rejection) with more than quotaRecheckMinRemaining left.
func isQuotaRecheckModelState(state *ModelState, now time.Time) bool {
	if state == nil || state.Status == StatusDisabled || !isModelStateActiveCooldown(state, now) {
		return false
	}
	if !state.Quota.Exceeded || state.Quota.Reason != "quota" || state.Quota.NextRecoverAt.Sub(now) <= quotaRecheckMinRemaining {
		return false
	}
	return state.LastError != nil && state.LastError.StatusCode() == http.StatusTooManyRequests
}

func sortedModelStateKeys(auth *Auth) []string {
	if auth == nil || len(auth.ModelStates) == 0 {
		return nil
	}
	keys := make([]string, 0, len(auth.ModelStates))
	for key := range auth.ModelStates {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
