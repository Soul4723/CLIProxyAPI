package claude

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/MoeForge/moego/ojson"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/api/handlers"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	coreexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"gopkg.in/yaml.v3"
)

func TestClaudeRequestAliases(t *testing.T) {
	input := []byte(`config-version: 8
client:
  claude:
    request-model-aliases:
      claude-opus-5-5: opus-heavy
      claude/claude-sonnet-5-5: sonnet-heavy
      claude/claude-sonnet-5-5-lean: sonnet-lean
      chained: claude-opus-5-5
`)
	cfg, err := config.ParseConfigBytes(input)
	if err != nil {
		t.Fatal(err)
	}
	serialized, err := yaml.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err = config.ParseConfigBytes(serialized)
	if err != nil {
		t.Fatal(err)
	}
	var called int32
	var got coreexecutor.Request
	var opts coreexecutor.Options
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(&issue7711ClaudeExecutor{called: &called, gotRequest: &got, gotOptions: &opts})
	const authID = "claude-request-alias-test"
	if _, err := manager.Register(coreauth.WithSkipPersist(context.Background()), &coreauth.Auth{ID: authID, Provider: "claude", Status: coreauth.StatusActive, Attributes: map[string]string{coreauth.AttributeAuthKind: coreauth.AuthKindOAuth}}); err != nil {
		t.Fatal(err)
	}
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(authID, "claude", []*registry.ModelInfo{{ID: "opus-heavy"}, {ID: "sonnet-heavy"}, {ID: "sonnet-lean"}})
	t.Cleanup(func() { reg.UnregisterClient(authID) })
	handler := NewClaudeCodeAPIHandler(handlers.NewBaseAPIHandlers(&cfg.SDKConfig, manager))
	router := gin.New()
	router.POST("/v1/messages", handler.ClaudeMessages)
	router.POST("/v1/messages/count_tokens", handler.ClaudeCountTokens)
	for _, tc := range []struct {
		input, expected string
		stream, count   bool
	}{
		{"claude-opus-5-5", "opus-heavy", true, false},
		{"claude/claude-sonnet-5-5", "sonnet-heavy", false, false},
		{"claude/claude-sonnet-5-5-lean", "sonnet-lean", false, true},
		{"claude-opus-5-5(high)", "opus-heavy(high)", false, false},
		{"sonnet-lean", "sonnet-lean", false, false},
		{"other/claude-opus-5-5", "", false, false},
		{"claude-opus-4-8", "", false, false},
		{"chained", "", false, false},
	} {
		t.Run(tc.input, func(t *testing.T) {
			path := "/v1/messages"
			if tc.count {
				path += "/count_tokens"
			}
			body := fmt.Sprintf(`{"model":%q,"stream":%t,"max_tokens":1,"messages":[{"role":"user","content":"claude-opus-5-5"}]}`, tc.input, tc.stream)
			rec := httptest.NewRecorder()
			before := called
			router.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, strings.NewReader(body)))
			if tc.expected == "" {
				if rec.Code != http.StatusBadRequest || called != before {
					t.Fatalf("unknown name should fail without execution, got %d", rec.Code)
				}
				return
			}
			if rec.Code != http.StatusOK || called == before {
				t.Fatalf("expected execution, got HTTP %d: %s", rec.Code, rec.Body.String())
			}
			if got.Model != tc.expected || ojson.GetBytes(got.Payload, "model").String() != tc.expected || ojson.GetBytes(got.Payload, "messages.0.content").String() != "claude-opus-5-5" {
				t.Fatalf("routed %q, payload %s, expected %q", got.Model, got.Payload, tc.expected)
			}
		})
	}
	for _, m := range handler.Models() {
		if strings.HasPrefix(fmt.Sprint(m["id"]), "claude/") || m["id"] == "claude-opus-5-5" {
			t.Fatal("request alias leaked into model discovery")
		}
	}
}
