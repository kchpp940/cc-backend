// Copyright (C) NHR@FAU, University Erlangen-Nuremberg.
// All rights reserved. This file is part of cc-backend.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.
package repository

import (
	"context"
	"testing"
	"time"

	"github.com/ClusterCockpit/cc-lib/v2/schema"
	_ "github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func setupTokenTest(t *testing.T) *ProjectTokenRepository {
	t.Helper()
	_ = setup(t)
	return GetProjectTokenRepository()
}

func createManagerUser(t *testing.T, r *UserRepository, username string, projects []string) {
	t.Helper()
	user := &schema.User{
		Username:   username,
		Roles:      []string{"manager"},
		Projects:   projects,
		AuthSource: schema.AuthViaLocalPassword,
	}
	err := r.AddUser(user)
	require.NoError(t, err)
	t.Cleanup(func() {
		r.DelUser(username)
	})
}

func TestCreateToken(t *testing.T) {
	r := setupTokenTest(t)
	ur := GetUserRepository()

	createManagerUser(t, ur, "tokenmanager1", []string{"proj_alpha"})

	t.Run("create ro token", func(t *testing.T) {
		result, err := r.CreateToken("proj_alpha", TokenScopeRO, 24*time.Hour, "tokenmanager1", "read-only token")
		require.NoError(t, err)
		assert.NotEmpty(t, result.PlainText)
		assert.True(t, len(result.PlainText) > 10)
		assert.Equal(t, "ccpt_", result.PlainText[:5])
		assert.Equal(t, "proj_alpha", result.Token.Project)
		assert.Equal(t, TokenScopeRO, result.Token.Scope)
		assert.Equal(t, "tokenmanager1", result.Token.CreatedBy)
		assert.Equal(t, "read-only token", result.Token.Label)
		assert.NotZero(t, result.Token.ExpiresAt)
		assert.NotZero(t, result.Token.CreatedAt)
	})

	t.Run("create rw token", func(t *testing.T) {
		result, err := r.CreateToken("proj_alpha", TokenScopeRW, 48*time.Hour, "tokenmanager1", "read-write token")
		require.NoError(t, err)
		assert.Equal(t, TokenScopeRW, result.Token.Scope)
		assert.Equal(t, "read-write token", result.Token.Label)
	})
}

func TestAuthTokenViaProjectToken(t *testing.T) {
	r := setupTokenTest(t)
	ur := GetUserRepository()

	createManagerUser(t, ur, "authmanager1", []string{"proj_beta"})

	result, err := r.CreateToken("proj_beta", TokenScopeRW, 24*time.Hour, "authmanager1", "auth test token")
	require.NoError(t, err)

	t.Run("valid token authenticates", func(t *testing.T) {
		user, token, err := r.AuthViaProjectToken(result.PlainText)
		require.NoError(t, err)
		require.NotNil(t, user)
		require.NotNil(t, token)
		assert.Equal(t, "authmanager1", user.Username)
		assert.Equal(t, "proj_beta", token.Project)
		assert.Equal(t, TokenScopeRW, token.Scope)
	})

	t.Run("wrong token returns nil", func(t *testing.T) {
		user, token, err := r.AuthViaProjectToken("ccpt_invalidtoken1234567890abcdef")
		require.NoError(t, err)
		assert.Nil(t, user)
		assert.Nil(t, token)
	})

	t.Run("empty token returns nil", func(t *testing.T) {
		user, token, err := r.AuthViaProjectToken("")
		require.NoError(t, err)
		assert.Nil(t, user)
		assert.Nil(t, token)
	})

	t.Run("non-ccpt prefix returns nil", func(t *testing.T) {
		user, token, err := r.AuthViaProjectToken("some_other_token_format")
		require.NoError(t, err)
		assert.Nil(t, user)
		assert.Nil(t, token)
	})
}

func TestRevokeToken(t *testing.T) {
	r := setupTokenTest(t)
	ur := GetUserRepository()

	createManagerUser(t, ur, "revokemanager1", []string{"proj_gamma"})
	createManagerUser(t, ur, "revokemanager2", []string{"proj_delta"})

	t.Run("manager can revoke own project token", func(t *testing.T) {
		result, err := r.CreateToken("proj_gamma", TokenScopeRO, 24*time.Hour, "revokemanager1", "to revoke")
		require.NoError(t, err)

		err = r.RevokeToken(result.Token.ID, "revokemanager1")
		require.NoError(t, err)

		_, err = r.GetTokenByID(result.Token.ID)
		assert.Error(t, err, "Token should not exist after revocation")
	})

	t.Run("manager cannot revoke other project token", func(t *testing.T) {
		result, err := r.CreateToken("proj_gamma", TokenScopeRO, 24*time.Hour, "revokemanager1", "cross project")
		require.NoError(t, err)

		err = r.RevokeToken(result.Token.ID, "revokemanager2")
		assert.Error(t, err, "Manager should not be able to revoke token for project they don't manage")
		assert.Contains(t, err.Error(), "not authorized")
	})

	t.Run("revoking non-existent token fails", func(t *testing.T) {
		err := r.RevokeToken(99999, "revokemanager1")
		assert.Error(t, err)
	})
}

func TestListTokens(t *testing.T) {
	r := setupTokenTest(t)
	ur := GetUserRepository()

	createManagerUser(t, ur, "listmanager1", []string{"proj_epsilon"})

	result1, err := r.CreateToken("proj_epsilon", TokenScopeRO, 24*time.Hour, "listmanager1", "token 1")
	require.NoError(t, err)
	result2, err := r.CreateToken("proj_epsilon", TokenScopeRW, 48*time.Hour, "listmanager1", "token 2")
	require.NoError(t, err)

	tokens, err := r.ListTokens("proj_epsilon")
	require.NoError(t, err)
	assert.Len(t, tokens, 2)

	tokenIDs := make([]int64, len(tokens))
	for i, t := range tokens {
		tokenIDs[i] = t.ID
	}
	assert.Contains(t, tokenIDs, result1.Token.ID)
	assert.Contains(t, tokenIDs, result2.Token.ID)

	t.Run("list only returns non-expired tokens", func(t *testing.T) {
		_, err := r.CreateToken("proj_epsilon", TokenScopeRO, -1*time.Second, "listmanager1", "already expired")
		require.NoError(t, err)

		tokens, err := r.ListTokens("proj_epsilon")
		require.NoError(t, err)
		assert.Len(t, tokens, 2, "Expired tokens should not be listed")
	})

	t.Run("list different project returns empty", func(t *testing.T) {
		tokens, err := r.ListTokens("proj_nonexistent")
		require.NoError(t, err)
		assert.Len(t, tokens, 0)
	})
}

func TestDeleteExpiredTokens(t *testing.T) {
	r := setupTokenTest(t)
	ur := GetUserRepository()

	createManagerUser(t, ur, "expiremanager1", []string{"proj_zeta"})

	_, err := r.CreateToken("proj_zeta", TokenScopeRO, -1*time.Second, "expiremanager1", "expired 1")
	require.NoError(t, err)
	_, err = r.CreateToken("proj_zeta", TokenScopeRW, 24*time.Hour, "expiremanager1", "valid 1")
	require.NoError(t, err)

	n, err := r.DeleteExpiredTokens()
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)

	tokens, err := r.ListTokens("proj_zeta")
	require.NoError(t, err)
	assert.Len(t, tokens, 1)
	assert.Equal(t, "valid 1", tokens[0].Label)
}

func TestTokenHashUniqueness(t *testing.T) {
	r := setupTokenTest(t)
	ur := GetUserRepository()

	createManagerUser(t, ur, "hashmanager1", []string{"proj_eta"})

	result1, err := r.CreateToken("proj_eta", TokenScopeRO, 24*time.Hour, "hashmanager1", "token 1")
	require.NoError(t, err)
	result2, err := r.CreateToken("proj_eta", TokenScopeRW, 24*time.Hour, "hashmanager1", "token 2")
	require.NoError(t, err)

	assert.NotEqual(t, result1.PlainText, result2.PlainText, "Each token should be unique")
	assert.NotEqual(t, result1.Token.TokenHash, result2.Token.TokenHash, "Each token hash should be unique")
}

func TestGetProjectTokenFromContext(t *testing.T) {
	t.Run("token in context", func(t *testing.T) {
		token := &ProjectAPIToken{
			ID:      1,
			Project: "proj_ctx",
			Scope:   TokenScopeRW,
		}
		ctx := context.WithValue(context.Background(), ContextProjectTokenKey, token)
		retrieved := GetProjectTokenFromContext(ctx)
		require.NotNil(t, retrieved)
		assert.Equal(t, "proj_ctx", retrieved.Project)
		assert.Equal(t, TokenScopeRW, retrieved.Scope)
	})

	t.Run("no token in context", func(t *testing.T) {
		ctx := context.Background()
		retrieved := GetProjectTokenFromContext(ctx)
		assert.Nil(t, retrieved)
	})
}

func TestTokenScopeCanWrite(t *testing.T) {
	assert.True(t, TokenScopeRW.CanWrite())
	assert.False(t, TokenScopeRO.CanWrite())
}

func TestTokenScopeString(t *testing.T) {
	assert.Equal(t, "ro", TokenScopeRO.String())
	assert.Equal(t, "rw", TokenScopeRW.String())
}

func TestCheckProjectScope(t *testing.T) {
	t.Run("admin bypasses all checks", func(t *testing.T) {
		admin := &schema.User{
			Username: "admin1",
			Roles:    []string{"admin"},
			Projects: []string{},
		}
		ctx := context.WithValue(context.Background(), ContextUserKey, admin)
		err := CheckProjectScope(ctx, "any_project", true)
		assert.NoError(t, err)
	})

	t.Run("manager with correct project - no write required", func(t *testing.T) {
		manager := &schema.User{
			Username: "mgr1",
			Roles:    []string{"manager"},
			Projects: []string{"proj_test"},
		}
		ctx := context.WithValue(context.Background(), ContextUserKey, manager)
		err := CheckProjectScope(ctx, "proj_test", false)
		assert.NoError(t, err)
	})

	t.Run("manager with correct project - write required", func(t *testing.T) {
		manager := &schema.User{
			Username: "mgr2",
			Roles:    []string{"manager"},
			Projects: []string{"proj_test"},
		}
		ctx := context.WithValue(context.Background(), ContextUserKey, manager)
		err := CheckProjectScope(ctx, "proj_test", true)
		assert.NoError(t, err)
	})

	t.Run("manager with wrong project", func(t *testing.T) {
		manager := &schema.User{
			Username: "mgr3",
			Roles:    []string{"manager"},
			Projects: []string{"proj_other"},
		}
		ctx := context.WithValue(context.Background(), ContextUserKey, manager)
		err := CheckProjectScope(ctx, "proj_test", false)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "not authorized for project")
	})

	t.Run("ro token - correct project, no write required", func(t *testing.T) {
		token := &ProjectAPIToken{
			Project: "proj_token",
			Scope:   TokenScopeRO,
		}
		ctx := context.WithValue(context.Background(), ContextProjectTokenKey, token)
		err := CheckProjectScope(ctx, "proj_token", false)
		assert.NoError(t, err)
	})

	t.Run("ro token - correct project, write required", func(t *testing.T) {
		token := &ProjectAPIToken{
			Project: "proj_token",
			Scope:   TokenScopeRO,
		}
		ctx := context.WithValue(context.Background(), ContextProjectTokenKey, token)
		err := CheckProjectScope(ctx, "proj_token", true)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "read-only scope")
	})

	t.Run("rw token - correct project, write required", func(t *testing.T) {
		token := &ProjectAPIToken{
			Project: "proj_token",
			Scope:   TokenScopeRW,
		}
		ctx := context.WithValue(context.Background(), ContextProjectTokenKey, token)
		err := CheckProjectScope(ctx, "proj_token", true)
		assert.NoError(t, err)
	})

	t.Run("token - wrong project", func(t *testing.T) {
		token := &ProjectAPIToken{
			Project: "proj_other",
			Scope:   TokenScopeRW,
		}
		ctx := context.WithValue(context.Background(), ContextProjectTokenKey, token)
		err := CheckProjectScope(ctx, "proj_wrong", true)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "but request is for")
	})

	t.Run("no user and no token", func(t *testing.T) {
		ctx := context.Background()
		err := CheckProjectScope(ctx, "any_project", false)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "no authenticated user or project token")
	})
}
