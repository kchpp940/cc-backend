// Copyright (C) NHR@FAU, University Erlangen-Nuremberg.
// All rights reserved. This file is part of cc-backend.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package repository

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"sync"
	"time"

	cclog "github.com/ClusterCockpit/cc-lib/v2/ccLogger"
	"github.com/ClusterCockpit/cc-lib/v2/schema"
	sq "github.com/Masterminds/squirrel"
	"github.com/jmoiron/sqlx"
)

const ContextProjectTokenKey ContextKey = "project_token"

func GetProjectTokenFromContext(ctx context.Context) *ProjectAPIToken {
	x := ctx.Value(ContextProjectTokenKey)
	if x == nil {
		return nil
	}
	return x.(*ProjectAPIToken)
}

type TokenScope string

const (
	TokenScopeRO TokenScope = "ro"
	TokenScopeRW TokenScope = "rw"
)

func (s TokenScope) CanWrite() bool {
	return s == TokenScopeRW
}

func (s TokenScope) String() string {
	return string(s)
}

func CheckProjectScope(ctx context.Context, requiredProject string, requireWrite bool) error {
	user := GetUserFromContext(ctx)
	if user != nil && user.HasRole(schema.RoleAdmin) {
		return nil
	}

	token := GetProjectTokenFromContext(ctx)
	if token == nil {
		if user != nil {
			if user.HasProject(requiredProject) {
				return nil
			}
			return fmt.Errorf("user '%s' is not authorized for project '%s'", user.Username, requiredProject)
		}
		return fmt.Errorf("no authenticated user or project token")
	}

	if token.Project != requiredProject {
		return fmt.Errorf("project token is for project '%s', but request is for '%s'", token.Project, requiredProject)
	}

	if requireWrite && !token.Scope.CanWrite() {
		return fmt.Errorf("project token has read-only scope, but write access is required")
	}

	return nil
}

type ProjectAPIToken struct {
	ID        int64      `json:"id"`
	TokenHash string     `json:"-"`
	Project   string     `json:"project"`
	Scope     TokenScope `json:"scope"`
	ExpiresAt int64      `json:"expires_at"`
	CreatedBy string     `json:"created_by"`
	CreatedAt int64      `json:"created_at"`
	Label     string     `json:"label"`
}

type CreateTokenResult struct {
	Token     ProjectAPIToken `json:"token"`
	PlainText string          `json:"plain_token"`
}

var (
	projectTokenRepoOnce     sync.Once
	projectTokenRepoInstance *ProjectTokenRepository
)

type ProjectTokenRepository struct {
	DB     *sqlx.DB
	driver string
}

func GetProjectTokenRepository() *ProjectTokenRepository {
	projectTokenRepoOnce.Do(func() {
		db := GetConnection()
		projectTokenRepoInstance = &ProjectTokenRepository{
			DB:     db.DB,
			driver: db.Driver,
		}
	})
	return projectTokenRepoInstance
}

func hashToken(plain string) string {
	h := sha256.Sum256([]byte(plain))
	return hex.EncodeToString(h[:])
}

func generatePlainToken() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return "ccpt_" + hex.EncodeToString(b), nil
}

func (r *ProjectTokenRepository) CreateToken(project string, scope TokenScope, expiresIn time.Duration, createdBy string, label string) (*CreateTokenResult, error) {
	plain, err := generatePlainToken()
	if err != nil {
		return nil, fmt.Errorf("generating token: %w", err)
	}

	tokenHash := hashToken(plain)
	now := time.Now().Unix()
	expiresAt := time.Now().Add(expiresIn).Unix()

	result, err := sq.Insert("project_api_token").
		Columns("token_hash", "project", "scope", "expires_at", "created_by", "created_at", "label").
		Values(tokenHash, project, string(scope), expiresAt, createdBy, now, label).
		RunWith(r.DB).Exec()
	if err != nil {
		return nil, fmt.Errorf("inserting token: %w", err)
	}

	id, _ := result.LastInsertId()

	cclog.Infof("project API token created: project=%s scope=%s created_by=%s label=%s", project, scope, createdBy, label)

	return &CreateTokenResult{
		Token: ProjectAPIToken{
			ID:        id,
			TokenHash: tokenHash,
			Project:   project,
			Scope:     scope,
			ExpiresAt: expiresAt,
			CreatedBy: createdBy,
			CreatedAt: now,
			Label:     label,
		},
		PlainText: plain,
	}, nil
}

func (r *ProjectTokenRepository) RevokeToken(tokenID int64, revokedBy string) error {
	token, err := r.GetTokenByID(tokenID)
	if err != nil {
		return fmt.Errorf("token not found: %w", err)
	}

	user, err := GetUserRepository().GetUser(revokedBy)
	if err != nil {
		return fmt.Errorf("user not found: %w", err)
	}

	if !user.HasRole(schema.RoleAdmin) && !user.HasProject(token.Project) {
		return fmt.Errorf("user '%s' is not authorized to revoke tokens for project '%s'", revokedBy, token.Project)
	}

	if _, err := sq.Delete("project_api_token").Where("id = ?", tokenID).RunWith(r.DB).Exec(); err != nil {
		return fmt.Errorf("deleting token: %w", err)
	}

	cclog.Infof("project API token revoked: id=%d project=%s revoked_by=%s", tokenID, token.Project, revokedBy)
	return nil
}

func (r *ProjectTokenRepository) ListTokens(project string) ([]ProjectAPIToken, error) {
	now := time.Now().Unix()
	rows, err := sq.Select("id", "token_hash", "project", "scope", "expires_at", "created_by", "created_at", "label").
		From("project_api_token").
		Where("project = ?", project).
		Where("expires_at > ?", now).
		OrderBy("created_at DESC").
		RunWith(r.DB).Query()
	if err != nil {
		return nil, fmt.Errorf("listing tokens: %w", err)
	}
	defer rows.Close()

	tokens := make([]ProjectAPIToken, 0)
	for rows.Next() {
		var t ProjectAPIToken
		if err := rows.Scan(&t.ID, &t.TokenHash, &t.Project, &t.Scope, &t.ExpiresAt, &t.CreatedBy, &t.CreatedAt, &t.Label); err != nil {
			return nil, fmt.Errorf("scanning token: %w", err)
		}
		tokens = append(tokens, t)
	}
	return tokens, nil
}

func (r *ProjectTokenRepository) GetTokenByID(tokenID int64) (*ProjectAPIToken, error) {
	var t ProjectAPIToken
	err := sq.Select("id", "token_hash", "project", "scope", "expires_at", "created_by", "created_at", "label").
		From("project_api_token").
		Where("id = ?", tokenID).
		RunWith(r.DB).QueryRow().Scan(&t.ID, &t.TokenHash, &t.Project, &t.Scope, &t.ExpiresAt, &t.CreatedBy, &t.CreatedAt, &t.Label)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, fmt.Errorf("token with id %d not found", tokenID)
		}
		return nil, fmt.Errorf("getting token: %w", err)
	}
	return &t, nil
}

func (r *ProjectTokenRepository) GetTokenByHash(tokenHash string) (*ProjectAPIToken, error) {
	var t ProjectAPIToken
	err := sq.Select("id", "token_hash", "project", "scope", "expires_at", "created_by", "created_at", "label").
		From("project_api_token").
		Where("token_hash = ?", tokenHash).
		RunWith(r.DB).QueryRow().Scan(&t.ID, &t.TokenHash, &t.Project, &t.Scope, &t.ExpiresAt, &t.CreatedBy, &t.CreatedAt, &t.Label)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("getting token by hash: %w", err)
	}
	return &t, nil
}

func (r *ProjectTokenRepository) AuthViaProjectToken(rawToken string) (*schema.User, *ProjectAPIToken, error) {
	if rawToken == "" {
		return nil, nil, nil
	}

	if len(rawToken) < 8 || rawToken[:5] != "ccpt_" {
		return nil, nil, nil
	}

	tokenHash := hashToken(rawToken)
	token, err := r.GetTokenByHash(tokenHash)
	if err != nil {
		return nil, nil, err
	}
	if token == nil {
		return nil, nil, nil
	}

	if time.Now().Unix() > token.ExpiresAt {
		return nil, nil, fmt.Errorf("token expired")
	}

	user, err := GetUserRepository().GetUser(token.CreatedBy)
	if err != nil {
		return nil, nil, fmt.Errorf("token creator not found: %w", err)
	}

	return user, token, nil
}

func (r *ProjectTokenRepository) DeleteExpiredTokens() (int64, error) {
	now := time.Now().Unix()
	result, err := sq.Delete("project_api_token").Where("expires_at <= ?", now).RunWith(r.DB).Exec()
	if err != nil {
		return 0, fmt.Errorf("deleting expired tokens: %w", err)
	}
	n, _ := result.RowsAffected()
	if n > 0 {
		cclog.Infof("cleaned up %d expired project API tokens", n)
	}
	return n, nil
}
