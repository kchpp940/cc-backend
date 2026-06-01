// Copyright (C) NHR@FAU, University Erlangen-Nuremberg.
// All rights reserved. This file is part of cc-backend.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strings"
	"sync"

	"github.com/ClusterCockpit/cc-backend/internal/config"
	"github.com/ClusterCockpit/cc-backend/internal/graph/model"
	cclog "github.com/ClusterCockpit/cc-lib/v2/ccLogger"
	"github.com/ClusterCockpit/cc-lib/v2/schema"
	sq "github.com/Masterminds/squirrel"
	"github.com/jmoiron/sqlx"
	"golang.org/x/crypto/bcrypt"
)

// Authentication and Role System:
//
// ClusterCockpit supports multiple authentication sources:
//   - Local: Username/password stored in database (password hashed with bcrypt)
//   - LDAP: External LDAP/Active Directory authentication
//   - JWT: Token-based authentication for API access
//
// Role Hierarchy (from highest to lowest privilege):
//   1. "admin" - Full system access, can manage all users and jobs
//   2. "support" - Can view all jobs but limited management capabilities
//   3. "manager" - Can manage specific projects and their users
//   4. "api" - Programmatic access for job submission/management
//   5. "user" - Default role, can only view own jobs
//
// Project Association:
//   - Managers have a list of projects they oversee
//   - Regular users' project membership is determined by job data
//   - Managers can view/manage all jobs within their projects

var (
	userRepoOnce     sync.Once
	userRepoInstance *UserRepository
)

type UserRepository struct {
	DB     *sqlx.DB
	driver string
}

func GetUserRepository() *UserRepository {
	userRepoOnce.Do(func() {
		db := GetConnection()

		userRepoInstance = &UserRepository{
			DB:     db.DB,
			driver: db.Driver,
		}
	})
	return userRepoInstance
}

// GetUser retrieves a user by username from the database.
// Returns the complete user record including hashed password, roles, and projects.
// Password field contains bcrypt hash for local auth users, empty for LDAP users.
func (r *UserRepository) GetUser(username string) (*schema.User, error) {
	user := &schema.User{Username: username}
	var hashedPassword, name, rawRoles, email, rawProjects sql.NullString
	if err := sq.Select("password", "ldap", "name", "roles", "email", "projects").From("hpc_user").
		Where("hpc_user.username = ?", username).RunWith(r.DB).
		QueryRow().Scan(&hashedPassword, &user.AuthSource, &name, &rawRoles, &email, &rawProjects); err != nil {
		if err != sql.ErrNoRows {
			_, file, line, _ := runtime.Caller(1)
			cclog.Warnf("Error while querying user '%v' from database (%s:%d): %v",
				username, filepath.Base(file), line, err)
		}
		return nil, err
	}

	user.Password = hashedPassword.String
	user.Name = name.String
	user.Email = email.String
	if rawRoles.Valid {
		if err := json.Unmarshal([]byte(rawRoles.String), &user.Roles); err != nil {
			cclog.Warn("Error while unmarshaling raw roles from DB")
			return nil, err
		}
	}
	if rawProjects.Valid {
		if err := json.Unmarshal([]byte(rawProjects.String), &user.Projects); err != nil {
			return nil, err
		}
	}

	return user, nil
}

func (r *UserRepository) GetLdapUsernames() ([]string, error) {
	var users []string
	rows, err := r.DB.Query(`SELECT username FROM hpc_user WHERE hpc_user.ldap = 1`)
	if err != nil {
		cclog.Warn("Error while querying usernames")
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var username string
		if err := rows.Scan(&username); err != nil {
			cclog.Warnf("Error while scanning for user '%s'", username)
			return nil, err
		}

		users = append(users, username)
	}

	return users, nil
}

// AddUser creates a new user in the database.
// Passwords are automatically hashed with bcrypt before storage.
// Auth source determines authentication method (local, LDAP, etc.).
//
// Required fields: Username, Roles
// Optional fields: Name, Email, Password, Projects, AuthSource
func (r *UserRepository) AddUser(user *schema.User) error {
	hasAPIRole := false
	hasManagerRole := false
	for _, role := range user.Roles {
		if role == schema.GetRoleString(schema.RoleAPI) {
			hasAPIRole = true
		}
		if role == schema.GetRoleString(schema.RoleManager) {
			hasManagerRole = true
		}
	}

	if user.Password == "" && !hasAPIRole && user.AuthSource != schema.AuthViaLDAP {
		return fmt.Errorf("only API and LDAP users are allowed to have a blank password")
	}

	cleanProjects := make([]string, 0, len(user.Projects))
	for _, p := range user.Projects {
		if p != "" {
			cleanProjects = append(cleanProjects, p)
		}
	}
	user.Projects = cleanProjects

	if hasManagerRole && len(user.Projects) == 0 {
		return fmt.Errorf("managers require at least one project")
	}

	if !hasManagerRole && len(user.Projects) > 0 {
		return fmt.Errorf("only managers can have assigned projects")
	}

	rolesJSON, _ := json.Marshal(user.Roles)
	projectsJSON, _ := json.Marshal(user.Projects)

	cols := []string{"username", "roles", "projects"}
	vals := []any{user.Username, string(rolesJSON), string(projectsJSON)}

	if user.Name != "" {
		cols = append(cols, "name")
		vals = append(vals, user.Name)
	}
	if user.Email != "" {
		cols = append(cols, "email")
		vals = append(vals, user.Email)
	}
	if user.Password != "" {
		password, err := bcrypt.GenerateFromPassword([]byte(user.Password), bcrypt.DefaultCost)
		if err != nil {
			cclog.Error("Error while encrypting new user password")
			return err
		}
		cols = append(cols, "password")
		vals = append(vals, string(password))
	}
	if user.AuthSource != -1 {
		cols = append(cols, "ldap")
		vals = append(vals, int(user.AuthSource))
	}

	if _, err := sq.Insert("hpc_user").Columns(cols...).Values(vals...).RunWith(r.DB).Exec(); err != nil {
		cclog.Errorf("Error while inserting new user '%v' into DB", user.Username)
		return err
	}

	cclog.Infof("new user %#v created (roles: %s, auth-source: %d, projects: %s)", user.Username, rolesJSON, user.AuthSource, projectsJSON)

	// DEPRECATED: SUPERSEDED BY NEW USER CONFIG - userConfig.go / web.go
	defaultMetricsCfg, err := config.LoadDefaultMetricsConfig()
	if err != nil {
		cclog.Errorf("Error loading default metrics config: %v", err)
	} else if defaultMetricsCfg != nil {
		for _, cluster := range defaultMetricsCfg.Clusters {
			metricsArray := config.ParseMetricsString(cluster.DefaultMetrics)
			metricsJSON, err := json.Marshal(metricsArray)
			if err != nil {
				cclog.Errorf("Error marshaling default metrics for cluster %s: %v", cluster.Name, err)
				continue
			}
			// Note: StatisticsTable now has different key (metricConfig_jobViewTableMetrics): Not updated here.
			confKey := "metricConfig_jobViewPlotMetrics:" + cluster.Name
			if _, err := sq.Insert("configuration").
				Columns("username", "confkey", "value").
				Values(user.Username, confKey, string(metricsJSON)).
				RunWith(r.DB).Exec(); err != nil {
				cclog.Errorf("Error inserting default job view metrics for user %s and cluster %s: %v", user.Username, cluster.Name, err)
			} else {
				cclog.Infof("Default job view metrics for user %s and cluster %s set to %s", user.Username, cluster.Name, string(metricsJSON))
			}
		}
	}
	// END DEPRECATION

	return nil
}

// AddUserIfNotExists inserts a user only if the username does not already exist.
// Uses INSERT OR IGNORE to avoid UNIQUE constraint errors when a user is
// concurrently created (e.g., by a login while LDAP sync is running).
// Unlike AddUser, this intentionally skips the deprecated default metrics config insertion.
func (r *UserRepository) AddUserIfNotExists(user *schema.User) error {
	rolesJSON, _ := json.Marshal(user.Roles)
	projectsJSON, _ := json.Marshal(user.Projects)

	cols := "username, name, roles, projects, ldap"
	_, err := r.DB.Exec(
		`INSERT OR IGNORE INTO hpc_user (`+cols+`) VALUES (?, ?, ?, ?, ?)`,
		user.Username, user.Name, string(rolesJSON), string(projectsJSON), int(user.AuthSource))
	return err
}

func sortedRoles(roles []string) []string {
	cp := append([]string{}, roles...)
	sort.Strings(cp)
	return cp
}

func (r *UserRepository) UpdateUser(dbUser *schema.User, user *schema.User) error {
	// user contains updated info -> Apply to dbUser
	// --- Simple Name Update ---
	if dbUser.Name != user.Name {
		if _, err := sq.Update("hpc_user").Set("name", user.Name).Where("hpc_user.username = ?", dbUser.Username).RunWith(r.DB).Exec(); err != nil {
			cclog.Errorf("error while updating name of user '%s'", user.Username)
			return err
		}
	}

	// --- Def Helpers ---
	// Helper to update roles
	updateRoles := func(roles []string) error {
		rolesJSON, _ := json.Marshal(roles)
		_, err := sq.Update("hpc_user").Set("roles", rolesJSON).Where("hpc_user.username = ?", dbUser.Username).RunWith(r.DB).Exec()
		return err
	}

	// Helper to update projects
	updateProjects := func(projects []string) error {
		projectsJSON, _ := json.Marshal(projects)
		_, err := sq.Update("hpc_user").Set("projects", projectsJSON).Where("hpc_user.username = ?", dbUser.Username).RunWith(r.DB).Exec()
		return err
	}

	// Helper to clear projects
	clearProjects := func() error {
		_, err := sq.Update("hpc_user").Set("projects", "[]").Where("hpc_user.username = ?", dbUser.Username).RunWith(r.DB).Exec()
		return err
	}

	// --- Manager Role Handling ---
	if dbUser.HasRole(schema.RoleManager) && user.HasRole(schema.RoleManager) && !reflect.DeepEqual(dbUser.Projects, user.Projects) {
		// Existing Manager: update projects
		if err := updateProjects(user.Projects); err != nil {
			return err
		}
	} else if dbUser.HasRole(schema.RoleUser) && user.HasRole(schema.RoleManager) && user.HasNotRoles([]schema.Role{schema.RoleAdmin}) {
		// New Manager: update roles and projects
		if err := updateRoles(user.Roles); err != nil {
			return err
		}
		if err := updateProjects(user.Projects); err != nil {
			return err
		}
	} else if dbUser.HasRole(schema.RoleManager) && user.HasNotRoles([]schema.Role{schema.RoleAdmin, schema.RoleManager}) {
		// Remove Manager: update roles and clear projects
		if err := updateRoles(user.Roles); err != nil {
			return err
		}
		if err := clearProjects(); err != nil {
			return err
		}
	}

	// --- Support Role Handling ---
	if dbUser.HasRole(schema.RoleUser) && dbUser.HasNotRoles([]schema.Role{schema.RoleSupport}) &&
		user.HasRole(schema.RoleSupport) && user.HasNotRoles([]schema.Role{schema.RoleAdmin}) {
		// New Support: update roles
		if err := updateRoles(user.Roles); err != nil {
			return err
		}
	} else if dbUser.HasRole(schema.RoleSupport) && user.HasNotRoles([]schema.Role{schema.RoleAdmin, schema.RoleSupport}) {
		// Remove Support: update roles
		if err := updateRoles(user.Roles); err != nil {
			return err
		}
	}

	// --- Fallback: sync any remaining role differences not covered above ---
	// This handles admin role assignment/removal and any other combinations that
	// the specific branches above do not cover (e.g. user→admin, admin→user).
	if !reflect.DeepEqual(sortedRoles(dbUser.Roles), sortedRoles(user.Roles)) {
		if err := updateRoles(user.Roles); err != nil {
			return err
		}
	}

	return nil
}

// UpdateUserRolesAndProjects atomically updates a user's password, roles and projects.
// It computes the target state from the requested add/remove operations,
// validates the final state as a whole (using the same rules as AddUser),
// then writes all fields in one pass.
//
// Pass nil for password to leave it unchanged; pass a pointer to an empty
// string to clear it (only valid for API and LDAP users).
//
// Validation rules applied to the final state (identical to AddUser):
//   - Password can be blank only for API and LDAP users
//   - Manager role requires at least one project
//   - Non-manager users cannot have assigned projects
//   - Duplicate roles and projects are rejected
//   - Empty project names are rejected
func (r *UserRepository) UpdateUserRolesAndProjects(
	ctx context.Context,
	username string,
	addRoles []string,
	removeRoles []string,
	addProjects []string,
	removeProjects []string,
	password *string,
) error {
	user, err := r.GetUser(username)
	if err != nil {
		cclog.Warnf("Could not load user '%s'", username)
		return err
	}

	newRoles := make([]string, len(user.Roles))
	copy(newRoles, user.Roles)

	for _, role := range addRoles {
		normalized := strings.ToLower(role)
		_, valid := user.HasValidRole(normalized)
		if !valid {
			return fmt.Errorf("supplied role is no valid option: %v", normalized)
		}
		for _, existing := range newRoles {
			if existing == normalized {
				return fmt.Errorf("user %v already has role %v", username, normalized)
			}
		}
		newRoles = append(newRoles, normalized)
	}

	for _, role := range removeRoles {
		normalized := strings.ToLower(role)
		_, valid := user.HasValidRole(normalized)
		if !valid {
			return fmt.Errorf("supplied role is no valid option: %v", normalized)
		}
		found := false
		filtered := make([]string, 0, len(newRoles))
		for _, r := range newRoles {
			if r == normalized {
				found = true
			} else {
				filtered = append(filtered, r)
			}
		}
		if !found {
			return fmt.Errorf("role already deleted for user '%v': %v", username, normalized)
		}
		newRoles = filtered
	}

	newProjects := make([]string, len(user.Projects))
	copy(newProjects, user.Projects)

	for _, proj := range addProjects {
		if proj == "" {
			return fmt.Errorf("project name cannot be empty")
		}
		for _, existing := range newProjects {
			if existing == proj {
				return fmt.Errorf("user '%s' already manages project '%s'", username, proj)
			}
		}
		newProjects = append(newProjects, proj)
	}

	for _, proj := range removeProjects {
		if proj == "" {
			return fmt.Errorf("project name cannot be empty")
		}
		found := false
		filtered := make([]string, 0, len(newProjects))
		for _, p := range newProjects {
			if p == proj {
				found = true
			} else {
				filtered = append(filtered, p)
			}
		}
		if !found {
			return fmt.Errorf("user '%s': Cannot remove project '%s' - Does not match", username, proj)
		}
		newProjects = filtered
	}

	newPassword := user.Password
	if password != nil {
		newPassword = *password
	}

	hasAPIRole := false
	hasManagerRole := false
	for _, role := range newRoles {
		if role == schema.GetRoleString(schema.RoleAPI) {
			hasAPIRole = true
		}
		if role == schema.GetRoleString(schema.RoleManager) {
			hasManagerRole = true
		}
	}

	if newPassword == "" && !hasAPIRole && user.AuthSource != schema.AuthViaLDAP {
		return fmt.Errorf("only API and LDAP users are allowed to have a blank password")
	}

	cleanProjects := make([]string, 0, len(newProjects))
	for _, p := range newProjects {
		if p != "" {
			cleanProjects = append(cleanProjects, p)
		}
	}
	newProjects = cleanProjects

	if hasManagerRole && len(newProjects) == 0 {
		return fmt.Errorf("managers require at least one project")
	}

	if !hasManagerRole && len(newProjects) > 0 {
		return fmt.Errorf("only managers can have assigned projects")
	}

	rolesJSON, _ := json.Marshal(newRoles)
	projectsJSON, _ := json.Marshal(newProjects)

	update := sq.Update("hpc_user").
		Set("roles", rolesJSON).
		Set("projects", projectsJSON).
		Where("hpc_user.username = ?", username)

	if password != nil {
		if *password == "" {
			update = update.Set("password", "")
		} else {
			hashed, err := bcrypt.GenerateFromPassword([]byte(*password), bcrypt.DefaultCost)
			if err != nil {
				cclog.Error("Error while encrypting user password")
				return err
			}
			update = update.Set("password", string(hashed))
		}
	}

	if _, err := update.RunWith(r.DB).Exec(); err != nil {
		cclog.Errorf("Error while updating user '%s'", username)
		return err
	}

	cclog.Infof("Updated user %s: roles=%s, projects=%s, password_changed=%v",
		username, rolesJSON, projectsJSON, password != nil)
	return nil
}

func (r *UserRepository) DelUser(username string) error {
	_, err := r.DB.Exec(`DELETE FROM hpc_user WHERE hpc_user.username = ?`, username)
	if err != nil {
		cclog.Errorf("Error while deleting user '%s' from DB", username)
		return err
	}
	cclog.Infof("deleted user '%s' from DB", username)
	return nil
}

func (r *UserRepository) ListUsers(specialsOnly bool) ([]*schema.User, error) {
	q := sq.Select("username", "name", "email", "roles", "projects").From("hpc_user")
	if specialsOnly {
		q = q.Where("(roles != '[\"user\"]' AND roles != '[]')")
	}

	rows, err := q.RunWith(r.DB).Query()
	if err != nil {
		cclog.Warn("Error while querying user list")
		return nil, err
	}

	users := make([]*schema.User, 0)
	defer rows.Close()
	for rows.Next() {
		rawroles := ""
		rawprojects := ""
		user := &schema.User{}
		var name, email sql.NullString
		if err := rows.Scan(&user.Username, &name, &email, &rawroles, &rawprojects); err != nil {
			cclog.Warn("Error while scanning user list")
			return nil, err
		}

		if err := json.Unmarshal([]byte(rawroles), &user.Roles); err != nil {
			cclog.Warn("Error while unmarshaling raw role list")
			return nil, err
		}

		if err := json.Unmarshal([]byte(rawprojects), &user.Projects); err != nil {
			return nil, err
		}

		user.Name = name.String
		user.Email = email.String
		users = append(users, user)
	}
	return users, nil
}

// addRole adds a single role to a user's role list.
// This is an internal helper used only by UpdateUserRolesAndProjects.
// All cross-field validation (manager/project consistency) is handled
// by the atomic update method, not here.
func (r *UserRepository) addRole(
	ctx context.Context,
	username string,
	queryrole string,
) error {
	newRole := strings.ToLower(queryrole)
	user, err := r.GetUser(username)
	if err != nil {
		cclog.Warnf("Could not load user '%s'", username)
		return err
	}

	exists, valid := user.HasValidRole(newRole)

	if !valid {
		return fmt.Errorf("supplied role is no valid option : %v", newRole)
	}
	if exists {
		return fmt.Errorf("user %v already has role %v", username, newRole)
	}

	roles, _ := json.Marshal(append(user.Roles, newRole))
	if _, err := sq.Update("hpc_user").Set("roles", roles).Where("hpc_user.username = ?", username).RunWith(r.DB).Exec(); err != nil {
		cclog.Errorf("error while adding new role for user '%s'", user.Username)
		return err
	}
	return nil
}

// removeRole removes a role from a user's role list.
// This is an internal helper used only by UpdateUserRolesAndProjects.
// All cross-field validation (manager/project consistency) is handled
// by the atomic update method, not here.
func (r *UserRepository) removeRole(ctx context.Context, username string, queryrole string) error {
	oldRole := strings.ToLower(queryrole)
	user, err := r.GetUser(username)
	if err != nil {
		cclog.Warnf("Could not load user '%s'", username)
		return err
	}

	exists, valid := user.HasValidRole(oldRole)

	if !valid {
		return fmt.Errorf("supplied role is no valid option : %v", oldRole)
	}
	if !exists {
		return fmt.Errorf("role already deleted for user '%v': %v", username, oldRole)
	}

	var newroles []string
	for _, r := range user.Roles {
		if r != oldRole {
			newroles = append(newroles, r)
		}
	}

	mroles, _ := json.Marshal(newroles)
	if _, err := sq.Update("hpc_user").Set("roles", mroles).Where("hpc_user.username = ?", username).RunWith(r.DB).Exec(); err != nil {
		cclog.Errorf("Error while removing role for user '%s'", user.Username)
		return err
	}

	return nil
}

// addProject assigns a project to a user.
// This is an internal helper used only by UpdateUserRolesAndProjects.
// All cross-field validation (manager/project consistency) is handled
// by the atomic update method, not here.
func (r *UserRepository) addProject(
	ctx context.Context,
	username string,
	project string,
) error {
	user, err := r.GetUser(username)
	if err != nil {
		return err
	}

	if project == "" {
		return fmt.Errorf("project name cannot be empty")
	}

	if user.HasProject(project) {
		return fmt.Errorf("user '%s' already manages project '%s'", username, project)
	}

	projects, _ := json.Marshal(append(user.Projects, project))
	if _, err := sq.Update("hpc_user").Set("projects", projects).Where("hpc_user.username = ?", username).RunWith(r.DB).Exec(); err != nil {
		return err
	}

	return nil
}

// removeProject removes a project from a user's project list.
// This is an internal helper used only by UpdateUserRolesAndProjects.
// All cross-field validation (manager/project consistency) is handled
// by the atomic update method, not here.
func (r *UserRepository) removeProject(ctx context.Context, username string, project string) error {
	user, err := r.GetUser(username)
	if err != nil {
		return err
	}

	if project == "" {
		return fmt.Errorf("project name cannot be empty")
	}

	if !user.HasProject(project) {
		return fmt.Errorf("user '%s': Cannot remove project '%s' - Does not match", username, project)
	}

	var newprojects []string
	for _, p := range user.Projects {
		if p != project {
			newprojects = append(newprojects, p)
		}
	}

	var result any
	if len(newprojects) == 0 {
		result = "[]"
	} else {
		result, _ = json.Marshal(newprojects)
	}
	if _, err := sq.Update("hpc_user").Set("projects", result).Where("hpc_user.username = ?", username).RunWith(r.DB).Exec(); err != nil {
		return err
	}

	return nil
}

type ContextKey string

const ContextUserKey ContextKey = "user"

func GetUserFromContext(ctx context.Context) *schema.User {
	x := ctx.Value(ContextUserKey)
	if x == nil {
		cclog.Warnf("no user retrieved from context")
		return nil
	}
	// cclog.Infof("user retrieved from context: %v", x.(*schema.User))
	return x.(*schema.User)
}

func (r *UserRepository) FetchUserInCtx(ctx context.Context, username string) (*model.User, error) {
	me := GetUserFromContext(ctx)
	if me != nil && me.Username != username &&
		me.HasNotRoles([]schema.Role{schema.RoleAdmin, schema.RoleSupport, schema.RoleManager}) {
		return nil, errors.New("forbidden")
	}

	user := &model.User{Username: username}
	var name, email sql.NullString
	if err := sq.Select("name", "email").From("hpc_user").Where("hpc_user.username = ?", username).
		RunWith(r.DB).QueryRow().Scan(&name, &email); err != nil {
		if err == sql.ErrNoRows {
			/* This warning will be logged *often* for non-local users, i.e. users mentioned only in job-table or archive, */
			/* since FetchUser will be called to retrieve full name and mail for every job in query/list									 */
			// cclog.Warnf("User '%s' Not found in DB", username)
			return nil, nil
		}

		cclog.Warnf("Error while fetching user '%s'", username)
		return nil, err
	}

	user.Name = name.String
	user.Email = email.String
	return user, nil
}
