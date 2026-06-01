// Copyright (C) NHR@FAU, University Erlangen-Nuremberg.
// All rights reserved. This file is part of cc-backend.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.
package repository

import (
	"context"
	"testing"

	"github.com/ClusterCockpit/cc-lib/v2/schema"
	_ "github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/bcrypt"
)

func TestAddUser(t *testing.T) {
	_ = setup(t)
	r := GetUserRepository()

	t.Run("add user with all fields", func(t *testing.T) {
		user := &schema.User{
			Username:   "testuser1",
			Name:       "Test User One",
			Email:      "test1@example.com",
			Password:   "testpassword123",
			Roles:      []string{"manager"},
			Projects:   []string{"project1", "project2"},
			AuthSource: schema.AuthViaLocalPassword,
		}

		err := r.AddUser(user)
		require.NoError(t, err)

		retrievedUser, err := r.GetUser("testuser1")
		require.NoError(t, err)
		assert.Equal(t, user.Username, retrievedUser.Username)
		assert.Equal(t, user.Name, retrievedUser.Name)
		assert.Equal(t, user.Email, retrievedUser.Email)
		assert.Equal(t, user.Roles, retrievedUser.Roles)
		assert.Equal(t, user.Projects, retrievedUser.Projects)
		assert.NotEmpty(t, retrievedUser.Password)
		err = bcrypt.CompareHashAndPassword([]byte(retrievedUser.Password), []byte("testpassword123"))
		assert.NoError(t, err, "Password should be hashed correctly")

		err = r.DelUser("testuser1")
		require.NoError(t, err)
	})

	t.Run("add user with minimal fields", func(t *testing.T) {
		user := &schema.User{
			Username:   "testuser2",
			Roles:      []string{"user"},
			Projects:   []string{},
			AuthSource: schema.AuthViaLDAP,
		}

		err := r.AddUser(user)
		require.NoError(t, err)

		retrievedUser, err := r.GetUser("testuser2")
		require.NoError(t, err)
		assert.Equal(t, user.Username, retrievedUser.Username)
		assert.Equal(t, "", retrievedUser.Name)
		assert.Equal(t, "", retrievedUser.Email)
		assert.Equal(t, "", retrievedUser.Password)

		err = r.DelUser("testuser2")
		require.NoError(t, err)
	})

	t.Run("add duplicate user fails", func(t *testing.T) {
		user := &schema.User{
			Username:   "testuser3",
			Password:   "password123",
			Roles:      []string{"user"},
			Projects:   []string{},
			AuthSource: schema.AuthViaLocalPassword,
		}

		err := r.AddUser(user)
		require.NoError(t, err)

		err = r.AddUser(user)
		assert.Error(t, err, "Adding duplicate user should fail")

		err = r.DelUser("testuser3")
		require.NoError(t, err)
	})

	t.Run("add regular user without password fails", func(t *testing.T) {
		user := &schema.User{
			Username:   "testuser4",
			Roles:      []string{"user"},
			Projects:   []string{},
			AuthSource: schema.AuthViaLocalPassword,
		}

		err := r.AddUser(user)
		assert.Error(t, err, "Adding regular user without password should fail")
		assert.Contains(t, err.Error(), "only API and LDAP users are allowed to have a blank password")
	})

	t.Run("add API user without password succeeds", func(t *testing.T) {
		user := &schema.User{
			Username:   "testuser5",
			Roles:      []string{"api"},
			Projects:   []string{},
			AuthSource: schema.AuthViaLocalPassword,
		}

		err := r.AddUser(user)
		require.NoError(t, err)

		retrieved, err := r.GetUser("testuser5")
		require.NoError(t, err)
		assert.Empty(t, retrieved.Password)

		err = r.DelUser("testuser5")
		require.NoError(t, err)
	})

	t.Run("add manager without project fails", func(t *testing.T) {
		user := &schema.User{
			Username:   "testuser6",
			Password:   "password123",
			Roles:      []string{"manager"},
			Projects:   []string{},
			AuthSource: schema.AuthViaLocalPassword,
		}

		err := r.AddUser(user)
		assert.Error(t, err, "Adding manager without project should fail")
		assert.Contains(t, err.Error(), "managers require at least one project")
	})

	t.Run("add non-manager with project fails", func(t *testing.T) {
		user := &schema.User{
			Username:   "testuser7",
			Password:   "password123",
			Roles:      []string{"user"},
			Projects:   []string{"proj1"},
			AuthSource: schema.AuthViaLocalPassword,
		}

		err := r.AddUser(user)
		assert.Error(t, err, "Adding non-manager with project should fail")
		assert.Contains(t, err.Error(), "only managers can have assigned projects")
	})

	t.Run("add manager with empty string project gets cleaned", func(t *testing.T) {
		user := &schema.User{
			Username:   "testuser8",
			Password:   "password123",
			Roles:      []string{"manager"},
			Projects:   []string{"", "proj1", ""},
			AuthSource: schema.AuthViaLocalPassword,
		}

		err := r.AddUser(user)
		require.NoError(t, err)

		retrieved, err := r.GetUser("testuser8")
		require.NoError(t, err)
		assert.Equal(t, []string{"proj1"}, retrieved.Projects, "Empty string projects should be cleaned")

		err = r.DelUser("testuser8")
		require.NoError(t, err)
	})
}

func TestGetUser(t *testing.T) {
	_ = setup(t)
	r := GetUserRepository()

	t.Run("get existing user", func(t *testing.T) {
		user := &schema.User{
			Username:   "getuser1",
			Name:       "Get User",
			Email:      "getuser@example.com",
			Password:   "password123",
			Roles:      []string{"user", "manager"},
			Projects:   []string{"proj1"},
			AuthSource: schema.AuthViaLocalPassword,
		}

		err := r.AddUser(user)
		require.NoError(t, err)

		retrieved, err := r.GetUser("getuser1")
		require.NoError(t, err)
		assert.Equal(t, user.Username, retrieved.Username)
		assert.Equal(t, user.Name, retrieved.Name)
		assert.Equal(t, user.Email, retrieved.Email)
		assert.ElementsMatch(t, user.Roles, retrieved.Roles)
		assert.ElementsMatch(t, user.Projects, retrieved.Projects)

		err = r.DelUser("getuser1")
		require.NoError(t, err)
	})

	t.Run("get non-existent user", func(t *testing.T) {
		_, err := r.GetUser("nonexistent")
		assert.Error(t, err)
	})
}

func TestUpdateUser(t *testing.T) {
	_ = setup(t)
	r := GetUserRepository()

	t.Run("update user name", func(t *testing.T) {
		user := &schema.User{
			Username:   "updateuser1",
			Name:       "Original Name",
			Password:   "password123",
			Roles:      []string{"user"},
			Projects:   []string{},
			AuthSource: schema.AuthViaLocalPassword,
		}

		err := r.AddUser(user)
		require.NoError(t, err)

		dbUser, err := r.GetUser("updateuser1")
		require.NoError(t, err)

		updatedUser := &schema.User{
			Username: "updateuser1",
			Name:     "Updated Name",
		}

		err = r.UpdateUser(dbUser, updatedUser)
		require.NoError(t, err)

		retrieved, err := r.GetUser("updateuser1")
		require.NoError(t, err)
		assert.Equal(t, "Updated Name", retrieved.Name)

		err = r.DelUser("updateuser1")
		require.NoError(t, err)
	})

	t.Run("update with no changes", func(t *testing.T) {
		user := &schema.User{
			Username:   "updateuser2",
			Name:       "Same Name",
			Password:   "password123",
			Roles:      []string{"user"},
			Projects:   []string{},
			AuthSource: schema.AuthViaLocalPassword,
		}

		err := r.AddUser(user)
		require.NoError(t, err)

		dbUser, err := r.GetUser("updateuser2")
		require.NoError(t, err)

		err = r.UpdateUser(dbUser, dbUser)
		assert.NoError(t, err)

		err = r.DelUser("updateuser2")
		require.NoError(t, err)
	})
}

func TestDelUser(t *testing.T) {
	_ = setup(t)
	r := GetUserRepository()

	t.Run("delete existing user", func(t *testing.T) {
		user := &schema.User{
			Username:   "deluser1",
			Password:   "password123",
			Roles:      []string{"user"},
			Projects:   []string{},
			AuthSource: schema.AuthViaLocalPassword,
		}

		err := r.AddUser(user)
		require.NoError(t, err)

		err = r.DelUser("deluser1")
		require.NoError(t, err)

		_, err = r.GetUser("deluser1")
		assert.Error(t, err, "User should not exist after deletion")
	})

	t.Run("delete non-existent user", func(t *testing.T) {
		err := r.DelUser("nonexistent")
		assert.NoError(t, err, "Deleting non-existent user should not error")
	})
}

func TestListUsers(t *testing.T) {
	_ = setup(t)
	r := GetUserRepository()

	user1 := &schema.User{
		Username:   "listuser1",
		Password:   "password123",
		Roles:      []string{"user"},
		Projects:   []string{},
		AuthSource: schema.AuthViaLocalPassword,
	}
	user2 := &schema.User{
		Username:   "listuser2",
		Password:   "password123",
		Roles:      []string{"admin"},
		Projects:   []string{},
		AuthSource: schema.AuthViaLocalPassword,
	}
	user3 := &schema.User{
		Username:   "listuser3",
		Password:   "password123",
		Roles:      []string{"manager"},
		Projects:   []string{"proj1"},
		AuthSource: schema.AuthViaLocalPassword,
	}

	err := r.AddUser(user1)
	require.NoError(t, err)
	err = r.AddUser(user2)
	require.NoError(t, err)
	err = r.AddUser(user3)
	require.NoError(t, err)

	t.Run("list all users", func(t *testing.T) {
		users, err := r.ListUsers(false)
		require.NoError(t, err)
		assert.GreaterOrEqual(t, len(users), 3)

		usernames := make([]string, len(users))
		for i, u := range users {
			usernames[i] = u.Username
		}
		assert.Contains(t, usernames, "listuser1")
		assert.Contains(t, usernames, "listuser2")
		assert.Contains(t, usernames, "listuser3")
	})

	t.Run("list special users only", func(t *testing.T) {
		users, err := r.ListUsers(true)
		require.NoError(t, err)

		usernames := make([]string, len(users))
		for i, u := range users {
			usernames[i] = u.Username
		}
		assert.Contains(t, usernames, "listuser2")
		assert.Contains(t, usernames, "listuser3")
	})

	err = r.DelUser("listuser1")
	require.NoError(t, err)
	err = r.DelUser("listuser2")
	require.NoError(t, err)
	err = r.DelUser("listuser3")
	require.NoError(t, err)
}

func TestGetLdapUsernames(t *testing.T) {
	_ = setup(t)
	r := GetUserRepository()

	ldapUser := &schema.User{
		Username:   "ldapuser1",
		Roles:      []string{"user"},
		Projects:   []string{},
		AuthSource: schema.AuthViaLDAP,
	}
	localUser := &schema.User{
		Username:   "localuser1",
		Password:   "password123",
		Roles:      []string{"user"},
		Projects:   []string{},
		AuthSource: schema.AuthViaLocalPassword,
	}

	err := r.AddUser(ldapUser)
	require.NoError(t, err)
	err = r.AddUser(localUser)
	require.NoError(t, err)

	usernames, err := r.GetLdapUsernames()
	require.NoError(t, err)
	assert.Contains(t, usernames, "ldapuser1")
	assert.NotContains(t, usernames, "localuser1")

	err = r.DelUser("ldapuser1")
	require.NoError(t, err)
	err = r.DelUser("localuser1")
	require.NoError(t, err)
}

func TestUpdateUserRolesAndProjects(t *testing.T) {
	_ = setup(t)
	r := GetUserRepository()
	ctx := context.Background()

	t.Run("promote user to manager with project atomically", func(t *testing.T) {
		user := &schema.User{
			Username:   "atomicuser1",
			Password:   "password123",
			Roles:      []string{"user"},
			Projects:   []string{},
			AuthSource: schema.AuthViaLocalPassword,
		}

		err := r.AddUser(user)
		require.NoError(t, err)

		err = r.UpdateUserRolesAndProjects(ctx, "atomicuser1",
			[]string{"manager"}, nil, []string{"proj1"}, nil, nil)
		require.NoError(t, err)

		retrieved, err := r.GetUser("atomicuser1")
		require.NoError(t, err)
		assert.Contains(t, retrieved.Roles, "manager")
		assert.Contains(t, retrieved.Roles, "user")
		assert.Contains(t, retrieved.Projects, "proj1")

		err = r.DelUser("atomicuser1")
		require.NoError(t, err)
	})

	t.Run("add manager role without project fails atomically", func(t *testing.T) {
		user := &schema.User{
			Username:   "atomicuser2",
			Password:   "password123",
			Roles:      []string{"user"},
			Projects:   []string{},
			AuthSource: schema.AuthViaLocalPassword,
		}

		err := r.AddUser(user)
		require.NoError(t, err)

		err = r.UpdateUserRolesAndProjects(ctx, "atomicuser2",
			[]string{"manager"}, nil, nil, nil, nil)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "managers require at least one project")

		retrieved, err := r.GetUser("atomicuser2")
		require.NoError(t, err)
		assert.NotContains(t, retrieved.Roles, "manager")

		err = r.DelUser("atomicuser2")
		require.NoError(t, err)
	})

	t.Run("remove manager role with remaining projects fails atomically", func(t *testing.T) {
		user := &schema.User{
			Username:   "atomicuser3",
			Password:   "password123",
			Roles:      []string{"user", "manager"},
			Projects:   []string{"proj1", "proj2"},
			AuthSource: schema.AuthViaLocalPassword,
		}

		err := r.AddUser(user)
		require.NoError(t, err)

		err = r.UpdateUserRolesAndProjects(ctx, "atomicuser3",
			nil, []string{"manager"}, nil, nil, nil)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "only managers can have assigned projects")

		retrieved, err := r.GetUser("atomicuser3")
		require.NoError(t, err)
		assert.Contains(t, retrieved.Roles, "manager")
		assert.Contains(t, retrieved.Projects, "proj1")
		assert.Contains(t, retrieved.Projects, "proj2")

		err = r.DelUser("atomicuser3")
		require.NoError(t, err)
	})

	t.Run("remove manager role and all projects atomically succeeds", func(t *testing.T) {
		user := &schema.User{
			Username:   "atomicuser3b",
			Password:   "password123",
			Roles:      []string{"user", "manager"},
			Projects:   []string{"proj1", "proj2"},
			AuthSource: schema.AuthViaLocalPassword,
		}

		err := r.AddUser(user)
		require.NoError(t, err)

		err = r.UpdateUserRolesAndProjects(ctx, "atomicuser3b",
			nil, []string{"manager"}, nil, []string{"proj1", "proj2"}, nil)
		require.NoError(t, err)

		retrieved, err := r.GetUser("atomicuser3b")
		require.NoError(t, err)
		assert.NotContains(t, retrieved.Roles, "manager")
		assert.Empty(t, retrieved.Projects)

		err = r.DelUser("atomicuser3b")
		require.NoError(t, err)
	})

	t.Run("add and remove project simultaneously", func(t *testing.T) {
		user := &schema.User{
			Username:   "atomicuser4",
			Password:   "password123",
			Roles:      []string{"user", "manager"},
			Projects:   []string{"proj1"},
			AuthSource: schema.AuthViaLocalPassword,
		}

		err := r.AddUser(user)
		require.NoError(t, err)

		err = r.UpdateUserRolesAndProjects(ctx, "atomicuser4",
			nil, nil, []string{"proj2"}, []string{"proj1"}, nil)
		require.NoError(t, err)

		retrieved, err := r.GetUser("atomicuser4")
		require.NoError(t, err)
		assert.NotContains(t, retrieved.Projects, "proj1")
		assert.Contains(t, retrieved.Projects, "proj2")

		err = r.DelUser("atomicuser4")
		require.NoError(t, err)
	})

	t.Run("promote to manager and remove old project atomically", func(t *testing.T) {
		user := &schema.User{
			Username:   "atomicuser5",
			Password:   "password123",
			Roles:      []string{"user", "manager"},
			Projects:   []string{"oldproj"},
			AuthSource: schema.AuthViaLocalPassword,
		}

		err := r.AddUser(user)
		require.NoError(t, err)

		err = r.UpdateUserRolesAndProjects(ctx, "atomicuser5",
			[]string{"admin"}, nil, []string{"newproj"}, []string{"oldproj"}, nil)
		require.NoError(t, err)

		retrieved, err := r.GetUser("atomicuser5")
		require.NoError(t, err)
		assert.Contains(t, retrieved.Roles, "admin")
		assert.Contains(t, retrieved.Roles, "manager")
		assert.NotContains(t, retrieved.Projects, "oldproj")
		assert.Contains(t, retrieved.Projects, "newproj")

		err = r.DelUser("atomicuser5")
		require.NoError(t, err)
	})

	t.Run("empty project name rejected", func(t *testing.T) {
		user := &schema.User{
			Username:   "atomicuser6",
			Password:   "password123",
			Roles:      []string{"user", "manager"},
			Projects:   []string{"proj1"},
			AuthSource: schema.AuthViaLocalPassword,
		}

		err := r.AddUser(user)
		require.NoError(t, err)

		err = r.UpdateUserRolesAndProjects(ctx, "atomicuser6",
			nil, nil, []string{""}, nil, nil)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "cannot be empty")

		err = r.DelUser("atomicuser6")
		require.NoError(t, err)
	})

	t.Run("duplicate project rejected", func(t *testing.T) {
		user := &schema.User{
			Username:   "atomicuser7",
			Password:   "password123",
			Roles:      []string{"user", "manager"},
			Projects:   []string{"proj1"},
			AuthSource: schema.AuthViaLocalPassword,
		}

		err := r.AddUser(user)
		require.NoError(t, err)

		err = r.UpdateUserRolesAndProjects(ctx, "atomicuser7",
			nil, nil, []string{"proj1"}, nil, nil)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "already manages")

		err = r.DelUser("atomicuser7")
		require.NoError(t, err)
	})

	t.Run("duplicate role rejected", func(t *testing.T) {
		user := &schema.User{
			Username:   "atomicuser8",
			Password:   "password123",
			Roles:      []string{"user"},
			Projects:   []string{},
			AuthSource: schema.AuthViaLocalPassword,
		}

		err := r.AddUser(user)
		require.NoError(t, err)

		err = r.UpdateUserRolesAndProjects(ctx, "atomicuser8",
			[]string{"user"}, nil, nil, nil, nil)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "already has role")

		err = r.DelUser("atomicuser8")
		require.NoError(t, err)
	})

	t.Run("update password for regular user", func(t *testing.T) {
		user := &schema.User{
			Username:   "atomicuser9",
			Password:   "oldpass",
			Roles:      []string{"user"},
			Projects:   []string{},
			AuthSource: schema.AuthViaLocalPassword,
		}

		err := r.AddUser(user)
		require.NoError(t, err)

		newPass := "newpassword123"
		err = r.UpdateUserRolesAndProjects(ctx, "atomicuser9",
			nil, nil, nil, nil, &newPass)
		require.NoError(t, err)

		retrieved, err := r.GetUser("atomicuser9")
		require.NoError(t, err)
		assert.NotEqual(t, "oldpass", retrieved.Password)
		assert.NotEqual(t, "newpassword123", retrieved.Password)
		err = bcrypt.CompareHashAndPassword([]byte(retrieved.Password), []byte("newpassword123"))
		assert.NoError(t, err)

		err = r.DelUser("atomicuser9")
		require.NoError(t, err)
	})

	t.Run("clear password for API user succeeds", func(t *testing.T) {
		user := &schema.User{
			Username:   "atomicuser10",
			Password:   "somepass",
			Roles:      []string{"api"},
			Projects:   []string{},
			AuthSource: schema.AuthViaLocalPassword,
		}

		err := r.AddUser(user)
		require.NoError(t, err)

		emptyPass := ""
		err = r.UpdateUserRolesAndProjects(ctx, "atomicuser10",
			nil, nil, nil, nil, &emptyPass)
		require.NoError(t, err)

		retrieved, err := r.GetUser("atomicuser10")
		require.NoError(t, err)
		assert.Empty(t, retrieved.Password)

		err = r.DelUser("atomicuser10")
		require.NoError(t, err)
	})

	t.Run("clear password for LDAP user succeeds", func(t *testing.T) {
		user := &schema.User{
			Username:   "atomicuser11",
			Password:   "somepass",
			Roles:      []string{"user"},
			Projects:   []string{},
			AuthSource: schema.AuthViaLDAP,
		}

		err := r.AddUser(user)
		require.NoError(t, err)

		emptyPass := ""
		err = r.UpdateUserRolesAndProjects(ctx, "atomicuser11",
			nil, nil, nil, nil, &emptyPass)
		require.NoError(t, err)

		retrieved, err := r.GetUser("atomicuser11")
		require.NoError(t, err)
		assert.Empty(t, retrieved.Password)

		err = r.DelUser("atomicuser11")
		require.NoError(t, err)
	})

	t.Run("clear password for regular user fails", func(t *testing.T) {
		user := &schema.User{
			Username:   "atomicuser12",
			Password:   "somepass",
			Roles:      []string{"user"},
			Projects:   []string{},
			AuthSource: schema.AuthViaLocalPassword,
		}

		err := r.AddUser(user)
		require.NoError(t, err)

		emptyPass := ""
		err = r.UpdateUserRolesAndProjects(ctx, "atomicuser12",
			nil, nil, nil, nil, &emptyPass)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "only API and LDAP users are allowed to have a blank password")

		retrieved, err := r.GetUser("atomicuser12")
		require.NoError(t, err)
		assert.NotEmpty(t, retrieved.Password)

		err = r.DelUser("atomicuser12")
		require.NoError(t, err)
	})

	t.Run("password unchanged when nil", func(t *testing.T) {
		user := &schema.User{
			Username:   "atomicuser13",
			Password:   "originalpass",
			Roles:      []string{"user", "manager"},
			Projects:   []string{"proj1"},
			AuthSource: schema.AuthViaLocalPassword,
		}

		err := r.AddUser(user)
		require.NoError(t, err)

		originalHash, err := r.GetUser("atomicuser13")
		require.NoError(t, err)

		err = r.UpdateUserRolesAndProjects(ctx, "atomicuser13",
			nil, nil, []string{"proj2"}, nil, nil)
		require.NoError(t, err)

		retrieved, err := r.GetUser("atomicuser13")
		require.NoError(t, err)
		assert.Equal(t, originalHash.Password, retrieved.Password)
		assert.Contains(t, retrieved.Projects, "proj2")

		err = r.DelUser("atomicuser13")
		require.NoError(t, err)
	})

	t.Run("promote to manager and set password atomically", func(t *testing.T) {
		user := &schema.User{
			Username:   "atomicuser14",
			Password:   "oldpass",
			Roles:      []string{"user"},
			Projects:   []string{},
			AuthSource: schema.AuthViaLocalPassword,
		}

		err := r.AddUser(user)
		require.NoError(t, err)

		newPass := "newmanagerpass"
		err = r.UpdateUserRolesAndProjects(ctx, "atomicuser14",
			[]string{"manager"}, nil, []string{"proj1"}, nil, &newPass)
		require.NoError(t, err)

		retrieved, err := r.GetUser("atomicuser14")
		require.NoError(t, err)
		assert.Contains(t, retrieved.Roles, "manager")
		assert.Contains(t, retrieved.Projects, "proj1")
		err = bcrypt.CompareHashAndPassword([]byte(retrieved.Password), []byte("newmanagerpass"))
		assert.NoError(t, err)

		err = r.DelUser("atomicuser14")
		require.NoError(t, err)
	})

	t.Run("change to API role and clear password", func(t *testing.T) {
		user := &schema.User{
			Username:   "atomicuser15",
			Password:   "oldpass",
			Roles:      []string{"user"},
			Projects:   []string{},
			AuthSource: schema.AuthViaLocalPassword,
		}

		err := r.AddUser(user)
		require.NoError(t, err)

		emptyPass := ""
		err = r.UpdateUserRolesAndProjects(ctx, "atomicuser15",
			[]string{"api"}, []string{"user"}, nil, nil, &emptyPass)
		require.NoError(t, err)

		retrieved, err := r.GetUser("atomicuser15")
		require.NoError(t, err)
		assert.Contains(t, retrieved.Roles, "api")
		assert.NotContains(t, retrieved.Roles, "user")
		assert.Empty(t, retrieved.Password)

		err = r.DelUser("atomicuser15")
		require.NoError(t, err)
	})

	t.Run("demote manager and clear password fails", func(t *testing.T) {
		user := &schema.User{
			Username:   "atomicuser16",
			Password:   "oldpass",
			Roles:      []string{"user", "manager"},
			Projects:   []string{"proj1"},
			AuthSource: schema.AuthViaLocalPassword,
		}

		err := r.AddUser(user)
		require.NoError(t, err)

		emptyPass := ""
		err = r.UpdateUserRolesAndProjects(ctx, "atomicuser16",
			nil, []string{"manager"}, nil, nil, &emptyPass)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "only API and LDAP users are allowed to have a blank password")

		retrieved, err := r.GetUser("atomicuser16")
		require.NoError(t, err)
		assert.Contains(t, retrieved.Roles, "manager")
		assert.NotEmpty(t, retrieved.Password)

		err = r.DelUser("atomicuser16")
		require.NoError(t, err)
	})
}

func TestGetUserFromContext(t *testing.T) {
	t.Run("get user from context", func(t *testing.T) {
		user := &schema.User{
			Username: "contextuser",
			Roles:    []string{"user"},
		}

		ctx := context.WithValue(context.Background(), ContextUserKey, user)
		retrieved := GetUserFromContext(ctx)

		require.NotNil(t, retrieved)
		assert.Equal(t, user.Username, retrieved.Username)
	})

	t.Run("get user from empty context", func(t *testing.T) {
		ctx := context.Background()
		retrieved := GetUserFromContext(ctx)

		assert.Nil(t, retrieved)
	})
}
