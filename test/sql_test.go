package main_test

import (
	"database/sql"
	"fmt"
	"strings"
	"testing"

	"github.com/asticode/go-astikit"
	"github.com/asticode/go-astipatch"
	_ "github.com/go-sql-driver/mysql"
	"github.com/ory/dockertest/v3"
	"github.com/stretchr/testify/require"
)

func TestSQL(t *testing.T) {
	dp, err := dockertest.NewPool("")
	if err != nil {
		t.Error(fmt.Errorf("main: creating dockertest pool failed: %w", err))
		t.FailNow()
	}

	const password = "root"
	dr, err := dp.RunWithOptions(&dockertest.RunOptions{
		Env:        []string{"MYSQL_ROOT_PASSWORD=" + password},
		Name:       "astipatch_test",
		Repository: "mariadb",
		Tag:        "12.0.2",
	})
	if err != nil {
		t.Error(fmt.Errorf("main: running mariadb failed: %w", err))
		t.FailNow()
	}
	defer dr.Close()

	var db *sql.DB
	if err := dp.Retry(func() error {
		var err error
		if db, err = sql.Open("mysql", fmt.Sprintf("root:%s@(%s:3306)/mysql", password, dr.Container.NetworkSettings.IPAddress)); err != nil {
			return err
		}

		return db.Ping()
	}); err != nil {
		t.Error(fmt.Errorf("main: connecting to database failed: %w", err))
		t.FailNow()
	}

	t.Run("valid", func(t *testing.T) {
		createTemporaryDatabase(t, db)

		p1 := astipatch.NewPatcherSQL(db, astipatch.NewStorerSQL(db), astikit.AdaptTestLogger(t))
		require.NoError(t, p1.Init())
		require.NoError(t, p1.Load("testdata/valid/1"))

		require.NoError(t, p1.Patch())
		requireTableEmpty(t, db, "t1")
		requireTableEmpty(t, db, "t2")

		require.NoError(t, p1.Rollback())
		requireTableNotExists(t, db, "t1")
		requireTableNotExists(t, db, "t2")

		require.NoError(t, p1.Patch())
		requireTableEmpty(t, db, "t1")
		requireTableEmpty(t, db, "t2")

		p2 := astipatch.NewPatcherSQL(db, astipatch.NewStorerSQL(db), astikit.AdaptTestLogger(t))
		require.NoError(t, p2.Init())
		require.NoError(t, p2.Load("testdata/valid/2"))

		require.NoError(t, p2.Patch())
		requireTableEmpty(t, db, "t3")

		require.NoError(t, p2.Rollback())
		requireTableNotExists(t, db, "t3")
		requireTableEmpty(t, db, "t1")
		requireTableEmpty(t, db, "t2")

		require.NoError(t, p2.Rollback())
		requireTableNotExists(t, db, "t1")
		requireTableNotExists(t, db, "t2")
	})

	t.Run("invalid", func(t *testing.T) {
		createTemporaryDatabase(t, db)

		p1 := astipatch.NewPatcherSQL(db, astipatch.NewStorerSQL(db), astikit.AdaptTestLogger(t))
		require.NoError(t, p1.Init())
		require.NoError(t, p1.Load("testdata/invalid/1"))

		require.Error(t, p1.Patch())
		requireTableNotExists(t, db, "t1")

		p2 := astipatch.NewPatcherSQL(db, astipatch.NewStorerSQL(db), astikit.AdaptTestLogger(t))
		require.NoError(t, p2.Init())
		require.NoError(t, p2.Load("testdata/invalid/2"))

		require.Error(t, p2.Patch())
		requireTableNotExists(t, db, "t1")
		requireTableNotExists(t, db, "t2")
		requireTableNotExists(t, db, "t3")

		p3 := astipatch.NewPatcherSQL(db, astipatch.NewStorerSQL(db), astikit.AdaptTestLogger(t))
		require.NoError(t, p3.Init())
		require.NoError(t, p3.Load("testdata/invalid/3"))

		require.NoError(t, p3.Patch())
		requireTableEmpty(t, db, "t1")

		p4 := astipatch.NewPatcherSQL(db, astipatch.NewStorerSQL(db), astikit.AdaptTestLogger(t))
		require.NoError(t, p4.Init())
		require.NoError(t, p4.Load("testdata/invalid/4"))

		require.Error(t, p4.Patch())
		requireTableEmpty(t, db, "t1")
		requireTableNotExists(t, db, "t2")
	})
}

func createTemporaryDatabase(t *testing.T, db *sql.DB) {
	database := strings.ReplaceAll(t.Name(), "/", "_")
	_, err := db.Exec("CREATE DATABASE " + database)
	require.NoError(t, err)
	_, err = db.Exec("USE " + database)
	require.NoError(t, err)
}

func requireTableEmpty(t *testing.T, db *sql.DB, name string) {
	require.ErrorIs(t, db.QueryRow("SELECT * FROM "+name).Scan(), sql.ErrNoRows)
}

func requireTableNotExists(t *testing.T, db *sql.DB, name string) {
	err := db.QueryRow("SELECT * FROM " + name).Scan()
	require.Error(t, err)
	require.NotErrorIs(t, err, sql.ErrNoRows)
}
