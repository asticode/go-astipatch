package astipatch

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/asticode/go-astikit"
	"gopkg.in/yaml.v2"
)

type dbSQL interface {
	Begin() (*sql.Tx, error)
	Exec(query string, args ...any) (sql.Result, error)
	Query(query string, args ...any) (*sql.Rows, error)
	QueryRow(query string, args ...any) *sql.Row
}

var _ Patcher = (*patcherSQL)(nil)

type patcherSQL struct {
	db               dbSQL
	l                astikit.SeverityLogger
	patches          map[string]*patchSQL // Indexed by name
	sortedPatchNames []string
	storer           Storer
}

type patchSQL []patchSQLTransaction

type patchSQLTransaction struct {
	Queries   []string `yaml:"queries"`
	Rollbacks []string `yaml:"rollbacks"`
}

func NewPatcherSQL(db dbSQL, s Storer, l astikit.StdLogger) Patcher {
	return &patcherSQL{
		db:      db,
		l:       astikit.AdaptStdLogger(l),
		patches: make(map[string]*patchSQL),
		storer:  s,
	}
}

func (p *patcherSQL) Init() error {
	return p.storer.Init()
}

func (p *patcherSQL) Load(patchesDirectoryPath string) (err error) {
	dirPath := filepath.Clean(patchesDirectoryPath)

	if dirPath == "" {
		return
	}

	p.l.Debug("astipatch: loading patches")

	if err = filepath.Walk(dirPath, func(path string, info os.FileInfo, _ error) (err error) {
		if info.IsDir() {
			return
		}

		if filepath.Ext(path) != ".yml" {
			return
		}

		var f *os.File
		if f, err = os.Open(path); err != nil {
			err = fmt.Errorf("astipatch: opening %s failed: %w", path, err)
			return
		}
		defer f.Close()

		var y patchSQL
		if err = yaml.NewDecoder(f).Decode(&y); err != nil {
			err = fmt.Errorf("astipatch: unmarshaling failed: %w", err)
			return
		}

		name := strings.TrimSuffix(strings.TrimPrefix(path, dirPath+string(os.PathSeparator)), filepath.Ext(path))

		if _, ok := p.patches[name]; !ok {
			p.patches[name] = &y
			p.sortedPatchNames = append(p.sortedPatchNames, name)
		}
		return
	}); err != nil {
		return
	}

	p.l.Debugf("astipatch: %d loaded patch(es)", len(p.patches))

	sort.Strings(p.sortedPatchNames)
	return
}

func (p *patcherSQL) Patch() (err error) {
	var patches []string
	if patches, err = p.storer.Delta(p.sortedPatchNames); err != nil {
		err = fmt.Errorf("astipatch: getting delta failed: %w", err)
		return
	}

	p.l.Debugf("astipatch: %d patch(es) to run", len(patches))

	if len(patches) == 0 {
		return
	}

	if err = p.patch(patches); err != nil {
		return
	}

	if err = p.storer.InsertBatch(patches); err != nil {
		err = fmt.Errorf("astipatch: inserting batch failed: %w", err)
		return
	}
	return
}

func (p *patcherSQL) patch(patches []string) (err error) {
	// In case of error, we need to exec rollbacks of transactions that were successfully executed
	var transactions []patchSQLTransaction
	defer func(err *error, transactions *[]patchSQLTransaction) {
		if *err == nil {
			return
		}

		for idx := len(*transactions) - 1; idx >= 0; idx-- {
			if e := p.exec((*transactions)[idx].Rollbacks); e != nil {
				p.l.Error(fmt.Errorf("astipatch: executing failed: %w", e))
				return
			}
		}
	}(&err, &transactions)

	for _, patch := range patches {
		p.l.Debugf("astipatch: executing queries of patch %s", patch)

		for idx, transaction := range *p.patches[patch] {
			if err = p.exec(transaction.Queries); err != nil {
				err = fmt.Errorf("astipatch: executing queries of transaction %d of patch %s failed: %w", idx, patch, err)
				return
			}

			transactions = append(transactions, transaction)
		}
	}
	return
}

func (p *patcherSQL) Rollback() (err error) {
	var patches []string
	if patches, err = p.storer.LastBatch(); err != nil {
		return
	}

	p.l.Debugf("astipatch: %d patch(es) to rollback", len(patches))

	if len(patches) == 0 {
		return
	}

	if err = p.rollback(patches); err != nil {
		err = fmt.Errorf("astipatch: rolling back failed: %w", err)
		return
	}

	if err = p.storer.DeleteLastBatch(); err != nil {
		err = fmt.Errorf("astipatch: deleting last batch failed: %w", err)
		return
	}
	return
}

func (p *patcherSQL) rollback(patches []string) (err error) {
	for idxPatch := len(patches) - 1; idxPatch >= 0; idxPatch-- {
		p.l.Debugf("astipatch: executing rollbacks of patch %s", patches[idxPatch])

		for idxTransaction := len(*p.patches[patches[idxPatch]]) - 1; idxTransaction >= 0; idxTransaction-- {
			if err = p.exec((*p.patches[patches[idxPatch]])[idxTransaction].Rollbacks); err != nil {
				err = fmt.Errorf("astipatch: executing rollbacks of transaction %d of patch %s failed: %w", idxTransaction, patches[idxPatch], err)
				return
			}
		}
	}
	return
}

func (p *patcherSQL) exec(queries []string) (err error) {
	var tx *sql.Tx
	if tx, err = p.db.Begin(); err != nil {
		err = fmt.Errorf("astipatch: starting transaction failed: %w", err)
		return
	}

	defer func(err *error) {
		if *err != nil {
			if e := tx.Rollback(); e != nil {
				p.l.Error(fmt.Errorf("astipatch: rolling back transaction failed: %w", e))
			}
		} else {
			if e := tx.Commit(); e != nil {
				p.l.Error(fmt.Errorf("astipatch: committing transaction failed: %w", e))
			}
		}
	}(&err)

	for _, query := range queries {
		if _, err = tx.Exec(query); err != nil {
			err = fmt.Errorf("astipatch: executing %s failed: %w", query, err)
			return
		}
	}
	return
}

var _ Storer = (*storerSQL)(nil)

type storerSQL struct {
	db dbSQL
}

type storedPatchSQL struct {
	batch int
	patch string
}

func NewStorerSQL(db dbSQL) Storer {
	return &storerSQL{
		db: db,
	}
}

func (s *storerSQL) DeleteLastBatch() (err error) {
	if _, err = s.db.Exec("DELETE FROM astipatch WHERE batch = (SELECT * FROM (SELECT MAX(batch) FROM astipatch) as t)"); err != nil {
		err = fmt.Errorf("astipatch: executing failed: %w", err)
		return
	}
	return
}

func (s *storerSQL) Delta(is []string) (os []string, err error) {
	var rows *sql.Rows
	if rows, err = s.db.Query("SELECT batch, patch FROM astipatch"); err != nil {
		err = fmt.Errorf("astipatch: selecting failed: %w", err)
		return
	}
	defer rows.Close()

	var ips = make(map[string]bool)
	for rows.Next() {
		var p storedPatchSQL
		if err = rows.Scan(&p.batch, &p.patch); err != nil {
			err = fmt.Errorf("astipatch: scanning failed: %w", err)
			return
		}

		ips[p.patch] = true
	}

	for _, i := range is {
		if _, ok := ips[i]; !ok {
			os = append(os, i)
		}
	}
	return
}

func (s *storerSQL) Init() (err error) {
	if _, err = s.db.Exec("CREATE TABLE IF NOT EXISTS astipatch (patch VARCHAR(255) NOT NULL, batch INT(11) NOT NULL)"); err != nil {
		err = fmt.Errorf("astipatch: executing failed: %w", err)
		return
	}
	return
}

func (s *storerSQL) InsertBatch(names []string) (err error) {
	var sp, max = storedPatchSQL{}, 0
	row := s.db.QueryRow("SELECT IFNULL(MAX(batch), 0) as batch FROM astipatch")
	if err = row.Scan(&sp.batch); err != nil && err != sql.ErrNoRows {
		err = fmt.Errorf("astipatch: getting failed: %w", err)
		return
	} else if err == nil {
		max = sp.batch
	}
	max++

	var values []string
	for _, name := range names {
		values = append(values, fmt.Sprintf("(\"%s\", %d)", name, max))
	}

	if _, err = s.db.Exec("INSERT INTO astipatch (patch, batch) VALUES " + strings.Join(values, ",")); err != nil {
		err = fmt.Errorf("astipatch: executing failed: %w", err)
		return
	}
	return
}

func (s *storerSQL) LastBatch() (ps []string, err error) {
	var rows *sql.Rows
	if rows, err = s.db.Query("SELECT batch, patch FROM astipatch WHERE batch = (SELECT MAX(batch) FROM astipatch)"); err != nil && err != sql.ErrNoRows {
		err = fmt.Errorf("astipatch: selecting failed: %w", err)
		return
	}
	defer rows.Close()

	for rows.Next() {
		var p storedPatchSQL
		if err = rows.Scan(&p.batch, &p.patch); err != nil {
			err = fmt.Errorf("astipatch: scanning failed: %w", err)
			return
		}

		ps = append(ps, p.patch)
	}
	return
}
