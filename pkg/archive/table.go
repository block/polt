package archive

import (
	"context"
	"database/sql"
	"slices"
	"strings"

	"github.com/block/polt/pkg/boot"
	"github.com/block/spirit/pkg/dbconn"
	"github.com/block/spirit/pkg/table"
)

type Table struct {
	db       *sql.DB
	stgTbl   *table.TableInfo
	dstTable string
}

func (t *Table) IsResumable() bool {
	return false
}

type TblArchiverConfig struct {
	DB     *sql.DB
	StgTbl *table.TableInfo
	DstTbl string
}

func NewTblArchiver(iac *TblArchiverConfig) Archiver {
	return &Table{
		db:       iac.DB,
		stgTbl:   iac.StgTbl,
		dstTable: iac.DstTbl,
	}
}

// Move moves the rows from the staging table to the destination table.
func (t *Table) Move(ctx context.Context, _ bool) error {
	var err error
	if slices.Contains(t.stgTbl.Columns, boot.TryNumColName) {
		err = dbconn.Exec(ctx, t.db, "ALTER TABLE %n DROP COLUMN %n", t.stgTbl.TableName, boot.TryNumColName)
		if err != nil {
			return err
		}
	}
	// A destination of the form schema.table renames into that schema.
	if schema, name, ok := strings.Cut(t.dstTable, "."); ok {
		return dbconn.Exec(ctx, t.db, "RENAME TABLE %n TO %n.%n", t.stgTbl.TableName, schema, name)
	}
	return dbconn.Exec(ctx, t.db, "RENAME TABLE %n TO %n", t.stgTbl.TableName, t.dstTable)
}
