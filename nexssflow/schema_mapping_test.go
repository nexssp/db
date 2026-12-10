package nexssflow

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/nexssp/flow/compiler"
	flowschema "github.com/nexssp/flow/extensions/schema"
)

func TestMappedInsertAppliesSchemaAndSQLiteDefaults(t *testing.T) {
	mapping := testNoteMapping()
	store := newRegistry([]databaseDecl{{Name: "local", Driver: "sqlite", Path: ":memory:"}}, mapping)
	ctx := withRegistry(context.Background(), store)
	t.Cleanup(func() {
		if err := store.close(context.Background()); err != nil {
			t.Errorf("close registry: %v", err)
		}
	})

	if _, err := execute(ctx, map[string]any{
		"database": "local",
		"query":    "CREATE TABLE notes (id INTEGER PRIMARY KEY, title TEXT NOT NULL, is_done INTEGER NOT NULL DEFAULT 1, priority INTEGER NOT NULL DEFAULT 9)",
	}); err != nil {
		t.Fatalf("create table: %v", err)
	}

	inserted, err := insertMapped(ctx, map[string]any{
		"database": "local",
		"schema":   "NoteWrite",
		"record":   map[string]any{"title": "First", "private_note": "not persisted"},
	})
	if err != nil {
		t.Fatalf("insert mapped row: %v", err)
	}
	if got := inserted["rows_affected"]; got != int64(1) {
		t.Fatalf("rows_affected = %v, want 1", got)
	}

	queried, err := query(ctx, map[string]any{
		"database": "local",
		"query":    "SELECT title, is_done, priority FROM notes",
	})
	if err != nil {
		t.Fatalf("query mapped row: %v", err)
	}
	rows, ok := queried["rows"].([]map[string]any)
	if !ok || len(rows) != 1 {
		t.Fatalf("rows = %#v, want one row", queried["rows"])
	}
	if got := rows[0]["title"]; got != "First" {
		t.Fatalf("title = %#v, want First", got)
	}
	if got := rows[0]["is_done"]; got != int64(0) {
		t.Fatalf("is_done = %#v, want 0 from NFlow default false", got)
	}
	if got := rows[0]["priority"]; got != int64(9) {
		t.Fatalf("priority = %#v, want SQLite default 9 for omitted field", got)
	}
	if _, err := updateMapped(ctx, map[string]any{
		"database": "local",
		"schema":   "NoteWrite",
		"values":   map[string]any{"private_note": "changed"},
		"filters":  map[string]any{"title": "First"},
	}); err == nil {
		t.Fatal("update accepted an omitted schema field")
	}

	_, err = insertMapped(ctx, map[string]any{
		"database": "local",
		"schema":   "NoteWrite",
		"record":   map[string]any{"title": "Ignored", "unexpected": true},
	})
	if err == nil {
		t.Fatal("insert accepted an undeclared record field")
	}
	queried, err = query(ctx, map[string]any{"database": "local", "query": "SELECT COUNT(*) AS count FROM notes"})
	if err != nil {
		t.Fatalf("count rows after rejected insert: %v", err)
	}
	rows = queried["rows"].([]map[string]any)
	if got := rows[0]["count"]; got != int64(1) {
		t.Fatalf("row count after rejected insert = %#v, want 1", got)
	}
}

func TestMappedQueryReturnsTypedSchemaRows(t *testing.T) {
	store := newRegistry([]databaseDecl{{Name: "local", Driver: "sqlite", Path: ":memory:"}}, testNoteMapping())
	ctx := withRegistry(context.Background(), store)
	t.Cleanup(func() {
		if err := store.close(context.Background()); err != nil {
			t.Errorf("close registry: %v", err)
		}
	})

	if _, err := execute(ctx, map[string]any{
		"database": "local",
		"query":    "CREATE TABLE notes (title TEXT NOT NULL, is_done INTEGER NOT NULL, priority INTEGER NOT NULL)",
	}); err != nil {
		t.Fatalf("create table: %v", err)
	}
	for _, args := range [][]any{{"First", 0, 9}, {"Second", 1, 2}} {
		if _, err := execute(ctx, map[string]any{
			"database": "local",
			"query":    "INSERT INTO notes (title, is_done, priority) VALUES (?, ?, ?)",
			"args":     args,
		}); err != nil {
			t.Fatalf("insert row: %v", err)
		}
	}

	queried, err := queryMapped(ctx, map[string]any{
		"database": "local",
		"schema":   "NoteWrite",
		"query":    "SELECT title, is_done, priority FROM notes ORDER BY priority",
	})
	if err != nil {
		t.Fatalf("query mapped rows: %v", err)
	}
	rows, ok := queried["rows"].([]map[string]any)
	if !ok || len(rows) != 2 {
		t.Fatalf("rows = %#v, want two rows", queried["rows"])
	}
	if got := rows[0]["title"]; got != "Second" {
		t.Fatalf("first title = %#v, want Second", got)
	}
	if got := rows[0]["completed"]; got != true {
		t.Fatalf("first completed = %#v, want true", got)
	}
	if got := rows[1]["completed"]; got != false {
		t.Fatalf("second completed = %#v, want false", got)
	}
	if got := rows[1]["priority"]; got != int64(9) {
		t.Fatalf("second priority = %#v, want int64(9)", got)
	}
	if got := queried["count"]; got != 2 {
		t.Fatalf("count = %#v, want 2", got)
	}
	if _, present := rows[0]["private_note"]; present {
		t.Fatalf("query_mapped returned omitted field: %#v", rows[0])
	}

	found, err := findMapped(ctx, map[string]any{"database": "local", "schema": "NoteWrite"})
	if err != nil {
		t.Fatalf("find mapped rows: %v", err)
	}
	foundRows := found["rows"].([]map[string]any)
	if len(foundRows) != 2 {
		t.Fatalf("find rows = %#v, want two rows", foundRows)
	}
	if _, present := foundRows[0]["private_note"]; present {
		t.Fatalf("db.find returned omitted field: %#v", foundRows[0])
	}

	_, err = queryMapped(ctx, map[string]any{
		"database": "local",
		"schema":   "NoteWrite",
		"query":    "SELECT title, is_done FROM notes",
	})
	if err == nil {
		t.Fatal("mapped query accepted an incomplete column set")
	}
}

func TestDatabaseMappingDirectiveDefaultsRenamesAndOmitsColumns(t *testing.T) {
	schema := flowschema.Schema{
		Name: "MappingExample",
		Fields: []flowschema.Field{
			{Name: "user_id", JSONName: "user_id", Type: "string", Kind: flowschema.KindString},
			{Name: "legacy", JSONName: "legacy", Type: "string", Kind: flowschema.KindString, Tags: map[string]string{"db": "old_name"}},
			{Name: "private", JSONName: "private", Type: "string", Kind: flowschema.KindString, Tags: map[string]string{"db": "-"}},
		},
	}
	mapping, err := runMappingDirective(databaseDecl{Name: "local", Driver: "sqlite", Path: ":memory:"}, schema)
	if err != nil {
		t.Fatalf("@dbmap with default, renamed, and omitted columns: %v", err)
	}
	want := []mappedColumn{{JSONName: "user_id", Name: "user_id"}, {JSONName: "legacy", Name: "old_name"}}
	if len(mapping.Columns) != len(want) {
		t.Fatalf("mapping columns = %#v, want %#v", mapping.Columns, want)
	}
	for i, column := range want {
		if mapping.Columns[i] != column {
			t.Fatalf("mapping column %d = %#v, want %#v", i, mapping.Columns[i], column)
		}
	}
}

func TestDatabaseMappingDirectiveRetainsColumnValidation(t *testing.T) {
	tests := []struct {
		name     string
		database databaseDecl
		fields   []flowschema.Field
		wantErr  string
	}{
		{
			name:     "invalid default SQL identifier",
			database: databaseDecl{Name: "local", Driver: "sqlite", Path: ":memory:"},
			fields:   []flowschema.Field{{Name: "bad_name", JSONName: "bad-name", Type: "string", Kind: flowschema.KindString}},
			wantErr:  "invalid SQL column name",
		},
		{
			name:     "duplicate default and explicit column",
			database: databaseDecl{Name: "local", Driver: "sqlite", Path: ":memory:"},
			fields: []flowschema.Field{
				{Name: "title", JSONName: "title", Type: "string", Kind: flowschema.KindString},
				{Name: "other", JSONName: "other", Type: "string", Kind: flowschema.KindString, Tags: map[string]string{"db": "title"}},
			},
			wantErr: "same column",
		},
		{
			name:     "reserved tenant column",
			database: databaseDecl{Name: "local", Driver: "sqlite", Path: ":memory:", TenantMode: tenantModeShared, TenantColumn: "tenant_id"},
			fields:   []flowschema.Field{{Name: "tenant_id", JSONName: "tenant_id", Type: "string", Kind: flowschema.KindString}},
			wantErr:  "reserved",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := runMappingDirective(test.database, flowschema.Schema{Name: "MappingExample", Fields: test.fields})
			if err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("@dbmap error = %v, want substring %q", err, test.wantErr)
			}
		})
	}
}

func runMappingDirective(database databaseDecl, schema flowschema.Schema) (tableMapping, error) {
	request := compiler.DirectiveReq{
		Lines: []string{"@dbmap local MappingExample as example_table"},
		I:     0,
		Out: map[string]any{
			declarationsMetaKey: []databaseDecl{database},
			"schemas":           []flowschema.Schema{schema},
		},
	}
	if _, err := databaseMappingDirective().Handler(context.Background(), request); err != nil {
		return tableMapping{}, err
	}
	mappings, _ := request.Out[mappingsMetaKey].([]tableMapping)
	if len(mappings) != 1 {
		return tableMapping{}, fmt.Errorf("@dbmap produced %d mappings, want one", len(mappings))
	}
	return mappings[0], nil
}

func testNoteMapping() tableMapping {
	return tableMapping{
		Database: "local",
		Table:    "notes",
		Schema: flowschema.Schema{
			Name: "NoteWrite",
			Fields: []flowschema.Field{
				{
					Name:     "title",
					JSONName: "title",
					Type:     "string",
					Kind:     flowschema.KindString,
					Tags:     map[string]string{"validate": "required"},
				},
				{
					Name:            "completed",
					JSONName:        "completed",
					Type:            "bool",
					Kind:            flowschema.KindBool,
					Tags:            map[string]string{"db": "is_done", "default": "false"},
					TypedDefault:    false,
					HasTypedDefault: true,
				},
				{
					Name:     "priority",
					JSONName: "priority",
					Type:     "int",
					Kind:     flowschema.KindInt,
				},
				{
					Name:     "private_note",
					JSONName: "private_note",
					Type:     "string",
					Kind:     flowschema.KindString,
					Tags:     map[string]string{"db": "-"},
				},
			},
		},
		Columns: []mappedColumn{
			{JSONName: "title", Name: "title"},
			{JSONName: "completed", Name: "is_done"},
			{JSONName: "priority", Name: "priority"},
		},
	}
}
