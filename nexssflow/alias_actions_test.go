package nexssflow

import (
	"context"
	"testing"

	"github.com/nexssp/flow/compiler"
	"github.com/nexssp/kernel/action"
)

func TestMaterializeAliasActionsBindEachDeclaredDatabase(t *testing.T) {
	declarations := []databaseDecl{
		{
			Name: "app", Driver: "sqlite", Path: ":memory:",
			Migrations: []migrationDecl{{
				Version: 1, Name: "create_app_marker",
				Up: "CREATE TABLE app_marker (value TEXT NOT NULL)", Down: "DROP TABLE app_marker",
			}},
		},
		{
			Name: "audit", Driver: "sqlite", Path: ":memory:",
			Migrations: []migrationDecl{{
				Version: 1, Name: "create_audit_marker",
				Up: "CREATE TABLE audit_marker (value TEXT NOT NULL)", Down: "DROP TABLE audit_marker",
			}},
		},
	}
	resolver, err := compiler.NewDynamicResolver(library())
	if err != nil {
		t.Fatalf("create resolver: %v", err)
	}
	if err := materializeAliasActions(compiler.MaterializeReq{
		Meta:     map[string]any{declarationsMetaKey: declarations},
		Resolver: resolver,
	}); err != nil {
		t.Fatalf("materialize database aliases: %v", err)
	}

	for _, declaration := range declarations {
		for _, spec := range databaseActionSpecs() {
			name := "db." + declaration.Name + "." + spec.name
			if _, ok := resolver.Action(name); !ok {
				t.Errorf("resolver has no materialized action %q", name)
			}
		}
	}
	for _, name := range []string{"db.exec", "db.query"} {
		if _, ok := resolver.Action(name); !ok {
			t.Errorf("generic compatibility action %q is missing", name)
		}
	}
	if _, ok := resolver.Action("db.unknown.query"); ok {
		t.Fatal("materialized an action for an undeclared database")
	}

	store := newRegistry(declarations)
	ctx := withRegistry(context.Background(), store)
	t.Cleanup(func() {
		if err := store.close(context.Background()); err != nil {
			t.Errorf("close database registry: %v", err)
		}
	})

	invoke := func(name string, request map[string]any) map[string]any {
		t.Helper()
		act, ok := resolver.Action(name)
		if !ok {
			t.Fatalf("resolve action %q", name)
		}
		result, err := action.InvokeAny(ctx, act, request)
		if err != nil {
			t.Fatalf("invoke %s: %v", name, err)
		}
		response, ok := result.(map[string]any)
		if !ok {
			t.Fatalf("%s response type = %T, want map[string]any", name, result)
		}
		return response
	}

	for _, fixture := range []struct {
		alias string
		table string
		value string
	}{
		{alias: "app", table: "app_records", value: "application"},
		{alias: "audit", table: "audit_events", value: "audit"},
	} {
		invoke("db."+fixture.alias+".exec", map[string]any{
			"query": "CREATE TABLE " + fixture.table + " (value TEXT NOT NULL)",
			"args":  []any{},
		})
		invoke("db."+fixture.alias+".exec", map[string]any{
			"query": "INSERT INTO " + fixture.table + " (value) VALUES (?)",
			"args":  []any{fixture.value},
		})
	}

	appRows := invoke("db.app.query", map[string]any{
		"database": "audit",
		"query":    "SELECT value FROM app_records",
		"args":     []any{},
	})["rows"].([]map[string]any)
	if len(appRows) != 1 || appRows[0]["value"] != "application" {
		t.Fatalf("app rows = %#v, want the app database's application record", appRows)
	}
	auditRows := invoke("db.audit.query", map[string]any{
		"query": "SELECT value FROM audit_events",
		"args":  []any{},
	})["rows"].([]map[string]any)
	if len(auditRows) != 1 || auditRows[0]["value"] != "audit" {
		t.Fatalf("audit rows = %#v, want the audit database's audit record", auditRows)
	}

	appMigration := invoke("db.app.migrate", map[string]any{})
	auditMigration := invoke("db.audit.migrate", appMigration)
	if appMigration["database"] != "app" || auditMigration["database"] != "audit" {
		t.Fatalf("chained migration results = %#v and %#v, want app then audit", appMigration, auditMigration)
	}
}

func TestMaterializeAliasActionsRespectBundleAlias(t *testing.T) {
	resolver, err := compiler.NewDynamicResolver()
	if err != nil {
		t.Fatalf("create resolver: %v", err)
	}
	if err := resolver.MountWithAlias(library(), "mydb"); err != nil {
		t.Fatalf("mount bundle with alias: %v", err)
	}
	declarations := []databaseDecl{{Name: "app", Driver: "sqlite", Path: ":memory:"}}
	if err := materializeAliasActions(compiler.MaterializeReq{
		Meta:     map[string]any{declarationsMetaKey: declarations},
		Resolver: resolver,
		Alias:    "mydb",
	}); err != nil {
		t.Fatalf("materialize aliased database actions: %v", err)
	}
	for _, spec := range databaseActionSpecs() {
		name := "mydb.app." + spec.name
		if _, ok := resolver.Action(name); !ok {
			t.Errorf("resolver has no aliased materialized action %q", name)
		}
	}
	if _, ok := resolver.Action("db.app.query"); ok {
		t.Fatal("materialized an action under the unqualified bundle namespace")
	}
}
