package nexssflow

import (
	"context"

	"github.com/nexssp/flow/compiler"
	"github.com/nexssp/kernel/action"
)

type databaseActionSpec struct {
	name        string
	description string
	run         func(context.Context, map[string]any) (map[string]any, error)
}

func databaseActionSpecs() []databaseActionSpec {
	return []databaseActionSpec{
		{name: "exec", description: "Execute a parameterized SQL statement; unavailable for shared-tenant databases.", run: execute},
		{name: "transaction", description: "Execute ordered parameterized SQL statements atomically; unavailable for shared-tenant databases.", run: executeTransaction},
		{name: "query", description: "Run a parameterized SQL query and return rows as objects; unavailable for shared-tenant databases.", run: query},
		{name: "query_mapped", description: "Run a parameterized SQL query and map rows through an @dbmap schema; unavailable for shared-tenant databases.", run: queryMapped},
		{name: "insert", description: "Insert one schema-mapped record, adding the tenant column when configured.", run: insertMapped},
		{name: "find", description: "Read mapped rows with tenant scope enforced for shared-tenant databases.", run: findMapped},
		{name: "update", description: "Update mapped fields with tenant scope enforced for shared-tenant databases.", run: updateMapped},
		{name: "delete", description: "Delete mapped rows with tenant scope enforced for shared-tenant databases.", run: deleteMapped},
		{name: "migrate", description: "Apply pending migrations or roll back the latest applied migration for one database/tenant.", run: migrateAction},
		{name: "migration_status", description: "List applied and pending migrations for one database/tenant.", run: migrationStatusAction},
	}
}

func materializeAliasActions(req compiler.MaterializeReq) error {
	declarations := declarationsFromMeta(req.Meta)
	if len(declarations) == 0 {
		return nil
	}

	specs := databaseActionSpecs()
	actions := make([]action.AnyAction, 0, len(declarations)*len(specs))
	for _, declaration := range declarations {
		for _, spec := range specs {
			actions = append(actions, bindDatabaseAction("db."+declaration.Name+"."+spec.name, declaration.Name, spec))
		}
	}
	return req.Resolver.MountWithAlias(action.Library{Name: "db_aliases", Actions: actions}, req.Alias)
}

func bindDatabaseAction(name, database string, spec databaseActionSpec) action.AnyAction {
	return action.New(name, func(ctx context.Context, request map[string]any) (map[string]any, error) {
		boundRequest := make(map[string]any, len(request)+1)
		for key, value := range request {
			boundRequest[key] = value
		}
		boundRequest["database"] = database
		return spec.run(ctx, boundRequest)
	}).Description(spec.description).Build()
}
