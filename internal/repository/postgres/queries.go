package postgres

import (
	"embed"
	"fmt"
	"time"
)

// The SQL lives in sql/*.sql so it can be read, reviewed and run by hand; the
// files are embedded and loaded once at startup. Table names are fixed in the
// files; values are always passed as $n parameters.
//
//go:embed sql/*.sql
var sqlFiles embed.FS

var (
	sqlPrepareStage       = mustSQL("prepare_stage.sql")
	sqlValidateStage      = mustSQL("validate_stage.sql")
	sqlApplyStage         = mustSQL("apply_stage.sql")
	sqlMarkDay            = mustSQL("mark_day.sql")
	sqlRefillDay          = mustSQL("refill_day.sql")
	sqlAdvanceState       = mustSQL("advance_state.sql")
	sqlRebuildDeleteYear  = mustSQL("rebuild_delete_year.sql")
	sqlRebuildInsertYear  = mustSQL("rebuild_insert_year.sql")
	sqlRebuildMarkDays    = mustSQL("rebuild_mark_days.sql")
	sqlRebuildBumpVersion = mustSQL("rebuild_bump_version.sql")
	sqlClaimCommand       = mustSQL("claim_command.sql")
	sqlFinishCommand      = mustSQL("finish_command.sql")
)

func mustSQL(name string) string {
	b, err := sqlFiles.ReadFile("sql/" + name)
	if err != nil {
		panic(fmt.Sprintf("embedded sql %s: %v", name, err))
	}
	return string(b)
}

const selectState = `
	SELECT history_from, bootstrap_through, processed_through, bootstrap_complete, data_version
	FROM public.aggregation_state
	WHERE id = 1`

// workerLockKey is reserved for the halyk-genai-aggregate-worker worker in this database
// (pg_try_advisory_xact_lock(71201, 1)): one heavy aggregation at a time.
const (
	workerLockClass  = 71201
	workerLockObject = 1
)

// timeoutSetting formats a duration for SET LOCAL lock_timeout / statement_timeout.
func timeoutSetting(d time.Duration) string {
	return fmt.Sprintf("%dms", d.Milliseconds())
}
