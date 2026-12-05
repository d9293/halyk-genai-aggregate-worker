package domain

// CommandAction is what the API app asks the worker to do (aggregation_command.action).
type CommandAction string

// ActionRebuildYear recomputes one processed year from the source, after late
// inserts or corrections in the source.
const ActionRebuildYear CommandAction = "rebuild_year"

// Command is one row of aggregation_command claimed by the worker.
type Command struct {
	ID          string
	Action      CommandAction
	Year        int
	RequestedBy string
	// Attempts counts claims, including this one.
	Attempts int
}
