// Package prompts embeds all 8 runtime Markdown prompt assets at compile time via //go:embed
// so the SDK has zero working-directory filesystem dependencies at runtime (Layer 4 leaf).
package prompts

import (
	"embed"
	"strings"
)

//go:embed foundation/*.md scheduling/*.md runtime/*.md compaction/*.md interaction/*.md
var promptFS embed.FS

func mustReadTrimmed(path string) string {
	data, err := promptFS.ReadFile(path)
	if err != nil {
		panic("prompts: missing embedded asset " + path + ": " + err.Error())
	}
	return strings.TrimSpace(string(data))
}

var (
	baselineText      = mustReadTrimmed("foundation/baseline.md")
	guardText         = mustReadTrimmed("foundation/guard.md")
	schedulingText    = mustReadTrimmed("scheduling/base.md")
	submitOutputText  = mustReadTrimmed("runtime/submit-output.md")
	delegationText    = mustReadTrimmed("runtime/delegation.md")
	taskBoardText     = mustReadTrimmed("runtime/task-board.md")
	selectivePlanText = mustReadTrimmed("compaction/selective-plan.md")
	askUserText       = mustReadTrimmed("interaction/ask-user.md")
)

// Baseline returns the trimmed foundation/baseline.md prompt asset.
func Baseline() string { return baselineText }

// Guard returns the trimmed foundation/guard.md prompt asset.
func Guard() string { return guardText }

// SchedulingBase returns the trimmed scheduling/base.md prompt asset.
func SchedulingBase() string { return schedulingText }

// SubmitOutput returns the trimmed runtime/submit-output.md prompt asset.
func SubmitOutput() string { return submitOutputText }

// Delegation returns the trimmed runtime/delegation.md prompt asset.
func Delegation() string { return delegationText }

// TaskBoard returns the trimmed runtime/task-board.md prompt asset.
func TaskBoard() string { return taskBoardText }

// SelectivePlan returns the trimmed compaction/selective-plan.md prompt asset.
func SelectivePlan() string { return selectivePlanText }

// AskUser returns the trimmed interaction/ask-user.md prompt asset.
func AskUser() string { return askUserText }

// All returns a fresh map containing all 8 embedded runtime prompt assets keyed by relative path.
func All() map[string]string {
	return map[string]string{
		"foundation/baseline.md":       baselineText,
		"foundation/guard.md":          guardText,
		"scheduling/base.md":           schedulingText,
		"runtime/submit-output.md":     submitOutputText,
		"runtime/delegation.md":        delegationText,
		"runtime/task-board.md":        taskBoardText,
		"compaction/selective-plan.md": selectivePlanText,
		"interaction/ask-user.md":      askUserText,
	}
}
