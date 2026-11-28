package engine

import "errors"

// Sentinel errors returned by the engine. Callers can test them with
// errors.Is; wrapped errors carry the robot and path in their message.
var (
	// ErrNoLink means the hub has no simulated radio link for the robot.
	ErrNoLink = errors.New("engine: no link for robot")
	// ErrNoPeer means the hub has no in-process client bound to the robot.
	ErrNoPeer = errors.New("engine: no client peer for robot")
	// ErrUnknownRobot means the robot name is not configured on the hub.
	ErrUnknownRobot = errors.New("engine: unknown robot")
	// ErrChecksum means a staged file did not verify against the hub hash.
	ErrChecksum = errors.New("engine: checksum mismatch")
	// ErrBadPath means a wire-supplied relative path was unsafe.
	ErrBadPath = errors.New("engine: unsafe relative path")
	// ErrPacketLoss means the retry budget was exhausted while the link kept
	// dropping messages.
	ErrPacketLoss = errors.New("engine: retry budget exhausted")
	// ErrNoStage means a data or commit message arrived without a stage.
	ErrNoStage = errors.New("engine: no staged file")
	// ErrNotDirectory means a configured root is not a directory.
	ErrNotDirectory = errors.New("engine: root is not a directory")
	// ErrPaused means a run was paused; unfinished files are skipped.
	ErrPaused = errors.New("engine: paused")
)
