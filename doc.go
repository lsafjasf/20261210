// Package volreplace implements online replacement of a fixed-size storage
// volume.
//
// A Migrator sits between the application and both volumes. During migration,
// reads use the mode-specific path and writes are mirrored to both volumes
// before being acknowledged. Migrated blocks are protected by per-block locks,
// so the background copier cannot overwrite a newer application write.
//
// Use Start to begin copying, Wait to wait for the initial copy to complete,
// and Cutover to atomically switch reads and writes to the target. Cutover is
// bounded by Config.CutoverTimeout and leaves the migration active if the
// target cannot be made ready in time.
//
// The source remains attached for Config.Retention after cutover. It is never
// consulted by the engine's read path after the switch, and cleanup closes it
// only after the retention window. The copier writes directly into the target
// and allocates no temporary files; MaxTempRatio is therefore a hard upper
// bound that the implementation never needs to approach.
package volreplace
