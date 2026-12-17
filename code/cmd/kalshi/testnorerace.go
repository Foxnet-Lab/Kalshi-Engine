//go:build !race

package main

// testRaceEnabled reports whether the test binary was built with -race (the
// boot child binary is built with the same instrumentation so the -race matrix
// covers the whole M1/M2 boot, not just the harness).
const testRaceEnabled = false
