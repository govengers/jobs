package postgresadapter

import "time"

// SetCloseTimeout shortens the listener's close timeout for a test.
func SetCloseTimeout(listener *Listener, timeout time.Duration) { listener.closeTimeout = timeout }

// SaturatedMicroseconds exposes saturatedMicroseconds to the boundary test.
var SaturatedMicroseconds = saturatedMicroseconds

// SelectNextRun is the statement of Store.NextRun, for the plan test.
const SelectNextRun = selectNextRun
