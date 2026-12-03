// Package deps pins module dependencies that are added ahead of their first
// use so that go.mod stays stable while packages are developed in parallel.
package deps

import (
	_ "github.com/santhosh-tekuri/jsonschema/v6"
	_ "go.uber.org/goleak"
)
