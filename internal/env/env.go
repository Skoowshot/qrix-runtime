package env

import (
	"encoding/json"
)

// ID is a unique runtime hot-path identifier of Environment.
type ID uint64

// Name is a unique cold-path name of Environment.
type Name string

// Metadata contains external Environment data.
type Metadata = json.RawMessage
