package driver

import (
	"fmt"
	"maps"
	"strconv"
	"time"
)

// Batching is the common producer policy. Byte limits apply to encoded records in
// native SDKs and payloads in adapter batchers; protocol overhead differs.
type Batching struct {
	Linger     time.Duration `json:"linger_ns"`
	MaxBytes   int           `json:"max_bytes"`
	MaxRecords int           `json:"max_records"`
}

// MaxBatchRecords is Leader0's fixed SDK safety ceiling and the default for
// adapter collectors. Small payloads can reach this count before the byte cap.
const MaxBatchRecords = 4096

func (c Config) Batching() (Batching, error) {
	b := Batching{}
	var err error
	b.Linger, err = time.ParseDuration(c.Opt("linger", "0"))
	if err != nil || b.Linger < 0 {
		return b, fmt.Errorf("linger must be a non-negative duration: %q", c.Opt("linger", "0"))
	}
	b.MaxBytes, err = strconv.Atoi(c.Opt("batch_bytes", "1048576"))
	if err != nil || b.MaxBytes < 1024 || b.MaxBytes > 32<<20 {
		return b, fmt.Errorf("batch_bytes must be between 1024 and 33554432")
	}
	b.MaxRecords, err = strconv.Atoi(c.Opt("batch_records", "4096"))
	if err != nil || b.MaxRecords < 1 || b.MaxRecords > 1<<20 {
		return b, fmt.Errorf("batch_records must be between 1 and 1048576")
	}
	return b, nil
}

// Normalize records defaults as well as overrides so results describe the policy
// actually used, rather than relying on undocumented SDK defaults.
func (c Config) Normalize() (Config, error) {
	b, err := c.Batching()
	if err != nil {
		return c, err
	}
	c.Options = maps.Clone(c.Options)
	if c.Options == nil {
		c.Options = map[string]string{}
	}
	c.Options["linger"] = b.Linger.String()
	c.Options["batch_bytes"] = strconv.Itoa(b.MaxBytes)
	c.Options["batch_records"] = strconv.Itoa(b.MaxRecords)
	return c, nil
}
