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
	Linger   time.Duration `json:"linger_ns"`
	MaxBytes int           `json:"max_bytes"`
}

// MaxBatchRecords matches Fibre's fixed SDK safety ceiling. The default byte
// target is reached first for every benchmark record.
const MaxBatchRecords = 4096

func (c Config) Batching() (Batching, error) {
	b := Batching{}
	var err error
	b.Linger, err = time.ParseDuration(c.Opt("linger", "1ms"))
	if err != nil || b.Linger < 0 {
		return b, fmt.Errorf("linger must be a non-negative duration: %q", c.Opt("linger", "1ms"))
	}
	b.MaxBytes, err = strconv.Atoi(c.Opt("batch_bytes", "65536"))
	// The default 64 KiB fills before the 4096-record safety ceiling for
	// benchmark records (which have at least a 24-byte header). Fibre has a
	// fixed 1 MiB ceiling; reject overrides it cannot honor.
	if err != nil || b.MaxBytes < 1024 || b.MaxBytes > 1<<20 {
		return b, fmt.Errorf("batch_bytes must be between 1024 and 1048576")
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
	return c, nil
}
