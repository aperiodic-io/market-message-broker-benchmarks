package driver

import (
	"testing"
)

func TestBatchingPolicy(t *testing.T) {
	c, err := (Config{}).Normalize()
	if err != nil {
		t.Fatal(err)
	}
	b, _ := c.Batching()
	if b.Linger != 0 || b.MaxBytes != 1<<20 || c.Options["linger"] != "0s" || c.Options["batch_bytes"] != "1048576" {
		t.Fatalf("defaults not recorded: %+v %+v", b, c.Options)
	}
	options := map[string]string{"linger": "5000us", "batch_bytes": "65536"}
	c, err = (Config{Options: options}).Normalize()
	if err != nil {
		t.Fatal(err)
	}
	if c.Options["linger"] != "5ms" || c.Options["batch_bytes"] != "65536" || options["linger"] != "5000us" {
		t.Fatalf("normalization changed caller options or lost override: %+v %+v", c.Options, options)
	}
	for _, o := range []map[string]string{
		{"linger": "-1ms"}, {"linger": "bad"}, {"linger": ""},
		{"batch_bytes": "0"}, {"batch_bytes": "1023"}, {"batch_bytes": "33554433"}, {"batch_bytes": "bad"},
		{"batch_records": "0"}, {"batch_records": "1048577"}, {"batch_records": "bad"},
	} {
		if _, err := (Config{Options: o}).Normalize(); err == nil {
			t.Errorf("accepted %v", o)
		}
	}
	if b, err := (Config{Options: map[string]string{"linger": "0"}}).Batching(); err != nil || b.Linger != 0 {
		t.Fatalf("zero linger: %+v %v", b, err)
	}
}
