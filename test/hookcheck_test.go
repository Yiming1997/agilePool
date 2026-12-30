package main

import (
	"bytes"
	"context"
	"testing"
)

func TestHookScenariosUnderBackpressure(t *testing.T) {
	for _, tc := range []struct {
		name   string
		plugin Plugin
		args   []string
	}{
		{"single canceled task", hctxPlugin{}, []string{"num=8", "queued=1"}},
		{"cancel after admission", hctxPlugin{}, []string{"num=8", "queued=150"}},
		// Exercise overflow even when the callback is slower than the task.
		{"slow enqueue hook", henqueuePlugin{}, []string{"num=8", "queue=1", "delay-us=5000", "reenter=64", "attempts=1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var log bytes.Buffer
			rt := &Runtime{Out: &log, Err: &log}
			if err := tc.plugin.Run(context.Background(), rt, tc.args); err != nil {
				t.Fatalf("%v\n%s", err, log.String())
			}
		})
	}
}
