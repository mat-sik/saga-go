package otelinit

import (
	"context"
	"fmt"

	"github.com/grafana/pyroscope-go"
)

func InitProfiler(serverAddress string, serviceName string) (ShutdownFunc, error) {
	profiler, err := pyroscope.Start(pyroscope.Config{
		ApplicationName: serviceName,
		ServerAddress:   serverAddress,
		ProfileTypes: []pyroscope.ProfileType{
			pyroscope.ProfileCPU,
			pyroscope.ProfileAllocObjects,
			pyroscope.ProfileAllocSpace,
			pyroscope.ProfileInuseObjects,
			pyroscope.ProfileInuseSpace,
			pyroscope.ProfileGoroutines,
		},
	})
	if err != nil {
		return nil, fmt.Errorf("starting profiler: %w", err)
	}

	return func(context.Context) error { return profiler.Stop() }, nil
}
