package main

import (
	"encoding/csv"
	"fmt"
	"io"
	"strconv"
	"time"
)

// loadSample is one row of a load CSV: a timestamp followed by one load value
// per shard. Column i holds the load of shard i on every row.
type loadSample struct {
	Time  time.Time
	Loads []float64
}

const csvTimeLayout = "2006-01-02 15:04:05"

func parseLoadCSV(r io.Reader) ([]loadSample, error) {
	reader := csv.NewReader(r)
	reader.ReuseRecord = true

	var samples []loadSample
	for line := 1; ; line++ {
		record, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", line, err)
		}
		if len(record) < 2 {
			return nil, fmt.Errorf("line %d: want a timestamp and at least one load, got %d columns", line, len(record))
		}
		// csv.Reader already rejects rows whose column count differs from the first row.
		ts, err := time.Parse(csvTimeLayout, record[0])
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", line, err)
		}
		loads := make([]float64, len(record)-1)
		for i, value := range record[1:] {
			loads[i], err = strconv.ParseFloat(value, 64)
			if err != nil {
				return nil, fmt.Errorf("line %d column %d: %w", line, i+2, err)
			}
		}
		samples = append(samples, loadSample{Time: ts.UTC(), Loads: loads})
	}
	return samples, nil
}
