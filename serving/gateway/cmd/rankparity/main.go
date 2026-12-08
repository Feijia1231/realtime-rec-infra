// Command rankparity scores rows with the Go evaluator and compares with Python LightGBM's
// raw scores (tools/ranker_parity.py writes the inputs). Prints one JSON line.
//
//	go run ./cmd/rankparity -model m.txt -x x.bin -y y.bin
package main

import (
	"encoding/binary"
	"encoding/json"
	"flag"
	"log"
	"math"
	"os"
	"time"

	"github.com/Feijia1231/realtime-rec-infra/serving/gateway/lgbm"
)

func readF64(path string) []float64 {
	b, err := os.ReadFile(path)
	if err != nil {
		log.Fatal(err)
	}
	out := make([]float64, len(b)/8)
	for i := range out {
		out[i] = math.Float64frombits(binary.LittleEndian.Uint64(b[8*i:]))
	}
	return out
}

func main() {
	modelPath := flag.String("model", "", "LightGBM text model")
	xPath := flag.String("x", "", "rows, float64 little-endian, row-major, NaN = missing")
	yPath := flag.String("y", "", "Python raw scores, float64 little-endian")
	flag.Parse()
	m, err := lgbm.Load(*modelPath)
	if err != nil {
		log.Fatal(err)
	}
	x, y := readF64(*xPath), readF64(*yPath)
	nf := len(m.Features)
	if len(x) != nf*len(y) {
		log.Fatalf("%d values for %d rows of %d features", len(x), len(y), nf)
	}
	exact, maxAbs, worst := 0, 0.0, -1
	t0 := time.Now()
	for i := range y {
		got := m.Predict(x[i*nf : (i+1)*nf])
		if got == y[i] {
			exact++
		} else if d := math.Abs(got - y[i]); d > maxAbs {
			maxAbs, worst = d, i
		}
	}
	el := time.Since(t0)
	json.NewEncoder(os.Stdout).Encode(map[string]any{
		"model": *modelPath, "rows": len(y), "exact": exact, "max_abs_diff": maxAbs, "worst_row": worst,
		"ns_per_row": el.Nanoseconds() / int64(len(y)),
	})
}
