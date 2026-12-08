// Package lgbm evaluates LightGBM text models (version v4, numerical splits) in pure Go
// (design: docs/design-questions.md Q25). Scores are the raw sum over trees, as Python's
// Booster.predict for a lambdarank model; tools/ranker_parity.py checks them against it.
//
// Split rule, copied from LightGBM's Tree::NumericalDecision (src/io/tree.h):
//
//	missing := (decision_type >> 2) & 3          // 0 none, 1 zero, 2 NaN
//	if isNaN(x) && missing != NaN { x = 0 }
//	if (missing == zero && |x| <= 1e-35) || (missing == NaN && isNaN(x)) {
//	    go to the default child: left if decision_type & 2, else right
//	}
//	else go left if x <= threshold
//
// A child < 0 is the leaf ^child (LightGBM stores leaves as ~index).
package lgbm

import (
	"bufio"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
)

const (
	kZeroThreshold  = 1e-35 // LightGBM kZeroThreshold
	maskCategorical = 1
	maskDefaultLeft = 2
	missingZero     = 1
	missingNaN      = 2
)

type tree struct {
	feature   []int32
	threshold []float64
	decision  []uint8
	left      []int32
	right     []int32
	leaf      []float64
}

// Model is a parsed LightGBM model; safe for concurrent use (read only after Load).
type Model struct {
	Features []string // feature_names, in the order Predict expects
	trees    []tree
}

func (t *tree) predict(x []float64) float64 {
	if len(t.feature) == 0 { // a tree with one leaf
		return t.leaf[0]
	}
	n := int32(0)
	for n >= 0 {
		v := x[t.feature[n]]
		dt := t.decision[n]
		missing := (dt >> 2) & 3
		if math.IsNaN(v) && missing != missingNaN {
			v = 0
		}
		if (missing == missingZero && v >= -kZeroThreshold && v <= kZeroThreshold) ||
			(missing == missingNaN && math.IsNaN(v)) {
			if dt&maskDefaultLeft != 0 {
				n = t.left[n]
			} else {
				n = t.right[n]
			}
		} else if v <= t.threshold[n] {
			n = t.left[n]
		} else {
			n = t.right[n]
		}
	}
	return t.leaf[^n]
}

// Predict returns the raw score of one row (len(x) == len(Features); NaN = missing).
func (m *Model) Predict(x []float64) float64 {
	s := 0.0
	for i := range m.trees {
		s += m.trees[i].predict(x)
	}
	return s
}

// Load parses a model written by Booster.save_model.
func Load(path string) (*Model, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<26)
	m := &Model{}
	var cur *tree
	finish := func() error {
		if cur == nil {
			return nil
		}
		if len(cur.leaf) == 0 || len(cur.left) != len(cur.feature) || len(cur.right) != len(cur.feature) ||
			len(cur.threshold) != len(cur.feature) || len(cur.decision) != len(cur.feature) {
			return fmt.Errorf("tree %d: inconsistent arrays", len(m.trees))
		}
		for _, d := range cur.decision {
			if d&maskCategorical != 0 {
				return fmt.Errorf("tree %d: categorical splits are not supported", len(m.trees))
			}
		}
		m.trees = append(m.trees, *cur)
		cur = nil
		return nil
	}
	for sc.Scan() {
		line := sc.Text()
		if line == "end of trees" {
			break
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		switch {
		case k == "version" && cur == nil && len(m.trees) == 0:
			if v != "v4" {
				return nil, fmt.Errorf("model version %s, only v4 is supported", v)
			}
		case k == "feature_names" && cur == nil:
			m.Features = strings.Fields(v)
		case k == "Tree":
			if err := finish(); err != nil {
				return nil, err
			}
			cur = &tree{}
		case cur == nil:
		case k == "split_feature":
			cur.feature, err = ints(v)
		case k == "threshold":
			cur.threshold, err = floats(v)
		case k == "decision_type":
			var d []int32
			d, err = ints(v)
			cur.decision = make([]uint8, len(d))
			for i, x := range d {
				cur.decision[i] = uint8(x)
			}
		case k == "left_child":
			cur.left, err = ints(v)
		case k == "right_child":
			cur.right, err = ints(v)
		case k == "leaf_value":
			cur.leaf, err = floats(v)
		case k == "num_cat":
			if v != "0" {
				return nil, fmt.Errorf("tree %d: categorical splits are not supported", len(m.trees))
			}
		case k == "is_linear":
			if v != "0" {
				return nil, fmt.Errorf("tree %d: linear trees are not supported", len(m.trees))
			}
		}
		if err != nil {
			return nil, fmt.Errorf("tree %d, %s: %w", len(m.trees), k, err)
		}
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if err := finish(); err != nil {
		return nil, err
	}
	if len(m.trees) == 0 || len(m.Features) == 0 {
		return nil, fmt.Errorf("%s: no trees or no feature names", path)
	}
	return m, nil
}

func ints(s string) ([]int32, error) {
	f := strings.Fields(s)
	out := make([]int32, len(f))
	for i, x := range f {
		v, err := strconv.ParseInt(x, 10, 32)
		if err != nil {
			return nil, err
		}
		out[i] = int32(v)
	}
	return out, nil
}

func floats(s string) ([]float64, error) {
	f := strings.Fields(s)
	out := make([]float64, len(f))
	for i, x := range f {
		v, err := strconv.ParseFloat(x, 64)
		if err != nil {
			return nil, err
		}
		out[i] = v
	}
	return out, nil
}
