package lgbm

import (
	"math"
	"os"
	"path/filepath"
	"testing"
)

// Tree 0: node 0 splits feature 0 at 0.5 with NaN missing, default LEFT (decision_type 10)
//         -> left: leaf 0 (1.0); right: node 1
//         node 1 splits feature 1 at 1e-35 with zero missing, default RIGHT (decision_type 4)
//         -> left: leaf 1 (2.0); right: leaf 2 (4.0)
// Tree 1: one leaf (0.25). Tree 2: feature 1 <= 3 with no missing handling (decision_type 0):
//         NaN reads as 0, so it goes left (8.0); else right (16.0).
const model = `tree
version=v4
num_class=1
num_tree_per_iteration=1
label_index=0
max_feature_idx=1
objective=regression
feature_names=a b
feature_infos=[0:1] [-2:7]

Tree=0
num_leaves=3
num_cat=0
split_feature=0 1
threshold=0.5 1.0000000180025095e-35
decision_type=10 4
left_child=-1 -2
right_child=1 -3
leaf_value=1 2 4
is_linear=0
shrinkage=1

Tree=1
num_leaves=1
num_cat=0
split_feature=
threshold=
decision_type=
left_child=
right_child=
leaf_value=0.25
is_linear=0
shrinkage=1

Tree=2
num_leaves=2
num_cat=0
split_feature=1
threshold=3
decision_type=0
left_child=-1
right_child=-2
leaf_value=8 16
is_linear=0
shrinkage=1

end of trees
`

func TestMissingValueRules(t *testing.T) {
	p := filepath.Join(t.TempDir(), "m.txt")
	if err := os.WriteFile(p, []byte(model), 0o644); err != nil {
		t.Fatal(err)
	}
	m, err := Load(p)
	if err != nil {
		t.Fatal(err)
	}
	nan := math.NaN()
	cases := []struct {
		a, b, want float64
	}{
		{0.4, 5, 1 + 0.25 + 16},   // a <= 0.5: leaf 0
		{nan, 5, 1 + 0.25 + 16},   // a NaN, NaN-missing, default left: leaf 0
		{0.6, 0, 4 + 0.25 + 8},    // b == 0, zero-missing, default right: leaf 2 (not "0 <= 1e-35")
		{0.6, -2, 2 + 0.25 + 8},   // b < 0: plain comparison, left
		{0.6, nan, 4 + 0.25 + 8},  // b NaN with zero-missing: NaN -> 0 -> missing -> right; tree 2: NaN -> 0 <= 3 -> left
		{0.6, 7, 4 + 0.25 + 16},
	}
	for _, c := range cases {
		if got := m.Predict([]float64{c.a, c.b}); got != c.want {
			t.Errorf("a=%v b=%v: got %v want %v", c.a, c.b, got, c.want)
		}
	}
	if len(m.Features) != 2 || m.Features[1] != "b" {
		t.Fatalf("features %v", m.Features)
	}
}

func TestRejectsOldFormat(t *testing.T) {
	p := filepath.Join(t.TempDir(), "m.txt")
	os.WriteFile(p, []byte("tree\nversion=v3\n"), 0o644)
	if _, err := Load(p); err == nil {
		t.Fatal("v3 must be rejected")
	}
}
