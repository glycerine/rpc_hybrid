//go:build !synctest

package brief

import "testing"

// bubbleOrNot runs f directly without the synctest tag (see synctest_on_test.go).
const faketime = false

func bubbleOrNot(t *testing.T, f func(t *testing.T)) {
	f(t)
}
