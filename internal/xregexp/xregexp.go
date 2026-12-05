// Package xregexp extends regexp/syntax with helpers for deriving index prefilters from a pattern.
package xregexp

import (
	"iter"
	"regexp/syntax"
)

// Literals returns the literal substrings that any value matching pattern must contain, for building
// index prefilters (e.g. a token bloom) that prune data a regexp filter cannot match. pattern is
// parsed with Perl flags, the same as regexp.Compile, so its literal structure matches the compiled
// matcher.
//
// Only literals a match is *required* to contain are returned: the literal runs of a top-level
// concatenation (every part of a concat must match), descending through capturing groups. Anything
// optional or branching — alternation, repetition, character classes, `.` — contributes no literal,
// so an un-prunable pattern (e.g. `foo|bar`, `.*`) yields nothing and the caller should fall back to a
// full match. An unparsable pattern yields nothing. Case-insensitive literals are skipped, since a
// case-sensitive index cannot test them.
//
// A returned literal is a raw substring, not a token: unless the pattern is anchored, the literal's
// edge tokens may be fragments of a larger token in the value, so a caller deriving whole-token
// prefilters must trim them first.
func Literals(pattern string) iter.Seq[string] {
	return func(yield func(string) bool) {
		for lit := range BoundedLiterals(pattern) {
			if !yield(lit.Text) {
				return
			}
		}
	}
}

// Literal is a required substring and the edges at which the regexp prevents extending a word.
type Literal struct {
	Text                    string
	LeftPinned, RightPinned bool
}

// BoundedLiterals extracts the same required literals as Literals, preserving adjacent
// word boundaries and text or line anchors for whole-word index hints.
func BoundedLiterals(pattern string) iter.Seq[Literal] {
	return func(yield func(Literal) bool) {
		re, err := syntax.Parse(pattern, syntax.Perl)
		if err == nil {
			yieldLiterals(re.Simplify(), false, false, yield)
		}
	}
}

func yieldLiterals(re *syntax.Regexp, left, right bool, yield func(Literal) bool) bool {
	switch re.Op {
	case syntax.OpLiteral:
		if re.Flags&syntax.FoldCase != 0 {
			return true
		}
		return yield(Literal{Text: string(re.Rune), LeftPinned: left, RightPinned: right})
	case syntax.OpCapture:
		return yieldLiterals(re.Sub[0], left, right, yield)
	case syntax.OpConcat:
		last := len(re.Sub) - 1
		for i, sub := range re.Sub {
			l, r := left, right
			if i > 0 {
				op := re.Sub[i-1].Op
				l = op == syntax.OpWordBoundary || op == syntax.OpBeginText || op == syntax.OpBeginLine
			}
			if i < last {
				op := re.Sub[i+1].Op
				r = op == syntax.OpWordBoundary || op == syntax.OpEndText || op == syntax.OpEndLine
			}
			if !yieldLiterals(sub, l, r, yield) {
				return false
			}
		}
	}
	return true
}
