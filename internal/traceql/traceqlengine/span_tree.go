package traceqlengine

import (
	"slices"

	"github.com/oteldb/oteldb/internal/otelstorage"
	"github.com/oteldb/oteldb/internal/tracestorage"
)

// spanTree indexes the input trace before any spanset filters are applied.
type spanTree struct {
	spans []tracestorage.Span
	byID  map[otelstorage.SpanID]int
	nodes []spanTreeNode
	order []int
}

type spanTreeNode struct {
	parent, child, sibling int
	left, right            int
	rooted                 bool
}

func (t *spanTree) index() {
	if t.byID != nil {
		return
	}
	t.byID = make(map[otelstorage.SpanID]int, len(t.spans))
	t.nodes = make([]spanTreeNode, len(t.spans))
	for i, span := range t.spans {
		t.byID[span.SpanID] = i
		t.nodes[i] = spanTreeNode{parent: -1, child: -1, sibling: -1}
	}
	// Link children in reverse to preserve input order within each subtree.
	for i := len(t.spans) - 1; i >= 0; i-- {
		id := t.spans[i].ParentSpanID
		if id.IsEmpty() {
			continue
		}
		if parent, ok := t.byID[id]; ok {
			t.nodes[i].parent = parent
			t.nodes[i].sibling = t.nodes[parent].child
			t.nodes[parent].child = i
		}
	}
	// Each span has at most one parent, so cyclic components have no starting
	// node and are skipped. Walk orphaned subtrees for structural matching,
	// while reserving exported nested-set bounds for rooted subtrees.
	t.order = make([]int, 0, len(t.nodes))
	var rootedBound, orphanBound int
	for root := range t.nodes {
		if t.nodes[root].parent >= 0 {
			continue
		}
		rooted := t.spans[root].ParentSpanID.IsEmpty()
		bound := &rootedBound
		if !rooted {
			bound = &orphanBound
		}
		for i := root; i >= 0; {
			node := &t.nodes[i]
			if node.left == 0 {
				*bound++
				node.left, node.rooted = *bound, rooted
				t.order = append(t.order, i)
			}
			if child := node.child; child >= 0 {
				node.child = t.nodes[child].sibling
				i = child
				continue
			}
			*bound++
			node.right = *bound
			i = node.parent
		}
	}
}

func (t *spanTree) bounds(id otelstorage.SpanID) (left, right, parent int) {
	t.index()
	i, ok := t.byID[id]
	if !ok || !t.nodes[i].rooted {
		return 0, 0, 0
	}
	node := &t.nodes[i]
	parent = -1
	if node.parent >= 0 {
		parent = t.nodes[node.parent].left
	}
	return node.left, node.right, parent
}

func (t *spanTree) descendantSpans(left, right []tracestorage.Span, union bool) []tracestorage.Span {
	t.index()
	const (
		onLeft uint8 = 1 << iota
		onRight
		hasLeftAncestor
		hasRightDescendant
	)
	matches := make([]uint8, len(t.nodes))
	for _, span := range left {
		if i, ok := t.byID[span.SpanID]; ok {
			matches[i] |= onLeft
		}
	}
	for _, span := range right {
		if i, ok := t.byID[span.SpanID]; ok {
			matches[i] |= onRight
		}
	}
	// Propagate matches down and up separately, excluding the node itself.
	for _, i := range t.order {
		if parent := t.nodes[i].parent; parent >= 0 && matches[parent]&(onLeft|hasLeftAncestor) != 0 {
			matches[i] |= hasLeftAncestor
		}
	}
	var result spanMerger
	if union {
		for _, i := range slices.Backward(t.order) {
			if parent := t.nodes[i].parent; parent >= 0 && matches[i]&(onRight|hasRightDescendant) != 0 {
				matches[parent] |= hasRightDescendant
			}
		}
		for _, span := range left {
			if i, ok := t.byID[span.SpanID]; ok && matches[i]&hasRightDescendant != 0 {
				result.Add(span)
			}
		}
	}
	for _, span := range right {
		if i, ok := t.byID[span.SpanID]; ok && matches[i]&hasLeftAncestor != 0 {
			result.Add(span)
		}
	}
	return result.Result()
}
