package traceql

// lowerNestedSetParent rewrites comparisons that only distinguish Tempo's root sentinel (-1)
// from the nonnegative parent references. A missing parent span ID identifies a root even when
// the trace spans several ingest batches.
func lowerNestedSetParent(expr BinaryFieldExpr) BinaryFieldExpr {
	attr, ok := expr.Left.(*Attribute)
	op, operand := expr.Op, expr.Right
	if !ok {
		attr, ok = expr.Right.(*Attribute)
		op, operand = flipOp(op), expr.Left
	}
	if !ok || attr.Prop != NestedSetParent || attr.Parent {
		return expr
	}

	sign := int64(1)
	if neg, ok := operand.(*UnaryFieldExpr); ok && neg.Op == OpNeg {
		operand, sign = neg.Expr, -1
	}
	s, ok := operand.(*Static)
	if !ok || s.Type != TypeInt {
		return expr
	}
	threshold := sign * s.AsInt()

	switch {
	case (op == OpLt && threshold == 0) || ((op == OpEq || op == OpLte) && threshold == -1):
		op = OpEq
	case (op == OpGte && threshold == 0) || ((op == OpNotEq || op == OpGt) && threshold == -1):
		op = OpNotEq
	default:
		return expr
	}

	return BinaryFieldExpr{
		Left:  &Attribute{Prop: ParentID},
		Op:    op,
		Right: &Static{Type: TypeNil},
	}
}
