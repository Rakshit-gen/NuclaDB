#include "textflag.h"

// Fold the four accumulators Y0-Y3 into one float and return it.
#define REDUCE \
	VADDPS	Y1, Y0, Y0 \
	VADDPS	Y3, Y2, Y2 \
	VADDPS	Y2, Y0, Y0 \
	VEXTRACTF128	$1, Y0, X1 \
	VADDPS	X1, X0, X0 \
	VHADDPS	X0, X0, X0 \
	VHADDPS	X0, X0, X0 \
	VZEROUPPER \
	MOVSS	X0, ret+24(FP) \
	RET

// func l2AVX2(a, b *float32, n int) float32
// Sum of (a[i]-b[i])^2 over n floats; n is a positive multiple of 32.
TEXT ·l2AVX2(SB), NOSPLIT, $0-28
	MOVQ	a+0(FP), SI
	MOVQ	b+8(FP), DI
	MOVQ	n+16(FP), CX
	VXORPS	Y0, Y0, Y0
	VXORPS	Y1, Y1, Y1
	VXORPS	Y2, Y2, Y2
	VXORPS	Y3, Y3, Y3
l2loop:
	VMOVUPS	(SI), Y4
	VMOVUPS	32(SI), Y5
	VMOVUPS	64(SI), Y6
	VMOVUPS	96(SI), Y7
	VSUBPS	(DI), Y4, Y4
	VSUBPS	32(DI), Y5, Y5
	VSUBPS	64(DI), Y6, Y6
	VSUBPS	96(DI), Y7, Y7
	VFMADD231PS	Y4, Y4, Y0
	VFMADD231PS	Y5, Y5, Y1
	VFMADD231PS	Y6, Y6, Y2
	VFMADD231PS	Y7, Y7, Y3
	ADDQ	$128, SI
	ADDQ	$128, DI
	SUBQ	$32, CX
	JNZ	l2loop
	REDUCE

// func dotAVX2(a, b *float32, n int) float32
// Sum of a[i]*b[i] over n floats; n is a positive multiple of 32.
TEXT ·dotAVX2(SB), NOSPLIT, $0-28
	MOVQ	a+0(FP), SI
	MOVQ	b+8(FP), DI
	MOVQ	n+16(FP), CX
	VXORPS	Y0, Y0, Y0
	VXORPS	Y1, Y1, Y1
	VXORPS	Y2, Y2, Y2
	VXORPS	Y3, Y3, Y3
dotloop:
	VMOVUPS	(SI), Y4
	VMOVUPS	32(SI), Y5
	VMOVUPS	64(SI), Y6
	VMOVUPS	96(SI), Y7
	VFMADD231PS	(DI), Y4, Y0
	VFMADD231PS	32(DI), Y5, Y1
	VFMADD231PS	64(DI), Y6, Y2
	VFMADD231PS	96(DI), Y7, Y3
	ADDQ	$128, SI
	ADDQ	$128, DI
	SUBQ	$32, CX
	JNZ	dotloop
	REDUCE
