// Package delta 实现 rsync 风格的滚动校验和差分算法。
//
// 接收方(机器人)对本地基准文件按块生成签名(弱校验+强校验),
// 发送方(中心)用签名扫描新文件, 输出 "复用基准块 / 新数据" 的操作序列。
// 文件中间插入或删除一段内容后, 后续内容整体偏移, 滚动扫描能在任意
// 字节偏移处重新与基准块对齐, 因此只需传输变化附近的数据, 不会把
// 后半个文件重传。
package delta

import (
	"crypto/md5"
	"encoding/binary"
	"fmt"
	"io"
)

// BlockSig 一个数据块的签名: 弱校验(可滚动) + 强校验(MD5)。
type BlockSig struct {
	Weak   uint32
	Strong [16]byte
}

// Signature 基准文件的分块签名。
type Signature struct {
	Chunk  int
	Size   int64
	Blocks []BlockSig
}

// AutoChunk 按文件大小自动选择块大小: 约为 sqrt(size) 的 2 的幂,
// 限制在 [4KB, 1MB]。文件越大块越大, 签名越短; 文件越小块越小, 定位变化越精确。
func AutoChunk(size int64) int {
	c := 4096
	for int64(c)*int64(c) < size && c < 1<<20 {
		c *= 2
	}
	return c
}

// weak 计算 rsync 风格的弱校验和 (a + b<<16)。
func weak(b []byte) uint32 {
	var a, s uint32
	n := len(b)
	for i := 0; i < n; i++ {
		a += uint32(b[i])
		s += uint32(n-i) * uint32(b[i])
	}
	return s<<16 | (a & 0xffff)
}

// roller 滚动弱校验和, 窗口滑动一个字节时 O(1) 更新。
type roller struct{ a, b, l uint32 }

func newRoller(w []byte) roller {
	var a, bb uint32
	n := len(w)
	for i := 0; i < n; i++ {
		a += uint32(w[i])
		bb += uint32(n-i) * uint32(w[i])
	}
	return roller{a: a, b: bb, l: uint32(n)}
}

func (r *roller) roll(out, in byte) {
	r.a += uint32(in) - uint32(out)
	r.b += r.a - r.l*uint32(out)
}

func (r *roller) sum() uint32 { return r.b<<16 | (r.a & 0xffff) }

// Sign 对内存中的数据生成签名。chunk<=0 时自动选择块大小。
func Sign(data []byte, chunk int) *Signature {
	if chunk <= 0 {
		chunk = AutoChunk(int64(len(data)))
	}
	sig := &Signature{Chunk: chunk, Size: int64(len(data))}
	for off := 0; off < len(data); off += chunk {
		end := off + chunk
		if end > len(data) {
			end = len(data)
		}
		blk := data[off:end]
		sig.Blocks = append(sig.Blocks, BlockSig{Weak: weak(blk), Strong: md5.Sum(blk)})
	}
	return sig
}

// SignReader 流式生成签名(机器人侧对本地基准文件使用, 避免把大文件读进内存)。
func SignReader(r io.Reader, chunk int) (*Signature, error) {
	if chunk <= 0 {
		chunk = 65536
	}
	sig := &Signature{Chunk: chunk}
	buf := make([]byte, chunk)
	for {
		n, err := io.ReadFull(r, buf)
		if n > 0 {
			blk := buf[:n]
			sig.Blocks = append(sig.Blocks, BlockSig{Weak: weak(blk), Strong: md5.Sum(blk)})
			sig.Size += int64(n)
		}
		if err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				break
			}
			return nil, err
		}
	}
	return sig, nil
}

// EncodedLen 签名在链路上传输占用的字节数。
func (s *Signature) EncodedLen() int64 {
	return 16 + int64(len(s.Blocks))*20
}

// Op 一条差分操作: Copy=true 表示复用基准文件的第 Block 块,
// 否则 Literal 为需要新传输的数据。
type Op struct {
	Copy    bool
	Block   int
	Literal []byte
}

// Match 用基准签名扫描新文件内容, 生成差分操作序列。
func Match(sig *Signature, data []byte) []Op {
	chunk := sig.Chunk
	if chunk <= 0 || len(sig.Blocks) == 0 {
		if len(data) == 0 {
			return nil
		}
		return []Op{{Literal: data}}
	}
	index := make(map[uint32][]int, len(sig.Blocks))
	for i, b := range sig.Blocks {
		index[b.Weak] = append(index[b.Weak], i)
	}
	var ops []Op
	n := len(data)
	lit := -1
	flush := func(end int) {
		if lit >= 0 && end > lit {
			ops = append(ops, Op{Literal: data[lit:end]})
			lit = -1
		}
	}
	i := 0
	var ro roller
	have := false
	for i+chunk <= n {
		if !have {
			ro = newRoller(data[i : i+chunk])
			have = true
		}
		matched := false
		if cand, ok := index[ro.sum()]; ok {
			sum := md5.Sum(data[i : i+chunk])
			for _, bi := range cand {
				if sig.Blocks[bi].Strong == sum {
					flush(i)
					ops = append(ops, Op{Copy: true, Block: bi})
					i += chunk
					have = false
					matched = true
					break
				}
			}
		}
		if !matched {
			if lit < 0 {
				lit = i
			}
			if i+chunk < n {
				ro.roll(data[i], data[i+chunk])
			}
			i++
		}
	}
	if lit < 0 {
		lit = i
	}
	flush(n)
	return ops
}

// EncodedOpsSize 操作序列编码后在链路上占用的字节数。
func EncodedOpsSize(ops []Op) int64 {
	var n int64
	var tmp [binary.MaxVarintLen64]byte
	for _, op := range ops {
		if op.Copy {
			n += 1 + int64(binary.PutUvarint(tmp[:], uint64(op.Block)))
		} else {
			n += 1 + int64(binary.PutUvarint(tmp[:], uint64(len(op.Literal)))) + int64(len(op.Literal))
		}
	}
	return n
}

// Apply 按操作序列重建新文件: Copy 从基准文件读块, Literal 直接写入。
func Apply(basis io.ReaderAt, basisSize int64, ops []Op, chunk int, w io.Writer) error {
	var buf []byte
	if chunk > 0 {
		buf = make([]byte, chunk)
	}
	for _, op := range ops {
		if op.Copy {
			if basis == nil || chunk <= 0 {
				return fmt.Errorf("复用操作缺少基准文件")
			}
			off := int64(op.Block) * int64(chunk)
			n := int64(chunk)
			if rem := basisSize - off; rem < n {
				n = rem
			}
			if n <= 0 {
				return fmt.Errorf("复用块越界: block=%d", op.Block)
			}
			if _, err := basis.ReadAt(buf[:n], off); err != nil {
				return err
			}
			if _, err := w.Write(buf[:n]); err != nil {
				return err
			}
		} else {
			if _, err := w.Write(op.Literal); err != nil {
				return err
			}
		}
	}
	return nil
}
