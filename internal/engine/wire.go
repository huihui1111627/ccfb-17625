package engine

import (
	"encoding/binary"
	"errors"
	"fmt"

	"tunnel-sync/internal/hashid"
	"tunnel-sync/internal/plan"
)

// Wire message kinds. Every request the hub makes to a robot and every reply
// is a hand-rolled little-endian binary message; the encoded byte length is
// what the hub hands to simnet, so the radio meter shows the true cost of the
// protocol. A message costs one type byte plus a few varints; block IDs are
// the only large field and are written as raw 8-byte content identities (a
// varint would be *larger* for random 64-bit hashids).
const (
	KindInventory = "inventory"
	KindResolve   = "resolve"
	KindStage     = "stage"
	KindData      = "data"
	KindCommit    = "commit"
	KindDelete    = "delete"
)

// Wire tags. One byte per message.
const (
	tagInventoryReq byte = 1
	tagInventoryRep byte = 2
	tagResolveReq   byte = 3
	tagResolveRep   byte = 4
	tagStageReq     byte = 5
	tagStageRep     byte = 6
	tagDataReq      byte = 7
	tagDataRep      byte = 8
	tagCommitReq    byte = 9
	tagCommitRep    byte = 10
	tagDeleteReq    byte = 11
	tagDeleteRep    byte = 12
)

// Message is the single union type exchanged in both directions. Unused
// fields are nil and therefore cost nothing on the wire.
//
// The hub fills the request field named by Kind; the robot's Handle method
// returns a Message with the same Kind and the matching reply field set.
type Message struct {
	Kind string

	// Requests.
	Resolve *plan.Request  `json:"resolve,omitempty"`
	Stage   *StageRequest  `json:"stage,omitempty"`
	Data    *DataMessage   `json:"data,omitempty"`
	Commit  *CommitRequest `json:"commit,omitempty"`
	Delete  *DeleteRequest `json:"delete,omitempty"`

	// Replies.
	Runs       *plan.Reply  `json:"runs,omitempty"`
	StageReply *StageReply  `json:"stage_reply,omitempty"`
	Ack        *Ack         `json:"ack,omitempty"`
	CommitDone *CommitReply `json:"commit_done,omitempty"`
	DeleteDone *DeleteReply `json:"delete_done,omitempty"`
	Inventory  *Inventory   `json:"inventory,omitempty"`
	Error      string       `json:"error,omitempty"`
}

// FileIndex is one robot-local file as reported by the client: path, size and
// authoritative SHA-256. It deliberately carries no block references; the
// robot chunks candidate files on demand when the plan oracle asks, so no
// block index is pushed over the radio.
type FileIndex struct {
	Path    string   `json:"path"`
	Size    int64    `json:"size"`
	Sum     [32]byte `json:"-"`
	ModUnix int64    `json:"mod_unix"`
}

// SumHex renders the file checksum as lowercase hex.
func (f FileIndex) SumHex() string { return hexSum(f.Sum) }

// Inventory is the compact per-robot file list. It is what requirement 4 (list
// which files differ) and the up-to-date short circuit need; content reuse is
// resolved separately through plan.Requests.
type Inventory struct {
	Files []FileIndex `json:"files"`
	// Root is the robot's root directory, used to render the robot-side dd
	// commands shown in exec segments. It is metadata, not content.
	Root string `json:"root,omitempty"`
	Err  string `json:"err,omitempty"`
}

// ByPath finds a file index by slash relative path.
func (inv *Inventory) ByPath(p string) *FileIndex {
	if inv == nil {
		return nil
	}
	for i := range inv.Files {
		if inv.Files[i].Path == p {
			return &inv.Files[i]
		}
	}
	return nil
}

// Paths lists the inventory paths.
func (inv *Inventory) Paths() []string {
	if inv == nil {
		return nil
	}
	out := make([]string, len(inv.Files))
	for i := range inv.Files {
		out[i] = inv.Files[i].Path
	}
	return out
}

// StageRequest asks the robot to prepare a staged copy of Target. Pieces that
// have Kind==plan.Reuse are copied locally from SrcPath@SrcOff before any data
// arrives. SumHex identifies the exact target version so a re-run after an
// interruption resumes the same stage; Pieces lets the client detect that a
// changed plan must discard the old stage.
type StageRequest struct {
	Target string       `json:"target"`
	Size   int64        `json:"size"`
	SumHex string       `json:"sum"`
	Pieces []plan.Piece `json:"pieces"`
}

// StageReply reports what the robot already has on disk for this stage.
type StageReply struct {
	StageID string      `json:"stage_id"`
	Have    []plan.Span `json:"have"`     // new-byte ranges delivered by an earlier run
	ReuseOK []plan.Span `json:"reuse_ok"` // reuse ranges that were copied locally
	Missing []plan.Span `json:"missing"`  // reuse ranges whose source vanished; hub must send
	Reset   bool        `json:"reset"`    // an old, incompatible stage was discarded
	Err     string      `json:"err,omitempty"`
}

// DataMessage carries one batched range of hub bytes for a target file.
type DataMessage struct {
	Target string `json:"target"`
	SumHex string `json:"sum"`
	Start  int64  `json:"start"`
	Bytes  []byte `json:"bytes"`
}

// Ack is the robot's reply to a DataMessage.
type Ack struct {
	OK  bool   `json:"ok"`
	Err string `json:"err,omitempty"`
}

// CommitFile names one staged file that may be committed.
type CommitFile struct {
	Target string `json:"target"`
	SumHex string `json:"sum"`
}

// CommitRequest asks the robot to verify every staged file and rename the ones
// that match. The hub sends it only after all files of a run are staged.
type CommitRequest struct {
	Files []CommitFile `json:"files"`
}

// CommitResult is the per-file outcome of a commit.
type CommitResult struct {
	Target string `json:"target"`
	OK     bool   `json:"ok"`
	SumHex string `json:"sum"`
	Err    string `json:"err,omitempty"`
}

// CommitReply lists commit outcomes.
type CommitReply struct {
	Files []CommitResult `json:"files"`
	Err   string         `json:"err,omitempty"`
}

// DeleteRequest carries the hub's authoritative file set. The robot removes
// local files outside Keep when its DeleteExtras policy is enabled.
type DeleteRequest struct {
	Keep []string `json:"keep"`
}

// DeleteReply lists the removed slash-relative paths.
type DeleteReply struct {
	Removed []string `json:"removed"`
	Err     string   `json:"err,omitempty"`
}

// ---------------------------------------------------------------------------
// Compact binary encoding
// ---------------------------------------------------------------------------

// wbuf is a little-endian, varint-based writer.
type wbuf struct{ b []byte }

func (w *wbuf) byte(v byte) { w.b = append(w.b, v) }

func (w *wbuf) u(v uint64) { w.b = binary.AppendUvarint(w.b, v) }

// n writes a non-negative int64 as a varint. Negative values are clamped to
// zero; offsets and lengths are never negative on the wire.
func (w *wbuf) n(v int64) {
	if v < 0 {
		v = 0
	}
	w.u(uint64(v))
}

func (w *wbuf) s(v string) {
	w.u(uint64(len(v)))
	w.b = append(w.b, v...)
}

func (w *wbuf) raw(p []byte) { w.b = append(w.b, p...) }

func (w *wbuf) id(v hashid.ID) {
	var t [8]byte
	binary.LittleEndian.PutUint64(t[:], uint64(v))
	w.b = append(w.b, t[:]...)
}

func (w *wbuf) sum(v [32]byte) { w.raw(v[:]) }

func (w *wbuf) span(v plan.Span) { w.n(v.Start); w.n(v.Len) }

func (w *wbuf) spans(v []plan.Span) {
	w.u(uint64(len(v)))
	for _, s := range v {
		w.span(s)
	}
}

// rbuf is the reader paired with wbuf. It latches the first error so callers
// can check once at the end.
type rbuf struct {
	b   []byte
	off int
	err error
}

func (r *rbuf) fail() {
	if r.err == nil {
		r.err = errors.New("engine: truncated wire message")
	}
}

func (r *rbuf) byte() byte {
	if r.err != nil || r.off >= len(r.b) {
		r.fail()
		return 0
	}
	v := r.b[r.off]
	r.off++
	return v
}

func (r *rbuf) u() uint64 {
	if r.err != nil {
		return 0
	}
	v, n := binary.Uvarint(r.b[r.off:])
	if n <= 0 {
		r.fail()
		return 0
	}
	r.off += n
	return v
}

func (r *rbuf) n() int64 { return int64(r.u()) }

func (r *rbuf) s() string {
	if r.err != nil {
		return ""
	}
	ln := r.u()
	if r.err != nil || ln > uint64(len(r.b)-r.off) {
		r.fail()
		return ""
	}
	v := string(r.b[r.off : r.off+int(ln)])
	r.off += int(ln)
	return v
}

func (r *rbuf) raw(n int) []byte {
	if r.err != nil || n < 0 || n > len(r.b)-r.off {
		r.fail()
		return nil
	}
	v := r.b[r.off : r.off+n]
	r.off += n
	return v
}

func (r *rbuf) id() hashid.ID {
	p := r.raw(8)
	if r.err != nil {
		return 0
	}
	return hashid.ID(binary.LittleEndian.Uint64(p))
}

func (r *rbuf) sum() [32]byte {
	var out [32]byte
	p := r.raw(32)
	if r.err == nil {
		copy(out[:], p)
	}
	return out
}

func (r *rbuf) span() plan.Span { return plan.Span{Start: r.n(), Len: r.n()} }

func (r *rbuf) spans() []plan.Span {
	cnt := r.u()
	if r.err != nil || cnt > uint64(len(r.b)-r.off) {
		r.fail()
		return nil
	}
	out := make([]plan.Span, 0, cnt)
	for i := uint64(0); i < cnt; i++ {
		out = append(out, r.span())
	}
	return out
}

// encodeMessage serialises m. cands is the candidate list of a resolve
// request; a resolve *reply* encodes each run's source as an index into it,
// which keeps a run down to four varints.
func encodeMessage(m *Message, cands []string) ([]byte, error) {
	w := &wbuf{}
	switch m.Kind {
	case KindInventory:
		if m.Inventory == nil {
			// Empty request: "send me your inventory".
			w.byte(tagInventoryReq)
			break
		}
		w.byte(tagInventoryRep)
		w.s(m.Inventory.Err)
		w.s(m.Inventory.Root)
		w.u(uint64(len(m.Inventory.Files)))
		for _, f := range m.Inventory.Files {
			w.s(f.Path)
			w.n(f.Size)
			w.sum(f.Sum)
			w.n(f.ModUnix)
		}
	case KindResolve:
		if m.Resolve != nil {
			w.byte(tagResolveReq)
			w.n(int64(m.Resolve.Level))
			w.byte(boolByte(m.Resolve.Spec.Fixed))
			w.n(m.Resolve.Spec.Avg)
			w.u(uint64(len(m.Resolve.Candidates)))
			for _, c := range m.Resolve.Candidates {
				w.s(c)
			}
			w.u(uint64(len(m.Resolve.IDs)))
			for _, id := range m.Resolve.IDs {
				w.id(id)
			}
			break
		}
		if m.Runs == nil {
			return nil, fmt.Errorf("engine: %s message has neither request nor reply", m.Kind)
		}
		w.byte(tagResolveRep)
		w.s(m.Error)
		w.u(uint64(len(m.Runs.Runs)))
		for _, run := range m.Runs.Runs {
			w.n(int64(run.Index))
			w.n(int64(run.Count))
			w.u(uint64(sourceIndex(run.Src, cands)))
			w.n(run.Off)
		}
	case KindStage:
		if m.Stage != nil {
			w.byte(tagStageReq)
			w.s(m.Stage.Target)
			w.n(m.Stage.Size)
			w.sum(parseSum(m.Stage.SumHex))
			w.u(uint64(len(m.Stage.Pieces)))
			for _, pc := range m.Stage.Pieces {
				if pc.Kind == plan.Reuse {
					w.byte(1)
					w.n(pc.Start)
					w.n(pc.Len)
					w.n(int64(pc.Level))
					w.n(pc.SrcOff)
					w.s(pc.SrcPath)
					continue
				}
				w.byte(0)
				w.n(pc.Start)
				w.n(pc.Len)
			}
			break
		}
		if m.StageReply == nil {
			return nil, fmt.Errorf("engine: %s message has neither request nor reply", m.Kind)
		}
		sr := m.StageReply
		w.byte(tagStageRep)
		w.s(sr.Err)
		w.s(sr.StageID)
		w.spans(sr.Have)
		w.spans(sr.ReuseOK)
		w.spans(sr.Missing)
		w.byte(boolByte(sr.Reset))
	case KindData:
		if m.Data != nil {
			w.byte(tagDataReq)
			w.s(m.Data.Target)
			w.sum(parseSum(m.Data.SumHex))
			w.n(m.Data.Start)
			w.u(uint64(len(m.Data.Bytes)))
			w.raw(m.Data.Bytes)
			break
		}
		if m.Ack == nil {
			return nil, fmt.Errorf("engine: %s message has neither request nor reply", m.Kind)
		}
		w.byte(tagDataRep)
		w.s(m.Ack.Err)
		w.byte(boolByte(m.Ack.OK))
	case KindCommit:
		if m.Commit != nil {
			w.byte(tagCommitReq)
			w.u(uint64(len(m.Commit.Files)))
			for _, f := range m.Commit.Files {
				w.s(f.Target)
				w.sum(parseSum(f.SumHex))
			}
			break
		}
		if m.CommitDone == nil {
			return nil, fmt.Errorf("engine: %s message has neither request nor reply", m.Kind)
		}
		cr := m.CommitDone
		w.byte(tagCommitRep)
		w.s(cr.Err)
		w.u(uint64(len(cr.Files)))
		for _, f := range cr.Files {
			w.s(f.Target)
			w.byte(boolByte(f.OK))
			w.sum(parseSum(f.SumHex))
			w.s(f.Err)
		}
	case KindDelete:
		if m.Delete != nil {
			w.byte(tagDeleteReq)
			w.u(uint64(len(m.Delete.Keep)))
			for _, p := range m.Delete.Keep {
				w.s(p)
			}
			break
		}
		if m.DeleteDone == nil {
			return nil, fmt.Errorf("engine: %s message has neither request nor reply", m.Kind)
		}
		dr := m.DeleteDone
		w.byte(tagDeleteRep)
		w.s(dr.Err)
		w.u(uint64(len(dr.Removed)))
		for _, p := range dr.Removed {
			w.s(p)
		}
	default:
		return nil, fmt.Errorf("engine: unknown message kind %q", m.Kind)
	}
	return w.b, nil
}

// decodeMessage parses a wire message. cands resolves a resolve reply's
// source indexes back into relative paths.
func decodeMessage(b []byte, cands []string) (*Message, error) {
	r := &rbuf{b: b}
	tag := r.byte()
	m := &Message{}
	switch tag {
	case tagInventoryReq:
		m.Kind = KindInventory
	case tagInventoryRep:
		m.Kind = KindInventory
		inv := &Inventory{Err: r.s(), Root: r.s()}
		n := r.u()
		if r.err != nil || n > uint64(len(r.b)-r.off) {
			return nil, errors.New("engine: truncated inventory")
		}
		inv.Files = make([]FileIndex, 0, n)
		for i := uint64(0); i < n; i++ {
			f := FileIndex{Path: r.s(), Size: r.n()}
			f.Sum = r.sum()
			f.ModUnix = r.n()
			inv.Files = append(inv.Files, f)
		}
		m.Inventory = inv
	case tagResolveReq:
		m.Kind = KindResolve
		req := &plan.Request{}
		req.Level = int(r.n())
		req.Spec.Fixed = r.byte() == 1
		req.Spec.Avg = r.n()
		cnt := r.u()
		if r.err != nil || cnt > uint64(len(r.b)-r.off) {
			return nil, errors.New("engine: truncated resolve request")
		}
		req.Candidates = make([]string, 0, cnt)
		for i := uint64(0); i < cnt; i++ {
			req.Candidates = append(req.Candidates, r.s())
		}
		idn := r.u()
		if r.err != nil || idn > uint64((len(r.b)-r.off)/8) {
			return nil, errors.New("engine: truncated id list")
		}
		req.IDs = make([]hashid.ID, 0, idn)
		for i := uint64(0); i < idn; i++ {
			req.IDs = append(req.IDs, r.id())
		}
		if r.err != nil {
			return nil, r.err
		}
		m.Resolve = req
	case tagResolveRep:
		m.Kind = KindResolve
		m.Error = r.s()
		cnt := r.u()
		if r.err != nil || cnt > uint64(len(r.b)-r.off) {
			return nil, errors.New("engine: truncated resolve reply")
		}
		rep := &plan.Reply{Runs: make([]plan.Run, 0, cnt)}
		for i := uint64(0); i < cnt; i++ {
			run := plan.Run{
				Index: uint32(r.n()),
				Count: uint32(r.n()),
			}
			si := r.u()
			run.Off = r.n()
			if si < uint64(len(cands)) {
				run.Src = cands[si]
			} else if si != uint64(len(cands)) {
				return nil, errors.New("engine: resolve reply has bad source index")
			}
			rep.Runs = append(rep.Runs, run)
		}
		if r.err != nil {
			return nil, r.err
		}
		m.Runs = rep
	case tagStageReq:
		m.Kind = KindStage
		st := &StageRequest{}
		st.Target = r.s()
		st.Size = r.n()
		st.SumHex = hexSum(r.sum())
		cnt := r.u()
		if r.err != nil || cnt > uint64(len(r.b)-r.off) {
			return nil, errors.New("engine: truncated stage request")
		}
		st.Pieces = make([]plan.Piece, 0, cnt)
		for i := uint64(0); i < cnt; i++ {
			kind := r.byte()
			pc := plan.Piece{Start: r.n(), Len: r.n()}
			if kind == 1 {
				pc.Kind = plan.Reuse
				pc.Level = int(r.n())
				pc.SrcOff = r.n()
				pc.SrcPath = r.s()
			} else {
				pc.Kind = plan.New
			}
			st.Pieces = append(st.Pieces, pc)
		}
		if r.err != nil {
			return nil, r.err
		}
		m.Stage = st
	case tagStageRep:
		m.Kind = KindStage
		sr := &StageReply{}
		sr.Err = r.s()
		sr.StageID = r.s()
		sr.Have = r.spans()
		sr.ReuseOK = r.spans()
		sr.Missing = r.spans()
		sr.Reset = r.byte() == 1
		if r.err != nil {
			return nil, r.err
		}
		m.StageReply = sr
	case tagDataReq:
		m.Kind = KindData
		d := &DataMessage{}
		d.Target = r.s()
		d.SumHex = hexSum(r.sum())
		d.Start = r.n()
		n := r.u()
		if r.err != nil || n > uint64(len(r.b)-r.off) {
			return nil, errors.New("engine: truncated data message")
		}
		d.Bytes = r.raw(int(n))
		if r.err != nil {
			return nil, r.err
		}
		m.Data = d
	case tagDataRep:
		m.Kind = KindData
		m.Ack = &Ack{Err: r.s(), OK: r.byte() == 1}
		if r.err != nil {
			return nil, r.err
		}
	case tagCommitReq:
		m.Kind = KindCommit
		cr := &CommitRequest{}
		cnt := r.u()
		if r.err != nil || cnt > uint64(len(r.b)-r.off) {
			return nil, errors.New("engine: truncated commit request")
		}
		cr.Files = make([]CommitFile, 0, cnt)
		for i := uint64(0); i < cnt; i++ {
			cr.Files = append(cr.Files, CommitFile{Target: r.s(), SumHex: hexSum(r.sum())})
		}
		if r.err != nil {
			return nil, r.err
		}
		m.Commit = cr
	case tagCommitRep:
		m.Kind = KindCommit
		cr := &CommitReply{Err: r.s()}
		cnt := r.u()
		if r.err != nil || cnt > uint64(len(r.b)-r.off) {
			return nil, errors.New("engine: truncated commit reply")
		}
		cr.Files = make([]CommitResult, 0, cnt)
		for i := uint64(0); i < cnt; i++ {
			cr.Files = append(cr.Files, CommitResult{Target: r.s(), OK: r.byte() == 1, SumHex: hexSum(r.sum()), Err: r.s()})
		}
		if r.err != nil {
			return nil, r.err
		}
		m.CommitDone = cr
	case tagDeleteReq:
		m.Kind = KindDelete
		dr := &DeleteRequest{}
		cnt := r.u()
		if r.err != nil || cnt > uint64(len(r.b)-r.off) {
			return nil, errors.New("engine: truncated delete request")
		}
		dr.Keep = make([]string, 0, cnt)
		for i := uint64(0); i < cnt; i++ {
			dr.Keep = append(dr.Keep, r.s())
		}
		if r.err != nil {
			return nil, r.err
		}
		m.Delete = dr
	case tagDeleteRep:
		m.Kind = KindDelete
		dr := &DeleteReply{Err: r.s()}
		cnt := r.u()
		if r.err != nil || cnt > uint64(len(r.b)-r.off) {
			return nil, errors.New("engine: truncated delete reply")
		}
		dr.Removed = make([]string, 0, cnt)
		for i := uint64(0); i < cnt; i++ {
			dr.Removed = append(dr.Removed, r.s())
		}
		if r.err != nil {
			return nil, r.err
		}
		m.DeleteDone = dr
	default:
		return nil, fmt.Errorf("engine: unknown wire tag %d", tag)
	}
	if r.off != len(r.b) {
		return nil, fmt.Errorf("engine: %d trailing wire bytes", len(r.b)-r.off)
	}
	return m, nil
}

func boolByte(v bool) byte {
	if v {
		return 1
	}
	return 0
}

// sourceIndex maps a relative path to its position in the candidate list. When
// the path is not a candidate the sentinel len(cands) is returned; the decoder
// treats that as an empty source (a malformed reply cannot name another file).
func sourceIndex(src string, cands []string) int {
	for i, c := range cands {
		if c == src {
			return i
		}
	}
	return len(cands)
}
