// Package scheduler implements a gang (all-or-nothing) batch scheduler.
//
// A job group's members are accumulated as reservations and only ever become
// running together; a group either holds zero reservations or is fully
// running. The intermediate state (some members reserved, waiting for the
// rest) is legal but time-limited, and it never survives a scheduling cycle
// that can complete the gang.
//
// All time comes from an injected clock.Clock. The scheduler never calls
// time.Now, never sleeps and never starts a timer.
package scheduler

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"sync"

	"gang-batch-scheduler/clock"
	"gang-batch-scheduler/eventlog"
)

// NanosPerSecond converts between the human-facing reservation limit (whole
// seconds) and the nanosecond clock.
const NanosPerSecond int64 = 1_000_000_000

// Seconds converts whole seconds to the scheduler's internal clock unit.
func Seconds(s int64) int64 { return s * NanosPerSecond }

// unset is the internal sentinel for "no timestamp stored yet".
const unset int64 = math.MinInt64

// Node describes one schedulable node. Names are unique and determine the
// deterministic "first node by name that fits" placement order.
type Node struct {
	Name   string
	CPUs   int
	MemGiB int
}

// Member is one member's resource demand.
type Member struct {
	CPUs   int
	MemGiB int
}

// GroupSpec is the caller's description of a job group.
//
// Credential is a pull credential. It is kept only in memory so that it can
// never leak through the event log, an error value or a String method; after a
// restart it is empty and must be rebound by name with BindCredential.
type GroupSpec struct {
	Name               string
	Priority           int
	Members            []Member
	ReservationSeconds int64
	Credential         string
}

// Status is the externally visible state of a group.
type Status int

const (
	// StatusWaiting means the group is waiting for resources. It may already
	// hold a partial reservation, and it may be inside its post-rollback
	// cooldown, in which case CooldownEnd is in the future.
	StatusWaiting Status = iota
	// StatusRunning means every member is placed and the group is running.
	StatusRunning
	// StatusCompleted means the group finished and released everything.
	StatusCompleted
	// StatusCancelled means the group was cancelled and released everything.
	StatusCancelled
)

func (s Status) String() string {
	switch s {
	case StatusWaiting:
		return "waiting"
	case StatusRunning:
		return "running"
	case StatusCompleted:
		return "completed"
	case StatusCancelled:
		return "cancelled"
	default:
		return fmt.Sprintf("status(%d)", int(s))
	}
}

// GroupInfo is a read-only snapshot of a group's state. It never contains the
// pull credential.
type GroupInfo struct {
	Name           string
	Priority       int
	Status         Status
	Members        int
	HeldMembers    int
	HeldCPUs       int
	HeldMemGiB     int
	CooldownEnd    int64 // absolute unix-ns; 0 when no cooldown is recorded
	FirstReserveAt int64 // absolute unix-ns; 0 when no reservation is held
	RunningSince   int64 // absolute unix-ns; 0 unless running
	SubmittedAt    int64 // absolute unix-ns
}

func (g GroupInfo) String() string {
	return fmt.Sprintf("group %s (priority %d, status %s, members %d, held %d, cooldown_end %d, running_since %d)",
		g.Name, g.Priority, g.Status, g.Members, g.HeldMembers, g.CooldownEnd, g.RunningSince)
}

// NodeInfo is a read-only snapshot of a node's capacity and free resources.
type NodeInfo struct {
	Name           string
	CapacityCPUs   int
	CapacityMemGiB int
	FreeCPUs       int
	FreeMemGiB     int
}

func (n NodeInfo) String() string {
	return fmt.Sprintf("node %s (cpus %d/%d, mem_gib %d/%d)",
		n.Name, n.FreeCPUs, n.CapacityCPUs, n.FreeMemGiB, n.CapacityMemGiB)
}

// Snapshot is a consistent view of the whole scheduler.
type Snapshot struct {
	Nodes  []NodeInfo
	Groups []GroupInfo
}

// Errors callers are expected to inspect with errors.Is.
var (
	ErrDuplicateGroup     = errors.New("scheduler: group name already exists")
	ErrUnsatisfiable      = errors.New("scheduler: member demand can never fit on any node")
	ErrInvalidSpec        = errors.New("scheduler: invalid group specification")
	ErrUnknownGroup       = errors.New("scheduler: unknown group")
	ErrNotRunning         = errors.New("scheduler: group is not running")
	ErrNotActive          = errors.New("scheduler: group has already completed or been cancelled")
	ErrInvalidNode        = errors.New("scheduler: invalid node configuration")
	ErrInvariantViolation = errors.New("scheduler: resource invariant violated")
	ErrClosed             = errors.New("scheduler: scheduler is closed")
)

// Reason strings written to rollback, cancel and complete records.
const (
	ReasonReservationTimeout = "reservation-timeout"
	ReasonCancel             = "cancelled"
	ReasonCompleted          = "completed"
)

// hold is one member's live reservation (or its occupancy while running).
type hold struct {
	member int
	node   *nodeState
	cpus   int
	memGiB int
}

type nodeState struct {
	name     string
	capCPUs  int
	capMem   int
	freeCPUs int
	freeMem  int
}

type groupState struct {
	name     string
	priority int
	seq      int64
	members  []Member
	limit    int64
	cred     string // memory only; never logged

	status         Status
	holds          []*hold // prefix of members, ordered by member index
	firstReserveAt int64
	lastReserveAt  int64
	cooldownEnd    int64
	runningSince   int64
	submittedAt    int64
}

func (g *groupState) heldCounts() (cpus, mem int) {
	for _, h := range g.holds {
		cpus += h.cpus
		mem += h.memGiB
	}
	return cpus, mem
}

func (g *groupState) full() bool {
	return len(g.members) > 0 && len(g.holds) == len(g.members)
}

// Scheduler is the in-process gang scheduler. All exported operations are safe
// for concurrent use; each takes the scheduler lock for its whole duration, so
// a Cancel and a Tick that would turn a group running cannot interleave into a
// partially released state.
type Scheduler struct {
	mu sync.Mutex

	clk clock.Clock
	log *eventlog.Log

	nodes      []*nodeState // sorted by name
	nodeByName map[string]*nodeState
	groups     map[string]*groupState
	seq        int64
	lastTick   int64
	dirty      bool // a mutation happened since the last Tick
	closed     bool
}

// New creates a scheduler over nodes, takes time from clk, and opens (and
// recovers from) the append-only log at logPath. Node capacity is external
// configuration: the caller must supply the same nodes after a restart.
func New(nodes []Node, clk clock.Clock, logPath string) (*Scheduler, error) {
	if clk == nil {
		return nil, fmt.Errorf("%w: nil clock", ErrInvalidNode)
	}
	if len(nodes) == 0 {
		return nil, fmt.Errorf("%w: no nodes", ErrInvalidNode)
	}
	s := &Scheduler{
		clk:        clk,
		nodeByName: make(map[string]*nodeState),
		groups:     make(map[string]*groupState),
		seq:        1,
		lastTick:   unset,
	}
	for _, n := range nodes {
		if n.Name == "" {
			return nil, fmt.Errorf("%w: empty node name", ErrInvalidNode)
		}
		if n.CPUs < 0 || n.MemGiB < 0 {
			return nil, fmt.Errorf("%w: node %s has negative capacity", ErrInvalidNode, n.Name)
		}
		if _, dup := s.nodeByName[n.Name]; dup {
			return nil, fmt.Errorf("%w: duplicate node %s", ErrInvalidNode, n.Name)
		}
		ns := &nodeState{name: n.Name, capCPUs: n.CPUs, capMem: n.MemGiB, freeCPUs: n.CPUs, freeMem: n.MemGiB}
		s.nodes = append(s.nodes, ns)
		s.nodeByName[n.Name] = ns
	}
	sort.Slice(s.nodes, func(i, j int) bool { return s.nodes[i].name < s.nodes[j].name })

	lg, err := eventlog.Open(logPath)
	if err != nil {
		return nil, err
	}
	s.log = lg
	if err := s.recover(); err != nil {
		lg.Close()
		return nil, err
	}
	return s, nil
}

// recover rebuilds all state from the log. Absolute timestamps from the log are
// used as recorded: reservation deadlines come from the first reserve record of
// the current attempt, cooldown ends from the rollback record. Nothing is
// re-timed from the restart moment.
func (s *Scheduler) recover() error {
	var lastEvent int64 = unset
	for _, r := range s.log.Records() {
		if err := s.applyRecord(r); err != nil {
			return err
		}
		switch r.Type {
		case eventlog.TypeReserve, eventlog.TypeRollback, eventlog.TypeRun,
			eventlog.TypeComplete, eventlog.TypeCancel:
			if r.Time > lastEvent {
				lastEvent = r.Time
			}
		}
	}

	// A log torn between a group's last reserve record and its run record
	// describes a group that the online path would already have turned running
	// in the same cycle. Promote it, timestamped at the last reserve.
	for _, g := range s.orderedGroups() {
		if g.status != StatusWaiting || !g.full() {
			continue
		}
		g.status = StatusRunning
		g.runningSince = g.lastReserveAt
		rec := eventlog.Record{Time: g.lastReserveAt, Type: eventlog.TypeRun, Group: g.name}
		if err := s.log.Append(rec); err != nil {
			return err
		}
		if g.lastReserveAt > lastEvent {
			lastEvent = g.lastReserveAt
		}
	}

	// A group whose reservation deadline passed while the process was down has
	// in absolute terms already rolled back at its deadline. Record that, so a
	// later Tick in the same instant does not re-time the cooldown from the
	// restart moment.
	for _, g := range s.orderedGroups() {
		if g.status != StatusWaiting || len(g.holds) == 0 || g.firstReserveAt == unset {
			continue
		}
		deadline := g.firstReserveAt + g.limit
		if deadline > s.clk.Now() {
			continue
		}
		cpus, mem := g.heldCounts()
		cd := deadline + g.limit
		rec := eventlog.Record{
			Time:            deadline,
			Type:            eventlog.TypeRollback,
			Group:           g.name,
			Reason:          ReasonReservationTimeout,
			HeldMembers:     len(g.holds),
			ReleasedCPUs:    cpus,
			ReleasedMemGiB:  mem,
			CooldownEndTime: &cd,
		}
		if err := s.log.Append(rec); err != nil {
			return err
		}
		if err := s.applyRecord(rec); err != nil {
			return err
		}
	}

	// The recovered state is exactly the state the log recorded, so a Tick at
	// the recovery instant is a no-op just as it was in the live process.
	s.lastTick = lastEvent
	s.dirty = false
	return s.verifyLocked()
}

func (s *Scheduler) applyRecord(r eventlog.Record) error {
	switch r.Type {
	case eventlog.TypeSubmit:
		if _, ok := s.groups[r.Group]; ok {
			return fmt.Errorf("%w: duplicate submit for %q", eventlog.ErrCorruptLog, r.Group)
		}
		ms := make([]Member, len(r.Members))
		for i, m := range r.Members {
			ms[i] = Member{CPUs: m.CPUs, MemGiB: m.MemGiB}
		}
		g := &groupState{
			name:           r.Group,
			priority:       r.Priority,
			seq:            r.SubmitSeq,
			members:        ms,
			limit:          Seconds(r.ReservationSeconds),
			status:         StatusWaiting,
			firstReserveAt: unset,
			lastReserveAt:  unset,
			cooldownEnd:    unset,
			runningSince:   unset,
			submittedAt:    r.Time,
		}
		if r.SubmitSeq >= s.seq {
			s.seq = r.SubmitSeq + 1
		}
		s.groups[g.name] = g
		return nil

	case eventlog.TypeReserve:
		g, ok := s.groups[r.Group]
		if !ok {
			return fmt.Errorf("%w: reserve for unknown group %q", eventlog.ErrCorruptLog, r.Group)
		}
		n, ok := s.nodeByName[r.Node]
		if !ok {
			return fmt.Errorf("%w: reserve on unknown node %q", eventlog.ErrCorruptLog, r.Node)
		}
		if g.status != StatusWaiting {
			return fmt.Errorf("%w: reserve for non-waiting group %q", eventlog.ErrCorruptLog, r.Group)
		}
		if r.MemberIndex < 0 || r.MemberIndex >= len(g.members) {
			return fmt.Errorf("%w: member index %d out of range for %q", eventlog.ErrCorruptLog, r.MemberIndex, r.Group)
		}
		for _, h := range g.holds {
			if h.member == r.MemberIndex {
				return fmt.Errorf("%w: member %d of %q reserved twice", eventlog.ErrCorruptLog, r.MemberIndex, r.Group)
			}
		}
		if n.freeCPUs < r.CPUs || n.freeMem < r.MemGiB {
			return fmt.Errorf("%w: reserve exceeds free capacity on %q", eventlog.ErrCorruptLog, n.name)
		}
		n.freeCPUs -= r.CPUs
		n.freeMem -= r.MemGiB
		g.holds = append(g.holds, &hold{member: r.MemberIndex, node: n, cpus: r.CPUs, memGiB: r.MemGiB})
		if len(g.holds) == 1 {
			g.firstReserveAt = r.Time
			g.cooldownEnd = unset // a new attempt ends the previous cooldown
		}
		g.lastReserveAt = r.Time
		sort.Slice(g.holds, func(i, j int) bool { return g.holds[i].member < g.holds[j].member })
		return nil

	case eventlog.TypeRollback:
		g, ok := s.groups[r.Group]
		if !ok {
			return fmt.Errorf("%w: rollback for unknown group %q", eventlog.ErrCorruptLog, r.Group)
		}
		if g.status != StatusWaiting {
			return fmt.Errorf("%w: rollback for non-waiting group %q", eventlog.ErrCorruptLog, r.Group)
		}
		s.releaseHolds(g)
		cd := r.Time + g.limit
		if r.CooldownEndTime != nil {
			cd = *r.CooldownEndTime
		}
		g.cooldownEnd = cd
		g.firstReserveAt = unset
		g.lastReserveAt = unset
		return nil

	case eventlog.TypeRun:
		g, ok := s.groups[r.Group]
		if !ok {
			return fmt.Errorf("%w: run for unknown group %q", eventlog.ErrCorruptLog, r.Group)
		}
		if !g.full() {
			return fmt.Errorf("%w: run for %q without a full reservation", eventlog.ErrCorruptLog, r.Group)
		}
		g.status = StatusRunning
		g.runningSince = r.Time
		return nil

	case eventlog.TypeComplete:
		g, ok := s.groups[r.Group]
		if !ok {
			return fmt.Errorf("%w: complete for unknown group %q", eventlog.ErrCorruptLog, r.Group)
		}
		if g.status != StatusRunning {
			return fmt.Errorf("%w: complete for non-running group %q", eventlog.ErrCorruptLog, r.Group)
		}
		s.releaseHolds(g)
		g.status = StatusCompleted
		g.runningSince = unset
		g.firstReserveAt = unset
		g.lastReserveAt = unset
		return nil

	case eventlog.TypeCancel:
		g, ok := s.groups[r.Group]
		if !ok {
			return fmt.Errorf("%w: cancel for unknown group %q", eventlog.ErrCorruptLog, r.Group)
		}
		if g.status == StatusCompleted || g.status == StatusCancelled {
			return fmt.Errorf("%w: cancel for terminal group %q", eventlog.ErrCorruptLog, r.Group)
		}
		s.releaseHolds(g)
		g.status = StatusCancelled
		g.runningSince = unset
		g.firstReserveAt = unset
		g.lastReserveAt = unset
		g.cooldownEnd = unset
		return nil
	}
	return fmt.Errorf("%w: unknown record type %q", eventlog.ErrCorruptLog, r.Type)
}

func (s *Scheduler) releaseHolds(g *groupState) {
	for _, h := range g.holds {
		h.node.freeCPUs += h.cpus
		h.node.freeMem += h.memGiB
	}
	g.holds = nil
}

func (s *Scheduler) fitsCapacity(m Member) bool {
	for _, n := range s.nodes {
		if n.capCPUs >= m.CPUs && n.capMem >= m.MemGiB {
			return true
		}
	}
	return false
}

// Submit registers a group. It validates everything before touching the log or
// memory, so a failed Submit leaves no trace and appends no record.
func (s *Scheduler) Submit(spec GroupSpec) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if spec.Name == "" {
		return fmt.Errorf("%w: empty group name", ErrInvalidSpec)
	}
	if len(spec.Members) == 0 {
		return fmt.Errorf("%w: group %q has no members", ErrInvalidSpec, spec.Name)
	}
	if spec.ReservationSeconds < 0 {
		return fmt.Errorf("%w: group %q has a negative reservation limit", ErrInvalidSpec, spec.Name)
	}
	if _, exists := s.groups[spec.Name]; exists {
		return fmt.Errorf("%w: %q", ErrDuplicateGroup, spec.Name)
	}
	for i, m := range spec.Members {
		if m.CPUs < 0 || m.MemGiB < 0 {
			return fmt.Errorf("%w: group %q member %d has a negative demand", ErrInvalidSpec, spec.Name, i)
		}
		if !s.fitsCapacity(m) {
			return fmt.Errorf("%w: group %q member %d needs %d cpus / %d GiB and no node can ever hold it",
				ErrUnsatisfiable, spec.Name, i, m.CPUs, m.MemGiB)
		}
	}

	seq := s.seq
	rec := eventlog.Record{
		Time:               s.clk.Now(),
		Type:               eventlog.TypeSubmit,
		Group:              spec.Name,
		Priority:           spec.Priority,
		ReservationSeconds: spec.ReservationSeconds,
		SubmitSeq:          seq,
		Members:            make([]eventlog.Member, len(spec.Members)),
	}
	for i, m := range spec.Members {
		rec.Members[i] = eventlog.Member{CPUs: m.CPUs, MemGiB: m.MemGiB}
	}
	if err := s.log.Append(rec); err != nil {
		return err
	}
	if err := s.applyRecord(rec); err != nil {
		return err
	}
	g := s.groups[spec.Name]
	g.cred = spec.Credential
	s.seq = seq + 1
	s.dirty = true
	return nil
}

// Cancel releases everything a group holds. It works in every live state: a
// waiting group loses its partial reservation, a running group loses all of
// its resources. A group can never be left partially released. Cancelling an
// already completed or cancelled group is rejected with ErrNotActive.
func (s *Scheduler) Cancel(name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	g, ok := s.groups[name]
	if !ok {
		return fmt.Errorf("%w: %q", ErrUnknownGroup, name)
	}
	if g.status == StatusCompleted || g.status == StatusCancelled {
		return fmt.Errorf("%w: %q", ErrNotActive, name)
	}
	cpus, mem := g.heldCounts()
	rec := eventlog.Record{
		Time:           s.clk.Now(),
		Type:           eventlog.TypeCancel,
		Group:          g.name,
		Reason:         ReasonCancel,
		HeldMembers:    len(g.holds),
		ReleasedCPUs:   cpus,
		ReleasedMemGiB: mem,
	}
	if err := s.log.Append(rec); err != nil {
		return err
	}
	if err := s.applyRecord(rec); err != nil {
		return err
	}
	s.groups[name].cred = ""
	s.dirty = true
	return nil
}

// Finish marks a running group completed and releases all its resources.
func (s *Scheduler) Finish(name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	g, ok := s.groups[name]
	if !ok {
		return fmt.Errorf("%w: %q", ErrUnknownGroup, name)
	}
	if g.status != StatusRunning {
		return fmt.Errorf("%w: %q", ErrNotRunning, name)
	}
	cpus, mem := g.heldCounts()
	rec := eventlog.Record{
		Time:           s.clk.Now(),
		Type:           eventlog.TypeComplete,
		Group:          g.name,
		Reason:         ReasonCompleted,
		HeldMembers:    len(g.holds),
		ReleasedCPUs:   cpus,
		ReleasedMemGiB: mem,
	}
	if err := s.log.Append(rec); err != nil {
		return err
	}
	if err := s.applyRecord(rec); err != nil {
		return err
	}
	s.groups[name].cred = ""
	s.dirty = true
	return nil
}

// Tick advances the scheduler by one scheduling cycle at the clock's current
// time. Tick is the only operation that places resources.
//
// The phases are fixed and always run in this order:
//  1. roll back groups whose reservation deadline is reached,
//  2. let cooldowns end (a group whose cooldown end is at or before now is
//     eligible again),
//  3. place waiting groups, highest priority first, submission order within
//     the same priority.
//
// Calling Tick again at the same clock reading with nothing changed in between
// is a no-op: no state changes and no log records. A clock that goes backwards
// is likewise ignored.
func (s *Scheduler) Tick() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	now := s.clk.Now()
	if s.lastTick != unset && (now < s.lastTick || (now == s.lastTick && !s.dirty)) {
		return nil
	}
	if err := s.rollbackExpired(now); err != nil {
		return err
	}
	// Phase 2 needs no mutation: eligibility is derived from the absolute
	// cooldown end recorded at rollback time, which is also exactly what a
	// restart reads back from the log.
	if err := s.placeWaiting(now); err != nil {
		return err
	}
	s.lastTick = now
	s.dirty = false
	return nil
}

func (s *Scheduler) orderedGroups() []*groupState {
	out := make([]*groupState, 0, len(s.groups))
	for _, g := range s.groups {
		out = append(out, g)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].priority != out[j].priority {
			return out[i].priority > out[j].priority
		}
		return out[i].seq < out[j].seq
	})
	return out
}

func (s *Scheduler) rollbackExpired(now int64) error {
	for _, g := range s.orderedGroups() {
		if g.status != StatusWaiting || len(g.holds) == 0 || g.firstReserveAt == unset {
			continue
		}
		if g.firstReserveAt+g.limit > now { // expiry is inclusive: at == now is expired
			continue
		}
		cpus, mem := g.heldCounts()
		cd := now + g.limit
		rec := eventlog.Record{
			Time:            now,
			Type:            eventlog.TypeRollback,
			Group:           g.name,
			Reason:          ReasonReservationTimeout,
			HeldMembers:     len(g.holds),
			ReleasedCPUs:    cpus,
			ReleasedMemGiB:  mem,
			CooldownEndTime: &cd,
		}
		if err := s.log.Append(rec); err != nil {
			return err
		}
		if err := s.applyRecord(rec); err != nil {
			return err
		}
	}
	return nil
}

func (s *Scheduler) placeWaiting(now int64) error {
	for _, g := range s.orderedGroups() {
		if g.status != StatusWaiting || len(g.members) == 0 {
			continue
		}
		if g.cooldownEnd > now {
			continue // cooling groups are skipped without blocking others
		}
		// Once a cooldown has expired its group is fully waiting again; clear
		// the stale end so a restart cannot resurrect it.
		g.cooldownEnd = unset
		for i := len(g.holds); i < len(g.members); i++ {
			m := g.members[i]
			n := s.pickNode(m)
			if n == nil {
				break // stop this group's placement for this cycle
			}
			rec := eventlog.Record{
				Time:        now,
				Type:        eventlog.TypeReserve,
				Group:       g.name,
				MemberIndex: i,
				Node:        n.name,
				CPUs:        m.CPUs,
				MemGiB:      m.MemGiB,
			}
			if err := s.log.Append(rec); err != nil {
				return err
			}
			if err := s.applyRecord(rec); err != nil {
				return err
			}
		}
		if g.full() {
			rec := eventlog.Record{Time: now, Type: eventlog.TypeRun, Group: g.name}
			if err := s.log.Append(rec); err != nil {
				return err
			}
			if err := s.applyRecord(rec); err != nil {
				return err
			}
		}
	}
	return nil
}

// pickNode returns the name-sorted-first node that can still hold m, or nil.
func (s *Scheduler) pickNode(m Member) *nodeState {
	for _, n := range s.nodes {
		if n.freeCPUs >= m.CPUs && n.freeMem >= m.MemGiB {
			return n
		}
	}
	return nil
}

// Group returns a snapshot of one group.
func (s *Scheduler) Group(name string) (GroupInfo, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.groupInfoLocked(name)
}

func (s *Scheduler) groupInfoLocked(name string) (GroupInfo, bool) {
	g, ok := s.groups[name]
	if !ok {
		return GroupInfo{}, false
	}
	gi := GroupInfo{
		Name:        g.name,
		Priority:    g.priority,
		Status:      g.status,
		Members:     len(g.members),
		HeldMembers: len(g.holds),
		SubmittedAt: g.submittedAt,
	}
	if g.cooldownEnd != unset {
		gi.CooldownEnd = g.cooldownEnd
	}
	if g.firstReserveAt != unset {
		gi.FirstReserveAt = g.firstReserveAt
	}
	if g.runningSince != unset {
		gi.RunningSince = g.runningSince
	}
	gi.HeldCPUs, gi.HeldMemGiB = g.heldCounts()
	return gi, true
}

// Node returns a snapshot of one node.
func (s *Scheduler) Node(name string) (NodeInfo, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, ok := s.nodeByName[name]
	if !ok {
		return NodeInfo{}, false
	}
	return nodeInfo(n), true
}

func nodeInfo(n *nodeState) NodeInfo {
	return NodeInfo{
		Name:           n.name,
		CapacityCPUs:   n.capCPUs,
		CapacityMemGiB: n.capMem,
		FreeCPUs:       n.freeCPUs,
		FreeMemGiB:     n.freeMem,
	}
}

// Snapshot returns a consistent copy of all node and group state, with groups
// ordered by name.
func (s *Scheduler) Snapshot() Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := Snapshot{}
	for _, n := range s.nodes {
		snap.Nodes = append(snap.Nodes, nodeInfo(n))
	}
	var groupNames []string
	for name := range s.groups {
		groupNames = append(groupNames, name)
	}
	sort.Strings(groupNames)
	for _, name := range groupNames {
		if gi, ok := s.groupInfoLocked(name); ok {
			snap.Groups = append(snap.Groups, gi)
		}
	}
	return snap
}

// Credential returns the in-memory pull credential for a group. It is empty
// after a restart and after the group finished or was cancelled; callers are
// expected to rebind it with BindCredential using the group name.
func (s *Scheduler) Credential(name string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	g, ok := s.groups[name]
	if !ok {
		return "", false
	}
	return g.cred, true
}

// BindCredential attaches a pull credential to a live group. This is how a
// caller restores credentials after a restart; the value is never persisted.
func (s *Scheduler) BindCredential(name, credential string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	g, ok := s.groups[name]
	if !ok {
		return fmt.Errorf("%w: %q", ErrUnknownGroup, name)
	}
	if g.status == StatusCompleted || g.status == StatusCancelled {
		return fmt.Errorf("%w: %q", ErrNotActive, name)
	}
	g.cred = credential
	return nil
}

// Verify checks the invariant: for every node, free equals capacity minus the
// occupancy of running groups and reservations, and free is never negative.
func (s *Scheduler) Verify() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.verifyLocked()
}

func (s *Scheduler) verifyLocked() error {
	usedCPUs := make(map[string]int)
	usedMem := make(map[string]int)
	for _, g := range s.groups {
		if (g.status == StatusCompleted || g.status == StatusCancelled) && len(g.holds) != 0 {
			return fmt.Errorf("%w: group %q is %s but still holds %d members",
				ErrInvariantViolation, g.name, g.status, len(g.holds))
		}
		if g.status == StatusRunning && !g.full() {
			return fmt.Errorf("%w: group %q runs without a full reservation", ErrInvariantViolation, g.name)
		}
		for i, h := range g.holds {
			if i > 0 && h.member <= g.holds[i-1].member {
				return fmt.Errorf("%w: group %q holds are not ordered by member", ErrInvariantViolation, g.name)
			}
			if h.member < 0 || h.member >= len(g.members) {
				return fmt.Errorf("%w: group %q holds a bad member index", ErrInvariantViolation, g.name)
			}
			if h.cpus != g.members[h.member].CPUs || h.memGiB != g.members[h.member].MemGiB {
				return fmt.Errorf("%w: group %q hold does not match member demand", ErrInvariantViolation, g.name)
			}
			if h.node == nil || s.nodeByName[h.node.name] != h.node {
				return fmt.Errorf("%w: group %q holds an unknown node", ErrInvariantViolation, g.name)
			}
			usedCPUs[h.node.name] += h.cpus
			usedMem[h.node.name] += h.memGiB
		}
	}
	for _, n := range s.nodes {
		if n.freeCPUs < 0 || n.freeMem < 0 {
			return fmt.Errorf("%w: node %q has negative free capacity (%d cpus, %d GiB)",
				ErrInvariantViolation, n.name, n.freeCPUs, n.freeMem)
		}
		if n.freeCPUs != n.capCPUs-usedCPUs[n.name] {
			return fmt.Errorf("%w: node %q free cpus %d, capacity %d, used %d",
				ErrInvariantViolation, n.name, n.freeCPUs, n.capCPUs, usedCPUs[n.name])
		}
		if n.freeMem != n.capMem-usedMem[n.name] {
			return fmt.Errorf("%w: node %q free mem %d, capacity %d, used %d",
				ErrInvariantViolation, n.name, n.freeMem, n.capMem, usedMem[n.name])
		}
	}
	return nil
}

// Records returns all complete log records seen by this handle.
func (s *Scheduler) Records() []eventlog.Record { return s.log.Records() }

// Close closes the log file handle.
func (s *Scheduler) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return s.log.Close()
}
