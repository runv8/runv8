package egress

// The Host of a sandbox's app task accepts the Pod's requests itself. The Manager keeps the
// Front's listening socket to the end; on the road, once the Host has said it reads it, it
// passes the Host a copy, and pauses its own accepting once the Host says it accepts. Which task a
// request the Host accepted runs on, and whether it runs, is said apart, by the words the Host
// reads (internal/adapters/hostlink/grant), whose descriptor goes first on the road: an app that ends, or another
// task of the same Host and owner, leaves the socket where it is.
//
// Each Front whose socket was passed has one record, in one of four states:
//
//	own      no Host has a copy: the Front accepts
//	passing  the Host may have one: the Front accepts too
//	host     the Front leaves the accepting to the Host
//	closing  the Front is ending: the socket is never passed or resumed again
//
// Only the sandbox's goroutine (run) changes the state; what happens is recorded in marks, which
// are never taken back. The Front accepts again once the Host is banned or says that it holds
// nothing of the socket. That the Host holds nothing is known only from that word, "closed", or
// from the proof of its exit: a lost road, a failed stream and a ban are no such proof.
//
// The record is there before the first copy of the socket is made. Only the sandbox's goroutine
// releases it, having closed the copy it made, so a Front's end waits for that copy too.
//
// The Host's answers, "listening" and "closed", are waited for without a time of their own: a
// Host that does not run its road does not answer its client's Check either, and is ended.

import (
	"context"
	"encoding/binary"
	"errors"
	"os"

	"github.com/runv8/runv8/internal/adapters/hostlink/grant"
	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
)

// FrontSocket is the listening socket of a sandbox's Front.
type FrontSocket interface {
	// Dup returns a new descriptor of the socket.
	Dup() (*os.File, error)
	// Pause stops the Front's own accepting, and returns once no accept of the Front is under
	// way: it waits, so it is called with no lock held. An error is that the Front does not
	// accept as asked: closed, failed, or a listener it cannot stop, which fails the socket.
	// Resume takes the accepting up again.
	Pause() error
	Resume()
	// Fail ends the Front's accepting for good. The Front's end has been told (FrontEnding)
	// when it returns. A Pause or a Resume that fails the socket tells it too, so none of the
	// three is called with a lock held.
	Fail(err error)
	// End forbids further copies: from then on Dup fails and Ended reports true.
	End()
	Ended() bool
}

const (
	// The Manager passes the words of the Host, once, before any socket.
	roadGrants = 'G'
	// The Manager passes the socket under a number of its own, with the word that names the
	// task, whose tasks the word's numbers are and the Pod's sandbox, which the Host's records
	// name, and the Host says that it accepts on it.
	// The Manager takes it back, and what is left on it is cut. The Host says once, for each
	// number, that it holds nothing of it: it did not take it, it could not accept on it, or
	// it was asked to (the argument).
	roadListen    = 'L'
	roadListening = 'l'
	roadUnlisten  = 'U'
	roadClosed    = 'c'
)

// The argument of "closed": why the Host holds nothing of the socket.
const (
	closedRefused byte = iota
	closedFailed
	closedAsked
)

// errHostSocket fails a Front's socket that a Host could not accept on.
var errHostSocket = errors.New("the Host could not accept on the socket")

// roadOpener is a Host's client, which makes its road once, fails with it, and has the table of
// words the Host reads.
type roadOpener = interface {
	OpenRoad() (*os.File, error)
	// RoadLost fails the client, which bans it. On a client being closed it does nothing,
	// and the Close bans it.
	RoadLost(cause error)
	Grants() (*grant.Table, error)
	// Banned is closed once the Host's words are taken back for good.
	Banned() <-chan struct{}
}

// banned is whether a Host has been banned.
func banned(host roadOpener) bool {
	select {
	case <-host.Banned():
		return true
	default:
		return false
	}
}

type wantedFront struct {
	// run is the Front's, spawn the Host's.
	run, spawn string
	key        hostproto.TaskKey
	host       roadOpener
	// slot is the word of the Host's table that names the task.
	slot int
}

type socketState uint8

const (
	socketOwn socketState = iota
	socketPassing
	socketHost
	socketClosing
)

// frontRecord is one Front's socket. Its fields below socket are changed under Egress.mu; the
// state and what the passing is, by the sandbox's goroutine alone.
type frontRecord struct {
	sandbox, run string
	socket       FrontSocket
	// refused has the Hosts, by spawn ID, that did not take the socket.
	refused map[string]bool
	// ending is that the Front is ending; released is closed once, when no Host has its
	// socket any more.
	ending   bool
	released chan struct{}

	state socketState
	// The passing, from "listen" until the state is own again: its number, which is void from
	// then on, the Host and its road.
	number uint64
	spawn  string
	road   *road
	// The passing's marks: the Host accepts; the proof of its exit; its "closed", with why.
	listening, exited, closed bool
	why                       byte
}

type fronts struct {
	// All under Egress.mu.
	wanted map[string]wantedFront
	// running has the sandboxes a goroutine settles (run): true while there is something new.
	running map[string]bool
	// records has the sandboxes whose Front's socket has been copied for a Host, or is about to
	// be, and whose Front has not ended; numbers the passings under way.
	records map[string]*frontRecord
	numbers map[uint64]*frontRecord
	last    uint64
}

func newFronts() *fronts {
	return &fronts{
		wanted:  make(map[string]wantedFront),
		running: make(map[string]bool),
		records: make(map[string]*frontRecord),
		numbers: make(map[uint64]*frontRecord),
	}
}

// Front says which app of the sandbox's Pod, on which Host, the socket of the sandbox's Front is
// for: the one a Host has prepared or runs. runID is that Front's run, spawnID names the Host,
// and slot is the word of the Host's table that names the app's tasks. A nil host says there is
// no such app. It never waits.
func (e *Egress) Front(sandboxID, runID, spawnID string, key hostproto.TaskKey, host roadOpener, slot int) {
	f := e.fronts
	e.mu.Lock()
	defer e.mu.Unlock()
	before, found := f.wanted[sandboxID]
	if host == nil {
		if !found {
			return
		}
		delete(f.wanted, sandboxID)
	} else {
		now := wantedFront{run: runID, spawn: spawnID, key: key, host: host, slot: slot}
		// The same app again is news only while a record has the socket as the Front's own and
		// its Host has not refused it: a copy that could not be made is tried again then.
		if r := f.records[sandboxID]; found && before == now && (r == nil || r.state != socketOwn || r.refused[spawnID]) {
			return
		}
		f.wanted[sandboxID] = now
	}
	e.dirtyLocked(sandboxID)
}

// HostExited is the proof that a Host has exited: it holds no socket. What is wanted of another
// Host stays. It never waits.
func (e *Egress) HostExited(spawnID string) {
	f := e.fronts
	e.mu.Lock()
	for sandbox, want := range f.wanted {
		if want.spawn == spawnID {
			delete(f.wanted, sandbox)
		}
	}
	for sandbox, r := range f.records {
		delete(r.refused, spawnID)
		if r.state != socketOwn && r.spawn == spawnID {
			r.exited = true
			e.dirtyLocked(sandbox)
		}
	}
	e.mu.Unlock()
}

// FrontEnding is the end of a Front's run, told before its listener closes: no copy of its socket
// is made from then on, and the one a Host has is taken back. The channel it returns is closed
// once no Host has the socket; a nil one says that none has it now. It never waits.
func (e *Egress) FrontEnding(sandboxID, runID string) <-chan struct{} {
	f := e.fronts
	// Ahead of the hold below: a passing made before it has a record there, and one asked for
	// after it reads the end.
	if socket, ok := e.config.Front(sandboxID, runID); ok {
		socket.End()
	}
	var released chan struct{}
	e.mu.Lock()
	if r := f.records[sandboxID]; r != nil && r.run == runID {
		r.ending = true
		released = r.released
		e.dirtyLocked(sandboxID)
	}
	e.mu.Unlock()
	return released
}

// watchBan has the sockets that went to a road's Host settled once that Host is banned. A Host's
// client is banned at the latest as it is closed. A road that is lost needs nothing more: lose
// has RoadLost ban the Host, or the Host's client is being closed, which bans it.
func (e *Egress) watchBan(r *road) {
	<-r.host.Banned()
	e.mu.Lock()
	for sandbox, record := range e.fronts.records {
		if record.road == r {
			e.dirtyLocked(sandbox)
		}
	}
	e.mu.Unlock()
}

// dirtyLocked has the sandbox settled again.
func (e *Egress) dirtyLocked(sandboxID string) {
	_, running := e.fronts.running[sandboxID]
	e.fronts.running[sandboxID] = true
	if !running {
		go e.run(sandboxID)
	}
}

// run settles one sandbox until there is nothing new of it. A sandbox has at most one, so its
// messages, a Host's "give it back" and the next one's "take it", keep their order, and a road
// that takes nothing holds up only the sandboxes that write to it.
func (e *Egress) run(sandbox string) {
	for {
		e.mu.Lock()
		if !e.fronts.running[sandbox] {
			delete(e.fronts.running, sandbox)
			e.mu.Unlock()
			return
		}
		e.fronts.running[sandbox] = false
		e.mu.Unlock()
		for e.step(sandbox) {
		}
	}
}

// hostReady takes the Host's word that it reads its road: the sockets wanted for it are offered.
func (e *Egress) hostReady(r *road) {
	e.mu.Lock()
	defer e.mu.Unlock()
	r.ready = true
	for sandbox, want := range e.fronts.wanted {
		if want.host == r.host {
			e.dirtyLocked(sandbox)
		}
	}
}

// step takes the sandbox's next step, for the first mark in this order: the Host's exit, its
// "closed", the Front's end, the Host's ban, its "listening", and from own an offer. It reports
// whether the marks are to be read again.
func (e *Egress) step(sandbox string) bool {
	f := e.fronts
	e.mu.Lock()
	r := f.records[sandbox]
	if r == nil || r.state == socketOwn {
		if r != nil && r.ending {
			e.releaseLocked(r)
			e.mu.Unlock()
			return true
		}
		want, wanted := f.wanted[sandbox]
		e.mu.Unlock()
		if wanted {
			e.offer(sandbox, want)
		}
		return false
	}
	state := r.state
	switch {
	case r.exited:
		e.ownLocked(r)
		e.mu.Unlock()
		if state == socketHost {
			r.socket.Resume()
		}
		return true
	case r.closed:
		// The Host holds nothing. One that was not asked to give the socket back either could
		// not accept on it, which ends the Front, or did not keep it, whatever it says: it is
		// not offered the socket again.
		failed := state != socketClosing && r.why == closedFailed
		if state != socketClosing && !failed {
			r.refused[r.spawn] = true
		}
		e.ownLocked(r)
		e.mu.Unlock()
		switch {
		case failed:
			r.socket.Fail(errHostSocket)
		case state == socketHost:
			r.socket.Resume()
		}
		return true
	case state == socketClosing:
		e.mu.Unlock()
		return false
	case r.ending:
		// "unlisten" follows the "listen" it takes back: one goroutine writes both.
		r.state = socketClosing
		road, number := r.road, r.number
		e.mu.Unlock()
		if err := road.write(roadUnlisten, 0, number, nil); err != nil {
			road.lose(err)
		}
		return true
	case banned(r.road.host):
		if state != socketHost {
			e.mu.Unlock()
			return false
		}
		r.state = socketPassing
		e.mu.Unlock()
		r.socket.Resume()
		return true
	case state == socketPassing && r.listening:
		host := r.road.host
		e.mu.Unlock()
		// Waits for the Front's accept under way. A failure is taken before a ban that
		// came meanwhile.
		if err := r.socket.Pause(); err != nil {
			// The Front's end has marked the record when Fail returns.
			r.socket.Fail(err)
			return true
		}
		if banned(host) {
			r.socket.Resume()
			return true
		}
		// What else happened during the wait is read again in the state this leaves.
		e.mu.Lock()
		r.state = socketHost
		e.mu.Unlock()
		return true
	}
	e.mu.Unlock()
	return false
}

// ownLocked ends a passing.
func (e *Egress) ownLocked(r *frontRecord) {
	delete(e.fronts.numbers, r.number)
	r.state, r.number, r.spawn, r.road = socketOwn, 0, "", nil
	r.listening, r.exited, r.closed, r.why = false, false, false, 0
}

// releaseLocked lets an ending Front go on: no Host has its socket.
func (e *Egress) releaseLocked(r *frontRecord) {
	delete(e.fronts.records, r.sandbox)
	close(r.released)
}

// offer passes the sandbox's socket to the Host of the wanted app, from own. Without a socket, or
// a road the Host reads, the Front keeps accepting, and the next change tries again.
func (e *Egress) offer(sandbox string, want wantedFront) {
	f := e.fronts
	e.mu.Lock()
	road := e.roadLocked(want.host)
	ready := road != nil && road.ready
	e.mu.Unlock()
	// The Host's "ready" has the sandbox settled again.
	if !ready || banned(want.host) {
		return
	}
	socket, ok := e.config.Front(sandbox, want.run)
	if !ok {
		return
	}
	// The record, and with it what a Front's end waits for, is there before the copy is made.
	// A Front that has ended by now gets none.
	e.mu.Lock()
	r := f.records[sandbox]
	if r == nil && !socket.Ended() {
		r = &frontRecord{sandbox: sandbox, run: want.run, socket: socket,
			refused: make(map[string]bool), released: make(chan struct{})}
		f.records[sandbox] = r
	}
	copying := r != nil && r.run == want.run && !r.ending && !r.refused[want.spawn]
	e.mu.Unlock()
	if !copying {
		return
	}
	file, err := socket.Dup()
	if err != nil {
		return
	}
	defer file.Close()
	number := func() uint64 {
		// What the passing rests on is read again in the hold that makes it.
		e.mu.Lock()
		defer e.mu.Unlock()
		if f.wanted[sandbox] != want || e.roads[want.host] != road || !road.ready || banned(want.host) || socket.Ended() || r.ending {
			return 0
		}
		f.last++
		r.state, r.number, r.spawn, r.road = socketPassing, f.last, want.spawn, road
		f.numbers[r.number] = r
		return r.number
	}()
	if number == 0 {
		return
	}
	body := binary.LittleEndian.AppendUint32(nil, uint32(want.slot))
	for _, text := range []string{want.key.Generation.BootID, want.key.Generation.OwnerSession, sandbox} {
		body = binary.LittleEndian.AppendUint16(body, uint16(len(text)))
		body = append(body, text...)
	}
	if err := road.writeMessage(context.Background(), roadListen, 0, number, body, file); err != nil {
		// Nothing of it was sent: a message of the road goes whole or not at all.
		// The road stays, unless it has been given up; the next notice of the app
		// tries again.
		e.mu.Lock()
		e.ownLocked(r)
		e.mu.Unlock()
	}
}

// giveGrants passes the Host its words as the road's first message. A Host that gets none
// refuses every socket.
func (r *road) giveGrants(host roadOpener) {
	table, err := host.Grants()
	if err != nil {
		return
	}
	if err := r.write(roadGrants, 0, 0, table.File()); err != nil {
		r.lose(err)
	}
}

// frontSaid marks the Host's word about a passing, with the argument of its "closed". A word
// about a number that is void marks nothing.
func (e *Egress) frontSaid(road *road, kind, argument byte, number uint64) {
	f := e.fronts
	e.mu.Lock()
	defer e.mu.Unlock()
	r := f.numbers[number]
	if r == nil || r.road != road {
		return
	}
	if kind == roadListening {
		r.listening = true
	} else {
		r.closed, r.why = true, argument
	}
	e.dirtyLocked(r.sandbox)
}
