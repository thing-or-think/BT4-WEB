package tcp

import (
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/schollz/croc/v11/src/comm"
	log "github.com/schollz/croc/v11/src/logger"
)

const (
	// MultiMasterPrefix registers a connection as the master of a multi-peer hub room.
	MultiMasterPrefix = "multi:master:"
	// MultiSlavePrefix registers a connection as a slave in a multi-peer hub room.
	MultiSlavePrefix = "multi:slave:"

	// Multi-room frame event types carried in the 5-byte header:
	// [1-byte event][4-byte big-endian slaveID][payload...].
	MultiEventJoin  byte = 1 // Relay -> Master: slave joined (empty payload)
	MultiEventData  byte = 2 // Bidirectional payload (slaveID=0 from Master broadcasts to all slaves)
	MultiEventLeave byte = 3 // Relay -> Master: slave disconnected (empty payload)
	MultiEventKick  byte = 4 // Master -> Relay: disconnect slaveID
	MultiEventPing  byte = 5 // Master -> Relay: keepalive ping
	MultiEventPong  byte = 6 // Relay -> Master: keepalive pong

	multiFrameHeaderSize = 5

	// DefaultMaxSlavesPerRoom bounds how many concurrent slaves may attach to one multi-room.
	DefaultMaxSlavesPerRoom = 64

	// maxMultiFramePayload bounds individual control frames forwarded through a multi-room.
	maxMultiFramePayload = 64 * 1024
)

// ErrRoomNotReady is returned when a slave tries to join a multi-room whose master is not connected yet.
var ErrRoomNotReady = errors.New("relay room not ready")

// ParseMultiRoom parses a multi-peer room identifier.
func ParseMultiRoom(room string) (role string, roomID string, ok bool) {
	if id, found := strings.CutPrefix(room, MultiMasterPrefix); found && id != "" {
		return "master", id, true
	}
	if id, found := strings.CutPrefix(room, MultiSlavePrefix); found && id != "" {
		return "slave", id, true
	}
	return "", "", false
}

// isMultiRoom reports whether room uses the multi-peer hub protocol.
func isMultiRoom(room string) bool {
	_, _, ok := ParseMultiRoom(room)
	return ok
}

// EncodeMultiFrame encodes a framed multi-room message for the Master <-> Relay link.
func EncodeMultiFrame(event byte, slaveID uint32, payload []byte) []byte {
	frame := make([]byte, multiFrameHeaderSize+len(payload))
	frame[0] = event
	binary.BigEndian.PutUint32(frame[1:5], slaveID)
	copy(frame[multiFrameHeaderSize:], payload)
	return frame
}

// DecodeMultiFrame decodes a framed multi-room message from the Master <-> Relay link.
func DecodeMultiFrame(frame []byte) (event byte, slaveID uint32, payload []byte, err error) {
	if len(frame) < multiFrameHeaderSize {
		return 0, 0, nil, fmt.Errorf("multi-room frame too short: %d bytes", len(frame))
	}
	event = frame[0]
	slaveID = binary.BigEndian.Uint32(frame[1:5])
	payload = frame[multiFrameHeaderSize:]
	return event, slaveID, payload, nil
}

type multiSlave struct {
	id     uint32
	conn   *comm.Comm
	sendMu sync.Mutex
}

func (ms *multiSlave) send(payload []byte) error {
	ms.sendMu.Lock()
	defer ms.sendMu.Unlock()
	return ms.conn.Send(payload)
}

type multiRoom struct {
	id          string
	master      *comm.Comm
	masterMu    sync.Mutex
	slavesMu    sync.Mutex
	nextSlaveID uint32
	slaves      map[uint32]*multiSlave
	closed      bool
	opened      time.Time
}

func (mr *multiRoom) sendToMaster(frame []byte) error {
	mr.masterMu.Lock()
	defer mr.masterMu.Unlock()
	return mr.master.Send(frame)
}

func (mr *multiRoom) addSlave(c *comm.Comm, maxSlaves int) (*multiSlave, bool) {
	mr.slavesMu.Lock()
	defer mr.slavesMu.Unlock()
	if mr.closed || len(mr.slaves) >= maxSlaves {
		return nil, false
	}
	mr.nextSlaveID++
	if mr.nextSlaveID == 0 {
		mr.nextSlaveID = 1
	}
	ms := &multiSlave{
		id:   mr.nextSlaveID,
		conn: c,
	}
	mr.slaves[ms.id] = ms
	return ms, true
}

func (mr *multiRoom) removeSlave(id uint32) (*multiSlave, bool) {
	mr.slavesMu.Lock()
	defer mr.slavesMu.Unlock()
	ms, ok := mr.slaves[id]
	if ok {
		delete(mr.slaves, id)
	}
	return ms, ok
}

func (mr *multiRoom) getSlave(id uint32) (*multiSlave, bool) {
	mr.slavesMu.Lock()
	defer mr.slavesMu.Unlock()
	ms, ok := mr.slaves[id]
	return ms, ok
}

func (mr *multiRoom) snapshotSlaves() []*multiSlave {
	mr.slavesMu.Lock()
	defer mr.slavesMu.Unlock()
	out := make([]*multiSlave, 0, len(mr.slaves))
	for _, ms := range mr.slaves {
		out = append(out, ms)
	}
	return out
}

func (mr *multiRoom) closeAll() {
	mr.slavesMu.Lock()
	if mr.closed {
		mr.slavesMu.Unlock()
		return
	}
	mr.closed = true
	slaves := make([]*multiSlave, 0, len(mr.slaves))
	for _, ms := range mr.slaves {
		slaves = append(slaves, ms)
	}
	clear(mr.slaves)
	mr.slavesMu.Unlock()

	for _, ms := range slaves {
		ms.conn.Close()
	}
	if mr.master != nil {
		mr.master.Close()
	}
}

type multiRoomMap struct {
	rooms map[string]*multiRoom
	sync.Mutex
}

func (s *server) createMultiRoom(roomID string, master *comm.Comm) (*multiRoom, bool) {
	s.multiRooms.Lock()
	defer s.multiRooms.Unlock()
	if s.multiRooms.rooms == nil {
		s.multiRooms.rooms = make(map[string]*multiRoom)
	}
	if _, exists := s.multiRooms.rooms[roomID]; exists {
		return nil, false
	}
	if s.maxRoomsOpen > 0 && len(s.multiRooms.rooms) >= s.maxRoomsOpen {
		return nil, false
	}
	mr := &multiRoom{
		id:     roomID,
		master: master,
		slaves: make(map[uint32]*multiSlave),
		opened: time.Now(),
	}
	s.multiRooms.rooms[roomID] = mr
	return mr, true
}

func (s *server) getMultiRoom(roomID string) (*multiRoom, bool) {
	s.multiRooms.Lock()
	defer s.multiRooms.Unlock()
	mr, ok := s.multiRooms.rooms[roomID]
	return mr, ok
}

func (s *server) deleteMultiRoom(roomID string, expected *multiRoom) {
	s.multiRooms.Lock()
	mr, ok := s.multiRooms.rooms[roomID]
	if ok && (expected == nil || mr == expected) {
		delete(s.multiRooms.rooms, roomID)
	} else {
		mr = nil
	}
	s.multiRooms.Unlock()

	if mr != nil {
		mr.closeAll()
	}
}

func (s *server) deleteAllMultiRooms() {
	s.multiRooms.Lock()
	rooms := make([]*multiRoom, 0, len(s.multiRooms.rooms))
	for _, mr := range s.multiRooms.rooms {
		rooms = append(rooms, mr)
	}
	clear(s.multiRooms.rooms)
	s.multiRooms.Unlock()

	for _, mr := range rooms {
		mr.closeAll()
	}
}

func (s *server) handleMultiRoom(c *comm.Comm, role, roomID string, sendAdmission func(string) error) error {
	switch role {
	case "master":
		return s.handleMultiMaster(c, roomID, sendAdmission)
	case "slave":
		return s.handleMultiSlave(c, roomID, sendAdmission)
	default:
		return fmt.Errorf("invalid multi-room role %q", role)
	}
}

func (s *server) handleMultiMaster(c *comm.Comm, roomID string, sendAdmission func(string) error) error {
	mr, ok := s.createMultiRoom(roomID, c)
	if !ok {
		if err := sendAdmission("room full"); err != nil {
			return err
		}
		return errors.New("multi-room already has a master or relay at capacity")
	}
	defer s.deleteMultiRoom(roomID, mr)

	if err := sendAdmission("ok"); err != nil {
		return err
	}
	log.Debug("multi-room master admitted")

	for {
		frame, err := c.Receive()
		if err != nil {
			return nil
		}
		if len(frame) > multiFrameHeaderSize+maxMultiFramePayload {
			return errors.New("multi-room master frame too large")
		}
		event, slaveID, payload, err := DecodeMultiFrame(frame)
		if err != nil {
			return err
		}
		switch event {
		case MultiEventPing:
			if err := mr.sendToMaster(EncodeMultiFrame(MultiEventPong, 0, nil)); err != nil {
				return nil
			}
		case MultiEventKick:
			if ms, removed := mr.removeSlave(slaveID); removed {
				ms.conn.Close()
			}
		case MultiEventData:
			if slaveID == 0 {
				// Broadcast payload to every attached slave.
				for _, ms := range mr.snapshotSlaves() {
					if err := ms.send(payload); err != nil {
						ms.conn.Close()
					}
				}
			} else if ms, exists := mr.getSlave(slaveID); exists {
				if err := ms.send(payload); err != nil {
					ms.conn.Close()
				}
			}
		}
	}
}

func (s *server) handleMultiSlave(c *comm.Comm, roomID string, sendAdmission func(string) error) error {
	mr, ok := s.getMultiRoom(roomID)
	if !ok {
		if err := sendAdmission("room not ready"); err != nil {
			return err
		}
		return ErrRoomNotReady
	}

	maxSlaves := s.maxSlavesPerRoom
	if maxSlaves <= 0 {
		maxSlaves = DefaultMaxSlavesPerRoom
	}
	ms, admitted := mr.addSlave(c, maxSlaves)
	if !admitted {
		if err := sendAdmission("room full"); err != nil {
			return err
		}
		return errors.New("multi-room full")
	}
	defer func() {
		if _, removed := mr.removeSlave(ms.id); removed {
			_ = mr.sendToMaster(EncodeMultiFrame(MultiEventLeave, ms.id, nil))
		}
		c.Close()
	}()

	if err := sendAdmission("ok"); err != nil {
		return err
	}
	if s.roomPaired != nil {
		s.roomPaired()
	}
	log.Debugf("multi-room slave %d admitted", ms.id)

	if err := mr.sendToMaster(EncodeMultiFrame(MultiEventJoin, ms.id, nil)); err != nil {
		return err
	}

	for {
		payload, err := c.Receive()
		if err != nil {
			return nil
		}
		if len(payload) > maxMultiFramePayload {
			return errors.New("multi-room slave payload too large")
		}
		if err := mr.sendToMaster(EncodeMultiFrame(MultiEventData, ms.id, payload)); err != nil {
			return nil
		}
	}
}
