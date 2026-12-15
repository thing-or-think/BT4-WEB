package tcp

import (
	"bytes"
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

func TestMultiRoomFrameCodec(t *testing.T) {
	role, id, ok := ParseMultiRoom("multi:master:room-abc")
	if !ok || role != "master" || id != "room-abc" {
		t.Fatalf("ParseMultiRoom master = (%q, %q, %v)", role, id, ok)
	}
	role, id, ok = ParseMultiRoom("multi:slave:room-abc")
	if !ok || role != "slave" || id != "room-abc" {
		t.Fatalf("ParseMultiRoom slave = (%q, %q, %v)", role, id, ok)
	}
	if _, _, ok := ParseMultiRoom("regular-room"); ok {
		t.Fatal("ParseMultiRoom should reject regular room")
	}

	frame := EncodeMultiFrame(MultiEventData, 42, []byte("hello"))
	ev, sid, payload, err := DecodeMultiFrame(frame)
	if err != nil {
		t.Fatalf("DecodeMultiFrame: %v", err)
	}
	if ev != MultiEventData || sid != 42 || !bytes.Equal(payload, []byte("hello")) {
		t.Fatalf("decoded = (%d, %d, %q), want (%d, 42, \"hello\")", ev, sid, payload, MultiEventData)
	}
}

func TestMultiRoomMasterMultipleSlaves(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- RunWithListener(ln, "pass123", WithCtx(ctx), WithLogLevel("error"), WithMaxSlavesPerRoom(4))
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	// Slave joining before master must receive ErrRoomNotReady.
	if _, _, _, _, err := ConnectToTCPServerControlContext(ctx, addr, "pass123", MultiSlavePrefix+"group1", 2*time.Second); !errors.Is(err, ErrRoomNotReady) {
		t.Fatalf("slave before master err = %v, want ErrRoomNotReady", err)
	}

	// Master connects and creates the hub room.
	master, _, _, _, err := ConnectToTCPServerControlContext(ctx, addr, "pass123", MultiMasterPrefix+"group1", 2*time.Second)
	if err != nil {
		t.Fatalf("master connect: %v", err)
	}
	defer master.Close()

	// Second master in the same room must be rejected.
	if _, _, _, _, err := ConnectToTCPServerControlContext(ctx, addr, "pass123", MultiMasterPrefix+"group1", 2*time.Second); err == nil {
		t.Fatal("expected second master to be rejected")
	}

	// Ping/Pong keepalive on master link.
	if err := master.Send(EncodeMultiFrame(MultiEventPing, 0, nil)); err != nil {
		t.Fatalf("master ping: %v", err)
	}
	pongFrame, err := master.Receive()
	if err != nil {
		t.Fatalf("master receive pong: %v", err)
	}
	if ev, _, _, err := DecodeMultiFrame(pongFrame); err != nil || ev != MultiEventPong {
		t.Fatalf("got frame (%d, %v), want MultiEventPong", ev, err)
	}

	// Connect 3 slaves simultaneously.
	const numSlaves = 3
	slaves := make([]*struct {
		send func([]byte) error
		recv func() ([]byte, error)
		stop func()
	}, numSlaves)
	slaveIDs := make([]uint32, 0, numSlaves)
	for i := range numSlaves {
		sc, _, _, _, err := ConnectToTCPServerControlContext(ctx, addr, "pass123", MultiSlavePrefix+"group1", 2*time.Second)
		if err != nil {
			t.Fatalf("slave %d connect: %v", i, err)
		}
		defer sc.Close()
		slaves[i] = &struct {
			send func([]byte) error
			recv func() ([]byte, error)
			stop func()
		}{send: sc.Send, recv: sc.Receive, stop: sc.Close}

		joinFrame, err := master.Receive()
		if err != nil {
			t.Fatalf("master receive join %d: %v", i, err)
		}
		ev, sid, _, err := DecodeMultiFrame(joinFrame)
		if err != nil || ev != MultiEventJoin || sid == 0 {
			t.Fatalf("unexpected join frame (%d, %d, %v)", ev, sid, err)
		}
		slaveIDs = append(slaveIDs, sid)
	}

	// Each slave sends a message; master replies directly to that slaveID.
	for i := range numSlaves {
		msg := []byte("from-slave-" + string(rune('1'+i)))
		if err := slaves[i].send(msg); err != nil {
			t.Fatalf("slave %d send: %v", i, err)
		}
		frame, err := master.Receive()
		if err != nil {
			t.Fatalf("master receive data %d: %v", i, err)
		}
		ev, sid, payload, err := DecodeMultiFrame(frame)
		if err != nil || ev != MultiEventData || sid != slaveIDs[i] || !bytes.Equal(payload, msg) {
			t.Fatalf("master got (%d, %d, %q, %v), want (%d, %d, %q)", ev, sid, payload, err, MultiEventData, slaveIDs[i], msg)
		}

		reply := []byte("reply-" + string(rune('1'+i)))
		if err := master.Send(EncodeMultiFrame(MultiEventData, sid, reply)); err != nil {
			t.Fatalf("master reply %d: %v", i, err)
		}
		got, err := slaves[i].recv()
		if err != nil || !bytes.Equal(got, reply) {
			t.Fatalf("slave %d got (%q, %v), want %q", i, got, err, reply)
		}
	}

	// Broadcast from master (slaveID=0) reaches all 3 slaves.
	bcast := []byte("broadcast-all")
	if err := master.Send(EncodeMultiFrame(MultiEventData, 0, bcast)); err != nil {
		t.Fatalf("master broadcast: %v", err)
	}
	for i := range numSlaves {
		got, err := slaves[i].recv()
		if err != nil || !bytes.Equal(got, bcast) {
			t.Fatalf("slave %d broadcast got (%q, %v), want %q", i, got, err, bcast)
		}
	}

	// Closing slave 0 sends MultiEventLeave to master.
	slaves[0].stop()
	leaveFrame, err := master.Receive()
	if err != nil {
		t.Fatalf("master receive leave: %v", err)
	}
	if ev, sid, _, err := DecodeMultiFrame(leaveFrame); err != nil || ev != MultiEventLeave || sid != slaveIDs[0] {
		t.Fatalf("got (%d, %d, %v), want leave for %d", ev, sid, err, slaveIDs[0])
	}
}
