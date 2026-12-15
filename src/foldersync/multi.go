package foldersync

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/schollz/croc/v11/src/codephrase"
	"github.com/schollz/croc/v11/src/comm"
	"github.com/schollz/croc/v11/src/croc"
	"github.com/schollz/croc/v11/src/crypt"
	"github.com/schollz/croc/v11/src/models"
	"github.com/schollz/croc/v11/src/tcp"
	"github.com/schollz/pake/v3"
)

// MasterOptions cấu hình máy Master phục vụ nhiều máy Slave đồng thời.
type MasterOptions struct {
	Dir          string
	Filter       FilterSpec
	Croc         croc.Options // RelayAddress, RelayPassword, RelayPorts, SharedSecret (group code), Transport...
	Reporter     Reporter
	WatchOptions WatchOptions
}

// SlaveOptions cấu hình máy Slave tự động gương (mirror) theo Master bằng 1 lệnh.
type SlaveOptions struct {
	Dir      string
	Checksum bool
	DryRun   bool
	Croc     croc.Options // RelayAddress, RelayPassword, SharedSecret (group code)...
	Decide   func(*Plan) (Decision, error)
	Reporter Reporter
}

type multiAssignPayload struct {
	SubCode string `json:"sub_code"`
}

// multiRoomID dẫn xuất tên phòng hub từ group secret bằng SHA-256 để relay không thấy mã gốc.
func multiRoomID(secret string) string {
	sum := sha256.Sum256([]byte("croc-multi-v1:" + secret))
	return hex.EncodeToString(sum[:16])
}

func resolveHubRelay(ops croc.Options) (address, password string) {
	address = strings.TrimSpace(ops.RelayAddress)
	if address == "" {
		address = strings.TrimSpace(ops.RelayAddress6)
	}
	if address == "" {
		address = models.DEFAULT_RELAY
	}
	password = ops.RelayPassword
	if password == "" {
		password = models.DEFAULT_PASSPHRASE
	}
	return address, password
}

// changeBroadcaster nhận tín hiệu từ 1 Watcher duy nhất của Master và phát tới tất cả Slave.
type changeBroadcaster struct {
	mu   sync.Mutex
	subs map[uint64]chan struct{}
	next uint64
}

func newChangeBroadcaster() *changeBroadcaster {
	return &changeBroadcaster{subs: make(map[uint64]chan struct{})}
}

func (b *changeBroadcaster) subscribe() (uint64, <-chan struct{}) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.next++
	id := b.next
	ch := make(chan struct{}, 1)
	b.subs[id] = ch
	return id, ch
}

func (b *changeBroadcaster) unsubscribe(id uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.subs, id)
}

func (b *changeBroadcaster) broadcast() {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, ch := range b.subs {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func encodeMultiAssignResponse(bBytes, salt, ciphertext []byte) ([]byte, error) {
	if len(bBytes) > 0xffff {
		return nil, errors.New("foldersync: PAKE response too large")
	}
	if len(salt) != 8 {
		return nil, fmt.Errorf("foldersync: unexpected salt length %d", len(salt))
	}
	out := make([]byte, 2+len(bBytes)+len(salt)+len(ciphertext))
	binary.BigEndian.PutUint16(out[0:2], uint16(len(bBytes)))
	copy(out[2:2+len(bBytes)], bBytes)
	copy(out[2+len(bBytes):2+len(bBytes)+8], salt)
	copy(out[2+len(bBytes)+8:], ciphertext)
	return out, nil
}

func decodeMultiAssignResponse(raw []byte) (bBytes, salt, ciphertext []byte, err error) {
	if len(raw) < 2+8 {
		return nil, nil, nil, errors.New("foldersync: invalid master assignment response")
	}
	bLen := int(binary.BigEndian.Uint16(raw[0:2]))
	if len(raw) < 2+bLen+8+1 {
		return nil, nil, nil, errors.New("foldersync: truncated master assignment response")
	}
	bBytes = raw[2 : 2+bLen]
	salt = raw[2+bLen : 2+bLen+8]
	ciphertext = raw[2+bLen+8:]
	return bBytes, salt, ciphertext, nil
}

// RunSyncMaster mở phòng hub multi-peer trên relay, theo dõi Dir bằng 1 Watcher duy nhất
// và phục vụ đồng thời N máy Slave (mỗi Slave có một phiên croc sync watch riêng được
// xác thực PAKE bằng SharedSecret chung).
func RunSyncMaster(ctx context.Context, o MasterOptions) error {
	if ctx == nil {
		ctx = context.Background()
	}
	dir, err := filepath.Abs(o.Dir)
	if err != nil {
		return err
	}
	if info, err := os.Stat(dir); err != nil || !info.IsDir() {
		return fmt.Errorf("%w: %s", ErrNotDirectory, dir)
	}
	secret := strings.TrimSpace(o.Croc.SharedSecret)
	if secret == "" {
		return errors.New("foldersync: master requires a non-empty shared secret")
	}

	watchOpts := o.WatchOptions
	if watchOpts.Filter == nil {
		watchOpts.Filter = NewFilter(o.Filter)
	}
	watcher, err := NewWatcher(ctx, dir, watchOpts)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	defer watcher.Close()

	broadcaster := newChangeBroadcaster()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case _, ok := <-watcher.Changes():
				if !ok {
					return
				}
				broadcaster.broadcast()
			}
		}
	}()

	relayAddr, relayPass := resolveHubRelay(o.Croc)
	hubRoom := tcp.MultiMasterPrefix + multiRoomID(secret)
	var slaveSeq uint64
	var slaveMu sync.Mutex

	spawnSlaveSession := func(slaveID uint32, subCode string) {
		slaveMu.Lock()
		slaveSeq++
		seq := slaveSeq
		slaveMu.Unlock()

		subID, changesCh := broadcaster.subscribe()
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer broadcaster.unsubscribe(subID)
			defer report(o.Reporter, Event{
				Kind:    EventSlaveDisconnected,
				Message: fmt.Sprintf("slave #%d disconnected", seq),
			})

			ops := o.Croc
			ops.RelayPorts = slices.Clone(o.Croc.RelayPorts)
			ops.IsSender = true
			ops.SharedSecret = subCode
			ops.RoomName = ""
			ops.ShowQrCode = false
			ops.DisableClipboard = true
			ops.SendInstructions = func(string, string) string { return "" }

			_, _ = runSyncHostWatchWithChanges(ctx, HostOptions{
				Dir:          dir,
				Filter:       o.Filter,
				Croc:         ops,
				Reporter:     o.Reporter,
				Watch:        true,
				WatchOptions: o.WatchOptions,
			}, changesCh)
		}()
		report(o.Reporter, Event{
			Kind:    EventSlaveConnected,
			Message: fmt.Sprintf("slave #%d connected (hub id %d)", seq, slaveID),
		})
	}

	var backoff time.Duration
	announced := false
	for {
		if ctx.Err() != nil {
			wg.Wait()
			return nil
		}
		conn, _, _, _, err := tcp.ConnectToTCPServerControlContext(ctx, relayAddr, relayPass, hubRoom, 15*time.Second)
		if err != nil {
			if ctx.Err() != nil {
				wg.Wait()
				return nil
			}
			if !announced && !errors.Is(err, tcp.ErrAdmissionLimited) && strings.Contains(strings.ToLower(err.Error()), "bad password") {
				wg.Wait()
				return err
			}
			backoff = nextWatchBackoff(backoff)
			report(o.Reporter, Event{
				Kind:    EventReconnecting,
				Message: fmt.Sprintf("reconnecting in %s after error: %v", backoff, err),
			})
			if !waitWatchBackoff(ctx, backoff) {
				wg.Wait()
				return nil
			}
			continue
		}

		backoff = 0
		if !announced {
			announced = true
			report(o.Reporter, Event{Kind: EventMasterReady, Message: secret})
		} else {
			report(o.Reporter, Event{Kind: EventReconnected})
		}

		serveErr := serveMasterHub(ctx, conn, secret, spawnSlaveSession)
		conn.Close()
		if ctx.Err() != nil {
			wg.Wait()
			return nil
		}
		if serveErr != nil {
			backoff = nextWatchBackoff(backoff)
			report(o.Reporter, Event{
				Kind:    EventReconnecting,
				Message: fmt.Sprintf("reconnecting in %s after error: %v", backoff, serveErr),
			})
			if !waitWatchBackoff(ctx, backoff) {
				wg.Wait()
				return nil
			}
		}
	}
}

func serveMasterHub(
	ctx context.Context,
	conn *comm.Comm,
	secret string,
	onSlaveAssigned func(slaveID uint32, subCode string),
) error {
	stopClose := context.AfterFunc(ctx, conn.Close)
	defer stopClose()

	var sendMu sync.Mutex
	sendFrame := func(frame []byte) error {
		sendMu.Lock()
		defer sendMu.Unlock()
		return conn.Send(frame)
	}

	pingDone := make(chan struct{})
	go func() {
		defer close(pingDone)
		interval := watchKeepaliveInterval
		if interval <= 0 {
			interval = 20 * time.Second
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := sendFrame(tcp.EncodeMultiFrame(tcp.MultiEventPing, 0, nil)); err != nil {
					return
				}
			}
		}
	}()
	defer func() {
		conn.Close()
		<-pingDone
	}()

	handled := make(map[uint32]bool)
	for {
		frame, err := conn.Receive()
		if err != nil {
			return err
		}
		event, slaveID, payload, err := tcp.DecodeMultiFrame(frame)
		if err != nil {
			return err
		}
		switch event {
		case tcp.MultiEventPong, tcp.MultiEventJoin:
			continue
		case tcp.MultiEventLeave:
			delete(handled, slaveID)
		case tcp.MultiEventData:
			if handled[slaveID] {
				continue
			}
			handled[slaveID] = true

			B, err := pake.InitCurve([]byte(secret), 1, "p256")
			if err != nil {
				_ = sendFrame(tcp.EncodeMultiFrame(tcp.MultiEventKick, slaveID, nil))
				continue
			}
			if err := B.Update(payload); err != nil {
				_ = sendFrame(tcp.EncodeMultiFrame(tcp.MultiEventKick, slaveID, nil))
				continue
			}
			sessionKey, err := B.SessionKey()
			if err != nil {
				_ = sendFrame(tcp.EncodeMultiFrame(tcp.MultiEventKick, slaveID, nil))
				continue
			}
			encKey, salt, err := crypt.New(sessionKey, nil)
			if err != nil {
				_ = sendFrame(tcp.EncodeMultiFrame(tcp.MultiEventKick, slaveID, nil))
				continue
			}
			subCode, err := codephrase.Generate()
			if err != nil {
				_ = sendFrame(tcp.EncodeMultiFrame(tcp.MultiEventKick, slaveID, nil))
				continue
			}
			plain, err := json.Marshal(multiAssignPayload{SubCode: subCode})
			if err != nil {
				_ = sendFrame(tcp.EncodeMultiFrame(tcp.MultiEventKick, slaveID, nil))
				continue
			}
			ciphertext, err := crypt.Encrypt(plain, encKey)
			if err != nil {
				_ = sendFrame(tcp.EncodeMultiFrame(tcp.MultiEventKick, slaveID, nil))
				continue
			}
			resp, err := encodeMultiAssignResponse(B.Bytes(), salt, ciphertext)
			if err != nil {
				_ = sendFrame(tcp.EncodeMultiFrame(tcp.MultiEventKick, slaveID, nil))
				continue
			}

			// Khởi chạy phiên sync watch riêng cho slave trước khi trả subCode để giảm thời gian chờ.
			onSlaveAssigned(slaveID, subCode)
			if err := sendFrame(tcp.EncodeMultiFrame(tcp.MultiEventData, slaveID, resp)); err != nil {
				return err
			}
		}
	}
}

func requestSubSession(ctx context.Context, relayAddr, relayPass, secret string) (string, error) {
	hubRoom := tcp.MultiSlavePrefix + multiRoomID(secret)
	var backoff time.Duration
	for {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		conn, _, _, _, err := tcp.ConnectToTCPServerControlContext(ctx, relayAddr, relayPass, hubRoom, 15*time.Second)
		if err != nil {
			if ctx.Err() != nil {
				return "", ctx.Err()
			}
			if errors.Is(err, tcp.ErrRoomNotReady) || isRoomNotReadyErr(err) {
				if backoff == 0 {
					backoff = 300 * time.Millisecond
				} else {
					backoff = nextWatchBackoff(backoff)
				}
				if !waitWatchBackoff(ctx, backoff) {
					return "", ctx.Err()
				}
				continue
			}
			return "", err
		}

		subCode, err := handshakeSubSession(ctx, conn, secret)
		conn.Close()
		if err != nil {
			return "", err
		}
		return subCode, nil
	}
}

func handshakeSubSession(ctx context.Context, conn *comm.Comm, secret string) (string, error) {
	stopClose := context.AfterFunc(ctx, conn.Close)
	defer stopClose()

	A, err := pake.InitCurve([]byte(secret), 0, "p256")
	if err != nil {
		return "", err
	}
	if err := conn.Send(A.Bytes()); err != nil {
		return "", err
	}
	resp, err := conn.Receive()
	if err != nil {
		return "", err
	}
	bBytes, salt, ciphertext, err := decodeMultiAssignResponse(resp)
	if err != nil {
		return "", err
	}
	if err := A.Update(bBytes); err != nil {
		return "", err
	}
	sessionKey, err := A.SessionKey()
	if err != nil {
		return "", err
	}
	encKey, _, err := crypt.New(sessionKey, salt)
	if err != nil {
		return "", err
	}
	plain, err := crypt.Decrypt(ciphertext, encKey)
	if err != nil {
		return "", errors.New("foldersync: master authentication failed (wrong group secret)")
	}
	var assign multiAssignPayload
	if err := json.Unmarshal(plain, &assign); err != nil || strings.TrimSpace(assign.SubCode) == "" {
		return "", errors.New("foldersync: invalid sub-session assignment from master")
	}
	return assign.SubCode, nil
}

// RunSyncSlave tự tạo thư mục đích nếu chưa có, đăng ký vào phòng hub của Master bằng
// group secret (PAKE), nhận subCode riêng và tự động gương (mirror) giống hệt Master liên tục.
func RunSyncSlave(ctx context.Context, o SlaveOptions) (*Result, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	secret := strings.TrimSpace(o.Croc.SharedSecret)
	if secret == "" {
		return nil, errors.New("foldersync: slave requires a non-empty group secret")
	}
	dir, err := filepath.Abs(o.Dir)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("foldersync: create slave folder %s: %w", dir, err)
	}

	relayAddr, relayPass := resolveHubRelay(o.Croc)
	var backoff time.Duration
	var lastResult *Result
	for {
		if ctx.Err() != nil {
			return lastResult, nil
		}
		subCode, err := requestSubSession(ctx, relayAddr, relayPass, secret)
		if err != nil {
			if ctx.Err() != nil {
				return lastResult, nil
			}
			if isFatalWatchError(err) || strings.Contains(strings.ToLower(err.Error()), "authentication failed") ||
				strings.Contains(strings.ToLower(err.Error()), "bad password") {
				return lastResult, err
			}
			backoff = nextWatchBackoff(backoff)
			report(o.Reporter, Event{
				Kind:    EventReconnecting,
				Message: fmt.Sprintf("reconnecting in %s after error: %v", backoff, err),
			})
			if !waitWatchBackoff(ctx, backoff) {
				return lastResult, nil
			}
			continue
		}
		backoff = 0

		ops := o.Croc
		ops.RelayPorts = slices.Clone(o.Croc.RelayPorts)
		ops.IsSender = false
		ops.SharedSecret = subCode
		ops.RoomName = ""
		ops.NoPrompt = true
		ops.Overwrite = true

		decideFn := o.Decide
		if decideFn == nil {
			decideFn = func(*Plan) (Decision, error) {
				if o.DryRun {
					return Decision{Proceed: false}, nil
				}
				return Decision{Proceed: true, ConfirmDeletes: true}, nil
			}
		}

		res, err := RunSyncJoin(ctx, JoinOptions{
			Dir: dir,
			Diff: DiffOptions{
				Delete:           true,
				AllowEmptySource: true,
				Checksum:         o.Checksum,
			},
			Croc:     ops,
			Decide:   decideFn,
			Reporter: o.Reporter,
		})
		if res != nil {
			lastResult = res
		}
		if o.DryRun {
			return lastResult, err
		}
		if ctx.Err() != nil {
			return lastResult, nil
		}
		if err != nil && isFatalWatchError(err) {
			return lastResult, err
		}
		// Nếu Master khởi động lại hoặc phiên watch bị đứt hoàn toàn, tự xin subCode mới từ hub.
		backoff = nextWatchBackoff(backoff)
		report(o.Reporter, Event{
			Kind:    EventReconnecting,
			Message: fmt.Sprintf("reconnecting in %s after error: %v", backoff, err),
		})
		if !waitWatchBackoff(ctx, backoff) {
			return lastResult, nil
		}
	}
}
