package foldersync

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"github.com/schollz/croc/v11/src/receivefs"
)

const (
	// StateFileName là tệp lưu ảnh chụp trạng thái đồng bộ gần nhất ở gốc thư mục.
	// Tên bắt đầu bằng StagingDirPrefix nên scanner, bộ lọc, watcher và CleanOrphanStaging
	// luôn bỏ qua nó (vì là tệp thường, không phải thư mục).
	StateFileName = StagingDirPrefix + "state.json"

	stateFormatVersion = 1
)

// StateItem lưu metadata của một đường dẫn tại thời điểm hai máy đã hội tụ ở lượt trước.
type StateItem struct {
	Path    string         `json:"path"`
	Size    int64          `json:"size,omitempty"`
	ModTime time.Time      `json:"mod_time,omitzero"`
	Mode    fs.FileMode    `json:"mode,omitempty"`
	Kind    receivefs.Kind `json:"kind"`
	Hash    []byte         `json:"hash,omitempty"`
}

// SyncState là ảnh chụp (snapshot) của lần đồng bộ 2 chiều gần nhất,
// dùng làm mốc 3-way diff để phân biệt "thêm mới", "chỉnh sửa" và "xóa".
type SyncState struct {
	Version int                  `json:"version"`
	Entries map[string]StateItem `json:"entries"`
}

// NewSyncState tạo một SyncState rỗng.
func NewSyncState() *SyncState {
	return &SyncState{
		Version: stateFormatVersion,
		Entries: make(map[string]StateItem),
	}
}

// StateFromManifest chuyển đổi một Manifest đã quét thành SyncState.
func StateFromManifest(m *Manifest) *SyncState {
	st := NewSyncState()
	if m == nil {
		return st
	}
	for _, e := range m.Entries {
		var h []byte
		if len(e.Hash) > 0 {
			h = append([]byte(nil), e.Hash...)
		}
		st.Entries[e.Path] = StateItem{
			Path:    e.Path,
			Size:    e.Size,
			ModTime: e.ModTime,
			Mode:    e.Mode,
			Kind:    e.Kind,
			Hash:    h,
		}
	}
	return st
}

// Lookup tìm mục theo đường dẫn chính xác, hoặc theo PathKey (đổi hoa/thường trên Windows/macOS).
func (s *SyncState) Lookup(p string) (*StateItem, bool) {
	if s == nil || len(s.Entries) == 0 {
		return nil, false
	}
	if item, ok := s.Entries[p]; ok {
		return &item, true
	}
	key := PathKey(p)
	for _, item := range s.Entries {
		if PathKey(item.Path) == key {
			it := item
			return &it, true
		}
	}
	return nil, false
}

// LoadState đọc SyncState từ thư mục dir. Nếu tệp chưa tồn tại (lần đồng bộ đầu tiên),
// trả về SyncState rỗng và nil error.
func LoadState(dir string) (*SyncState, error) {
	p := filepath.Join(dir, StateFileName)
	data, err := os.ReadFile(p)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return NewSyncState(), nil
		}
		return nil, fmt.Errorf("foldersync: read sync state: %w", err)
	}
	var st SyncState
	if err := json.Unmarshal(data, &st); err != nil {
		return nil, fmt.Errorf("foldersync: parse sync state: %w", err)
	}
	if st.Entries == nil {
		st.Entries = make(map[string]StateItem)
	}
	return &st, nil
}

// SaveState ghi SyncState vào dir một cách nguyên tử (ghi tệp tạm rồi Rename).
func SaveState(dir string, st *SyncState) error {
	if st == nil {
		st = NewSyncState()
	}
	st.Version = stateFormatVersion
	if st.Entries == nil {
		st.Entries = make(map[string]StateItem)
	}
	data, err := json.Marshal(st)
	if err != nil {
		return fmt.Errorf("foldersync: encode sync state: %w", err)
	}
	tmpPath := filepath.Join(dir, StateFileName+".tmp")
	finalPath := filepath.Join(dir, StateFileName)
	f, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("foldersync: create temp state: %w", err)
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("foldersync: write temp state: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("foldersync: sync temp state: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("foldersync: close temp state: %w", err)
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("foldersync: rename sync state: %w", err)
	}
	return nil
}
