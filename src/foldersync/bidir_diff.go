package foldersync

import (
	"bytes"
	"errors"
	"fmt"
	"path"
	"path/filepath"
	"slices"
)

// entryChangedSinceBase kiểm tra một Entry hiện tại có thay đổi so với ảnh chụp base hay không.
func entryChangedSinceBase(e *Entry, b *StateItem, o DiffOptions) bool {
	if b == nil {
		return true
	}
	if e.Kind != b.Kind {
		return true
	}
	if e.IsDir() {
		return false
	}
	if e.Size != b.Size {
		return true
	}
	if !o.IgnoreMetadata && !e.ModTime.Equal(b.ModTime) {
		return true
	}
	if len(e.Hash) > 0 && len(b.Hash) > 0 && !bytes.Equal(e.Hash, b.Hash) {
		return true
	}
	return false
}

// srcWins áp dụng chiến lược newest-wins theo ModTime; nếu ModTime bằng nhau thì Host thắng.
func srcWins(s, d *Entry, srcIsHost bool) bool {
	if s.ModTime.After(d.ModTime) {
		return true
	}
	if d.ModTime.After(s.ModTime) {
		return false
	}
	return srcIsHost
}

// CompareBidirectional thực hiện so sánh 3 chiều (src, dst, base) cho đồng bộ 2 chiều:
//   - Trả về Plan chứa các thay đổi cần áp dụng từ src -> dst (Add, Update, Touch, Delete).
//   - Trả về needHash nếu có cặp tệp cùng kích thước cần kiểm tra hash tầng 2.
//   - Trả về reverseNeeded = true nếu dst có thay đổi cần đẩy ngược về src ở pha 2
//     (thêm mới ở dst, sửa mới hơn ở dst, hoặc xóa ở dst cần áp dụng lên src).
//
// Chiến lược xử lý xung đột:
//   - Cả hai cùng sửa: newest-wins theo ModTime (bằng nhau thì Host thắng).
//   - Một bên sửa, một bên xóa: sửa thắng xóa để không làm mất dữ liệu mới chỉnh sửa.
func CompareBidirectional(src, dst *Manifest, base *SyncState, o DiffOptions, srcIsHost bool) (*Plan, []string, bool, error) {
	if err := ValidateManifest(src); err != nil {
		return nil, nil, false, err
	}
	if dst == nil {
		return nil, nil, false, errors.New("foldersync: nil destination manifest")
	}

	pairs, matched := matchEntries(src, dst)
	p := &Plan{}
	var needHash []string
	var typeChanges []int
	reverseNeeded := false

	for _, pr := range pairs {
		s, d := pr.src, pr.dst
		b, hasBase := base.Lookup(s.Path)
		if !hasBase && d != nil && d.Path != s.Path {
			b, hasBase = base.Lookup(d.Path)
		}

		// Chỉ có ở src (chưa có ở dst).
		if d == nil {
			if !hasBase {
				// Thêm mới ở src.
				p.Add = append(p.Add, Change{Path: s.Path, Src: s, Reason: "new in source"})
				continue
			}
			// Từng có ở base, nay mất ở dst => dst đã xóa.
			if entryChangedSinceBase(s, b, o) {
				// Xung đột sửa/xóa: sửa thắng xóa.
				p.Add = append(p.Add, Change{Path: s.Path, Src: s, Reason: "modified in source (wins over delete)"})
				continue
			}
			// src không đổi, dst đã xóa => giữ nguyên trạng thái đã xóa ở dst, pha 2 sẽ xóa ở src.
			reverseNeeded = true
			continue
		}

		c := Change{Path: s.Path, Src: s, Dst: d}
		renamed := d.Path != s.Path
		modeDiffers := !o.IgnoreMetadata && s.Mode != d.Mode

		switch {
		case s.Kind != d.Kind:
			srcMod := entryChangedSinceBase(s, b, o)
			dstMod := entryChangedSinceBase(d, b, o)
			winSrc := false
			switch {
			case srcMod && !dstMod:
				winSrc = true
			case !srcMod && dstMod:
				winSrc = false
			default:
				winSrc = srcWins(s, d, srcIsHost)
			}
			if winSrc {
				c.TypeChanged = true
				c.Reason = "type changed"
				if d.IsDir() {
					typeChanges = append(typeChanges, len(p.Update))
				}
				p.Update = append(p.Update, c)
			} else {
				p.Skip = append(p.Skip, c)
				reverseNeeded = true
			}

		case s.IsDir():
			if renamed || modeDiffers {
				c.Reason = touchReason(renamed, modeDiffers, false)
				p.Touch = append(p.Touch, c)
			} else {
				p.Skip = append(p.Skip, c)
			}

		case s.Size != d.Size:
			srcMod := entryChangedSinceBase(s, b, o)
			dstMod := entryChangedSinceBase(d, b, o)
			winSrc := false
			switch {
			case srcMod && !dstMod:
				winSrc = true
				c.Reason = "size changed"
			case !srcMod && dstMod:
				winSrc = false
			default:
				winSrc = srcWins(s, d, srcIsHost)
				c.Reason = "conflict: newer version wins"
			}
			if winSrc {
				p.Update = append(p.Update, c)
			} else {
				p.Skip = append(p.Skip, c)
				reverseNeeded = true
			}

		case !o.Checksum && s.ModTime.Equal(d.ModTime):
			if renamed || modeDiffers {
				c.Reason = touchReason(renamed, modeDiffers, false)
				p.Touch = append(p.Touch, c)
			} else {
				p.Skip = append(p.Skip, c)
			}

		case len(s.Hash) == 0 || len(d.Hash) == 0:
			needHash = append(needHash, s.Path)

		case !bytes.Equal(s.Hash, d.Hash):
			srcMod := entryChangedSinceBase(s, b, o)
			dstMod := entryChangedSinceBase(d, b, o)
			winSrc := false
			switch {
			case srcMod && !dstMod:
				winSrc = true
				c.Reason = "content changed"
			case !srcMod && dstMod:
				winSrc = false
			default:
				winSrc = srcWins(s, d, srcIsHost)
				c.Reason = "conflict: newer version wins"
			}
			if winSrc {
				p.Update = append(p.Update, c)
			} else {
				p.Skip = append(p.Skip, c)
				reverseNeeded = true
			}

		default:
			// Cùng nội dung; căn chỉnh metadata nếu src mới hơn (hoặc đổi hoa/thường).
			mtimeDiffers := !o.IgnoreMetadata && !s.ModTime.Equal(d.ModTime)
			if renamed || modeDiffers || (mtimeDiffers && srcWins(s, d, srcIsHost)) {
				c.Reason = touchReason(renamed, modeDiffers, mtimeDiffers)
				p.Touch = append(p.Touch, c)
			} else {
				p.Skip = append(p.Skip, c)
			}
		}
	}

	if len(needHash) > 0 {
		return nil, needHash, false, nil
	}

	// Xử lý các mục chỉ có ở dst (không khớp với src).
	deletes, revFromDst := bidirDstOnly(src, dst, matched, base, o)
	if revFromDst {
		reverseNeeded = true
	}
	if len(deletes) > 0 {
		if !src.Complete {
			p.DeleteBlockedReason = fmt.Sprintf("source scan was incomplete; %d deletion(s) skipped this round", len(deletes))
		} else {
			p.Delete = deletes
		}
	}

	resolveTypeChanges(p, dst, typeChanges)
	return p, nil, reverseNeeded, nil
}

// bidirDstOnly phân loại các mục chỉ có ở dst:
//   - Nếu chưa từng có trong base => mục mới tạo ở dst => giữ lại và đặt reverseNeeded = true.
//   - Nếu có trong base và đã bị sửa ở dst => sửa thắng xóa => giữ lại và đặt reverseNeeded = true.
//   - Nếu có trong base và chưa đổi ở dst (và không bị bảo vệ bởi bộ lọc) => xóa trên dst.
func bidirDstOnly(src, dst *Manifest, matched map[string]bool, base *SyncState, o DiffOptions) ([]Change, bool) {
	protectedRoots := make(map[string]bool)
	for _, s := range src.Skipped {
		if s.Path != "" {
			protectedRoots[PathKey(s.Path)] = true
		}
	}
	keepAncestors := make(map[string]bool)
	markAncestors := func(p string) {
		for dir := path.Dir(p); dir != "." && dir != "/" && !keepAncestors[dir]; dir = path.Dir(dir) {
			keepAncestors[dir] = true
		}
	}
	for _, s := range dst.Skipped {
		switch {
		case s.Path != "":
			markAncestors(s.Path)
		case s.DiskPath != "":
			if parent := filepath.Dir(s.DiskPath); parent != "." {
				if wire, err := NormalizeWirePathFromOS(parent); err == nil {
					keepAncestors[wire] = true
					markAncestors(wire)
				}
			}
		}
	}

	isProtected := func(p string) bool {
		for cur := p; cur != "." && cur != "/"; cur = path.Dir(cur) {
			if protectedRoots[PathKey(cur)] {
				return true
			}
		}
		return false
	}

	var deletes []Change
	reverseNeeded := false
	for i := range dst.Entries {
		d := &dst.Entries[i]
		if matched[d.Path] {
			continue
		}
		if isProtected(d.Path) {
			markAncestors(d.Path)
			continue
		}
		b, hasBase := base.Lookup(d.Path)
		if !hasBase {
			// Tệp/thư mục mới ở dst => giữ lại để pha 2 đẩy về src.
			markAncestors(d.Path)
			reverseNeeded = true
			continue
		}
		if entryChangedSinceBase(d, b, o) {
			// Xung đột sửa/xóa: dst đã sửa => giữ lại để pha 2 đẩy về src.
			markAncestors(d.Path)
			reverseNeeded = true
			continue
		}
		// Từng có ở base, không đổi ở dst, đã biến mất ở src => xóa ở dst.
		deletes = append(deletes, Change{Path: d.Path, Dst: d, Reason: "deleted in source"})
	}

	deletes = slices.DeleteFunc(deletes, func(c Change) bool { return keepAncestors[c.Path] })
	sortDeletes(deletes)
	return deletes, reverseNeeded
}
