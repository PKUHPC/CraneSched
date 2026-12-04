package util

import (
	"errors"
	"os/user"
	"strconv"
	"testing"
)

func TestResolveDisplayNameOrID(t *testing.T) {
	t.Run("resolved name", func(t *testing.T) {
		got := resolveDisplayNameOrID(69991, func(id string) (string, error) {
			if id != "69991" {
				t.Fatalf("unexpected lookup id %q", id)
			}
			return "2406396217", nil
		})
		if got != "2406396217" {
			t.Fatalf("got %q, want %q", got, "2406396217")
		}
	})

	t.Run("lookup error falls back to numeric ID", func(t *testing.T) {
		got := resolveDisplayNameOrID(70776, func(string) (string, error) {
			return "", errors.New("unknown group")
		})
		if got != "70776" {
			t.Fatalf("got %q, want %q", got, "70776")
		}
	})

	t.Run("empty name falls back to numeric ID", func(t *testing.T) {
		got := resolveDisplayNameOrID(70776, func(string) (string, error) {
			return "", nil
		})
		if got != "70776" {
			t.Fatalf("got %q, want %q", got, "70776")
		}
	})
}

func TestLookupUserAndGroupNameOrID(t *testing.T) {
	current, err := user.Current()
	if err != nil {
		t.Skipf("current user unavailable: %v", err)
	}
	uid, err := strconv.ParseUint(current.Uid, 10, 32)
	if err != nil {
		t.Fatalf("invalid current UID %q: %v", current.Uid, err)
	}
	gid, err := strconv.ParseUint(current.Gid, 10, 32)
	if err != nil {
		t.Fatalf("invalid current GID %q: %v", current.Gid, err)
	}

	if got := LookupUserNameOrID(uint32(uid)); got != current.Username {
		t.Fatalf("LookupUserNameOrID(%d) = %q, want %q", uid, got, current.Username)
	}
	if grp, err := user.LookupGroupId(current.Gid); err == nil {
		if got := LookupGroupNameOrID(uint32(gid)); got != grp.Name {
			t.Fatalf("LookupGroupNameOrID(%d) = %q, want %q", gid, got, grp.Name)
		}
	}

	const unknownID = ^uint32(0)
	if got := LookupUserNameOrID(unknownID); got != strconv.FormatUint(uint64(unknownID), 10) {
		t.Fatalf("LookupUserNameOrID(%d) = %q, want numeric fallback", unknownID, got)
	}
	if got := LookupGroupNameOrID(unknownID); got != strconv.FormatUint(uint64(unknownID), 10) {
		t.Fatalf("LookupGroupNameOrID(%d) = %q, want numeric fallback", unknownID, got)
	}
}
