// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package sbatch

import (
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"

	pb "github.com/PKUHPC/CraneSched/go/generated/protos"
)

func TestExportOrder(t *testing.T) {
	source := map[string]string{"A": "inherited", "SLURM_MARK": "original"}
	for _, tc := range []struct{ list, want string }{{"ALL,A=new", "new"}, {"A=new,ALL", "inherited"}, {"A=once,'A=two,three',SLURM_MARK=replaced", "two,three"}} {
		j := &pb.JobToCtld{}
		err := exportEnv(j, options{"export": tc.list}, source)
		if err != nil || j.Env["A"] != tc.want || j.Env["SLURM_MARK"] != "original" {
			t.Errorf("export %q: %v, %v", tc.list, j.Env, err)
		}
	}
	j := &pb.JobToCtld{}
	if err := exportEnv(j, options{"export": `A="O'Brien, Inc",B=ok,C='say "hi, there"',D=done`}, source); err != nil {
		t.Fatal(err)
	}
	if j.Env["A"] != `"O'Brien, Inc"` || j.Env["B"] != "ok" || j.Env["C"] != `'say "hi, there"'` || j.Env["D"] != "done" {
		t.Fatalf("nested quote split failed: %v", j.Env)
	}
}

func TestExportFileModesAndFD(t *testing.T) {
	dir := t.TempDir()
	envPath := filepath.Join(dir, "envfile")
	if err := os.WriteFile(envPath, []byte("A=from_file\x00SHARED=from_file\x00"), 0600); err != nil {
		t.Fatal(err)
	}
	caller := map[string]string{"CALLER": "from_caller", "SHARED": "from_caller"}
	for _, tc := range []struct {
		name                       string
		exportVal                  string
		hasExport                  bool
		wantA, wantB, wantShared   string
		wantCaller, wantGetUserEnv bool
	}{
		{"no_export", "", false, "", "", "", false, false},
		{"export_all", "ALL", true, "from_file", "", "from_file", false, false},
		{"export_none", "NONE", true, "", "", "", false, true},
		{"export_nil", "NIL", true, "", "", "", false, false},
		{"export_list_adds_over_file", "B=cli", true, "from_file", "cli", "from_file", false, true},
		{"export_list_overrides_file", "SHARED=cli,B=cli", true, "from_file", "cli", "cli", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := options{"export-file": envPath}
			if tc.hasExport {
				o["export"] = tc.exportVal
			}
			j := &pb.JobToCtld{SubmitDir: dir}
			if err := exportEnv(j, o, caller); err != nil {
				t.Fatal(err)
			}
			if j.Env["A"] != tc.wantA || j.Env["B"] != tc.wantB || j.Env["SHARED"] != tc.wantShared || (j.Env["CALLER"] != "") != tc.wantCaller || j.GetUserEnv != tc.wantGetUserEnv {
				t.Fatalf("got env=%v getUserEnv=%v", j.Env, j.GetUserEnv)
			}
		})
	}

	t.Run("numeric_filename_not_treated_as_stdin_or_closed_fd", func(t *testing.T) {
		closedFD := -1
		for candidate := 99; candidate < 1024; candidate++ {
			if _, _, errno := syscall.Syscall(syscall.SYS_FCNTL, uintptr(candidate), syscall.F_GETFL, 0); errno == syscall.EBADF {
				closedFD = candidate
				break
			}
		}
		if closedFD < 0 {
			t.Fatal("could not locate a closed descriptor")
		}
		for _, numName := range []string{"0", strconv.Itoa(closedFD)} {
			if err := os.WriteFile(filepath.Join(dir, numName), []byte("NUM="+numName+"\x00"), 0600); err != nil {
				t.Fatal(err)
			}
			j := &pb.JobToCtld{SubmitDir: dir}
			if err := exportEnv(j, options{"export-file": numName, "export": "ALL"}, nil); err != nil {
				t.Fatalf("name %q: %v", numName, err)
			}
			if j.Env["NUM"] != numName {
				t.Fatalf("name %q: env=%v", numName, j.Env)
			}
		}
	})

	t.Run("inherited_fd_reads_from_current_offset", func(t *testing.T) {
		f, err := os.CreateTemp(dir, "fd-env-*")
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		// Go opens files with O_CLOEXEC; clear FD_CLOEXEC to emulate an
		// inherited descriptor from a parent shell redirection.
		if _, _, errno := syscall.Syscall(syscall.SYS_FCNTL, f.Fd(), syscall.F_SETFD, 0); errno != 0 {
			t.Fatalf("clear FD_CLOEXEC: %v", errno)
		}
		prefix := "SKIP=before\x00"
		if _, err := f.WriteString(prefix + "KEPT=after\x00"); err != nil {
			t.Fatal(err)
		}
		if _, err := f.Seek(int64(len(prefix)), 0); err != nil {
			t.Fatal(err)
		}
		j := &pb.JobToCtld{SubmitDir: dir}
		if err := exportEnv(j, options{"export-file": strconv.Itoa(int(f.Fd())), "export": "ALL"}, nil); err != nil {
			t.Fatal(err)
		}
		if j.Env["SKIP"] != "" || j.Env["KEPT"] != "after" {
			t.Fatalf("fd offset read failed: env=%v", j.Env)
		}
	})

	t.Run("cloexec_fd_falls_back_to_numeric_filename", func(t *testing.T) {
		f, err := os.CreateTemp(dir, "cloexec-fd-*")
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if _, err := f.WriteString("FROM_CLOEXEC_FD=wrong\x00"); err != nil {
			t.Fatal(err)
		}
		if _, err := f.Seek(0, 0); err != nil {
			t.Fatal(err)
		}
		flags, _, errno := syscall.Syscall(syscall.SYS_FCNTL, f.Fd(), syscall.F_GETFD, 0)
		if errno != 0 || flags&syscall.FD_CLOEXEC == 0 {
			t.Fatalf("expected Go file descriptor to have FD_CLOEXEC set: flags=%#x errno=%v", flags, errno)
		}
		numName := strconv.Itoa(int(f.Fd()))
		if err := os.WriteFile(filepath.Join(dir, numName), []byte("FROM_NUMERIC_FILE=ok\x00"), 0600); err != nil {
			t.Fatal(err)
		}
		j := &pb.JobToCtld{SubmitDir: dir}
		if err := exportEnv(j, options{"export-file": numName, "export": "ALL"}, nil); err != nil {
			t.Fatalf("numeric filename matching CLOEXEC fd %q failed: %v", numName, err)
		}
		if j.Env["FROM_NUMERIC_FILE"] != "ok" || j.Env["FROM_CLOEXEC_FD"] != "" {
			t.Fatalf("expected regular file over CLOEXEC fd, got env=%v", j.Env)
		}
	})

	t.Run("array_env_facts", func(t *testing.T) {
		for _, tc := range []struct {
			raw                   string
			spec                  *pb.ArraySpec
			count, min, max, step string
		}{
			{"11,1,11%1", &pb.ArraySpec{Start: 1, End: 11, Stride: new(uint32(10))}, "2", "1", "11", "1"},
			{"1-5:2", &pb.ArraySpec{Start: 1, End: 5, Stride: new(uint32(2))}, "3", "1", "5", "2"},
			{"1-6:2", &pb.ArraySpec{Start: 1, End: 6, Stride: new(uint32(2))}, "3", "1", "5", "2"},
			{"1-5:2,7", &pb.ArraySpec{Start: 1, End: 7, Stride: new(uint32(2))}, "4", "1", "7", "2"},
			{"1-5:2,7%2", &pb.ArraySpec{Start: 1, End: 7, Stride: new(uint32(2))}, "4", "1", "7", "2"},
		} {
			j := &pb.JobToCtld{SubmitDir: dir, ArraySpec: tc.spec}
			if err := exportEnv(j, options{"array": tc.raw, "export": "NONE"}, nil); err != nil {
				t.Fatal(err)
			}
			if j.Env["SLURM_ARRAY_TASK_COUNT"] != tc.count || j.Env["SLURM_ARRAY_TASK_MIN"] != tc.min || j.Env["SLURM_ARRAY_TASK_MAX"] != tc.max || j.Env["SLURM_ARRAY_TASK_STEP"] != tc.step {
				t.Fatalf("array %q: env=%v", tc.raw, j.Env)
			}
		}
	})
}
