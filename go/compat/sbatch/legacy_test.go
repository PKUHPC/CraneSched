// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package sbatch

import (
	"io"
	"slices"
	"strings"
	"testing"
)

func TestForeignDirectivePrecedence(t *testing.T) {
	for _, tc := range []struct {
		body   string
		ignore bool
		want   []string
	}{
		{"#SBATCH -J s\necho hi\n#PBS -N p\n#BSUB -n 1,2 -J l -M 1024", false, []string{"-J", "s", "--ntasks=2", "--job-name=l", "--mem-per-cpu=1024K"}},
		{"#SBATCH -J s\necho hi\n#PBS -N after\n#PBS -l nodes=2:ppn=2", false, []string{"-J", "s", "--job-name=after", "--nodes=2", "--ntasks=4"}},
		{"#PBS -l NODES=2:PPN=2", false, nil},
		{"#PBS -l nodes=node1:ppn=2", false, []string{"--nodelist=node1", "--ntasks=2"}},
		{"#PBS -l SELECT=2:NCPUS=4:MPIPROCS=2", false, []string{"--nodes=2", "--ntasks-per-node=2", "--cpus-per-task=2"}},
		{"#SBATCH -J s\n#PBS -N p", true, []string{"-J", "s"}},
		{"#SBATCH -J s --ignore-pbs\n#PBS -N p\n#BSUB -J l", false, []string{"-J", "s", "--ignore-pbs"}},
		{"#SBATCH --export=ALL\n#PBS -v FOO=bar\n#PBS -v BAZ=qux", false, []string{"--export=ALL", "--export=ALL,FOO=bar,BAZ=qux"}},
		{"#PBS -v FOO=bar\n#PBS -v BAZ=qux", false, []string{"--export=FOO=bar,BAZ=qux"}},
		{"#PBS -m p", false, []string{"--mail-type="}},
		{"#PBS -m bea", false, []string{"--mail-type=BEGIN,END,FAIL"}},
		{"#BSUB -J -cwd -cwd /work", false, []string{"--job-name=-cwd", "--chdir=/work"}},
		{"#BSUB -x -cwd -cwd", false, []string{"--exclusive", "--chdir=-cwd"}},
		{"#BSUB -xJ -cwd -cwd /work", false, []string{"--exclusive", "--job-name=-cwd", "--chdir=/work"}},
		{"#BSUB --job_name -cwd -cwd /work", false, []string{"--job-name=-cwd", "--chdir=/work"}},
	} {
		got, err := directives(script{body: tc.body}, tc.ignore, io.Discard)
		if err != nil || !slices.Equal(got, tc.want) {
			t.Errorf("got %q, %v; want %q", got, err, tc.want)
		}
	}
	if _, err := directives(script{body: "#BSUB -- -cwd"}, false, io.Discard); err == nil || !strings.Contains(err.Error(), "Invalid argument: -cwd") {
		t.Fatalf("expected literal -cwd operand after --, got err=%v", err)
	}
	manyPBS := strings.Repeat("#PBS -v A=1\n", 1000)
	wantMany := "--export=" + strings.Join(slices.Repeat([]string{"A=1"}, 1000), ",")
	got, err := directives(script{body: manyPBS}, false, io.Discard)
	if err != nil || len(got) != 1 || got[0] != wantMany {
		t.Fatalf("expected single consolidated --export option with all 1000 values, got len=%d err=%v", len(got), err)
	}
}
