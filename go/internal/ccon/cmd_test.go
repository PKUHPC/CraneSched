/**
 * Copyright (c) 2025 Peking University and Peking University
 * Changsha Institute for Computing and Digital Economy
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

package ccon

import (
	"bytes"
	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"reflect"
	"strings"
	"testing"

	"github.com/spf13/cobra"
)

func TestExecCommandDoesNotSwallowCommandFlags(t *testing.T) {
	// Verify the production ExecCmd instance itself has non-interspersed parsing
	// wired via InitializeCommandFlags().
	{
		f := GetFlags()
		oldExec := f.Exec
		t.Cleanup(func() { f.Exec = oldExec })
		f.Exec = ExecFlags{Transport: "spdy"}
		if err := ExecCmd.Flags().Parse([]string{"12.1", "sh", "-c", "echo ok"}); err != nil {
			t.Fatalf("ExecCmd.Flags().Parse failed: %v", err)
		}
		if got := ExecCmd.Flags().Args(); !reflect.DeepEqual(got, []string{"12.1", "sh", "-c", "echo ok"}) {
			t.Fatalf("ExecCmd.Flags().Args() = %v, want [12.1 sh -c echo ok]", got)
		}
	}

	tests := []struct {
		name        string
		argv        []string
		wantArgs    []string
		wantCommand []string
		wantErr     bool
		wantI       bool
		wantT       bool
		wantNode    string
	}{
		{
			name:        "bare exec with sh -c",
			argv:        []string{"12.1", "sh", "-c", "echo ok"},
			wantArgs:    []string{"12.1", "sh", "-c", "echo ok"},
			wantCommand: []string{"sh", "-c", "echo ok"},
		},
		{
			name:        "interactive tty exec with sh -c and target node",
			argv:        []string{"-it", "-n", "crnd2", "12.1", "sh", "-c", "echo ok"},
			wantArgs:    []string{"12.1", "sh", "-c", "echo ok"},
			wantCommand: []string{"sh", "-c", "echo ok"},
			wantI:       true,
			wantT:       true,
			wantNode:    "crnd2",
		},
		{
			name:        "exec command containing boolean literal arguments",
			argv:        []string{"-i", "12.1", "mycmd", "true", "false"},
			wantArgs:    []string{"12.1", "mycmd", "true", "false"},
			wantCommand: []string{"mycmd", "true", "false"},
			wantI:       true,
		},
		{
			name:        "legacy separator after container target is stripped",
			argv:        []string{"-it", "12.1", "--", "sh", "-c", "echo ok"},
			wantArgs:    []string{"12.1", "--", "sh", "-c", "echo ok"},
			wantCommand: []string{"sh", "-c", "echo ok"},
			wantI:       true,
			wantT:       true,
		},
		{
			name:        "separator before container target is consumed by pflag",
			argv:        []string{"-i", "--", "12.1", "sh", "-c", "echo ok"},
			wantArgs:    []string{"12.1", "sh", "-c", "echo ok"},
			wantCommand: []string{"sh", "-c", "echo ok"},
			wantI:       true,
		},
		{
			name:        "both separators preserve literal dash-dash after leading separator",
			argv:        []string{"--", "12.1", "--", "sh", "-c", "echo ok"},
			wantArgs:    []string{"12.1", "--", "sh", "-c", "echo ok"},
			wantCommand: []string{"--", "sh", "-c", "echo ok"},
		},
		{
			name:     "leading separator without command is rejected",
			argv:     []string{"--", "12.1"},
			wantArgs: []string{"12.1"},
			wantErr:  true,
		},
		{
			name:     "bare trailing separator without command is rejected",
			argv:     []string{"12.1", "--"},
			wantArgs: []string{"12.1", "--"},
			wantErr:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			execFlags := ExecFlags{Transport: "spdy"}

			// Use a fresh command wired with the production flag configurator so
			// pflag's ArgsLenAtDash resets per subtest while exercising the real
			// SetInterspersed policy.
			cmd := &cobra.Command{Use: ExecCmd.Use}
			configureExecFlags(cmd.Flags(), &execFlags)

			if err := cmd.Flags().Parse(tt.argv); err != nil {
				t.Fatalf("cmd.Flags().Parse(%v) unexpected error: %v", tt.argv, err)
			}
			gotArgs := cmd.Flags().Args()
			if !reflect.DeepEqual(gotArgs, tt.wantArgs) {
				t.Fatalf("ExecCmd positional args = %v, want %v", gotArgs, tt.wantArgs)
			}
			if execFlags.Interactive != tt.wantI || execFlags.Tty != tt.wantT || execFlags.TargetNode != tt.wantNode {
				t.Fatalf("ExecFlags = %+v, want interactive=%t tty=%t node=%q", execFlags, tt.wantI, tt.wantT, tt.wantNode)
			}
			if err := RootCmd.PersistentPreRunE(ExecCmd, gotArgs); err != nil {
				t.Fatalf("PersistentPreRunE(ExecCmd, %v) unexpected error: %v", gotArgs, err)
			}
			gotCmd, err := extractExecCommand(cmd, gotArgs)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("extractExecCommand(%v) succeeded with %v, want error", gotArgs, gotCmd)
				}
				return
			}
			if err != nil {
				t.Fatalf("extractExecCommand(%v) unexpected error: %v", gotArgs, err)
			}
			if !reflect.DeepEqual(gotCmd, tt.wantCommand) {
				t.Fatalf("extractExecCommand(%v) = %v, want %v", gotArgs, gotCmd, tt.wantCommand)
			}
		})
	}
}

func TestInteractiveCommandsMentionDetachKeysInHelp(t *testing.T) {
	tests := []struct {
		name string
		cmd  *cobra.Command
	}{
		{name: "run", cmd: RunCmd},
		{name: "attach", cmd: AttachCmd},
		{name: "exec", cmd: ExecCmd},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var out bytes.Buffer
			tt.cmd.SetOut(&out)
			tt.cmd.SetErr(&out)

			if err := tt.cmd.Help(); err != nil {
				t.Fatalf("Help() error: %v", err)
			}
			if got := out.String(); !strings.Contains(got, "Ctrl-P + Ctrl-Q") {
				t.Fatalf("help output does not mention detach keys; output:\n%s", got)
			}
		})
	}
}

func TestRunFlagsPreserveCommasAndQuotes(t *testing.T) {
	// Verify production RunCmd uses StringArray for -e/-v/-p and keeps StringSlice for --dns.
	for _, tc := range []struct {
		flagName string
		wantType string
	}{
		{flagName: "env", wantType: "stringArray"},
		{flagName: "volume", wantType: "stringArray"},
		{flagName: "ports", wantType: "stringArray"},
		{flagName: "dns", wantType: "stringSlice"},
	} {
		flag := RunCmd.Flags().Lookup(tc.flagName)
		if flag == nil {
			t.Fatalf("RunCmd missing flag %q", tc.flagName)
		}
		if got := flag.Value.Type(); got != tc.wantType {
			t.Fatalf("RunCmd flag %q type = %q, want %q", tc.flagName, got, tc.wantType)
		}
	}

	t.Run("env volume ports and dns parsing", func(t *testing.T) {
		var f Flags
		cmd := &cobra.Command{Use: RunCmd.Use}
		configureRunFlags(cmd.Flags(), &f.Run)

		argv := []string{
			"-e", "VISIBLE_DEVICES=0,1,2,3",
			"-e", "EMPTY_KEY",
			"-e", `QUOTED="a,b"`,
			"-v", "/data/a,b:/mnt/a,b",
			"-v", "/tmp/work:/work",
			"-p", "8080:80",
			"-p", "8443:443",
			"--dns", "1.1.1.1,8.8.8.8",
			"--userns=false",
			"example.invalid/app:v1",
			"sh", "-c", "echo ok",
		}
		if err := cmd.Flags().Parse(argv); err != nil {
			t.Fatalf("cmd.Flags().Parse failed: %v", err)
		}

		wantEnvSlice := []string{"VISIBLE_DEVICES=0,1,2,3", "EMPTY_KEY", `QUOTED="a,b"`}
		if !reflect.DeepEqual(f.Run.Env, wantEnvSlice) {
			t.Fatalf("Run.Env = %v, want %v", f.Run.Env, wantEnvSlice)
		}
		wantVolSlice := []string{"/data/a,b:/mnt/a,b", "/tmp/work:/work"}
		if !reflect.DeepEqual(f.Run.Volume, wantVolSlice) {
			t.Fatalf("Run.Volume = %v, want %v", f.Run.Volume, wantVolSlice)
		}
		wantPortSlice := []string{"8080:80", "8443:443"}
		if !reflect.DeepEqual(f.Run.Ports, wantPortSlice) {
			t.Fatalf("Run.Ports = %v, want %v", f.Run.Ports, wantPortSlice)
		}
		wantDnsSlice := []string{"1.1.1.1", "8.8.8.8"}
		if !reflect.DeepEqual(f.Run.Dns, wantDnsSlice) {
			t.Fatalf("Run.Dns = %v, want %v", f.Run.Dns, wantDnsSlice)
		}

		containerMeta, err := buildContainerMeta(&f, "example.invalid/app:v1", []string{"sh", "-c", "echo ok"})
		if err != nil {
			t.Fatalf("buildContainerMeta failed: %v", err)
		}
		wantEnvMap := map[string]string{
			"VISIBLE_DEVICES": "0,1,2,3",
			"EMPTY_KEY":       "",
			"QUOTED":          `"a,b"`,
		}
		if !reflect.DeepEqual(containerMeta.Env, wantEnvMap) {
			t.Fatalf("containerMeta.Env = %#v, want %#v", containerMeta.Env, wantEnvMap)
		}
		wantMounts := map[string]string{
			"/data/a,b": "/mnt/a,b",
			"/tmp/work": "/work",
		}
		if !reflect.DeepEqual(containerMeta.Mounts, wantMounts) {
			t.Fatalf("containerMeta.Mounts = %#v, want %#v", containerMeta.Mounts, wantMounts)
		}

		job := &protos.JobToCtld{Uid: 1000, Gids: []uint32{1000}}
		podMeta, err := buildPodMeta(cmd, &f, job)
		if err != nil {
			t.Fatalf("buildPodMeta failed: %v", err)
		}
		if len(podMeta.Ports) != 2 ||
			podMeta.Ports[0].HostPort != 8080 || podMeta.Ports[0].ContainerPort != 80 ||
			podMeta.Ports[1].HostPort != 8443 || podMeta.Ports[1].ContainerPort != 443 {
			t.Fatalf("podMeta.Ports = %+v, want [8080:80 8443:443]", podMeta.Ports)
		}
		if !reflect.DeepEqual(podMeta.DnsServers, wantDnsSlice) {
			t.Fatalf("podMeta.DnsServers = %v, want %v", podMeta.DnsServers, wantDnsSlice)
		}
	})

	t.Run("comma-separated ports are rejected rather than silently split", func(t *testing.T) {
		var f Flags
		cmd := &cobra.Command{Use: RunCmd.Use}
		configureRunFlags(cmd.Flags(), &f.Run)

		if err := cmd.Flags().Parse([]string{"-p", "8080:80,8443:443", "--userns=false", "example.invalid/app:v1"}); err != nil {
			t.Fatalf("cmd.Flags().Parse failed: %v", err)
		}
		if want := []string{"8080:80,8443:443"}; !reflect.DeepEqual(f.Run.Ports, want) {
			t.Fatalf("Run.Ports = %v, want %v", f.Run.Ports, want)
		}
		job := &protos.JobToCtld{Uid: 1000, Gids: []uint32{1000}}
		if _, err := buildPodMeta(cmd, &f, job); err == nil || !strings.Contains(err.Error(), "invalid port mapping") {
			t.Fatalf("buildPodMeta error = %v, want invalid port mapping error", err)
		}
	})
}
