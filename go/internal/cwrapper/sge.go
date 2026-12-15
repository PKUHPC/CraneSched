/**
 * Copyright (c) 2024 Peking University and Peking University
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

package cwrapper

import (
	"fmt"
	"github.com/PKUHPC/CraneSched/go/internal/cacct"
	"github.com/PKUHPC/CraneSched/go/internal/ccancel"
	"github.com/PKUHPC/CraneSched/go/internal/cqueue"
	"github.com/PKUHPC/CraneSched/go/internal/util"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	log "github.com/sirupsen/logrus"
	"github.com/spf13/cobra"
)

type SGEWrapper struct {
}

func (w SGEWrapper) Group() *cobra.Group {
	return &cobra.Group{
		ID:    "sge",
		Title: "SGE Commands:",
	}
}

func (w SGEWrapper) SubCommands() []*cobra.Command {
	return []*cobra.Command{
		qacct(),
		qdel(),
		qstat(),
	}
}

func (w SGEWrapper) HasCommand(cmd string) bool {
	return slices.Contains([]string{"qacct", "qdel", "qstat"}, cmd)
}

func (w SGEWrapper) Preprocess() error {
	for i, v := range os.Args {
		// Skip program name and subcommand
		if i <= 1 {
			continue
		}

		if v == "--" {
			break
		}

		switch v {
		case "-?", "-h":
			os.Args[i] = "--help"
			continue
		}

		if len(v) >= 2 && v[0] == '-' && v[1] != '-' {
			os.Args[i] = "-" + v
		}
	}

	return nil
}

var (
	FlagQstatF bool
	FlagQstatI bool
	FlagQstatN bool
	FlagQstatQ string
	FlagQstatR bool
	FlagQstatU string

	FlagQacctA    string
	FlagQacctB    string
	FlagQacctD    int
	FlagQacctE    string
	FlagQacctEEnd bool
	FlagQacctJ    string
	FlagQacctO    string
	FlagQacctQ    string
	FlagQacctU    string
)

func qdel() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "qdel job_id ...",
		Short:   "Wrapper of ccancel command",
		Long:    "Wrapper of ccancel command.",
		GroupID: "sge",
		Args: func(cmd *cobra.Command, args []string) error {
			if sgeHelpRequested(cmd) {
				return nil
			}
			return cobra.MinimumNArgs(1)(cmd, args)
		},
		Run: func(cmd *cobra.Command, args []string) {
			if sgeHelpRequested(cmd) {
				_ = cmd.Help()
				os.Exit(util.ErrorSuccess)
			}

			ccancelArgs := []string{strings.Join(args, ",")}
			ccancel.RootCmd.SetArgs(ccancelArgs)
			err := ccancel.RootCmd.Execute()
			if err != nil {
				exitWithCommandError("qdel", err)
			} else {
				os.Exit(util.ErrorSuccess)
			}
		},
	}

	addConfigPathFlag(cmd, &ccancel.FlagConfigFilePath)
	return cmd
}

func qacct() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "qacct [flags]",
		Short:   "Wrapper of cacct command",
		Long:    "Wrapper of cacct command.",
		GroupID: "sge",
		Args: func(cmd *cobra.Command, args []string) error {
			if sgeHelpRequested(cmd) {
				return nil
			}
			return cobra.NoArgs(cmd, args)
		},
		Run: func(cmd *cobra.Command, args []string) {
			if sgeHelpRequested(cmd) {
				_ = cmd.Help()
				os.Exit(util.ErrorSuccess)
			}

			cacctArgs := make([]string, 0)

			if FlagQacctA != "" {
				cacctArgs = append(cacctArgs, "--account", FlagQacctA)
			}
			if FlagQacctJ != "" {
				if isSGEJobIDFilter(FlagQacctJ) {
					cacctArgs = append(cacctArgs, "--job", FlagQacctJ)
				} else {
					cacctArgs = append(cacctArgs, "--name", FlagQacctJ)
				}
			}
			if FlagQacctO != "" {
				cacctArgs = append(cacctArgs, "--user", FlagQacctO)
			}
			if FlagQacctU != "" {
				cacctArgs = append(cacctArgs, "--user", FlagQacctU)
			}
			if FlagQacctQ != "" {
				cacctArgs = append(cacctArgs, "--partition", FlagQacctQ)
			}

			if FlagQacctB != "" || FlagQacctE != "" || FlagQacctD > 0 {
				start, end, err := buildQacctTimeRange()
				if err != nil {
					log.Errorf("qacct: error: %v", err)
					os.Exit(util.ErrorCmdArg)
				}

				if FlagQacctEEnd {
					if start != "" || end != "" {
						cacctArgs = append(cacctArgs, "--end-time", start+"~"+end)
					}
				} else {
					if start != "" || end != "" {
						cacctArgs = append(cacctArgs, "--start-time", start+"~"+end)
					}
				}
			}

			cacct.RootCmd.SetArgs(cacctArgs)
			err := cacct.RootCmd.Execute()
			if err != nil {
				exitWithCommandError("qacct", err)
			} else {
				os.Exit(util.ErrorSuccess)
			}
		},
	}

	addConfigPathFlag(cmd, &cacct.FlagConfigFilePath)
	cmd.Flags().StringVar(&FlagQacctA, "A", "", "List matching accounts.")
	cmd.Flags().StringVar(&FlagQacctB, "b", "", "Jobs started after begin_time.")
	cmd.Flags().IntVar(&FlagQacctD, "d", 0, "Jobs started during the last d days.")
	cmd.Flags().StringVar(&FlagQacctE, "e", "", "Jobs started before end_time.")
	cmd.Flags().BoolVar(&FlagQacctEEnd, "E", false, "Use job end time instead of start time.")
	cmd.Flags().StringVar(&FlagQacctJ, "j", "", "List matching jobs by id or name.")
	cmd.Flags().StringVar(&FlagQacctO, "o", "", "List matching owners.")
	cmd.Flags().StringVar(&FlagQacctQ, "q", "", "List matching queue.")
	cmd.Flags().StringVar(&FlagQacctU, "u", "", "List matching owners.")

	return cmd
}

func qstat() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "qstat [flags] [job_id ...]",
		Short:   "Wrapper of cqueue command",
		Long:    "Wrapper of cqueue command.",
		GroupID: "sge",
		Args:    cobra.ArbitraryArgs,
		Run: func(cmd *cobra.Command, args []string) {
			if sgeHelpRequested(cmd) {
				_ = cmd.Help()
				os.Exit(util.ErrorSuccess)
			}

			if FlagQstatI && FlagQstatR {
				log.Error("qstat: error: options -i and -r are mutually exclusive")
				os.Exit(util.ErrorCmdArg)
			}

			cqueueArgs := make([]string, 0)
			singleLineMode := false

			if FlagQstatF {
				cqueueArgs = append(cqueueArgs, "--full")
			}
			if FlagQstatI {
				cqueueArgs = append(cqueueArgs, "--state", "pending,suspended")
				singleLineMode = true
			}
			if FlagQstatR {
				cqueueArgs = append(cqueueArgs, "--state", "running")
				singleLineMode = true
			}
			if FlagQstatQ != "" {
				cqueueArgs = append(cqueueArgs, "--partition", FlagQstatQ)
				singleLineMode = true
			}
			if FlagQstatU != "" && FlagQstatU != "*" {
				cqueueArgs = append(cqueueArgs, "--user", FlagQstatU)
				singleLineMode = true
			}
			if FlagQstatN {
				singleLineMode = true
			}
			if len(args) > 0 {
				cqueueArgs = append(cqueueArgs, "--job", strings.Join(args, ","))
			}

			if singleLineMode && !FlagQstatF {
				fmt.Printf("%s %s %s %s %s %s %s %s %s %s %s\n",
					"JOBID", "USER", "QUEUE", "NAME", "SESSID", "NDS", "TSK",
					"MEM", "REQTIME", "STATE", "ELAPSED")
				cqueueArgs = append(cqueueArgs, "--noheader")
				cqueueArgs = append(cqueueArgs, "--format", "%j %u %P %n - %N %C %M %l %t %e")
			}

			cqueue.RootCmd.SetArgs(cqueueArgs)
			err := cqueue.RootCmd.Execute()
			if err != nil {
				exitWithCommandError("qstat", err)
			} else {
				os.Exit(util.ErrorSuccess)
			}
		},
	}

	addConfigPathFlag(cmd, &cqueue.FlagConfigFilePath)
	cmd.Flags().BoolVar(&FlagQstatF, "f", false, "Display full job information.")
	cmd.Flags().BoolVar(&FlagQstatI, "i", false, "Display pending and suspended jobs.")
	cmd.Flags().BoolVar(&FlagQstatN, "n", false, "Use the single-line job display format with node information.")
	cmd.Flags().StringVar(&FlagQstatQ, "q", "", "Display jobs in the specified queue.")
	cmd.Flags().BoolVar(&FlagQstatR, "r", false, "Display running jobs.")
	cmd.Flags().StringVar(&FlagQstatU, "u", "", "Display jobs submitted by the specified user.")

	return cmd
}

func sgeHelpRequested(cmd *cobra.Command) bool {
	help, err := cmd.Flags().GetBool("help")
	return err == nil && help
}

func isSGEJobIDFilter(value string) bool {
	_, err := util.ParseJobIdSelectorList(value, ",")
	return err == nil
}

func buildQacctTimeRange() (string, string, error) {
	var start, end string

	if FlagQacctD > 0 {
		now := time.Now()
		start = now.AddDate(0, 0, -FlagQacctD).Format("2006-01-02T15:04:05")
		end = now.Format("2006-01-02T15:04:05")
	}

	if FlagQacctB != "" {
		beginAt, err := convertSGEDateTime(FlagQacctB)
		if err != nil {
			return "", "", err
		}
		start = beginAt
	}

	if FlagQacctE != "" {
		endAt, err := convertSGEDateTime(FlagQacctE)
		if err != nil {
			return "", "", err
		}
		end = endAt
	}

	return start, end, nil
}

func convertSGEDateTime(value string) (string, error) {
	parts := strings.Split(value, ".")
	if len(parts) > 2 {
		return "", fmt.Errorf("invalid -a value %q", value)
	}

	main := parts[0]
	seconds := 0
	if len(parts) == 2 {
		if len(parts[1]) != 2 {
			return "", fmt.Errorf("invalid -a value %q: seconds must be two digits", value)
		}
		sec, err := strconv.Atoi(parts[1])
		if err != nil {
			return "", fmt.Errorf("invalid -a value %q: %w", value, err)
		}
		seconds = sec
	}

	now := time.Now()
	var year, month, day, hour, minute int
	switch len(main) {
	case 8:
		year = now.Year()
		month = mustAtoi(main[0:2])
		day = mustAtoi(main[2:4])
		hour = mustAtoi(main[4:6])
		minute = mustAtoi(main[6:8])
	case 10:
		currentCentury := now.Year() / 100
		year = currentCentury*100 + mustAtoi(main[0:2])
		month = mustAtoi(main[2:4])
		day = mustAtoi(main[4:6])
		hour = mustAtoi(main[6:8])
		minute = mustAtoi(main[8:10])
	case 12:
		year = mustAtoi(main[0:4])
		month = mustAtoi(main[4:6])
		day = mustAtoi(main[6:8])
		hour = mustAtoi(main[8:10])
		minute = mustAtoi(main[10:12])
	default:
		return "", fmt.Errorf("invalid -a value %q: expected [[CC]YY]MMDDhhmm[.SS]", value)
	}

	ts := time.Date(year, time.Month(month), day, hour, minute, seconds, 0, time.Local)
	if ts.Year() != year || int(ts.Month()) != month || ts.Day() != day ||
		ts.Hour() != hour || ts.Minute() != minute || ts.Second() != seconds {
		return "", fmt.Errorf("invalid -a value %q", value)
	}

	return ts.Format("2006-01-02T15:04:05"), nil
}

func mustAtoi(value string) int {
	num, _ := strconv.Atoi(value)
	return num
}
