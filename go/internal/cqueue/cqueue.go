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

package cqueue

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/util"
	"strconv"
	"time"

	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
)

var newCtldClient = util.GetClosableStubToCtldByConfig

func FillReqByCobraFlags() (*protos.QueryJobsInfoRequest, error) {
	req := protos.QueryJobsInfoRequest{
		OptionIncludeCompletedJobs: false,
		Mode:                       protos.QueryJobsInfoMode_QUERY_JOBS_INFO_QUEUE,
		OptionQueryStepsOnly:       FlagStep,
	}

	processors := []FilterProcessor{
		&StatesFilterProcessor{},
		&SelfProcessor{},
		&JobNamesProcessor{},
		&UserFilterProcessor{},
		&QosProcessor{},
		&AccountProcessor{},
		&ReservationsProcessor{},
		&PartitionsProcessor{},
		&JobIDsProcessor{},
		&StepIDsProcessor{},
		&JobTypesProcessor{},
		&LicensesProcessor{},
		&NodeNamesProcessor{},
	}

	for _, p := range processors {
		if err := p.Process(&req); err != nil {
			return nil, err
		}
	}

	if FlagNumLimit != 0 {
		req.NumLimit = FlagNumLimit
	}

	return &req, nil
}

func QueryJobsInfo() (*protos.QueryJobsInfoReply, error) {
	return queryJobsInfoWithConfig(util.ParseConfig(FlagConfigFilePath))
}

func queryJobsInfoWithConfig(config *util.Config) (*protos.QueryJobsInfoReply, error) {
	req, err := FillReqByCobraFlags()
	if err != nil {
		return &protos.QueryJobsInfoReply{}, err
	}

	client, closeClient := newCtldClient(config)
	if closeClient != nil {
		defer func() {
			_ = closeClient()
		}()
	}

	// set 10 seconds limit
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	reply, err := util.QueryJobsInfo(ctx, client, req)
	if err != nil {
		if rpcErr, ok := grpcstatus.FromError(err); ok {
			switch rpcErr.Code() {
			case grpccodes.DeadlineExceeded:
				return nil, util.NewCraneErrFromGrpc(util.ErrorBackend, err,
					"Query timed out due to large number of jobs. Please try with a smaller scope or use filters.",
				)
			case grpccodes.ResourceExhausted:
				return nil, util.NewCraneErrFromGrpc(util.ErrorNetwork, err,
					"Response too large for gRPC. Please reduce the query scope or avoid using -m with huge values.")
			default:
				return nil, util.NewCraneErrFromGrpc(util.ErrorNetwork, err, "Failed to query job queue")
			}
		} else {
			return nil, util.NewCraneErrFromGrpc(util.ErrorNetwork, err, "Failed to query job queue: %v", err)
		}
	}
	return reply, nil
}

func FillJobStatesReqByCobraFlags() (*protos.QueryJobStatesRequest, error) {
	stateList, err := util.ParseInRamJobStatusList(FlagFilterStates)
	if err != nil {
		return nil, util.NewCraneErr(util.ErrorCmdArg, err.Error())
	}
	return &protos.QueryJobStatesRequest{FilterStates: stateList, CountOnly: true}, nil
}

func QueryJobStates() (*protos.QueryJobStatesReply, error) {
	return queryJobStatesWithConfig(util.ParseConfig(FlagConfigFilePath))
}

func queryJobStatesWithConfig(config *util.Config) (*protos.QueryJobStatesReply, error) {
	req, err := FillJobStatesReqByCobraFlags()
	if err != nil {
		return &protos.QueryJobStatesReply{}, err
	}

	client, closeClient := newCtldClient(config)
	if closeClient != nil {
		defer func() {
			_ = closeClient()
		}()
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	reply, err := client.QueryJobStates(ctx, req)
	if err != nil {
		return nil, util.NewCraneErrFromGrpc(util.ErrorNetwork, err, "Failed to query queue state summary")
	}
	return reply, nil
}

func QueryJobStatesOutput() error {
	reply, err := QueryJobStates()
	if err != nil {
		return err
	}

	states := map[string]uint64{
		protos.JobStatus_Pending.String():    0,
		protos.JobStatus_Running.String():    0,
		protos.JobStatus_Completing.String(): 0,
	}
	for _, stateCount := range reply.GetStateCounts() {
		states[stateCount.GetState().String()] = stateCount.GetCount()
	}

	if FlagJson {
		out := struct {
			OK     bool              `json:"ok"`
			Total  uint64            `json:"total"`
			States map[string]uint64 `json:"states"`
		}{
			OK:     reply.GetOk(),
			Total:  reply.GetTotalCount(),
			States: states,
		}
		data, err := json.Marshal(out)
		if err != nil {
			return util.NewCraneErr(util.ErrorBackend, fmt.Sprintf("Failed to marshal queue count json: %v", err))
		}
		fmt.Println(string(data))
		return nil
	}

	if !FlagNoHeader {
		fmt.Println("STATE COUNT")
	}
	fmt.Printf("Total %d\n", reply.GetTotalCount())
	for _, stateCount := range reply.GetStateCounts() {
		fmt.Printf("%s %d\n", stateCount.GetState().String(), stateCount.GetCount())
	}
	return nil
}

func Query() error {
	if FlagCount {
		return QueryJobStatesOutput()
	}
	reply, err := QueryJobsInfo()
	if err != nil {
		return err
	}

	if FlagJson {
		return JsonOutput(reply)
	} else if FlagStep {
		return QueryStepsTableOutput(reply)
	} else {
		return QueryTableOutput(reply)
	}
}

func loopedQuery(iterate uint64) error {
	interval, err := time.ParseDuration(strconv.FormatUint(iterate, 10) + "s")
	if err != nil {
		return util.NewCraneErr(util.ErrorCmdArg, "Invalid time interval.")
	}
	return loopedSubQuery(interval)
}

func loopedSubQuery(interval time.Duration) error {
	for {
		fmt.Println(time.Now().String()[0:19])
		if err := Query(); err != nil {
			return err
		}
		time.Sleep(time.Duration(interval.Nanoseconds()))
		fmt.Println()
	}
}
