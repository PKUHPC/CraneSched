package cfored

import (
	"testing"

	"github.com/PKUHPC/CraneSched/go/generated/protos"
)

// A killed client cannot run cleanup. The server must release both a pending
// submission and an allocated job, and retry if Ctld disconnects before ACK.
func TestCallocDisconnectReleasesAllocation(t *testing.T) {
	for _, allocated := range []bool{false, true} {
		name := "before_id"
		if allocated {
			name = "after_allocation"
		}
		t.Run(name, func(t *testing.T) {
			f := startCforedTest(t)
			c := registerTest(t, f.ctld)
			stream, cancel := submitCallocTest(t, f, c, 7001)
			if !allocated {
				cancel()
			}
			c.replies <- jobIDReplyTest(7001)
			if allocated {
				if r, err := stream.Recv(); err != nil || !r.GetPayloadJobIdReply().GetOk() {
					t.Fatalf("ID reply: %v, %v", r, err)
				}
				c.replies <- &protos.StreamCtldReply{
					Type:    protos.StreamCtldReply_JOB_RES_ALLOC_REPLY,
					Payload: &protos.StreamCtldReply_PayloadJobResAllocReply{PayloadJobResAllocReply: &protos.StreamCtldReply_JobResAllocatedReply{Ok: true, JobId: 7001, StepId: 1}},
				}
				if r, err := stream.Recv(); err != nil || !r.GetPayloadJobAllocReply().GetOk() {
					t.Fatalf("allocation reply: %v, %v", r, err)
				}
				cancel()
			}
			check := func(c *testCtldStream) {
				t.Helper()
				r := receiveTest(t, c.requests)
				p := r.GetPayloadJobCompleteReq()
				if r.Type != protos.StreamCforedRequest_JOB_COMPLETION_REQUEST || p.JobId != 7001 || p.StepId != 1 || p.InteractiveType != protos.InteractiveJobType_Calloc || p.Status != protos.JobStatus_Cancelled {
					t.Fatalf("wrong cleanup: %v", r)
				}
			}
			check(c)
			close(c.disconnect)
			c = registerTest(t, f.ctld)
			check(c)
			c.replies <- completionAckTest(7001)
			eventuallyTest(t, func() bool {
				gVars.ctldReplyChannelMapMtx.Lock()
				defer gVars.ctldReplyChannelMapMtx.Unlock()
				return len(gVars.ctldReplyChannelMapByStep) == 0
			})
			assertNoSessionsTest(t)
		})
	}
}
