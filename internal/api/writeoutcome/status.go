// Package writeoutcome carries write outcomes across the cluster RPC boundary.
package writeoutcome

import (
	"strconv"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const domain = "nucladb"
const notStarted = "WRITE_NOT_STARTED"
const BatchIncomplete = "BATCH_UPSERT_INCOMPLETE"

// NotStarted marks a failure before any mutation was attempted.
func NotStarted(err error) error {
	return WithInfo(err, notStarted, nil)
}

func IsNotStarted(err error) bool {
	return Info(err, notStarted) != nil
}

// Info extracts a write outcome without exposing unrelated gRPC details.
func Info(err error, reason string) *errdetails.ErrorInfo {
	for _, detail := range status.Convert(err).Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok && info.Domain == domain && info.Reason == reason {
			return info
		}
	}
	return nil
}

func WithInfo(err error, reason string, metadata map[string]string) error {
	st, detailErr := status.Convert(err).WithDetails(&errdetails.ErrorInfo{
		Domain: domain, Reason: reason, Metadata: metadata,
	})
	if detailErr != nil {
		return err
	}
	return st.Err()
}

// AfterLocalBatch combines a routed failure with already-confirmed local
// writes. Routed item indices refer to a sub-batch, so report counts only.
func AfterLocalBatch(err error, local, routed int) error {
	confirmed, notStarted := local, 0
	if info := Info(err, BatchIncomplete); info != nil {
		routedConfirmed, _ := strconv.Atoi(info.Metadata["confirmed"])
		confirmed += routedConfirmed
		notStarted, _ = strconv.Atoi(info.Metadata["not_started"])
	} else if IsNotStarted(err) {
		notStarted = routed
	}
	unknown := local + routed - confirmed - notStarted
	code := status.Code(err)
	if code == codes.ResourceExhausted {
		code = codes.Aborted
	}
	err = status.Errorf(code, "batch incomplete (%d confirmed, %d not started, %d unknown); routed writes failed: %s",
		confirmed, notStarted, unknown, status.Convert(err).Message())
	return WithInfo(err, BatchIncomplete, map[string]string{
		"confirmed": strconv.Itoa(confirmed), "not_started": strconv.Itoa(notStarted), "unknown": strconv.Itoa(unknown),
	})
}
