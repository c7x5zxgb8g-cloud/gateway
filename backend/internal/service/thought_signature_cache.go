package service

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/antigravity"
)

const (
	// ThoughtSignatureCacheTTL is the distributed cache TTL for upstream thought signatures (2h).
	ThoughtSignatureCacheTTL = 2 * time.Hour

	// ThoughtSignatureMinRealLength is the minimum byte length required for a real thought signature.
	ThoughtSignatureMinRealLength = antigravity.ThoughtSignatureMinRealLength

	thoughtSignatureToolKeyPrefix    = "ag:tsig:tool:"
	thoughtSignatureSessionKeyPrefix = "ag:tsig:sess:"
)

// IsValidRealThoughtSignature trims whitespace and returns true only if sig has
// length >= ThoughtSignatureMinRealLength (32) and is not a known dummy/placeholder signature.
func IsValidRealThoughtSignature(sig string) bool {
	return antigravity.IsRealThoughtSignature(sig)
}

// BuildToolThoughtSignatureKey returns the Redis key for a tool-level thought signature:
// ag:tsig:tool:{groupID}:{accountID}:{toolCallID}
func BuildToolThoughtSignatureKey(groupID, accountID int64, toolCallID string) string {
	return fmt.Sprintf("%s%d:%d:%s", thoughtSignatureToolKeyPrefix, groupID, accountID, strings.TrimSpace(toolCallID))
}

// BuildSessionThoughtSignatureKey returns the Redis key for a session-level thought signature:
// ag:tsig:sess:{groupID}:{accountID}:{sessionHash}
func BuildSessionThoughtSignatureKey(groupID, accountID int64, sessionHash string) string {
	return fmt.Sprintf("%s%d:%d:%s", thoughtSignatureSessionKeyPrefix, groupID, accountID, strings.TrimSpace(sessionHash))
}

// ThoughtSignatureCache provides distributed storage for upstream thought signatures,
// strictly isolated by (groupID, accountID) to prevent cross-account signature contamination.
type ThoughtSignatureCache interface {
	// SetToolSignature stores a real thought signature for a tool call with a 2h TTL.
	// It is a no-op if toolCallID is empty or !IsValidRealThoughtSignature(sig).
	SetToolSignature(ctx context.Context, groupID, accountID int64, toolCallID, sig string) error

	// GetToolSignaturesBatch fetches thought signatures for multiple toolCallIDs in one
	// Redis Cluster-safe pipelined batch of single-key GET commands (never cross-slot MGET).
	GetToolSignaturesBatch(ctx context.Context, groupID, accountID int64, toolCallIDs []string) (map[string]string, error)

	// SetSessionSignature stores a real session-level thought signature with a 2h TTL.
	// It is a no-op if sessionHash is empty or !IsValidRealThoughtSignature(sig).
	SetSessionSignature(ctx context.Context, groupID, accountID int64, sessionHash, sig string) error

	// GetSessionSignature retrieves a cached session-level thought signature, returning ""
	// on cache miss or if the stored value is not a valid real signature.
	GetSessionSignature(ctx context.Context, groupID, accountID int64, sessionHash string) (string, error)
}
