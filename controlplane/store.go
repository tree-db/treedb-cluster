package controlplane

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"treedb.dev/objstore"
)

const stateObjectSuffix = "controlplane/state.json"

// MetadataStore persists authoritative ClusterState using optimistic
// compare-and-swap (CAS) fencing tokens / ETags.
type MetadataStore interface {
	// Load returns the latest ClusterState and its opaque CAS token.
	// When no state has been persisted yet, Load returns (nil, "", ErrNotFound).
	Load(ctx context.Context) (*ClusterState, string, error)

	// CompareAndSwap atomically creates (when expectedToken == "") or updates
	// (when expectedToken != "") ClusterState, returning the new CAS token.
	// On token mismatch or competing creation, CompareAndSwap fails closed with
	// ErrConflict.
	CompareAndSwap(ctx context.Context, expectedToken string, next *ClusterState) (newToken string, err error)
}

// MemoryStore is a thread-safe, deep-copying in-memory CAS MetadataStore for
// unit tests and local development.
type MemoryStore struct {
	mu     sync.RWMutex
	exists bool
	seq    uint64
	token  string
	state  *ClusterState
}

var _ MetadataStore = (*MemoryStore)(nil)

// NewMemoryStore constructs an empty MemoryStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{}
}

// Load returns a deep copy of the stored ClusterState and its current CAS token.
func (s *MemoryStore) Load(ctx context.Context) (*ClusterState, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	if !s.exists || s.state == nil {
		return nil, "", ErrNotFound
	}
	return ensureStateMaps(s.state.Clone()), s.token, nil
}

// CompareAndSwap atomically creates or replaces the stored ClusterState when
// expectedToken matches the current token.
func (s *MemoryStore) CompareAndSwap(ctx context.Context, expectedToken string, next *ClusterState) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if next == nil {
		return "", fmt.Errorf("%w: next cluster state is nil", ErrInvalidArgument)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if expectedToken == "" {
		if s.exists {
			return "", fmt.Errorf("%w: cluster state already exists (current token %q)", ErrConflict, s.token)
		}
	} else {
		if !s.exists || s.token != expectedToken {
			return "", fmt.Errorf("%w: expected token %q != current token %q", ErrConflict, expectedToken, s.token)
		}
	}

	s.seq++
	s.token = "mem-etag-" + strconv.FormatUint(s.seq, 10)
	s.state = ensureStateMaps(next.Clone())
	s.exists = true
	return s.token, nil
}

// ObjStoreMetadataStore persists ClusterState as a CAS-fenced JSON document at
// <prefix>/controlplane/state.json backed by objstore.ConditionalBackend and
// objstore.GetWithETagBackend.
type ObjStoreMetadataStore struct {
	backend objstore.Backend
	cond    objstore.ConditionalBackend
	gwe     objstore.GetWithETagBackend
	key     string
}

var _ MetadataStore = (*ObjStoreMetadataStore)(nil)

// NewObjStoreMetadataStore constructs an ObjStoreMetadataStore rooted at
// <prefix>/controlplane/state.json.
func NewObjStoreMetadataStore(backend objstore.Backend, prefix string) (*ObjStoreMetadataStore, error) {
	if backend == nil {
		return nil, fmt.Errorf("%w: objstore backend is nil", ErrInvalidArgument)
	}
	cond, ok := backend.(objstore.ConditionalBackend)
	if !ok {
		return nil, fmt.Errorf("%w: backend must implement objstore.ConditionalBackend: %w", ErrInvalidArgument, errors.ErrUnsupported)
	}
	gwe, ok := backend.(objstore.GetWithETagBackend)
	if !ok {
		return nil, fmt.Errorf("%w: backend must implement objstore.GetWithETagBackend: %w", ErrInvalidArgument, errors.ErrUnsupported)
	}

	return &ObjStoreMetadataStore{
		backend: backend,
		cond:    cond,
		gwe:     gwe,
		key:     joinStateKey(prefix, stateObjectSuffix),
	}, nil
}

// Key returns the full object-store key used for ClusterState persistence.
func (s *ObjStoreMetadataStore) Key() string {
	return s.key
}

// Load reads <prefix>/controlplane/state.json and its authoritative ETag.
func (s *ObjStoreMetadataStore) Load(ctx context.Context) (*ClusterState, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}

	raw, etag, err := s.gwe.GetWithETag(ctx, s.key)
	if err != nil {
		if errors.Is(err, objstore.ErrNotFound) {
			return nil, "", ErrNotFound
		}
		return nil, "", fmt.Errorf("controlplane: load %q: %w", s.key, err)
	}

	var st ClusterState
	if err := json.Unmarshal(raw, &st); err != nil {
		return nil, "", fmt.Errorf("controlplane: decode %q: %w", s.key, err)
	}
	return ensureStateMaps(&st), strings.TrimSpace(etag), nil
}

// CompareAndSwap atomically writes ClusterState using PutIfAbsent (when
// expectedToken == "") or PutIfMatch (when expectedToken != ""), returning
// ErrConflict on objstore.ErrPreconditionFailed.
func (s *ObjStoreMetadataStore) CompareAndSwap(ctx context.Context, expectedToken string, next *ClusterState) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if next == nil {
		return "", fmt.Errorf("%w: next cluster state is nil", ErrInvalidArgument)
	}

	payload, err := json.Marshal(ensureStateMaps(next.Clone()))
	if err != nil {
		return "", fmt.Errorf("controlplane: encode cluster state: %w", err)
	}

	var newETag string
	if strings.TrimSpace(expectedToken) == "" {
		newETag, err = s.cond.PutIfAbsent(ctx, s.key, payload, "application/json")
	} else {
		newETag, err = s.cond.PutIfMatch(ctx, s.key, payload, "application/json", expectedToken)
	}
	if err != nil {
		if errors.Is(err, objstore.ErrPreconditionFailed) {
			return "", fmt.Errorf("%w: %w", ErrConflict, err)
		}
		return "", fmt.Errorf("controlplane: cas %q: %w", s.key, err)
	}
	return strings.TrimSpace(newETag), nil
}

func joinStateKey(prefix, suffix string) string {
	p := strings.Trim(strings.TrimSpace(prefix), "/")
	s := strings.Trim(strings.TrimSpace(suffix), "/")
	if p == "" {
		return s
	}
	if s == "" {
		return p
	}
	return p + "/" + s
}

func ensureStateMaps(st *ClusterState) *ClusterState {
	if st == nil {
		return NewClusterState()
	}
	if st.Nodes == nil {
		st.Nodes = make(map[string]*NodeInfo)
	}
	if st.Partitions == nil {
		st.Partitions = make(map[string]*PartitionDescriptor)
	}
	return st
}
