package cache

import (
	"encoding/json"
	"fmt"
	"github.com/aerospike/aerospike-client-go/types"
	"time"
)

const (
	TypeReadMulti  = "warmup"
	TypeReadSingle = "lazy"
	TypeWrite      = "write"
	TypeNone       = "none"

	ErrorNone                      = ""
	ErrorTypeTimeout               = "aerospike timeout error"
	ErrorTypeServerUnavailable     = "aerospike server unavailable node"
	ErrorTypeServerGeneric         = "aerospike error occured"
	ErrorTypeCurrentlyNotAvailable = "aerospike currently not available"
)

// IndexPopulation declares the exact scalar groups for which an Aerospike fill
// computes complete results. Supply it only to IndexBy. An empty slice covers
// no groups. A selected group with no rows is published as a known empty result.
// A lookup containing any other group misses and can use ordinary SQL fallback.
type IndexPopulation struct {
	// ReturnedGroupsOnly publishes observed complete groups. Unobserved keys miss.
	// Use Values instead when the prequery can also identify covered empty groups.
	ReturnedGroupsOnly bool
	Values             []any
}

// IndexCoverage reports the distinct requested scalar keys covered by one selected
// population generation. Values includes published empty groups. Each caller
// owns its destination for one read and consumes it only after a successful read.
type IndexCoverage struct {
	Column     string
	Generation string
	Values     []any
}

type (
	Type       string
	ErrorType  string
	AllowSmart bool

	WarmupIdentityMeta struct {
		Source string
		Detail string
	}

	//Refresh forecase cache refresh
	Refresh bool
	//ParmetrizedQuery abstraction to represent data optimisation with caching and custom pagination
	ParmetrizedQuery struct {
		// Coverage opts a read-only lookup into independent per-key results for a
		// scalar population index. Uncovered keys may be omitted from this read.
		Coverage     *IndexCoverage `json:"-"`
		By           string
		ByColumns    []string
		InTuples     [][]interface{}
		SQL          string
		IdentitySQL  string
		Ordered      bool //SQL uses order by indexby column
		Args         []interface{}
		IdentityArgs []interface{}
		StoredFields []ProjectionField
		// RequestedFields describes the caller's logical projection for warmup subset reads.
		RequestedFields []ProjectionField
		In              []interface{}
		Offset          int
		Limit           int
		OnSkip          func(values []interface{}) error

		marshalArgs         []byte
		marshalIdentityArgs []byte
		initialized         bool
	}

	Stats struct {
		Type           Type
		RecordsCounter int
		Key            string
		WarmupKey      string
		MarkerKey      string
		Dataset        string
		Namespace      string
		FoundWarmup    bool             `json:",omitempty"`
		FoundLazy      bool             `json:",omitempty"`
		ErrorType      string           `json:",omitempty"`
		ErrorCode      types.ResultCode `json:",omitempty"`
		ExpiryTime     *time.Time
		CreatedTime    *time.Time `json:",omitempty"`
	}
)

// PublicationOnly reports whether an independent-key lookup can use just the
// generation marker and its scalar groups. Ordinary Get callers ignore it.
func (m *ParmetrizedQuery) PublicationOnly() bool {
	return m != nil && m.Coverage != nil && m.By != "" && len(m.ByColumns) == 0 && len(m.In) > 0 && m.Offset == 0 && m.Limit == 0
}

func (s *Stats) Init() {
	s.CreatedTime = nil
	s.ExpiryTime = nil
	s.Type = TypeNone
	s.RecordsCounter = 0
	s.WarmupKey = ""
	s.MarkerKey = ""
}

func (s *Stats) FoundAny() bool {
	return s.FoundLazy || s.FoundWarmup
}

func (m *ParmetrizedQuery) Init() {
	if m.initialized {
		return
	}

	m.initialized = true
	if m.Args == nil {
		m.Args = []interface{}{}
	}
	if m.IdentitySQL != "" && m.IdentityArgs == nil {
		m.IdentityArgs = []interface{}{}
	}
}

func (m *ParmetrizedQuery) MarshalArgs() ([]byte, error) {
	if m.marshalArgs != nil {
		return m.marshalArgs, nil
	}

	var err error
	m.marshalArgs, err = json.Marshal(m.Args)
	return m.marshalArgs, err
}

func (m *ParmetrizedQuery) MarshalIdentityArgs() ([]byte, error) {
	if m.marshalIdentityArgs != nil {
		return m.marshalIdentityArgs, nil
	}

	if m.IdentityArgs == nil {
		m.IdentityArgs = []interface{}{}
	}

	var err error
	m.marshalIdentityArgs, err = json.Marshal(m.IdentityArgs)
	return m.marshalIdentityArgs, err
}

func (m *ParmetrizedQuery) WarmupIdentity() (string, []interface{}, []byte, error) {
	identitySQL, identityArgs, argsMarshal, _, err := m.WarmupIdentityResolved()
	return identitySQL, identityArgs, argsMarshal, err
}

func (m *ParmetrizedQuery) WarmupIdentityResolved() (string, []interface{}, []byte, WarmupIdentityMeta, error) {
	m.Init()

	if m.IdentitySQL == "" {
		if len(m.IdentityArgs) > 0 {
			return "", nil, nil, WarmupIdentityMeta{}, fmt.Errorf("invalid warmup identity: identity args provided without identity SQL")
		}
		if identitySQL, identityArgs, ok, reason := deriveWarmupIdentityFromSQL(m.SQL, m.Args, m.By); ok {
			marshalArgs, err := json.Marshal(identityArgs)
			return identitySQL, identityArgs, marshalArgs, WarmupIdentityMeta{Source: "heuristic", Detail: reason}, err
		}
		marshalArgs, err := m.MarshalArgs()
		return m.SQL, m.Args, marshalArgs, WarmupIdentityMeta{Source: "execution", Detail: "default_execution_identity"}, err
	}

	marshalArgs, err := m.MarshalIdentityArgs()
	if err != nil {
		return "", nil, nil, WarmupIdentityMeta{}, err
	}
	return m.IdentitySQL, m.IdentityArgs, marshalArgs, WarmupIdentityMeta{Source: "explicit", Detail: "identity_fields_present"}, nil
}

// CreatedAt exposes creation time as an optional capability for consumers that
// support both older and newer native cache implementations.
func (s *Stats) CreatedAt() *time.Time {
	if s == nil {
		return nil
	}
	return s.CreatedTime
}
