package table

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/CefasDb/cefasdb/internal/auth"
	"github.com/CefasDb/cefasdb/internal/catalog"
	"github.com/CefasDb/cefasdb/internal/server/http/httpx"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/internal/tracing"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// FanOutFunc replicates a freshly-created table descriptor to every
// shard the server manages so writes routed to any shard can resolve
// the schema locally. Shard 0 already has it via Catalog.Create. The
// table package never knows how many shards exist — that detail
// stays in pkg/api where the cluster.Manager lives.
type FanOutFunc func(td types.TableDescriptor)

// Handlers carries the dependencies every table handler needs. Build
// it once during pkg/api.Server.Routes and let the server register
// the methods with its existing middleware stack.
type Handlers struct {
	cat    *catalog.Catalog
	fanOut FanOutFunc
}

// New constructs the handler set. fanOut may be nil — in that case
// Create skips the replication step (single-shard / dev mode).
func New(cat *catalog.Catalog, fanOut FanOutFunc) *Handlers {
	return &Handlers{cat: cat, fanOut: fanOut}
}

type createTableRequest struct {
	Name                string                         `json:"name"`
	KeySchema           jsonKeySchema                  `json:"keySchema"`
	GSIs                []types.GSIDescriptor          `json:"gsis,omitempty"`
	SpatialIndexes      []types.SpatialIndexDescriptor `json:"spatialIndexes,omitempty"`
	TextIndexes         []types.TextIndexDescriptor    `json:"textIndexes,omitempty"`
	TTLAttribute        string                         `json:"ttlAttribute,omitempty"`
	StorageClass        string                         `json:"storageClass,omitempty"`
	StreamSpecification *types.StreamSpecification     `json:"streamSpecification,omitempty"`
}

type jsonKeySchema struct {
	PK string `json:"pk"`
	SK string `json:"sk,omitempty"`
}

// HandleTables serves /v1/tables: POST creates a table, GET lists
// every table descriptor.
func (h *Handlers) HandleTables(w http.ResponseWriter, r *http.Request) {
	_, span := tracing.Tracer().Start(r.Context(), "Tables")
	defer span.End()
	switch r.Method {
	case http.MethodPost:
		h.create(w, r)
	case http.MethodGet:
		h.list(w, r)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// HandleTable serves /v1/tables/<name>: GET describes a single table.
func (h *Handlers) HandleTable(w http.ResponseWriter, r *http.Request) {
	_, span := tracing.Tracer().Start(r.Context(), "Table")
	defer span.End()
	name := r.URL.Path[len("/v1/tables/"):]
	if name == "" {
		httpx.WriteErr(w, http.StatusBadRequest, fmt.Errorf("table name required"))
		return
	}
	if !auth.RequireAnyScope(w, r, auth.TableScopes(auth.ScopeTableDescribe, name)...) {
		return
	}
	td, err := h.cat.Describe(name)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, types.ErrTableNotFound) {
			status = http.StatusNotFound
		}
		httpx.WriteErr(w, status, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, td)
}

func (h *Handlers) create(w http.ResponseWriter, r *http.Request) {
	// The body names the table, so the per-table scope is checked after
	// decoding it.
	var req createTableRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpx.WriteErr(w, http.StatusBadRequest, err)
		return
	}
	if !auth.RequireAnyScope(w, r, auth.TableScopes(auth.ScopeTableCreate, req.Name)...) {
		return
	}
	td := types.TableDescriptor{
		Name:                req.Name,
		KeySchema:           types.KeySchema{PK: req.KeySchema.PK, SK: req.KeySchema.SK},
		GSIs:                req.GSIs,
		SpatialIndexes:      req.SpatialIndexes,
		TextIndexes:         req.TextIndexes,
		TTLAttribute:        req.TTLAttribute,
		StorageClass:        req.StorageClass,
		StreamSpecification: req.StreamSpecification,
	}
	if err := h.cat.Create(td); err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, types.ErrTableAlreadyExists) {
			status = http.StatusConflict
		}
		if errors.Is(err, pebble.ErrNotLeader) || errors.Is(err, pebble.ErrDraining) {
			status = http.StatusServiceUnavailable
		}
		httpx.WriteErr(w, status, err)
		return
	}
	created, err := h.cat.Describe(td.Name)
	if err != nil {
		httpx.WriteErr(w, http.StatusInternalServerError, err)
		return
	}
	if h.fanOut != nil {
		h.fanOut(created)
	}
	httpx.WriteJSON(w, http.StatusCreated, created)
}

func (h *Handlers) list(w http.ResponseWriter, r *http.Request) {
	if !auth.RequireAnyScope(w, r, auth.ScopeTableDescribe) {
		return
	}
	httpx.WriteJSON(w, http.StatusOK, h.cat.List())
}

// HandleUpdateTimeToLive exposes the existing TTL configuration operation over
// HTTP. Native text-table expiration is immutable to prevent resurrection.
func (h *Handlers) HandleUpdateTimeToLive(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		Table         string `json:"table"`
		AttributeName string `json:"attributeName"`
		Enabled       bool   `json:"enabled"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16384))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		httpx.WriteErr(w, http.StatusBadRequest, err)
		return
	}
	if !auth.RequireAnyScope(w, r, auth.TableScopes(auth.ScopeTableCreate, req.Table)...) {
		return
	}
	td, err := h.cat.Describe(req.Table)
	if err != nil {
		httpx.WriteErr(w, http.StatusNotFound, err)
		return
	}
	if req.Enabled && req.AttributeName == "" {
		httpx.WriteErr(w, http.StatusBadRequest, fmt.Errorf("attributeName required"))
		return
	}
	attribute := ""
	if req.Enabled {
		attribute = req.AttributeName
	}
	if td.TTLAttribute != attribute {
		if td.TTLAttribute != "" || len(td.TextIndexes) > 0 {
			httpx.WriteErr(w, http.StatusConflict, fmt.Errorf("existing TTL attribute is immutable through this operation"))
			return
		}
		td.TTLAttribute = attribute
		if err := h.cat.UpdateTable(td); err != nil {
			httpx.WriteErr(w, http.StatusBadRequest, err)
			return
		}
		if h.fanOut != nil {
			h.fanOut(td)
		}
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"ttlAttribute": td.TTLAttribute})
}
