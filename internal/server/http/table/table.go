package table

import (
	"context"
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

// Shards keeps the copies of the table descriptors on every shard but the first,
// where the catalog is. The table package never knows how many shards exist — that
// detail stays in internal/server where the cluster.Manager lives. In
// single-shard / dev mode the zero value will do.
type Shards struct {
	// Lock keeps splits and range moves from a table that is being changed.
	Lock func() (unlock func())
	// Create creates a table on every shard, and returns its descriptor.
	Create func(context.Context, types.TableDescriptor) (types.TableDescriptor, error)
	Update func(types.TableDescriptor)
}

// Handlers carries the dependencies every table handler needs. Build
// it once during pkg/api.Server.Routes and let the server register
// the methods with its existing middleware stack.
type Handlers struct {
	cat    *catalog.Catalog
	shards Shards
}

// New constructs the handler set.
func New(cat *catalog.Catalog, shards Shards) *Handlers {
	if shards.Create == nil {
		shards.Create = func(_ context.Context, td types.TableDescriptor) (types.TableDescriptor, error) {
			if err := cat.Create(td); err != nil {
				return td, err
			}
			return cat.Describe(td.Name)
		}
	}
	return &Handlers{cat: cat, shards: shards}
}

func (h *Handlers) lock() (unlock func()) {
	if h.shards.Lock == nil {
		return func() {}
	}
	return h.shards.Lock()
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
	created, err := h.shards.Create(r.Context(), td)
	if err != nil {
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
	defer h.lock()()
	if _, err := h.cat.Describe(req.Table); err != nil {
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
	immutable := errors.New("existing TTL attribute is immutable through this operation")
	changed := false
	td, err := h.cat.ChangeTable(req.Table, func(td *types.TableDescriptor) error {
		switch {
		case td.TTLAttribute == attribute:
			return catalog.NoChange
		case td.TTLAttribute != "" || len(td.TextIndexes) > 0:
			return immutable
		}
		td.TTLAttribute, changed = attribute, true
		return nil
	})
	switch {
	case errors.Is(err, immutable):
		httpx.WriteErr(w, http.StatusConflict, err)
		return
	case err != nil:
		httpx.WriteErr(w, http.StatusBadRequest, err)
		return
	case changed && h.shards.Update != nil:
		h.shards.Update(td)
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"ttlAttribute": td.TTLAttribute})
}
