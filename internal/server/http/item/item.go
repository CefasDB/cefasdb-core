package item

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/CefasDb/cefasdb/internal/auth"
	"github.com/CefasDb/cefasdb/internal/catalog"
	"github.com/CefasDb/cefasdb/internal/compat/ddbjson"
	"github.com/CefasDb/cefasdb/internal/server/http/httpx"
	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/internal/tracing"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// ObserveFunc records a per-shard range-operation metric. item is nil
// when the handler has no body to weigh (e.g. a Delete request, or a
// GetItem that returned ErrItemNotFound) — the callback should fall
// back to len(pkBytes) in that case.
type ObserveFunc func(pkBytes []byte, item types.Item, started time.Time)

// Deps bundles every collaborator the item handlers need. internal/server
// builds it once during Server.Routes and passes it to New. The operations run
// on the shard that has each item.
type Deps struct {
	// Cat resolves table descriptors. Required.
	Cat *catalog.Catalog
	// Put, Delete and Get are required. A missing item is
	// types.ErrItemNotFound.
	Put    func(ctx context.Context, td types.TableDescriptor, item types.Item, opts pebble.PutOptions) error
	Delete func(ctx context.Context, td types.TableDescriptor, key types.Item, opts pebble.DeleteOptions) error
	Get    func(ctx context.Context, td types.TableDescriptor, key types.Item, strong bool) (types.Item, error)
	// BatchWrite applies the ops of each shard in one batch. Required.
	BatchWrite func(ctx context.Context, td types.TableDescriptor, ops []pebble.BatchOp) error
	// BatchGet preserves input order, with nil for missing items. Required.
	BatchGet func(ctx context.Context, table string, ks types.KeySchema, keys []types.Item) ([]types.Item, error)
	// EnsureStrongRead answers a strong read that another node must take, and
	// then returns false. nil lets every read through.
	EnsureStrongRead func(w http.ResponseWriter, r *http.Request) bool
	// WriteErr maps storage errors (NotLeader → 307, condition failed → 412,
	// throttled → 429, …) to HTTP responses. Required.
	WriteErr func(w http.ResponseWriter, r *http.Request, err error)
	// ObserveWrite records a write-side range metric. Optional; nil
	// skips observation.
	ObserveWrite ObserveFunc
	// ObserveRead records a read-side range metric. Optional; nil
	// skips observation.
	ObserveRead ObserveFunc
}

// Handlers carries the dependencies every item handler needs.
type Handlers struct {
	deps Deps
}

// New constructs the handler set. It does not validate Deps — the
// composition root is responsible for wiring every required field.
func New(deps Deps) *Handlers {
	return &Handlers{deps: deps}
}

type putItemRequest struct {
	Table     string                       `json:"table"`
	Item      map[string]ddbjson.Attribute `json:"item"`
	Condition string                       `json:"condition,omitempty"`
	Binds     map[string]ddbjson.Attribute `json:"binds,omitempty"`
}

type getItemRequest struct {
	Table       string                       `json:"table"`
	Key         map[string]ddbjson.Attribute `json:"key"`
	Consistency string                       `json:"consistency,omitempty"` // "" or "eventual" → local; "strong" → leader + barrier
}

type deleteItemRequest struct {
	Table     string                       `json:"table"`
	Key       map[string]ddbjson.Attribute `json:"key"`
	Condition string                       `json:"condition,omitempty"`
	Binds     map[string]ddbjson.Attribute `json:"binds,omitempty"`
}

type batchWriteOp struct {
	Op   string                       `json:"op"` // "put" | "delete"
	Item map[string]ddbjson.Attribute `json:"item,omitempty"`
	Key  map[string]ddbjson.Attribute `json:"key,omitempty"`
}

type batchWriteRequest struct {
	Table string         `json:"table"`
	Ops   []batchWriteOp `json:"ops"`
}

type batchGetRequest struct {
	Table string                         `json:"table"`
	Keys  []map[string]ddbjson.Attribute `json:"keys"`
}

// HandlePutItem serves /v1/PutItem.
func (h *Handlers) HandlePutItem(w http.ResponseWriter, r *http.Request) {
	ctx, span := tracing.Tracer().Start(r.Context(), "PutItem")
	defer span.End()
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	started := time.Now()
	var req putItemRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpx.WriteErr(w, http.StatusBadRequest, err)
		return
	}
	if !auth.RequireAnyScope(w, r,
		auth.TableScope(auth.ScopeItemWrite, req.Table),
		auth.WildcardScope(auth.ScopeItemWrite)) {
		return
	}
	td, err := h.deps.Cat.Describe(req.Table)
	if err != nil {
		httpx.WriteErr(w, http.StatusNotFound, err)
		return
	}
	item, err := ddbjson.DecodeItem(req.Item)
	if err != nil {
		httpx.WriteErr(w, http.StatusBadRequest, err)
		return
	}
	binds, err := ddbjson.DecodeBinds(req.Binds)
	if err != nil {
		httpx.WriteErr(w, http.StatusBadRequest, fmt.Errorf("binds: %w", err))
		return
	}
	pkBytes, err := pkBytesFromItem(item, td.KeySchema)
	if err != nil {
		httpx.WriteErr(w, http.StatusBadRequest, err)
		return
	}
	if err := h.deps.Put(ctx, td, item, pebble.PutOptions{Condition: req.Condition, Binds: binds}); err != nil {
		h.deps.WriteErr(w, r, err)
		return
	}
	h.observeWrite(pkBytes, item, started)
	httpx.WriteJSON(w, http.StatusOK, struct{}{})
}

// HandleGetItem serves /v1/GetItem.
func (h *Handlers) HandleGetItem(w http.ResponseWriter, r *http.Request) {
	ctx, span := tracing.Tracer().Start(r.Context(), "GetItem")
	defer span.End()
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	started := time.Now()
	var req getItemRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpx.WriteErr(w, http.StatusBadRequest, err)
		return
	}
	if !auth.RequireAnyScope(w, r,
		auth.TableScope(auth.ScopeItemRead, req.Table),
		auth.WildcardScope(auth.ScopeItemRead)) {
		return
	}
	strong := req.Consistency == "strong"
	if strong && h.deps.EnsureStrongRead != nil && !h.deps.EnsureStrongRead(w, r) {
		return
	}
	td, err := h.deps.Cat.Describe(req.Table)
	if err != nil {
		httpx.WriteErr(w, http.StatusNotFound, err)
		return
	}
	keyAttrs, err := ddbjson.DecodeItem(req.Key)
	if err != nil {
		httpx.WriteErr(w, http.StatusBadRequest, err)
		return
	}
	pkBytes, err := pkBytesFromItem(keyAttrs, td.KeySchema)
	if err != nil {
		httpx.WriteErr(w, http.StatusBadRequest, err)
		return
	}
	item, err := h.deps.Get(ctx, td, keyAttrs, strong)
	if errors.Is(err, types.ErrItemNotFound) {
		h.observeRead(pkBytes, nil, started)
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"found": false})
		return
	}
	if err != nil {
		h.deps.WriteErr(w, r, err)
		return
	}
	h.observeRead(pkBytes, item, started)
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"found": true,
		"item":  ddbjson.EncodeItem(item),
	})
}

// HandleDeleteItem serves /v1/DeleteItem.
func (h *Handlers) HandleDeleteItem(w http.ResponseWriter, r *http.Request) {
	ctx, span := tracing.Tracer().Start(r.Context(), "DeleteItem")
	defer span.End()
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	started := time.Now()
	var req deleteItemRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpx.WriteErr(w, http.StatusBadRequest, err)
		return
	}
	if !auth.RequireAnyScope(w, r,
		auth.TableScope(auth.ScopeItemDelete, req.Table),
		auth.WildcardScope(auth.ScopeItemDelete)) {
		return
	}
	td, err := h.deps.Cat.Describe(req.Table)
	if err != nil {
		httpx.WriteErr(w, http.StatusNotFound, err)
		return
	}
	keyAttrs, err := ddbjson.DecodeItem(req.Key)
	if err != nil {
		httpx.WriteErr(w, http.StatusBadRequest, err)
		return
	}
	binds, err := ddbjson.DecodeBinds(req.Binds)
	if err != nil {
		httpx.WriteErr(w, http.StatusBadRequest, fmt.Errorf("binds: %w", err))
		return
	}
	pkBytes, err := pkBytesFromItem(keyAttrs, td.KeySchema)
	if err != nil {
		httpx.WriteErr(w, http.StatusBadRequest, err)
		return
	}
	if err := h.deps.Delete(ctx, td, keyAttrs, pebble.DeleteOptions{Condition: req.Condition, Binds: binds}); err != nil {
		h.deps.WriteErr(w, r, err)
		return
	}
	h.observeWrite(pkBytes, nil, started)
	httpx.WriteJSON(w, http.StatusOK, struct{}{})
}

// HandleBatchWriteItem serves /v1/BatchWriteItem.
func (h *Handlers) HandleBatchWriteItem(w http.ResponseWriter, r *http.Request) {
	ctx, span := tracing.Tracer().Start(r.Context(), "BatchWriteItem")
	defer span.End()
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req batchWriteRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpx.WriteErr(w, http.StatusBadRequest, err)
		return
	}
	if !auth.RequireAnyScope(w, r,
		auth.TableScope(auth.ScopeItemWrite, req.Table),
		auth.WildcardScope(auth.ScopeItemWrite)) {
		return
	}
	td, err := h.deps.Cat.Describe(req.Table)
	if err != nil {
		httpx.WriteErr(w, http.StatusNotFound, err)
		return
	}

	ops := make([]pebble.BatchOp, 0, len(req.Ops))
	for i, raw := range req.Ops {
		switch raw.Op {
		case "put":
			item, err := ddbjson.DecodeItem(raw.Item)
			if err != nil {
				httpx.WriteErr(w, http.StatusBadRequest, fmt.Errorf("op %d: %w", i, err))
				return
			}
			ops = append(ops, pebble.BatchOp{Op: pebble.BatchOpPut, Item: item})
		case "delete":
			keyAttrs, err := ddbjson.DecodeItem(raw.Key)
			if err != nil {
				httpx.WriteErr(w, http.StatusBadRequest, fmt.Errorf("op %d: %w", i, err))
				return
			}
			ops = append(ops, pebble.BatchOp{Op: pebble.BatchOpDelete, Key: keyAttrs})
		default:
			httpx.WriteErr(w, http.StatusBadRequest, fmt.Errorf("op %d: unknown op %q", i, raw.Op))
			return
		}
	}
	if err := h.deps.BatchWrite(ctx, td, ops); err != nil {
		h.deps.WriteErr(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, struct{}{})
}

// HandleBatchGetItem serves /v1/BatchGetItem.
func (h *Handlers) HandleBatchGetItem(w http.ResponseWriter, r *http.Request) {
	ctx, span := tracing.Tracer().Start(r.Context(), "BatchGetItem")
	defer span.End()
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req batchGetRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpx.WriteErr(w, http.StatusBadRequest, err)
		return
	}
	if !auth.RequireAnyScope(w, r,
		auth.TableScope(auth.ScopeItemRead, req.Table),
		auth.WildcardScope(auth.ScopeItemRead)) {
		return
	}
	td, err := h.deps.Cat.Describe(req.Table)
	if err != nil {
		httpx.WriteErr(w, http.StatusNotFound, err)
		return
	}
	keys := make([]types.Item, 0, len(req.Keys))
	for i, raw := range req.Keys {
		k, err := ddbjson.DecodeItem(raw)
		if err != nil {
			httpx.WriteErr(w, http.StatusBadRequest, fmt.Errorf("key %d: %w", i, err))
			return
		}
		keys = append(keys, k)
	}
	items, err := h.deps.BatchGet(ctx, req.Table, td.KeySchema, keys)
	if err != nil {
		h.deps.WriteErr(w, r, err)
		return
	}
	out := make([]map[string]ddbjson.Attribute, len(items))
	for i, it := range items {
		if it == nil {
			out[i] = nil
			continue
		}
		out[i] = ddbjson.EncodeItem(it)
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"items": out})
}

func (h *Handlers) observeWrite(pkBytes []byte, item types.Item, started time.Time) {
	if h.deps.ObserveWrite == nil {
		return
	}
	h.deps.ObserveWrite(pkBytes, item, started)
}

func (h *Handlers) observeRead(pkBytes []byte, item types.Item, started time.Time) {
	if h.deps.ObserveRead == nil {
		return
	}
	h.deps.ObserveRead(pkBytes, item, started)
}

func pkBytesFromItem(item types.Item, ks types.KeySchema) ([]byte, error) {
	pkAttr, ok := item[ks.PK]
	if !ok {
		return nil, fmt.Errorf("%w: %q", types.ErrMissingKey, ks.PK)
	}
	return storage.AttrCanonicalBytes(pkAttr)
}
