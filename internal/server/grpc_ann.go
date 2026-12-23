package server

import (
	"context"
	"fmt"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/core/index"
	"github.com/CefasDb/cefasdb/internal/core/model"
	cquery "github.com/CefasDb/cefasdb/internal/core/query"
	"github.com/CefasDb/cefasdb/pkg/plugin"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
	"github.com/CefasDb/cefasdb/pkg/types"
)

const annVectorBind = ":vector"

type annTopKResult struct {
	rows           []cquery.TopKResult
	candidateCount int
}

var exactTopKScanFallbackHook func(table, field, explicit string)

func (s *GRPCServer) findANNDescriptor(table, field string, target model.AttributeValue) (index.Descriptor, annConfig, bool, error) {
	descs, err := s.db.PluginIndexDescriptorsOf(table)
	if err != nil {
		return index.Descriptor{}, annConfig{}, false, err
	}
	for _, desc := range descs {
		if !strings.EqualFold(desc.PluginName, "ann") {
			continue
		}
		cfg, err := parseANNConfig(desc.PluginConfig)
		if err != nil {
			return index.Descriptor{}, annConfig{}, false, err
		}
		if cfg.Field != field {
			continue
		}
		if cfg.Metric == "" {
			cfg.Metric = "cosine"
		}
		if cfg.Dim > 0 {
			if got := attrVectorDim(target); got > 0 && got != cfg.Dim {
				return index.Descriptor{}, annConfig{}, false, fmt.Errorf("ann: target dim %d != index dim %d", got, cfg.Dim)
			}
		}
		return desc, cfg, true, nil
	}
	return index.Descriptor{}, annConfig{}, false, nil
}

func (s *GRPCServer) indexedANNTopK(ctx context.Context, table, field string, target model.AttributeValue, limit int, explicitMetric string) (annTopKResult, bool, error) {
	if limit <= 0 {
		return annTopKResult{}, false, status.Error(codes.InvalidArgument, "ann limit must be > 0")
	}
	stored, cfg, ok, err := s.findANNDescriptor(table, field, target)
	if err != nil || !ok {
		return annTopKResult{}, ok, err
	}
	if explicit := strings.TrimSpace(explicitMetric); explicit != "" && !strings.EqualFold(explicit, cfg.Metric) {
		return annTopKResult{}, true, status.Errorf(codes.InvalidArgument,
			"distance_operator %q does not match ann index metric %q", explicit, cfg.Metric)
	}
	x, err := s.pluginIndexOf(stored)
	if err != nil {
		return annTopKResult{}, true, err
	}
	distPlug, ok := s.pluginRegistry().Lookup(cfg.Metric)
	if !ok {
		return annTopKResult{}, true, status.Errorf(codes.NotFound, "distance plugin %q not registered", cfg.Metric)
	}
	dist, ok := distPlug.(plugin.DistancePlugin)
	if !ok {
		return annTopKResult{}, true, status.Errorf(codes.InvalidArgument, "plugin %q is not a DistancePlugin", cfg.Metric)
	}
	eng, err := cquery.NewTopK(dist, field, target, limit)
	if err != nil {
		return annTopKResult{}, true, status.Error(codes.InvalidArgument, err.Error())
	}
	found, err := s.queryPluginIndex(ctx, x, pluginQuery{
		binds: map[string]model.AttributeValue{annVectorBind: target}, limit: limit, first: limit,
	})
	if err != nil {
		return annTopKResult{}, true, err
	}
	for _, c := range found {
		if err := eng.Observe(c.Key); err != nil {
			return annTopKResult{}, true, status.Errorf(codes.InvalidArgument, "observe: %v", err)
		}
	}
	return annTopKResult{rows: eng.Result(), candidateCount: len(found)}, true, nil
}

func (s *GRPCServer) exactScanTopK(ctx context.Context, table, field string, target model.AttributeValue, limit int, dist cquery.DistanceOp, explicit string) ([]cquery.TopKResult, int, error) {
	if exactTopKScanFallbackHook != nil {
		exactTopKScanFallbackHook(table, field, explicit)
	}
	eng, err := cquery.NewTopK(dist, field, target, limit)
	if err != nil {
		return nil, 0, status.Error(codes.InvalidArgument, err.Error())
	}
	scanned := 0
	err = s.scanTable(ctx, table, func(item types.Item) (bool, error) {
		scanned++
		if err := eng.Observe(item); err != nil {
			return false, status.Errorf(codes.InvalidArgument, "observe: %v", err)
		}
		return true, nil
	})
	if err != nil {
		return nil, 0, mapWriteMutationErr(err)
	}
	return eng.Result(), scanned, nil
}

func topKRowsToPB(rows []cquery.TopKResult) []*cefaspb.TopKRow {
	out := make([]*cefaspb.TopKRow, 0, len(rows))
	for _, r := range rows {
		out = append(out, &cefaspb.TopKRow{
			Item:     &cefaspb.Item{Attributes: itemToPB(r.Item)},
			Distance: r.Distance,
		})
	}
	return out
}
