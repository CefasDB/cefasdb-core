package server

import (
	"fmt"

	"github.com/CefasDb/cefasdb/internal/storage"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// Translation layer between generated protobuf types and the public
// cefas data model. Centralised so every gRPC handler maps the same
// way and bugs surface in one place.

func pbToAttr(av *cefaspb.AttributeValue) (types.AttributeValue, error) {
	if av == nil {
		return types.AttributeValue{}, fmt.Errorf("nil attribute")
	}
	switch v := av.GetValue().(type) {
	case *cefaspb.AttributeValue_S:
		return types.AttributeValue{T: types.AttrS, S: v.S}, nil
	case *cefaspb.AttributeValue_N:
		return types.AttributeValue{T: types.AttrN, N: v.N}, nil
	case *cefaspb.AttributeValue_B:
		return types.AttributeValue{T: types.AttrB, B: append([]byte(nil), v.B...)}, nil
	case *cefaspb.AttributeValue_BoolVal:
		return types.AttributeValue{T: types.AttrBOOL, BOOL: v.BoolVal}, nil
	case *cefaspb.AttributeValue_NullVal:
		return types.AttributeValue{T: types.AttrNull}, nil
	case *cefaspb.AttributeValue_Ss:
		return types.AttributeValue{T: types.AttrSS, SS: append([]string(nil), v.Ss.GetValues()...)}, nil
	case *cefaspb.AttributeValue_Ns:
		return types.AttributeValue{T: types.AttrNS, NS: append([]string(nil), v.Ns.GetValues()...)}, nil
	case *cefaspb.AttributeValue_Bs:
		src := v.Bs.GetValues()
		out := make([][]byte, len(src))
		for i := range src {
			out[i] = append([]byte(nil), src[i]...)
		}
		return types.AttributeValue{T: types.AttrBS, BS: out}, nil
	case *cefaspb.AttributeValue_L:
		src := v.L.GetValues()
		out := make([]types.AttributeValue, len(src))
		for i := range src {
			cv, err := pbToAttr(src[i])
			if err != nil {
				return types.AttributeValue{}, fmt.Errorf("L[%d]: %w", i, err)
			}
			out[i] = cv
		}
		return types.AttributeValue{T: types.AttrL, L: out}, nil
	case *cefaspb.AttributeValue_M:
		out := make(map[string]types.AttributeValue, len(v.M.GetValues()))
		for k, mv := range v.M.GetValues() {
			cv, err := pbToAttr(mv)
			if err != nil {
				return types.AttributeValue{}, fmt.Errorf("M[%q]: %w", k, err)
			}
			out[k] = cv
		}
		return types.AttributeValue{T: types.AttrM, M: out}, nil
	case *cefaspb.AttributeValue_V:
		vec := v.V.GetValues()
		if v.V.GetDim() != 0 && int(v.V.GetDim()) != len(vec) {
			return types.AttributeValue{}, fmt.Errorf("V dimension %d does not match dim %d", len(vec), v.V.GetDim())
		}
		return types.AttributeValue{T: types.AttrVec, Vec: append([]float64(nil), vec...)}, nil
	}
	return types.AttributeValue{}, fmt.Errorf("attribute value has no field set")
}

func attrToPB(av types.AttributeValue) *cefaspb.AttributeValue {
	switch av.T {
	case types.AttrNull:
		return &cefaspb.AttributeValue{Value: &cefaspb.AttributeValue_NullVal{NullVal: true}}
	case types.AttrS:
		return &cefaspb.AttributeValue{Value: &cefaspb.AttributeValue_S{S: av.S}}
	case types.AttrN:
		return &cefaspb.AttributeValue{Value: &cefaspb.AttributeValue_N{N: av.N}}
	case types.AttrB:
		return &cefaspb.AttributeValue{Value: &cefaspb.AttributeValue_B{B: append([]byte(nil), av.B...)}}
	case types.AttrBOOL:
		return &cefaspb.AttributeValue{Value: &cefaspb.AttributeValue_BoolVal{BoolVal: av.BOOL}}
	case types.AttrSS:
		return &cefaspb.AttributeValue{Value: &cefaspb.AttributeValue_Ss{Ss: &cefaspb.StringSet{Values: append([]string(nil), av.SS...)}}}
	case types.AttrNS:
		return &cefaspb.AttributeValue{Value: &cefaspb.AttributeValue_Ns{Ns: &cefaspb.StringSet{Values: append([]string(nil), av.NS...)}}}
	case types.AttrBS:
		out := make([][]byte, len(av.BS))
		for i := range av.BS {
			out[i] = append([]byte(nil), av.BS[i]...)
		}
		return &cefaspb.AttributeValue{Value: &cefaspb.AttributeValue_Bs{Bs: &cefaspb.BinarySet{Values: out}}}
	case types.AttrL:
		list := make([]*cefaspb.AttributeValue, len(av.L))
		for i := range av.L {
			list[i] = attrToPB(av.L[i])
		}
		return &cefaspb.AttributeValue{Value: &cefaspb.AttributeValue_L{L: &cefaspb.List{Values: list}}}
	case types.AttrM:
		m := make(map[string]*cefaspb.AttributeValue, len(av.M))
		for k, v := range av.M {
			m[k] = attrToPB(v)
		}
		return &cefaspb.AttributeValue{Value: &cefaspb.AttributeValue_M{M: &cefaspb.Map{Values: m}}}
	case types.AttrVec:
		return &cefaspb.AttributeValue{Value: &cefaspb.AttributeValue_V{V: &cefaspb.Vector{Values: append([]float64(nil), av.Vec...), Dim: int32(len(av.Vec))}}}
	}
	return nil
}

func pbToItem(in map[string]*cefaspb.AttributeValue) (types.Item, error) {
	if in == nil {
		return nil, nil
	}
	out := make(types.Item, len(in))
	for k, v := range in {
		cv, err := pbToAttr(v)
		if err != nil {
			return nil, fmt.Errorf("attribute %q: %w", k, err)
		}
		out[k] = cv
	}
	return out, nil
}

// pbKeyType is the type of the partition key in a request key, which the
// storage checks along with its bytes. pbKeyBytes reports a malformed key.
func pbKeyType(in map[string]*cefaspb.AttributeValue, ks types.KeySchema) types.AttrType {
	v, err := pbToAttr(in[ks.PK])
	if err != nil {
		return storage.AnyPKType
	}
	return v.T
}

func pbKeyBytes(in map[string]*cefaspb.AttributeValue, ks types.KeySchema) (pk, sk []byte, err error) {
	pkAttr, ok := in[ks.PK]
	if !ok {
		return nil, nil, fmt.Errorf("%w: PK %q", types.ErrMissingKey, ks.PK)
	}
	pkValue, err := pbToAttr(pkAttr)
	if err != nil {
		return nil, nil, fmt.Errorf("PK %q: %w", ks.PK, err)
	}
	pk, err = storage.AttrCanonicalBytes(pkValue)
	if err != nil {
		return nil, nil, fmt.Errorf("PK %q: %w", ks.PK, err)
	}
	if ks.SK == "" {
		return pk, nil, nil
	}
	skAttr, ok := in[ks.SK]
	if !ok {
		return nil, nil, fmt.Errorf("%w: SK %q", types.ErrMissingKey, ks.SK)
	}
	skValue, err := pbToAttr(skAttr)
	if err != nil {
		return nil, nil, fmt.Errorf("SK %q: %w", ks.SK, err)
	}
	sk, err = storage.SortKey(ks, skValue)
	if err != nil {
		return nil, nil, fmt.Errorf("SK %q: %w", ks.SK, err)
	}
	return pk, sk, nil
}

func itemToPB(in types.Item) map[string]*cefaspb.AttributeValue {
	out := make(map[string]*cefaspb.AttributeValue, len(in))
	for k, v := range in {
		out[k] = attrToPB(v)
	}
	return out
}

func encodedItemToPB(data []byte) (map[string]*cefaspb.AttributeValue, error) {
	out := make(map[string]*cefaspb.AttributeValue, 8)
	if err := storage.VisitItem(data, func(name string, value types.AttributeValue) error {
		out[name] = attrToPB(value)
		return nil
	}); err != nil {
		return nil, err
	}
	return out, nil
}

func indexProjectionToPB(projection types.IndexProjection) *cefaspb.IndexProjection {
	if projection.Mode == "" && len(projection.Include) == 0 {
		return nil
	}
	return &cefaspb.IndexProjection{
		Mode:    projection.Mode,
		Include: append([]string(nil), projection.Include...),
	}
}

func indexProjectionFromPB(projection *cefaspb.IndexProjection) types.IndexProjection {
	if projection == nil {
		return types.IndexProjection{}
	}
	return types.IndexProjection{
		Mode:    projection.GetMode(),
		Include: append([]string(nil), projection.GetInclude()...),
	}
}

func pbToTableDescriptor(td *cefaspb.TableDescriptor) types.TableDescriptor {
	if td == nil {
		return types.TableDescriptor{}
	}
	out := types.TableDescriptor{
		Name:                 td.GetName(),
		StorageClass:         td.GetStorageClass(),
		MemoryFootprintBytes: td.GetMemoryFootprintBytes(),
		LatestStreamArn:      td.GetLatestStreamArn(),
		LatestStreamLabel:    td.GetLatestStreamLabel(),
		StreamStatus:         td.GetStreamStatus(),
		TTLAttribute:         td.GetTtlAttribute(),
	}
	if ss := td.GetStreamSpecification(); ss != nil {
		out.StreamSpecification = &types.StreamSpecification{
			StreamEnabled:  ss.GetStreamEnabled(),
			StreamViewType: ss.GetStreamViewType(),
		}
	}
	if ks := td.GetKeySchema(); ks != nil {
		out.KeySchema = types.KeySchema{PK: ks.GetPk(), SK: ks.GetSk()}
	}
	for _, g := range td.GetGsis() {
		gd := types.GSIDescriptor{
			Name:       g.GetName(),
			Projected:  append([]string(nil), g.GetProjected()...),
			Projection: indexProjectionFromPB(g.GetProjection()),
		}
		if gk := g.GetKeySchema(); gk != nil {
			gd.KeySchema = types.KeySchema{PK: gk.GetPk(), SK: gk.GetSk()}
		}
		out.GSIs = append(out.GSIs, gd)
	}
	for _, l := range td.GetLsis() {
		out.LSIs = append(out.LSIs, types.LSIDescriptor{
			Name:       l.GetName(),
			SK:         l.GetSk(),
			Projection: indexProjectionFromPB(l.GetProjection()),
		})
	}
	for _, s := range td.GetSpatialIndexes() {
		sd := types.SpatialIndexDescriptor{
			Name:       s.GetName(),
			Kind:       s.GetKind(),
			Attributes: append([]string(nil), s.GetAttributes()...),
			Precision:  int(s.GetPrecision()),
		}
		for _, r := range s.GetRanges() {
			sd.Ranges = append(sd.Ranges, types.NumRange{Lo: r.GetLo(), Hi: r.GetHi()})
		}
		out.SpatialIndexes = append(out.SpatialIndexes, sd)
	}
	for _, idx := range td.GetTextIndexes() {
		out.TextIndexes = append(out.TextIndexes, types.TextIndexDescriptor{Name: idx.GetName(), Field: idx.GetField()})
	}
	for _, a := range td.GetAttributeDefinitions() {
		out.AttributeDefinitions = append(out.AttributeDefinitions, types.AttributeDefinition{
			Name:             a.GetName(),
			Type:             a.GetType(),
			VectorDimensions: int(a.GetVectorDimensions()),
		})
	}
	return out
}

func tableDescriptorToPB(td types.TableDescriptor) *cefaspb.TableDescriptor {
	out := &cefaspb.TableDescriptor{
		Name:                 td.Name,
		KeySchema:            &cefaspb.KeySchema{Pk: td.KeySchema.PK, Sk: td.KeySchema.SK, Ordered: td.KeySchema.Ordered},
		StorageClass:         td.StorageClass,
		MemoryFootprintBytes: td.MemoryFootprintBytes,
		LatestStreamArn:      td.LatestStreamArn,
		LatestStreamLabel:    td.LatestStreamLabel,
		StreamStatus:         td.StreamStatus,
		TtlAttribute:         td.TTLAttribute,
	}
	if td.StreamSpecification != nil {
		out.StreamSpecification = &cefaspb.StreamSpecification{
			StreamEnabled:  td.StreamSpecification.StreamEnabled,
			StreamViewType: td.StreamSpecification.StreamViewType,
		}
	}
	for _, g := range td.GSIs {
		out.Gsis = append(out.Gsis, &cefaspb.GSIDescriptor{
			Name:       g.Name,
			KeySchema:  &cefaspb.KeySchema{Pk: g.KeySchema.PK, Sk: g.KeySchema.SK},
			Projected:  append([]string(nil), g.Projected...),
			Projection: indexProjectionToPB(g.Projection),
		})
	}
	for _, l := range td.LSIs {
		out.Lsis = append(out.Lsis, &cefaspb.LSIDescriptor{
			Name:       l.Name,
			Sk:         l.SK,
			Projection: indexProjectionToPB(l.Projection),
		})
	}
	for _, s := range td.SpatialIndexes {
		pb := &cefaspb.SpatialIndexDescriptor{
			Name:       s.Name,
			Kind:       s.Kind,
			Attributes: append([]string(nil), s.Attributes...),
			Precision:  int32(s.Precision),
		}
		for _, r := range s.Ranges {
			pb.Ranges = append(pb.Ranges, &cefaspb.NumRange{Lo: r.Lo, Hi: r.Hi})
		}
		out.SpatialIndexes = append(out.SpatialIndexes, pb)
	}
	for _, idx := range td.TextIndexes {
		out.TextIndexes = append(out.TextIndexes, &cefaspb.TextIndexDescriptor{Name: idx.Name, Field: idx.Field})
	}
	for _, a := range td.AttributeDefinitions {
		out.AttributeDefinitions = append(out.AttributeDefinitions, &cefaspb.AttributeDefinition{
			Name:             a.Name,
			Type:             a.Type,
			VectorDimensions: int32(a.VectorDimensions),
		})
	}
	return out
}

func streamSummaryToPB(desc types.StreamDescriptor) *cefaspb.StreamSummary {
	return &cefaspb.StreamSummary{
		StreamArn:   desc.StreamArn,
		StreamLabel: desc.StreamLabel,
		TableName:   desc.TableName,
	}
}

func streamDescriptionToPB(desc types.StreamDescriptor) *cefaspb.StreamDescription {
	out := &cefaspb.StreamDescription{
		StreamArn:               desc.StreamArn,
		StreamLabel:             desc.StreamLabel,
		StreamStatus:            desc.StreamStatus,
		StreamViewType:          desc.StreamViewType,
		TableName:               desc.TableName,
		CreationRequestDateTime: desc.CreationRequestDateTime,
		KeySchema:               &cefaspb.KeySchema{Pk: desc.KeySchema.PK, Sk: desc.KeySchema.SK},
	}
	for _, shard := range desc.Shards {
		out.Shards = append(out.Shards, streamShardToPB(shard))
	}
	return out
}

func streamShardToPB(shard types.StreamShardDescriptor) *cefaspb.StreamShard {
	return &cefaspb.StreamShard{
		ShardId:              shard.ShardID,
		LatestSequenceNumber: shard.LatestSequenceNumber,
		SequenceNumberRange: &cefaspb.SequenceNumberRange{
			StartingSequenceNumber: shard.SequenceNumberRange.StartingSequenceNumber,
			EndingSequenceNumber:   shard.SequenceNumberRange.EndingSequenceNumber,
		},
	}
}

func streamRecordToPB(rec StreamRecordEntry) *cefaspb.StreamRecordEntry {
	return &cefaspb.StreamRecordEntry{
		EventId:        rec.EventID,
		EventName:      rec.EventName,
		EventVersion:   rec.EventVersion,
		EventSource:    rec.EventSource,
		EventSourceArn: rec.EventSourceARN,
		AwsRegion:      rec.AWSRegion,
		Dynamodb: &cefaspb.StreamRecordData{
			ApproximateCreationDateTime: rec.DynamoDB.ApproximateCreationDateTime,
			Keys:                        itemToPB(rec.DynamoDB.Keys),
			NewImage:                    itemToPB(rec.DynamoDB.NewImage),
			OldImage:                    itemToPB(rec.DynamoDB.OldImage),
			SequenceNumber:              rec.DynamoDB.SequenceNumber,
			SizeBytes:                   rec.DynamoDB.SizeBytes,
			StreamViewType:              rec.DynamoDB.StreamViewType,
		},
	}
}
