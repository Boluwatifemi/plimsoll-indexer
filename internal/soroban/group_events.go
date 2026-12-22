package soroban

import (
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/stellar/go-stellar-sdk/xdr"
)

// Asset group events (plimsoll-contracts#247): related assets bundled under one
// coverage policy.
//
//	asset_group_set        topics (sym, group)  data { members Vec<Address>, min_coverage_bps u32 }
//	asset_group_removed    topics (sym, group)  data none
//	group_coverage_updated topics (sym, group)  data { coverage_bps u32, covered bool }
//
// No contract emits these yet and the issue does not fix their layout, so this
// is the indexer's proposal. An event by one of these names with another layout
// is logged and skipped, never an error: it must not stop the coverage figures
// behind it. It stays in raw_events, so once the decoder is corrected
// `plimsoll-indexer replay` fills the tables in.
const (
	EventAssetGroupSet        = "asset_group_set"
	EventAssetGroupRemoved    = "asset_group_removed"
	EventGroupCoverageUpdated = "group_coverage_updated"
)

// AssetGroupSet creates a group or replaces its members and policy.
type AssetGroupSet struct {
	Meta
	GroupID        string
	Members        []string
	MinCoverageBps uint32
}

// AssetGroupRemoved dissolves a group.
type AssetGroupRemoved struct {
	Meta
	GroupID string
}

// GroupCoverageUpdated is the coverage of a group as a whole, as the contract
// judged it against the group's policy.
type GroupCoverageUpdated struct {
	Meta
	GroupID     string
	CoverageBps uint32
	Covered     bool
}

// assetGroup decodes the events above, or returns nil for another layout.
func (d *decoder) assetGroup(name string, meta Meta, value xdr.ScVal) any {
	group, err := asGroupID(d.topic(1))
	d.set(err)
	var out any
	switch name {
	case EventAssetGroupSet:
		f := d.fields(value)
		members, err := asAddresses(d.field(f, "members"))
		d.set(err)
		out = AssetGroupSet{Meta: meta, GroupID: group, Members: members, MinCoverageBps: d.u32(f, "min_coverage_bps")}
	case EventAssetGroupRemoved:
		out = AssetGroupRemoved{Meta: meta, GroupID: group}
	case EventGroupCoverageUpdated:
		f := d.fields(value)
		covered, err := asBool(d.field(f, "covered"))
		d.set(err)
		out = GroupCoverageUpdated{Meta: meta, GroupID: group, CoverageBps: d.u32(f, "coverage_bps"), Covered: covered}
	}
	if err := d.wrap(meta.ID, name); err != nil {
		slog.Warn("skipping an asset group event with an unexpected layout", "err", err)
		return nil
	}
	return out
}

// asGroupID reads a group's identifier as text, whichever of the usual key
// types the contract settles on.
func asGroupID(v xdr.ScVal) (string, error) {
	var id string
	var err error
	switch v.Type {
	case xdr.ScValTypeScvSymbol:
		id, err = AsSymbol(v)
	case xdr.ScValTypeScvString:
		id, err = AsString(v)
	case xdr.ScValTypeScvBytes:
		id, err = AsHex(v)
	case xdr.ScValTypeScvU32:
		var n uint32
		n, err = AsU32(v)
		id = strconv.FormatUint(uint64(n), 10)
	case xdr.ScValTypeScvU64:
		var n uint64
		n, err = AsU64(v)
		id = strconv.FormatUint(n, 10)
	default:
		return "", fmt.Errorf("%w: want a group id, got %s", errType, v.Type)
	}
	if err != nil {
		return "", err
	}
	// Postgres text holds neither of these, and the write would fail the page.
	if id == "" || !utf8.ValidString(id) || strings.ContainsRune(id, 0) {
		return "", errors.New("group id is empty or not text: 0x" + hex.EncodeToString([]byte(id)))
	}
	return id, nil
}

func asAddresses(v xdr.ScVal) ([]string, error) {
	if v.Type != xdr.ScValTypeScvVec || v.Vec == nil || *v.Vec == nil {
		return nil, fmt.Errorf("%w: want vec, got %s", errType, v.Type)
	}
	out := make([]string, 0, len(**v.Vec))
	for _, item := range **v.Vec {
		address, err := AsAddress(item)
		if err != nil {
			return nil, err
		}
		out = append(out, address)
	}
	return out, nil
}

func asBool(v xdr.ScVal) (bool, error) {
	if v.Type != xdr.ScValTypeScvBool || v.B == nil {
		return false, fmt.Errorf("%w: want bool, got %s", errType, v.Type)
	}
	return *v.B, nil
}
