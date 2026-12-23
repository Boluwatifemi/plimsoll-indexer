package coverage

import (
	"sort"
	"time"
)

// TierTransition is one change in the tier coverage uses for an asset. At is
// when the report that caused the change was posted and became visible to the
// indexer. PreviousTier is 0 for the first qualifying report.
type TierTransition struct {
	At           time.Time
	PreviousTier uint32
	Tier         uint32
	Report       Report
}

// TierHistory derives the effective coverage tier over time from an asset's
// reserve reports. Reports are applied in posting order with the same rules as
// Series: per tier the newest as_of wins and Best selects the report coverage
// would use at minTier. A transition is recorded only when the selected tier
// differs from the tier before it, so replacement reports at the same tier do
// not create noise. Ties prefer the report posted later, matching Series.
func TierHistory(reports []Report, minTier uint32) []TierTransition {
	if len(reports) == 0 {
		return nil
	}
	ordered := append([]Report(nil), reports...)
	sort.SliceStable(ordered, func(i, j int) bool {
		if ordered[i].PostedAt.Equal(ordered[j].PostedAt) {
			return ordered[i].AsOf.Before(ordered[j].AsOf)
		}
		return ordered[i].PostedAt.Before(ordered[j].PostedAt)
	})

	latestPerTier := make(map[uint32]Report, 3)
	var out []TierTransition
	var previous uint32
	for i := 0; i < len(ordered); {
		// Reports posted in the same transaction share an instant; apply them
		// together so only the tier visible after the transaction is recorded.
		j := i + 1
		for j < len(ordered) && ordered[j].PostedAt.Equal(ordered[i].PostedAt) {
			j++
		}
		for _, rep := range ordered[i:j] {
			if old, ok := latestPerTier[rep.Tier]; !ok || !rep.AsOf.Before(old.AsOf) {
				latestPerTier[rep.Tier] = rep
			}
		}
		best, ok := Best(latestPerTier, minTier)
		if ok && best.Tier != previous {
			out = append(out, TierTransition{
				At:           ordered[i].PostedAt.UTC(),
				PreviousTier: previous,
				Tier:         best.Tier,
				Report:       best,
			})
			previous = best.Tier
		}
		i = j
	}
	return out
}
