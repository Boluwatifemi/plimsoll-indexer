-- How concentrated the evidence behind each asset's coverage is (#284),
-- recomputed in the same transaction as every reserve report that lands, so it
-- is never older than the newest report.
--
-- Shares are of the asset's reserve reports, by count:
--   hhi_bps           sum over reporters of (reports_i / reports)^2, in basis
--                     points and floored: 10 000 is one reporter, n reporters
--                     with equal shares give 10 000 / n.
--   top_reporter_bps  the largest reporter's share, floored.
-- Ties for the top reporter go to the lowest address, so the row is a function
-- of the reports alone.
CREATE TABLE asset_diversity (
    sac              TEXT PRIMARY KEY,
    reporters        INTEGER NOT NULL,
    tiers            INTEGER NOT NULL,
    reports          BIGINT NOT NULL,
    hhi_bps          INTEGER NOT NULL,
    top_reporter     TEXT NOT NULL,
    top_reporter_bps INTEGER NOT NULL,
    last_event_id    TEXT NOT NULL,
    computed_ledger  BIGINT NOT NULL,
    computed_at      TIMESTAMPTZ NOT NULL
);

-- Every asset that already has reports, by the same arithmetic as
-- coverage.ComputeDiversity.
INSERT INTO asset_diversity
    (sac, reporters, tiers, reports, hhi_bps, top_reporter, top_reporter_bps,
     last_event_id, computed_ledger, computed_at)
SELECT per_asset.sac,
       per_asset.reporters,
       tiers.tiers,
       per_asset.reports,
       (per_asset.sum_sq * 10000 / (per_asset.reports * per_asset.reports))::integer,
       top.reporter,
       (top.reports * 10000 / per_asset.reports)::integer,
       last.event_id,
       last.posted_ledger,
       now()
FROM (
    SELECT sac, COUNT(*) AS reporters, SUM(n) AS reports, SUM(n * n) AS sum_sq
    FROM (SELECT sac, reporter, COUNT(*)::bigint AS n FROM reserve_reports GROUP BY sac, reporter) c
    GROUP BY sac
) per_asset
JOIN (
    SELECT sac, COUNT(DISTINCT tier)::integer AS tiers FROM reserve_reports GROUP BY sac
) tiers ON tiers.sac = per_asset.sac
JOIN LATERAL (
    SELECT reporter, COUNT(*)::bigint AS reports
    FROM reserve_reports
    WHERE sac = per_asset.sac
    GROUP BY reporter
    ORDER BY COUNT(*) DESC, reporter
    LIMIT 1
) top ON true
JOIN LATERAL (
    SELECT event_id, posted_ledger
    FROM reserve_reports
    WHERE sac = per_asset.sac
    ORDER BY posted_ledger DESC, event_id DESC
    LIMIT 1
) last ON true;
