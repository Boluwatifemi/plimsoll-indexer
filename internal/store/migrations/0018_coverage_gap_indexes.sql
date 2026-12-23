CREATE INDEX reserve_reports_latest_event_ledger
    ON reserve_reports (sac, posted_ledger DESC)
    WHERE source = 'event' AND posted_ledger > 0;

CREATE INDEX reserve_reports_chain_sac
    ON reserve_reports (sac)
    WHERE source = 'chain';
