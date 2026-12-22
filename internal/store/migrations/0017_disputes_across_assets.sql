-- GET /v1/disputes (#361) reads every asset's disputes newest-opened first. The
-- indexes from 0005 all lead with sac, so without these a page would sort the
-- whole table. Each ends in the sort order, so a page stops after LIMIT rows.
CREATE INDEX disputes_opened
    ON disputes (opened_at DESC, id DESC);
CREATE INDEX disputes_status_opened
    ON disputes (status, opened_at DESC, id DESC);
CREATE INDEX disputes_reporter_opened
    ON disputes (reporter, opened_at DESC, id DESC);
CREATE INDEX disputes_disputer_opened
    ON disputes (disputer, opened_at DESC, id DESC);
