import { Router, Request, Response } from 'express';
import { getSupplyHistory } from '../db/database';

const router = Router();

router.get('/v1/assets/:sac/supply/history', async (req: Request, res: Response) => {
  try {
    const { sac } = req.params;
    const limit = req.query.limit ? parseInt(req.query.limit as string, 10) : 100;
    const offset = req.query.offset ? parseInt(req.query.offset as string, 10) : 0;
    const startTime = req.query.start_time ? parseInt(req.query.start_time as string, 10) : undefined;
    const endTime = req.query.end_time ? parseInt(req.query.end_time as string, 10) : undefined;

    if (isNaN(limit) || limit < 1 || limit > 1000) {
      return res.status(400).json({ error: 'Invalid limit parameter (must be between 1 and 1000)' });
    }
    if (isNaN(offset) || offset < 0) {
      return res.status(400).json({ error: 'Invalid offset parameter' });
    }

    const history = await getSupplyHistory(sac, { limit, offset, startTime, endTime });
    return res.json({
      sac,
      data: history,
      limit,
      offset,
    });
  } catch (error) {
    console.error('Error fetching supply history:', error);
    return res.status(500).json({ error: 'Internal server error' });
  }
});

export default router;
