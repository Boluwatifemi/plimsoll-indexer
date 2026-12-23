export interface SupplyHistoryRecord {
  timestamp: number;
  circulating_supply: string;
  total_supply: string;
}

export interface QueryOptions {
  limit: number;
  offset: number;
  startTime?: number;
  endTime?: number;
}

// In-memory or stub database implementation for supply history
const mockSupplyData: Record<string, SupplyHistoryRecord[]> = {};

export async function getSupplyHistory(
  sac: string,
  options: QueryOptions
): Promise<SupplyHistoryRecord[]> {
  const records = mockSupplyData[sac] || [];
  
  let filtered = records;
  if (options.startTime !== undefined) {
    filtered = filtered.filter(r => r.timestamp >= options.startTime!);
  }
  if (options.endTime !== undefined) {
    filtered = filtered.filter(r => r.timestamp <= options.endTime!);
  }

  const start = options.offset;
  const end = start + options.limit;
  return filtered.slice(start, end);
}

export function addSupplyRecord(sac: string, record: SupplyHistoryRecord): void {
  if (!mockSupplyData[sac]) {
    mockSupplyData[sac] = [];
  }
  mockSupplyData[sac].push(record);
  mockSupplyData[sac].sort((a, b) => a.timestamp - b.timestamp);
}
