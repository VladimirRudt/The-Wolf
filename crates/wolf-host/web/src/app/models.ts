/** The shapes of the mrwolf JSON API (crates/wolf-host/src/web.rs). */

export interface ChartSeries {
  name: string;
  /** [seconds ago, MiB] pairs. */
  points: [number, number][];
}

export interface Latest {
  generations: Record<string, number>;
  heap_total: number | null;
  committed: number | null;
  fragmentation: number | null;
  alloc_rate: number | null;
  time_in_gc: number | null;
  rss: number | null;
  private: number | null;
  threads: number | null;
}

export interface TargetOverview {
  id: string;
  latest: Latest;
  heap: ChartSeries[];
  process: ChartSeries[];
  gc_log: string[];
}

export interface Overview {
  uptime_secs: number;
  targets: TargetOverview[];
}

export interface ProcessInfo {
  pid: number;
  desc: string;
}

export type CommandReply =
  | { title: string; lines: string[] }
  | { job: number; title: string }
  | { error: string };

export type JobReply =
  | { status: 'running' }
  | { status: 'done'; text: string; artifact?: string };

/** One console output block. */
export interface ConsoleLine {
  text: string;
  cls: '' | 'cmd' | 'err' | 'running';
}
