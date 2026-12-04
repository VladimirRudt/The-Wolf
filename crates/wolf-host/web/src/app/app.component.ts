import {
  ChangeDetectorRef,
  Component,
  ElementRef,
  HostListener,
  OnDestroy,
  OnInit,
  ViewChild,
} from '@angular/core';
import { CommonModule } from '@angular/common';
import { FormsModule } from '@angular/forms';
import { ChartComponent } from './chart.component';
import { ApiService } from './api.service';
import { ChartSeries, ConsoleLine, Overview, TargetOverview } from './models';

/** A process row with attach-in-progress UI state. */
interface ProcRow {
  pid: number;
  desc: string;
  attaching?: boolean;
  attached?: boolean;
}

/** One stat card: value plus an optional trend over the chart window. */
interface StatCard {
  name: string;
  value: string;
  trend?: 'up' | 'down' | 'flat';
}

/** A parsed GC log line (the server's preformatted text), or null to render it raw. */
interface GcLine {
  time: string;
  gen: string;
  mid: string;
  pause: string;
  pauseMs: number;
}

const CHIPS = [
  'help', 'situation', 'snapshot', 'diff', 'open', 'metrics', 'markers',
  'allocs 30', 'snapshots', 'events',
];

/** A GC pause this long gets highlighted in the log. */
const HOT_PAUSE_MS = 100;

@Component({
  selector: 'app-root',
  standalone: true,
  imports: [CommonModule, FormsModule, ChartComponent],
  templateUrl: './app.component.html',
  styleUrl: './app.component.css',
})
export class AppComponent implements OnInit, OnDestroy {
  uptime = 0;
  targets: TargetOverview[] = [];
  focused: string | null = null;
  connected = true;

  /** Active theme; the inline script in index.html set `data-theme` before first paint. */
  theme: 'dark' | 'light' =
    document.documentElement.dataset['theme'] === 'light' ? 'light' : 'dark';

  processes: ProcRow[] | null = null;
  modalOpen = false;

  consoleLines: ConsoleLine[] = [
    { text: 'welcome to mrwolf — type `help`, or click a command below.', cls: '' },
  ];
  command = '';
  chips = CHIPS;
  private history: string[] = [];
  private histIdx = 0;

  @ViewChild('cmdInput') private cmdInput?: ElementRef<HTMLInputElement>;

  private pollTimer?: ReturnType<typeof setInterval>;

  constructor(private api: ApiService, private cdr: ChangeDetectorRef) {}

  ngOnInit(): void {
    this.poll();
    this.pollTimer = setInterval(() => this.poll(), 1000);
  }

  ngOnDestroy(): void {
    clearInterval(this.pollTimer);
  }

  get focusedTarget(): TargetOverview | undefined {
    return this.targets.find((t) => t.id === this.focused);
  }

  poll(): void {
    this.api.overview().subscribe({
      next: (ov: Overview) => {
        this.connected = true;
        this.uptime = ov.uptime_secs;
        this.targets = ov.targets;
        if (!this.focused && this.targets.length) this.focused = this.targets[0].id;
        if (this.focused && !this.targets.some((t) => t.id === this.focused)) {
          this.focused = this.targets[0]?.id ?? null;
        }
        this.cdr.detectChanges();
      },
      error: () => {
        this.connected = false;
        this.cdr.detectChanges();
      },
    });
  }

  focus(id: string): void {
    this.focused = id;
  }

  // ---- theme ----

  toggleTheme(): void {
    this.theme = this.theme === 'dark' ? 'light' : 'dark';
    document.documentElement.dataset['theme'] = this.theme;
    try {
      localStorage.setItem('mrwolf-theme', this.theme);
    } catch {
      // Private mode: the toggle still works for this session.
    }
  }

  // ---- keyboard shortcuts ----

  /** `/` focuses the console, `j`/`k` cycle targets, `Escape` closes the modal. */
  @HostListener('document:keydown', ['$event'])
  onKey(event: KeyboardEvent): void {
    const tag = (event.target as HTMLElement)?.tagName;
    if (tag === 'INPUT' || tag === 'TEXTAREA') {
      if (event.key === 'Escape') (event.target as HTMLElement).blur();
      return;
    }
    if (event.key === '/' ) {
      event.preventDefault();
      this.cmdInput?.nativeElement.focus();
    } else if (event.key === 'Escape' && this.modalOpen) {
      this.closeModal();
    } else if ((event.key === 'j' || event.key === 'k') && this.targets.length) {
      const idx = this.targets.findIndex((t) => t.id === this.focused);
      const next = event.key === 'j' ? idx + 1 : idx - 1;
      this.focused = this.targets[(next + this.targets.length) % this.targets.length].id;
    }
  }

  // ---- console ----

  submit(): void {
    const line = this.command.trim();
    if (!line) return;
    this.history.push(line);
    this.histIdx = this.history.length;
    this.command = '';
    if (line === 'clear') {
      this.clearConsole();
      return;
    }
    this.print(': ' + line, 'cmd');
    this.api.command(line, this.focused).subscribe({
      next: (reply) => {
        if ('error' in reply) this.print(reply.error, 'err');
        else if ('lines' in reply) this.print(reply.lines.join('\n'));
        else this.watchJob(reply.job, reply.title);
      },
      error: () => this.print('request failed — is mrwolf still running?', 'err'),
    });
  }

  historyKey(event: KeyboardEvent): void {
    if (event.key === 'ArrowUp') {
      if (this.histIdx > 0) this.command = this.history[--this.histIdx];
      event.preventDefault();
    } else if (event.key === 'ArrowDown') {
      this.command = ++this.histIdx < this.history.length ? this.history[this.histIdx] : '';
      event.preventDefault();
    }
  }

  chip(text: string): void {
    this.command = text;
    this.cmdInput?.nativeElement.focus();
  }

  clearConsole(): void {
    this.consoleLines = [];
  }

  private print(text: string, cls: ConsoleLine['cls'] = ''): void {
    this.consoleLines.push({ text, cls });
    this.scrollConsole();
  }

  private watchJob(id: number, title: string): void {
    this.print(`${title} — running…`, 'running');
    const timer = setInterval(() => {
      this.api.job(id).subscribe({
        next: (reply) => {
          if (reply.status === 'done') {
            clearInterval(timer);
            this.print(reply.text);
          }
        },
        error: () => clearInterval(timer),
      });
    }, 500);
  }

  private scrollConsole(): void {
    setTimeout(() => {
      const el = document.getElementById('output');
      if (el) el.scrollTop = el.scrollHeight;
    });
  }

  // ---- attach modal ----

  openModal(): void {
    this.modalOpen = true;
    this.scanProcesses();
  }

  closeModal(): void {
    this.modalOpen = false;
  }

  scanProcesses(): void {
    this.processes = null;
    this.api.processes().subscribe({
      next: (res) => (this.processes = res.processes),
      error: () => (this.processes = []),
    });
  }

  attach(row: ProcRow): void {
    row.attaching = true;
    this.api.attach(row.pid).subscribe({
      next: () => {
        row.attached = true;
        setTimeout(() => this.closeModal(), 500);
      },
      error: () => (row.attaching = false),
    });
  }

  stop(): void {
    this.api.shutdown().subscribe({
      next: () =>
        (document.body.innerHTML =
          "<div class='stopped'><h2>mrwolf stopped.</h2></div>"),
    });
  }

  // ---- formatting helpers for the template ----

  fmtBytes(v: number | null): string {
    if (v == null) return '—';
    const units = ['B', 'KiB', 'MiB', 'GiB'];
    let i = 0;
    while (Math.abs(v) >= 1024 && i < units.length - 1) {
      v /= 1024;
      i++;
    }
    return (i ? v.toFixed(1) : v.toFixed(0)) + ' ' + units[i];
  }

  fmtUptime(): string {
    const p = (n: number) => String(n).padStart(2, '0');
    const s = this.uptime;
    return `${p(Math.floor(s / 3600))}:${p(Math.floor(s / 60) % 60)}:${p(s % 60)}`;
  }

  /** `pid:4812.1760843645@srv-a` → readable pid + host/start meta. */
  parseId(id: string): { pid: string; meta: string } {
    const m = /^pid:(\d+)\.(\d+)@(.+)$/.exec(id);
    if (!m) return { pid: id, meta: '' };
    const started = new Date(Number(m[2]) * 1000);
    const clock = started.toUTCString().slice(17, 25);
    return { pid: `PID ${m[1]}`, meta: `${m[3]} · up since ${clock} UTC` };
  }

  /** The stat cards of one target, including the derived unmanaged band (§5). */
  statCards(t: TargetOverview): StatCard[] {
    const cards: StatCard[] = Object.entries(t.latest.generations).map(
      ([name, value]) => ({ name, value: this.fmtBytes(value) }),
    );
    cards.push({
      name: 'heap total',
      value: this.fmtBytes(t.latest.heap_total),
      trend: this.trendOf(t.heap, 'total'),
    });
    cards.push({ name: 'committed', value: this.fmtBytes(t.latest.committed) });
    const unmanaged =
      t.latest.rss != null && t.latest.committed != null
        ? Math.max(0, t.latest.rss - t.latest.committed)
        : null;
    cards.push({ name: 'unmanaged', value: this.fmtBytes(unmanaged), trend: this.trendOf(t.process, 'rss') });
    cards.push({
      name: 'fragmentation',
      value: t.latest.fragmentation == null ? '—' : t.latest.fragmentation.toFixed(0) + ' %',
    });
    cards.push({
      name: 'alloc rate',
      value: t.latest.alloc_rate == null ? '—' : (t.latest.alloc_rate / 1e6).toFixed(1) + ' MB/s',
    });
    cards.push({
      name: 'time in GC',
      value: t.latest.time_in_gc == null ? '—' : t.latest.time_in_gc.toFixed(1) + ' %',
    });
    cards.push({ name: 'rss', value: this.fmtBytes(t.latest.rss) });
    cards.push({ name: 'private', value: this.fmtBytes(t.latest.private) });
    cards.push({ name: 'threads', value: t.latest.threads == null ? '—' : String(t.latest.threads) });
    return cards;
  }

  /** Latest value vs the oldest in the 5-minute window; 'flat' below 1 MiB of drift. */
  private trendOf(series: ChartSeries[], name: string): 'up' | 'down' | 'flat' | undefined {
    const s = series.find((x) => x.name === name);
    if (!s || s.points.length < 2) return undefined;
    const delta = s.points[s.points.length - 1][1] - s.points[0][1];
    if (Math.abs(delta) < 1) return 'flat';
    return delta > 0 ? 'up' : 'down';
  }

  /**
   * Parses the server's GC log lines (`12:01:09  gen2 background AllocSmall  pause 7.9 ms`,
   * `12:01:09  gen0 ×42  pause 31.0 ms (max 2.1 ms)`); unknown shapes render raw.
   */
  parseGc(line: string): GcLine | null {
    const m = /^(\d{2}:\d{2}:\d{2})\s+(gen\d)\s*(.*?)\s*pause ([\d.]+) ms(\s*\(max [\d.]+ ms\))?$/.exec(line);
    if (!m) return null;
    return {
      time: m[1],
      gen: m[2],
      mid: (m[3] ?? '').trim(),
      pause: `${m[4]} ms${m[5] ?? ''}`,
      pauseMs: Number(m[4]),
    };
  }

  readonly hotPauseMs = HOT_PAUSE_MS;
}
