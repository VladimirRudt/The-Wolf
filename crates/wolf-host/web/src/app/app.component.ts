import { ChangeDetectorRef, Component, OnDestroy, OnInit } from '@angular/core';
import { CommonModule } from '@angular/common';
import { FormsModule } from '@angular/forms';
import { ChartComponent } from './chart.component';
import { ApiService } from './api.service';
import {
  ConsoleLine,
  Overview,
  TargetOverview,
} from './models';

/** A process row with attach-in-progress UI state. */
interface ProcRow {
  pid: number;
  desc: string;
  attaching?: boolean;
  attached?: boolean;
}

const CHIPS = [
  'help', 'situation', 'snapshot', 'diff', 'open', 'metrics', 'markers',
  'allocs 30', 'snapshots', 'events',
];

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

  processes: ProcRow[] | null = null;
  modalOpen = false;

  consoleLines: ConsoleLine[] = [
    { text: 'welcome to mrwolf — type `help`, or click a command below.', cls: '' },
  ];
  command = '';
  chips = CHIPS;
  private history: string[] = [];
  private histIdx = 0;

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

  // ---- console ----

  submit(): void {
    const line = this.command.trim();
    if (!line) return;
    this.history.push(line);
    this.histIdx = this.history.length;
    this.command = '';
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

  generationsOf(t: TargetOverview): { name: string; value: number }[] {
    return Object.entries(t.latest.generations).map(([name, value]) => ({ name, value }));
  }
}
