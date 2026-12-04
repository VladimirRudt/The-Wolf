import {
  AfterViewInit,
  Component,
  ElementRef,
  Input,
  OnChanges,
  OnDestroy,
  ViewChild,
} from '@angular/core';
import * as echarts from 'echarts/core';
import { LineChart } from 'echarts/charts';
import {
  DataZoomComponent,
  GridComponent,
  LegendComponent,
  TooltipComponent,
} from 'echarts/components';
import { CanvasRenderer } from 'echarts/renderers';
import type { EChartsCoreOption } from 'echarts/core';
import { ChartSeries } from './models';

echarts.use([
  LineChart,
  GridComponent,
  TooltipComponent,
  DataZoomComponent,
  LegendComponent,
  CanvasRenderer,
]);

/**
 * gen1/gen2/POH change only at GCs, so they are drawn as step lines
 * (`docs/architecture.md` §5); the continuously-moving series stay smooth lines.
 */
const STEP_SERIES = new Set(['gen1', 'gen2', 'poh']);

/** Series that carry a soft gradient fill under the line. */
const FILLED_SERIES = new Set(['total', 'rss', 'private']);

/** Every color the chart needs, as CSS custom properties of the active theme. */
interface Palette {
  dim: string;
  fg: string;
  border: string;
  borderStrong: string;
  accent: string;
  accentSoft: string;
  tooltipBg: string;
  grid: string;
  series: Record<string, string>;
}

const SERIES_VARS: Record<string, string> = {
  gen0: '--c-gen0',
  gen1: '--c-gen1',
  gen2: '--c-gen2',
  loh: '--c-loh',
  poh: '--c-poh',
  total: '--c-total',
  rss: '--c-rss',
  private: '--c-private',
};

/** `#rrggbb` → `rgba(r,g,b,a)`. */
function withAlpha(hex: string, alpha: number): string {
  const n = parseInt(hex.slice(1), 16);
  if (Number.isNaN(n)) return hex;
  return `rgba(${(n >> 16) & 255}, ${(n >> 8) & 255}, ${n & 255}, ${alpha})`;
}

/**
 * One live series chart: a rolling 5-minute window (x = seconds ago), updated by the
 * parent on every overview poll. Zoom/pan via mouse wheel (inside) and the slider.
 * The palette follows the active theme (`data-theme` on <html>).
 */
@Component({
  selector: 'app-chart',
  standalone: true,
  template: '<div #host class="chart-host"></div>',
  styles: [':host { display: block; } .chart-host { width: 100%; height: 260px; }'],
})
export class ChartComponent implements AfterViewInit, OnChanges, OnDestroy {
  @Input({ required: true }) series: ChartSeries[] = [];
  @ViewChild('host', { static: true }) host!: ElementRef<HTMLDivElement>;

  private chart?: echarts.ECharts;
  private resizeObserver?: ResizeObserver;
  private themeObserver?: MutationObserver;

  ngAfterViewInit(): void {
    this.chart = echarts.init(this.host.nativeElement, undefined, { renderer: 'canvas' });
    this.resizeObserver = new ResizeObserver(() => this.chart?.resize());
    this.resizeObserver.observe(this.host.nativeElement);
    this.themeObserver = new MutationObserver(() => this.update());
    this.themeObserver.observe(document.documentElement, {
      attributes: true,
      attributeFilter: ['data-theme'],
    });
    this.update();
  }

  ngOnChanges(): void {
    this.update();
  }

  ngOnDestroy(): void {
    this.themeObserver?.disconnect();
    this.resizeObserver?.disconnect();
    this.chart?.dispose();
  }

  private cssVar(name: string): string {
    return getComputedStyle(document.documentElement).getPropertyValue(name).trim();
  }

  private palette(): Palette {
    const series: Record<string, string> = {};
    for (const [name, cssVar] of Object.entries(SERIES_VARS)) {
      series[name] = this.cssVar(cssVar);
    }
    return {
      dim: this.cssVar('--dim'),
      fg: this.cssVar('--fg'),
      border: this.cssVar('--border'),
      borderStrong: this.cssVar('--border-strong'),
      accent: this.cssVar('--accent'),
      accentSoft: this.cssVar('--accent-soft'),
      tooltipBg: this.cssVar('--tooltip-bg'),
      grid: this.cssVar('--chart-grid'),
      series,
    };
  }

  private areaFill(color: string): object {
    return {
      color: new echarts.graphic.LinearGradient(0, 0, 0, 1, [
        { offset: 0, color: withAlpha(color, 0.22) },
        { offset: 1, color: withAlpha(color, 0) },
      ]),
    };
  }

  private update(): void {
    if (!this.chart) return;
    const now = Date.now();
    const p = this.palette();
    const option: EChartsCoreOption = {
      backgroundColor: 'transparent',
      animation: false,
      textStyle: { fontFamily: 'inherit' },
      grid: { left: 56, right: 16, top: 30, bottom: 42 },
      legend: {
        top: 0,
        icon: 'roundRect',
        textStyle: { color: p.dim, fontSize: 11 },
        itemWidth: 14,
        itemHeight: 8,
      },
      tooltip: {
        trigger: 'axis',
        backgroundColor: p.tooltipBg,
        borderColor: p.borderStrong,
        textStyle: { color: p.fg, fontSize: 12 },
        extraCssText: 'border-radius: 8px; box-shadow: 0 6px 20px rgba(0,0,0,.3);',
        axisPointer: { type: 'line', lineStyle: { color: p.accent, type: 'dashed' } },
        valueFormatter: (v: unknown) =>
          typeof v === 'number' ? `${v.toFixed(1)} MiB` : '—',
      },
      xAxis: {
        type: 'time',
        min: now - 300_000,
        max: now,
        axisLine: { lineStyle: { color: p.border } },
        axisLabel: { color: p.dim, fontSize: 10, hideOverlap: true },
        splitLine: { show: false },
      },
      yAxis: {
        type: 'value',
        name: 'MiB',
        nameTextStyle: { color: p.dim },
        axisLabel: { color: p.dim, fontSize: 10 },
        splitLine: { lineStyle: { color: p.grid } },
      },
      dataZoom: [
        { type: 'inside', xAxisIndex: 0 },
        {
          type: 'slider',
          xAxisIndex: 0,
          height: 18,
          bottom: 8,
          borderColor: p.border,
          backgroundColor: p.accentSoft,
          fillerColor: p.accentSoft,
          handleStyle: { color: p.accent },
          textStyle: { color: p.dim, fontSize: 9 },
        },
      ],
      series: this.series
        .filter((s) => s.points.length > 0)
        .map((s) => {
          const color = p.series[s.name];
          const stepped = STEP_SERIES.has(s.name);
          return {
            name: s.name,
            type: 'line' as const,
            showSymbol: false,
            step: stepped ? ('end' as const) : false,
            smooth: stepped ? 0 : 0.15,
            lineStyle: { width: s.name === 'total' ? 2 : 1.3, color },
            itemStyle: { color },
            areaStyle: FILLED_SERIES.has(s.name) ? this.areaFill(color) : undefined,
            emphasis: { focus: 'series' as const },
            data: s.points.map(([ago, mib]) => [now + ago * 1000, mib]),
          };
        }),
    };
    this.chart.setOption(option, { replaceMerge: ['series'] });
  }
}
