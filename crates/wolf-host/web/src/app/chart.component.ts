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

export const SERIES_COLORS: Record<string, string> = {
  gen0: '#9aa6b2',
  gen1: '#43c6c6',
  gen2: '#e05c5c',
  loh: '#e3b93e',
  poh: '#b968d6',
  total: '#f2f4f8',
  rss: '#3fb96f',
  private: '#4f8ef7',
};

/**
 * One live series chart: a rolling 5-minute window (x = seconds ago), updated by the
 * parent on every overview poll. Zoom/pan via mouse wheel (inside) and the slider.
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

  ngAfterViewInit(): void {
    this.chart = echarts.init(this.host.nativeElement, undefined, { renderer: 'canvas' });
    this.resizeObserver = new ResizeObserver(() => this.chart?.resize());
    this.resizeObserver.observe(this.host.nativeElement);
    this.update();
  }

  ngOnChanges(): void {
    this.update();
  }

  ngOnDestroy(): void {
    this.resizeObserver?.disconnect();
    this.chart?.dispose();
  }

  private update(): void {
    if (!this.chart) return;
    const now = Date.now();
    const option: EChartsCoreOption = {
      backgroundColor: 'transparent',
      animation: false,
      grid: { left: 56, right: 16, top: 30, bottom: 42 },
      legend: {
        top: 0,
        textStyle: { color: '#8b94a1', fontSize: 11 },
        itemWidth: 14,
        itemHeight: 8,
      },
      tooltip: {
        trigger: 'axis',
        backgroundColor: 'rgba(16,19,25,.95)',
        borderColor: '#2b323d',
        textStyle: { color: '#e2e6ec', fontSize: 12 },
        axisPointer: { type: 'line', lineStyle: { color: '#4f8ef7', type: 'dashed' } },
        valueFormatter: (v: unknown) =>
          typeof v === 'number' ? `${v.toFixed(1)} MiB` : '—',
      },
      xAxis: {
        type: 'time',
        min: now - 300_000,
        max: now,
        axisLine: { lineStyle: { color: '#2b323d' } },
        axisLabel: { color: '#8b94a1', fontSize: 10, hideOverlap: true },
        splitLine: { show: false },
      },
      yAxis: {
        type: 'value',
        name: 'MiB',
        nameTextStyle: { color: '#8b94a1' },
        axisLabel: { color: '#8b94a1', fontSize: 10 },
        splitLine: { lineStyle: { color: 'rgba(43,50,61,.8)' } },
      },
      dataZoom: [
        { type: 'inside', xAxisIndex: 0 },
        {
          type: 'slider',
          xAxisIndex: 0,
          height: 18,
          bottom: 8,
          borderColor: '#2b323d',
          backgroundColor: 'rgba(32,38,47,.6)',
          fillerColor: 'rgba(79,142,247,.15)',
          handleStyle: { color: '#4f8ef7' },
          textStyle: { color: '#8b94a1', fontSize: 9 },
        },
      ],
      series: this.series
        .filter((s) => s.points.length > 0)
        .map((s) => ({
          name: s.name,
          type: 'line' as const,
          showSymbol: false,
          smooth: 0.15,
          lineStyle: { width: s.name === 'total' ? 2 : 1.3, color: SERIES_COLORS[s.name] },
          itemStyle: { color: SERIES_COLORS[s.name] },
          areaStyle:
            s.name === 'total' ? { color: 'rgba(242,244,248,.07)' } : undefined,
          emphasis: { focus: 'series' as const },
          data: s.points.map(([ago, mib]) => [now + ago * 1000, mib]),
        })),
    };
    this.chart.setOption(option, { replaceMerge: ['series'] });
  }
}
