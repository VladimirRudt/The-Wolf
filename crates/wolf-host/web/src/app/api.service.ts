import { Injectable } from '@angular/core';
import { HttpClient } from '@angular/common/http';
import { Observable } from 'rxjs';
import { CommandReply, JobReply, Overview, ProcessInfo } from './models';

/** Talks to the mrwolf host's embedded HTTP server (same origin). */
@Injectable({ providedIn: 'root' })
export class ApiService {
  constructor(private http: HttpClient) {}

  overview(): Observable<Overview> {
    return this.http.get<Overview>('/api/overview');
  }

  processes(): Observable<{ processes: ProcessInfo[] }> {
    return this.http.get<{ processes: ProcessInfo[] }>('/api/processes');
  }

  attach(pid: number): Observable<unknown> {
    return this.http.post('/api/attach', { pid });
  }

  command(line: string, target: string | null): Observable<CommandReply> {
    return this.http.post<CommandReply>('/api/command', { line, target });
  }

  job(id: number): Observable<JobReply> {
    return this.http.get<JobReply>(`/api/job?id=${id}`);
  }

  shutdown(): Observable<unknown> {
    return this.http.post('/api/shutdown', {});
  }
}
