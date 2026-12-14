# Consultancy plan: Dec 2026 – Jan 2027

Flood event definition and GloFAS v5. Re-baselined on 14 Dec 2026.

- Contract: 30 days. Used in Nov 2026 (Month 1): 8 days.
- Remaining: 22 days, **12 in December** and **10 in January**.
- Working days: 14–18, 21–23, 28–31 Dec; 4–8, 11–15 Jan.
- At each month end: activity report with days per activity, what it involved and its outputs (same format as `docs/month1_activity_report_nov2026.pdf`).

## Task budget

| ID | Task | Budget | Month |
|---|---|---|---|
| M2-1 | Flood event definition logic: A/B/C test on the field events, HydroBASINS level, country split, opening and closing events | 5.0 | Dec |
| M2-2 | Tools to rebuild and validate historical events | 2.0 | Dec |
| M2-3 | Unit and integration tests | 1.5 | Dec |
| M2-4 | GloFAS v5 vs v4 review | 2.0 | Dec |
| M2-5 | GloFAS v5 architecture design | 1.5 + 1.5 | Dec / Jan |
| M3-1 | Back-test on historical events | 1.0 | Jan |
| M3-2 | Live test in parallel with production | 2.0 | Jan |
| M3-3 | Fix live-test issues, switch production over | 1.0 | Jan |
| M3-4 | Start GloFAS v5 implementation: ingestion, return-period thresholds | 3.5 | Jan |
| M3-5 | Documentation and handover | 1.0 | Jan |
| | **Total** | **12 + 10 = 22** | |

## Calendar

| Date | Task (days) | Work | Output |
|---|---|---|---|
| Mon 14 Dec | M2-1 (1) | Set up the A/B/C runs on the 12 field events | |
| Tue 15 Dec | M2-1 (1) | Run the A/B/C scenarios, compare against the field events | |
| Wed 16 Dec | M2-1 (1) | Choose the HydroBASINS level and open parameters | Decision record + A/B/C results figure |
| Thu 17 Dec | M2-1 (1) | Event opening/closing, country split, basin naming | |
| Fri 18 Dec | M2-1 (1) | Integrate into the pipeline behind a flag; edge cases | Event lifecycle diagram |
| Mon 21 Dec | M2-2 (1) | Rebuild tool: full history, per country | |
| Tue 22 Dec | M2-2 (1) | Validation tool: report against field events | Process doc: rebuild and validate events |
| Wed 23 Dec | M2-3 (1) | Integration tests | |
| Mon 28 Dec | M2-3 (0.5) + M2-4 (0.5) | Finish tests; start GloFAS v5 review | Test coverage summary |
| Tue 29 Dec | M2-4 (1) | v5 vs v4: resolution, thresholds, data access, basin matching | |
| Wed 30 Dec | M2-4 (0.5) + M2-5 (0.5) | Write up comparison; start v5 architecture | GloFAS v4 vs v5 comparison note |
| Thu 31 Dec | M2-5 (1) | v5 architecture draft; December report | Month 2 activity report |
| Mon 4 Jan | M2-5 (1) | Finish v5 architecture | GloFAS v5 architecture diagram + decision record |
| Tue 5 Jan | M2-5 (0.5) + M3-1 (0.5) | Review design; start back-test | |
| Wed 6 Jan | M3-1 (0.5) + M3-2 (0.5) | Back-test results; set up parallel run | Back-test report |
| Thu 7 Jan | M3-2 (1) | Parallel run beside production | |
| Fri 8 Jan | M3-2 (0.5) + M3-4 (0.5) | Compare old and new events; start v5 ingestion | Live-test comparison |
| Mon 11 Jan | M3-3 (1) | Fix issues; switch production over | Go-live checklist |
| Tue 12 Jan | M3-4 (1) | GloFAS v5 ingestion | |
| Wed 13 Jan | M3-4 (1) | GloFAS v5 return-period thresholds | |
| Thu 14 Jan | M3-4 (1) | Match v5 to HydroBASINS basins; tests | |
| Fri 15 Jan | M3-5 (1) | Handover doc; carry-over list; January report | Handover doc + Month 3 activity report |

Third-party bugs (KAC for TCE, JBA for FLE) take priority. They are reported as unplanned work, and the task they displace moves later.

## Carry-over to the next period
- GloFAS v5: rest of the implementation, testing and live test.
- Any task above that is not finished.
