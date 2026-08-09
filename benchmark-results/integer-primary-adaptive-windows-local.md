# Adaptive integer primary-index prototype

Date: 2026-08-09  
Environment: Windows x64 local release build  
Workload: 1,000,000 keys, 5,000,000 mixed 50%-hit probes

| Distribution | Representation | Lookups/s | Estimated payload bytes |
|---|---|---:|---:|
| dense, stride 1 | direct addressing | 87,854,625 | 16,000,000 |
| dense, stride 1 | hash map | 30,923,697 | 58,720,256 |
| dense, stride 1 | B-tree | 7,693,126 | 40,000,000 |
| sparse, stride 1024 | hash map | 28,800,433 | 58,720,256 |
| sparse, stride 1024 | B-tree | 4,882,766 | 40,000,000 |
| sparse, stride 1024 | direct addressing | rejected | over 1 billion slots |

Direct addressing was 2.84× the dense hash lookup rate and used about 27% of its estimated payload.
The B-tree was 4.0× slower than hash for dense equality and 5.9× slower for sparse equality.

Decision: prototype a versioned mmap direct layout only when checked `span <= 2 * live_keys` and
the complete slot/occupancy allocation fits the mapped-index budget. Use a compact occupancy bitmap
for dense ranges; Roaring may help occupancy for intermediate density but cannot remove the record
reference array's span cost. Fall back to the existing collision-verifying mmap hash for sparse or
unbounded ranges. This microbenchmark is a design gate, not production-format evidence.

Raw report: `benchmark-results/integer-primary-adaptive-windows-local.json`.
