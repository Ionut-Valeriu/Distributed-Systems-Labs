# Distributed Systems Labs

[![Go][go-badge]][go-url]
![Distributed Systems][ds-badge]

Laboratory exercises and Go implementations for the **Distributed Systems**
course (CTI – University of Bucharest). Each lab models distributed nodes and
protocols using goroutines and channels, alongside the corresponding lab sheet
(`SD_lab_*.pdf`).

## Contents

| Lab | Topic | Key Concepts & Implementations |
| :--- | :--- | :--- |
| [Lab01](./Lab01) | Introduction to Go | Go fundamentals, data structures, and file I/O |
| [Lab02](./Lab02) | Inter-Process Communication | Goroutines, channels, `select`, and `sync.WaitGroup` |
| [Lab03](./Lab03) | Clocks & Synchronization | NTP-style clock offset/delay estimation, Lamport logical clocks |
| [Lab04](./Lab04) | Leader Election & Majority Voting | Chang-Roberts (ring), synchronous FloodMax, distributed averaging |
| [Lab05](./Lab05) | Rendezvous | Multi-agent 2D rendezvous via local neighbor averaging |
| [Lab06](./Lab06) | Crash Fault Tolerance | Synchronous consensus under crash faults (FloodSet) |
| [Lab07](./Lab07) | Byzantine Fault Tolerance | Synchronous Byzantine consensus (ByzFlood) |
| [Lab08](./Lab08) | Shared Memory Systems | Primary-backup replication (remote-write & local-write protocols) |
| [Lab09](./Lab09) | Collaborative Editing | Operational Transformation (OT) with inclusion transformation (`IT`) |
| [Lab10](./Lab10) | Gossip Algorithms | Epidemic SI (Anti-entropy Push) and Average Gossip (Push-Pull) |

[go-badge]: https://img.shields.io/badge/Go-1.22%2B-00ADD8?style=for-the-badge&logo=go&logoColor=white
[go-url]: https://go.dev/
[ds-badge]: https://img.shields.io/badge/Distributed_Systems-1F6FEB?style=for-the-badge&logo=diagramsdotnet&logoColor=white
