# Scheduled heartbeats in the Paseo workspace sidebar

The baseline is the official v0.18.1 Linux Electron release. The patched run uses the same v0.18.1 Electron shell with the branch's exported renderer and rebuilt daemon. Both runs use an isolated home, the built-in mock provider, and a parent and child agent in the same workspace.

- [Before](before-child-heartbeat.png) shows the gray workspace dot with a heartbeat scheduled on the child.
- [After](after-child-heartbeat.png) shows the same state with **Show scheduled heartbeats** enabled.
- [After stop](after-stop.png) shows the idle dot after removing the last heartbeat.
- [Recording](heartbeat-sidebar-demo.mp4) shows opting in, firing a real turn on the mock provider, stopping the heartbeat, and opting out. The NDJSON files contain the raw observations.
