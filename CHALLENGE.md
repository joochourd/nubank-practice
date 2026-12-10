# Event collector

Two independent producers send events to a collector. Each event carries a transaction ID and a payload.

Implement the collector so that consumers can process incoming events. Discard events older than ten minutes. If a consumer stops before completing an event, the system must allow another consumer to retry the unfinished work.

Before coding, clarify the expected behavior with your interviewer. Agree on a small, testable plan and explain which failure cases your tests will cover.

---

*Practice reconstruction based on a candidate report. The wording and the starter project were created for this exercise. The ten-minute rule concerns event age. A rule about repeated IDs would need to be agreed separately.*
