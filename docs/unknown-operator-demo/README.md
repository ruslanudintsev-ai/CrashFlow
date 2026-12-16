# What the operator sees when a save is unknown

[Watch the 26-second demo](https://raw.githubusercontent.com/ruslanudintsev-ai/CrashFlow/demo/unknown-operator/docs/unknown-operator-demo/crashflow-unknown-demo.mp4) · [Download the reproduction bundle](https://raw.githubusercontent.com/ruslanudintsev-ai/CrashFlow/demo/unknown-operator/docs/unknown-operator-demo/crashflow-demo-repro.zip) · [Raw CLI evidence](evidence.json)

Three runs against a disposable local draft store. In each run, the demo stops its own worker before it can record the result. CrashFlow parks the task with the action, target and content key preserved.

| Matching drafts before resolution | Operator decision | Final task state | Matching drafts afterward |
| --- | --- | --- | --- |
| 1 | Verify the draft and resolve as succeeded | succeeded | 1 |
| 0, confirmed absent | Authorize a retry. A new worker saves once. | succeeded | 1 |
| 2, deliberately created in the test | Leave the task parked for review | unknown | 2 |

The receiver is local, and the two matches were injected by the test, not caused by a retry. A missing search result from a third-party service is not proof that a save failed.

The ZIP includes the Python script, the tested commit, run instructions and raw results. No external account or service is required.
