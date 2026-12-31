# A resume waits forever after the previous resumed stream was cleaned up

`npm install && npm run repro`. No network and no API key: the model is a mock and storage is in memory.

One durable run suspends twice. The script answers the first suspension with `sendStreamResume()`, calls `cleanup()` on that resumed stream, then answers the second suspension. It repeats this with no cleanup, cleanup 100 ms after the suspension, and cleanup inside `onSuspended`.
